package authmanifest

import (
	"errors"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/ddlsettings"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

const publicSchema = "public"

// TenantTypeName is a qualified tenant type name (<schema>.<type>).
type TenantTypeName struct {
	Schema types.ValidName
	Type   types.ValidName
}

// QualifiedName returns "<schema>.<type>".
func (n TenantTypeName) QualifiedName() string {
	return n.Schema.String() + "." + n.Type.String()
}

var builtinTypeNames = sync.OnceValue(func() map[string]struct{} {
	all := sqltypes.All()
	out := make(map[string]struct{}, len(all)+1)
	for _, tp := range all {
		out[strings.ToUpper(tp.Name())] = struct{}{}
	}
	out["NULLABLE"] = struct{}{}
	return out
})

// ParseTenantTypeName parses <type> (defaulting schema to public) or
// <schema>.<type> into a TenantTypeName. Its errors never quote raw.
func ParseTenantTypeName(raw string) (TenantTypeName, error) {
	if !strings.ContainsRune(raw, '.') {
		if _, isBuiltin := builtinTypeNames()[strings.ToUpper(raw)]; isBuiltin {
			return TenantTypeName{}, dberr.New(reasons.InvalidRequest, "tenant_type must name a tenant type, not a built-in type")
		}
	}
	schemaRaw, typeRaw, qualified := strings.Cut(raw, ".")
	if !qualified {
		schemaRaw, typeRaw = publicSchema, raw
	} else if strings.ContainsRune(typeRaw, '.') {
		return TenantTypeName{}, dberr.New(reasons.InvalidValue, "tenant_type must be written as <type> or <schema>.<type>")
	}
	sn, err := types.ParseName("schema", schemaRaw)
	if err != nil {
		return TenantTypeName{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("tenant_type schema name is invalid; use 1 to %d bytes of lowercase letters, digits, or _, starting with a lowercase letter or _", types.NameMaxBytes))
	}
	tn, err := types.ParseName("type", typeRaw)
	if err != nil {
		return TenantTypeName{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("tenant_type name is invalid; use 1 to %d bytes of lowercase letters, digits, or _, starting with a lowercase letter or _", types.NameMaxBytes))
	}
	return TenantTypeName{Schema: sn, Type: tn}, nil
}

// StaticSchema provides optional catalog lookups for ValidateStatic.
// Nil callbacks skip that lookup.
type StaticSchema struct {
	HasRole       func(authz.RoleName) bool
	HasTenantType func(TenantTypeName) bool
}

type staticKey struct {
	isEnv bool
	val   string
}

func valueOrEnvStaticKey(v ValueOrEnv) (staticKey, bool) {
	if !v.Valid() {
		return staticKey{}, false
	}
	return v.Match(ValueOrEnvCases[staticKey]{
		Literal: func(s SecretText) staticKey { return staticKey{isEnv: false, val: s.Raw()} },
		EnvRef:  func(e EnvVarName) staticKey { return staticKey{isEnv: true, val: e.String()} },
	}), true
}

// ValidateStatic validates a parsed Manifest without reading process
// environment variables. When schema is Some, non-built-in roles and
// tenant_type references are checked against it. No diagnostic ever quotes
// literal field text or unvalidated names.
func ValidateStatic(m Manifest, schema opt.Val[StaticSchema]) []Diagnostic {
	var diags []Diagnostic
	add := func(span Span, kind EntryKind, name opt.Val[types.ValidName], reason reasons.Error, msg dberr.Msg) {
		diags = append(diags, Diagnostic{Span: span, Kind: kind, Name: name, Reason: reason, Message: msg})
	}
	if m.Version != 1 {
		add(Span{Line: 1, Column: 1}, EntryFile, opt.None[types.ValidName](), reasons.InvalidValue, dberr.Const("version must be 1"))
	}
	if len(m.TokenIssuers) > MaxTokenIssuers {
		add(Span{Line: 1, Column: 1}, EntryFile, opt.None[types.ValidName](), reasons.InvalidValue, dberr.Sprintf("manifest exceeds the limit of %d token_issuer entries", MaxTokenIssuers))
	}

	ss, hasSchema := schema.Get()
	seenTokenNames := map[string]struct{}{}
	seenStaticDigests := map[staticKey]struct{}{}
	for _, tok := range m.Tokens {
		var nameOpt opt.Val[types.ValidName]
		nameRaw := tok.Name.Value.Raw()
		if vn, err := types.ParseName("token", nameRaw); err != nil {
			add(tok.Name.Span, EntryToken, nameOpt, reasons.InvalidValue, invalidIdentMsg(dberr.Const("token name")))
		} else {
			nameOpt = opt.Some(vn)
			tn, _ := authz.ParseTokenName(vn.String())
			if tn.IsReservedAdmin() {
				add(tok.Name.Span, EntryToken, nameOpt, reasons.InvalidRequest, dberr.Const("token name admin is reserved for the initial admin token"))
			} else if _, dup := seenTokenNames[vn.String()]; dup {
				add(tok.Name.Span, EntryToken, nameOpt, reasons.InvalidRequest, dberr.Const("duplicate token name in auth manifest"))
			} else {
				seenTokenNames[vn.String()] = struct{}{}
			}
		}

		roleRaw := tok.Role.Value.Raw()
		if role, err := authz.ParseRoleName(roleRaw); err != nil {
			add(tok.Role.Span, EntryToken, nameOpt, reasons.InvalidValue, invalidIdentMsg(dberr.Const("role name")))
		} else if hasSchema && !role.IsBuiltin() && ss.HasRole != nil && !ss.HasRole(role) {
			add(tok.Role.Span, EntryToken, nameOpt, reasons.ObjectNotFound, dberr.Sprintf("role %s does not exist in schema", dberr.IdentOf(role)))
		}

		checkStaticDigest(tok.SHA256, nameOpt, seenStaticDigests, add)

		if exp, ok := tok.ExpiresAt.Get(); ok {
			checkStaticValueOrEnv(exp, EntryToken, nameOpt, dberr.Const("expires_at"), func(raw string) (reasons.Error, dberr.Msg, bool) {
				if msg, ok := checkTimestampText(raw); !ok {
					return reasons.InvalidValue, msg, false
				}
				return reasons.Error{}, dberr.Msg{}, true
			}, add)
		}
	}

	seenIssuerNames := map[string]struct{}{}
	type staticIssuerSlot struct {
		iss staticKey
		aud staticKey
	}
	type slotState struct {
		unpinned bool
		subjects map[staticKey]struct{}
	}
	slots := map[staticIssuerSlot]*slotState{}
	for _, iss := range m.TokenIssuers {
		var nameOpt opt.Val[types.ValidName]
		nameRaw := iss.Name.Value.Raw()
		if vn, err := types.ParseName("token issuer", nameRaw); err != nil {
			add(iss.Name.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, invalidIdentMsg(dberr.Const("token_issuer name")))
		} else {
			nameOpt = opt.Some(vn)
			if _, dup := seenIssuerNames[vn.String()]; dup {
				add(iss.Name.Span, EntryTokenIssuer, nameOpt, reasons.InvalidRequest, dberr.Const("duplicate token_issuer name in auth manifest"))
			} else {
				seenIssuerNames[vn.String()] = struct{}{}
			}
		}

		if len(iss.Roles.Elems) == 0 {
			add(iss.Roles.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("roles must contain at least one role name"))
		}
		seenRoles := map[string]struct{}{}
		for _, re := range iss.Roles.Elems {
			role, err := authz.ParseRoleName(re.Value.Raw())
			if err != nil {
				add(re.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, invalidIdentMsg(dberr.Const("role name in roles")))
				continue
			}
			if _, dup := seenRoles[role.String()]; dup {
				add(re.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("roles must not contain duplicate role names"))
				continue
			}
			seenRoles[role.String()] = struct{}{}
			if hasSchema && !role.IsBuiltin() && ss.HasRole != nil && !ss.HasRole(role) {
				add(re.Span, EntryTokenIssuer, nameOpt, reasons.ObjectNotFound, dberr.Sprintf("role %s does not exist in schema", dberr.IdentOf(role)))
			}
		}

		if iss.TenantType.IsSome() != iss.TenantClaim.IsSome() {
			add(iss.Span, EntryTokenIssuer, nameOpt, reasons.InvalidRequest, dberr.Const("tenant_type and tenant_claim must both be set or both be omitted"))
		}
		if ttf, ok := iss.TenantType.Get(); ok {
			tt, err := ParseTenantTypeName(ttf.Value.Raw())
			if err != nil {
				r := reasons.InvalidValue
				if de, ok := errors.AsType[*dberr.Error](err); ok {
					r = de.Reason()
				}
				msg := dberr.Const("tenant_type must be written as <type> or <schema>.<type>")
				if r == reasons.InvalidRequest {
					msg = dberr.Const("tenant_type must name a tenant type, not a built-in type")
				}
				add(ttf.Span, EntryTokenIssuer, nameOpt, r, msg)
			} else if hasSchema && ss.HasTenantType != nil && !ss.HasTenantType(tt) {
				full := dberr.Qualified(dberr.IdentOf(tt.Schema), dberr.IdentOf(tt.Type))
				add(ttf.Span, EntryTokenIssuer, nameOpt, reasons.ObjectNotFound, dberr.Sprintf("tenant_type %s does not exist in schema", full))
			}
		}

		checkStaticValueOrEnv(iss.Issuer, EntryTokenIssuer, nameOpt, dberr.Const("issuer"), checkNonEmptyField(dberr.Const("issuer")), add)
		checkStaticValueOrEnv(iss.JWKSURL, EntryTokenIssuer, nameOpt, dberr.Const("jwks_url"), checkJWKSURLText, add)
		checkStaticValueOrEnv(iss.Audience, EntryTokenIssuer, nameOpt, dberr.Const("audience"), checkNonEmptyField(dberr.Const("audience")), add)
		if sub, ok := iss.Subject.Get(); ok {
			checkStaticValueOrEnv(sub, EntryTokenIssuer, nameOpt, dberr.Const("subject"), checkSubjectText, add)
		}
		if rc, ok := iss.RoleClaim.Get(); ok {
			checkStaticValueOrEnv(rc, EntryTokenIssuer, nameOpt, dberr.Const("role_claim"), checkNonEmptyField(dberr.Const("role_claim")), add)
		}
		if tc, ok := iss.TenantClaim.Get(); ok {
			checkStaticValueOrEnv(tc, EntryTokenIssuer, nameOpt, dberr.Const("tenant_claim"), checkNonEmptyField(dberr.Const("tenant_claim")), add)
		}

		issKey, ok1 := valueOrEnvStaticKey(iss.Issuer.Value)
		audKey, ok2 := valueOrEnvStaticKey(iss.Audience.Value)
		if !ok1 || !ok2 {
			continue
		}
		slot := staticIssuerSlot{iss: issKey, aud: audKey}
		st := slots[slot]
		if st == nil {
			st = &slotState{subjects: map[staticKey]struct{}{}}
			slots[slot] = st
		}
		sub, hasSub := iss.Subject.Get()
		if !hasSub {
			if st.unpinned || len(st.subjects) > 0 {
				add(iss.Span, EntryTokenIssuer, nameOpt, reasons.InvalidRequest, dberr.Const("token_issuer conflicts with another entry for the same issuer and audience: an unpinned subject cannot coexist with another entry"))
			}
			st.unpinned = true
			continue
		}
		subKey, ok := valueOrEnvStaticKey(sub.Value)
		if !ok {
			continue
		}
		if st.unpinned {
			add(iss.Span, EntryTokenIssuer, nameOpt, reasons.InvalidRequest, dberr.Const("token_issuer conflicts with another entry for the same issuer and audience: an unpinned subject cannot coexist with another entry"))
			continue
		}
		if _, dup := st.subjects[subKey]; dup {
			add(sub.Span, EntryTokenIssuer, nameOpt, reasons.InvalidRequest, dberr.Const("token_issuer conflicts with another entry for the same issuer, audience, and subject"))
			continue
		}
		st.subjects[subKey] = struct{}{}
	}
	return diags
}

type addDiagFn func(span Span, kind EntryKind, name opt.Val[types.ValidName], reason reasons.Error, msg dberr.Msg)

func checkStaticDigest(f ValueOrEnvField, name opt.Val[types.ValidName], seen map[staticKey]struct{}, add addDiagFn) {
	if !f.Value.Valid() {
		add(f.Span, EntryToken, name, reasons.InvalidValue, dberr.Const("sha256 is missing"))
		return
	}
	f.Value.Match(ValueOrEnvCases[struct{}]{
		Literal: func(s SecretText) struct{} {
			digest, err := ddlsettings.ParseTokenDigest(s.Raw())
			if err != nil {
				add(f.Span, EntryToken, name, reasons.InvalidValue, digestErrMsg(s.Raw()))
				return struct{}{}
			}
			sum := digest.Sum()
			k := staticKey{isEnv: false, val: string(sum[:])}
			if _, dup := seen[k]; dup {
				add(f.Span, EntryToken, name, reasons.InvalidRequest, dberr.Const("duplicate sha256 digest in auth manifest"))
				return struct{}{}
			}
			seen[k] = struct{}{}
			return struct{}{}
		},
		EnvRef: func(ev EnvVarName) struct{} {
			if ev.IsZero() {
				add(f.Span, EntryToken, name, reasons.InvalidValue, dberr.Const("sha256 env variable name must match ^[A-Z_][A-Z0-9_]*$"))
				return struct{}{}
			}
			k := staticKey{isEnv: true, val: ev.String()}
			if _, dup := seen[k]; dup {
				add(f.Span, EntryToken, name, reasons.InvalidRequest, dberr.Const("duplicate sha256 env reference in auth manifest"))
				return struct{}{}
			}
			seen[k] = struct{}{}
			return struct{}{}
		},
	})
}

func checkStaticValueOrEnv(f ValueOrEnvField, kind EntryKind, name opt.Val[types.ValidName], field dberr.Msg, check func(string) (reasons.Error, dberr.Msg, bool), add addDiagFn) {
	if !f.Value.Valid() {
		add(f.Span, kind, name, reasons.InvalidValue, dberr.Sprintf("key %s is missing", field))
		return
	}
	f.Value.Match(ValueOrEnvCases[struct{}]{
		Literal: func(s SecretText) struct{} {
			if r, msg, ok := check(s.Raw()); !ok {
				add(f.Span, kind, name, r, msg)
			}
			return struct{}{}
		},
		EnvRef: func(ev EnvVarName) struct{} {
			if ev.IsZero() {
				add(f.Span, kind, name, reasons.InvalidValue, dberr.Sprintf("key %s env variable name must match ^[A-Z_][A-Z0-9_]*$", field))
			}
			return struct{}{}
		},
	})
}

func invalidIdentMsg(what dberr.Msg) dberr.Msg {
	return dberr.Sprintf("%s is invalid; use 1 to %d bytes of lowercase letters, digits, or _, starting with a lowercase letter or _", what, types.NameMaxBytes)
}

func digestErrMsg(raw string) dberr.Msg {
	const hexLen = 64
	if len(raw) != hexLen {
		return dberr.Sprintf("sha256 has %d bytes, want %d lowercase hexadecimal characters", len(raw), hexLen)
	}
	for i := range len(raw) {
		c := raw[i]
		if ('0' <= c && c <= '9') || ('a' <= c && c <= 'f') {
			continue
		}
		return dberr.Sprintf("sha256 has an invalid byte at offset %d; write %d lowercase hexadecimal characters", i, hexLen)
	}
	return dberr.Const("sha256 must be 64 lowercase hexadecimal characters")
}

func checkTimestampText(raw string) (dberr.Msg, bool) {
	if raw == "" {
		return dberr.Const("expires_at must not be empty"), false
	}
	if _, err := timeval.ParseTimestamp(raw); err != nil {
		return dberr.Const("expires_at must be a valid TIMESTAMP literal with an explicit offset"), false
	}
	return dberr.Msg{}, true
}

func checkNonEmptyField(field dberr.Msg) func(string) (reasons.Error, dberr.Msg, bool) {
	return func(raw string) (reasons.Error, dberr.Msg, bool) {
		if raw == "" {
			return reasons.InvalidValue, dberr.Sprintf("%s must not be empty", field), false
		}
		if !utf8.ValidString(raw) {
			return reasons.InvalidValue, dberr.Sprintf("%s must be valid UTF-8", field), false
		}
		return reasons.Error{}, dberr.Msg{}, true
	}
}

func checkJWKSURLText(raw string) (reasons.Error, dberr.Msg, bool) {
	if _, err := authz.ParseJWKSURL(raw); err != nil {
		return reasons.InvalidValue, dberr.Const("jwks_url must be a valid https URL (or http only on localhost, 127.0.0.0/8, or ::1) with a hostname and without userinfo or fragment"), false
	}
	return reasons.Error{}, dberr.Msg{}, true
}

func checkSubjectText(raw string) (reasons.Error, dberr.Msg, bool) {
	if raw == "" {
		return reasons.InvalidValue, dberr.Const("subject must not be empty"), false
	}
	if !utf8.ValidString(raw) {
		return reasons.InvalidValue, dberr.Const("subject must be valid UTF-8"), false
	}
	if len(raw) > authz.SubjectMaxBytes {
		return reasons.InvalidValue, dberr.Sprintf("subject has %d bytes, more than the limit of %d bytes", len(raw), authz.SubjectMaxBytes), false
	}
	if _, err := authz.ParseSubject(raw); err != nil {
		return reasons.InvalidValue, dberr.Const("subject is invalid"), false
	}
	return reasons.Error{}, dberr.Msg{}, true
}
