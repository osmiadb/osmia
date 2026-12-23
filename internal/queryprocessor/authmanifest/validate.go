package authmanifest

import (
	"cmp"
	"errors"
	"slices"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/ddlsettings"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// TenantTypeName is a qualified tenant type name (<schema>.<type>).
type TenantTypeName struct {
	Schema types.ValidName
	Type   types.ValidName
}

// QualifiedName returns "<schema>.<type>".
func (n TenantTypeName) QualifiedName() string {
	return n.Schema.String() + "." + n.Type.String()
}

// ParseTenantTypeName parses <type> (defaulting schema to public) or
// <schema>.<type> into a TenantTypeName using ddlsettings.ParseTenantTypeName.
// Its errors never quote raw.
func ParseTenantTypeName(raw string) (TenantTypeName, error) {
	tt, err := ddlsettings.ParseTenantTypeName(raw)
	if err != nil {
		r, msg := tenantTypeErrDiag(err)
		return TenantTypeName{}, dberr.NewMsg(r, msg)
	}
	return TenantTypeName{Schema: tt.Schema, Type: tt.Type}, nil
}

func tenantTypeErrDiag(err error) (reasons.Error, dberr.Msg) {
	if de, ok := errors.AsType[*dberr.Error](err); ok && de.Reason() == reasons.InvalidRequest {
		return reasons.InvalidRequest, dberr.Const("tenant_type must name a tenant type, not a built-in type")
	}
	return reasons.InvalidValue, dberr.Const("tenant_type must be written as <type> or <schema>.<type>")
}

// StaticSchema provides optional catalog lookups for ValidateStatic.
// Nil callbacks skip that lookup.
type StaticSchema struct {
	HasRole       func(authz.RoleName) bool
	HasTenantType func(TenantTypeName) bool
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
	validateManifestHeader(m, add)

	seenTokenNames := map[string]struct{}{}
	seenStaticDigests := map[ValueOrEnv]struct{}{}
	for _, tok := range m.Tokens {
		_, nameOpt := validateTokenName(tok.Name, seenTokenNames, add)
		validateTokenRole(tok.Role, nameOpt, schema, add)
		checkStaticDigest(tok.SHA256, nameOpt, seenStaticDigests, add)
		if exp, ok := tok.ExpiresAt.Get(); ok {
			checkStaticValueOrEnv(exp, EntryToken, nameOpt, dberr.Const("expires_at"), func(raw string) {
				validateTimestampText(raw, exp.Span, nameOpt, add)
			}, add)
		}
	}

	seenIssuerNames := map[string]struct{}{}
	excl := newIssuerExclusivity[ValueOrEnv, ValueOrEnv, ValueOrEnv]()
	for _, iss := range m.TokenIssuers {
		_, nameOpt := validateIssuerName(iss.Name, seenIssuerNames, add)
		validateIssuerRoles(iss.Roles, nameOpt, schema, add)
		checkTenantSymmetry(iss.Span, iss.TenantType.IsSome(), iss.TenantClaim.IsSome(), nameOpt, add)
		if ttf, ok := iss.TenantType.Get(); ok {
			validateTenantTypeField(ttf, nameOpt, schema, add)
		}

		checkStaticValueOrEnv(iss.Issuer, EntryTokenIssuer, nameOpt, dberr.Const("issuer"), func(raw string) {
			validateIssuerClaimText(raw, iss.Issuer.Span, nameOpt, add)
		}, add)
		checkStaticValueOrEnv(iss.JWKSURL, EntryTokenIssuer, nameOpt, dberr.Const("jwks_url"), func(raw string) {
			validateJWKSURLText(raw, iss.JWKSURL.Span, nameOpt, add)
		}, add)
		checkStaticValueOrEnv(iss.Audience, EntryTokenIssuer, nameOpt, dberr.Const("audience"), func(raw string) {
			validateAudienceText(raw, iss.Audience.Span, nameOpt, add)
		}, add)
		if sub, ok := iss.Subject.Get(); ok {
			checkStaticValueOrEnv(sub, EntryTokenIssuer, nameOpt, dberr.Const("subject"), func(raw string) {
				validateSubjectText(raw, sub.Span, nameOpt, add)
			}, add)
		}
		if rc, ok := iss.RoleClaim.Get(); ok {
			checkStaticValueOrEnv(rc, EntryTokenIssuer, nameOpt, dberr.Const("role_claim"), func(raw string) {
				validateClaimKeyText(raw, rc.Span, nameOpt, dberr.Const("role_claim"), add)
			}, add)
		}
		if tc, ok := iss.TenantClaim.Get(); ok {
			checkStaticValueOrEnv(tc, EntryTokenIssuer, nameOpt, dberr.Const("tenant_claim"), func(raw string) {
				validateClaimKeyText(raw, tc.Span, nameOpt, dberr.Const("tenant_claim"), add)
			}, add)
		}

		if !iss.Issuer.Value.Valid() || !iss.Audience.Value.Valid() {
			continue
		}
		var (
			subKey  opt.Val[ValueOrEnv]
			subSpan Span
		)
		if sub, ok := iss.Subject.Get(); ok {
			if !sub.Value.Valid() {
				continue
			}
			subKey = opt.Some(sub.Value)
			subSpan = sub.Span
		}
		excl.check(iss.Issuer.Value, iss.Audience.Value, subKey, iss.Span, subSpan, nameOpt, add)
	}
	return diags
}

type addDiagFn func(span Span, kind EntryKind, name opt.Val[types.ValidName], reason reasons.Error, msg dberr.Msg)

type issuerSlot[I, A comparable] struct {
	iss I
	aud A
}

type slotState[S comparable] struct {
	unpinned bool
	subjects map[S]struct{}
}

type issuerExclusivity[I, A, S comparable] struct {
	slots map[issuerSlot[I, A]]*slotState[S]
}

func newIssuerExclusivity[I, A, S comparable]() *issuerExclusivity[I, A, S] {
	return &issuerExclusivity[I, A, S]{slots: map[issuerSlot[I, A]]*slotState[S]{}}
}

func (e *issuerExclusivity[I, A, S]) check(issKey I, audKey A, subKey opt.Val[S], issSpan, subSpan Span, name opt.Val[types.ValidName], add addDiagFn) {
	slot := issuerSlot[I, A]{iss: issKey, aud: audKey}
	st := e.slots[slot]
	if st == nil {
		st = &slotState[S]{subjects: map[S]struct{}{}}
		e.slots[slot] = st
	}
	sub, hasSub := subKey.Get()
	if !hasSub {
		if st.unpinned || len(st.subjects) > 0 {
			add(issSpan, EntryTokenIssuer, name, reasons.InvalidRequest, dberr.Const("token_issuer conflicts with another entry for the same issuer and audience: an unpinned subject cannot coexist with another entry"))
		}
		st.unpinned = true
		return
	}
	if st.unpinned {
		add(issSpan, EntryTokenIssuer, name, reasons.InvalidRequest, dberr.Const("token_issuer conflicts with another entry for the same issuer and audience: an unpinned subject cannot coexist with another entry"))
		return
	}
	if _, dup := st.subjects[sub]; dup {
		add(subSpan, EntryTokenIssuer, name, reasons.InvalidRequest, dberr.Const("token_issuer conflicts with another entry for the same issuer, audience, and subject"))
		return
	}
	st.subjects[sub] = struct{}{}
}

func validateManifestHeader(m Manifest, add addDiagFn) {
	if m.Version != 1 {
		add(Span{Line: 1, Column: 1}, EntryFile, opt.None[types.ValidName](), reasons.InvalidValue, dberr.Const("version must be 1"))
	}
	if len(m.TokenIssuers) > MaxTokenIssuers {
		add(Span{Line: 1, Column: 1}, EntryFile, opt.None[types.ValidName](), reasons.InvalidValue, dberr.Sprintf("manifest exceeds the limit of %d token_issuer entries", MaxTokenIssuers))
	}
}

func validateTokenName(f StringField, seen map[string]struct{}, add addDiagFn) (authz.TokenName, opt.Val[types.ValidName]) {
	var nameOpt opt.Val[types.ValidName]
	vn, err := types.ParseName("token", f.Value.Raw())
	if err != nil {
		add(f.Span, EntryToken, nameOpt, reasons.InvalidValue, invalidIdentMsg(dberr.Const("token name")))
		return authz.TokenName{}, nameOpt
	}
	nameOpt = opt.Some(vn)
	tn, _ := authz.ParseTokenName(vn.String())
	if tn.IsReservedAdmin() {
		add(f.Span, EntryToken, nameOpt, reasons.InvalidRequest, dberr.Const("token name admin is reserved for the initial admin token"))
	} else if _, dup := seen[vn.String()]; dup {
		add(f.Span, EntryToken, nameOpt, reasons.InvalidRequest, dberr.Const("duplicate token name in auth manifest"))
	} else {
		seen[vn.String()] = struct{}{}
	}
	return tn, nameOpt
}

func validateTokenRole(f StringField, name opt.Val[types.ValidName], schema opt.Val[StaticSchema], add addDiagFn) (authz.RoleName, bool) {
	role, err := authz.ParseRoleName(f.Value.Raw())
	if err != nil {
		add(f.Span, EntryToken, name, reasons.InvalidValue, invalidIdentMsg(dberr.Const("role name")))
		return authz.RoleName{}, false
	}
	if ss, ok := schema.Get(); ok && !role.IsBuiltin() && ss.HasRole != nil && !ss.HasRole(role) {
		add(f.Span, EntryToken, name, reasons.ObjectNotFound, dberr.Sprintf("role %s does not exist in schema", dberr.IdentOf(role)))
	}
	return role, true
}

func validateIssuerName(f StringField, seen map[string]struct{}, add addDiagFn) (authz.IssuerName, opt.Val[types.ValidName]) {
	var nameOpt opt.Val[types.ValidName]
	vn, err := types.ParseName("token issuer", f.Value.Raw())
	if err != nil {
		add(f.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, invalidIdentMsg(dberr.Const("token_issuer name")))
		return authz.IssuerName{}, nameOpt
	}
	nameOpt = opt.Some(vn)
	in, _ := authz.ParseIssuerName(vn.String())
	if _, dup := seen[vn.String()]; dup {
		add(f.Span, EntryTokenIssuer, nameOpt, reasons.InvalidRequest, dberr.Const("duplicate token_issuer name in auth manifest"))
	} else {
		seen[vn.String()] = struct{}{}
	}
	return in, nameOpt
}

func validateIssuerRoles(sf StringSliceField, name opt.Val[types.ValidName], schema opt.Val[StaticSchema], add addDiagFn) []authz.RoleName {
	if len(sf.Elems) == 0 {
		add(sf.Span, EntryTokenIssuer, name, reasons.InvalidValue, dberr.Const("roles must contain at least one role name"))
	}
	ss, hasSchema := schema.Get()
	seenRoles := map[string]struct{}{}
	roles := make([]authz.RoleName, 0, len(sf.Elems))
	for _, re := range sf.Elems {
		role, err := authz.ParseRoleName(re.Value.Raw())
		if err != nil {
			add(re.Span, EntryTokenIssuer, name, reasons.InvalidValue, invalidIdentMsg(dberr.Const("role name in roles")))
			continue
		}
		if _, dup := seenRoles[role.String()]; dup {
			add(re.Span, EntryTokenIssuer, name, reasons.InvalidValue, dberr.Const("roles must not contain duplicate role names"))
			continue
		}
		seenRoles[role.String()] = struct{}{}
		if hasSchema && !role.IsBuiltin() && ss.HasRole != nil && !ss.HasRole(role) {
			add(re.Span, EntryTokenIssuer, name, reasons.ObjectNotFound, dberr.Sprintf("role %s does not exist in schema", dberr.IdentOf(role)))
		}
		roles = append(roles, role)
	}
	slices.SortFunc(roles, func(a, b authz.RoleName) int {
		return cmp.Compare(a.String(), b.String())
	})
	return roles
}

func checkTenantSymmetry(span Span, hasType, hasClaim bool, name opt.Val[types.ValidName], add addDiagFn) bool {
	if hasType != hasClaim {
		add(span, EntryTokenIssuer, name, reasons.InvalidRequest, dberr.Const("tenant_type and tenant_claim must both be set or both be omitted"))
		return false
	}
	return true
}

func validateTenantTypeField(ttf StringField, name opt.Val[types.ValidName], schema opt.Val[StaticSchema], add addDiagFn) (TenantTypeName, bool) {
	tt, err := ParseTenantTypeName(ttf.Value.Raw())
	if err != nil {
		r, msg := tenantTypeErrDiag(err)
		add(ttf.Span, EntryTokenIssuer, name, r, msg)
		return TenantTypeName{}, false
	}
	if ss, ok := schema.Get(); ok && ss.HasTenantType != nil && !ss.HasTenantType(tt) {
		full := dberr.Qualified(dberr.IdentOf(tt.Schema), dberr.IdentOf(tt.Type))
		add(ttf.Span, EntryTokenIssuer, name, reasons.ObjectNotFound, dberr.Sprintf("tenant_type %s does not exist in schema", full))
	}
	return tt, true
}

func checkStaticDigest(f ValueOrEnvField, name opt.Val[types.ValidName], seen map[ValueOrEnv]struct{}, add addDiagFn) {
	if !f.Value.Valid() {
		add(f.Span, EntryToken, name, reasons.InvalidValue, dberr.Const("sha256 is missing"))
		return
	}
	f.Value.Match(ValueOrEnvCases[struct{}]{
		Literal: func(s SecretText) struct{} {
			if _, ok := validateTokenDigestText(s.Raw(), f.Span, name, add); !ok {
				return struct{}{}
			}
			if _, dup := seen[f.Value]; dup {
				add(f.Span, EntryToken, name, reasons.InvalidRequest, dberr.Const("duplicate sha256 digest in auth manifest"))
				return struct{}{}
			}
			seen[f.Value] = struct{}{}
			return struct{}{}
		},
		EnvRef: func(ev EnvVarName) struct{} {
			if ev.IsZero() {
				add(f.Span, EntryToken, name, reasons.InvalidValue, dberr.Const("sha256 env variable name must match ^[A-Z_][A-Z0-9_]*$"))
				return struct{}{}
			}
			if _, dup := seen[f.Value]; dup {
				add(f.Span, EntryToken, name, reasons.InvalidRequest, dberr.Const("duplicate sha256 env reference in auth manifest"))
				return struct{}{}
			}
			seen[f.Value] = struct{}{}
			return struct{}{}
		},
	})
}

func checkStaticValueOrEnv(f ValueOrEnvField, kind EntryKind, name opt.Val[types.ValidName], field dberr.Msg, check func(string), add addDiagFn) {
	if !f.Value.Valid() {
		add(f.Span, kind, name, reasons.InvalidValue, dberr.Sprintf("key %s is missing", field))
		return
	}
	f.Value.Match(ValueOrEnvCases[struct{}]{
		Literal: func(s SecretText) struct{} {
			check(s.Raw())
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

func validateTokenDigestText(raw string, span Span, name opt.Val[types.ValidName], add addDiagFn) (authz.TokenDigest, bool) {
	d, err := ddlsettings.ParseTokenDigest(raw)
	if err != nil {
		add(span, EntryToken, name, reasons.InvalidValue, digestErrMsg(raw))
		return authz.TokenDigest{}, false
	}
	return d, true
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

func validateTimestampText(raw string, span Span, name opt.Val[types.ValidName], add addDiagFn) (timeval.Timestamp, bool) {
	if raw == "" {
		add(span, EntryToken, name, reasons.InvalidValue, dberr.Const("expires_at must not be empty"))
		return timeval.Timestamp{}, false
	}
	ts, err := timeval.ParseTimestamp(raw)
	if err != nil {
		add(span, EntryToken, name, reasons.InvalidValue, dberr.Const("expires_at must be a valid TIMESTAMP literal with an explicit offset"))
		return timeval.Timestamp{}, false
	}
	return ts, true
}

func validateNonEmptyText(raw string, span Span, name opt.Val[types.ValidName], field dberr.Msg, add addDiagFn) bool {
	if raw == "" {
		add(span, EntryTokenIssuer, name, reasons.InvalidValue, dberr.Sprintf("%s must not be empty", field))
		return false
	}
	if !utf8.ValidString(raw) {
		add(span, EntryTokenIssuer, name, reasons.InvalidValue, dberr.Sprintf("%s must be valid UTF-8", field))
		return false
	}
	return true
}

func validateIssuerClaimText(raw string, span Span, name opt.Val[types.ValidName], add addDiagFn) (authz.IssuerClaim, bool) {
	if !validateNonEmptyText(raw, span, name, dberr.Const("issuer"), add) {
		return authz.IssuerClaim{}, false
	}
	c, err := authz.ParseIssuerClaim(raw)
	if err != nil {
		add(span, EntryTokenIssuer, name, reasons.InvalidValue, dberr.Const("issuer must be valid UTF-8"))
		return authz.IssuerClaim{}, false
	}
	return c, true
}

func validateAudienceText(raw string, span Span, name opt.Val[types.ValidName], add addDiagFn) (authz.Audience, bool) {
	if !validateNonEmptyText(raw, span, name, dberr.Const("audience"), add) {
		return authz.Audience{}, false
	}
	a, err := authz.ParseAudience(raw)
	if err != nil {
		add(span, EntryTokenIssuer, name, reasons.InvalidValue, dberr.Const("audience must be valid UTF-8"))
		return authz.Audience{}, false
	}
	return a, true
}

func validateClaimKeyText(raw string, span Span, name opt.Val[types.ValidName], field dberr.Msg, add addDiagFn) (authz.ClaimKey, bool) {
	if !validateNonEmptyText(raw, span, name, field, add) {
		return authz.ClaimKey{}, false
	}
	k, err := authz.ParseClaimKey(raw)
	if err != nil {
		add(span, EntryTokenIssuer, name, reasons.InvalidValue, dberr.Sprintf("%s must be valid UTF-8", field))
		return authz.ClaimKey{}, false
	}
	return k, true
}

func validateJWKSURLText(raw string, span Span, name opt.Val[types.ValidName], add addDiagFn) (authz.JWKSURL, bool) {
	u, err := authz.ParseJWKSURL(raw)
	if err != nil {
		add(span, EntryTokenIssuer, name, reasons.InvalidValue, dberr.Const("jwks_url must be a valid https URL (or http only on localhost, 127.0.0.0/8, or ::1) with a hostname and without userinfo or fragment"))
		return authz.JWKSURL{}, false
	}
	return u, true
}

func validateSubjectText(raw string, span Span, name opt.Val[types.ValidName], add addDiagFn) (authz.Subject, bool) {
	if raw == "" {
		add(span, EntryTokenIssuer, name, reasons.InvalidValue, dberr.Const("subject must not be empty"))
		return authz.Subject{}, false
	}
	if !utf8.ValidString(raw) {
		add(span, EntryTokenIssuer, name, reasons.InvalidValue, dberr.Const("subject must be valid UTF-8"))
		return authz.Subject{}, false
	}
	if len(raw) > authz.SubjectMaxBytes {
		add(span, EntryTokenIssuer, name, reasons.InvalidValue, dberr.Sprintf("subject has %d bytes, more than the limit of %d bytes", len(raw), authz.SubjectMaxBytes))
		return authz.Subject{}, false
	}
	s, err := authz.ParseSubject(raw)
	if err != nil {
		add(span, EntryTokenIssuer, name, reasons.InvalidValue, dberr.Const("subject is invalid"))
		return authz.Subject{}, false
	}
	return s, true
}
