package authmanifest

import (
	"cmp"
	"errors"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/ddlsettings"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// MissingEnvError reports a referenced environment variable that is unset or
// empty during Resolve. It exposes only Var (an EnvVarName).
type MissingEnvError struct {
	Var EnvVarName
}

func (e *MissingEnvError) Error() string {
	return dberr.Sprintf("environment variable %s is not set or empty", dberr.IdentOf(e.Var)).String()
}

// ValidationError reports one or more diagnostics produced during Resolve.
type ValidationError struct {
	Diagnostics []Diagnostic
}

func (e *ValidationError) Error() string {
	if len(e.Diagnostics) == 0 {
		return "auth manifest validation failed"
	}
	return e.Diagnostics[0].Message.String()
}

// ResolvedToken is a fully resolved and validated [[token]] entry.
type ResolvedToken struct {
	Name      authz.TokenName
	Role      authz.RoleName
	Digest    authz.TokenDigest
	ExpiresAt opt.Val[timeval.Timestamp]
}

// TenantBinding binds a resolved token issuer to a qualified tenant type and
// top-level JWT claim key.
type TenantBinding struct {
	Type  TenantTypeName
	Claim authz.ClaimKey
}

// ResolvedTokenIssuer is a fully resolved and validated [[token_issuer]] entry.
// Roles is strictly sorted and deduplicated.
type ResolvedTokenIssuer struct {
	Name      authz.IssuerName
	Issuer    authz.IssuerClaim
	JWKSURL   authz.JWKSURL
	Audience  authz.Audience
	Subject   opt.Val[authz.Subject]
	Roles     []authz.RoleName
	RoleClaim opt.Val[authz.ClaimKey]
	Tenant    opt.Val[TenantBinding]
}

// ResolvedManifest is the Stage-3 output ready for Diff and synchronization.
type ResolvedManifest struct {
	Tokens       []ResolvedToken
	TokenIssuers []ResolvedTokenIssuer
}

// Resolve resolves every EnvRef in m via lookupEnv and validates all resulting
// values. An unset or empty environment variable returns *MissingEnvError; any
// format or conflict violation returns *ValidationError. No byte of any
// literal or resolved environment value appears in any returned error.
func Resolve(m Manifest, lookupEnv func(string) (string, bool)) (ResolvedManifest, error) {
	if lookupEnv == nil {
		lookupEnv = func(string) (string, bool) { return "", false }
	}
	resolveField := func(f ValueOrEnvField) (SecretText, error) {
		if !f.Value.Valid() {
			return SecretText{}, nil
		}
		var (
			out SecretText
			err error
		)
		f.Value.Match(ValueOrEnvCases[struct{}]{
			Literal: func(s SecretText) struct{} {
				out = s
				return struct{}{}
			},
			EnvRef: func(ev EnvVarName) struct{} {
				if ev.IsZero() {
					err = &MissingEnvError{Var: ev}
					return struct{}{}
				}
				raw, ok := lookupEnv(ev.String())
				if !ok || raw == "" {
					err = &MissingEnvError{Var: ev}
					return struct{}{}
				}
				out = NewSecretText(raw)
				return struct{}{}
			},
		})
		return out, err
	}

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

	out := ResolvedManifest{
		Tokens:       make([]ResolvedToken, 0, len(m.Tokens)),
		TokenIssuers: make([]ResolvedTokenIssuer, 0, len(m.TokenIssuers)),
	}
	seenTokenNames := map[string]struct{}{}
	seenDigests := map[authz.TokenDigest]struct{}{}

	for _, tok := range m.Tokens {
		shaText, err := resolveField(tok.SHA256)
		if err != nil {
			return ResolvedManifest{}, err
		}
		var (
			expText SecretText
			hasExp  bool
		)
		if ef, ok := tok.ExpiresAt.Get(); ok {
			expText, err = resolveField(ef)
			if err != nil {
				return ResolvedManifest{}, err
			}
			hasExp = true
		}

		var (
			nameOpt opt.Val[types.ValidName]
			tokName authz.TokenName
			tokRole authz.RoleName
			digest  authz.TokenDigest
			expOpt  opt.Val[timeval.Timestamp]
		)
		if vn, err := types.ParseName("token", tok.Name.Value.Raw()); err != nil {
			add(tok.Name.Span, EntryToken, nameOpt, reasons.InvalidValue, invalidIdentMsg(dberr.Const("token name")))
		} else {
			nameOpt = opt.Some(vn)
			tokName, _ = authz.ParseTokenName(vn.String())
			if tokName.IsReservedAdmin() {
				add(tok.Name.Span, EntryToken, nameOpt, reasons.InvalidRequest, dberr.Const("token name admin is reserved for the initial admin token"))
			} else if _, dup := seenTokenNames[vn.String()]; dup {
				add(tok.Name.Span, EntryToken, nameOpt, reasons.InvalidRequest, dberr.Const("duplicate token name in auth manifest"))
			} else {
				seenTokenNames[vn.String()] = struct{}{}
			}
		}

		if r, err := authz.ParseRoleName(tok.Role.Value.Raw()); err != nil {
			add(tok.Role.Span, EntryToken, nameOpt, reasons.InvalidValue, invalidIdentMsg(dberr.Const("role name")))
		} else {
			tokRole = r
		}

		if !tok.SHA256.Value.Valid() {
			add(tok.SHA256.Span, EntryToken, nameOpt, reasons.InvalidValue, dberr.Const("sha256 is missing"))
		} else if d, err := ddlsettings.ParseTokenDigest(shaText.Raw()); err != nil {
			add(tok.SHA256.Span, EntryToken, nameOpt, reasons.InvalidValue, digestErrMsg(shaText.Raw()))
		} else if _, dup := seenDigests[d]; dup {
			add(tok.SHA256.Span, EntryToken, nameOpt, reasons.InvalidRequest, dberr.Const("duplicate sha256 digest in auth manifest"))
		} else {
			seenDigests[d] = struct{}{}
			digest = d
		}

		if hasExp {
			ef, _ := tok.ExpiresAt.Get()
			if ts, err := timeval.ParseTimestamp(expText.Raw()); err != nil {
				add(ef.Span, EntryToken, nameOpt, reasons.InvalidValue, dberr.Const("expires_at must be a valid TIMESTAMP literal with an explicit offset"))
			} else {
				expOpt = opt.Some(ts)
			}
		}

		out.Tokens = append(out.Tokens, ResolvedToken{
			Name:      tokName,
			Role:      tokRole,
			Digest:    digest,
			ExpiresAt: expOpt,
		})
	}

	seenIssuerNames := map[string]struct{}{}
	type issuerSlot struct {
		iss authz.IssuerClaim
		aud authz.Audience
	}
	type slotState struct {
		unpinned bool
		subjects map[authz.Subject]struct{}
	}
	slots := map[issuerSlot]*slotState{}

	for _, iss := range m.TokenIssuers {
		issText, err := resolveField(iss.Issuer)
		if err != nil {
			return ResolvedManifest{}, err
		}
		jwksText, err := resolveField(iss.JWKSURL)
		if err != nil {
			return ResolvedManifest{}, err
		}
		audText, err := resolveField(iss.Audience)
		if err != nil {
			return ResolvedManifest{}, err
		}
		var (
			subText SecretText
			hasSub  bool
		)
		if sf, ok := iss.Subject.Get(); ok {
			subText, err = resolveField(sf)
			if err != nil {
				return ResolvedManifest{}, err
			}
			hasSub = true
		}
		var (
			rcText SecretText
			hasRC  bool
		)
		if rcf, ok := iss.RoleClaim.Get(); ok {
			rcText, err = resolveField(rcf)
			if err != nil {
				return ResolvedManifest{}, err
			}
			hasRC = true
		}
		var (
			tcText SecretText
			hasTC  bool
		)
		if tcf, ok := iss.TenantClaim.Get(); ok {
			tcText, err = resolveField(tcf)
			if err != nil {
				return ResolvedManifest{}, err
			}
			hasTC = true
		}

		var (
			nameOpt  opt.Val[types.ValidName]
			issName  authz.IssuerName
			issClaim authz.IssuerClaim
			jwksURL  authz.JWKSURL
			aud      authz.Audience
			subOpt   opt.Val[authz.Subject]
			rcOpt    opt.Val[authz.ClaimKey]
			tenOpt   opt.Val[TenantBinding]
		)
		if vn, err := types.ParseName("token issuer", iss.Name.Value.Raw()); err != nil {
			add(iss.Name.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, invalidIdentMsg(dberr.Const("token_issuer name")))
		} else {
			nameOpt = opt.Some(vn)
			issName, _ = authz.ParseIssuerName(vn.String())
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
		roles := make([]authz.RoleName, 0, len(iss.Roles.Elems))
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
			roles = append(roles, role)
		}
		slices.SortFunc(roles, func(a, b authz.RoleName) int {
			return cmp.Compare(a.String(), b.String())
		})

		if !iss.Issuer.Value.Valid() {
			add(iss.Issuer.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("key issuer is missing"))
		} else if c, err := authz.ParseIssuerClaim(issText.Raw()); err != nil {
			add(iss.Issuer.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("issuer must be a non-empty valid UTF-8 string"))
		} else {
			issClaim = c
		}

		if !iss.JWKSURL.Value.Valid() {
			add(iss.JWKSURL.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("key jwks_url is missing"))
		} else if u, err := authz.ParseJWKSURL(jwksText.Raw()); err != nil {
			add(iss.JWKSURL.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("jwks_url must be a valid https URL (or http only on localhost, 127.0.0.0/8, or ::1) with a hostname and without userinfo or fragment"))
		} else {
			jwksURL = u
		}

		if !iss.Audience.Value.Valid() {
			add(iss.Audience.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("key audience is missing"))
		} else if a, err := authz.ParseAudience(audText.Raw()); err != nil {
			add(iss.Audience.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("audience must be a non-empty valid UTF-8 string"))
		} else {
			aud = a
		}

		if hasSub {
			sf, _ := iss.Subject.Get()
			if r, msg, ok := checkSubjectText(subText.Raw()); !ok {
				add(sf.Span, EntryTokenIssuer, nameOpt, r, msg)
			} else if s, err := authz.ParseSubject(subText.Raw()); err != nil {
				add(sf.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("subject is invalid"))
			} else {
				subOpt = opt.Some(s)
			}
		}

		if hasRC {
			rcf, _ := iss.RoleClaim.Get()
			if rc, err := authz.ParseClaimKey(rcText.Raw()); err != nil {
				add(rcf.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("role_claim must be a non-empty valid UTF-8 string"))
			} else {
				rcOpt = opt.Some(rc)
			}
		}

		if iss.TenantType.IsSome() != hasTC {
			add(iss.Span, EntryTokenIssuer, nameOpt, reasons.InvalidRequest, dberr.Const("tenant_type and tenant_claim must both be set or both be omitted"))
		} else if ttf, ok := iss.TenantType.Get(); ok {
			tcf, _ := iss.TenantClaim.Get()
			tt, ttErr := ParseTenantTypeName(ttf.Value.Raw())
			if ttErr != nil {
				r := reasons.InvalidValue
				if de, ok := errors.AsType[*dberr.Error](ttErr); ok {
					r = de.Reason()
				}
				msg := dberr.Const("tenant_type must be written as <type> or <schema>.<type>")
				if r == reasons.InvalidRequest {
					msg = dberr.Const("tenant_type must name a tenant type, not a built-in type")
				}
				add(ttf.Span, EntryTokenIssuer, nameOpt, r, msg)
			}
			tc, tcErr := authz.ParseClaimKey(tcText.Raw())
			if tcErr != nil {
				add(tcf.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("tenant_claim must be a non-empty valid UTF-8 string"))
			}
			if ttErr == nil && tcErr == nil {
				tenOpt = opt.Some(TenantBinding{Type: tt, Claim: tc})
			}
		}

		if !issClaim.IsZero() && !aud.IsZero() {
			slot := issuerSlot{iss: issClaim, aud: aud}
			st := slots[slot]
			if st == nil {
				st = &slotState{subjects: map[authz.Subject]struct{}{}}
				slots[slot] = st
			}
			if !hasSub {
				if st.unpinned || len(st.subjects) > 0 {
					add(iss.Span, EntryTokenIssuer, nameOpt, reasons.InvalidRequest, dberr.Const("token_issuer conflicts with another entry for the same issuer and audience: an unpinned subject cannot coexist with another entry"))
				}
				st.unpinned = true
			} else if subVal, ok := subOpt.Get(); ok {
				if st.unpinned {
					add(iss.Span, EntryTokenIssuer, nameOpt, reasons.InvalidRequest, dberr.Const("token_issuer conflicts with another entry for the same issuer and audience: an unpinned subject cannot coexist with another entry"))
				} else if _, dup := st.subjects[subVal]; dup {
					sf, _ := iss.Subject.Get()
					add(sf.Span, EntryTokenIssuer, nameOpt, reasons.InvalidRequest, dberr.Const("token_issuer conflicts with another entry for the same issuer, audience, and subject"))
				} else {
					st.subjects[subVal] = struct{}{}
				}
			}
		}

		out.TokenIssuers = append(out.TokenIssuers, ResolvedTokenIssuer{
			Name:      issName,
			Issuer:    issClaim,
			JWKSURL:   jwksURL,
			Audience:  aud,
			Subject:   subOpt,
			Roles:     roles,
			RoleClaim: rcOpt,
			Tenant:    tenOpt,
		})
	}

	if len(diags) > 0 {
		return ResolvedManifest{}, &ValidationError{Diagnostics: diags}
	}
	return out, nil
}
