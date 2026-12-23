package authmanifest

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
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
	resolveField := func(f ValueOrEnvField) (opt.Val[SecretText], error) {
		if !f.Value.Valid() {
			return opt.None[SecretText](), nil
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
		if err != nil {
			return opt.None[SecretText](), err
		}
		return opt.Some(out), nil
	}

	var diags []Diagnostic
	add := func(span Span, kind EntryKind, name opt.Val[types.ValidName], reason reasons.Error, msg dberr.Msg) {
		diags = append(diags, Diagnostic{Span: span, Kind: kind, Name: name, Reason: reason, Message: msg})
	}
	validateManifestHeader(m, add)

	out := ResolvedManifest{
		Tokens:       make([]ResolvedToken, 0, len(m.Tokens)),
		TokenIssuers: make([]ResolvedTokenIssuer, 0, len(m.TokenIssuers)),
	}
	noSchema := opt.None[StaticSchema]()
	seenTokenNames := map[string]struct{}{}
	seenDigests := map[authz.TokenDigest]struct{}{}

	for _, tok := range m.Tokens {
		shaOpt, err := resolveField(tok.SHA256)
		if err != nil {
			return ResolvedManifest{}, err
		}
		var expValOpt opt.Val[SecretText]
		if ef, ok := tok.ExpiresAt.Get(); ok {
			expValOpt, err = resolveField(ef)
			if err != nil {
				return ResolvedManifest{}, err
			}
		}

		tokName, nameOpt := validateTokenName(tok.Name, seenTokenNames, add)
		tokRole, _ := validateTokenRole(tok.Role, nameOpt, noSchema, add)

		var digest authz.TokenDigest
		if shaText, ok := shaOpt.Get(); !ok {
			add(tok.SHA256.Span, EntryToken, nameOpt, reasons.InvalidValue, dberr.Const("sha256 is missing"))
		} else if d, ok := validateTokenDigestText(shaText.Raw(), tok.SHA256.Span, nameOpt, add); ok {
			if _, dup := seenDigests[d]; dup {
				add(tok.SHA256.Span, EntryToken, nameOpt, reasons.InvalidRequest, dberr.Const("duplicate sha256 digest in auth manifest"))
			} else {
				seenDigests[d] = struct{}{}
				digest = d
			}
		}

		var expOpt opt.Val[timeval.Timestamp]
		if ef, ok := tok.ExpiresAt.Get(); ok {
			if expText, ok := expValOpt.Get(); !ok {
				add(ef.Span, EntryToken, nameOpt, reasons.InvalidValue, dberr.Const("key expires_at is missing"))
			} else if ts, ok := validateTimestampText(expText.Raw(), ef.Span, nameOpt, add); ok {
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
	excl := newIssuerExclusivity[authz.IssuerClaim, authz.Audience, authz.Subject]()

	for _, iss := range m.TokenIssuers {
		issValOpt, err := resolveField(iss.Issuer)
		if err != nil {
			return ResolvedManifest{}, err
		}
		jwksValOpt, err := resolveField(iss.JWKSURL)
		if err != nil {
			return ResolvedManifest{}, err
		}
		audValOpt, err := resolveField(iss.Audience)
		if err != nil {
			return ResolvedManifest{}, err
		}
		var subValOpt opt.Val[SecretText]
		if sf, ok := iss.Subject.Get(); ok {
			subValOpt, err = resolveField(sf)
			if err != nil {
				return ResolvedManifest{}, err
			}
		}
		var rcValOpt opt.Val[SecretText]
		if rcf, ok := iss.RoleClaim.Get(); ok {
			rcValOpt, err = resolveField(rcf)
			if err != nil {
				return ResolvedManifest{}, err
			}
		}
		var tcValOpt opt.Val[SecretText]
		if tcf, ok := iss.TenantClaim.Get(); ok {
			tcValOpt, err = resolveField(tcf)
			if err != nil {
				return ResolvedManifest{}, err
			}
		}

		issName, nameOpt := validateIssuerName(iss.Name, seenIssuerNames, add)
		roles := validateIssuerRoles(iss.Roles, nameOpt, noSchema, add)

		var issClaim authz.IssuerClaim
		if issText, ok := issValOpt.Get(); !ok {
			add(iss.Issuer.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("key issuer is missing"))
		} else if c, ok := validateIssuerClaimText(issText.Raw(), iss.Issuer.Span, nameOpt, add); ok {
			issClaim = c
		}

		var jwksURL authz.JWKSURL
		if jwksText, ok := jwksValOpt.Get(); !ok {
			add(iss.JWKSURL.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("key jwks_url is missing"))
		} else if u, ok := validateJWKSURLText(jwksText.Raw(), iss.JWKSURL.Span, nameOpt, add); ok {
			jwksURL = u
		}

		var aud authz.Audience
		if audText, ok := audValOpt.Get(); !ok {
			add(iss.Audience.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("key audience is missing"))
		} else if a, ok := validateAudienceText(audText.Raw(), iss.Audience.Span, nameOpt, add); ok {
			aud = a
		}

		var (
			subOpt  opt.Val[authz.Subject]
			subSpan Span
		)
		if sf, ok := iss.Subject.Get(); ok {
			subSpan = sf.Span
			if subText, ok := subValOpt.Get(); !ok {
				add(sf.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("key subject is missing"))
			} else if s, ok := validateSubjectText(subText.Raw(), sf.Span, nameOpt, add); ok {
				subOpt = opt.Some(s)
			}
		}

		var rcOpt opt.Val[authz.ClaimKey]
		if rcf, ok := iss.RoleClaim.Get(); ok {
			if rcText, ok := rcValOpt.Get(); !ok {
				add(rcf.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("key role_claim is missing"))
			} else if rc, ok := validateClaimKeyText(rcText.Raw(), rcf.Span, nameOpt, dberr.Const("role_claim"), add); ok {
				rcOpt = opt.Some(rc)
			}
		}

		var tenOpt opt.Val[TenantBinding]
		if checkTenantSymmetry(iss.Span, iss.TenantType.IsSome(), iss.TenantClaim.IsSome(), nameOpt, add) {
			if ttf, ok := iss.TenantType.Get(); ok {
				tcf, _ := iss.TenantClaim.Get()
				tt, ttOK := validateTenantTypeField(ttf, nameOpt, noSchema, add)
				var (
					tc   authz.ClaimKey
					tcOK bool
				)
				if tcText, ok := tcValOpt.Get(); !ok {
					add(tcf.Span, EntryTokenIssuer, nameOpt, reasons.InvalidValue, dberr.Const("key tenant_claim is missing"))
				} else {
					tc, tcOK = validateClaimKeyText(tcText.Raw(), tcf.Span, nameOpt, dberr.Const("tenant_claim"), add)
				}
				if ttOK && tcOK {
					tenOpt = opt.Some(TenantBinding{Type: tt, Claim: tc})
				}
			}
		}

		if !issClaim.IsZero() && !aud.IsZero() && (!iss.Subject.IsSome() || subOpt.IsSome()) {
			excl.check(issClaim, aud, subOpt, iss.Span, subSpan, nameOpt, add)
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
