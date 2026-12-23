package authmanifest

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

func sha256Of(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func TestSecretTextRedactsNestedFormatting(t *testing.T) {
	const needle = "SUPER_SECRET_SENTINEL_VALUE_98765"
	st := NewSecretText(needle)
	if st.String() != "[redacted]" || st.GoString() != "[redacted]" {
		t.Fatalf("String=%q GoString=%q, want [redacted]", st.String(), st.GoString())
	}
	if st != NewSecretText(needle) {
		t.Fatal("equal SecretText values did not compare equal")
	}
	if st == NewSecretText("other") {
		t.Fatal("distinct SecretText values compared equal")
	}
	if st.Raw() != needle || st.Len() != len(needle) {
		t.Fatalf("Raw/Len mismatch: len=%d", st.Len())
	}
	var zero SecretText
	if !zero.IsZero() || zero.Raw() != "" || zero.String() != "[redacted]" {
		t.Fatalf("zero SecretText unexpected state: zero=%v raw=%q str=%q", zero.IsZero(), zero.Raw(), zero.String())
	}

	m := Manifest{
		Version: 1,
		Tokens: []TokenEntry{{
			Span:      Span{Line: 3, Column: 1},
			Name:      StringField{Value: st, Span: Span{Line: 4, Column: 1}},
			Role:      StringField{Value: st, Span: Span{Line: 5, Column: 1}},
			SHA256:    ValueOrEnvField{Value: Literal(st), Span: Span{Line: 6, Column: 1}},
			ExpiresAt: opt.Some(ValueOrEnvField{Value: Literal(st), Span: Span{Line: 7, Column: 1}}),
		}},
	}
	values := []any{
		st,
		opt.Some(st),
		Literal(st),
		m.Tokens[0],
		m,
	}
	for i, val := range values {
		for _, verb := range []string{"%s", "%v", "%+v", "%#v"} {
			formatted := fmt.Sprintf(verb, val)
			if strings.Contains(formatted, needle) {
				t.Fatalf("value[%d] formatted with %s leaked secret bytes: %q", i, verb, formatted)
			}
		}
	}
}

func TestParseEnvVarName(t *testing.T) {
	for _, valid := range []string{"A", "_", "_0", "FOO_BAR_123", "PORTAL_JWT_ISSUER"} {
		ev, err := ParseEnvVarName(valid)
		if err != nil || ev.String() != valid || ev.IdentName() != valid || ev.IsZero() {
			t.Fatalf("ParseEnvVarName(%q) = (%v, %v), want valid", valid, ev, err)
		}
	}
	for _, bad := range []string{"", "0ABC", "lower", "FOO-BAR", "FOO.BAR", "SECRET_BAD$", "A B", "FOO\nBAR"} {
		_, err := ParseEnvVarName(bad)
		if err == nil {
			t.Fatalf("ParseEnvVarName(%q) succeeded, want error", bad)
		}
		if bad != "" && strings.Contains(err.Error(), bad) {
			t.Fatalf("ParseEnvVarName(%q) error leaked input: %q", bad, err.Error())
		}
	}
}

func TestParseLimitsAndStrictTOMLv1(t *testing.T) {
	// Over 16 MiB rejected with SIZE_LIMIT_EXCEEDED.
	over := bytes.Repeat([]byte("#"), MaxManifestBytes+1)
	if _, diags := Parse(over); len(diags) != 1 || diags[0].Reason != reasons.SizeLimitExceeded {
		t.Fatalf("over-limit Parse diags = %+v, want SIZE_LIMIT_EXCEEDED", diags)
	}

	// Exactly 64 token_issuers allowed; 65th rejected with INVALID_VALUE.
	var b64 strings.Builder
	b64.WriteString("version = 1\n")
	for i := range MaxTokenIssuers {
		fmt.Fprintf(&b64, "\n[[token_issuer]]\nname = \"iss_%d\"\nissuer = \"https://idp-%d.example.com\"\njwks_url = \"https://idp-%d.example.com/jwks.json\"\naudience = \"aud-%d\"\nroles = [\"read_all\"]\n", i, i, i, i)
	}
	m, diags := Parse([]byte(b64.String()))
	if len(diags) != 0 || len(m.TokenIssuers) != MaxTokenIssuers {
		t.Fatalf("64 issuers Parse: len=%d diags=%+v", len(m.TokenIssuers), diags)
	}
	fmt.Fprintf(&b64, "\n[[token_issuer]]\nname = \"iss_64\"\nissuer = \"https://idp-64.example.com\"\njwks_url = \"https://idp-64.example.com/jwks.json\"\naudience = \"aud-64\"\nroles = [\"read_all\"]\n")
	if _, diags := Parse([]byte(b64.String())); len(diags) == 0 || diags[0].Reason != reasons.InvalidValue {
		t.Fatalf("65 issuers Parse diags = %+v, want INVALID_VALUE", diags)
	}

	// Empty version = 1 manifest produces empty non-nil slices.
	emptyM, diags := Parse([]byte("version = 1\n"))
	if len(diags) != 0 || emptyM.Tokens == nil || emptyM.TokenIssuers == nil || len(emptyM.Tokens) != 0 || len(emptyM.TokenIssuers) != 0 {
		t.Fatalf("empty manifest = (%+v, %+v)", emptyM, diags)
	}

	// ${VAR} interpolation is NOT performed.
	interp := "version = 1\n[[token_issuer]]\nname = \"i1\"\nissuer = \"${SHOULD_STAY_LITERAL}\"\njwks_url = \"https://a.example.com/k\"\naudience = \"${AUD_LIT}\"\nroles = [\"read_all\"]\n"
	im, diags := Parse([]byte(interp))
	if len(diags) != 0 {
		t.Fatalf("literal ${VAR} Parse failed: %+v", diags)
	}
	issLit := im.TokenIssuers[0].Issuer.Value.Match(ValueOrEnvCases[string]{
		Literal: func(s SecretText) string { return s.Raw() },
		EnvRef:  func(EnvVarName) string { return "" },
	})
	if issLit != "${SHOULD_STAY_LITERAL}" {
		t.Fatalf("issuer = %q, want verbatim ${SHOULD_STAY_LITERAL}", issLit)
	}

	const secret = "LEAK_GUARD_SECRET_XYZ123"
	badCases := map[string]string{
		"missing version":       "[[token]]\nname = \"" + secret + "\"\n",
		"version float":         "version = 1.0\n",
		"version string":        "version = \"1\"\n",
		"version 2":             "version = 2\n",
		"duplicate version":     "version = 1\nversion = 1\n",
		"unknown top key":       "version = 1\n" + secret + " = \"x\"\n",
		"top token array":       "version = 1\ntoken = []\n",
		"table not array table": "version = 1\n[token]\nname = \"a\"\n",
		"unknown array table":   "version = 1\n[[" + secret + "]]\n",
		"dotted header":         "version = 1\n[[token.sub]]\n",
		"invalid toml":          "version = 1\n[[token]]\nsha256 = \"" + secret + "\n",
		"duplicate token key":   "version = 1\n[[token]]\nname = \"a\"\nname = \"" + secret + "\"\nrole = \"read_all\"\nsha256 = \"" + sha256Of("1") + "\"\n",
		"unknown token key":     "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = \"" + sha256Of("1") + "\"\n" + secret + " = \"v\"\n",
		"env in literal name":   "version = 1\n[[token]]\nname = { env = \"A\" }\nrole = \"read_all\"\nsha256 = \"" + sha256Of("1") + "\"\n",
		"env in literal role":   "version = 1\n[[token]]\nname = \"a\"\nrole = { env = \"A\" }\nsha256 = \"" + sha256Of("1") + "\"\n",
		"env in literal roles":  "version = 1\n[[token_issuer]]\nname = \"i\"\nissuer = \"https://a\"\njwks_url = \"https://a/k\"\naudience = \"a\"\nroles = [{ env = \"A\" }]\n",
		"env in tenant_type":    "version = 1\n[[token_issuer]]\nname = \"i\"\nissuer = \"https://a\"\njwks_url = \"https://a/k\"\naudience = \"a\"\nroles = [\"read_all\"]\ntenant_type = { env = \"A\" }\ntenant_claim = \"t\"\n",
		"inline table extra":    "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { env = \"A\", extra = \"" + secret + "\" }\n",
		"inline table bad key":  "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { " + secret + " = \"A\" }\n",
		"inline table empty":    "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = {}\n",
		"inline table newline":  "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = {\n env = \"A\" \n}\n",
		"inline table comma":    "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { env = \"A\", }\n",
		"inline table comment":  "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { env = \"A\" # hi\n}\n",
		"bad env var name":      "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { env = \"bad_" + secret + "\" }\n",
		"toml 1.1 escape x":     "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = \"\\x41" + secret + "\"\n",
		"toml 1.1 escape e":     "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = \"\\e" + secret + "\"\n",
		"invalid utf8":          "version = 1\n# \xff\xfe " + secret + "\n",
	}
	for tc, src := range badCases {
		_, diags := Parse([]byte(src))
		if len(diags) == 0 {
			t.Errorf("%s: Parse succeeded, want diagnostic", tc)
			continue
		}
		for _, d := range diags {
			if d.Span.Line < 1 || d.Span.Column < 1 {
				t.Errorf("%s: invalid span %+v", tc, d.Span)
			}
			if strings.Contains(d.Message.String(), secret) {
				t.Errorf("%s: diagnostic leaked secret: %q", tc, d.Message.String())
			}
			if n, ok := d.Name.Get(); ok && strings.Contains(n.String(), secret) {
				t.Errorf("%s: diagnostic name leaked secret: %q", tc, n.String())
			}
		}
	}
}

func TestValidateStaticAndResolveZeroLeaks(t *testing.T) {
	const secret = "osmia_tok_SUPER_SECRET_NEVER_PRINT_1234567890"
	d1 := sha256Of("tok1")
	d2 := sha256Of("tok2")

	// ValidateStatic rejects bad names without echoing types.ParseName prefix.
	badNameTOML := fmt.Sprintf("version = 1\n[[token]]\nname = %q\nrole = %q\nsha256 = %q\nexpires_at = %q\n",
		secret, secret, secret, secret)
	m, diags := Parse([]byte(badNameTOML))
	if len(diags) != 0 {
		t.Fatalf("Parse failed unexpectedly: %+v", diags)
	}
	vdiags := ValidateStatic(m, opt.None[StaticSchema]())
	if len(vdiags) < 4 {
		t.Fatalf("expected >=4 static diagnostics, got %+v", vdiags)
	}
	for _, d := range vdiags {
		if strings.Contains(d.Message.String(), "SUPER_SECRET") || strings.Contains(d.Message.String(), secret) {
			t.Fatalf("ValidateStatic leaked secret: %q", d.Message.String())
		}
		if d.Name.IsSome() {
			t.Fatalf("invalid token name leaked into Diagnostic.Name: %+v", d.Name)
		}
	}

	// Reserved admin, dup sha256 (literal and env ref), tenant asymmetry, (iss, aud) conflicts.
	conflictTOML := fmt.Sprintf(`version = 1

[[token]]
name = "admin"
role = "admin"
sha256 = %q

[[token]]
name = "t1"
role = "read_all"
sha256 = %q

[[token]]
name = "t2"
role = "read_all"
sha256 = %q

[[token]]
name = "e1"
role = "read_all"
sha256 = { env = "SAME_SHA" }

[[token]]
name = "e2"
role = "read_all"
sha256 = { env = "SAME_SHA" }

[[token_issuer]]
name = "i_asym"
issuer = "https://a.example.com"
jwks_url = "http://evil.example.com/jwks.json"
audience = "aud1"
roles = ["read_all", "read_all"]
tenant_type = "billing.ws_id"

[[token_issuer]]
name = "i_slot1"
issuer = { env = "IDP_ISS" }
jwks_url = "https://b.example.com/jwks.json"
audience = { env = "IDP_AUD" }
roles = ["custom_role"]

[[token_issuer]]
name = "i_slot2"
issuer = { env = "IDP_ISS" }
jwks_url = "https://b.example.com/jwks.json"
audience = { env = "IDP_AUD" }
subject = "svc-1"
roles = ["read_all"]
`, d2, d1, d1)
	cm, diags := Parse([]byte(conflictTOML))
	if len(diags) != 0 {
		t.Fatalf("conflict Parse failed: %+v", diags)
	}
	schema := opt.Some(StaticSchema{
		HasRole:       func(authz.RoleName) bool { return false },
		HasTenantType: func(TenantTypeName) bool { return false },
	})
	cdiags := ValidateStatic(cm, schema)
	var seenReasons []reasons.Error
	for _, d := range cdiags {
		seenReasons = append(seenReasons, d.Reason)
	}
	for _, want := range []reasons.Error{reasons.InvalidRequest, reasons.InvalidValue, reasons.ObjectNotFound} {
		if !slices.Contains(seenReasons, want) {
			t.Fatalf("ValidateStatic reasons %v missing %v (diags=%+v)", seenReasons, want, cdiags)
		}
	}

	// Built-in tenant_type rejected with INVALID_REQUEST.
	builtinTT := "version = 1\n[[token_issuer]]\nname = \"i1\"\nissuer = \"https://a.example.com\"\njwks_url = \"https://a.example.com/k\"\naudience = \"a\"\nroles = [\"read_all\"]\ntenant_type = \"string\"\ntenant_claim = \"t\"\n"
	bm, diags := Parse([]byte(builtinTT))
	if len(diags) != 0 {
		t.Fatalf("builtinTT Parse failed: %+v", diags)
	}
	bdiags := ValidateStatic(bm, opt.None[StaticSchema]())
	if len(bdiags) != 1 || bdiags[0].Reason != reasons.InvalidRequest {
		t.Fatalf("builtin tenant_type diags = %+v, want INVALID_REQUEST", bdiags)
	}

	// Resolve: missing and empty env return *MissingEnvError with only var name.
	envTOML := `version = 1
[[token]]
name = "t_env"
role = "read_all"
sha256 = { env = "TOK_SHA" }
expires_at = { env = "TOK_EXP" }
[[token_issuer]]
name = "i_env"
issuer = { env = "ISS_URL" }
jwks_url = { env = "JWKS_URL" }
audience = { env = "AUD_VAL" }
subject = { env = "SUB_VAL" }
roles = ["z_role", "a_role"]
role_claim = { env = "ROLE_CLM" }
tenant_type = "ws_id"
tenant_claim = { env = "TEN_CLM" }
`
	em, diags := Parse([]byte(envTOML))
	if len(diags) != 0 {
		t.Fatalf("envTOML Parse failed: %+v", diags)
	}
	if _, err := Resolve(em, func(string) (string, bool) { return "", false }); err == nil {
		t.Fatal("Resolve with missing env succeeded")
	} else if me, ok := errors.AsType[*MissingEnvError](err); !ok || me.Var.String() != "TOK_SHA" {
		t.Fatalf("Resolve missing env = %T %v, want *MissingEnvError{TOK_SHA}", err, err)
	}
	if _, err := Resolve(em, func(k string) (string, bool) {
		if k == "TOK_SHA" {
			return "", true
		}
		return d1, true
	}); err == nil {
		t.Fatal("Resolve with empty env succeeded")
	} else if me, ok := errors.AsType[*MissingEnvError](err); !ok || me.Var.String() != "TOK_SHA" {
		t.Fatalf("Resolve empty env = %T %v, want *MissingEnvError{TOK_SHA}", err, err)
	}

	// Resolve: invalid resolved env values never leak bytes.
	badEnv := map[string]string{
		"TOK_SHA":  secret,
		"TOK_EXP":  secret,
		"ISS_URL":  "https://idp.example.com",
		"JWKS_URL": "http://" + secret + ".example.com/jwks",
		"AUD_VAL":  "aud",
		"SUB_VAL":  strings.Repeat("x", authz.SubjectMaxBytes+1),
		"ROLE_CLM": "roles",
		"TEN_CLM":  "ws",
	}
	_, err := Resolve(em, func(k string) (string, bool) { v, ok := badEnv[k]; return v, ok })
	verr, ok := errors.AsType[*ValidationError](err)
	if !ok || len(verr.Diagnostics) < 4 {
		t.Fatalf("Resolve bad env = (%T, %v), want >=4 ValidationError diagnostics", err, err)
	}
	for _, d := range verr.Diagnostics {
		if strings.Contains(d.Message.String(), secret) || strings.Contains(d.Message.String(), "SUPER_SECRET") || strings.Contains(d.Message.String(), strings.Repeat("x", 64)) {
			t.Fatalf("Resolve leaked secret env value: %q", d.Message.String())
		}
	}

	// Resolve: valid env produces sorted roles and qualified public.ws_id.
	goodEnv := map[string]string{
		"TOK_SHA":  d1,
		"TOK_EXP":  "2027-03-31T09:00:00+09:00",
		"ISS_URL":  "https://idp.example.com",
		"JWKS_URL": "http://127.0.0.1:8080/jwks.json",
		"AUD_VAL":  "aud",
		"SUB_VAL":  "svc-1",
		"ROLE_CLM": "roles",
		"TEN_CLM":  "ws",
	}
	rm, err := Resolve(em, func(k string) (string, bool) { v, ok := goodEnv[k]; return v, ok })
	if err != nil {
		t.Fatalf("Resolve valid failed: %v", err)
	}
	if len(rm.TokenIssuers[0].Roles) != 2 || rm.TokenIssuers[0].Roles[0].String() != "a_role" || rm.TokenIssuers[0].Roles[1].String() != "z_role" {
		t.Fatalf("resolved roles = %v, want [a_role z_role]", rm.TokenIssuers[0].Roles)
	}
	ten, ok := rm.TokenIssuers[0].Tenant.Get()
	if !ok || ten.Type.QualifiedName() != "public.ws_id" {
		t.Fatalf("resolved tenant = (%+v, %v), want public.ws_id", ten, ok)
	}
}

func TestPlanSyncCyclesAdminAndOrdering(t *testing.T) {
	mustTok := func(name, role, hexSum string, exp opt.Val[time.Time]) LiveToken {
		t.Helper()
		lt, err := ParseLiveToken(name, role, hexSum, exp)
		if err != nil {
			t.Fatal(err)
		}
		return lt
	}
	mustResTok := func(name, role, hexSum string, exp opt.Val[string]) ResolvedToken {
		t.Helper()
		n, err := authz.ParseTokenName(name)
		if err != nil {
			t.Fatal(err)
		}
		r, err := authz.ParseRoleName(role)
		if err != nil {
			t.Fatal(err)
		}
		lt, err := ParseLiveToken(name, role, hexSum, opt.None[time.Time]())
		if err != nil {
			t.Fatal(err)
		}
		var expOpt opt.Val[timeval.Timestamp]
		if s, ok := exp.Get(); ok {
			ts, err := timeval.ParseTimestamp(s)
			if err != nil {
				t.Fatal(err)
			}
			expOpt = opt.Some(ts)
		}
		return ResolvedToken{Name: n, Role: r, Digest: lt.Digest, ExpiresAt: expOpt}
	}
	mustIss := func(name, iss, jwks, aud string, sub opt.Val[string], roles []string, rc, tt, tc opt.Val[string]) LiveTokenIssuer {
		t.Helper()
		li, err := ParseLiveTokenIssuer(name, iss, jwks, aud, sub, roles, rc, tt, tc)
		if err != nil {
			t.Fatal(err)
		}
		return li
	}
	toResIss := func(li LiveTokenIssuer) ResolvedTokenIssuer {
		return ResolvedTokenIssuer(li)
	}

	// Admin digest intentionally collides with the first park candidate to prove
	// PlanSync skips it and selects the next unused digest.
	park0 := sha256Of("osmia-auth-sync-park-token:0")
	d1, d2, d3 := sha256Of("d1"), sha256Of("d2"), sha256Of("d3")
	utcExp := time.Date(2027, 3, 31, 0, 0, 0, 0, time.UTC)

	liveTokens := []LiveToken{
		mustTok("admin", "admin", park0, opt.None[time.Time]()),
		mustTok("same_tok", "read_all", d3, opt.Some(utcExp)),
		mustTok("a", "read_all", d1, opt.None[time.Time]()),
		mustTok("b", "read_all", d2, opt.None[time.Time]()),
		mustTok("drop_tok", "read_all", sha256Of("drop"), opt.None[time.Time]()),
	}
	targetTokens := []ResolvedToken{
		mustResTok("same_tok", "read_all", d3, opt.Some("2027-03-31T09:00:00+09:00")),
		mustResTok("a", "monitor", d2, opt.None[string]()),
		mustResTok("b", "read_all", d1, opt.None[string]()),
		mustResTok("new_tok", "read_all", sha256Of("new"), opt.None[string]()),
	}

	// Issuers:
	// - same_iss: normalized roles + public.ws_id -> unchanged
	// - re_iss: FOR issuer changed -> DROP in phase 1, CREATE in phase 3
	// - ia/ib: same (issuer, audience) swapping subject -> parking ALTER preserving jwks_url
	// - u0: unpinned swapping with pinned p1, p2 (1-to-2 swap)
	liveIssuers := []LiveTokenIssuer{
		mustIss("same_iss", "https://s.example.com", "https://s.example.com/k", "s", opt.None[string](), []string{"read_all", "monitor"}, opt.None[string](), opt.Some("public.ws_id"), opt.Some("ws")),
		mustIss("drop_iss", "https://d.example.com", "https://d.example.com/k", "d", opt.None[string](), []string{"read_all"}, opt.None[string](), opt.None[string](), opt.None[string]()),
		mustIss("re_iss", "https://old.example.com", "https://r.example.com/k", "r", opt.None[string](), []string{"read_all"}, opt.None[string](), opt.None[string](), opt.None[string]()),
		mustIss("ia", "https://swap.example.com", "https://swap.example.com/k", "aud", opt.Some("sub1"), []string{"read_all"}, opt.None[string](), opt.None[string](), opt.None[string]()),
		mustIss("ib", "https://swap.example.com", "https://swap.example.com/k", "aud", opt.Some("sub2"), []string{"read_all"}, opt.None[string](), opt.None[string](), opt.None[string]()),
		mustIss("u0", "https://m.example.com", "https://m.example.com/k", "aud1", opt.None[string](), []string{"read_all"}, opt.None[string](), opt.None[string](), opt.None[string]()),
		mustIss("p1", "https://m.example.com", "https://m.example.com/k", "aud2", opt.Some("s1"), []string{"read_all"}, opt.None[string](), opt.None[string](), opt.None[string]()),
		mustIss("p2", "https://m.example.com", "https://m.example.com/k", "aud2", opt.Some("s2"), []string{"read_all"}, opt.None[string](), opt.None[string](), opt.None[string]()),
	}
	targetIssuers := []ResolvedTokenIssuer{
		toResIss(mustIss("same_iss", "https://s.example.com", "https://s.example.com/k", "s", opt.None[string](), []string{"monitor", "read_all"}, opt.None[string](), opt.Some("ws_id"), opt.Some("ws"))),
		toResIss(mustIss("re_iss", "https://new.example.com", "https://r.example.com/k", "r", opt.None[string](), []string{"read_all"}, opt.None[string](), opt.None[string](), opt.None[string]())),
		toResIss(mustIss("ia", "https://swap.example.com", "https://swap.example.com/k", "aud", opt.Some("sub2"), []string{"read_all"}, opt.None[string](), opt.None[string](), opt.None[string]())),
		toResIss(mustIss("ib", "https://swap.example.com", "https://swap.example.com/k", "aud", opt.Some("sub1"), []string{"read_all"}, opt.None[string](), opt.None[string](), opt.None[string]())),
		toResIss(mustIss("u0", "https://m.example.com", "https://m.example.com/k", "aud2", opt.None[string](), []string{"read_all"}, opt.None[string](), opt.None[string](), opt.None[string]())),
		toResIss(mustIss("p1", "https://m.example.com", "https://m.example.com/k", "aud1", opt.Some("s1"), []string{"read_all"}, opt.None[string](), opt.None[string](), opt.None[string]())),
		toResIss(mustIss("p2", "https://m.example.com", "https://m.example.com/k", "aud1", opt.Some("s2"), []string{"read_all"}, opt.None[string](), opt.None[string](), opt.None[string]())),
		toResIss(mustIss("new_iss", "https://n.example.com", "https://n.example.com/k", "n'aud", opt.Some("o'sub"), []string{"read_all"}, opt.None[string](), opt.None[string](), opt.None[string]())),
	}

	plan := PlanSync(ResolvedManifest{Tokens: targetTokens, TokenIssuers: targetIssuers}, liveTokens, liveIssuers)

	if !slices.Equal(plan.Tokens.Created, []string{"new_tok"}) ||
		!slices.Equal(plan.Tokens.Updated, []string{"a", "b"}) ||
		!slices.Equal(plan.Tokens.Dropped, []string{"drop_tok"}) ||
		!slices.Equal(plan.Tokens.Unchanged, []string{"same_tok"}) {
		t.Fatalf("unexpected token buckets: %+v", plan.Tokens)
	}
	if !slices.Equal(plan.TokenIssuers.Created, []string{"new_iss"}) ||
		!slices.Equal(plan.TokenIssuers.Updated, []string{"ia", "ib", "p1", "p2", "re_iss", "u0"}) ||
		!slices.Equal(plan.TokenIssuers.Dropped, []string{"drop_iss"}) ||
		!slices.Equal(plan.TokenIssuers.Unchanged, []string{"same_iss"}) {
		t.Fatalf("unexpected issuer buckets: %+v", plan.TokenIssuers)
	}

	// Verify phase ordering: DROP < ALTER < CREATE.
	phase := 0
	for _, stmt := range plan.Statements {
		var p int
		switch {
		case strings.HasPrefix(stmt, "DROP "):
			p = 1
		case strings.HasPrefix(stmt, "ALTER "):
			p = 2
		case strings.HasPrefix(stmt, "CREATE "):
			p = 3
		default:
			t.Fatalf("unexpected statement: %s", stmt)
		}
		if p < phase {
			t.Fatalf("statement out of phase order: %v", plan.Statements)
		}
		phase = p
		if strings.Contains(stmt, `"admin"`) {
			t.Fatalf("statement touched reserved admin token: %s", stmt)
		}
		if strings.HasPrefix(stmt, "ALTER TOKEN ") && strings.Contains(stmt, park0) {
			t.Fatalf("parking ALTER collided with admin digest park0: %s", stmt)
		}
		if strings.HasPrefix(stmt, "ALTER TOKEN ISSUER ") && strings.Contains(stmt, "jwks_url") {
			t.Fatalf("unchanged jwks_url was included in ALTER TOKEN ISSUER: %s", stmt)
		}
	}
	// Single-quote escaping on new_iss.
	joined := strings.Join(plan.Statements, "\n")
	if !strings.Contains(joined, "audience = 'n''aud'") || !strings.Contains(joined, "subject = 'o''sub'") {
		t.Fatalf("single quotes not escaped in CREATE TOKEN ISSUER:\n%s", joined)
	}
	// Ensure FOR-changed issuer dropped in phase 1 and recreated in phase 3.
	dropIdx := slices.Index(plan.Statements, `DROP TOKEN ISSUER "re_iss"`)
	createIdx := -1
	for i, s := range plan.Statements {
		if strings.HasPrefix(s, `CREATE TOKEN ISSUER "re_iss" FOR 'https://new.example.com'`) {
			createIdx = i
		}
	}
	if dropIdx < 0 || createIdx < 0 || dropIdx >= createIdx {
		t.Fatalf("re_iss DROP/CREATE missing or misordered: %v", plan.Statements)
	}

	// Simulate acyclic handoff + no-op.
	noop := PlanSync(ResolvedManifest{
		Tokens:       []ResolvedToken{mustResTok("same_tok", "read_all", d3, opt.Some("2027-03-31T09:00:00+09:00"))},
		TokenIssuers: []ResolvedTokenIssuer{},
	}, []LiveToken{
		mustTok("admin", "admin", park0, opt.None[time.Time]()),
		mustTok("same_tok", "read_all", d3, opt.Some(utcExp)),
	}, nil)
	if len(noop.Statements) != 0 || noop.Tokens.Created == nil || noop.TokenIssuers.Dropped == nil {
		t.Fatalf("expected 0-statement no-op with non-nil slices, got %+v", noop)
	}

	// Acyclic chain a -> b -> c requires 0 parking ALTERs (3 ALTERs total).
	chainPlan := PlanSync(ResolvedManifest{
		Tokens: []ResolvedToken{
			mustResTok("a", "read_all", d2, opt.None[string]()),
			mustResTok("b", "read_all", d3, opt.None[string]()),
			mustResTok("c", "read_all", sha256Of("d4"), opt.None[string]()),
		},
	}, []LiveToken{
		mustTok("a", "read_all", d1, opt.None[time.Time]()),
		mustTok("b", "read_all", d2, opt.None[time.Time]()),
		mustTok("c", "read_all", d3, opt.None[time.Time]()),
	}, nil)
	if len(chainPlan.Statements) != 3 {
		t.Fatalf("acyclic chain emitted %d statements, want 3: %v", len(chainPlan.Statements), chainPlan.Statements)
	}
	if !strings.HasPrefix(chainPlan.Statements[0], `ALTER TOKEN "c"`) ||
		!strings.HasPrefix(chainPlan.Statements[1], `ALTER TOKEN "b"`) ||
		!strings.HasPrefix(chainPlan.Statements[2], `ALTER TOKEN "a"`) {
		t.Fatalf("acyclic chain order = %v, want c then b then a", chainPlan.Statements)
	}
}
