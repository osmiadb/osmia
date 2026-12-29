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

func rawStatements(stmts []SecretText) []string {
	out := make([]string, len(stmts))
	for i, s := range stmts {
		out[i] = s.Raw()
	}
	return out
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
	if st.Raw() != needle {
		t.Fatalf("Raw mismatch")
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

func TestValueOrEnvMapKeyDistinctAndRedacted(t *testing.T) {
	evA, err := ParseEnvVarName("A")
	if err != nil {
		t.Fatal(err)
	}
	const secret = "SECRET_VALUE_OR_ENV_KEY_77"
	litA := Literal(NewSecretText("A"))
	refA := EnvRef(evA)
	if litA == refA {
		t.Fatal("Literal(\"A\") and EnvRef(\"A\") compared equal")
	}
	m := map[ValueOrEnv]int{
		litA: 1,
		refA: 2,
	}
	if len(m) != 2 || m[litA] != 1 || m[refA] != 2 {
		t.Fatalf("map[ValueOrEnv] failed to keep Literal and EnvRef distinct: %+v", m)
	}
	litSecret := Literal(NewSecretText(secret))
	for _, verb := range []string{"%s", "%v", "%+v", "%#v"} {
		if formatted := fmt.Sprintf(verb, litSecret); strings.Contains(formatted, secret) {
			t.Fatalf("ValueOrEnv formatted with %s leaked secret: %q", verb, formatted)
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

	// Multiline strings inside inline tables are valid TOML v1.0.0.
	for name, src := range map[string]string{
		"basic multiline LF":     "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { env = \"\"\"\nA\"\"\" }\n",
		"basic multiline CRLF":   "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { env = \"\"\"\r\nA\"\"\" }\n",
		"literal multiline LF":   "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { env = '''\nA''' }\n",
		"literal multiline CRLF": "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { env = '''\r\nA''' }\n",
	} {
		mm, diags := Parse([]byte(src))
		if len(diags) != 0 || len(mm.Tokens) != 1 {
			t.Errorf("%s: Parse failed: diags=%+v", name, diags)
			continue
		}
		gotEnv := mm.Tokens[0].SHA256.Value.Match(ValueOrEnvCases[string]{
			Literal: func(SecretText) string { return "" },
			EnvRef:  func(ev EnvVarName) string { return ev.String() },
		})
		if gotEnv != "A" {
			t.Errorf("%s: got env %q, want A", name, gotEnv)
		}
	}
	if end, ok := skipBasicString([]byte(`"""a""""}`), 0); !ok || end != 8 {
		t.Errorf("skipBasicString 4 closing quotes = (%d, %v), want (8, true)", end, ok)
	}
	if end, ok := skipLiteralString([]byte(`'''a''''}`), 0); !ok || end != 8 {
		t.Errorf("skipLiteralString 4 closing quotes = (%d, %v), want (8, true)", end, ok)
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
		"inline table after ml": "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { env = \"\"\"\nA\"\"\"\n}\n",
		"inline table sl nl":    "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { env = \"\nA\" }\n",
		"inline table comma":    "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { env = \"A\", }\n",
		"inline table comment":  "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { env = \"A\" # hi\n}\n",
		"bad env var name":      "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { env = \"bad_" + secret + "\" }\n",
		"toml 1.1 escape x":     "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = \"\\x41" + secret + "\"\n",
		"toml 1.1 escape e":     "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = \"\\e" + secret + "\"\n",
		"toml 1.1 ml escape x":  "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { env = \"\"\"\n\\x41\"\"\" }\n",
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

	// TOML v1.1 escapes in quoted keys must be rejected specifically as disallowed escapes.
	for tc, src := range map[string]string{
		"top-level key x":    "\"versio\\x6e\" = 1\n",
		"top-level key e":    "version = 1\n\"\\e\" = 1\n",
		"header key x":       "version = 1\n[[\"toke\\x6e\"]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = \"" + sha256Of("1") + "\"\n",
		"header key e":       "version = 1\n[[\"tok\\e\"]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = \"" + sha256Of("1") + "\"\n",
		"table entry key x":  "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\n\"sha\\x3256\" = \"" + sha256Of("1") + "\"\n",
		"table entry key e":  "version = 1\n[[token]]\nname = \"a\"\n\"rol\\e\" = \"read_all\"\nsha256 = \"" + sha256Of("1") + "\"\n",
		"inline table key x": "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { \"\\x65nv\" = \"A\" }\n",
		"inline table key e": "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { \"\\env\" = \"A\" }\n",
		"dotted entry key x": "version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = \"" + sha256Of("1") + "\"\na.\"\\x62\" = \"c\"\n",
	} {
		_, diags := Parse([]byte(src))
		found := false
		for _, d := range diags {
			if strings.Contains(d.Message.String(), "escape sequence not permitted in TOML v1.0.0") {
				found = true
			}
		}
		if !found {
			t.Errorf("%s: diags=%+v, want TOML v1.0.0 escape rejection", tc, diags)
		}
	}

	// Array value diagnostics carry exact KeyValue (Line, Column), not 1:1.
	arrSrc := strings.Join([]string{
		"version = 1",
		"[[token_issuer]]",
		`name = "i1"`,
		`issuer = "https://idp.example.com"`,
		`jwks_url = "https://idp.example.com/jwks.json"`,
		`audience = "aud"`,
		"roles = []",
		"subject = [1]",
		"",
	}, "\n")
	_, arrDiags := Parse([]byte(arrSrc))
	if len(arrDiags) != 1 || arrDiags[0].Span != (Span{Line: 8, Column: 1}) {
		t.Fatalf("subject = [1] diags = %+v, want single diagnostic at 8:1", arrDiags)
	}

	rolesEmptySrc := strings.Join([]string{
		"version = 1",
		"[[token_issuer]]",
		`name = "i1"`,
		`issuer = "https://idp.example.com"`,
		`jwks_url = "https://idp.example.com/jwks.json"`,
		`audience = "aud"`,
		"roles = []",
		"",
	}, "\n")
	rm, parseDiags := Parse([]byte(rolesEmptySrc))
	if len(parseDiags) != 0 {
		t.Fatalf("roles = [] Parse failed: %+v", parseDiags)
	}
	vdiags := ValidateStatic(rm, opt.None[StaticSchema]())
	if len(vdiags) != 1 || vdiags[0].Span != (Span{Line: 7, Column: 1}) {
		t.Fatalf("roles = [] ValidateStatic diags = %+v, want single diagnostic at 7:1", vdiags)
	}

	nestedArrSrc := strings.Join([]string{
		"version = 1",
		"[[token_issuer]]",
		`name = "i1"`,
		`issuer = "https://idp.example.com"`,
		`jwks_url = "https://idp.example.com/jwks.json"`,
		`audience = "aud"`,
		"roles = [[]]",
		"",
	}, "\n")
	_, nestedDiags := Parse([]byte(nestedArrSrc))
	if len(nestedDiags) != 1 || nestedDiags[0].Span != (Span{Line: 7, Column: 1}) {
		t.Fatalf("roles = [[]] diags = %+v, want single diagnostic at 7:1", nestedDiags)
	}

	elemSpanSrc := strings.Join([]string{
		"version = 1",
		"[[token_issuer]]",
		`name = "i1"`,
		`issuer = "https://idp.example.com"`,
		`jwks_url = "https://idp.example.com/jwks.json"`,
		`audience = "aud"`,
		"roles = [1]",
		"",
	}, "\n")
	_, elemDiags := Parse([]byte(elemSpanSrc))
	if len(elemDiags) != 1 || elemDiags[0].Span != (Span{Line: 7, Column: 10}) {
		t.Fatalf("roles = [1] diags = %+v, want single diagnostic at 7:10", elemDiags)
	}
}

func TestHeaderSpansBelowLineOne(t *testing.T) {
	t.Run("missing required key", func(t *testing.T) {
		src := strings.Join([]string{
			"version = 1",
			"",
			"  [[ token ]]",
			`name = "a"`,
			`role = "read_all"`,
			"",
		}, "\n")
		_, diags := Parse([]byte(src))
		want := Span{Line: 3, Column: 3}
		if len(diags) != 1 || diags[0].Span != want || !strings.Contains(diags[0].Message.String(), "missing required key sha256") {
			t.Fatalf("diags = %+v, want missing required key sha256 at %+v", diags, want)
		}
	})

	t.Run("unknown header", func(t *testing.T) {
		src := strings.Join([]string{
			"version = 1",
			"",
			"  [[zzz]]",
			"",
		}, "\n")
		_, diags := Parse([]byte(src))
		want := Span{Line: 3, Column: 3}
		if len(diags) != 1 || diags[0].Span != want || !strings.Contains(diags[0].Message.String(), "unknown array-of-tables header") {
			t.Fatalf("diags = %+v, want unknown header at %+v", diags, want)
		}
	})

	t.Run("dotted header", func(t *testing.T) {
		src := strings.Join([]string{
			"version = 1",
			"",
			"[[token.sub]]",
			"",
		}, "\n")
		_, diags := Parse([]byte(src))
		want := Span{Line: 3, Column: 1}
		if len(diags) != 1 || diags[0].Span != want || !strings.Contains(diags[0].Message.String(), "dotted array-of-tables headers") {
			t.Fatalf("diags = %+v, want dotted header at %+v", diags, want)
		}
	})

	t.Run("table header", func(t *testing.T) {
		src := strings.Join([]string{
			"version = 1",
			"",
			"  [token]",
			`name = "a"`,
			"",
		}, "\n")
		_, diags := Parse([]byte(src))
		want := Span{Line: 3, Column: 3}
		if len(diags) != 1 || diags[0].Span != want || !strings.Contains(diags[0].Message.String(), "tables are not allowed") {
			t.Fatalf("diags = %+v, want table diagnostic at %+v", diags, want)
		}
	})

	t.Run("tenant asymmetry", func(t *testing.T) {
		src := strings.Join([]string{
			"version = 1",
			"",
			"[[token_issuer]]",
			`name = "i_asym"`,
			`issuer = "https://idp.example.com"`,
			`jwks_url = "https://idp.example.com/jwks.json"`,
			`audience = "aud"`,
			`roles = ["read_all"]`,
			`tenant_type = "ws_id"`,
			"",
		}, "\n")
		m, pdiags := Parse([]byte(src))
		if len(pdiags) != 0 {
			t.Fatalf("Parse failed: %+v", pdiags)
		}
		want := Span{Line: 3, Column: 1}
		if m.TokenIssuers[0].Span != want {
			t.Fatalf("TokenIssuers[0].Span = %+v, want %+v", m.TokenIssuers[0].Span, want)
		}
		vdiags := ValidateStatic(m, opt.None[StaticSchema]())
		if len(vdiags) != 1 || vdiags[0].Span != want || !strings.Contains(vdiags[0].Message.String(), "tenant_type and tenant_claim") {
			t.Fatalf("ValidateStatic diags = %+v, want tenant asymmetry at %+v", vdiags, want)
		}
	})

	t.Run("issuer audience unpinned conflict", func(t *testing.T) {
		src := strings.Join([]string{
			"version = 1",
			"",
			"[[token_issuer]]",
			`name = "i1"`,
			`issuer = "https://idp.example.com"`,
			`jwks_url = "https://idp.example.com/jwks.json"`,
			`audience = "aud"`,
			`roles = ["read_all"]`,
			"",
			"[[token_issuer]]",
			`name = "i2"`,
			`issuer = "https://idp.example.com"`,
			`jwks_url = "https://idp.example.com/jwks.json"`,
			`audience = "aud"`,
			`subject = "svc-1"`,
			`roles = ["read_all"]`,
			"",
		}, "\n")
		m, pdiags := Parse([]byte(src))
		if len(pdiags) != 0 {
			t.Fatalf("Parse failed: %+v", pdiags)
		}
		want := Span{Line: 10, Column: 1}
		if m.TokenIssuers[1].Span != want {
			t.Fatalf("TokenIssuers[1].Span = %+v, want %+v", m.TokenIssuers[1].Span, want)
		}
		vdiags := ValidateStatic(m, opt.None[StaticSchema]())
		if len(vdiags) != 1 || vdiags[0].Span != want || !strings.Contains(vdiags[0].Message.String(), "unpinned subject cannot coexist") {
			t.Fatalf("ValidateStatic diags = %+v, want unpinned conflict at %+v", vdiags, want)
		}
	})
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
	var seenMsgs []string
	for _, d := range cdiags {
		seenReasons = append(seenReasons, d.Reason)
		seenMsgs = append(seenMsgs, d.Message.String())
	}
	for _, want := range []reasons.Error{reasons.InvalidRequest, reasons.InvalidValue, reasons.ObjectNotFound} {
		if !slices.Contains(seenReasons, want) {
			t.Fatalf("ValidateStatic reasons %v missing %v (diags=%+v)", seenReasons, want, cdiags)
		}
	}
	if !slices.Contains(seenMsgs, "duplicate sha256 env reference in auth manifest") {
		t.Fatalf("ValidateStatic missing duplicate env ref diagnostic: %v", seenMsgs)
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
	if _, err := ParseTenantTypeName(secret); err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("ParseTenantTypeName leaked secret or succeeded: %v", err)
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

	// ValidateStatic and Resolve emit identical diagnostic messages.
	emptyFieldTOML := `version = 1
[[token_issuer]]
name = "i1"
issuer = ""
jwks_url = "https://idp.example.com/jwks.json"
audience = ""
roles = ["read_all"]
role_claim = ""
tenant_type = "ws_id"
tenant_claim = ""
`
	efm, diags := Parse([]byte(emptyFieldTOML))
	if len(diags) != 0 {
		t.Fatalf("emptyFieldTOML Parse failed: %+v", diags)
	}
	staticDiags := ValidateStatic(efm, opt.None[StaticSchema]())
	_, resErr := Resolve(efm, nil)
	resVErr, ok := errors.AsType[*ValidationError](resErr)
	if !ok || len(staticDiags) != len(resVErr.Diagnostics) {
		t.Fatalf("static/resolve diag mismatch: static=%+v resolve=%+v", staticDiags, resErr)
	}
	for i := range staticDiags {
		if staticDiags[i].Message.String() != resVErr.Diagnostics[i].Message.String() {
			t.Fatalf("diag[%d] message drift: static=%q resolve=%q", i, staticDiags[i].Message.String(), resVErr.Diagnostics[i].Message.String())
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

func TestResolveDuplicateEnvCollisions(t *testing.T) {
	d1 := sha256Of("colliding")
	env := map[string]string{
		"SHA_A": d1,
		"SHA_B": d1,
		"ISS_1": "https://idp.example.com",
		"ISS_2": "https://idp.example.com",
		"AUD_1": "aud",
		"AUD_2": "aud",
		"SUB_1": "svc",
		"SUB_2": "svc",
	}
	lookup := func(k string) (string, bool) { v, ok := env[k]; return v, ok }

	cases := []struct {
		name    string
		src     string
		wantMsg string
	}{
		{
			name: "distinct env vars same sha256",
			src: `version = 1
[[token]]
name = "t1"
role = "read_all"
sha256 = { env = "SHA_A" }
[[token]]
name = "t2"
role = "read_all"
sha256 = { env = "SHA_B" }
`,
			wantMsg: "duplicate sha256 digest in auth manifest",
		},
		{
			name: "distinct env vars same issuer audience subject",
			src: `version = 1
[[token_issuer]]
name = "i1"
issuer = { env = "ISS_1" }
jwks_url = "https://idp.example.com/jwks.json"
audience = { env = "AUD_1" }
subject = { env = "SUB_1" }
roles = ["read_all"]
[[token_issuer]]
name = "i2"
issuer = { env = "ISS_2" }
jwks_url = "https://idp.example.com/jwks.json"
audience = { env = "AUD_2" }
subject = { env = "SUB_2" }
roles = ["read_all"]
`,
			wantMsg: "same issuer, audience, and subject",
		},
		{
			name: "distinct env vars unpinned then pinned",
			src: `version = 1
[[token_issuer]]
name = "i1"
issuer = { env = "ISS_1" }
jwks_url = "https://idp.example.com/jwks.json"
audience = { env = "AUD_1" }
roles = ["read_all"]
[[token_issuer]]
name = "i2"
issuer = { env = "ISS_2" }
jwks_url = "https://idp.example.com/jwks.json"
audience = { env = "AUD_2" }
subject = { env = "SUB_1" }
roles = ["read_all"]
`,
			wantMsg: "unpinned subject cannot coexist",
		},
		{
			name: "distinct env vars pinned then unpinned",
			src: `version = 1
[[token_issuer]]
name = "i1"
issuer = { env = "ISS_1" }
jwks_url = "https://idp.example.com/jwks.json"
audience = { env = "AUD_1" }
subject = { env = "SUB_1" }
roles = ["read_all"]
[[token_issuer]]
name = "i2"
issuer = { env = "ISS_2" }
jwks_url = "https://idp.example.com/jwks.json"
audience = { env = "AUD_2" }
roles = ["read_all"]
`,
			wantMsg: "unpinned subject cannot coexist",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m, diags := Parse([]byte(tc.src))
			if len(diags) != 0 {
				t.Fatalf("Parse failed: %+v", diags)
			}
			// Static validation must pass because env var names are distinct.
			if vdiags := ValidateStatic(m, opt.None[StaticSchema]()); len(vdiags) != 0 {
				t.Fatalf("ValidateStatic unexpectedly failed: %+v", vdiags)
			}
			_, err := Resolve(m, lookup)
			verr, ok := errors.AsType[*ValidationError](err)
			if !ok || len(verr.Diagnostics) != 1 || verr.Diagnostics[0].Reason != reasons.InvalidRequest || !strings.Contains(verr.Diagnostics[0].Message.String(), tc.wantMsg) {
				t.Fatalf("Resolve = (%T, %v), want INVALID_REQUEST containing %q", err, err, tc.wantMsg)
			}
		})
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
	stmts := rawStatements(plan.Statements)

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

	simulateSyncPlan(t, liveTokens, liveIssuers, targetTokens, targetIssuers, stmts)

	for _, stmt := range stmts {
		if strings.HasPrefix(stmt, "ALTER TOKEN ") && strings.Contains(stmt, park0) {
			t.Fatalf("parking ALTER collided with admin digest park0: %s", stmt)
		}
		if strings.HasPrefix(stmt, "ALTER TOKEN ISSUER ") && strings.Contains(stmt, "jwks_url") {
			t.Fatalf("unchanged jwks_url was included in ALTER TOKEN ISSUER: %s", stmt)
		}
	}
	joined := strings.Join(stmts, "\n")
	if !strings.Contains(joined, "audience = 'n''aud'") || !strings.Contains(joined, "subject = 'o''sub'") {
		t.Fatalf("single quotes not escaped in CREATE TOKEN ISSUER:\n%s", joined)
	}
	wantNewIss := `CREATE TOKEN ISSUER "new_iss" FOR 'https://n.example.com' SET jwks_url = 'https://n.example.com/k', audience = 'n''aud', subject = 'o''sub', roles = ARRAY['read_all']`
	if !slices.Contains(stmts, wantNewIss) {
		t.Fatalf("missing canonical CREATE TOKEN ISSUER:\nwant: %s\ngot:\n%s", wantNewIss, joined)
	}
	wantNewTok := `CREATE TOKEN "new_tok" SET role = 'read_all', sha256 = '` + sha256Of("new") + `'`
	if !slices.Contains(stmts, wantNewTok) {
		t.Fatalf("missing canonical CREATE TOKEN:\nwant: %s\ngot:\n%s", wantNewTok, joined)
	}
	wantParkTok := `ALTER TOKEN "a" SET sha256 = '` + sha256Of("osmia-auth-sync-park-token:1") + `'`
	if !slices.Contains(stmts, wantParkTok) {
		t.Fatalf("missing canonical parenthesless token parking ALTER:\nwant: %s\ngot:\n%s", wantParkTok, joined)
	}
	if !slices.ContainsFunc(stmts, func(s string) bool {
		return strings.HasPrefix(s, `ALTER TOKEN ISSUER "`) && strings.Contains(s, ` SET audience = 'osmia-auth-sync-park-aud:`)
	}) {
		t.Fatalf("missing canonical parenthesless issuer parking ALTER:\n%s", joined)
	}
	dropIdx := slices.Index(stmts, `DROP TOKEN ISSUER "re_iss"`)
	createIdx := slices.IndexFunc(stmts, func(s string) bool {
		return strings.HasPrefix(s, `CREATE TOKEN ISSUER "re_iss" FOR 'https://new.example.com'`)
	})
	if dropIdx < 0 || createIdx < 0 || dropIdx >= createIdx {
		t.Fatalf("re_iss DROP/CREATE missing or misordered: %v", stmts)
	}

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
}

func TestPlanSyncStepByStepModelSimulator(t *testing.T) {
	mustTok := func(name, role, hexSum string) LiveToken {
		t.Helper()
		lt, err := ParseLiveToken(name, role, hexSum, opt.None[time.Time]())
		if err != nil {
			t.Fatal(err)
		}
		return lt
	}
	mustResTok := func(name, role, hexSum string) ResolvedToken {
		t.Helper()
		return ResolvedToken(mustTok(name, role, hexSum))
	}
	mustIss := func(name, iss, aud string, sub opt.Val[string]) LiveTokenIssuer {
		t.Helper()
		li, err := ParseLiveTokenIssuer(name, iss, iss+"/jwks.json", aud, sub, []string{"read_all"}, opt.None[string](), opt.None[string](), opt.None[string]())
		if err != nil {
			t.Fatal(err)
		}
		return li
	}
	mustResIss := func(name, iss, aud string, sub opt.Val[string]) ResolvedTokenIssuer {
		t.Helper()
		return ResolvedTokenIssuer(mustIss(name, iss, aud, sub))
	}

	d1, d2, d3, d4 := sha256Of("s1"), sha256Of("s2"), sha256Of("s3"), sha256Of("s4")
	parkTok0 := sha256Of("osmia-auth-sync-park-token:0")
	const parkAud0 = "osmia-auth-sync-park-aud:0"

	cases := []struct {
		name         string
		liveTokens   []LiveToken
		targetTokens []ResolvedToken
		liveIssuers  []LiveTokenIssuer
		targetIss    []ResolvedTokenIssuer
		wantStmts    int
		forbidSubstr string
	}{
		{
			name: "token 2-cycle with admin holding park0",
			liveTokens: []LiveToken{
				mustTok("admin", "admin", parkTok0),
				mustTok("a", "read_all", d1),
				mustTok("b", "read_all", d2),
			},
			targetTokens: []ResolvedToken{
				mustResTok("a", "read_all", d2),
				mustResTok("b", "read_all", d1),
			},
			wantStmts:    3,
			forbidSubstr: parkTok0,
		},
		{
			name: "token 3-cycle",
			liveTokens: []LiveToken{
				mustTok("a", "read_all", d1),
				mustTok("b", "read_all", d2),
				mustTok("c", "read_all", d3),
			},
			targetTokens: []ResolvedToken{
				mustResTok("a", "read_all", d2),
				mustResTok("b", "read_all", d3),
				mustResTok("c", "read_all", d1),
			},
			wantStmts: 4,
		},
		{
			name: "token chain plus 2-cycle with managed token holding park0",
			liveTokens: []LiveToken{
				mustTok("holder", "read_all", parkTok0),
				mustTok("x", "read_all", d3),
				mustTok("y", "read_all", d4),
				mustTok("a", "read_all", d1),
				mustTok("b", "read_all", d2),
			},
			targetTokens: []ResolvedToken{
				mustResTok("holder", "read_all", parkTok0),
				mustResTok("x", "read_all", sha256Of("s5")),
				mustResTok("y", "read_all", d3),
				mustResTok("a", "read_all", d2),
				mustResTok("b", "read_all", d1),
			},
			wantStmts:    5,
			forbidSubstr: parkTok0,
		},
		{
			name: "issuer 3-cycle with park aud 0 occupied",
			liveIssuers: []LiveTokenIssuer{
				mustIss("holder", "https://h.example.com", parkAud0, opt.None[string]()),
				mustIss("i1", "https://idp.example.com", "a1", opt.None[string]()),
				mustIss("i2", "https://idp.example.com", "a2", opt.None[string]()),
				mustIss("i3", "https://idp.example.com", "a3", opt.None[string]()),
			},
			targetIss: []ResolvedTokenIssuer{
				mustResIss("holder", "https://h.example.com", parkAud0, opt.None[string]()),
				mustResIss("i1", "https://idp.example.com", "a2", opt.None[string]()),
				mustResIss("i2", "https://idp.example.com", "a3", opt.None[string]()),
				mustResIss("i3", "https://idp.example.com", "a1", opt.None[string]()),
			},
			wantStmts:    4,
			forbidSubstr: parkAud0,
		},
		{
			name: "token 2-cycle with z moving to park0",
			liveTokens: []LiveToken{
				mustTok("a", "read_all", d1),
				mustTok("b", "read_all", d2),
				mustTok("z", "read_all", d3),
			},
			targetTokens: []ResolvedToken{
				mustResTok("a", "read_all", d2),
				mustResTok("b", "read_all", d1),
				mustResTok("z", "read_all", parkTok0),
			},
			wantStmts: 4,
		},
		{
			name: "issuer 2-cycle with z moving to park aud 0",
			liveIssuers: []LiveTokenIssuer{
				mustIss("a", "https://idp.example.com", "a1", opt.None[string]()),
				mustIss("b", "https://idp.example.com", "a2", opt.None[string]()),
				mustIss("z", "https://idp.example.com", "a3", opt.None[string]()),
			},
			targetIss: []ResolvedTokenIssuer{
				mustResIss("a", "https://idp.example.com", "a2", opt.None[string]()),
				mustResIss("b", "https://idp.example.com", "a1", opt.None[string]()),
				mustResIss("z", "https://idp.example.com", parkAud0, opt.None[string]()),
			},
			wantStmts: 4,
		},
		{
			name: "issuer chain into 2-cycle",
			liveIssuers: []LiveTokenIssuer{
				mustIss("a_tail", "https://idp.example.com", parkAud0, opt.None[string]()),
				mustIss("i1", "https://idp.example.com", "a1", opt.None[string]()),
				mustIss("i2", "https://idp.example.com", "a2", opt.Some("s2")),
			},
			targetIss: []ResolvedTokenIssuer{
				mustResIss("a_tail", "https://idp.example.com", "a1", opt.Some("s1")),
				mustResIss("i1", "https://idp.example.com", "a2", opt.None[string]()),
				mustResIss("i2", "https://idp.example.com", "a1", opt.Some("s2")),
			},
			wantStmts:    4,
			forbidSubstr: `ALTER TOKEN ISSUER "a_tail" SET audience = 'osmia-auth-sync-park-aud:`,
		},
		{
			name: "issuer unpinned vacates for pinned without parking",
			liveIssuers: []LiveTokenIssuer{
				mustIss("a_pinned", "https://idp.example.com", "a2", opt.Some("svc")),
				mustIss("z_unpinned", "https://idp.example.com", "a1", opt.None[string]()),
			},
			targetIss: []ResolvedTokenIssuer{
				mustResIss("a_pinned", "https://idp.example.com", "a1", opt.Some("svc")),
				mustResIss("z_unpinned", "https://idp.example.com", "a3", opt.None[string]()),
			},
			wantStmts: 2,
		},
		{
			name: "issuer pinned vacates for unpinned without parking",
			liveIssuers: []LiveTokenIssuer{
				mustIss("a_unpinned", "https://idp.example.com", "a2", opt.None[string]()),
				mustIss("z_pinned", "https://idp.example.com", "a1", opt.Some("svc")),
			},
			targetIss: []ResolvedTokenIssuer{
				mustResIss("a_unpinned", "https://idp.example.com", "a1", opt.None[string]()),
				mustResIss("z_pinned", "https://idp.example.com", "a3", opt.Some("svc")),
			},
			wantStmts: 2,
		},
		{
			name: "issuer unpinned pinned swap",
			liveIssuers: []LiveTokenIssuer{
				mustIss("u0", "https://idp.example.com", "a1", opt.None[string]()),
				mustIss("p1", "https://idp.example.com", "a2", opt.Some("s1")),
			},
			targetIss: []ResolvedTokenIssuer{
				mustResIss("u0", "https://idp.example.com", "a2", opt.None[string]()),
				mustResIss("p1", "https://idp.example.com", "a1", opt.Some("s1")),
			},
			wantStmts: 3,
		},
		{
			name: "different issuers same audience do not block",
			liveIssuers: []LiveTokenIssuer{
				mustIss("a_first", "https://idp-a.example.com", "shared", opt.None[string]()),
				mustIss("b_second", "https://idp-b.example.com", "shared", opt.None[string]()),
			},
			targetIss: []ResolvedTokenIssuer{
				mustResIss("a_first", "https://idp-a.example.com", "other", opt.None[string]()),
				mustResIss("b_second", "https://idp-b.example.com", "shared", opt.None[string]()),
			},
			wantStmts: 1,
		},
		{
			name: "different issuers cross audiences require zero parking",
			liveIssuers: []LiveTokenIssuer{
				mustIss("a", "https://idp-a.example.com", "aud1", opt.None[string]()),
				mustIss("b", "https://idp-b.example.com", "aud2", opt.None[string]()),
			},
			targetIss: []ResolvedTokenIssuer{
				mustResIss("a", "https://idp-a.example.com", "aud2", opt.None[string]()),
				mustResIss("b", "https://idp-b.example.com", "aud1", opt.None[string]()),
			},
			wantStmts: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := PlanSync(ResolvedManifest{Tokens: tc.targetTokens, TokenIssuers: tc.targetIss}, tc.liveTokens, tc.liveIssuers)
			stmts := rawStatements(plan.Statements)
			if len(stmts) != tc.wantStmts {
				t.Fatalf("got %d statements, want %d: %v", len(stmts), tc.wantStmts, stmts)
			}
			if tc.forbidSubstr != "" {
				for _, s := range stmts {
					if strings.Contains(s, tc.forbidSubstr) {
						t.Fatalf("statement used forbidden park value %q: %s", tc.forbidSubstr, s)
					}
				}
			}
			simulateSyncPlan(t, tc.liveTokens, tc.liveIssuers, tc.targetTokens, tc.targetIss, stmts)
		})
	}
}

func TestPlanSyncNullClearing(t *testing.T) {
	d1 := sha256Of("null-tok")
	exp := time.Date(2027, 5, 1, 0, 0, 0, 0, time.UTC)
	liveTok, err := ParseLiveToken("t1", "read_all", d1, opt.Some(exp))
	if err != nil {
		t.Fatal(err)
	}
	resTok := ResolvedToken{Name: liveTok.Name, Role: liveTok.Role, Digest: liveTok.Digest}

	liveIss, err := ParseLiveTokenIssuer(
		"i1", "https://idp.example.com", "https://idp.example.com/jwks.json", "aud",
		opt.Some("svc-1"), []string{"read_all"}, opt.Some("roles"), opt.Some("public.ws_id"), opt.Some("ws"),
	)
	if err != nil {
		t.Fatal(err)
	}
	resIss := ResolvedTokenIssuer{
		Name:     liveIss.Name,
		Issuer:   liveIss.Issuer,
		JWKSURL:  liveIss.JWKSURL,
		Audience: liveIss.Audience,
		Roles:    liveIss.Roles,
	}

	plan := PlanSync(ResolvedManifest{
		Tokens:       []ResolvedToken{resTok},
		TokenIssuers: []ResolvedTokenIssuer{resIss},
	}, []LiveToken{liveTok}, []LiveTokenIssuer{liveIss})

	want := []string{
		`ALTER TOKEN "t1" SET expires_at = NULL`,
		`ALTER TOKEN ISSUER "i1" SET subject = NULL, role_claim = NULL, tenant_type = NULL, tenant_claim = NULL`,
	}
	got := rawStatements(plan.Statements)
	if !slices.Equal(got, want) {
		t.Fatalf("got statements:\n%v\nwant:\n%v", got, want)
	}
	simulateSyncPlan(t, []LiveToken{liveTok}, []LiveTokenIssuer{liveIss}, []ResolvedToken{resTok}, []ResolvedTokenIssuer{resIss}, got)

	subVal, err := authz.ParseSubject("svc-2")
	if err != nil {
		t.Fatal(err)
	}
	monitorRole, err := authz.ParseRoleName("monitor")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		dst  ResolvedTokenIssuer
		want string
	}{
		{
			name: "clear subject",
			dst:  ResolvedTokenIssuer{Name: liveIss.Name, Issuer: liveIss.Issuer, JWKSURL: liveIss.JWKSURL, Audience: liveIss.Audience, Roles: liveIss.Roles, RoleClaim: liveIss.RoleClaim, Tenant: liveIss.Tenant},
			want: `ALTER TOKEN ISSUER "i1" SET subject = NULL`,
		},
		{
			name: "clear role_claim",
			dst:  ResolvedTokenIssuer{Name: liveIss.Name, Issuer: liveIss.Issuer, JWKSURL: liveIss.JWKSURL, Audience: liveIss.Audience, Subject: liveIss.Subject, Roles: liveIss.Roles, Tenant: liveIss.Tenant},
			want: `ALTER TOKEN ISSUER "i1" SET role_claim = NULL`,
		},
		{
			name: "clear tenant pair",
			dst:  ResolvedTokenIssuer{Name: liveIss.Name, Issuer: liveIss.Issuer, JWKSURL: liveIss.JWKSURL, Audience: liveIss.Audience, Subject: liveIss.Subject, Roles: liveIss.Roles, RoleClaim: liveIss.RoleClaim},
			want: `ALTER TOKEN ISSUER "i1" SET tenant_type = NULL, tenant_claim = NULL`,
		},
		{
			name: "subject ordered before roles",
			dst:  ResolvedTokenIssuer{Name: liveIss.Name, Issuer: liveIss.Issuer, JWKSURL: liveIss.JWKSURL, Audience: liveIss.Audience, Subject: opt.Some(subVal), Roles: []authz.RoleName{monitorRole}, RoleClaim: liveIss.RoleClaim, Tenant: liveIss.Tenant},
			want: `ALTER TOKEN ISSUER "i1" SET subject = 'svc-2', roles = ARRAY['monitor']`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := PlanSync(ResolvedManifest{TokenIssuers: []ResolvedTokenIssuer{tc.dst}}, nil, []LiveTokenIssuer{liveIss})
			g := rawStatements(p.Statements)
			if !slices.Equal(g, []string{tc.want}) {
				t.Fatalf("got %v, want [%s]", g, tc.want)
			}
			simulateSyncPlan(t, nil, []LiveTokenIssuer{liveIss}, nil, []ResolvedTokenIssuer{tc.dst}, g)
		})
	}
}

type simToken struct {
	role      string
	sha256    string
	expiresAt opt.Val[int64]
}

type simIssuer struct {
	issuer      string
	jwksURL     string
	audience    string
	subject     opt.Val[string]
	roles       []string
	roleClaim   opt.Val[string]
	tenantType  opt.Val[string]
	tenantClaim opt.Val[string]
}

func simulateSyncPlan(t *testing.T, liveToks []LiveToken, liveIss []LiveTokenIssuer, dstToks []ResolvedToken, dstIss []ResolvedTokenIssuer, stmts []string) {
	t.Helper()
	toks := map[string]simToken{}
	for _, lt := range liveToks {
		var exp opt.Val[int64]
		if ts, ok := lt.ExpiresAt.Get(); ok {
			exp = opt.Some(ts.Micros())
		}
		toks[lt.Name.String()] = simToken{role: lt.Role.String(), sha256: digestHex(lt.Digest), expiresAt: exp}
	}
	iss := map[string]simIssuer{}
	for _, li := range liveIss {
		iss[li.Name.String()] = simIssuerFromLive(li)
	}

	checkInvariants := func(step string) {
		t.Helper()
		seenSHA := map[string]string{}
		for name, tok := range toks {
			if prev, dup := seenSHA[tok.sha256]; dup {
				t.Fatalf("after %q: duplicate sha256 between %q and %q", step, prev, name)
			}
			seenSHA[tok.sha256] = name
		}
		type slot struct{ iss, aud string }
		seenUnpinned := map[slot]string{}
		seenPinned := map[slot]map[string]string{}
		for name, row := range iss {
			sl := slot{iss: row.issuer, aud: row.audience}
			sub, pinned := row.subject.Get()
			if !pinned {
				if prev, dup := seenUnpinned[sl]; dup {
					t.Fatalf("after %q: duplicate unpinned issuer %q and %q for (%s, %s)", step, prev, name, sl.iss, sl.aud)
				}
				if len(seenPinned[sl]) > 0 {
					t.Fatalf("after %q: unpinned issuer %q coexists with pinned %v for (%s, %s)", step, name, seenPinned[sl], sl.iss, sl.aud)
				}
				seenUnpinned[sl] = name
				continue
			}
			if prev, ok := seenUnpinned[sl]; ok {
				t.Fatalf("after %q: pinned issuer %q coexists with unpinned %q for (%s, %s)", step, name, prev, sl.iss, sl.aud)
			}
			if seenPinned[sl] == nil {
				seenPinned[sl] = map[string]string{}
			}
			if prev, dup := seenPinned[sl][sub]; dup {
				t.Fatalf("after %q: duplicate pinned subject between %q and %q for (%s, %s, %s)", step, prev, name, sl.iss, sl.aud, sub)
			}
			seenPinned[sl][sub] = name
		}
	}

	checkInvariants("initial")
	phase := 0
	for _, stmt := range stmts {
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
			t.Fatalf("statement out of phase order: %v", stmts)
		}
		phase = p
		if strings.Contains(stmt, `"admin"`) {
			t.Fatalf("statement touched reserved admin token: %s", stmt)
		}
		applySimStmt(t, toks, iss, stmt)
		checkInvariants(stmt)
	}

	wantToks := map[string]simToken{}
	if admin, ok := toks["admin"]; ok {
		wantToks["admin"] = admin
	}
	for _, tt := range dstToks {
		var exp opt.Val[int64]
		if ts, ok := tt.ExpiresAt.Get(); ok {
			exp = opt.Some(ts.Micros())
		}
		wantToks[tt.Name.String()] = simToken{role: tt.Role.String(), sha256: digestHex(tt.Digest), expiresAt: exp}
	}
	if len(toks) != len(wantToks) {
		t.Fatalf("final tokens count = %d, want %d (got=%+v want=%+v)", len(toks), len(wantToks), toks, wantToks)
	}
	for name, want := range wantToks {
		if got, ok := toks[name]; !ok || got != want {
			t.Fatalf("final token %q = (%+v, %v), want %+v", name, got, ok, want)
		}
	}

	wantIss := map[string]simIssuer{}
	for _, ti := range dstIss {
		wantIss[ti.Name.String()] = simIssuerFromLive(LiveTokenIssuer(ti))
	}
	if len(iss) != len(wantIss) {
		t.Fatalf("final issuers count = %d, want %d (got=%+v want=%+v)", len(iss), len(wantIss), iss, wantIss)
	}
	for name, want := range wantIss {
		got, ok := iss[name]
		if !ok ||
			got.issuer != want.issuer ||
			got.jwksURL != want.jwksURL ||
			got.audience != want.audience ||
			got.subject != want.subject ||
			!slices.Equal(got.roles, want.roles) ||
			got.roleClaim != want.roleClaim ||
			got.tenantType != want.tenantType ||
			got.tenantClaim != want.tenantClaim {
			t.Fatalf("final issuer %q = (%+v, %v), want %+v", name, got, ok, want)
		}
	}
}

func simIssuerFromLive(li LiveTokenIssuer) simIssuer {
	var sub opt.Val[string]
	if s, ok := li.Subject.Get(); ok {
		sub = opt.Some(s.CatalogText())
	}
	roles := make([]string, len(li.Roles))
	for i, r := range li.Roles {
		roles[i] = r.String()
	}
	slices.Sort(roles)
	roles = slices.Compact(roles)
	var rc, tt, tc opt.Val[string]
	if k, ok := li.RoleClaim.Get(); ok {
		rc = opt.Some(k.String())
	}
	if ten, ok := li.Tenant.Get(); ok {
		tt = opt.Some(ten.Type.QualifiedName())
		tc = opt.Some(ten.Claim.String())
	}
	return simIssuer{
		issuer:      li.Issuer.String(),
		jwksURL:     li.JWKSURL.String(),
		audience:    li.Audience.String(),
		subject:     sub,
		roles:       roles,
		roleClaim:   rc,
		tenantType:  tt,
		tenantClaim: tc,
	}
}

func applySimStmt(t *testing.T, toks map[string]simToken, iss map[string]simIssuer, stmt string) {
	t.Helper()
	switch {
	case strings.HasPrefix(stmt, "DROP TOKEN ISSUER "):
		name, _ := parseSimIdent(t, strings.TrimPrefix(stmt, "DROP TOKEN ISSUER "))
		if _, ok := iss[name]; !ok {
			t.Fatalf("DROP missing issuer %q: %s", name, stmt)
		}
		delete(iss, name)
	case strings.HasPrefix(stmt, "DROP TOKEN "):
		name, _ := parseSimIdent(t, strings.TrimPrefix(stmt, "DROP TOKEN "))
		if _, ok := toks[name]; !ok {
			t.Fatalf("DROP missing token %q: %s", name, stmt)
		}
		delete(toks, name)
	case strings.HasPrefix(stmt, "CREATE TOKEN ISSUER "):
		name, rest := parseSimIdent(t, strings.TrimPrefix(stmt, "CREATE TOKEN ISSUER "))
		if _, dup := iss[name]; dup {
			t.Fatalf("CREATE existing issuer %q: %s", name, stmt)
		}
		rest = mustTrimPrefix(t, rest, " FOR ")
		issuer, rest := parseSimString(t, rest)
		rest = mustTrimPrefix(t, rest, " SET ")
		row := simIssuer{issuer: issuer}
		applySimIssuerSettings(t, &row, rest)
		iss[name] = row
	case strings.HasPrefix(stmt, "ALTER TOKEN ISSUER "):
		name, rest := parseSimIdent(t, strings.TrimPrefix(stmt, "ALTER TOKEN ISSUER "))
		row, ok := iss[name]
		if !ok {
			t.Fatalf("ALTER missing issuer %q: %s", name, stmt)
		}
		rest = mustTrimPrefix(t, rest, " SET ")
		applySimIssuerSettings(t, &row, rest)
		iss[name] = row
	case strings.HasPrefix(stmt, "CREATE TOKEN "):
		name, rest := parseSimIdent(t, strings.TrimPrefix(stmt, "CREATE TOKEN "))
		if _, dup := toks[name]; dup {
			t.Fatalf("CREATE existing token %q: %s", name, stmt)
		}
		rest = mustTrimPrefix(t, rest, " SET ")
		var row simToken
		applySimTokenSettings(t, &row, rest)
		toks[name] = row
	case strings.HasPrefix(stmt, "ALTER TOKEN "):
		name, rest := parseSimIdent(t, strings.TrimPrefix(stmt, "ALTER TOKEN "))
		row, ok := toks[name]
		if !ok {
			t.Fatalf("ALTER missing token %q: %s", name, stmt)
		}
		rest = mustTrimPrefix(t, rest, " SET ")
		applySimTokenSettings(t, &row, rest)
		toks[name] = row
	default:
		t.Fatalf("unhandled statement: %s", stmt)
	}
}

func applySimTokenSettings(t *testing.T, row *simToken, body string) {
	t.Helper()
	for len(body) > 0 {
		key, val, rest := parseSimSetting(t, body)
		body = rest
		switch key {
		case "role":
			row.role = val.s
		case "sha256":
			row.sha256 = val.s
		case "expires_at":
			if val.null {
				row.expiresAt = opt.None[int64]()
			} else {
				ts, err := timeval.ParseTimestamp(val.s)
				if err != nil {
					t.Fatalf("bad expires_at %q: %v", val.s, err)
				}
				row.expiresAt = opt.Some(ts.Micros())
			}
		default:
			t.Fatalf("unknown token setting %q", key)
		}
	}
}

func applySimIssuerSettings(t *testing.T, row *simIssuer, body string) {
	t.Helper()
	for len(body) > 0 {
		key, val, rest := parseSimSetting(t, body)
		body = rest
		switch key {
		case "jwks_url":
			row.jwksURL = val.s
		case "audience":
			row.audience = val.s
		case "roles":
			slices.Sort(val.arr)
			row.roles = slices.Compact(val.arr)
		case "subject":
			if val.null {
				row.subject = opt.None[string]()
			} else {
				row.subject = opt.Some(val.s)
			}
		case "role_claim":
			if val.null {
				row.roleClaim = opt.None[string]()
			} else {
				row.roleClaim = opt.Some(val.s)
			}
		case "tenant_type":
			if val.null {
				row.tenantType = opt.None[string]()
			} else {
				row.tenantType = opt.Some(val.s)
			}
		case "tenant_claim":
			if val.null {
				row.tenantClaim = opt.None[string]()
			} else {
				row.tenantClaim = opt.Some(val.s)
			}
		default:
			t.Fatalf("unknown issuer setting %q", key)
		}
	}
}

type simSettingVal struct {
	null bool
	s    string
	arr  []string
}

func parseSimSetting(t *testing.T, s string) (string, simSettingVal, string) {
	t.Helper()
	key, rest, ok := strings.Cut(s, " = ")
	if !ok {
		t.Fatalf("expected 'key = value' in %q", s)
	}
	var val simSettingVal
	switch {
	case strings.HasPrefix(rest, "NULL"):
		val.null = true
		rest = strings.TrimPrefix(rest, "NULL")
	case strings.HasPrefix(rest, "ARRAY["):
		rest = strings.TrimPrefix(rest, "ARRAY[")
		for {
			if strings.HasPrefix(rest, "]") {
				rest = rest[1:]
				break
			}
			var elem string
			elem, rest = parseSimString(t, rest)
			val.arr = append(val.arr, elem)
			rest = strings.TrimPrefix(rest, ", ")
		}
	default:
		val.s, rest = parseSimString(t, rest)
	}
	rest = strings.TrimPrefix(rest, ", ")
	return key, val, rest
}

func parseSimIdent(t *testing.T, s string) (string, string) {
	t.Helper()
	return parseSimQuoted(t, s, '"')
}

func parseSimString(t *testing.T, s string) (string, string) {
	t.Helper()
	return parseSimQuoted(t, s, '\'')
}

func parseSimQuoted(t *testing.T, s string, q byte) (string, string) {
	t.Helper()
	if len(s) == 0 || s[0] != q {
		t.Fatalf("expected quote %q at start of %q", q, s)
	}
	var b strings.Builder
	for i := 1; i < len(s); i++ {
		if s[i] == q {
			if i+1 < len(s) && s[i+1] == q {
				b.WriteByte(q)
				i++
				continue
			}
			return b.String(), s[i+1:]
		}
		b.WriteByte(s[i])
	}
	t.Fatalf("unterminated quoted literal %q", s)
	return "", ""
}

func mustTrimPrefix(t *testing.T, s, prefix string) string {
	t.Helper()
	rest, ok := strings.CutPrefix(s, prefix)
	if !ok {
		t.Fatalf("expected prefix %q in %q", prefix, s)
	}
	return rest
}
