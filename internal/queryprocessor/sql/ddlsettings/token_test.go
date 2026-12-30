package ddlsettings

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func parseTokenSettings(t *testing.T, sql string) (Op, []*syntax.Setting) {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("Parse(%q): %v", sql, perr)
	}
	switch s := parsed.Statement.(type) {
	case *syntax.CreateToken:
		return Create, s.Settings
	case *syntax.AlterToken:
		return Alter, s.Settings
	}
	t.Fatalf("unexpected statement %T", parsed.Statement)
	return 0, nil
}

func TestCheckTokenValidAndSecretSafeErrors(t *testing.T) {
	rawSum := sha256.Sum256([]byte("osmia_tok_ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklm"))
	hexSum := hex.EncodeToString(rawSum[:])

	op, settings := parseTokenSettings(t, "CREATE TOKEN app SET role = 'app_server', sha256 = '"+hexSum+"', expires_at = '2027-03-31T00:00:00+09:00'")
	vals, err := CheckToken(op, settings)
	if err != nil {
		t.Fatalf("CheckToken valid create: %v", err)
	}
	if vals["role"].Text != "app_server" || vals["sha256"].Text != hexSum || vals["expires_at"].Null {
		t.Fatalf("unexpected values: %+v", vals)
	}
	digest, err := ParseTokenDigest(vals["sha256"].Text)
	if err != nil || digest.Sum() != rawSum {
		t.Fatalf("ParseTokenDigest = (%v, %v)", digest, err)
	}

	// TIMESTAMP typed literal is accepted in parenthesless SET.
	op, settings = parseTokenSettings(t, "ALTER TOKEN app SET expires_at = TIMESTAMP '2027-03-31T00:00:00+09:00'")
	if vals, err := CheckToken(op, settings); err != nil || vals["expires_at"].Null {
		t.Fatalf("ALTER TOKEN TIMESTAMP literal = (%+v, %v)", vals, err)
	}
	// Wrong typed literal fails with TYPE_MISMATCH.
	op, settings = parseTokenSettings(t, "ALTER TOKEN app SET expires_at = DATE '2027-03-31'")
	if _, err := CheckToken(op, settings); reasonOfErr(err) != reasons.TypeMismatch {
		t.Fatalf("ALTER TOKEN DATE literal = %v, want TYPE_MISMATCH", err)
	}

	// Secret-safe error: pasting a plaintext token into sha256 never echoes it.
	secret53 := "osmia_tok_ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklm"
	secret64 := "osmia_tok_" + strings.Repeat("a", 54)
	for _, secret := range []string{secret53, secret64} {
		op, settings := parseTokenSettings(t, "CREATE TOKEN leak_test SET role = 'app_server', sha256 = '"+secret+"'")
		_, err := CheckToken(op, settings)
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != reasons.InvalidValue {
			t.Fatalf("CheckToken(%q) = %v, want INVALID_VALUE", secret, err)
		}
		if strings.Contains(e.Error(), "osmia_tok_") {
			t.Fatalf("error message leaked secret prefix: %q", e.Error())
		}
	}

	// Uppercase hex is rejected without echoing the literal.
	upper := "A" + hexSum[1:]
	op, settings = parseTokenSettings(t, "ALTER TOKEN app SET sha256 = '"+upper+"'")
	if _, err := CheckToken(op, settings); err == nil {
		t.Fatal("expected uppercase hex sha256 to fail")
	} else if !strings.Contains(err.Error(), "offset 0") || strings.Contains(err.Error(), upper) {
		t.Fatalf("unexpected uppercase error: %v", err)
	}

	// Missing required settings on CREATE uses the SET hint.
	op, settings = parseTokenSettings(t, "CREATE TOKEN app")
	if _, err := CheckToken(op, settings); err == nil {
		t.Fatal("expected CREATE TOKEN without SET to fail")
	} else if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidRequest || !strings.Contains(err.Error(), "write SET role =") {
		t.Fatalf("got %v, want INVALID_REQUEST with 'write SET role ='", err)
	}

	// NULL for role/sha256 fails with INVALID_VALUE.
	for _, sql := range []string{
		"ALTER TOKEN app SET role = NULL",
		"ALTER TOKEN app SET sha256 = NULL",
	} {
		op, settings = parseTokenSettings(t, sql)
		if _, err := CheckToken(op, settings); reasonOfErr(err) != reasons.InvalidValue {
			t.Fatalf("%s = %v, want INVALID_VALUE", sql, err)
		}
	}
	// Read-only column and quoted uppercase fail with INVALID_REQUEST.
	for _, sql := range []string{
		"ALTER TOKEN app SET created_at = NOW()",
		`ALTER TOKEN app SET "ROLE" = 'app_server'`,
	} {
		op, settings = parseTokenSettings(t, sql)
		if _, err := CheckToken(op, settings); reasonOfErr(err) != reasons.InvalidRequest {
			t.Fatalf("%s = %v, want INVALID_REQUEST", sql, err)
		}
	}
	// Unknown role_name setting fails with INVALID_REQUEST even when sha256 is present.
	op, settings = parseTokenSettings(t, "CREATE TOKEN t SET role_name = 'r', sha256 = '"+strings.Repeat("a", 64)+"'")
	if _, err := CheckToken(op, settings); reasonOfErr(err) != reasons.InvalidRequest {
		t.Fatalf("CREATE TOKEN role_name = %v, want INVALID_REQUEST", err)
	}
	op, settings = parseTokenSettings(t, "ALTER TOKEN app SET expires_at = NULL")
	if vals, err := CheckToken(op, settings); err != nil || !vals["expires_at"].Null {
		t.Fatalf("expected expires_at = NULL to succeed, got (%+v, %v)", vals, err)
	}
}
