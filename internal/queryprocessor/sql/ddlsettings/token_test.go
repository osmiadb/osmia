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

	op, settings := parseTokenSettings(t, "CREATE TOKEN app WITH (role = 'app_server', sha256 = '"+hexSum+"', expires_at = '2027-03-31T00:00:00+09:00')")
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

	// Secret-safe error: pasting a plaintext token into sha256 never echoes it.
	secret53 := "osmia_tok_ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklm"
	secret64 := "osmia_tok_" + strings.Repeat("a", 54)
	for _, secret := range []string{secret53, secret64} {
		op, settings := parseTokenSettings(t, "CREATE TOKEN leak_test WITH (role = 'app_server', sha256 = '"+secret+"')")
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
	op, settings = parseTokenSettings(t, "ALTER TOKEN app SET (sha256 = '"+upper+"')")
	if _, err := CheckToken(op, settings); err == nil {
		t.Fatal("expected uppercase hex sha256 to fail")
	} else if !strings.Contains(err.Error(), "offset 0") || strings.Contains(err.Error(), upper) {
		t.Fatalf("unexpected uppercase error: %v", err)
	}

	// Missing required settings on CREATE.
	op, settings = parseTokenSettings(t, "CREATE TOKEN app")
	if _, err := CheckToken(op, settings); err == nil {
		t.Fatal("expected CREATE TOKEN without WITH to fail")
	} else if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidRequest {
		t.Fatalf("got %v, want INVALID_REQUEST", err)
	}

	// NULL for role/sha256 fails with INVALID_VALUE.
	op, settings = parseTokenSettings(t, "ALTER TOKEN app SET (sha256 = NULL)")
	if _, err := CheckToken(op, settings); err == nil {
		t.Fatal("expected NULL sha256 to fail")
	} else if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidValue {
		t.Fatalf("got %v, want INVALID_VALUE", err)
	}
	op, settings = parseTokenSettings(t, "ALTER TOKEN app SET (expires_at = NULL)")
	if vals, err := CheckToken(op, settings); err != nil || !vals["expires_at"].Null {
		t.Fatalf("expected expires_at = NULL to succeed, got (%+v, %v)", vals, err)
	}
}
