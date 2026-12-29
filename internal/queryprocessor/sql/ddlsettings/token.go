package ddlsettings

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

var tokenSettingSpecs = systemviews.TokensSettings[Setting]{
	Role:      Setting{Name: "role", Kind: Text, NullIsInvalidValue: true, Mutable: true, Text: checkTokenRole},
	Sha256:    Setting{Name: "sha256", Kind: Text, NullIsInvalidValue: true, Mutable: true, Text: checkSHA256Text},
	ExpiresAt: Setting{Name: "expires_at", Kind: Timestamp, Nullable: true, Mutable: true, Default: Value{Null: true}},
}

// Token is the settings schema for CREATE TOKEN and ALTER TOKEN.
var Token = Schema{
	Object: "token",
	Settings: []Setting{
		tokenSettingSpecs.Role,
		tokenSettingSpecs.Sha256,
		tokenSettingSpecs.ExpiresAt,
	},
}

// CheckToken validates the settings list of CREATE TOKEN or ALTER TOKEN
// written in form. For Create, both role and sha256 are required. For Alter,
// at least one setting is required. NULL for role or sha256 fails with
// INVALID_VALUE.
func CheckToken(op Op, list []*syntax.Setting, form syntax.SettingsForm) (map[string]Value, error) {
	s := &Token
	if op == Alter && len(list) == 0 {
		return nil, dberr.New(reasons.InvalidRequest, "ALTER TOKEN requires at least one setting (role, sha256, or expires_at)")
	}
	values, err := s.Check(op, list, form)
	if err != nil {
		return nil, err
	}
	if op == Create {
		for _, req := range []string{"role", "sha256"} {
			if !s.written(list, form, req) {
				return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("CREATE TOKEN has no setting %s; write SET role = '<role>', sha256 = '<64 lowercase hex>'", settingMsg(req)))
			}
		}
	}
	return values, nil
}

func checkTokenRole(name string) error {
	_, err := authz.ParseRoleName(name)
	return err
}

// ParseTokenDigest parses a 64-character lowercase hexadecimal SHA-256 digest
// without echoing any byte of raw into error messages.
func ParseTokenDigest(raw string) (authz.TokenDigest, error) {
	if err := checkSHA256Text(raw); err != nil {
		return authz.TokenDigest{}, err
	}
	var sum [sha256.Size]byte
	if _, err := hex.Decode(sum[:], []byte(raw)); err != nil {
		return authz.TokenDigest{}, dberr.New(reasons.InvalidValue, "the sha256 digest is not valid lowercase hexadecimal")
	}
	return authz.NewTokenDigest(sum), nil
}

// checkSHA256Text validates that raw is exactly 64 lowercase hexadecimal bytes.
// Error messages report only character length and invalid byte offset so an
// accidentally pasted plaintext token never leaks into errors or logs.
func checkSHA256Text(raw string) error {
	const hexLen = sha256.Size * 2
	if len(raw) != hexLen {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the sha256 digest has %d characters, want %d lowercase hexadecimal characters", len(raw), hexLen))
	}
	for i := range len(raw) {
		c := raw[i]
		if ('0' <= c && c <= '9') || ('a' <= c && c <= 'f') {
			continue
		}
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the sha256 digest has an invalid byte at offset %d; write %d lowercase hexadecimal characters", i, hexLen))
	}
	return nil
}
