package ddlsettings

import (
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

var tokenIssuerSettingSpecs = systemviews.TokenIssuersSettings[Setting]{
	JwksUrl:     Setting{Name: "jwks_url", Kind: Text, NullIsInvalidValue: true, Mutable: true, Text: checkJWKSURL},
	Audience:    Setting{Name: "audience", Kind: Text, NullIsInvalidValue: true, Mutable: true, Text: checkAudience},
	Subject:     Setting{Name: "subject", Kind: Text, Nullable: true, Mutable: true, Text: checkSubject, Default: Value{Null: true}},
	Roles:       Setting{Name: "roles", Kind: StringArray, NullIsInvalidValue: true, Mutable: true, Text: checkTokenRole},
	RoleClaim:   Setting{Name: "role_claim", Kind: Text, Nullable: true, Mutable: true, Text: checkClaimKey, Default: Value{Null: true}},
	TenantType:  Setting{Name: "tenant_type", Kind: Text, Nullable: true, Mutable: true, Text: checkTenantTypeSyntax, Default: Value{Null: true}},
	TenantClaim: Setting{Name: "tenant_claim", Kind: Text, Nullable: true, Mutable: true, Text: checkClaimKey, Default: Value{Null: true}},
}

// TokenIssuer is the settings schema for CREATE TOKEN ISSUER and ALTER TOKEN
// ISSUER.
var TokenIssuer = Schema{
	Object: "token issuer",
	Settings: []Setting{
		tokenIssuerSettingSpecs.JwksUrl,
		tokenIssuerSettingSpecs.Audience,
		tokenIssuerSettingSpecs.Subject,
		tokenIssuerSettingSpecs.Roles,
		tokenIssuerSettingSpecs.RoleClaim,
		tokenIssuerSettingSpecs.TenantType,
		tokenIssuerSettingSpecs.TenantClaim,
	},
}

// CheckTokenIssuer validates the settings list of CREATE TOKEN ISSUER or
// ALTER TOKEN ISSUER written in form. For Create, jwks_url, audience, and
// roles are required. For Alter, at least one setting is required. NULL for a
// non-nullable setting fails with INVALID_VALUE.
func CheckTokenIssuer(op Op, list []*syntax.Setting, form syntax.SettingsForm) (map[string]Value, error) {
	s := &TokenIssuer
	if op == Alter && len(list) == 0 {
		return nil, dberr.New(reasons.InvalidRequest, "ALTER TOKEN ISSUER requires at least one setting")
	}
	values, err := s.Check(op, list, form)
	if err != nil {
		return nil, err
	}
	if op == Create {
		for _, req := range []string{"jwks_url", "audience", "roles"} {
			if !s.written(list, form, req) {
				return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("CREATE TOKEN ISSUER has no setting %s", settingMsg(req)))
			}
		}
	}
	return values, nil
}

func checkJWKSURL(raw string) error {
	if _, err := authz.ParseJWKSURL(raw); err != nil {
		return dberr.New(reasons.InvalidValue, "must be a valid https URL (or http only on localhost, 127.0.0.0/8, or ::1) with a hostname and without userinfo or fragment")
	}
	return nil
}

func checkAudience(raw string) error {
	if _, err := authz.ParseAudience(raw); err != nil {
		return dberr.New(reasons.InvalidValue, "must be a non-empty valid UTF-8 string")
	}
	return nil
}

func checkSubject(raw string) error {
	if raw == "" {
		return dberr.New(reasons.InvalidValue, "must not be empty")
	}
	if !utf8.ValidString(raw) {
		return dberr.New(reasons.InvalidValue, "must be valid UTF-8")
	}
	if len(raw) > authz.SubjectMaxBytes {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("has %d bytes, more than the limit of %d bytes", len(raw), authz.SubjectMaxBytes))
	}
	if _, err := authz.ParseSubject(raw); err != nil {
		return dberr.New(reasons.InvalidValue, "is not a valid subject")
	}
	return nil
}

func checkClaimKey(raw string) error {
	if _, err := authz.ParseClaimKey(raw); err != nil {
		return dberr.New(reasons.InvalidValue, "must be a non-empty valid UTF-8 string")
	}
	return nil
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

// ParseTenantTypeName validates a tenant_type setting string (<type> defaulting
// schema to public, or <schema>.<type>). Built-in type names fail with
// INVALID_REQUEST; malformed identifiers fail with INVALID_VALUE.
func ParseTenantTypeName(raw string) (catalog.IssuerTenantTypeName, error) {
	if !strings.ContainsRune(raw, '.') {
		if _, isBuiltin := builtinTypeNames()[strings.ToUpper(raw)]; isBuiltin {
			return catalog.IssuerTenantTypeName{}, dberr.New(reasons.InvalidRequest, "tenant_type must name a tenant type, not a built-in type")
		}
	}
	return catalog.ParseIssuerTenantTypeName(raw)
}

func checkTenantTypeSyntax(raw string) error {
	_, err := ParseTenantTypeName(raw)
	return err
}
