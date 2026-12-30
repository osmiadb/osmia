package ddl

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func mustIssuer(t *testing.T, name, iss, jwks, aud string, roles ...authz.RoleName) catalog.TokenIssuerRecord {
	t.Helper()
	n, err := authz.ParseIssuerName(name)
	if err != nil {
		t.Fatal(err)
	}
	ic, err := authz.ParseIssuerClaim(iss)
	if err != nil {
		t.Fatal(err)
	}
	u, err := authz.ParseJWKSURL(jwks)
	if err != nil {
		t.Fatal(err)
	}
	a, err := authz.ParseAudience(aud)
	if err != nil {
		t.Fatal(err)
	}
	return catalog.TokenIssuerRecord{
		Name:     n,
		Issuer:   ic,
		JWKSURL:  u,
		Audience: a,
		Roles:    roles,
	}
}

func mustSub(t *testing.T, s string) authz.Subject {
	t.Helper()
	sub, err := authz.ParseSubject(s)
	if err != nil {
		t.Fatal(err)
	}
	return sub
}

func mustClaim(t *testing.T, s string) authz.ClaimKey {
	t.Helper()
	c, err := authz.ParseClaimKey(s)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func mustIssuerName(t *testing.T, s string) authz.IssuerName {
	t.Helper()
	n, err := authz.ParseIssuerName(s)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func defaultPatch() TokenIssuerPatch {
	return TokenIssuerPatch{
		Subject:     catalog.IssuerKeep[authz.Subject]{},
		RoleClaim:   catalog.IssuerKeep[authz.ClaimKey]{},
		TenantType:  catalog.IssuerKeep[catalog.IssuerTenantTypeName]{},
		TenantClaim: catalog.IssuerKeep[authz.ClaimKey]{},
	}
}

func wantMeta(t *testing.T, label string, err error, r reasons.Error, wantType, wantName string) {
	t.Helper()
	wantReason(t, label, err, r)
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("%s: expected *dberr.Error, got %T", label, err)
	}
	if got, _ := e.Value(reasons.MetadataObjectType); got != wantType {
		t.Errorf("%s: metadata objectType = %q, want %q", label, got, wantType)
	}
	if got, _ := e.Value(reasons.MetadataObjectName); got != wantName {
		t.Errorf("%s: metadata objectName = %q, want %q", label, got, wantName)
	}
}

func TestTokenIssuerLifecycleLimitSymmetryAndExclusivity(t *testing.T) {
	m := newMemTxn()
	acct := statementAccount(t)
	roleApp := mustAuthRole(t, "app")
	roleMissing := mustAuthRole(t, "missing")
	if err := CreateRole(m, roleApp, false); err != nil {
		t.Fatal(err)
	}
	if err := CreateNamespace(m, "billing", &catalog.Namespace{ID: 2}); err != nil {
		t.Fatal(err)
	}
	if err := CreateType(m, 2, "ws_id", "billing.ws_id", &catalog.NominalType{ID: 10, Base: types.Of(types.String), IsTenant: true}); err != nil {
		t.Fatal(err)
	}
	if err := CreateType(m, 2, "plain", "billing.plain", &catalog.NominalType{ID: 11, Base: types.Of(types.String), IsTenant: false}); err != nil {
		t.Fatal(err)
	}

	wsType := catalog.IssuerTenantTypeName{Schema: mustVN(t, "billing"), Type: mustVN(t, "ws_id")}
	plainType := catalog.IssuerTenantTypeName{Schema: mustVN(t, "billing"), Type: mustVN(t, "plain")}
	missingType := catalog.IssuerTenantTypeName{Schema: mustVN(t, "billing"), Type: mustVN(t, "nope")}
	missingSchema := catalog.IssuerTenantTypeName{Schema: mustVN(t, "ghost"), Type: mustVN(t, "ws_id")}

	// Missing role -> OBJECT_NOT_FOUND (objectType = "ROLE").
	badRole := mustIssuer(t, "bad_role", "https://i", "https://i/k", "a", roleMissing)
	wantMeta(t, "missing role", CreateTokenIssuer(m, 100, badRole, false), reasons.ObjectNotFound, "ROLE", "missing")

	// Missing schema, missing type, non-tenant type.
	for _, tc := range []struct {
		name string
		tt   catalog.IssuerTenantTypeName
		want reasons.Error
	}{
		{"missing_schema", missingSchema, reasons.ObjectNotFound},
		{"missing_type", missingType, reasons.ObjectNotFound},
		{"non_tenant_type", plainType, reasons.InvalidRequest},
	} {
		rec := mustIssuer(t, tc.name, "https://i", "https://i/k", "a", roleApp)
		rec.Tenant = opt.Some(catalog.IssuerTenantSpec{TypeName: tc.tt, Claim: mustClaim(t, "ws")})
		wantReason(t, tc.name, CreateTokenIssuer(m, 101, rec, false), tc.want)
	}

	// Create valid issuer -> Generation = 1.
	iss1 := mustIssuer(t, "iss_1", "https://auth.example.com", "https://auth.example.com/k", "aud1", roleApp)
	iss1.Tenant = opt.Some(catalog.IssuerTenantSpec{TypeName: wsType, Claim: mustClaim(t, "ws")})
	if err := CreateTokenIssuer(m, 200, iss1, false); err != nil {
		t.Fatal(err)
	}
	wantMeta(t, "dup name", CreateTokenIssuer(m, 201, iss1, false), reasons.ObjectAlreadyExists, "TOKEN_ISSUER", "iss_1")
	if err := CreateTokenIssuer(m, 201, iss1, true); err != nil {
		t.Fatalf("IF NOT EXISTS: %v", err)
	}
	raw, _, _ := m.Lookup(catalog.IssuerKey(200))
	got, err := catalog.DecodeTokenIssuerRecord(raw)
	if err != nil || got.Generation != 1 {
		t.Fatalf("got (%+v, %v), want generation 1", got, err)
	}

	// Unpinned iss_1 blocks both unpinned and pinned issuers on same (issuer, audience).
	unpinnedDup := mustIssuer(t, "dup_unpinned", "https://auth.example.com", "https://auth.example.com/k", "aud1", roleApp)
	wantReason(t, "unpinned+unpinned", CreateTokenIssuer(m, 202, unpinnedDup, false), reasons.InvalidRequest)
	pinnedConflict := mustIssuer(t, "pinned_conflict", "https://auth.example.com", "https://auth.example.com/k", "aud1", roleApp)
	pinnedConflict.Subject = opt.Some(mustSub(t, "sub-a"))
	wantReason(t, "unpinned+pinned", CreateTokenIssuer(m, 203, pinnedConflict, false), reasons.InvalidRequest)

	// Alter symmetry transitions.
	clearTypeOnly := defaultPatch()
	clearTypeOnly.TenantType = catalog.IssuerClear[catalog.IssuerTenantTypeName]{}
	wantReason(t, "clear tenant_type only", AlterTokenIssuer(m, iss1.Name, clearTypeOnly), reasons.InvalidRequest)

	clearClaimOnly := defaultPatch()
	clearClaimOnly.TenantClaim = catalog.IssuerClear[authz.ClaimKey]{}
	wantReason(t, "clear tenant_claim only", AlterTokenIssuer(m, iss1.Name, clearClaimOnly), reasons.InvalidRequest)

	clearBoth := defaultPatch()
	clearBoth.TenantType = catalog.IssuerClear[catalog.IssuerTenantTypeName]{}
	clearBoth.TenantClaim = catalog.IssuerClear[authz.ClaimKey]{}
	if err := AlterTokenIssuer(m, iss1.Name, clearBoth); err != nil {
		t.Fatalf("clear both: %v", err)
	}
	raw, _, _ = m.Lookup(catalog.IssuerKey(200))
	got, _ = catalog.DecodeTokenIssuerRecord(raw)
	if got.Generation != 2 || got.Tenant.IsSome() {
		t.Fatalf("after clear both: %+v", got)
	}

	addTypeOnly := defaultPatch()
	addTypeOnly.TenantType = catalog.IssuerSet[catalog.IssuerTenantTypeName]{Value: wsType}
	wantReason(t, "set tenant_type only", AlterTokenIssuer(m, iss1.Name, addTypeOnly), reasons.InvalidRequest)

	addBoth := defaultPatch()
	addBoth.TenantType = catalog.IssuerSet[catalog.IssuerTenantTypeName]{Value: wsType}
	addBoth.TenantClaim = catalog.IssuerSet[authz.ClaimKey]{Value: mustClaim(t, "ws_id")}
	if err := AlterTokenIssuer(m, iss1.Name, addBoth); err != nil {
		t.Fatalf("set both: %v", err)
	}

	// Dependency guards: DropRole, DropType, and DropNamespace CASCADE all fail with DEPENDENTS_EXIST.
	wantMeta(t, "DropRole referenced by issuer", DropRole(m, roleApp, false), reasons.DependentsExist, "TOKEN_ISSUER", "iss_1")
	wantMeta(t, "DropType referenced by issuer", DropType(m, 2, "ws_id", "billing.ws_id", 10), reasons.DependentsExist, "TOKEN_ISSUER", "iss_1")
	_, err = DropNamespace(m, acct, 2, "billing", true)
	wantMeta(t, "DropNamespace CASCADE referenced by issuer", err, reasons.DependentsExist, "TOKEN_ISSUER", "iss_1")

	// Pinned issuers on same (issuer, audience) coexist iff subjects differ.
	pinA := mustIssuer(t, "pin_a", "https://m2m.example.com", "https://m2m.example.com/k", "aud_m2m", roleApp)
	pinA.Subject = opt.Some(mustSub(t, "svc-a"))
	pinB := mustIssuer(t, "pin_b", "https://m2m.example.com", "https://m2m.example.com/k", "aud_m2m", roleApp)
	pinB.Subject = opt.Some(mustSub(t, "svc-b"))
	pinDup := mustIssuer(t, "pin_dup", "https://m2m.example.com", "https://m2m.example.com/k", "aud_m2m", roleApp)
	pinDup.Subject = opt.Some(mustSub(t, "svc-a"))
	if err := CreateTokenIssuer(m, 210, pinA, false); err != nil {
		t.Fatal(err)
	}
	if err := CreateTokenIssuer(m, 211, pinB, false); err != nil {
		t.Fatal(err)
	}
	wantReason(t, "duplicate subject", CreateTokenIssuer(m, 212, pinDup, false), reasons.InvalidRequest)
	widen := defaultPatch()
	widen.Subject = catalog.IssuerClear[authz.Subject]{}
	wantReason(t, "widen pinned while sibling exists", AlterTokenIssuer(m, pinA.Name, widen), reasons.InvalidRequest)

	// Unscoped admin issuer counts in CountUnboundAdminCredentials.
	adminIss := mustIssuer(t, "admin_iss", "https://adm.example.com", "https://adm.example.com/k", "adm", authz.RoleAdmin())
	if err := CreateTokenIssuer(m, 213, adminIss, false); err != nil {
		t.Fatal(err)
	}
	count, err := CountUnboundAdminCredentials(m, clock.WallOf(time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)))
	if err != nil || count != 1 {
		t.Errorf("CountUnboundAdminCredentials = (%d, %v), want (1, nil)", count, err)
	}

	// Alter/Drop missing issuer -> OBJECT_NOT_FOUND (objectType = "TOKEN_ISSUER").
	wantMeta(t, "alter missing", AlterTokenIssuer(m, mustIssuerName(t, "ghost"), defaultPatch()), reasons.ObjectNotFound, "TOKEN_ISSUER", "ghost")
	wantMeta(t, "drop missing", DropTokenIssuer(m, mustIssuerName(t, "ghost"), false), reasons.ObjectNotFound, "TOKEN_ISSUER", "ghost")
	if err := DropTokenIssuer(m, mustIssuerName(t, "ghost"), true); err != nil {
		t.Fatalf("DROP IF EXISTS missing: %v", err)
	}

	// Drop iss_1 frees roleApp and billing.ws_id.
	if err := DropTokenIssuer(m, iss1.Name, false); err != nil {
		t.Fatal(err)
	}
	if err := DropType(m, 2, "ws_id", "billing.ws_id", 10); err != nil {
		t.Fatalf("DropType after dropping issuer: %v", err)
	}

	// MaxTokenIssuers = 64: 64th succeeds, IF NOT EXISTS on an existing name
	// still succeeds at the cap, and 65th fails with INVALID_VALUE.
	capTx := newMemTxn()
	if err := CreateRole(capTx, roleApp, false); err != nil {
		t.Fatal(err)
	}
	var firstCapRec catalog.TokenIssuerRecord
	for i := range catalog.MaxTokenIssuers {
		rec := mustIssuer(t, fmt.Sprintf("i_%02d", i), "https://cap.example.com", "https://cap.example.com/k", fmt.Sprintf("aud_%02d", i), roleApp)
		if i == 0 {
			firstCapRec = rec
		}
		if err := CreateTokenIssuer(capTx, ids.ObjectID(1000+i), rec, false); err != nil {
			t.Fatalf("issuer %d failed unexpectedly: %v", i+1, err)
		}
	}
	if err := CreateTokenIssuer(capTx, ids.ObjectID(2000), firstCapRec, true); err != nil {
		t.Fatalf("IF NOT EXISTS existing issuer at cap failed unexpectedly: %v", err)
	}
	overflow := mustIssuer(t, "i_overflow", "https://cap.example.com", "https://cap.example.com/k", "aud_overflow", roleApp)
	wantReason(t, "65th issuer", CreateTokenIssuer(capTx, ids.ObjectID(2000), overflow, false), reasons.InvalidValue)
}

func TestTokenIssuerDefinitionSizeLimitOnAlter(t *testing.T) {
	tx := newMemTxn()
	roleApp := mustAuthRole(t, "app")
	if err := CreateRole(tx, roleApp, false); err != nil {
		t.Fatal(err)
	}
	largeAud := strings.Repeat("a", 600*1024)
	rec := mustIssuer(t, "big_iss", "https://big.example.com", "https://big.example.com/k", largeAud, roleApp)
	if err := CreateTokenIssuer(tx, 300, rec, false); err != nil {
		t.Fatalf("CREATE with 600 KiB audience: %v", err)
	}
	patch := defaultPatch()
	patch.RoleClaim = catalog.IssuerSet[authz.ClaimKey]{Value: mustClaim(t, strings.Repeat("r", 600*1024))}
	err := AlterTokenIssuer(tx, rec.Name, patch)
	wantReason(t, "ALTER exceeding definition size limit", err, reasons.SizeLimitExceeded)
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("expected *dberr.Error, got %T", err)
	}
	if got, ok := e.Value(reasons.MetadataLimit); !ok || got != "definition" {
		t.Errorf("metadata limit = (%q, %v), want (%q, true)", got, ok, "definition")
	}
}
