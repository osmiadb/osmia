package exec

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func seedTenantType(t *testing.T, tx *authTestTxn, id ids.ObjectID, name string) {
	t.Helper()
	nsTarget, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(catalog.NameKey(catalog.NoNamespace, catalog.PublicName), nsTarget); err != nil {
		t.Fatal(err)
	}
	nsDesc, err := catalog.EncodeDescriptor(&catalog.Namespace{ID: catalog.PublicID})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(catalog.DescriptorKey(catalog.PublicID), nsDesc); err != nil {
		t.Fatal(err)
	}
	tTarget, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindType, ID: id})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(catalog.NameKey(catalog.PublicID, name), tTarget); err != nil {
		t.Fatal(err)
	}
	tDesc, err := catalog.EncodeDescriptor(&catalog.NominalType{ID: id, Base: types.Of(types.String), IsTenant: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(catalog.DescriptorKey(id), tDesc); err != nil {
		t.Fatal(err)
	}
}

type authTestTxn struct {
	*pageTestTxn
	nextID ids.ObjectID
	checks []func(catalog.Reader) error
}

func newAuthTestTxn() *authTestTxn {
	return &authTestTxn{
		pageTestTxn: newPageTestTxn(nil),
		nextID:      100,
	}
}

func (a *authTestTxn) NewObjectID() (ids.ObjectID, error) {
	a.nextID++
	return a.nextID, nil
}

func (a *authTestTxn) DeferDDLCheck(fn func(catalog.Reader) error) {
	a.checks = append(a.checks, fn)
}

func (a *authTestTxn) runDeferred() error {
	for _, fn := range a.checks {
		if err := fn(nil); err != nil {
			return err
		}
	}
	return nil
}

func planAuthSQL(t *testing.T, sql string) plan.Plan {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("Parse(%q): %v", sql, perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{}, bind.Request{})
	if err != nil {
		t.Fatalf("Bind(%q): %v", sql, err)
	}
	return plan.Build(bound.Statement)
}

func execReasonOf(err error) reasons.Error {
	if err == nil {
		return reasons.Error{}
	}
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e.Reason()
	}
	return reasons.Error{}
}

func TestExecAuthTokenIssuerParkingHandoffAndUnscopedAdminIssuerGuard(t *testing.T) {
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	tx := newAuthTestTxn()
	tx.now = now
	d := ddlExecutor{tx: tx}

	run := func(sql string) error {
		t.Helper()
		_, err := d.execAuth(planAuthSQL(t, sql), now)
		return err
	}

	if err := run("CREATE ROLE app"); err != nil {
		t.Fatal(err)
	}
	// Create two pinned issuers on the same (issuer, audience).
	if err := run("CREATE TOKEN ISSUER a FOR 'https://idp.example.com' WITH (jwks_url = 'https://idp.example.com/k', audience = 'aud', subject = 'sub-1', roles = ARRAY['app'])"); err != nil {
		t.Fatal(err)
	}
	if err := run("CREATE TOKEN ISSUER b FOR 'https://idp.example.com' WITH (jwks_url = 'https://idp.example.com/k', audience = 'aud', subject = 'sub-2', roles = ARRAY['app'])"); err != nil {
		t.Fatal(err)
	}
	// Direct swap fails without parking.
	if err := run("ALTER TOKEN ISSUER a SET (subject = 'sub-2')"); execReasonOf(err) != reasons.InvalidRequest {
		t.Fatalf("direct swap = %v, want INVALID_REQUEST", err)
	}
	// Multi-statement parking ALTER handoff succeeds across uncommitted writes.
	if err := run("ALTER TOKEN ISSUER b SET (subject = 'sub-temp')"); err != nil {
		t.Fatalf("park b: %v", err)
	}
	if err := run("ALTER TOKEN ISSUER a SET (subject = 'sub-2')"); err != nil {
		t.Fatalf("move a to sub-2: %v", err)
	}
	if err := run("ALTER TOKEN ISSUER b SET (subject = 'sub-1')"); err != nil {
		t.Fatalf("move b to sub-1: %v", err)
	}
	// Verify generation counters incremented properly (a: 2, b: 3).
	generations := map[string]uint64{}
	span := catalog.IssuerSpan()
	if err := tx.Scan(nil, span.Start, span.End, func(_, value []byte) error {
		rec, err := catalog.DecodeTokenIssuerRecord(value)
		if err != nil {
			return err
		}
		generations[rec.Name.String()] = uint64(rec.Generation)
		return nil
	}); err != nil {
		t.Fatalf("scan issuers: %v", err)
	}
	if got, found := generations["a"]; !found || got != 2 {
		t.Fatalf("issuer a = (generation %d, found %t), want generation 2", got, found)
	}
	if got, found := generations["b"]; !found || got != 3 {
		t.Fatalf("issuer b = (generation %d, found %t), want generation 3", got, found)
	}

	// Dropping b and widening a to NULL in the same tx succeeds.
	if err := run("DROP TOKEN ISSUER b"); err != nil {
		t.Fatalf("drop b: %v", err)
	}
	if err := run("ALTER TOKEN ISSUER a SET (subject = NULL)"); err != nil {
		t.Fatalf("widen a after dropping b: %v", err)
	}
	if err := tx.runDeferred(); err != nil {
		t.Fatalf("unexpected deferred error: %v", err)
	}

	// Static admin token CAN be dropped when an unscoped admin TOKEN ISSUER exists,
	// and dropping or altering the last unscoped admin issuer then fails with INVALID_STATE.
	newRunner := func() (*authTestTxn, func(string) error) {
		t.Helper()
		atx := newAuthTestTxn()
		atx.now = now
		ed := ddlExecutor{tx: atx}
		return atx, func(sql string) error {
			t.Helper()
			_, err := ed.execAuth(planAuthSQL(t, sql), now)
			return err
		}
	}
	sum := sha256.Sum256([]byte("static-admin-secret"))
	tx2, run2 := newRunner()
	if err := run2("CREATE TOKEN adm_tok WITH (role = 'admin', sha256 = '" + hex.EncodeToString(sum[:]) + "')"); err != nil {
		t.Fatalf("create static admin token: %v", err)
	}
	if err := run2("CREATE TOKEN ISSUER adm_iss FOR 'https://adm.example.com' WITH (jwks_url = 'https://adm.example.com/k', audience = 'osmia', roles = ARRAY['admin'])"); err != nil {
		t.Fatalf("create unscoped admin issuer: %v", err)
	}
	if err := run2("DROP TOKEN adm_tok"); err != nil {
		t.Fatalf("DropToken adm_tok step: %v", err)
	}
	if err := tx2.runDeferred(); err != nil {
		t.Fatalf("DROP TOKEN adm_tok with unscoped admin issuer failed: %v", err)
	}

	// Dropping the last unscoped admin issuer fails with INVALID_STATE.
	txDrop, runDrop := newRunner()
	if err := runDrop("CREATE TOKEN ISSUER adm_iss FOR 'https://adm.example.com' WITH (jwks_url = 'https://adm.example.com/k', audience = 'osmia', roles = ARRAY['admin'])"); err != nil {
		t.Fatal(err)
	}
	if err := runDrop("DROP TOKEN ISSUER adm_iss"); err != nil {
		t.Fatal(err)
	}
	if err := txDrop.runDeferred(); execReasonOf(err) != reasons.InvalidState {
		t.Fatalf("drop last unscoped admin issuer = %v, want INVALID_STATE", err)
	}

	// Dropping the admin role from the last unscoped admin issuer fails with INVALID_STATE.
	txAlterRole, runAlterRole := newRunner()
	if err := runAlterRole("CREATE ROLE app"); err != nil {
		t.Fatal(err)
	}
	if err := runAlterRole("CREATE TOKEN ISSUER adm_iss FOR 'https://adm.example.com' WITH (jwks_url = 'https://adm.example.com/k', audience = 'osmia', roles = ARRAY['admin'])"); err != nil {
		t.Fatal(err)
	}
	if err := runAlterRole("ALTER TOKEN ISSUER adm_iss SET (roles = ARRAY['app'])"); err != nil {
		t.Fatal(err)
	}
	if err := txAlterRole.runDeferred(); execReasonOf(err) != reasons.InvalidState {
		t.Fatalf("strip admin from last unscoped admin issuer = %v, want INVALID_STATE", err)
	}

	// Scoping the last unscoped admin issuer to a tenant type fails with INVALID_STATE.
	txScope, runScope := newRunner()
	seedTenantType(t, txScope, 50, "ws_id")
	if err := runScope("CREATE TOKEN ISSUER adm_iss FOR 'https://adm.example.com' WITH (jwks_url = 'https://adm.example.com/k', audience = 'osmia', roles = ARRAY['admin'])"); err != nil {
		t.Fatal(err)
	}
	if err := runScope("ALTER TOKEN ISSUER adm_iss SET (tenant_type = 'ws_id', tenant_claim = 'ws')"); err != nil {
		t.Fatal(err)
	}
	if err := txScope.runDeferred(); execReasonOf(err) != reasons.InvalidState {
		t.Fatalf("scope last unscoped admin issuer = %v, want INVALID_STATE", err)
	}

	// Replacing the last unscoped admin issuer atomically in one tx succeeds.
	txSwap, runSwap := newRunner()
	if err := runSwap("CREATE TOKEN ISSUER adm_a FOR 'https://a.example.com' WITH (jwks_url = 'https://a.example.com/k', audience = 'osmia', roles = ARRAY['admin'])"); err != nil {
		t.Fatal(err)
	}
	if err := runSwap("DROP TOKEN ISSUER adm_a"); err != nil {
		t.Fatal(err)
	}
	if err := runSwap("CREATE TOKEN ISSUER adm_b FOR 'https://b.example.com' WITH (jwks_url = 'https://b.example.com/k', audience = 'osmia', roles = ARRAY['admin'])"); err != nil {
		t.Fatal(err)
	}
	if err := txSwap.runDeferred(); err != nil {
		t.Fatalf("atomic swap of unscoped admin issuer failed: %v", err)
	}

	// Revoking admin from a role held by the last unscoped admin issuer fails with INVALID_STATE.
	txRevoke, runRevoke := newRunner()
	if err := runRevoke("CREATE ROLE ops_admin"); err != nil {
		t.Fatal(err)
	}
	if err := runRevoke("GRANT admin TO ops_admin"); err != nil {
		t.Fatal(err)
	}
	if err := runRevoke("CREATE TOKEN ISSUER adm_iss FOR 'https://adm.example.com' WITH (jwks_url = 'https://adm.example.com/k', audience = 'osmia', roles = ARRAY['ops_admin'])"); err != nil {
		t.Fatal(err)
	}
	if err := runRevoke("REVOKE admin FROM ops_admin"); err != nil {
		t.Fatal(err)
	}
	if err := txRevoke.runDeferred(); execReasonOf(err) != reasons.InvalidState {
		t.Fatalf("revoke admin from last unscoped admin issuer role = %v, want INVALID_STATE", err)
	}

	// A tenant-scoped admin issuer does NOT protect the last static admin token.
	txScoped, runScoped := newRunner()
	seedTenantType(t, txScoped, 50, "ws_id")
	if err := runScoped("CREATE TOKEN adm_tok WITH (role = 'admin', sha256 = '" + hex.EncodeToString(sum[:]) + "')"); err != nil {
		t.Fatal(err)
	}
	if err := runScoped("CREATE TOKEN ISSUER scoped_adm FOR 'https://adm.example.com' WITH (jwks_url = 'https://adm.example.com/k', audience = 'osmia', roles = ARRAY['admin'], tenant_type = 'ws_id', tenant_claim = 'ws')"); err != nil {
		t.Fatal(err)
	}
	if err := runScoped("DROP TOKEN adm_tok"); err != nil {
		t.Fatal(err)
	}
	if err := txScoped.runDeferred(); execReasonOf(err) != reasons.InvalidState {
		t.Fatalf("drop last static admin token with only scoped admin issuer = %v, want INVALID_STATE", err)
	}
}
