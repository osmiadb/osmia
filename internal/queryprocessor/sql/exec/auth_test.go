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
)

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

func TestExecAuthTokenIssuerParkingHandoffAndStaticAdminGuard(t *testing.T) {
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
	rawA, foundA, err := tx.Lookup(catalog.IssuerKey(101))
	if err != nil || !foundA {
		t.Fatalf("lookup issuer a: (%v, %v)", foundA, err)
	}
	recA, err := catalog.DecodeTokenIssuerRecord(rawA)
	if err != nil || recA.Generation != 2 {
		t.Fatalf("issuer a = (%+v, %v), want generation 2", recA, err)
	}
	rawB, foundB, err := tx.Lookup(catalog.IssuerKey(102))
	if err != nil || !foundB {
		t.Fatalf("lookup issuer b: (%v, %v)", foundB, err)
	}
	recB, err := catalog.DecodeTokenIssuerRecord(rawB)
	if err != nil || recB.Generation != 3 {
		t.Fatalf("issuer b = (%+v, %v), want generation 3", recB, err)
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

	// Static admin token CANNOT be dropped even when an unscoped admin TOKEN ISSUER exists.
	tx2 := newAuthTestTxn()
	tx2.now = now
	d2 := ddlExecutor{tx: tx2}
	run2 := func(sql string) error {
		t.Helper()
		_, err := d2.execAuth(planAuthSQL(t, sql), now)
		return err
	}
	sum := sha256.Sum256([]byte("static-admin-secret"))
	if err := run2("CREATE TOKEN adm_tok WITH (role = 'admin', sha256 = '" + hex.EncodeToString(sum[:]) + "')"); err != nil {
		t.Fatalf("create static admin token: %v", err)
	}
	if err := run2("CREATE TOKEN ISSUER adm_iss FOR 'https://adm.example.com' WITH (jwks_url = 'https://adm.example.com/k', audience = 'osmia', roles = ARRAY['admin'])"); err != nil {
		t.Fatalf("create unscoped admin issuer: %v", err)
	}
	if err := run2("DROP TOKEN adm_tok"); err != nil {
		t.Fatalf("DropToken adm_tok step: %v", err)
	}
	if err := tx2.runDeferred(); execReasonOf(err) != reasons.InvalidState {
		t.Fatalf("expected deferred last-admin guard INVALID_STATE even with unscoped admin issuer, got %v", err)
	}
}
