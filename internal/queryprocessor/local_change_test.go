package queryprocessor

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type failingBarrierRouter struct {
	ShardRouter
	fail error
}

func (r failingBarrierRouter) AwaitJobStopBarrier(context.Context, StopBarrierTarget, logentry.LSN) error {
	return r.fail
}

func TestOnClientWriteVerifyCommitAuthPreconditionAndStopPoints(t *testing.T) {
	f := newFenceTest(t)
	batch(t, f.l,
		step("CREATE ROLE app"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO app"),
		step("GRANT INSERT ON TABLE public.r TO app"),
	)
	_, appLP := mintNamedToken(t, f.l, "app", "tok_lc", 91)
	appCap, err := auth.AuthorizeDataTx(appLP, f.tn)
	if err != nil {
		t.Fatal(err)
	}

	var calls int
	var failMark error
	f.l.onClientWrite = func() error {
		calls++
		return failMark
	}

	// 1. Write-nothing tx without idempotency key does not invoke onClientWrite.
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("SELECT 1")},
		Auth:   DataBatch(appCap),
	}); err != nil {
		t.Fatalf("noop batch: %v", err)
	}
	if calls != 0 {
		t.Fatalf("noop batch invoked onClientWrite %d times, want 0", calls)
	}

	// 2. Precondition failure (duplicate key) does not invoke onClientWrite.
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("INSERT INTO r (k) VALUES (10)")},
		Auth:   DataBatch(appCap),
	}); err != nil {
		t.Fatalf("seed insert: %v", err)
	}
	if calls != 1 {
		t.Fatalf("seed insert invoked onClientWrite %d times, want 1", calls)
	}
	calls = 0
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("INSERT INTO r (k) VALUES (10)")},
		Auth:   DataBatch(appCap),
	}); err == nil {
		t.Fatal("expected duplicate key precondition failure")
	}
	if calls != 0 {
		t.Fatalf("failed precondition invoked onClientWrite %d times, want 0", calls)
	}

	// 2b. Precondition failing inside tx.Request() (tx.WroteNothing() == false,
	// failure != nil) must not invoke onClientWrite.
	sPre, err := f.l.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	txPre := f.l.newTxWithShared(sPre, nil, newRequest(t.Context(), f.tn))
	if err := txPre.Put([]byte("precond-fail-key"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	missingID := catalog.ObjectID(999999)
	txPre.Require(txn.ObjectExists(missingID, missingID, catalog.KindTable, dberr.IdentOf(catalog.KindTable)))
	calls = 0
	_, err = f.l.commitCatalog(t.Context(), txPre, f.l.adj.Commit, commitrequest.DiskFullRejectClient, &commitAuth{
		principal: appCap.Principal(),
		tenant:    f.tn,
	}, commitEffects{})
	wantReason(t, "tx.Request failing precondition", err, reasons.ObjectNotFound)
	if calls != 0 {
		t.Fatalf("failing tx.Request precondition invoked onClientWrite %d times, want 0", calls)
	}

	// 3. verifyCommitAuth PERMISSION_DENIED inside commitCatalog does not invoke onClientWrite.
	if err := f.l.Transaction(t.Context(), Begin{Tenant: f.tn, Cap: appCap}, func(it *Interactive) (End, error) {
		if _, e := it.Execute(Step{SQL: "INSERT INTO r (k) VALUES (11)"}); e != nil {
			return Rollback, e
		}
		batch(t, f.l, step("REVOKE INSERT ON TABLE public.r FROM app"))
		calls = 0
		return Commit, nil
	}); err == nil {
		t.Fatal("expected PERMISSION_DENIED after revoke")
	} else {
		wantReason(t, "revoked commit", err, reasons.PermissionDenied)
	}
	if calls != 0 {
		t.Fatalf("verifyCommitAuth PERMISSION_DENIED invoked onClientWrite %d times, want 0", calls)
	}
	// Also call commitCatalog directly with the revoked commitAuth so disabling
	// the ordering inside commitCatalog itself is always caught.
	sRevoked, err := f.l.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	txRevoked := f.l.newTxWithShared(sRevoked, nil, newRequest(t.Context(), f.tn))
	if err := txRevoked.Put([]byte("revoked-direct-key"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	rTarget, found, err := catalog.Get(lastStateOf(t, f.l).Get).Name(catalog.PublicID, "r")
	if err != nil || !found {
		t.Fatalf("lookup r = (%+v, %t, %v)", rTarget, found, err)
	}
	calls = 0
	_, err = f.l.commitCatalog(t.Context(), txRevoked, f.l.adj.Commit, commitrequest.DiskFullRejectClient, &commitAuth{
		principal: appCap.Principal(),
		tenant:    f.tn,
		privileges: []idempotency.PrivilegeEntry{
			idempotency.ObjectPrivilege(idempotency.PrivTargetTable, authz.PrivInsert, catalog.PublicID, rTarget.ID),
		},
	}, commitEffects{})
	wantReason(t, "direct commitCatalog revoked auth", err, reasons.PermissionDenied)
	if calls != 0 {
		t.Fatalf("direct commitCatalog verifyCommitAuth PERMISSION_DENIED invoked onClientWrite %d times, want 0", calls)
	}

	// 4. Transaction that writes only the idempotency key record (no row change)
	// still counts as a write and invokes onClientWrite.
	batch(t, f.l,
		step("GRANT DELETE, SELECT ON TABLE public.r TO app"),
		step("GRANT INSERT ON TABLE public.r TO app"),
	)
	calls = 0
	idem := &Idempotency{
		Key:      "ro-idem-qp",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{7},
		Response: func() ([]byte, error) { return []byte("ok"), nil },
		Replay:   func([]byte) error { return nil },
	}
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("DELETE FROM r WHERE k = 999")},
		Key:    idem,
		Auth:   DataBatch(appCap),
	}); err != nil {
		t.Fatalf("idempotency-record-only batch: %v", err)
	}
	if calls != 1 {
		t.Fatalf("idempotency-record-only batch invoked onClientWrite %d times, want 1", calls)
	}

	// 5. Commit with ca == nil (internal upkeep) does not invoke onClientWrite.
	calls = 0
	s, err := f.l.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	tx := f.l.newTxWithShared(s, nil, newRequest(t.Context(), f.tn))
	if err := tx.Put([]byte("internal-test-key"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.l.commitCatalog(t.Context(), tx, f.l.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{}); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatalf("ca==nil commit invoked onClientWrite %d times, want 0", calls)
	}

	// 6. Stop before mark (onClientWrite fails): send is never called and no entry is committed.
	calls = 0
	markErr := errors.New("mark write failed")
	failMark = markErr
	sent := false
	s2, err := f.l.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	tx2 := f.l.newTxWithShared(s2, nil, newRequest(t.Context(), f.tn))
	if err := tx2.Put([]byte("must-not-commit"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	_, err = f.l.commitCatalog(t.Context(), tx2, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
		sent = true
		return commitrequest.Answer{}, nil
	}, commitrequest.DiskFullRejectClient, &commitAuth{principal: appCap.Principal(), tenant: f.tn}, commitEffects{})
	if !errors.Is(err, markErr) {
		t.Fatalf("commitCatalog err = %v, want %v", err, markErr)
	}
	if sent {
		t.Fatal("send was called even though onClientWrite failed")
	}

	// 7. Stop between mark and entry (send fails after onClientWrite succeeded): mark ran.
	calls = 0
	failMark = nil
	sendErr := errors.New("killed before commit")
	s3, err := f.l.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	tx3 := f.l.newTxWithShared(s3, nil, newRequest(t.Context(), f.tn))
	if err := tx3.Put([]byte("killed-after-mark"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	_, err = f.l.commitCatalog(t.Context(), tx3, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
		return commitrequest.Answer{}, sendErr
	}, commitrequest.DiskFullRejectClient, &commitAuth{principal: appCap.Principal(), tenant: f.tn}, commitEffects{})
	if !errors.Is(err, sendErr) {
		t.Fatalf("commitCatalog send err = %v, want %v", err, sendErr)
	}
	if calls != 1 {
		t.Fatalf("stop between mark and entry invoked onClientWrite %d times, want 1", calls)
	}
}

// TestOnClientWriteCrossTenantKillJobFailingAfterStep1 verifies that
// pauseCrossTenantDMLOnce invokes onClientWrite even though it commits without
// a commitAuth, so a KILL JOB that fails after step 1 still marks the directory.
func TestOnClientWriteCrossTenantKillJobFailingAfterStep1(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
	j := startCrossUpdate(t, l, "a")

	var calls int
	l.onClientWrite = func() error {
		calls++
		return nil
	}
	barrierErr := errors.New("barrier failed after step 1")
	origRouter := l.router
	l.router = failingBarrierRouter{ShardRouter: origRouter, fail: barrierErr}
	defer func() { l.router = origRouter }()

	_, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("KILL JOB '%s'", j), nil, internalcap.MintLoopbackJob())
	if !errors.Is(err, barrierErr) {
		t.Fatalf("KILL JOB err = %v, want %v", err, barrierErr)
	}
	if calls != 1 {
		t.Fatalf("cross-tenant KILL JOB failing after step 1 invoked onClientWrite %d times, want 1", calls)
	}
}
