package interactive

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type stubRef struct {
	conflict bool
	view     snapshots.View
}

func (r *stubRef) ReadIndex(context.Context) (logentry.LSN, error) { return 0, nil }
func (r *stubRef) View() (snapshots.View, error)                   { return r.view, nil }
func (r *stubRef) PublishedLSN() logentry.LSN                      { return 1 }
func (r *stubRef) Wait(context.Context, logentry.LSN) error        { return nil }
func (r *stubRef) Check(logentry.LSN, []commitrequest.Range) (commitrequest.Reason, int, bool) {
	return commitrequest.Conflict, 0, r.conflict
}

type stubView struct {
	snapshots.View
	lsn    logentry.LSN
	catVer logentry.LSN
}

func (v *stubView) LSN() logentry.LSN            { return v.lsn }
func (v *stubView) CatalogVersion() logentry.LSN { return v.catVer }
func (v *stubView) Close() error                 { return nil }

type stubBarrier struct{}

func (stubBarrier) WaitRefTickets(context.Context, keyspace.Tenant) error { return nil }
func (stubBarrier) WaitAllRefTickets(context.Context) error               { return nil }

func TestLazySharedRejectsConflictAndCatalogMismatch(t *testing.T) {
	reg := snapshots.NewRegistry(func() time.Time { return time.Unix(10, 0) })
	cats := catalog.NewVersions()
	local := snapshots.OpenHandle(&stubView{lsn: 1, catVer: 5}, reg, time.Unix(10, 0), cats)
	defer func() {
		if err := local.Close(); err != nil {
			t.Errorf("local.Close: %v", err)
		}
	}()

	rowKey, err := tablekey.TableRowPrefix(42, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	refAccess := func(ref sharedrefs.Ref) sharedrefs.RefAccess {
		role, err := sharedrefs.TenantShard(sharedrefs.TenantAccess{
			ShardID: "shard_1",
			Barrier: stubBarrier{},
			Ref:     ref,
		})
		if err != nil {
			t.Fatal(err)
		}
		coord := sharedrefs.NewCoordinator(sharedrefs.Deps{
			Role:              role,
			Snapshots:         reg,
			Catalogs:          cats,
			Now:               func() time.Time { return time.Unix(10, 0) },
			ReadLSN:           nil,
			ConfirmedSnapshot: nil,
			SnapshotAt:        nil,
			CatchUpCatalog:    nil,
			MinCatalogVersion: nil,
		})
		ta, ok := coord.TenantAccess()
		if !ok {
			t.Fatal("tenant coordinator has no TenantAccess")
		}
		return ta.RefAccess
	}

	mismatchRef := &stubRef{view: &stubView{lsn: 2, catVer: 6}}
	mismatch := &lazyShared{
		ref:   refAccess(mismatchRef),
		snaps: reg,
		ctx:   t.Context(),
		local: local,
		floor: 1,
	}
	if err := mismatch.verify(rowKey); err == nil {
		t.Fatal("verify must fail when projection catalog version is newer than local")
	}

	conflictRef := &stubRef{conflict: true, view: &stubView{lsn: 2, catVer: 5}}
	conflict := &lazyShared{
		ref:   refAccess(conflictRef),
		snaps: reg,
		ctx:   t.Context(),
		local: local,
		floor: 1,
	}
	if err := conflict.verify(rowKey); err == nil {
		t.Fatal("verify must fail when Ref.Check reports conflict")
	}
	if err := conflict.Close(); err != nil {
		t.Fatalf("conflict.Close: %v", err)
	}
}

func TestSessionExpireSkipsWhenLockedAndEndsOnce(t *testing.T) {
	ended := 0
	gates := slotgate.New(func(_ slotgate.Kind, n int) {
		if n == 0 {
			ended++
		}
	})
	if err := gates.Begin(slotgate.KindInteractive); err != nil {
		t.Fatal(err)
	}
	var it Session[struct{}]
	it.deps.Slots = gates
	it.deps.Kind = slotgate.KindInteractive
	it.deps.OnEnd = func(error) {}
	reg := snapshots.NewRegistry(func() time.Time { return time.Unix(10, 0) })
	cats := catalog.NewVersions()
	h := snapshots.OpenHandle(&stubView{lsn: 1, catVer: 1}, reg, time.Unix(10, 0), cats)
	it.tx = txn.New(h, nil, nil)
	it.mu.Lock()
	it.expire(errors.New("must skip"))
	it.mu.Unlock()
	if it.tx == nil || ended != 0 {
		t.Fatal("expire must do nothing while session mutex is held")
	}
	boom := errors.New("expired")
	it.expire(boom)
	if it.tx != nil || !errors.Is(it.err, boom) || ended != 1 {
		t.Fatalf("expire = (tx=%v err=%v ended=%d), want (nil, boom, 1)", it.tx, it.err, ended)
	}
	it.end(errors.New("second"))
	if !errors.Is(it.err, boom) || ended != 1 {
		t.Fatalf("second end overwrote err=%v or double-ended=%d", it.err, ended)
	}
}

func TestRecordStepAuthDeduplicatesPrivilegesAndAuditsWithoutLimit(t *testing.T) {
	reg := snapshots.NewRegistry(func() time.Time { return time.Unix(10, 0) })
	cats := catalog.NewVersions()
	h := snapshots.OpenHandle(&stubView{lsn: 1, catVer: 1}, reg, time.Unix(10, 0), cats)
	defer func() {
		if err := h.Close(); err != nil {
			t.Errorf("h.Close: %v", err)
		}
	}()
	req := account.NewRequest(t.Context(), tenant.Key{}, account.User)
	it := &Session[struct{}]{
		tx:        txn.New(h, nil, req),
		admission: admitOwn{},
	}
	hooks := it.stepHooks(0)
	pe := idempotency.ObjectPrivilege(idempotency.PrivTargetTable, authz.PrivInsert, ids.ObjectID(1), ids.ObjectID(2))
	purge := AuditEntry{Statement: dberr.Sprintf("PURGE TENANT FORCE")}
	fence := AuditEntry{Statement: dberr.Sprintf("FENCE TENANT")}
	if err := hooks.RecordStepAuth([]idempotency.PrivilegeEntry{pe, pe}, false, opt.Some(purge)); err != nil {
		t.Fatalf("first RecordStepAuth: %v", err)
	}
	if err := hooks.RecordStepAuth([]idempotency.PrivilegeEntry{pe}, false, opt.Some(fence)); err != nil {
		t.Fatalf("second RecordStepAuth: %v", err)
	}
	for range 1000 {
		if err := hooks.RecordStepAuth([]idempotency.PrivilegeEntry{pe}, false, opt.Some(purge)); err != nil {
			t.Fatalf("repeated RecordStepAuth: %v", err)
		}
	}
	if got := it.tx.Account().ReadRecord(); got != 0 {
		t.Fatalf("RecordStepAuth charged read_record = %d, want 0", got)
	}
	if len(it.privs) != 1 || len(it.audits) != 2 {
		t.Fatalf("len(privs)=%d len(audits)=%d, want 1 and 2 distinct entries", len(it.privs), len(it.audits))
	}
	if it.audits[0].count != 1001 || it.audits[1].count != 1 {
		t.Fatalf("counts = [%d, %d], want [1001, 1]", it.audits[0].count, it.audits[1].count)
	}
	expanded := it.expandedAudits()
	if len(expanded) != 1002 {
		t.Fatalf("len(expandedAudits()) = %d, want 1002", len(expanded))
	}
	// First-seen insertion order is preserved: 1001 purge lines followed by 1 fence line.
	for i := range 1001 {
		if expanded[i].Statement.String() != "PURGE TENANT FORCE" {
			t.Fatalf("expanded[%d] = %q, want PURGE TENANT FORCE", i, expanded[i].Statement.String())
		}
	}
	if expanded[1001].Statement.String() != "FENCE TENANT" {
		t.Fatalf("expanded[1001] = %q, want FENCE TENANT", expanded[1001].Statement.String())
	}
}

func TestSessionMapsErrorsViaCallbackNotContextCause(t *testing.T) {
	newSession := func(t *testing.T, mapFn func(error) error, runStep func() error, commitErr error) (*Session[struct{}], *[]string) {
		t.Helper()
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(dberr.New(reasons.Unauthenticated, "evicted"))
		gates := slotgate.New(func(slotgate.Kind, int) {})
		if err := gates.Begin(slotgate.KindInteractive); err != nil {
			t.Fatal(err)
		}
		reg := snapshots.NewRegistry(func() time.Time { return time.Unix(10, 0) })
		cats := catalog.NewVersions()
		h := snapshots.OpenHandle(&stubView{lsn: 1, catVer: 1}, reg, time.Unix(10, 0), cats)
		var events []string
		it := &Session[struct{}]{
			ctx:       ctx,
			tx:        txn.New(h, nil, account.NewRequest(ctx, tenant.Key{}, account.User)),
			admission: admitOwn{},
			deps: Deps[struct{}]{
				Kind:              slotgate.KindInteractive,
				CatchUpShard:      opt.None[ids.ShardID](),
				Wall:              nil,
				Clock:             nil,
				Saver:             nil,
				Fences:            nil,
				Slots:             gates,
				Snapshots:         nil,
				SharedRefs:        nil,
				Keys:              nil,
				Records:           nil,
				ConfirmedSnapshot: nil,
				CatchUpRequested:  nil,
				CatchUpCatalog:    nil,
				NewTx:             nil,
				NewTxCustomShared: nil,
				CheckDatabaseID:   nil,
				CheckMinWatermark: nil,
				OnCommitWatermark: nil,
				OnReplayWatermark: nil,
				CommitTx: func(context.Context, *txn.Tx, commitrequest.DiskFullPolicy, CommitAuth) (opt.Val[commitrequest.CommitPos], logentry.LSN, error) {
					return opt.None[commitrequest.CommitPos](), 0, commitErr
				},
				PeekReplayAuth: nil,
				VerifyCommitAuth: func(context.Context, authz.Principal, tenant.Key, logentry.LSN, []idempotency.PrivilegeEntry, bool) error {
					return nil
				},
				FenceError: nil,
				DiskFull:   nil,
				RunStep: func(*txn.Tx, int, struct{}, bool, StepHooks) (exec.Result, error) {
					return exec.Result{}, runStep()
				},
				TxCommitted: func() {},
				OnIdle:      func() { events = append(events, "idle") },
				OnRunning:   func() { events = append(events, "running") },
				OnEnd:       func(error) { events = append(events, "end") },
				MapErr:      mapFn,
			},
		}
		return it, &events
	}

	t.Run("Execute does not rewrite context.Canceled to UNAUTHENTICATED", func(t *testing.T) {
		mapped := 0
		it, _ := newSession(t, func(err error) error {
			mapped++
			return err
		}, func() error { return context.Canceled }, nil)
		_, err := it.Execute(struct{}{})
		if !errors.Is(err, context.Canceled) || mapped != 1 {
			t.Fatalf("Execute = (%v, mapped=%d), want (context.Canceled, 1)", err, mapped)
		}
	})

	t.Run("commit does not rewrite context.Canceled to UNAUTHENTICATED", func(t *testing.T) {
		mapped := 0
		it, _ := newSession(t, func(err error) error {
			mapped++
			return err
		}, func() error { return nil }, context.Canceled)
		err := it.commit(it.ctx)
		if !errors.Is(err, context.Canceled) || mapped != 1 {
			t.Fatalf("commit = (%v, mapped=%d), want (context.Canceled, 1)", err, mapped)
		}
	})

	t.Run("fail routes error through MapErr", func(t *testing.T) {
		sentinel := errors.New("mapped")
		it, _ := newSession(t, func(err error) error {
			if errors.Is(err, context.Canceled) {
				return sentinel
			}
			return err
		}, func() error { return nil }, nil)
		err := it.fail(context.Canceled)
		if !errors.Is(err, sentinel) {
			t.Fatalf("fail = %v, want sentinel", err)
		}
	})
}
