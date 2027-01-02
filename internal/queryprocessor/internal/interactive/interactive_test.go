package interactive

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/admission"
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
	// written is a key that a later transaction wrote.
	written []byte
	view    snapshots.View
}

func (r *stubRef) ReadIndex(context.Context) (logentry.LSN, error) { return 0, nil }
func (r *stubRef) View() (snapshots.View, error)                   { return r.view, nil }
func (r *stubRef) PublishedLSN() logentry.LSN                      { return 1 }
func (r *stubRef) Wait(context.Context, logentry.LSN) error        { return nil }
func (r *stubRef) Check(_ logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool) {
	wrote := r.written != nil && slices.ContainsFunc(reads, func(read commitrequest.Range) bool {
		return keyspace.Span{Start: read.Lower, End: read.Upper}.Contains(r.written)
	})
	return commitrequest.Conflict, 0, r.conflict || wrote
}

type stubView struct {
	snapshots.View
	lsn    logentry.LSN
	catVer logentry.LSN
}

func (v *stubView) LSN() logentry.LSN              { return v.lsn }
func (v *stubView) CatalogVersion() logentry.LSN   { return v.catVer }
func (v *stubView) LeaderTime() opt.Val[ids.Stamp] { return opt.None[ids.Stamp]() }
func (v *stubView) Close() error                   { return nil }

type stubBarrier struct{}

func (stubBarrier) WaitRefTickets(context.Context, keyspace.Tenant) error { return nil }
func (stubBarrier) WaitAllRefTickets(context.Context) error               { return nil }

func TestLazySharedRejectsConflictAndCatalogMismatch(t *testing.T) {
	m0 := clock.MonoFromElapsed(0)
	reg := snapshots.NewRegistry(func() clock.Mono { return m0 })
	cats := catalog.NewVersions()
	local := snapshots.OpenHandle(&stubView{lsn: 1, catVer: 5}, reg, time.Unix(10, 0), m0, cats)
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
			MonoNow:           func() clock.Mono { return m0 },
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

	// A write to any row data of the table that the transaction reads is a
	// conflict.
	for name, key := range sharedDataKeys(t, 42) {
		written := &lazyShared{
			ref:   refAccess(&stubRef{written: key, view: &stubView{lsn: 2, catVer: 5}}),
			snaps: reg,
			ctx:   t.Context(),
			local: local,
			floor: 1,
		}
		if err := written.verify(rowKey); err == nil {
			t.Errorf("verify passed after a write to the %s", name)
		}
		if err := written.Close(); err != nil {
			t.Fatalf("written.Close: %v", err)
		}
	}
}

// sharedDataKeys returns one key of each kind of row data of the table id: a
// row, an entry of an index and of a unique constraint, and the row ID map.
func sharedDataKeys(t *testing.T, id catalog.ObjectID) map[string][]byte {
	t.Helper()
	all := keyspace.AllTenants()
	ix, err := tablekey.IndexEntrySpan(id, 1, all)
	if err != nil {
		t.Fatal(err)
	}
	unique, err := tablekey.UniqueEntrySpan(id, 1, all)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]byte{}
	for name, span := range map[string]keyspace.Span{
		"row":          tablekey.TableRowGroupSpan(id),
		"index entry":  ix,
		"unique entry": unique,
		"row ID map":   tablekey.RowIdMapGroupSpan(id),
	} {
		out[name] = append(slices.Clone(span.Start), 1)
	}
	return out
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
	m0 := clock.MonoFromElapsed(0)
	reg := snapshots.NewRegistry(func() clock.Mono { return m0 })
	cats := catalog.NewVersions()
	h := snapshots.OpenHandle(&stubView{lsn: 1, catVer: 1}, reg, time.Unix(10, 0), m0, cats)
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
	m0 := clock.MonoFromElapsed(0)
	reg := snapshots.NewRegistry(func() clock.Mono { return m0 })
	cats := catalog.NewVersions()
	h := snapshots.OpenHandle(&stubView{lsn: 1, catVer: 1}, reg, time.Unix(10, 0), m0, cats)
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
		m0 := clock.MonoFromElapsed(0)
		reg := snapshots.NewRegistry(func() clock.Mono { return m0 })
		cats := catalog.NewVersions()
		h := snapshots.OpenHandle(&stubView{lsn: 1, catVer: 1}, reg, time.Unix(10, 0), m0, cats)
		var events []string
		it := &Session[struct{}]{
			ctx:       ctx,
			tx:        txn.New(h, nil, account.NewRequest(ctx, tenant.Key{}, account.User)),
			admission: admitOwn{},
			deps: Deps[struct{}]{
				Kind:              slotgate.KindInteractive,
				CatchUpShard:      opt.None[ids.ShardID](),
				Wall:              nil,
				DeletableUpTo:     nil,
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
				CheckDatabaseID:   func() error { return nil },
				CheckMinWatermark: func(context.Context, tenant.Key, string) (logentry.LSN, logentry.LSN, opt.Val[logentry.LSN], error) {
					return 0, 0, opt.None[logentry.LSN](), nil
				},
				CheckAfterStamp: func(string) (ids.Stamp, error) { return 0, nil },
				OnCommitWatermark: func(opt.Val[commitrequest.CommitPos], logentry.LSN, logentry.LSN, opt.Val[logentry.LSN], logentry.LSN, opt.Val[ids.Stamp], opt.Val[ids.Stamp]) error {
					return nil
				},
				OnReplayWatermark: func(opt.Val[commitrequest.CommitPos]) error { return nil },
				CommitTx: func(context.Context, *txn.Tx, commitrequest.DiskFullPolicy, CommitAuth, opt.Val[ids.Stamp]) (opt.Val[commitrequest.CommitPos], logentry.LSN, error) {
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
		if err := it.fail(context.Canceled); !errors.Is(err, sentinel) {
			t.Fatalf("fail = %v, want sentinel", err)
		}
	})
}

func TestInteractiveRecordedUsesDeletableUpToBehindWallClock(t *testing.T) {
	tn, err := tenant.Parse(ids.TenantTypeID(1), "acme", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	recKey, err := idempotency.RecordKey(tn, "k-d")
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Unix(10_000, 0).UTC()
	// Record committed at t0-2h with TTL 1h -> expired on W (t0), valid on D (t0-2h).
	hash := sha256.Sum256([]byte("orig"))
	pos := commitrequest.CommitPos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1}
	recVal := idempotency.RecordMark(recKey, idempotency.RecordOfTransaction, fencetoken.Digest{}, hash, time.Hour, []byte{0}, []byte("cached")).FillCommitPos(t0.Add(-2*time.Hour), pos, opt.None[[]byte]())
	snap := &mapView{lsn: 5, catVer: 2, kv: map[string][]byte{string(recKey): recVal}}

	var replayed []byte
	cutoff := t0.Add(-2 * time.Hour)
	deps := testInteractiveDeps(t, []*mapView{snap},
		func() error { return nil },
		func(opt.Val[commitrequest.CommitPos], logentry.LSN, logentry.LSN, opt.Val[logentry.LSN], logentry.LSN, opt.Val[ids.Stamp], opt.Val[ids.Stamp]) error {
			return nil
		},
		func(opt.Val[commitrequest.CommitPos]) error { return nil },
	)
	deps.DeletableUpTo = func() ids.EpochMicros { return ids.EpochMicrosOf(cutoff) }
	bodyRan := false
	err = Run(t.Context(), deps, Begin{
		Tenant:       tn,
		ReadOnly:     false,
		Fence:        fencetoken.Digest{},
		MinWatermark: "",
		Tag:          opt.None[ids.Tag](),
		TraceID:      "",
		TargetShard:  "",
		Cap:          testDataTxCap(t, tn),
		Key: &Key{
			Key:      "k-d",
			TTL:      time.Hour,
			Hash:     hash,
			Response: func() ([]byte, error) { return nil, nil },
			Replay:   func(resp []byte, _ logentry.LSN) error { replayed = resp; return nil },
		},
	}, func(*Session[struct{}]) (End, error) {
		bodyRan = true
		return Rollback, nil
	})
	if err != nil {
		t.Fatalf("Run with D < expires: %v", err)
	}
	if bodyRan || string(replayed) != "cached" {
		t.Fatalf("with D < expires: bodyRan=%v replayed=%q, want (false, \"cached\")", bodyRan, replayed)
	}

	// Once DeletableUpTo reaches W (past expires), the session executes anew.
	cutoff = t0
	replayed = nil
	bodyRan = false
	err = Run(t.Context(), deps, Begin{
		Tenant:       tn,
		ReadOnly:     false,
		Fence:        fencetoken.Digest{},
		MinWatermark: "",
		Tag:          opt.None[ids.Tag](),
		TraceID:      "",
		TargetShard:  "",
		Cap:          testDataTxCap(t, tn),
		Key: &Key{
			Key:      "k-d",
			TTL:      time.Hour,
			Hash:     hash,
			Response: func() ([]byte, error) { return nil, nil },
			Replay:   func(resp []byte, _ logentry.LSN) error { replayed = resp; return nil },
		},
	}, func(*Session[struct{}]) (End, error) {
		bodyRan = true
		return Rollback, nil
	})
	if err != nil {
		t.Fatalf("Run with D == W: %v", err)
	}
	if !bodyRan || len(replayed) != 0 {
		t.Fatalf("with D == W: bodyRan=%v replayed=%q, want (true, \"\")", bodyRan, replayed)
	}
}

type mapView struct {
	snapshots.View
	lsn    logentry.LSN
	catVer logentry.LSN
	lt     opt.Val[ids.Stamp]
	kv     map[string][]byte
}

func (v *mapView) LSN() logentry.LSN              { return v.lsn }
func (v *mapView) CatalogVersion() logentry.LSN   { return v.catVer }
func (v *mapView) LeaderTime() opt.Val[ids.Stamp] { return v.lt }
func (v *mapView) Close() error                   { return nil }
func (v *mapView) Get(key []byte) ([]byte, bool, error) {
	val, ok := v.kv[string(key)]
	return val, ok, nil
}
func (v *mapView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return nil
}

func testInteractiveDeps(t *testing.T, views []*mapView, checkDB func() error, onCommit func(opt.Val[commitrequest.CommitPos], logentry.LSN, logentry.LSN, opt.Val[logentry.LSN], logentry.LSN, opt.Val[ids.Stamp], opt.Val[ids.Stamp]) error, onReplay func(opt.Val[commitrequest.CommitPos]) error) Deps[struct{}] {
	t.Helper()
	t0 := time.Unix(100, 0)
	m0 := clock.MonoFromElapsed(0)
	reg := snapshots.NewRegistry(func() clock.Mono { return m0 })
	cats := catalog.NewVersions()
	gates := slotgate.New(func(slotgate.Kind, int) {})
	role := sharedrefs.SingleShard()
	var opens int
	open := func(minLSN logentry.LSN) (*snapshots.Handle, error) {
		v := views[min(opens, len(views)-1)]
		if minLSN > 0 {
			v = views[len(views)-1]
		}
		opens++
		return snapshots.OpenHandle(v, reg, t0, m0, cats), nil
	}
	coord := sharedrefs.NewCoordinator(sharedrefs.Deps{
		Role:              role,
		Snapshots:         reg,
		Catalogs:          cats,
		Now:               func() time.Time { return t0 },
		MonoNow:           func() clock.Mono { return m0 },
		ReadLSN:           func(context.Context) (logentry.LSN, error) { return views[len(views)-1].lsn, nil },
		ConfirmedSnapshot: func(_ context.Context, minLSN logentry.LSN) (*snapshots.Handle, error) { return open(minLSN) },
		SnapshotAt:        func(_ context.Context, lsn logentry.LSN, _ bool) (*snapshots.Handle, error) { return open(lsn) },
		CatchUpCatalog:    func(context.Context, logentry.LSN, ...ids.ShardID) error { return nil },
		MinCatalogVersion: func(context.Context) (logentry.LSN, bool) { return 0, false },
	})
	return Deps[struct{}]{
		Kind:              slotgate.KindInteractive,
		CatchUpShard:      opt.None[ids.ShardID](),
		Wall:              nil,
		DeletableUpTo:     func() ids.EpochMicros { return ids.EpochMicrosOf(t0) },
		Saver:             nil,
		Fences:            nil,
		Slots:             gates,
		Snapshots:         reg,
		SharedRefs:        coord,
		Keys:              &idempotency.Keys{},
		Records:           idempotency.NewCounter(func(int64, int64) {}),
		ConfirmedSnapshot: func(_ context.Context, minLSN logentry.LSN) (*snapshots.Handle, error) { return open(minLSN) },
		CatchUpRequested:  func(context.Context, ...ids.ShardID) error { return nil },
		CatchUpCatalog:    func(context.Context, logentry.LSN, ...ids.ShardID) error { return nil },
		NewTx: func(s, _ *snapshots.Handle, req *account.Request) *txn.Tx {
			return txn.New(s, nil, req)
		},
		NewTxCustomShared: func(s *snapshots.Handle, shared txn.Snapshot, req *account.Request) *txn.Tx {
			return txn.NewWithShared(s, shared, nil, req)
		},
		CommitTx: func(context.Context, *txn.Tx, commitrequest.DiskFullPolicy, CommitAuth, opt.Val[ids.Stamp]) (opt.Val[commitrequest.CommitPos], logentry.LSN, error) {
			return opt.None[commitrequest.CommitPos](), views[len(views)-1].lsn, nil
		},
		CheckDatabaseID: checkDB,
		CheckMinWatermark: func(context.Context, tenant.Key, string) (logentry.LSN, logentry.LSN, opt.Val[logentry.LSN], error) {
			return views[len(views)-1].lsn, views[len(views)-1].catVer, opt.None[logentry.LSN](), nil
		},
		CheckAfterStamp:   func(string) (ids.Stamp, error) { return 0, nil },
		OnCommitWatermark: onCommit,
		OnReplayWatermark: onReplay,
		PeekReplayAuth: func(context.Context, authz.Principal, tenant.Key, logentry.LSN, idempotency.Record) (admission.ReplayAuthOutcome, error) {
			return admission.ReplayAuthAllowed(), nil
		},
		VerifyCommitAuth: func(context.Context, authz.Principal, tenant.Key, logentry.LSN, []idempotency.PrivilegeEntry, bool) error {
			return nil
		},
		FenceError: func(_ tenant.Key, err error) error { return err },
		DiskFull:   func() bool { return false },
		RunStep: func(*txn.Tx, int, struct{}, bool, StepHooks) (exec.Result, error) {
			return exec.Result{}, nil
		},
		TxCommitted: func() {},
		OnIdle:      func() {},
		OnRunning:   func() {},
		OnEnd:       func(error) {},
		MapErr:      func(err error) error { return err },
	}
}

type stubAdminAuthSnap struct {
	authz.Snapshot
	entry authz.TokenEntry
}

func (s stubAdminAuthSnap) AuthEnabled() bool { return true }
func (s stubAdminAuthSnap) LookupTokenByDigest(d authz.TokenDigest) (authz.TokenEntry, bool) {
	return s.entry, d == s.entry.Digest
}
func (s stubAdminAuthSnap) TokenByID(id ids.ObjectID) (authz.TokenEntry, bool) {
	return s.entry, id == s.entry.ID
}
func (s stubAdminAuthSnap) ExpandRoles(direct []authz.RoleName) []authz.RoleName {
	return direct
}
func (s stubAdminAuthSnap) HasPrivilege([]authz.RoleName, authz.RequiredPrivilege) bool {
	return true
}

func testDataTxCap(t *testing.T, tn tenant.Key) auth.DataTxCap {
	t.Helper()
	var buf [32]byte
	buf[0] = 7
	raw := "osmia_tok_" + base64.RawURLEncoding.EncodeToString(buf[:])
	sum := sha256.Sum256([]byte(raw))
	name, err := authz.ParseTokenName("tok_test")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	snap := stubAdminAuthSnap{entry: authz.TokenEntry{
		ID:         1,
		Name:       name,
		Role:       authz.RoleAdmin(),
		Digest:     authz.NewTokenDigest(sum),
		Generation: 1,
		CreatedAt:  now,
	}}
	p, af := auth.AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(raw), clock.WallOf(now), snap, nil)
	if af != nil {
		t.Fatalf("AuthenticateBearer: %v", af)
	}
	lp, af := auth.VerifyLiveCredential(p, clock.WallOf(now), snap)
	if af != nil {
		t.Fatalf("VerifyLiveCredential: %v", af)
	}
	dc, err := auth.AuthorizeDataTx(lp, tn)
	if err != nil {
		t.Fatalf("AuthorizeDataTx: %v", err)
	}
	return dc
}

func TestNeedReopenTakeOverToOwnReplaysOrRejectsKeyReuse(t *testing.T) {
	tn, err := tenant.Parse(ids.TenantTypeID(1), "acme", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	kt := sharedrefs.RefTenant(tn)
	fenceKey, err := keyspace.TenantFenceKey(kt)
	if err != nil {
		t.Fatal(err)
	}
	recKey, err := idempotency.RecordKey(tn, "k-reopen")
	if err != nil {
		t.Fatal(err)
	}
	rawTok, err := fencetoken.GenerateFenceToken(fixedZeroReader{})
	if err != nil {
		t.Fatal(err)
	}
	token, err := fencetoken.Parse(rawTok)
	if err != nil {
		t.Fatal(err)
	}
	fenceVal := keyspace.EncodeTenantFence(keyspace.TenantFence{
		FenceID:     [16]byte{1},
		TokenDigest: token.Sum(),
	})
	hash := sha256.Sum256([]byte("orig"))
	pos := commitrequest.CommitPos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1}
	recVal := idempotency.RecordMark(recKey, idempotency.RecordOfTransaction, fencetoken.Digest{}, hash, time.Hour, []byte{0}, []byte("cached")).FillCommitPos(time.Unix(100, 0), pos, opt.None[[]byte]())

	// Snapshot 1 is fenced (admitTakeOver); snapshot 2 is unfenced (admitOwn)
	// and holds a valid recorded idempotency entry.
	snap1 := &mapView{lsn: 1, catVer: 1, kv: map[string][]byte{
		string(fenceKey): fenceVal,
		string(recKey):   recVal,
	}}
	snap2 := &mapView{lsn: 5, catVer: 2, kv: map[string][]byte{
		string(recKey): recVal,
	}}

	t.Run("matching hash replays recorded entry with watermark", func(t *testing.T) {
		var replayed []byte
		var replayedPos opt.Val[commitrequest.CommitPos]
		deps := testInteractiveDeps(t, []*mapView{snap1, snap2},
			func() error { return nil },
			func(opt.Val[commitrequest.CommitPos], logentry.LSN, logentry.LSN, opt.Val[logentry.LSN], logentry.LSN, opt.Val[ids.Stamp], opt.Val[ids.Stamp]) error {
				return nil
			},
			func(cp opt.Val[commitrequest.CommitPos]) error { replayedPos = cp; return nil },
		)
		err := Run(t.Context(), deps, Begin{
			Tenant:       tn,
			ReadOnly:     false,
			Fence:        fencetoken.Digest{},
			MinWatermark: "wm",
			Tag:          opt.None[ids.Tag](),
			TraceID:      "",
			TargetShard:  "",
			Cap:          testDataTxCap(t, tn),
			Key: &Key{
				Key:      "k-reopen",
				TTL:      time.Hour,
				Hash:     hash,
				Response: func() ([]byte, error) { return nil, nil },
				Replay:   func(resp []byte, _ logentry.LSN) error { replayed = resp; return nil },
			},
		}, func(*Session[struct{}]) (End, error) {
			t.Fatal("replayed session executed body across needReopen")
			return Rollback, nil
		})
		if err != nil {
			t.Fatalf("Run = %v, want replay nil", err)
		}
		if string(replayed) != "cached" || replayedPos != opt.Some(pos) {
			t.Fatalf("replay = (resp=%q pos=%+v), want (\"cached\", Some(%+v))", replayed, replayedPos, pos)
		}
	})

	t.Run("mismatched hash returns IDEMPOTENCY_KEY_REUSED", func(t *testing.T) {
		deps := testInteractiveDeps(t, []*mapView{snap1, snap2},
			func() error { return nil },
			func(opt.Val[commitrequest.CommitPos], logentry.LSN, logentry.LSN, opt.Val[logentry.LSN], logentry.LSN, opt.Val[ids.Stamp], opt.Val[ids.Stamp]) error {
				return nil
			},
			func(opt.Val[commitrequest.CommitPos]) error { return nil },
		)
		err := Run(t.Context(), deps, Begin{
			Tenant:       tn,
			ReadOnly:     false,
			Fence:        fencetoken.Digest{},
			MinWatermark: "wm",
			Tag:          opt.None[ids.Tag](),
			TraceID:      "",
			TargetShard:  "",
			Cap:          testDataTxCap(t, tn),
			Key: &Key{
				Key:      "k-reopen",
				TTL:      time.Hour,
				Hash:     sha256.Sum256([]byte("different")),
				Response: func() ([]byte, error) { return nil, nil },
				Replay:   func([]byte, logentry.LSN) error { return nil },
			},
		}, func(*Session[struct{}]) (End, error) {
			t.Fatal("reused key session executed body across needReopen")
			return Rollback, nil
		})
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.IdempotencyKeyReused {
			t.Fatalf("Run = %v, want IDEMPOTENCY_KEY_REUSED", err)
		}
	})
}

type fixedZeroReader struct{}

func (fixedZeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

type stubFenceReader struct {
	fence  keyspace.TenantFence
	fenced bool
}

func (r stubFenceReader) TenantFence(keyspace.Tenant) (keyspace.TenantFence, bool, error) {
	return r.fence, r.fenced, nil
}

func TestNeedReopenResetsReplacedWhenExpiredRecordIsSwept(t *testing.T) {
	tn, err := tenant.Parse(ids.TenantTypeID(1), "acme", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	kt := sharedrefs.RefTenant(tn)
	fenceKey, err := keyspace.TenantFenceKey(kt)
	if err != nil {
		t.Fatal(err)
	}
	recKey, err := idempotency.RecordKey(tn, "k-expired-reopen")
	if err != nil {
		t.Fatal(err)
	}
	rawTok, err := fencetoken.GenerateFenceToken(fixedZeroReader{})
	if err != nil {
		t.Fatal(err)
	}
	token, err := fencetoken.Parse(rawTok)
	if err != nil {
		t.Fatal(err)
	}
	fenceVal := keyspace.EncodeTenantFence(keyspace.TenantFence{
		FenceID:     [16]byte{1},
		TokenDigest: token.Sum(),
	})
	hash := sha256.Sum256([]byte("req"))
	pos := commitrequest.CommitPos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1}
	expiredVal := idempotency.RecordMark(recKey, idempotency.RecordOfTransaction, fencetoken.Digest{}, hash, time.Second, []byte{0}, []byte("old")).FillCommitPos(time.Unix(50, 0), pos, opt.None[[]byte]())
	resp := []byte("new")
	wantSize := idempotency.RecordSize(recKey, resp, fencetoken.Digest{}, []byte{0})

	cases := []struct {
		name  string
		snap2 *mapView
	}{
		{
			name: "admitOwn to admitTakeOver resets replaced in recordedAfterTakeOver",
			snap2: &mapView{lsn: 5, catVer: 2, kv: map[string][]byte{
				string(fenceKey): fenceVal,
			}},
		},
		{
			name:  "admitOwn to admitOwn resets replaced in recorded",
			snap2: &mapView{lsn: 5, catVer: 2, kv: map[string][]byte{}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snap1 := &mapView{lsn: 1, catVer: 1, kv: map[string][]byte{
				string(recKey): expiredVal,
			}}
			var gotN, gotB int64
			deps := testInteractiveDeps(t, []*mapView{snap1, tc.snap2},
				func() error { return nil },
				func(opt.Val[commitrequest.CommitPos], logentry.LSN, logentry.LSN, opt.Val[logentry.LSN], logentry.LSN, opt.Val[ids.Stamp], opt.Val[ids.Stamp]) error {
					return nil
				},
				func(opt.Val[commitrequest.CommitPos]) error { return nil },
			)
			deps.Fences = stubFenceReader{}
			deps.Records = idempotency.NewCounter(func(n, b int64) { gotN, gotB = n, b })
			err := Run(t.Context(), deps, Begin{
				Tenant:       tn,
				ReadOnly:     false,
				Fence:        fencetoken.Digest{},
				MinWatermark: "wm",
				Tag:          opt.None[ids.Tag](),
				TraceID:      "",
				TargetShard:  "",
				Cap:          testDataTxCap(t, tn),
				Key: &Key{
					Key:      "k-expired-reopen",
					TTL:      time.Hour,
					Hash:     hash,
					Response: func() ([]byte, error) { return resp, nil },
					Replay:   func([]byte, logentry.LSN) error { t.Fatal("expired swept record replayed"); return nil },
				},
			}, func(*Session[struct{}]) (End, error) {
				return Commit, nil
			})
			if err != nil {
				t.Fatalf("Run = %v, want nil", err)
			}
			if gotN != 1 || gotB != wantSize {
				t.Fatalf("record counter = (%d, %d), want (1, %d)", gotN, gotB, wantSize)
			}
		})
	}
}

func TestRequiredWatermarkCallbacksReturnInternalWhenNil(t *testing.T) {
	noopCheckDB := func() error { return nil }
	noopCommit := func(opt.Val[commitrequest.CommitPos], logentry.LSN, logentry.LSN, opt.Val[logentry.LSN], logentry.LSN, opt.Val[ids.Stamp], opt.Val[ids.Stamp]) error {
		return nil
	}
	noopReplay := func(opt.Val[commitrequest.CommitPos]) error { return nil }
	snap := &mapView{lsn: 1, catVer: 1, kv: map[string][]byte{}}

	t.Run("nil CheckDatabaseID returns INTERNAL", func(t *testing.T) {
		deps := testInteractiveDeps(t, []*mapView{snap}, nil, noopCommit, noopReplay)
		err := Run(t.Context(), deps, Begin{
			Tenant:       tenant.Key{},
			Key:          nil,
			ReadOnly:     false,
			Fence:        fencetoken.Digest{},
			MinWatermark: "",
			Tag:          opt.None[ids.Tag](),
			TraceID:      "",
			TargetShard:  "",
			Cap:          testDataTxCap(t, tenant.Key{}),
		}, func(*Session[struct{}]) (End, error) {
			t.Fatal("body ran with nil CheckDatabaseID")
			return Rollback, nil
		})
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.Internal {
			t.Fatalf("nil CheckDatabaseID = %v, want INTERNAL", err)
		}
	})

	t.Run("nil OnCommitWatermark returns INTERNAL", func(t *testing.T) {
		committed := false
		deps := testInteractiveDeps(t, []*mapView{snap}, noopCheckDB, nil, noopReplay)
		deps.CommitTx = func(context.Context, *txn.Tx, commitrequest.DiskFullPolicy, CommitAuth, opt.Val[ids.Stamp]) (opt.Val[commitrequest.CommitPos], logentry.LSN, error) {
			committed = true
			return opt.None[commitrequest.CommitPos](), 1, nil
		}
		err := Run(t.Context(), deps, Begin{
			Tenant:       tenant.Key{},
			Key:          nil,
			ReadOnly:     false,
			Fence:        fencetoken.Digest{},
			MinWatermark: "",
			Tag:          opt.None[ids.Tag](),
			TraceID:      "",
			TargetShard:  "",
			Cap:          testDataTxCap(t, tenant.Key{}),
		}, func(*Session[struct{}]) (End, error) {
			return Commit, nil
		})
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.Internal || committed {
			t.Fatalf("nil OnCommitWatermark = (err=%v, committed=%t), want (INTERNAL, false)", err, committed)
		}
	})

	t.Run("nil OnReplayWatermark returns INTERNAL", func(t *testing.T) {
		recKey, err := idempotency.RecordKey(tenant.Key{}, "k-nil-replay")
		if err != nil {
			t.Fatal(err)
		}
		hash := sha256.Sum256([]byte("orig"))
		pos := commitrequest.CommitPos{LSN: 1, CatalogVersion: 1, ShardMapEpoch: 1}
		recVal := idempotency.RecordMark(recKey, idempotency.RecordOfTransaction, fencetoken.Digest{}, hash, time.Hour, []byte{0}, []byte("cached")).FillCommitPos(time.Unix(100, 0), pos, opt.None[[]byte]())
		recSnap := &mapView{lsn: 1, catVer: 1, kv: map[string][]byte{string(recKey): recVal}}
		deps := testInteractiveDeps(t, []*mapView{recSnap}, noopCheckDB, noopCommit, nil)
		err = Run(t.Context(), deps, Begin{
			Tenant:       tenant.Key{},
			ReadOnly:     false,
			Fence:        fencetoken.Digest{},
			MinWatermark: "",
			Tag:          opt.None[ids.Tag](),
			TraceID:      "",
			TargetShard:  "",
			Cap:          testDataTxCap(t, tenant.Key{}),
			Key: &Key{
				Key:      "k-nil-replay",
				TTL:      time.Hour,
				Hash:     hash,
				Response: func() ([]byte, error) { return nil, nil },
				Replay:   func([]byte, logentry.LSN) error { t.Fatal("Replay ran with nil OnReplayWatermark"); return nil },
			},
		}, func(*Session[struct{}]) (End, error) {
			t.Fatal("body ran on replay")
			return Rollback, nil
		})
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.Internal {
			t.Fatalf("nil OnReplayWatermark = %v, want INTERNAL", err)
		}
	})
}

func TestNeedReopenRefreshesLocalLeaderTime(t *testing.T) {
	snap1 := &mapView{lsn: 1, catVer: 1, lt: opt.Some(ids.Stamp(100)), kv: map[string][]byte{}}
	snap2 := &mapView{lsn: 5, catVer: 2, lt: opt.Some(ids.Stamp(250)), kv: map[string][]byte{}}
	var called bool
	var gotLocalLT opt.Val[ids.Stamp]
	deps := testInteractiveDeps(t, []*mapView{snap1, snap2},
		func() error { return nil },
		func(_ opt.Val[commitrequest.CommitPos], _, _ logentry.LSN, _ opt.Val[logentry.LSN], _ logentry.LSN, localLT, _ opt.Val[ids.Stamp]) error {
			called = true
			gotLocalLT = localLT
			return nil
		},
		func(opt.Val[commitrequest.CommitPos]) error { return nil },
	)
	err := Run(t.Context(), deps, Begin{
		Tenant:       tenant.Key{},
		Key:          nil,
		ReadOnly:     false,
		Fence:        fencetoken.Digest{},
		MinWatermark: "wm",
		Tag:          opt.None[ids.Tag](),
		TraceID:      "",
		TargetShard:  "",
		Cap:          testDataTxCap(t, tenant.Key{}),
	}, func(*Session[struct{}]) (End, error) {
		return Commit, nil
	})
	if err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	if !called || gotLocalLT != opt.Some(ids.Stamp(250)) {
		t.Fatalf("OnCommitWatermark = (called=%t localLT=%v), want (true, Some(250))", called, gotLocalLT)
	}
}

func TestAfterStampCommitValidationAndMinCommitTime(t *testing.T) {
	noopCheckDB := func() error { return nil }
	noopCommit := func(opt.Val[commitrequest.CommitPos], logentry.LSN, logentry.LSN, opt.Val[logentry.LSN], logentry.LSN, opt.Val[ids.Stamp], opt.Val[ids.Stamp]) error {
		return nil
	}

	t.Run("read_only_rejects_after_stamp", func(t *testing.T) {
		snap := &mapView{lsn: 1, catVer: 1, kv: map[string][]byte{}}
		deps := testInteractiveDeps(t, []*mapView{snap}, noopCheckDB, noopCommit, nil)
		err := Run(t.Context(), deps, Begin{
			Tenant:       tenant.Key{},
			Key:          nil,
			ReadOnly:     true,
			Fence:        fencetoken.Digest{},
			MinWatermark: "",
			Tag:          opt.None[ids.Tag](),
			TraceID:      "",
			TargetShard:  "",
			Cap:          testDataTxCap(t, tenant.Key{}),
		}, func(it *Session[struct{}]) (End, error) {
			return Rollback, it.SetAfterStamp("any")
		})
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.InvalidRequest {
			t.Fatalf("SetAfterStamp on read_only = %v, want INVALID_REQUEST", err)
		}
	})

	t.Run("rejected_after_stamp_skips_record_and_commit", func(t *testing.T) {
		snap := &mapView{lsn: 1, catVer: 1, kv: map[string][]byte{}}
		deps := testInteractiveDeps(t, []*mapView{snap}, noopCheckDB, noopCommit, nil)
		commitCalls := 0
		deps.CheckAfterStamp = func(string) (ids.Stamp, error) {
			return 0, dberr.New(reasons.InvalidValue, "bad after_stamp")
		}
		deps.CommitTx = func(context.Context, *txn.Tx, commitrequest.DiskFullPolicy, CommitAuth, opt.Val[ids.Stamp]) (opt.Val[commitrequest.CommitPos], logentry.LSN, error) {
			commitCalls++
			return opt.None[commitrequest.CommitPos](), 1, nil
		}
		var sawWroteNothing bool
		err := Run(t.Context(), deps, Begin{
			Tenant:       tenant.Key{},
			ReadOnly:     false,
			Fence:        fencetoken.Digest{},
			MinWatermark: "",
			Tag:          opt.None[ids.Tag](),
			TraceID:      "",
			TargetShard:  "",
			Cap:          testDataTxCap(t, tenant.Key{}),
			Key: &Key{
				Key:      "k-bad-as",
				TTL:      time.Hour,
				Hash:     sha256.Sum256([]byte("bad-as")),
				Response: func() ([]byte, error) { return nil, nil },
				Replay:   func([]byte, logentry.LSN) error { return nil },
			},
		}, func(it *Session[struct{}]) (End, error) {
			sawWroteNothing = it.tx.WroteNothing()
			return Commit, it.SetAfterStamp("bad")
		})
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.InvalidValue {
			t.Fatalf("Run = %v, want INVALID_VALUE", err)
		}
		if !sawWroteNothing || commitCalls != 0 {
			t.Fatalf("sawWroteNothing=%t commitCalls=%d, want true and 0", sawWroteNothing, commitCalls)
		}
	})

	t.Run("nil_callback_fails_closed", func(t *testing.T) {
		snap := &mapView{lsn: 1, catVer: 1, kv: map[string][]byte{}}
		deps := testInteractiveDeps(t, []*mapView{snap}, noopCheckDB, noopCommit, nil)
		deps.CheckAfterStamp = nil
		err := Run(t.Context(), deps, Begin{
			Tenant:       tenant.Key{},
			Key:          nil,
			ReadOnly:     false,
			Fence:        fencetoken.Digest{},
			MinWatermark: "",
			Tag:          opt.None[ids.Tag](),
			TraceID:      "",
			TargetShard:  "",
			Cap:          testDataTxCap(t, tenant.Key{}),
		}, func(it *Session[struct{}]) (End, error) {
			return Commit, it.SetAfterStamp("tok")
		})
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.Internal {
			t.Fatalf("nil CheckAfterStamp = %v, want INTERNAL", err)
		}
	})

	t.Run("min_commit_time_is_max_of_after_stamp_and_shared", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			after    opt.Val[ids.Stamp]
			sharedLT opt.Val[ids.Stamp]
			want     opt.Val[ids.Stamp]
		}{
			{"after_only", opt.Some(ids.Stamp(300)), opt.None[ids.Stamp](), opt.Some(ids.Stamp(300))},
			{"shared_only", opt.None[ids.Stamp](), opt.Some(ids.Stamp(500)), opt.Some(ids.Stamp(500))},
			{"after_greater", opt.Some(ids.Stamp(700)), opt.Some(ids.Stamp(500)), opt.Some(ids.Stamp(700))},
			{"shared_greater", opt.Some(ids.Stamp(300)), opt.Some(ids.Stamp(500)), opt.Some(ids.Stamp(500))},
		} {
			t.Run(tc.name, func(t *testing.T) {
				snap := &mapView{lsn: 1, catVer: 1, kv: map[string][]byte{}}
				deps := testInteractiveDeps(t, []*mapView{snap}, noopCheckDB, noopCommit, nil)
				deps.CheckAfterStamp = func(string) (ids.Stamp, error) {
					v, _ := tc.after.Get()
					return v, nil
				}
				var got opt.Val[ids.Stamp]
				deps.CommitTx = func(_ context.Context, _ *txn.Tx, _ commitrequest.DiskFullPolicy, _ CommitAuth, minCommitTime opt.Val[ids.Stamp]) (opt.Val[commitrequest.CommitPos], logentry.LSN, error) {
					got = minCommitTime
					return opt.None[commitrequest.CommitPos](), 1, nil
				}
				err := Run(t.Context(), deps, Begin{
					Tenant:       tenant.Key{},
					Key:          nil,
					ReadOnly:     false,
					Fence:        fencetoken.Digest{},
					MinWatermark: "",
					Tag:          opt.None[ids.Tag](),
					TraceID:      "",
					TargetShard:  "",
					Cap:          testDataTxCap(t, tenant.Key{}),
				}, func(it *Session[struct{}]) (End, error) {
					if tc.sharedLT.IsSome() {
						sh := snapshots.OpenHandle(&mapView{lsn: 1, catVer: 1, lt: tc.sharedLT, kv: map[string][]byte{}}, deps.Snapshots, time.Unix(100, 0), clock.MonoFromElapsed(0), catalog.NewVersions())
						t.Cleanup(func() { _ = sh.Close() })
						it.shared = &lazyShared{pinned: sh}
					}
					if tc.after.IsSome() {
						if err := it.SetAfterStamp("tok"); err != nil {
							return Rollback, err
						}
					}
					return Commit, nil
				})
				if err != nil {
					t.Fatalf("Run: %v", err)
				}
				if got != tc.want {
					t.Fatalf("minCommitTime = %v, want %v", got, tc.want)
				}
			})
		}
	})
}
