package joblease

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type memView struct {
	lsn  logentry.LSN
	data map[string][]byte
}

func (v memView) LSN() logentry.LSN {
	return v.lsn
}

func (v memView) Get(key []byte) ([]byte, bool, error) {
	val, ok := v.data[string(key)]
	return bytes.Clone(val), ok, nil
}

func (v memView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	var ks []string
	for k := range v.data {
		if k >= string(lower) && (len(upper) == 0 || k < string(upper)) {
			ks = append(ks, k)
		}
	}
	slices.Sort(ks)
	for _, k := range ks {
		if err := fn([]byte(k), bytes.Clone(v.data[k])); err != nil {
			return err
		}
	}
	return nil
}

type fakeMeta struct {
	mu        sync.Mutex
	nextEpoch ids.LeaseEpoch
	leases    map[ids.ObjectID]ids.LeaseEpoch
	acquires  []ids.ObjectID
	releases  []releaseCall
	syncCalls []syncCall

	onAcquire func(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID) (ids.LeaseEpoch, error)
	onRelease func(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID, ep ids.LeaseEpoch) error
	onSync    func(bound ids.LeaseEpoch, active map[ids.ObjectID]ids.LeaseEpoch, protected []ids.ObjectID)
}

type releaseCall struct {
	tableID ids.ObjectID
	epoch   ids.LeaseEpoch
}

type syncCall struct {
	bound     ids.LeaseEpoch
	active    map[ids.ObjectID]ids.LeaseEpoch
	protected []ids.ObjectID
}

func emptyView(context.Context) (View, error) {
	return memView{data: map[string][]byte{}}, nil
}

func newFakeMeta() *fakeMeta {
	return &fakeMeta{
		leases: map[ids.ObjectID]ids.LeaseEpoch{},
	}
}

func (m *fakeMeta) ReadBound(context.Context) (ids.LeaseEpoch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.nextEpoch, nil
}

func (m *fakeMeta) Acquire(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID) (ids.LeaseEpoch, error) {
	if m.onAcquire != nil {
		return m.onAcquire(ctx, tableID, shardID)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextEpoch++
	ep := m.nextEpoch
	m.acquires = append(m.acquires, tableID)
	m.leases[tableID] = ep
	return ep, nil
}

func (m *fakeMeta) Release(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID, expectedEpoch ids.LeaseEpoch) error {
	if m.onRelease != nil {
		return m.onRelease(ctx, tableID, shardID, expectedEpoch)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.releases = append(m.releases, releaseCall{tableID: tableID, epoch: expectedEpoch})
	if cur, ok := m.leases[tableID]; ok && cur == expectedEpoch {
		delete(m.leases, tableID)
	}
	return nil
}

func (m *fakeMeta) Sync(_ context.Context, _ ids.ShardID, bound ids.LeaseEpoch, active map[ids.ObjectID]ids.LeaseEpoch, protected []ids.ObjectID, _ SyncMode) error {
	if m.onSync != nil {
		m.onSync(bound, active, protected)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make(map[ids.ObjectID]ids.LeaseEpoch, len(active))
	maps.Copy(cp, active)
	m.syncCalls = append(m.syncCalls, syncCall{bound: bound, active: cp, protected: slices.Clone(protected)})
	for id, cur := range m.leases {
		if cur > bound {
			continue
		}
		if ep, ok := active[id]; ok {
			m.leases[id] = ep
			continue
		}
		if slices.Contains(protected, id) {
			continue
		}
		delete(m.leases, id)
	}
	for id, ep := range active {
		if ep > bound {
			continue
		}
		if _, exists := m.leases[id]; !exists {
			m.leases[id] = ep
		}
	}
	return nil
}

func makeJobID(t *testing.T, tail byte) ids.JobID {
	t.Helper()
	var b [16]byte
	b[0] = 0x01
	b[1] = 0x95
	b[15] = tail
	id, err := ids.JobIDFromBytes(b[:])
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func encodeActiveDML(t *testing.T, jid ids.JobID, scope jobfmt.DMLScope, stmt jobfmt.DMLStatement, target ids.ObjectID, processed uint64, stopSeq uint64) []byte {
	t.Helper()
	b, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            jid,
		Statement:     "",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: processed,
		StartedAt:     100,
		StopSeq:       stopSeq,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope:             scope,
			Statement:         stmt,
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     target,
			FrozenNow:         100,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestTracker0To1AndConcurrentWaiterCoalescing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		meta := newFakeMeta()
		entered := make(chan struct{})
		proceed := make(chan struct{})
		meta.onAcquire = func(_ context.Context, tableID ids.ObjectID, _ ids.ShardID) (ids.LeaseEpoch, error) {
			close(entered)
			<-proceed
			meta.mu.Lock()
			defer meta.mu.Unlock()
			meta.nextEpoch++
			ep := meta.nextEpoch
			meta.acquires = append(meta.acquires, tableID)
			meta.leases[tableID] = ep
			return ep, nil
		}
		tr := NewTracker("shard_1", false, meta, emptyView, nil)
		j1, j2 := makeJobID(t, 1), makeJobID(t, 2)
		var r1, r2 *Registration
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				var err error
				r1, err = tr.BeginRegistration(t.Context(), j1, []ids.ObjectID{10})
				return err
			}
			<-entered
			var err error
			r2, err = tr.BeginRegistration(t.Context(), j2, []ids.ObjectID{10})
			return err
		})
		<-entered
		synctest.Wait()
		close(proceed)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		ep1, ok1 := r1.Epoch(10)
		ep2, ok2 := r2.Epoch(10)
		if !ok1 || !ok2 || ep1 != 1 || ep2 != 1 {
			t.Fatalf("epochs = (%d/%t, %d/%t), want (1/true, 1/true)", ep1, ok1, ep2, ok2)
		}
		if len(meta.acquires) != 1 {
			t.Fatalf("Acquire called %d times, want 1", len(meta.acquires))
		}
	})
}

func TestTracker1To2BlocksConcurrent1To0Release(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		meta := newFakeMeta()
		tr := NewTracker("shard_1", false, meta, emptyView, nil)
		j1, j2 := makeJobID(t, 1), makeJobID(t, 2)

		r1, err := tr.BeginRegistration(t.Context(), j1, []ids.ObjectID{10})
		if err != nil {
			t.Fatal(err)
		}
		if err := r1.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
			t.Fatal(err)
		}

		// Register j2 (1 -> 2) before j1 completes (1 -> 0).
		r2, err := tr.BeginRegistration(t.Context(), j2, []ids.ObjectID{10})
		if err != nil {
			t.Fatal(err)
		}
		if err := tr.ReleaseJob(t.Context(), j1, []ids.ObjectID{10}, nil); err != nil {
			t.Fatal(err)
		}
		if len(meta.releases) != 0 {
			t.Fatalf("Release ran while 1->2 registration was in flight: %+v", meta.releases)
		}

		if err := r2.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
			t.Fatal(err)
		}
		if len(meta.releases) != 0 || meta.leases[10] != 1 {
			t.Fatalf("after j2 committed, releases=%+v leases=%+v, want none and epoch 1", meta.releases, meta.leases)
		}

		// Repeat where j3 aborts after j2 releases -> j3's abort must release epoch 1.
		j3 := makeJobID(t, 3)
		r3, err := tr.BeginRegistration(t.Context(), j3, []ids.ObjectID{10})
		if err != nil {
			t.Fatal(err)
		}
		if err := tr.ReleaseJob(t.Context(), j2, []ids.ObjectID{10}, nil); err != nil {
			t.Fatal(err)
		}
		if len(meta.releases) != 0 {
			t.Fatalf("Release ran while j3 was in flight: %+v", meta.releases)
		}
		if err := r3.Resolve(t.Context(), commitrequest.OutcomeAborted{}); err != nil {
			t.Fatal(err)
		}
		if len(meta.releases) != 1 || meta.releases[0] != (releaseCall{tableID: 10, epoch: 1}) {
			t.Fatalf("after j3 aborted, releases=%+v, want [{10 1}]", meta.releases)
		}
	})
}

func TestTracker1To0Before1To2AcquiresNewEpoch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		meta := newFakeMeta()
		relEntered := make(chan struct{})
		relProceed := make(chan struct{})
		meta.onRelease = func(_ context.Context, tableID ids.ObjectID, _ ids.ShardID, ep ids.LeaseEpoch) error {
			close(relEntered)
			<-relProceed
			meta.mu.Lock()
			defer meta.mu.Unlock()
			meta.releases = append(meta.releases, releaseCall{tableID: tableID, epoch: ep})
			if cur, ok := meta.leases[tableID]; ok && cur == ep {
				delete(meta.leases, tableID)
			}
			return nil
		}
		tr := NewTracker("shard_1", false, meta, emptyView, nil)
		j1, j2 := makeJobID(t, 1), makeJobID(t, 2)
		r1, err := tr.BeginRegistration(t.Context(), j1, []ids.ObjectID{10})
		if err != nil {
			t.Fatal(err)
		}
		if err := r1.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
			t.Fatal(err)
		}
		var r2 *Registration
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				return tr.ReleaseJob(t.Context(), j1, []ids.ObjectID{10}, nil)
			}
			<-relEntered
			var err error
			r2, err = tr.BeginRegistration(t.Context(), j2, []ids.ObjectID{10})
			return err
		})
		<-relEntered
		synctest.Wait()
		// Let stale Release(epoch 1) arrive AFTER j2 acquired epoch 2.
		close(relProceed)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		ep2, ok := r2.Epoch(10)
		if !ok || ep2 != 2 {
			t.Fatalf("j2 epoch = (%d, %t), want (2, true)", ep2, ok)
		}
		if got := meta.leases[10]; got != 2 {
			t.Fatalf("stale Release(1) clobbered meta lease: got %d, want 2", got)
		}
	})
}

func TestTrackerMultiTableSortedOrderAndRollback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		meta := newFakeMeta()
		failErr := errors.New("JOB_IN_PROGRESS")
		meta.onAcquire = func(_ context.Context, tableID ids.ObjectID, _ ids.ShardID) (ids.LeaseEpoch, error) {
			meta.mu.Lock()
			defer meta.mu.Unlock()
			meta.acquires = append(meta.acquires, tableID)
			if tableID == 20 {
				return 0, failErr
			}
			meta.nextEpoch++
			ep := meta.nextEpoch
			meta.leases[tableID] = ep
			return ep, nil
		}
		tr := NewTracker("shard_1", false, meta, emptyView, nil)
		j1 := makeJobID(t, 1)
		if _, err := tr.BeginRegistration(t.Context(), j1, []ids.ObjectID{20, 10, 20}); !errors.Is(err, failErr) {
			t.Fatalf("BeginRegistration err = %v, want %v", err, failErr)
		}
		if !slices.Equal(meta.acquires, []ids.ObjectID{10, 20}) {
			t.Fatalf("Acquire order = %v, want [10 20]", meta.acquires)
		}
		if len(meta.leases) != 0 || len(meta.releases) != 1 || meta.releases[0].tableID != 10 {
			t.Fatalf("rollback failed: leases=%+v releases=%+v", meta.leases, meta.releases)
		}
	})
}

func TestTrackerReleasedWhileInflightDoesNotResurrect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		meta := newFakeMeta()
		tr := NewTracker("shard_1", false, meta, emptyView, nil)
		j1 := makeJobID(t, 1)
		r1, err := tr.BeginRegistration(t.Context(), j1, []ids.ObjectID{10, 20})
		if err != nil {
			t.Fatal(err)
		}
		// Simulate drop-sync killing j1 (table 10 dropped, partner 20 survives)
		// before StartJob goroutine calls Resolve(commitrequest.OutcomeCommitted{}).
		if err := tr.ReleaseJob(t.Context(), j1, []ids.ObjectID{10, 20}, map[ids.ObjectID]bool{10: true}); err != nil {
			t.Fatal(err)
		}
		if len(meta.releases) != 0 {
			t.Fatalf("Release fired before Resolve: %+v", meta.releases)
		}
		if err := r1.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
			t.Fatal(err)
		}
		// Calling Resolve a second time must be a no-op.
		if err := r1.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
			t.Fatal(err)
		}
		if len(meta.leases) != 0 {
			t.Fatalf("job resurrected lease after releasedInflight: %+v", meta.leases)
		}
	})
}

func TestTrackerUnknownOutcomeHandling(t *testing.T) {
	meta := newFakeMeta()
	tr := NewTracker("shard_1", false, meta, emptyView, nil)
	j1, j2 := makeJobID(t, 1), makeJobID(t, 2)

	r1, err := tr.BeginRegistration(t.Context(), j1, []ids.ObjectID{10})
	if err != nil {
		t.Fatal(err)
	}
	if err := r1.Resolve(t.Context(), commitrequest.OutcomeAborted{}); err != nil {
		t.Fatal(err)
	}
	if len(meta.releases) != 1 || len(meta.leases) != 0 {
		t.Fatalf("OutcomeAborted: releases=%+v leases=%+v, want 1 release and empty leases", meta.releases, meta.leases)
	}

	r2, err := tr.BeginRegistration(t.Context(), j2, []ids.ObjectID{20})
	if err != nil {
		t.Fatal(err)
	}
	if err := r2.Resolve(t.Context(), commitrequest.OutcomeUnknownOf(logentry.NewTicket(1, 5))); err != nil {
		t.Fatal(err)
	}
	if len(meta.releases) != 1 || meta.leases[20] != 2 {
		t.Fatalf("OutcomeUnknown released lease prematurely: releases=%+v leases=%+v", meta.releases, meta.leases)
	}
}

func TestTrackerReconcileRebuildsProtectsInflightAndReportsSmallest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		meta := newFakeMeta()
		tn := keyspace.ForTenant(ids.TenantTypeID(70000), "t1")
		jHigh := makeJobID(t, 0x20)
		jLow := makeJobID(t, 0x05)
		kHigh, err := keyspace.ActiveDmlJobKey(tn, jHigh)
		if err != nil {
			t.Fatal(err)
		}
		kLow, err := keyspace.ActiveDmlJobKey(tn, jLow)
		if err != nil {
			t.Fatal(err)
		}
		viewData := map[string][]byte{
			string(kHigh): encodeActiveDML(t, jHigh, jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: 70000, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 9, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, 10, 0, 0),
			string(kLow):  encodeActiveDML(t, jLow, jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: 70000, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 12, CredentialTenantBound: false}, jobfmt.DMLInsertSelect{Source: 30, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, 10, 0, 0),
		}
		viewFn := emptyView
		tr := NewTracker("shard_1", false, meta, func(ctx context.Context) (View, error) {
			return viewFn(ctx)
		}, nil)

		// Hold an in-flight Acquire on table 40 (no epoch yet) while Reconcile scans.
		acqEntered := make(chan struct{})
		acqProceed := make(chan struct{})
		meta.onAcquire = func(_ context.Context, tableID ids.ObjectID, _ ids.ShardID) (ids.LeaseEpoch, error) {
			close(acqEntered)
			<-acqProceed
			meta.mu.Lock()
			defer meta.mu.Unlock()
			meta.nextEpoch++
			ep := meta.nextEpoch
			meta.leases[tableID] = ep
			return ep, nil
		}
		jInflight := makeJobID(t, 0x40)
		var res ReconcileResult
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				_, err := tr.BeginRegistration(t.Context(), jInflight, []ids.ObjectID{40})
				return err
			}
			<-acqEntered
			viewFn = func(context.Context) (View, error) {
				return memView{data: viewData}, nil
			}
			var rerr error
			res, rerr = tr.Reconcile(t.Context())
			return rerr
		})
		<-acqEntered
		synctest.Wait()
		// Wait a turn so Reconcile finishes while Acquire is still blocked.
		close(acqProceed)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if res.SmallestJobID[10] != jLow || res.SmallestJobID[30] != jLow {
			t.Fatalf("SmallestJobID = %+v, want jLow for 10 and 30", res.SmallestJobID)
		}
		if res.Active[10] != 12 || res.Active[30] != 12 {
			t.Fatalf("Active = %+v, want epoch 12 for 10 and 30", res.Active)
		}
		if !slices.Contains(res.Protected, 40) && res.Active[40] == 0 {
			t.Fatalf("table 40 was neither protected nor active during in-flight Acquire: %+v", res)
		}
	})
}

func TestPlanDropTableKillsReadsRangeCursorAndPreservesSubkey03(t *testing.T) {
	t.Run("empty_still_reads_active_range", func(t *testing.T) {
		plan, err := PlanDropTableKills(memView{data: map[string][]byte{}}, false, []ids.ObjectID{10})
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.Reads) != 1 || !bytes.Equal(plan.Reads[0].Lower, keys.ActiveDmlJob.Tag()) || !bytes.Equal(plan.Reads[0].Upper, keys.ActiveDmlJob.End()) {
			t.Fatalf("Reads = %+v, want [[0x2a, 0x2b)]", plan.Reads)
		}
		if len(plan.Mutations) != 0 || len(plan.CommitFills) != 0 || len(plan.Killed) != 0 {
			t.Fatalf("empty plan unexpected fields: %+v", plan)
		}
	})

	t.Run("tenant_shard_kills_matching_and_keeps_subkey_03", func(t *testing.T) {
		tn := keyspace.ForTenant(ids.TenantTypeID(70000), "t1")
		jHit := makeJobID(t, 1)
		jOther := makeJobID(t, 2)
		activeHit, _ := keyspace.ActiveDmlJobKey(tn, jHit)
		payloadHit, _ := keyspace.JobPayloadKey(tn, jHit)
		cursorHit, _ := keyspace.JobRowCursorKey(tn, jHit)
		stmtHit, _ := keyspace.JobStatementKey(tn, jHit)
		termHit, _ := keyspace.TenantJobKey(tn, jHit)
		activeOther, _ := keyspace.ActiveDmlJobKey(tn, jOther)
		curVal, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{StopSeq: 3, ProcessedRows: 42, PrimaryKey: []byte{1, 2}})
		if err != nil {
			t.Fatal(err)
		}
		scope := jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: 70000, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 7, CredentialTenantBound: false}
		v := memView{data: map[string][]byte{
			string(activeHit):   encodeActiveDML(t, jHit, scope, jobfmt.DMLInsertSelect{Source: 10, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, 20, 5, 3),
			string(payloadHit):  []byte("payload"),
			string(cursorHit):   curVal,
			string(stmtHit):     []byte("stmt"),
			string(activeOther): encodeActiveDML(t, jOther, scope, jobfmt.DMLUpdate{}, 99, 0, 0),
		}}
		plan, err := PlanDropTableKills(v, false, []ids.ObjectID{10})
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.Reads) != 2 || !bytes.Equal(plan.Reads[1].Lower, cursorHit) {
			t.Fatalf("Reads = %+v, want [0x2a,0x2b) and Point(cursorHit)", plan.Reads)
		}
		if len(plan.Mutations) != 3 {
			t.Fatalf("len(Mutations) = %d, want 3 (0x2a, 0x2b/01, 0x2b/02)", len(plan.Mutations))
		}
		for _, m := range plan.Mutations {
			del, ok := m.(logentry.TableDelete)
			if !ok {
				t.Fatalf("unexpected staged mutation %T, want TableDelete", m)
			}
			if bytes.Equal(del.Key, stmtHit) {
				t.Fatal("PlanDropTableKills deleted subkey 0x03 (statement)")
			}
		}
		commitAt := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
		if len(plan.CommitFills) != 1 || !bytes.Equal(plan.CommitFills[0].Key, termHit) {
			t.Fatalf("CommitFills = %+v, want single fill for 0x28", plan.CommitFills)
		}
		if plan.CommitFills[0].Template.UsesCommitPos() {
			t.Fatal("drop-kill job record template unexpectedly set UsesCommitPos")
		}
		val, err := plan.CommitFills[0].Template.Materialize(ids.EpochMicrosOf(commitAt), commitrequest.CommitPos{})
		if err != nil {
			t.Fatal(err)
		}
		rec, err := jobfmt.DecodeJobRecord(val)
		if err != nil {
			t.Fatal(err)
		}
		st, ok := rec.Status.(jobfmt.StatusKilled)
		if !ok || st.FinishedAt != ids.EpochMicrosOf(commitAt) || rec.ProcessedRows != 42 || rec.StopSeq != 4 {
			t.Fatalf("terminal record = %+v, want KILLED at %v rows=42 stopSeq=4", rec, commitAt)
		}
		if len(plan.Killed) != 1 || plan.Killed[0].JobID != jHit || !slices.Equal(plan.Killed[0].TableIDs, []ids.ObjectID{10, 20}) {
			t.Fatalf("Killed = %+v, want [{%s [10 20]}]", plan.Killed, jHit)
		}
		wantEv := jobfmt.EventStateChanged{ID: jHit, Kind: jobfmt.JobKindDML, State: jobfmt.JobStateKilled}
		if plan.Killed[0].Event != wantEv {
			t.Fatalf("Killed[0].Event = %#v, want %#v", plan.Killed[0].Event, wantEv)
		}
	})

	t.Run("global_shard_writes_0x06_killed", func(t *testing.T) {
		jHit := makeJobID(t, 9)
		activeHit, _ := keyspace.ActiveDmlJobKey(keyspace.NoTenant(), jHit)
		termHit := keyspace.JobKey(jHit)
		v := memView{data: map[string][]byte{
			string(activeHit): encodeActiveDML(t, jHit, jobfmt.DMLGlobal{LeaseEpoch: 3}, jobfmt.DMLDelete{}, 10, 7, 1),
		}}
		plan, err := PlanDropTableKills(v, true, []ids.ObjectID{10})
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.CommitFills) != 1 || !bytes.Equal(plan.CommitFills[0].Key, termHit) {
			t.Fatalf("global CommitFills = %+v, want single fill for 0x06", plan.CommitFills)
		}
		val, err := plan.CommitFills[0].Template.Materialize(ids.EpochMicrosOf(time.Unix(55, 0).UTC()), commitrequest.CommitPos{})
		if err != nil {
			t.Fatal(err)
		}
		rec, err := jobfmt.DecodeJobRecord(val)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := rec.Status.(jobfmt.StatusKilled); !ok {
			t.Fatalf("global terminal status = %T, want StatusKilled", rec.Status)
		}
	})
}

func activeDMLViewAt(t *testing.T, lsn logentry.LSN, ep ids.LeaseEpoch, jobs ...ids.JobID) memView {
	t.Helper()
	v := memView{lsn: lsn, data: map[string][]byte{}}
	tn := keyspace.ForTenant(1, "t1")
	for _, j := range jobs {
		k, err := keyspace.ActiveDmlJobKey(tn, j)
		if err != nil {
			t.Fatal(err)
		}
		sc := jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: 1, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: ep, CredentialTenantBound: false}
		v.data[string(k)] = encodeActiveDML(t, j, sc, jobfmt.DMLUpdate{}, 10, 0, 0)
	}
	return v
}

func activeDMLView(t *testing.T, ep ids.LeaseEpoch, jobs ...ids.JobID) memView {
	t.Helper()
	return activeDMLViewAt(t, 0, ep, jobs...)
}

func TestReconcileSyncDoesNotDeleteOrDowngradeLeaseAcquiredAfterBound(t *testing.T) {
	t.Run("delete_prevented", func(t *testing.T) {
		meta := newFakeMeta()
		tr := NewTracker("shard_1", false, meta, emptyView, nil)
		if _, err := tr.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		j := makeJobID(t, 1)
		once := true
		meta.onSync = func(ids.LeaseEpoch, map[ids.ObjectID]ids.LeaseEpoch, []ids.ObjectID) {
			if !once {
				return
			}
			once = false
			r, err := tr.BeginRegistration(t.Context(), j, []ids.ObjectID{10})
			if err != nil {
				t.Error(err)
				return
			}
			if err := r.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
				t.Error(err)
			}
		}
		if _, err := tr.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := meta.leases[10]; got == 0 {
			t.Fatal("Sync deleted 0x29 lease acquired after snapshot bound")
		}
	})

	t.Run("downgrade_prevented", func(t *testing.T) {
		meta := newFakeMeta()
		viewFn := emptyView
		tr := NewTracker("shard_1", false, meta, func(ctx context.Context) (View, error) {
			return viewFn(ctx)
		}, nil)
		j1, j2 := makeJobID(t, 1), makeJobID(t, 2)
		r1, err := tr.BeginRegistration(t.Context(), j1, []ids.ObjectID{10})
		if err != nil {
			t.Fatal(err)
		}
		if err := r1.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
			t.Fatal(err)
		}
		once := true
		meta.onSync = func(ids.LeaseEpoch, map[ids.ObjectID]ids.LeaseEpoch, []ids.ObjectID) {
			if !once {
				return
			}
			once = false
			if rerr := tr.ReleaseJob(t.Context(), j1, []ids.ObjectID{10}, nil); rerr != nil {
				t.Error(rerr)
				return
			}
			r2, rerr := tr.BeginRegistration(t.Context(), j2, []ids.ObjectID{10})
			if rerr != nil {
				t.Error(rerr)
				return
			}
			if rerr := r2.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); rerr != nil {
				t.Error(rerr)
			}
		}
		viewFn = func(context.Context) (View, error) {
			return activeDMLView(t, 1, j1), nil
		}
		if _, err := tr.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := meta.leases[10]; got != 2 {
			t.Fatalf("Sync downgraded lease epoch to %d, want 2", got)
		}
	})
}

func TestReconcileStartsTouchRecordingBeforeOpenView(t *testing.T) {
	meta := newFakeMeta()
	viewFn := emptyView
	tr := NewTracker("shard_1", false, meta, func(ctx context.Context) (View, error) {
		return viewFn(ctx)
	}, nil)
	if _, err := tr.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	j := makeJobID(t, 1)
	viewFn = func(context.Context) (View, error) {
		tr.mu.Lock()
		rec := tr.reconciling
		tr.mu.Unlock()
		if rec == 0 {
			t.Error("openView ran before touch recording started (reconciling == 0)")
		}
		r, err := tr.BeginRegistration(t.Context(), j, []ids.ObjectID{10})
		if err != nil {
			return nil, err
		}
		if err := r.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
			return nil, err
		}
		return activeDMLView(t, 1), nil
	}
	if _, err := tr.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, ok := meta.leases[10]; !ok {
		t.Fatal("Reconcile dropped committed job resolved after touch recording began")
	}
	if _, ok := tr.slots[10].committedJobs[j]; !ok {
		t.Fatalf("committedJobs lost job %s: %+v", j, tr.slots[10])
	}
}

func TestIndeterminateJobHoldsLeaseUntilReconcile(t *testing.T) {
	meta := newFakeMeta()
	viewFn := emptyView
	tr := NewTracker("shard_1", false, meta, func(ctx context.Context) (View, error) {
		return viewFn(ctx)
	}, nil)
	j1, j2 := makeJobID(t, 1), makeJobID(t, 2)
	r1, err := tr.BeginRegistration(t.Context(), j1, []ids.ObjectID{10})
	if err != nil {
		t.Fatal(err)
	}
	if err := r1.Resolve(t.Context(), commitrequest.OutcomeUnknownOf(logentry.NewTicket(1, 5))); err != nil {
		t.Fatal(err)
	}
	r2, err := tr.BeginRegistration(t.Context(), j2, []ids.ObjectID{10})
	if err != nil {
		t.Fatal(err)
	}
	if err := r2.Resolve(t.Context(), commitrequest.OutcomeAborted{}); err != nil {
		t.Fatal(err)
	}
	if got := meta.leases[10]; got != 1 {
		t.Fatalf("abort of job 2 released 0x29 while job 1 is indeterminate: epoch=%d", got)
	}
	viewFn = func(context.Context) (View, error) {
		return activeDMLViewAt(t, 4, 1, j1), nil
	}
	if _, err := tr.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := meta.leases[10]; got != 1 {
		t.Fatalf("Reconcile observing live j1 lost lease: epoch=%d", got)
	}
	if err := tr.ReleaseJob(t.Context(), j1, []ids.ObjectID{10}, nil); err != nil {
		t.Fatal(err)
	}

	// Absent undecided job with EntryLSN=10 stays held at view LSN 9 and clears at view LSN 10.
	j3 := makeJobID(t, 3)
	r3, err := tr.BeginRegistration(t.Context(), j3, []ids.ObjectID{10})
	if err != nil {
		t.Fatal(err)
	}
	if err := r3.Resolve(t.Context(), commitrequest.OutcomeUnknownOf(logentry.NewTicket(1, 10))); err != nil {
		t.Fatal(err)
	}
	viewFn = func(context.Context) (View, error) {
		return memView{lsn: 9, data: map[string][]byte{}}, nil
	}
	if _, err := tr.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := meta.leases[10]; got == 0 {
		t.Fatal("Reconcile at LSN 9 cleared undecided job with EntryLSN 10")
	}
	viewFn = func(context.Context) (View, error) {
		return memView{lsn: 10, data: map[string][]byte{}}, nil
	}
	if _, err := tr.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := meta.leases[10]; got != 0 {
		t.Fatalf("Reconcile at LSN 10 left undecided lease %d", got)
	}

	// Absent undecided job with EntryLSN=None stays held even at high view LSN until observed.
	j4 := makeJobID(t, 4)
	r4, err := tr.BeginRegistration(t.Context(), j4, []ids.ObjectID{10})
	if err != nil {
		t.Fatal(err)
	}
	if err := r4.Resolve(t.Context(), commitrequest.OutcomeUnknownOf(logentry.Ticket{})); err != nil {
		t.Fatal(err)
	}
	viewFn = func(context.Context) (View, error) {
		return memView{lsn: 100, data: map[string][]byte{}}, nil
	}
	if _, err := tr.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := meta.leases[10]; got == 0 {
		t.Fatal("Reconcile cleared absent undecided job with unknown EntryLSN")
	}
	// Observing a sibling job below EntryLSN must keep the absent undecided job and not downgrade epoch.
	j5 := makeJobID(t, 5)
	j6 := makeJobID(t, 6)
	r5, err := tr.BeginRegistration(t.Context(), j5, []ids.ObjectID{20})
	if err != nil {
		t.Fatal(err)
	}
	ep5, _ := r5.Epoch(20)
	if err := r5.Resolve(t.Context(), commitrequest.OutcomeUnknownOf(logentry.NewTicket(1, 10))); err != nil {
		t.Fatal(err)
	}
	tn := keyspace.ForTenant(1, "t1")
	k6, err := keyspace.ActiveDmlJobKey(tn, j6)
	if err != nil {
		t.Fatal(err)
	}
	viewFn = func(context.Context) (View, error) {
		return memView{
			lsn: 9,
			data: map[string][]byte{
				string(k6): encodeActiveDML(t, j6, jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: 1, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: ep5 - 1, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, 20, 0, 0),
			},
		}, nil
	}
	if _, err := tr.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, kept := tr.slots[20].undecidedJobs[j5]; !kept {
		t.Fatalf("Reconcile at LSN 9 with sibling j6 dropped absent undecided j5: %+v", tr.slots[20].undecidedJobs)
	}
	if got := meta.leases[20]; got != ep5 {
		t.Fatalf("Reconcile downgraded table 20 epoch to %d while j5 undecided, want %d", got, ep5)
	}
}

func TestFreshAndResetTrackerReconcileBeforeAdmittingRegistration(t *testing.T) {
	jLive := makeJobID(t, 1)
	jAbort := makeJobID(t, 2)

	t.Run("fresh_tracker", func(t *testing.T) {
		meta := newFakeMeta()
		meta.nextEpoch = 7
		meta.leases[10] = 7
		tr := NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
			return activeDMLView(t, 7, jLive), nil
		}, nil)
		r, err := tr.BeginRegistration(t.Context(), jAbort, []ids.ObjectID{10})
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Resolve(t.Context(), commitrequest.OutcomeAborted{}); err != nil {
			t.Fatal(err)
		}
		if got := meta.leases[10]; got != 7 {
			t.Fatalf("fresh Tracker aborted registration released live lease: got %d, want 7", got)
		}
	})

	t.Run("reset_on_new_term", func(t *testing.T) {
		meta := newFakeMeta()
		hasLive := false
		tr := NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
			if hasLive {
				return activeDMLView(t, 9, jLive), nil
			}
			return memView{data: map[string][]byte{}}, nil
		}, nil)
		if _, err := tr.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		hasLive = true
		meta.nextEpoch = 9
		meta.leases[10] = 9
		tr.Reset()
		r, err := tr.BeginRegistration(t.Context(), jAbort, []ids.ObjectID{10})
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Resolve(t.Context(), commitrequest.OutcomeAborted{}); err != nil {
			t.Fatal(err)
		}
		if got := meta.leases[10]; got != 9 {
			t.Fatalf("Reset Tracker aborted registration released live lease: got %d, want 9", got)
		}
	})
}

func TestReleaseJobAfterReconcileOfInflightClearsCommitted(t *testing.T) {
	meta := newFakeMeta()
	viewFn := emptyView
	tr := NewTracker("shard_1", false, meta, func(ctx context.Context) (View, error) {
		return viewFn(ctx)
	}, nil)
	j := makeJobID(t, 1)
	r, err := tr.BeginRegistration(t.Context(), j, []ids.ObjectID{10})
	if err != nil {
		t.Fatal(err)
	}
	viewFn = func(context.Context) (View, error) {
		return activeDMLView(t, 1, j), nil
	}
	if _, err := tr.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := tr.ReleaseJob(t.Context(), j, []ids.ObjectID{10}, nil); err != nil {
		t.Fatal(err)
	}
	if err := r.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
		t.Fatal(err)
	}
	if ep, ok := meta.leases[10]; ok {
		t.Fatalf("killed job left lease %d and slot=%+v", ep, tr.slots[10])
	}
}

func TestRegistrationBoundToTermAcrossReset(t *testing.T) {
	t.Run("context_cancelled_and_resolve_rejected", func(t *testing.T) {
		meta := newFakeMeta()
		tr := NewTracker("shard_1", false, meta, emptyView, nil)
		r1, err := tr.BeginRegistration(t.Context(), makeJobID(t, 1), []ids.ObjectID{10})
		if err != nil {
			t.Fatal(err)
		}
		if r1.Context().Err() != nil {
			t.Fatalf("r1.Context canceled before Reset: %v", r1.Context().Err())
		}
		tr.Reset()
		if !errors.Is(r1.Context().Err(), context.Canceled) || !errors.Is(context.Cause(r1.Context()), ErrTrackerReset) {
			t.Fatalf("after Reset, r1.Context err=%v cause=%v, want Canceled / ErrTrackerReset", r1.Context().Err(), context.Cause(r1.Context()))
		}
		r2, err := tr.BeginRegistration(t.Context(), makeJobID(t, 2), []ids.ObjectID{20})
		if err != nil {
			t.Fatal(err)
		}
		if err := r2.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
			t.Fatal(err)
		}
		if err := r1.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); !errors.Is(err, ErrTrackerReset) {
			t.Fatalf("r1.Resolve after Reset = %v, want ErrTrackerReset", err)
		}
		if err := r1.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
			t.Fatalf("second r1.Resolve = %v, want nil", err)
		}
		if meta.leases[10] != 0 {
			t.Fatalf("reset term job 1 kept lease %d", meta.leases[10])
		}
	})

	t.Run("reset_during_acquire_returns_typed_error_and_releases", func(t *testing.T) {
		meta := newFakeMeta()
		tr := NewTracker("shard_1", false, meta, emptyView, nil)
		if _, err := tr.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		var regCtxErr error
		meta.onAcquire = func(ctx context.Context, tableID ids.ObjectID, _ ids.ShardID) (ids.LeaseEpoch, error) {
			tr.Reset()
			regCtxErr = ctx.Err()
			meta.mu.Lock()
			defer meta.mu.Unlock()
			meta.nextEpoch++
			ep := meta.nextEpoch
			meta.leases[tableID] = ep
			return ep, nil
		}
		if _, err := tr.BeginRegistration(t.Context(), makeJobID(t, 1), []ids.ObjectID{10}); !errors.Is(err, ErrTrackerReset) {
			t.Fatalf("BeginRegistration during Reset = %v, want ErrTrackerReset", err)
		}
		if !errors.Is(regCtxErr, context.Canceled) {
			t.Fatalf("Acquire context err after Reset = %v, want Canceled", regCtxErr)
		}
		if len(meta.leases) != 0 || len(meta.releases) != 1 {
			t.Fatalf("stale Acquire was not released: leases=%+v releases=%+v", meta.leases, meta.releases)
		}
	})
}

func TestReleaseDuringInitialReconcileExcludesKilledJob(t *testing.T) {
	t.Run("single_job_table", func(t *testing.T) {
		meta := newFakeMeta()
		meta.nextEpoch, meta.leases[10] = 7, 7
		j1 := makeJobID(t, 1)
		var tr *Tracker
		tr = NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
			v := activeDMLViewAt(t, 5, 7, j1)
			if err := tr.ReleaseJob(t.Context(), j1, []ids.ObjectID{10}, nil); err != nil {
				return nil, err
			}
			return v, nil
		}, nil)
		r, err := tr.BeginRegistration(t.Context(), makeJobID(t, 2), []ids.ObjectID{10})
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Resolve(t.Context(), commitrequest.OutcomeAborted{}); err != nil {
			t.Fatal(err)
		}
		if ep, ok := meta.leases[10]; ok {
			t.Fatalf("killed job 1 resurrected lease %d: %+v", ep, tr.slots[10])
		}
	})

	t.Run("two_job_table_preserves_sibling", func(t *testing.T) {
		meta := newFakeMeta()
		meta.nextEpoch, meta.leases[10] = 9, 9
		j1 := makeJobID(t, 1)
		j2 := makeJobID(t, 2)
		tn := keyspace.ForTenant(1, "t1")
		k1, err := keyspace.ActiveDmlJobKey(tn, j1)
		if err != nil {
			t.Fatal(err)
		}
		k2, err := keyspace.ActiveDmlJobKey(tn, j2)
		if err != nil {
			t.Fatal(err)
		}
		sc1 := jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: 1, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 9, CredentialTenantBound: false}
		sc2 := jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: 1, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 7, CredentialTenantBound: false}
		v := memView{
			lsn: 5,
			data: map[string][]byte{
				string(k1): encodeActiveDML(t, j1, sc1, jobfmt.DMLUpdate{}, 10, 0, 0),
				string(k2): encodeActiveDML(t, j2, sc2, jobfmt.DMLUpdate{}, 10, 0, 0),
			},
		}
		var tr *Tracker
		tr = NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
			if rerr := tr.ReleaseJob(t.Context(), j1, []ids.ObjectID{10}, nil); rerr != nil {
				return nil, rerr
			}
			return v, nil
		}, nil)
		res, err := tr.Reconcile(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if res.SmallestJobID[10] != j2 {
			t.Fatalf("SmallestJobID[10] = %s, want surviving sibling %s", res.SmallestJobID[10], j2)
		}
		if res.Active[10] != 7 || meta.leases[10] != 7 {
			t.Fatalf("Active[10]=%d meta.leases[10]=%d, want surviving sibling epoch 7", res.Active[10], meta.leases[10])
		}
		if _, dead := tr.slots[10].committedJobs[j1]; dead {
			t.Fatalf("killed job %s remained in committedJobs: %+v", j1, tr.slots[10].committedJobs)
		}
		if _, live := tr.slots[10].committedJobs[j2]; !live {
			t.Fatalf("surviving job %s missing from committedJobs: %+v", j2, tr.slots[10].committedJobs)
		}
	})

	t.Run("touched_slot_excludes_released_from_smallest", func(t *testing.T) {
		meta := newFakeMeta()
		j1 := makeJobID(t, 1)
		j2 := makeJobID(t, 2)
		viewFn := emptyView
		tr := NewTracker("shard_1", false, meta, func(ctx context.Context) (View, error) {
			return viewFn(ctx)
		}, nil)
		r1, err := tr.BeginRegistration(t.Context(), j1, []ids.ObjectID{10})
		if err != nil {
			t.Fatal(err)
		}
		if err := r1.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
			t.Fatal(err)
		}
		r2, err := tr.BeginRegistration(t.Context(), j2, []ids.ObjectID{10})
		if err != nil {
			t.Fatal(err)
		}
		if err := r2.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
			t.Fatal(err)
		}
		viewFn = func(context.Context) (View, error) {
			v := activeDMLViewAt(t, 5, 1, j1, j2)
			if rerr := tr.ReleaseJob(t.Context(), j1, []ids.ObjectID{10}, nil); rerr != nil {
				return nil, rerr
			}
			return v, nil
		}
		res, err := tr.Reconcile(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if res.SmallestJobID[10] != j2 {
			t.Fatalf("SmallestJobID[10] = %s, want %s", res.SmallestJobID[10], j2)
		}
	})
}

func TestResetReturnsErrTrackerReset(t *testing.T) {
	t.Run("during_open_view", func(t *testing.T) {
		meta := newFakeMeta()
		var tr *Tracker
		tr = NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
			tr.Reset()
			return emptyView(t.Context())
		}, nil)
		if _, err := tr.Reconcile(t.Context()); !errors.Is(err, ErrTrackerReset) {
			t.Fatalf("Reconcile err = %v, want ErrTrackerReset", err)
		}
	})

	t.Run("during_meta_sync", func(t *testing.T) {
		meta := newFakeMeta()
		var tr *Tracker
		meta.onSync = func(ids.LeaseEpoch, map[ids.ObjectID]ids.LeaseEpoch, []ids.ObjectID) {
			tr.Reset()
		}
		tr = NewTracker("shard_1", false, meta, emptyView, nil)
		if _, err := tr.Reconcile(t.Context()); !errors.Is(err, ErrTrackerReset) {
			t.Fatalf("Reconcile err = %v, want ErrTrackerReset", err)
		}
	})
}

func openRegCount(tr *Tracker) int {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return len(tr.openRegs)
}

func TestResolveDropsOpenRegistrationAndCancelsContext(t *testing.T) {
	for _, tc := range []struct {
		name    string
		outcome commitrequest.CommitOutcome
	}{
		{"committed", commitrequest.OutcomeCommitted{}},
		{"aborted", commitrequest.OutcomeAborted{}},
		{"unknown_with_lsn", commitrequest.OutcomeUnknownOf(logentry.NewTicket(1, 5))},
		{"unknown_without_lsn", commitrequest.OutcomeUnknownOf(logentry.Ticket{})},
		{"nil_routes_to_unknown", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := NewTracker("shard_1", false, newFakeMeta(), emptyView, nil)
			r, err := tr.BeginRegistration(t.Context(), makeJobID(t, 1), []ids.ObjectID{10})
			if err != nil {
				t.Fatal(err)
			}
			if n := openRegCount(tr); n != 1 || r.Context().Err() != nil {
				t.Fatalf("before Resolve: openRegs=%d ctx err=%v, want 1 and nil", n, r.Context().Err())
			}
			if err := r.Resolve(t.Context(), tc.outcome); err != nil {
				t.Fatal(err)
			}
			if n := openRegCount(tr); n != 0 {
				t.Fatalf("after Resolve: openRegs=%d, want 0", n)
			}
			if r.Context().Err() == nil {
				t.Fatal("after Resolve: registration context is not canceled")
			}
		})
	}
}

func TestFailedBeginRegistrationDropsOpenRegistrationAndCancelsContext(t *testing.T) {
	meta := newFakeMeta()
	failErr := errors.New("acquire failed")
	var regCtx context.Context
	meta.onAcquire = func(ctx context.Context, _ ids.ObjectID, _ ids.ShardID) (ids.LeaseEpoch, error) {
		regCtx = ctx
		return 0, failErr
	}
	tr := NewTracker("shard_1", false, meta, emptyView, nil)
	if _, err := tr.BeginRegistration(t.Context(), makeJobID(t, 1), []ids.ObjectID{10}); !errors.Is(err, failErr) {
		t.Fatalf("BeginRegistration err = %v, want %v", err, failErr)
	}
	if n := openRegCount(tr); n != 0 {
		t.Fatalf("after failed BeginRegistration: openRegs=%d, want 0", n)
	}
	if regCtx.Err() == nil {
		t.Fatal("after failed BeginRegistration: registration context is not canceled")
	}
}

func TestOverlappingReconcilesKeepReleasedJobsUntilLastFinishes(t *testing.T) {
	var tr *Tracker
	released := func() int {
		tr.mu.Lock()
		defer tr.mu.Unlock()
		return len(tr.releasedDuringReconcile)
	}
	depth := 0
	tr = NewTracker("shard_1", false, newFakeMeta(), func(context.Context) (View, error) {
		depth++
		if depth == 2 {
			if err := tr.ReleaseJob(t.Context(), makeJobID(t, 1), []ids.ObjectID{10}, nil); err != nil {
				return nil, err
			}
			return emptyView(t.Context())
		}
		// The second Reconcile runs to completion while the first is still open.
		if _, err := tr.Reconcile(t.Context()); err != nil {
			return nil, err
		}
		if n := released(); n != 1 {
			t.Errorf("after inner Reconcile: releasedDuringReconcile has %d tables, want 1", n)
		}
		return emptyView(t.Context())
	}, nil)
	if _, err := tr.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := released(); n != 0 {
		t.Fatalf("after last Reconcile: releasedDuringReconcile has %d tables, want 0", n)
	}
}

type scanErrView struct {
	err error
}

func (v scanErrView) LSN() logentry.LSN { return 0 }

func (v scanErrView) Get([]byte) ([]byte, bool, error) { return nil, false, nil }

func (v scanErrView) Scan(_, _ []byte, _ func(key, value []byte) error) error { return v.err }

func TestReconcileWrapsCorruptActiveDMLRecords(t *testing.T) {
	tn := keyspace.ForTenant(ids.TenantTypeID(70000), "t1")
	j1 := makeJobID(t, 1)
	j2 := makeJobID(t, 2)
	k1, err := keyspace.ActiveDmlJobKey(tn, j1)
	if err != nil {
		t.Fatal(err)
	}
	validScope := jobfmt.DMLSingleTenant{
		Tenant:                jobfmt.JobTenantRef{TypeID: 70000, ID: "t1", TypeName: opt.None[string]()},
		Registration:          jobfmt.DMLRegistrationUnbound{},
		LeaseEpoch:            1,
		CredentialTenantBound: false,
	}
	globalScope := jobfmt.DMLGlobal{LeaseEpoch: 1}

	cases := []struct {
		name string
		data map[string][]byte
	}{
		{
			name: "corrupt_key",
			data: map[string][]byte{
				string(append(bytes.Clone(keys.ActiveDmlJob.Tag()), 0xff)): encodeActiveDML(t, j1, validScope, jobfmt.DMLUpdate{}, 10, 0, 0),
			},
		},
		{
			name: "corrupt_value",
			data: map[string][]byte{
				string(k1): {0xff, 0xff},
			},
		},
		{
			name: "record_id_mismatch",
			data: map[string][]byte{
				string(k1): encodeActiveDML(t, j2, validScope, jobfmt.DMLUpdate{}, 10, 0, 0),
			},
		},
		{
			name: "invalid_scope_global_on_tenant_shard",
			data: map[string][]byte{
				string(k1): encodeActiveDML(t, j1, globalScope, jobfmt.DMLUpdate{}, 10, 0, 0),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr := NewTracker("shard_1", false, newFakeMeta(), func(context.Context) (View, error) {
				return memView{data: tc.data}, nil
			}, nil)
			_, rerr := tr.Reconcile(t.Context())
			if !errors.Is(rerr, ErrCorruptRecord) {
				t.Fatalf("Reconcile err = %v, want ErrCorruptRecord", rerr)
			}
		})
	}

	t.Run("scan_io_error_not_wrapped", func(t *testing.T) {
		ioErr := errors.New("storage read failed")
		tr := NewTracker("shard_1", false, newFakeMeta(), func(context.Context) (View, error) {
			return scanErrView{err: ioErr}, nil
		}, nil)
		_, rerr := tr.Reconcile(t.Context())
		if !errors.Is(rerr, ioErr) || errors.Is(rerr, ErrCorruptRecord) {
			t.Fatalf("Reconcile err = %v, want %v without ErrCorruptRecord", rerr, ioErr)
		}
	})
}
