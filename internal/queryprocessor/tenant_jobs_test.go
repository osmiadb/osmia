package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/joblease"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type tenantBarrierCall struct {
	target    StopBarrierTarget
	commitLSN logentry.LSN
	ctxCause  error
}

type recordingBarrierRouter struct {
	ShardRouter
	mu    sync.Mutex
	calls []tenantBarrierCall
	err   error
}

func (r *recordingBarrierRouter) AwaitJobStopBarrier(ctx context.Context, target StopBarrierTarget, commitLSN logentry.LSN) error {
	r.mu.Lock()
	r.calls = append(r.calls, tenantBarrierCall{
		target:    target,
		commitLSN: commitLSN,
		ctxCause:  context.Cause(ctx),
	})
	err := r.err
	r.mu.Unlock()
	return err
}

func (r *recordingBarrierRouter) take() []tenantBarrierCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.calls
	r.calls = nil
	return out
}

func (r *recordingBarrierRouter) takeSplit(t *testing.T) (tenants []keyspace.Tenant, jobs []StopOneJob) {
	t.Helper()
	for _, c := range r.take() {
		if c.commitLSN != 0 {
			t.Fatalf("tenant barrier commitLSN = %d, want 0 (local drain only)", c.commitLSN)
		}
		if c.ctxCause != nil {
			t.Fatalf("tenant barrier ctx canceled with %v", c.ctxCause)
		}
		switch tgt := c.target.(type) {
		case StopTenantJobs:
			tenants = append(tenants, tgt.Tenant)
		case StopOneJob:
			jobs = append(jobs, tgt)
		case StopAllJobs:
			t.Fatalf("unexpected stop barrier target %T", c.target)
		default:
			t.Fatalf("unexpected stop barrier target %T", c.target)
		}
	}
	return tenants, jobs
}

type recordingAdj struct {
	Adjudicator
	mu   sync.Mutex
	reqs []commitrequest.Request
}

func (a *recordingAdj) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	a.mu.Lock()
	a.reqs = append(a.reqs, req)
	a.mu.Unlock()
	return a.Adjudicator.Commit(ctx, req)
}

func (a *recordingAdj) takeReqs() []commitrequest.Request {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := a.reqs
	a.reqs = nil
	return out
}

type failingMetaClient struct {
	err error
}

func (m failingMetaClient) Acquire(context.Context, ids.ObjectID, ids.ShardID) (ids.LeaseEpoch, error) {
	return 0, m.err
}

func (m failingMetaClient) Release(context.Context, ids.ObjectID, ids.ShardID, ids.LeaseEpoch) error {
	return m.err
}

func (m failingMetaClient) ReadBound(context.Context) (ids.LeaseEpoch, error) {
	return 0, m.err
}

func (m failingMetaClient) Sync(context.Context, ids.ShardID, ids.LeaseEpoch, map[ids.ObjectID]ids.LeaseEpoch, []ids.ObjectID, joblease.SyncMode) error {
	return m.err
}

func testJobID(t *testing.T, last byte) ids.JobID {
	t.Helper()
	jid, err := ids.JobIDFromBytes([]byte{0x01, 0x95, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, last})
	if err != nil {
		t.Fatal(err)
	}
	return jid
}

func seedActiveDMLJob(
	t *testing.T,
	p *Processor,
	tn tenant.Key,
	jid ids.JobID,
	tblID ids.ObjectID,
	epoch ids.LeaseEpoch,
	reg jobfmt.DMLRegistrationScope,
	status jobfmt.JobStatus,
	stopSeq uint64,
) []byte {
	t.Helper()
	tid, ok := tn.Get()
	if !ok {
		t.Fatal("seedActiveDMLJob requires tenant key")
	}
	ktn := keyspace.ForTenant(tn.TypeID(), tid)
	key, err := keyspace.ActiveDmlJobKey(ktn, jid)
	if err != nil {
		t.Fatal(err)
	}
	val, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            jid,
		Statement:     "",
		Status:        status,
		ProcessedRows: 0,
		StartedAt:     10,
		StopSeq:       stopSeq,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLSingleTenant{
				Tenant:                jobfmt.JobTenantRef{TypeID: tn.TypeID(), ID: tid, TypeName: opt.None[string]()},
				Registration:          reg,
				LeaseEpoch:            epoch,
				CredentialTenantBound: false,
			},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     tblID,
			FrozenNow:         10,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, p, logentry.TablePut{Key: key, Value: val})
	return key
}

func readActiveDMLJob(t *testing.T, p *Processor, key []byte) (jobfmt.JobRecord, jobfmt.DMLSingleTenant) {
	t.Helper()
	v, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	raw, found, err := v.Get(key)
	if err != nil || !found {
		t.Fatalf("readActiveDMLJob(%x): found=%t err=%v", key, found, err)
	}
	rec, err := jobfmt.DecodeJobRecord(raw)
	if err != nil {
		t.Fatalf("DecodeJobRecord(%x): %v", key, err)
	}
	dml, ok := rec.Spec.(jobfmt.DMLJobSpec)
	if !ok {
		t.Fatalf("spec = %T, want DMLJobSpec", rec.Spec)
	}
	sc, ok := dml.Scope.(jobfmt.DMLSingleTenant)
	if !ok {
		t.Fatalf("scope = %T, want DMLSingleTenant", dml.Scope)
	}
	return rec, sc
}

func wantBoundState(t *testing.T, what string, sc jobfmt.DMLSingleTenant, wantBound bool, wantSum [32]byte) {
	t.Helper()
	switch r := sc.Registration.(type) {
	case jobfmt.DMLRegistrationUnbound:
		if wantBound {
			t.Fatalf("%s: registration is unbound, want bound %x", what, wantSum)
		}
	case jobfmt.DMLRegistrationBoundTenant:
		if !wantBound {
			t.Fatalf("%s: registration is bound %x, want unbound", what, r.FenceTokenSHA256)
		}
		if r.FenceTokenSHA256 != wantSum {
			t.Fatalf("%s: registration digest = %x, want %x", what, r.FenceTokenSHA256, wantSum)
		}
	default:
		t.Fatalf("%s: unexpected registration %T", what, sc.Registration)
	}
}

func hasSpanRead(reqs []commitrequest.Request, want keyspace.Span) bool {
	for _, req := range reqs {
		for _, r := range req.Reads {
			if bytes.Equal(r.Lower, want.Start) && bytes.Equal(r.Upper, want.End) {
				return true
			}
		}
	}
	return false
}

func TestFenceUnfenceTenantActiveDMLJobTransitions(t *testing.T) {
	f := newFenceTest(t)
	barrier := &recordingBarrierRouter{ShardRouter: f.l.router}
	recAdj := &recordingAdj{Adjudicator: f.l.adj}
	f.l.router = barrier
	f.l.adj = recAdj

	tblID := tableIDOf(t, f.l, "r")
	tnB, err := tkString(f.l, "b")
	if err != nil {
		t.Fatal(err)
	}
	ktnA := keyspace.ForTenant(f.tn.TypeID(), "a")
	activeSpanA, err := keyspace.ActiveDmlJobSpan(ktnA.Scope())
	if err != nil {
		t.Fatal(err)
	}

	ta, tb, tc := testFenceToken(t, 1), testFenceToken(t, 2), testFenceToken(t, 3)
	var none fencetoken.Digest
	boundA := jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: ta.Sum()}
	boundB := jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: tb.Sum()}
	unbound := jobfmt.DMLRegistrationUnbound{}
	failure := jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "check failed"}

	// Seed an unbound RUNNING job on A and a bound RUNNING job on B before initial FENCE.
	jUnbound := testJobID(t, 0x40)
	jOtherTn := testJobID(t, 0x10)
	kUnbound := seedActiveDMLJob(t, f.l, f.tn, jUnbound, tblID, 1, unbound, jobfmt.StatusRunning{}, 2)
	kOtherTn := seedActiveDMLJob(t, f.l, tnB, jOtherTn, tblID, 1, boundA, jobfmt.StatusRunning{}, 1)

	// Initial plain FENCE changes NO job record, records ActiveDmlJobSpan OCC read, and drains tenant A.
	recAdj.takeReqs()
	barrier.take()
	f.ok("initial FENCE TENANT", ta, step("FENCE TENANT"))
	if !hasSpanRead(recAdj.takeReqs(), activeSpanA) {
		t.Fatal("initial FENCE TENANT did not record ActiveDmlJobSpan OCC read")
	}
	if tenants, jobs := barrier.takeSplit(t); len(tenants) != 1 || tenants[0] != ktnA || len(jobs) != 0 {
		t.Fatalf("initial FENCE barrier = (%v, %v), want tenant A only", tenants, jobs)
	}
	rec, sc := readActiveDMLJob(t, f.l, kUnbound)
	wantBoundState(t, "unbound after initial FENCE", sc, false, [32]byte{})
	if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 2 {
		t.Fatalf("unbound after initial FENCE = (%s, stopSeq=%d), want (RUNNING, 2)", rec.State(), rec.StopSeq)
	}

	// Seed jobs bound to A (RUNNING, PAUSED, FAILED) and a job bound to unrelated digest B.
	// Insert larger job ID first to prove smallest-jobID selection is not scan/insert order accident.
	jRunA := testJobID(t, 0x35)
	jPausedA := testJobID(t, 0x20)
	jFailedA := testJobID(t, 0x30)
	jOtherDigest := testJobID(t, 0x50)
	kRunA := seedActiveDMLJob(t, f.l, f.tn, jRunA, tblID, 1, boundA, jobfmt.StatusRunning{}, 3)
	kPausedA := seedActiveDMLJob(t, f.l, f.tn, jPausedA, tblID, 1, boundA, jobfmt.StatusPaused{}, 5)
	kFailedA := seedActiveDMLJob(t, f.l, f.tn, jFailedA, tblID, 1, boundA, jobfmt.StatusFailed{FinishedAt: opt.None[ids.EpochMicros](), Failure: failure, FailedTenant: opt.None[jobfmt.JobTenantRef]()}, 7)
	kOtherDigest := seedActiveDMLJob(t, f.l, f.tn, jOtherDigest, tblID, 1, boundB, jobfmt.StatusRunning{}, 4)

	// Same-token plain FENCE and same-token REPLACE leave jobs bound to A unchanged.
	firstID := f.fences()[0]
	f.ok("same-token FENCE", ta, step("FENCE TENANT"))
	f.ok("same-token REPLACE", ta, step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.MustParse(firstID))))
	barrier.take()
	rec, sc = readActiveDMLJob(t, f.l, kRunA)
	wantBoundState(t, "jRunA after same-token FENCE/REPLACE", sc, true, ta.Sum())
	if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 3 {
		t.Fatalf("jRunA after same-token = (%s, %d), want (RUNNING, 3)", rec.State(), rec.StopSeq)
	}

	// Wrong fence_id on REPLACE rejects without mutating 0x2a or invoking barrier.
	f.wantFenced("REPLACE with wrong fence_id", f.run(tb, step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.Max()))), firstID)
	if tenants, jobs := barrier.takeSplit(t); len(tenants) != 0 || len(jobs) != 0 {
		t.Fatalf("rejected REPLACE invoked barrier: (%v, %v)", tenants, jobs)
	}
	rec, sc = readActiveDMLJob(t, f.l, kRunA)
	wantBoundState(t, "jRunA after rejected REPLACE", sc, true, ta.Sum())

	// Normal UNFENCE rejects with JOB_IN_PROGRESS naming smallest bound job ID (jPausedA < jFailedA < jRunA < jOtherDigest).
	recAdj.takeReqs()
	wantJobInProgress(t, "normal UNFENCE with multiple bound jobs", f.run(ta, step("UNFENCE TENANT")), jPausedA.String())
	if reqs := recAdj.takeReqs(); len(reqs) != 0 {
		t.Fatalf("rejected UNFENCE emitted commit requests: %d", len(reqs))
	}
	if len(f.fences()) != 1 {
		t.Fatalf("rejected UNFENCE removed fence: %v", f.fences())
	}
	if tenants, jobs := barrier.takeSplit(t); len(tenants) != 0 || len(jobs) != 0 {
		t.Fatalf("rejected UNFENCE invoked barrier: (%v, %v)", tenants, jobs)
	}

	// Dry-run of FENCE REPLACE changes nothing and does not invoke barrier.
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.MustParse(firstID)))},
		Fence:  tb,
		DryRun: true,
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatalf("dry-run REPLACE: %v", err)
	}
	if tenants, jobs := barrier.takeSplit(t); len(tenants) != 0 || len(jobs) != 0 {
		t.Fatalf("dry-run REPLACE invoked barrier: (%v, %v)", tenants, jobs)
	}
	rec, sc = readActiveDMLJob(t, f.l, kRunA)
	wantBoundState(t, "jRunA after dry-run REPLACE", sc, true, ta.Sum())

	// Real FENCE TENANT REPLACE (ta -> tb) clears jobs bound to ta, moves RUNNING -> PAUSED (StopSeq++),
	// keeps PAUSED/FAILED states, leaves unbound, unrelated digest B, and tenant B untouched.
	recAdj.takeReqs()
	f.ok("FENCE TENANT REPLACE ta->tb", tb, step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.MustParse(firstID))))
	if !hasSpanRead(recAdj.takeReqs(), activeSpanA) {
		t.Fatal("FENCE TENANT REPLACE did not record ActiveDmlJobSpan OCC read")
	}
	if tenants, jobs := barrier.takeSplit(t); len(tenants) != 1 || tenants[0] != ktnA || len(jobs) != 0 {
		t.Fatalf("REPLACE barrier = (%v, %v), want tenant A only", tenants, jobs)
	}
	rec, sc = readActiveDMLJob(t, f.l, kRunA)
	wantBoundState(t, "jRunA after REPLACE", sc, false, [32]byte{})
	if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 4 {
		t.Fatalf("jRunA after REPLACE = (%s, %d), want (PAUSED, 4)", rec.State(), rec.StopSeq)
	}
	rec, sc = readActiveDMLJob(t, f.l, kPausedA)
	wantBoundState(t, "jPausedA after REPLACE", sc, false, [32]byte{})
	if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 5 {
		t.Fatalf("jPausedA after REPLACE = (%s, %d), want (PAUSED, 5)", rec.State(), rec.StopSeq)
	}
	rec, sc = readActiveDMLJob(t, f.l, kFailedA)
	wantBoundState(t, "jFailedA after REPLACE", sc, false, [32]byte{})
	if rec.State() != jobfmt.JobStateFailed || rec.StopSeq != 7 {
		t.Fatalf("jFailedA after REPLACE = (%s, %d), want (FAILED, 7)", rec.State(), rec.StopSeq)
	}
	rec, sc = readActiveDMLJob(t, f.l, kUnbound)
	wantBoundState(t, "jUnbound after REPLACE", sc, false, [32]byte{})
	if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 2 {
		t.Fatalf("jUnbound after REPLACE = (%s, %d), want (RUNNING, 2)", rec.State(), rec.StopSeq)
	}
	rec, sc = readActiveDMLJob(t, f.l, kOtherDigest)
	wantBoundState(t, "jOtherDigest after REPLACE", sc, true, tb.Sum())
	if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 4 {
		t.Fatalf("jOtherDigest after REPLACE = (%s, %d), want (RUNNING, 4)", rec.State(), rec.StopSeq)
	}
	rec, sc = readActiveDMLJob(t, f.l, kOtherTn)
	wantBoundState(t, "jOtherTn after REPLACE", sc, true, ta.Sum())
	if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 1 {
		t.Fatalf("jOtherTn after REPLACE = (%s, %d), want (RUNNING, 1)", rec.State(), rec.StopSeq)
	}

	// FENCE TENANT FORCE (tb -> tc) clears jobs bound to superseded tb (jOtherDigest).
	f.ok("FENCE TENANT FORCE tb->tc", tc, step("FENCE TENANT FORCE"))
	if tenants, jobs := barrier.takeSplit(t); len(tenants) != 1 || tenants[0] != ktnA || len(jobs) != 0 {
		t.Fatalf("FENCE FORCE barrier = (%v, %v), want tenant A only", tenants, jobs)
	}
	rec, sc = readActiveDMLJob(t, f.l, kOtherDigest)
	wantBoundState(t, "jOtherDigest after FENCE FORCE", sc, false, [32]byte{})
	if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 5 {
		t.Fatalf("jOtherDigest after FENCE FORCE = (%s, %d), want (PAUSED, 5)", rec.State(), rec.StopSeq)
	}

	// With only unbound 0x2a jobs remaining, normal UNFENCE succeeds and removes 0x1e.
	recAdj.takeReqs()
	barrier.take()
	f.ok("normal UNFENCE with only unbound jobs", tc, step("UNFENCE TENANT"))
	if !hasSpanRead(recAdj.takeReqs(), activeSpanA) {
		t.Fatal("UNFENCE TENANT did not record ActiveDmlJobSpan OCC read")
	}
	if len(f.fences()) != 0 {
		t.Fatalf("fences after UNFENCE = %v, want empty", f.fences())
	}
	if tenants, jobs := barrier.takeSplit(t); len(tenants) != 0 || len(jobs) != 0 {
		t.Fatalf("plain UNFENCE invoked barrier unexpectedly: (%v, %v)", tenants, jobs)
	}

	// Seed bound RUNNING, PAUSED, and FAILED jobs again, test normal UNFENCE rejection for each state individually,
	// and verify UNFENCE TENANT FORCE unbinds all, moves RUNNING -> PAUSED (StopSeq++), and runs per-job barrier.
	f.ok("re-fence with ta", ta, step("FENCE TENANT"))
	boundC := jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: tc.Sum()}
	jF := testJobID(t, 0x61)
	jP := testJobID(t, 0x62)
	jR := testJobID(t, 0x63)
	kF := seedActiveDMLJob(t, f.l, f.tn, jF, tblID, 1, boundA, jobfmt.StatusFailed{FinishedAt: opt.None[ids.EpochMicros](), Failure: failure, FailedTenant: opt.None[jobfmt.JobTenantRef]()}, 7)
	wantJobInProgress(t, "UNFENCE with bound FAILED", f.run(ta, step("UNFENCE TENANT")), jF.String())
	kP := seedActiveDMLJob(t, f.l, f.tn, jP, tblID, 1, boundA, jobfmt.StatusPaused{}, 5)
	kR := seedActiveDMLJob(t, f.l, f.tn, jR, tblID, 1, boundC, jobfmt.StatusRunning{}, 10)

	// Dry-run of UNFENCE FORCE writes nothing and invokes no barrier.
	barrier.take()
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{
		Tenant: f.tn,
		Steps:  []Step{step("UNFENCE TENANT FORCE")},
		Fence:  none,
		DryRun: true,
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatalf("dry-run UNFENCE FORCE: %v", err)
	}
	if tenants, jobs := barrier.takeSplit(t); len(tenants) != 0 || len(jobs) != 0 {
		t.Fatalf("dry-run UNFENCE FORCE invoked barrier: (%v, %v)", tenants, jobs)
	}
	rec, sc = readActiveDMLJob(t, f.l, kR)
	wantBoundState(t, "jR after dry-run UNFENCE FORCE", sc, true, tc.Sum())

	// Real UNFENCE TENANT FORCE (empty token, alone) unbinds ALL bound jobs and runs per-job barrier for paused ones.
	barrier.take()
	f.ok("UNFENCE TENANT FORCE", none, step("UNFENCE TENANT FORCE"))
	if len(f.fences()) != 0 {
		t.Fatalf("fences after UNFENCE FORCE = %v, want empty", f.fences())
	}
	rec, sc = readActiveDMLJob(t, f.l, kF)
	wantBoundState(t, "jF after UNFENCE FORCE", sc, false, [32]byte{})
	if rec.State() != jobfmt.JobStateFailed || rec.StopSeq != 7 {
		t.Fatalf("jF after UNFENCE FORCE = (%s, %d), want (FAILED, 7)", rec.State(), rec.StopSeq)
	}
	rec, sc = readActiveDMLJob(t, f.l, kP)
	wantBoundState(t, "jP after UNFENCE FORCE", sc, false, [32]byte{})
	if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 5 {
		t.Fatalf("jP after UNFENCE FORCE = (%s, %d), want (PAUSED, 5)", rec.State(), rec.StopSeq)
	}
	rec, sc = readActiveDMLJob(t, f.l, kR)
	wantBoundState(t, "jR after UNFENCE FORCE", sc, false, [32]byte{})
	if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 11 {
		t.Fatalf("jR after UNFENCE FORCE = (%s, %d), want (PAUSED, 11)", rec.State(), rec.StopSeq)
	}
	tenants, jobs := barrier.takeSplit(t)
	if len(tenants) != 0 {
		t.Fatalf("UNFENCE FORCE unexpectedly called StopTenantJobs: %v", tenants)
	}
	wantJobs := []StopOneJob{{JobID: jP, StopSeq: 5}, {JobID: jR, StopSeq: 11}}
	if len(jobs) != len(wantJobs) || jobs[0] != wantJobs[0] || jobs[1] != wantJobs[1] {
		t.Fatalf("UNFENCE FORCE job barriers = %v, want %v", jobs, wantJobs)
	}

	// Same-transaction FENCE TENANT REPLACE + UNFENCE TENANT sees the post-write unbound overlay and succeeds.
	f.ok("re-fence with ta for combo tx", ta, step("FENCE TENANT"))
	comboID := f.fences()[0]
	jCombo := testJobID(t, 0x70)
	kCombo := seedActiveDMLJob(t, f.l, f.tn, jCombo, tblID, 1, boundA, jobfmt.StatusRunning{}, 8)
	barrier.take()
	f.ok("FENCE REPLACE + UNFENCE in same tx", tb,
		step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.MustParse(comboID))),
		step("UNFENCE TENANT"),
	)
	if len(f.fences()) != 0 {
		t.Fatalf("fences after REPLACE+UNFENCE = %v, want empty", f.fences())
	}
	rec, sc = readActiveDMLJob(t, f.l, kCombo)
	wantBoundState(t, "jCombo after REPLACE+UNFENCE", sc, false, [32]byte{})
	if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 9 {
		t.Fatalf("jCombo after REPLACE+UNFENCE = (%s, %d), want (PAUSED, 9)", rec.State(), rec.StopSeq)
	}
	if tenants, _ := barrier.takeSplit(t); len(tenants) != 1 || tenants[0] != ktnA {
		t.Fatalf("REPLACE+UNFENCE barrier tenants = %v, want [%v]", tenants, ktnA)
	}

	// Interactive path: FENCE REPLACE and UNFENCE FORCE apply identical transitions and barriers.
	if err := f.execInteractive(internalcap.MintLoopbackDataTx(), ta, step("FENCE TENANT")); err != nil {
		t.Fatalf("interactive FENCE: %v", err)
	}
	intID := f.fences()[0]
	jInt := testJobID(t, 0x75)
	kInt := seedActiveDMLJob(t, f.l, f.tn, jInt, tblID, 1, boundA, jobfmt.StatusRunning{}, 2)
	barrier.take()
	if err := f.execInteractive(internalcap.MintLoopbackDataTx(), tb, step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.MustParse(intID)))); err != nil {
		t.Fatalf("interactive REPLACE: %v", err)
	}
	rec, sc = readActiveDMLJob(t, f.l, kInt)
	wantBoundState(t, "jInt after interactive REPLACE", sc, false, [32]byte{})
	if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 3 {
		t.Fatalf("jInt after interactive REPLACE = (%s, %d), want (PAUSED, 3)", rec.State(), rec.StopSeq)
	}
	if tenants, _ := barrier.takeSplit(t); len(tenants) != 1 || tenants[0] != ktnA {
		t.Fatalf("interactive REPLACE barrier tenants = %v, want [%v]", tenants, ktnA)
	}
	jInt2 := testJobID(t, 0x76)
	kInt2 := seedActiveDMLJob(t, f.l, f.tn, jInt2, tblID, 1, boundB, jobfmt.StatusRunning{}, 4)
	if err := f.execInteractive(internalcap.MintLoopbackDataTx(), none, step("UNFENCE TENANT FORCE")); err != nil {
		t.Fatalf("interactive UNFENCE FORCE: %v", err)
	}
	rec, sc = readActiveDMLJob(t, f.l, kInt2)
	wantBoundState(t, "jInt2 after interactive UNFENCE FORCE", sc, false, [32]byte{})
	if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 5 {
		t.Fatalf("jInt2 after interactive UNFENCE FORCE = (%s, %d), want (PAUSED, 5)", rec.State(), rec.StopSeq)
	}
	if _, jobs := barrier.takeSplit(t); len(jobs) != 1 || jobs[0] != (StopOneJob{JobID: jInt2, StopSeq: 5}) {
		t.Fatalf("interactive UNFENCE FORCE barrier jobs = %v, want [{%s 5}]", jobs, jInt2)
	}

	// Corrupt 0x2a record must fail FENCE with INTERNAL (never silently skipped).
	jBad := testJobID(t, 0x7f)
	badKey, err := keyspace.ActiveDmlJobKey(ktnA, jBad)
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, f.l, logentry.TablePut{Key: badKey, Value: []byte("not-a-job-record")})
	wantReason(t, "FENCE with corrupt 0x2a", f.run(ta, step("FENCE TENANT")), reasons.Internal)
}

func TestUnfenceRejectsCorruptActiveDMLJob(t *testing.T) {
	f := newFenceTest(t)
	ta := testFenceToken(t, 1)
	var none fencetoken.Digest
	f.ok("FENCE TENANT", ta, step("FENCE TENANT"))
	ktnA := keyspace.ForTenant(f.tn.TypeID(), "a")
	badKey, err := keyspace.ActiveDmlJobKey(ktnA, testJobID(t, 0x7e))
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, f.l, logentry.TablePut{Key: badKey, Value: []byte("corrupt")})
	wantReason(t, "UNFENCE with corrupt 0x2a", f.run(ta, step("UNFENCE TENANT")), reasons.Internal)
	wantReason(t, "UNFENCE FORCE with corrupt 0x2a", f.run(none, step("UNFENCE TENANT FORCE")), reasons.Internal)
}

func TestPurgeTenantDeletesJobKeysZeroReadsAndSyncsLeases(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TENANT TYPE tk_string AS STRING"),
		step("CREATE TABLE only_t1 (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE shared_t (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE STREAM ev_s (tn tk_string, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (tn)"),
		step("CREATE CONSUMER ev_c ON ev_s"),
	)
	tenantProc := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, tenantProc,
		step("CREATE TENANT TYPE tk_string AS STRING"),
		step("CREATE TABLE only_t1 (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE shared_t (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE STREAM ev_s (tn tk_string, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (tn)"),
		step("CREATE CONSUMER ev_c ON ev_s"),
	)
	shardID := e.router.dataShards[0].ID()
	metaProc := e.query
	router := &twoJobRouter{
		ShardRouter: e.router,
		meta:        procShard{Shard: e.router.meta, proc: metaProc},
		global:      procShard{Shard: e.router.global, proc: metaProc},
		data:        []Shard{procShard{Shard: e.router.dataShards[0], proc: tenantProc}},
	}
	tenantProc.router = router
	metaProc.router = router
	defer func() { metaProc.router = e.router }()

	barrier := &recordingBarrierRouter{ShardRouter: router}
	recAdj := &recordingAdj{Adjudicator: tenantProc.adj}
	tenantProc.router = barrier
	tenantProc.adj = recAdj
	tenantProc.leases = joblease.NewTracker(shardID, false, metaLeaseClient{router: router}, openLeaseView(tenantProc), nil)

	tn1, err := tkString(tenantProc, "t1")
	if err != nil {
		t.Fatal(err)
	}
	tn2, err := tkString(tenantProc, "t2")
	if err != nil {
		t.Fatal(err)
	}
	ktn1 := keyspace.ForTenant(tn1.TypeID(), "t1")
	ktn2 := keyspace.ForTenant(tn2.TypeID(), "t2")

	onlyTbl := tableIDOf(t, metaProc, "only_t1")
	sharedTbl := tableIDOf(t, metaProc, "shared_t")
	coord := NewJobCoordinator(metaProc)
	epOnly, err := coord.AcquireTableJobLease(t.Context(), onlyTbl, shardID)
	if err != nil {
		t.Fatal(err)
	}
	epShared, err := coord.AcquireTableJobLease(t.Context(), sharedTbl, shardID)
	if err != nil {
		t.Fatal(err)
	}

	// Seed 0x28, 0x2a (1->0 on only_t1, 2->1 on shared_t), 0x2b (0x01 1 MiB, 0x02 cursor, 0x03 statement), and 0x27 progress.
	jTerm1, jAct1Only, jAct1Shared, jAct2Shared := testJobID(t, 0x01), testJobID(t, 0x02), testJobID(t, 0x03), testJobID(t, 0x04)
	termKey1, err := keyspace.TenantJobKey(ktn1, jTerm1)
	if err != nil {
		t.Fatal(err)
	}
	termKey2, err := keyspace.TenantJobKey(ktn2, jTerm1)
	if err != nil {
		t.Fatal(err)
	}
	termVal, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            jTerm1,
		Statement:     "",
		Status:        jobfmt.StatusSucceeded{FinishedAt: 100},
		ProcessedRows: 5,
		StartedAt:     10,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tn1.TypeID(), ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: epOnly, CredentialTenantBound: false},
			Statement:         jobfmt.DMLDelete{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     onlyTbl,
			FrozenNow:         10,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	termVal2, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            jTerm1,
		Statement:     "",
		Status:        jobfmt.StatusSucceeded{FinishedAt: 100},
		ProcessedRows: 5,
		StartedAt:     10,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tn2.TypeID(), ID: "t2", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: epShared, CredentialTenantBound: false},
			Statement:         jobfmt.DMLDelete{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     sharedTbl,
			FrozenNow:         10,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	actKey1Only := seedActiveDMLJob(t, tenantProc, tn1, jAct1Only, onlyTbl, epOnly, jobfmt.DMLRegistrationUnbound{}, jobfmt.StatusRunning{}, 0)
	actKey1Shared := seedActiveDMLJob(t, tenantProc, tn1, jAct1Shared, sharedTbl, epShared, jobfmt.DMLRegistrationUnbound{}, jobfmt.StatusPaused{}, 1)
	actKey2Shared := seedActiveDMLJob(t, tenantProc, tn2, jAct2Shared, sharedTbl, epShared, jobfmt.DMLRegistrationUnbound{}, jobfmt.StatusRunning{}, 0)

	bigPayload, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{
		RawSQL:             "START JOB UPDATE only_t1 SET id = 1",
		Params:             []jobfmt.NamedParamValue{{Name: "p", ValueBytes: bytes.Repeat([]byte{'X'}, (1<<20)-128)}},
		ReferencedTableIDs: nil})
	if err != nil {
		t.Fatal(err)
	}
	cursorVal, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{StopSeq: 1, ProcessedRows: 3, PrimaryKey: []byte("pk-secret-t1")})
	if err != nil {
		t.Fatal(err)
	}
	stmtVal, err := jobfmt.EncodeJobStatement(jobfmt.JobStatement{Statement: "START JOB UPDATE only_t1 SET id = 1"})
	if err != nil {
		t.Fatal(err)
	}
	payloadKey1, err := keyspace.JobPayloadKey(ktn1, jAct1Only)
	if err != nil {
		t.Fatal(err)
	}
	cursorKey1, err := keyspace.JobRowCursorKey(ktn1, jAct1Only)
	if err != nil {
		t.Fatal(err)
	}
	stmtKey1, err := keyspace.JobStatementKey(ktn1, jAct1Only)
	if err != nil {
		t.Fatal(err)
	}
	stmtKey2, err := keyspace.JobStatementKey(ktn2, jAct2Shared)
	if err != nil {
		t.Fatal(err)
	}
	progKey := keyspace.JobProgressKey(ktn1.TypeID(), ktn1.Bucket(), jAct1Shared)
	progVal, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         jAct1Shared,
		StopSeq:       1,
		Cursor:        jobfmt.CursorAfterTenant{TenantID: "t1"},
		ProcessedRows: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, tenantProc,
		logentry.TablePut{Key: termKey1, Value: termVal},
		logentry.TablePut{Key: termKey2, Value: termVal2},
		logentry.TablePut{Key: payloadKey1, Value: bigPayload},
		logentry.TablePut{Key: cursorKey1, Value: cursorVal},
		logentry.TablePut{Key: stmtKey1, Value: stmtVal},
		logentry.TablePut{Key: stmtKey2, Value: stmtVal},
		logentry.TablePut{Key: progKey, Value: progVal},
	)

	// Failed non-FORCE PURGE TENANT (due to an uncommitted event in the same tx) must NOT invoke barrier or release leases.
	barrier.take()
	_, _, err = tenantProc.ExecuteBatch(t.Context(), Batch{
		Tenant: tn1,
		Steps:  []Step{step("EMIT INTO ev_s (type, payload) VALUES ('e', X'01')"), step("PURGE TENANT")},
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	})
	wantReason(t, "undrained PURGE TENANT", err, reasons.TenantNotDrained)
	if tenants, jobs := barrier.takeSplit(t); len(tenants) != 0 || len(jobs) != 0 {
		t.Fatalf("failed PURGE invoked barrier: (%v, %v)", tenants, jobs)
	}
	if got := readStoredLease(t, metaProc, onlyTbl, shardID); got != epOnly {
		t.Fatalf("failed PURGE released only_t1 lease: got %d, want %d", got, epOnly)
	}

	// Real PURGE TENANT FORCE emits 0 OCC reads, 0 0x27 mutations, 3 job range deletes, drains tenant, and releases 1->0 lease.
	recAdj.takeReqs()
	barrier.take()
	if _, _, err := tenantProc.ExecuteBatch(t.Context(), Batch{
		Tenant: tn1,
		Steps:  []Step{step("PURGE TENANT FORCE")},
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatalf("PURGE TENANT FORCE: %v", err)
	}
	reqs := recAdj.takeReqs()
	if len(reqs) != 1 {
		t.Fatalf("PURGE TENANT FORCE emitted %d commit requests, want 1", len(reqs))
	}
	if len(reqs[0].Reads) != 0 {
		t.Fatalf("PURGE TENANT FORCE emitted %d OCC reads, want 0: %+v", len(reqs[0].Reads), reqs[0].Reads)
	}
	wantRanges := []struct {
		name string
		fn   func(keyspace.Scope) (keyspace.Span, error)
	}{
		{"0x28 tenant_job", keyspace.TenantJobSpan},
		{"0x2a active_dml_job", keyspace.ActiveDmlJobSpan},
		{"0x2b job_data", keyspace.JobDataSpan},
	}
	for _, wr := range wantRanges {
		sp, serr := wr.fn(ktn1.Scope())
		if serr != nil {
			t.Fatal(serr)
		}
		found := false
		for _, m := range reqs[0].Mutations {
			if dr, ok := m.(logentry.TableDeleteRange); ok && bytes.Equal(dr.Lower, sp.Start) && bytes.Equal(dr.Upper, sp.End) {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("PURGE TENANT FORCE missing TableDeleteRange for %s [%x, %x)", wr.name, sp.Start, sp.End)
		}
	}
	for _, m := range reqs[0].Mutations {
		var key []byte
		switch mut := m.(type) {
		case logentry.TablePut:
			key = mut.Key
		case logentry.TableDelete:
			key = mut.Key
		case logentry.TableDeleteRange:
			key = mut.Lower
		}
		if bytes.HasPrefix(key, keys.JobProgress.Tag()) {
			t.Fatalf("PURGE TENANT FORCE mutated 0x27 job_progress key: %T %x", m, key)
		}
	}
	if tenants, jobs := barrier.takeSplit(t); len(tenants) != 1 || tenants[0] != ktn1 || len(jobs) != 0 {
		t.Fatalf("PURGE barrier = (%v, %v), want [%v]", tenants, jobs, ktn1)
	}
	if got := readStoredLease(t, metaProc, onlyTbl, shardID); got != 0 {
		t.Fatalf("only_t1 lease survived 1->0 PURGE: epoch=%d", got)
	}
	if got := readStoredLease(t, metaProc, sharedTbl, shardID); got != epShared {
		t.Fatalf("shared_t lease dropped on 2->1 PURGE: got %d, want %d", got, epShared)
	}

	v, err := tenantProc.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	for _, gone := range [][]byte{termKey1, actKey1Only, actKey1Shared, payloadKey1, cursorKey1, stmtKey1} {
		if _, found, gerr := v.Get(gone); gerr != nil || found {
			_ = v.Close()
			t.Fatalf("purged key %x still exists: found=%t err=%v", gone, found, gerr)
		}
	}
	for _, kept := range [][]byte{termKey2, actKey2Shared, stmtKey2, progKey} {
		if _, found, gerr := v.Get(kept); gerr != nil || !found {
			_ = v.Close()
			t.Fatalf("surviving key %x missing after PURGE: found=%t err=%v", kept, found, gerr)
		}
	}
	_ = v.Close()

	// Failed post-commit Meta lease sync must NOT fail a committed PURGE TENANT.
	tenantProc.leases = joblease.NewTracker(shardID, false, failingMetaClient{err: dberr.New(reasons.LeaderUnavailable, "meta down")}, openLeaseView(tenantProc), nil)
	actKey2Only := seedActiveDMLJob(t, tenantProc, tn2, testJobID(t, 0x09), onlyTbl, epOnly, jobfmt.DMLRegistrationUnbound{}, jobfmt.StatusRunning{}, 0)
	if err := tenantProc.Transaction(t.Context(), Begin{Tenant: tn2, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		_, eerr := it.Execute(step("PURGE TENANT FORCE"))
		return Commit, eerr
	}); err != nil {
		t.Fatalf("interactive PURGE TENANT FORCE with failing Meta sync: %v", err)
	}
	if tenants, _ := barrier.takeSplit(t); len(tenants) != 1 || tenants[0] != ktn2 {
		t.Fatalf("interactive PURGE barrier tenants = %v, want [%v]", tenants, ktn2)
	}
	v, err = tenantProc.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	_, found, gerr := v.Get(actKey2Only)
	_ = v.Close()
	if gerr != nil || found {
		t.Fatalf("interactive PURGE did not delete %x: found=%t err=%v", actKey2Only, found, gerr)
	}

	// Interactive PURGE TENANT FORCE releases surviving 1->0 lease when Meta is reachable.
	tenantProc.leases = joblease.NewTracker(shardID, false, metaLeaseClient{router: router}, openLeaseView(tenantProc), nil)
	if err := tenantProc.Transaction(t.Context(), Begin{Tenant: tn2, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		_, eerr := it.Execute(step("PURGE TENANT FORCE"))
		return Commit, eerr
	}); err != nil {
		t.Fatalf("interactive PURGE TENANT FORCE with healthy Meta: %v", err)
	}
	if got := readStoredLease(t, metaProc, sharedTbl, shardID); got != 0 {
		t.Fatalf("shared_t lease survived interactive 1->0 PURGE: epoch=%d", got)
	}
}

type hookAdjTenant struct {
	Adjudicator
	commitFn func(ctx context.Context, req commitrequest.Request, next func(context.Context, commitrequest.Request) (commitrequest.Answer, error)) (commitrequest.Answer, error)
}

func (a *hookAdjTenant) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if a.commitFn != nil {
		return a.commitFn(ctx, req, a.Adjudicator.Commit)
	}
	return a.Adjudicator.Commit(ctx, req)
}

type ctxCapturingMetaClient struct {
	mu          sync.Mutex
	readCalls   int
	syncs       int
	readCtxErr  error
	block       bool
	sawDeadline bool
	bound       ids.LeaseEpoch
}

func (m *ctxCapturingMetaClient) Acquire(context.Context, ids.ObjectID, ids.ShardID) (ids.LeaseEpoch, error) {
	return 1, nil
}

func (m *ctxCapturingMetaClient) Release(context.Context, ids.ObjectID, ids.ShardID, ids.LeaseEpoch) error {
	return nil
}

func (m *ctxCapturingMetaClient) ReadBound(ctx context.Context) (ids.LeaseEpoch, error) {
	_, hasDeadline := ctx.Deadline()
	m.mu.Lock()
	m.readCalls++
	m.readCtxErr = ctx.Err()
	m.sawDeadline = hasDeadline
	block := m.block
	bound := m.bound
	m.mu.Unlock()
	if block {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	if bound == 0 {
		return 1, nil
	}
	return bound, nil
}

func (m *ctxCapturingMetaClient) Sync(context.Context, ids.ShardID, ids.LeaseEpoch, map[ids.ObjectID]ids.LeaseEpoch, []ids.ObjectID, joblease.SyncMode) error {
	m.mu.Lock()
	m.syncs++
	m.mu.Unlock()
	return nil
}

type recordingCommitMetrics struct {
	noMetrics
	mu   sync.Mutex
	took []time.Duration
}

func (m *recordingCommitMetrics) TxCommitTook(d time.Duration) {
	m.mu.Lock()
	m.took = append(m.took, d)
	m.mu.Unlock()
}

type neverApplyStorage struct {
	Storage
	holdFrom logentry.LSN
	onWait   func(logentry.LSN)
}

func (s neverApplyStorage) Wait(lsn logentry.LSN) <-chan struct{} {
	if lsn >= s.holdFrom {
		if s.onWait != nil {
			s.onWait(lsn)
		}
		return make(chan struct{})
	}
	return s.Storage.Wait(lsn)
}

// A KILL QUERY that loses to Commit must not cancel post-commit drain or
// eager PURGE lease sync, and must not return context canceled to the client.
func TestKillDuringCommitDoesNotCancelTenantBarrierOrPurge(t *testing.T) {
	for _, tc := range []struct {
		name      string
		stmt      string
		token     fencetoken.Digest
		wantFence bool
		purge     bool
	}{
		{name: "FENCE TENANT", stmt: "FENCE TENANT", token: testFenceToken(t, 1), wantFence: true},
		{name: "PURGE TENANT FORCE", stmt: "PURGE TENANT FORCE", purge: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFenceTest(t)
				barrier := &recordingBarrierRouter{ShardRouter: f.l.router}
				f.l.router = barrier
				meta := &ctxCapturingMetaClient{bound: 1}
				f.l.leases = joblease.NewTracker("shard_1", false, meta, openLeaseView(f.l), nil)
				var seededKey []byte
				if tc.purge {
					seededKey = seedActiveDMLJob(t, f.l, f.tn, testJobID(t, 0x01), tableIDOf(t, f.l, "r"), 1, jobfmt.DMLRegistrationUnbound{}, jobfmt.StatusRunning{}, 1)
				}

				entered := make(chan struct{})
				release := make(chan struct{})
				var once sync.Once
				f.l.adj = &hookAdjTenant{
					Adjudicator: f.l.adj,
					commitFn: func(ctx context.Context, req commitrequest.Request, next func(context.Context, commitrequest.Request) (commitrequest.Answer, error)) (commitrequest.Answer, error) {
						once.Do(func() {
							close(entered)
							<-release
						})
						return next(ctx, req)
					},
				}

				var (
					execErr error
					killWon bool
					killErr error
				)
				execDone := make(chan struct{})
				go func() {
					defer close(execDone)
					execErr = f.run(tc.token, step(tc.stmt))
				}()
				<-entered
				snap := f.l.inFlight.List()
				if len(snap) != 1 {
					t.Fatalf("in-flight entries = %d, want 1", len(snap))
				}
				killDone := make(chan struct{})
				go func() {
					defer close(killDone)
					killWon, killErr = f.l.inFlight.Kill(t.Context(), snap[0].ID, nil)
				}()
				synctest.Wait()
				close(release)
				<-execDone
				<-killDone

				if execErr != nil {
					t.Fatalf("%s returned err = %v, want nil after losing KILL QUERY", tc.name, execErr)
				}
				if killErr != nil || killWon {
					t.Fatalf("Kill = (%t, %v), want (false, nil)", killWon, killErr)
				}
				calls := barrier.take()
				if len(calls) != 1 {
					t.Fatalf("barrier calls = %d, want 1", len(calls))
				}
				if calls[0].ctxCause != nil {
					t.Fatalf("barrier ctx canceled by %v, want nil", calls[0].ctxCause)
				}
				if tc.wantFence && len(f.fences()) != 1 {
					t.Fatalf("fences = %v, want 1 fence", f.fences())
				}
				if tc.purge {
					meta.mu.Lock()
					readCalls, readCtxErr, syncs := meta.readCalls, meta.readCtxErr, meta.syncs
					meta.mu.Unlock()
					if readCalls != 1 || readCtxErr != nil || syncs != 1 {
						t.Fatalf("purge meta sync = (readCalls=%d, readCtxErr=%v, syncs=%d), want (1, nil, 1)", readCalls, readCtxErr, syncs)
					}
					v, err := f.l.storage.View()
					if err != nil {
						t.Fatal(err)
					}
					_, found, gerr := v.Get(seededKey)
					_ = v.Close()
					if gerr != nil || found {
						t.Fatalf("purged key still exists: found=%t err=%v", found, gerr)
					}
				}
			})
		})
	}
}

// RUNNING -> PAUSED transitions made by FENCE REPLACE, FENCE FORCE, and
// UNFENCE FORCE emit job_state_changed(PAUSED) across batch, interactive, and
// unknown-then-applied paths, and emit nothing when rejected, aborted, or
// deleted in the same transaction by PURGE TENANT FORCE.
func TestTenantPauseEmitsJobStateChangedEvents(t *testing.T) {
	f := newFenceTest(t)
	var logBuf bytes.Buffer
	f.l.logger = logging.New(&logBuf, slog.LevelDebug)
	barrier := &recordingBarrierRouter{ShardRouter: f.l.router}
	f.l.router = barrier
	tblID := tableIDOf(t, f.l, "r")
	ta, tb, tc := testFenceToken(t, 1), testFenceToken(t, 2), testFenceToken(t, 3)
	var none fencetoken.Digest
	boundA := jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: ta.Sum()}
	boundB := jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: tb.Sum()}
	boundC := jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: tc.Sum()}
	failure := jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "check failed"}

	f.ok("initial FENCE", ta, step("FENCE TENANT"))
	firstID := f.fences()[0]
	jRun := testJobID(t, 0x11)
	jPaused := testJobID(t, 0x12)
	jFailed := testJobID(t, 0x13)
	jUnbound := testJobID(t, 0x14)
	seedActiveDMLJob(t, f.l, f.tn, jRun, tblID, 1, boundA, jobfmt.StatusRunning{}, 1)
	seedActiveDMLJob(t, f.l, f.tn, jPaused, tblID, 1, boundA, jobfmt.StatusPaused{}, 2)
	seedActiveDMLJob(t, f.l, f.tn, jFailed, tblID, 1, boundA, jobfmt.StatusFailed{FinishedAt: opt.None[ids.EpochMicros](), Failure: failure, FailedTenant: opt.None[jobfmt.JobTenantRef]()}, 3)
	seedActiveDMLJob(t, f.l, f.tn, jUnbound, tblID, 1, jobfmt.DMLRegistrationUnbound{}, jobfmt.StatusRunning{}, 4)

	// Rejected FENCE REPLACE emits 0 job_state_changed events.
	logBuf.Reset()
	f.wantFenced("rejected REPLACE", f.run(tb, step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.Max()))), firstID)
	if got := countEventLines(logBuf.String(), "job_state_changed"); got != 0 {
		t.Fatalf("rejected REPLACE emitted %d job_state_changed events: %s", got, logBuf.String())
	}

	// Aborted commit (interactive transaction does not retry) emits 0 job_state_changed events.
	realAdj := f.l.adj
	f.l.adj = &hookAdjTenant{
		Adjudicator: realAdj,
		commitFn: func(_ context.Context, _ commitrequest.Request, _ func(context.Context, commitrequest.Request) (commitrequest.Answer, error)) (commitrequest.Answer, error) {
			return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.HistoryLimit}, nil
		},
	}
	logBuf.Reset()
	if err := f.execInteractive(internalcap.MintLoopbackDataTx(), tb, step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.MustParse(firstID)))); !errors.Is(err, errConflict) {
		wantReason(t, "aborted interactive REPLACE", err, reasons.TxConflict)
	}
	if got := countEventLines(logBuf.String(), "job_state_changed"); got != 0 {
		t.Fatalf("aborted REPLACE emitted %d job_state_changed events: %s", got, logBuf.String())
	}
	f.l.adj = realAdj

	// FENCE REPLACE emits exactly 1 job_state_changed for jRun only (not already-PAUSED, FAILED, or unbound).
	logBuf.Reset()
	f.ok("FENCE REPLACE ta->tb", tb, step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.MustParse(firstID))))
	if got := countEventLines(logBuf.String(), "job_state_changed"); got != 1 ||
		!strings.Contains(logBuf.String(), `"job_id":"`+jRun.String()+`"`) ||
		!strings.Contains(logBuf.String(), `"kind":"DML"`) ||
		!strings.Contains(logBuf.String(), `"state":"PAUSED"`) {
		t.Fatalf("FENCE REPLACE logs = %s, want 1 job_state_changed(DML, PAUSED) for %s", logBuf.String(), jRun)
	}

	// FENCE FORCE emits 1 job_state_changed for the bound RUNNING job.
	jForce := testJobID(t, 0x21)
	seedActiveDMLJob(t, f.l, f.tn, jForce, tblID, 1, boundB, jobfmt.StatusRunning{}, 1)
	logBuf.Reset()
	f.ok("FENCE FORCE tb->tc", tc, step("FENCE TENANT FORCE"))
	if got := countEventLines(logBuf.String(), "job_state_changed"); got != 1 || !strings.Contains(logBuf.String(), `"job_id":"`+jForce.String()+`"`) {
		t.Fatalf("FENCE FORCE logs = %s, want 1 job_state_changed for %s", logBuf.String(), jForce)
	}

	// UNFENCE FORCE emits 1 job_state_changed for the bound RUNNING job only (not already-PAUSED).
	jUFRun := testJobID(t, 0x31)
	jUFPaused := testJobID(t, 0x32)
	seedActiveDMLJob(t, f.l, f.tn, jUFRun, tblID, 1, boundC, jobfmt.StatusRunning{}, 1)
	seedActiveDMLJob(t, f.l, f.tn, jUFPaused, tblID, 1, boundC, jobfmt.StatusPaused{}, 2)
	logBuf.Reset()
	f.ok("UNFENCE FORCE", none, step("UNFENCE TENANT FORCE"))
	if got := countEventLines(logBuf.String(), "job_state_changed"); got != 1 || !strings.Contains(logBuf.String(), `"job_id":"`+jUFRun.String()+`"`) {
		t.Fatalf("UNFENCE FORCE logs = %s, want 1 job_state_changed for %s", logBuf.String(), jUFRun)
	}

	// Interactive UNFENCE FORCE emits 1 job_state_changed for the bound RUNNING job.
	f.ok("re-fence with ta", ta, step("FENCE TENANT"))
	jInt := testJobID(t, 0x41)
	seedActiveDMLJob(t, f.l, f.tn, jInt, tblID, 1, boundA, jobfmt.StatusRunning{}, 1)
	logBuf.Reset()
	if err := f.execInteractive(internalcap.MintLoopbackDataTx(), none, step("UNFENCE TENANT FORCE")); err != nil {
		t.Fatalf("interactive UNFENCE FORCE: %v", err)
	}
	if got := countEventLines(logBuf.String(), "job_state_changed"); got != 1 || !strings.Contains(logBuf.String(), `"job_id":"`+jInt.String()+`"`) {
		t.Fatalf("interactive UNFENCE FORCE logs = %s, want 1 job_state_changed for %s", logBuf.String(), jInt)
	}

	// FENCE REPLACE + PURGE TENANT FORCE in one tx deletes 0x2a and emits 0 job_state_changed events.
	f.ok("re-fence for combo purge", ta, step("FENCE TENANT"))
	comboID := f.fences()[0]
	jCombo := testJobID(t, 0x51)
	seedActiveDMLJob(t, f.l, f.tn, jCombo, tblID, 1, boundA, jobfmt.StatusRunning{}, 1)
	logBuf.Reset()
	f.ok("FENCE REPLACE + PURGE FORCE", tb,
		step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.MustParse(comboID))),
		step("PURGE TENANT FORCE"),
	)
	if got := countEventLines(logBuf.String(), "job_state_changed"); got != 0 {
		t.Fatalf("FENCE REPLACE + PURGE emitted %d job_state_changed events: %s", got, logBuf.String())
	}

	// Unknown commit buffers job_state_changed in pendingAudits and emits only on apply (not on drop).
	f.ok("re-fence for unknown", tb, step("FENCE TENANT"))
	jUnk := testJobID(t, 0x61)
	seedActiveDMLJob(t, f.l, f.tn, jUnk, tblID, 1, boundB, jobfmt.StatusRunning{}, 1)
	ticketApply := logentry.NewTicket(1, 901)
	f.l.adj = &hookAdjTenant{
		Adjudicator: realAdj,
		commitFn: func(_ context.Context, _ commitrequest.Request, _ func(context.Context, commitrequest.Request) (commitrequest.Answer, error)) (commitrequest.Answer, error) {
			return commitrequest.Answer{Kind: commitrequest.Unknown, Ticket: ticketApply, Err: context.Canceled}, nil
		},
	}
	logBuf.Reset()
	if err := f.run(tc, step("FENCE TENANT FORCE")); !errors.Is(err, context.Canceled) {
		t.Fatalf("unknown FENCE FORCE err = %v, want context.Canceled", err)
	}
	if got := countEventLines(logBuf.String(), "job_state_changed"); got != 0 {
		t.Fatalf("unknown FENCE FORCE emitted %d events before Flush: %s", got, logBuf.String())
	}
	f.l.pendingAudits.Flush(ticketApply.LSN())
	f.l.pendingAudits.Flush(ticketApply.LSN())
	if got := countEventLines(logBuf.String(), "job_state_changed"); got != 1 || !strings.Contains(logBuf.String(), `"job_id":"`+jUnk.String()+`"`) || !strings.Contains(logBuf.String(), `"state":"PAUSED"`) {
		t.Fatalf("unknown FENCE FORCE after Flush logs = %s, want 1 job_state_changed(PAUSED) for %s", logBuf.String(), jUnk)
	}

	// Unknown commit discarded before apply emits 0 job_state_changed events.
	ticketDrop := logentry.NewTicket(1, 902)
	f.l.adj = &hookAdjTenant{
		Adjudicator: realAdj,
		commitFn: func(_ context.Context, _ commitrequest.Request, _ func(context.Context, commitrequest.Request) (commitrequest.Answer, error)) (commitrequest.Answer, error) {
			return commitrequest.Answer{Kind: commitrequest.Unknown, Ticket: ticketDrop, Err: context.Canceled}, nil
		},
	}
	logBuf.Reset()
	if err := f.run(tc, step("FENCE TENANT FORCE")); !errors.Is(err, context.Canceled) {
		t.Fatalf("unknown dropped FENCE FORCE err = %v, want context.Canceled", err)
	}
	f.l.pendingAudits.Discard()
	f.l.pendingAudits.Flush(ticketDrop.LSN())
	f.l.adj = realAdj
	if got := countEventLines(logBuf.String(), "job_state_changed"); got != 0 {
		t.Fatalf("discarded unknown FENCE FORCE emitted %d job_state_changed events: %s", got, logBuf.String())
	}
}

// PURGE TENANT bounds eager Meta lease sync to purgeLeaseSyncTimeout and
// observes TxCommitTook before the eager sync starts.
func TestPurgeTenantBoundsMetaLeaseSyncAndExcludesItFromCommitMetric(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFenceTest(t)
		f.l.wall = clock.Real{}
		var logBuf bytes.Buffer
		f.l.logger = logging.New(&logBuf, slog.LevelDebug)
		recMetrics := &recordingCommitMetrics{}
		f.l.metrics = recMetrics
		meta := &ctxCapturingMetaClient{block: true}
		f.l.leases = joblease.NewTracker("shard_1", false, meta, openLeaseView(f.l), nil)

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		start := f.l.wall.MonoNow()
		_, _, err := f.l.ExecuteBatch(ctx, Batch{
			Tenant: f.tn,
			Steps:  []Step{step("PURGE TENANT FORCE")},
			Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
		})
		elapsed := f.l.wall.MonoNow().Sub(start)
		if err != nil {
			t.Fatalf("PURGE TENANT FORCE with stalled Meta returned %v, want nil", err)
		}
		if elapsed != purgeLeaseSyncTimeout {
			t.Fatalf("PURGE TENANT FORCE elapsed = %v, want bounded %v", elapsed, purgeLeaseSyncTimeout)
		}
		meta.mu.Lock()
		sawDeadline, readCalls := meta.sawDeadline, meta.readCalls
		meta.mu.Unlock()
		if readCalls != 1 || !sawDeadline {
			t.Fatalf("meta ReadBound = (calls=%d, sawDeadline=%t), want (1, true)", readCalls, sawDeadline)
		}
		recMetrics.mu.Lock()
		took := recMetrics.took
		recMetrics.mu.Unlock()
		if len(took) != 1 || took[0] >= purgeLeaseSyncTimeout {
			t.Fatalf("TxCommitTook = %v, want 1 observation < %v", took, purgeLeaseSyncTimeout)
		}
		if !strings.Contains(logBuf.String(), "table job lease sync failed after purge") || !strings.Contains(logBuf.String(), "context deadline exceeded") {
			t.Fatalf("missing lease sync timeout log: %s", logBuf.String())
		}
	})
}

// On PURGE TENANT, lease sync still runs when the local chunk barrier
// fails (and the barrier error is returned), and a failed lease sync emits a
// structured debug log while PURGE succeeds.
func TestPurgeTenantBarrierErrorStillSyncsLeasesAndLogsSyncError(t *testing.T) {
	t.Run("barrier error still syncs leases", func(t *testing.T) {
		f := newFenceTest(t)
		wantErr := errors.New("tenant drain failed")
		f.l.router = &recordingBarrierRouter{ShardRouter: f.l.router, err: wantErr}
		meta := &ctxCapturingMetaClient{bound: 1}
		f.l.leases = joblease.NewTracker("shard_1", false, meta, openLeaseView(f.l), nil)
		key := seedActiveDMLJob(t, f.l, f.tn, testJobID(t, 0x01), tableIDOf(t, f.l, "r"), 1, jobfmt.DMLRegistrationUnbound{}, jobfmt.StatusRunning{}, 1)

		err := f.run(fencetoken.Digest{}, step("PURGE TENANT FORCE"))
		if !errors.Is(err, wantErr) {
			t.Fatalf("PURGE TENANT FORCE err = %v, want %v", err, wantErr)
		}
		meta.mu.Lock()
		syncs := meta.syncs
		meta.mu.Unlock()
		if syncs != 1 {
			t.Fatalf("meta Sync calls after barrier error = %d, want 1", syncs)
		}
		v, verr := f.l.storage.View()
		if verr != nil {
			t.Fatal(verr)
		}
		_, found, gerr := v.Get(key)
		_ = v.Close()
		if gerr != nil || found {
			t.Fatalf("purged key still exists: found=%t err=%v", found, gerr)
		}
	})

	t.Run("failed lease sync logs error while purge succeeds", func(t *testing.T) {
		f := newFenceTest(t)
		var logBuf bytes.Buffer
		f.l.logger = logging.New(&logBuf, slog.LevelDebug)
		f.l.router = &recordingBarrierRouter{ShardRouter: f.l.router}
		f.l.leases = joblease.NewTracker("shard_1", false, failingMetaClient{err: dberr.New(reasons.LeaderUnavailable, "meta down")}, openLeaseView(f.l), nil)
		key := seedActiveDMLJob(t, f.l, f.tn, testJobID(t, 0x02), tableIDOf(t, f.l, "r"), 1, jobfmt.DMLRegistrationUnbound{}, jobfmt.StatusRunning{}, 1)

		if err := f.run(fencetoken.Digest{}, step("PURGE TENANT FORCE")); err != nil {
			t.Fatalf("PURGE TENANT FORCE with failing lease sync = %v, want nil", err)
		}
		logs := logBuf.String()
		if !strings.Contains(logs, "table job lease sync failed after purge") ||
			!strings.Contains(logs, `"shard_id":"\"shard_1\""`) ||
			!strings.Contains(logs, `"error":"meta down"`) {
			t.Fatalf("logs = %s, want lease sync failure with shard_id and meta down", logs)
		}
		v, verr := f.l.storage.View()
		if verr != nil {
			t.Fatal(verr)
		}
		_, found, gerr := v.Get(key)
		_ = v.Close()
		if gerr != nil || found {
			t.Fatalf("purged key still exists: found=%t err=%v", found, gerr)
		}
	})
}

// Guard rejections for mismatched record ID, mismatched scope tenant
// (type ID and tenant ID), and terminal status in 0x2a.
func TestTenantActiveDMLJobGuardRejections(t *testing.T) {
	cases := []struct {
		name  string
		build func(t *testing.T, f *fenceTest, ktn keyspace.Tenant, tblID ids.ObjectID, ta fencetoken.Digest) ([]byte, []byte)
	}{
		{
			name: "record ID mismatches key job ID",
			build: func(t *testing.T, f *fenceTest, ktn keyspace.Tenant, tblID ids.ObjectID, ta fencetoken.Digest) ([]byte, []byte) {
				key, err := keyspace.ActiveDmlJobKey(ktn, testJobID(t, 0x01))
				if err != nil {
					t.Fatal(err)
				}
				val, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
					ID:            testJobID(t, 0x02),
					Statement:     "",
					Status:        jobfmt.StatusRunning{},
					ProcessedRows: 0,
					StartedAt:     10,
					StopSeq:       0,
					Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
					Spec: jobfmt.DMLJobSpec{
						Scope:             jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: f.tn.TypeID(), ID: "a", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: ta.Sum()}, LeaseEpoch: 1, CredentialTenantBound: false},
						Statement:         jobfmt.DMLUpdate{},
						TargetNamespaceID: opt.None[ids.ObjectID](),
						TargetTableID:     tblID,
						FrozenNow:         10,
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				return key, val
			},
		},
		{
			name: "scope tenant type mismatches key tenant type",
			build: func(t *testing.T, f *fenceTest, ktn keyspace.Tenant, tblID ids.ObjectID, ta fencetoken.Digest) ([]byte, []byte) {
				jid := testJobID(t, 0x03)
				key, err := keyspace.ActiveDmlJobKey(ktn, jid)
				if err != nil {
					t.Fatal(err)
				}
				val, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
					ID:            jid,
					Statement:     "",
					Status:        jobfmt.StatusRunning{},
					ProcessedRows: 0,
					StartedAt:     10,
					StopSeq:       0,
					Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
					Spec: jobfmt.DMLJobSpec{
						Scope:             jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: f.tn.TypeID() + 1, ID: "a", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: ta.Sum()}, LeaseEpoch: 1, CredentialTenantBound: false},
						Statement:         jobfmt.DMLUpdate{},
						TargetNamespaceID: opt.None[ids.ObjectID](),
						TargetTableID:     tblID,
						FrozenNow:         10,
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				return key, val
			},
		},
		{
			name: "scope tenant ID mismatches key tenant ID",
			build: func(t *testing.T, f *fenceTest, ktn keyspace.Tenant, tblID ids.ObjectID, ta fencetoken.Digest) ([]byte, []byte) {
				jid := testJobID(t, 0x04)
				key, err := keyspace.ActiveDmlJobKey(ktn, jid)
				if err != nil {
					t.Fatal(err)
				}
				val, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
					ID:            jid,
					Statement:     "",
					Status:        jobfmt.StatusRunning{},
					ProcessedRows: 0,
					StartedAt:     10,
					StopSeq:       0,
					Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
					Spec: jobfmt.DMLJobSpec{
						Scope:             jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: f.tn.TypeID(), ID: "b", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: ta.Sum()}, LeaseEpoch: 1, CredentialTenantBound: false},
						Statement:         jobfmt.DMLUpdate{},
						TargetNamespaceID: opt.None[ids.ObjectID](),
						TargetTableID:     tblID,
						FrozenNow:         10,
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				return key, val
			},
		},
		{
			name: "terminal status in 0x2a",
			build: func(t *testing.T, f *fenceTest, ktn keyspace.Tenant, tblID ids.ObjectID, ta fencetoken.Digest) ([]byte, []byte) {
				jid := testJobID(t, 0x05)
				key, err := keyspace.ActiveDmlJobKey(ktn, jid)
				if err != nil {
					t.Fatal(err)
				}
				val, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
					ID:            jid,
					Statement:     "",
					Status:        jobfmt.StatusSucceeded{FinishedAt: 1},
					ProcessedRows: 0,
					StartedAt:     10,
					StopSeq:       0,
					Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
					Spec: jobfmt.DMLJobSpec{
						Scope:             jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: f.tn.TypeID(), ID: "a", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: ta.Sum()}, LeaseEpoch: 1, CredentialTenantBound: false},
						Statement:         jobfmt.DMLUpdate{},
						TargetNamespaceID: opt.None[ids.ObjectID](),
						TargetTableID:     tblID,
						FrozenNow:         10,
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				return key, val
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFenceTest(t)
			ta := testFenceToken(t, 1)
			var none fencetoken.Digest
			f.ok("FENCE TENANT", ta, step("FENCE TENANT"))
			ktn := keyspace.ForTenant(f.tn.TypeID(), "a")
			key, val := tc.build(t, f, ktn, tableIDOf(t, f.l, "r"), ta)
			commitDirectKV(t, f.l, logentry.TablePut{Key: key, Value: val})
			wantReason(t, "FENCE", f.run(ta, step("FENCE TENANT")), reasons.Internal)
			wantReason(t, "UNFENCE", f.run(ta, step("UNFENCE TENANT")), reasons.Internal)
			wantReason(t, "UNFENCE FORCE", f.run(none, step("UNFENCE TENANT FORCE")), reasons.Internal)
		})
	}
}

// StopSeq == math.MaxUint64 saturates instead of wrapping to 0.
func TestTenantStopSeqAtMaxUint64DoesNotWrap(t *testing.T) {
	f := newFenceTest(t)
	ta, tb := testFenceToken(t, 1), testFenceToken(t, 2)
	tblID := tableIDOf(t, f.l, "r")
	f.ok("FENCE", ta, step("FENCE TENANT"))
	k1 := seedActiveDMLJob(t, f.l, f.tn, testJobID(t, 0x11), tblID, 1, jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: ta.Sum()}, jobfmt.StatusRunning{}, math.MaxUint64)
	f.ok("FENCE FORCE", tb, step("FENCE TENANT FORCE"))
	rec, _ := readActiveDMLJob(t, f.l, k1)
	if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != math.MaxUint64 {
		t.Fatalf("after FENCE FORCE = (%s, %d), want (PAUSED, MaxUint64)", rec.State(), rec.StopSeq)
	}
	k2 := seedActiveDMLJob(t, f.l, f.tn, testJobID(t, 0x12), tblID, 1, jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: tb.Sum()}, jobfmt.StatusRunning{}, math.MaxUint64)
	f.ok("UNFENCE FORCE", fencetoken.Digest{}, step("UNFENCE TENANT FORCE"))
	rec, _ = readActiveDMLJob(t, f.l, k2)
	if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != math.MaxUint64 {
		t.Fatalf("after UNFENCE FORCE = (%s, %d), want (PAUSED, MaxUint64)", rec.State(), rec.StopSeq)
	}
}

// Errors from both tenant and per-job stop barriers propagate.
func TestTenantBarrierErrorsPropagate(t *testing.T) {
	wantErr := errors.New("barrier failed")
	t.Run("FENCE tenant barrier error", func(t *testing.T) {
		f := newFenceTest(t)
		f.l.router = &recordingBarrierRouter{ShardRouter: f.l.router, err: wantErr}
		if err := f.run(testFenceToken(t, 1), step("FENCE TENANT")); !errors.Is(err, wantErr) {
			t.Fatalf("FENCE TENANT err = %v, want %v", err, wantErr)
		}
	})
	t.Run("UNFENCE FORCE job barrier error", func(t *testing.T) {
		f := newFenceTest(t)
		ta := testFenceToken(t, 1)
		f.ok("FENCE", ta, step("FENCE TENANT"))
		seedActiveDMLJob(t, f.l, f.tn, testJobID(t, 0x15), tableIDOf(t, f.l, "r"), 1, jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: ta.Sum()}, jobfmt.StatusRunning{}, 1)
		f.l.router = &recordingBarrierRouter{ShardRouter: f.l.router, err: wantErr}
		if err := f.run(fencetoken.Digest{}, step("UNFENCE TENANT FORCE")); !errors.Is(err, wantErr) {
			t.Fatalf("UNFENCE TENANT FORCE err = %v, want %v", err, wantErr)
		}
	})
}

// Post-commit barrier and lease sync must not run when waiting for apply fails.
func TestTenantBarrierNotCalledWhenApplyFails(t *testing.T) {
	for _, tc := range []struct {
		stmt  string
		token fencetoken.Digest
	}{
		{stmt: "FENCE TENANT", token: testFenceToken(t, 1)},
		{stmt: "PURGE TENANT FORCE"},
	} {
		t.Run(tc.stmt, func(t *testing.T) {
			f := newFenceTest(t)
			barrier := &recordingBarrierRouter{ShardRouter: f.l.router}
			f.l.router = barrier
			meta := &ctxCapturingMetaClient{bound: 1}
			f.l.leases = joblease.NewTracker("shard_1", false, meta, openLeaseView(f.l), nil)
			applied, err := f.l.storage.Applied()
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			origStorage := f.l.storage
			f.l.storage = neverApplyStorage{
				Storage:  origStorage,
				holdFrom: applied + 1,
				onWait:   func(logentry.LSN) { cancel() },
			}
			_, _, err = f.l.ExecuteBatch(ctx, Batch{
				Tenant: f.tn,
				Steps:  []Step{step(tc.stmt)},
				Fence:  tc.token,
				Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
			})
			f.l.storage = origStorage
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("%s err = %v, want context.Canceled", tc.stmt, err)
			}
			if calls := barrier.take(); len(calls) != 0 {
				t.Fatalf("%s called barrier %d times when apply failed", tc.stmt, len(calls))
			}
			meta.mu.Lock()
			readCalls := meta.readCalls
			meta.mu.Unlock()
			if readCalls != 0 {
				t.Fatalf("%s called lease Reconcile %d times when apply failed", tc.stmt, readCalls)
			}
		})
	}
}

// waitBarrierRouter behaves like jobrunner.awaitChunks with a chunk that does
// not finish before ctx ends: it waits for cancellation and returns ctx.Err().
type waitBarrierRouter struct {
	ShardRouter
}

func (r *waitBarrierRouter) AwaitJobStopBarrier(ctx context.Context, _ StopBarrierTarget, _ logentry.LSN) error {
	<-ctx.Done()
	return ctx.Err()
}

// When the local tenant stop barrier hits the request deadline, eager PURGE
// lease sync still receives its own bounded timeout context and succeeds while
// the barrier deadline error is returned to the caller.
func TestPurgeTenantBarrierDeadlineStillSyncsLeases(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFenceTest(t)
		f.l.router = &waitBarrierRouter{ShardRouter: f.l.router}
		meta := &ctxCapturingMetaClient{bound: 1}
		f.l.leases = joblease.NewTracker("shard_1", false, meta, openLeaseView(f.l), nil)
		var logBuf bytes.Buffer
		f.l.logger = logging.New(&logBuf, slog.LevelDebug)
		seedActiveDMLJob(t, f.l, f.tn, testJobID(t, 0x01), tableIDOf(t, f.l, "r"), 1, jobfmt.DMLRegistrationUnbound{}, jobfmt.StatusRunning{}, 1)

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, _, err := f.l.ExecuteBatch(ctx, Batch{
			Tenant: f.tn,
			Steps:  []Step{step("PURGE TENANT FORCE")},
			Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("PURGE TENANT FORCE err = %v, want context.DeadlineExceeded", err)
		}
		meta.mu.Lock()
		readCalls, readCtxErr, sawDeadline, syncs := meta.readCalls, meta.readCtxErr, meta.sawDeadline, meta.syncs
		meta.mu.Unlock()
		if readCalls != 1 || readCtxErr != nil || !sawDeadline || syncs != 1 {
			t.Fatalf("meta sync = (readCalls=%d, readCtxErr=%v, sawDeadline=%t, syncs=%d), want (1, nil, true, 1)", readCalls, readCtxErr, sawDeadline, syncs)
		}
		if strings.Contains(logBuf.String(), "table job lease sync failed after purge") {
			t.Fatalf("unexpected lease sync failure log: %s", logBuf.String())
		}
	})
}

// A corrupt 0x2a record of another tenant causes PURGE lease sync to log the
// corrupt-record message rather than the generic reconcile failure message.
func TestPurgeTenantCorruptOtherTenantLogsCorruptRecord(t *testing.T) {
	f := newFenceTest(t)
	meta := &ctxCapturingMetaClient{bound: 1}
	f.l.leases = joblease.NewTracker("shard_1", false, meta, openLeaseView(f.l), nil)
	key, err := keyspace.ActiveDmlJobKey(keyspace.ForTenant(f.tn.TypeID(), "zz"), testJobID(t, 7))
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, f.l, logentry.TablePut{Key: key, Value: []byte{0xff, 0xff}})

	var logBuf bytes.Buffer
	f.l.logger = logging.New(&logBuf, slog.LevelDebug)
	if err := f.run(fencetoken.Digest{}, step("PURGE TENANT FORCE")); err != nil {
		t.Fatalf("PURGE TENANT FORCE err = %v, want nil", err)
	}
	logs := logBuf.String()
	if !strings.Contains(logs, "table job lease sync failed after purge") ||
		!strings.Contains(logs, `"error":"corrupt active DML job record"`) ||
		strings.Contains(logs, `"reconcile failed"`) {
		t.Fatalf("logs = %s, want corrupt active DML job record error", logs)
	}
	meta.mu.Lock()
	syncs := meta.syncs
	meta.mu.Unlock()
	if syncs != 0 {
		t.Fatalf("meta Sync calls = %d, want 0", syncs)
	}
}

type perCallErrBarrierRouter struct {
	ShardRouter
	errs  map[ids.JobID]error
	calls []tenantBarrierCall
}

func (r *perCallErrBarrierRouter) AwaitJobStopBarrier(ctx context.Context, target StopBarrierTarget, commitLSN logentry.LSN) error {
	r.calls = append(r.calls, tenantBarrierCall{
		target:    target,
		commitLSN: commitLSN,
		ctxCause:  context.Cause(ctx),
	})
	if j, ok := target.(StopOneJob); ok {
		return r.errs[j.JobID]
	}
	return nil
}

// UNFENCE TENANT FORCE signals every paused job even when an earlier job
// barrier fails, and returns all barrier errors joined together.
func TestUnfenceForceSignalsAllJobsAndJoinsBarrierErrors(t *testing.T) {
	f := newFenceTest(t)
	ta := testFenceToken(t, 1)
	f.ok("FENCE", ta, step("FENCE TENANT"))
	tbl := tableIDOf(t, f.l, "r")
	boundA := jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: ta.Sum()}
	j1, j2 := testJobID(t, 0x01), testJobID(t, 0x02)
	seedActiveDMLJob(t, f.l, f.tn, j1, tbl, 1, boundA, jobfmt.StatusRunning{}, 1)
	seedActiveDMLJob(t, f.l, f.tn, j2, tbl, 1, boundA, jobfmt.StatusRunning{}, 1)

	err1, err2 := errors.New("job 1 drain failed"), errors.New("job 2 drain failed")
	barrier := &perCallErrBarrierRouter{
		ShardRouter: f.l.router,
		errs:        map[ids.JobID]error{j1: err1, j2: err2},
	}
	f.l.router = barrier

	err := f.run(fencetoken.Digest{}, step("UNFENCE TENANT FORCE"))
	if !errors.Is(err, err1) || !errors.Is(err, err2) {
		t.Fatalf("UNFENCE TENANT FORCE err = %v, want both %v and %v", err, err1, err2)
	}
	want := []StopOneJob{{JobID: j1, StopSeq: 2}, {JobID: j2, StopSeq: 2}}
	if len(barrier.calls) != len(want) {
		t.Fatalf("barrier calls = %d (%+v), want %d (%+v)", len(barrier.calls), barrier.calls, len(want), want)
	}
	for i, c := range barrier.calls {
		if c.commitLSN != 0 || c.ctxCause != nil {
			t.Fatalf("barrier call[%d] = %+v, want commitLSN=0 and nil ctxCause", i, c)
		}
		if got, ok := c.target.(StopOneJob); !ok || got != want[i] {
			t.Fatalf("barrier call[%d].target = %+v, want %+v", i, c.target, want[i])
		}
	}
}

func TestLeaseSyncErrMsg(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "dberr",
			err:  dberr.New(reasons.LeaderUnavailable, "meta down"),
			want: "meta down",
		},
		{
			name: "deadline_exceeded",
			err:  fmt.Errorf("sync: %w", context.DeadlineExceeded),
			want: "context deadline exceeded",
		},
		{
			name: "canceled",
			err:  fmt.Errorf("sync: %w", context.Canceled),
			want: "context canceled",
		},
		{
			name: "tracker_reset",
			err:  fmt.Errorf("sync: %w", joblease.ErrTrackerReset),
			want: "table job lease tracker reset",
		},
		{
			name: "corrupt_record",
			err:  fmt.Errorf("sync: %w", joblease.ErrCorruptRecord),
			want: "corrupt active DML job record",
		},
		{
			name: "default",
			err:  errors.New("unexpected"),
			want: "reconcile failed",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := leaseSyncErrMsg(tc.err).String(); got != tc.want {
				t.Fatalf("leaseSyncErrMsg(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}

func TestTenantPausedJobEvents(t *testing.T) {
	tn := keyspace.ForTenant(ids.TenantTypeID(70000), "a")
	jid := testJobID(t, 0x31)
	jobKey, err := keyspace.ActiveDmlJobKey(tn, jid)
	if err != nil {
		t.Fatal(err)
	}
	encode := func(st jobfmt.JobStatus) []byte {
		t.Helper()
		raw, eerr := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
			ID:            jid,
			Statement:     "",
			Status:        st,
			ProcessedRows: 0,
			StartedAt:     10,
			StopSeq:       1,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec: jobfmt.DMLJobSpec{
				Scope:             jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: 70000, ID: "a", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false},
				Statement:         jobfmt.DMLUpdate{},
				TargetNamespaceID: opt.None[ids.ObjectID](),
				TargetTableID:     10,
				FrozenNow:         10,
			},
		})
		if eerr != nil {
			t.Fatal(eerr)
		}
		return raw
	}
	rawRunning := encode(jobfmt.StatusRunning{})
	rawPaused := encode(jobfmt.StatusPaused{})
	rawFailed := encode(jobfmt.StatusFailed{FinishedAt: opt.None[ids.EpochMicros](), Failure: jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "check failed"}, FailedTenant: opt.None[jobfmt.JobTenantRef]()})
	fenceReplace := commitrequest.FenceTransition{Fence: commitrequest.FenceReplace}

	t.Run("non_matching_transition", func(t *testing.T) {
		req := commitrequest.Request{
			FenceTransition: commitrequest.FenceTransition{Fence: commitrequest.FencePlain},
			Mutations:       []logentry.Mutation{logentry.TablePut{Key: jobKey, Value: rawPaused}},
		}
		evs, eerr := tenantPausedJobEvents(req, func([]byte) ([]byte, bool, error) { return rawRunning, true, nil })
		if eerr != nil || len(evs) != 0 {
			t.Fatalf("got (%+v, %v), want (empty, nil)", evs, eerr)
		}
	})

	t.Run("skips_non_active_dml_put_and_delete", func(t *testing.T) {
		req := commitrequest.Request{
			FenceTransition: fenceReplace,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: []byte{0x01, 0x02}, Value: rawPaused},
				logentry.TableDelete{Key: jobKey},
			},
		}
		evs, eerr := tenantPausedJobEvents(req, func([]byte) ([]byte, bool, error) { return rawRunning, true, nil })
		if eerr != nil || len(evs) != 0 {
			t.Fatalf("got (%+v, %v), want (empty, nil)", evs, eerr)
		}
	})

	t.Run("skips_non_paused_new_state", func(t *testing.T) {
		req := commitrequest.Request{
			FenceTransition: fenceReplace,
			Mutations:       []logentry.Mutation{logentry.TablePut{Key: jobKey, Value: rawRunning}},
		}
		evs, eerr := tenantPausedJobEvents(req, func([]byte) ([]byte, bool, error) { return rawRunning, true, nil })
		if eerr != nil || len(evs) != 0 {
			t.Fatalf("got (%+v, %v), want (empty, nil)", evs, eerr)
		}
	})

	t.Run("skips_non_running_old_state", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			oldRaw []byte
			newRaw []byte
		}{
			{name: "paused_to_paused", oldRaw: rawPaused, newRaw: rawPaused},
			{name: "failed_to_failed", oldRaw: rawFailed, newRaw: rawFailed},
		} {
			t.Run(tc.name, func(t *testing.T) {
				req := commitrequest.Request{
					FenceTransition: fenceReplace,
					Mutations:       []logentry.Mutation{logentry.TablePut{Key: jobKey, Value: tc.newRaw}},
				}
				evs, eerr := tenantPausedJobEvents(req, func([]byte) ([]byte, bool, error) { return tc.oldRaw, true, nil })
				if eerr != nil || len(evs) != 0 {
					t.Fatalf("got (%+v, %v), want (empty, nil)", evs, eerr)
				}
			})
		}
	})

	t.Run("missing_old_record_returns_internal", func(t *testing.T) {
		req := commitrequest.Request{
			FenceTransition: fenceReplace,
			Mutations:       []logentry.Mutation{logentry.TablePut{Key: jobKey, Value: rawPaused}},
		}
		_, eerr := tenantPausedJobEvents(req, func([]byte) ([]byte, bool, error) { return nil, false, nil })
		wantReason(t, "missing old 0x2a record", eerr, reasons.Internal)
	})

	t.Run("running_to_paused_emits_event", func(t *testing.T) {
		req := commitrequest.Request{
			FenceTransition: fenceReplace,
			Mutations:       []logentry.Mutation{logentry.TablePut{Key: jobKey, Value: rawPaused}},
		}
		evs, eerr := tenantPausedJobEvents(req, func([]byte) ([]byte, bool, error) { return rawRunning, true, nil })
		want := jobStateChangedEvent{id: jid, kind: jobfmt.JobKindDML, state: jobfmt.JobStatePaused}
		if eerr != nil || len(evs) != 1 || evs[0] != want {
			t.Fatalf("got (%+v, %v), want ([%+v], nil)", evs, eerr, want)
		}
	})
}
