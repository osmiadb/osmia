package adjudicator

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestDiskFullGatePoliciesStrictModeAndDefects(t *testing.T) {
	j := newJournal(0)
	full := true
	a := Start(Config{
		Journal:       j,
		Clock:         fixedClock{},
		IsDiskFull:    func() bool { return full },
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) },
	})

	// RejectClient fails with DISK_FULL and records the scene.
	rejReq := write(0, "a")
	rejReq.DiskFullPolicy = commitrequest.DiskFullRejectClient
	beforeScene := testport.SceneCount(testport.DiskFullRejected)
	_, err := a.Commit(t.Context(), rejReq)
	wantReason(t, "reject client on full disk", err, reasons.DiskFull)
	if testport.Enabled && testport.SceneCount(testport.DiskFullRejected)-beforeScene != 1 {
		t.Fatalf("disk_full_rejected delta = %d, want 1", testport.SceneCount(testport.DiskFullRejected)-beforeScene)
	}

	// AdmitClient and AllowInternal pass on full disk.
	admitReq := write(j.last, "b")
	admitReq.DiskFullPolicy = commitrequest.DiskFullAdmitClient
	if ans := commit(t, a, admitReq); ans.Kind != Committed {
		t.Fatalf("admit client on full disk = %+v, want Committed", ans)
	}
	intReq := write(j.last, "c")
	intReq.DiskFullPolicy = commitrequest.DiskFullAllowInternal
	if ans := commit(t, a, intReq); ans.Kind != Committed {
		t.Fatalf("allow internal on full disk = %+v, want Committed", ans)
	}

	// Reads pass while full.
	if ans := commit(t, a, Request{Snapshot: j.last, Reads: points("a")}); ans.Kind != Committed {
		t.Fatalf("read-only check on full disk = %+v, want Committed", ans)
	}

	// Unknown policy fails closed even when disk is not full.
	full = false
	badReq := write(j.last, "d")
	badReq.DiskFullPolicy = commitrequest.DiskFullPolicy(99)
	if _, err := a.Commit(t.Context(), badReq); err == nil {
		t.Fatal("unknown DiskFullPolicy succeeded, want error")
	}

	// StrictClientDiskFullPolicy faults unset non-StreamOp writes even when not full.
	strict := Start(Config{
		Journal:                    newJournal(0),
		Clock:                      fixedClock{},
		IsDiskFull:                 func() bool { return false },
		StrictClientDiskFullPolicy: true,
		DeletableUpTo:              func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) },
	})
	if _, err := strict.Commit(t.Context(), write(0, "x")); err == nil {
		t.Fatal("unset policy write in strict mode succeeded, want error")
	}

	// Defects break each rule so falsifiable checks detect them.
	if testport.Enabled {
		full = true
		testport.SetDefect(testport.DiskFullAllowsWrites, true)
		if ans := commit(t, a, rejReq); ans.Kind != Committed {
			testport.SetDefect(testport.DiskFullAllowsWrites, false)
			t.Fatalf("with disk_full_allows_writes = %+v, want Committed", ans)
		}
		testport.SetDefect(testport.DiskFullAllowsWrites, false)

		testport.SetDefect(testport.DiskFullBlocksReclaim, true)
		_, err := a.Commit(t.Context(), admitReq)
		testport.SetDefect(testport.DiskFullBlocksReclaim, false)
		wantReason(t, "with disk_full_blocks_reclaim", err, reasons.DiskFull)
	}
}

func TestIsPureStreamOpRejectsFinalizeAndCatalogChange(t *testing.T) {
	e := newStreamEnv(0)
	e.a.appender.disk.strict = true
	e.a.appender.disk.isDiskFull = func() bool { return false }
	trunc := commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(testTenantType, "a")}

	withFinalize := Request{
		Snapshot:  0,
		StreamOps: []commitrequest.StreamOp{trunc},
		Finalize: func(commitrequest.Finalized) ([]logentry.Mutation, error) {
			return nil, nil
		},
	}
	if _, err := e.a.Commit(t.Context(), withFinalize); err == nil || !strings.Contains(err.Error(), "unset disk full policy") {
		t.Fatalf("unstamped StreamOp request with Finalize = %v, want unset disk full policy error", err)
	}

	withCatalog := Request{
		Snapshot:      0,
		StreamOps:     []commitrequest.StreamOp{trunc},
		CatalogChange: opt.Some(commitrequest.CatalogChange{}),
	}
	if _, err := e.a.Commit(t.Context(), withCatalog); err == nil || !strings.Contains(err.Error(), "unset disk full policy") {
		t.Fatalf("unstamped StreamOp request with CatalogChange = %v, want unset disk full policy error", err)
	}
}

func TestIsPureStreamOpAndTransitionOnlyRejectCommitFillsAndEmitCompletion(t *testing.T) {
	e := newStreamEnv(0)
	e.a.appender.disk.strict = true
	e.a.appender.disk.isDiskFull = func() bool { return false }
	tmpl := mustTemplate(t, make([]byte, 8), commitrequest.FillSpan{Offset: 0, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64})
	trunc := commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(testTenantType, "a")}
	emit := e.emit(1, "a", 10, commitrequest.StreamLimits{})
	expire := commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: 1000}
	ec := opt.Some(commitrequest.CompleteEmitResults(func(context.Context, commitrequest.AssignedEmits) error { return nil }))

	withFill := Request{
		Snapshot:    0,
		StreamOps:   []commitrequest.StreamOp{trunc},
		CommitFills: []commitrequest.CommitFill{{Key: []byte("cf"), Template: tmpl}},
	}
	if _, err := e.a.Commit(t.Context(), withFill); err == nil || !strings.Contains(err.Error(), "unset disk full policy") {
		t.Fatalf("unstamped StreamOp request with CommitFills = %v, want unset disk full policy error", err)
	}
	if transitionOnly(Request{StreamOps: []commitrequest.StreamOp{expire}, CommitFills: withFill.CommitFills}) {
		t.Fatal("transitionOnly returned true with CommitFills")
	}
	if isPureStreamOp(withFill, false) {
		t.Fatal("isPureStreamOp returned true with CommitFills")
	}

	withEC := Request{
		Snapshot:       0,
		StreamOps:      []commitrequest.StreamOp{emit},
		EmitCompletion: ec,
	}
	if _, err := e.a.Commit(t.Context(), withEC); err == nil || !strings.Contains(err.Error(), "unset disk full policy") {
		t.Fatalf("unstamped StreamOp request with EmitCompletion = %v, want unset disk full policy error", err)
	}
	if transitionOnly(Request{StreamOps: []commitrequest.StreamOp{expire}, EmitCompletion: ec}) {
		t.Fatal("transitionOnly returned true with EmitCompletion")
	}
	if isPureStreamOp(withEC, false) {
		t.Fatal("isPureStreamOp returned true with EmitCompletion")
	}
}

func TestIsPureStreamOpRejectsFenceWrite(t *testing.T) {
	e := newStreamEnv(0)
	e.a.appender.disk.strict = true
	e.a.appender.disk.isDiskFull = func() bool { return false }
	tn := keyspace.ForTenant(testTenantType, "a")

	req := Request{
		Snapshot:          0,
		Tenant:            tn,
		FencePrecondition: &commitrequest.FencePrecondition{Token: fenceToken(t, 1)},
		FenceTransition:   commitrequest.FenceTransition{Fence: commitrequest.FencePlain},
		StreamOps:         []commitrequest.StreamOp{commitrequest.StreamTruncate{Stream: 1, Tenant: tn}},
	}
	if _, err := e.a.Commit(t.Context(), req); err == nil || !strings.Contains(err.Error(), "unset disk full policy") {
		t.Fatalf("unstamped StreamOp request with a fence write = %v, want unset disk full policy error", err)
	}
}

func TestHeldOutboxDeliveryRespondsBeforeDiskFull(t *testing.T) {
	rcv := newOutboxEnv("shard_2", 0)
	rcv.a.appender.disk.isDiskFull = func() bool { return true }
	set := newTestSet()
	set.outboxPaused = true
	rcv.a.streams.cons.set = set
	rcv.a.streams.cons.source = nil
	id, _ := shopT.ID()
	d := commitrequest.OutboxDeliver{
		Group: outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget},
		Name:  opt.Some(testQualifiedIdent("app", "s")),
		Events: []commitrequest.OutboxDeliverEvent{{
			OriginShardID: "shard_1",
			Event:         logentry.StreamEvent{EventID: [16]byte{1}, EmittedAt: ids.EpochMicros(t0.UnixMicro() - 1), HasTenant: true, TenantTypeID: shopT.TypeID(), Tenant: id},
		}},
	}
	last := rcv.j.last
	got := rcv.must(t, global, t0, d)
	if len(got.OutboxDeliver) != 1 || got.OutboxDeliver[0].Kind != commitrequest.OutboxDeferredAfterPrefix || rcv.j.last != last {
		t.Fatalf("paused delivery on full disk = %+v (lsn %d -> %d), want deferred with no entry", got.OutboxDeliver, last, rcv.j.last)
	}

	set.outboxPaused = false
	rcv.a.fences.commit(fenceChange{tenant: shopT, fence: keyspace.TenantFence{FenceID: [16]byte{1}}})
	_, err := rcv.do(t, global, t0, d)
	wantReason(t, "fenced delivery on full disk", err, reasons.TenantFenced)
}

func TestDiskFullRejectsBeforePromoteDue(t *testing.T) {
	e := newStreamEnv(0)
	lim := commitrequest.StreamLimits{}
	due := at(e.emit(1, "a", 10, lim), t0.UnixMicro()+1000, 1)
	if ans := commit(t, e.a, Request{Snapshot: e.j.last, StreamOps: []commitrequest.StreamOp{due}}); ans.Kind != Committed {
		t.Fatalf("seed scheduled event = %+v, want Committed", ans)
	}
	e.clk.now = t0.Add(time.Second)
	e.a.appender.disk.isDiskFull = func() bool { return true }
	last := e.j.last

	emitReq := Request{
		Snapshot:       e.j.last,
		StreamOps:      []commitrequest.StreamOp{e.emit(1, "a", 10, lim)},
		DiskFullPolicy: commitrequest.DiskFullRejectClient,
	}
	_, err := e.a.Commit(t.Context(), emitReq)
	wantReason(t, "emit on full disk with due scheduled event", err, reasons.DiskFull)
	if e.j.last != last {
		t.Fatalf("DISK_FULL-rejected commit appended entries: lsn went from %d to %d", last, e.j.last)
	}
}

func TestMutationlessFenceWritePassesThroughDiskFullGate(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{
		Journal:                    j,
		Clock:                      fixedClock{},
		IsDiskFull:                 func() bool { return true },
		StrictClientDiskFullPolicy: true,
		DeletableUpTo:              func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) },
	})
	tn := keyspace.ForTenant(testTenantType, "t1")
	tok := fenceToken(t, 1)

	rej := Request{
		Snapshot:          0,
		Tenant:            tn,
		FencePrecondition: &commitrequest.FencePrecondition{Token: tok},
		FenceTransition:   commitrequest.FenceTransition{Fence: commitrequest.FencePlain},
		DiskFullPolicy:    commitrequest.DiskFullRejectClient,
	}
	if !rej.NoWrite() {
		t.Fatal("expected request to report NoWrite()==true")
	}
	_, err := a.Commit(t.Context(), rej)
	wantReason(t, "mutationless fence write with reject policy on full disk", err, reasons.DiskFull)
	if j.last != 0 {
		t.Fatalf("rejected fence write appended entry at LSN %d", j.last)
	}

	unset := rej
	unset.DiskFullPolicy = commitrequest.DiskFullPolicyUnset
	if _, err := a.Commit(t.Context(), unset); err == nil {
		t.Fatal("mutationless fence write with unset policy succeeded in strict mode, want error")
	}

	admit := rej
	admit.DiskFullPolicy = commitrequest.DiskFullAdmitClient
	if ans := commit(t, a, admit); ans.Kind != Committed || ans.LSN != 1 {
		t.Fatalf("mutationless fence write with admit policy = %+v, want Committed at LSN 1", ans)
	}
}

func TestUnsetPureStreamOpUsesDefaultDiskFullPolicy(t *testing.T) {
	for _, strict := range []bool{false, true} {
		e := newStreamEnv(0)
		e.a.appender.disk.strict = strict
		e.a.appender.disk.isDiskFull = func() bool { return true }
		last := e.j.last

		emitReq := Request{
			Snapshot:  e.j.last,
			StreamOps: []commitrequest.StreamOp{e.emit(1, "a", 10, commitrequest.StreamLimits{})},
		}
		_, err := e.a.Commit(t.Context(), emitReq)
		wantReason(t, "unset pure StreamEmit on full disk", err, reasons.DiskFull)
		if e.j.last != last {
			t.Fatalf("strict=%v: rejected StreamEmit appended entry (%d -> %d)", strict, last, e.j.last)
		}

		delReq := Request{
			Snapshot:  e.j.last,
			StreamOps: []commitrequest.StreamOp{commitrequest.ConsumerDeleteDLQ{Stream: 1, Consumer: 1, Tenant: keyspace.ForTenant(testTenantType, "a")}},
		}
		_, err = e.a.Commit(t.Context(), delReq)
		wantReason(t, "unset pure ConsumerDeleteDLQ on full disk", err, reasons.DiskFull)
		if e.j.last != last {
			t.Fatalf("strict=%v: rejected ConsumerDeleteDLQ appended entry (%d -> %d)", strict, last, e.j.last)
		}
	}
}
