package diskfullcheck

import (
	"os"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func markAt(at int, serverTime time.Time, spaceGen uint64, stopBytes, availBytes history.DiskBytes) history.DiskSpaceMark {
	return history.DiskSpaceMark{
		At:         at,
		ServerTime: serverTime,
		SpaceGen:   spaceGen,
		StopBytes:  stopBytes,
		AvailBytes: availBytes,
	}
}

func TestValidateWindowsUsesSpaceGenOverBackwardClock(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	valid := []history.DiskSpaceWindow{{
		SetMark:      opt.Some(markAt(1, t0, 1, 100, 50)),
		AckMark:      opt.Some(markAt(2, t0.Add(-10*time.Second), 2, 100, 50)),
		ClearMark:    opt.Some(markAt(5, t0.Add(-10*time.Second), 3, 100, 200)),
		ClearAckMark: opt.Some(markAt(6, t0.Add(-20*time.Second), 4, 100, 200)),
	}}
	var f checkcore.Findings
	ValidateWindows(valid, &f)
	if vs := f.Violations(); len(vs) != 0 {
		t.Fatalf("frozen/backward clock with monotonic space_gen produced violations: %v", vs)
	}

	bad := []history.DiskSpaceWindow{{
		SetMark: opt.Some(markAt(1, t0, 5, 100, 50)),
		AckMark: opt.Some(markAt(2, t0.Add(time.Second), 4, 100, 50)),
	}}
	var f2 checkcore.Findings
	ValidateWindows(bad, &f2)
	if len(f2.Violations()) == 0 {
		t.Fatal("expected violation for backward space_gen")
	}
}

func TestCheckOpsDetectsUnexpectedAndBypassedDiskFull(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	windows := []history.DiskSpaceWindow{{
		Life:         0,
		SetMark:      opt.Some(markAt(2, t0, 1, 100, 50)),
		AckMark:      opt.Some(markAt(3, t0, 2, 100, 50)),
		ClearMark:    opt.Some(markAt(10, t0, 3, 100, 200)),
		ClearAckMark: opt.Some(markAt(11, t0, 4, 100, 200)),
	}}

	ops := []history.Op{
		{ID: 0, Invoked: 0, Ended: 1, Outcome: history.Fail, Reason: reasons.DiskFull.Reason(), Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t (id) VALUES (1)"}}}}},
		{ID: 1, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t (id) VALUES (2)"}}}}},
		{ID: 2, Invoked: 4, Ended: 5, Outcome: history.Fail, Reason: reasons.DiskFull.Reason(), Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "TRUNCATE TABLE t"}}}}},
		{ID: 3, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "PURGE TENANT"}, {SQL: "UNFENCE TENANT"}}}}},
		{ID: 4, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k"), TTLSeconds: opt.Some[int64](7200), Steps: []history.Step{{SQL: "INSERT INTO t (id) VALUES (3)"}}}}},
	}
	var f checkcore.Findings
	CheckOps(windows, ops, func(i int) bool { return i == 4 }, &f)
	if got := len(f.Violations()); got != 3 {
		t.Fatalf("got %d violations %v, want 3 (outside window, non-exempt OK, exempt rejected)", got, f.Violations())
	}
	scenes := f.Scenes()
	if scenes[SceneDiskFullRejected] != 2 || scenes[SceneDiskFullReclaimAdmitted] != 1 || scenes[SceneDiskFullResumed] != 1 {
		t.Fatalf("unexpected scenes: %v", scenes)
	}
}

func TestExtendOnIsClassifiedAsExemptWrite(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	windows := []history.DiskSpaceWindow{{
		Life:    0,
		SetMark: opt.Some(markAt(1, t0, 1, 100, 50)),
		AckMark: opt.Some(markAt(2, t0, 2, 100, 50)),
	}}
	okExtend := history.Op{
		ID: 1, Invoked: 3, Ended: 4, Outcome: history.OK,
		Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "EXTEND ON c DELIVERY 'r1'"}}}},
	}
	var fOK checkcore.Findings
	CheckOps(windows, []history.Op{okExtend}, nil, &fOK)
	if vs := fOK.Violations(); len(vs) != 0 {
		t.Fatalf("admitted EXTEND ON produced violations: %v", vs)
	}
	if fOK.Scenes()[SceneDiskFullReclaimAdmitted] != 1 {
		t.Fatalf("expected SceneDiskFullReclaimAdmitted = 1, got %v", fOK.Scenes())
	}

	rejExtend := history.Op{
		ID: 2, Invoked: 3, Ended: 4, Outcome: history.Fail, Reason: reasons.DiskFull.Reason(),
		Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "EXTEND ON c DELIVERY 'r1'"}}}},
	}
	var fRej checkcore.Findings
	CheckOps(windows, []history.Op{rejExtend}, nil, &fRej)
	if vs := fRej.Violations(); len(vs) != 1 {
		t.Fatalf("rejected EXTEND ON violations = %v, want 1", vs)
	}
}

func TestDiskSpaceWindowLifeScopingAndBoundaries(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	// Uncleared life-0 window must not affect life-1 writes or mask spurious life-1 DISK_FULL.
	multi := []history.DiskSpaceWindow{{
		Life:    0,
		SetMark: opt.Some(markAt(1, t0, 1, 100, 50)),
		AckMark: opt.Some(markAt(2, t0, 2, 100, 50)),
	}}
	life1OK := history.Op{
		ID: 1, Invoked: 5, Ended: 6, Outcome: history.OK,
		Request: &history.Request{Life: 1, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t (id) VALUES (1)"}}}},
	}
	life1Spurious := history.Op{
		ID: 2, Invoked: 7, Ended: 8, Outcome: history.Fail, Reason: reasons.DiskFull.Reason(),
		Request: &history.Request{Life: 1, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t (id) VALUES (2)"}}}},
	}
	var f checkcore.Findings
	CheckOps(multi, []history.Op{life1OK, life1Spurious}, nil, &f)
	if vs := f.Violations(); len(vs) != 1 {
		t.Fatalf("multi-life CheckOps violations = %v, want 1 (spurious life-1 DISK_FULL only)", vs)
	}

	// Exact ClearAckMark boundary: startAt == ClearAckMark.At is NOT possibly full.
	closed := []history.DiskSpaceWindow{{
		Life:         0,
		SetMark:      opt.Some(markAt(1, t0, 1, 100, 50)),
		AckMark:      opt.Some(markAt(2, t0, 2, 100, 50)),
		ClearMark:    opt.Some(markAt(4, t0, 3, 100, 200)),
		ClearAckMark: opt.Some(markAt(5, t0, 4, 100, 200)),
	}}
	if history.PossiblyFull(closed, 0, 5, 6) {
		t.Fatal("PossiblyFull returned true for startAt == ClearAckMark.At, want false")
	}
	if !history.PossiblyFull(closed, 0, 4, 5) {
		t.Fatal("PossiblyFull returned false for startAt < ClearAckMark.At, want true")
	}

	// Crash-cut op (endAt < 0) whose commit landed: definitely full iff AckMark set,
	// startAt >= AckMark.At, and ClearMark unset in matching life.
	if !history.DefinitelyFull(multi, 0, 2, -1) {
		t.Fatal("DefinitelyFull returned false for cut op inside un-cleared acknowledged window")
	}
	if history.DefinitelyFull(multi, 1, 2, -1) {
		t.Fatal("DefinitelyFull leaked life-0 un-cleared window into life-1")
	}
	if history.DefinitelyFull(closed, 0, 2, -1) {
		t.Fatal("DefinitelyFull returned true for cut op when ClearMark is set")
	}
	cutOp := history.Op{
		ID: 9, Invoked: 3, Ended: -1, Outcome: history.Unknown,
		Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t (id) VALUES (9)"}}}},
	}
	var fc checkcore.Findings
	CheckCommits(multi, []history.Op{cutOp}, []history.Commit{{LSN: 42}}, func(logentry.LSN) (int, bool) { return 0, true }, nil, &fc)
	if vs := fc.Violations(); len(vs) != 1 {
		t.Fatalf("CheckCommits for cut op in un-cleared window = %v, want 1 violation", vs)
	}
}
