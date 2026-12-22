package diskfullcheck

import (
	"os"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func TestValidateWindowsUsesSpaceGenOverBackwardClock(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	valid := []history.DiskSpaceWindow{{
		SetMark:      opt.Some(MarkAt(1, t0, 1, 100, 50)),
		AckMark:      opt.Some(MarkAt(2, t0.Add(-10*time.Second), 2, 100, 50)),
		ClearMark:    opt.Some(MarkAt(5, t0.Add(-10*time.Second), 3, 100, 200)),
		ClearAckMark: opt.Some(MarkAt(6, t0.Add(-20*time.Second), 4, 100, 200)),
	}}
	var f checkcore.Findings
	ValidateWindows(valid, &f)
	if vs := f.Violations(); len(vs) != 0 {
		t.Fatalf("frozen/backward clock with monotonic space_gen produced violations: %v", vs)
	}

	bad := []history.DiskSpaceWindow{{
		SetMark: opt.Some(MarkAt(1, t0, 5, 100, 50)),
		AckMark: opt.Some(MarkAt(2, t0.Add(time.Second), 4, 100, 50)),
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
		SetMark:      opt.Some(MarkAt(2, t0, 1, 100, 50)),
		AckMark:      opt.Some(MarkAt(3, t0, 2, 100, 50)),
		ClearMark:    opt.Some(MarkAt(10, t0, 3, 100, 200)),
		ClearAckMark: opt.Some(MarkAt(11, t0, 4, 100, 200)),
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
