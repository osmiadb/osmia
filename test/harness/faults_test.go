package harness_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// restartFromTheCheckpoint is the life after a kill: it replays the data
// directory, and starts the State Machine at the checkpoint that the killed
// life left.
var restartFromTheCheckpoint = harness.Life{StateOnDisk: true, KeepState: true}

// wantKilled fails the test unless a kill ended the life with the load, and
// the restart built the state of the replay from the empty state again from
// the checkpoint.
func wantKilled(t *testing.T, res *harness.Result) {
	t.Helper()
	if res.Killed != 1 || res.Stop.Stopped {
		t.Errorf("a kill ended %d lives, and the run kept the stop %+v, want 1 kill and no stop", res.Killed, res.Stop)
	}
	if len(res.Replays) != 2 || res.Replays[1].Path != check.PathCheckpoint || res.Replays[1].State != res.Replays[0].State {
		t.Errorf("the restart built %+v, want the state of the %s again on the path %s", res.Replays, check.PathEmpty, check.PathCheckpoint)
	}
}

// unknownOps returns the number of the operations whose outcome is unknown.
func unknownOps(t *testing.T, res *harness.Result) int {
	t.Helper()
	ops, err := history.Ops(res.History)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, op := range ops {
		if op.Outcome == history.Unknown {
			n++
		}
	}
	return n
}

// TestKillAtTheSyncOfAFrame kills the process after the WAL wrote a frame,
// and before the sync of the frame. The load of the seed writes at least 10
// frames in every run. The operation of the frame has an unknown outcome.
// The restart starts the State Machine at its checkpoint, and the checks
// pass.
func TestKillAtTheSyncOfAFrame(t *testing.T) {
	for _, frame := range []int{1, 4, 10} {
		res := runLives(t, []harness.Life{
			{Load: true, StateOnDisk: true, Checkpoint: 2, Kill: &harness.Kill{FrameSync: frame}},
			restartFromTheCheckpoint,
		})
		wantKilled(t, res)
		if got := res.Scenes[check.SceneKillInGroupCommit]; got != 1 {
			t.Errorf("the kill at the sync of frame %d counted the scene %s %d times, want 1", frame, check.SceneKillInGroupCommit, got)
		}
		if unknownOps(t, res) == 0 {
			t.Errorf("the kill at the sync of frame %d left no operation with an unknown outcome", frame)
		}
	}
}

// TestKillAtAnEventOfTheHistory kills the process when the history has a
// number of events. The history of the run ends there.
func TestKillAtAnEventOfTheHistory(t *testing.T) {
	res := runLives(t, []harness.Life{
		{Load: true, StateOnDisk: true, Checkpoint: 3, Kill: &harness.Kill{Events: 9}},
		restartFromTheCheckpoint,
	})
	wantKilled(t, res)
	if len(res.History) != 9 {
		t.Errorf("the history has %d events, want the 9 events before the kill", len(res.History))
	}
}

// TestKillAtATime kills the process at a time from the start of the life.
func TestKillAtATime(t *testing.T) {
	for _, after := range []time.Duration{0, 3 * time.Millisecond} {
		res := runLives(t, []harness.Life{
			{Load: true, StateOnDisk: true, Checkpoint: 5, Kill: &harness.Kill{After: after}},
			restartFromTheCheckpoint,
		})
		wantKilled(t, res)
	}
}

// TestKillAfterTheEndOfTheLife kills the process at a point that the life
// does not reach. The kill lands after the end of the life, which closed the
// State Machine and so made a checkpoint at the last entry. The restart
// starts the State Machine there.
func TestKillAfterTheEndOfTheLife(t *testing.T) {
	res := runLives(t, []harness.Life{
		{Load: true, StateOnDisk: true, Checkpoint: 5, Kill: &harness.Kill{FrameSync: 1 << 30}},
		restartFromTheCheckpoint,
	})
	wantKilled(t, res)
	if last := res.Replays[0].State.LSN; last == 0 || res.Replays[1].From != last {
		t.Errorf("the restart started the State Machine at LSN %d, want the checkpoint at the last entry at LSN %d", res.Replays[1].From, last)
	}
	if res.Scenes[check.SceneKillInGroupCommit] != 0 {
		t.Errorf("the kill after the end of the life counted the scene %s", check.SceneKillInGroupCommit)
	}
}

// TestStopCheckOnAChangedBitOfACommittedFrame changes a bit of a committed
// WAL frame: of a frame before the last one, and of the last one, in a way
// that a crash cannot explain. The checksum of the frame does not match, so
// the DB stops with data_corrupted at each start after the change. It does
// not take the last frame for a torn tail.
func TestStopCheckOnAChangedBitOfACommittedFrame(t *testing.T) {
	for _, last := range []bool{false, true} {
		for seed := range uint64(2) {
			t.Run(fmt.Sprintf("last=%t/seed=%d", last, seed), func(t *testing.T) {
				t.Parallel()
				res := runLives(t, []harness.Life{
					{Load: true},
					{},
					{Flip: &harness.Flip{Last: last, Seed: seed}, Want: "data_corrupted"},
					{Want: "data_corrupted"},
				})
				wantStop(t, res, "data_corrupted")
				if got := res.Scenes[check.SceneStopOnChecksum]; got != 1 {
					t.Errorf("the change of a bit of the frame counted the scene %s %d times, want 1", check.SceneStopOnChecksum, got)
				}
				if got := res.Stop.Lines[len(res.Stop.Lines)-1].Text; !strings.Contains(got, "checksum") {
					t.Errorf("the line of the stop is %s, want a checksum that does not match", got)
				}
			})
		}
	}
}

// TestRunFaultsInjectsTheClockJumps runs the clock jumps of a run of the
// faults. The clock under the leader clock goes back, and the leader times
// of the committed entries do not (TX-7).
func TestRunFaultsInjectsTheClockJumps(t *testing.T) {
	size := harness.Size{ClockJumps: 4}
	rep := runFaults(t, 7, size)
	if rep.Injected[harness.FaultClock] != size.ClockJumps || rep.Scenes[check.SceneClockBack] == 0 {
		t.Errorf("the run injected %v, and counted the scenes %v, want %d clock jumps and the scene %s", rep.Injected, rep.Scenes, size.ClockJumps, check.SceneClockBack)
	}
}

// TestRunFaultsInjectsTheCutsOfConnections runs the cuts of the
// connections of clients of a server: in the middle of requests, and after
// Transactions sent CommitTx. Each run cuts, and the checks find no
// violation. The probes of the unsettled events run in the same lives: the
// server refuses each of their requests, and after the cuts, the counts of
// the unsettled events agree with the system views and the metrics, and no
// snapshot and no stream of Consume stays open.
func TestRunFaultsInjectsTheCutsOfConnections(t *testing.T) {
	size := harness.Size{Disconnects: 4}
	rep := runFaults(t, 11, size)
	if rep.Injected[harness.FaultDisconnect] != size.Disconnects || rep.Scenes[check.SceneCutInRequest] == 0 || rep.Scenes[check.SceneCutAfterCommit] == 0 {
		t.Errorf("the run injected %v, and counted the scenes %v, want %d cuts and the scenes %s and %s", rep.Injected, rep.Scenes, size.Disconnects, check.SceneCutInRequest, check.SceneCutAfterCommit)
	}
	want := append([]string{check.SceneUnsettledReconciled, check.SceneUnsettledReadOnlyBatch}, workload.RefusalSceneNames...)
	if missing := rep.Scenes.Missing(want); len(missing) > 0 {
		t.Errorf("the scenes %v of the probes of the unsettled events did not happen in the lives with the cuts", missing)
	}
}

// TestRunFaultsRefusesANegativeSize checks that a run of the faults refuses a
// size that it cannot run, before it runs anything.
func TestRunFaultsRefusesANegativeSize(t *testing.T) {
	root := t.TempDir()
	if rep, err := harness.RunFaults(harness.Context(t), harness.FaultConfig{Seed: 1, Root: root, Size: harness.Size{Kills: -1}}); err == nil {
		t.Fatalf("RunFaults = %+v, want an error", rep)
	}
	emptyDir(t, root)
}

// TestEnoughEndsTheRunsOfTheFaults runs the kills of a run of the faults
// one at a time, with an Enough that says so for the second run. The run of
// the faults then starts no third run.
func TestEnoughEndsTheRunsOfTheFaults(t *testing.T) {
	harness.NeedProcesses(t)
	calls := 0
	rep, err := harness.RunFaults(harness.Context(t), harness.FaultConfig{Seed: 1, Root: t.TempDir(), Size: harness.Size{Kills: 4, Parallel: 1}, Enough: func(*harness.Result) bool {
		calls++
		return calls == 2
	}})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Runs != 2 || calls != 2 {
		t.Errorf("the run of the faults ran %d runs, and asked Enough %d times, want 2 and 2", rep.Runs, calls)
	}
}

func TestRunFaultsRefusesAnInvalidPart(t *testing.T) {
	for _, cfg := range []harness.FaultConfig{
		{Size: harness.Size{Kills: 2}, Part: harness.FaultPart{Index: -1, Total: 2}},
		{Size: harness.Size{Kills: 2}, Part: harness.FaultPart{Index: 2, Total: 2}},
		{Size: harness.Size{Kills: 2}, Part: harness.FaultPart{Index: 1, Total: 0}},
		{Size: harness.Size{Kills: 2}, Part: harness.FaultPart{Index: 0, Total: -1}},
		{
			Size:   harness.Size{Kills: 2},
			Part:   harness.FaultPart{Index: 0, Total: 2},
			Enough: func(*harness.Result) bool { return true },
		},
	} {
		root := t.TempDir()
		cfg.Seed, cfg.Root = 1, root
		if rep, err := harness.RunFaults(harness.Context(t), cfg); err == nil {
			t.Fatalf("RunFaults(%+v) = %+v, want an error", cfg, rep)
		}
		emptyDir(t, root)
	}
}

// TestRunFaultsPartsMergeToTheWholeSize runs the faults of a size in three
// parts, writes the record of each part, and merges the records. The merged
// record has the runs of the whole size, the faults that it injects, a
// scenario of the crash points, and the scenes of the faults. The runs take
// only the variants in the process: the jumps of the clock, and the
// scenarios of the crash points of the Log Layer and the State Machine. A
// scenario of the crash points of a server has thousands of points, which
// take too long with the race detector.
func TestRunFaultsPartsMergeToTheWholeSize(t *testing.T) {
	const parts = 3
	const variant = "in the process"
	if kinds := harness.CrashKinds(variant); len(kinds) != 1 {
		t.Fatalf("the variant %q selects the kinds %q of the crash points, want one", variant, kinds)
	}
	seed := harness.Seed(19)
	size := harness.Size{ClockJumps: parts}
	wantRuns := parts
	if testport.Enabled {
		size.CrashPoints = 1
		wantRuns++
	}
	dir := t.TempDir()
	for k := range parts {
		part := harness.FaultPart{Index: k, Total: parts}
		rep := runFaultsPart(t, seed, size, variant, part)
		path := fmt.Sprintf("%s/part-%d.json", dir, k)
		if err := writeCompletionPartReport(path, seed, part, rep); err != nil {
			t.Fatal(err)
		}
	}
	merged, gotParts, err := mergeCompletionPartReports(dir)
	if err != nil {
		t.Fatal(err)
	}
	if gotParts != parts || merged.Seed != seed || merged.Runs != wantRuns {
		t.Fatalf("merged (%d parts, seed %s, runs %d), want (%d, %s, %d)", gotParts, merged.Seed, merged.Runs, parts, seed, wantRuns)
	}
	checkFaults(t, size, variant, 1, merged)
}
