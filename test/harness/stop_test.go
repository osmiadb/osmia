package harness_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/test/harness"
	"github.com/osmiadb/osmia/test/harness/history"
)

// stopSeed is the seed of the load of the stop checks.
const stopSeed harness.Seed = 20261130

// runLives runs the lives in child processes, and fails the test on each
// violation that the checkers found.
func runLives(t *testing.T, lives []harness.Life) *harness.Result {
	t.Helper()
	harness.NeedProcesses(t)
	res, err := harness.RunProcess(harness.Context(t), harness.ProcessConfig{Seed: stopSeed, Root: keepRoot(), Lives: lives})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d events, %d commits, stop %+v", len(res.History), len(res.Commits), res.Stop)
	for _, v := range res.Violations {
		t.Error(v)
	}
	if len(res.Violations) > 0 {
		t.Errorf("the run found %d violations, and is kept in %s", len(res.Violations), res.Kept)
	}
	return res
}

// wantStop fails the test unless the run kept the stop of a life that stopped
// itself with the exit code 1 and the event want.
func wantStop(t *testing.T, res *harness.Result, want string) {
	t.Helper()
	s := res.Stop
	if s.Want != want || !s.Stopped || s.ExitCode != 1 || len(s.Lines) == 0 || s.Lines[len(s.Lines)-1].Event != want {
		t.Errorf("the run kept the stop %+v, want a stop with the exit code 1 after the line of %s", s, want)
	}
}

// flipCommittedByte changes the byte in the middle of the first WAL segment
// of the data directory dir. The byte is in a committed frame, which a
// checksum covers.
func flipCommittedByte(dir string) error {
	names, err := filepath.Glob(filepath.Join(dir, "*.wal"))
	if err != nil {
		return err
	}
	slices.Sort(names)
	if len(names) == 0 {
		return os.ErrNotExist
	}
	data, err := os.ReadFile(names[0])
	if err != nil {
		return err
	}
	data[len(data)/2] ^= 0x01
	return os.WriteFile(names[0], data, 0o600)
}

// unknownEffectEntry returns the bytes of an entry with a mutation of a kind
// that this build does not know, as a later build writes it.
func unknownEffectEntry(t *testing.T) []byte {
	t.Helper()
	eff := &internalv1.Effect{}
	eff.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, 1000, protowire.BytesType), []byte("a later kind")))
	data, err := proto.Marshal(&internalv1.Entry{LeaderTime: timestamppb.New(time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC)), Effects: []*internalv1.Effect{eff}})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// TestStopCheckOnCorruptedData checks EL-3 for committed data that the DB
// cannot read correctly. The DB stops with data_corrupted when it starts on
// the data directory, and stops again at each start after it: it does not
// skip or repair the data.
func TestStopCheckOnCorruptedData(t *testing.T) {
	t.Run("a checksum that does not match", func(t *testing.T) {
		res := runLives(t, []harness.Life{
			{Load: true},
			// The restart before the change reads back the commits.
			{},
			{Before: flipCommittedByte, Want: "data_corrupted"},
			{Want: "data_corrupted"},
		})
		wantStop(t, res, "data_corrupted")
		if len(res.Commits) == 0 {
			t.Error("the run read back no commits before the change of the byte")
		}
	})
	t.Run("a mutation of a kind that this build does not know", func(t *testing.T) {
		res := runLives(t, []harness.Life{
			{Load: true, Foreign: [][]byte{unknownEffectEntry(t)}},
			{Want: "data_corrupted"},
			{Want: "data_corrupted"},
		})
		wantStop(t, res, "data_corrupted")
	})
}

// TestStopCheckDoesNotStopOnATornTail checks that a WAL tail that a crash
// left half written does not stop the DB. The restart cuts the tail, and
// keeps every entry before it.
func TestStopCheckDoesNotStopOnATornTail(t *testing.T) {
	res := runLives(t, []harness.Life{
		{Load: true, TornTail: true},
		{},
		{},
	})
	if res.Stop.Stopped {
		t.Errorf("the run kept the stop %+v, want no stop", res.Stop)
	}
	ops, err := history.Ops(res.History)
	if err != nil {
		t.Fatal(err)
	}
	last := ops[len(ops)-1]
	if last.Outcome != history.Unknown || !strings.Contains(last.Error, "cuts the write") || last.LSN != res.Live.LSN+1 {
		t.Fatalf("the last operation is %+v, want the entry of the torn tail at LSN %d, with an unknown outcome", last, res.Live.LSN+1)
	}
	if got := res.Replays[0].State.LSN; got != res.Live.LSN {
		t.Errorf("the restart after the cut read back the entries up to LSN %d, want up to LSN %d, before the torn tail", got, res.Live.LSN)
	}
}

// TestRunProcessReportsAStopThatTheFaultsDoNotExplain checks that a run in
// child processes reports a life that does not stop after a fault of a case
// where the DB stops, and a life that stops without such a fault. It keeps
// the run with the output of each life.
func TestRunProcessReportsAStopThatTheFaultsDoNotExplain(t *testing.T) {
	harness.NeedProcesses(t)
	root := t.TempDir()
	res, err := harness.RunProcess(harness.Context(t), harness.ProcessConfig{Seed: stopSeed, Root: root, Lives: []harness.Life{
		{Load: true, Want: "write_failed"},
		{Before: flipCommittedByte},
	}})
	if err != nil {
		t.Fatal(err)
	}
	var missed, unexplained bool
	for _, v := range res.Violations {
		t.Logf("found: %v", v)
		missed = missed || v.Check == history.CheckNameStop && v.Invariant == "EL-3" && strings.Contains(v.Message, "life 0: the DB did not stop")
		unexplained = unexplained || v.Check == history.CheckNameStop && v.Invariant == "" && strings.Contains(v.Message, "life 1: the DB stopped by itself")
	}
	if !missed || !unexplained {
		t.Errorf("the run found %v, want a violation of EL-3 for life 0, which did not stop, and a stop that no fault explains in life 1", res.Violations)
	}
	if res.Kept == "" || filepath.Dir(res.Kept) != root {
		t.Fatalf("the run with violations is kept in %q, want a directory in %s", res.Kept, root)
	}
	for _, name := range []string{"run.json", "history.jsonl", "life-0.json", "life-1.stdout", "life-1.stderr"} {
		if _, err := os.Stat(filepath.Join(res.Kept, name)); err != nil {
			t.Errorf("the kept run has no %s: %v", name, err)
		}
	}
	if segs, err := filepath.Glob(filepath.Join(res.Kept, "data", "*.wal")); err != nil || len(segs) == 0 {
		t.Errorf("the kept run has no data/*.wal segment (segs=%v, err=%v)", segs, err)
	}
}

// TestRunProcessRefusesALifeThatItCannotRun checks the configurations that a
// run in child processes refuses before it starts a child process.
func TestRunProcessRefusesALifeThatItCannotRun(t *testing.T) {
	cases := map[string][]harness.Life{
		"no life":                                           nil,
		"a load after the first life":                       {{Load: true}, {Load: true}},
		"a torn tail without the load":                      {{TornTail: true}},
		"a fault of an unknown class":                       {{Load: true, Disk: []harness.DiskFault{{Op: "rename"}}}},
		"an event that is not a stop":                       {{Load: true, Want: "server_started"}},
		"a kept state in the first life":                    {{Load: true, StateOnDisk: true, KeepState: true}},
		"a kept state without the state on the disk before": {{Load: true}, {StateOnDisk: true, KeepState: true}},
		"a checkpoint without the state on the disk":        {{Load: true, Checkpoint: 3}},
		"a checkpoint without the load":                     {{Load: true}, {StateOnDisk: true, Checkpoint: 3}},
		"a kill without the load":                           {{Load: true}, {Kill: &harness.Kill{}}},
		"a kill of a life that expects a stop":              {{Load: true, Kill: &harness.Kill{}, Want: "write_failed"}},
		"a kill at two points":                              {{Load: true, Kill: &harness.Kill{Events: 3, FrameSync: 2}}},
		"a kill at a negative time":                         {{Load: true, Kill: &harness.Kill{After: -1}}},
		"a change of a bit in the first life":               {{Load: true, Flip: &harness.Flip{}}},
		"a change of a bit after a kill":                    {{Load: true, Kill: &harness.Kill{}}, {Flip: &harness.Flip{}}},
	}
	for name, lives := range cases {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			if res, err := harness.RunProcess(harness.Context(t), harness.ProcessConfig{Seed: stopSeed, Root: root, Lives: lives}); err == nil {
				t.Fatalf("RunProcess = %+v, want an error", res)
			}
			if names, err := os.ReadDir(root); err != nil || len(names) > 0 {
				t.Errorf("the refused run left %v in its root (%v)", names, err)
			}
		})
	}
}
