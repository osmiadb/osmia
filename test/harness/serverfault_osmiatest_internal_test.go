//go:build osmiatest

package harness

import (
	"errors"
	"flag"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/environment/vfs"
)

var (
	crashRecordFlag   = flag.String("crash-record", "", "directory to record the server crash scenario into, without replaying crash boundaries")
	crashScenarioFlag = flag.String("crash-scenario", "", "directory of a recorded server crash scenario to replay")
	crashPartFlag     = flag.String("crash-part", "", "a part of the recorded crash boundaries to replay, as k/n with 0 <= k < n; needs -crash-scenario")
	crashReportFlag   = flag.String("crash-report", "", "path to write the JSON summary of a recorded crash scenario replay or part")
	crashMergeFlag    = flag.String("crash-merge", "", "directory of JSON summaries from every part of a sharded crash scenario replay to merge and check")
)

// TestKillOfAServerInTheMiddleOfACheckpoint kills a server process at an
// operation of a checkpoint that it makes while the load runs, with the
// small thresholds: at an operation on a manifest of the KV Store, or at
// the removal of a WAL segment. It starts the server again, which
// recovers, and the checks pass. The kill needs no batch after the workers
// of the load, also when the harness sees the exit of the process only
// after the workers end.
func TestKillOfAServerInTheMiddleOfACheckpoint(t *testing.T) {
	testKills(t, 20261201, []killCase{
		{name: "at the sixth operation", kill: serverKill{Checkpoint: 6}, scene: check.SceneKillInCheckpoint},
		{name: "at the eleventh operation", kill: serverKill{Checkpoint: 11}, scene: check.SceneKillInCheckpoint},
		{name: "at the eleventh operation, with the exit seen late", kill: serverKill{Checkpoint: 11}, scene: check.SceneKillInCheckpoint, lateExit: true},
	})
}

// TestStopCheckOnFaultsOfTheDiskOfAServer checks EL-3 for the faults of the
// disk of a server process after which the server stops: a failed sync and
// a write with an I/O error of each kind of file that the server writes
// while it serves, and a read with an I/O error while it serves and when it
// starts. Each fault fails one operation, so that a second try of the
// operation would succeed. The server stops without a second try. The start
// after the stop recovers, and the checks pass.
func TestStopCheckOnFaultsOfTheDiskOfAServer(t *testing.T) {
	const writeFailed, corrupted = "write_failed", "data_corrupted"
	fault := func(op, file string, after int) []DiskFault {
		return []DiskFault{{Op: op, File: file, After: after, Errno: syscall.EIO}}
	}
	serving := func(disk []DiskFault, want string) []serverLife {
		return []serverLife{{load: true, small: true, disk: disk, want: want}, {small: true}}
	}
	starting := func(disk []DiskFault) []serverLife {
		return []serverLife{{load: true}, {disk: disk, want: corrupted}, {}}
	}
	cases := []struct {
		name  string
		lives []serverLife
		// file is in the line of the stop.
		file string
	}{
		{"a failed sync of a WAL frame", serving(fault(DiskSync, ".wal", 7), writeFailed), ".wal"},
		{"a write of a WAL frame with an I/O error", serving(fault(DiskWrite, ".wal", 8), writeFailed), ".wal"},
		{"a failed sync of a manifest of the Table / State layer", serving(fault(DiskSync, ".manifest", 1), writeFailed), ".manifest"},
		{"a write of a manifest of the Table / State layer with an I/O error", serving(fault(DiskWrite, ".manifest", 4), writeFailed), ".manifest"},
		{"a read of a WAL frame with an I/O error while the server serves", serving(fault(DiskRead, ".wal", 5), corrupted), ".wal"},
		{"a read of a WAL segment with an I/O error when the server starts", starting(fault(DiskRead, ".wal", 0)), ".wal"},
		{"a read of the manifest of the Table / State layer with an I/O error when the server starts", starting(fault(DiskRead, ".manifest", 0)), ".manifest"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			res := runServerFaultLives(t, serverRun{seed: 5, lives: c.lives})
			want := c.lives[0].want + c.lives[1].want
			if res.Stop.Want != want || !res.Stop.Stopped {
				t.Fatalf("the run kept the stop %+v, want a stop with %s", res.Stop, want)
			}
			if got := res.Stop.Lines[len(res.Stop.Lines)-1].Text; !strings.Contains(got, c.file) {
				t.Errorf("the line of the stop is %s, want the error of a file %s in its field error", got, c.file)
			}
			wantServerRecovered(t, res)
		})
	}
}

// TestStopCheckOnAReadOfADataFileAfterTheStart fails the first read of a
// data file of the storage engine after the server served, whatever its
// start read. The steps of the storage engine of that life wait until
// SIGTERM, so only the requests and the stop read a data file after the
// start. The reads of every table read the data files, and the server stops
// by itself before SIGTERM.
func TestStopCheckOnAReadOfADataFileAfterTheStart(t *testing.T) {
	const corrupted = "data_corrupted"
	lives := []serverLife{
		{load: true, small: true},
		{disk: []DiskFault{{Op: DiskRead, File: ".data", Errno: syscall.EIO, Served: true}}, holdSteps: true, want: corrupted},
		{},
	}
	res := runServerFaultLives(t, serverRun{seed: 5, lives: lives})
	if res.Stop.Want != corrupted || !res.Stop.Stopped {
		t.Fatalf("the run kept the stop %+v, want a stop with %s", res.Stop, corrupted)
	}
	if !slices.ContainsFunc(res.Stop.Lines, func(l check.LogLine) bool { return l.Event == "server_started" }) {
		t.Fatalf("the server stopped before it served, with the lines %+v; the fault must land after the start", res.Stop.Lines)
	}
	wantServerRecovered(t, res)
}

// TestStopCheckReportsAServerThatDoesNotStopAfterAFailedSync runs a server
// with a defect of the WAL that ignores a failed sync of a frame. The fault
// lands, the server does not stop, and the harness ends it with SIGKILL. The
// stop check reports EL-3.
func TestStopCheckReportsAServerThatDoesNotStopAfterAFailedSync(t *testing.T) {
	NeedProcesses(t)
	lives := []serverLife{{load: true, disk: []DiskFault{{Op: DiskSync, File: ".wal", After: 0, Errno: syscall.EIO, Served: true}}, want: "write_failed"}, {}}
	res, _, err := runServerFault(Context(t), t.TempDir(), serverRun{seed: 5, lives: lives, defects: []string{"ignore_failed_fsync"}})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Stop.Killed || !slices.ContainsFunc(res.Violations, func(v history.Violation) bool { return v.Invariant == "EL-3" }) {
		t.Errorf("the run kept the stop %+v and found %v, want a kill and a violation of EL-3", res.Stop, res.Violations)
	}
}

// TestClockJumpsOfAServer makes the clock of the operating system, as a
// server process reads it, jump forward and back through the control
// connection, while the load runs. The leader times of the committed
// entries do not go back (TX-7), and the checks pass.
func TestClockJumpsOfAServer(t *testing.T) {
	const seed = 11
	steps, _ := serverClockPattern(seed, workload.NewTxLoad(seed, sqlmodel.DefaultTenantLayout()), clockPatternAheadAndBack)
	hasForward := slices.ContainsFunc(steps, func(st workload.ClockStep) bool {
		w, ok := st.Kind.(workload.StepWall)
		return ok && w.By > 0
	})
	hasBack := slices.ContainsFunc(steps, func(st workload.ClockStep) bool {
		w, ok := st.Kind.(workload.StepWall)
		return ok && w.By < 0
	})
	if !hasForward || !hasBack {
		t.Fatalf("the plan %+v must contain both forward and backward wall steps", steps)
	}
	res := runServerFaultLives(t, serverRun{seed: seed, lives: []serverLife{{load: true, small: true, clockSteps: steps, clockPattern: true}, {small: true, clockPattern: true}}})
	if res.Scenes[check.SceneClockBack] == 0 {
		t.Errorf("the run counted the scenes %v, want %s > 0", res.Scenes, check.SceneClockBack)
	}
	wantServerRecovered(t, res)
}

// TestTheLifeOfAClockRunThatHoldsTheStepsServesAfterItsOwnEntries runs the
// life of a run of the jumps of the clock of a server that holds the steps
// of the storage engine, and commits entries in it before a read, as the
// loops of the leader do by themselves: the removal of the expired records
// of the idempotency keys, the expiries of the deliveries of consumers, and
// the transitions of the Streams. The entries pass the checkpoint amount of
// the small thresholds several times. A checkpoint waits for a flush step,
// which the hold keeps until SIGTERM. The life serves the read of the
// entries, and stops at SIGTERM.
func TestTheLifeOfAClockRunThatHoldsTheStepsServesAfterItsOwnEntries(t *testing.T) {
	NeedProcesses(t)
	const rows = 8
	life := planServerClockPattern(5, clockPatternAheadAndBack)[1]
	if !life.holdSteps {
		t.Fatalf("the second life of the run of the jumps of the clock is %+v, want a life that holds the steps", life)
	}
	dir := t.TempDir()
	spec := serverSpec{Args: serverArgs(filepath.Join(dir, "data")), SmallThresholds: life.small, HoldSteps: life.holdSteps}
	p, err := startServer(Context(t), dir, "life-0.spec.json", spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	ops := []workload.TxOp{workload.ExecuteTxOp("", history.Step{SQL: "CREATE TABLE wide (k INT64, w STRING, PRIMARY KEY (k))"})}
	for k := range rows {
		ops = append(ops, workload.ExecuteTxOp("", history.Step{SQL: "INSERT INTO wide (k, w) VALUES ($p1, $p2)", Params: []history.Value{history.Int64Value(int64(k)), history.StringValue(strings.Repeat("w", 4<<10))}}))
	}
	ops = append(ops, workload.QueryStepOp("", history.Step{SQL: "SELECT k FROM wide"}))
	rec := &recorder{}
	var loadErr error
	if p.addr != "" {
		loadErr = sendAll(Context(t), p.addr, history.EntryGRPC, authIdentity{}, 0, 0, ops, rec)
	}
	stop, _, err := endServer(p, dir, 0, syscall.SIGTERM)
	if err := errors.Join(loadErr, err); err != nil {
		t.Fatal(err)
	}
	if p.addr == "" || stop.Stopped || stop.Killed {
		t.Fatalf("the server ended with %+v, want a server that served and stopped at SIGTERM", stop)
	}
	done, err := history.Ops(rec.history())
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range done {
		if op.Outcome != history.OK {
			t.Fatalf("the request %+v ended with %s: %s", op.Request, op.Outcome, op.Error)
		}
	}
	if read := done[len(done)-1].Response.Results[0]; len(read.Rows) != rows {
		t.Fatalf("the read returned %d rows, want %d", len(read.Rows), rows)
	}
}

// TestAServerProcessDoesNotHoldTheStepsWithTheSmallThresholds starts a
// server process that would hold the steps of the storage engine with the
// small thresholds. The process does not run the server.
func TestAServerProcessDoesNotHoldTheStepsWithTheSmallThresholds(t *testing.T) {
	NeedProcesses(t)
	dir := t.TempDir()
	spec := serverSpec{Args: serverArgs(filepath.Join(dir, "data")), SmallThresholds: true, HoldSteps: true}
	p, err := startServer(Context(t), dir, "life-0.spec.json", spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = endServer(p, dir, 0, syscall.SIGTERM)
	if p.addr != "" || err == nil || !strings.Contains(err.Error(), "release thresholds") {
		t.Fatalf("the server process served on %q, and ended with %v, want a process that refuses the hold of the steps with the small thresholds", p.addr, err)
	}
}

// TestClockJumpBackInTheSetupOfAServerWithADefect makes the clock of a
// server process jump back after the start of the setup batch, with a defect
// of the leader clock: the leader time goes back with the clock under it.
// The server stops in the setup batch, and the run reports TX-7 instead of
// an error.
func TestClockJumpBackInTheSetupOfAServerWithADefect(t *testing.T) {
	NeedProcesses(t)
	lives := []serverLife{{load: true, small: true, clock: []workload.ClockJump{{At: 1, By: -time.Hour}}}, {small: true}}
	res, _, err := runServerFault(Context(t), t.TempDir(), serverRun{seed: 5, lives: lives, defects: []string{"leader_time_goes_back"}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(res.Violations, func(v history.Violation) bool { return v.Invariant == "TX-7" }) {
		t.Errorf("the run kept the stop %+v and found %v, want a violation of TX-7", res.Stop, res.Violations)
	}
}

// TestCrashPointsOfAServer records the crash scenario on a server of a
// fixed seed, and checks a crash at each boundary of its recording. The
// marks of the history do not go down, and stay within the recording. Each
// crash recovers, and the checks pass. With -crash-record=DIR it only records
// the scenario to DIR. With -crash-scenario=DIR (and optionally
// -crash-part=k/n and -crash-report=FILE) it replays the recorded scenario.
func TestCrashPointsOfAServer(t *testing.T) {
	NeedProcesses(t)
	cfg, err := resolveCrashPointsConfig(*crashRecordFlag, *crashScenarioFlag, *crashPartFlag, *crashReportFlag)
	if err != nil {
		t.Fatal(err)
	}
	const seed = 4
	switch cfg := cfg.(type) {
	case crashRecordConfig:
		sc, stopped, sha, err := recordCrashScenarioToDir(Context(t), cfg.recordDir, seed)
		if err != nil || len(stopped) > 0 {
			t.Fatalf("record the scenario: %v, %v", stopped, err)
		}
		tasks := buildCrashTasks(seed, sc.disk.Ops())
		t.Logf("recorded scenario in %s: sha256=%s ops=%d commits=%d tasks=%d", cfg.recordDir, sha, len(sc.disk.Ops()), len(sc.commits), len(tasks))
		return
	case crashReplayConfig:
		root := os.Getenv("OSMIA_HARNESS_KEEP")
		if root == "" {
			root = filepath.Join(os.TempDir(), "osmia-harness")
		}
		res, sha, total, checked, err := replayServerCrashPart(Context(t), root, cfg.scenarioDir, cfg.part, 4)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range res.Violations {
			t.Error(v)
		}
		t.Logf("replayed part %s (cpu=%d) of %s: checked %d of %d tasks", cfg.part.normalized(), runtime.GOMAXPROCS(0), sha, checked, total)
		if cfg.reportPath != "" {
			if err := writeCrashPartReport(cfg.reportPath, cfg.part, runtime.GOMAXPROCS(0), sha, total, checked); err != nil {
				t.Fatal(err)
			}
		}
		return
	case crashDefaultConfig:
		sc, stopped, err := recordServerScenario(Context(t), t.TempDir(), seed, nil)
		if err != nil || len(stopped) > 0 {
			t.Fatalf("record the scenario: %v, %v", stopped, err)
		}
		if err := validateScenarioMarks(sc); err != nil {
			t.Fatal(err)
		}
		res, points, err := runServerCrashPoints(Context(t), t.TempDir(), seed, 4, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range res.Violations {
			t.Error(v)
		}
		// The run records the scenario again. The workers of the load can
		// reach the server in another order, so the recording can have another
		// length.
		if points < len(sc.commits) {
			t.Errorf("the run checked %d crash points, want at least one for each of the %d committed entries", points, len(sc.commits))
		}
	default:
		t.Fatalf("unexpected crash points config type %T", cfg)
	}
}

// TestCrashPointsMerge merges the JSON summaries written by every shard of a
// sharded server crash replay in -crash-merge, checking that every shard shares
// one recording_sha256 and total_tasks, has no missing or duplicate part, and
// sums checked_tasks to total_tasks for each -cpu cohort.
func TestCrashPointsMerge(t *testing.T) {
	if *crashMergeFlag == "" {
		t.Skip("the crash points merge runs only with the flag -crash-merge")
	}
	cohorts, sha, total, err := mergeCrashPartReports(*crashMergeFlag)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("merged crash scenario %s: total_tasks=%d cohorts=%+v", sha, total, cohorts)
}

// commitWithoutFsyncServerCrashRun is the server crash point configuration for
// verifying that the harness reports TX-1 under commit_without_fsync. It keeps
// the default segment and checkpoint thresholds so post-setup commits stay in
// one WAL segment until shutdown, instead of rotating unsynced segments whose
// synced successor headers fail CommitLog.Open before the TX-1 checks run.
var commitWithoutFsyncServerCrashRun = serverCrashRun{
	seed:            4,
	parallel:        4,
	smallThresholds: false,
	defects:         []string{"commit_without_fsync"},
}

// TestCommitWithoutFsyncServerCrashPointsLoseUnsyncedReportTheLostCommits
// verifies that the commit_without_fsync crash scenario keeps post-setup
// commits in one WAL segment for the entire load, so LoseUnsynced crashes
// during the load never fail CommitLog.Open with a segment-header mismatch.
// Each such crash either reaches the check of TX-1, or leaves a shard whose
// state is past the end of its WAL: the shard made its Table / State layer
// durable with entries that the WAL lost, which only the defect does, and
// its start stops with data_corrupted. The crash at the end of the load
// reports one of the two.
func TestCommitWithoutFsyncServerCrashPointsLoseUnsyncedReportTheLostCommits(t *testing.T) {
	NeedProcesses(t)
	run := commitWithoutFsyncServerCrashRun
	sc, stopped, err := recordServerScenarioWith(Context(t), t.TempDir(), run.seed, run.smallThresholds, run.defects)
	if err != nil || len(stopped) > 0 {
		t.Fatalf("record the scenario: %v, %v", stopped, err)
	}
	hist := sc.rec.history()
	plan := crashTxLoad(run.seed)
	setupWorker := len(plan.Workers)
	setupEnd := -1
	for i, ev := range hist {
		if ev.Worker == setupWorker {
			setupEnd = sc.rec.marks[i]
		}
	}
	if setupEnd < 0 {
		t.Fatal("the scenario recorded no setup event")
	}
	loadEnd := sc.rec.marks[len(sc.rec.marks)-1]
	ops := sc.disk.Ops()
	for i := setupEnd; i < loadEnd; i++ {
		op := ops[i]
		if (op.Kind == vfs.OpCreate || op.Kind == vfs.OpRename) && (strings.Contains(op.Path, walSuffix) || strings.Contains(op.NewPath, walSuffix)) {
			t.Errorf("WAL segment rotated during load at op %d (%s), which leaves unsynced frames behind a synced successor header", i, op)
		}
	}
	lose := crashFate{name: "lose what is not durable", crash: func() vfs.Crash { return vfs.LoseUnsynced }}
	pastTheWAL := func(v history.Violation) bool {
		return v.Check == history.CheckNameStop && strings.Contains(v.Message, "past the end of its WAL") && strings.Contains(v.Message, "data_corrupted")
	}
	crasher := sc.disk.NewCrasher()
	for b := setupEnd; b <= loadEnd; b++ {
		vs, _, err := checkServerCrash(Context(t), sc, crasher, b, lose)
		if err != nil {
			t.Fatalf("check crash at boundary %d: %v", b, err)
		}
		for _, v := range vs {
			if v.Check == history.CheckNameStop && !pastTheWAL(v) {
				t.Fatalf("LoseUnsynced crash at boundary %d stopped before TX-1 checks: %s", b, v)
			}
		}
	}
	vs, _, err := checkServerCrash(Context(t), sc, crasher, loadEnd, lose)
	if err != nil {
		t.Fatalf("check crash at load end boundary %d: %v", loadEnd, err)
	}
	if !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "TX-1" || pastTheWAL(v) }) {
		t.Errorf("LoseUnsynced crash at load end boundary %d reported %v, want TX-1, or a stop with data_corrupted of a state past the end of the WAL", loadEnd, vs)
	}
}

// TestTheStopOfALifeWithAChangedFileIsTerminatedOnlyWhenSIGTERMBeganIt runs
// a life with a changed file whose server reads every table, and then stops
// by itself with data_corrupted at a point that a hook of the server process
// fixes. In the stop that SIGTERM began, the server writes the line of
// server_stopping, and then stops on the changed file: the harness takes the
// stop as a stop that SIGTERM began (Stop.Terminated), and the stop check
// passes. Before SIGTERM, a server with a defect writes the line of
// server_stopping in its stop by itself: the process exited before the
// harness sent SIGTERM, so the stop is not Terminated, and the stop check
// reports EL-3.
func TestTheStopOfALifeWithAChangedFileIsTerminatedOnlyWhenSIGTERMBeganIt(t *testing.T) {
	NeedProcesses(t)
	const file = "1.data"
	run := func(t *testing.T, s *selfStop, defects ...string) check.Stop {
		t.Helper()
		l, err := newServerLives(serverRun{seed: 5, defects: defects}, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := l.life(Context(t), 0, serverLife{load: true}); err != nil {
			t.Fatal(err)
		}
		// The harness changes no bit of a file here: the hook of the
		// server process stands for the step that reads the changed bit.
		stop, _, _, err := l.life(Context(t), 1, serverLife{engineFlip: &Flip{}, selfStop: s})
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := answeredAll(l.rec.history(), 1); err != nil || !ok {
			t.Fatalf("the server answered every read of the life: %v (%v), want true", ok, err)
		}
		var got []string
		for _, line := range stop.Lines {
			got = append(got, line.Event)
		}
		want := []string{"server_started", "server_stopping", "data_corrupted"}
		if !stop.Stopped || stop.ExitCode != 1 || !slices.Equal(got, want) || !strings.Contains(stop.Lines[2].Text, file) {
			t.Fatalf("the life ended with the stop %+v and the events %v, want a stop with the exit code 1 and the events %v, and the file %s in the last line", stop, got, want, file)
		}
		// runServerRun expects data_corrupted for a life with a changed
		// file that stopped.
		stop.Want = "data_corrupted"
		return stop
	}
	t.Run("in the stop that SIGTERM began", func(t *testing.T) {
		stop := run(t, &selfStop{file: file, inTerm: true})
		if !stop.Terminated {
			t.Errorf("the stop %+v is not Terminated, want a stop that SIGTERM began", stop)
		}
		if vs := check.CheckStop(stop, nil); len(vs) != 0 {
			t.Errorf("the stop check reported %v, want no violation", vs)
		}
	})
	t.Run("before SIGTERM, with the line of server_stopping of a defect", func(t *testing.T) {
		stop := run(t, &selfStop{file: file}, "halt_writes_stopping")
		if stop.Terminated {
			t.Errorf("the stop %+v is Terminated, want a stop by itself before SIGTERM", stop)
		}
		if vs := check.CheckStop(stop, nil); len(vs) != 1 || vs[0].Invariant != "EL-3" {
			t.Errorf("the stop check reported %v, want one violation of EL-3", vs)
		}
	})
}
