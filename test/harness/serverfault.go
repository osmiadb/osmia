package harness

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// A run of a fault on a server is a run on a server whose lives inject one
// fault into the server process. The seed of the run decides the load and
// the point of the fault:
//
//   - a kill with SIGKILL: at a time from the start of the load, or at an
//     event of the history, which the harness sends; or at the sync of a
//     WAL frame, which is in the middle of a commit, or at an operation of a
//     checkpoint (test-only build), where the server process kills itself;
//   - a write or a sync that fails (test-only build);
//   - a changed bit of a committed WAL frame, or a read with an I/O error
//     (the read needs the test-only build);
//   - jumps of the clock of the operating system, as the server reads it,
//     through the control connection (test-only build);
//   - cuts of the connections of clients: in the middle of a request, or
//     after a Transaction sent CommitTx. A life with cuts makes a filler
//     Transaction cut after the workers when no request of the workers did,
//     so that the cut lands in every run of the seed.
//
// The first life runs the setup and the workers of the load. A life with a
// kill or with a fault of the disk then sends more batches, one at a time,
// each of which inserts only its marker, until the fault lands: until the
// harness sent SIGKILL, until the server process killed itself or made an
// operation of its disk fail, or until the process exits. So the fault
// lands in every run of the seed, also when the load ends before the point
// of the fault. The last life starts the server again, reads every table of
// the load, and SIGTERM stops it. The harness then checks the run as a run
// on a server: each stop with CheckStop, the history with
// CheckTransactions, the replay, the state, and the leader times.
//
// In the test-only build, in about one run in longBatchesOneIn, which the
// seed chooses, the batches of the life with the load count as long, through
// a clock fault: a batch that keeps conflicting then fails with
// TX_CONFLICT, and does not run alone. The harness counts the scenes of the
// batches from the history and from the trace of the disk of each life, and
// reads the scenes of the test-only build that a server process counted
// when the process ends without a kill.

// serverRun is a run on a server.
type serverRun struct {
	seed  Seed
	lives []serverLife
	// defects names the defect switches of the test-only build that each
	// server process turns on.
	defects []string
	// serial runs the serial run after the last life.
	serial   bool
	authSeed opt.Val[uint64]
	// historyWindow and historyPoolCap, when positive, override
	// CommitHistory's retention window and Pool byte cap in each child server
	// process.
	historyWindow  time.Duration
	historyPoolCap int64
	// noStraddles removes the interactive Transactions of the load that stay
	// open across other requests (withoutStraddles), so a short history
	// retention does not abort Transactions that the checks expect to commit.
	noStraddles bool
	// waits makes the load wait for the max_age of a Stream, when the seed
	// gives it such requests (txLoad.withAged).
	waits bool
	// includeTTL enables TTLCreateSteps and the TTLPlan worker in the load
	// so selected runs exercise table TTL without waking tablettl workers in
	// unrelated fault and crash-point runs.
	includeTTL bool
	// lateExit makes the lives see the exit of a server process only when
	// they wait for it, as when the harness reaps a killed process after the
	// workers of the load end. Tests set it to fix that order.
	lateExit bool
	// script, when it is not nil, gives the requests of the life with the
	// load in place of the workers of the load: after the setup of the
	// load, one worker sends them one after the other, and no worker of
	// the Consumers runs. It gets the load and its planner, which gives
	// the next markers. Tests set it to aim a run at one path.
	script func(l workload.TxLoad, p *workload.Planner) []workload.TxOp
	// drive, when it is not nil, runs in the life with the load after the
	// requests of script. Tests set it to take the deliveries of a
	// Consumer, settle them, and move the clock of the server one step at a
	// time.
	drive func(ctx context.Context, s scriptServer) error
	// reads, when it is not nil, gives more requests that each life without
	// load sends after the reads of every table of the load.
	reads func() []workload.TxOp
	// restart, when it is not nil, runs at the start of each life without
	// load that serves and expects no stop, before the reads of every table
	// of the load. It gets the number of the life.
	restart func(ctx context.Context, s scriptServer, life int) error
}

// scriptServer is the server of the life with the load of a run with a
// script, as serverRun.drive gets it: its address, its control connection,
// or nil, the recorder of the run, and the worker of the history after the
// driver, for a worker of the Consumers.
type scriptServer struct {
	dir    string
	addr   string
	auth   authIdentity
	layout sqlmodel.TenantLayout
	ctl    *control
	rec    *recorder
	worker int
	// kill ends the server process with SIGKILL. jumped counts a jump of
	// the clock of the server that the drive made, as a clock fault of the
	// run, and setClock moves the OS clock through the harness helper so the
	// life is recorded as having moved the wall clock alone before Set is
	// sent. scenes holds the scenes that the drive counts. lightOps runs
	// light stats/causal settle-emit traffic, and probe runs the post-drain
	// system.queries leak probe against the live server before a kill.
	kill     func() error
	jumped   func()
	setClock func(time.Time) (controlResponse, error)
	scenes   check.Scenes
	lightOps func(context.Context) error
	probe    func(context.Context) error
	// violate notes a violation that the drive found, as the checks of the
	// run do.
	violate func(history.Violation)
}

// serverLife is one life of a run on a server.
type serverLife struct {
	// load says that the life runs the setup and the workers of the load.
	// Only the first life has it. A life without load reads every table of
	// the load, unless it expects a stop.
	load bool
	// small turns on the small thresholds of the test-only build, with
	// which the server makes checkpoints while the load runs.
	small bool
	// kill is the point at which SIGKILL ends a life with load, or nil.
	kill *serverKill
	// disk holds the faults of the disk of the server. They need the
	// test-only build.
	disk []DiskFault
	// flip changes one bit of a WAL frame that the first life wrote, before
	// the life starts. restore changes the bit back after the life, as an
	// operator who repairs the disk does.
	flip    *Flip
	restore bool
	// clock holds the jumps of the clock of the operating system, as the
	// server of a life with load reads it. A jump runs after the event of
	// the history with its number. They need the test-only build.
	clock []workload.ClockJump
	// clockSteps holds planned wall-set and monotonic+wall advance steps of a
	// clock fault pattern. When non-empty, they run after any clock jumps at
	// the matching history event count.
	clockSteps []workload.ClockStep
	// clockPattern marks a life running one of the four clock fault patterns
	// so idempotency delegates second-run expiry checks to clockcheck.
	clockPattern bool
	// bootClock optionally pins the OS clock before the server opens its
	// storage (clockAt or clockAtOffset). Nil leaves the OS clock unpinned.
	bootClock bootClock
	// want is the event of the case where the server stops in this life,
	// or "" when the life must end without a stop.
	want string
	// engineFlip changes one bit of a committed file of the storage engine
	// of the Table / State layer before the life starts. Then the life
	// stops with data_corrupted, when it read the bit, or ends without a
	// stop, and reads what the life before it read. When its reads do not
	// read the bit, the stop that SIGTERM begins can read it, and stop with
	// data_corrupted: an entry that the server commits by itself, such as
	// one that makes a scheduled event visible, makes the checkpoint of that
	// stop write the shard of the file, and a step after that write, such as
	// a merge, can read the file. It needs restore. A write of the life can
	// merge the file into other files, and remove it.
	engineFlip *Flip
	// flipValue makes engineFlip change a bit of the value of the row of
	// flipTable, instead of a bit of any data file.
	flipValue bool
	// streamFlip changes one bit of a segment file of the Stream Store before
	// the life starts. streamReadFlip changes one ASCII payload bit of a live
	// event in globalKeepStream after the server starts, exercising ReadPosition
	// checksum verification. Both need restore.
	streamFlip     *Flip
	streamReadFlip *Flip
	// cpartFlip changes one bit of a .cpart file of the Columnar Store of a
	// shard before the life starts, in a chunk of its rows. The life then
	// sends cpartTrigger, after which the shard rewrites the file of
	// clGlob, which reads each of its chunks, and waits for a stop before
	// it reads every table. It needs restore.
	cpartFlip *Flip
	// compactLoad uses newCrashTxLoad instead of the full txLoad so store
	// fault lives stay fast and deterministic. compactStream drives the c_work
	// consumer to ACK 2 of 3 deliveries on segment 0 and trigger <50%
	// compaction. streamSeed emits a unique payload event into globalKeepStream
	// after the workers finish.
	compactLoad   bool
	eventCompact  bool
	compactStream bool
	streamSeed    bool
	// holdSteps makes each step of the storage engine of the life wait
	// until SIGTERM. It needs the test-only build, and a life without the
	// small thresholds (serverSpec.HoldSteps).
	holdSteps bool
	// control opens the testport control socket for this life even when no
	// clock jump, long batch, or hold flag is set (for example FaultDiskFull).
	control bool
	// cut is the kind of the cuts of the connections of the clients of a
	// life with load: cutNone, cutInRequest, or cutAfterCommit.
	cut int
	// sqlCLIPagination runs non-interactive osmia sql --page-size extraction
	// after finalReads in a read-only life. When sqlCLIClockAdvance is also
	// true (test-only build), it advances the server OS clock past the 5-minute
	// SNAPSHOT_EXPIRED limit between pages.
	sqlCLIPagination   bool
	sqlCLIClockAdvance bool
	// dlqCLI runs osmia dlq redrive after the reads of a life without load,
	// with an interrupt after its first chunk, and again (dlqcli.go).
	dlqCLI bool
	// sqlSkipCLI runs osmia sql with statements with ON ROW ERROR SKIP
	// after the reads of a life without load (sqlskipcli.go).
	sqlSkipCLI bool
	// quiesce passes --quiesce on server startup for this life.
	quiesce bool
	// selfStop makes the server of a life with a changed file stop by
	// itself, through a hook of the server process, at a point that fixes
	// the order of the stop and SIGTERM. Tests set it. It needs the
	// test-only build.
	selfStop *selfStop
}

// selfStop is a stop of a server by itself with data_corrupted for a read
// of the data file file, which a hook of the server process makes, as a
// step of the storage engine that reads a changed bit of the file does.
// Without inTerm, the harness asks for the stop after the reads of the life,
// and waits for the exit of the process before it sends SIGTERM. With
// inTerm, the process stops right after its line of server_stopping, in the
// stop that SIGTERM began. The life holds that stop where the server waits
// for the removal of the expired records of the idempotency keys, so the
// server does not end the stop first.
type selfStop struct {
	file   string
	inTerm bool
}

// serverKill is the point at which SIGKILL ends a server process. Exactly
// one of the fields is not zero.
type serverKill struct {
	// After is the time from the start of the load to the kill, and Events
	// the number of events of the history at the kill. The harness sends
	// the signal.
	After  time.Duration
	Events int
	// FrameSync is the number of the WAL frame, from 1, at the start of
	// whose sync the server process kills itself, and Checkpoint the number
	// of the operation of a checkpoint, from 1.
	FrameSync  int
	Checkpoint int
}

// runServerFault runs the lives of run in a new directory under root, checks
// the record of the run, and returns it, and the number of times that it
// injected its fault: 1 or 0. A run that finds a violation keeps its record,
// the data directory of the server, and the output of each life in its
// directory. Result.Kept names that directory.
//
// runServerFault returns an error when it cannot run the lives or check
// them, which is a defect in the harness or in its environment. Then it also
// keeps the directory of the run, and the error names it.
func runServerFault(ctx context.Context, root string, run serverRun) (*Result, int, error) {
	if err := checkDefects(run.defects); err != nil {
		return nil, 0, err
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, 0, fmt.Errorf("make the directory of the runs: %w", err)
	}
	dir, err := os.MkdirTemp(root, fmt.Sprintf("%s-fault-seed-%s-", ServerLogLayer, run.seed))
	if err != nil {
		return nil, 0, fmt.Errorf("make the directory of the run: %w", err)
	}
	res := &Result{Seed: run.seed, LogLayer: ServerLogLayer}
	jumps, err := runServerRun(ctx, run, dir, res)
	if err != nil {
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return nil, 0, fmt.Errorf("run the seed %s on a server, kept in %s: %w", run.seed, dir, err)
	}
	injected := res.Killed + jumps
	for _, name := range []string{check.SceneStopOnFailedSync, check.SceneStopOnWriteError, check.SceneStopOnChecksum, check.SceneStopOnReadError, check.SceneEngineByteChanged, SceneStreamByteChanged, SceneCpartByteChanged, check.SceneCutInRequest, check.SceneCutAfterCommit} {
		injected += int(res.Scenes[name])
	}
	if len(res.Violations) == 0 {
		if err := os.RemoveAll(dir); err != nil {
			return nil, 0, fmt.Errorf("remove the directory of the run: %w", err)
		}
		return res, min(1, injected), nil
	}
	res.Kept = dir
	if err := res.Keep(dir); err != nil {
		return nil, 0, fmt.Errorf("keep the run of the seed %s in %s: %w", run.seed, dir, err)
	}
	return res, min(1, injected), nil
}

// serverLives runs the lives of a run on a server.
type serverLives struct {
	run          serverRun
	dir, dataDir string
	plan         workload.TxLoad
	rec          *recorder
	auth         authIdentity
	layout       sqlmodel.TenantLayout
	// fillers is the number of the batches that the lives sent after the
	// workers of the load.
	fillers int
	// killErr is the error of a kill at an event of the history. rec.mu
	// guards it.
	killErr error
	// long says that the batches of the life with the load count as long,
	// so that a batch that keeps conflicting fails with TX_CONFLICT, and
	// does not run alone.
	long bool
	// scenes holds the scenes counted directly by harness drives and CLI
	// helpers; lifeScenes holds monotonic per-life child scene snapshots so
	// counts survive SIGKILL without double-counting on clean exit.
	scenes      check.Scenes
	lifeScenes  lifeSceneSnapshots
	drainProbes []drainedProbeRef
	// cliViolations holds violations reported by osmia sql pagination runs.
	cliViolations []history.Violation
	// logLines holds every log line written by every server life for EL-1 checks.
	logLines []check.LogLine
	// killed says that a kill ended the life before.
	killed     bool
	lifeKilled atomic.Bool
	// liveChanged holds an in-life file bit-flip applied after server_started.
	liveChanged *engineChange
	// driveJumps is the number of the jumps of the clock that the drive of
	// the run made, and driveViolations the violations that the drive or the
	// restart of the run found.
	driveJumps      int
	driveViolations []history.Violation
	// clockMu guards wallClockMovedFromLife (earliest life index in which the
	// harness called OsClock Set on the server process), wallClockBackLives
	// (every life index in which the wall clock stepped backward),
	// clockPatternLives, and per-life clock timelines for clockcheck.
	clockMu                sync.Mutex
	wallClockMovedFromLife opt.Val[int]
	wallClockBackLives     map[int]bool
	clockPatternLives      map[int]bool
	lifeClocks             []workload.LifeClock
}

func (l *serverLives) ensureLifeClockLocked(lifeIdx int) *workload.LifeClock {
	if lifeIdx >= len(l.lifeClocks) {
		grown := make([]workload.LifeClock, lifeIdx+1)
		copy(grown, l.lifeClocks)
		for idx := len(l.lifeClocks); idx <= lifeIdx; idx++ {
			grown[idx].Life = idx
		}
		l.lifeClocks = grown
	}
	return &l.lifeClocks[lifeIdx]
}

// bootClock is a sealed boot-time clock pin for a serverLife.
type bootClock interface {
	isBootClock()
}

// clockAt pins the OS clock at boot to the absolute time at.
type clockAt struct{ at time.Time }

// clockAtOffset pins the OS clock at boot to realNow + offset.
type clockAtOffset struct{ offset time.Duration }

func (clockAt) isBootClock()       {}
func (clockAtOffset) isBootClock() {}

func resolveBootClock(bc bootClock, now time.Time) opt.Val[time.Time] {
	switch c := bc.(type) {
	case nil:
		return opt.None[time.Time]()
	case clockAt:
		return opt.Some(c.at)
	case clockAtOffset:
		return opt.Some(now.Add(c.offset))
	default:
		panic(fmt.Sprintf("unknown bootClock %T", bc))
	}
}

func uptimeFileExists(dataDir string) (bool, error) {
	_, err := os.Stat(filepath.Join(dataDir, "uptime"))
	if err == nil {
		return true, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return false, fmt.Errorf("stat uptime file in %s: %w", dataDir, err)
}

func (l *serverLives) readLifeEndLSNs(ctx context.Context) (_ workload.LifeEndLSNs, err error) {
	tmpDir, err := os.MkdirTemp(l.dir, "life-end-wal-*")
	if err != nil {
		return workload.LifeEndLSNs{}, fmt.Errorf("create temp directory for life end LSNs: %w", err)
	}
	defer func() {
		if rerr := os.RemoveAll(tmpDir); rerr != nil {
			err = errors.Join(err, fmt.Errorf("remove temp directory %s for life end LSNs: %w", tmpDir, rerr))
		}
	}()
	// Copy active walDir before removedWALDir so sealed immutable segments win
	// if a segment name appears in both directories.
	for _, from := range []string{filepath.Join(l.dataDir, serverWALDir), filepath.Join(l.dir, removedWALDir)} {
		if err := copySegments(from, tmpDir); err != nil {
			return workload.LifeEndLSNs{}, fmt.Errorf("copy WAL segments from %s for life end LSNs: %w", from, err)
		}
	}
	entries, err := os.ReadDir(tmpDir)
	if err != nil {
		return workload.LifeEndLSNs{}, fmt.Errorf("list copied WAL segments for life end LSNs: %w", err)
	}
	hasWAL := false
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), walSuffix) && e.Type().IsRegular() {
			hasWAL = true
			break
		}
	}
	if !hasWAL {
		return workload.LifeEndLSNs{ByShard: map[ids.ShardID]logentry.LSN{}}, nil
	}
	frames, err := scanCopiedCommitLogFrames(ctx, tmpDir)
	if err != nil {
		return workload.LifeEndLSNs{}, fmt.Errorf("scan WAL frames for life end LSNs: %w", err)
	}
	endLSN := map[ids.ShardID]logentry.LSN{}
	for _, fe := range frames {
		sid := ids.ShardID(fe.ShardID)
		if fe.LSN > endLSN[sid] {
			endLSN[sid] = fe.LSN
		}
	}
	return workload.LifeEndLSNs{ByShard: endLSN}, nil
}

// startLifeClock records the start of life lifeIdx and returns its monotonic
// start. It reads the monotonic time before the wall time, so that the
// monotonic span of the life covers its wall span.
func (l *serverLives) startLifeClock(lifeIdx int, clk clock.Clock, uptimePresent, clockPattern bool) clock.Mono {
	monoStart := clk.MonoNow()
	wallStart := clk.WallNow().Time()
	l.clockMu.Lock()
	lc := l.ensureLifeClockLocked(lifeIdx)
	lc.Life = lifeIdx
	lc.WallStart = wallStart
	lc.UptimeFilePresent = uptimePresent
	lc.ClockPattern = clockPattern
	if clockPattern {
		if l.clockPatternLives == nil {
			l.clockPatternLives = map[int]bool{}
		}
		l.clockPatternLives[lifeIdx] = true
	}
	l.clockMu.Unlock()
	return monoStart
}

func (l *serverLives) recordInitClockSet(lifeIdx int, target time.Time) {
	l.clockMu.Lock()
	lc := l.ensureLifeClockLocked(lifeIdx)
	lc.Moves = append(lc.Moves, workload.ClockMove{
		Kind:         workload.ClockSet{Target: target},
		BeforeEvents: 0,
		AfterEvents:  opt.Some(0),
		BeforeMono:   0,
		AfterMono:    0,
		WallAfter:    opt.Some(target),
	})
	l.clockMu.Unlock()
}

func (l *serverLives) finishLifeClock(lifeIdx int, wallEnd time.Time, monoElapsed time.Duration, afterEv int, endLSN opt.Val[workload.LifeEndLSNs]) {
	l.clockMu.Lock()
	lc := l.ensureLifeClockLocked(lifeIdx)
	lc.WallEnd = wallEnd
	lc.MonoElapsed = monoElapsed
	lc.EndLSN = endLSN
	for j := range lc.Moves {
		if !lc.Moves[j].AfterEvents.IsSome() {
			lc.Moves[j].AfterEvents = opt.Some(afterEv)
			lc.Moves[j].AfterMono = monoElapsed
		}
	}
	l.clockMu.Unlock()
}

type lifeClockHook struct {
	lives   *serverLives
	lifeIdx int
}

func (h lifeClockHook) begin(req controlRequest) opt.Val[int] {
	var kind workload.ClockMoveKind
	switch {
	case req.Set != "":
		t, err := time.Parse(time.RFC3339Nano, req.Set)
		if err != nil {
			return opt.None[int]()
		}
		kind = workload.ClockSet{Target: t}
		h.lives.recordWallClockMoved(h.lifeIdx)
	case req.Advance != "":
		d, err := time.ParseDuration(req.Advance)
		if err != nil || d <= 0 {
			return opt.None[int]()
		}
		kind = workload.ClockAdvance{By: d}
	default:
		return opt.None[int]()
	}
	beforeEv := h.lives.rec.eventCountAtomic()
	beforeMono := h.lives.rec.lifeElapsedMono()
	h.lives.clockMu.Lock()
	lc := h.lives.ensureLifeClockLocked(h.lifeIdx)
	id := len(lc.Moves)
	lc.Moves = append(lc.Moves, workload.ClockMove{
		Kind:         kind,
		BeforeEvents: beforeEv,
		BeforeMono:   beforeMono,
		AfterMono:    beforeMono,
	})
	h.lives.clockMu.Unlock()
	return opt.Some(id)
}

func (h lifeClockHook) finish(id int, res controlResponse, ok bool) {
	afterEv := h.lives.rec.eventCountAtomic()
	afterMono := h.lives.rec.lifeElapsedMono()
	h.lives.clockMu.Lock()
	lc := h.lives.ensureLifeClockLocked(h.lifeIdx)
	if id >= 0 && id < len(lc.Moves) {
		lc.Moves[id].AfterEvents = opt.Some(afterEv)
		lc.Moves[id].AfterMono = afterMono
		if ok && res.Now != "" {
			if t, err := time.Parse(time.RFC3339Nano, res.Now); err == nil {
				lc.Moves[id].WallAfter = opt.Some(t)
			}
		}
	}
	h.lives.clockMu.Unlock()
}

// recordWallClockMoved records lifeIdx as a life in which OsClock Set stopped
// the wall clock while the monotonic clock kept advancing.
func (l *serverLives) recordWallClockMoved(lifeIdx int) {
	l.clockMu.Lock()
	if cur, ok := l.wallClockMovedFromLife.Get(); !ok || lifeIdx < cur {
		l.wallClockMovedFromLife = opt.Some(lifeIdx)
	}
	l.clockMu.Unlock()
}

// recordWallClockBack records lifeIdx as a life in which the wall clock
// stepped backward.
func (l *serverLives) recordWallClockBack(lifeIdx int) {
	l.clockMu.Lock()
	if l.wallClockBackLives == nil {
		l.wallClockBackLives = map[int]bool{}
	}
	l.wallClockBackLives[lifeIdx] = true
	l.clockMu.Unlock()
}

// setOsClock records lifeIdx in wallClockMovedFromLife before sending
// OsClock Set so a crash between Set and its reply is covered.
func (l *serverLives) setOsClock(lifeIdx int, ctl *control, at time.Time) (controlResponse, error) {
	l.recordWallClockMoved(lifeIdx)
	return ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Set: at.UTC().Format(time.RFC3339Nano)})
}

// life runs life i. It returns how the server ended, the trace of its
// disk, and the number of the jumps of the clock that it made.
func (l *serverLives) life(ctx context.Context, i int, life serverLife) (_ check.Stop, _ []traceLine, jumps int, err error) {
	tracePath := filepath.Join(l.dir, fmt.Sprintf("life-%d.trace", i))
	injected := filepath.Join(l.dir, fmt.Sprintf("life-%d.injected", i))
	scenes := filepath.Join(l.dir, fmt.Sprintf("life-%d.scenes", i))
	args := serverArgs(l.dataDir)
	if l.run.authSeed.IsSome() {
		args = append(args, "--auth")
	}
	if life.quiesce {
		args = append(args, "--quiesce")
	}
	spec := serverSpec{
		Args: args, KeepWAL: filepath.Join(l.dir, removedWALDir), SmallThresholds: life.small, HoldSteps: life.holdSteps, AuthBootstrapSeed: l.run.authSeed,
		Defects: l.run.defects, Disk: life.disk, Injected: injected, Trace: tracePath, Scenes: scenes,
		HistoryWindow: l.run.historyWindow, HistoryPoolCap: l.run.historyPoolCap,
	}
	if k := life.kill; k != nil {
		spec.KillFrameSync, spec.KillCheckpoint = k.FrameSync, k.Checkpoint
	}
	stopInTerm := false
	if s := life.selfStop; s != nil {
		if !testport.Enabled {
			return check.Stop{}, nil, 0, errors.New("a stop of a server by itself through the hook of the server process needs the test-only build; run the tests with -tags osmiatest")
		}
		spec.SelfStop, spec.SelfStopInTerm, stopInTerm = s.file, s.inTerm, s.inTerm
	}
	long := life.load && l.long
	cliAdvance := life.sqlCLIPagination && life.sqlCLIClockAdvance && testport.Enabled
	// The reads of a life after a kill end with the batches of promoteOps.
	// The pass of the transitions runs at the start of the leader and at
	// the time of each scheduled event, so it would make the events that
	// the kill left scheduled visible before those batches. The life holds
	// the pass back from them, so that the batches make them visible.
	holdPromotions := l.killed && !life.load && testport.Enabled
	var ctl *controlSocket
	var initReqs []controlRequest
	clk := clock.Real{}
	pinTime, hasPin := resolveBootClock(life.bootClock, clk.WallNow().Time()).Get()
	hasClock := len(life.clock) > 0 || len(life.clockSteps) > 0
	if hasClock || long || cliAdvance || hasPin || stopInTerm || holdPromotions || life.control {
		if ctl, err = listenControl(); err != nil {
			return check.Stop{}, nil, 0, err
		}
		defer func() { err = errors.Join(err, ctl.close()) }()
	}
	uptimePresent, err := uptimeFileExists(l.dataDir)
	if err != nil {
		return check.Stop{}, nil, 0, err
	}
	monoStart := l.startLifeClock(i, clk, uptimePresent, life.clockPattern)
	l.rec.startLife(i, clk, monoStart)
	if hasPin {
		l.recordWallClockMoved(i)
		l.recordInitClockSet(i, pinTime)
		initReqs = append(initReqs, controlRequest{Op: "clock", Name: testport.OsClock, Set: pinTime.UTC().Format(time.RFC3339Nano)})
	}
	if cliAdvance || stopInTerm {
		initReqs = append(initReqs, controlRequest{Op: "fault", Kind: "clock", Name: testport.IdempotencyRemovalTurn, On: true})
	}
	if holdPromotions {
		initReqs = append(initReqs, controlRequest{Op: "fault", Kind: "clock", Name: testport.PromotionHold, On: true})
	}
	p, err := startServer(ctx, l.dir, fmt.Sprintf("life-%d.spec.json", i), spec, ctl, initReqs...)
	if err != nil {
		l.finishLifeClock(i, clk.WallNow().Time(), max(0, clk.MonoNow().Sub(monoStart)), l.rec.eventCountAtomic(), opt.None[workload.LifeEndLSNs]())
		return check.Stop{}, nil, 0, err
	}
	if p.control != nil {
		p.control.setClockHook(lifeClockHook{lives: l, lifeIdx: i})
	}
	var (
		loadErr    error
		terminated bool
	)
	l.lifeKilled.Store(false)
	if hasPin && p.addr != "" {
		// The server served with its clock stopped at pinTime: a jump of
		// its clock.
		jumps = 1
	}
	switch {
	case p.addr == "":
		// The server stopped, or a kill ended it, before it served.
	case life.load:
		// The request fails only when the server process ended before it,
		// and the stop check then reports a server that stopped.
		if long {
			if _, err := p.control.do(controlRequest{Op: "fault", Kind: "clock", Name: faultShortBatchLimit, On: true}); err != nil && !p.waitExit(stopWait) {
				loadErr = err
			}
		}
		if loadErr == nil {
			jumps, loadErr = l.load(ctx, i, p, life, injected)
		}
	case life.want == "":
		if life.streamReadFlip != nil {
			c, ferr := flipStreamValue(filepath.Join(l.dataDir, serverShardsDir), *life.streamReadFlip)
			if ferr != nil {
				loadErr = fmt.Errorf("change a bit of an event payload in a stream segment during life %d: %w", i, ferr)
			} else {
				l.liveChanged = &c
			}
		}
		if l.run.restart != nil {
			loadErr = l.run.restart(ctx, l.newScriptServer(i, p), i)
		}
		reads := l.reads(i)
		if loadErr == nil && life.cpartFlip != nil {
			// The trigger writes the marker table, so the life does not read
			// it: the check of the changed file compares the reads of the
			// life with those of the life before it.
			loadErr = sendAll(ctx, p.addr, history.EntryHTTPJSON, l.auth, i, l.driver(), []workload.TxOp{cpartTrigger(i)}, l.rec)
			reads = slices.DeleteFunc(reads, func(op workload.TxOp) bool { return op.Steps()[0].SQL == workload.SelectAll(workload.MarkerTable).SQL })
			if loadErr == nil && p.waitExit(cpartStopWait) {
				reads = nil
			}
		}
		if loadErr == nil && life.eventCompact {
			loadErr = sendAll(ctx, p.addr, history.EntryGRPC, l.auth, i, l.driver(), []workload.TxOp{streamCompactCheckpointOp(100 + i)}, l.rec)
		}
		if loadErr == nil && len(reads) > 0 {
			loadErr = sendAll(ctx, p.addr, history.EntryHTTPJSON, l.auth, i, l.driver(), reads, l.rec)
		}
		if loadErr == nil && (life.engineFlip != nil || life.streamFlip != nil || life.streamReadFlip != nil || life.cpartFlip != nil) {
			// A changed bit that no request of the life read can land in the
			// stop that SIGTERM begins: the checkpoint of that stop writes
			// each shard that an entry of the life changed, and a step after
			// that write, such as a merge, can read the changed file. When
			// the server answered every request of the life, and its process
			// still ran when SIGTERM went out, the stop after SIGTERM is a
			// stop that SIGTERM began.
			terminated, loadErr = answeredAll(l.rec.history(), i)
		}
		if loadErr == nil && life.selfStop != nil {
			loadErr = readySelfStop(p, life.selfStop)
		}
		if loadErr == nil && life.sqlCLIPagination {
			if l.killed {
				// PromoteOps runs after FinalReads and inserts marker rows, so
				// re-read marker before selecting a pagination target.
				loadErr = sendAll(ctx, p.addr, history.EntryHTTPJSON, l.auth, i, l.driver(), []workload.TxOp{workload.QueryStepOp("", workload.SelectAll(workload.MarkerTable))}, l.rec)
			}
			if loadErr == nil {
				if target, ok := pickSQLCLIPageTarget(l.run.seed, l.plan, l.rec.history(), i); ok {
					var c *control
					if cliAdvance {
						c = p.control
					}
					pastLimit, cliVs, cliErr := l.runSQLCLIPagination(ctx, i, p.addr, c, target)
					if cliErr != nil {
						loadErr = cliErr
					} else {
						l.cliViolations = append(l.cliViolations, cliVs...)
						if pastLimit {
							l.scenes[check.SceneSQLCLIPaginationPastSnapshotLimit]++
						}
					}
				}
			}
		}
		if loadErr == nil && life.dlqCLI {
			interrupted, cliVs, cliErr := runDLQCLI(ctx, p.addr, l.auth, l.rec, i)
			if cliErr != nil {
				loadErr = cliErr
			} else {
				l.cliViolations = append(l.cliViolations, cliVs...)
				if interrupted {
					l.scenes[check.SceneDLQCLIInterrupted]++
				}
			}
		}
		if loadErr == nil && life.sqlSkipCLI {
			wrote, cliVs, cliErr := runSQLSkipCLI(ctx, p.addr, l.auth, l.plan, l.rec, i)
			if cliErr != nil {
				loadErr = cliErr
			} else {
				l.cliViolations = append(l.cliViolations, cliVs...)
				if wrote {
					l.scenes[check.SceneSkipSQLCLI]++
				}
			}
		}
		if loadErr == nil {
			loadErr = l.maybeRunM33LightOps(ctx, i, p, life)
		}
	default:
		// The server served, and the fault of the life has not stopped it.
		// A start reads no data file of the storage engine when the key that
		// it reads is in a memtable, because the start applied its entry
		// from the WAL again. The reads of every table read the data files.
		// The life waits for the stop, so that SIGTERM does not begin a stop
		// before the fault lands. A server that does not stop then gets
		// SIGTERM, and the stop check reports it.
		err := sendAll(ctx, p.addr, history.EntryHTTPJSON, l.auth, i, l.driver(), l.reads(i), l.rec)
		if !p.waitExit(stopWait) {
			loadErr = err
		}
	}
	if loadErr == nil {
		loadErr = l.maybeRunPostDrainProbe(ctx, i, p, life)
	}
	endSig := syscall.SIGTERM
	if cliAdvance && p.control != nil {
		// Send SIGTERM once before releasing the parked removal loop so the
		// loop exits without writing to disk under the jumped clock, and skip
		// a second SIGTERM in endServer.
		if err := p.signal(syscall.SIGTERM); err != nil {
			loadErr = errors.Join(loadErr, err)
		}
		_, _ = p.control.do(controlRequest{Op: "fault", Kind: "clock", Name: testport.IdempotencyRemovalTurn, On: false})
		endSig = 0
	}
	stop, ran, err := endServer(p, l.dir, i, endSig)
	var endLSN opt.Val[workload.LifeEndLSNs]
	var endLSNErr error
	if life.flip == nil && life.want == "" {
		var end workload.LifeEndLSNs
		if end, endLSNErr = l.readLifeEndLSNs(ctx); endLSNErr == nil {
			endLSN = opt.Some(end)
		}
	}
	l.finishLifeClock(i, clk.WallNow().Time(), max(0, clk.MonoNow().Sub(monoStart)), l.rec.eventCountAtomic(), endLSN)
	if err = errors.Join(loadErr, err, endLSNErr); err != nil {
		return check.Stop{}, nil, 0, err
	}
	stop.Terminated = terminated && ran && stop.Stopped
	trace, err := readTrace(tracePath)
	if err != nil {
		return check.Stop{}, nil, 0, err
	}
	counted, err := readScenes(scenes)
	if err != nil {
		return check.Stop{}, nil, 0, err
	}
	l.lifeScenes.record(i, counted)
	return stop, trace, jumps, nil
}

// readySelfStop readies the stop by itself s of the server process p, after
// the reads of its life and before SIGTERM. Without inTerm, it asks p for
// the stop, and waits for the exit of p. With inTerm, it waits until the
// removal of the expired records of the idempotency keys stalls, so that the
// stop that SIGTERM begins waits for that removal until p stops by itself.
func readySelfStop(p *serverProcess, s *selfStop) error {
	if s.inTerm {
		_, err := p.control.do(controlRequest{Op: "stalled", Kind: "clock", Name: testport.IdempotencyRemovalTurn, Count: 1})
		return err
	}
	if err := p.askSelfStop(); err != nil {
		return err
	}
	<-p.proc.Exited()
	return nil
}

// answeredAll reports whether the server answered every request of life in
// the history h while it served: no request of the life has an outcome that
// is not known, or was refused with LEADER_UNAVAILABLE, as a server that
// starts or stops refuses a request.
func answeredAll(h []history.Event, life int) (bool, error) {
	ops, err := history.Ops(h)
	if err != nil {
		return false, fmt.Errorf("read the history: %w", err)
	}
	for _, op := range ops {
		if op.Request != nil && op.Request.Life == life && (op.Outcome == history.Unknown || op.Reason == reasons.LeaderUnavailable.Reason()) {
			return false, nil
		}
	}
	return true, nil
}

// flipServerFrame changes one bit of a frame in frames, as flipFrame does,
// after it cuts the frame that frames do not have.
func flipServerFrame(dir string, frames []frameWrite, f Flip) (bitChange, error) {
	if _, err := cutUntracedServerFrames(dir, frames); err != nil {
		return bitChange{}, err
	}
	return flipFrame(dir, frames, f)
}

// cutUntracedServerFrames cuts the end of the segment of the last frame of
// frames that frames do not have, and reports whether it cut. frames are the
// frames that a life of a server wrote, and SIGKILL from the harness ended
// that life. The process writes the line of a write to the trace after the
// write returns, so the kill can leave one frame in the segment that frames
// do not have. The WAL did not sync that frame, so a crash can lose it, and
// no operation has an outcome that needs it. After the cut, the last frame of
// frames is the last frame of its segment.
func cutUntracedServerFrames(dir string, frames []frameWrite) (bool, error) {
	if len(frames) == 0 {
		return false, nil
	}
	last := frames[len(frames)-1]
	path := filepath.Join(dir, last.File)
	info, err := os.Stat(path)
	if err != nil {
		return false, err
	}
	end := last.Off + last.Len
	if info.Size() <= end {
		return false, nil
	}
	if err := os.Truncate(path, end); err != nil {
		return false, fmt.Errorf("cut the frame of %s that the trace does not have: %w", last.File, err)
	}
	return true, nil
}

// cutUntracedFramesBeforeFlip cuts, before life lifeIdx changes a bit of a
// frame in frames, the frame that frames do not have. The lives after the cut
// write other entries at the LSNs of the cut ones, so it lowers the end LSNs
// of each earlier life to the ones that the WAL still holds. It reads the WAL,
// so the WAL must not have a changed bit.
func (l *serverLives) cutUntracedFramesBeforeFlip(ctx context.Context, lifeIdx int, frames []frameWrite) error {
	cut, err := cutUntracedServerFrames(filepath.Join(l.dataDir, serverWALDir), frames)
	if err != nil || !cut {
		return err
	}
	kept, err := l.readLifeEndLSNs(ctx)
	if err != nil {
		return err
	}
	l.clockMu.Lock()
	defer l.clockMu.Unlock()
	for _, lc := range l.lifeClocks[:min(lifeIdx, len(l.lifeClocks))] {
		end, ok := lc.EndLSN.Get()
		if !ok {
			continue
		}
		for sid, lsn := range end.ByShard {
			switch tail, held := kept.ByShard[sid]; {
			case !held:
				delete(end.ByShard, sid)
			case lsn > tail:
				end.ByShard[sid] = tail
			}
		}
	}
	return nil
}

// faultShortBatchLimit is the clock fault of the test-only build that makes
// each batch count as long: a batch that conflicts in each of its runs at
// the same time as the other batches then fails with TX_CONFLICT.
const faultShortBatchLimit = "short_batch_limit"

// longBatchesOneIn says how many runs on a server, on average, have one run
// whose batches count as long. The others have short batches, and a batch
// that keeps conflicting runs alone. The fault of the long batches needs the
// test-only build: a server of the release build has no control connection.
const longBatchesOneIn = 4

// load runs the load on the server process p of the life, and then the
// batches after the workers until the fault of the life lands. It returns
// the number of the jumps of the clock that it made.
func (l *serverLives) load(ctx context.Context, lifeIdx int, p *serverProcess, life serverLife, injected string) (jumps int, err error) {
	fault := life.kill != nil || len(life.disk) > 0
	if k := life.kill; k != nil {
		switch {
		case k.Events > 0:
			l.rec.mu.Lock()
			l.rec.killAt, l.rec.kill = k.Events, func() {
				kerr := l.killProcess(lifeIdx, p)
				l.rec.mu.Lock()
				l.killErr = kerr
				l.rec.mu.Unlock()
			}
			l.rec.mu.Unlock()
			defer func() {
				l.rec.mu.Lock()
				l.rec.killAt, l.rec.kill = 0, nil
				err = errors.Join(err, l.killErr)
				l.rec.mu.Unlock()
			}()
		case k.After > 0:
			stop := killAfter(k.After, func() error { return l.killProcess(lifeIdx, p) })
			defer func() { err = errors.Join(err, stop()) }()
		}
	}
	var forward func()
	if len(life.clock) > 0 || len(life.clockSteps) > 0 {
		steps := make([]workload.ClockStep, 0, len(life.clock)+len(life.clockSteps))
		for _, j := range life.clock {
			steps = append(steps, workload.ClockStep{At: j.At, Kind: workload.StepWall{By: j.By}})
		}
		steps = append(steps, life.clockSteps...)
		sort.SliceStable(steps, func(a, b int) bool { return steps[a].At < steps[b].At })
		c := &serverClock{
			steps:    steps,
			setClock: func(at time.Time) (controlResponse, error) { return l.setOsClock(lifeIdx, p.control, at) },
			advanceClock: func(by time.Duration) (controlResponse, error) {
				return p.control.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: by.String()})
			},
			onBack: func() { l.recordWallClockBack(lifeIdx) },
		}
		l.rec.mu.Lock()
		l.rec.at = c.at
		l.rec.mu.Unlock()
		var once sync.Once
		forward = func() {
			once.Do(func() {
				l.rec.mu.Lock()
				defer l.rec.mu.Unlock()
				c.forward(consumerJump)
			})
		}
		defer func() {
			l.rec.mu.Lock()
			l.rec.at = nil
			cerr := c.err
			jumps = c.made
			l.rec.mu.Unlock()
			// A jump fails when the server process ended before it, and the
			// stop check reports a server that stopped.
			if cerr != nil && !p.waitExit(stopWait) {
				err = errors.Join(err, cerr)
			}
		}()
	}
	setupBefore := len(l.rec.history())
	if err := sendAll(ctx, p.addr, history.EntryGRPC, l.auth, 0, l.driver(), l.plan.Setup, l.rec); err != nil {
		return 0, err
	}
	// The fault of the life can land during the setup. A jump of the clock
	// can also land there, after the start of the setup batch, and stop a
	// server whose leader time goes back with the clock.
	stops := fault || len(life.clock) > 0 || len(life.clockSteps) > 0
	if len(l.run.defects) == 0 {
		for _, ev := range l.rec.history()[setupBefore:] {
			if ev.Type() != history.TypeInvoke && ev.Type() != history.TypeStep && ev.Type() != string(history.OK) && (!stops || !p.waitExit(stopWait)) {
				errMsg := ev.Match(history.EventKindCases[string]{
					InvokeEntry:   func(history.InvokeEntryEvent) string { return "" },
					InvokeRequest: func(history.InvokeRequestEvent) string { return "" },
					Step:          func(history.StepEvent) string { return "" },
					EndEntry:      func(k history.EndEntryEvent) string { return valOrZero(k.Error) },
					EndRequest:    func(k history.EndRequestEvent) string { return valOrZero(k.Error) },
				})
				return 0, fmt.Errorf("the setup of the load did not succeed: %s", errMsg)
			}
		}
	}
	if l.exited(p) {
		return 0, nil
	}
	workers := l.plan.Workers
	if life.cut != workload.CutNone {
		workers = l.plan.WithCuts(uint64(l.run.seed), life.cut)
	}
	if life.compactLoad || life.eventCompact || l.run.script != nil {
		if err := runTxWorkers(ctx, p.addr, l.auth, 0, workers, l.rec); err != nil {
			return 0, err
		}
		if l.run.drive != nil && !l.exited(p) {
			if err := l.run.drive(ctx, l.newScriptServer(lifeIdx, p)); err != nil {
				return 0, err
			}
		}
	} else {
		if err := runLoadWorkers(ctx, p.addr, l.auth, l.layout, 0, workers, l.run.seed, l.rec, forward); err != nil {
			return 0, err
		}
	}
	if life.cut != workload.CutNone && !cutLanded(l.rec.history(), life.cut) {
		if err := sendAll(ctx, p.addr, history.EntryGRPC, l.auth, 0, l.driver(), []workload.TxOp{cutFiller(l.fillers, life.cut)}, l.rec); err != nil {
			return 0, err
		}
		l.fillers++
	}
	if life.streamSeed && !l.exited(p) {
		if err := sendAll(ctx, p.addr, history.EntryGRPC, l.auth, 0, l.driver(), []workload.TxOp{streamSeedOp()}, l.rec); err != nil {
			return 0, err
		}
	}
	if life.compactStream && !l.exited(p) {
		if err := sendAll(ctx, p.addr, history.EntryGRPC, l.auth, 0, l.driver(), []workload.TxOp{streamCompactTruncateOp(l.layout)}, l.rec); err != nil {
			return 0, err
		}
		stuck, err := driveCompactStreamConsumer(ctx, p.addr, l.auth, 0, l.driver()+1, l.rec)
		if err != nil {
			return 0, err
		}
		if stuck {
			// No segment of the Stream Store becomes compactable, so the
			// fault of the life cannot land. A defect switch can make the
			// server lose the events of the Consumer, and the checks of the
			// run report what the defect broke.
			if len(l.run.defects) == 0 {
				return 0, fmt.Errorf("the Consumer %s has no event to deliver before %d ACKs succeeded, so no segment of the Stream %s becomes compactable, and the fault of the life cannot land", workload.CwWorkName, compactAcks, workload.CwWorkStream)
			}
			fault = false
		}
		if !l.exited(p) {
			if err := sendAll(ctx, p.addr, history.EntryGRPC, l.auth, 0, l.driver(), []workload.TxOp{streamCompactCheckpointOp(0)}, l.rec); err != nil {
				return 0, err
			}
		}
	}
	if !fault {
		if err := l.maybeRunM33LightOps(ctx, lifeIdx, p, life); err != nil {
			return l.driveJumps, err
		}
		return l.driveJumps, nil
	}
	return l.driveJumps, l.fill(ctx, p, life, injected)
}

// fill sends the batches after the workers of the load to the server
// process p, one at a time, until the harness sent SIGKILL to p, until p
// exits, or until the file injected tells that p killed itself or made an
// operation of its disk fail. After a fault of the disk, it waits for the
// stop of p, and ends p with SIGKILL when p does not stop: the stop check
// reports that.
//
// The harness sees the exit of p only after it reaps p and reads its
// output, which can be after the workers of the load end on the errors of
// the kill. So fill learns of a kill from the harness or from the file,
// which come before the kill, and sends no batch to a process that a kill
// ended.
func (l *serverLives) fill(ctx context.Context, p *serverProcess, life serverLife, injected string) error {
	c, err := newServerClient(p.addr, history.EntryGRPC, l.auth)
	if err != nil {
		return err
	}
	defer c.close()
	for i := 0; ; i++ {
		if p.killing.Load() || l.exited(p) {
			return nil
		}
		switch _, err := os.Stat(injected); {
		case err == nil:
			if p.waitExit(stopWait) {
				return nil
			}
			// The child already failed to stop within stopWait after a disk
			// fault; deliver SIGKILL directly without waiting on a control
			// scene snapshot.
			return p.signal(syscall.SIGKILL)
		case !errors.Is(err, fs.ErrNotExist):
			return fmt.Errorf("look for the file that tells that a fault of the disk was injected: %w", err)
		}
		if i == fillerLimit {
			return fmt.Errorf("the fault of the life did not land after %d batches after the workers of the load", fillerLimit)
		}
		if _, _, _, err := c.sendOp(ctx, 0, l.driver(), l.fillerOpFor(life, l.fillers), "", l.rec); err != nil {
			return err
		}
		l.fillers++
	}
}

// fillerOpFor returns a targeted filler batch for store-specific disk faults
// so stream writes and compactions always land quickly without hitting
// fillerLimit.
func (l *serverLives) fillerOpFor(life serverLife, i int) workload.TxOp {
	for _, f := range life.disk {
		if f.Step == StepStreamCompact {
			return streamCompactCheckpointOp(i + 1)
		}
		if f.Step == "" && f.File == ".seg" {
			m := workload.FillerMarkers + int64(i)
			return workload.ExecuteTxOp("",
				history.Step{
					SQL:    "EMIT INTO " + workload.GlobalKeepStream + " (type, payload) VALUES ($p1, $p2)",
					Params: []history.Value{history.StringValue(workload.EventTypes[0]), history.BytesValue([]byte(workload.EventTag(m, 0) + strings.Repeat("s", 1600)))},
				},
				workload.MarkerStep(m),
			)
		}
	}
	return workload.FillerOp(i)
}

// exited reports whether the life sees that the server process p exited.
// With lateExit, it does not.
func (l *serverLives) exited(p *serverProcess) bool {
	return !l.run.lateExit && p.hasExited()
}

// killAfter calls kill after the time d. The function that it returns ends
// the wait of a kill that did not land, and returns the error of the kill.
func killAfter(d time.Duration, kill func() error) func() error {
	//testcheck:allow a kill at a time waits on real time, as a server is killed at any time
	limit, cancel := context.WithTimeout(context.Background(), d)
	sent := make(chan error, 1)
	stop := context.AfterFunc(limit, func() { sent <- kill() })
	return func() error {
		if stop() {
			cancel()
			return nil
		}
		cancel()
		return <-sent
	}
}

// Server clock fault pattern identifiers.
const (
	clockPatternAheadAndBack = iota
	clockPatternBackAndForward
	clockPatternSleep
	clockPatternKillWrongClock
	clockPatternCount
)

func serverClockPattern(s Seed, plan workload.TxLoad, pattern int) (steps []workload.ClockStep, wrongOffset time.Duration) {
	r := s.Rand(StreamFaults)
	events := max(6, txLoadEvents(plan))
	third := max(1, events/3)
	switch pattern {
	case clockPatternAheadAndBack:
		days := time.Duration(workload.ClockPatternMinForwardDays+r.IntN(workload.ClockPatternMaxForwardDays-workload.ClockPatternMinForwardDays+1)) * 24 * time.Hour
		mins := time.Duration(1+r.IntN(3)) * time.Minute
		at0 := 1 + r.IntN(third)
		at1 := at0 + 1 + r.IntN(third)
		at2 := min(events-1, at1+1+r.IntN(third))
		if at2 <= at1 {
			at2 = at1 + 1
		}
		return []workload.ClockStep{
			{At: at0, Kind: workload.StepWall{By: days}},
			{At: at1, Kind: workload.StepAdvance{By: mins}},
			{At: at2, Kind: workload.StepWall{By: -days}},
		}, 0
	case clockPatternBackAndForward:
		at0 := 1 + r.IntN(third)
		at1 := at0 + 1 + r.IntN(third)
		at2 := min(events-1, at1+1+r.IntN(third))
		if at2 <= at1 {
			at2 = at1 + 1
		}
		return []workload.ClockStep{
			{At: at0, Kind: workload.StepWall{By: -workload.ClockPatternMaxBackward}},
			{At: at1, Kind: workload.StepAdvance{By: workload.ClockPatternMaxBackward}},
			{At: at2, Kind: workload.StepWall{By: workload.ClockPatternMaxBackward}},
		}, 0
	case clockPatternSleep:
		hours := time.Duration(2+r.IntN(22)) * time.Hour
		at0 := 1 + r.IntN(events-1)
		return []workload.ClockStep{
			{At: at0, Kind: workload.StepWall{By: hours}},
		}, 0
	default:
		offset := time.Duration(workload.ClockPatternMinForwardDays+r.IntN(workload.ClockPatternMaxForwardDays-workload.ClockPatternMinForwardDays+1)) * 24 * time.Hour
		if r.IntN(2) == 0 {
			offset = -workload.ClockPatternMaxBackward
		}
		at0 := 1 + r.IntN(max(1, events/2))
		return []workload.ClockStep{
			{At: at0, Kind: workload.StepWall{By: offset}},
		}, offset
	}
}

// serverClock makes the steps of the clock of a server process through its
// control connection. Its fields are guarded by the mutex of the recorder
// whose hook at runs it.
type serverClock struct {
	setClock     func(time.Time) (controlResponse, error)
	advanceClock func(time.Duration) (controlResponse, error)
	onBack       func()
	// steps are the clock steps not made yet, in order.
	steps []workload.ClockStep
	// now is the time of the clock after the last step, or zero before the
	// first. Before the first step, the clock of the server is the clock of
	// the operating system. high is the latest time of the clock so far, from
	// which the leader time does not go back.
	now, high time.Time
	made      int
	err       error
}

// at makes the steps that are due after the event number events of the
// history. StepWall pins W to the previous time plus By without moving M;
// StepAdvance advances both W and M by By.
func (c *serverClock) at(events int) {
	for len(c.steps) > 0 && c.steps[0].At <= events && c.err == nil {
		st := c.steps[0]
		c.steps = c.steps[1:]
		base := c.now
		if base.IsZero() {
			base = clock.Real{}.WallNow().Time()
		}
		if base.After(c.high) {
			c.high = base
		}
		var res controlResponse
		var err error
		switch k := st.Kind.(type) {
		case workload.StepWall:
			if k.By < 0 && c.onBack != nil {
				c.onBack()
			}
			res, err = c.setClock(base.Add(k.By))
			if err != nil {
				c.err = fmt.Errorf("make the jump of the clock by %s after event %d: %w", k.By, st.At, err)
				return
			}
		case workload.StepAdvance:
			if c.now.IsZero() {
				res, err = c.setClock(base)
				if err != nil {
					c.err = fmt.Errorf("pin the clock before advancing by %s after event %d: %w", k.By, st.At, err)
					return
				}
			}
			res, err = c.advanceClock(k.By)
			if err != nil {
				c.err = fmt.Errorf("advance the clock by %s after event %d: %w", k.By, st.At, err)
				return
			}
		}
		if c.now, err = time.Parse(time.RFC3339Nano, res.Now); err != nil {
			c.err = fmt.Errorf("read the time of the clock after a move: %w", err)
			return
		}
		if c.now.After(c.high) {
			c.high = c.now
		}
		c.made++
	}
}

// forward moves the clock of the server to d after the latest time of the
// clock so far, after which the leader time moves by d too, and stops it
// there. It does not count as a jump of the plan. The caller holds the mutex
// of the recorder. An error stays in c.err.
func (c *serverClock) forward(d time.Duration) {
	if c.err != nil {
		return
	}
	base := c.high
	if c.now.IsZero() {
		base = clock.Real{}.WallNow().Time()
	}
	res, err := c.setClock(base.Add(d))
	if err != nil {
		c.err = fmt.Errorf("move the clock forward by %s for the Consumers: %w", d, err)
		return
	}
	if c.now, err = time.Parse(time.RFC3339Nano, res.Now); err != nil {
		c.err = fmt.Errorf("read the time of the clock after a move forward: %w", err)
		return
	}
	c.high = c.now
}

// clockScenes returns the scenes of the jumps of the clock made: a jump
// back after which a request starts, so that the leader reads the clock
// again, and the reading is before the reading before it.
func clockScenes(made []workload.ClockJump, h []history.Event) check.Scenes {
	s := check.Scenes{}
	for _, j := range made {
		if j.By >= 0 {
			continue
		}
		for _, ev := range h[min(j.At, len(h)):] {
			if ev.Type() == history.TypeInvoke {
				s[check.SceneClockBack]++
				break
			}
		}
	}
	return s
}

// The plans of the faults on a server.

// serverKillWindow is the length of the time from the start of the load in
// which a kill at a time lands. It is about the time of the load of a seed.
const serverKillWindow = 50 * time.Millisecond

// The kills of a server, as the variants of the kill name them.
const (
	serverKillAtTime = iota
	serverKillAtFrameSync
	serverKillInCheckpoint
	serverKillAtEvent
)

// planServerKill returns the lives of a run of a kill of a server: a life
// with the load, which a kill of the kind ends, and a life that reads every
// table. The server makes checkpoints while the load runs.
func planServerKill(s Seed, kind int) []serverLife {
	r := s.Rand(StreamFaults)
	k := &serverKill{}
	switch kind {
	case serverKillAtTime:
		k.After = time.Duration(1 + r.Int64N(int64(serverKillWindow)))
	case serverKillAtFrameSync:
		// The first frame holds the entry that starts the catalog, which
		// the server commits before it serves.
		k.FrameSync = 1 + r.IntN(40)
	case serverKillInCheckpoint:
		// The first start of a server on an empty data directory writes
		// the manifest of the empty KV Store, with 4 operations. Each flush
		// after it writes the next manifest with 4 more, and a checkpoint
		// also removes the WAL segments that it holds.
		k.Checkpoint = 5 + r.IntN(20)
	default:
		k.Events = 1 + r.IntN(txLoadEvents(workload.NewTxLoad(uint64(s), sqlmodel.DefaultTenantLayout())))
	}
	return []serverLife{{load: true, small: true, kill: k}, {small: true}}
}

// planServerWrite returns the lives of a run of a write failure on a
// server: a life with the load, in which one write or one sync fails, and
// which stops, and a life that reads every table. The failed operation is on
// a WAL segment, or on a manifest of the Table / State layer. The server
// makes checkpoints while the load runs.
func planServerWrite(s Seed, sync bool) []serverLife {
	r := s.Rand(StreamFaults)
	f := DiskFault{Op: DiskWrite, Errno: syscall.EIO}
	if sync {
		f.Op = DiskSync
	}
	pick := func(writes, syncs int) int {
		if sync {
			return r.IntN(syncs)
		}
		return r.IntN(writes)
	}
	switch r.IntN(4) {
	case 0:
		// The first start writes the manifest of the empty Table / State
		// layer: a create, a write, and a rename, and one sync. A flush of
		// the layer, at a checkpoint or of a full memtable, writes the next
		// manifest in the same way. The failed operation is on the
		// manifest of the first flush: its create or its write, or its
		// sync.
		f.File, f.After = ".manifest", pick(2, 1)
		if sync {
			f.After++
		} else {
			f.After += 3
		}
	default:
		// The WAL creates a segment, writes its header, syncs it, and
		// renames it. Then it writes each frame and syncs it.
		f.File, f.After = ".wal", pick(43, 41)
	}
	return []serverLife{
		{load: true, small: true, disk: []DiskFault{f}, want: events.WriteFailed(dberr.Msg{}).Event()},
		{small: true},
	}
}

// planServerFlip returns the lives of a run that changes a bit of a
// committed WAL frame of a server: of a frame before the last frame, or of
// the last frame. The first life runs the load, and SIGKILL ends it at the
// least number of events of the load, at its end or near it. The server
// makes no checkpoint while the load runs, so the WAL keeps every frame in
// one segment. A stop by SIGTERM would make a checkpoint of every entry,
// which removes the segment. The server then stops at each start. After the
// harness changes the bit back, the last life reads every table.
func planServerFlip(s Seed, last bool) []serverLife {
	r := s.Rand(StreamFaults)
	corrupted := events.DataCorrupted(dberr.Msg{}).Event()
	return []serverLife{
		{load: true, kill: &serverKill{Events: txLoadEvents(workload.NewTxLoad(uint64(s), sqlmodel.DefaultTenantLayout()))}},
		{flip: &Flip{Last: last, Seed: r.Uint64()}, want: corrupted},
		{want: corrupted, restore: true},
		{},
	}
}

// planServerRead returns the lives of a run with a read with an I/O error on
// a server: of a WAL segment while the load runs, of a WAL segment when the
// server starts, or of the manifest of the KV Store when the server starts.
// The read error does not stay, so the start after the stop reads the data.
func planServerRead(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	corrupted := events.DataCorrupted(dberr.Msg{}).Event()
	switch r.IntN(3) {
	case 0:
		// The Journal reads each committed frame from its segment, and
		// passes its entries to the State Machine.
		return []serverLife{
			{load: true, small: true, disk: []DiskFault{{Op: DiskRead, File: ".wal", After: r.IntN(40), Errno: syscall.EIO}}, want: corrupted},
			{small: true},
		}
	case 1:
		// The start reads each segment whole.
		return []serverLife{
			{load: true},
			{disk: []DiskFault{{Op: DiskRead, File: ".wal", After: r.IntN(2), Errno: syscall.EIO}}, want: corrupted},
			{},
		}
	}
	// The start opens the KV Store at its manifest, the root of the durable
	// state.
	return []serverLife{
		{load: true},
		{disk: []DiskFault{{Op: DiskRead, File: manifestSuffix, Errno: syscall.EIO}}, want: corrupted},
		{},
	}
}

// planServerCut returns the lives of a run of the cuts of the kind kind of
// the connections of clients of a server: a life with the load, in which
// clients cut their connections, and a life that reads every table. The
// seed of the run chooses the requests that cut.
func planServerCut(kind int) []serverLife {
	return []serverLife{{load: true, small: true, cut: kind}, {small: true}}
}

// planServerClockPattern returns the two lives of a run of one of the four
// clock fault patterns on a server:
//  0. ahead by days for some minutes, and back;
//  1. back by an hour for an hour, and forward;
//  2. a sleep: ahead by hours while M stands;
//  3. a kill and a start while the clock is wrong.
//
// The second life holds the steps of the storage engine, runs osmia sql
// --page-size across clock advances exceeding the 5-minute SNAPSHOT_EXPIRED
// limit between pages, runs osmia dlq redrive with an interrupt, and runs
// osmia sql with ON ROW ERROR SKIP.
func planServerClockPattern(s Seed, pattern int) []serverLife {
	plan := workload.NewTxLoad(uint64(s), sqlmodel.DefaultTenantLayout())
	steps, offset := serverClockPattern(s, plan, pattern)
	first := serverLife{load: true, small: true, clockSteps: steps, clockPattern: true}
	second := serverLife{holdSteps: true, sqlCLIPagination: true, sqlCLIClockAdvance: true, dlqCLI: true, sqlSkipCLI: true, clockPattern: true}
	if pattern == clockPatternKillWrongClock {
		r := s.Rand(StreamFaults)
		events := max(steps[0].At+2, txLoadEvents(plan))
		killAt := steps[0].At + 1 + r.IntN(max(1, events-steps[0].At-1))
		first.kill = &serverKill{Events: killAt}
		second.bootClock = clockAtOffset{offset: offset}
	}
	return []serverLife{first, second}
}

// SceneCpartByteChanged is a change of a bit of a .cpart file of the
// Columnar Store, after which the server rewrites the file of clGlob and
// reads every table.
const SceneCpartByteChanged = "cpart_byte_changed"

// cpartStopWait is the longest time for which a life with a changed .cpart
// file waits for the stop of the server after cpartTrigger, before it reads
// every table.
const cpartStopWait = 2 * time.Second

// cpartTrigger returns the batch of the life life with a changed .cpart file:
// a balanced increment and decrement of a quarter of the rows of clGlob,
// which marks them so that the shard rewrites their file while leaving every
// stored value unchanged across the batch. Its marker is below the markers of
// fillerOp, and above those of the load.
func cpartTrigger(life int) workload.TxOp {
	m := workload.FillerMarkers - 1 - int64(life)
	return workload.ExecuteTxOp("",
		history.Step{SQL: "UPDATE " + workload.CLGlob + " SET n = n + 1 WHERE id % 4 = 0"},
		history.Step{SQL: "UPDATE " + workload.CLGlob + " SET n = n - 1 WHERE id % 4 = 0"},
		workload.MarkerStep(m),
	)
}

// flipCpart changes one bit of a .cpart file of a shard under shardsDir, as
// f picks it, in a chunk of its rows, and returns the change. A change of
// the header, the directory, or the footer would stop the server at the
// open of the file, before any rewrite reads a chunk.
func flipCpart(shardsDir string, f Flip) (engineChange, error) {
	paths, err := filepath.Glob(filepath.Join(shardsDir, "*", check.ColumnarStoreDir, "*"+check.CpartSuffix))
	if err != nil {
		return engineChange{}, err
	}
	if len(paths) == 0 {
		return engineChange{}, fmt.Errorf("the shards in %s have no .cpart file", shardsDir)
	}
	sort.Strings(paths)
	r := rand.New(rand.NewPCG(f.Seed, 2))
	path := paths[r.IntN(len(paths))]
	data, err := os.ReadFile(path)
	if err != nil {
		return engineChange{}, err
	}
	start, end, err := columnar.ChunkBytes(data)
	if err != nil {
		return engineChange{}, fmt.Errorf("find the chunks of the .cpart file %s: %w", path, err)
	}
	return writeEngineChange(path, data, start+r.Int64N(end-start), 1<<r.IntN(8))
}

// planServerCpartFlip returns the lives of a run with a changed bit of a
// .cpart file of a server: the life with the load, a life that reads every
// table, a life whose server starts with the changed bit, marks a quarter
// of the rows of clGlob, and reads every table, and a life with the bit
// changed back that reads every table.
func planServerCpartFlip(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	return []serverLife{
		{load: true, small: true},
		{small: true},
		{small: true, cpartFlip: &Flip{Seed: r.Uint64()}, restore: true},
		{small: true},
	}
}
