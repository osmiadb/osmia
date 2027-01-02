package harness

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/authcheck"
	"github.com/osmiadb/osmia/test/harness/check/backupcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/clockcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The faults that a run of the faults injects. Each fault has variants that
// inject it into a child process, which runs the load at the boundary
// between the Journal and the State Machine, or variants that inject it
// into a server process, which serves the batches of the load through the
// public entries, or both (faultVariants). The cuts of the connections of
// clients have only the variants on a server.
const (
	// FaultKill ends the process of the load with SIGKILL, and starts the DB
	// again on its data directory.
	FaultKill = "kill"
	// FaultCrashPoint stops a fixed scenario at a boundary of a write or a
	// sync of its disk, and recovers from the disk that the crash leaves.
	FaultCrashPoint = "crash_point"
	// FaultWrite makes a sync fail, or a write fail with an I/O error.
	FaultWrite = "write_failure"
	// FaultCorruption changes a bit of a committed WAL frame, or makes a
	// read fail with an I/O error.
	FaultCorruption = "corruption"
	// FaultClock makes the clock under the leader clock jump forward and
	// back: in the process, or the clock of the operating system, as a
	// server process reads it.
	FaultClock = "clock_jump"
	// FaultDisconnect makes clients of a server cut their connections: in
	// the middle of a request, or after they sent CommitTx.
	FaultDisconnect = "client_disconnect"
	// FaultDiskFull lowers simulated free disk space below
	// disk_write_stop_bytes through the control connection, verifies
	// rejection and reclaim rules, and restores free space.
	FaultDiskFull = "disk_full"
	// FaultBackupDestination injects backup destination, upload, clock-skew,
	// quiesce, and online clone faults in the test-only build.
	FaultBackupDestination = "backup_destination"
	// FaultJWKS injects fake JWKS availability, refresh, timeout, key rotation,
	// and issuer DDL faults in the test-only build.
	FaultJWKS = "jwks"
)

// FaultNames are the names of the faults.
var FaultNames = []string{FaultKill, FaultCrashPoint, FaultWrite, FaultCorruption, FaultClock, FaultDisconnect, FaultDiskFull, FaultBackupDestination, FaultJWKS}

// Size is the size of a run of the faults: the number of times that it
// injects each fault. Each run of a fault injects the fault once, except a
// crash point run, which stops its scenario at every boundary of its
// recording.
type Size struct {
	Kills int
	// CrashPoints is the least number of crash points. The run of the faults
	// runs scenarios until the boundaries of their recordings reach it.
	CrashPoints        int
	WriteFailures      int
	Corruptions        int
	ClockJumps         int
	Disconnects        int
	DiskFulls          int
	BackupDestinations int
	JWKS               int
	// AuthRuns is the number of auth-bootstrapped server runs executed outside
	// FaultNames using a dedicated deterministic seed stream.
	AuthRuns int
	// Parallel is the number of runs at a time. 0 means the number of the
	// CPUs that the process can use.
	Parallel int
}

// faultVariant is one way to inject a fault. Run i of a fault runs variant
// i modulo the number of the variants of the fault, so that a run with as
// many runs as variants runs each variant once.
type faultVariant struct {
	// name says what the variant injects, and where.
	name string
	// scenes are the scenes of the faults that each run of the variant
	// makes happen.
	scenes []string
	// run runs the variant with the seed s and its occurrence index occ within
	// the variant, in a new directory under root, with the defect switches
	// defects. It returns the record of the run, and the number of times that
	// the run injected its fault: 1 or 0.
	run func(ctx context.Context, root string, s Seed, occ int, defects []string) (*Result, int, error)
}

func ignoreOcc(fn func(context.Context, string, Seed, []string) (*Result, int, error)) func(context.Context, string, Seed, int, []string) (*Result, int, error) {
	return func(ctx context.Context, root string, s Seed, _ int, defects []string) (*Result, int, error) {
		return fn(ctx, root, s, defects)
	}
}

// processRun returns the run of a variant that runs the lives that plan
// gives in child processes, with the load at the boundary between the Log
// Layer and the State Machine.
func processRun(plan func(s Seed) []Life) func(context.Context, string, Seed, []string) (*Result, int, error) {
	return func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		res, err := RunProcess(ctx, ProcessConfig{Seed: s, Root: root, Lives: plan(s), Defects: defects})
		if err != nil {
			return nil, 0, err
		}
		injected := res.Killed
		for _, name := range []string{check.SceneStopOnFailedSync, check.SceneStopOnWriteError, check.SceneStopOnChecksum, check.SceneStopOnReadError} {
			injected += int(res.Scenes[name])
		}
		return res, min(1, injected), nil
	}
}

// serverFaultRun returns the run of a variant that runs the lives that plan
// gives on a server, with the load of batches.
func serverFaultRun(plan func(s Seed) []serverLife) func(context.Context, string, Seed, []string) (*Result, int, error) {
	return func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runServerFault(ctx, root, serverRun{seed: s, lives: plan(s), defects: defects})
	}
}

// serverFaultRunWithTTL runs serverFaultRun with table TTL setup and workload
// enabled so completion runs and selected fault runs cover all TTL scenes
// without waking tablettl workers across unrelated fault variants.
func serverFaultRunWithTTL(plan func(s Seed, occ int) []serverLife) func(context.Context, string, Seed, int, []string) (*Result, int, error) {
	return func(ctx context.Context, root string, s Seed, occ int, defects []string) (*Result, int, error) {
		return runServerFault(ctx, root, serverRun{seed: s, lives: plan(s, occ), defects: defects, includeTTL: true})
	}
}

// clockRun runs one of the four clock fault patterns under the leader clock of
// a run in the process, on the Journal in memory, and checks the committed
// entries with clockcheck. Because Mem has Reopen == nil, pattern 3 (wrong
// clock) runs as a single in-memory life with the wrong clock held throughout,
// while server pattern 3 (planServerClockPattern) performs SIGKILL + restart.
func clockRun(ctx context.Context, root string, s Seed, occ int, _ []string) (*Result, int, error) {
	faults := newClockFaultsFor(s, occ%clockPatternCount)
	res, err := Run(ctx, Config{Seed: s, LogLayer: Mem, Root: root, Faults: faults})
	if err != nil {
		return nil, 0, err
	}
	lc := faults.lifeClock(len(res.History))
	cf := checkcore.NewFindings(nil, nil)
	vs, err := check.CheckClock(clockcheck.Input{
		CommitsByShard: map[ids.ShardID][]history.Commit{shardmap.GlobalID: res.Commits},
		Lives:          []workload.LifeClock{lc},
		Findings:       cf,
	})
	if err != nil {
		return nil, 0, err
	}
	res.Violations = append(res.Violations, vs...)
	res.Scenes.Add(cf.Scenes())
	return res, min(1, faults.jumped()), nil
}

// faultVariants returns the variants of the fault that this build can
// inject. Each fault has variants in child processes, with the load at the
// boundary between the Journal and the State Machine, which writes events
// too, and variants on a server, with the load of batches through the
// public entries.
func faultVariants(fault string) []faultVariant {
	kill := func(variant int) func(Seed) []Life { return func(s Seed) []Life { return planKill(s, variant) } }
	serverKill := func(kind int) func(Seed) []serverLife {
		return func(s Seed) []serverLife { return planServerKill(s, kind) }
	}
	var vs []faultVariant
	switch fault {
	case FaultKill:
		vs = []faultVariant{
			{"a kill of a child process at the sync of a WAL frame", []string{check.SceneKillInGroupCommit}, ignoreOcc(processRun(kill(0)))},
			{"a kill of a child process at an event of the history", nil, ignoreOcc(processRun(kill(1)))},
			{"a kill of a child process at a time", nil, ignoreOcc(processRun(kill(2)))},
			{"a kill of a server at a time", nil, ignoreOcc(serverFaultRun(serverKill(serverKillAtTime)))},
			{"a kill of a server at the sync of a WAL frame, in the middle of a commit", []string{check.SceneKillInGroupCommit}, ignoreOcc(serverFaultRun(serverKill(serverKillAtFrameSync)))},
			{"a kill of a server at an event of the history", nil, ignoreOcc(serverFaultRun(serverKill(serverKillAtEvent)))},
			{"a kill of a server right after a FENCE TENANT or an UNFENCE TENANT", nil, ignoreOcc(fenceFaultRun(fenceKill))},
			{"a kill of a server with active Watch and post-apply FENCE TENANT eviction", watchKillScenes(), ignoreOcc(watchKillFaultRun)},
		}
		// The server makes checkpoints while the load runs only with the
		// small thresholds of the test-only build.
		if testport.Enabled {
			stepKill := func(step string) func(Seed) []serverLife {
				return func(s Seed) []serverLife { return planServerStepKill(s, step) }
			}
			vs = append(vs,
				faultVariant{"a kill of a server in the middle of a checkpoint", []string{check.SceneKillInCheckpoint}, ignoreOcc(serverFaultRun(serverKill(serverKillInCheckpoint)))},
				faultVariant{"a kill of a server in the middle of a flush of the storage engine", []string{check.SceneKillInFlush}, ignoreOcc(serverFaultRun(stepKill(StepFlush)))},
				faultVariant{"a kill of a server in the middle of a merge of the storage engine", []string{check.SceneKillInMerge}, ignoreOcc(serverFaultRun(stepKill(StepMerge)))},
				faultVariant{"a kill of a server in the middle of a compaction of the Stream Store", []string{SceneKillInStreamCompact}, ignoreOcc(serverFaultRun(planServerStreamCompactKill))},
				faultVariant{"a kill of a server in the middle of an EVENT compaction of the Stream Store", []string{SceneKillInStreamCompact}, ignoreOcc(serverFaultRun(planServerEventStreamCompactKill))},
				faultVariant{"a kill of a server right after the firing of a Schedule", check.ScheduleKillScenes, ignoreOcc(scheduleFaultRun(scheduleKill))},
				faultVariant{"a kill of a server between the store of an event of EMIT ASYNC INTO and its removal from the outbox", []string{check.SceneOutboxRedeliveredAfterKill}, ignoreOcc(outboxFaultRun(outboxKillSteps))},
				faultVariant{"a kill of a server with active RUNNING and PAUSED online DDL jobs across pause barrier, abort, and BuildAgain", jobKillScenes(), ignoreOcc(jobKillFaultRun)},
				faultVariant{"a kill of a server with a scheduled VISIBLE AFTER event promoted after restart", []string{check.SceneVisibleAfterKill}, ignoreOcc(visibleAfterKillFaultRun)},
			)
		}
	case FaultWrite:
		if !diskFaultsBuilt {
			return nil
		}
		write := func(variant int) func(Seed) []Life { return func(s Seed) []Life { return planWrite(s, variant) } }
		serverWrite := func(sync bool) func(Seed) []serverLife {
			return func(s Seed) []serverLife { return planServerWrite(s, sync) }
		}
		stepWrite := func(step string) func(Seed) []serverLife {
			return func(s Seed) []serverLife { return planServerStepWrite(s, step) }
		}
		vs = []faultVariant{
			{"a failed sync in a child process", []string{check.SceneStopOnFailedSync}, ignoreOcc(processRun(write(0)))},
			{"a write with an I/O error in a child process", []string{check.SceneStopOnWriteError}, ignoreOcc(processRun(write(1)))},
			{"a failed sync of a server", []string{check.SceneStopOnFailedSync}, ignoreOcc(serverFaultRun(serverWrite(true)))},
			{"a write with an I/O error of a server", []string{check.SceneStopOnWriteError}, ignoreOcc(serverFaultRun(serverWrite(false)))},
			{"a failed write or sync of a server in the middle of a flush of the storage engine", []string{check.SceneStopOnFlushFailure}, ignoreOcc(serverFaultRun(stepWrite(StepFlush)))},
			{"a failed write or sync of a server in the middle of a merge of the storage engine", []string{check.SceneStopOnMergeFailure}, ignoreOcc(serverFaultRun(stepWrite(StepMerge)))},
			{"a failed write or sync of a server to a segment of the Stream Store", []string{SceneStopOnStreamWriteFailure}, ignoreOcc(serverFaultRun(planServerStreamWrite))},
			{"a failed write or sync of a server in the middle of a compaction of the Stream Store", []string{SceneStopOnStreamCompactFailure}, ignoreOcc(serverFaultRun(planServerStreamCompactWrite))},
		}
	case FaultCorruption:
		corrupt := func(variant int) func(Seed) []Life { return func(s Seed) []Life { return planCorruption(s, variant) } }
		serverFlip := func(last bool) func(Seed) []serverLife {
			return func(s Seed) []serverLife { return planServerFlip(s, last) }
		}
		vs = []faultVariant{
			{"a changed bit of a committed WAL frame before the last frame, in a child process", []string{check.SceneStopOnChecksum}, ignoreOcc(processRun(corrupt(0)))},
			{"a changed bit of the last committed WAL frame, in a child process", []string{check.SceneStopOnChecksum}, ignoreOcc(processRun(corrupt(1)))},
			{"a changed bit of a committed WAL frame before the last frame, of a server", []string{check.SceneStopOnChecksum}, ignoreOcc(serverFaultRun(serverFlip(false)))},
			{"a changed bit of the last committed WAL frame, of a server", []string{check.SceneStopOnChecksum}, ignoreOcc(serverFaultRun(serverFlip(true)))},
			{"a changed bit of a committed WAL frame of a server after the fences of tenants", []string{check.SceneStopOnChecksum}, ignoreOcc(fenceFaultRun(fenceFlip))},
			{"a changed bit of a committed WAL frame after Watch auth revocation and catalog DDL", watchCorruptionScenes(), ignoreOcc(watchCorruptionFaultRun)},
		}
		if diskFaultsBuilt {
			vs = append(vs,
				faultVariant{"a read with an I/O error in a child process", []string{check.SceneStopOnReadError}, ignoreOcc(processRun(corrupt(2)))},
				faultVariant{"a read with an I/O error of a server", []string{check.SceneStopOnReadError}, ignoreOcc(serverFaultRun(planServerRead))},
				faultVariant{"a changed bit of a committed file of the storage engine of a server", []string{check.SceneEngineByteChanged}, ignoreOcc(serverFaultRun(planServerEngineFlip))},
				faultVariant{"a changed bit of a value of a row that each life reads, in a committed file of the storage engine of a server", []string{check.SceneEngineByteChanged}, ignoreOcc(serverFaultRun(planServerEngineValueFlip))},
				faultVariant{"a read with an I/O error of a data file of the storage engine of a server", []string{check.SceneStopOnReadError}, ignoreOcc(serverFaultRun(planServerEngineRead))},
				faultVariant{"a changed bit of a segment of the Stream Store of a server", []string{SceneStreamByteChanged}, ignoreOcc(serverFaultRun(planServerStreamFlip))},
				faultVariant{"a changed bit of an event payload in a segment of the Stream Store of a server", []string{SceneStreamByteChanged}, ignoreOcc(serverFaultRun(planServerStreamReadFlip))},
				faultVariant{"a changed bit of a .cpart file of the Columnar Store of a server", []string{SceneCpartByteChanged}, ignoreOcc(serverFaultRun(planServerCpartFlip))},
			)
		}
	case FaultClock:
		vs = []faultVariant{{"jumps of the clock under the leader clock of a run in the process", []string{check.SceneClockBack}, clockRun}}
		if testport.Enabled {
			vs = append(vs,
				faultVariant{"jumps of the clock of the operating system, as a server reads it", []string{check.SceneClockBack}, serverFaultRunWithTTL(func(s Seed, occ int) []serverLife {
					return planServerClockPattern(s, occ%clockPatternCount)
				})},
				faultVariant{"a jump back of the clock of the operating system under the firing of the Schedules", check.ScheduleClockScenes, ignoreOcc(scheduleFaultRun(scheduleClock))},
				faultVariant{"a jump back of the clock of the operating system under the delivery and the sweeps of the outboxes", outboxClockScenes, ignoreOcc(outboxFaultRun(outboxClockSteps))},
				faultVariant{"a clock jump under idle Watch snapshot release and trimmed history convergence", watchClockScenes(), ignoreOcc(watchClockFaultRun)},
				faultVariant{"age and node-cap CommitHistory drops under held Watch", historyDropScenes(), ignoreOcc(historyDropFaultRun)},
				faultVariant{"a clock jump under an online DDL job backfill", jobClockScenes(), ignoreOcc(jobClockFaultRun)},
			)
		}
	case FaultDisconnect:
		cut := func(kind int) func(Seed) []serverLife {
			return func(s Seed) []serverLife { return planServerCut(kind) }
		}
		vs = []faultVariant{
			{"cuts of the connections of clients of a server in the middle of their requests", []string{check.SceneCutInRequest}, ignoreOcc(serverFaultRun(cut(workload.CutInRequest)))},
			{"cuts of the connections of clients of a server after they sent CommitTx", []string{check.SceneCutAfterCommit}, ignoreOcc(serverFaultRun(cut(workload.CutAfterCommit)))},
			{"cuts of the connections of clients of a server in the middle of the requests of fenced tenants", []string{check.SceneCutInRequest}, ignoreOcc(fenceFaultRun(fenceCut))},
			{"cuts of Watch streams with gap, transient, SHARED, and refused Watch checks", watchDisconnectScenes(), ignoreOcc(watchDisconnectFaultRun)},
		}
		if testport.Enabled {
			vs = append(vs, faultVariant{"a cut of a StartJob registration with idempotency-key replay", jobDisconnectScenes(), ignoreOcc(jobDisconnectFaultRun)})
		}
	case FaultDiskFull:
		if !diskFaultsBuilt {
			return nil
		}
		vs = []faultVariant{
			{"a simulated disk-full window across mixed writes, reclaim, recovery, and SIGKILL on a server", []string{check.SceneDiskFullRejected, check.SceneDiskFullReclaimAdmitted, check.SceneDiskFullResumed}, ignoreOcc(diskFullFaultRun(diskFullMidLoadVariant))},
			{"a simulated disk-full window blocking a Schedule until free space recovers on a server", []string{check.SceneDiskFullResumed, check.SceneScheduleBlockedDiskFull}, ignoreOcc(diskFullFaultRun(diskFullScheduleVariant))},
			{"a simulated disk-full window followed by query-cancellation, slot-bypass, and statistics overflow/flush scenes on a server", slices.Concat([]string{check.SceneDiskFullResumed}, check.M33SceneNames()), ignoreOcc(diskFullFaultRun(diskFullStatsVariant))},
			{"a simulated disk-full window verifying KILL WATCH admission and causal recovery", watchDiskFullScenes(), ignoreOcc(watchDiskFullFaultRun)},
			{"a simulated disk-full window rejecting StartJob until free space recovers", jobDiskFullScenes(), ignoreOcc(jobDiskFullFaultRun)},
		}
	case FaultBackupDestination:
		if !testport.Enabled {
			return nil
		}
		pitrScenes := check.BackupCompletionSceneNames()
		vs = []faultVariant{
			{"an unreachable backup destination at boot and mid-load with recovery drain and PITR restore", []string{SceneBackupUnreachableRecovered, pitrScenes[0]}, ignoreOcc(runBackupFaultVariant(backupUnreachableFaultRun))},
			{"a SIGKILL during a backup base upload followed by torn upload cleanup, retention GC, and PITR restore", []string{SceneBackupKillInBaseUpload, SceneBackupRetentionGC, pitrScenes[0]}, ignoreOcc(runBackupFaultVariant(backupKillInBaseUploadFaultRun))},
			{"a torn mid-body backup PUT retry and If-None-Match marker contention refusal", []string{SceneBackupTornUploadRetried, SceneBackupDestinationInUse}, ignoreOcc(runBackupFaultVariant(backupTornUploadAndContentionFaultRun))},
			{"inter-shard clock skew across SHARED ref_lsn and Outbox with destination stall and PITR restore", append(slices.Clone(pitrScenes), backupcheck.SceneRestoreCausalPairSplit), ignoreOcc(runBackupFaultVariant(backupClockSkewRefLSNPITRFaultRun))},
			{"PAUSE BACKGROUND and --quiesce with SIGKILL, overdue INFLIGHT settlement, and RESUME BACKGROUND", check.QuiesceSceneNames(), ignoreOcc(quiesceDestinationFaultRun)},
			{"an aborted online clone followed by a live concurrent clone booted quiesced with a fresh admin credential", []string{SceneCloneOnlineQuiesced}, ignoreOcc(runBackupFaultVariant(cloneOnlineQuiescedFaultRun))},
			{"a RUNNING online DDL job with a committed chunk across an unreachable backup destination, recovery, restore, and authenticated clone", jobBackupDestinationScenes(), ignoreOcc(runBackupFaultVariant(jobBackupDestinationFaultRun))},
			{"a copy of the data directory started next to a running server after idle keepalive", []string{SceneBackupCopyRefused}, ignoreOcc(runBackupFaultVariant(backupCopyNextToServerFaultRun))},
			{"a data directory rolled back to an earlier snapshot on the same backup destination", []string{SceneBackupRollbackRefused}, ignoreOcc(runBackupFaultVariant(backupRollbackToSnapshotFaultRun))},
			{"takeovers mixed with kills, copies, and retention checked by archive reader", []string{SceneBackupTakeover}, ignoreOcc(runBackupFaultVariant(backupTakeoverFaultRun))},
		}
	case FaultJWKS:
		if !testport.Enabled {
			return nil
		}
		vs = []faultVariant{
			{"jwks_initial_unavailable: JWKS starts 503 with Stage 9 fast-fail then recovers across child restart", nil, ignoreOcc(runJWKSFaultVariant(jwksInitialUnavailableRun))},
			{"jwks_refresh_failure_cached: refresh faults across +10m and SIGKILL keep cached keys verifying before recovery", []string{authcheck.SceneJWTVerifiedUnderJWKSFailure}, ignoreOcc(runJWKSFaultVariant(jwksRefreshFailureCachedRun))},
			{"jwks_timeout_and_key_rotation: HangUntilCancel timeout, unknown-kid rotation after cooldown, and tenant-bound FENCE TENANT", []string{authcheck.SceneJWTKeyRotatedOnUnknownKid, authcheck.SceneJWTTenantBoundFenced}, ignoreOcc(runJWKSFaultVariant(jwksTimeoutAndKeyRotationRun))},
			{"jwks_flapping_with_issuer_ddl: flapping JWKS interleaved with ALTER/DROP TOKEN ISSUER stream eviction and crashes", []string{authcheck.SceneJWTStreamEvictedOnIssuerChange}, ignoreOcc(runJWKSFaultVariant(jwksFlappingWithIssuerDDLRun))},
		}
	}
	return vs
}

// The kinds of the scenarios of the crash points. The run of the crash
// points runs them in turn.
var crashKinds = []struct {
	name string
	run  func(ctx context.Context, root string, s Seed, parallel int, defects []string) (*Result, int, error)
}{
	{"a scenario of the Log Layer and the State Machine in the process", func(ctx context.Context, root string, s Seed, parallel int, _ []string) (*Result, int, error) {
		// The scenario runs in this process, which has the defects on.
		return runCrashPoints(ctx, root, s, parallel)
	}},
	{"a scenario of batches on a server", runServerCrashPoints},
}

// CrashKinds returns the names of the kinds of the scenarios of the crash
// points that a run of the faults with the variant runs: each kind whose
// name holds variant.
func CrashKinds(variant string) []string {
	var names []string
	for _, k := range crashKinds {
		if strings.Contains(k.name, variant) {
			names = append(names, k.name)
		}
	}
	return names
}

// ShortSize returns the size of the faults of the short run: each variant of
// each fault that this build can inject, once, and a scenario of each kind
// of the crash points.
func ShortSize() Size {
	s := Size{Kills: len(faultVariants(FaultKill)), Corruptions: len(faultVariants(FaultCorruption)), ClockJumps: len(faultVariants(FaultClock)), Disconnects: len(faultVariants(FaultDisconnect)), AuthRuns: 1}
	if diskFaultsBuilt {
		s.CrashPoints, s.WriteFailures, s.DiskFulls = 1, len(faultVariants(FaultWrite)), len(faultVariants(FaultDiskFull))
	}
	if testport.Enabled {
		s.BackupDestinations = len(faultVariants(FaultBackupDestination))
		s.JWKS = len(faultVariants(FaultJWKS))
		s.AuthRuns = 2
	}
	return s
}

// CompletionSize is the size of the faults of the completion run: 10,000
// kills, and 1,000 of each other fault, plus 250 auth runs. It needs the
// test-only build.
var CompletionSize = Size{Kills: 10000, CrashPoints: 1000, WriteFailures: 1000, Corruptions: 1000, ClockJumps: 1000, Disconnects: 1000, DiskFulls: 1000, BackupDestinations: 1000, JWKS: 1000, AuthRuns: 250}

// check returns an error when this build cannot run a run of the size.
func (s Size) check() error {
	if s.Kills < 0 || s.CrashPoints < 0 || s.WriteFailures < 0 || s.Corruptions < 0 || s.ClockJumps < 0 || s.Disconnects < 0 || s.DiskFulls < 0 || s.BackupDestinations < 0 || s.JWKS < 0 || s.AuthRuns < 0 || s.Parallel < 0 {
		return fmt.Errorf("the size %+v has a negative number", s)
	}
	if !diskFaultsBuilt && (s.CrashPoints > 0 || s.WriteFailures > 0 || s.DiskFulls > 0 || s.BackupDestinations > 0 || s.JWKS > 0) {
		return errors.New("the crash points, write failures, disk-full faults, backup destination faults, and JWKS faults need the test-only build; run the tests with -tags osmiatest")
	}
	return nil
}

// Scenes returns the scenes that a run of the faults of the size with the
// variant (FaultConfig.Variant) aims at. Each one must happen at least once.
func (s Size) Scenes(variant string) []string {
	out := []string{check.SceneTableAndStream, check.SceneUnknown}
	add := func(name string) {
		if !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	for _, f := range []struct {
		fault string
		runs  int
	}{{FaultKill, s.Kills}, {FaultWrite, s.WriteFailures}, {FaultCorruption, s.Corruptions}, {FaultClock, s.ClockJumps}, {FaultDisconnect, s.Disconnects}, {FaultDiskFull, s.DiskFulls}, {FaultBackupDestination, s.BackupDestinations}, {FaultJWKS, s.JWKS}} {
		var vs []faultVariant
		for _, v := range faultVariants(f.fault) {
			if strings.Contains(v.name, variant) {
				vs = append(vs, v)
			}
		}
		for _, v := range vs[:min(f.runs, len(vs))] {
			for _, name := range v.scenes {
				add(name)
			}
		}
	}
	if s.CrashPoints > 0 && len(CrashKinds(variant)) > 0 {
		add(check.SceneTornTailCut)
	}
	return out
}

// FaultPart selects one part of a run of the faults: part Index of Total
// parts, with 0 <= Index < Total. The zero value runs every part.
type FaultPart struct {
	Index int
	Total int
}

// String returns the part as Index/Total.
func (p FaultPart) String() string {
	return fmt.Sprintf("%d/%d", p.Index, p.Total)
}

// ParseFaultPart parses a part written as k/n with 0 <= k < n.
func ParseFaultPart(text string) (FaultPart, error) {
	var p FaultPart
	if _, err := fmt.Sscanf(text, "%d/%d", &p.Index, &p.Total); err != nil || p.Total < 1 || p.Index < 0 || p.Index >= p.Total || p.String() != text {
		return FaultPart{}, fmt.Errorf("the part %q is not k/n with 0 <= k < n", text)
	}
	return p, nil
}

func (p FaultPart) check() error {
	if p == (FaultPart{}) {
		return nil
	}
	if p.Total < 1 || p.Index < 0 || p.Index >= p.Total {
		return fmt.Errorf("the part %s does not satisfy 0 <= Index < Total", p)
	}
	return nil
}

func (p FaultPart) normalized() FaultPart {
	if p.Total == 0 {
		return FaultPart{Index: 0, Total: 1}
	}
	return p
}

// partShare returns the share of total that part index of parts takes. The sum
// of the shares over index from 0 to parts-1 equals total.
func partShare(total, index, parts int) int {
	q, r := total/parts, total%parts
	if index < r {
		return q + 1
	}
	return q
}

// FaultConfig is the configuration of a run of the faults.
type FaultConfig struct {
	// Seed decides the seed of each run, and so its load and its faults.
	Seed Seed
	// Root is the directory that holds the directories of the runs.
	Root string
	Size Size
	// Part selects one part of the runs of Size. The zero value runs every
	// part.
	Part FaultPart
	// Defects names the defect switches of the test-only build that the
	// runs turn on. RunFaults turns them on in this process while it runs,
	// for the runs in this process, and turns them off before it returns.
	// Each child process turns them on too. Any other code of the DB that
	// runs in this process meanwhile has them on as well.
	Defects []string
	// Variant, when it is not "", makes each fault run only its variants
	// whose names hold Variant, in turn, as many times as the size says. A
	// fault with no such variant runs none of its runs. The crash points
	// run only the kinds of scenarios whose names hold Variant. A run of a
	// defect switch takes the variants that reach the defect.
	Variant string
	// Enough, when it is not nil, says whether the record of a run holds
	// what the caller looks for. After the first run for which it says so,
	// no more runs start, and the runs that started run to their end. The
	// size is then the most runs that RunFaults runs.
	Enough func(*Result) bool
}

// checkDefects returns an error when this build cannot turn on the defect
// switches names.
func checkDefects(names []string) error {
	if len(names) > 0 && !testport.Enabled {
		return fmt.Errorf("the defect switches %q need the test-only build; run the tests with -tags osmiatest", names)
	}
	return nil
}

// FaultReport is the record of a run of the faults.
type FaultReport struct {
	Seed Seed
	// Injected holds the number of times that the run injected each fault.
	Injected map[string]int
	// CrashScenarios holds the number of the scenarios of the crash points
	// that the run ran, by the name of their kind (CrashKinds).
	CrashScenarios map[string]int
	// Scenes holds the scenes of all the runs.
	Scenes check.Scenes
	// Runs is the number of runs.
	Runs int
	// AuthRunsCompleted is the number of auth-bootstrapped runs completed.
	// Auth runs are scheduled outside FaultNames and never appear in Injected.
	AuthRunsCompleted int
	// Failed holds the runs that found a violation. Each one is kept in its
	// directory under the root.
	Failed []*Result
}

// faultRun is one run of a fault.
type faultRun struct {
	fault    string
	variant  int
	runIndex int
	// seed decides the load of the run and the point of its fault.
	seed Seed
	// name says what the variant injects.
	name string
}

func (fr faultRun) String() string {
	return fmt.Sprintf("%s variant %d (%s) with the seed %s", fr.fault, fr.variant, fr.name, fr.seed)
}

// faultSeed returns the seed of run i of fault f in a run of the faults with
// the seed s.
func faultSeed(s Seed, f, i int) Seed {
	return Seed(rand.New(rand.NewPCG(uint64(s), StreamFaults<<40|uint64(f)<<32|uint64(i))).Uint64())
}

// authSeed returns the deterministic seed of auth run i in a run of the faults
// with seed s, drawn from a dedicated stream separate from FaultNames.
func authSeed(s Seed, i int) Seed {
	return Seed(rand.New(rand.NewPCG(uint64(s), workload.StreamAuth^uint64(i))).Uint64())
}

type authRunPlan struct {
	index int
	seed  Seed
}

// planAuthRuns partitions 0..cfg.Size.AuthRuns-1 across cfg.Part by global
// index. Targeted fault-variant runs skip auth runs.
func planAuthRuns(cfg FaultConfig) []authRunPlan {
	if cfg.Variant != "" || cfg.Size.AuthRuns <= 0 {
		return nil
	}
	part := cfg.Part.normalized()
	var out []authRunPlan
	for i := range cfg.Size.AuthRuns {
		if i%part.Total != part.Index {
			continue
		}
		out = append(out, authRunPlan{index: i, seed: authSeed(cfg.Seed, i)})
	}
	return out
}

// planFaultRuns returns the non-crash-point runs of cfg, filtered to cfg.Part.
//
// Some variants take much longer than others, and the variants of a fault
// take turns in its runs. So the parts take the runs of each variant in turn,
// and each part has the same share of each variant, give or take one run.
// The turn of the parts goes on from one variant to the next, so each part
// also has the same share of all the runs, give or take one run.
func planFaultRuns(cfg FaultConfig) []faultRun {
	part := cfg.Part.normalized()
	var runs []faultRun
	dealt := 0
	add := func(f int, n int) {
		vs := faultVariants(FaultNames[f])
		var take []int
		for v := range vs {
			if strings.Contains(vs[v].name, cfg.Variant) {
				take = append(take, v)
			}
		}
		if len(take) == 0 {
			return
		}
		partOf := make([]int, n)
		for j := range take {
			for i := j; i < n; i += len(take) {
				partOf[i] = dealt % part.Total
				dealt++
			}
		}
		for i := range n {
			if partOf[i] != part.Index {
				continue
			}
			v := take[i%len(take)]
			occ := i / len(take)
			runs = append(runs, faultRun{fault: FaultNames[f], variant: v, runIndex: occ, seed: faultSeed(cfg.Seed, f, i), name: vs[v].name})
		}
	}
	add(0, cfg.Size.Kills)
	add(2, cfg.Size.WriteFailures)
	add(3, cfg.Size.Corruptions)
	add(4, cfg.Size.ClockJumps)
	add(5, cfg.Size.Disconnects)
	add(6, cfg.Size.DiskFulls)
	add(7, cfg.Size.BackupDestinations)
	add(8, cfg.Size.JWKS)
	return runs
}

// RunFaults runs the faults of cfg.Size, each in a run of its own, or fewer
// when cfg.Enough ends them, and returns the record of all of them. The seed
// of each run comes from cfg.Seed. A run that finds a violation is kept in
// its directory under cfg.Root, and is in FaultReport.Failed.
//
// RunFaults returns an error when it cannot run a run or check it, which is
// a defect in the harness or in its environment.
func RunFaults(ctx context.Context, cfg FaultConfig) (*FaultReport, error) {
	if err := cfg.Size.check(); err != nil {
		return nil, err
	}
	if err := cfg.Part.check(); err != nil {
		return nil, err
	}
	if cfg.Enough != nil && cfg.Part.Total > 1 {
		return nil, errors.New("a run of a part of the faults cannot stop early with Enough")
	}
	if err := checkDefects(cfg.Defects); err != nil {
		return nil, err
	}
	for _, name := range cfg.Defects {
		testport.SetDefect(name, true)
	}
	defer func() {
		for _, name := range cfg.Defects {
			testport.SetDefect(name, false)
		}
	}()
	parallel := cfg.Size.Parallel
	if parallel == 0 {
		parallel = runtime.GOMAXPROCS(0)
	}
	rep := &FaultReport{Seed: cfg.Seed, Injected: map[string]int{}, CrashScenarios: map[string]int{}, Scenes: check.Scenes{}}
	for _, name := range FaultNames {
		rep.Injected[name] = 0
	}
	for _, name := range CrashKinds(cfg.Variant) {
		rep.CrashScenarios[name] = 0
	}
	part := cfg.Part.normalized()
	runs := planFaultRuns(cfg)

	var mu sync.Mutex
	var enough atomic.Bool
	collect := func(fr faultRun, res *Result, injected int) {
		mu.Lock()
		defer mu.Unlock()
		if cfg.Enough != nil && cfg.Enough(res) {
			enough.Store(true)
		}
		rep.Runs++
		rep.Injected[fr.fault] += injected
		if fr.fault == FaultCrashPoint {
			rep.CrashScenarios[fr.name]++
		}
		rep.Scenes.Add(res.Scenes)
		if len(res.Violations) > 0 {
			rep.Failed = append(rep.Failed, res)
		}
	}
	// The scenarios of the crash points run one after the other, of each
	// kind in turn, until the crash points reach the share of the part, and
	// the parts as a whole ran each kind. Each one runs its crash points in
	// parallel.
	var kinds []int
	for k := range crashKinds {
		if strings.Contains(crashKinds[k].name, cfg.Variant) {
			kinds = append(kinds, k)
		}
	}
	crashTarget := partShare(cfg.Size.CrashPoints, part.Index, part.Total)
	for i := part.Index; cfg.Size.CrashPoints > 0 && len(kinds) > 0 && !enough.Load() && (rep.Injected[FaultCrashPoint] < crashTarget || i < len(kinds)); i += part.Total {
		k := kinds[i%len(kinds)]
		fr := faultRun{fault: FaultCrashPoint, variant: k, seed: faultSeed(cfg.Seed, 1, i), name: crashKinds[k].name}
		res, points, err := crashKinds[k].run(ctx, cfg.Root, fr.seed, parallel, cfg.Defects)
		if err != nil {
			return nil, fmt.Errorf("run the %s: %w", fr, err)
		}
		res.Fault = fr.String()
		collect(fr, res, points)
	}

	// After a run that fails, and after the end of ctx, no more runs start.
	authPlans := planAuthRuns(cfg)
	err := testworkers.EachOn(parallel, len(runs)+len(authPlans), func(i int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if enough.Load() {
			return nil
		}
		if i >= len(runs) {
			ap := authPlans[i-len(runs)]
			res, err := runAuthRun(ctx, cfg.Root, ap.seed, ap.index, cfg.Defects)
			if err != nil {
				return fmt.Errorf("run auth run %d with the seed %s: %w", ap.index, ap.seed, err)
			}
			res.Fault = fmt.Sprintf("auth run %d with the seed %s", ap.index, ap.seed)
			mu.Lock()
			defer mu.Unlock()
			if cfg.Enough != nil && cfg.Enough(res) {
				enough.Store(true)
			}
			rep.Runs++
			rep.AuthRunsCompleted++
			rep.Scenes.Add(res.Scenes)
			if len(res.Violations) > 0 {
				rep.Failed = append(rep.Failed, res)
			}
			return nil
		}
		fr := runs[i]
		res, injected, err := fr.run(ctx, cfg.Root, cfg.Defects)
		if err != nil {
			return fmt.Errorf("run the %s: %w", fr, err)
		}
		res.Fault = fr.String()
		collect(fr, res, injected)
		return nil
	})
	if err := errors.Join(err, ctx.Err()); err != nil {
		return nil, err
	}
	return rep, nil
}

// run runs the run of the fault, and returns its record, and the number of
// times that it injected its fault. Each child process and each server
// process of the run turns on the defect switches defects.
func (fr faultRun) run(ctx context.Context, root string, defects []string) (*Result, int, error) {
	vs := faultVariants(fr.fault)
	if fr.variant >= len(vs) {
		return nil, 0, fmt.Errorf("the harness has no variant %d of the fault %q", fr.variant, fr.fault)
	}
	return vs[fr.variant].run(ctx, root, fr.seed, fr.runIndex, defects)
}

// killWindow is the length of the time from the start of a life in which a
// kill at a time lands.
const killWindow = 30 * time.Millisecond

// planKill returns the lives of a run of a kill: a life with the load, which
// the harness kills, and a restart, which starts the State Machine at the
// checkpoint that the killed life left. Variant 0 kills at the sync of a WAL
// frame, variant 1 at an event of the history, and variant 2 at a time.
func planKill(s Seed, variant int) []Life {
	r := s.Rand(StreamFaults)
	plan := newLoad(s)
	k := &Kill{}
	switch variant {
	case 0:
		k.FrameSync = 1 + r.IntN(max(1, plan.minFrames()))
	case 1:
		k.Events = 1 + r.IntN(2*plan.operations())
	default:
		k.After = time.Duration(r.Int64N(int64(killWindow)))
	}
	return []Life{
		{Load: true, StateOnDisk: true, Checkpoint: checkpointEvery(r), Kill: k},
		{StateOnDisk: true, KeepState: true},
	}
}

// checkpointEvery returns the number of entries between the checkpoints of
// the State Machine of a life with the load.
func checkpointEvery(r *rand.Rand) int { return 2 + r.IntN(11) }

// planWrite returns the lives of a run of a write failure: a life with the
// load, in which one write or one sync fails, and which stops, and a restart,
// which starts the State Machine at the checkpoint that the stopped life
// left. Variant 0 makes a sync fail, and variant 1 a write. The failed
// operation is on a WAL segment, on a file of the Table / State layer, or on
// a segment of the Stream layer. It is at a point that the load reaches in
// every run of the seed.
func planWrite(s Seed, variant int) []Life {
	r := s.Rand(StreamFaults)
	every := checkpointEvery(r)
	plan := newLoad(s)
	frames, appends := plan.minFrames(), plan.minStreamAppends()
	f := DiskFault{Op: DiskSync, Errno: syscall.EIO}
	if variant == 1 {
		f.Op = DiskWrite
	}
	switch target := r.IntN(4); {
	case target == 2:
		// The open of the empty Table / State layer writes its first
		// manifest: a create, a write, and a rename, and one sync. The
		// first flush of the layer writes the next manifest in the same
		// way. The failed operation is on the manifest of the first flush:
		// its create or its write, or its sync.
		f.File, f.After = ".manifest", 1
		if f.Op == DiskWrite {
			f.After = 3 + r.IntN(2)
		}
	case target == 3 && appends > 0:
		// The Stream layer creates a segment, and writes each append to
		// it. A checkpoint syncs it.
		f.File = ".seg"
		if f.Op == DiskWrite {
			f.After = r.IntN(appends)
		}
	default:
		// The WAL creates its first segment, writes its header, syncs it,
		// and renames it. Then it writes each frame and syncs it.
		f.File = ".wal"
		if f.Op == DiskWrite {
			f.After = r.IntN(3 + frames)
		} else {
			f.After = r.IntN(1 + frames)
		}
	}
	return []Life{
		{Load: true, StateOnDisk: true, Checkpoint: every, Disk: []DiskFault{f}, Want: events.WriteFailed(dberr.Msg{}).Event()},
		{StateOnDisk: true, KeepState: true},
	}
}

// planCorruption returns the lives of a run of a corruption. Variant 0
// changes a bit of a WAL frame before the last frame, and variant 1 of the
// last frame. The DB then stops at each start: it does not skip the frame.
// Variant 2 makes one read fail with an I/O error: of a WAL segment while
// the load runs, of a WAL segment when the DB starts, or of a file of a
// layer of the State Machine when the life opens it again. The read error
// does not stay, so the start after the stop reads the data.
func planCorruption(s Seed, variant int) []Life {
	r := s.Rand(StreamFaults)
	every := checkpointEvery(r)
	corrupted := events.DataCorrupted(dberr.Msg{}).Event()
	if variant < 2 {
		return []Life{
			{Load: true, StateOnDisk: true, Checkpoint: every},
			{StateOnDisk: true, KeepState: true},
			{StateOnDisk: true, KeepState: true, Flip: &Flip{Last: variant == 1, Seed: r.Uint64()}, Want: corrupted},
			{StateOnDisk: true, KeepState: true, Want: corrupted},
		}
	}
	frames := newLoad(s).minFrames()
	load := Life{Load: true, StateOnDisk: true, Checkpoint: every}
	switch target := r.IntN(3); {
	case target == 0 && frames > 0:
		// The State Machine of the life reads each committed frame: its
		// header, and then the frame.
		load.Disk = []DiskFault{{Op: DiskRead, File: ".wal", After: r.IntN(2 * frames), Errno: syscall.EIO}}
		load.Want = corrupted
	case target == 2:
		// The life opens the State Machine again at its end, and reads the
		// files of its layers: the manifest of the Table / State layer, and
		// the segments of the Stream layer.
		file := ".manifest"
		if r.IntN(2) == 1 {
			file = ".seg"
		}
		load.Disk = []DiskFault{{Op: DiskRead, File: file, Errno: syscall.EIO}}
		load.Want = corrupted
	default:
		// The start reads the whole segment, and then the replay reads
		// each frame.
		return []Life{
			load,
			{StateOnDisk: true, KeepState: true, Disk: []DiskFault{{Op: DiskRead, File: ".wal", After: r.IntN(1 + 2*frames), Errno: syscall.EIO}}, Want: corrupted},
			{StateOnDisk: true, KeepState: true},
		}
	}
	return []Life{load, {StateOnDisk: true, KeepState: true}}
}

// minFrames returns a number of WAL frames that the load writes in every run:
// the most operations of one worker that wait for their commits. A worker
// appends its next entry only after the commit of an entry that it waits
// for, so the entries of these operations are in different frames.
func (l load) minFrames() int {
	n := 0
	for _, ops := range l.workers {
		waits := 0
		for _, op := range ops {
			if !op.cancel && !op.noWait {
				waits++
			}
		}
		n = max(n, waits)
	}
	return n
}

// minStreamAppends returns a number of writes to the segments of the Stream
// layer that the State Machine makes in every run of the load: the entries
// with a StreamAppend of the operations that the worker does not cancel.
func (l load) minStreamAppends() int {
	n := 0
	for _, ops := range l.workers {
		for _, op := range ops {
			if op.cancel {
				continue
			}
			for _, eff := range op.mutations {
				if _, ok := eff.(logentry.StreamAppend); ok {
					n++
					break
				}
			}
		}
	}
	return n
}

// operations returns the number of the operations of the load. The leader
// reads its clock once for each operation, and the history has a start and
// an end of each operation.
func (l load) operations() int {
	n := 0
	for _, ops := range l.workers {
		n += len(ops)
	}
	return n
}

// clockPlanFor returns the jumps of one of the four clock fault patterns for a
// run of load plan with seed s:
//  0. ahead by days, then back;
//  1. back by an hour, then forward;
//  2. a sleep: ahead by hours while M stands;
//  3. wrong clock held through the run (ahead by days or back by an hour).
func clockPlanFor(s Seed, plan load, pattern int) []workload.ClockJump {
	r := s.Rand(StreamFaults)
	readings := max(3, plan.operations())
	half := max(1, readings/2)
	switch pattern {
	case 0:
		days := time.Duration(2+r.IntN(6)) * 24 * time.Hour
		at0 := 1 + r.IntN(half)
		at1 := min(readings-1, at0+1+r.IntN(half))
		return []workload.ClockJump{
			{At: at0, By: days},
			{At: at1, By: -days},
		}
	case 1:
		at0 := 1 + r.IntN(half)
		at1 := min(readings-1, at0+1+r.IntN(half))
		return []workload.ClockJump{
			{At: at0, By: -time.Hour},
			{At: at1, By: time.Hour},
		}
	case 2:
		hours := time.Duration(2+r.IntN(22)) * time.Hour
		return []workload.ClockJump{{At: 1 + r.IntN(readings-1), By: hours}}
	default:
		offset := time.Duration(2+r.IntN(6)) * 24 * time.Hour
		if r.IntN(2) == 0 {
			offset = -time.Hour
		}
		return []workload.ClockJump{{At: 1 + r.IntN(readings-1), By: offset}}
	}
}

// jumpClock is the clock of the operating system, as the server sees it, when
// it jumps forward and back. Its time is the time of the clock under it, plus
// the jumps that it made.
type jumpClock struct {
	base clock.Clock

	mu sync.Mutex
	// jumps are the jumps that the clock did not make yet, in order.
	jumps  []workload.ClockJump
	reads  int
	offset time.Duration
	last   time.Time
	// wallStart, wallEnd, monoStart, and moves record the clock timeline for
	// clockcheck.
	wallStart time.Time
	wallEnd   time.Time
	monoStart clock.Mono
	moves     []workload.ClockMove
	// jumped is the number of jumps that the clock made, and back is the
	// number of readings that are before the reading before them.
	jumped int
	back   int
}

var _ clock.Clock = (*jumpClock)(nil)

func (c *jumpClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	nowBase := c.base.WallNow()
	nowMono := max(0, c.base.MonoNow().Sub(c.monoStart))
	if c.wallStart.IsZero() || nowBase.Time().Before(c.wallStart) {
		c.wallStart = nowBase.Time()
	}
	if nowBase.Time().After(c.wallEnd) {
		c.wallEnd = nowBase.Time()
	}
	for len(c.jumps) > 0 && c.jumps[0].At <= c.reads {
		by := c.jumps[0].By
		c.offset += by
		c.moves = append(c.moves, workload.ClockMove{
			Kind:         workload.ClockShift{By: by},
			BeforeEvents: 0,
			AfterEvents:  opt.Some(0),
			BeforeMono:   nowMono,
			AfterMono:    nowMono,
		})
		c.jumps = c.jumps[1:]
		c.jumped++
	}
	t := nowBase.Add(c.offset)
	if c.reads > 0 && t.Before(clock.WallOf(c.last)) {
		c.back++
	}
	c.reads++
	c.last = t.Time()
	return t
}

func (c *jumpClock) MonoNow() clock.Mono { return c.base.MonoNow() }

// clockFaults makes the clock under the leader clock of a run jump forward
// and back.
type clockFaults struct {
	NoFaults
	jumps []workload.ClockJump
	clock *jumpClock
}

func newClockFaultsFor(s Seed, pattern int) *clockFaults {
	return &clockFaults{jumps: clockPlanFor(s, newLoad(s), pattern)}
}

func (f *clockFaults) Clock(c clock.Clock) clock.Clock {
	// A reading of the wall time may move the clock under it, so the monotonic
	// start comes first. The monotonic time of a life then covers each wall
	// reading of the life.
	monoStart := c.MonoNow()
	now := c.WallNow().Time()
	f.clock = &jumpClock{
		base:      c,
		jumps:     append([]workload.ClockJump(nil), f.jumps...),
		wallStart: now,
		wallEnd:   now,
		monoStart: monoStart,
	}
	return f.clock
}

func (f *clockFaults) lifeClock(eventCount int) workload.LifeClock {
	if f.clock == nil {
		return workload.LifeClock{ClockPattern: true}
	}
	f.clock.mu.Lock()
	defer f.clock.mu.Unlock()
	now := f.clock.base.WallNow().Time()
	end := f.clock.wallEnd
	if now.After(end) {
		end = now
	}
	// The monotonic end comes after the last wall reading.
	monoEnd := f.clock.base.MonoNow()
	moves := slices.Clone(f.clock.moves)
	for i := range moves {
		moves[i].AfterEvents = opt.Some(max(1, eventCount))
	}
	return workload.LifeClock{
		Life:         0,
		WallStart:    f.clock.wallStart,
		WallEnd:      end,
		MonoElapsed:  max(0, monoEnd.Sub(f.clock.monoStart)),
		ClockPattern: true,
		Moves:        moves,
	}
}

// jumped returns the number of jumps that the clock of the run made.
func (f *clockFaults) jumped() int {
	if f.clock == nil {
		return 0
	}
	f.clock.mu.Lock()
	defer f.clock.mu.Unlock()
	return f.clock.jumped
}

// Scenes returns the scenes of the clock of the run.
func (f *clockFaults) Scenes() check.Scenes {
	if f.clock == nil {
		return check.Scenes{check.SceneClockBack: 0}
	}
	f.clock.mu.Lock()
	defer f.clock.mu.Unlock()
	return check.Scenes{check.SceneClockBack: uint64(f.clock.back)}
}
