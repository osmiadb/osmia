package jobrunner

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func testJobID(b byte) ids.JobID {
	var raw [ids.JobIDSize]byte
	raw[15] = b
	id, err := ids.JobIDFromBytes(raw[:])
	if err != nil {
		panic(err)
	}
	return id
}

type fakeHarness struct {
	mu                 sync.Mutex
	dataShards         []ids.ShardID
	metaLeading        bool
	shardLeading       map[ids.ShardID]bool
	paused             bool
	shardPaused        map[ids.ShardID]bool
	diskFull           bool
	foreground         map[ids.ShardID]int
	jobs               []queryprocessor.MetaDDLJob
	tasks              map[ids.ShardID][]queryprocessor.PendingDDLTask
	progress           map[ids.ShardID]map[ids.JobID]jobfmt.JobProgress
	syncCalls          []logentry.LSN
	events             []string
	promoteCalls       int
	finalizeCalls      int
	failCalls          []reasons.Error
	sweeps             map[ids.ShardID]int
	sweepFn            func(shardID ids.ShardID) (opt.Val[int], error)
	chunkErr           map[ids.JobID]error
	reported           []reportedError
	syncFn             func(version logentry.LSN) error
	progressErr        error
	chunkArgs          []chunkCall
	chunkFn            func(shardID ids.ShardID, task queryprocessor.PendingDDLTask, maxRows int, useAlone bool) queryprocessor.ChunkOutcome
	promoteCatalogLSN  logentry.LSN
	finalizeCatalogLSN logentry.LSN
}

type reportedError struct {
	shardID ids.ShardID
	jobID   ids.JobID
	err     error
}

type chunkCall struct {
	shardID  ids.ShardID
	jobID    ids.JobID
	maxRows  int
	useAlone bool
}

func newFakeHarness() *fakeHarness {
	shards := []ids.ShardID{shardmap.GlobalID, "shard_1", "shard_2"}
	leading := map[ids.ShardID]bool{}
	for _, s := range shards {
		leading[s] = true
	}
	return &fakeHarness{
		dataShards:         shards,
		metaLeading:        true,
		shardLeading:       leading,
		foreground:         map[ids.ShardID]int{},
		tasks:              map[ids.ShardID][]queryprocessor.PendingDDLTask{},
		progress:           map[ids.ShardID]map[ids.JobID]jobfmt.JobProgress{},
		sweeps:             map[ids.ShardID]int{},
		promoteCatalogLSN:  12,
		finalizeCatalogLSN: 20,
	}
}

func (f *fakeHarness) runner(t *testing.T, v *clock.Virtual) (*Runner, Config) {
	t.Helper()
	ex := backgroundtest.New(t, v)
	r := New(ex, f.dataShards, func(err error) { t.Errorf("unexpected fatal stop: %v", err) })
	cfg := Config{
		WaitFor: func(d ids.EpochMicros) time.Duration {
			return min(max(0, d.Time().Sub(v.WallNow().Time())), time.Minute)
		},
		SyncAllTo: func(_ context.Context, ver logentry.LSN) error {
			f.mu.Lock()
			f.syncCalls = append(f.syncCalls, ver)
			f.events = append(f.events, "sync")
			fn := f.syncFn
			f.mu.Unlock()
			if fn != nil {
				return fn(ver)
			}
			return nil
		},
		MetaCatalogVersion: func() logentry.LSN { return 0 },
		MetaLeading: func() bool {
			f.mu.Lock()
			defer f.mu.Unlock()
			return f.metaLeading
		},
		ShardLeading: func(sid ids.ShardID) bool {
			f.mu.Lock()
			defer f.mu.Unlock()
			return f.shardLeading[sid]
		},
		IsBackgroundPaused: func(context.Context) (bool, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			return f.paused, nil
		},
		IsShardBackgroundPaused: func(_ context.Context, sid ids.ShardID) (bool, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			return f.shardPaused[sid], nil
		},
		IsDiskFull: func() bool {
			f.mu.Lock()
			defer f.mu.Unlock()
			return f.diskFull
		},
		ForegroundCount: func(sid ids.ShardID) int {
			f.mu.Lock()
			defer f.mu.Unlock()
			return f.foreground[sid]
		},
		ListActiveMetaDDLJobs: func(context.Context) ([]queryprocessor.MetaDDLJob, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			return slices.Clone(f.jobs), nil
		},
		ListShardPendingDDL: func(_ context.Context, sid ids.ShardID) ([]queryprocessor.PendingDDLTask, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			return slices.Clone(f.tasks[sid]), nil
		},
		ReadShardProgress: func(_ context.Context, sid ids.ShardID, _ ids.TenantTypeID, jid ids.JobID) (jobfmt.JobProgress, bool, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			p, ok := f.progress[sid][jid]
			return p, ok, nil
		},
		SweepOrphanProgress: func(_ context.Context, sid ids.ShardID) (opt.Val[int], error) {
			f.mu.Lock()
			f.sweeps[sid]++
			fn := f.sweepFn
			f.mu.Unlock()
			if fn != nil {
				return fn(sid)
			}
			return opt.Some(0), nil
		},
		SettleShardTableJobLeases: func(context.Context, ids.ShardID) (bool, bool, error) {
			return false, false, nil
		},
		PromoteDDLJob: func(_ context.Context, jid ids.JobID, _ ids.ObjectID, _ catalog.SchemaStage) (queryprocessor.StageTransitionResult, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.promoteCalls++
			f.events = append(f.events, "promote")
			for i := range f.jobs {
				if f.jobs[i].Record.ID == jid {
					h, _ := f.jobs[i].Header.Get()
					h.Stage = catalog.StageWriteOnly
					f.jobs[i].Header = opt.Some(h)
					f.jobs[i].MetaCatalogVersion = f.promoteCatalogLSN
				}
			}
			return queryprocessor.StageTransitionResult{CatalogVersion: f.promoteCatalogLSN}, nil
		},
		FinalizeDDLJob: func(_ context.Context, jid ids.JobID, _ ids.ObjectID, _ uint64) (queryprocessor.StageTransitionResult, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.finalizeCalls++
			f.events = append(f.events, "finalize")
			for i := range f.jobs {
				if f.jobs[i].Record.ID == jid {
					f.jobs[i].Record.Status = jobfmt.StatusSucceeded{FinishedAt: 1}
					f.jobs[i].Header = opt.None[catalog.PendingDDLHeader]()
				}
			}
			return queryprocessor.StageTransitionResult{CatalogVersion: f.finalizeCatalogLSN, Done: true}, nil
		},
		FailDDLJob: func(_ context.Context, jid ids.JobID, _ ids.ObjectID, reason reasons.Error, _ string) (queryprocessor.StageTransitionResult, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.failCalls = append(f.failCalls, reason)
			for i := range f.jobs {
				if f.jobs[i].Record.ID == jid {
					f.jobs[i].Record.Status = jobfmt.StatusFailed{
						FinishedAt:   opt.Some(ids.EpochMicros(1)),
						Failure:      jobfmt.JobFailure{Reason: reason, Message: "failed"},
						FailedTenant: opt.None[jobfmt.JobTenantRef](),
					}
				}
			}
			return queryprocessor.StageTransitionResult{Done: true}, nil
		},
		UpdateJobProgress: func(context.Context, ids.JobID, uint64) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			return f.progressErr
		},
		ReportChunkError: func(_ context.Context, sid ids.ShardID, jid ids.JobID, err error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.reported = append(f.reported, reportedError{shardID: sid, jobID: jid, err: err})
		},
		ExecuteDDLChunk: func(_ context.Context, sid ids.ShardID, task queryprocessor.PendingDDLTask, _ jobfmt.JobOwner, maxRows int, useAlone bool) (queryprocessor.ChunkOutcome, error) {
			f.mu.Lock()
			f.chunkArgs = append(f.chunkArgs, chunkCall{shardID: sid, jobID: task.JobID, maxRows: maxRows, useAlone: useAlone})
			fn := f.chunkFn
			cerr := f.chunkErr[task.JobID]
			f.mu.Unlock()
			if cerr != nil {
				return nil, cerr
			}
			if fn != nil {
				return fn(sid, task, maxRows, useAlone), nil
			}
			return queryprocessor.ChunkAdvanced{ProcessedRows: 1, Done: true}, nil
		},
		ReportRetentionError: func(context.Context, ids.ShardID, error) {},
		ReportRetryError:     func(context.Context, ids.ShardID, dberr.ConstMsg, opt.Val[ids.JobID], time.Duration, error) {},
		ReadShardJobSnapshot: func(_ context.Context, sid ids.ShardID) (queryprocessor.JobShardSnapshot, error) {
			return queryprocessor.JobShardSnapshot{Counts: queryprocessor.JobShardCounts{ShardID: sid}}, nil
		},
		ReadShardJobSnapshotChunk: func(_ context.Context, sid ids.ShardID, _ opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
			return queryprocessor.JobShardSnapshotChunk{Counts: queryprocessor.JobShardCounts{ShardID: sid}}, nil
		},
		DeleteShardJobs: func(context.Context, ids.ShardID, []queryprocessor.FinishedJobRef) (int, bool, error) {
			return 0, false, nil
		},
		ListShardActiveDMLJobs: func(context.Context, ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
			return nil, nil
		},
		ExecuteDMLChunk: func(context.Context, ids.ShardID, queryprocessor.ActiveDMLTask, int) (queryprocessor.DMLChunkOutcome, error) {
			return queryprocessor.DMLChunkAdvanced{}, nil
		},
		ListActiveMetaDMLJobs: func(context.Context) ([]queryprocessor.MetaDMLJob, error) {
			return nil, nil
		},
		ListShardCrossTenantDMLJobs: func(context.Context, ids.ShardID) ([]queryprocessor.CrossTenantDMLTask, error) {
			return nil, nil
		},
		ExecuteCrossTenantDMLChunk: func(context.Context, ids.ShardID, queryprocessor.CrossTenantDMLTask, int, queryprocessor.CrossTenantChunkHooks) (queryprocessor.DMLChunkOutcome, error) {
			return queryprocessor.DMLChunkAdvanced{}, nil
		},
		FinalizeCrossTenantDMLJob: func(context.Context, ids.JobID, ids.ObjectID, uint64) (queryprocessor.StageTransitionResult, error) {
			return queryprocessor.StageTransitionResult{}, nil
		},
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Errorf("close runner: %v", err)
		}
	})
	return r, cfg
}

func makeMetaJob(jid ids.JobID, hasTenant bool, stage catalog.SchemaStage, paused bool, metaVer logentry.LSN) queryprocessor.MetaDDLJob {
	return queryprocessor.MetaDDLJob{
		Record: jobfmt.JobRecord{
			ID:            jid,
			Statement:     "START JOB ALTER TABLE t ADD INDEX (k)",
			Status:        jobfmt.StatusRunning{},
			ProcessedRows: 0,
			StartedAt:     0,
			StopSeq:       0,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec:          jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: ids.CatalogVersion(metaVer)},
		},
		Spec:               jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: ids.CatalogVersion(metaVer)},
		MetaCatalogVersion: metaVer,
		HasTenant:          opt.Some(hasTenant),
		Header:             opt.Some(catalog.PendingDDLHeader{JobID: jid, Stage: stage, StopSeq: 1, Paused: paused}),
	}
}

func TestMetaDriverSkipsPausedHeaders(t *testing.T) {
	v := clock.NewVirtual(clock.Real{})
	f := newFakeHarness()
	j1, j2 := testJobID(1), testJobID(2)
	f.jobs = []queryprocessor.MetaDDLJob{
		makeMetaJob(j1, false, catalog.StageDeleteOnly, true, 10),
		makeMetaJob(j2, false, catalog.StageWriteOnly, true, 11),
	}
	f.progress[shardmap.GlobalID] = map[ids.JobID]jobfmt.JobProgress{
		j2: {JobID: j2, StopSeq: 1, ProcessedRows: 5, Cursor: jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1}},
	}
	r, cfg := f.runner(t, v)
	r.Start(cfg)
	r.executor.RunUntilQuiet()

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.promoteCalls != 0 {
		t.Fatalf("PromoteDDLJob called %d times on paused DELETE_ONLY header, want 0", f.promoteCalls)
	}
	if f.finalizeCalls != 0 {
		t.Fatalf("FinalizeDDLJob called %d times on paused WRITE_ONLY header, want 0", f.finalizeCalls)
	}
}

func TestMetaDriverSyncAllToBarrierAndShardOwnership(t *testing.T) {
	v := clock.NewVirtual(clock.Real{})
	f := newFakeHarness()
	jid := testJobID(1)
	f.jobs = []queryprocessor.MetaDDLJob{
		makeMetaJob(jid, true, catalog.StageDeleteOnly, false, 10),
	}
	r, cfg := f.runner(t, v)
	if got := r.owningShards(makeMetaJob(jid, false, catalog.StageWriteOnly, false, 10)); !slices.Equal(got, []ids.ShardID{shardmap.GlobalID}) {
		t.Fatalf("global owningShards = %v, want [global]", got)
	}
	if got := r.owningShards(makeMetaJob(jid, true, catalog.StageWriteOnly, false, 10)); !slices.Equal(got, []ids.ShardID{"shard_1", "shard_2"}) {
		t.Fatalf("tenant owningShards = %v, want [shard_1 shard_2]", got)
	}

	r.Start(cfg)
	r.executor.RunUntilQuiet()
	f.mu.Lock()
	if f.promoteCalls != 1 || len(f.syncCalls) < 2 || f.syncCalls[0] != 10 || f.syncCalls[1] != 12 {
		f.mu.Unlock()
		t.Fatalf("after DELETE_ONLY: promotes=%d syncs=%v events=%v, want promote=1 syncs starting with [10 12]", f.promoteCalls, f.syncCalls, f.events)
	}
	if !slices.Equal(f.events[:3], []string{"sync", "promote", "sync"}) {
		f.mu.Unlock()
		t.Fatalf("barrier order = %v, want [sync promote sync ...]", f.events)
	}
	f.progress["shard_1"] = map[ids.JobID]jobfmt.JobProgress{
		jid: {JobID: jid, StopSeq: 1, ProcessedRows: 3, Cursor: jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1}},
	}
	f.progress["shard_2"] = map[ids.JobID]jobfmt.JobProgress{
		jid: {JobID: jid, StopSeq: 1, ProcessedRows: 4, Cursor: jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1}},
	}
	f.mu.Unlock()

	r.WakeMeta()
	r.executor.RunUntilQuiet()

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.finalizeCalls != 1 || f.syncCalls[len(f.syncCalls)-1] != 20 {
		t.Fatalf("after WRITE_ONLY done: finalizes=%d syncs=%v, want finalize=1 and trailing sync 20", f.finalizeCalls, f.syncCalls)
	}
}

func TestShardWorkerRoundRobinHalvingAloneAndReset(t *testing.T) {
	v := clock.NewVirtual(clock.Real{})
	f := newFakeHarness()
	j1, j2 := testJobID(1), testJobID(2)
	f.jobs = []queryprocessor.MetaDDLJob{
		makeMetaJob(j1, false, catalog.StageWriteOnly, false, 10),
		makeMetaJob(j2, false, catalog.StageWriteOnly, false, 10),
	}
	t1 := queryprocessor.PendingDDLTask{TableID: 2, JobID: j1, Target: queryprocessor.BackfillIndexTarget{IndexID: 1}, Expected: catalog.PendingDDLHeader{JobID: j1, Stage: catalog.StageWriteOnly, StopSeq: 1}}
	t2 := queryprocessor.PendingDDLTask{TableID: 3, JobID: j2, Target: queryprocessor.BackfillIndexTarget{IndexID: 1}, Expected: catalog.PendingDDLHeader{JobID: j2, Stage: catalog.StageWriteOnly, StopSeq: 1}}
	f.tasks[shardmap.GlobalID] = []queryprocessor.PendingDDLTask{t1, t2}

	step := 0
	f.chunkFn = func(_ ids.ShardID, task queryprocessor.PendingDDLTask, maxRows int, useAlone bool) queryprocessor.ChunkOutcome {
		if task.JobID == j1 {
			step++
			if !useAlone {
				return queryprocessor.ChunkConflict{LastLSN: 5}
			}
			return queryprocessor.ChunkAdvanced{ProcessedRows: 1, Done: false}
		}
		f.mu.Lock()
		f.tasks[shardmap.GlobalID] = []queryprocessor.PendingDDLTask{t1}
		f.mu.Unlock()
		return queryprocessor.ChunkAdvanced{ProcessedRows: 1, Done: true}
	}
	r, cfg := f.runner(t, v)
	r.Start(cfg)
	// Run enough virtual time to drive j1 down to maxRows=1, hit alone, and reset.
	backgroundtest.RunFor(t, r.executor, v, 5*time.Second)

	f.mu.Lock()
	defer f.mu.Unlock()
	var j1Rows []int
	var sawAlone, sawReset bool
	for _, call := range f.chunkArgs {
		if call.jobID != j1 {
			continue
		}
		j1Rows = append(j1Rows, call.maxRows)
		if call.useAlone {
			sawAlone = true
		} else if sawAlone && call.maxRows == queryprocessor.BackfillMaxRows {
			sawReset = true
			break
		}
	}
	if len(j1Rows) < 12 || j1Rows[0] != 1024 || j1Rows[1] != 512 || !sawAlone || !sawReset {
		t.Fatalf("j1 chunk progression = %v sawAlone=%v sawReset=%v, want halving 1024->512->...->1, alone, then reset to 1024", j1Rows, sawAlone, sawReset)
	}
	var j2Count int
	for _, call := range f.chunkArgs {
		if call.jobID == j2 {
			j2Count++
		}
	}
	if j2Count == 0 {
		t.Fatalf("round-robin starved j2: args=%v", f.chunkArgs)
	}
}

func TestBackgroundPausedSilentQuiescenceAndOrphanSweep(t *testing.T) {
	v := clock.NewVirtual(clock.Real{})
	f := newFakeHarness()
	jid := testJobID(1)
	f.paused = true
	f.jobs = []queryprocessor.MetaDDLJob{makeMetaJob(jid, false, catalog.StageDeleteOnly, false, 10)}
	r, cfg := f.runner(t, v)
	r.Start(cfg)
	backgroundtest.RunFor(t, r.executor, v, 10*time.Second)

	f.mu.Lock()
	if f.promoteCalls != 0 || f.sweeps[shardmap.GlobalID] != 0 {
		f.mu.Unlock()
		t.Fatalf("paused runner acted: promotes=%d sweeps=%v", f.promoteCalls, f.sweeps)
	}
	f.paused = false
	f.mu.Unlock()

	r.WakeAll()
	r.executor.RunUntilQuiet()

	f.mu.Lock()
	if f.sweeps[shardmap.GlobalID] != 1 || f.promoteCalls != 1 {
		f.mu.Unlock()
		t.Fatalf("after resume: sweeps=%v promotes=%d, want sweep=1 promote=1", f.sweeps, f.promoteCalls)
	}
	f.mu.Unlock()

	// Plain wake does not re-sweep; leader-change wake (sweepOrphans=true) does.
	r.WakeShard(shardmap.GlobalID, false)
	r.executor.RunUntilQuiet()
	f.mu.Lock()
	if f.sweeps[shardmap.GlobalID] != 1 {
		f.mu.Unlock()
		t.Fatalf("plain wake re-swept: sweeps=%v", f.sweeps)
	}
	f.mu.Unlock()

	r.WakeShard(shardmap.GlobalID, true)
	r.executor.RunUntilQuiet()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sweeps[shardmap.GlobalID] != 2 {
		t.Fatalf("leader-change wake did not re-sweep: sweeps=%v", f.sweeps)
	}
}

func TestDiskFullAutoWaitAndForegroundYieldAndFailure(t *testing.T) {
	v := clock.NewVirtual(clock.Real{})
	f := newFakeHarness()
	jid := testJobID(1)
	f.diskFull = true
	f.jobs = []queryprocessor.MetaDDLJob{makeMetaJob(jid, false, catalog.StageDeleteOnly, false, 10)}
	r, cfg := f.runner(t, v)
	r.Start(cfg)
	backgroundtest.RunFor(t, r.executor, v, 10*time.Second)

	f.mu.Lock()
	if f.promoteCalls != 0 || len(f.failCalls) != 0 {
		f.mu.Unlock()
		t.Fatalf("DISK_FULL did not wait silently: promotes=%d fails=%v", f.promoteCalls, f.failCalls)
	}
	f.diskFull = false
	f.jobs = []queryprocessor.MetaDDLJob{makeMetaJob(jid, false, catalog.StageWriteOnly, false, 10)}
	f.tasks[shardmap.GlobalID] = []queryprocessor.PendingDDLTask{
		{TableID: 2, JobID: jid, Target: queryprocessor.BackfillIndexTarget{IndexID: 1}, Expected: catalog.PendingDDLHeader{JobID: jid, Stage: catalog.StageWriteOnly, StopSeq: 1}},
	}
	f.foreground[shardmap.GlobalID] = 1
	f.chunkFn = func(ids.ShardID, queryprocessor.PendingDDLTask, int, bool) queryprocessor.ChunkOutcome {
		return queryprocessor.ChunkFailed{Reason: reasons.PermissionDenied, Message: "revoked"}
	}
	f.mu.Unlock()

	r.WakeAll()
	// Bounded foreground yield proceeds even while foreground count remains > 0.
	backgroundtest.RunFor(t, r.executor, v, time.Second)

	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.chunkArgs) != 1 {
		t.Fatalf("expected bounded foreground yield to run 1 chunk, got %d", len(f.chunkArgs))
	}
	if len(f.failCalls) != 1 || f.failCalls[0] != reasons.PermissionDenied {
		t.Fatalf("ChunkFailed failCalls = %v, want [PERMISSION_DENIED]", f.failCalls)
	}
}

func TestShardWorkerInvertedTableJobRoundRobin(t *testing.T) {
	v := clock.NewVirtual(clock.Real{})
	f := newFakeHarness()
	j1, j2 := testJobID(1), testJobID(2)
	f.jobs = []queryprocessor.MetaDDLJob{
		makeMetaJob(j1, false, catalog.StageWriteOnly, false, 10),
		makeMetaJob(j2, false, catalog.StageWriteOnly, false, 10),
	}
	// Sorted by (TableID, JobID): (table 2, job 2) precedes (table 3, job 1).
	tA := queryprocessor.PendingDDLTask{TableID: 2, JobID: j2, Target: queryprocessor.BackfillIndexTarget{IndexID: 1}, Expected: catalog.PendingDDLHeader{JobID: j2, Stage: catalog.StageWriteOnly, StopSeq: 1}}
	tB := queryprocessor.PendingDDLTask{TableID: 3, JobID: j1, Target: queryprocessor.BackfillIndexTarget{IndexID: 1}, Expected: catalog.PendingDDLHeader{JobID: j1, Stage: catalog.StageWriteOnly, StopSeq: 1}}
	f.tasks[shardmap.GlobalID] = []queryprocessor.PendingDDLTask{tA, tB}
	f.chunkFn = func(ids.ShardID, queryprocessor.PendingDDLTask, int, bool) queryprocessor.ChunkOutcome {
		return queryprocessor.ChunkAdvanced{ProcessedRows: 1, Done: false}
	}

	r, cfg := f.runner(t, v)
	bind(r, cfg)
	// Run a few steps directly without starving either task.
	var picked []ids.JobID
	for range 4 {
		w := r.byID[shardmap.GlobalID]
		_, err := r.shardStep(t.Context(), w)
		if err != nil {
			t.Fatal(err)
		}
		f.mu.Lock()
		picked = append(picked, f.chunkArgs[len(f.chunkArgs)-1].jobID)
		f.mu.Unlock()
	}
	want := []ids.JobID{j2, j1, j2, j1}
	if !slices.Equal(picked, want) {
		t.Fatalf("inverted (TableID, JobID) round-robin picked %v, want %v", picked, want)
	}
}

func TestChunkFailedSyncsCatalogAndBecomesQuiet(t *testing.T) {
	v := clock.NewVirtual(clock.Real{})
	f := newFakeHarness()
	jid := testJobID(1)
	const failLSN = logentry.LSN(33)
	f.jobs = []queryprocessor.MetaDDLJob{makeMetaJob(jid, false, catalog.StageWriteOnly, false, 10)}
	f.tasks[shardmap.GlobalID] = []queryprocessor.PendingDDLTask{
		{TableID: 2, JobID: jid, Target: queryprocessor.BackfillIndexTarget{IndexID: 1}, Expected: catalog.PendingDDLHeader{JobID: jid, Stage: catalog.StageWriteOnly, StopSeq: 1}},
	}
	f.chunkFn = func(ids.ShardID, queryprocessor.PendingDDLTask, int, bool) queryprocessor.ChunkOutcome {
		return queryprocessor.ChunkFailed{Reason: reasons.InvalidValue, Message: "key too large"}
	}

	r, cfg := f.runner(t, v)
	origFail := cfg.FailDDLJob
	cfg.FailDDLJob = func(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, reason reasons.Error, msg string) (queryprocessor.StageTransitionResult, error) {
		if _, err := origFail(ctx, jobID, tableID, reason, msg); err != nil {
			return queryprocessor.StageTransitionResult{}, err
		}
		return queryprocessor.StageTransitionResult{CatalogVersion: failLSN, Done: true}, nil
	}
	origSync := cfg.SyncAllTo
	cfg.SyncAllTo = func(ctx context.Context, ver logentry.LSN) error {
		if err := origSync(ctx, ver); err != nil {
			return err
		}
		if ver >= failLSN {
			f.mu.Lock()
			delete(f.tasks, shardmap.GlobalID)
			f.mu.Unlock()
		}
		return nil
	}
	r.Start(cfg)
	// First quiet pass fails the job and syncs to failLSN; advancing past
	// retryInterval sweeps the orphan key and settles completely quiet.
	r.executor.RunUntilQuiet()
	backgroundtest.RunFor(t, r.executor, v, retryInterval)

	f.mu.Lock()
	defer f.mu.Unlock()
	if !slices.Contains(f.syncCalls, failLSN) {
		t.Fatalf("SyncAllTo was not called with FailDDLJob CatalogVersion %d: %v", failLSN, f.syncCalls)
	}
	if f.sweeps[shardmap.GlobalID] < 2 {
		t.Fatalf("expected post-fail orphan sweep, got sweeps=%v", f.sweeps)
	}
	if len(f.failCalls) != 1 || f.failCalls[0] != reasons.InvalidValue {
		t.Fatalf("failCalls = %v, want [INVALID_VALUE]", f.failCalls)
	}
}

func TestShardWorkerQuietWithMultipleDoneTasksAndMissingHeaderSync(t *testing.T) {
	v := clock.NewVirtual(clock.Real{})
	f := newFakeHarness()
	j1, j2, jMissing := testJobID(1), testJobID(2), testJobID(3)
	const missingFailLSN = logentry.LSN(44)
	f.jobs = []queryprocessor.MetaDDLJob{
		makeMetaJob(j1, false, catalog.StageWriteOnly, false, 10),
		makeMetaJob(j2, false, catalog.StageWriteOnly, false, 10),
		{
			Record: jobfmt.JobRecord{
				ID:            jMissing,
				Statement:     "START JOB ALTER TABLE gone ADD INDEX (k)",
				Status:        jobfmt.StatusRunning{},
				ProcessedRows: 0,
				StartedAt:     0,
				StopSeq:       0,
				Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
				Spec:          jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 99, CatalogVersion: 10},
			},
			Spec:               jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 99, CatalogVersion: 10},
			MetaCatalogVersion: 10,
			Header:             opt.None[catalog.PendingDDLHeader](),
		},
	}
	// Simulate ListShardPendingDDL filtering out CursorBucketDone tasks.
	f.progress[shardmap.GlobalID] = map[ids.JobID]jobfmt.JobProgress{
		j1: {JobID: j1, StopSeq: 1, ProcessedRows: 2, Cursor: jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1}},
		j2: {JobID: j2, StopSeq: 1, ProcessedRows: 3, Cursor: jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1}},
	}
	r, cfg := f.runner(t, v)
	origFail := cfg.FailDDLJob
	cfg.FailDDLJob = func(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, reason reasons.Error, msg string) (queryprocessor.StageTransitionResult, error) {
		if _, err := origFail(ctx, jobID, tableID, reason, msg); err != nil {
			return queryprocessor.StageTransitionResult{}, err
		}
		return queryprocessor.StageTransitionResult{CatalogVersion: missingFailLSN, Done: true}, nil
	}
	r.Start(cfg)
	r.executor.RunUntilQuiet()

	f.mu.Lock()
	defer f.mu.Unlock()
	if !slices.Contains(f.syncCalls, missingFailLSN) {
		t.Fatalf("missing-header FailDDLJob did not sync to %d: %v", missingFailLSN, f.syncCalls)
	}
	if f.finalizeCalls != 2 {
		t.Fatalf("expected both done jobs finalized, got %d", f.finalizeCalls)
	}
}

// bind gives r its Config without registering the background tasks, so that a
// test calls one step at a time, and clears the sweep flags of the start.
func bind(r *Runner, cfg Config) {
	r.cfg.Store(&cfg)
	for _, w := range r.workers {
		w.sweepNeeded.Store(false)
	}
}

func sweepRequests(r *Runner) []ids.ShardID {
	var out []ids.ShardID
	for _, w := range r.workers {
		if w.sweepNeeded.Load() {
			out = append(out, w.shardID)
		}
	}
	return out
}

func pendingTask(table ids.ObjectID, jid ids.JobID) queryprocessor.PendingDDLTask {
	return queryprocessor.PendingDDLTask{TableID: table, JobID: jid, Target: queryprocessor.BackfillIndexTarget{IndexID: 1}, Expected: catalog.PendingDDLHeader{JobID: jid, Stage: catalog.StageWriteOnly, StopSeq: 1}}
}

func TestEveryEndOfAJobRequestsTheSweepOfEveryOwningShardBeforeTheSync(t *testing.T) {
	const endLSN = logentry.LSN(33)
	jid := testJobID(1)
	owners := []ids.ShardID{"shard_1", "shard_2"}
	everyShard := []ids.ShardID{shardmap.GlobalID, "shard_1", "shard_2"}
	cases := []struct {
		name  string
		want  []ids.ShardID
		setup func(f *fakeHarness)
		step  func(t *testing.T, r *Runner) background.Next
	}{
		{
			name: "chunk failed",
			want: owners,
			setup: func(f *fakeHarness) {
				f.tasks["shard_1"] = []queryprocessor.PendingDDLTask{pendingTask(2, jid)}
				f.chunkFn = func(ids.ShardID, queryprocessor.PendingDDLTask, int, bool) queryprocessor.ChunkOutcome {
					return queryprocessor.ChunkFailed{Reason: reasons.InvalidValue, Message: "key too large"}
				}
			},
			step: func(t *testing.T, r *Runner) background.Next {
				next, err := r.shardStep(t.Context(), r.byID["shard_1"])
				if err != nil {
					t.Fatal(err)
				}
				return next
			},
		},
		{
			name: "target table gone",
			want: everyShard,
			setup: func(f *fakeHarness) {
				f.jobs[0].Header = opt.None[catalog.PendingDDLHeader]()
				f.jobs[0].HasTenant = opt.None[bool]()
			},
			step: stepMeta,
		},
		{
			name: "finalized",
			want: owners,
			setup: func(f *fakeHarness) {
				done := jobfmt.JobProgress{JobID: jid, StopSeq: 1, ProcessedRows: 1, Cursor: jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1}}
				for _, sid := range owners {
					f.progress[sid] = map[ids.JobID]jobfmt.JobProgress{jid: done}
				}
				f.finalizeCatalogLSN = endLSN
			},
			step: stepMeta,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFakeHarness()
				f.jobs = []queryprocessor.MetaDDLJob{makeMetaJob(jid, true, catalog.StageWriteOnly, false, 10)}
				tc.setup(f)
				r, cfg := f.runner(t, clock.NewVirtual(clock.Real{}))
				origFail := cfg.FailDDLJob
				cfg.FailDDLJob = func(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, reason reasons.Error, msg string) (queryprocessor.StageTransitionResult, error) {
					if _, err := origFail(ctx, jobID, tableID, reason, msg); err != nil {
						return queryprocessor.StageTransitionResult{}, err
					}
					return queryprocessor.StageTransitionResult{CatalogVersion: endLSN, Done: true}, nil
				}
				var atSync []ids.ShardID
				f.syncFn = func(ver logentry.LSN) error {
					if ver != endLSN {
						return nil
					}
					atSync = sweepRequests(r)
					return dberr.New(reasons.LeaderUnavailable, "shard unreachable")
				}
				bind(r, cfg)
				next := tc.step(t, r)
				if !slices.Equal(atSync, tc.want) {
					t.Fatalf("sweeps requested when the sync ran = %v, want %v", atSync, tc.want)
				}
				if got := sweepRequests(r); !slices.Equal(got, tc.want) {
					t.Fatalf("sweeps requested after the failed sync = %v, want %v", got, tc.want)
				}
				if next != (background.Until(retryInterval)) {
					t.Fatalf("next = %+v, want Until(%v)", next, retryInterval)
				}
			})
		})
	}
}

func stepMeta(t *testing.T, r *Runner) background.Next {
	t.Helper()
	next, err := r.metaStep(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return next
}

func TestShardWorkerReportsAChunkErrorAndMovesToTheNextJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		j1, j2 := testJobID(1), testJobID(2)
		f.jobs = []queryprocessor.MetaDDLJob{
			makeMetaJob(j1, false, catalog.StageWriteOnly, false, 10),
			makeMetaJob(j2, false, catalog.StageWriteOnly, false, 10),
		}
		f.tasks[shardmap.GlobalID] = []queryprocessor.PendingDDLTask{pendingTask(2, j1), pendingTask(3, j2)}
		broken := dberr.New(reasons.ServerBusy, "busy chunk")
		f.chunkErr = map[ids.JobID]error{j1: broken}
		r, cfg := f.runner(t, v)
		bind(r, cfg)
		w := r.byID[shardmap.GlobalID]
		// Round 1: j1 fails (100ms backoff), j2 runs immediately.
		for range 2 {
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
		}
		// Advance past j1's 100ms backoff for round 2.
		if _, err := v.Advance(retryInterval); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
		}
		var picked []ids.JobID
		for _, call := range f.chunkArgs {
			picked = append(picked, call.jobID)
		}
		if want := []ids.JobID{j1, j2, j1, j2}; !slices.Equal(picked, want) {
			t.Fatalf("picked %v, want %v", picked, want)
		}
		want := reportedError{shardID: shardmap.GlobalID, jobID: j1, err: broken}
		if !slices.Equal(f.reported, []reportedError{want, want}) {
			t.Fatalf("reported = %v, want the error of job 1 two times", f.reported)
		}
	})
}

func TestShardWorkerKeepsASweepRequestThatArrivesDuringASweep(t *testing.T) {
	f := newFakeHarness()
	r, cfg := f.runner(t, clock.NewVirtual(clock.Real{}))
	first := true
	f.sweepFn = func(sid ids.ShardID) (opt.Val[int], error) {
		if sid == shardmap.GlobalID && first {
			first = false
			r.WakeShard(sid, true)
		}
		return opt.Some(0), nil
	}
	r.Start(cfg)
	r.executor.RunUntilQuiet()

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sweeps[shardmap.GlobalID] != 2 {
		t.Fatalf("sweeps = %v, want 2 of the global shard", f.sweeps)
	}
}

func TestShardWorkerKeepsTheSweepRequestOfASweepThatDidNotRun(t *testing.T) {
	cases := []struct {
		name   string
		result error
	}{
		{name: "skipped"},
		{name: "failed", result: dberr.New(reasons.ServerBusy, "broken sweep")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				v := clock.NewVirtual(clock.Real{})
				f := newFakeHarness()
				r, cfg := f.runner(t, v)
				bind(r, cfg)
				w := r.byID[shardmap.GlobalID]
				w.sweepNeeded.Store(true)
				f.sweepFn = func(ids.ShardID) (opt.Val[int], error) { return opt.None[int](), tc.result }
				next, err := r.shardStep(t.Context(), w)
				if err != nil || next != (background.Until(retryInterval)) {
					t.Fatalf("step = (%+v, %v), want Until(%v)", next, err, retryInterval)
				}
				f.sweepFn = nil
				// Before retryInterval elapses, sweepBackoff prevents retrying.
				if _, err := r.shardStep(t.Context(), w); err != nil {
					t.Fatal(err)
				}
				if f.sweeps[shardmap.GlobalID] != 1 {
					t.Fatalf("sweeps before deadline = %v, want 1", f.sweeps)
				}
				if _, err := v.Advance(retryInterval); err != nil {
					t.Fatal(err)
				}
				for range 2 {
					if _, err := r.shardStep(t.Context(), w); err != nil {
						t.Fatal(err)
					}
				}
				if f.sweeps[shardmap.GlobalID] != 2 {
					t.Fatalf("sweeps = %v, want one more sweep after the one that did not run", f.sweeps)
				}
			})
		})
	}
}

func TestShardWorkerWaitsAfterAJobThatCannotAdvance(t *testing.T) {
	jid := testJobID(1)
	cases := []struct {
		name    string
		jobs    []queryprocessor.MetaDDLJob
		outcome queryprocessor.ChunkOutcome
	}{
		{name: "job not found"},
		{name: "fence changed", jobs: []queryprocessor.MetaDDLJob{makeMetaJob(jid, false, catalog.StageWriteOnly, false, 10)}, outcome: queryprocessor.ChunkFenceChanged{}},
		{name: "failed", jobs: []queryprocessor.MetaDDLJob{makeMetaJob(jid, false, catalog.StageWriteOnly, false, 10)}, outcome: queryprocessor.ChunkFailed{Reason: reasons.InvalidValue, Message: "key too large"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFakeHarness()
				f.jobs = tc.jobs
				f.tasks[shardmap.GlobalID] = []queryprocessor.PendingDDLTask{pendingTask(2, jid)}
				f.chunkFn = func(ids.ShardID, queryprocessor.PendingDDLTask, int, bool) queryprocessor.ChunkOutcome {
					return tc.outcome
				}
				r, cfg := f.runner(t, clock.NewVirtual(clock.Real{}))
				bind(r, cfg)
				next, err := r.shardStep(t.Context(), r.byID[shardmap.GlobalID])
				if err != nil || next != (background.Until(retryInterval)) {
					t.Fatalf("step = (%+v, %v), want Until(%v)", next, err, retryInterval)
				}
			})
		})
	}
}

func TestMetaDriverRetriesAFailedProgressUpdate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFakeHarness()
		jid := testJobID(1)
		f.jobs = []queryprocessor.MetaDDLJob{makeMetaJob(jid, false, catalog.StageWriteOnly, false, 10)}
		f.progress[shardmap.GlobalID] = map[ids.JobID]jobfmt.JobProgress{
			jid: {JobID: jid, StopSeq: 1, ProcessedRows: 5, Cursor: jobfmt.CursorNotStarted{}},
		}
		f.progressErr = dberr.New(reasons.ServerBusy, "broken update")
		r, cfg := f.runner(t, clock.NewVirtual(clock.Real{}))
		bind(r, cfg)
		if next := stepMeta(t, r); next != (background.Until(retryInterval)) {
			t.Fatalf("next = %+v, want Until(%v)", next, retryInterval)
		}
	})
}

func TestChunkFailedSkipsSyncAndSweepWhenBackgroundOffOrPaused(t *testing.T) {
	jid := testJobID(1)
	cases := []struct {
		name string
		res  queryprocessor.StageTransitionResult
		want background.Next
	}{
		{name: "background_off", res: queryprocessor.StageTransitionResult{BackgroundOff: true, CatalogVersion: 55}, want: background.Idle()},
		{name: "paused", res: queryprocessor.StageTransitionResult{Paused: true, CatalogVersion: 56}, want: background.Until(retryInterval)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFakeHarness()
				f.jobs = []queryprocessor.MetaDDLJob{makeMetaJob(jid, true, catalog.StageWriteOnly, false, 10)}
				f.tasks["shard_1"] = []queryprocessor.PendingDDLTask{pendingTask(2, jid)}
				f.chunkFn = func(ids.ShardID, queryprocessor.PendingDDLTask, int, bool) queryprocessor.ChunkOutcome {
					return queryprocessor.ChunkFailed{Reason: reasons.InvalidValue, Message: "late failure"}
				}
				r, cfg := f.runner(t, clock.NewVirtual(clock.Real{}))
				cfg.FailDDLJob = func(context.Context, ids.JobID, ids.ObjectID, reasons.Error, string) (queryprocessor.StageTransitionResult, error) {
					return tc.res, nil
				}
				bind(r, cfg)
				next, err := r.shardStep(t.Context(), r.byID["shard_1"])
				if err != nil {
					t.Fatalf("shardStep error = %v", err)
				}
				if next != tc.want {
					t.Fatalf("next = %+v, want %+v", next, tc.want)
				}
				if got := sweepRequests(r); len(got) != 0 {
					t.Fatalf("sweepRequests = %v, want empty", got)
				}
				if len(f.syncCalls) != 0 {
					t.Fatalf("syncCalls = %v, want empty", f.syncCalls)
				}
			})
		})
	}
}

func TestValidationJobSkipsPromoteAndHandlesViolations(t *testing.T) {
	for _, tc := range []struct {
		name   string
		target queryprocessor.PendingDDLTarget
		fail   reasons.Error
	}{
		{name: "check_ok", target: queryprocessor.ValidateCheckTarget{ConstraintID: 2}},
		{name: "link_ok", target: queryprocessor.ValidateLinkTarget{LinkID: 4}},
		{name: "backfill_col_ok", target: queryprocessor.BackfillColumnTarget{ColumnID: 5}},
		{name: "not_null_violation", target: queryprocessor.ValidateNotNullTarget{ColumnID: 3}, fail: reasons.NotNullViolation},
		{name: "check_violation", target: queryprocessor.ValidateCheckTarget{ConstraintID: 2}, fail: reasons.CheckViolation},
		{name: "reference_violation", target: queryprocessor.ValidateLinkTarget{LinkID: 4}, fail: reasons.ReferenceViolation},
		{name: "tenant_type_invalid_value", target: queryprocessor.ValidateColumnTenantTypeTarget{ColumnID: 3, TenantTypeID: 9}, fail: reasons.InvalidValue},
		{name: "backfill_col_div_zero", target: queryprocessor.BackfillColumnTarget{ColumnID: 5}, fail: reasons.DivisionByZero},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeHarness()
			jid := testJobID(7)
			f.jobs = []queryprocessor.MetaDDLJob{makeMetaJob(jid, false, catalog.StageWriteOnly, false, 10)}
			f.tasks[shardmap.GlobalID] = []queryprocessor.PendingDDLTask{{
				TableID:  10,
				JobID:    jid,
				Target:   tc.target,
				Expected: catalog.PendingDDLHeader{JobID: jid, Stage: catalog.StageWriteOnly, StopSeq: 1},
			}}
			var promoted int
			r, cfg := f.runner(t, clock.NewVirtual(clock.Real{}))
			cfg.PromoteDDLJob = func(context.Context, ids.JobID, ids.ObjectID, catalog.SchemaStage) (queryprocessor.StageTransitionResult, error) {
				promoted++
				return queryprocessor.StageTransitionResult{}, nil
			}
			f.chunkFn = func(sid ids.ShardID, task queryprocessor.PendingDDLTask, _ int, _ bool) queryprocessor.ChunkOutcome {
				if tc.fail.Reason() != "" {
					return queryprocessor.ChunkFailed{Reason: tc.fail, Message: "violating row"}
				}
				f.mu.Lock()
				if f.progress[sid] == nil {
					f.progress[sid] = map[ids.JobID]jobfmt.JobProgress{}
				}
				f.progress[sid][task.JobID] = jobfmt.JobProgress{
					JobID:         task.JobID,
					StopSeq:       task.Expected.StopSeq,
					ProcessedRows: 1,
					Cursor:        jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1},
				}
				f.mu.Unlock()
				return queryprocessor.ChunkAdvanced{ProcessedRows: 1, Done: true}
			}
			r.Start(cfg)
			r.executor.RunUntilQuiet()

			if promoted != 0 {
				t.Fatalf("PromoteDDLJob called %d times, want 0 for StageWriteOnly validation", promoted)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if tc.fail.Reason() == "" {
				if f.finalizeCalls != 1 {
					t.Fatalf("finalizeCalls = %d, want 1", f.finalizeCalls)
				}
				return
			}
			if !slices.Equal(f.failCalls, []reasons.Error{tc.fail}) {
				t.Fatalf("failCalls = %v, want [%s]", f.failCalls, tc.fail.Reason())
			}
		})
	}
}

func TestShardBackgroundPausedHoldsWorkerAndRetention(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		f.paused = false
		f.shardPaused = map[ids.ShardID]bool{shardmap.GlobalID: true}
		r, cfg := f.runner(t, v)
		var shardListCalls, shardRetCalls int
		origList := cfg.ListShardPendingDDL
		cfg.ListShardPendingDDL = func(ctx context.Context, sid ids.ShardID) ([]queryprocessor.PendingDDLTask, error) {
			if sid == shardmap.GlobalID {
				shardListCalls++
			}
			return origList(ctx, sid)
		}
		origRet := cfg.ReadShardJobSnapshotChunk
		cfg.ReadShardJobSnapshotChunk = func(ctx context.Context, sid ids.ShardID, startFrom opt.Val[queryprocessor.JobScanCursor], limit int) (queryprocessor.JobShardSnapshotChunk, error) {
			if sid == shardmap.GlobalID {
				shardRetCalls++
			}
			return origRet(ctx, sid, startFrom, limit)
		}
		r.Start(cfg)
		backgroundtest.RunFor(t, r.executor, v, 10*time.Second)

		f.mu.Lock()
		gotSweep := f.sweeps[shardmap.GlobalID]
		f.mu.Unlock()
		if gotSweep != 0 || shardListCalls != 0 || shardRetCalls != 0 {
			t.Fatalf("locally paused global ran sweep=%d list=%d retention=%d, want 0/0/0", gotSweep, shardListCalls, shardRetCalls)
		}

		f.mu.Lock()
		f.shardPaused[shardmap.GlobalID] = false
		f.mu.Unlock()
		r.WakeShard(shardmap.GlobalID, true)
		r.executor.RunUntilQuiet()

		f.mu.Lock()
		gotSweep = f.sweeps[shardmap.GlobalID]
		f.mu.Unlock()
		if gotSweep != 1 || shardListCalls != 1 || shardRetCalls != 1 {
			t.Fatalf("after global resume sweep=%d list=%d retention=%d, want 1/1/1", gotSweep, shardListCalls, shardRetCalls)
		}
	})
}
