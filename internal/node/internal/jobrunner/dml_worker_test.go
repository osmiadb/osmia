package jobrunner

import (
	"context"
	"slices"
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

func TestDMLWorkerTracksTenantForStopTenantJobsBarrier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		r, cfg := f.runner(t, v)
		const sh = ids.ShardID("shard_1")
		tn := keyspace.ForTenant(1, "tenant-a")
		jobID := testJobID(0x51)
		entered := make(chan struct{})
		var gotCtxCanceled bool
		cfg.ListShardActiveDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
			if sid != sh {
				return nil, nil
			}
			return []queryprocessor.ActiveDMLTask{{
				TableID: 10,
				JobID:   jobID,
				Tenant:  opt.Some(tn),
				StopSeq: 1,
			}}, nil
		}
		cfg.ExecuteDMLChunk = func(ctx context.Context, sid ids.ShardID, task queryprocessor.ActiveDMLTask, maxRows int) (queryprocessor.DMLChunkOutcome, error) {
			if sid != sh || task.JobID != jobID || maxRows != queryprocessor.DMLChunkMaxRows {
				t.Errorf("unexpected ExecuteDMLChunk args: sid=%s task=%+v maxRows=%d", sid, task, maxRows)
			}
			close(entered)
			<-ctx.Done()
			gotCtxCanceled = true
			return nil, ctx.Err()
		}
		r.cfg.Store(&cfg)
		w := r.byID[sh]
		doneCh := make(chan error, 1)
		go func() {
			_, err := r.shardStep(t.Context(), w)
			doneCh <- err
		}()
		<-entered

		// StopTenantJobs must cancel and drain the in-flight single-tenant DML chunk.
		if err := r.AwaitStopBarrier(t.Context(), queryprocessor.StopTenantJobs{Tenant: tn}, 0); err != nil {
			t.Fatalf("AwaitStopBarrier(StopTenantJobs): %v", err)
		}
		if err := <-doneCh; err != nil {
			t.Fatalf("shardStep returned unexpected error: %v", err)
		}
		if !gotCtxCanceled {
			t.Fatal("StopTenantJobs returned without canceling in-flight single-tenant DML chunk")
		}
	})
}

func TestDMLWorkerRunsUnderDiskFullToFailJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		f.diskFull = true
		r, cfg := f.runner(t, v)
		const sh = ids.ShardID("shard_1")
		jobID := testJobID(0x52)
		called := 0
		cfg.ListShardActiveDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
			if sid != sh || called > 0 {
				return nil, nil
			}
			return []queryprocessor.ActiveDMLTask{{
				TableID: 11,
				JobID:   jobID,
				Tenant:  opt.Some(keyspace.ForTenant(1, "tenant-a")),
				StopSeq: 0,
			}}, nil
		}
		cfg.ExecuteDMLChunk = func(_ context.Context, _ ids.ShardID, task queryprocessor.ActiveDMLTask, _ int) (queryprocessor.DMLChunkOutcome, error) {
			called++
			return queryprocessor.DMLChunkFailed{Reason: reasons.DiskFull}, nil
		}
		r.Start(cfg)
		t.Cleanup(func() { _ = r.Close() })
		r.executor.RunUntilQuiet()
		if called != 1 {
			t.Fatalf("ExecuteDMLChunk called %d times under DISK_FULL, want 1", called)
		}
	})
}

func TestDMLWorkerHalvesChunkOnTooLargeAndRoundRobinsWithDDL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		r, cfg := f.runner(t, v)
		const sh = ids.ShardID("shard_1")
		j1 := testJobID(0x61)
		j2 := testJobID(0x62)
		var sizes []int
		done := false
		cfg.ListShardActiveDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
			if sid != sh || done {
				return nil, nil
			}
			return []queryprocessor.ActiveDMLTask{
				{TableID: 10, JobID: j1, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0},
				{TableID: 10, JobID: j2, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0},
			}, nil
		}
		cfg.ExecuteDMLChunk = func(_ context.Context, _ ids.ShardID, task queryprocessor.ActiveDMLTask, maxRows int) (queryprocessor.DMLChunkOutcome, error) {
			if task.JobID == j1 {
				sizes = append(sizes, maxRows)
				if maxRows > 1 {
					return queryprocessor.DMLChunkTooLarge{}, nil
				}
				done = true
				return queryprocessor.DMLChunkAdvanced{ProcessedRows: 1, Done: true}, nil
			}
			return queryprocessor.DMLChunkAdvanced{ProcessedRows: 1, Done: true}, nil
		}
		r.Start(cfg)
		t.Cleanup(func() { _ = r.Close() })
		r.executor.RunUntilQuiet()
		want := []int{4096, 2048, 1024, 512, 256, 128, 64, 32, 16, 8, 4, 2, 1}
		if !slices.Equal(sizes, want) {
			t.Fatalf("DMLChunkTooLarge maxRows sequence = %v, want %v", sizes, want)
		}
	})

	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, v)
		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("unexpected fatal stop: %v", err) })
		ddlID := testJobID(0x71)
		dmlID := testJobID(0x72)
		var order []string
		ddlRemaining := 2
		dmlRemaining := 2
		cfg := Config{
			WaitFor: func(d ids.EpochMicros) time.Duration {
				return min(max(0, d.Time().Sub(v.WallNow().Time())), time.Minute)
			},
			SyncAllTo:               func(context.Context, logentry.LSN) error { return nil },
			MetaCatalogVersion:      func() logentry.LSN { return 0 },
			MetaLeading:             func() bool { return false },
			ShardLeading:            func(ids.ShardID) bool { return true },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
			IsDiskFull:              func() bool { return false },
			ForegroundCount:         func(ids.ShardID) int { return 0 },
			ListActiveMetaDDLJobs: func(context.Context) ([]queryprocessor.MetaDDLJob, error) {
				if ddlRemaining == 0 {
					return nil, nil
				}
				return []queryprocessor.MetaDDLJob{{
					Record: jobfmt.JobRecord{
						ID:            ddlID,
						Statement:     "START JOB ALTER TABLE t ADD INDEX (k)",
						Status:        jobfmt.StatusRunning{},
						ProcessedRows: 0,
						StartedAt:     1,
						StopSeq:       0,
						Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
						Spec:          jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 1, CatalogVersion: 1},
					},
				}}, nil
			},
			ListShardPendingDDL: func(context.Context, ids.ShardID) ([]queryprocessor.PendingDDLTask, error) {
				if ddlRemaining == 0 {
					return nil, nil
				}
				return []queryprocessor.PendingDDLTask{{JobID: ddlID, TableID: 1}}, nil
			},
			ReadShardProgress: func(context.Context, ids.ShardID, ids.TenantTypeID, ids.JobID) (jobfmt.JobProgress, bool, error) {
				var zero jobfmt.JobProgress
				return zero, false, nil
			},
			SweepOrphanProgress: func(context.Context, ids.ShardID) (opt.Val[int], error) { return opt.Some(0), nil },
			SettleShardTableJobLeases: func(context.Context, ids.ShardID) (bool, bool, error) {
				return false, false, nil
			},
			PromoteDDLJob: func(context.Context, ids.JobID, ids.ObjectID, catalog.SchemaStage) (queryprocessor.StageTransitionResult, error) {
				return queryprocessor.StageTransitionResult{}, nil
			},
			FinalizeDDLJob: func(context.Context, ids.JobID, ids.ObjectID, uint64) (queryprocessor.StageTransitionResult, error) {
				return queryprocessor.StageTransitionResult{}, nil
			},
			FailDDLJob: func(context.Context, ids.JobID, ids.ObjectID, reasons.Error, string) (queryprocessor.StageTransitionResult, error) {
				return queryprocessor.StageTransitionResult{}, nil
			},
			UpdateJobProgress: func(context.Context, ids.JobID, uint64) error { return nil },
			ExecuteDDLChunk: func(context.Context, ids.ShardID, queryprocessor.PendingDDLTask, jobfmt.JobOwner, int, bool) (queryprocessor.ChunkOutcome, error) {
				order = append(order, "ddl")
				ddlRemaining--
				return queryprocessor.ChunkAdvanced{Done: ddlRemaining == 0}, nil
			},
			ReportChunkError:     func(context.Context, ids.ShardID, ids.JobID, error) {},
			ReportRetentionError: func(context.Context, ids.ShardID, error) {},
			ReportRetryError:     func(context.Context, ids.ShardID, dberr.ConstMsg, opt.Val[ids.JobID], time.Duration, error) {},
			ReadShardJobSnapshot: func(context.Context, ids.ShardID) (queryprocessor.JobShardSnapshot, error) {
				return queryprocessor.JobShardSnapshot{}, nil
			},
			ReadShardJobSnapshotChunk: func(context.Context, ids.ShardID, opt.Val[queryprocessor.JobScanCursor], int) (queryprocessor.JobShardSnapshotChunk, error) {
				return queryprocessor.JobShardSnapshotChunk{}, nil
			},
			DeleteShardJobs: func(context.Context, ids.ShardID, []queryprocessor.FinishedJobRef) (int, bool, error) {
				return 0, false, nil
			},
			ListShardActiveDMLJobs: func(context.Context, ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
				if dmlRemaining == 0 {
					return nil, nil
				}
				return []queryprocessor.ActiveDMLTask{{TableID: 2, JobID: dmlID, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0}}, nil
			},
			ExecuteDMLChunk: func(context.Context, ids.ShardID, queryprocessor.ActiveDMLTask, int) (queryprocessor.DMLChunkOutcome, error) {
				order = append(order, "dml")
				dmlRemaining--
				return queryprocessor.DMLChunkAdvanced{Done: dmlRemaining == 0}, nil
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
		r.Start(cfg)
		t.Cleanup(func() { _ = r.Close() })
		r.executor.RunUntilQuiet()
		want := []string{"ddl", "dml", "ddl", "dml"}
		if !slices.Equal(order, want) {
			t.Fatalf("DDL/DML scheduling order = %v, want %v", order, want)
		}
	})
}

func TestDMLWorkerFairnessOnConflictTooLargeAndGradualGrowth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		r, cfg := f.runner(t, v)
		const sh = ids.ShardID("shard_1")
		j1 := testJobID(0x81)
		j2 := testJobID(0x82)
		j2Done := false
		var j1Sizes []int
		j1Calls := 0
		cfg.ListShardActiveDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
			if sid != sh {
				return nil, nil
			}
			tasks := []queryprocessor.ActiveDMLTask{{TableID: 10, JobID: j1, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0}}
			if !j2Done {
				tasks = append(tasks, queryprocessor.ActiveDMLTask{TableID: 10, JobID: j2, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0})
			}
			return tasks, nil
		}
		cfg.ExecuteDMLChunk = func(_ context.Context, _ ids.ShardID, task queryprocessor.ActiveDMLTask, maxRows int) (queryprocessor.DMLChunkOutcome, error) {
			if task.JobID == j2 {
				j2Done = true
				return queryprocessor.DMLChunkAdvanced{ProcessedRows: 1, Done: true}, nil
			}
			j1Sizes = append(j1Sizes, maxRows)
			j1Calls++
			if j1Calls == 1 {
				return queryprocessor.DMLChunkConflict{}, nil
			}
			return queryprocessor.DMLChunkTooLarge{}, nil
		}
		r.cfg.Store(&cfg)
		w := r.byID[sh]
		// Step 1: j1 conflicts -> advances cursor to j1, halves 4096 -> 2048,
		// records 10ms jobBackoff, and returns Now() because j2 is eligible.
		next1, err := r.shardStep(t.Context(), w)
		if err != nil || next1 != background.Now() {
			t.Fatalf("step 1 = (%+v, %v), want Now() with j2 eligible", next1, err)
		}
		if w.scope.due(jobBackoff{kind: listShardActiveDML, ID: j1}, 0) {
			t.Fatal("j1 did not record conflict backoff deadline")
		}
		// Step 2: j2 MUST run next (no starvation by j1).
		if _, err := r.shardStep(t.Context(), w); err != nil {
			t.Fatalf("step 2: %v", err)
		}
		if !j2Done {
			t.Fatal("j1 Conflict starved runnable j2")
		}
		// Step 3: while j1 is still within its 10ms conflict backoff, step 3 runs
		// only j2; advancing past conflictBackoffInterval makes j1 eligible for
		// TooLarge (2048 -> 1024) and advances past j1 so j2 runs next.
		j2Done = false
		if _, err := v.Advance(conflictBackoffInterval); err != nil {
			t.Fatal(err)
		}
		next3, err := r.shardStep(t.Context(), w)
		if err != nil || next3 != background.Now() {
			t.Fatalf("step 3 = (%+v, %v), want Now()", next3, err)
		}
		if _, err := r.shardStep(t.Context(), w); err != nil {
			t.Fatalf("step 4: %v", err)
		}
		if !j2Done {
			t.Fatal("j1 TooLarge starved runnable j2")
		}
		if wantSizes := []int{4096, 2048}; !slices.Equal(j1Sizes, wantSizes) {
			t.Fatalf("j1 maxRows = %v, want %v", j1Sizes, wantSizes)
		}
		w.mu.Lock()
		b := w.dmlBudgets[j1]
		gotAfterTooLarge := b.MaxRows(queryprocessor.DMLChunkMaxRows)
		b.OnTooLarge(queryprocessor.DMLChunkMaxRows)
		b.OnTooLarge(queryprocessor.DMLChunkMaxRows)
		w.dmlBudgets[j1] = b
		w.mu.Unlock()
		if gotAfterTooLarge != 1024 {
			t.Fatalf("j1 chunk size after TooLarge = %d, want 1024", gotAfterTooLarge)
		}
		// Successful non-terminal chunk grows gradually instead of snapping to 4096.
		cfg.ExecuteDMLChunk = func(_ context.Context, _ ids.ShardID, task queryprocessor.ActiveDMLTask, maxRows int) (queryprocessor.DMLChunkOutcome, error) {
			return queryprocessor.DMLChunkAdvanced{ProcessedRows: 1, Done: false}, nil
		}
		if _, err := r.runDMLTask(t.Context(), &cfg, w, w.scope.gen(), queryprocessor.ActiveDMLTask{TableID: 10, JobID: j1, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0}, false, 0); err != nil {
			t.Fatalf("runDMLTask(Advanced): %v", err)
		}
		w.mu.Lock()
		grown := w.dmlBudgets[j1].MaxRows(queryprocessor.DMLChunkMaxRows)
		w.mu.Unlock()
		if grown <= 256 || grown >= queryprocessor.DMLChunkMaxRows {
			t.Fatalf("j1 chunk size after 1 success from 256 = %d, want gradual growth strictly between 256 and %d", grown, queryprocessor.DMLChunkMaxRows)
		}
	})
}

func TestDMLWorkerRetriesWhileShardLeadsAndWakesOnMetaLeadership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		r, cfg := f.runner(t, v)
		const sh = ids.ShardID("shard_1")
		jobID := testJobID(0x91)
		var calls int
		metaReady := false
		cfg.ListShardActiveDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
			if sid != sh || calls >= 2 {
				return nil, nil
			}
			return []queryprocessor.ActiveDMLTask{{TableID: 10, JobID: jobID, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0}}, nil
		}
		cfg.ExecuteDMLChunk = func(_ context.Context, _ ids.ShardID, _ queryprocessor.ActiveDMLTask, _ int) (queryprocessor.DMLChunkOutcome, error) {
			calls++
			if !metaReady {
				return queryprocessor.DMLChunkNotLeader{}, nil
			}
			return queryprocessor.DMLChunkAdvanced{ProcessedRows: 1, Done: true}, nil
		}
		w := r.byID[sh]
		w.sweepNeeded.Store(false)
		// While Data Shard still leads, NotLeader from Meta dependency schedules exponential backoff.
		next, err := r.runDMLTask(t.Context(), &cfg, w, w.scope.gen(), queryprocessor.ActiveDMLTask{TableID: 10, JobID: jobID, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0}, false, 0)
		if err != nil || next != background.Until(retryInterval) {
			t.Fatalf("NotLeader while Data Shard leads = (%+v, %v), want Until(%v)", next, err, retryInterval)
		}
		// Losing Data Shard leadership sleeps without a timer.
		f.mu.Lock()
		f.shardLeading[sh] = false
		f.mu.Unlock()
		nextLost, err := r.runDMLTask(t.Context(), &cfg, w, w.scope.gen(), queryprocessor.ActiveDMLTask{TableID: 10, JobID: jobID, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0}, false, 0)
		if err != nil || nextLost != background.Idle() {
			t.Fatalf("NotLeader after losing Data Shard leadership = (%+v, %v), want Idle()", nextLost, err)
		}
		// Meta leadership start wakes sleeping Data Shard workers without setting sweepNeeded.
		// Start with Data Shard paused so w parks with no timer, then resume and wake via Meta.
		calls = 0
		f.mu.Lock()
		f.shardLeading[sh] = false
		f.mu.Unlock()
		metaReady = true
		r.Start(cfg)
		t.Cleanup(func() { _ = r.Close() })
		r.executor.RunUntilQuiet()
		if calls != 0 {
			t.Fatalf("ExecuteDMLChunk ran %d times while shard was not leading", calls)
		}
		f.mu.Lock()
		f.shardLeading[sh] = true
		f.mu.Unlock()
		w.sweepNeeded.Store(false)
		r.ResetTerm(shardmap.MetaID)
		r.WakeShard(shardmap.MetaID, true)
		r.executor.RunUntilQuiet()
		if w.sweepNeeded.Load() {
			t.Fatal("WakeShard(meta, true) must not set Data Shard sweepNeeded")
		}
		if calls != 1 {
			t.Fatalf("ExecuteDMLChunk calls after Meta wake = %d, want 1", calls)
		}
	})
}

func TestShardStepRetriesPausedLookupWhenLeaderUnavailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		r, cfg := f.runner(t, v)
		const sh = ids.ShardID("shard_1")
		cfg.IsBackgroundPaused = func(context.Context) (bool, error) {
			return false, dberr.New(reasons.LeaderUnavailable, "meta leader unavailable")
		}
		r.cfg.Store(&cfg)
		w := r.byID[sh]

		next, err := r.shardStep(t.Context(), w)
		if err != nil || next != background.Until(retryInterval) {
			t.Fatalf("shardStep(LeaderUnavailable while ShardLeading=true) = (%+v, %v), want Until(%v)", next, err, retryInterval)
		}
		if _, err := v.Advance(retryInterval); err != nil {
			t.Fatal(err)
		}

		cfg.IsBackgroundPaused = func(context.Context) (bool, error) {
			f.mu.Lock()
			f.shardLeading[sh] = false
			f.mu.Unlock()
			return false, dberr.New(reasons.LeaderUnavailable, "shard leader lost")
		}
		r.cfg.Store(&cfg)
		nextLost, err := r.shardStep(t.Context(), w)
		if err != nil || nextLost != background.Idle() {
			t.Fatalf("shardStep(LeaderUnavailable after losing ShardLeading) = (%+v, %v), want Idle()", nextLost, err)
		}
	})
}
