package jobrunner

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"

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
			SyncAllTo:          func(context.Context, logentry.LSN) error { return nil },
			MetaLeading:        func() bool { return false },
			ShardLeading:       func(ids.ShardID) bool { return true },
			IsBackgroundPaused: func(context.Context) (bool, error) { return false, nil },
			IsDiskFull:         func() bool { return false },
			ForegroundCount:    func(ids.ShardID) int { return 0 },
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
			ReadShardJobSnapshot: func(context.Context, ids.ShardID) (queryprocessor.JobShardSnapshot, error) {
				return queryprocessor.JobShardSnapshot{}, nil
			},
			ReadShardJobSnapshotChunk: func(context.Context, ids.ShardID, opt.Val[ids.JobID], int) (queryprocessor.JobShardSnapshotChunk, error) {
				return queryprocessor.JobShardSnapshotChunk{}, nil
			},
			DeleteShardJobs: func(context.Context, ids.ShardID, []ids.JobID) (int, bool, error) { return 0, false, nil },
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
