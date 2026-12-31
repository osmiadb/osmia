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
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

func TestCrossTenantDMLAttachTenantForStopTenantJobsBarrier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		r, cfg := f.runner(t, v)
		const sh = ids.ShardID("shard_1")
		tn := keyspace.ForTenant(1, "tenant-cross-a")
		jobID := testJobID(0x81)
		entered := make(chan struct{})
		var gotCanceled bool
		cfg.ListShardCrossTenantDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.CrossTenantDMLTask, error) {
			if sid != sh {
				return nil, nil
			}
			return []queryprocessor.CrossTenantDMLTask{{
				TableID:      20,
				JobID:        jobID,
				TenantTypeID: 1,
				StopSeq:      2,
			}}, nil
		}
		cfg.ExecuteCrossTenantDMLChunk = func(ctx context.Context, sid ids.ShardID, task queryprocessor.CrossTenantDMLTask, maxRows int, hooks queryprocessor.CrossTenantChunkHooks) (queryprocessor.DMLChunkOutcome, error) {
			if sid != sh || task.JobID != jobID || maxRows != queryprocessor.DMLChunkMaxRows {
				t.Errorf("unexpected args: sid=%s task=%+v maxRows=%d", sid, task, maxRows)
			}
			hooks.AttachTenant(tn)
			close(entered)
			<-ctx.Done()
			gotCanceled = true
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

		if err := r.AwaitStopBarrier(t.Context(), queryprocessor.StopTenantJobs{Tenant: tn}, 0); err != nil {
			t.Fatalf("AwaitStopBarrier(StopTenantJobs): %v", err)
		}
		if err := <-doneCh; err != nil {
			t.Fatalf("shardStep returned error: %v", err)
		}
		if !gotCanceled {
			t.Fatal("StopTenantJobs returned without canceling attached cross-tenant DML chunk")
		}
	})
}

func TestCrossTenantDMLFinalizeFoldsBeforeWakingSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		r, cfg := f.runner(t, v)
		jobID := testJobID(0x82)
		var events []string
		var finalizedRows uint64
		done := false

		cfg.ListActiveMetaDMLJobs = func(context.Context) ([]queryprocessor.MetaDMLJob, error) {
			if done {
				return nil, nil
			}
			return []queryprocessor.MetaDMLJob{{
				Record: jobfmt.JobRecord{
					ID:            jobID,
					Statement:     "",
					Status:        jobfmt.StatusRunning{},
					ProcessedRows: 0,
					StartedAt:     1,
					StopSeq:       0,
					Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
					Spec: jobfmt.DMLJobSpec{
						Scope:             jobfmt.DMLCrossTenant{},
						Statement:         jobfmt.DMLUpdate{},
						TargetNamespaceID: opt.Some(ids.ObjectID(1)),
						TargetTableID:     42,
						FrozenNow:         1,
					},
				},
				Spec: jobfmt.DMLJobSpec{
					Scope:             jobfmt.DMLCrossTenant{},
					Statement:         jobfmt.DMLUpdate{},
					TargetNamespaceID: opt.Some(ids.ObjectID(1)),
					TargetTableID:     42,
					FrozenNow:         1,
				},
				MetaCatalogVersion: 7,
				TenantTypeID:       1,
				Reservation:        opt.Some(catalog.DMLSlotReservation{JobID: jobID, StopSeq: 0, Paused: false}),
			}}, nil
		}
		cfg.SyncAllTo = func(_ context.Context, ver logentry.LSN) error {
			events = append(events, "sync")
			return nil
		}
		cfg.ReadShardProgress = func(_ context.Context, sid ids.ShardID, _ ids.TenantTypeID, jid ids.JobID) (jobfmt.JobProgress, bool, error) {
			if jid != jobID {
				var zero jobfmt.JobProgress
				return zero, false, nil
			}
			events = append(events, "read:"+string(sid))
			rows := uint64(3)
			if sid == "shard_2" {
				rows = 5
			}
			return jobfmt.JobProgress{
				JobID:         jid,
				StopSeq:       0,
				ProcessedRows: rows,
				Cursor:        jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1},
			}, true, nil
		}
		cfg.FinalizeCrossTenantDMLJob = func(_ context.Context, jid ids.JobID, tblID ids.ObjectID, processed uint64) (queryprocessor.StageTransitionResult, error) {
			for _, sid := range []ids.ShardID{"shard_1", "shard_2"} {
				if r.byID[sid].sweepNeeded.Load() {
					t.Errorf("sweepNeeded set on %s before FinalizeCrossTenantDMLJob ran", sid)
				}
			}
			events = append(events, "finalize")
			finalizedRows = processed
			done = true
			return queryprocessor.StageTransitionResult{CatalogVersion: 9, Done: true}, nil
		}
		cfg.SweepOrphanProgress = func(_ context.Context, sid ids.ShardID) (opt.Val[int], error) {
			events = append(events, "sweep:"+string(sid))
			return opt.Some(1), nil
		}

		r.cfg.Store(&cfg)
		for _, sid := range []ids.ShardID{"shard_1", "shard_2"} {
			r.byID[sid].sweepNeeded.Store(false)
		}
		var catSyncBlocked bool
		var stepSyncedVer logentry.LSN
		_, _, _, stopErr, done := r.metaDMLStep(t.Context(), &cfg, r.metaScope.gen(), &catSyncBlocked, &stepSyncedVer, 0)
		if done || stopErr != nil {
			t.Fatalf("metaDMLStep = (done=%t, err=%v), want (false, nil)", done, stopErr)
		}

		if finalizedRows != 8 {
			t.Fatalf("finalized rows = %d, want 8", finalizedRows)
		}
		finIdx := slices.Index(events, "finalize")
		if finIdx < 0 {
			t.Fatalf("finalize not called; events=%v", events)
		}
		for _, sid := range []ids.ShardID{"shard_1", "shard_2"} {
			if !r.byID[sid].sweepNeeded.Load() {
				t.Fatalf("shard %s sweep was not requested after finalize: events=%v", sid, events)
			}
		}
	})
}

func TestCrossTenantDMLWorkerRunsUnderDiskFullAndHalvesOnTooLarge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		f.diskFull = true
		r, cfg := f.runner(t, v)
		const sh = ids.ShardID("shard_1")
		jobID := testJobID(0x83)
		called := 0
		cfg.ListShardCrossTenantDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.CrossTenantDMLTask, error) {
			if sid != sh || called > 0 {
				return nil, nil
			}
			return []queryprocessor.CrossTenantDMLTask{{
				TableID:      30,
				JobID:        jobID,
				TenantTypeID: 1,
				StopSeq:      0,
			}}, nil
		}
		cfg.ExecuteCrossTenantDMLChunk = func(_ context.Context, _ ids.ShardID, task queryprocessor.CrossTenantDMLTask, _ int, hooks queryprocessor.CrossTenantChunkHooks) (queryprocessor.DMLChunkOutcome, error) {
			called++
			bctx := hooks.BeforeBarrier()
			if bctx.Err() != nil {
				t.Errorf("BeforeBarrier returned canceled context: %v", bctx.Err())
			}
			if err := r.AwaitStopBarrier(bctx, queryprocessor.StopOneJob{JobID: task.JobID, StopSeq: task.StopSeq + 1}, 0); err != nil {
				t.Errorf("AwaitStopBarrier after BeforeBarrier failed: %v", err)
			}
			return queryprocessor.DMLChunkFailed{Reason: reasons.DiskFull}, nil
		}
		r.Start(cfg)
		t.Cleanup(func() { _ = r.Close() })
		r.executor.RunUntilQuiet()
		if called != 1 {
			t.Fatalf("ExecuteCrossTenantDMLChunk called %d times under DISK_FULL, want 1", called)
		}
	})

	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		r, cfg := f.runner(t, v)
		const sh = ids.ShardID("shard_1")
		jobID := testJobID(0x84)
		var sizes []int
		done := false
		cfg.ListShardCrossTenantDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.CrossTenantDMLTask, error) {
			if sid != sh || done {
				return nil, nil
			}
			return []queryprocessor.CrossTenantDMLTask{{
				TableID:      31,
				JobID:        jobID,
				TenantTypeID: 1,
				StopSeq:      0,
			}}, nil
		}
		cfg.ExecuteCrossTenantDMLChunk = func(_ context.Context, _ ids.ShardID, _ queryprocessor.CrossTenantDMLTask, maxRows int, _ queryprocessor.CrossTenantChunkHooks) (queryprocessor.DMLChunkOutcome, error) {
			sizes = append(sizes, maxRows)
			switch len(sizes) {
			case 1:
				return queryprocessor.DMLChunkTooLarge{}, nil
			case 2:
				return queryprocessor.DMLChunkConflict{}, nil
			default:
				done = true
				return queryprocessor.DMLChunkAdvanced{ProcessedRows: 4, Done: true}, nil
			}
		}
		r.cfg.Store(&cfg)
		w := r.byID[sh]
		for step := range 3 {
			if step == 2 {
				// Advance past step 2's conflictBackoffInterval before retrying.
				if _, err := v.Advance(conflictBackoffInterval); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatalf("shardStep: %v", err)
			}
		}
		want := []int{queryprocessor.DMLChunkMaxRows, queryprocessor.DMLChunkMaxRows / 2, queryprocessor.DMLChunkMaxRows / 4}
		if !slices.Equal(sizes, want) {
			t.Fatalf("chunk sizes = %v, want %v", sizes, want)
		}
	})
}

func TestMetaDMLStepUpdatesRunningProgressUnlessDiskFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		r, cfg := f.runner(t, v)
		jobID := testJobID(0x85)
		spec := jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLCrossTenant{},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.Some(ids.ObjectID(1)),
			TargetTableID:     50,
			FrozenNow:         1,
		}
		var updates []uint64
		cfg.ListActiveMetaDMLJobs = func(context.Context) ([]queryprocessor.MetaDMLJob, error) {
			return []queryprocessor.MetaDMLJob{{
				Record: jobfmt.JobRecord{
					ID:            jobID,
					Statement:     "",
					Status:        jobfmt.StatusRunning{},
					ProcessedRows: 2,
					StartedAt:     1,
					StopSeq:       0,
					Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
					Spec:          spec,
				},
				Spec:               spec,
				MetaCatalogVersion: 1,
				TenantTypeID:       1,
				Reservation:        opt.Some(catalog.DMLSlotReservation{JobID: jobID, StopSeq: 0, Paused: false}),
			}}, nil
		}
		cfg.ReadShardProgress = func(_ context.Context, sid ids.ShardID, _ ids.TenantTypeID, jid ids.JobID) (jobfmt.JobProgress, bool, error) {
			if sid == "shard_1" {
				return jobfmt.JobProgress{
					JobID:         jid,
					StopSeq:       0,
					ProcessedRows: 4,
					Cursor:        jobfmt.CursorAfterTenant{TenantID: "a"},
				}, true, nil
			}
			return jobfmt.JobProgress{
				JobID:         jid,
				StopSeq:       0,
				ProcessedRows: 7,
				Cursor:        jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1},
			}, true, nil
		}
		cfg.UpdateJobProgress = func(_ context.Context, jid ids.JobID, rows uint64) error {
			if jid != jobID {
				t.Errorf("UpdateJobProgress jobID = %s, want %s", jid, jobID)
			}
			updates = append(updates, rows)
			return nil
		}
		cfg.FinalizeCrossTenantDMLJob = func(context.Context, ids.JobID, ids.ObjectID, uint64) (queryprocessor.StageTransitionResult, error) {
			t.Fatal("FinalizeCrossTenantDMLJob called while shard_1 still incomplete")
			return queryprocessor.StageTransitionResult{}, nil
		}
		r.cfg.Store(&cfg)

		// DISK_FULL skips periodic progress updates.
		f.mu.Lock()
		f.diskFull = true
		f.mu.Unlock()
		var catSyncBlocked bool
		var stepSyncedVer logentry.LSN
		active, _, _, _, _ := r.metaDMLStep(t.Context(), &cfg, r.metaScope.gen(), &catSyncBlocked, &stepSyncedVer, 0)
		if !active || len(updates) != 0 {
			t.Fatalf("under DISK_FULL: active=%t updates=%v, want true []", active, updates)
		}

		// With disk available, metaDMLStep sums all shards' 0x27 ProcessedRows (4 + 7 = 11) and updates Meta 0x06.
		f.mu.Lock()
		f.diskFull = false
		f.mu.Unlock()
		active, _, _, _, _ = r.metaDMLStep(t.Context(), &cfg, r.metaScope.gen(), &catSyncBlocked, &stepSyncedVer, 0)
		if !active || !slices.Equal(updates, []uint64{11}) {
			t.Fatalf("normal disk: active=%t updates=%v, want true [11]", active, updates)
		}
	})
}
