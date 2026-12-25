package jobrunner

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func TestPlanRetentionAgeBoundaryByteCapAndUnfinishedExclusion(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	now := ids.EpochMicrosOf(base)
	at := func(d time.Duration) ids.EpochMicros { return ids.EpochMicrosOf(base.Add(d)) }
	maxAge := 14 * 24 * time.Hour

	jExpired := testJobID(1)
	jExact := testJobID(2)
	jNew := testJobID(3)

	// Exact 14-day boundary is retained; 14d + 1µs is evicted.
	plan := PlanRetention([]queryprocessor.FinishedJobInfo{
		{ID: jNew, FinishedAt: at(-time.Hour), Bytes: 100},
		{ID: jExact, FinishedAt: at(-maxAge), Bytes: 100},
		{ID: jExpired, FinishedAt: at(-maxAge - time.Microsecond), Bytes: 100},
	}, now, maxAge, 1000, 10)
	if !slices.Equal(plan.Evict, []ids.JobID{jExpired}) || plan.More {
		t.Fatalf("age boundary plan = %+v, want [%s] more=false", plan, jExpired)
	}
	if oldest, ok := plan.OldestRemaining.Get(); !ok || oldest != at(-maxAge) {
		t.Fatalf("OldestRemaining = (%d, %t), want %d", oldest, ok, at(-maxAge))
	}

	// Byte cap evicts oldest FinishedAt first (with JobID tie-break).
	j1, j2, j3 := testJobID(10), testJobID(11), testJobID(12)
	capPlan := PlanRetention([]queryprocessor.FinishedJobInfo{
		{ID: j3, FinishedAt: at(-1 * time.Minute), Bytes: 50},
		{ID: j2, FinishedAt: at(-2 * time.Minute), Bytes: 50},
		{ID: j1, FinishedAt: at(-2 * time.Minute), Bytes: 50},
	}, now, maxAge, 100, 10)
	if !slices.Equal(capPlan.Evict, []ids.JobID{j1}) || capPlan.More {
		t.Fatalf("byte cap plan = %+v, want oldest tie-broken [%s]", capPlan, j1)
	}

	// maxDelete caps eviction batch and reports More=true.
	batchPlan := PlanRetention([]queryprocessor.FinishedJobInfo{
		{ID: j1, FinishedAt: at(-3 * time.Hour), Bytes: 60},
		{ID: j2, FinishedAt: at(-2 * time.Hour), Bytes: 60},
		{ID: j3, FinishedAt: at(-1 * time.Hour), Bytes: 60},
	}, now, maxAge, 60, 1)
	if !slices.Equal(batchPlan.Evict, []ids.JobID{j1}) || !batchPlan.More {
		t.Fatalf("batch cap plan = %+v, want [%s] more=true", batchPlan, j1)
	}
	if oldest, ok := batchPlan.OldestRemaining.Get(); !ok || oldest != at(-time.Hour) {
		t.Fatalf("batch cap OldestRemaining = (%d, %t), want %d", oldest, ok, at(-time.Hour))
	}
}

type retentionTestRec struct {
	id         ids.JobID
	state      jobfmt.JobState
	finishedAt opt.Val[ids.EpochMicros]
	bytes      int64
}

func TestRetentionWorkerWallClockDiskFullPauseAndLeaderMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()

		var (
			mu         sync.Mutex
			wallNow    = base
			recs       = map[ids.ShardID][]retentionTestRec{}
			deletedIDs []ids.JobID
		)
		jRun := testJobID(1)
		jPause := testJobID(2)
		jDMLFail := testJobID(3)
		jOldFin := testJobID(4)
		jMidFin := testJobID(5)
		jNewFin := testJobID(6)

		recs[shardmap.MetaID] = []retentionTestRec{
			{id: jRun, state: jobfmt.JobStateRunning, bytes: 1000},
			{id: jPause, state: jobfmt.JobStatePaused, bytes: 1000},
			{id: jDMLFail, state: jobfmt.JobStateFailed, bytes: 1000},
			{id: jOldFin, state: jobfmt.JobStateSucceeded, finishedAt: opt.Some(ids.EpochMicrosOf(base.Add(-15 * 24 * time.Hour))), bytes: 40},
			{id: jMidFin, state: jobfmt.JobStateKilled, finishedAt: opt.Some(ids.EpochMicrosOf(base.Add(-2 * time.Hour))), bytes: 40},
			{id: jNewFin, state: jobfmt.JobStateSucceeded, finishedAt: opt.Some(ids.EpochMicrosOf(base.Add(-1 * time.Hour))), bytes: 40},
		}
		recs["shard_1"] = []retentionTestRec{
			{id: testJobID(7), state: jobfmt.JobStateRunning, bytes: 77},
		}

		// Force DISK_FULL and BackgroundPaused first: paused must quiesce silently.
		f.diskFull = true
		f.paused = true

		r, cfg := f.runner(t, v)
		// Synthetic small byte cap (50 bytes) keeps only jNewFin (40B) among finished records,
		// while unfinished records (3000B total) are never evicted.
		r.policy = retentionPolicy{maxAge: DefaultRetentionMaxAge, maxBytes: 50, maxDelete: 10}
		cfg.ReadShardJobSnapshot = func(_ context.Context, sid ids.ShardID) (queryprocessor.JobShardSnapshot, error) {
			mu.Lock()
			defer mu.Unlock()
			snap := queryprocessor.JobShardSnapshot{
				Counts:    queryprocessor.JobShardCounts{ShardID: sid},
				LeaderNow: ids.EpochMicrosOf(wallNow),
			}
			for _, rec := range recs[sid] {
				snap.Counts.RecordBytes += uint64(rec.bytes)
				switch rec.state {
				case jobfmt.JobStateRunning:
					snap.Counts.Running++
				case jobfmt.JobStatePaused:
					snap.Counts.Paused++
				case jobfmt.JobStateSucceeded:
					snap.Counts.Succeeded++
				case jobfmt.JobStateFailed:
					snap.Counts.Failed++
				case jobfmt.JobStateKilled:
					snap.Counts.Killed++
				}
				if fin, ok := rec.finishedAt.Get(); ok {
					snap.Finished = append(snap.Finished, queryprocessor.FinishedJobInfo{
						ID:         rec.id,
						FinishedAt: fin,
						Bytes:      rec.bytes,
					})
				}
			}
			return snap, nil
		}
		cfg.DeleteShardJobs = func(_ context.Context, sid ids.ShardID, jobIDs []ids.JobID) (int, bool, error) {
			mu.Lock()
			defer mu.Unlock()
			if f.paused {
				return 0, true, nil
			}
			kept := recs[sid][:0]
			n := 0
			for _, rec := range recs[sid] {
				if slices.Contains(jobIDs, rec.id) && rec.finishedAt.IsSome() {
					deletedIDs = append(deletedIDs, rec.id)
					n++
					continue
				}
				kept = append(kept, rec)
			}
			recs[sid] = kept
			return n, false, nil
		}

		r.Start(cfg)
		backgroundtest.RunFor(t, r.executor, v, 2*time.Second)
		mu.Lock()
		if len(deletedIDs) != 0 {
			mu.Unlock()
			t.Fatalf("BackgroundPaused evicted %v, want none", deletedIDs)
		}
		mu.Unlock()

		// Unpause while DISK_FULL stays true: retention deletes reclaim space, so
		// jOldFin (expired) and jMidFin (over 50B cap) are evicted while jRun, jPause,
		// jDMLFail, and jNewFin remain.
		f.mu.Lock()
		f.paused = false
		f.mu.Unlock()
		r.WakeAll()
		r.executor.RunUntilQuiet()

		mu.Lock()
		if !slices.Equal(deletedIDs, []ids.JobID{jOldFin, jMidFin}) {
			mu.Unlock()
			t.Fatalf("evicted = %v, want [%s %s]", deletedIDs, jOldFin, jMidFin)
		}
		mu.Unlock()

		// Verify leader-only JobMetrics reports exact post-GC counts.
		metricsNow, err := r.JobMetrics()
		if err != nil {
			t.Fatal(err)
		}
		var sawMeta, sawShard1 bool
		for _, m := range metricsNow {
			if m.ShardID == shardmap.MetaID {
				sawMeta = true
				if m.Running != 1 || m.Paused != 1 || m.Failed != 1 || m.Succeeded != 1 || m.Killed != 0 || m.RecordBytes != 3040 {
					t.Fatalf("meta metrics = %+v, want R=1 P=1 F=1 S=1 K=0 bytes=3040", m)
				}
			}
			if m.ShardID == "shard_1" {
				sawShard1 = true
				if m.Running != 1 || m.RecordBytes != 77 {
					t.Fatalf("shard_1 metrics = %+v, want R=1 bytes=77", m)
				}
			}
		}
		if !sawMeta || !sawShard1 {
			t.Fatalf("JobMetrics missing meta (%t) or shard_1 (%t): %+v", sawMeta, sawShard1, metricsNow)
		}

		// Step down shard_1 leader: JobMetrics must omit shard_1.
		f.mu.Lock()
		f.shardLeading["shard_1"] = false
		f.mu.Unlock()
		metricsAfter, err := r.JobMetrics()
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range metricsAfter {
			if m.ShardID == "shard_1" {
				t.Fatalf("JobMetrics leaked non-led shard_1: %+v", metricsAfter)
			}
		}

		// Advance leader wall clock past 14 days (without touching monotonic clock)
		// and wake retention: jNewFin must be evicted while unfinished records stay.
		mu.Lock()
		wallNow = base.Add(14*24*time.Hour + time.Minute)
		mu.Unlock()
		r.WakeRetention(shardmap.MetaID)
		r.executor.RunUntilQuiet()

		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(deletedIDs, []ids.JobID{jOldFin, jMidFin, jNewFin}) {
			t.Fatalf("after wall-clock advance evicted = %v, want [%s %s %s]", deletedIDs, jOldFin, jMidFin, jNewFin)
		}
		if len(recs[shardmap.MetaID]) != 3 {
			t.Fatalf("remaining unfinished records = %+v, want 3 (RUNNING, PAUSED, DML FAILED)", recs[shardmap.MetaID])
		}
	})
}
