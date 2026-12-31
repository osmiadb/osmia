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
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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

	ref := func(id ids.JobID) queryprocessor.FinishedJobRef {
		return queryprocessor.FinishedJobRef{ID: id, Tenant: keyspace.NoTenant()}
	}
	tnA := keyspace.ForTenant(1, "tenant-a")
	refA := func(id ids.JobID) queryprocessor.FinishedJobRef {
		return queryprocessor.FinishedJobRef{ID: id, Tenant: tnA}
	}

	// Exact 14-day boundary is retained; 14d + 1µs is evicted.
	plan := PlanRetention([]queryprocessor.FinishedJobInfo{
		{ID: jNew, FinishedAt: at(-time.Hour), Bytes: 100},
		{ID: jExact, FinishedAt: at(-maxAge), Bytes: 100},
		{ID: jExpired, Tenant: tnA, FinishedAt: at(-maxAge - time.Microsecond), Bytes: 100},
	}, now, maxAge, 1000, 10)
	if !slices.Equal(plan.Evict, []queryprocessor.FinishedJobRef{refA(jExpired)}) || plan.More {
		t.Fatalf("age boundary plan = %+v, want [%+v] more=false", plan, refA(jExpired))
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
	if !slices.Equal(capPlan.Evict, []queryprocessor.FinishedJobRef{ref(j1)}) || capPlan.More {
		t.Fatalf("byte cap plan = %+v, want oldest tie-broken [%+v]", capPlan, ref(j1))
	}

	// maxDelete caps eviction batch and reports More=true.
	batchPlan := PlanRetention([]queryprocessor.FinishedJobInfo{
		{ID: j1, FinishedAt: at(-3 * time.Hour), Bytes: 60},
		{ID: j2, FinishedAt: at(-2 * time.Hour), Bytes: 60},
		{ID: j3, FinishedAt: at(-1 * time.Hour), Bytes: 60},
	}, now, maxAge, 60, 1)
	if !slices.Equal(batchPlan.Evict, []queryprocessor.FinishedJobRef{ref(j1)}) || !batchPlan.More {
		t.Fatalf("batch cap plan = %+v, want [%+v] more=true", batchPlan, ref(j1))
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
		r.policy = retentionPolicy{maxAge: DefaultRetentionMaxAge, maxBytes: 50, maxDelete: 10, scanChunk: queryprocessor.JobScanChunk}
		readSnap := func(sid ids.ShardID) queryprocessor.JobShardSnapshot {
			mu.Lock()
			defer mu.Unlock()
			snap := queryprocessor.JobShardSnapshot{
				Counts:        queryprocessor.JobShardCounts{ShardID: sid},
				DeletableUpTo: ids.EpochMicrosOf(wallNow),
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
			return snap
		}
		cfg.ReadShardJobSnapshot = func(_ context.Context, sid ids.ShardID) (queryprocessor.JobShardSnapshot, error) {
			return readSnap(sid), nil
		}
		cfg.ReadShardJobSnapshotChunk = func(_ context.Context, sid ids.ShardID, _ opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
			snap := readSnap(sid)
			return queryprocessor.JobShardSnapshotChunk{
				Counts:        snap.Counts,
				Finished:      snap.Finished,
				DeletableUpTo: snap.DeletableUpTo,
			}, nil
		}
		cfg.DeleteShardJobs = func(_ context.Context, sid ids.ShardID, jobs []queryprocessor.FinishedJobRef) (int, bool, error) {
			mu.Lock()
			defer mu.Unlock()
			if f.paused {
				return 0, true, nil
			}
			kept := recs[sid][:0]
			n := 0
			for _, rec := range recs[sid] {
				if slices.ContainsFunc(jobs, func(ref queryprocessor.FinishedJobRef) bool { return ref.ID == rec.id }) && rec.finishedAt.IsSome() {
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

func TestRetentionErrorReportsAndBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		r, cfg := f.runner(t, v)

		type errReport struct {
			shardID ids.ShardID
			err     error
		}
		var (
			mu      sync.Mutex
			reports []errReport
			curErr  = dberr.New(reasons.ServerBusy, "server busy")
		)
		cfg.ReportRetentionError = func(_ context.Context, sid ids.ShardID, err error) {
			mu.Lock()
			reports = append(reports, errReport{shardID: sid, err: err})
			mu.Unlock()
		}
		cfg.ReadShardJobSnapshotChunk = func(_ context.Context, sid ids.ShardID, _ opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
			mu.Lock()
			err := curErr
			mu.Unlock()
			if err != nil {
				return queryprocessor.JobShardSnapshotChunk{}, err
			}
			return queryprocessor.JobShardSnapshotChunk{Counts: queryprocessor.JobShardCounts{ShardID: sid}}, nil
		}
		bind(r, cfg)

		// Consecutive errors double backoff from 100ms up to 1m, stopping any 100ms spin.
		wantDelays := []time.Duration{
			100 * time.Millisecond,
			200 * time.Millisecond,
			400 * time.Millisecond,
			800 * time.Millisecond,
			1600 * time.Millisecond,
			3200 * time.Millisecond,
			6400 * time.Millisecond,
			12800 * time.Millisecond,
			25600 * time.Millisecond,
			51200 * time.Millisecond,
			time.Minute,
			time.Minute,
		}
		for i, want := range wantDelays {
			next, err := r.retentionStep(t.Context(), r.metaRetention)
			if err != nil {
				t.Fatalf("retentionStep returned unexpected fatal err: %v", err)
			}
			if next != background.After(want) {
				t.Fatalf("backoff delay step %d = %+v, want After(%s)", i, next, want)
			}
		}
		mu.Lock()
		gotReports := len(reports)
		mu.Unlock()
		if gotReports != 12 {
			t.Fatalf("ReportRetentionError calls = %d, want 12", gotReports)
		}

		// Permanent error in chunk 2 must NOT reset backoff when chunk 1 succeeds.
		r.metaRetention.clearMetrics()
		cfg.ReadShardJobSnapshotChunk = func(_ context.Context, sid ids.ShardID, start opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
			if !start.IsSome() {
				return queryprocessor.JobShardSnapshotChunk{
					Counts: queryprocessor.JobShardCounts{ShardID: sid, Running: 1},
					Next:   opt.Some(queryprocessor.JobScanCursor{}),
				}, nil
			}
			return queryprocessor.JobShardSnapshotChunk{}, dberr.New(reasons.ServerBusy, "transient chunk 2")
		}
		bind(r, cfg)
		for _, want := range []time.Duration{100 * time.Millisecond, 200 * time.Millisecond} {
			// Step 1: chunk 1 returns Now().
			n1, err := r.retentionStep(t.Context(), r.metaRetention)
			if err != nil || n1 != background.Now() {
				t.Fatalf("chunk 1 = (%+v, %v), want Now()", n1, err)
			}
			// Step 2: chunk 2 fails.
			n2, err := r.retentionStep(t.Context(), r.metaRetention)
			if err != nil || n2 != background.After(want) {
				t.Fatalf("chunk 2 = (%+v, %v), want After(%s)", n2, err, want)
			}
		}

		// A clean full step resets backoff back to base.
		cfg.ReadShardJobSnapshotChunk = func(_ context.Context, sid ids.ShardID, _ opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
			return queryprocessor.JobShardSnapshotChunk{Counts: queryprocessor.JobShardCounts{ShardID: sid}}, nil
		}
		bind(r, cfg)
		if _, err := r.retentionStep(t.Context(), r.metaRetention); err != nil {
			t.Fatal(err)
		}
		cfg.ReadShardJobSnapshotChunk = func(context.Context, ids.ShardID, opt.Val[queryprocessor.JobScanCursor], int) (queryprocessor.JobShardSnapshotChunk, error) {
			return queryprocessor.JobShardSnapshotChunk{}, dberr.New(reasons.ServerBusy, "transient")
		}
		bind(r, cfg)
		resetNext, err := r.retentionStep(t.Context(), r.metaRetention)
		if err != nil || resetNext != background.After(retentionErrBackoffBase) {
			t.Fatalf("post-reset error next = (%+v, %v), want After(%v)", resetNext, err, retentionErrBackoffBase)
		}

		// LEADER_UNAVAILABLE after losing own-shard leadership clears metrics without invoking ReportRetentionError.
		mu.Lock()
		beforeLeaderLost := len(reports)
		mu.Unlock()
		cfg.ReadShardJobSnapshotChunk = func(context.Context, ids.ShardID, opt.Val[queryprocessor.JobScanCursor], int) (queryprocessor.JobShardSnapshotChunk, error) {
			f.mu.Lock()
			f.metaLeading = false
			f.mu.Unlock()
			return queryprocessor.JobShardSnapshotChunk{}, dberr.New(reasons.LeaderUnavailable, "lost")
		}
		bind(r, cfg)
		llNext, err := r.retentionStep(t.Context(), r.metaRetention)
		if err != nil || llNext != (background.Idle()) {
			t.Fatalf("LEADER_UNAVAILABLE step = (%+v, %v), want empty Next", llNext, err)
		}
		mu.Lock()
		afterLeaderLost := len(reports)
		mu.Unlock()
		if afterLeaderLost != beforeLeaderLost {
			t.Fatalf("LEADER_UNAVAILABLE called ReportRetentionError (%d -> %d)", beforeLeaderLost, afterLeaderLost)
		}
	})
}

func TestWakeMetaDoesNotScanRetentionAndChunkedScanBoundsWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		r, cfg := f.runner(t, v)

		var (
			mu        sync.Mutex
			metaScans int
		)
		cfg.ReadShardJobSnapshotChunk = func(_ context.Context, sid ids.ShardID, _ opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
			if sid == shardmap.MetaID {
				mu.Lock()
				metaScans++
				mu.Unlock()
			}
			return queryprocessor.JobShardSnapshotChunk{Counts: queryprocessor.JobShardCounts{ShardID: sid}}, nil
		}
		r.Start(cfg)
		r.executor.RunUntilQuiet()

		// 20 WakeMeta calls without any 0x06/ControlState change trigger 0 retention scans.
		mu.Lock()
		metaScans = 0
		mu.Unlock()
		for range 20 {
			r.WakeMeta()
			r.executor.RunUntilQuiet()
		}
		mu.Lock()
		gotAfterWakeMeta := metaScans
		mu.Unlock()
		if gotAfterWakeMeta != 0 {
			t.Fatalf("20 WakeMeta calls triggered %d Meta retention scans, want 0", gotAfterWakeMeta)
		}

		// WakeRetention triggers exactly 1 Meta retention scan.
		r.WakeRetention(shardmap.MetaID)
		r.executor.RunUntilQuiet()
		mu.Lock()
		gotAfterWakeRet := metaScans
		mu.Unlock()
		if gotAfterWakeRet != 1 {
			t.Fatalf("WakeRetention(meta) triggered %d scans, want 1", gotAfterWakeRet)
		}

		// WakeShard(meta, true) (leadership acquisition) also invalidates Meta retention.
		mu.Lock()
		metaScans = 0
		mu.Unlock()
		r.WakeShard(shardmap.MetaID, true)
		r.executor.RunUntilQuiet()
		mu.Lock()
		gotAfterLead := metaScans
		mu.Unlock()
		if gotAfterLead != 1 {
			t.Fatalf("WakeShard(meta, true) triggered %d scans, want 1", gotAfterLead)
		}
	})

	// Verify retentionStep scans at most scanChunk records per step and caches
	// metrics only after the final chunk completes.
	v := clock.NewVirtual(clock.Real{})
	f := newFakeHarness()
	r, cfg := f.runner(t, v)
	base := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	now := ids.EpochMicrosOf(base)
	expired := ids.EpochMicrosOf(base.Add(-15 * 24 * time.Hour))
	items := []queryprocessor.FinishedJobInfo{
		{ID: testJobID(1), FinishedAt: expired, Bytes: 10},
		{ID: testJobID(2), FinishedAt: expired, Bytes: 10},
		{ID: testJobID(3), FinishedAt: now, Bytes: 10},
		{ID: testJobID(4), FinishedAt: now, Bytes: 10},
		{ID: testJobID(5), FinishedAt: now, Bytes: 10},
	}
	var (
		scanSizes []int
		evicted   []ids.JobID
		nextIdx   int
	)
	r.policy = retentionPolicy{maxAge: DefaultRetentionMaxAge, maxBytes: 1000, maxDelete: 10, scanChunk: 2}
	cfg.ReadShardJobSnapshotChunk = func(_ context.Context, sid ids.ShardID, startFrom opt.Val[queryprocessor.JobScanCursor], limit int) (queryprocessor.JobShardSnapshotChunk, error) {
		if sid != shardmap.MetaID {
			return queryprocessor.JobShardSnapshotChunk{Counts: queryprocessor.JobShardCounts{ShardID: sid}}, nil
		}
		startIdx := 0
		if startFrom.IsSome() {
			startIdx = nextIdx
		}
		endIdx := min(startIdx+limit, len(items))
		batch := items[startIdx:endIdx]
		scanSizes = append(scanSizes, len(batch))
		chunk := queryprocessor.JobShardSnapshotChunk{
			Counts: queryprocessor.JobShardCounts{
				ShardID:     sid,
				Succeeded:   uint64(len(batch)),
				RecordBytes: uint64(len(batch) * 10),
			},
			Finished:      slices.Clone(batch),
			DeletableUpTo: now,
		}
		if endIdx < len(items) {
			nextIdx = endIdx
			chunk.Next = opt.Some(queryprocessor.JobScanCursor{})
		} else {
			nextIdx = 0
		}
		return chunk, nil
	}
	cfg.DeleteShardJobs = func(_ context.Context, _ ids.ShardID, refsToDel []queryprocessor.FinishedJobRef) (int, bool, error) {
		for _, ref := range refsToDel {
			evicted = append(evicted, ref.ID)
		}
		items = slices.DeleteFunc(items, func(it queryprocessor.FinishedJobInfo) bool {
			return slices.ContainsFunc(refsToDel, func(ref queryprocessor.FinishedJobRef) bool { return ref.ID == it.ID })
		})
		return len(refsToDel), false, nil
	}
	bind(r, cfg)

	n1, err := r.retentionStep(t.Context(), r.metaRetention)
	if err != nil || n1 != background.Now() || len(evicted) != 0 {
		t.Fatalf("step 1 = (%+v, %v, evicted=%v), want Now() and 0 evicted", n1, err, evicted)
	}
	if _, cached := r.metaRetention.cachedIfFresh(); cached {
		t.Fatal("partial chunk prematurely populated cached metrics")
	}
	n2, err := r.retentionStep(t.Context(), r.metaRetention)
	if err != nil || n2 != background.Now() || len(evicted) != 0 {
		t.Fatalf("step 2 = (%+v, %v, evicted=%v), want Now() and 0 evicted", n2, err, evicted)
	}
	n3, err := r.retentionStep(t.Context(), r.metaRetention)
	if err != nil || n3 != background.Now() {
		t.Fatalf("step 3 = (%+v, %v), want Now() after deleting expired jobs", n3, err)
	}
	if !slices.Equal(scanSizes, []int{2, 2, 1}) {
		t.Fatalf("scanSizes = %v, want [2 2 1]", scanSizes)
	}
	wantEvicted := []ids.JobID{testJobID(1), testJobID(2)}
	slices.SortFunc(evicted, func(a, b ids.JobID) int { return a.Compare(b) })
	if !slices.Equal(evicted, wantEvicted) {
		t.Fatalf("evicted = %v, want %v", evicted, wantEvicted)
	}
}

func TestRetentionInvalidationDuringChunkedScanRescans(t *testing.T) {
	v := clock.NewVirtual(clock.Real{})
	f := newFakeHarness()
	r, cfg := f.runner(t, v)
	r.policy.scanChunk = 1

	// Each full scan has two chunks. A job record changes while the first
	// scan reads its second chunk.
	fullScans := 0
	cfg.ReadShardJobSnapshotChunk = func(_ context.Context, sid ids.ShardID, start opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
		chunk := queryprocessor.JobShardSnapshotChunk{Counts: queryprocessor.JobShardCounts{ShardID: sid, Running: 1}}
		if !start.IsSome() {
			fullScans++
			chunk.Next = opt.Some(queryprocessor.JobScanCursor{})
			return chunk, nil
		}
		if fullScans == 1 {
			r.WakeRetention(shardmap.MetaID)
		} else {
			chunk.Counts = queryprocessor.JobShardCounts{ShardID: sid, Paused: 1}
		}
		return chunk, nil
	}
	bind(r, cfg)

	// No background task is started, so only the returned Next asks for more
	// work.
	for steps, more := 0, true; more; steps++ {
		if steps == 10 {
			t.Fatal("retention did not settle in 10 steps")
		}
		next, err := r.retentionStep(t.Context(), r.metaRetention)
		if err != nil {
			t.Fatal(err)
		}
		more = next == background.Now()
	}
	if fullScans != 2 {
		t.Fatalf("full scans = %d, want 2", fullScans)
	}
	got, cached := r.metaRetention.cachedIfFresh()
	want := queryprocessor.JobShardCounts{ShardID: shardmap.MetaID, Running: 1, Paused: 1}
	if !cached || got != want {
		t.Fatalf("cached metrics = (%+v, %t), want %+v", got, cached, want)
	}
}

func TestInvalidateJobMetricsDoesNotWakeOrRestartRetention(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		r, cfg := f.runner(t, v)

		var (
			mu          sync.Mutex
			retScans    int
			metricReads int
			recordBytes uint64 = 100
		)
		cfg.ReadShardJobSnapshotChunk = func(_ context.Context, sid ids.ShardID, _ opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
			if sid == shardmap.MetaID {
				mu.Lock()
				retScans++
				rb := recordBytes
				mu.Unlock()
				return queryprocessor.JobShardSnapshotChunk{Counts: queryprocessor.JobShardCounts{ShardID: sid, RecordBytes: rb}}, nil
			}
			return queryprocessor.JobShardSnapshotChunk{Counts: queryprocessor.JobShardCounts{ShardID: sid}}, nil
		}
		cfg.ReadShardJobSnapshot = func(_ context.Context, sid ids.ShardID) (queryprocessor.JobShardSnapshot, error) {
			mu.Lock()
			if sid == shardmap.MetaID {
				metricReads++
			}
			rb := recordBytes
			mu.Unlock()
			return queryprocessor.JobShardSnapshot{Counts: queryprocessor.JobShardCounts{ShardID: sid, RecordBytes: rb}}, nil
		}
		r.Start(cfg)
		r.executor.RunUntilQuiet()

		mu.Lock()
		retScans = 0
		metricReads = 0
		recordBytes = 512
		mu.Unlock()

		// InvalidateJobMetrics forces the next JobMetrics call to refresh
		// without waking any retention scan.
		r.InvalidateJobMetrics(shardmap.MetaID)
		r.executor.RunUntilQuiet()
		mu.Lock()
		scansAfterInv := retScans
		mu.Unlock()
		if scansAfterInv != 0 {
			t.Fatalf("InvalidateJobMetrics woke %d retention scans, want 0", scansAfterInv)
		}
		ms, err := r.JobMetrics()
		if err != nil {
			t.Fatal(err)
		}
		var gotBytes uint64
		for _, m := range ms {
			if m.ShardID == shardmap.MetaID {
				gotBytes = m.RecordBytes
			}
		}
		if gotBytes != 512 {
			t.Fatalf("JobMetrics after InvalidateJobMetrics = %d, want 512", gotBytes)
		}
		mu.Lock()
		reads := metricReads
		mu.Unlock()
		if reads != 1 {
			t.Fatalf("ReadShardJobSnapshot calls = %d, want 1", reads)
		}
	})

	// Mid-scan InvalidateJobMetrics must NOT restart the retention scan and
	// must prevent the completed scan from overwriting the cache with stale bytes.
	v := clock.NewVirtual(clock.Real{})
	f := newFakeHarness()
	r, cfg := f.runner(t, v)
	r.policy.scanChunk = 1
	fullScans := 0
	cfg.ReadShardJobSnapshotChunk = func(_ context.Context, sid ids.ShardID, start opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
		if !start.IsSome() {
			fullScans++
			return queryprocessor.JobShardSnapshotChunk{
				Counts: queryprocessor.JobShardCounts{ShardID: sid, RecordBytes: 10},
				Next:   opt.Some(queryprocessor.JobScanCursor{}),
			}, nil
		}
		r.InvalidateJobMetrics(shardmap.MetaID)
		return queryprocessor.JobShardSnapshotChunk{
			Counts: queryprocessor.JobShardCounts{ShardID: sid, RecordBytes: 20},
		}, nil
	}
	bind(r, cfg)

	next1, err := r.retentionStep(t.Context(), r.metaRetention)
	if err != nil || next1 != background.Now() {
		t.Fatalf("step 1 = (%+v, %v), want Now()", next1, err)
	}
	next2, err := r.retentionStep(t.Context(), r.metaRetention)
	if err != nil || next2 == background.Now() {
		t.Fatalf("step 2 = (%+v, %v), want not Now() (no restart)", next2, err)
	}
	if fullScans != 1 {
		t.Fatalf("full scans = %d, want 1", fullScans)
	}
	if _, cached := r.metaRetention.cachedIfFresh(); cached {
		t.Fatal("mid-scan InvalidateJobMetrics allowed stale retention scan to populate cache")
	}
}
