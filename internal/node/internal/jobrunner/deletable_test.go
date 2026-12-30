package jobrunner

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

func TestRetentionWaitsForDAndSizeCapEvictsImmediately(t *testing.T) {
	t.Run("age_due_on_W_only_wakes_at_most_once_per_minute", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			sc := &wallShiftClock{base: v}
			base := ids.EpochMicrosOf(sc.WallNow().Time()).Time()
			tr, err := uptime.Open(nil, "", sc, true)
			if err != nil {
				t.Fatal(err)
			}
			// Finished 13.5 days before base; W jumps 1 day ahead (14.5d > 14d on W, 13.5d < 14d on D).
			finAt := base.Add(-13*24*time.Hour - 12*time.Hour)
			sc.shift(24 * time.Hour)

			f := newFakeHarness()
			r, cfg := f.runner(t, v)
			cfg.WaitFor = tr.WaitFor
			var scans, deletes atomic.Int32
			cfg.ReadShardJobSnapshotChunk = func(_ context.Context, sid ids.ShardID, _ opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
				if sid != shardmap.MetaID {
					return queryprocessor.JobShardSnapshotChunk{
						Counts:        queryprocessor.JobShardCounts{ShardID: sid},
						DeletableUpTo: tr.DeletableUpTo(),
					}, nil
				}
				scans.Add(1)
				return queryprocessor.JobShardSnapshotChunk{
					Counts:        queryprocessor.JobShardCounts{ShardID: sid, Succeeded: 1, RecordBytes: 40},
					Finished:      []queryprocessor.FinishedJobInfo{{ID: testJobID(1), FinishedAt: ids.EpochMicrosOf(finAt), Bytes: 40}},
					DeletableUpTo: tr.DeletableUpTo(),
				}, nil
			}
			cfg.DeleteShardJobs = func(context.Context, ids.ShardID, []queryprocessor.FinishedJobRef) (int, bool, error) {
				deletes.Add(1)
				return 0, false, nil
			}
			r.Start(cfg)
			r.executor.RunUntilQuiet()

			beforeScans := scans.Load()
			for range 10 {
				if _, err := v.Advance(time.Minute); err != nil {
					t.Fatal(err)
				}
				r.executor.RunUntilQuiet()
			}
			if got := deletes.Load(); got != 0 {
				t.Fatalf("deletes while D behind W = %d, want 0", got)
			}
			if got := scans.Load() - beforeScans; got != 0 {
				t.Fatalf("scans in 10m = %d, want 0 (sleep on WaitFor without rescanning)", got)
			}
		})
	})

	t.Run("idle_far_deadline_zero_extra_scans", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			base := ids.EpochMicrosOf(v.WallNow().Time()).Time()
			tr, err := uptime.Open(nil, "", v, true)
			if err != nil {
				t.Fatal(err)
			}
			f := newFakeHarness()
			r, cfg := f.runner(t, v)
			cfg.WaitFor = tr.WaitFor
			var scans atomic.Int32
			cfg.ReadShardJobSnapshotChunk = func(_ context.Context, sid ids.ShardID, _ opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
				if sid != shardmap.MetaID {
					return queryprocessor.JobShardSnapshotChunk{
						Counts:        queryprocessor.JobShardCounts{ShardID: sid},
						DeletableUpTo: tr.DeletableUpTo(),
					}, nil
				}
				scans.Add(1)
				return queryprocessor.JobShardSnapshotChunk{
					Counts:        queryprocessor.JobShardCounts{ShardID: sid, Succeeded: 1, RecordBytes: 40},
					Finished:      []queryprocessor.FinishedJobInfo{{ID: testJobID(1), FinishedAt: ids.EpochMicrosOf(base), Bytes: 40}},
					DeletableUpTo: tr.DeletableUpTo(),
				}, nil
			}
			cfg.DeleteShardJobs = func(context.Context, ids.ShardID, []queryprocessor.FinishedJobRef) (int, bool, error) {
				return 0, false, nil
			}
			r.Start(cfg)
			r.executor.RunUntilQuiet()

			beforeScans := scans.Load()
			if beforeScans != 1 {
				t.Fatalf("initial scans = %d, want 1", beforeScans)
			}
			for range 120 {
				if _, err := v.Advance(time.Minute); err != nil {
					t.Fatal(err)
				}
				r.executor.RunUntilQuiet()
			}
			if got := scans.Load() - beforeScans; got != 0 {
				t.Fatalf("idle scans in 2h = %d, want 0", got)
			}
		})
	})

	t.Run("size_cap_evicts_immediately_while_D_is_behind", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			sc := &wallShiftClock{base: v}
			base := ids.EpochMicrosOf(sc.WallNow().Time()).Time()
			tr, err := uptime.Open(nil, "", sc, true)
			if err != nil {
				t.Fatal(err)
			}
			sc.shift(24 * time.Hour)

			f := newFakeHarness()
			r, cfg := f.runner(t, v)
			cfg.WaitFor = tr.WaitFor
			r.policy.maxBytes = 50
			var mu sync.Mutex
			recs := []queryprocessor.FinishedJobInfo{
				{ID: testJobID(1), FinishedAt: ids.EpochMicrosOf(base.Add(-time.Hour)), Bytes: 40},
				{ID: testJobID(2), FinishedAt: ids.EpochMicrosOf(base), Bytes: 40},
			}
			var deleted []ids.JobID
			cfg.ReadShardJobSnapshotChunk = func(_ context.Context, sid ids.ShardID, _ opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
				mu.Lock()
				defer mu.Unlock()
				if sid != shardmap.MetaID {
					return queryprocessor.JobShardSnapshotChunk{Counts: queryprocessor.JobShardCounts{ShardID: sid}, DeletableUpTo: tr.DeletableUpTo()}, nil
				}
				return queryprocessor.JobShardSnapshotChunk{
					Counts:        queryprocessor.JobShardCounts{ShardID: sid, Succeeded: uint64(len(recs))},
					Finished:      slices.Clone(recs),
					DeletableUpTo: tr.DeletableUpTo(),
				}, nil
			}
			cfg.DeleteShardJobs = func(_ context.Context, _ ids.ShardID, refs []queryprocessor.FinishedJobRef) (int, bool, error) {
				mu.Lock()
				defer mu.Unlock()
				kept := recs[:0]
				n := 0
				for _, rec := range recs {
					if slices.ContainsFunc(refs, func(ref queryprocessor.FinishedJobRef) bool { return ref.ID == rec.ID }) {
						deleted = append(deleted, rec.ID)
						n++
						continue
					}
					kept = append(kept, rec)
				}
				recs = kept
				return n, false, nil
			}
			r.Start(cfg)
			r.executor.RunUntilQuiet()

			mu.Lock()
			got := slices.Clone(deleted)
			mu.Unlock()
			if !slices.Equal(got, []ids.JobID{testJobID(1)}) {
				t.Fatalf("size-cap deleted = %v, want [%s] immediately while D is behind", got, testJobID(1))
			}
		})
	})
}

var _ = jobfmt.JobStateSucceeded

type wallShiftClock struct {
	base   *clock.Virtual
	mu     sync.Mutex
	offset time.Duration
}

func (c *wallShiftClock) WallNow() clock.Wall {
	c.mu.Lock()
	off := c.offset
	c.mu.Unlock()
	return c.base.WallNow().Add(off)
}

func (c *wallShiftClock) MonoNow() clock.Mono { return c.base.MonoNow() }

func (c *wallShiftClock) shift(d time.Duration) {
	c.mu.Lock()
	c.offset += d
	c.mu.Unlock()
}
