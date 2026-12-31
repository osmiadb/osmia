package jobrunner

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func TestShardStepSettlementMatrixAndBackoffGen(t *testing.T) {
	t.Run("owed_flat_100ms_and_clear", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			f := newFakeHarness()
			var calls atomic.Int32
			r, cfg := f.runner(t, v)
			cfg.SettleShardTableJobLeases = func(_ context.Context, sid ids.ShardID) (bool, bool, error) {
				if sid != "shard_1" {
					return false, false, nil
				}
				if calls.Add(1) <= 3 {
					return true, false, nil
				}
				return false, false, nil
			}
			r.Start(cfg)
			backgroundtest.RunFor(t, r.executor, v, 500*time.Millisecond)
			if got := calls.Load(); got != 4 {
				t.Fatalf("flat 100ms settlement calls = %d, want 4", got)
			}
		})
	})

	t.Run("paused_nil_and_paused_retryable_idle_without_backoff", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
		}{
			{name: "paused_nil", err: nil},
			{name: "paused_retryable", err: dberr.New(reasons.LeaderUnavailable, "close lost")},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					v := clock.NewVirtual(clock.Real{})
					f := newFakeHarness()
					var calls atomic.Int32
					var isPaused atomic.Bool
					isPaused.Store(true)
					r, cfg := f.runner(t, v)
					cfg.SettleShardTableJobLeases = func(context.Context, ids.ShardID) (bool, bool, error) {
						calls.Add(1)
						if isPaused.Load() {
							return true, true, tc.err
						}
						return false, false, nil
					}
					r.Start(cfg)
					backgroundtest.RunFor(t, r.executor, v, 10*time.Second)
					if got := calls.Load(); got != 3 {
						t.Fatalf("paused calls across 3 shards = %d, want 3 (plain Idle, no 100ms timer)", got)
					}
					isPaused.Store(false)
					r.WakeShard("shard_1", false)
					r.executor.RunUntilQuiet()
					if got := calls.Load(); got != 4 {
						t.Fatalf("after resume wake calls = %d, want 4 (immediate retry without backoff)", got)
					}
				})
			})
		}
	})

	t.Run("stop_severity_errors_halt", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			paused bool
			err    error
		}{
			{name: "stalled", paused: false, err: vfs.ErrStalled},
			{name: "disk_defect", paused: false, err: diskerr.Defect(errors.New("disk bad"))},
			{name: "defect_reason", paused: false, err: dberr.Internal(errors.New("bug"))},
			{name: "untyped_error", paused: false, err: errors.New("unexpected")},
			{name: "paused_with_stalled", paused: true, err: vfs.ErrStalled},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					v := clock.NewVirtual(clock.Real{})
					f := newFakeHarness()
					var stopped atomic.Int32
					ex := backgroundtest.New(t, v)
					r := New(ex, []ids.ShardID{"shard_1"}, func(err error) {
						if err != nil {
							stopped.Add(1)
						}
					})
					_, cfg := f.runner(t, v)
					cfg.SettleShardTableJobLeases = func(context.Context, ids.ShardID) (bool, bool, error) {
						return true, tc.paused, tc.err
					}
					r.Start(cfg)
					t.Cleanup(func() { _ = r.Close() })
					ex.RunUntilQuiet()
					if stopped.Load() != 1 {
						t.Fatalf("stopOnFailure called %d times for %s, want 1", stopped.Load(), tc.name)
					}
				})
			})
		}
	})

	t.Run("retryable_error_backs_off_without_blocking_chunks_and_reset_term_fences_late_result", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			f := newFakeHarness()
			jid := testJobID(7)
			var dmlRuns atomic.Int32
			var settleErr error
			r, cfg := f.runner(t, v)
			cfg.ListShardActiveDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
				if sid != "shard_1" {
					return nil, nil
				}
				return []queryprocessor.ActiveDMLTask{{TableID: 1, JobID: jid, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0}}, nil
			}
			cfg.ExecuteDMLChunk = func(context.Context, ids.ShardID, queryprocessor.ActiveDMLTask, int) (queryprocessor.DMLChunkOutcome, error) {
				dmlRuns.Add(1)
				return queryprocessor.DMLChunkAdvanced{Done: false}, nil
			}
			cfg.SettleShardTableJobLeases = func(_ context.Context, sid ids.ShardID) (bool, bool, error) {
				if sid != "shard_1" {
					return false, false, nil
				}
				return true, false, settleErr
			}
			for _, nonStop := range []error{
				dberr.New(reasons.LeaderUnavailable, "meta down"),
				dberr.New(reasons.DiskFull, "disk full"),
				context.DeadlineExceeded,
				context.Canceled,
			} {
				settleErr = nonStop
				w := r.byID["shard_1"]
				r.cfg.Store(&cfg)
				w.scope.resetTerm()
				if _, err := r.shardStep(t.Context(), w); err != nil {
					t.Fatalf("non-stop settlement err %v returned error: %v", nonStop, err)
				}
			}
			if dmlRuns.Load() < 4 {
				t.Fatalf("DML chunks did not advance while settlement returned retryable errors: %d", dmlRuns.Load())
			}

			// Late result after ResetTerm drops backoff update and returns background.Now().
			w := r.byID["shard_1"]
			w.scope.resetTerm()
			cfg.SettleShardTableJobLeases = func(context.Context, ids.ShardID) (bool, bool, error) {
				r.ResetTerm("shard_1")
				return true, false, nil
			}
			r.cfg.Store(&cfg)
			next, err := r.shardStep(t.Context(), w)
			if err != nil || next != background.Now() {
				t.Fatalf("stale settlement result = (%+v, %v), want (Now, nil)", next, err)
			}
			if !w.scope.due(settlementBackoff{}, r.executor.Elapsed()) {
				t.Fatal("stale settlement result installed backoff after ResetTerm")
			}

			// nextAfter preserves an earlier settlementBackoff deadline.
			w.scope.resetTerm()
			gen := w.scope.gen()
			now := r.executor.Elapsed()
			w.scope.recordFixed(gen, settlementBackoff{}, retryInterval)
			if got := w.scope.nextAfter(diskFullWaitInterval, now); got != background.Until(now+retryInterval) {
				t.Fatalf("nextAfter = %+v, want Until(%v)", got, now+retryInterval)
			}
			if got := w.scope.nextIdle(now); got != background.Until(now+retryInterval) {
				t.Fatalf("nextIdle = %+v, want Until(%v)", got, now+retryInterval)
			}
		})
	})
}

func TestSettlementWorkMeterFlatAcrossChunkCounts(t *testing.T) {
	sizes := workmeter.Sizes{Small: 4, Large: 40}
	var initRuns, midRuns, scannedKeys atomic.Int64
	workmeter.Check(t, "mid_run_settlement_runs", sizes, workmeter.Flat{Slack: 0}, func(chunks int) uint64 {
		initRuns.Store(0)
		midRuns.Store(0)
		scannedKeys.Store(0)
		var out uint64
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			f := newFakeHarness()
			jid := testJobID(12)
			remaining := chunks
			initialized := false
			dirty := true
			r, cfg := f.runner(t, v)
			cfg.ListShardActiveDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
				if sid != shardmap.GlobalID || remaining <= 0 {
					return nil, nil
				}
				return []queryprocessor.ActiveDMLTask{{TableID: 1, JobID: jid, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0}}, nil
			}
			cfg.ExecuteDMLChunk = func(context.Context, ids.ShardID, queryprocessor.ActiveDMLTask, int) (queryprocessor.DMLChunkOutcome, error) {
				remaining--
				if remaining == chunks/2 {
					// Force one mid-run dirty transition (NoteJobLeft / NoteUnsettled).
					dirty = true
				}
				return queryprocessor.DMLChunkAdvanced{Done: remaining == 0}, nil
			}
			cfg.SettleShardTableJobLeases = func(_ context.Context, sid ids.ShardID) (bool, bool, error) {
				if sid != shardmap.GlobalID || !dirty {
					return false, false, nil
				}
				dirty = false
				scannedKeys.Add(1)
				if !initialized {
					initialized = true
					initRuns.Add(1)
					return false, false, nil
				}
				midRuns.Add(1)
				return false, false, nil
			}
			r.Start(cfg)
			r.executor.RunUntilQuiet()
			if initRuns.Load() != 1 {
				t.Errorf("initRuns = %d, want 1", initRuns.Load())
			}
			if midRuns.Load() <= 0 {
				t.Errorf("midRuns = %d, want > 0", midRuns.Load())
			}
			out = uint64(midRuns.Load())
		})
		return out
	})
}
