//go:build osmiatest

package commithistory

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestPoolWindowOverrideSetsTrimSpanToHalfWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const win = 400 * time.Millisecond
		testport.SetHistoryWindow(win)
		t.Cleanup(func() { testport.SetHistoryWindow(0) })

		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		ex := background.New(background.Options{Clock: v})
		pool := NewPool(v, func(err error) { t.Errorf("pool task failed: %v", err) })
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("pool.Close: %v", err)
			}
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})
		pool.Start(ex)
		wantFirst := v.Now().Add(win / 2)
		if quiet, next := ex.Quiet(); !quiet || !next.Equal(wantFirst) {
			t.Fatalf("Quiet() = (%t, %v), want (true, %v)", quiet, next, wantFirst)
		}
		if _, err := v.Advance(win / 2); err != nil {
			t.Fatal(err)
		}
		if ran := ex.RunUntilQuiet(); ran[trimTaskName] != 1 {
			t.Fatalf("RunUntilQuiet() = %v, want one trim at half window", ran)
		}
		wantNext := v.Now().Add(win / 2)
		if quiet, next := ex.Quiet(); !quiet || !next.Equal(wantNext) {
			t.Fatalf("Quiet() after trim = (%t, %v), want (true, %v)", quiet, next, wantNext)
		}
	})
}

func TestPoolScenesAndHistoryDropSkipsLimitedDefect(t *testing.T) {
	t.Run("age_emptied_scene_counts_only_nonempty_pool_ending_empty", func(t *testing.T) {
		t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
		now := t0
		emptyPool := NewPool(clock.Real{}, nil)
		t.Cleanup(func() { _ = emptyPool.Close() })
		beforeEmpty := testport.SceneCount(testport.CommitHistoryAgeEmptied)
		emptyPool.Trim()
		if got := testport.SceneCount(testport.CommitHistoryAgeEmptied); got != beforeEmpty {
			t.Fatalf("empty pool Trim incremented %s: %d -> %d", testport.CommitHistoryAgeEmptied, beforeEmpty, got)
		}

		pool := NewPool(clock.Real{}, nil)
		t.Cleanup(func() { _ = pool.Close() })
		h := NewCommitHistory(0, WithWindow(200*time.Millisecond), WithClock(func() time.Time { return now }))
		pool.Add(h)
		h.Add(5, points("\x01a"))

		before := testport.SceneCount(testport.CommitHistoryAgeEmptied)
		pool.Trim()
		if got := testport.SceneCount(testport.CommitHistoryAgeEmptied); got != before {
			t.Fatalf("Trim with live segment incremented %s: %d -> %d", testport.CommitHistoryAgeEmptied, before, got)
		}

		testport.SetDefect(testport.DefectHistoryDropSkipsLimited, true)
		t.Cleanup(func() { testport.SetDefect(testport.DefectHistoryDropSkipsLimited, false) })
		now = t0.Add(time.Second)
		pool.Trim()
		if got := testport.SceneCount(testport.CommitHistoryAgeEmptied); got != before+1 {
			t.Fatalf("Trim emptying pool under defect incremented %s to %d, want %d", testport.CommitHistoryAgeEmptied, got, before+1)
		}
		if h.conflict.limited != 0 || h.watchOnly.limited != 0 || h.backfill.limited != 0 {
			t.Fatalf("age drop under defect raised limited: (%d,%d,%d)", h.conflict.limited, h.watchOnly.limited, h.backfill.limited)
		}
	})

	t.Run("pool_dropped_scene_and_defect_on_applied_and_pending", func(t *testing.T) {
		testport.SetDefect(testport.DefectHistoryDropSkipsLimited, true)
		t.Cleanup(func() { testport.SetDefect(testport.DefectHistoryDropSkipsLimited, false) })

		pool := NewPool(clock.Real{}, nil, WithPoolLimit(32<<10), WithPoolSegmentFloor(1))
		t.Cleanup(func() { _ = pool.Close() })
		h := NewCommitHistory(0)
		pool.Add(h)
		if want := int64(32<<10) / 16; pool.segBytes.Load() != want {
			t.Fatalf("segBytes with floor=1 = %d, want %d", pool.segBytes.Load(), want)
		}
		before := testport.SceneCount(testport.CommitHistoryPoolDropped)
		h.Add(1, []Range{makeSpan('\x01', 4<<10)})
		h.RecordPending(logentry.NewTicket(1, 2), []Range{makeSpan('\x02', 40<<10)})
		if got := testport.SceneCount(testport.CommitHistoryPoolDropped); got <= before {
			t.Fatalf("%s did not rise under defect: %d -> %d", testport.CommitHistoryPoolDropped, before, got)
		}
		if h.conflict.limited != 0 || h.watchOnly.limited != 0 || h.backfill.limited != 0 {
			t.Fatalf("pool drop under defect raised limited: (%d,%d,%d)", h.conflict.limited, h.watchOnly.limited, h.backfill.limited)
		}
		if err := pool.CheckInvariants(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("shard_cap_drop_still_raises_limited_under_defect", func(t *testing.T) {
		testport.SetDefect(testport.DefectHistoryDropSkipsLimited, true)
		t.Cleanup(func() { testport.SetDefect(testport.DefectHistoryDropSkipsLimited, false) })

		h := NewCommitHistory(0, WithBudget(16))
		h.Add(3, []Range{makeSpan('\x01', 32)})
		if h.conflict.limited != 3 || h.watchOnly.limited != 3 || h.backfill.limited != 3 {
			t.Fatalf("shard cap drop under defect limited = (%d,%d,%d), want (3,3,3)", h.conflict.limited, h.watchOnly.limited, h.backfill.limited)
		}
	})
}
