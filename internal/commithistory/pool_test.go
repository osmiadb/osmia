package commithistory

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func TestPoolSchedulesFirstTrimAfterSegmentSpanAndTrimsInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ex := backgroundtest.New(t, clock.Real{})
		h1 := NewCommitHistory(0)
		h2 := NewCommitHistory(0)
		h1.Add(1, points("\x01a"))
		h2.Add(1, points("\x01b"))

		pool := NewPool(clock.Real{}, func(err error) { t.Errorf("pool task failed: %v", err) })
		pool.Add(h1)
		pool.Add(h2)
		pool.Start(ex)
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("pool.Close: %v", err)
			}
		})

		// First trim run must be scheduled one full SegmentSpan after Start,
		// so the executor is quiet immediately after Start.
		if quiet, next := ex.Quiet(); !quiet || next.IsZero() {
			t.Fatalf("Quiet() = (%t, %v), want (true, non-zero deadline)", quiet, next)
		}

		// After 390 s both members must be emptied by the 30 s trim task.
		<-clock.NewElapsedTimer(390 * time.Second).C()
		ex.RunUntilQuiet()
		if h1.Size() != 0 || h2.Size() != 0 {
			t.Fatalf("sizes after 390 s = (%d, %d), want (0, 0)", h1.Size(), h2.Size())
		}
	})
}

// The trim deadline is on the clock of the executor. A test that advances a
// virtual clock thus runs the next trim at once, and does not wait for
// SegmentSpan to pass on the monotonic clock.
func TestPoolNextTrimFollowsTheClockOfTheExecutor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		// The free mode, in which a duration and a deadline differ.
		ex := background.New(background.Options{Clock: v})
		pool := NewPool(v, func(err error) { t.Errorf("pool task failed: %v", err) })
		pool.Start(ex)
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("pool.Close: %v", err)
			}
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})

		start := clock.Monotonic()
		for range 2 {
			if _, err := v.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			if ran := ex.RunUntilQuiet(); ran[trimTaskName] != 1 {
				t.Fatalf("RunUntilQuiet() = %v, want one trim", ran)
			}
			want := v.Now().Add(SegmentSpan)
			if quiet, next := ex.Quiet(); !quiet || !next.Equal(want) {
				t.Fatalf("Quiet() = (%t, %v), want (true, %v)", quiet, next, want)
			}
		}
		if waited := clock.Monotonic().Sub(start); waited != 0 {
			t.Errorf("the trims waited %s on the monotonic clock, want 0", waited)
		}
	})
}
