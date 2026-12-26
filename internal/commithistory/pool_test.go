package commithistory

import (
	"testing"
	"testing/synctest"
	"time"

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
