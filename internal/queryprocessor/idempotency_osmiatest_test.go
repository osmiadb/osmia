//go:build osmiatest

package queryprocessor

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
)

// removalTask registers the removal of the expired records of l as a task of
// a new stepped executor on the clock c, and closes the task and executor when
// the test ends. A step that fails fails the test.
func removalTask(t *testing.T, l *Processor, c clock.Clock) (*background.Executor, *background.Task) {
	t.Helper()
	ex := background.New(background.Options{Clock: c, Stepped: true})
	t.Cleanup(func() {
		if err := ex.Close(); err != nil {
			t.Error(err)
		}
	})
	var task *background.Task
	r := l.Removal(func() { task.Wake() })
	task = ex.Register("idempotency removal", background.Maintenance, r.Step, func(err error) { t.Errorf("a step of the removal failed: %v", err) })
	t.Cleanup(func() {
		if err := task.Close(); err != nil {
			t.Errorf("close the task of the removal: %v", err)
		}
	})
	return ex, task
}

type wallJumpClock struct {
	*clock.Virtual
	wallOffset atomic.Int64
}

func (c *wallJumpClock) WallNow() clock.Wall {
	return c.Virtual.WallNow().Add(time.Duration(c.wallOffset.Load()))
}

// The removal runs at once, and then idempotency.RemovalInterval of the
// monotonic clock after the end of the last one.
func TestTheRemovalRunsEveryInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		metrics := newRecordedMetrics()
		e := newEnv(t, true)
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		clk := &wallJumpClock{Virtual: v}
		base := v.WallNow().Time()
		l, err := startOn(t.Context(), e.log, e.machine.Views(), clk, metrics)
		if err != nil {
			t.Fatal(err)
		}
		batch(t, l, step(createIDs))
		(&keyedRun{key: "k", ttl: time.Second, hash: 1, response: "r"}).ran(t, l, step(deleteNoMatch))
		ex, task := removalTask(t, l, clk)
		task.Wake()
		if ran := ex.RunUntilQuiet(); ran["idempotency removal"] == 0 {
			t.Fatalf("RunUntilQuiet ran %v after the wake, want the steps of the removal", ran)
		}
		if _, ok := readRecord(t, e, "k"); !ok {
			t.Fatal("the first removal removed a valid record")
		}
		if quiet, next := ex.Quiet(); !quiet || !next.Equal(base.Add(idempotency.RemovalInterval)) {
			t.Fatalf("after the first removal, Quiet() = %t, %s, want the next removal at %s", quiet, next, base.Add(idempotency.RemovalInterval))
		}
		// Step W back 1h after the first arm; removal must still run twice on M.
		clk.wallOffset.Store(-int64(time.Hour))
		for i := range 2 {
			if _, err := v.Advance(idempotency.RemovalInterval - time.Nanosecond); err != nil {
				t.Fatal(err)
			}
			if ran := ex.RunUntilQuiet()["idempotency removal"]; ran != 0 {
				t.Fatalf("interval %d: removal ran %d times before RemovalInterval", i+1, ran)
			}
			if _, err := v.Advance(time.Nanosecond); err != nil {
				t.Fatal(err)
			}
			if ran := ex.RunUntilQuiet()["idempotency removal"]; ran == 0 {
				t.Fatalf("interval %d: no removal ran at RemovalInterval after -1h wall jump", i+1)
			}
			if _, ok := readRecord(t, e, "k"); !ok {
				t.Fatalf("interval %d: removal deleted a record that had not expired on W", i+1)
			}
		}
		clk.wallOffset.Store(0)
		if _, err := v.Advance(idempotency.RemovalInterval); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if _, ok := readRecord(t, e, "k"); ok {
			t.Fatal("no removal ran after the interval once W passed expiry")
		}
		wantRecords(t, metrics, 0, 0)
	})
}
