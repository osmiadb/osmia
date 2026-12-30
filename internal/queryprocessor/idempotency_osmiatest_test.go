//go:build osmiatest

package queryprocessor

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// removalTask registers the removal of the expired records of l as a task of
// a new executor on the clock c, and closes the task when the test ends. A
// step that fails fails the test.
func removalTask(t *testing.T, l *Processor, c clock.Clock) (*background.Executor, *background.Task) {
	t.Helper()
	ex := backgroundtest.New(t, c)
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

// The removal runs at once, and then idempotency.RemovalInterval of the clock of the
// leader after the end of the last one.
func TestTheRemovalRunsEveryInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		metrics := newRecordedMetrics()
		e := newEnv(t, true)
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		base := v.Now()
		l, err := startOn(t.Context(), e.log, e.machine.Views(), v, metrics)
		if err != nil {
			t.Fatal(err)
		}
		batch(t, l, step(createIDs))
		(&keyedRun{key: "k", ttl: time.Second, hash: 1, response: "r"}).ran(t, l, step(deleteNoMatch))
		ex, task := removalTask(t, l, v)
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
		if _, err := v.Advance(idempotency.RemovalInterval - time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if _, ok := readRecord(t, e, "k"); !ok {
			t.Fatal("a removal ran before the interval passed")
		}
		if _, err := v.Advance(time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if _, ok := readRecord(t, e, "k"); ok {
			t.Fatal("no removal ran after the interval")
		}
		wantRecords(t, metrics, 0, 0)
	})
}
