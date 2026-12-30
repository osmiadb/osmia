package kv

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/engine"
)

func TestFlushSchedulerNoRoomAndCatchUp(t *testing.T) {
	var passes, passEnds int
	f := newFlushScheduler(5*time.Second, func() { passes++ }, func() { passEnds++ })

	// Initially caught up.
	select {
	case <-f.caughtUp():
	default:
		t.Fatal("caughtUp channel open before any wake")
	}

	// A wake arriving during a pass keeps caughtUp open until the follow-up pass finishes.
	f.signalWake()
	ch := f.caughtUp()
	f.beginPass()
	f.signalWake()
	f.endPass()
	select {
	case <-ch:
		t.Fatal("caughtUp closed while a follow-up wake was still pending")
	default:
	}
	f.beginPass()
	f.endPass()
	select {
	case <-ch:
	default:
		t.Fatal("caughtUp did not close after the follow-up pass ended")
	}
	if passes != 2 || passEnds != 2 {
		t.Fatalf("passes=%d passEnds=%d, want 2, 2", passes, passEnds)
	}

	// Sequential markNoRoom, retryAction, viewClosed, and clearNoRoom transitions.
	seen := f.seenReleases()
	if f.markNoRoom(10*time.Second, seen) {
		t.Fatal("markNoRoom reported retryNow without any View.Close")
	}
	next, wakeStage := f.retryAction(12 * time.Second)
	if wakeStage || next != background.Until(15*time.Second) {
		t.Fatalf("retryAction at 12s = (%+v, %t), want (Until(15s), false)", next, wakeStage)
	}
	next, wakeStage = f.retryAction(15 * time.Second)
	if !wakeStage || next != background.Idle() {
		t.Fatalf("retryAction at 15s = (%+v, %t), want (Idle, true)", next, wakeStage)
	}
	wt, ws := f.viewClosed()
	if !wt || !ws {
		t.Fatalf("first viewClosed = (%t, %t), want (true, true)", wt, ws)
	}
	wt, ws = f.viewClosed()
	if wt || ws {
		t.Fatalf("second viewClosed = (%t, %t), want (false, false)", wt, ws)
	}

	// Stale release counter forces immediate retry.
	if !f.markNoRoom(20*time.Second, seen) {
		t.Fatal("markNoRoom with stale seen did not return retryNow=true")
	}
	f.clearNoRoom()
	next, wakeStage = f.retryAction(20 * time.Second)
	if wakeStage || next != background.Idle() {
		t.Fatalf("retryAction after clearNoRoom = (%+v, %t), want (Idle, false)", next, wakeStage)
	}
}

func TestUrgentPaceAndStoreMetrics(t *testing.T) {
	poolPacer := newPacer(1000)
	up := newUrgentPace(1000, poolPacer)

	// Urgent step sets store-local pace deadline without charging poolPacer.
	up.record(time.Second, engine.Result{Kind: engine.StepFlush, Written: 2000}, false)
	if got, ok := up.until(time.Second + 500*time.Millisecond).Get(); !ok || got != 3*time.Second {
		t.Fatalf("until after urgent flush = (%s, %t), want (3s, true)", got, ok)
	}
	if got := up.until(time.Second + 3*time.Second); got.IsSome() {
		t.Fatalf("until after deadline = %+v, want None", got)
	}
	poolPacer.mu.Lock()
	paced := poolPacer.paced
	poolPacer.mu.Unlock()
	if paced {
		t.Fatal("urgent step charged pool pacer")
	}

	// Held non-urgent step does not charge poolPacer; unheld non-urgent step does.
	up.record(2*time.Second, engine.Result{Kind: engine.StepMergeLevel0, Row: engine.RowMergeLevel0, Written: 500}, true)
	poolPacer.mu.Lock()
	paced = poolPacer.paced
	poolPacer.mu.Unlock()
	if paced {
		t.Fatal("held non-urgent step charged pool pacer")
	}
	up.record(2*time.Second, engine.Result{Kind: engine.StepMergeLevel0, Row: engine.RowMergeLevel0, Written: 500}, false)
	poolPacer.mu.Lock()
	paced, until := poolPacer.paced, poolPacer.until
	poolPacer.mu.Unlock()
	if !paced || until != 2500*time.Millisecond {
		t.Fatalf("unheld non-urgent step pacer = (%t, %s), want (true, 2.5s)", paced, until)
	}
}
