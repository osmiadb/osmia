package kv

import (
	"testing"
	"time"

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
	if wakeStage || next.After != 3*time.Second {
		t.Fatalf("retryAction at 12s = (%+v, %t), want (After:3s, false)", next, wakeStage)
	}
	next, wakeStage = f.retryAction(15 * time.Second)
	if !wakeStage || next.After != 0 {
		t.Fatalf("retryAction at 15s = (%+v, %t), want (zero, true)", next, wakeStage)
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
	if wakeStage || next.After != 0 {
		t.Fatalf("retryAction after clearNoRoom = (%+v, %t), want (zero, false)", next, wakeStage)
	}
}

func TestUrgentPaceAndStoreMetrics(t *testing.T) {
	poolPacer := newPacer(1000)
	up := newUrgentPace(1000, poolPacer)

	// Urgent step sets store-local pace deadline without charging poolPacer.
	up.record(time.Second, engine.Result{Kind: engine.StepFlush, Written: 2000}, false)
	if got := up.remaining(time.Second + 500*time.Millisecond); got != 1500*time.Millisecond {
		t.Fatalf("remaining after urgent flush = %s, want 1.5s", got)
	}
	if got := up.remaining(time.Second + 3*time.Second); got != 0 {
		t.Fatalf("remaining after deadline = %s, want 0", got)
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

	clk := NewTestClock(time.Unix(100, 0))
	m := newStoreMetrics(clk)
	end := m.startStall()
	clk.Advance(25 * time.Millisecond)
	end()
	m.recordStep(engine.Result{Kind: engine.StepFlush, Written: 123})
	m.recordStep(engine.Result{Kind: engine.StepRewrite, Written: 456})
	var stats EngineStats
	m.applyTo(&stats)
	if stats.WriteStall != 25*time.Millisecond || stats.StepBytes[kindFlush] != 123 || stats.StepBytes[kindRewriteData] != 456 {
		t.Fatalf("applyTo stats = %+v, want stall=25ms flush=123 rewrite=456", stats)
	}
}
