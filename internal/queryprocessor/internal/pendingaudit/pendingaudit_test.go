package pendingaudit

import (
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

func TestQueueAddAfterFlushEmitsOnceAndUnlocksBeforeCallback(t *testing.T) {
	q := New()
	stopped := make(chan struct{})
	q.Flush(10)

	called := 0
	var gotApplied []bool
	reentrant := false
	q.Add(10, stopped, func(applied bool) {
		called++
		gotApplied = append(gotApplied, applied)
		// Must not deadlock if the callback accesses the queue.
		q.Add(11, stopped, func(applied bool) { reentrant = applied })
	})
	if called != 1 || len(gotApplied) != 1 || !gotApplied[0] {
		t.Fatalf("Add after Flush called emit %d times (%v), want 1 true", called, gotApplied)
	}
	if reentrant {
		t.Fatal("entry for LSN 11 ran before Flush(11)")
	}
	q.Flush(10)
	if called != 1 || reentrant {
		t.Fatalf("Flush(10) invoked called=%d reentrant=%t, want 1 and false", called, reentrant)
	}
	q.Flush(11)
	if !reentrant {
		t.Fatal("Flush(11) did not emit entry for LSN 11 with applied=true")
	}
}

func TestQueueReportsFalseWhenStoppedClosed(t *testing.T) {
	q := New()
	stopped := make(chan struct{})
	q.Flush(5)
	close(stopped)

	// Already applied LSN must report applied=false once stopped is closed.
	var addAfterApplied []bool
	q.Add(5, stopped, func(applied bool) { addAfterApplied = append(addAfterApplied, applied) })
	if len(addAfterApplied) != 1 || addAfterApplied[0] {
		t.Fatalf("Add for already-applied LSN after stop = %v, want [false]", addAfterApplied)
	}

	// Entry registered before stop must report applied=false when Flush sees stop closed.
	stopped2 := make(chan struct{})
	var flushAfterStop []bool
	q.Add(6, stopped2, func(applied bool) { flushAfterStop = append(flushAfterStop, applied) })
	close(stopped2)
	q.Flush(6)
	if len(flushAfterStop) != 1 || flushAfterStop[0] {
		t.Fatalf("Flush after stop = %v, want [false]", flushAfterStop)
	}

	// Re-entrancy when Add invokes emit(false) for an already-closed channel.
	var reentered []bool
	q.Add(7, stopped, func(applied bool) {
		reentered = append(reentered, applied)
		q.Add(8, stopped, func(a bool) { reentered = append(reentered, a) })
	})
	if len(reentered) != 2 || reentered[0] || reentered[1] {
		t.Fatalf("reentrant Add after stop = %v, want [false false]", reentered)
	}

	// Nil emit is safely ignored.
	q.Add(9, nil, nil)
	q.Flush(9)
}

func TestQueueDiscardReportsFalseAndUnlocksBeforeCallback(t *testing.T) {
	q := New()
	stopped := make(chan struct{})
	var outcomes []bool
	q.Add(logentry.LSN(3), stopped, func(applied bool) {
		outcomes = append(outcomes, applied)
		// Must not deadlock if the callback accesses the queue.
		q.Add(logentry.LSN(11), stopped, func(a bool) { outcomes = append(outcomes, a) })
	})
	q.Add(logentry.LSN(4), stopped, func(applied bool) { outcomes = append(outcomes, applied) })
	q.Discard()
	if len(outcomes) != 2 || outcomes[0] || outcomes[1] {
		t.Fatalf("Discard outcomes = %v, want [false false]", outcomes)
	}
	q.Flush(10)
	if len(outcomes) != 2 {
		t.Fatalf("Flush(10) changed outcomes to %v, want 2 entries", outcomes)
	}
	// The fresh entry registered during Discard still runs with applied=true.
	q.Flush(11)
	if len(outcomes) != 3 || !outcomes[2] {
		t.Fatalf("Flush(11) outcomes = %v, want [false false true]", outcomes)
	}
}

func TestQueueAddSeesStopClosedUnderLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		proceed := make(chan struct{})
		q := &Queue{
			beforeLock: func() {
				close(entered)
				<-proceed
			},
		}
		stopped := make(chan struct{})
		var calls int
		var gotApplied bool
		done := make(chan struct{})
		go func() {
			defer close(done)
			q.Add(logentry.LSN(10), stopped, func(applied bool) {
				calls++
				gotApplied = applied
			})
		}()
		<-entered
		// Force endTerm's close(stopped) + Discard() before Add acquires q.mu.
		close(stopped)
		q.Discard()
		close(proceed)
		<-done

		if calls != 1 || gotApplied {
			t.Fatalf("Add raced with stop+Discard: calls=%d applied=%t, want 1 and false", calls, gotApplied)
		}
		q.mu.Lock()
		remaining := len(q.entries)
		q.mu.Unlock()
		if remaining != 0 {
			t.Fatalf("Add stranded %d entries after stop+Discard, want 0", remaining)
		}
	})
}
