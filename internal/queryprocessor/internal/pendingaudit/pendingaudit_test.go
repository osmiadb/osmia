package pendingaudit

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

func TestQueueAddAfterFlushEmitsOnceAndUnlocksBeforeCallback(t *testing.T) {
	q := New()
	stopped := make(chan struct{})
	q.Flush(10)

	called := 0
	reentrant := false
	q.Add(10, stopped, func() {
		called++
		// Must not deadlock if the callback accesses the queue.
		q.Add(11, stopped, func() { reentrant = true })
	})
	if called != 1 {
		t.Fatalf("Add after Flush called emit %d times, want 1", called)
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
		t.Fatal("Flush(11) did not emit entry for LSN 11")
	}
}

func TestQueueDropsEntriesWhenStoppedClosed(t *testing.T) {
	q := New()
	stopped := make(chan struct{})
	q.Flush(5)
	close(stopped)

	// Already applied LSN must still be dropped once stopped is closed.
	emitted := false
	q.Add(5, stopped, func() { emitted = true })
	if emitted {
		t.Fatal("Add emitted for already-applied LSN after stopped closed")
	}

	// Entry registered before stop must be dropped by Flush after stop closes.
	stopped2 := make(chan struct{})
	q.Add(6, stopped2, func() { emitted = true })
	close(stopped2)
	q.Flush(6)
	if emitted {
		t.Fatal("Flush emitted entry whose stopped channel closed")
	}

	// Nil emit is safely ignored.
	q.Add(7, nil, nil)
	q.Flush(7)
}

func TestQueueDiscardClearsPendingEntries(t *testing.T) {
	q := New()
	stopped := make(chan struct{})
	emitted := 0
	q.Add(logentry.LSN(3), stopped, func() { emitted++ })
	q.Add(logentry.LSN(4), stopped, func() { emitted++ })
	q.Discard()
	q.Flush(10)
	if emitted != 0 {
		t.Fatalf("Flush after Discard emitted %d entries, want 0", emitted)
	}
	// A fresh entry registered in a subsequent term still runs after Discard.
	q.Add(logentry.LSN(11), stopped, func() { emitted++ })
	q.Flush(11)
	if emitted != 1 {
		t.Fatalf("entry added after Discard emitted %d times, want 1", emitted)
	}
}
