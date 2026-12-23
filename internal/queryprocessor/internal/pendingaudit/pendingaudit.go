// Package pendingaudit holds audit callbacks for commits whose caller
// received an Unknown answer before the State Machine confirmed whether the
// entry applied.
//
// # Invariants
//
//   - Callers supply a non-nil *Queue; nil receivers are invalid.
//   - Each registered callback is invoked at most once with its outcome:
//     applied=true after Flush observes an applied LSN >= the entry's LSN while
//     the entry's term-stop channel is still open, or applied=false when the
//     entry's term-stop channel closes or Discard runs.
//   - Memory is bounded by the active in-flight commits of the current term
//     that returned Unknown before apply confirmation: Flush drains applied
//     entries (and drops entries of stopped terms), and Discard clears the
//     queue at term end and on node close.
//   - Callbacks are always invoked with mu unlocked.
package pendingaudit

import (
	"sync"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

type entry struct {
	lsn     logentry.LSN
	stopped <-chan struct{}
	emit    func(applied bool)
}

type readyCallback struct {
	fn      func(applied bool)
	applied bool
}

// Queue tracks audit callbacks waiting for State Machine apply confirmation.
// Its methods are safe for concurrent use.
type Queue struct {
	mu         sync.Mutex
	applied    logentry.LSN
	entries    []entry
	beforeLock func()
}

// New returns an empty pending-audit queue.
func New() *Queue { return &Queue{} }

// Add registers emit to run with applied=true when Flush reaches lsn while
// stopped remains open, or with applied=false if stopped closes or Discard
// runs. If applied is already >= lsn and stopped is open, emit(true) runs
// immediately before Add returns. If stopped is already closed, emit(false)
// runs immediately before Add returns.
func (q *Queue) Add(lsn logentry.LSN, stopped <-chan struct{}, emit func(applied bool)) {
	if emit == nil {
		return
	}
	if q.beforeLock != nil {
		q.beforeLock()
	}
	q.mu.Lock()
	if isClosed(stopped) {
		q.mu.Unlock()
		emit(false)
		return
	}
	if q.applied >= lsn {
		q.mu.Unlock()
		emit(true)
		return
	}
	q.entries = append(q.entries, entry{
		lsn:     lsn,
		stopped: stopped,
		emit:    emit,
	})
	q.mu.Unlock()
}

// Flush records that the State Machine has applied through applied, invokes
// emit(false) for any entry whose term-stop channel closed, and invokes
// emit(true) for every remaining entry with lsn <= applied.
func (q *Queue) Flush(applied logentry.LSN) {
	q.mu.Lock()
	if applied > q.applied {
		q.applied = applied
	}
	var ready []readyCallback
	kept := q.entries[:0]
	for _, e := range q.entries {
		if isClosed(e.stopped) {
			ready = append(ready, readyCallback{fn: e.emit, applied: false})
			continue
		}
		if e.lsn <= q.applied {
			ready = append(ready, readyCallback{fn: e.emit, applied: true})
			continue
		}
		kept = append(kept, e)
	}
	clear(q.entries[len(kept):])
	q.entries = kept
	q.mu.Unlock()
	for _, cb := range ready {
		cb.fn(cb.applied)
	}
}

// Discard drops all pending entries and invokes each callback with
// applied=false outside q.mu.
func (q *Queue) Discard() {
	q.mu.Lock()
	dropped := q.entries
	q.entries = nil
	q.mu.Unlock()
	for _, e := range dropped {
		e.emit(false)
	}
}

func isClosed(ch <-chan struct{}) bool {
	if ch == nil {
		return false
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
