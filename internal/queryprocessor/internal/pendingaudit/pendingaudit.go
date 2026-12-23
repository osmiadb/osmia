// Package pendingaudit holds audit callbacks for commits whose caller
// received an Unknown answer before the State Machine confirmed whether the
// entry applied.
//
// # Invariants
//
//   - Callers supply a non-nil *Queue; nil receivers are invalid.
//   - Each entry is emitted at most once, only after Flush observes an applied
//     LSN >= the entry's LSN while the entry's term-stop channel is still open.
//   - Entries whose term-stop channel is already closed are dropped without
//     emitting, preventing a later term's entry at the same LSN from triggering
//     an audit line.
//   - Memory is bounded by the active in-flight commits of the current term
//     that returned Unknown before apply confirmation: Flush drains applied
//     entries (and drops entries of stopped terms), and Discard clears the
//     queue at term end. Commits that apply only after Discard emits no audit
//     line.
//   - Callbacks are always invoked with mu unlocked.
package pendingaudit

import (
	"sync"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

type entry struct {
	lsn     logentry.LSN
	stopped <-chan struct{}
	emit    func()
}

// Queue tracks audit callbacks waiting for State Machine apply confirmation.
// Its methods are safe for concurrent use.
type Queue struct {
	mu      sync.Mutex
	applied logentry.LSN
	entries []entry
}

// New returns an empty pending-audit queue.
func New() *Queue { return &Queue{} }

// Add registers emit to run when Flush reaches lsn while stopped remains open.
// If applied is already >= lsn and stopped is open, emit runs immediately
// before Add returns. If stopped is already closed, Add drops emit.
func (q *Queue) Add(lsn logentry.LSN, stopped <-chan struct{}, emit func()) {
	if emit == nil || isClosed(stopped) {
		return
	}
	q.mu.Lock()
	if q.applied >= lsn {
		q.mu.Unlock()
		if !isClosed(stopped) {
			emit()
		}
		return
	}
	q.entries = append(q.entries, entry{
		lsn:     lsn,
		stopped: stopped,
		emit:    emit,
	})
	q.mu.Unlock()
}

// Flush records that the State Machine has applied through applied, drops any
// entry whose term-stop channel closed, and invokes emit for every remaining
// entry with lsn <= applied.
func (q *Queue) Flush(applied logentry.LSN) {
	q.mu.Lock()
	if applied > q.applied {
		q.applied = applied
	}
	var ready []func()
	kept := q.entries[:0]
	for _, e := range q.entries {
		if isClosed(e.stopped) {
			continue
		}
		if e.lsn <= q.applied {
			ready = append(ready, e.emit)
			continue
		}
		kept = append(kept, e)
	}
	clear(q.entries[len(kept):])
	q.entries = kept
	q.mu.Unlock()
	for _, fn := range ready {
		fn()
	}
}

// Discard drops all pending entries without invoking them.
func (q *Queue) Discard() {
	q.mu.Lock()
	clear(q.entries)
	q.entries = nil
	q.mu.Unlock()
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
