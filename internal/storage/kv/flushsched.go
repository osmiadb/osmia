package kv

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
)

// flushScheduler owns flush-stage wake scheduling, catch-up signaling, and
// no-room / View-release retry coordination for one EngineStore.
//
// Invariant: markNoRoom records noRoom and roomRetry under mu before setting
// roomWait, so a concurrent View.Close that observes roomWait set always
// observes noRoom == true and wakes the stage. No caller hook runs while mu is
// held.
type flushScheduler struct {
	retryInterval time.Duration
	pass, passEnd func()

	// wake receives a value when the stage has work: at a freeze, when the
	// disk may have room, and when the store breaks. Capacity 1 keeps sends
	// non-blocking.
	wake chan struct{}

	mu sync.Mutex
	// wanted is true while a wake awaits the stage, and busy is true while
	// the stage runs a pass. caught is closed when neither wanted nor busy
	// holds, and nil when no caller waits.
	wanted, busy bool
	caught       chan struct{}
	// noRoom is true when the stage found no disk room for its step;
	// roomRetry is the Executor.Elapsed reading at which the task wakes it
	// to check again.
	noRoom    bool
	roomRetry time.Duration

	// released counts View.Close calls, and roomWait is true while the
	// stage or task waits for disk room that a View may hold.
	released atomic.Uint64
	roomWait atomic.Bool
}

func newFlushScheduler(retryInterval time.Duration, pass, passEnd func()) *flushScheduler {
	return &flushScheduler{
		retryInterval: retryInterval,
		pass:          pass,
		passEnd:       passEnd,
		wake:          make(chan struct{}, 1),
	}
}

func (f *flushScheduler) wakeCh() <-chan struct{} { return f.wake }

// signalWake marks a pending wake and nudges the flush stage without waiting.
func (f *flushScheduler) signalWake() {
	f.mu.Lock()
	f.wanted = true
	f.mu.Unlock()
	signal(f.wake)
}

// caughtUp returns a channel that closes once no wake is pending and no pass
// is running.
func (f *flushScheduler) caughtUp() <-chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.wanted && !f.busy {
		return closedChan
	}
	if f.caught == nil {
		f.caught = make(chan struct{})
	}
	return f.caught
}

// beginPass consumes any pending wake, marks the stage busy, and calls the
// optional pass hook outside mu.
func (f *flushScheduler) beginPass() {
	f.mu.Lock()
	f.wanted, f.busy = false, true
	f.mu.Unlock()
	if f.pass != nil {
		f.pass()
	}
}

// endPass clears busy, closes caught when no further wake is pending, and
// calls the optional passEnd hook outside mu.
func (f *flushScheduler) endPass() {
	f.mu.Lock()
	f.busy = false
	if !f.wanted && f.caught != nil {
		close(f.caught)
		f.caught = nil
	}
	f.mu.Unlock()
	if f.passEnd != nil {
		f.passEnd()
	}
}

// seenReleases snapshots the View.Close counter before checking disk space.
func (f *flushScheduler) seenReleases() uint64 { return f.released.Load() }

// roomFreed reports whether a View closed after seen was recorded. Otherwise
// it arms roomWait so the next View.Close wakes the waiting task or stage.
func (f *flushScheduler) roomFreed(seen uint64) bool {
	f.roomWait.Store(true)
	return f.released.Load() != seen
}

// markNoRoom records the next retry deadline for the flush stage and then
// checks whether a View closed since seen.
func (f *flushScheduler) markNoRoom(now time.Duration, seen uint64) (retryNow bool) {
	f.mu.Lock()
	f.noRoom, f.roomRetry = true, now+f.retryInterval
	f.mu.Unlock()
	return f.roomFreed(seen)
}

// clearNoRoom clears any pending no-room retry deadline for the flush stage.
func (f *flushScheduler) clearNoRoom() {
	f.mu.Lock()
	f.noRoom = false
	f.mu.Unlock()
}

// retryAction decides what the maintenance task should do while a frozen
// memtable waits for the flush stage.
func (f *flushScheduler) retryAction(now time.Duration) (next background.Next, wakeStage bool) {
	f.mu.Lock()
	waits, at := f.noRoom, f.roomRetry
	f.mu.Unlock()
	if !waits {
		return background.Next{}, false
	}
	if rest := at - now; rest > 0 {
		return background.Next{After: rest}, false
	}
	return background.Next{}, true
}

// viewClosed records a View.Close and reports whether the caller should wake
// the maintenance task and the flush stage.
func (f *flushScheduler) viewClosed() (wakeTask, wakeStage bool) {
	f.released.Add(1)
	if !f.roomWait.Load() || !f.roomWait.Swap(false) {
		return false, false
	}
	f.mu.Lock()
	wakeStage = f.noRoom
	f.mu.Unlock()
	return true, wakeStage
}
