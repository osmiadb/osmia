package delivery

import (
	"context"
	"fmt"
	"math"
	"math/bits"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// Worker is a worker attached to a Consumer, Queue, or Schedule: the
// deliveries for it, and its credits. Its methods are safe for concurrent use.
type Worker struct {
	s       *Service
	onEvict func(error)
	// The fields below are under s.mu.
	sub      *subscription
	info     SubscribeInfo
	credits  uint64
	queue    []Delivered
	closed   bool
	closeErr error
	signal   chan struct{}
}

// failLocked marks w closed and clears buffered deliveries when err != nil.
// Only the first non-nil terminal error is recorded. The caller holds w.s.mu.
func (w *Worker) failLocked(err error, evicts []evictCall) []evictCall {
	w.closed = true
	if err != nil {
		w.queue = nil
		if w.closeErr == nil {
			w.closeErr = err
			if w.onEvict != nil {
				evicts = append(evicts, evictCall{fn: w.onEvict, err: err})
			}
		}
	}
	signal(w.signal)
	return evicts
}

// Fail terminates w monotonically with err: the first non-nil terminal error
// wins permanently, buffered deliveries are discarded, w is detached from its
// subscription, and the eviction callback and any empty-subscription dispatcher
// shutdown run after releasing s.mu.
func (w *Worker) Fail(err error) {
	if err == nil {
		return
	}
	s := w.s
	s.mu.Lock()
	evicts := w.failLocked(err, nil)
	var closeSub *subscription
	if sub := w.sub; sub != nil {
		sub.workers = slices.DeleteFunc(sub.workers, func(x *Worker) bool { return x == w })
		if len(sub.workers) == 0 && s.remove(sub) {
			closeSub = sub
		}
	}
	s.mu.Unlock()
	runEvicts(evicts)
	if closeSub != nil {
		if cerr := closeSub.closeDispatcher(); cerr != nil {
			s.stopOnFailure(cerr)
		}
	}
}

// Err returns the first terminal error recorded on w, or nil.
func (w *Worker) Err() error {
	s := w.s
	s.mu.Lock()
	err := w.closeErr
	s.mu.Unlock()
	return err
}

// Info returns the canonical qualified target name and max_deliver observed
// when w attached.
func (w *Worker) Info() SubscribeInfo {
	s := w.s
	s.mu.Lock()
	defer s.mu.Unlock()
	return w.info
}

func (w *Worker) refreshMaxDeliver(maxDeliver uint64) (closed bool, closeErr error) {
	s := w.s
	s.mu.Lock()
	defer s.mu.Unlock()
	w.info.MaxDeliver = maxDeliver
	return w.closed, w.closeErr
}

// AddCredits adds n credits to w. It fails with INVALID_REQUEST when the
// credits of w would pass the largest uint64. After w was detached, it does
// nothing: w gets no more deliveries.
func (w *Worker) AddCredits(n uint64) error {
	s := w.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if w.closed {
		return nil
	}
	sum, carry := bits.Add64(w.credits, n, 0)
	if carry != 0 {
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the credits of the stream would pass the largest value of %d; send credits after the worker received events", uint64(math.MaxUint64)))
	}
	w.credits = sum
	if w.sub != nil {
		w.sub.wake()
	}
	return nil
}

// Queued returns the number of deliveries buffered for w that Next has not
// yet returned.
func (w *Worker) Queued() int {
	s := w.s
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(w.queue)
}

// Closed reports whether w has been detached.
func (w *Worker) Closed() bool {
	s := w.s
	s.mu.Lock()
	defer s.mu.Unlock()
	return w.closed
}

// Next returns the next delivery of w. It waits until w has one, or ctx
// ends. A closed worker returns its first terminal error before any buffered
// delivery, or LEADER_UNAVAILABLE when closed without an explicit error.
func (w *Worker) Next(ctx context.Context) (Delivered, error) {
	s := w.s
	for {
		s.mu.Lock()
		if w.closed {
			closeErr := w.closeErr
			s.mu.Unlock()
			if closeErr != nil {
				return Delivered{}, closeErr
			}
			return Delivered{}, dberr.New(reasons.LeaderUnavailable, "the server stops, so it delivers no more events; connect again")
		}
		if len(w.queue) > 0 {
			d := w.queue[0]
			w.queue[0] = Delivered{}
			w.queue = w.queue[1:]
			s.mu.Unlock()
			return d, nil
		}
		s.mu.Unlock()
		select {
		case <-w.signal:
		case <-ctx.Done():
			if err := w.Err(); err != nil {
				return Delivered{}, err
			}
			return Delivered{}, ctx.Err()
		case <-s.ctx.Done():
			if err := w.Err(); err != nil {
				return Delivered{}, err
			}
			return Delivered{}, dberr.New(reasons.LeaderUnavailable, "the server stops, so it delivers no more events; connect again")
		}
	}
}

// Close detaches w. Its deliveries that it did not receive stay in
// progress until their ack_wait passes. The detach of the last worker of a
// Consumer closes its dispatcher, and waits for a step of the dispatcher in
// flight, which ends its waits with the end of its context. So a step of
// the dispatcher must not call it.
func (w *Worker) Close() {
	if !w.detach() {
		return
	}
	if err := w.sub.closeDispatcher(); err != nil {
		w.s.stopOnFailure(err)
	}
}

// detach takes w from the workers of its Consumer. When the Consumer has no
// worker left, it takes the Consumer from the service, so that the next
// attach registers a new dispatcher, and reports true: the caller closes the
// dispatcher.
func (w *Worker) detach() bool {
	s := w.s
	s.mu.Lock()
	defer s.mu.Unlock()
	w.closed = true
	w.queue = nil
	sub := w.sub
	if sub == nil {
		return false
	}
	sub.workers = slices.DeleteFunc(sub.workers, func(x *Worker) bool { return x == w })
	if len(sub.workers) > 0 {
		return false
	}
	return s.remove(sub)
}
