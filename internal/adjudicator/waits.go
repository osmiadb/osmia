package adjudicator

import (
	"context"
	"maps"
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

// waits holds the commits that wait for the Journal, and the commits whose
// callers still wait for their entries. Its methods are safe for concurrent
// use.
type waits struct {
	mu sync.Mutex
	// handing is the context of the commit that hands its entry to the
	// Journal now, or nil. One commit at a time hands its entry, because
	// the commit holds the token of serial.
	handing context.Context
	// byLSN holds the context of each commit whose entry the Journal took,
	// by the LSN of the entry, until the commit is done.
	byLSN map[logentry.LSN]context.Context
	// limit ends when stop is called. Then no commit waits for the
	// Journal, and the channel of stopped is closed.
	limit context.Context
	pass  context.CancelFunc
}

func newWaits() *waits {
	w := &waits{byLSN: map[logentry.LSN]context.Context{}}
	w.limit, w.pass = context.WithCancel(context.Background())
	return w
}

// handOver records that the commit of ctx hands its entry to the Journal.
// The caller calls handedOver when the Journal returns.
func (w *waits) handOver(ctx context.Context) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.handing = ctx
}

// handedOver records that the Journal took the entry that handOver
// recorded, and gave it lsn, when took is true. The commit then waits for
// the entry until done. When took is false, the Journal did not take the
// entry, and the commit waits for nothing.
func (w *waits) handedOver(lsn logentry.LSN, took bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if took {
		w.byLSN[lsn] = w.handing
	}
	w.handing = nil
}

// done records that the commit of the entry at lsn no longer waits.
func (w *waits) done(lsn logentry.LSN) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.byLSN, lsn)
}

// until returns a context that ends when ctx ends, or when stop is called.
// The caller calls the function that until returns when it no longer waits.
func (w *waits) until(ctx context.Context) (context.Context, func()) {
	wctx, cancel := context.WithCancel(ctx)
	unhook := context.AfterFunc(w.limit, cancel)
	return wctx, func() {
		unhook()
		cancel()
	}
}

// passed reports whether stop was called.
func (w *waits) passed() bool { return w.limit.Err() != nil }

// stopped returns a channel that closes when stop is called.
func (w *waits) stopped() <-chan struct{} { return w.limit.Done() }

// stop ends the waits for the Journal, now and later, and returns the
// contexts of the commits that wait now. It ends the waits and takes the
// contexts under one hold of mu. A commit whose wait ends calls done, which
// waits for mu, so the commit is still among the contexts that stop takes.
func (w *waits) stop() []context.Context {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.pass()
	ctxs := make([]context.Context, 0, len(w.byLSN)+1)
	if w.handing != nil {
		ctxs = append(ctxs, w.handing)
	}
	for _, lsn := range slices.Sorted(maps.Keys(w.byLSN)) {
		ctxs = append(ctxs, w.byLSN[lsn])
	}
	return ctxs
}
