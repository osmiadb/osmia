// Package consumegate bounds concurrent open Consume streams and coordinates
// shutdown waiting for Consume credit-reader goroutines.
//
// # Invariants
//
//   - Open increments the open-stream count with compare-and-swap only when
//     open < max; otherwise it returns SERVER_BUSY with limit
//     consume_streams_in_progress without changing the count. Only the Slot
//     returned by Open can decrement the count, and Slot.Close is idempotent.
//   - A credit reader can outlive the handler of its stream because the stream
//     read ends only after the handler returns. WaitReaders prevents any
//     subsequent StartReader from running and blocks until every started
//     reader has returned. Callers must wait for all active RPC and Consume
//     stream handlers to return before calling WaitReaders.
package consumegate

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// defaultMaxConsumeStreams is the most streams of Consume that one node has
// open when the caller does not configure a positive limit.
const defaultMaxConsumeStreams = 10_000

// Gate enforces the per-node Consume stream limit and waits for Consume
// credit-reader goroutines during shutdown.
type Gate struct {
	max  int
	open atomic.Int64

	mu      sync.Mutex
	stopped bool
	wg      sync.WaitGroup
}

// Slot represents one active Consume stream counted by Gate.Open. Call Close
// when the stream handler returns to release the slot.
type Slot struct {
	gate   *Gate
	closed atomic.Bool
}

// Close releases the stream slot counted by Open. Calling Close more than once
// has no additional effect.
func (s *Slot) Close() {
	if s.closed.CompareAndSwap(false, true) {
		s.gate.open.Add(-1)
	}
}

// New returns a Gate allowing at most maxStreams open Consume streams. A
// non-positive maxStreams selects defaultMaxConsumeStreams.
func New(maxStreams int) *Gate {
	if maxStreams <= 0 {
		maxStreams = defaultMaxConsumeStreams
	}
	return &Gate{max: maxStreams}
}

// Open counts a new stream of Consume among the open streams of the node and
// returns a Slot that releases it on Close. It fails with SERVER_BUSY, and
// counts nothing, when the node is at its limit.
func (g *Gate) Open() (*Slot, error) {
	for {
		open := g.open.Load()
		if open >= int64(g.max) {
			return nil, dberr.New(reasons.ServerBusy, fmt.Sprintf("the server did not open the stream of Consume, because %d streams of Consume are open on the node, at the limit of %d; retry later or connect to another node", open, g.max),
				dberr.Field(reasons.MetadataLimit, "consume_streams_in_progress"))
		}
		if g.open.CompareAndSwap(open, open+1) {
			return &Slot{gate: g}, nil
		}
	}
}

// OpenCount returns the current number of open Consume streams.
func (g *Gate) OpenCount() int {
	return int(g.open.Load())
}

// StartReader runs read on a goroutine of g and reports true. After
// WaitReaders begins, it runs nothing and reports false.
func (g *Gate) StartReader(read func()) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped {
		return false
	}
	//detcheck:allow the receive of the credits of a Consume stream, which the stop of the server waits for
	g.wg.Go(read)
	return true
}

// WaitReaders starts no more readers and waits until each started reader has
// returned. The caller ends all active RPC and Consume stream handlers first,
// because a reader waits for the end of its handler.
func (g *Gate) WaitReaders() {
	g.mu.Lock()
	g.stopped = true
	g.mu.Unlock()
	g.wg.Wait()
}
