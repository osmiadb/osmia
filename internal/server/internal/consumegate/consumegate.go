// Package consumegate bounds concurrent open Consume streams and coordinates
// shutdown waiting for Consume credit-reader goroutines.
//
// # Invariants
//
//   - Open increments the open-stream count with compare-and-swap only when
//     open < max; otherwise it returns SERVER_BUSY with limit
//     consume_streams_in_progress without changing the count. Every successful
//     Open is paired with one Close.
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

// DefaultMaxConsumeStreams is the most streams of Consume that one node has
// open when the caller does not configure a positive limit.
const DefaultMaxConsumeStreams = 10_000

// Gate enforces the per-node Consume stream limit and waits for Consume
// credit-reader goroutines during shutdown.
type Gate struct {
	max  int
	open atomic.Int64

	mu      sync.Mutex
	stopped bool
	wg      sync.WaitGroup
}

// New returns a Gate allowing at most maxStreams open Consume streams. A
// non-positive maxStreams selects DefaultMaxConsumeStreams.
func New(maxStreams int) *Gate {
	if maxStreams <= 0 {
		maxStreams = DefaultMaxConsumeStreams
	}
	return &Gate{max: maxStreams}
}

// Open counts a new stream of Consume among the open streams of the node. It
// fails with SERVER_BUSY, and counts nothing, when the node is at its limit.
func (g *Gate) Open() error {
	for {
		open := g.open.Load()
		if open >= int64(g.max) {
			return dberr.New(reasons.ServerBusy, fmt.Sprintf("the server did not open the stream of Consume, because %d streams of Consume are open on the node, at the limit of %d; retry later or connect to another node", open, g.max),
				dberr.Field(reasons.MetadataLimit, "consume_streams_in_progress"))
		}
		if g.open.CompareAndSwap(open, open+1) {
			return nil
		}
	}
}

// Close removes one open stream counted by Open.
func (g *Gate) Close() {
	g.open.Add(-1)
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
