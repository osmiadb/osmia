// Package multiview owns single-shard and multi-shard read-only snapshot
// views, per-shard lock/expiry lifecycle, bounded chunked scanning with k-way
// merge heaps, key routing, and columnar projection wrappers.
//
// # Invariants
//
//   - SingleView and MultiView expose only Snapshot-prefixed read methods:
//     no uncommitted-write overlay, no OCC read-set recording, and no write
//     methods.
//   - shardSnap.mu synchronizes view access with close: key reads and metadata
//     calls take Lock, columnar row-group decodes take RLock so decodes run
//     concurrently while excluding CloseView, and expire uses TryLock so it
//     never deadlocks with an active read.
//   - Every scan chunk holds at most chunkKeys entries and chunkBytes bytes
//     (and at least one key so forward progress is always guaranteed).
//   - Scatter registers its root and per-shard expiry watches atomically via
//     snapshots.Registry.Track and closes every opened view and registry entry
//     in MultiView.Close.
//   - MultiView cancels its internal query context via context.WithCancelCause,
//     and its chunked scans and shard opens report a cancellation as that
//     cause. The first expiry cause is the one that closes the shards.
//   - openShardsParallel and scanMerged cancel sibling operations via
//     context.WithCancelCause and return the first non-cancellation error
//     before any cancellation error. A scan returns the error of a shard or a
//     callback as it is, also when the snapshot expired meanwhile.
//   - The view of a shard is read only under the lock of the shard once the
//     expiry watch of the query is registered, because expiry closes it.
//   - Each restricted view returned by MultiView.ShardViews reads only keys
//     belonging to its single assigned Data Shard.
//   - Key-routed reads (SnapshotLookup* and SnapshotCursor), of MultiView and
//     of its restricted views, fail closed on every key kind that keyroute
//     places ShardOwned. SystemJobsLookup is a per-shard read: it scans each
//     shard directly, without key routing.
package multiview

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/opt"
)

// The size of the chunks in which a query scans its view: the number of keys,
// and the bytes of keys and values. A chunk holds at least one key.
const (
	chunkKeys  = 1024
	chunkBytes = 256 << 10
)

// errChunkFull stops the scan of one chunk.
var errChunkFull = errors.New("the chunk of the scan is full")

// errQueryEnded is the error of a read after the end of its query.
var errQueryEnded = errors.New("the query read its view after its end")

// scanner scans the keys of a range in forward or reverse key order.
type scanner interface {
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
	ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error
}

// scanMode selects forward, forward with deferred large values, or reverse
// chunk buffering.
type scanMode uint8

const (
	scanForward scanMode = iota
	scanForwardDeferLarge
	scanReverse
)

// chunk holds one buffered slice of key-value pairs returned by a scan chunk.
type chunk struct {
	Buf  []byte
	Ends []int
	Next opt.Val[[]byte]
	Lazy bool
	Err  error
}

// Emit passes each buffered key-value pair in c to fn in order.
func (c *chunk) Emit(fn func(key, value []byte) error) error {
	start := 0
	for i := 0; i < len(c.Ends); i += 2 {
		key := c.Buf[start:c.Ends[i]:c.Ends[i]]
		val := c.Buf[c.Ends[i]:c.Ends[i+1]:c.Ends[i+1]]
		start = c.Ends[i+1]
		if err := fn(key, val); err != nil {
			return err
		}
	}
	return nil
}

// chunkedScanner buffers up to chunkKeys entries and chunkBytes bytes from one
// forward or reverse scan callback into a chunk.
//
// In scanForwardDeferLarge mode (multi-shard merge heaps), an entry whose
// key+value exceeds chunkBytes on an empty chunk stores only its key and sets
// Lazy so callers materialize the value only at the merge head.
type chunkedScanner struct {
	Mode  scanMode
	Chunk chunk
}

// Visitor returns a scan callback that appends entries into cs.Chunk until the
// chunk limit is reached or ctx is canceled, returning context.Cause(ctx) on
// cancellation.
func (cs *chunkedScanner) Visitor(ctx context.Context) func(key, value []byte) error {
	return func(key, value []byte) error {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		c := &cs.Chunk
		if len(c.Ends) > 0 && (len(c.Ends) == 2*chunkKeys || c.Lazy || len(c.Buf)+len(key)+len(value) > chunkBytes) {
			switch cs.Mode {
			case scanForward, scanForwardDeferLarge:
				c.Next = opt.Some(bytes.Clone(key))
			case scanReverse:
				keyStart := 0
				if len(c.Ends) > 2 {
					keyStart = c.Ends[len(c.Ends)-3]
				}
				c.Next = opt.Some(bytes.Clone(c.Buf[keyStart:c.Ends[len(c.Ends)-2]]))
			default:
				// Invariant: Mode is set only to the three scanMode constants above.
				panic(fmt.Sprintf("unknown scan mode %d", cs.Mode))
			}
			return errChunkFull
		}
		switch cs.Mode {
		case scanForward, scanReverse:
		case scanForwardDeferLarge:
			if len(key)+len(value) > chunkBytes {
				c.Buf = append(c.Buf, key...)
				c.Ends = append(c.Ends, len(c.Buf), len(c.Buf))
				c.Lazy = true
				return nil
			}
		default:
			// Invariant: Mode is set only to the three scanMode constants above.
			panic(fmt.Sprintf("unknown scan mode %d", cs.Mode))
		}
		c.Buf = append(c.Buf, key...)
		c.Ends = append(c.Ends, len(c.Buf))
		c.Buf = append(c.Buf, value...)
		c.Ends = append(c.Ends, len(c.Buf))
		return nil
	}
}

// Finish converts errChunkFull into a nil error while returning the buffered
// chunk.
func (cs *chunkedScanner) Finish(err error) (chunk, error) {
	if errors.Is(err, errChunkFull) {
		return cs.Chunk, nil
	}
	return cs.Chunk, err
}
