// Package multiview owns single-shard and multi-shard read-only snapshot
// views, per-shard lock/expiry lifecycle, bounded chunked scanning with k-way
// merge heaps, key routing, and columnar projection wrappers.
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
	ChunkKeys  = 1024
	ChunkBytes = 256 << 10
)

// ErrChunkFull stops the scan of one chunk.
var ErrChunkFull = errors.New("the chunk of the scan is full")

// ErrQueryEnded is the error of a read after the end of its query.
var ErrQueryEnded = errors.New("the query read its view after its end")

// Scanner scans the keys of a range in forward or reverse key order.
type Scanner interface {
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
	ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error
}

// ScanMode selects forward, forward with deferred large values, or reverse
// chunk buffering.
type ScanMode uint8

const (
	ScanForward ScanMode = iota
	ScanForwardDeferLarge
	ScanReverse
)

// Chunk holds one buffered slice of key-value pairs returned by a scan chunk.
type Chunk struct {
	Buf  []byte
	Ends []int
	Next opt.Val[[]byte]
	Lazy bool
	Err  error
}

// Emit passes each buffered key-value pair in c to fn in order.
func (c *Chunk) Emit(fn func(key, value []byte) error) error {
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

// ChunkedScanner buffers up to ChunkKeys entries and ChunkBytes bytes from one
// forward or reverse scan callback into a Chunk.
type ChunkedScanner struct {
	Mode  ScanMode
	Chunk Chunk
}

// Visitor returns a scan callback that appends entries into cs.Chunk until the
// chunk limit is reached or ctx is canceled.
func (cs *ChunkedScanner) Visitor(ctx context.Context) func(key, value []byte) error {
	return func(key, value []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		c := &cs.Chunk
		if len(c.Ends) > 0 && (len(c.Ends) == 2*ChunkKeys || c.Lazy || len(c.Buf)+len(key)+len(value) > ChunkBytes) {
			switch cs.Mode {
			case ScanForward, ScanForwardDeferLarge:
				c.Next = opt.Some(bytes.Clone(key))
			case ScanReverse:
				keyStart := 0
				if len(c.Ends) > 2 {
					keyStart = c.Ends[len(c.Ends)-3]
				}
				c.Next = opt.Some(bytes.Clone(c.Buf[keyStart:c.Ends[len(c.Ends)-2]]))
			default:
				// Invariant: Mode is set only to the three ScanMode constants above.
				panic(fmt.Sprintf("unknown scan mode %d", cs.Mode))
			}
			return ErrChunkFull
		}
		switch cs.Mode {
		case ScanForward, ScanReverse:
		case ScanForwardDeferLarge:
			if len(key)+len(value) > ChunkBytes {
				c.Buf = append(c.Buf, key...)
				c.Ends = append(c.Ends, len(c.Buf), len(c.Buf))
				c.Lazy = true
				return nil
			}
		default:
			// Invariant: Mode is set only to the three ScanMode constants above.
			panic(fmt.Sprintf("unknown scan mode %d", cs.Mode))
		}
		c.Buf = append(c.Buf, key...)
		c.Ends = append(c.Ends, len(c.Buf))
		c.Buf = append(c.Buf, value...)
		c.Ends = append(c.Ends, len(c.Buf))
		return nil
	}
}

// Finish converts ErrChunkFull into a nil error while returning the buffered
// chunk.
func (cs *ChunkedScanner) Finish(err error) (Chunk, error) {
	if errors.Is(err, ErrChunkFull) {
		return cs.Chunk, nil
	}
	return cs.Chunk, err
}
