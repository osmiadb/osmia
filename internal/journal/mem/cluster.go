package mem

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
)

// Cluster holds the Logs of the shards of a node for --in-memory. The zero
// value is not usable. Call NewCluster.
type Cluster struct {
	// order is the counter that the Logs of the Cluster share.
	order atomic.Uint64

	// Lock ordering: mu -> Log.mu.
	mu     sync.Mutex
	closed bool
	shards map[ids.ShardID]*Log
}

// FrameEntry is an entry that ScanFrames passes.
type FrameEntry struct {
	ShardID ids.ShardID
	LSN     logentry.LSN
	Data    []byte
}

// NewCluster returns a Cluster with no shards.
func NewCluster() *Cluster {
	return &Cluster{shards: make(map[ids.ShardID]*Log)}
}

// Shard returns a new Log for the shard id. The Cluster opens each shard
// once.
func (c *Cluster) Shard(id ids.ShardID) (*Log, error) {
	if id == "" {
		return nil, errors.New("open the journal of a shard: the shard ID is empty")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, journal.ErrClosed
	}
	if _, ok := c.shards[id]; ok {
		return nil, fmt.Errorf("open the journal of shard %q: the cluster opened it already, and opens each shard once", id)
	}
	l := newLog(&c.order)
	c.shards[id] = l
	return l, nil
}

// ShardIDs returns all shard IDs opened in the Cluster, sorted lexically.
func (c *Cluster) ShardIDs() []ids.ShardID {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Sorted(maps.Keys(c.shards))
}

// PendingBytes returns the size of the data of the entries that the Logs of
// the Cluster keep: the entries after the last checkpoint of each shard.
func (c *Cluster) PendingBytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var total int64
	for _, l := range c.shards {
		total += l.pending()
	}
	return total
}

// Close closes every Log of the Cluster that is open. Close of a closed
// Cluster returns journal.ErrClosed.
func (c *Cluster) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return journal.ErrClosed
	}
	c.closed = true
	for _, l := range c.shards {
		l.end()
	}
	return nil
}

// ScanFrames passes each entry that the Logs of the Cluster keep to fn, in
// the order in which the Logs took them. Each entry is a frame of its own.
func (c *Cluster) ScanFrames(ctx context.Context, fn func([]FrameEntry) error) error {
	type kept struct {
		order uint64
		entry FrameEntry
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return journal.ErrClosed
	}
	var all []kept
	for id, l := range c.shards {
		checkpointed, entries := l.kept()
		for i, e := range entries {
			all = append(all, kept{order: e.order, entry: FrameEntry{ShardID: id, LSN: checkpointed + 1 + logentry.LSN(i), Data: e.data}})
		}
	}
	c.mu.Unlock()
	slices.SortFunc(all, func(a, b kept) int { return cmp.Compare(a.order, b.order) })
	for _, k := range all {
		if err := ctx.Err(); err != nil {
			return err
		}
		k.entry.Data = bytes.Clone(k.entry.Data)
		if err := fn([]FrameEntry{k.entry}); err != nil {
			return err
		}
	}
	return nil
}

// ScanShard passes each committed entry of the shard id to fn, in LSN order
// from LSN 1. It fails with journal.ErrDataCorrupted when a checkpoint
// dropped the entries from LSN 1.
func (c *Cluster) ScanShard(ctx context.Context, id ids.ShardID, fn func(logentry.LSN, []byte) error) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return journal.ErrClosed
	}
	l, ok := c.shards[id]
	if !ok {
		c.mu.Unlock()
		return nil
	}
	checkpointed, entries := l.kept()
	c.mu.Unlock()
	if checkpointed > 0 {
		return diskerr.Corrupted(fmt.Errorf("scan the entries of shard %q from LSN 1: a checkpoint at LSN %d holds the entries up to it, and the journal dropped them", id, checkpointed))
	}
	for i, e := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(logentry.LSN(i+1), bytes.Clone(e.data)); err != nil {
			return err
		}
	}
	return nil
}
