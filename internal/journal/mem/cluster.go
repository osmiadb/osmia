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
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/opt"
)

// Cluster holds the Logs of the shards of a node for --in-memory. The zero
// value is not usable. Call NewCluster.
type Cluster struct {
	// order is the counter that the Logs of the Cluster share.
	order atomic.Uint64

	// Lock ordering: mu -> Log.mu -> gate.Gate.mu.
	mu     sync.Mutex
	closed bool
	gate   *gate.Gate
	shards map[ids.ShardID]*Log
	floors map[ids.ShardID]opt.Val[logentry.LSN]
}

// FrameEntry is an entry that ScanFrames passes.
type FrameEntry struct {
	ShardID ids.ShardID
	LSN     logentry.LSN
	Data    []byte
}

// NewCluster returns a Cluster with no shards backed by g.
func NewCluster(g *gate.Gate) *Cluster {
	if g == nil {
		panic("mem.NewCluster: gate must not be nil")
	}
	return &Cluster{
		gate:   g,
		shards: make(map[ids.ShardID]*Log),
		floors: make(map[ids.ShardID]opt.Val[logentry.LSN]),
	}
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
	l := newLog(&c.order, c.gate)
	if floor, ok := c.floors[id]; ok {
		l.cloneFloor = floor
	}
	c.shards[id] = l
	return l, nil
}

// ShardIDs returns all shard IDs opened in the Cluster, sorted lexically.
func (c *Cluster) ShardIDs() []ids.ShardID {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Sorted(maps.Keys(c.shards))
}

// SetCloneFloor pins or advances id's clone retention floor when floor is Some
// (retaining every entry at or after that LSN across checkpoints), or releases
// it when floor is None, dropping any entries already covered by a checkpoint.
func (c *Cluster) SetCloneFloor(id ids.ShardID, floor opt.Val[logentry.LSN]) error {
	if id == "" {
		return errors.New("set shard clone floor: shard ID must not be empty")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return journal.ErrClosed
	}
	if lsn, ok := floor.Get(); ok {
		if lsn == 0 {
			return fmt.Errorf("set clone floor for shard %q: LSN must be at least 1", id)
		}
		if cur, has := c.floors[id].Get(); !has || lsn > cur {
			c.floors[id] = opt.Some(lsn)
		}
	} else {
		delete(c.floors, id)
	}
	if l, ok := c.shards[id]; ok {
		return l.setCloneFloor(floor)
	}
	return nil
}

// PendingBytes returns the size of the data of the entries that wait for a
// checkpoint across the Logs of the Cluster, excluding entries retained only
// by a clone floor.
func (c *Cluster) PendingBytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var total int64
	for _, l := range c.shards {
		total += l.pending()
	}
	return total
}

// UnshippedBytes returns 0 because in-memory clusters do not retain WAL for
// backup shipping.
func (c *Cluster) UnshippedBytes() int64 { return 0 }

// PinnedCloneBytes returns the total size of retained entries at or after any
// shard's clone floor across the Logs of the Cluster.
func (c *Cluster) PinnedCloneBytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var total int64
	for _, l := range c.shards {
		total += l.pinnedCloneBytes()
	}
	return total
}

// OldestSegmentAge returns opt.None because in-memory clusters have no disk
// segments.
func (c *Cluster) OldestSegmentAge() opt.Val[time.Duration] {
	return opt.None[time.Duration]()
}

// OldestPinnedCloneSegmentAge returns opt.None because in-memory clusters have
// no disk segments.
func (c *Cluster) OldestPinnedCloneSegmentAge() opt.Val[time.Duration] {
	return opt.None[time.Duration]()
}

// Cut is a no-op on in-memory clusters after checking that the cluster is open.
func (c *Cluster) Cut() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return journal.ErrClosed
	}
	return nil
}

// MarkShipped is a no-op on in-memory clusters after checking that id is
// non-empty and the cluster is open.
func (c *Cluster) MarkShipped(id ids.ShardID, _ logentry.LSN) error {
	if id == "" {
		return errors.New("mark shard shipped: shard ID must not be empty")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return journal.ErrClosed
	}
	return nil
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
	c.gate.Close()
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

// ScanShardRange streams committed entries of shard id in the half-open range
// (afterLSN, upToLSN] in LSN order. It returns *journal.ErrRangeReclaimed
// (wrapped with shard context) if any LSN in the range was already dropped by
// a checkpoint.
func (c *Cluster) ScanShardRange(ctx context.Context, id ids.ShardID, afterLSN, upToLSN logentry.LSN, fn func(logentry.LSN, []byte) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == "" {
		return errors.New("scan shard range: shard ID must not be empty")
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return journal.ErrClosed
	}
	if afterLSN > upToLSN {
		c.mu.Unlock()
		return fmt.Errorf("scan shard %q range (%d, %d]: start LSN exceeds end LSN", id, afterLSN, upToLSN)
	}
	l, ok := c.shards[id]
	if !ok {
		c.mu.Unlock()
		if upToLSN > 0 {
			return fmt.Errorf("scan shard %q range (%d, %d]: the last committed LSN is 0", id, afterLSN, upToLSN)
		}
		return nil
	}
	checkpointed, entries := l.kept()
	c.mu.Unlock()
	committed := checkpointed + logentry.LSN(len(entries))
	if upToLSN > committed {
		return fmt.Errorf("scan shard %q range (%d, %d]: the last committed LSN is %d", id, afterLSN, upToLSN, committed)
	}
	if afterLSN == upToLSN {
		return nil
	}
	first := afterLSN + 1
	if first <= checkpointed {
		return fmt.Errorf("scan shard %q: %w", id, &journal.ErrRangeReclaimed{
			Requested: first,
			Available: checkpointed + 1,
		})
	}
	for lsn := first; lsn <= upToLSN; lsn++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(lsn, bytes.Clone(entries[lsn-checkpointed-1].data)); err != nil {
			return err
		}
	}
	return nil
}
