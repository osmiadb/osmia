package columnar

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// PoolOptions are the options of NewPool.
type PoolOptions struct {
	// MemoryBudget is the node-wide memory budget in bytes. The cache of the
	// chunks takes an eighth of it, up to its own limit. 0 means no budget.
	MemoryBudget int64
	// Clock measures the time for which the appends wait. It must not be
	// nil.
	Clock clock.Clock
}

// Pool holds what the Columnar Stores of the shards of a node share: the
// memory of their MemParts, which makes the appends wait at its limit, and
// a bounded cache of the chunks apart from the cache of blocks of the KV
// Store, so that a scan of the parts does not push the hot blocks of the
// tables out of memory. Its methods are safe for concurrent use.
type Pool struct {
	clock    clock.Clock
	memLimit int64
	cache    *cache

	mu   sync.Mutex
	used int64
	// room is closed and made again each time used goes down.
	room chan struct{}
	// pressure is called when an append starts to wait for room.
	pressure func()
	// stalled is the time in nanoseconds for which the appends waited.
	stalled atomic.Int64
}

// NewPool returns a Pool with the limits of o.
func NewPool(o PoolOptions) *Pool {
	size := testport.Threshold(cacheMax, smallCacheMax)
	if o.MemoryBudget > 0 {
		size = min(size, o.MemoryBudget/8)
	}
	return &Pool{
		clock:    o.Clock,
		memLimit: testport.Threshold(memoryMax, smallMemoryMax),
		cache:    newCache(size),
		room:     make(chan struct{}),
	}
}

// OnPressure sets the function that the Pool calls, with no lock held, when
// an append starts to wait for the memory of the MemParts. The owner makes
// room then: a checkpoint flushes the MemParts of every shard.
func (p *Pool) OnPressure(f func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pressure = f
}

// add changes the memory of the MemParts by delta.
func (p *Pool) add(delta int64) {
	if delta == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.used += delta
	if delta < 0 {
		close(p.room)
		p.room = make(chan struct{})
	}
}

// WaitRoom waits while the MemParts of the node hold their memory limit or
// more, until a flush makes room or ctx ends. The flushes of each shard come
// at points of its entries alone, so the wait changes no flush. The time of
// the wait counts in Stats. It returns the error of ctx when ctx ended.
func (p *Pool) WaitRoom(ctx context.Context) error {
	start := time.Time{}
	defer func() {
		if !start.IsZero() {
			p.stalled.Add(int64(p.clock.Now().Sub(start)))
		}
	}()
	for {
		p.mu.Lock()
		if p.used < p.memLimit {
			p.mu.Unlock()
			return nil
		}
		room, pressure := p.room, p.pressure
		p.mu.Unlock()
		if start.IsZero() {
			start = p.clock.Now()
			if pressure != nil {
				pressure()
			}
		}
		select {
		case <-room:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Stall adds d to the time for which the appends waited, for a wait of the
// owner for a merge that Stalled asked for.
func (p *Pool) Stall(d time.Duration) { p.stalled.Add(int64(d)) }

// PoolStats are the numbers of the metrics of a Pool.
type PoolStats struct {
	// MemoryBytes is the memory of the MemParts of all the shards.
	MemoryBytes int64
	// CacheBytes is the memory of the cache of the chunks.
	CacheBytes int64
	// WriteStall is the time for which the appends waited for room or for
	// a merge.
	WriteStall time.Duration
}

// Stats returns the numbers of the metrics of p.
func (p *Pool) Stats() PoolStats {
	p.mu.Lock()
	used := p.used
	p.mu.Unlock()
	return PoolStats{MemoryBytes: used, CacheBytes: p.cache.bytes(), WriteStall: time.Duration(p.stalled.Load())}
}
