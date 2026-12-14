package engine

import (
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/cache"
)

// Pool shares node-wide storage engine resources across multiple Engine
// instances: the block cache, the open-file LRU pool, and the pinned-memtable
// memory tracker.
type Pool struct {
	blocks    *cache.Cache
	files     *cache.FilePool
	pins      *pinPool
	nextStore atomic.Uint32
}

// NewPool allocates a Pool bounded by the node-wide limits in f.
func NewPool(f base.Fixed) *Pool {
	return &Pool{
		blocks: cache.New(f.BlockCacheSize),
		files:  cache.NewFilePool(int(f.OpenFilesMax)),
		pins:   newPinPool(f.PinnedMemtableMemoryMax),
	}
}

// nextStoreID returns a unique non-zero store identifier for an attached Engine.
func (p *Pool) nextStoreID() uint32 { return p.nextStore.Add(1) }

// CacheBytes returns the total bytes currently held in the shared block cache.
func (p *Pool) CacheBytes() int64 { return p.blocks.Bytes() }

// BlockCounts returns the hits, the misses, and the drops of the shared
// block cache, as cache.Cache.Counts counts them.
func (p *Pool) BlockCounts() (hits, misses, drops uint64) { return p.blocks.Counts() }

// OpenFiles returns the total number of open data and value files across all
// stores attached to the Pool.
func (p *Pool) OpenFiles() int { return p.files.Count() }

// PinnedMemoryBytes returns the total in-memory pinned memtable bytes across
// all stores attached to the Pool.
func (p *Pool) PinnedMemoryBytes() int64 { return p.pins.Memory() }

// Close closes any remaining unused open files across all attached stores.
func (p *Pool) Close() error { return p.files.Close() }
