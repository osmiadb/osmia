package engine

import (
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/cache"
)

// Pool shares node-wide storage engine resources across multiple Engine
// instances: the block cache, the pool of open files, the pinned-memtable
// memory tracker, and the memory of the active and frozen memtables.
type Pool struct {
	budget *memlimit.Budget
	blocks *cache.Cache
	files  *filepool.Pool
	// ownsFiles is true when NewPool made files.
	ownsFiles bool
	pins      *pinPool
	mem       *memPool
	nextStore atomic.Uint32
}

// NewPool allocates a Pool bounded by the node-wide limits in f. memtables
// returns the limit of the memory of the active and frozen memtables of all
// the engines of the Pool, which can change over time. When it is nil, that
// memory has no limit but the memtables of each engine. budget, when non-nil,
// supplies the Memtables, BlockCache, PinnedMemtables, and TableReaders
// accounts of the Pool and its attached engines. files is the pool of the
// open files that the engines share with the other stores of the node. When it
// is nil, NewPool makes one of f.OpenFilesMax files, and Close closes it.
func NewPool(f base.Fixed, memtables func() int64, budget *memlimit.Budget, files *filepool.Pool) *Pool {
	owns := files == nil
	if owns {
		files = filepool.New(int(f.OpenFilesMax))
	}
	return &Pool{
		budget:    budget,
		blocks:    cache.NewPooled(f.BlockCacheSize, budget),
		files:     files,
		ownsFiles: owns,
		pins:      newPinPool(f.PinnedMemtableMemoryMax, budget),
		mem:       newMemPool(memtables, budget.Account(memlimit.Memtables)),
	}
}

// nextStoreID returns a unique non-zero store identifier for an attached Engine.
func (p *Pool) nextStoreID() uint32 { return p.nextStore.Add(1) }

// CacheBytes returns the total bytes currently held in the shared block cache.
func (p *Pool) CacheBytes() int64 { return p.blocks.Bytes() }

// BlockCounts returns the hits, the misses, and the drops of the shared
// block cache, as cache.Cache.Counts counts them.
func (p *Pool) BlockCounts() (hits, misses, drops uint64) { return p.blocks.Counts() }

// OpenFiles returns the number of the open files of the pool of open files:
// the files of the engines of the Pool, and those of the other stores that
// share it.
func (p *Pool) OpenFiles() int { return p.files.Count() }

// Files returns the pool of the open files of the engines.
func (p *Pool) Files() *filepool.Pool { return p.files }

// PinnedMemoryBytes returns the total in-memory pinned memtable bytes across
// all stores attached to the Pool.
func (p *Pool) PinnedMemoryBytes() int64 { return p.pins.Memory() }

// NotifyBroken disables memory gating and calls each function of OnFreed,
// once for the life of the Pool. The break of an engine only disables the
// gating, because it can happen under a lock. The owner of a broken engine
// calls NotifyBroken while it holds no lock of the engine.
func (p *Pool) NotifyBroken() {
	p.mem.setBroken()
	p.mem.notifyBroken()
}

// Close disables memory gating, wakes registered listeners, releases the
// Pool memory accounts, and closes the pool of open files when NewPool made
// it.
func (p *Pool) Close() error {
	p.NotifyBroken()
	p.mem.closeAccount()
	p.pins.closeAccount()
	p.blocks.Close()
	if !p.ownsFiles {
		return nil
	}
	return p.files.Close()
}
