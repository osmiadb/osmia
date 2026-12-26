package columnar

import (
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"sync"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/process/memlimit"
)

// DefaultCacheBytes is the capacity of a ChunkCache in a pool with no limit.
const DefaultCacheBytes = 64 << 20

// cacheShards is the number of the shards of a ChunkCache.
const cacheShards = 16

// ChunkCache holds decoded column chunks of .cpart files, up to its
// capacity: a fixed number of bytes, or the limit of its pool in the budget
// of the node, which falls while the reservations of the budget grow. It is
// apart from the block cache of the KV Store, so a scan of many chunks
// evicts only other chunks. It drops the chunks that were used least
// recently, of all the shards. A chunk of more than a quarter of the
// capacity is not kept, so that one large chunk does not empty the cache.
// Its methods are safe for concurrent use: each shard has a lock of its own.
// bytes counts each chunk before a shard lists it, so a put never makes it
// pass the capacity. After the capacity falls, the next puts drop chunks
// until they fit.
type ChunkCache struct {
	capacity int64
	pool     *memlimit.Class
	// mem, when non-nil, tracks bytes. Account.mu is a leaf lock acquired
	// under cacheShard.mu on duplicate rollback and eviction.
	mem   *memlimit.Account
	bytes atomic.Int64
	// clock counts the uses of the chunks, so that an eviction finds the
	// least recently used chunk of all the shards.
	clock  atomic.Uint64
	shards [cacheShards]cacheShard
	// afterPut, when it is not nil, runs at the end of each put of a chunk
	// that the cache may keep. A test sets it to stop puts in turn.
	afterPut func()
}

type cacheShard struct {
	mu    sync.Mutex
	order list.List
	items map[cacheKey]*list.Element
}

// cacheKey names a chunk: the hash of its file, its Row Group, and its
// column. The name of a file is the hash of its bytes, so a chunk under a
// key never changes.
type cacheKey struct {
	part     [sha256.Size]byte
	rowGroup uint32
	col      uint64
}

type cacheItem struct {
	key  cacheKey
	blk  *block
	size int64
	// stamp is the value of the clock of the cache at the last use.
	stamp uint64
}

// NewChunkCache returns an empty ChunkCache of capacityBytes bytes.
func NewChunkCache(capacityBytes int64) *ChunkCache {
	c := &ChunkCache{capacity: capacityBytes}
	for i := range c.shards {
		c.shards[i].items = map[cacheKey]*list.Element{}
	}
	return c
}

// NewPooledChunkCache returns an empty ChunkCache whose capacity is the limit
// of pool, or DefaultCacheBytes when pool is nil or unlimited. When mem is
// non-nil, it tracks the live bytes held in the cache.
func NewPooledChunkCache(pool *memlimit.Class, mem *memlimit.Account) *ChunkCache {
	c := NewChunkCache(DefaultCacheBytes)
	c.pool = pool
	c.mem = mem
	return c
}

// Close releases the memory account of c.
func (c *ChunkCache) Close() {
	if c == nil {
		return
	}
	c.mem.Close()
}

// limit returns the capacity of c now.
func (c *ChunkCache) limit() int64 {
	if c.pool != nil {
		if l := c.pool.Limit(); l != math.MaxInt64 {
			return l
		}
	}
	return c.capacity
}

// Bytes returns the bytes of the chunks that the cache holds.
func (c *ChunkCache) Bytes() int64 { return c.bytes.Load() }

func (c *ChunkCache) shard(k cacheKey) *cacheShard {
	h := binary.LittleEndian.Uint32(k.part[:]) ^ k.rowGroup*0x9e3779b1 ^ uint32(k.col*0x85ebca6b)
	return &c.shards[h%cacheShards]
}

// get returns the chunk at k, or nil.
func (c *ChunkCache) get(k cacheKey) *block {
	s := c.shard(k)
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[k]
	if !ok {
		return nil
	}
	s.order.MoveToFront(e)
	it := e.Value.(*cacheItem)
	it.stamp = c.clock.Add(1)
	return it.blk
}

// put keeps the chunk b at k, unless it has more than a quarter of the
// capacity. It first takes the bytes of b from the capacity, and drops the
// least recently used chunks until they fit, so that the cache never holds
// more than its capacity, also while other puts run. It does not keep b when
// nothing is left to drop: the bytes that other puts took fill the cache.
func (c *ChunkCache) put(k cacheKey, b *block) {
	size := b.memSize()
	if size > c.limit()/4 {
		return
	}
	if c.afterPut != nil {
		defer c.afterPut()
	}
	s := c.shard(k)
	if s.touch(k, c.clock.Add(1)) || !c.reserve(size) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.items[k]; ok {
		c.bytes.Add(-size)
		c.mem.Add(-size)
		return
	}
	s.items[k] = s.order.PushFront(&cacheItem{key: k, blk: b, size: size, stamp: c.clock.Add(1)})
}

// touch marks the chunk at k as used, and reports whether the shard has it.
func (s *cacheShard) touch(k cacheKey, stamp uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[k]
	if ok {
		s.order.MoveToFront(e)
		e.Value.(*cacheItem).stamp = stamp
	}
	return ok
}

// reserve takes size bytes from the capacity. It drops the least recently
// used chunk of all the shards while they do not fit, and reports false when
// no chunk is left to drop.
func (c *ChunkCache) reserve(size int64) bool {
	for {
		held := c.bytes.Load()
		if held+size <= c.limit() {
			if c.bytes.CompareAndSwap(held, held+size) {
				c.mem.Add(size)
				return true
			}
			continue
		}
		if !c.evictOne() {
			return false
		}
	}
}

// evictOne drops the least recently used chunk of all the shards, and
// reports false when the shards hold no chunk. It holds one lock of a shard
// at a time.
func (c *ChunkCache) evictOne() bool {
	for {
		victim, oldest := -1, uint64(0)
		for i := range c.shards {
			s := &c.shards[i]
			s.mu.Lock()
			if e := s.order.Back(); e != nil {
				if st := e.Value.(*cacheItem).stamp; victim < 0 || st < oldest {
					victim, oldest = i, st
				}
			}
			s.mu.Unlock()
		}
		if victim < 0 {
			return false
		}
		s := &c.shards[victim]
		s.mu.Lock()
		e := s.order.Back()
		if e != nil {
			it := e.Value.(*cacheItem)
			s.order.Remove(e)
			delete(s.items, it.key)
			c.bytes.Add(-it.size)
			c.mem.Add(-it.size)
		}
		s.mu.Unlock()
		if e != nil {
			return true
		}
	}
}
