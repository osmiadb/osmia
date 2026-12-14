package columnar

import (
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"sync"
	"sync/atomic"
)

// DefaultCacheBytes is the capacity of a ChunkCache that a node makes.
const DefaultCacheBytes = 64 << 20

// cacheShards is the number of the shards of a ChunkCache.
const cacheShards = 16

// ChunkCache holds decoded column chunks of .cpart files, up to a fixed
// number of bytes. It is apart from the block cache of the KV Store, so a
// scan of many chunks evicts only other chunks. It drops the chunks that
// were used least recently, of all the shards. A chunk of more than a quarter of the capacity
// is not kept, so that one large chunk does not empty the cache. Its methods
// are safe for concurrent use: each shard has a lock of its own.
type ChunkCache struct {
	capacity int64
	bytes    atomic.Int64
	// clock counts the uses of the chunks, so that an eviction finds the
	// least recently used chunk of all the shards.
	clock  atomic.Uint64
	shards [cacheShards]cacheShard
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
// capacity. Then it drops the least recently used chunks until the cache
// holds at most its capacity.
func (c *ChunkCache) put(k cacheKey, b *block) {
	size := b.memSize()
	if size > c.capacity/4 {
		return
	}
	s := c.shard(k)
	s.mu.Lock()
	if e, ok := s.items[k]; ok {
		s.order.MoveToFront(e)
		e.Value.(*cacheItem).stamp = c.clock.Add(1)
		s.mu.Unlock()
		return
	}
	e := s.order.PushFront(&cacheItem{key: k, blk: b, size: size, stamp: c.clock.Add(1)})
	s.items[k] = e
	c.bytes.Add(size)
	s.mu.Unlock()
	c.evict(e)
}

// evict drops the least recently used chunks of all the shards until the
// cache holds at most its capacity. It does not drop keep, the chunk that a
// put just added.
func (c *ChunkCache) evict(keep *list.Element) {
	for c.bytes.Load() > c.capacity {
		victim, oldest := -1, uint64(0)
		for i := range c.shards {
			s := &c.shards[i]
			s.mu.Lock()
			if e := s.tail(keep); e != nil {
				if st := e.Value.(*cacheItem).stamp; victim < 0 || st < oldest {
					victim, oldest = i, st
				}
			}
			s.mu.Unlock()
		}
		if victim < 0 {
			return
		}
		s := &c.shards[victim]
		s.mu.Lock()
		if e := s.tail(keep); e != nil {
			it := e.Value.(*cacheItem)
			s.order.Remove(e)
			delete(s.items, it.key)
			c.bytes.Add(-it.size)
		}
		s.mu.Unlock()
	}
}

// tail returns the least recently used chunk of the shard other than keep,
// or nil. The caller holds mu.
func (s *cacheShard) tail(keep *list.Element) *list.Element {
	e := s.order.Back()
	if e == keep && e != nil {
		e = e.Prev()
	}
	return e
}
