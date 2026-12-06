package columnar

import (
	"container/list"
	"sync"
)

// cache is a bounded cache of the decoded chunks and the metadata of the
// parts, by the bytes that each entry counts for. It drops the entries that
// were used least recently. Its methods are safe for concurrent use.
type cache struct {
	max int64

	mu    sync.Mutex
	size  int64
	order *list.List
	items map[cacheKey]*list.Element
}

// cacheKey names an entry: the name of a part file and the offset of a
// chunk in it, or -1 for the metadata of the part. The name of a file is
// the hash of its bytes, so two shards that hold the same file share its
// entries.
type cacheKey struct {
	name string
	off  int64
}

// cacheItem is an entry of the cache.
type cacheItem struct {
	key   cacheKey
	value any
	size  int64
}

// newCache returns an empty cache of max bytes.
func newCache(max int64) *cache {
	return &cache{max: max, order: list.New(), items: map[cacheKey]*list.Element{}}
}

// get returns the value at k, or nil.
func (c *cache) get(k cacheKey) any {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.items[k]
	if !ok {
		return nil
	}
	c.order.MoveToFront(e)
	return e.Value.(*cacheItem).value
}

// put keeps v at k, as size bytes, unless it is larger than the cache.
func (c *cache) put(k cacheKey, v any, size int64) {
	if size > c.max {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.items[k]; ok {
		c.size -= e.Value.(*cacheItem).size
		c.order.Remove(e)
	}
	c.items[k] = c.order.PushFront(&cacheItem{key: k, value: v, size: size})
	c.size += size
	for c.size > c.max {
		last := c.order.Back()
		it := last.Value.(*cacheItem)
		c.order.Remove(last)
		delete(c.items, it.key)
		c.size -= it.size
	}
}

// dropFile drops each entry of the file name.
func (c *cache) dropFile(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for e := c.order.Front(); e != nil; {
		next := e.Next()
		if it := e.Value.(*cacheItem); it.key.name == name {
			c.order.Remove(e)
			delete(c.items, it.key)
			c.size -= it.size
		}
		e = next
	}
}

// bytes returns the bytes that the entries count for.
func (c *cache) bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.size
}
