package cache

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// Key names a block: the store that holds the file, the file that holds the
// block, the offset of the block in the file, and the kind of the block, which
// the caller chooses. The Store separates blocks of files with identical names
// across stores. The read function of a caller can check the bytes as a block
// of the kind, so that a hit needs no check. The bytes at one offset that are
// read as two kinds are two blocks, so a hit never returns bytes that were
// checked as another kind.
type Key struct {
	Offset int64
	Store  uint32
	File   base.FileName
	Kind   uint8
}

// BlockCharge is the fixed charge of each block in the count of the bytes
// of a Cache, on top of the bytes of the block. It covers the bookkeeping of
// the block, and of one key in the list of recent keys.
const BlockCharge = 128

// maxFreq is the most rounds that a block of the main queue gets.
const maxFreq = 3

// queue says where an entry is.
type queue uint8

const (
	// inSmall is a block of the first queue.
	inSmall queue = iota + 1
	// inMain is a block of the main queue.
	inMain
	// inGhost is a key in the list of recent keys, with no block.
	inGhost
)

// noSlot is the slot of no entry.
const noSlot int32 = -1

// entry is a block or a key in the list of recent keys. Entries are stored
// by pointer so freq is never copied when the entries slice grows.
type entry struct {
	key        Key
	data       []byte
	charge     int64
	prev, next int32
	q          queue
	// freq counts hits recorded under RLock, capped at maxFreq.
	freq atomic.Uint32
}

// recordHit raises e.freq up to maxFreq. When e.freq is already maxFreq it
// only loads, avoiding shared writes on hot blocks.
func (e *entry) recordHit() {
	for {
		cur := e.freq.Load()
		if cur >= maxFreq {
			return
		}
		if e.freq.CompareAndSwap(cur, cur+1) {
			return
		}
	}
}

// list is a list of entries by slot, from the newest (head) to the oldest
// (tail).
type list struct {
	head, tail int32
	n          int
}

// load is a read of a block that runs. Readers that miss the same Key wait
// for done.
type load struct {
	done chan struct{}
	// The result, which the reader that reads sets before it closes done.
	data []byte
	err  error
}

// Cache holds immutable blocks within a budget of bytes. It is safe for
// concurrent use. Hits on Get and Peek take only a shared read lock and do not
// allocate.
type Cache struct {
	budget int64
	// smallTarget is the size of the first queue at which the cache drops
	// from it, and the largest charge of a block that the cache keeps.
	smallTarget int64

	// mu guards slots, entries, free, the three lists, bytes, smallBytes,
	// blocks, loads, misses, drops, and acct (Account.mu is a leaf lock).
	// Get and Peek hits hold RLock and update only atomic fields (hits and
	// entry.freq).
	mu      sync.RWMutex
	acct    *memlimit.Account
	slots   map[Key]int32
	entries []*entry
	free    []int32
	small   list
	main    list
	ghost   list
	// bytes is the charge of all blocks; smallBytes of the blocks of the
	// first queue.
	bytes      int64
	smallBytes int64
	// blocks is the number of blocks.
	blocks int
	loads  map[Key]*load
	// hits counts the Gets that found the block (updated under RLock via
	// atomic add), misses the Gets that read it, and drops the blocks that
	// the cache dropped.
	hits          atomic.Uint64
	misses, drops uint64

	// onDrop, when set, is called with the write lock held for each block
	// that the cache drops. onWait, when set, is called when a reader starts
	// to wait for the read of another reader. onMiss, when set, is called with
	// no lock held after Get found no block under the read lock, and before it
	// takes the write lock. Only tests set them.
	onDrop func(Key)
	onWait func(Key)
	onMiss func(Key)
}

// New returns an empty Cache with the budget in bytes. A budget of 0 keeps
// no block. New takes no memory for the budget.
func New(budget int64) *Cache {
	budget = max(budget, 0)
	return &Cache{
		budget:      budget,
		smallTarget: budget / 10,
		slots:       map[Key]int32{},
		loads:       map[Key]*load{},
		small:       list{head: noSlot, tail: noSlot},
		main:        list{head: noSlot, tail: noSlot},
		ghost:       list{head: noSlot, tail: noSlot},
	}
}

// NewPooled returns an empty Cache with the budget in bytes that reports its
// live block bytes to the BlockCache account of mem.
func NewPooled(budget int64, mem *memlimit.Budget) *Cache {
	c := New(budget)
	c.acct = mem.Account(memlimit.BlockCache)
	return c
}

// Close releases the memory account of c. Calling Close on a nil Cache or more
// than once is a no-op.
func (c *Cache) Close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.acct.Close()
	c.mu.Unlock()
}

// Bytes returns the count of the bytes in the cache: the bytes of each block
// and BlockCharge for each block. It is never more than the budget.
func (c *Cache) Bytes() int64 {
	c.mu.RLock()
	b := c.bytes
	c.mu.RUnlock()
	return b
}

// Counts returns the number of the Gets that found their block in the
// cache, of the Gets that read it, and of the blocks that the cache
// dropped, since New.
func (c *Cache) Counts() (hits, misses, drops uint64) {
	c.mu.Lock()
	hits, misses, drops = c.hits.Load(), c.misses, c.drops
	c.mu.Unlock()
	return hits, misses, drops
}

// Get returns the immutable bytes of the block of key. The caller must not
// change them. Their capacity equals their length, so an append writes into
// an array of its own. Eviction may remove the block from the cache while a
// caller still holds the returned slice; the slice stays valid until the
// caller drops it, and its memory is no longer counted in Bytes.
//
// On a miss, Get calls read in the goroutine of the caller, and keeps the
// bytes that read returns when they fit. The cache owns those bytes after
// read returns them: read must not keep them. When another reader reads the
// same key, Get waits for that read, and returns its bytes or its error. An
// error of read is not kept: the next Get of the key calls read again.
func (c *Cache) Get(key Key, read func() ([]byte, error)) ([]byte, error) {
	c.mu.RLock()
	if s, ok := c.slots[key]; ok {
		if e := c.entries[s]; e.q != inGhost {
			e.recordHit()
			c.hits.Add(1)
			data := e.data
			c.mu.RUnlock()
			return data, nil
		}
	}
	c.mu.RUnlock()
	if c.onMiss != nil {
		c.onMiss(key)
	}

	c.mu.Lock()
	if s, ok := c.slots[key]; ok {
		if e := c.entries[s]; e.q != inGhost {
			e.recordHit()
			c.hits.Add(1)
			data := e.data
			c.mu.Unlock()
			return data, nil
		}
	}
	c.misses++
	if l := c.loads[key]; l != nil {
		onWait := c.onWait
		c.mu.Unlock()
		if onWait != nil {
			onWait(key)
		}
		<-l.done
		if l.err != nil {
			return nil, l.err
		}
		return l.data, nil
	}
	l := &load{done: make(chan struct{})}
	c.loads[key] = l
	c.mu.Unlock()

	returned := false
	defer func() {
		if returned {
			return
		}
		// read panicked. The readers that wait get an error, and the panic
		// goes on in this goroutine.
		c.mu.Lock()
		delete(c.loads, key)
		l.err = fmt.Errorf("cache: the read of the block at the offset %d of the file %s panicked", key.Offset, key.File)
		c.mu.Unlock()
		close(l.done)
	}()
	data, err := read()
	returned = true

	c.mu.Lock()
	delete(c.loads, key)
	if err != nil {
		l.err = err
		c.mu.Unlock()
		close(l.done)
		return nil, err
	}
	data = data[:len(data):len(data)]
	l.data = data
	c.insert(key, data)
	c.mu.Unlock()
	close(l.done)
	return data, nil
}

// Peek returns the immutable bytes of the block of key without a change of
// the cache. The caller must not change them. Their capacity equals their
// length, so an append writes into an array of its own. On a hit, Peek
// returns the cached slice without copying it. On a miss, it calls read in
// the goroutine of the caller, and returns the bytes that read returns. It
// keeps no block, drops no block, moves no block between the queues, waits
// for no read of another reader, and counts neither a hit nor a miss.
func (c *Cache) Peek(key Key, read func() ([]byte, error)) ([]byte, error) {
	c.mu.RLock()
	if s, ok := c.slots[key]; ok {
		if e := c.entries[s]; e.q != inGhost {
			data := e.data
			c.mu.RUnlock()
			return data, nil
		}
	}
	c.mu.RUnlock()
	data, err := read()
	if err != nil {
		return nil, err
	}
	return data[:len(data):len(data)], nil
}

// insert keeps data (already clamped so cap equals len) as the block of key.
// A block whose charge exceeds smallTarget is not kept.
func (c *Cache) insert(key Key, data []byte) {
	charge := int64(len(data)) + BlockCharge
	if charge > c.smallTarget {
		return
	}
	c.makeRoom(charge)
	s, ok := c.slots[key]
	q := inSmall
	if ok {
		// The key is in the list of recent keys: the block enters the main
		// queue.
		c.unlink(inGhost, s)
		q = inMain
	} else {
		s = c.alloc()
		c.slots[key] = s
	}
	e := c.entries[s]
	e.key, e.data, e.charge, e.q = key, data, charge, q
	e.freq.Store(0)
	c.pushHead(q, s)
	if q == inSmall {
		c.smallBytes += charge
	}
	c.bytes += charge
	c.blocks++
	c.acct.Add(charge)
}

// makeRoom drops blocks (or promotes hit blocks from the first queue to the
// main queue) until a block with the charge fits. Because charge <=
// smallTarget <= budget and every cached block lives in small or main, each
// round strictly decreases (blocks, small.n, sum of freq) and the loop ends.
func (c *Cache) makeRoom(charge int64) {
	for c.bytes+charge > c.budget {
		if c.small.n > 0 && (c.smallBytes >= c.smallTarget || c.main.n == 0) {
			s := c.small.tail
			e := c.entries[s]
			c.unlink(inSmall, s)
			if f := e.freq.Load(); f > 0 {
				// A block hit while in the first queue moves to the main queue.
				c.smallBytes -= e.charge
				e.freq.Store(f - 1)
				e.q = inMain
				c.pushHead(inMain, s)
				continue
			}
			c.dropToGhost(s)
			continue
		}
		s := c.main.tail
		e := c.entries[s]
		c.unlink(inMain, s)
		if f := e.freq.Load(); f > 0 {
			e.freq.Store(f - 1)
			c.pushHead(inMain, s)
			continue
		}
		c.dropBlock(e)
		delete(c.slots, e.key)
		c.release(s)
		c.trimGhost()
	}
}

// dropToGhost drops the block in slot s, which left the first queue, and
// keeps its key in the list of recent keys.
func (c *Cache) dropToGhost(s int32) {
	e := c.entries[s]
	c.smallBytes -= e.charge
	c.dropBlock(e)
	e.q = inGhost
	c.pushHead(inGhost, s)
	c.trimGhost()
}

// dropBlock drops the bytes of the block of e, which is in no list.
func (c *Cache) dropBlock(e *entry) {
	c.bytes -= e.charge
	c.blocks--
	c.drops++
	c.acct.Add(-e.charge)
	e.data, e.charge = nil, 0
	e.freq.Store(0)
	if c.onDrop != nil {
		c.onDrop(e.key)
	}
}

// trimGhost drops the oldest keys of the list of recent keys while it holds
// more keys than the cache holds blocks.
func (c *Cache) trimGhost() {
	for c.ghost.n > c.blocks {
		s := c.ghost.tail
		c.unlink(inGhost, s)
		delete(c.slots, c.entries[s].key)
		c.release(s)
	}
}

// alloc returns a free slot.
func (c *Cache) alloc() int32 {
	if n := len(c.free); n > 0 {
		s := c.free[n-1]
		c.free = c.free[:n-1]
		return s
	}
	c.entries = append(c.entries, &entry{prev: noSlot, next: noSlot})
	return int32(len(c.entries) - 1)
}

// release frees the slot s, which is in no list and in no map.
func (c *Cache) release(s int32) {
	e := c.entries[s]
	e.key = Key{}
	e.data = nil
	e.charge = 0
	e.prev, e.next = noSlot, noSlot
	e.q = 0
	e.freq.Store(0)
	c.free = append(c.free, s)
}

func (c *Cache) listOf(q queue) *list {
	switch q {
	case inSmall:
		return &c.small
	case inMain:
		return &c.main
	case inGhost:
		return &c.ghost
	}
	// Invariant: queue is always one of inSmall, inMain, or inGhost.
	panic(fmt.Sprintf("cache: no list of the queue %d", q))
}

// pushHead puts the entry in slot s at the head of the list of q.
func (c *Cache) pushHead(q queue, s int32) {
	l := c.listOf(q)
	e := c.entries[s]
	e.prev, e.next = noSlot, l.head
	if l.head != noSlot {
		c.entries[l.head].prev = s
	} else {
		l.tail = s
	}
	l.head = s
	l.n++
}

// unlink takes the entry in slot s out of the list of q.
func (c *Cache) unlink(q queue, s int32) {
	l := c.listOf(q)
	e := c.entries[s]
	if e.prev != noSlot {
		c.entries[e.prev].next = e.next
	} else {
		l.head = e.next
	}
	if e.next != noSlot {
		c.entries[e.next].prev = e.prev
	} else {
		l.tail = e.prev
	}
	e.prev, e.next = noSlot, noSlot
	l.n--
}
