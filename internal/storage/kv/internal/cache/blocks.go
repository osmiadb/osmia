package cache

import (
	"fmt"
	"sync"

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

// entry is a block or a key in the list of recent keys. A block that a
// Handle holds (refs > 0) is in no list, but keeps the queue it goes back to.
type entry struct {
	key    Key
	data   []byte
	charge int64
	// gen changes each time the slot is freed, so that a Handle of an old
	// entry does not match a new one.
	gen        uint32
	prev, next int32
	q          queue
	freq       uint8
	refs       int32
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
	done    chan struct{}
	waiters int32
	// The result, which the reader that reads sets before it closes done.
	data []byte
	err  error
	slot int32
	gen  uint32
}

// Cache holds blocks within a budget of bytes. It is safe for concurrent
// use.
type Cache struct {
	budget int64
	// smallTarget is the size of the first queue at which the cache drops
	// from it, and the largest charge of a block that the cache keeps.
	smallTarget int64

	mu      sync.Mutex
	slots   map[Key]int32
	entries []entry
	free    []int32
	small   list
	main    list
	ghost   list
	// bytes is the charge of all blocks; smallBytes of the blocks of the
	// first queue, and pinnedBytes of the blocks that Handles hold.
	bytes       int64
	smallBytes  int64
	pinnedBytes int64
	// blocks is the number of blocks.
	blocks int
	loads  map[Key]*load
	// hits counts the Gets that found the block, misses the Gets that read
	// it, and drops the blocks that the cache dropped.
	hits, misses, drops uint64

	// onDrop, when set, is called with the lock held for each block that
	// the cache drops. onWait, when set, is called when a reader starts to
	// wait for the read of another reader. Only tests set them.
	onDrop func(Key)
	onWait func(Key)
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

// Bytes returns the count of the bytes in the cache: the bytes of each block
// and BlockCharge for each block. It is never more than the budget.
func (c *Cache) Bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bytes
}

// Counts returns the number of the Gets that found their block in the
// cache, of the Gets that read it, and of the blocks that the cache
// dropped, since New.
func (c *Cache) Counts() (hits, misses, drops uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hits, c.misses, c.drops
}

// Handle holds a block that Get returned. The zero Handle holds no block.
type Handle struct {
	c    *Cache
	slot int32
	gen  uint32
	data []byte
}

// Bytes returns the bytes of the block. The caller must not change them, and
// must not use them after Release. Their capacity is their length, so an
// append of a reader writes into an array of its own.
func (h *Handle) Bytes() []byte { return h.data[:len(h.data):len(h.data)] }

// Release tells the cache that the reader no longer reads the block, and
// makes h the zero Handle. Release of the zero Handle does nothing.
func (h *Handle) Release() {
	c, slot, gen := h.c, h.slot, h.gen
	*h = Handle{}
	if c == nil || slot == noSlot {
		return
	}
	c.mu.Lock()
	e := &c.entries[slot]
	if e.gen != gen || e.refs <= 0 || e.q == inGhost {
		c.mu.Unlock()
		// Precondition: callers must not copy a Handle by value or release it twice.
		panic("cache: Release of a block that the Handle no longer holds")
	}
	e.refs--
	if e.refs == 0 {
		c.pinnedBytes -= e.charge
		c.pushHead(e.q, slot)
	}
	c.mu.Unlock()
}

// Get returns the block of key. On a miss, Get calls read in the goroutine
// of the caller, and keeps the bytes that read returns when they fit. The
// cache owns those bytes after read returns them: read must not keep them.
// When another reader reads the same key, Get waits for that read, and
// returns its bytes or its error. An error of read is not kept: the next Get
// of the key calls read again.
func (c *Cache) Get(key Key, read func() ([]byte, error)) (Handle, error) {
	c.mu.Lock()
	if s, ok := c.slots[key]; ok && c.entries[s].q != inGhost {
		c.hits++
		h := c.hit(s)
		c.mu.Unlock()
		return h, nil
	}
	c.misses++
	if l := c.loads[key]; l != nil {
		l.waiters++
		onWait := c.onWait
		c.mu.Unlock()
		if onWait != nil {
			onWait(key)
		}
		<-l.done
		if l.err != nil {
			return Handle{}, l.err
		}
		return Handle{c: c, slot: l.slot, gen: l.gen, data: l.data}, nil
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
		return Handle{}, err
	}
	l.data = data
	l.slot, l.gen = c.insert(key, data, 1+l.waiters)
	c.mu.Unlock()
	close(l.done)
	return Handle{c: c, slot: l.slot, gen: l.gen, data: data}, nil
}

// Peek returns the block of key without a change of the cache. On a hit, it
// returns a copy of the block. On a miss, it calls read in the goroutine of
// the caller, and returns the bytes that read returns. It keeps no block,
// drops no block, moves no block between the queues, waits for no read of
// another reader, and counts neither a hit nor a miss. The Handle holds no
// room in the cache.
func (c *Cache) Peek(key Key, read func() ([]byte, error)) (Handle, error) {
	c.mu.Lock()
	if s, ok := c.slots[key]; ok && c.entries[s].q != inGhost {
		data := append([]byte(nil), c.entries[s].data...)
		c.mu.Unlock()
		return Handle{slot: noSlot, data: data}, nil
	}
	c.mu.Unlock()
	data, err := read()
	if err != nil {
		return Handle{}, err
	}
	return Handle{slot: noSlot, data: data}, nil
}

// hit returns a Handle of the block in slot s.
func (c *Cache) hit(s int32) Handle {
	e := &c.entries[s]
	if e.refs == 0 {
		c.unlink(e.q, s)
		c.pinnedBytes += e.charge
	}
	e.refs++
	if e.freq < maxFreq {
		e.freq++
	}
	if e.q == inSmall {
		// The second use moves the block to the main queue.
		e.q = inMain
		c.smallBytes -= e.charge
	}
	return Handle{c: c, slot: s, gen: e.gen, data: e.data}
}

// insert keeps data as the block of key, which refs Handles hold, and
// returns its slot and generation. It returns noSlot when the block is not
// kept.
func (c *Cache) insert(key Key, data []byte, refs int32) (int32, uint32) {
	charge := int64(len(data)) + BlockCharge
	if charge > c.smallTarget || !c.makeRoom(charge) {
		return noSlot, 0
	}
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
	e := &c.entries[s]
	e.key, e.data, e.charge, e.q, e.freq, e.refs = key, data, charge, q, 0, refs
	if q == inSmall {
		c.smallBytes += charge
	}
	c.bytes += charge
	c.pinnedBytes += charge
	c.blocks++
	return s, e.gen
}

// makeRoom drops blocks until a block with the charge fits, and reports
// whether it fits. It drops nothing when the blocks that Handles hold leave
// too little room.
func (c *Cache) makeRoom(charge int64) bool {
	if c.budget-c.pinnedBytes < charge {
		return false
	}
	// The blocks that no Handle holds are in the two queues, and they free
	// enough room. Each round drops a block, or takes one round from a block
	// of the main queue, so the loop ends.
	for c.bytes+charge > c.budget {
		if c.small.n > 0 && (c.smallBytes >= c.smallTarget || c.main.n == 0) {
			s := c.small.tail
			c.unlink(inSmall, s)
			c.dropToGhost(s)
			continue
		}
		s := c.main.tail
		e := &c.entries[s]
		c.unlink(inMain, s)
		if e.freq > 0 {
			e.freq--
			c.pushHead(inMain, s)
			continue
		}
		c.dropBlock(e)
		delete(c.slots, e.key)
		c.release(s)
		c.trimGhost()
	}
	return true
}

// dropToGhost drops the block in slot s, which left the first queue, and
// keeps its key in the list of recent keys.
func (c *Cache) dropToGhost(s int32) {
	e := &c.entries[s]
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
	e.data, e.charge, e.freq = nil, 0, 0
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
	c.entries = append(c.entries, entry{})
	return int32(len(c.entries) - 1)
}

// release frees the slot s, which is in no list and in no map.
func (c *Cache) release(s int32) {
	e := &c.entries[s]
	*e = entry{gen: e.gen + 1}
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
	e := &c.entries[s]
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
	e := &c.entries[s]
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
