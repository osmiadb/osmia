// Package kvcache holds Cache, a deterministic LRU cache of keys and ranges
// of a KV state that changes by numbered entries, and Window, a range as a
// run of decisions changes it.
//
// # Items
//
// An item of a Cache is a point, the value of one key, or a window, the
// first keys of a range. A point of a key that does not exist holds no
// value, which is not an empty value: a key can exist with 0 bytes. A
// window that is not known holds no keys: it only says when the range last
// changed. Each item has the LSN of the state that it holds, and an ID:
// PointID of its key, WindowID of its range, or a caller-supplied ID for a
// loose range item stored via PutLooseID.
//
// # Freshness
//
// The cache keeps this invariant: for every item, no entry after its LSN
// changed its key or its range, except through a commit that updates the
// item. A point holds the value of its key as of its LSN, and a known window
// holds the first keys of its range, or all of them when it is complete.
// For a key or a range with no item, every state at the floor or after it
// holds the same value or keys. For a loose window, a range that no run
// replays, the same holds from the loose floor.
//
// Fresh tells whether a read of a key or a range from the state at an LSN
// holds what the current state holds: the read is at the floor or after it,
// and at the LSN of the item of the key or the range or after it. A read
// that is not fresh is read again from a later state.
//
// The invariant holds when the caller gives each entry to ApplyCommit, which
// drops each item in a range that the entry writes, drops each loose window
// that a key or a range of the entry falls in, holds the new value of each
// key that the entry writes, and replays each Window that records a change
// of a range, in this order. The Ranges of a Commit may leave out a key of
// its Points, and the Window of a change of a range records the change in
// each window that is not loose and covers it.
//
// # Memory
//
// The cache counts the bytes of each item: the size of the item, its ID,
// its keys and values, and the size of each entry of a window. Bytes is the
// sum over the items that it holds, and stays at maxBytes or below. A Put
// lets go of the least recently used items until the cache fits, and holds
// no item larger than maxBytes. Letting go of an item raises the floor to
// its LSN, so that the states from the floor still agree on what it held.
//
// A Cache that Share gave a pool of the budget of the node holds Bytes in
// its Account. While the pool is over its limit, a put lets go of the least
// recently used items over the part of the Cache in the pool too, but of no
// item whose LSN the State Machine has not applied. A floor above the last
// applied LSN would make each read of a key with no item wait for the sync
// of the entries before it.
//
// The cache uses no clock and no randomness, and walks its items in the
// order of its list or of their IDs, never in the order of a map. A Cache is
// not safe for use by several goroutines at once: its owner holds one lock
// across the read of an item and the decision that depends on it.
package kvcache

import (
	"bytes"
	"encoding/binary"
	"maps"
	"slices"
	"unsafe"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

var (
	sizeOfItem  = int64(uintptr(unsafe.Sizeof(*new(Item))))
	sizeOfEntry = int64(uintptr(unsafe.Sizeof(*new(commitrequest.KeyValue))))
)

// PointID returns the ID of the item of key.
func PointID(key []byte) string { return "p" + string(key) }

// WindowID returns the ID of the item of the range span.
func WindowID(span keyspace.Span) string {
	return "w" + string(binary.AppendUvarint(nil, uint64(len(span.Start)))) + string(span.Start) + string(span.End)
}

// Item is a point or a window that a Cache holds.
type Item struct {
	id string
	// key is the key of a point, and the start of the range of a window.
	// end is the end of the range of a window.
	key, end []byte
	window   bool
	value    opt.Val[[]byte]
	known    bool
	entries  []commitrequest.KeyValue
	complete bool
	lsn      logentry.LSN
	size     int64
	loose    bool
	prev     *Item
	next     *Item
}

// Value returns the value of the key of a point, which holds no value when
// the key does not exist.
func (it *Item) Value() opt.Val[[]byte] { return it.value }

// Entries returns the first keys of the range of a known window, in the
// order of the keys. The caller does not change them.
func (it *Item) Entries() []commitrequest.KeyValue { return it.entries }

// Complete reports whether a known window holds every key of its range.
func (it *Item) Complete() bool { return it.complete }

// LSN returns the LSN of the state that it holds.
func (it *Item) LSN() logentry.LSN { return it.lsn }

// Holds reports whether it holds the value of its key, or at least n keys of
// its range.
func (it *Item) Holds(n int) bool {
	return !it.window || (it.known && (it.complete || len(it.entries) >= n))
}

func (it *Item) sizeOf() int64 {
	value, _ := it.value.Get()
	n := sizeOfItem + int64(len(it.id)+len(it.key)+len(it.end)+len(value))
	for _, e := range it.entries {
		n += sizeOfEntry + int64(len(e.Key)+len(e.Value))
	}
	return n
}

// Cache is a deterministic LRU cache of points and windows, bounded at
// maxBytes.
type Cache struct {
	items      map[string]*Item
	head       *Item // most recently used
	tail       *Item // least recently used
	bytes      int64
	maxBytes   int64
	floor      logentry.LSN
	looseFloor logentry.LSN
	// loose holds the loose windows: the ranges that no run replays, which
	// ApplyCommit drops when an entry writes into them.
	loose map[string]*Item
	// shared is the pool of the budget of the node that holds the bytes of
	// the cache, when Share gave one.
	shared opt.Val[sharedPool]
}

// sharedPool is a pool of the budget of the node, the Account in it that
// holds the bytes of a Cache, and what reports whether the State Machine
// applied the entry at an LSN.
type sharedPool struct {
	pool    *memlimit.Class
	mem     *memlimit.Account
	applied func(logentry.LSN) bool
}

// New returns an empty Cache whose floor is floor, bounded at maxBytes.
func New(floor logentry.LSN, maxBytes int64) *Cache {
	return &Cache{items: map[string]*Item{}, maxBytes: maxBytes, floor: floor, looseFloor: floor, loose: map[string]*Item{}}
}

// Share makes the Account mem hold the bytes of c in the pool of the budget
// of the node, from now on, and makes each put let go of the least recently
// used items while the pool is over its limit, down to the part of c in the
// pool, to the item that it puts, or to an item whose LSN applied does not
// report as applied. applied must not be nil when pool is not nil.
func (c *Cache) Share(pool *memlimit.Class, mem *memlimit.Account, applied func(logentry.LSN) bool) {
	if pool != nil && applied == nil {
		panic("kvcache: applied must not be nil when pool is not nil")
	}
	c.shared = opt.Some(sharedPool{pool: pool, mem: mem, applied: applied})
	mem.Set(c.bytes)
}

// account adds delta to the bytes of the items that c holds, and to its
// Account in the pool of the node when it has one.
func (c *Cache) account(delta int64) {
	c.bytes += delta
	if s, ok := c.shared.Get(); ok {
		s.mem.Set(c.bytes)
	}
}

// yields reports whether c lets go of its least recently used item for the
// pool of the node that holds its bytes, when it has one.
func (c *Cache) yields() bool {
	s, ok := c.shared.Get()
	return ok && s.pool.OverPart(c.bytes) && s.applied(c.tail.lsn)
}

// Bytes returns the bytes of the items that c holds.
func (c *Cache) Bytes() int64 { return c.bytes }

// Get returns the item with the ID id, or nil. It does not change the order
// of use.
func (c *Cache) Get(id string) *Item { return c.items[id] }

// Touch makes it, which c holds, the most recently used item.
func (c *Cache) Touch(it *Item) {
	c.unlink(it)
	c.pushFront(it)
}

// Floor returns the LSN from which every state holds the same value or keys
// for a key or a range with no item: the floor, or for a loose window the
// later of the floor and the loose floor.
func (c *Cache) Floor(loose bool) logentry.LSN {
	if loose {
		return max(c.floor, c.looseFloor)
	}
	return c.floor
}

// Fresh reports whether a read of the key or the range with the ID id from
// the state at the LSN at holds what the current state holds. loose is true
// for a loose window.
func (c *Cache) Fresh(id string, at logentry.LSN, loose bool) bool {
	it := c.items[id]
	return at >= c.Floor(loose) && (it == nil || it.lsn <= at)
}

// PutPoint holds value as the value of key in the state at lsn. An empty
// value is a value: the key exists.
func (c *Cache) PutPoint(key, value []byte, lsn logentry.LSN) {
	c.putValue(key, opt.Some(value), lsn)
}

// PutAbsent holds that key does not exist in the state at lsn.
func (c *Cache) PutAbsent(key []byte, lsn logentry.LSN) {
	c.putValue(key, opt.None[[]byte](), lsn)
}

// putValue holds value as the value of key in the state at lsn: PutPoint
// with a value, and PutAbsent with none.
func (c *Cache) putValue(key []byte, value opt.Val[[]byte], lsn logentry.LSN) {
	c.put(&Item{id: PointID(key), key: key, value: value, lsn: lsn})
}

// PutWindow holds entries as the first keys of the range span in the state at
// lsn, and complete says that they are all its keys. loose is true for a
// range that no run replays.
func (c *Cache) PutWindow(span keyspace.Span, entries []commitrequest.KeyValue, complete bool, lsn logentry.LSN, loose bool) {
	c.put(&Item{id: WindowID(span), key: span.Start, end: span.End, window: true, known: true, entries: entries, complete: complete, lsn: lsn, loose: loose})
}

// PutLooseID holds entries as the keys of a loose range item over span in the
// state at lsn under the caller-supplied id. id must be disjoint from PointID,
// WindowID, and IDs used for other projections of span. ApplyCommit drops the
// item only when an entry writes a key or range overlapping span, and never
// touches it on unrelated writes or Window replay.
func (c *Cache) PutLooseID(id string, span keyspace.Span, entries []commitrequest.KeyValue, complete bool, lsn logentry.LSN) {
	c.put(&Item{id: id, key: span.Start, end: span.End, window: true, known: true, entries: entries, complete: complete, lsn: lsn, loose: true})
}

func (c *Cache) pushFront(it *Item) {
	it.prev, it.next = nil, c.head
	if c.head != nil {
		c.head.prev = it
	} else {
		c.tail = it
	}
	c.head = it
}

func (c *Cache) unlink(it *Item) {
	if it.prev != nil {
		it.prev.next = it.next
	} else {
		c.head = it.next
	}
	if it.next != nil {
		it.next.prev = it.prev
	} else {
		c.tail = it.prev
	}
	it.prev, it.next = nil, nil
}

// drop removes it, and raises the floor to its LSN: the states from there
// hold what it held.
func (c *Cache) drop(it *Item) {
	c.unlink(it)
	delete(c.items, it.id)
	delete(c.loose, it.id)
	c.account(-it.size)
	c.floor = max(c.floor, it.lsn)
}

// put holds it in place of the item with its ID, and lets go of the least
// recently used items over the budget. An item larger than the budget is not
// held.
func (c *Cache) put(it *Item) {
	if old, ok := c.items[it.id]; ok {
		c.unlink(old)
		delete(c.items, old.id)
		delete(c.loose, old.id)
		c.account(-old.size)
	}
	it.size = it.sizeOf()
	if it.size > c.maxBytes {
		c.floor = max(c.floor, it.lsn)
		return
	}
	c.items[it.id] = it
	if it.loose {
		c.loose[it.id] = it
	}
	c.pushFront(it)
	c.account(it.size)
	for c.bytes > c.maxBytes || (c.tail != it && c.yields()) {
		c.drop(c.tail)
	}
}

// Commit is what an entry changes in the state of the keys and the ranges of
// a Cache.
type Commit struct {
	// LSN is the LSN of the entry.
	LSN logentry.LSN
	// Ranges are the ranges that the entry writes. They may leave out a key
	// of Points.
	Ranges []commitrequest.Range
	// Points are the keys that the entry writes, each with its value after
	// the entry, in the order in which the entry writes them.
	Points []Point
	// Windows record the changes of the entry to the ranges that the runs
	// replay.
	Windows []*Window
}

// Point is a key that an entry writes, and its value after the entry, which
// holds no value when the entry deletes the key.
type Point struct {
	Key   []byte
	Value opt.Val[[]byte]
}

// ApplyCommit records the entry e in c, as the package documentation says:
// it drops each item in a range that e writes, drops each loose window that
// a key or a range of e falls in, holds the value of each key of e, and
// replays each Window of e. It appends to neither e.Ranges nor e.Points, so
// their spare capacity stays as the caller left it.
func (c *Cache) ApplyCommit(e Commit) {
	c.invalidate(e.LSN, e.Ranges)
	written := make([]string, 0, len(e.Points))
	for _, p := range e.Points {
		written = append(written, string(p.Key))
	}
	slices.Sort(written)
	c.dropLoose(e.LSN, slices.Compact(written), e.Ranges)
	for _, p := range e.Points {
		c.putValue(p.Key, p.Value, e.LSN)
	}
	for _, w := range e.Windows {
		c.replay(w, e.LSN)
	}
}

// invalidate drops each item whose key or range one of ranges holds, and
// raises the floor to lsn, the LSN of the entry that writes ranges. It does
// nothing when ranges is empty.
func (c *Cache) invalidate(lsn logentry.LSN, ranges []commitrequest.Range) {
	if len(ranges) == 0 {
		return
	}
	for cur := c.head; cur != nil; {
		next := cur.next
		for _, rg := range ranges {
			lower, upper := cur.key, cur.end
			if !cur.window {
				upper = append(bytes.Clone(cur.key), 0)
			}
			if bytes.Compare(lower, rg.Upper) < 0 && bytes.Compare(rg.Lower, upper) < 0 {
				c.drop(cur)
				break
			}
		}
		cur = next
	}
	c.floor = max(c.floor, lsn)
}

// dropLoose drops each loose window that a key of written, which is in
// increasing order, or a range of ranges falls in, and raises the loose
// floor to lsn, the LSN of the entry that writes them. It does nothing when
// the entry writes nothing.
func (c *Cache) dropLoose(lsn logentry.LSN, written []string, ranges []commitrequest.Range) {
	if len(written) == 0 && len(ranges) == 0 {
		return
	}
	c.looseFloor = max(c.looseFloor, lsn)
	if len(c.loose) == 0 {
		return
	}
	for _, id := range slices.Sorted(maps.Keys(c.loose)) {
		it := c.loose[id]
		i, _ := slices.BinarySearch(written, string(it.key))
		hit := i < len(written) && written[i] < string(it.end)
		for _, rg := range ranges {
			hit = hit || (bytes.Compare(it.key, rg.Upper) < 0 && bytes.Compare(rg.Lower, it.end) < 0)
		}
		if hit {
			c.drop(it)
			c.floor = max(c.floor, lsn)
		}
	}
}

// replay applies the changes of w to its range at lsn, the LSN of the entry
// that writes them: to the keys of its window when c knows them, and to the
// LSN of its last change otherwise. It does nothing when w did not change.
func (c *Cache) replay(w *Window, lsn logentry.LSN) {
	if len(w.log) == 0 {
		return
	}
	it, ok := c.items[w.id]
	if !ok || !it.known {
		c.put(&Item{id: w.id, key: w.span.Start, end: w.span.End, window: true, lsn: lsn})
		return
	}
	entries, complete := slices.Clone(it.entries), it.complete
	for _, op := range w.log {
		switch {
		case op.truncate:
			entries, complete = entries[:0], true
		case op.del:
			if i, found := slices.BinarySearchFunc(entries, op.key, compareEntry); found {
				entries = slices.Delete(entries, i, i+1)
			}
		default:
			i, found := slices.BinarySearchFunc(entries, op.key, compareEntry)
			switch {
			case found:
				entries[i].Value = op.value
			case complete || i < len(entries):
				// A key after the last key of a window that is not complete
				// can have keys of the state before it, so the window does
				// not take it.
				entries = slices.Insert(entries, i, commitrequest.KeyValue{Key: op.key, Value: op.value})
			}
		}
	}
	c.put(&Item{id: w.id, key: w.span.Start, end: w.span.End, window: true, known: true, entries: entries, complete: complete, lsn: lsn})
}

func compareEntry(e commitrequest.KeyValue, key []byte) int { return bytes.Compare(e.Key, key) }
