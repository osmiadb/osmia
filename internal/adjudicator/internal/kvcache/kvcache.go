// Package kvcache holds Cache, a deterministic LRU cache of keys and ranges
// of a KV state that changes by numbered entries, and Window, a range as a
// run of decisions changes it.
//
// # Items
//
// An item of a Cache is a point, the value of one key (nil for a key that
// does not exist), or a window, the first keys of a range. A window that is
// not known holds no keys: it only says when the range last changed. Each
// item has the LSN of the state that it holds, and an ID: PointID of its key,
// or WindowID of its range.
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
// The invariant holds when the caller commits each entry in this order:
// Invalidate with the ranges that the entry writes, DropLoose with the keys
// and the ranges that it writes, PutPoint with the new value of each key
// that it writes, and Replay with each Window that records its changes of a
// range. Invalidate may leave out a key that the entry writes when PutPoint
// gives its new value, and the Replay of a Window records its change in each
// window that is not loose and covers it.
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
// The cache uses no clock and no randomness, and walks its items in the
// order of its list or of their IDs, never in the order of a map. A Cache is
// not safe for use by several goroutines at once: its owner holds one lock
// across the read of an item and the decision that depends on it.
package kvcache

import (
	"bytes"
	"encoding/binary"
	"maps"
	"reflect"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

var (
	sizeOfItem  = int64(reflect.TypeFor[Item]().Size())
	sizeOfEntry = int64(reflect.TypeFor[commitrequest.KeyValue]().Size())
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
	value    []byte
	known    bool
	entries  []commitrequest.KeyValue
	complete bool
	lsn      logentry.LSN
	size     int64
	loose    bool
	prev     *Item
	next     *Item
}

// Value returns the value of the key of a point, or nil when the key does
// not exist.
func (it *Item) Value() []byte { return it.value }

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
	n := sizeOfItem + int64(len(it.id)+len(it.key)+len(it.end)+len(it.value))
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
	// DropLoose drops when an entry writes into them.
	loose map[string]*Item
	// mem holds bytes in a pool of the budget of the node, and a put lets
	// go of items while the pool is over its limit too, or is nil.
	mem  *memlimit.Account
	pool *memlimit.Class
}

// New returns an empty Cache whose floor is floor, bounded at maxBytes.
func New(floor logentry.LSN, maxBytes int64) *Cache {
	return &Cache{items: map[string]*Item{}, maxBytes: maxBytes, floor: floor, looseFloor: floor, loose: map[string]*Item{}}
}

// Share makes the Account mem hold the bytes of c in the pool of the budget
// of the node, from now on, and makes each put let go of the least recently
// used items while the pool is over its limit, down to the item that it
// puts.
func (c *Cache) Share(pool *memlimit.Class, mem *memlimit.Account) {
	c.pool, c.mem = pool, mem
	mem.Set(c.bytes)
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

// PutPoint holds value, or nil for a key that does not exist, as the value of
// key in the state at lsn.
func (c *Cache) PutPoint(key, value []byte, lsn logentry.LSN) {
	c.put(&Item{id: PointID(key), key: key, value: value, lsn: lsn})
}

// PutWindow holds entries as the first keys of the range span in the state at
// lsn, and complete says that they are all its keys. loose is true for a
// range that no run replays.
func (c *Cache) PutWindow(span keyspace.Span, entries []commitrequest.KeyValue, complete bool, lsn logentry.LSN, loose bool) {
	c.put(&Item{id: WindowID(span), key: span.Start, end: span.End, window: true, known: true, entries: entries, complete: complete, lsn: lsn, loose: loose})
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
	c.bytes -= it.size
	c.mem.Set(c.bytes)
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
		c.bytes -= old.size
		c.mem.Set(c.bytes)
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
	c.bytes += it.size
	c.mem.Set(c.bytes)
	for c.bytes > c.maxBytes || (c.tail != it && c.pool.Over()) {
		c.drop(c.tail)
	}
}

// Invalidate drops each item whose key or range one of ranges holds, and
// raises the floor to lsn, the LSN of the entry that writes ranges. It does
// nothing when ranges is empty.
func (c *Cache) Invalidate(lsn logentry.LSN, ranges []commitrequest.Range) {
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

// DropLoose drops each loose window that a key of written, which is in
// increasing order, or a range of ranges falls in, and raises the loose
// floor to lsn, the LSN of the entry that writes them. It does nothing when
// the entry writes nothing.
func (c *Cache) DropLoose(lsn logentry.LSN, written []string, ranges []commitrequest.Range) {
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

// Replay applies the changes of w to its range at lsn, the LSN of the entry
// that writes them: to the keys of its window when c knows them, and to the
// LSN of its last change otherwise. It does nothing when w did not change.
func (c *Cache) Replay(w *Window, lsn logentry.LSN) {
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
