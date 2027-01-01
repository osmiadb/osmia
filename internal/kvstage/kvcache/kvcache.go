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
// PointID of its key, or WindowID of its range.
//
// # Freshness
//
// The cache keeps this invariant: for every item, no entry after its LSN
// changed its key or its range, except through a commit that updates the
// item. A point holds the value of its key as of its LSN, and a known window
// holds the first keys of its range, or all of them when it is complete.
// For a key or a strict window with no item, every state at the strict floor
// or after it holds the same value or keys. For strict windows, the cache also
// keeps a bounded windowLog of coalesced per-window commit ops (at most one
// entry per touched window per commit) so PutWindowAt can replay post-snapshot
// commits onto a freshly scanned window when at >= max(floor, windowFloor).
// For a loose window, a range that no run replays, the cache keeps a bounded
// log of recent point writes. The loose floor covers only writes that left
// that log (because a log limit was exceeded, or space or pool pressure
// dropped an entry). Range writes raise the strict floor instead. LooseFloor
// starts from the later of the strict floor and the loose floor. For a loose
// window over a span with no item, every state at LooseFloor(span) or after
// it holds the same keys.
//
// Fresh tells whether a read of a key or a strict window from the state at an
// LSN holds what the current state holds: the read is at the strict floor or
// after it, and at the LSN of the item of the key or the window or after it.
// FreshLoose tells the same for a loose window over a span: the read is at
// or after both the strict floor and the loose floor, at or after the LSN of
// the item of the window, and no entry in the recent write log newer than the
// read writes a key in the span. A read that is not fresh is read again from
// a later state.
//
// The invariant holds when the caller gives each entry to ApplyCommit, which
// drops each item in a range that the entry writes (raising the strict floor),
// records the sorted unique point keys of the entry in the recent write log
// when its LSN is after the strict floor, drops each loose window that a point
// key of the entry falls in (without raising the strict floor), holds the new
// value of each key that the entry writes, and replays each Window that
// records a change of a range, in this order. The Ranges of a Commit may
// leave out a key of its Points, and the Window of a change of a range
// records the change in each window that is not loose and covers it. Because
// dropping a loose item does not raise the strict floor, every entry that
// writes a span that any caller reads strictly must record that change in a
// Window or in Commit.Ranges.
//
// # Memory
//
// The cache counts the bytes of each item (the size of the item, its ID, its
// keys and values, and the size of each entry of a window), of each entry in
// the recent write log (the entry struct, one string header per unique key,
// and the key bytes), and of each entry in windowLog (the entry struct, window
// ID, minimum key, and optional firstPut key and value). Allocator rounding
// and the spare capacity of the outer log slices are not counted; their spare
// capacity stays bounded by their entry limits. Bytes is the sum of the item
// sizes, the recent write log sizes, and the windowLog sizes, and stays at
// maxBytes or below when an operation returns. The recent write log is bounded
// by entry count, key count, and maxBytes / 4. windowLog is bounded by
// defaultMaxWindowLogOps (4096 entries) and maxBytes / 4; an entry larger than
// maxBytes / 4 clears windowLog and raises windowFloor to that entry's LSN.
//
// A put lets go of the least recently used items (other than the item that it
// puts) while the cache is over maxBytes, then removes the oldest recent write
// log entries, and then removes the oldest windowLog entries only if it is
// still over maxBytes, so on a full cache each log can take up to
// maxBytes / 4 from items. A put holds no item larger than maxBytes; instead
// it raises the strict floor to the LSN of that item, which also removes
// recent write log and windowLog entries at or before that LSN. Letting go of
// an item raises the strict floor to its LSN, so that the states from the
// strict floor still agree on what it held.
//
// A Cache that Share gave a pool of the budget of the node holds Bytes in
// its Account. Inside an operation, bytes are published to the Account before
// the cache makes room. While the cache is over its part in an over-limit
// pool, a put trims only applied LSNs, in this order:
//
//  1. Remove the oldest recent write log entries while the recent write log is
//     over a quarter of the part of the cache, then remove the oldest
//     windowLog entries while windowLog is over a quarter of the part of the
//     cache.
//  2. Let go of the least recently used items (other than the item that it
//     puts) while the cache is over its part.
//  3. If the cache is still over its part, remove the remaining recent write
//     log entries, then the remaining windowLog entries.
//
// A floor above the last applied LSN would make each read of a key with no
// item wait for the sync of the entries before it.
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

const (
	defaultMaxRecent       = 1024
	defaultMaxRecentKeys   = 65536
	defaultMaxWindowLogOps = 4096
)

var (
	sizeOfItem      = int64(uintptr(unsafe.Sizeof(*new(Item))))
	sizeOfEntry     = int64(uintptr(unsafe.Sizeof(*new(commitrequest.KeyValue))))
	sizeOfRecentLog = int64(uintptr(unsafe.Sizeof(*new(recentWrite))))
	sizeOfWindowLog = int64(uintptr(unsafe.Sizeof(*new(windowLogEntry))))
	sizeOfStringHdr = int64(uintptr(unsafe.Sizeof("")))
)

// windowLogEntry records the coalesced change of one strict window in one
// committed entry at lsn.
type windowLogEntry struct {
	lsn       logentry.LSN
	id        string
	minKey    []byte
	firstPut  opt.Val[commitrequest.KeyValue]
	singlePut bool
	truncated bool
	size      int64
}

func windowLogEntrySize(e windowLogEntry) int64 {
	n := sizeOfWindowLog + int64(len(e.id)+len(e.minKey))
	if kv, ok := e.firstPut.Get(); ok {
		n += int64(len(kv.Key) + len(kv.Value))
	}
	return n
}

func coalesceWindowLog(id string, lsn logentry.LSN, ops []windowOp) windowLogEntry {
	for _, op := range ops {
		if op.truncate {
			entry := windowLogEntry{lsn: lsn, id: id, truncated: true}
			entry.size = windowLogEntrySize(entry)
			return entry
		}
	}
	var minOp windowOp
	for i, op := range ops {
		if i == 0 || bytes.Compare(op.key, minOp.key) <= 0 {
			minOp = op
		}
	}
	minKey := bytes.Clone(minOp.key)
	entry := windowLogEntry{
		lsn:       lsn,
		id:        id,
		minKey:    minKey,
		singlePut: len(ops) == 1 && !ops[0].del,
	}
	if !minOp.del {
		entry.firstPut = opt.Some(commitrequest.KeyValue{
			Key:   minKey,
			Value: bytes.Clone(minOp.value),
		})
	}
	entry.size = windowLogEntrySize(entry)
	return entry
}

// recentWrite records the sorted unique point keys written by one entry at
// lsn, together with its accounted byte size.
type recentWrite struct {
	lsn  logentry.LSN
	keys []string
	size int64
}

func recentWriteSize(keys []string) int64 {
	n := sizeOfRecentLog + int64(len(keys))*sizeOfStringHdr
	for _, k := range keys {
		n += int64(len(k))
	}
	return n
}

// hasKeyInRange reports whether the sorted slice keys contains a key in
// [start, end). It compares strings directly with string(b) in relational
// operators so Go keeps the comparison on the stack with zero allocations even
// when keys or bounds exceed 32 bytes.
func hasKeyInRange(keys []string, start, end []byte) bool {
	lo, hi := 0, len(keys)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if keys[mid] < string(start) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < len(keys) && keys[lo] < string(end)
}

func (r recentWrite) touches(span keyspace.Span) bool {
	return hasKeyInRange(r.keys, span.Start, span.End)
}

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
	// last is the highest LSN seen by ApplyCommit (or the initial floor).
	last logentry.LSN
	// windowFloor is the LSN through which trimmed windowLog entries may be
	// missing for PutWindowAt replay.
	windowFloor     logentry.LSN
	windowLog       []windowLogEntry
	windowLogBytes  int64
	maxWindowLogOps int
	// loose holds the loose windows: the ranges that no run replays, which
	// ApplyCommit drops when an entry writes into them.
	loose         map[string]*Item
	recent        []recentWrite
	recentKeys    int
	recentBytes   int64
	maxRecent     int
	maxRecentKeys int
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
	return &Cache{
		items:           map[string]*Item{},
		maxBytes:        maxBytes,
		floor:           floor,
		looseFloor:      floor,
		last:            floor,
		windowFloor:     floor,
		maxWindowLogOps: defaultMaxWindowLogOps,
		loose:           map[string]*Item{},
		maxRecent:       defaultMaxRecent,
		maxRecentKeys:   defaultMaxRecentKeys,
	}
}

func (c *Cache) maxRecentBytes() int64    { return c.maxBytes / 4 }
func (c *Cache) maxWindowLogBytes() int64 { return c.maxBytes / 4 }

// Share makes the Account mem hold the bytes of c in the pool of the budget
// of the node, from now on, and makes each put trim applied log entries and
// items while c is over its part in an over-limit pool, protecting the item
// that it puts.
func (c *Cache) Share(pool *memlimit.Class, mem *memlimit.Account, applied func(logentry.LSN) bool) {
	c.shared = opt.Some(sharedPool{pool: pool, mem: mem, applied: applied})
	mem.Set(c.bytes)
}

// account adds delta to the bytes of c (items, recent write log, and
// windowLog), and to its Account in the pool of the node when it has one.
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

// Bytes returns the bytes of the items, recent write log, and windowLog that c
// holds.
func (c *Cache) Bytes() int64 { return c.bytes }

// Get returns the item with the ID id, or nil. It does not change the order
// of use.
func (c *Cache) Get(id string) *Item { return c.items[id] }

// Touch makes it, which c holds, the most recently used item.
func (c *Cache) Touch(it *Item) {
	c.unlink(it)
	c.pushFront(it)
}

// Floor returns the strict floor: the LSN from which every state holds the
// same value or keys for a key or a strict window with no item.
func (c *Cache) Floor() logentry.LSN { return c.floor }

// Fresh reports whether a read of the key or the strict window with the ID id
// from the state at the LSN at holds what the current state holds.
func (c *Cache) Fresh(id string, at logentry.LSN) bool {
	it := c.items[id]
	return at >= c.floor && (it == nil || it.lsn <= at)
}

// LooseFloor returns the LSN from which every state holds the same keys for a
// loose window over span with no item. It starts from the later of the strict
// floor and the loose floor, then scans the recent write log backward and
// returns the LSN of the first newer entry that writes a key in span.
func (c *Cache) LooseFloor(span keyspace.Span) logentry.LSN {
	floor := max(c.floor, c.looseFloor)
	for i := len(c.recent) - 1; i >= 0; i-- {
		r := c.recent[i]
		if r.lsn <= floor {
			break
		}
		if r.touches(span) {
			return r.lsn
		}
	}
	return floor
}

// FreshLoose reports whether a read of the loose window with the ID id over
// span from the state at the LSN at holds what the current state holds.
func (c *Cache) FreshLoose(id string, span keyspace.Span, at logentry.LSN) bool {
	if at < max(c.floor, c.looseFloor) {
		return false
	}
	if it := c.items[id]; it != nil && it.lsn > at {
		return false
	}
	for i := len(c.recent) - 1; i >= 0; i-- {
		r := c.recent[i]
		if r.lsn <= at {
			break
		}
		if r.touches(span) {
			return false
		}
	}
	return true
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

// PutWindowAt inserts a strict window read at snapshot LSN at, replaying any
// post-at coalesced windowLog entries for that window when at < c.last and
// at >= max(c.floor, c.windowFloor). Every windowLog entry for the window with
// op.lsn > at advances replayedLSN (even tail appends that leave an incomplete
// prefix unchanged), never advancing to global c.last. It returns
// (replayedEntries, replayedComplete, replayedLSN, true) on success, or
// (nil, false, 0, false) when the read must be retried.
func (c *Cache) PutWindowAt(span keyspace.Span, entries []commitrequest.KeyValue, complete bool, at logentry.LSN) ([]commitrequest.KeyValue, bool, logentry.LSN, bool) {
	id := WindowID(span)
	if at < c.floor {
		return nil, false, 0, false
	}
	it := c.items[id]
	if at >= c.last {
		if it != nil && it.lsn > at {
			return nil, false, 0, false
		}
		if it != nil && it.known && it.lsn == at && (it.complete || (!complete && len(it.entries) >= len(entries))) {
			c.Touch(it)
			return it.entries, it.complete, it.lsn, true
		}
		c.put(&Item{id: id, key: span.Start, end: span.End, window: true, known: true, entries: entries, complete: complete, lsn: at})
		return entries, complete, at, true
	}
	if at < max(c.floor, c.windowFloor) {
		return nil, false, 0, false
	}
	replayed := slices.Clone(entries)
	replayedComplete := complete
	var lastSeenWindowOpLSN logentry.LSN
	for _, op := range c.windowLog {
		if op.lsn <= at || op.id != id {
			continue
		}
		if op.truncated {
			return nil, false, 0, false
		}
		lastSeenWindowOpLSN = op.lsn
		if op.singlePut {
			kv, _ := op.firstPut.Get()
			i, found := slices.BinarySearchFunc(replayed, kv.Key, compareEntry)
			switch {
			case found:
				replayed[i].Value = kv.Value
			case replayedComplete || i < len(replayed):
				replayed = slices.Insert(replayed, i, kv)
			}
			continue
		}
		if !replayedComplete && len(replayed) > 0 && bytes.Compare(op.minKey, replayed[len(replayed)-1].Key) > 0 {
			continue
		}
		cut, _ := slices.BinarySearchFunc(replayed, op.minKey, compareEntry)
		replayed = replayed[:cut]
		if kv, ok := op.firstPut.Get(); ok {
			replayed = append(replayed, kv)
		}
		replayedComplete = false
		if len(replayed) == 0 {
			return nil, false, 0, false
		}
	}
	replayedLSN := max(at, lastSeenWindowOpLSN)
	if it != nil && replayedLSN < it.lsn {
		return nil, false, 0, false
	}
	if it != nil && it.known && it.lsn == replayedLSN && (it.complete || (!replayedComplete && len(it.entries) >= len(replayed))) {
		c.Touch(it)
		return it.entries, it.complete, it.lsn, true
	}
	c.put(&Item{id: id, key: span.Start, end: span.End, window: true, known: true, entries: replayed, complete: replayedComplete, lsn: replayedLSN})
	return replayed, replayedComplete, replayedLSN, true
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

// advanceFloor raises the strict floor to lsn if higher, and drops every
// recent write log and windowLog entry at or before the new strict floor.
func (c *Cache) advanceFloor(lsn logentry.LSN) {
	if lsn <= c.floor {
		return
	}
	c.floor = lsn
	c.windowFloor = max(c.windowFloor, c.floor)
	var removed int64
	var i int
	for i < len(c.recent) && c.recent[i].lsn <= c.floor {
		removed += c.recent[i].size
		c.recentKeys -= len(c.recent[i].keys)
		c.recent[i] = recentWrite{}
		i++
	}
	if i > 0 {
		c.recent = c.recent[i:]
		if len(c.recent) == 0 {
			c.recent = nil
		}
		c.recentBytes -= removed
		c.account(-removed)
	}
	var wRemoved int64
	var wi int
	for wi < len(c.windowLog) && c.windowLog[wi].lsn <= c.floor {
		wRemoved += c.windowLog[wi].size
		c.windowLog[wi] = windowLogEntry{}
		wi++
	}
	if wi > 0 {
		c.windowLog = c.windowLog[wi:]
		if len(c.windowLog) == 0 {
			c.windowLog = nil
		}
		c.windowLogBytes -= wRemoved
		c.account(-wRemoved)
	}
}

func (c *Cache) dropOldestWindowLog() {
	old := c.windowLog[0]
	c.windowLog[0] = windowLogEntry{}
	c.windowLog = c.windowLog[1:]
	if len(c.windowLog) == 0 {
		c.windowLog = nil
	}
	c.windowLogBytes -= old.size
	c.account(-old.size)
	c.windowFloor = max(c.windowFloor, old.lsn)
}

func (c *Cache) clearWindowLog() {
	if len(c.windowLog) == 0 {
		return
	}
	for i := range c.windowLog {
		c.windowFloor = max(c.windowFloor, c.windowLog[i].lsn)
		c.windowLog[i] = windowLogEntry{}
	}
	c.windowLog = nil
	removed := c.windowLogBytes
	c.windowLogBytes = 0
	c.account(-removed)
}

func (c *Cache) recordWindowLog(entry windowLogEntry) {
	if entry.lsn <= c.floor {
		return
	}
	if c.maxWindowLogOps <= 0 || entry.size > c.maxWindowLogBytes() {
		c.clearWindowLog()
		c.windowFloor = max(c.windowFloor, entry.lsn)
		return
	}
	c.windowLog = append(c.windowLog, entry)
	c.windowLogBytes += entry.size
	c.account(entry.size)
	for len(c.windowLog) > c.maxWindowLogOps || c.windowLogBytes > c.maxWindowLogBytes() {
		c.dropOldestWindowLog()
	}
}

// dropOldestRecent removes the oldest entry from the recent write log and
// raises the loose floor to its LSN.
func (c *Cache) dropOldestRecent() {
	old := c.recent[0]
	c.recent[0] = recentWrite{}
	c.recent = c.recent[1:]
	if len(c.recent) == 0 {
		c.recent = nil
	}
	c.recentKeys -= len(old.keys)
	c.recentBytes -= old.size
	c.account(-old.size)
	c.looseFloor = max(c.looseFloor, old.lsn)
}

// clearRecent removes every entry from the recent write log and raises the
// loose floor to the highest removed LSN.
func (c *Cache) clearRecent() {
	if len(c.recent) == 0 {
		return
	}
	for i := range c.recent {
		c.looseFloor = max(c.looseFloor, c.recent[i].lsn)
		c.recent[i] = recentWrite{}
	}
	c.recent = nil
	c.recentKeys = 0
	removed := c.recentBytes
	c.recentBytes = 0
	c.account(-removed)
}

// recordRecent appends written (sorted, unique, non-empty) at lsn when lsn is
// after the strict floor, trimming or clearing older entries as limits require.
func (c *Cache) recordRecent(lsn logentry.LSN, written []string) {
	if lsn <= c.floor || len(written) == 0 {
		return
	}
	size := recentWriteSize(written)
	if len(written) > c.maxRecentKeys || size > c.maxRecentBytes() {
		c.clearRecent()
		c.looseFloor = max(c.looseFloor, lsn)
		return
	}
	c.recent = append(c.recent, recentWrite{lsn: lsn, keys: written, size: size})
	c.recentKeys += len(written)
	c.recentBytes += size
	c.account(size)
	for len(c.recent) > c.maxRecent || c.recentKeys > c.maxRecentKeys || c.recentBytes > c.maxRecentBytes() {
		c.dropOldestRecent()
	}
}

// removeItem unlinks it and removes it from the maps and byte count without
// raising the strict floor.
func (c *Cache) removeItem(it *Item) {
	c.unlink(it)
	delete(c.items, it.id)
	delete(c.loose, it.id)
	c.account(-it.size)
}

// drop removes it, and raises the strict floor to its LSN: the states from
// there hold what it held.
func (c *Cache) drop(it *Item) {
	c.removeItem(it)
	c.advanceFloor(it.lsn)
}

// put holds it in place of the item with its ID, and lets go of the least
// recently used items (then oldest log entries) over maxBytes. Under pressure
// of the shared pool, applied entries leave in order: log over part/4, items
// other than it, then remaining log. An item larger than maxBytes is not held.
func (c *Cache) put(it *Item) {
	if old, ok := c.items[it.id]; ok {
		c.removeItem(old)
	}
	it.size = it.sizeOf()
	if it.size > c.maxBytes {
		c.advanceFloor(it.lsn)
		return
	}
	c.items[it.id] = it
	if it.loose {
		c.loose[it.id] = it
	}
	c.pushFront(it)
	c.account(it.size)
	for c.bytes > c.maxBytes && c.tail != nil && c.tail != it {
		c.drop(c.tail)
	}
	for c.bytes > c.maxBytes && len(c.recent) > 0 {
		c.dropOldestRecent()
	}
	for c.bytes > c.maxBytes && len(c.windowLog) > 0 {
		c.dropOldestWindowLog()
	}
	if s, ok := c.shared.Get(); ok {
		// recordRecent and recordWindowLog keep each log <= c.maxBytes/4 <=
		// math.MaxInt64/4, so multiplying by 4 cannot overflow int64.
		for len(c.recent) > 0 && s.pool.OverPart(c.bytes) && s.pool.OverPart(4*c.recentBytes) && s.applied(c.recent[0].lsn) {
			c.dropOldestRecent()
		}
		for len(c.windowLog) > 0 && s.pool.OverPart(c.bytes) && s.pool.OverPart(4*c.windowLogBytes) && s.applied(c.windowLog[0].lsn) {
			c.dropOldestWindowLog()
		}
		for c.tail != nil && c.tail != it && c.yields() {
			c.drop(c.tail)
		}
		for len(c.recent) > 0 && s.pool.OverPart(c.bytes) && s.applied(c.recent[0].lsn) {
			c.dropOldestRecent()
		}
		for len(c.windowLog) > 0 && s.pool.OverPart(c.bytes) && s.applied(c.windowLog[0].lsn) {
			c.dropOldestWindowLog()
		}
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
	c.last = max(c.last, e.LSN)
	c.invalidate(e.LSN, e.Ranges)
	written := make([]string, 0, len(e.Points))
	for _, p := range e.Points {
		written = append(written, string(p.Key))
	}
	slices.Sort(written)
	n := len(written)
	written = slices.Compact(written)
	if len(written) < n {
		compact := make([]string, len(written))
		copy(compact, written)
		written = compact
	}
	c.dropLoose(e.LSN, written)
	for _, p := range e.Points {
		c.putValue(p.Key, p.Value, e.LSN)
	}
	for _, w := range e.Windows {
		c.replay(w, e.LSN)
	}
}

// invalidate drops each item whose key or range one of ranges holds, and
// raises the strict floor to lsn, the LSN of the entry that writes ranges. It
// does nothing when ranges is empty.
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
	c.advanceFloor(lsn)
}

// dropLoose records written, which is in increasing order with no duplicates,
// in the recent write log when lsn is after the strict floor, and drops each
// loose window that a key of written falls in without raising the strict
// floor. It does nothing when written is empty.
func (c *Cache) dropLoose(lsn logentry.LSN, written []string) {
	if len(written) == 0 {
		return
	}
	c.recordRecent(lsn, written)
	if len(c.loose) == 0 {
		return
	}
	for _, id := range slices.Sorted(maps.Keys(c.loose)) {
		it := c.loose[id]
		if hasKeyInRange(written, it.key, it.end) {
			c.removeItem(it)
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
	c.recordWindowLog(coalesceWindowLog(w.id, lsn, w.log))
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
