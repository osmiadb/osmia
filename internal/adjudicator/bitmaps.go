package adjudicator

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"unsafe"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/keyrange"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

// maxBitmapCacheBytes is the per-shard memory budget for the deterministic
// Adjudicator bitmap chunk LRU cache (32 MiB), and smallBitmapCacheBytes is
// the budget with the small thresholds of the test-only build.
const (
	maxBitmapCacheBytes   = 32 << 20
	smallBitmapCacheBytes = 2 << 10
)

var (
	sizeOfBitmapCacheEntry = int64(unsafe.Sizeof(bitmapCacheEntry{}))
	sizeOfBitmapCut        = int64(unsafe.Sizeof(bitmapCut{}) + unsafe.Sizeof(keyrange.Item{}))
)

// bitmapCache is a deterministic, LSN-tagged LRU cache of canonical 4,096-bit
// forward bitmap chunks bounded at maxBytes per shard. It uses no wall clock,
// no randomness, and no map iteration so behavior is completely deterministic.
//
// A range delete visits no entry. It records its range as a cut, with its
// LSN, and the cache holds an entry as live only while no cut after the LSN
// of the entry holds its key. So the time of a range delete does not grow
// with the entries, in its range or outside it. The entries that a cut holds
// stay until the cache evicts them, or until a put of their key replaces
// them. The list of use is also in the order of the puts, so the least
// recently used entry has the oldest put. A cut matters only to the entries
// that were put before it, and the cache drops it when the least recently
// used entry was put after it. The bytes of the cuts count in maxBytes with
// the entries, and an eviction drops the cuts that it leaves without an
// older entry.
//
// A delete of a key raises the floor only when the key can be a forward
// chunk key. The delete of a row, or of another key that the cache never
// reads, leaves the floor, so that the next read of a chunk that the cache
// does not hold does not wait for the apply of that delete.
//
// Invariant: for every live entry of key K, entry.data holds the exact
// committed canonical bytes of K (nil when empty) as of entry.lsn, and no
// subsequent committed entry has modified or deleted K. For any key K
// without a live entry, any state at LSN >= floor holds K's exact committed
// value.
type bitmapCache struct {
	mu       sync.Mutex
	entries  map[string]*bitmapCacheEntry
	head     *bitmapCacheEntry // most recently used
	tail     *bitmapCacheEntry // least recently used
	bytes    int64
	maxBytes int64
	floor    logentry.LSN
	// puts is the number of the puts so far.
	puts uint64
	// cuts holds the range of each cut with the highest LSN of the cuts of
	// that range, and cutOrder holds the cuts in the order of their puts.
	cuts     keyrange.Tree
	cutOrder []bitmapCut
	// mem holds bytes in the pool of the caches of the node, which
	// evictLocked keeps too, or is nil. applied reports whether the State
	// Machine applied the entry at an LSN. It is set when pool is.
	mem     *memlimit.Account
	pool    *memlimit.Class
	applied func(logentry.LSN) bool
}

type bitmapCacheEntry struct {
	key        string
	data       []byte
	lsn        logentry.LSN
	size       int64
	prev, next *bitmapCacheEntry
	// put is the number of the put that gave the entry its data.
	put uint64
}

// bitmapCut is the range of a range delete at lsn, after the put with the
// number put.
type bitmapCut struct {
	rng  keyrange.Range
	lsn  logentry.LSN
	put  uint64
	size int64
}

type loadedChunk struct {
	data []byte
	at   logentry.LSN
}

type bitmapUpdate struct {
	key  []byte
	data []byte // canonical encoded chunk, or nil for TableDelete
}

func newBitmapCache(floor logentry.LSN, maxBytes int64) bitmapCache {
	return bitmapCache{
		entries:  map[string]*bitmapCacheEntry{},
		maxBytes: maxBytes,
		floor:    floor,
	}
}

func bitmapEntrySize(key string, data []byte) int64 {
	return sizeOfBitmapCacheEntry + int64(len(key)) + int64(len(data))
}

func (c *bitmapCache) pushFront(e *bitmapCacheEntry) {
	e.prev = nil
	e.next = c.head
	if c.head != nil {
		c.head.prev = e
	} else {
		c.tail = e
	}
	c.head = e
}

func (c *bitmapCache) unlink(e *bitmapCacheEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		c.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		c.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (c *bitmapCache) moveToFront(e *bitmapCacheEntry) {
	if c.head == e {
		return
	}
	c.unlink(e)
	c.pushFront(e)
}

// removeLocked removes e from the cache.
func (c *bitmapCache) removeLocked(e *bitmapCacheEntry) {
	c.unlink(e)
	delete(c.entries, e.key)
	c.bytes -= e.size
}

// evictLocked drops the cuts that no entry was put before, and evicts the
// least recently used entries while the bytes are over maxBytes, or while
// yieldsLocked says that the pool of the caches of the node needs them.
func (c *bitmapCache) evictLocked() {
	for {
		for len(c.cutOrder) > 0 && (c.tail == nil || c.tail.put > c.cutOrder[0].put) {
			cut := c.cutOrder[0]
			c.cutOrder[0] = bitmapCut{}
			c.cutOrder = c.cutOrder[1:]
			c.cuts.DeleteIfLSN(cut.rng, cut.lsn)
			c.bytes -= cut.size
		}
		c.mem.Set(c.bytes)
		if c.tail == nil || (c.bytes <= c.maxBytes && !c.yieldsLocked()) {
			return
		}
		victim := c.tail
		c.removeLocked(victim)
		c.floor = max(c.floor, victim.lsn)
	}
}

// yieldsLocked reports whether the cache evicts its least recently used
// entry for the pool of the caches of the node: the bytes are over the part
// of the cache in the pool, another entry is more recently used, and the
// State Machine applied the entry at the LSN of the entry. An eviction
// raises the floor to that LSN. Above the last applied LSN, the floor would
// make each commit that reads a chunk wait for the sync of the commits
// before it, so the commits would no longer share a sync.
func (c *bitmapCache) yieldsLocked() bool {
	return c.tail != c.head && c.pool.OverPart(c.bytes) && c.applied(c.tail.lsn)
}

// liveLocked returns the entry of key, or nil when the cache holds no entry
// of key or a cut after the LSN of the entry holds key.
func (c *bitmapCache) liveLocked(key []byte) *bitmapCacheEntry {
	e, ok := c.entries[string(key)]
	switch {
	case !ok:
		return nil
	case len(c.cutOrder) == 0 || e.put > c.cutOrder[len(c.cutOrder)-1].put:
		return e
	case c.cuts.OverlapsAfter(keyrange.Of(commitrequest.Point(key)), e.lsn):
		return nil
	}
	return e
}

// cutLocked records the range delete of rng at lsn. The cut holds a copy of
// rng, so that it holds the bytes that it counts.
func (c *bitmapCache) cutLocked(rng commitrequest.Range, lsn logentry.LSN) {
	if keyrange.Of(rng).Empty() || c.tail == nil {
		return
	}
	k := keyrange.Range{Lower: bytes.Clone(rng.Lower), Upper: bytes.Clone(rng.Upper)}
	cut := bitmapCut{rng: k, lsn: lsn, put: c.puts, size: sizeOfBitmapCut + int64(len(k.Lower)+len(k.Upper))}
	c.cuts.Upsert(k, lsn)
	c.cutOrder = append(c.cutOrder, cut)
	c.bytes += cut.size
}

func (c *bitmapCache) putLocked(key string, data []byte, lsn logentry.LSN) {
	sz := bitmapEntrySize(key, data)
	if existing, ok := c.entries[key]; ok {
		if sz > c.maxBytes {
			c.removeLocked(existing)
			c.floor = max(c.floor, max(existing.lsn, lsn))
			c.evictLocked()
			return
		}
		c.puts++
		c.bytes += sz - existing.size
		existing.data = data
		existing.lsn = lsn
		existing.size = sz
		existing.put = c.puts
		c.moveToFront(existing)
		c.evictLocked()
		return
	}
	if sz > c.maxBytes {
		c.floor = max(c.floor, lsn)
		return
	}
	c.puts++
	e := &bitmapCacheEntry{key: key, data: data, lsn: lsn, size: sz, put: c.puts}
	c.entries[key] = e
	c.pushFront(e)
	c.bytes += sz
	c.evictLocked()
}

// checkBitmapEdits validates req.BitmapEdits before taking serial.
func checkBitmapEdits(edits []commitrequest.BitmapEdit, read commitrequest.ReadChunk) error {
	if len(edits) == 0 {
		return nil
	}
	if read == nil {
		return fmt.Errorf("commit request has %d bitmap edits, but the Adjudicator has no ReadChunk reader", len(edits))
	}
	for i, e := range edits {
		if len(e.Key) == 0 {
			return fmt.Errorf("bitmap edit %d has an empty key", i)
		}
		if err := bitmap.ValidateOffsets(e.Set); err != nil {
			return fmt.Errorf("bitmap edit %d set offsets: %w", i, err)
		}
		if err := bitmap.ValidateOffsets(e.Clear); err != nil {
			return fmt.Errorf("bitmap edit %d clear offsets: %w", i, err)
		}
	}
	return nil
}

// deletedInBatch returns the set of ranges/keys deleted by mutations in the
// same commit request. Any bitmap chunk covered by it starts empty before the
// request's BitmapEdits apply.
func deletedInBatch(mutations []logentry.Mutation) *keyrange.Set {
	d := &tableDeletes{}
	for _, m := range mutations {
		m.AcceptMutation(d)
	}
	if len(d.ranges) == 0 {
		return nil
	}
	return keyrange.NewSet(d.ranges)
}

// tableDeletes collects the keys and the ranges that the mutations that it
// visits delete from the Table / State layer.
type tableDeletes struct{ ranges []commitrequest.Range }

func (*tableDeletes) VisitTablePut(logentry.TablePut) {}

func (d *tableDeletes) VisitTableDelete(m logentry.TableDelete) {
	d.ranges = append(d.ranges, commitrequest.Point(m.Key))
}

func (d *tableDeletes) VisitTableDeleteRange(m logentry.TableDeleteRange) {
	d.ranges = append(d.ranges, commitrequest.Range{Lower: m.Lower, Upper: m.Upper})
}

func (*tableDeletes) VisitStreamAppend(logentry.StreamAppend) {}
func (*tableDeletes) VisitStreamDelete(logentry.StreamDelete) {}

// preload loads any uncached BitmapEdit.Key from read at >= floor before the
// caller acquires serial. Keys covered by a TableDeleteRange or TableDelete in
// mutations are skipped because their base state for this batch is empty.
func (c *bitmapCache) preload(ctx context.Context, edits []commitrequest.BitmapEdit, mutations []logentry.Mutation, read commitrequest.ReadChunk) (map[string]loadedChunk, error) {
	if len(edits) == 0 {
		return nil, nil
	}
	deleted := deletedInBatch(mutations)
	var preloaded map[string]loadedChunk
	seen := make(map[string]struct{}, len(edits))

	for _, e := range edits {
		k := string(e.Key)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		if deleted != nil && deleted.Holds(commitrequest.Point(e.Key)) {
			continue
		}
		for {
			c.mu.Lock()
			if entry := c.liveLocked(e.Key); entry != nil {
				if preloaded == nil {
					preloaded = make(map[string]loadedChunk)
				}
				preloaded[k] = loadedChunk{data: entry.data, at: entry.lsn}
				c.mu.Unlock()
				break
			}
			floor := c.floor
			c.mu.Unlock()

			v, at, err := read(ctx, e.Key, floor)
			if err != nil {
				return nil, err
			}
			// A chunk that the state does not hold has no bit set, as an
			// empty chunk.
			raw, _ := v.Get()
			// Ensure we never trust a view older than the current floor.
			c.mu.Lock()
			if entry := c.liveLocked(e.Key); entry != nil {
				if preloaded == nil {
					preloaded = make(map[string]loadedChunk)
				}
				preloaded[k] = loadedChunk{data: entry.data, at: entry.lsn}
				c.mu.Unlock()
				break
			}
			if at < c.floor {
				c.mu.Unlock()
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				continue
			}
			cloned := bytes.Clone(raw)
			c.putLocked(k, cloned, at)
			c.mu.Unlock()
			if preloaded == nil {
				preloaded = make(map[string]loadedChunk)
			}
			preloaded[k] = loadedChunk{data: cloned, at: at}
			break
		}
	}
	return preloaded, nil
}

// prepare computes the canonical post-edit chunk bytes for every distinct key
// in edits without mutating the cache. If any needed key was evicted or
// invalidated after preload, missing is non-empty and the caller must release
// serial and reload. sharedDelta is the change of the bytes of the chunks
// of the SHARED tables: the keys and the values of the chunks after the
// edits, less those before them.
func (c *bitmapCache) prepare(edits []commitrequest.BitmapEdit, mutations []logentry.Mutation, preloaded map[string]loadedChunk) (updates []bitmapUpdate, sharedDelta int64, missing [][]byte, err error) {
	if len(edits) == 0 {
		return nil, 0, nil, nil
	}
	deleted := deletedInBatch(mutations)

	type groupedEdit struct {
		key   []byte
		kstr  string
		edits []commitrequest.BitmapEdit
	}
	order := make([]groupedEdit, 0, len(edits))
	byKey := make(map[string]int, len(edits))
	for _, e := range edits {
		k := string(e.Key)
		if idx, ok := byKey[k]; ok {
			order[idx].edits = append(order[idx].edits, e)
		} else {
			byKey[k] = len(order)
			order = append(order, groupedEdit{
				key:   e.Key,
				kstr:  k,
				edits: []commitrequest.BitmapEdit{e},
			})
		}
	}

	bases := make([][]byte, len(order))
	c.mu.Lock()
	for i, g := range order {
		if deleted != nil && deleted.Holds(commitrequest.Point(g.key)) {
			bases[i] = nil
			continue
		}
		if entry := c.liveLocked(g.key); entry != nil {
			bases[i] = entry.data
			continue
		}
		if lc, ok := preloaded[g.kstr]; ok && lc.at >= c.floor {
			bases[i] = lc.data
			continue
		}
		missing = append(missing, g.key)
	}
	c.mu.Unlock()
	if len(missing) > 0 {
		return nil, 0, missing, nil
	}

	updates = make([]bitmapUpdate, len(order))
	for i, g := range order {
		ch, err := bitmap.DecodeChunk(bases[i])
		if err != nil {
			return nil, 0, nil, fmt.Errorf("decode cached bitmap chunk: %w", err)
		}
		for _, e := range g.edits {
			if err := ch.Apply(e.Set, e.Clear); err != nil {
				return nil, 0, nil, err
			}
		}
		data := ch.Encode()
		updates[i] = bitmapUpdate{key: g.key, data: data}
		if slices.ContainsFunc(g.edits, func(e commitrequest.BitmapEdit) bool { return e.Shared }) {
			sharedDelta += chunkBytes(g.key, data) - chunkBytes(g.key, bases[i])
		}
	}
	return updates, sharedDelta, nil, nil
}

// chunkBytes returns the bytes that the chunk data at key holds in the
// state: its key and its value, or 0 when data is empty and the key is
// absent.
func chunkBytes(key, data []byte) int64 {
	if len(data) == 0 {
		return 0
	}
	return int64(len(key) + len(data))
}

// bitmapCommit drops from c the chunks that each mutation of the entry at
// lsn that it visits writes, and raises the floor of c to lsn when the
// mutation can write a chunk that c does not hold. The caller holds the lock
// of c.
type bitmapCommit struct {
	c   *bitmapCache
	lsn logentry.LSN
}

func (v *bitmapCommit) VisitTablePut(m logentry.TablePut) {
	if e, ok := v.c.entries[string(m.Key)]; ok {
		v.c.removeLocked(e)
		v.c.floor = max(v.c.floor, v.lsn)
	}
}

func (v *bitmapCommit) VisitTableDelete(m logentry.TableDelete) {
	if e, ok := v.c.entries[string(m.Key)]; ok {
		v.c.removeLocked(e)
		v.c.floor = max(v.c.floor, v.lsn)
	} else if tablekey.MayBeBitmapForwardKey(m.Key) {
		v.c.floor = max(v.c.floor, v.lsn)
	}
}

func (v *bitmapCommit) VisitTableDeleteRange(m logentry.TableDeleteRange) {
	v.c.cutLocked(commitrequest.Range{Lower: m.Lower, Upper: m.Upper}, v.lsn)
	v.c.floor = max(v.c.floor, v.lsn)
}

func (*bitmapCommit) VisitStreamAppend(logentry.StreamAppend) {}
func (*bitmapCommit) VisitStreamDelete(logentry.StreamDelete) {}

// commit applies cache invalidations for mutations and records updates at lsn
// after the Journal has accepted the entry.
func (c *bitmapCache) commit(lsn logentry.LSN, mutations []logentry.Mutation, updates []bitmapUpdate) {
	if len(mutations) == 0 && len(updates) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	v := &bitmapCommit{c: c, lsn: lsn}
	for _, m := range mutations {
		m.AcceptMutation(v)
	}
	for _, u := range updates {
		c.putLocked(string(u.key), u.data, lsn)
	}
	c.evictLocked()
}
