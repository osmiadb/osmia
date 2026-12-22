package memtable

import (
	"bytes"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// The words of a node.
const (
	nodeSeq    = 0
	nodeMeta   = 1
	nodeKey    = 2
	nodeKeyLen = 3
	nodeValue  = 4
	nodeLinks  = 5
)

// The bits of the word nodeMeta.
const (
	metaKind      = 0xff
	metaHeightPos = 8
	metaLarge     = 1 << 16
)

// The words of a range deletion.
const (
	delSeq      = 0
	delBounds   = 1
	delLowerLen = 2
	delUpperLen = 3
	delPrev     = 4
	delElapsed  = 5
	delWords    = 6
)

// noUpper is the length of the upper bound of a range deletion with no
// upper bound.
const noUpper = math.MaxUint64

// maxHeight is the most levels of the skip list. With one node in four at
// each next level, it is enough for 4^20 nodes.
const maxHeight = 20

// Memtable holds batches in memory. Its zero value is not a memtable: use
// New.
type Memtable struct {
	largeValue int64 // the threshold of a large value
	sizeMax    int64 // the size of a memtable
	delsMax    int64 // the most range deletions in a memtable
	// fixed are the fixed values, for the raw bytes of a write.
	fixed base.Fixed

	// pub is the list of the chunks that the readers read.
	pub atomic.Pointer[chunks]
	// head is the address of the head node, which has no key and has
	// maxHeight links.
	head uint64
	// height is the number of the levels that have a node.
	height atomic.Int32
	// dels is the address of the newest range deletion, or 0.
	dels atomic.Uint64
	// last is the number of the last batch that Insert finished, or 0.
	last atomic.Uint64
	// size is the bytes of the chunks and of the large values.
	size atomic.Int64
	// ndels is the number of the range deletions.
	ndels  atomic.Int64
	frozen atomic.Bool
	// writes is the number of the writes, and raw their raw bytes.
	writes, raw atomic.Uint64

	// The fields below are only for Insert.
	a arena
	// rng is the state of the generator of the heights.
	rng uint64
}

// New returns an empty memtable. It uses these fixed values: the threshold
// of a large value, the size of a memtable, the most range deletions in a
// memtable, and the size of a chunk of a value, for the raw bytes of its
// writes.
func New(f base.Fixed) *Memtable {
	m := &Memtable{
		largeValue: f.LargeValueThreshold,
		sizeMax:    f.MemtableSize,
		delsMax:    f.MemtableRangeDeletionsMax,
		fixed:      f,
		a:          arena{byteCur: -1, wordGrow: minWordChunk, byteGrow: minByteChunk},
		rng:        0x9e3779b97f4a7c15,
	}
	m.head, _ = m.allocWords(nodeLinks + maxHeight)
	m.height.Store(1)
	return m
}

// Insert inserts the batch with the number seq and the operations ops, and
// then publishes it. It fails when the memtable is frozen, when seq is not
// larger than the number of the last batch, and when an operation has no
// kind. It inserts nothing when it fails.
//
// Insert copies the keys, the bounds of the ranges, and the values that are
// not large. It keeps the slice of a large value, so the caller must not
// change the bytes of a large value after Insert.
func (m *Memtable) Insert(seq uint64, ops []Op) error {
	if err := m.check(seq); err != nil {
		return err
	}
	for i, op := range ops {
		if op.Kind < OpSet || op.Kind > OpDeleteRange {
			return fmt.Errorf("the operation %d of the batch %d has the kind %d, which is not a kind", i, seq, op.Kind)
		}
		if op.Kind == OpDeleteRange && op.Elapsed < 0 {
			return fmt.Errorf("the operation %d of the batch %d has negative elapsed duration %s", i, seq, op.Elapsed)
		}
	}
	writes, dels := normalize(ops)
	m.insert(seq, writes, dels)
	return nil
}

// check returns an error when the memtable cannot take the batch seq.
func (m *Memtable) check(seq uint64) error {
	if m.frozen.Load() {
		return fmt.Errorf("the batch %d goes into a frozen memtable", seq)
	}
	if last := m.last.Load(); seq <= last {
		return fmt.Errorf("the batch has the number %d, which is not larger than the number %d of the last batch", seq, last)
	}
	return nil
}

// insert inserts the writes and the range deletions of the batch seq, and
// then publishes the batch.
func (m *Memtable) insert(seq uint64, writes []write, dels []delOp) {
	for _, d := range dels {
		m.addDeletion(seq, d.r, d.elapsed)
	}
	for _, w := range writes {
		m.addWrite(seq, w)
	}
	m.last.Store(seq)
}

// addDeletion adds the range deletion r with the number seq and origin
// elapsed duration elapsed.
func (m *Memtable) addDeletion(seq uint64, r base.Range, elapsed time.Duration) {
	upper, hasUpper := r.Upper.Key()
	b, buf := m.allocBytes(len(r.Lower) + len(upper))
	copy(buf, r.Lower)
	copy(buf[len(r.Lower):], upper)
	d, c := m.allocWords(delWords)
	_, off := split(d)
	c[off+delSeq] = seq
	c[off+delBounds] = b
	c[off+delLowerLen] = uint64(len(r.Lower))
	c[off+delUpperLen] = noUpper
	if hasUpper {
		c[off+delUpperLen] = uint64(len(upper))
	}
	c[off+delPrev] = m.dels.Load()
	c[off+delElapsed] = uint64(max(elapsed, 0))
	m.dels.Store(d)
	m.ndels.Add(1)
}

// addWrite adds the write w with the number seq to the skip list. No node
// has the key of w and the number seq.
func (m *Memtable) addWrite(seq uint64, w write) {
	r := reader{m: m, c: &m.a.cur}
	var prev [maxHeight]uint64
	x := m.head
	height := int(m.height.Load())
	for level := height - 1; level >= 0; level-- {
		for {
			next := r.link(x, level)
			if next == 0 || !r.before(next, w.key, seq) {
				break
			}
			x = next
		}
		prev[level] = x
	}
	h := m.randomHeight()
	for level := height; level < h; level++ {
		prev[level] = m.head
	}

	large := w.kind == base.KindValue && int64(len(w.value)) >= m.largeValue
	n := len(w.key)
	if !large {
		n += len(w.value)
	}
	b, buf := m.allocBytes(n)
	copy(buf, w.key)
	value := uint64(len(w.value))
	if large {
		value = m.addLarge(w.value)
	} else {
		copy(buf[len(w.key):], w.value)
	}
	node, c := m.allocWords(nodeLinks + h)
	_, off := split(node)
	meta := uint64(w.kind) | uint64(h)<<metaHeightPos
	if large {
		meta |= metaLarge
	}
	c[off+nodeSeq] = seq
	c[off+nodeMeta] = meta
	c[off+nodeKey] = b
	c[off+nodeKeyLen] = uint64(len(w.key))
	c[off+nodeValue] = value
	for level := range h {
		atomic.StoreUint64(&c[off+nodeLinks+level], r.link(prev[level], level))
	}
	if h > height {
		m.height.Store(int32(h))
	}
	// Each store makes the node reachable at one more level. The level 0
	// comes first, so a node at a level is at every lower level.
	for level := range h {
		pc, poff := r.wordChunk(prev[level])
		atomic.StoreUint64(&pc[poff+nodeLinks+level], node)
	}
	m.writes.Add(1)
	m.raw.Add(m.fixed.RawBytes(len(w.key), w.kind, len(w.value)))
}

// randomHeight returns the height of a new node: h with the chance of
// (1/4)^(h-1), up to maxHeight.
func (m *Memtable) randomHeight() int {
	h := 1
	for h < maxHeight {
		m.rng ^= m.rng << 13
		m.rng ^= m.rng >> 7
		m.rng ^= m.rng << 17
		if m.rng&3 != 0 {
			break
		}
		h++
	}
	return h
}

// Freeze makes the memtable refuse more batches. The reads go on.
func (m *Memtable) Freeze() { m.frozen.Store(true) }

// Frozen reports whether the memtable refuses more batches.
func (m *Memtable) Frozen() bool { return m.frozen.Load() }

// Last returns the number of the last batch that Insert finished, or 0 when
// there is none.
func (m *Memtable) Last() uint64 { return m.last.Load() }

// Size returns the memory that the memtable uses: the bytes of its chunks
// and of its large values.
func (m *Memtable) Size() int64 { return m.size.Load() }

// Writes returns the number of the writes that the memtable holds: each
// write that remains of each batch, also when a later write of its key
// replaces it. A flush writes at most one item for each.
func (m *Memtable) Writes() uint64 { return m.writes.Load() }

// RawBytes returns the sum of the raw bytes (base.Fixed.RawBytes) of the
// writes that the memtable holds. The items that a flush writes have at most
// these raw bytes.
func (m *Memtable) RawBytes() uint64 { return m.raw.Load() }

// RangeDeletions returns the number of the range deletions in the memtable.
func (m *Memtable) RangeDeletions() int64 { return m.ndels.Load() }

// Full reports whether the memtable uses at least the size of a memtable,
// or holds at least the most range deletions in a memtable. The storage
// engine freezes a full memtable before the next batch.
func (m *Memtable) Full() bool {
	return m.Size() >= m.sizeMax || m.RangeDeletions() >= m.delsMax
}

// Lookup is what a memtable knows of a key at a number.
type Lookup uint8

// The answers of Get.
const (
	// LookBelow says that the memtable has no write of the key and no range
	// deletion that holds it. The state of the key is in the older places.
	LookBelow Lookup = iota
	// Written says that a write is the state of the key: a value, or a
	// delete mark.
	Written
	// RangeDeleted says that a range deletion hides the key. The key has no
	// value, in this memtable and in every older place.
	RangeDeleted
)

func (l Lookup) String() string {
	switch l {
	case LookBelow:
		return "look below"
	case Written:
		return "written"
	case RangeDeleted:
		return "range deleted"
	}
	return fmt.Sprintf("lookup %d", uint8(l))
}

// Get returns what the memtable knows of key at the number n. When it
// returns Written, the item is the write: a value or a delete mark. The
// slices of the item point into the memtable, and must not be changed.
func (m *Memtable) Get(key []byte, n uint64) (base.Item, Lookup) {
	n = min(n, m.last.Load())
	r := m.reader()
	x := r.seek(key, n)
	found := x != 0 && bytes.Equal(r.key(x), key)
	var seq uint64
	if found {
		seq = r.word(x, nodeSeq)
	}
	for d := m.dels.Load(); d != 0; d = r.word(d, delPrev) {
		s, rg := r.deletion(d)
		if s > n {
			continue
		}
		if found && s <= seq {
			break // the older range deletions do not hide the write
		}
		if rg.Contains(key) {
			return base.Item{}, RangeDeleted
		}
	}
	if found {
		return r.item(x), Written
	}
	return base.Item{}, LookBelow
}

// Covering returns the largest number not larger than n of the range
// deletions that hold key. ok is false when none holds it. Its time grows
// with the number of the range deletions.
func (m *Memtable) Covering(key []byte, n uint64) (seq uint64, ok bool) {
	n = min(n, m.last.Load())
	r := m.reader()
	for d := m.dels.Load(); d != 0; d = r.word(d, delPrev) {
		if s, rg := r.deletion(d); s <= n && rg.Contains(key) {
			return s, true
		}
	}
	return 0, false
}

// DeletionsAt returns the range deletions that a read at the number n sees.
func (m *Memtable) DeletionsAt(n uint64) *Deletions {
	return m.deletionsIn(min(n, m.last.Load()), base.Range{Upper: base.NoUpper()})
}

// OldestDeletions returns every range deletion of the memtable, cut into
// pieces that do not overlap, in the order of their keys. Each piece has the
// smallest number of the range deletions that hold its keys. Together, the
// pieces hold the keys that the range deletions hold, as the pieces of
// DeletionsAt do.
func (m *Memtable) OldestDeletions() *Deletions {
	n := m.last.Load()
	r := m.reader()
	var spans []span
	for d := m.dels.Load(); d != 0; d = r.word(d, delPrev) {
		if s, rg := r.deletion(d); s <= n {
			// fragment gives each piece the largest priority, so the
			// complement of the number makes it the smallest number.
			spans = append(spans, span{r: rg, prio: math.MaxUint64 - s})
		}
	}
	f := fragment(spans)
	for i := range f {
		f[i].prio = math.MaxUint64 - f[i].prio
	}
	return &Deletions{f: f}
}

// AllDeletions returns every range deletion of the memtable with its batch
// sequence number and origin elapsed duration.
func (m *Memtable) AllDeletions() []Deletion {
	n := m.last.Load()
	r := m.reader()
	var out []Deletion
	for d := m.dels.Load(); d != 0; d = r.word(d, delPrev) {
		s, rg := r.deletion(d)
		if s > n {
			continue
		}
		elapsed := r.word(d, delElapsed)
		if elapsed > math.MaxInt64 {
			elapsed = math.MaxInt64
		}
		out = append(out, Deletion{Seq: s, Range: rg, Elapsed: time.Duration(elapsed)})
	}
	return out
}

// deletionsIn returns the range deletions with numbers not larger than n
// that overlap bounds. n is not larger than Last.
func (m *Memtable) deletionsIn(n uint64, bounds base.Range) *Deletions {
	r := m.reader()
	var spans []span
	for d := m.dels.Load(); d != 0; d = r.word(d, delPrev) {
		if s, rg := r.deletion(d); s <= n && rg.Overlaps(bounds) {
			spans = append(spans, span{r: rg, prio: s})
		}
	}
	return &Deletions{f: fragment(spans)}
}

// Walk returns an iterator over the keys of bounds at the number n. For each
// key, it gives the write with the largest number not larger than n, when
// no range deletion with a larger number not larger than n holds the key.
// The slices of its items point into the memtable, and must not be changed.
// The time to start a walk grows with the number of the range deletions.
func (m *Memtable) Walk(n uint64, bounds base.Range) *Iter {
	n = min(n, m.last.Load())
	return &Iter{r: m.reader(), n: n, bounds: bounds, dels: m.deletionsIn(n, bounds)}
}

// Newest returns an iterator over the newest write of each key that no
// range deletion with a larger number holds: the walk at the last number
// over every key. The flush writes these items.
func (m *Memtable) Newest() *Iter {
	return m.Walk(math.MaxUint64, base.Range{Upper: base.NoUpper()})
}

// key returns the key of the node at x.
func (r *reader) key(x uint64) []byte {
	return r.bytes(r.word(x, nodeKey), int(r.word(x, nodeKeyLen)))
}

// before reports whether the node at x comes before the key and the number
// seq in the order of the list: by key, and then by descending number.
func (r *reader) before(x uint64, key []byte, seq uint64) bool {
	c := bytes.Compare(r.key(x), key)
	return c < 0 || c == 0 && r.word(x, nodeSeq) > seq
}

// seek returns the first node that does not come before key and n, or 0.
// For key, that is its node with the largest number not larger than n, when
// it has one.
//
// It returns the node that it compared. A second load of the link could
// give a node that Insert added after the comparison: a node of key with a
// number larger than n.
func (r *reader) seek(key []byte, n uint64) uint64 {
	x := r.m.head
	var next uint64
	for level := int(r.m.height.Load()) - 1; level >= 0; level-- {
		for {
			next = r.link(x, level)
			linkLoaded()
			if next == 0 || !r.before(next, key, n) {
				break
			}
			x = next
		}
	}
	return next
}

// seekLT returns the last node whose key is before key, or 0 when no node has
// a key before key.
func (r *reader) seekLT(key []byte) uint64 {
	x := r.m.head
	for level := int(r.m.height.Load()) - 1; level >= 0; level-- {
		for {
			next := r.link(x, level)
			linkLoaded()
			if next == 0 || bytes.Compare(r.key(next), key) >= 0 {
				break
			}
			x = next
		}
	}
	if x == r.m.head {
		return 0
	}
	return x
}

// seekLast returns the last node in the skip list, or 0 when the list is empty.
func (r *reader) seekLast() uint64 {
	x := r.m.head
	for level := int(r.m.height.Load()) - 1; level >= 0; level-- {
		for {
			next := r.link(x, level)
			linkLoaded()
			if next == 0 {
				break
			}
			x = next
		}
	}
	if x == r.m.head {
		return 0
	}
	return x
}

// item returns the item of the node at x.
func (r *reader) item(x uint64) base.Item {
	meta := r.word(x, nodeMeta)
	it := base.Item{Key: r.key(x), Kind: base.Kind(meta & metaKind)}
	if it.Kind != base.KindValue {
		return it
	}
	if meta&metaLarge != 0 {
		it.Value = r.large(r.word(x, nodeValue))
		return it
	}
	klen := int(r.word(x, nodeKeyLen))
	all := r.bytes(r.word(x, nodeKey), klen+int(r.word(x, nodeValue)))
	it.Value = all[klen:]
	return it
}

// deletion returns the number and the range of the range deletion at d.
func (r *reader) deletion(d uint64) (uint64, base.Range) {
	lower := int(r.word(d, delLowerLen))
	upper := r.word(d, delUpperLen)
	if upper == noUpper {
		return r.word(d, delSeq), base.Range{Lower: r.bytes(r.word(d, delBounds), lower), Upper: base.NoUpper()}
	}
	b := r.bytes(r.word(d, delBounds), lower+int(upper))
	return r.word(d, delSeq), base.Range{Lower: b[:lower:lower], Upper: base.UpperAt(b[lower:])}
}
