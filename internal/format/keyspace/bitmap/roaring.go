package bitmap

import (
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"math"
	"math/bits"
	"slices"
	"sort"
	"unsafe"
)

const (
	roaringMaxArrayCard = 4096
	roaringBitsetWords  = 1024 // 65,536 bits = 1024 * 64 bits = 8,192 bytes
	// containerBits is the number of row IDs of one container: a chunk.
	containerBits = 1 << 16
	// maxChunks is the number of chunks of the 64-bit row IDs: the chunk
	// after the last one.
	maxChunks = 1 << 48
)

var (
	sizeOfContainerEntry = int64(unsafe.Sizeof(containerEntry{}))
	sizeOfArrayStruct    = int64(unsafe.Sizeof(arrayContainer{}))
	sizeOfBitsetStruct   = int64(unsafe.Sizeof(bitsetContainer{}))
	sizeOfRunStruct      = int64(unsafe.Sizeof(runContainer{}))
	sizeOfRun16          = int64(unsafe.Sizeof(run16{}))
)

// RoaringBitmap is an in-memory Roaring bitmap over 64-bit row IDs. A row ID
// is in the chunk high = row_id >> 16, at the offset low = uint16(row_id).
// Each chunk that holds some row IDs, and not all 65,536 of them, has a
// container: an array, a bitset, or runs. The chunks that hold all their row
// IDs form spans: one entry stands for each run of consecutive full chunks,
// however long it is. So the size of a bitmap grows with its partial chunks
// and its spans, and not with the number of its row IDs: a range of a
// billion row IDs is one span and at most two containers.
//
// The entries are in the order of their chunks. Every method keeps one form
// for each set: no container is full, and no two spans touch. Encode writes
// that form with the smallest kind of each container, so equal sets have
// equal encodings.
//
// The zero value is an empty RoaringBitmap ready for use. Cardinality wraps
// to 0 for the set of all 2^64 row IDs.
type RoaringBitmap struct {
	entries []containerEntry
	bytes   int64
}

// containerEntry is one entry of a RoaringBitmap: the container c of the
// chunk high, or, when c is nil, the span of the n full chunks from high.
type containerEntry struct {
	high uint64
	c    container
	n    uint64
}

// end returns the chunk after the chunks of e.
func (e containerEntry) end() uint64 {
	if e.c == nil {
		return e.high + e.n
	}
	return e.high + 1
}

// byteSize returns the heap bytes that e owns besides the entry itself.
func (e containerEntry) byteSize() int64 {
	if e.c == nil {
		return 0
	}
	return e.c.byteSize()
}

// NewRoaring returns an empty RoaringBitmap.
func NewRoaring() *RoaringBitmap { return &RoaringBitmap{} }

// IsEmpty reports whether b contains no row IDs.
func (b *RoaringBitmap) IsEmpty() bool { return len(b.entries) == 0 }

// ByteSize returns the exact heap bytes owned by b (entries backing array plus
// every container and its backing slice). Callers use this to charge statement
// memory limits.
func (b *RoaringBitmap) ByteSize() int64 { return b.bytes }

// Cardinality returns the total number of row IDs in b.
func (b *RoaringBitmap) Cardinality() uint64 {
	var total uint64
	for _, e := range b.entries {
		if e.c == nil {
			total += e.n << 16
		} else {
			total += uint64(e.c.cardinality())
		}
	}
	return total
}

func (b *RoaringBitmap) recomputeBytes() {
	n := int64(cap(b.entries)) * sizeOfContainerEntry
	for _, e := range b.entries {
		n += e.byteSize()
	}
	b.bytes = n
}

// findIndex returns the index of the entry that holds the chunk high, and
// true, or the index at which an entry of high goes, and false.
func (b *RoaringBitmap) findIndex(high uint64) (int, bool) {
	n := len(b.entries)
	if n == 0 {
		return 0, false
	}
	// Fast path for monotonic append order (forward KV scan).
	last := b.entries[n-1]
	if high >= last.end() {
		return n, false
	}
	if high >= last.high {
		return n - 1, true
	}
	idx := sort.Search(n, func(i int) bool { return b.entries[i].end() > high })
	return idx, b.entries[idx].high <= high
}

func (b *RoaringBitmap) insertEntry(idx int, high uint64, c container) {
	oldCap := cap(b.entries)
	b.entries = slices.Insert(b.entries, idx, containerEntry{high: high, c: c})
	b.bytes += int64(cap(b.entries)-oldCap)*sizeOfContainerEntry + c.byteSize()
}

// settle turns the container of the entry idx into a span when it is full,
// and joins the span to the spans that touch it.
func (b *RoaringBitmap) settle(idx int) {
	e := &b.entries[idx]
	if e.c == nil || !isFull(e.c) {
		return
	}
	b.bytes -= e.c.byteSize()
	e.c, e.n = nil, 1
	if idx+1 < len(b.entries) {
		if r := b.entries[idx+1]; r.c == nil && r.high == e.end() {
			e.n += r.n
			b.entries = slices.Delete(b.entries, idx+1, idx+2)
		}
	}
	if idx > 0 {
		if l := &b.entries[idx-1]; l.c == nil && l.end() == b.entries[idx].high {
			l.n += b.entries[idx].n
			b.entries = slices.Delete(b.entries, idx, idx+1)
		}
	}
}

// isFull reports whether c holds all 65,536 offsets of its chunk.
func isFull(c container) bool {
	switch x := c.(type) {
	case *arrayContainer:
		return false
	case *bitsetContainer:
		return x.card == containerBits
	case *runContainer:
		return len(x.runs) == 1 && x.runs[0].start == 0 && x.runs[0].lenMinus1 == math.MaxUint16
	default:
		return c.cardinality() == containerBits
	}
}

// Add inserts rowID into b.
func (b *RoaringBitmap) Add(rowID uint64) {
	high := rowID >> 16
	low := uint16(rowID)
	idx, ok := b.findIndex(high)
	if !ok {
		b.insertEntry(idx, high, &arrayContainer{values: []uint16{low}})
		return
	}
	e := &b.entries[idx]
	if e.c == nil {
		return
	}
	oldBytes := e.c.byteSize()
	e.c = e.c.add(low)
	b.bytes += e.c.byteSize() - oldBytes
	b.settle(idx)
}

// Remove deletes rowID from b if present.
func (b *RoaringBitmap) Remove(rowID uint64) {
	high := rowID >> 16
	low := uint16(rowID)
	idx, ok := b.findIndex(high)
	if !ok {
		return
	}
	e := b.entries[idx]
	if e.c == nil {
		// The span splits around the chunk, which keeps every offset but
		// low.
		rest := &runContainer{}
		if low > 0 {
			rest.runs = append(rest.runs, run16{start: 0, lenMinus1: low - 1})
		}
		if low < math.MaxUint16 {
			rest.runs = append(rest.runs, run16{start: low + 1, lenMinus1: math.MaxUint16 - low - 1})
		}
		parts := make([]containerEntry, 0, 3)
		if high > e.high {
			parts = append(parts, containerEntry{high: e.high, n: high - e.high})
		}
		parts = append(parts, containerEntry{high: high, c: rest})
		if end := e.end(); high+1 < end {
			parts = append(parts, containerEntry{high: high + 1, n: end - high - 1})
		}
		oldCap := cap(b.entries)
		b.entries = slices.Replace(b.entries, idx, idx+1, parts...)
		b.bytes += int64(cap(b.entries)-oldCap)*sizeOfContainerEntry + rest.byteSize()
		return
	}
	oldBytes := e.c.byteSize()
	c := e.c.remove(low)
	if c == nil {
		b.bytes -= oldBytes
		b.entries = slices.Delete(b.entries, idx, idx+1)
		if len(b.entries) == 0 {
			b.entries = nil
			b.bytes = 0
		}
		return
	}
	b.entries[idx].c = c
	b.bytes += c.byteSize() - oldBytes
}

// Contains reports whether rowID is present in b.
func (b *RoaringBitmap) Contains(rowID uint64) bool {
	idx, ok := b.findIndex(rowID >> 16)
	if !ok {
		return false
	}
	e := b.entries[idx]
	return e.c == nil || e.c.contains(uint16(rowID))
}

// Clone returns a deep copy of b with independent backing storage. It costs
// one step for each entry of b.
func (b *RoaringBitmap) Clone() *RoaringBitmap {
	if b == nil || len(b.entries) == 0 {
		return &RoaringBitmap{}
	}
	out := &RoaringBitmap{entries: make([]containerEntry, len(b.entries))}
	for i, e := range b.entries {
		if e.c != nil {
			e.c = e.c.clone()
		}
		out.entries[i] = e
	}
	out.recomputeBytes()
	return out
}

// AddRange inserts the row IDs from lo up to hi into b: lo is in the range,
// and hi is not. It costs one step for each entry of b that the range
// touches: the full chunks inside the range become one span.
func (b *RoaringBitmap) AddRange(lo, hi uint64) {
	if lo >= hi {
		return
	}
	hlo, hhi := lo>>16, (hi-1)>>16
	var add []containerEntry
	if hlo == hhi {
		add = appendEntry(add, runEntry(hlo, uint16(lo), uint16(hi-1)))
	} else {
		add = appendEntry(add, runEntry(hlo, uint16(lo), math.MaxUint16))
		if hhi > hlo+1 {
			add = appendEntry(add, containerEntry{high: hlo + 1, n: hhi - hlo - 1})
		}
		add = appendEntry(add, runEntry(hhi, 0, uint16(hi-1)))
	}
	// The entries from i up to j hold the chunks of the range, or touch
	// them, so a span of the range joins them.
	i := sort.Search(len(b.entries), func(i int) bool { return b.entries[i].end() >= hlo })
	j := i + sort.Search(len(b.entries)-i, func(k int) bool { return b.entries[i+k].high > hhi+1 })
	var before int64
	for _, e := range b.entries[i:j] {
		before += e.byteSize()
	}
	merged := orEntries(b.entries[i:j], add)
	var after int64
	for _, e := range merged {
		after += e.byteSize()
	}
	oldCap := cap(b.entries)
	b.entries = slices.Replace(b.entries, i, j, merged...)
	b.bytes += int64(cap(b.entries)-oldCap)*sizeOfContainerEntry + after - before
}

// CloneRange returns a copy of the row IDs of b from lo up to hi, with
// independent backing storage: lo is in the range, and hi is not. It costs
// one step for each entry of b that the range touches.
func (b *RoaringBitmap) CloneRange(lo, hi uint64) *RoaringBitmap {
	out := &RoaringBitmap{}
	if lo >= hi {
		return out
	}
	hlo, hhi := lo>>16, (hi-1)>>16
	i := sort.Search(len(b.entries), func(i int) bool { return b.entries[i].end() > hlo })
	j := i + sort.Search(len(b.entries)-i, func(k int) bool { return b.entries[i+k].high > hhi })
	r := NewRoaring()
	r.AddRange(lo, hi)
	out.setEntries(merge(b.entries[i:j], r.entries, func(x, y part) (container, bool) {
		switch {
		case !x.full && x.c == nil, !y.full && y.c == nil:
			return nil, false
		case x.full && y.full:
			return nil, true
		case x.full:
			return y.c, false
		case y.full:
			return x.c.clone(), false
		default:
			return andContainers(x.c, y.c), false
		}
	}))
	return out
}

// runEntry returns the entry of the chunk high that holds the offsets from
// start up to end, both in the range.
func runEntry(high uint64, start, end uint16) containerEntry {
	return containerEntry{high: high, c: &runContainer{runs: []run16{{start: start, lenMinus1: end - start}}}}
}

// CountRange returns the number of the row IDs of b from lo up to hi: lo is
// in the range, and hi is not. It costs one step for each entry of b that
// the range touches.
func (b *RoaringBitmap) CountRange(lo, hi uint64) uint64 {
	if lo >= hi {
		return 0
	}
	hlo, hhi := lo>>16, (hi-1)>>16
	var total uint64
	for i := sort.Search(len(b.entries), func(i int) bool { return b.entries[i].end() > hlo }); i < len(b.entries) && b.entries[i].high <= hhi; i++ {
		e := b.entries[i]
		if e.c == nil {
			first, last := max(e.high, hlo), min(e.end()-1, hhi)
			// The sum wraps only when the range holds 2^64 row IDs or more,
			// and the subtractions bring it back.
			total += (last - first + 1) << 16
			if first == hlo {
				total -= uint64(uint16(lo))
			}
			if last == hhi {
				total -= math.MaxUint16 - uint64(uint16(hi-1))
			}
			continue
		}
		l, h := uint16(0), uint16(math.MaxUint16)
		if e.high == hlo {
			l = uint16(lo)
		}
		if e.high == hhi {
			h = uint16(hi - 1)
		}
		total += uint64(e.c.rangeCardinality(l, h))
	}
	return total
}

// Ranges returns an ascending iterator over the maximal runs of row IDs of
// b: each is a start, which is in b, and an end, which is not. A run that
// ends at the last row ID has the end 0. The runs join across the chunks.
func (b *RoaringBitmap) Ranges() iter.Seq2[uint64, uint64] {
	return func(yield func(uint64, uint64) bool) {
		var start, end uint64
		open := false
		emit := func(s, e uint64) bool {
			if open && s == end && end != 0 {
				end = e
				return true
			}
			if open && !yield(start, end) {
				return false
			}
			start, end, open = s, e, true
			return true
		}
		for _, e := range b.entries {
			base := e.high << 16
			if e.c == nil {
				if !emit(base, e.end()<<16) {
					return
				}
				continue
			}
			cont := true
			e.c.forEachRun(func(s, l uint16) bool {
				cont = emit(base+uint64(s), base+uint64(s)+uint64(l)+1)
				return cont
			})
			if !cont {
				return
			}
		}
		if open {
			yield(start, end)
		}
	}
}

// AddChunk validates a canonical 4,096-bit disk chunk and unions its row IDs
// into b. chunkID is row_id >> 12.
func (b *RoaringBitmap) AddChunk(chunkID uint64, encoded []byte) error {
	if len(encoded) == 0 {
		return nil
	}
	c, err := DecodeChunk(encoded)
	if err != nil {
		return err
	}
	b.AddDecodedChunk(chunkID, &c)
	return nil
}

// AddDecodedChunk unions all set bits of the decoded 4,096-bit disk chunk c
// (at chunkID = row_id >> 12) into b.
func (b *RoaringBitmap) AddDecodedChunk(chunkID uint64, c *Chunk) {
	card, runs := c.stats()
	if card == 0 {
		return
	}
	high := chunkID >> 4
	subChunk := uint16(chunkID & 0x0f)
	wordOffset := int(subChunk) * ChunkWords
	base := subChunk << ChunkShift

	idx, ok := b.findIndex(high)
	if !ok {
		b.insertEntry(idx, high, chunkToContainer(c, card, runs, wordOffset, base))
		return
	}
	if b.entries[idx].c == nil {
		return
	}
	oldBytes := b.entries[idx].c.byteSize()
	merged := mergeChunkIntoContainer(b.entries[idx].c, c, card, runs, wordOffset, base)
	b.entries[idx].c = merged
	b.bytes += merged.byteSize() - oldBytes
	b.settle(idx)
}

func chunkToContainer(c *Chunk, card, runs, wordOffset int, base uint16) container {
	// If a single 4,096-bit chunk is very run-compressible, store directly as runContainer.
	if 2*runs < card && runs <= MaxRunCount {
		return chunkToRunContainer(c, runs, base)
	}
	// A single 4,096-bit chunk has at most 4,096 bits, which fits in arrayContainer.
	vals := make([]uint16, 0, card)
	for wi, w := range c.words {
		wBase := base + uint16(wi<<6)
		for w != 0 {
			tz := uint16(bits.TrailingZeros64(w))
			vals = append(vals, wBase+tz)
			w &= w - 1
		}
	}
	return &arrayContainer{values: vals}
}

func chunkToRunContainer(c *Chunk, runs int, base uint16) *runContainer {
	out := make([]run16, 0, runs)
	inRun := false
	var start uint16
	for wi, w := range c.words {
		wBase := base + uint16(wi<<6)
		if w == 0 {
			if inRun {
				out = append(out, run16{start: start, lenMinus1: wBase - 1 - start})
				inRun = false
			}
			continue
		}
		if w == ^uint64(0) {
			if !inRun {
				start = wBase
				inRun = true
			}
			continue
		}
		rem := w
		bit := uint16(0)
		for bit < 64 {
			if !inRun {
				tz := uint16(bits.TrailingZeros64(rem))
				if bit+tz >= 64 {
					break
				}
				bit += tz
				rem >>= tz
				start = wBase + bit
				inRun = true
			} else {
				ones := uint16(bits.TrailingZeros64(^rem))
				if bit+ones >= 64 {
					break
				}
				end := wBase + bit + ones - 1
				out = append(out, run16{start: start, lenMinus1: end - start})
				inRun = false
				bit += ones
				rem >>= ones
			}
		}
	}
	if inRun {
		end := base + uint16(ChunkBits-1)
		out = append(out, run16{start: start, lenMinus1: end - start})
	}
	return &runContainer{runs: out}
}

func mergeChunkIntoContainer(existing container, c *Chunk, card, runs, wordOffset int, base uint16) container {
	switch ec := existing.(type) {
	case *bitsetContainer:
		for wi, w := range c.words {
			if w == 0 {
				continue
			}
			before := bits.OnesCount64(ec.words[wordOffset+wi])
			ec.words[wordOffset+wi] |= w
			after := bits.OnesCount64(ec.words[wordOffset+wi])
			ec.card += after - before
		}
		return ec
	default:
		added := chunkToContainer(c, card, runs, wordOffset, base)
		return orContainers(existing, added)
	}
}

// appendEntry appends e to out, which is in the order of the chunks and ends
// before e: a full container becomes a span, and a span joins a span that
// it touches.
func appendEntry(out []containerEntry, e containerEntry) []containerEntry {
	if e.c != nil && isFull(e.c) {
		e.c, e.n = nil, 1
	}
	if n := len(out); e.c == nil && n > 0 && out[n-1].c == nil && out[n-1].end() == e.high {
		out[n-1].n += e.n
		return out
	}
	return append(out, e)
}

// part is what one side of a merge holds over a range of chunks: a
// container of one chunk, the full chunks of a span, or nothing.
type part struct {
	c    container
	full bool
}

// mergeCursor walks the entries of one side of a merge.
type mergeCursor struct {
	entries []containerEntry
	i       int
	// done is the number of chunks of entries[i] that the merge took.
	done uint64
}

// next returns the next chunk that the side holds, or false.
func (m *mergeCursor) next() (uint64, bool) {
	if m.i == len(m.entries) {
		return 0, false
	}
	return m.entries[m.i].high + m.done, true
}

// at returns what the side holds at the chunk at, which is at or before the
// next chunk that it holds, and for how many chunks from at it holds the
// same, at most limit.
func (m *mergeCursor) at(at, limit uint64) (part, uint64) {
	next, ok := m.next()
	switch {
	case !ok:
		return part{}, limit
	case next > at:
		return part{}, min(next-at, limit)
	}
	e := m.entries[m.i]
	if e.c != nil {
		return part{c: e.c}, 1
	}
	return part{full: true}, min(e.n-m.done, limit)
}

// skip takes the n chunks from at, when the side holds at.
func (m *mergeCursor) skip(at, n uint64) {
	if next, ok := m.next(); !ok || next > at {
		return
	}
	m.done += n
	if m.done == m.entries[m.i].end()-m.entries[m.i].high {
		m.i++
		m.done = 0
	}
}

// merge calls fn for each range of chunks from at over which neither a nor b
// changes what it holds, in the order of the chunks, and appends what fn
// returns for them: a container, nil for nothing, or full for a span of the
// n chunks.
func merge(a, b []containerEntry, fn func(x, y part) (c container, full bool)) []containerEntry {
	ca, cb := mergeCursor{entries: a}, mergeCursor{entries: b}
	out := make([]containerEntry, 0, len(a)+len(b))
	for {
		na, oka := ca.next()
		nb, okb := cb.next()
		if !oka && !okb {
			return out
		}
		at := na
		if !oka || (okb && nb < na) {
			at = nb
		}
		x, n := ca.at(at, math.MaxUint64)
		y, ny := cb.at(at, n)
		n = ny
		if x.c != nil || y.c != nil {
			n = 1
		}
		switch c, full := fn(x, y); {
		case full:
			out = appendEntry(out, containerEntry{high: at, n: n})
		case c != nil:
			out = appendEntry(out, containerEntry{high: at, c: c})
		}
		ca.skip(at, n)
		cb.skip(at, n)
	}
}

// orEntries returns the entries of the union of a and b. It can change the
// containers of a, and does not change those of b.
func orEntries(a, b []containerEntry) []containerEntry {
	return merge(a, b, func(x, y part) (container, bool) {
		switch {
		case x.full || y.full:
			return nil, true
		case x.c != nil && y.c != nil:
			return orContainers(x.c, y.c), false
		case x.c != nil:
			return x.c, false
		default:
			return y.c.clone(), false
		}
	})
}

// fullContainer returns a container that holds every offset of its chunk.
func fullContainer() container {
	return &runContainer{runs: []run16{{start: 0, lenMinus1: math.MaxUint16}}}
}

// Or updates b in place to the union b ∪ other. other is not modified.
func (b *RoaringBitmap) Or(other *RoaringBitmap) {
	if other == nil || len(other.entries) == 0 || b == other {
		return
	}
	if len(b.entries) == 0 {
		b.entries = other.Clone().entries
		b.recomputeBytes()
		return
	}
	b.entries = orEntries(b.entries, other.entries)
	b.recomputeBytes()
}

// And updates b in place to the intersection b ∩ other. other is not modified.
func (b *RoaringBitmap) And(other *RoaringBitmap) {
	if b == other {
		return
	}
	if other == nil || len(other.entries) == 0 || len(b.entries) == 0 {
		b.entries = nil
		b.bytes = 0
		return
	}
	b.setEntries(merge(b.entries, other.entries, func(x, y part) (container, bool) {
		switch {
		case !x.full && x.c == nil, !y.full && y.c == nil:
			return nil, false
		case x.full && y.full:
			return nil, true
		case x.full:
			return y.c.clone(), false
		case y.full:
			return x.c, false
		default:
			return andContainers(x.c, y.c), false
		}
	}))
}

// AndNot updates b in place to the set difference b \ other. other is not modified.
func (b *RoaringBitmap) AndNot(other *RoaringBitmap) {
	if other == nil || len(other.entries) == 0 || len(b.entries) == 0 {
		return
	}
	if b == other {
		b.entries = nil
		b.bytes = 0
		return
	}
	b.setEntries(merge(b.entries, other.entries, func(x, y part) (container, bool) {
		switch {
		case !x.full && x.c == nil, y.full:
			return nil, false
		case y.c == nil:
			return x.c, x.full
		case x.full:
			return andNotContainers(fullContainer(), y.c), false
		default:
			return andNotContainers(x.c, y.c), false
		}
	}))
}

// setEntries makes out the entries of b, or no entry when out is empty.
func (b *RoaringBitmap) setEntries(out []containerEntry) {
	if len(out) == 0 {
		b.entries = nil
		b.bytes = 0
		return
	}
	b.entries = slices.Clip(out)
	b.recomputeBytes()
}

// RunOptimize converts each container in b to a runContainer whenever doing so
// strictly reduces its memory footprint, or back to array/bitset when smaller.
func (b *RoaringBitmap) RunOptimize() {
	for i := range b.entries {
		if b.entries[i].c != nil {
			b.entries[i].c = optimizeContainer(b.entries[i].c)
		}
	}
	b.recomputeBytes()
}

// ForEach calls fn for every row ID in b in ascending order until fn returns false.
func (b *RoaringBitmap) ForEach(fn func(rowID uint64) bool) {
	for _, e := range b.entries {
		if e.c == nil {
			for h := e.high; h < e.end(); h++ {
				for low := range uint64(containerBits) {
					if !fn(h<<16 | low) {
						return
					}
				}
			}
			continue
		}
		high := e.high << 16
		cont := true
		e.c.forEach(func(low uint16) bool {
			if !fn(high | uint64(low)) {
				cont = false
				return false
			}
			return true
		})
		if !cont {
			return
		}
	}
}

// ForEachReverse calls fn for every row ID in b in descending order until fn returns false.
func (b *RoaringBitmap) ForEachReverse(fn func(rowID uint64) bool) {
	for i := len(b.entries) - 1; i >= 0; i-- {
		e := b.entries[i]
		if e.c == nil {
			for h := e.end(); h > e.high; h-- {
				for low := uint64(containerBits); low > 0; low-- {
					if !fn((h-1)<<16 | (low - 1)) {
						return
					}
				}
			}
			continue
		}
		high := e.high << 16
		cont := true
		e.c.forEachReverse(func(low uint16) bool {
			if !fn(high | uint64(low)) {
				cont = false
				return false
			}
			return true
		})
		if !cont {
			return
		}
	}
}

// All returns an ascending iterator over every row ID in b.
func (b *RoaringBitmap) All() iter.Seq[uint64] {
	return func(yield func(uint64) bool) {
		b.ForEach(yield)
	}
}

// Backward returns a descending iterator over every row ID in b.
func (b *RoaringBitmap) Backward() iter.Seq[uint64] {
	return func(yield func(uint64) bool) {
		b.ForEachReverse(yield)
	}
}

// The encoding of a RoaringBitmap is no bytes for the empty set. Otherwise
// it is the number of entries, and then, for each entry in the order of the
// chunks, the number of chunks between the end of the entry before it (or
// chunk 0) and its first chunk, a tag, and the body of the tag:
//
//   - roaringTagSpan: the number of its chunks less 1.
//   - roaringTagArray: the number of its offsets less 1, and each offset as 2
//     bytes, little endian, in increasing order.
//   - roaringTagBitmap: the 65,536 bits as 1,024 words of 8 bytes, little
//     endian.
//   - roaringTagRun: the number of its runs less 1, and each run as its first
//     offset and its length less 1, 2 bytes each, little endian, in
//     increasing order, with a gap between two runs.
//
// Each number is an unsigned varint of the fewest bytes. A container has the
// kind of the fewest bytes, as a disk chunk has: 2 for each offset of an
// array of at most 4,096 offsets, 8,192 for a bitmap, and 4 for each run,
// with ties that prefer an array to a run or a bitmap, and a bitmap to a
// run. No container is full, and no two spans touch, so each set has one
// encoding.
const (
	roaringTagArray  byte = 0x01
	roaringTagBitmap byte = 0x02
	roaringTagRun    byte = 0x03
	roaringTagSpan   byte = 0x04
)

// roaringTag returns the kind of the encoding of a container with card
// offsets in runs runs.
func roaringTag(card, runs int) byte {
	tag, size := roaringTagBitmap, roaringBitsetWords*8
	if card <= roaringMaxArrayCard {
		tag, size = roaringTagArray, 2*card
	}
	if 4*runs < size {
		return roaringTagRun
	}
	return tag
}

// Encode returns the canonical encoding of b, or nil for the empty set.
func (b *RoaringBitmap) Encode() []byte {
	if len(b.entries) == 0 {
		return nil
	}
	out := binary.AppendUvarint(nil, uint64(len(b.entries)))
	var prev uint64
	for _, e := range b.entries {
		out = binary.AppendUvarint(out, e.high-prev)
		prev = e.end()
		if e.c == nil {
			out = binary.AppendUvarint(append(out, roaringTagSpan), e.n-1)
			continue
		}
		card := e.c.cardinality()
		runs := e.c.runCount()
		switch roaringTag(card, runs) {
		case roaringTagArray:
			out = binary.AppendUvarint(append(out, roaringTagArray), uint64(card-1))
			e.c.forEach(func(v uint16) bool {
				out = binary.LittleEndian.AppendUint16(out, v)
				return true
			})
		case roaringTagBitmap:
			out = append(out, roaringTagBitmap)
			for _, w := range e.c.toBitset().words {
				out = binary.LittleEndian.AppendUint64(out, w)
			}
		default:
			out = binary.AppendUvarint(append(out, roaringTagRun), uint64(runs-1))
			e.c.forEachRun(func(start, lenMinus1 uint16) bool {
				out = binary.LittleEndian.AppendUint16(binary.LittleEndian.AppendUint16(out, start), lenMinus1)
				return true
			})
		}
	}
	return out
}

// errNotCanonical is in the chain of each error of DecodeRoaring.
var errNotCanonical = errors.New("the bytes are not the canonical encoding of a roaring bitmap")

// roaringReader reads the parts of an encoding. It keeps the first error.
type roaringReader struct {
	rest []byte
	err  error
}

func (r *roaringReader) fail(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf("%w: "+format, append([]any{errNotCanonical}, args...)...)
	}
}

// uvarint reads an unsigned varint of the fewest bytes.
func (r *roaringReader) uvarint(what string) uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.rest)
	if n <= 0 || n != len(binary.AppendUvarint(nil, v)) {
		r.fail("%s is not an unsigned varint of the fewest bytes", what)
		return 0
	}
	r.rest = r.rest[n:]
	return v
}

// bytes reads n bytes. n is at most the length of the rest, or the read
// fails, so a count in the bytes never makes a larger allocation.
func (r *roaringReader) bytes(n uint64, what string) []byte {
	if r.err != nil {
		return nil
	}
	if n > uint64(len(r.rest)) {
		r.fail("%s needs %d bytes, and %d remain", what, n, len(r.rest))
		return nil
	}
	b := r.rest[:n]
	r.rest = r.rest[n:]
	return b
}

// DecodeRoaring reads bytes that Encode made. It fails, with no allocation
// larger than data, when data is not the canonical encoding of a set: a
// varint that is not complete or not minimal, a tag that has no meaning, an
// entry that passes the last chunk, two spans that touch, a container that
// is empty, full, or not of its smallest kind, offsets or runs out of order,
// or bytes after the last entry.
func DecodeRoaring(data []byte) (*RoaringBitmap, error) {
	b := &RoaringBitmap{}
	if len(data) == 0 {
		return b, nil
	}
	r := roaringReader{rest: data}
	count := r.uvarint("the number of entries")
	// Each entry has at least 3 bytes.
	if r.err == nil && (count == 0 || count > uint64(len(r.rest))/3) {
		r.fail("the number of entries %d does not fit in %d bytes", count, len(r.rest))
	}
	if r.err != nil {
		return nil, r.err
	}
	b.entries = make([]containerEntry, 0, count)
	var prev uint64
	for i := range count {
		gap := r.uvarint("the gap before an entry")
		tag := r.bytes(1, "the tag of an entry")
		if r.err != nil {
			return nil, fmt.Errorf("entry %d: %w", i, r.err)
		}
		if gap >= maxChunks-prev {
			return nil, fmt.Errorf("%w: entry %d starts after the last chunk", errNotCanonical, i)
		}
		e := containerEntry{high: prev + gap}
		switch tag[0] {
		case roaringTagSpan:
			n := r.uvarint("the length of a span")
			switch {
			case r.err != nil:
			case n >= maxChunks-e.high:
				r.fail("the span passes the last chunk")
			case i > 0 && gap == 0 && b.entries[i-1].c == nil:
				r.fail("the span touches the span before it")
			}
			e.n = n + 1
		case roaringTagArray, roaringTagBitmap, roaringTagRun:
			e.c = decodeContainer(&r, tag[0])
		default:
			r.fail("the tag %#02x has no meaning", tag[0])
		}
		if r.err != nil {
			return nil, fmt.Errorf("entry %d: %w", i, r.err)
		}
		b.entries = append(b.entries, e)
		prev = e.end()
	}
	if len(r.rest) > 0 {
		return nil, fmt.Errorf("%w: %d bytes follow the last entry", errNotCanonical, len(r.rest))
	}
	b.recomputeBytes()
	return b, nil
}

// decodeContainer reads the body of a container of the kind tag.
func decodeContainer(r *roaringReader, tag byte) container {
	var c container
	switch tag {
	case roaringTagArray:
		cardMinus1 := r.uvarint("the number of offsets of an array")
		if r.err == nil && cardMinus1 >= roaringMaxArrayCard {
			r.fail("an array has too many offsets, more than %d", roaringMaxArrayCard)
		}
		card := cardMinus1 + 1
		raw := r.bytes(2*card, "an array")
		if r.err != nil {
			return nil
		}
		values := make([]uint16, card)
		for k := range values {
			values[k] = binary.LittleEndian.Uint16(raw[2*k:])
			if k > 0 && values[k] <= values[k-1] {
				r.fail("the offsets of an array are not in increasing order")
				return nil
			}
		}
		c = &arrayContainer{values: values}
	case roaringTagBitmap:
		raw := r.bytes(roaringBitsetWords*8, "a bitmap")
		if r.err != nil {
			return nil
		}
		bs := &bitsetContainer{}
		for k := range bs.words {
			bs.words[k] = binary.LittleEndian.Uint64(raw[8*k:])
			bs.card += bits.OnesCount64(bs.words[k])
		}
		c = bs
	default:
		runsMinus1 := r.uvarint("the number of runs")
		// A run container of the smallest kind has fewer than 2,048 runs.
		if r.err == nil && runsMinus1 >= roaringBitsetWords*2-1 {
			r.fail("a run container has too many runs")
		}
		runs := runsMinus1 + 1
		raw := r.bytes(4*runs, "the runs")
		if r.err != nil {
			return nil
		}
		rc := &runContainer{runs: make([]run16, runs)}
		for k := range rc.runs {
			rc.runs[k] = run16{start: binary.LittleEndian.Uint16(raw[4*k:]), lenMinus1: binary.LittleEndian.Uint16(raw[4*k+2:])}
			switch {
			case rc.runs[k].end() > math.MaxUint16:
				r.fail("run %d passes the last offset", k)
			case k > 0 && uint32(rc.runs[k].start) <= rc.runs[k-1].end()+1:
				r.fail("run %d is not after a gap after the run before it", k)
			}
			if r.err != nil {
				return nil
			}
		}
		c = rc
	}
	card := c.cardinality()
	switch {
	case card == 0:
		r.fail("a container is empty")
	case isFull(c):
		r.fail("a full chunk is a container, and not a span")
	case roaringTag(card, c.runCount()) != tag:
		r.fail("a container of %d offsets in %d runs has the tag %#02x, which is not its smallest kind", card, c.runCount(), tag)
	}
	return c
}

// container is one non-empty 65,536-bit container inside a RoaringBitmap.
type container interface {
	add(v uint16) container
	remove(v uint16) container // returns nil if container becomes empty
	contains(v uint16) bool
	cardinality() int
	byteSize() int64
	clone() container
	forEach(fn func(uint16) bool)
	forEachReverse(fn func(uint16) bool)
	toBitset() *bitsetContainer
	// runCount returns the number of maximal runs of offsets.
	runCount() int
	// forEachRun calls fn with the first offset and the length less 1 of
	// each maximal run of offsets, in increasing order, until fn returns
	// false.
	forEachRun(fn func(start, lenMinus1 uint16) bool)
	// rangeCardinality returns the number of offsets from lo up to hi, both
	// in the range.
	rangeCardinality(lo, hi uint16) int
}

// --- arrayContainer ---

type arrayContainer struct {
	values []uint16
}

func (a *arrayContainer) cardinality() int { return len(a.values) }
func (a *arrayContainer) byteSize() int64  { return sizeOfArrayStruct + int64(cap(a.values))*2 }
func (a *arrayContainer) clone() container { return &arrayContainer{values: slices.Clone(a.values)} }

func (a *arrayContainer) contains(v uint16) bool {
	_, ok := slices.BinarySearch(a.values, v)
	return ok
}

func (a *arrayContainer) add(v uint16) container {
	idx, ok := slices.BinarySearch(a.values, v)
	if ok {
		return a
	}
	if len(a.values) >= roaringMaxArrayCard {
		bs := a.toBitset()
		return bs.add(v)
	}
	a.values = slices.Insert(a.values, idx, v)
	return a
}

func (a *arrayContainer) remove(v uint16) container {
	idx, ok := slices.BinarySearch(a.values, v)
	if !ok {
		return a
	}
	a.values = slices.Delete(a.values, idx, idx+1)
	if len(a.values) == 0 {
		return nil
	}
	return a
}

func (a *arrayContainer) forEach(fn func(uint16) bool) {
	for _, v := range a.values {
		if !fn(v) {
			return
		}
	}
}

func (a *arrayContainer) forEachReverse(fn func(uint16) bool) {
	for i := len(a.values) - 1; i >= 0; i-- {
		if !fn(a.values[i]) {
			return
		}
	}
}

func (a *arrayContainer) toBitset() *bitsetContainer {
	bs := &bitsetContainer{card: len(a.values)}
	for _, v := range a.values {
		bs.words[v>>6] |= 1 << (v & 63)
	}
	return bs
}

func (a *arrayContainer) runCount() int { return countArrayRuns(a.values) }

func (a *arrayContainer) forEachRun(fn func(start, lenMinus1 uint16) bool) {
	for i := 0; i < len(a.values); {
		j := i + 1
		for j < len(a.values) && a.values[j] == a.values[j-1]+1 {
			j++
		}
		if !fn(a.values[i], a.values[j-1]-a.values[i]) {
			return
		}
		i = j
	}
}

func (a *arrayContainer) rangeCardinality(lo, hi uint16) int {
	i := sort.Search(len(a.values), func(i int) bool { return a.values[i] >= lo })
	j := sort.Search(len(a.values), func(i int) bool { return a.values[i] > hi })
	return j - i
}

// --- bitsetContainer ---

type bitsetContainer struct {
	words [roaringBitsetWords]uint64
	card  int
}

func (bs *bitsetContainer) cardinality() int { return bs.card }
func (bs *bitsetContainer) byteSize() int64  { return sizeOfBitsetStruct }

func (bs *bitsetContainer) clone() container {
	cp := *bs
	return &cp
}

func (bs *bitsetContainer) contains(v uint16) bool {
	return (bs.words[v>>6] & (1 << (v & 63))) != 0
}

func (bs *bitsetContainer) add(v uint16) container {
	mask := uint64(1) << (v & 63)
	if bs.words[v>>6]&mask == 0 {
		bs.words[v>>6] |= mask
		bs.card++
	}
	return bs
}

func (bs *bitsetContainer) remove(v uint16) container {
	mask := uint64(1) << (v & 63)
	if bs.words[v>>6]&mask == 0 {
		return bs
	}
	bs.words[v>>6] &^= mask
	bs.card--
	if bs.card == 0 {
		return nil
	}
	if bs.card <= roaringMaxArrayCard {
		return bs.toArray()
	}
	return bs
}

func (bs *bitsetContainer) toArray() *arrayContainer {
	vals := make([]uint16, 0, bs.card)
	for wi, w := range bs.words {
		base := uint16(wi << 6)
		for w != 0 {
			tz := uint16(bits.TrailingZeros64(w))
			vals = append(vals, base+tz)
			w &= w - 1
		}
	}
	return &arrayContainer{values: vals}
}

func (bs *bitsetContainer) forEach(fn func(uint16) bool) {
	for wi, w := range bs.words {
		base := uint16(wi << 6)
		for w != 0 {
			tz := uint16(bits.TrailingZeros64(w))
			if !fn(base + tz) {
				return
			}
			w &= w - 1
		}
	}
}

func (bs *bitsetContainer) forEachReverse(fn func(uint16) bool) {
	for wi := roaringBitsetWords - 1; wi >= 0; wi-- {
		w := bs.words[wi]
		base := uint16(wi << 6)
		for w != 0 {
			bit := uint16(63 - bits.LeadingZeros64(w))
			if !fn(base + bit) {
				return
			}
			w &^= uint64(1) << bit
		}
	}
}

func (bs *bitsetContainer) toBitset() *bitsetContainer {
	cp := *bs
	return &cp
}

func (bs *bitsetContainer) runCount() int {
	runs := 0
	var prev uint64
	for _, w := range bs.words {
		if w != 0 {
			starts := w &^ ((w << 1) | prev)
			runs += bits.OnesCount64(starts)
		}
		prev = w >> 63
	}
	return runs
}

func (bs *bitsetContainer) toRun(runs int) *runContainer {
	out := make([]run16, 0, runs)
	inRun := false
	var start uint16
	for wi, w := range bs.words {
		base := uint16(wi << 6)
		if w == 0 {
			if inRun {
				out = append(out, run16{start: start, lenMinus1: base - 1 - start})
				inRun = false
			}
			continue
		}
		if w == ^uint64(0) {
			if !inRun {
				start = base
				inRun = true
			}
			continue
		}
		rem := w
		bit := uint16(0)
		for bit < 64 {
			if !inRun {
				tz := uint16(bits.TrailingZeros64(rem))
				if bit+tz >= 64 {
					break
				}
				bit += tz
				rem >>= tz
				start = base + bit
				inRun = true
			} else {
				ones := uint16(bits.TrailingZeros64(^rem))
				if bit+ones >= 64 {
					break
				}
				end := base + bit + ones - 1
				out = append(out, run16{start: start, lenMinus1: end - start})
				inRun = false
				bit += ones
				rem >>= ones
			}
		}
	}
	if inRun {
		out = append(out, run16{start: start, lenMinus1: 65535 - start})
	}
	return &runContainer{runs: out}
}

func (bs *bitsetContainer) forEachRun(fn func(start, lenMinus1 uint16) bool) {
	bs.toRun(bs.runCount()).forEachRun(fn)
}

func (bs *bitsetContainer) rangeCardinality(lo, hi uint16) int {
	wLo, wHi := lo>>6, hi>>6
	loMask := ^uint64(0) << (lo & 63)
	hiMask := ^uint64(0) >> (63 - (hi & 63))
	if wLo == wHi {
		return bits.OnesCount64(bs.words[wLo] & loMask & hiMask)
	}
	n := bits.OnesCount64(bs.words[wLo]&loMask) + bits.OnesCount64(bs.words[wHi]&hiMask)
	for w := wLo + 1; w < wHi; w++ {
		n += bits.OnesCount64(bs.words[w])
	}
	return n
}

// --- runContainer ---

type run16 struct {
	start     uint16
	lenMinus1 uint16
}

func (r run16) end() uint32 { return uint32(r.start) + uint32(r.lenMinus1) }

type runContainer struct {
	runs []run16
}

func (rc *runContainer) cardinality() int {
	n := 0
	for _, r := range rc.runs {
		n += int(r.lenMinus1) + 1
	}
	return n
}

func (rc *runContainer) byteSize() int64  { return sizeOfRunStruct + int64(cap(rc.runs))*sizeOfRun16 }
func (rc *runContainer) clone() container { return &runContainer{runs: slices.Clone(rc.runs)} }

func (rc *runContainer) contains(v uint16) bool {
	// Find first run whose end >= v.
	idx := sort.Search(len(rc.runs), func(i int) bool { return rc.runs[i].end() >= uint32(v) })
	return idx < len(rc.runs) && rc.runs[idx].start <= v
}

func (rc *runContainer) add(v uint16) container {
	v32 := uint32(v)
	idx := sort.Search(len(rc.runs), func(i int) bool { return rc.runs[i].end() >= v32 })
	if idx < len(rc.runs) && uint32(rc.runs[idx].start) <= v32 {
		return rc
	}
	mergeLeft := idx > 0 && rc.runs[idx-1].end()+1 == v32
	mergeRight := idx < len(rc.runs) && uint32(rc.runs[idx].start) == v32+1
	switch {
	case mergeLeft && mergeRight:
		newEnd := rc.runs[idx].end()
		rc.runs[idx-1].lenMinus1 = uint16(newEnd - uint32(rc.runs[idx-1].start))
		rc.runs = slices.Delete(rc.runs, idx, idx+1)
	case mergeLeft:
		rc.runs[idx-1].lenMinus1++
	case mergeRight:
		rc.runs[idx].start--
		rc.runs[idx].lenMinus1++
	default:
		rc.runs = slices.Insert(rc.runs, idx, run16{start: v, lenMinus1: 0})
	}
	return rc
}

func (rc *runContainer) remove(v uint16) container {
	v32 := uint32(v)
	idx := sort.Search(len(rc.runs), func(i int) bool { return rc.runs[i].end() >= v32 })
	if idx >= len(rc.runs) || uint32(rc.runs[idx].start) > v32 {
		return rc
	}
	r := rc.runs[idx]
	start := uint32(r.start)
	end := r.end()
	switch {
	case start == end:
		rc.runs = slices.Delete(rc.runs, idx, idx+1)
		if len(rc.runs) == 0 {
			return nil
		}
	case v32 == start:
		rc.runs[idx] = run16{start: uint16(start + 1), lenMinus1: uint16(end - (start + 1))}
	case v32 == end:
		rc.runs[idx].lenMinus1--
	default:
		left := run16{start: r.start, lenMinus1: uint16(v32 - 1 - start)}
		right := run16{start: uint16(v32 + 1), lenMinus1: uint16(end - (v32 + 1))}
		rc.runs[idx] = left
		rc.runs = slices.Insert(rc.runs, idx+1, right)
	}
	return rc
}

func (rc *runContainer) forEach(fn func(uint16) bool) {
	for _, r := range rc.runs {
		start := uint32(r.start)
		end := r.end()
		for v := start; v <= end; v++ {
			if !fn(uint16(v)) {
				return
			}
		}
	}
}

func (rc *runContainer) forEachReverse(fn func(uint16) bool) {
	for i := len(rc.runs) - 1; i >= 0; i-- {
		r := rc.runs[i]
		start := uint32(r.start)
		end := r.end()
		for v := int32(end); v >= int32(start); v-- {
			if !fn(uint16(v)) {
				return
			}
		}
	}
}

func (rc *runContainer) toBitset() *bitsetContainer {
	bs := &bitsetContainer{}
	for _, r := range rc.runs {
		end := uint16(r.end())
		setBitRange(bs.words[:], r.start, end)
		bs.card += int(r.lenMinus1) + 1
	}
	return bs
}

func (rc *runContainer) runCount() int { return len(rc.runs) }

func (rc *runContainer) forEachRun(fn func(start, lenMinus1 uint16) bool) {
	for _, r := range rc.runs {
		if !fn(r.start, r.lenMinus1) {
			return
		}
	}
}

func (rc *runContainer) rangeCardinality(lo, hi uint16) int {
	n := 0
	for _, r := range rc.runs {
		s, e := max(uint32(r.start), uint32(lo)), min(r.end(), uint32(hi))
		if s <= e {
			n += int(e-s) + 1
		}
	}
	return n
}

// --- container set operations ---

func optimizeContainer(c container) container {
	switch x := c.(type) {
	case *arrayContainer:
		runs := countArrayRuns(x.values)
		if int64(runs)*sizeOfRun16 < int64(len(x.values))*2 {
			return arrayToRun(x.values, runs)
		}
		x.values = slices.Clip(x.values)
		return x
	case *bitsetContainer:
		runs := x.runCount()
		if int64(runs)*sizeOfRun16+sizeOfRunStruct < sizeOfBitsetStruct {
			return x.toRun(runs)
		}
		return x
	case *runContainer:
		card := x.cardinality()
		runBytes := sizeOfRunStruct + int64(len(x.runs))*sizeOfRun16
		if card <= roaringMaxArrayCard {
			arrBytes := sizeOfArrayStruct + int64(card)*2
			if arrBytes < runBytes {
				vals := make([]uint16, 0, card)
				x.forEach(func(v uint16) bool {
					vals = append(vals, v)
					return true
				})
				return &arrayContainer{values: vals}
			}
		} else if sizeOfBitsetStruct < runBytes {
			return x.toBitset()
		}
		x.runs = slices.Clip(x.runs)
		return x
	default:
		return c
	}
}

func countArrayRuns(vals []uint16) int {
	if len(vals) == 0 {
		return 0
	}
	runs := 1
	for i := 1; i < len(vals); i++ {
		if vals[i] > vals[i-1]+1 {
			runs++
		}
	}
	return runs
}

func arrayToRun(vals []uint16, runs int) *runContainer {
	out := make([]run16, 0, runs)
	start := vals[0]
	prev := vals[0]
	for i := 1; i < len(vals); i++ {
		if vals[i] == prev+1 {
			prev = vals[i]
			continue
		}
		out = append(out, run16{start: start, lenMinus1: prev - start})
		start = vals[i]
		prev = vals[i]
	}
	out = append(out, run16{start: start, lenMinus1: prev - start})
	return &runContainer{runs: out}
}

func orContainers(a, b container) container {
	switch x := a.(type) {
	case *arrayContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return orArrayArray(x, y)
		case *bitsetContainer:
			return orBitsetArray(y.toBitset(), x)
		case *runContainer:
			return orRunArray(y, x)
		}
	case *bitsetContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return orBitsetArray(x, y)
		case *bitsetContainer:
			return orBitsetBitset(x, y)
		case *runContainer:
			return orBitsetRun(x, y)
		}
	case *runContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return orRunArray(x, y)
		case *bitsetContainer:
			return orBitsetRun(y.toBitset(), x)
		case *runContainer:
			return orRunRun(x, y)
		}
	}
	panic("unreachable container pair")
}

func andContainers(a, b container) container {
	switch x := a.(type) {
	case *arrayContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return andArrayArray(x, y)
		case *bitsetContainer:
			return andArrayBitset(x, y)
		case *runContainer:
			return andArrayRun(x, y)
		}
	case *bitsetContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return andArrayBitset(y, x)
		case *bitsetContainer:
			return andBitsetBitset(x, y)
		case *runContainer:
			return andBitsetRun(x, y)
		}
	case *runContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return andArrayRun(y, x)
		case *bitsetContainer:
			return andBitsetRun(y, x)
		case *runContainer:
			return andRunRun(x, y)
		}
	}
	panic("unreachable container pair")
}

func andNotContainers(a, b container) container {
	switch x := a.(type) {
	case *arrayContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return andNotArrayArray(x, y)
		case *bitsetContainer:
			return andNotArrayBitset(x, y)
		case *runContainer:
			return andNotArrayRun(x, y)
		}
	case *bitsetContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return andNotBitsetArray(x, y)
		case *bitsetContainer:
			return andNotBitsetBitset(x, y)
		case *runContainer:
			return andNotBitsetRun(x, y)
		}
	case *runContainer:
		switch y := b.(type) {
		case *arrayContainer:
			return andNotRunArray(x, y)
		case *bitsetContainer:
			return andNotBitsetBitset(x.toBitset(), y)
		case *runContainer:
			return andNotRunRun(x, y)
		}
	}
	panic("unreachable container pair")
}

func orArrayArray(a, b *arrayContainer) container {
	if len(a.values)+len(b.values) > roaringMaxArrayCard {
		bs := a.toBitset()
		return orBitsetArray(bs, b)
	}
	out := make([]uint16, 0, len(a.values)+len(b.values))
	i, j := 0, 0
	for i < len(a.values) && j < len(b.values) {
		av, bv := a.values[i], b.values[j]
		switch {
		case av < bv:
			out = append(out, av)
			i++
		case bv < av:
			out = append(out, bv)
			j++
		default:
			out = append(out, av)
			i++
			j++
		}
	}
	out = append(out, a.values[i:]...)
	out = append(out, b.values[j:]...)
	return &arrayContainer{values: slices.Clip(out)}
}

func orBitsetArray(bs *bitsetContainer, a *arrayContainer) container {
	for _, v := range a.values {
		mask := uint64(1) << (v & 63)
		if bs.words[v>>6]&mask == 0 {
			bs.words[v>>6] |= mask
			bs.card++
		}
	}
	return bs
}

func orBitsetBitset(a, b *bitsetContainer) container {
	card := 0
	for i := range roaringBitsetWords {
		w := a.words[i] | b.words[i]
		a.words[i] = w
		card += bits.OnesCount64(w)
	}
	a.card = card
	return a
}

func orBitsetRun(bs *bitsetContainer, rc *runContainer) container {
	for _, r := range rc.runs {
		setBitRange(bs.words[:], r.start, uint16(r.end()))
	}
	card := 0
	for _, w := range bs.words {
		card += bits.OnesCount64(w)
	}
	bs.card = card
	return bs
}

func orRunArray(rc *runContainer, a *arrayContainer) container {
	out := rc.clone().(*runContainer)
	for _, v := range a.values {
		out.add(v)
	}
	return optimizeContainer(out)
}

func orRunRun(a, b *runContainer) container {
	out := make([]run16, 0, len(a.runs)+len(b.runs))
	push := func(r run16) {
		if len(out) == 0 {
			out = append(out, r)
			return
		}
		last := &out[len(out)-1]
		if uint32(r.start) <= last.end()+1 {
			newEnd := max(last.end(), r.end())
			last.lenMinus1 = uint16(newEnd - uint32(last.start))
			return
		}
		out = append(out, r)
	}
	i, j := 0, 0
	for i < len(a.runs) && j < len(b.runs) {
		if a.runs[i].start <= b.runs[j].start {
			push(a.runs[i])
			i++
		} else {
			push(b.runs[j])
			j++
		}
	}
	for ; i < len(a.runs); i++ {
		push(a.runs[i])
	}
	for ; j < len(b.runs); j++ {
		push(b.runs[j])
	}
	return &runContainer{runs: slices.Clip(out)}
}

func andArrayArray(a, b *arrayContainer) container {
	out := make([]uint16, 0, min(len(a.values), len(b.values)))
	i, j := 0, 0
	for i < len(a.values) && j < len(b.values) {
		av, bv := a.values[i], b.values[j]
		switch {
		case av < bv:
			i++
		case bv < av:
			j++
		default:
			out = append(out, av)
			i++
			j++
		}
	}
	if len(out) == 0 {
		return nil
	}
	return &arrayContainer{values: slices.Clip(out)}
}

func andArrayBitset(a *arrayContainer, bs *bitsetContainer) container {
	out := make([]uint16, 0, len(a.values))
	for _, v := range a.values {
		if bs.contains(v) {
			out = append(out, v)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return &arrayContainer{values: slices.Clip(out)}
}

func andArrayRun(a *arrayContainer, rc *runContainer) container {
	out := make([]uint16, 0, len(a.values))
	j := 0
	for _, v := range a.values {
		v32 := uint32(v)
		for j < len(rc.runs) && rc.runs[j].end() < v32 {
			j++
		}
		if j >= len(rc.runs) {
			break
		}
		if uint32(rc.runs[j].start) <= v32 {
			out = append(out, v)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return &arrayContainer{values: slices.Clip(out)}
}

func andBitsetBitset(a, b *bitsetContainer) container {
	out := &bitsetContainer{}
	card := 0
	for i := range roaringBitsetWords {
		w := a.words[i] & b.words[i]
		out.words[i] = w
		card += bits.OnesCount64(w)
	}
	if card == 0 {
		return nil
	}
	out.card = card
	if card <= roaringMaxArrayCard {
		return out.toArray()
	}
	return out
}

func andBitsetRun(bs *bitsetContainer, rc *runContainer) container {
	out := &bitsetContainer{}
	card := 0
	for _, r := range rc.runs {
		start := r.start
		end := uint16(r.end())
		wStart := start >> 6
		wEnd := end >> 6
		loMask := ^uint64(0) << (start & 63)
		hiMask := ^uint64(0) >> (63 - (end & 63))
		if wStart == wEnd {
			w := bs.words[wStart] & (loMask & hiMask)
			before := bits.OnesCount64(out.words[wStart])
			out.words[wStart] |= w
			card += bits.OnesCount64(out.words[wStart]) - before
			continue
		}
		for wi := wStart; wi <= wEnd; wi++ {
			mask := ^uint64(0)
			switch wi {
			case wStart:
				mask = loMask
			case wEnd:
				mask = hiMask
			}
			before := bits.OnesCount64(out.words[wi])
			out.words[wi] |= bs.words[wi] & mask
			card += bits.OnesCount64(out.words[wi]) - before
		}
	}
	if card == 0 {
		return nil
	}
	out.card = card
	if card <= roaringMaxArrayCard {
		return out.toArray()
	}
	return out
}

func andRunRun(a, b *runContainer) container {
	var out []run16
	i, j := 0, 0
	for i < len(a.runs) && j < len(b.runs) {
		as, ae := uint32(a.runs[i].start), a.runs[i].end()
		bs, be := uint32(b.runs[j].start), b.runs[j].end()
		lo := max(as, bs)
		hi := min(ae, be)
		if lo <= hi {
			out = append(out, run16{start: uint16(lo), lenMinus1: uint16(hi - lo)})
		}
		if ae < be {
			i++
		} else {
			j++
		}
	}
	if len(out) == 0 {
		return nil
	}
	return optimizeContainer(&runContainer{runs: slices.Clip(out)})
}

func andNotArrayArray(a, b *arrayContainer) container {
	out := make([]uint16, 0, len(a.values))
	i, j := 0, 0
	for i < len(a.values) && j < len(b.values) {
		av, bv := a.values[i], b.values[j]
		switch {
		case av < bv:
			out = append(out, av)
			i++
		case bv < av:
			j++
		default:
			i++
			j++
		}
	}
	out = append(out, a.values[i:]...)
	if len(out) == 0 {
		return nil
	}
	return &arrayContainer{values: slices.Clip(out)}
}

func andNotArrayBitset(a *arrayContainer, bs *bitsetContainer) container {
	out := make([]uint16, 0, len(a.values))
	for _, v := range a.values {
		if !bs.contains(v) {
			out = append(out, v)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return &arrayContainer{values: slices.Clip(out)}
}

func andNotArrayRun(a *arrayContainer, rc *runContainer) container {
	out := make([]uint16, 0, len(a.values))
	j := 0
	for _, v := range a.values {
		v32 := uint32(v)
		for j < len(rc.runs) && rc.runs[j].end() < v32 {
			j++
		}
		if j < len(rc.runs) && uint32(rc.runs[j].start) <= v32 {
			continue
		}
		out = append(out, v)
	}
	if len(out) == 0 {
		return nil
	}
	return &arrayContainer{values: slices.Clip(out)}
}

func andNotBitsetArray(bs *bitsetContainer, a *arrayContainer) container {
	out := bs.toBitset()
	for _, v := range a.values {
		mask := uint64(1) << (v & 63)
		if out.words[v>>6]&mask != 0 {
			out.words[v>>6] &^= mask
			out.card--
		}
	}
	if out.card == 0 {
		return nil
	}
	if out.card <= roaringMaxArrayCard {
		return out.toArray()
	}
	return out
}

func andNotBitsetBitset(a, b *bitsetContainer) container {
	out := &bitsetContainer{}
	card := 0
	for i := range roaringBitsetWords {
		w := a.words[i] &^ b.words[i]
		out.words[i] = w
		card += bits.OnesCount64(w)
	}
	if card == 0 {
		return nil
	}
	out.card = card
	if card <= roaringMaxArrayCard {
		return out.toArray()
	}
	return out
}

func andNotBitsetRun(bs *bitsetContainer, rc *runContainer) container {
	out := bs.toBitset()
	for _, r := range rc.runs {
		start := r.start
		end := uint16(r.end())
		wStart := start >> 6
		wEnd := end >> 6
		loMask := ^uint64(0) << (start & 63)
		hiMask := ^uint64(0) >> (63 - (end & 63))
		if wStart == wEnd {
			out.words[wStart] &^= loMask & hiMask
			continue
		}
		out.words[wStart] &^= loMask
		for wi := wStart + 1; wi < wEnd; wi++ {
			out.words[wi] = 0
		}
		out.words[wEnd] &^= hiMask
	}
	card := 0
	for _, w := range out.words {
		card += bits.OnesCount64(w)
	}
	if card == 0 {
		return nil
	}
	out.card = card
	if card <= roaringMaxArrayCard {
		return out.toArray()
	}
	return out
}

func andNotRunArray(rc *runContainer, a *arrayContainer) container {
	cur := rc.clone()
	for _, v := range a.values {
		cur = cur.remove(v)
		if cur == nil {
			return nil
		}
	}
	return optimizeContainer(cur)
}

func andNotRunRun(a, b *runContainer) container {
	var out []run16
	j := 0
	for _, ar := range a.runs {
		curStart := uint32(ar.start)
		aEnd := ar.end()
		for j < len(b.runs) && b.runs[j].end() < curStart {
			j++
		}
		for k := j; k < len(b.runs) && uint32(b.runs[k].start) <= aEnd; k++ {
			bs, be := uint32(b.runs[k].start), b.runs[k].end()
			if bs > curStart {
				out = append(out, run16{start: uint16(curStart), lenMinus1: uint16(bs - 1 - curStart)})
			}
			if be >= aEnd {
				curStart = aEnd + 1
				break
			}
			curStart = be + 1
		}
		if curStart <= aEnd {
			out = append(out, run16{start: uint16(curStart), lenMinus1: uint16(aEnd - curStart)})
		}
	}
	if len(out) == 0 {
		return nil
	}
	return optimizeContainer(&runContainer{runs: slices.Clip(out)})
}
