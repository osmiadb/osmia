package bitmap

import (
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

// Minimum returns the smallest row ID of b, and false when b is empty.
func (b *RoaringBitmap) Minimum() (uint64, bool) {
	if len(b.entries) == 0 {
		return 0, false
	}
	e := b.entries[0]
	if e.c == nil {
		return e.high << 16, true
	}
	var low uint16
	e.c.forEach(func(v uint16) bool {
		low = v
		return false
	})
	return e.high<<16 | uint64(low), true
}

// Maximum returns the largest row ID of b, and false when b is empty.
func (b *RoaringBitmap) Maximum() (uint64, bool) {
	if len(b.entries) == 0 {
		return 0, false
	}
	e := b.entries[len(b.entries)-1]
	if e.c == nil {
		return e.end()<<16 - 1, true
	}
	var low uint16
	e.c.forEachReverse(func(v uint16) bool {
		low = v
		return false
	})
	return e.high<<16 | uint64(low), true
}

// HasAnyInRange reports whether b holds a row ID from lo up to hi, both in
// the range. It looks at no more than the entries of the chunks of lo and
// hi: an entry of a chunk between them is not empty.
func (b *RoaringBitmap) HasAnyInRange(lo, hi uint64) bool {
	if lo > hi {
		return false
	}
	hlo, hhi := lo>>16, hi>>16
	i := sort.Search(len(b.entries), func(i int) bool { return b.entries[i].end() > hlo })
	for ; i < len(b.entries) && b.entries[i].high <= hhi; i++ {
		e := b.entries[i]
		if e.c == nil {
			return true
		}
		l, h := uint16(0), uint16(math.MaxUint16)
		if e.high == hlo {
			l = uint16(lo)
		}
		if e.high == hhi {
			h = uint16(hi)
		}
		if e.c.rangeCardinality(l, h) > 0 {
			return true
		}
	}
	return false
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

// ForEachChunkSpan calls fn for each entry in b in ascending chunk order.
// Partial containers yield (high, high+1); full-chunk spans yield
// (high, high+n). Iteration stops when fn returns false.
func (b *RoaringBitmap) ForEachChunkSpan(fn func(startHigh, endHigh uint64) bool) {
	if b == nil {
		return
	}
	for _, e := range b.entries {
		if !fn(e.high, e.end()) {
			return
		}
	}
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
