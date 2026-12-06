package bitmap

import (
	"iter"
	"math/bits"
	"slices"
	"sort"
	"unsafe"
)

const (
	roaringMaxArrayCard = 4096
	roaringBitsetWords  = 1024 // 65,536 bits = 1024 * 64 bits = 8,192 bytes
)

var (
	sizeOfContainerEntry = int64(unsafe.Sizeof(containerEntry{}))
	sizeOfArrayStruct    = int64(unsafe.Sizeof(arrayContainer{}))
	sizeOfBitsetStruct   = int64(unsafe.Sizeof(bitsetContainer{}))
	sizeOfRunStruct      = int64(unsafe.Sizeof(runContainer{}))
	sizeOfRun16          = int64(unsafe.Sizeof(run16{}))
)

// RoaringBitmap is an in-memory 65,536-bit container Roaring bitmap over
// 64-bit row IDs (high = row_id >> 16, low = uint16(row_id & 0xffff)).
// The zero value is an empty RoaringBitmap ready for use.
type RoaringBitmap struct {
	entries []containerEntry
	bytes   int64
}

type containerEntry struct {
	high uint64
	c    container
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
		total += uint64(e.c.cardinality())
	}
	return total
}

func (b *RoaringBitmap) recomputeBytes() {
	n := int64(cap(b.entries)) * sizeOfContainerEntry
	for _, e := range b.entries {
		n += e.c.byteSize()
	}
	b.bytes = n
}

func (b *RoaringBitmap) findIndex(high uint64) (int, bool) {
	n := len(b.entries)
	if n == 0 {
		return 0, false
	}
	// Fast path for monotonic append order (forward KV scan).
	last := b.entries[n-1].high
	if high > last {
		return n, false
	}
	if high == last {
		return n - 1, true
	}
	idx := sort.Search(n, func(i int) bool { return b.entries[i].high >= high })
	return idx, idx < n && b.entries[idx].high == high
}

func (b *RoaringBitmap) insertEntry(idx int, high uint64, c container) {
	oldCap := cap(b.entries)
	b.entries = slices.Insert(b.entries, idx, containerEntry{high: high, c: c})
	b.bytes += int64(cap(b.entries)-oldCap)*sizeOfContainerEntry + c.byteSize()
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
	oldBytes := b.entries[idx].c.byteSize()
	c := b.entries[idx].c.add(low)
	b.entries[idx].c = c
	b.bytes += c.byteSize() - oldBytes
}

// Remove deletes rowID from b if present.
func (b *RoaringBitmap) Remove(rowID uint64) {
	high := rowID >> 16
	low := uint16(rowID)
	idx, ok := b.findIndex(high)
	if !ok {
		return
	}
	oldBytes := b.entries[idx].c.byteSize()
	c := b.entries[idx].c.remove(low)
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
	return b.entries[idx].c.contains(uint16(rowID))
}

// Clone returns a deep copy of b with independent backing storage.
func (b *RoaringBitmap) Clone() *RoaringBitmap {
	if b == nil || len(b.entries) == 0 {
		return &RoaringBitmap{}
	}
	out := &RoaringBitmap{entries: make([]containerEntry, len(b.entries))}
	for i, e := range b.entries {
		out.entries[i] = containerEntry{high: e.high, c: e.c.clone()}
	}
	out.recomputeBytes()
	return out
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
	oldBytes := b.entries[idx].c.byteSize()
	merged := mergeChunkIntoContainer(b.entries[idx].c, c, card, runs, wordOffset, base)
	b.entries[idx].c = merged
	b.bytes += merged.byteSize() - oldBytes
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

// Or updates b in place to the union b ∪ other. other is not modified.
func (b *RoaringBitmap) Or(other *RoaringBitmap) {
	if other == nil || len(other.entries) == 0 || b == other {
		return
	}
	if len(b.entries) == 0 {
		b.entries = make([]containerEntry, len(other.entries))
		for i, e := range other.entries {
			b.entries[i] = containerEntry{high: e.high, c: e.c.clone()}
		}
		b.recomputeBytes()
		return
	}
	out := make([]containerEntry, 0, len(b.entries)+len(other.entries))
	i, j := 0, 0
	for i < len(b.entries) && j < len(other.entries) {
		ah, bh := b.entries[i].high, other.entries[j].high
		switch {
		case ah < bh:
			out = append(out, b.entries[i])
			i++
		case bh < ah:
			out = append(out, containerEntry{high: bh, c: other.entries[j].c.clone()})
			j++
		default:
			out = append(out, containerEntry{high: ah, c: orContainers(b.entries[i].c, other.entries[j].c)})
			i++
			j++
		}
	}
	for ; i < len(b.entries); i++ {
		out = append(out, b.entries[i])
	}
	for ; j < len(other.entries); j++ {
		out = append(out, containerEntry{high: other.entries[j].high, c: other.entries[j].c.clone()})
	}
	b.entries = out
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
	out := b.entries[:0]
	i, j := 0, 0
	for i < len(b.entries) && j < len(other.entries) {
		ah, bh := b.entries[i].high, other.entries[j].high
		switch {
		case ah < bh:
			i++
		case bh < ah:
			j++
		default:
			if c := andContainers(b.entries[i].c, other.entries[j].c); c != nil {
				out = append(out, containerEntry{high: ah, c: c})
			}
			i++
			j++
		}
	}
	if len(out) == 0 {
		b.entries = nil
		b.bytes = 0
		return
	}
	clear(b.entries[len(out):])
	b.entries = slices.Clip(out)
	b.recomputeBytes()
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
	out := b.entries[:0]
	i, j := 0, 0
	for i < len(b.entries) && j < len(other.entries) {
		ah, bh := b.entries[i].high, other.entries[j].high
		switch {
		case ah < bh:
			out = append(out, b.entries[i])
			i++
		case bh < ah:
			j++
		default:
			if c := andNotContainers(b.entries[i].c, other.entries[j].c); c != nil {
				out = append(out, containerEntry{high: ah, c: c})
			}
			i++
			j++
		}
	}
	for ; i < len(b.entries); i++ {
		out = append(out, b.entries[i])
	}
	if len(out) == 0 {
		b.entries = nil
		b.bytes = 0
		return
	}
	clear(b.entries[len(out):])
	b.entries = slices.Clip(out)
	b.recomputeBytes()
}

// RunOptimize converts each container in b to a runContainer whenever doing so
// strictly reduces its memory footprint, or back to array/bitset when smaller.
func (b *RoaringBitmap) RunOptimize() {
	for i := range b.entries {
		b.entries[i].c = optimizeContainer(b.entries[i].c)
	}
	b.recomputeBytes()
}

// ForEach calls fn for every row ID in b in ascending order until fn returns false.
func (b *RoaringBitmap) ForEach(fn func(rowID uint64) bool) {
	for _, e := range b.entries {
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
