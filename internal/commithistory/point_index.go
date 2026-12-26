package commithistory

import (
	"bytes"
	"fmt"
	"math"
	"sort"
	"unsafe"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

const (
	arenaChunkShift = 16
	arenaChunkSize  = 1 << arenaChunkShift
	arenaChunkMask  = arenaChunkSize - 1
	arenaInitCap    = 256
	maxPointKeyLen  = arenaChunkSize - 2

	pointOrder    = 128
	pointMaxItems = pointOrder - 1
	pointMinItems = pointOrder/2 - 1

	sliceHeaderBytes = int64(unsafe.Sizeof([]byte{}))
	pointNodeBytes   = int64(unsafe.Sizeof(pointNode{}))
	pointPtrBytes    = int64(unsafe.Sizeof((*pointNode)(nil)))
)

// chunkedArena stores copied point-key bytes in contiguous chunks without
// per-key heap allocations. Callers must not retain returned slices across
// subsequent alloc calls while chunks[0] is still below arenaChunkSize, so
// growing chunks[0] never pins old buffers in the GC heap. Offsets fit in
// uint32 up to 4 GiB per segment.
type chunkedArena struct {
	chunks    [][]byte
	heapBytes int64
}

// spanArena is an append-only byte arena for non-point range bounds whose
// slices are retained directly inside keyrange.Tree and pending segments.
type spanArena struct {
	chunks     [][]byte
	extraBytes int64
	heapBytes  int64
}

func (a *spanArena) cloneOptional(b []byte) []byte {
	if b == nil {
		return nil
	}
	if len(b) == 0 {
		return []byte{}
	}
	n := len(b)
	if n > arenaChunkSize {
		out := bytes.Clone(b)
		a.extraBytes += int64(len(out))
		a.heapBytes += int64(len(out))
		return out
	}
	if len(a.chunks) == 0 || len(a.chunks[len(a.chunks)-1])+n > cap(a.chunks[len(a.chunks)-1]) {
		oldHdr := int64(cap(a.chunks)) * sliceHeaderBytes
		prevCap := 0
		if len(a.chunks) > 0 {
			prevCap = cap(a.chunks[len(a.chunks)-1])
		}
		capN := nextSpanChunkCap(prevCap, n)
		buf := make([]byte, n, capN)
		copy(buf, b)
		a.chunks = append(a.chunks, buf)
		newHdr := int64(cap(a.chunks)) * sliceHeaderBytes
		a.heapBytes += (newHdr - oldHdr) + int64(capN)
		return buf
	}
	last := len(a.chunks) - 1
	pos := len(a.chunks[last])
	buf := a.chunks[last][:pos+n]
	copy(buf[pos:], b)
	a.chunks[last] = buf
	return buf[pos : pos+n]
}

var spanChunkCaps = [...]int{arenaInitCap, 1024, 4096, 16384, 32768, arenaChunkSize}

func nextChunk0Cap(need int) int {
	for _, c := range spanChunkCaps {
		if need <= c {
			return c
		}
	}
	return arenaChunkSize
}

func nextSpanChunkCap(prevCap, need int) int {
	for _, c := range spanChunkCaps {
		if c > prevCap && c >= need {
			return c
		}
	}
	return arenaChunkSize
}

func (a *chunkedArena) canAlloc(n int) bool {
	if n == 0 {
		return true
	}
	if n > arenaChunkSize {
		return false
	}
	if len(a.chunks) == 0 {
		return true
	}
	last := len(a.chunks) - 1
	pos := len(a.chunks[last])
	if pos+n <= arenaChunkSize {
		return (uint64(last)<<arenaChunkShift)+uint64(pos+n) <= math.MaxUint32
	}
	nextBase := uint64(len(a.chunks)) << arenaChunkShift
	return nextBase+uint64(n) <= math.MaxUint32
}

// alloc copies b into a and returns its starting byte offset. Callers must
// ensure canAlloc(len(b)) holds.
func (a *chunkedArena) alloc(b []byte) uint32 {
	n := len(b)
	if n == 0 {
		return 0
	}
	if len(a.chunks) == 0 {
		cap0 := nextChunk0Cap(n)
		buf := make([]byte, n, cap0)
		copy(buf, b)
		a.chunks = [][]byte{buf}
		a.heapBytes = sliceHeaderBytes + int64(cap0)
		return 0
	}
	last := len(a.chunks) - 1
	pos := len(a.chunks[last])
	if last == 0 && pos+n > cap(a.chunks[0]) && pos+n <= arenaChunkSize {
		oldCap := cap(a.chunks[0])
		newCap := nextChunk0Cap(pos + n)
		buf := make([]byte, pos+n, newCap)
		copy(buf, a.chunks[0])
		copy(buf[pos:], b)
		a.chunks[0] = buf
		a.heapBytes += int64(newCap - oldCap)
		return uint32(pos)
	}
	if pos+n <= cap(a.chunks[last]) {
		off := (uint64(last) << arenaChunkShift) + uint64(pos)
		buf := a.chunks[last]
		buf = buf[:pos+n]
		copy(buf[pos:], b)
		a.chunks[last] = buf
		return uint32(off)
	}
	oldHdr := int64(cap(a.chunks)) * sliceHeaderBytes
	buf := make([]byte, n, arenaChunkSize)
	copy(buf, b)
	a.chunks = append(a.chunks, buf)
	newHdr := int64(cap(a.chunks)) * sliceHeaderBytes
	off := uint64(len(a.chunks)-1) << arenaChunkShift
	a.heapBytes += (newHdr - oldHdr) + arenaChunkSize
	return uint32(off)
}

func (a *chunkedArena) get(off uint32, length uint16) []byte {
	if length == 0 {
		return nil
	}
	ch := a.chunks[off>>arenaChunkShift]
	pos := int(off & arenaChunkMask)
	return ch[pos : pos+int(length)]
}

func nextPointCap(need int) int {
	switch {
	case need <= 16:
		return 16
	case need <= 32:
		return 32
	case need <= 64:
		return 64
	case need <= 96:
		return 96
	default:
		return pointOrder
	}
}

func nextChildCap(need int) int {
	switch {
	case need <= 16:
		return 16
	case need <= 32:
		return 32
	case need <= 64:
		return 64
	case need <= 96:
		return 96
	default:
		return pointOrder + 1
	}
}

type pointNode struct {
	offs     []uint32
	lens     []uint16
	lsns     []uint32
	children []*pointNode

	minOff uint32
	maxOff uint32
	maxLSN uint32
	minLen uint16
	maxLen uint16
}

func (n *pointNode) ownHeapBytes() int64 {
	return pointNodeBytes +
		int64(cap(n.offs))*4 +
		int64(cap(n.lens))*2 +
		int64(cap(n.lsns))*4 +
		int64(cap(n.children))*pointPtrBytes
}

func (n *pointNode) keyAt(a *chunkedArena, i int) []byte {
	return a.get(n.offs[i], n.lens[i])
}

func (n *pointNode) minKey(a *chunkedArena) []byte {
	return a.get(n.minOff, n.minLen)
}

func (n *pointNode) maxKey(a *chunkedArena) []byte {
	return a.get(n.maxOff, n.maxLen)
}

func (n *pointNode) find(a *chunkedArena, key []byte) (int, bool) {
	lo, hi := 0, len(n.offs)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		c := bytes.Compare(n.keyAt(a, mid), key)
		if c < 0 {
			lo = mid + 1
		} else if c > 0 {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

func (n *pointNode) recompute() {
	if len(n.children) == 0 {
		last := len(n.offs) - 1
		n.minOff, n.minLen = n.offs[0], n.lens[0]
		n.maxOff, n.maxLen = n.offs[last], n.lens[last]
	} else {
		first, last := n.children[0], n.children[len(n.children)-1]
		n.minOff, n.minLen = first.minOff, first.minLen
		n.maxOff, n.maxLen = last.maxOff, last.maxLen
	}
	var maxLSN uint32
	for _, d := range n.lsns {
		maxLSN = max(maxLSN, d)
	}
	for _, ch := range n.children {
		maxLSN = max(maxLSN, ch.maxLSN)
	}
	n.maxLSN = maxLSN
}

type pointItem struct {
	off    uint32
	length uint16
	lsn    uint32
}

func (n *pointNode) insertItemAt(idx int, it pointItem) {
	need := len(n.offs) + 1
	if need > cap(n.offs) {
		nc := nextPointCap(need)
		offs := make([]uint32, need, nc)
		copy(offs, n.offs[:idx])
		copy(offs[idx+1:], n.offs[idx:])
		n.offs = offs
		lens := make([]uint16, need, nc)
		copy(lens, n.lens[:idx])
		copy(lens[idx+1:], n.lens[idx:])
		n.lens = lens
		lsns := make([]uint32, need, nc)
		copy(lsns, n.lsns[:idx])
		copy(lsns[idx+1:], n.lsns[idx:])
		n.lsns = lsns
	} else {
		n.offs = n.offs[:need]
		copy(n.offs[idx+1:], n.offs[idx:])
		n.lens = n.lens[:need]
		copy(n.lens[idx+1:], n.lens[idx:])
		n.lsns = n.lsns[:need]
		copy(n.lsns[idx+1:], n.lsns[idx:])
	}
	n.offs[idx] = it.off
	n.lens[idx] = it.length
	n.lsns[idx] = it.lsn
}

func (n *pointNode) removeItemAt(idx int) {
	copy(n.offs[idx:], n.offs[idx+1:])
	copy(n.lens[idx:], n.lens[idx+1:])
	copy(n.lsns[idx:], n.lsns[idx+1:])
	last := len(n.offs) - 1
	n.offs = n.offs[:last]
	n.lens = n.lens[:last]
	n.lsns = n.lsns[:last]
}

func (n *pointNode) insertChildAt(idx int, ch *pointNode) {
	need := len(n.children) + 1
	if need > cap(n.children) {
		nc := nextChildCap(need)
		children := make([]*pointNode, need, nc)
		copy(children, n.children[:idx])
		copy(children[idx+1:], n.children[idx:])
		n.children = children
	} else {
		n.children = n.children[:need]
		copy(n.children[idx+1:], n.children[idx:])
	}
	n.children[idx] = ch
}

func (n *pointNode) removeChildAt(idx int) {
	copy(n.children[idx:], n.children[idx+1:])
	last := len(n.children) - 1
	n.children[last] = nil
	n.children = n.children[:last]
}

func (n *pointNode) split() (pointItem, *pointNode) {
	mid := len(n.offs) / 2
	promoted := pointItem{off: n.offs[mid], length: n.lens[mid], lsn: n.lsns[mid]}

	rightLen := len(n.offs) - mid - 1
	rightCap := nextPointCap(rightLen)
	right := &pointNode{
		offs: make([]uint32, rightLen, rightCap),
		lens: make([]uint16, rightLen, rightCap),
		lsns: make([]uint32, rightLen, rightCap),
	}
	copy(right.offs, n.offs[mid+1:])
	copy(right.lens, n.lens[mid+1:])
	copy(right.lsns, n.lsns[mid+1:])

	leftCap := nextPointCap(mid)
	leftOffs := make([]uint32, mid, leftCap)
	leftLens := make([]uint16, mid, leftCap)
	leftLSNs := make([]uint32, mid, leftCap)
	copy(leftOffs, n.offs[:mid])
	copy(leftLens, n.lens[:mid])
	copy(leftLSNs, n.lsns[:mid])
	n.offs, n.lens, n.lsns = leftOffs, leftLens, leftLSNs

	if len(n.children) > 0 {
		rightChLen := len(n.children) - mid - 1
		rightChCap := nextChildCap(rightChLen)
		rightChildren := make([]*pointNode, rightChLen, rightChCap)
		copy(rightChildren, n.children[mid+1:])
		right.children = rightChildren

		leftChLen := mid + 1
		leftChCap := nextChildCap(leftChLen)
		leftChildren := make([]*pointNode, leftChLen, leftChCap)
		copy(leftChildren, n.children[:leftChLen])
		n.children = leftChildren
	}

	n.recompute()
	right.recompute()
	return promoted, right
}

// pointIndex is an arena-backed, maxLSN-augmented B-Tree of single-key point
// writes. Every entry stores an offset and length into the owning segment's
// chunkedArena plus a uint32 delta relative to baseLSN.
type pointIndex struct {
	root      *pointNode
	baseLSN   logentry.LSN
	hasBase   bool
	count     int
	heapBytes int64
}

func (p *pointIndex) canHoldLSN(lsn logentry.LSN) bool {
	if !p.hasBase {
		return true
	}
	return lsn >= p.baseLSN && lsn-p.baseLSN <= math.MaxUint32
}

func (p *pointIndex) lookupLSN(a *chunkedArena, key []byte) (logentry.LSN, bool) {
	for n := p.root; n != nil; {
		idx, found := n.find(a, key)
		if found {
			return p.baseLSN + logentry.LSN(n.lsns[idx]), true
		}
		if len(n.children) == 0 {
			return 0, false
		}
		n = n.children[idx]
	}
	return 0, false
}

// upsert inserts key at lsn (copying key into a only on insert unless
// preallocated is true) or raises key's stored LSN. It returns the previous
// LSN and whether key was already present.
func (p *pointIndex) upsert(a *chunkedArena, key []byte, preOff uint32, preallocated bool, lsn logentry.LSN) (logentry.LSN, bool) {
	if !p.hasBase {
		p.baseLSN = lsn
		p.hasBase = true
	}
	delta := uint32(lsn - p.baseLSN)
	allocKey := func() uint32 {
		if preallocated {
			return preOff
		}
		return a.alloc(key)
	}
	if p.root == nil {
		off := allocKey()
		n := &pointNode{
			offs: make([]uint32, 1, 16),
			lens: make([]uint16, 1, 16),
			lsns: make([]uint32, 1, 16),
		}
		n.offs[0] = off
		n.lens[0] = uint16(len(key))
		n.lsns[0] = delta
		n.recompute()
		p.root = n
		p.count = 1
		p.heapBytes = n.ownHeapBytes()
		return 0, false
	}
	promoted, right, prev, inserted := p.root.upsert(a, key, uint16(len(key)), allocKey, delta, &p.heapBytes)
	if inserted {
		p.count++
	}
	if right != nil {
		root := &pointNode{
			offs:     make([]uint32, 1, 16),
			lens:     make([]uint16, 1, 16),
			lsns:     make([]uint32, 1, 16),
			children: make([]*pointNode, 2, 16),
		}
		root.offs[0] = promoted.off
		root.lens[0] = promoted.length
		root.lsns[0] = promoted.lsn
		root.children[0] = p.root
		root.children[1] = right
		root.recompute()
		p.root = root
		p.heapBytes += root.ownHeapBytes()
	}
	return p.baseLSN + logentry.LSN(prev), !inserted
}

func (n *pointNode) upsert(a *chunkedArena, key []byte, keyLen uint16, allocKey func() uint32, delta uint32, heapBytes *int64) (pointItem, *pointNode, uint32, bool) {
	idx, found := n.find(a, key)
	if found {
		prev := n.lsns[idx]
		if delta > prev {
			n.lsns[idx] = delta
			n.maxLSN = max(n.maxLSN, delta)
		}
		return pointItem{}, nil, prev, false
	}
	if len(n.children) == 0 {
		before := n.ownHeapBytes()
		n.insertItemAt(idx, pointItem{off: allocKey(), length: keyLen, lsn: delta})
		if len(n.offs) > pointMaxItems {
			promoted, right := n.split()
			*heapBytes += n.ownHeapBytes() + right.ownHeapBytes() - before
			return promoted, right, 0, true
		}
		*heapBytes += n.ownHeapBytes() - before
		n.recompute()
		return pointItem{}, nil, 0, true
	}
	promoted, right, prev, inserted := n.children[idx].upsert(a, key, keyLen, allocKey, delta, heapBytes)
	if !inserted {
		n.maxLSN = max(n.maxLSN, delta)
		return pointItem{}, nil, prev, false
	}
	if right != nil {
		before := n.ownHeapBytes()
		n.insertItemAt(idx, promoted)
		n.insertChildAt(idx+1, right)
		if len(n.offs) > pointMaxItems {
			up, sib := n.split()
			*heapBytes += n.ownHeapBytes() + sib.ownHeapBytes() - before
			return up, sib, 0, true
		}
		*heapBytes += n.ownHeapBytes() - before
	}
	n.recompute()
	return pointItem{}, nil, 0, true
}

func (p *pointIndex) deleteIfLSN(a *chunkedArena, key []byte, lsn logentry.LSN) bool {
	if p.root == nil || !p.hasBase || lsn < p.baseLSN || lsn-p.baseLSN > math.MaxUint32 {
		return false
	}
	delta := uint32(lsn - p.baseLSN)
	if !p.root.deleteIfLSN(a, key, delta, &p.heapBytes) {
		return false
	}
	p.count--
	if len(p.root.offs) == 0 {
		p.heapBytes -= p.root.ownHeapBytes()
		if len(p.root.children) > 0 {
			p.root = p.root.children[0]
		} else {
			p.root = nil
		}
	}
	return true
}

func (n *pointNode) deleteIfLSN(a *chunkedArena, key []byte, delta uint32, heapBytes *int64) bool {
	idx, found := n.find(a, key)
	if found {
		if n.lsns[idx] != delta {
			return false
		}
		if len(n.children) == 0 {
			n.removeItemAt(idx)
			if len(n.offs) > 0 {
				n.recompute()
			}
			return true
		}
		it := n.children[idx].removeMax(heapBytes)
		n.offs[idx], n.lens[idx], n.lsns[idx] = it.off, it.length, it.lsn
		n.rebalanceChild(idx, heapBytes)
		if len(n.offs) > 0 {
			n.recompute()
		}
		return true
	}
	if len(n.children) == 0 {
		return false
	}
	if !n.children[idx].deleteIfLSN(a, key, delta, heapBytes) {
		return false
	}
	n.rebalanceChild(idx, heapBytes)
	if len(n.offs) > 0 {
		n.recompute()
	}
	return true
}

func (n *pointNode) removeMax(heapBytes *int64) pointItem {
	if len(n.children) == 0 {
		last := len(n.offs) - 1
		it := pointItem{off: n.offs[last], length: n.lens[last], lsn: n.lsns[last]}
		n.offs = n.offs[:last]
		n.lens = n.lens[:last]
		n.lsns = n.lsns[:last]
		if len(n.offs) > 0 {
			n.recompute()
		}
		return it
	}
	lastChild := len(n.children) - 1
	it := n.children[lastChild].removeMax(heapBytes)
	n.rebalanceChild(lastChild, heapBytes)
	if len(n.offs) > 0 {
		n.recompute()
	}
	return it
}

func (n *pointNode) rebalanceChild(idx int, heapBytes *int64) {
	c := n.children[idx]
	if len(c.offs) >= pointMinItems {
		return
	}
	if idx > 0 && len(n.children[idx-1].offs) > pointMinItems {
		left := n.children[idx-1]
		before := c.ownHeapBytes()
		lastIdx := len(left.offs) - 1
		c.insertItemAt(0, pointItem{off: n.offs[idx-1], length: n.lens[idx-1], lsn: n.lsns[idx-1]})
		n.offs[idx-1], n.lens[idx-1], n.lsns[idx-1] = left.offs[lastIdx], left.lens[lastIdx], left.lsns[lastIdx]
		left.offs = left.offs[:lastIdx]
		left.lens = left.lens[:lastIdx]
		left.lsns = left.lsns[:lastIdx]
		if len(left.children) > 0 {
			lastChild := len(left.children) - 1
			c.insertChildAt(0, left.children[lastChild])
			left.children[lastChild] = nil
			left.children = left.children[:lastChild]
		}
		*heapBytes += c.ownHeapBytes() - before
		left.recompute()
		c.recompute()
		return
	}
	if idx+1 < len(n.children) && len(n.children[idx+1].offs) > pointMinItems {
		right := n.children[idx+1]
		before := c.ownHeapBytes()
		c.insertItemAt(len(c.offs), pointItem{off: n.offs[idx], length: n.lens[idx], lsn: n.lsns[idx]})
		n.offs[idx], n.lens[idx], n.lsns[idx] = right.offs[0], right.lens[0], right.lsns[0]
		right.removeItemAt(0)
		if len(right.children) > 0 {
			c.insertChildAt(len(c.children), right.children[0])
			right.removeChildAt(0)
		}
		*heapBytes += c.ownHeapBytes() - before
		c.recompute()
		right.recompute()
		return
	}
	if idx > 0 {
		n.mergeChildren(idx-1, heapBytes)
	} else {
		n.mergeChildren(idx, heapBytes)
	}
}

func (n *pointNode) mergeChildren(leftIdx int, heapBytes *int64) {
	left := n.children[leftIdx]
	right := n.children[leftIdx+1]
	before := left.ownHeapBytes() + right.ownHeapBytes()
	need := len(left.offs) + 1 + len(right.offs)
	if need > cap(left.offs) {
		nc := nextPointCap(need)
		offs := make([]uint32, need, nc)
		lens := make([]uint16, need, nc)
		lsns := make([]uint32, need, nc)
		copy(offs, left.offs)
		copy(lens, left.lens)
		copy(lsns, left.lsns)
		offs[len(left.offs)] = n.offs[leftIdx]
		lens[len(left.offs)] = n.lens[leftIdx]
		lsns[len(left.offs)] = n.lsns[leftIdx]
		copy(offs[len(left.offs)+1:], right.offs)
		copy(lens[len(left.offs)+1:], right.lens)
		copy(lsns[len(left.offs)+1:], right.lsns)
		left.offs, left.lens, left.lsns = offs, lens, lsns
	} else {
		start := len(left.offs)
		left.offs = left.offs[:need]
		left.lens = left.lens[:need]
		left.lsns = left.lsns[:need]
		left.offs[start] = n.offs[leftIdx]
		left.lens[start] = n.lens[leftIdx]
		left.lsns[start] = n.lsns[leftIdx]
		copy(left.offs[start+1:], right.offs)
		copy(left.lens[start+1:], right.lens)
		copy(left.lsns[start+1:], right.lsns)
	}
	if len(right.children) > 0 {
		needCh := len(left.children) + len(right.children)
		if needCh > cap(left.children) {
			nc := nextChildCap(needCh)
			ch := make([]*pointNode, needCh, nc)
			copy(ch, left.children)
			copy(ch[len(left.children):], right.children)
			left.children = ch
		} else {
			start := len(left.children)
			left.children = left.children[:needCh]
			copy(left.children[start:], right.children)
		}
	}
	*heapBytes += left.ownHeapBytes() - before
	n.removeItemAt(leftIdx)
	n.removeChildAt(leftIdx + 1)
	left.recompute()
}

func (p *pointIndex) overlapsRangeAfter(a *chunkedArena, lower, upper []byte, snapshot logentry.LSN, visits *int) bool {
	if p.root == nil || !p.hasBase {
		return false
	}
	if snapshot >= p.baseLSN && snapshot-p.baseLSN >= logentry.LSN(p.root.maxLSN) {
		if visits != nil {
			*visits++
		}
		return false
	}
	var snapDelta uint32
	hasSnap := snapshot >= p.baseLSN
	if hasSnap {
		snapDelta = uint32(snapshot - p.baseLSN)
	}
	return p.root.overlapsRangeAfter(a, lower, upper, hasSnap, snapDelta, visits)
}

func (n *pointNode) overlapsRangeAfter(a *chunkedArena, lower, upper []byte, hasSnap bool, snapDelta uint32, visits *int) bool {
	if visits != nil {
		*visits++
	}
	if hasSnap && n.maxLSN <= snapDelta {
		return false
	}
	if upper != nil && bytes.Compare(n.minKey(a), upper) >= 0 {
		return false
	}
	if bytes.Compare(n.maxKey(a), lower) < 0 {
		return false
	}
	if bytes.Compare(lower, n.minKey(a)) <= 0 && (upper == nil || bytes.Compare(n.maxKey(a), upper) < 0) {
		return true
	}
	first := sort.Search(len(n.offs), func(i int) bool { return bytes.Compare(n.keyAt(a, i), lower) >= 0 })
	if len(n.children) == 0 {
		for i := first; i < len(n.offs); i++ {
			if upper != nil && bytes.Compare(n.keyAt(a, i), upper) >= 0 {
				return false
			}
			if !hasSnap || n.lsns[i] > snapDelta {
				return true
			}
		}
		return false
	}
	for i := first; i <= len(n.offs); i++ {
		if n.children[i].overlapsRangeAfter(a, lower, upper, hasSnap, snapDelta, visits) {
			return true
		}
		if i == len(n.offs) {
			return false
		}
		if upper != nil && bytes.Compare(n.keyAt(a, i), upper) >= 0 {
			return false
		}
		if !hasSnap || n.lsns[i] > snapDelta {
			return true
		}
	}
	return false
}

func (p *pointIndex) anyPointInRangeAfter(a *chunkedArena, lower, upper []byte, snapshot logentry.LSN, match func(key []byte) bool, visits *int) bool {
	if p.root == nil || !p.hasBase {
		return false
	}
	if snapshot >= p.baseLSN && snapshot-p.baseLSN >= logentry.LSN(p.root.maxLSN) {
		if visits != nil {
			*visits++
		}
		return false
	}
	var snapDelta uint32
	hasSnap := snapshot >= p.baseLSN
	if hasSnap {
		snapDelta = uint32(snapshot - p.baseLSN)
	}
	return p.root.anyPointInRangeAfter(a, lower, upper, hasSnap, snapDelta, match, visits)
}

func (n *pointNode) anyPointInRangeAfter(a *chunkedArena, lower, upper []byte, hasSnap bool, snapDelta uint32, match func(key []byte) bool, visits *int) bool {
	if visits != nil {
		*visits++
	}
	if hasSnap && n.maxLSN <= snapDelta {
		return false
	}
	if bytes.Compare(n.maxKey(a), lower) < 0 || (upper != nil && bytes.Compare(n.minKey(a), upper) >= 0) {
		return false
	}
	first := sort.Search(len(n.offs), func(i int) bool { return bytes.Compare(n.keyAt(a, i), lower) >= 0 })
	for i := first; i <= len(n.offs); i++ {
		if len(n.children) > 0 && n.children[i].anyPointInRangeAfter(a, lower, upper, hasSnap, snapDelta, match, visits) {
			return true
		}
		if i == len(n.offs) {
			break
		}
		k := n.keyAt(a, i)
		if upper != nil && bytes.Compare(k, upper) >= 0 {
			return false
		}
		if (!hasSnap || n.lsns[i] > snapDelta) && match(k) {
			return true
		}
	}
	return false
}

// storedKeyBytes returns the sum of the lengths of the keys in p.
func (p *pointIndex) storedKeyBytes() int64 {
	if p.root == nil {
		return 0
	}
	return p.root.storedKeyBytes()
}

func (n *pointNode) storedKeyBytes() int64 {
	var total int64
	for _, l := range n.lens {
		total += int64(l)
	}
	for _, ch := range n.children {
		total += ch.storedKeyBytes()
	}
	return total
}

func (p *pointIndex) checkInvariants(a *chunkedArena) error {
	if p.root == nil {
		if p.count != 0 || p.heapBytes != 0 {
			return fmt.Errorf("empty pointIndex has count=%d heapBytes=%d", p.count, p.heapBytes)
		}
		return nil
	}
	leafDepth := -1
	var total int
	var totalHeap int64
	var checkNode func(n *pointNode, depth int, isRoot bool, minBound, maxBound []byte, hasMin, hasMax bool) (minK, maxK []byte, maxLSN uint32, err error)
	checkNode = func(n *pointNode, depth int, isRoot bool, minBound, maxBound []byte, hasMin, hasMax bool) (minK, maxK []byte, maxLSN uint32, err error) {
		if len(n.offs) == 0 || len(n.offs) != len(n.lens) || len(n.offs) != len(n.lsns) {
			return nil, nil, 0, fmt.Errorf("point node depth %d inconsistent slice lengths (%d, %d, %d)", depth, len(n.offs), len(n.lens), len(n.lsns))
		}
		if len(n.offs) > pointMaxItems {
			return nil, nil, 0, fmt.Errorf("point node depth %d has %d items > %d", depth, len(n.offs), pointMaxItems)
		}
		if !isRoot && len(n.offs) < pointMinItems {
			return nil, nil, 0, fmt.Errorf("point node depth %d has %d items < %d", depth, len(n.offs), pointMinItems)
		}
		isLeaf := len(n.children) == 0
		if isLeaf {
			if leafDepth == -1 {
				leafDepth = depth
			} else if depth != leafDepth {
				return nil, nil, 0, fmt.Errorf("point node depth %d leaf mismatch want %d", depth, leafDepth)
			}
		} else if len(n.children) != len(n.offs)+1 {
			return nil, nil, 0, fmt.Errorf("point node depth %d has %d children for %d items", depth, len(n.children), len(n.offs))
		}
		total += len(n.offs)
		totalHeap += n.ownHeapBytes()
		for i := range n.offs {
			k := n.keyAt(a, i)
			if i > 0 && bytes.Compare(n.keyAt(a, i-1), k) >= 0 {
				return nil, nil, 0, fmt.Errorf("point node depth %d items %d and %d out of order", depth, i-1, i)
			}
			if hasMin && bytes.Compare(k, minBound) <= 0 {
				return nil, nil, 0, fmt.Errorf("point node depth %d item %d violates lower bound", depth, i)
			}
			if hasMax && bytes.Compare(k, maxBound) >= 0 {
				return nil, nil, 0, fmt.Errorf("point node depth %d item %d violates upper bound", depth, i)
			}
			maxLSN = max(maxLSN, n.lsns[i])
		}
		if isLeaf {
			minK = n.keyAt(a, 0)
			maxK = n.keyAt(a, len(n.offs)-1)
		} else {
			for i, ch := range n.children {
				lo, hMin := minBound, hasMin
				if i > 0 {
					lo, hMin = n.keyAt(a, i-1), true
				}
				hi, hMax := maxBound, hasMax
				if i < len(n.offs) {
					hi, hMax = n.keyAt(a, i), true
				}
				cMin, cMax, cMaxLSN, err := checkNode(ch, depth+1, false, lo, hi, hMin, hMax)
				if err != nil {
					return nil, nil, 0, err
				}
				if i == 0 {
					minK = cMin
				}
				if i == len(n.children)-1 {
					maxK = cMax
				}
				maxLSN = max(maxLSN, cMaxLSN)
			}
		}
		if !bytes.Equal(n.minKey(a), minK) || !bytes.Equal(n.maxKey(a), maxK) {
			return nil, nil, 0, fmt.Errorf("point node depth %d min/max key mismatch", depth)
		}
		if n.maxLSN != maxLSN {
			return nil, nil, 0, fmt.Errorf("point node depth %d maxLSN=%d want %d", depth, n.maxLSN, maxLSN)
		}
		return minK, maxK, maxLSN, nil
	}
	if _, _, _, err := checkNode(p.root, 0, true, nil, nil, false, false); err != nil {
		return err
	}
	if total != p.count {
		return fmt.Errorf("pointIndex count=%d actual=%d", p.count, total)
	}
	if totalHeap != p.heapBytes {
		return fmt.Errorf("pointIndex heapBytes=%d actual=%d", p.heapBytes, totalHeap)
	}
	return nil
}
