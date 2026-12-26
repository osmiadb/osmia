package keyrange

import (
	"bytes"
	"fmt"
	"sort"
	"unsafe"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

const (
	treeOrder = 36
	// TreeMaxNodeItems is the maximum number of items held in one Tree node.
	TreeMaxNodeItems = treeOrder - 1
	treeMinItems     = treeOrder/2 - 1

	treeNodeBytes = int64(unsafe.Sizeof(node{}))
	treeItemBytes = int64(unsafe.Sizeof(Item{}))
	treePtrBytes  = int64(unsafe.Sizeof((*node)(nil)))
)

// Item is one non-empty write interval and the highest live LSN that wrote it.
type Item struct {
	Range Range
	LSN   logentry.LSN
}

// node is a node of a Tree. Every node holds at least one item, ordered
// lexicographically by (Lower, Upper) with Upper == nil treated as +infinity.
// Summary fields cover the node's own items and all descendant subtrees.
type node struct {
	items    []Item
	children []*node

	minLower []byte
	maxLower []byte
	maxEnd   []byte
	hasInf   bool
	maxLSN   logentry.LSN
}

// Tree is a maxLSN-augmented slice-backed Interval B-Tree storing non-empty
// half-open write ranges deduplicated by (Lower, Upper).
type Tree struct {
	root      *node
	count     int
	heapBytes int64
}

// Count returns the number of distinct ranges stored in t.
func (t *Tree) Count() int {
	return t.count
}

// HeapBytes returns the allocated heap bytes held by t's nodes and backing
// slices, excluding the key byte slices referenced by each Item.
func (t *Tree) HeapBytes() int64 {
	return t.heapBytes
}

func (n *node) ownHeapBytes() int64 {
	return treeNodeBytes + int64(cap(n.items))*treeItemBytes + int64(cap(n.children))*treePtrBytes
}

// Upsert inserts r with lsn, or raises the stored LSN of r if r is already
// present and lsn is higher. r must be non-empty. It returns the LSN that the
// tree held for r before, and whether it held r.
func (t *Tree) Upsert(r Range, lsn logentry.LSN) (logentry.LSN, bool) {
	if t.root == nil {
		n := &node{
			items: []Item{{Range: r, LSN: lsn}},
		}
		n.recompute()
		t.root = n
		t.count = 1
		t.heapBytes = n.ownHeapBytes()
		return 0, false
	}
	promoted, right, prev, inserted := t.root.upsert(r, lsn, &t.heapBytes)
	if inserted {
		t.count++
	}
	if right != nil {
		root := &node{
			items:    []Item{promoted},
			children: []*node{t.root, right},
		}
		root.recompute()
		t.root = root
		t.heapBytes += root.ownHeapBytes()
	}
	return prev, !inserted
}

// DeleteIfLSN removes r only when r is present and its stored LSN equals lsn.
func (t *Tree) DeleteIfLSN(r Range, lsn logentry.LSN) bool {
	if t.root == nil {
		return false
	}
	if !t.root.deleteIfLSN(r, lsn, &t.heapBytes) {
		return false
	}
	t.count--
	if len(t.root.items) == 0 {
		t.heapBytes -= t.root.ownHeapBytes()
		if len(t.root.children) > 0 {
			t.root = t.root.children[0]
		} else {
			t.root = nil
		}
	}
	return true
}

// LookupLSN returns the stored LSN for the exact range r, or false if absent.
func (t *Tree) LookupLSN(r Range) (logentry.LSN, bool) {
	for n := t.root; n != nil; {
		idx, found := n.find(r)
		if found {
			return n.items[idx].LSN, true
		}
		if len(n.children) == 0 {
			return 0, false
		}
		n = n.children[idx]
	}
	return 0, false
}

// OverlapsAfter reports whether any interval in t with LSN > snapshot overlaps
// the non-empty range r.
func (t *Tree) OverlapsAfter(r Range, snapshot logentry.LSN) bool {
	return t.OverlapsAfterVisits(r, snapshot, nil)
}

// OverlapsAfterVisits behaves like OverlapsAfter and adds the number of
// visited nodes to *visits when visits is not nil.
func (t *Tree) OverlapsAfterVisits(r Range, snapshot logentry.LSN, visits *int) bool {
	if t.root == nil {
		return false
	}
	return t.root.overlapsAfter(r, snapshot, visits)
}

// AnyOverlapAfter reports whether match holds for an interval in t with LSN >
// snapshot that overlaps the non-empty range r.
func (t *Tree) AnyOverlapAfter(r Range, snapshot logentry.LSN, match func(Range) bool, visits *int) bool {
	if t.root == nil {
		return false
	}
	return t.root.anyOverlapAfter(r, snapshot, match, visits)
}

// AnyPointInRangeAfter reports whether match holds for an interval in t with
// LSN > snapshot whose Lower is in [lower, upper). It is the query of a tree
// of points, whose intervals overlap the range exactly when their Lower is in
// it.
func (t *Tree) AnyPointInRangeAfter(lower, upper []byte, snapshot logentry.LSN, match func(key []byte) bool, visits *int) bool {
	if t.root == nil {
		return false
	}
	return t.root.anyPointInRangeAfter(lower, upper, snapshot, match, visits)
}

// CheckInvariants verifies B-Tree ordering, occupancy, uniform leaf depth,
// non-emptiness, and summary metadata invariants of t.
func (t *Tree) CheckInvariants() error {
	if t.root == nil {
		if t.count != 0 {
			return fmt.Errorf("empty tree has count %d, want 0", t.count)
		}
		return nil
	}
	leafDepth := -1
	var total int
	var totalHeap int64
	var checkNode func(n *node, depth, childIdx int, isRoot bool, minBound, maxBound *Range) (minL, maxL, maxE []byte, hasInf bool, maxLSN logentry.LSN, err error)
	checkNode = func(n *node, depth, childIdx int, isRoot bool, minBound, maxBound *Range) (minL, maxL, maxE []byte, hasInf bool, maxLSN logentry.LSN, err error) {
		totalHeap += n.ownHeapBytes()
		nodePos := func() string {
			if isRoot {
				return fmt.Sprintf("root node at depth %d", depth)
			}
			return fmt.Sprintf("node at depth %d child %d", depth, childIdx)
		}
		if len(n.items) == 0 {
			return nil, nil, nil, false, 0, fmt.Errorf("%s has 0 items", nodePos())
		}
		if len(n.items) > TreeMaxNodeItems {
			return nil, nil, nil, false, 0, fmt.Errorf("%s has %d items, want <= %d", nodePos(), len(n.items), TreeMaxNodeItems)
		}
		if !isRoot && len(n.items) < treeMinItems {
			return nil, nil, nil, false, 0, fmt.Errorf("%s has %d items, want >= %d", nodePos(), len(n.items), treeMinItems)
		}
		isLeaf := len(n.children) == 0
		if isLeaf {
			if leafDepth == -1 {
				leafDepth = depth
			} else if depth != leafDepth {
				return nil, nil, nil, false, 0, fmt.Errorf("%s is a leaf, want uniform depth %d", nodePos(), leafDepth)
			}
		} else if len(n.children) != len(n.items)+1 {
			return nil, nil, nil, false, 0, fmt.Errorf("%s has %d children for %d items", nodePos(), len(n.children), len(n.items))
		}

		total += len(n.items)
		for i, it := range n.items {
			if it.Range.Empty() {
				return nil, nil, nil, false, 0, fmt.Errorf("%s item %d holds empty range", nodePos(), i)
			}
			if i > 0 && Compare(n.items[i-1].Range, it.Range) >= 0 {
				return nil, nil, nil, false, 0, fmt.Errorf("%s items %d and %d are not strictly ordered", nodePos(), i-1, i)
			}
			if minBound != nil && Compare(it.Range, *minBound) <= 0 {
				return nil, nil, nil, false, 0, fmt.Errorf("%s item %d violates lower bound", nodePos(), i)
			}
			if maxBound != nil && Compare(it.Range, *maxBound) >= 0 {
				return nil, nil, nil, false, 0, fmt.Errorf("%s item %d violates upper bound", nodePos(), i)
			}
			maxLSN = max(maxLSN, it.LSN)
			if it.Range.Upper == nil {
				hasInf = true
				maxE = nil
			} else if !hasInf && (maxE == nil || bytes.Compare(it.Range.Upper, maxE) > 0) {
				maxE = it.Range.Upper
			}
		}
		if isLeaf {
			minL = n.items[0].Range.Lower
			maxL = n.items[len(n.items)-1].Range.Lower
		} else {
			for i, ch := range n.children {
				lo := minBound
				if i > 0 {
					lo = &n.items[i-1].Range
				}
				hi := maxBound
				if i < len(n.items) {
					hi = &n.items[i].Range
				}
				cMinL, cMaxL, cMaxE, cHasInf, cMaxLSN, cerr := checkNode(ch, depth+1, i, false, lo, hi)
				if cerr != nil {
					return nil, nil, nil, false, 0, cerr
				}
				if i == 0 {
					minL = cMinL
				}
				if i == len(n.children)-1 {
					maxL = cMaxL
				}
				maxLSN = max(maxLSN, cMaxLSN)
				if cHasInf {
					hasInf = true
					maxE = nil
				} else if !hasInf && (maxE == nil || bytes.Compare(cMaxE, maxE) > 0) {
					maxE = cMaxE
				}
			}
		}

		if !bytes.Equal(n.minLower, minL) {
			return nil, nil, nil, false, 0, fmt.Errorf("%s minLower summary mismatch", nodePos())
		}
		if !bytes.Equal(n.maxLower, maxL) {
			return nil, nil, nil, false, 0, fmt.Errorf("%s maxLower summary mismatch", nodePos())
		}
		if n.hasInf != hasInf {
			return nil, nil, nil, false, 0, fmt.Errorf("%s hasInf=%t, want %t", nodePos(), n.hasInf, hasInf)
		}
		if !hasInf && !bytes.Equal(n.maxEnd, maxE) {
			return nil, nil, nil, false, 0, fmt.Errorf("%s maxEnd summary mismatch", nodePos())
		}
		if n.maxLSN != maxLSN {
			return nil, nil, nil, false, 0, fmt.Errorf("%s maxLSN=%d, want %d", nodePos(), n.maxLSN, maxLSN)
		}
		return minL, maxL, maxE, hasInf, maxLSN, nil
	}
	if _, _, _, _, _, err := checkNode(t.root, 0, 0, true, nil, nil); err != nil {
		return err
	}
	if total != t.count {
		return fmt.Errorf("tree count=%d, actual items=%d", t.count, total)
	}
	if totalHeap != t.heapBytes {
		return fmt.Errorf("tree heapBytes=%d, actual=%d", t.heapBytes, totalHeap)
	}
	return nil
}

func (n *node) find(r Range) (int, bool) {
	lo, hi := 0, len(n.items)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		c := Compare(n.items[mid].Range, r)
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

func (n *node) recompute() {
	if len(n.children) == 0 {
		n.minLower = n.items[0].Range.Lower
		n.maxLower = n.items[len(n.items)-1].Range.Lower
	} else {
		n.minLower = n.children[0].minLower
		n.maxLower = n.children[len(n.children)-1].maxLower
	}
	var maxEnd []byte
	var hasInf bool
	var maxLSN logentry.LSN
	for _, it := range n.items {
		maxLSN = max(maxLSN, it.LSN)
		if it.Range.Upper == nil {
			hasInf = true
			maxEnd = nil
		} else if !hasInf && (maxEnd == nil || bytes.Compare(it.Range.Upper, maxEnd) > 0) {
			maxEnd = it.Range.Upper
		}
	}
	for _, ch := range n.children {
		maxLSN = max(maxLSN, ch.maxLSN)
		if ch.hasInf {
			hasInf = true
			maxEnd = nil
		} else if !hasInf && (maxEnd == nil || bytes.Compare(ch.maxEnd, maxEnd) > 0) {
			maxEnd = ch.maxEnd
		}
	}
	n.maxEnd = maxEnd
	n.hasInf = hasInf
	n.maxLSN = maxLSN
}

// upsert inserts r with lsn into the subtree of n, or raises its LSN. It
// returns the item and the node that a split promotes, the LSN that the
// subtree held for r before, and whether it inserted r.
func (n *node) upsert(r Range, lsn logentry.LSN, heapBytes *int64) (Item, *node, logentry.LSN, bool) {
	idx, found := n.find(r)
	if found {
		prev := n.items[idx].LSN
		if lsn > prev {
			n.items[idx].LSN = lsn
			n.maxLSN = max(n.maxLSN, lsn)
		}
		return Item{}, nil, prev, false
	}
	if len(n.children) == 0 {
		before := n.ownHeapBytes()
		n.insertItemAt(idx, Item{Range: r, LSN: lsn})
		if len(n.items) > TreeMaxNodeItems {
			promoted, right := n.split()
			*heapBytes += n.ownHeapBytes() + right.ownHeapBytes() - before
			return promoted, right, 0, true
		}
		*heapBytes += n.ownHeapBytes() - before
		n.recompute()
		return Item{}, nil, 0, true
	}
	promoted, right, prev, inserted := n.children[idx].upsert(r, lsn, heapBytes)
	if !inserted {
		n.maxLSN = max(n.maxLSN, lsn)
		return Item{}, nil, prev, false
	}
	if right != nil {
		before := n.ownHeapBytes()
		n.insertItemAt(idx, promoted)
		n.insertChildAt(idx+1, right)
		if len(n.items) > TreeMaxNodeItems {
			up, sib := n.split()
			*heapBytes += n.ownHeapBytes() + sib.ownHeapBytes() - before
			return up, sib, 0, true
		}
		*heapBytes += n.ownHeapBytes() - before
	}
	n.recompute()
	return Item{}, nil, 0, true
}

func nextTreeItemCap(need int) int {
	switch {
	case need <= 9:
		return 9
	case need <= 18:
		return 18
	case need <= 27:
		return 27
	default:
		return treeOrder
	}
}

func nextTreeChildCap(need int) int {
	switch {
	case need <= 8:
		return 8
	case need <= 16:
		return 16
	case need <= 24:
		return 24
	case need <= 32:
		return 32
	default:
		return treeOrder + 1
	}
}

func (n *node) split() (Item, *node) {
	mid := len(n.items) / 2
	promoted := n.items[mid]

	rightLen := len(n.items) - mid - 1
	rightItems := make([]Item, rightLen, nextTreeItemCap(rightLen))
	copy(rightItems, n.items[mid+1:])
	leftItems := make([]Item, mid, nextTreeItemCap(mid))
	copy(leftItems, n.items[:mid])
	n.items = leftItems

	right := &node{items: rightItems}
	if len(n.children) > 0 {
		rightChLen := len(n.children) - mid - 1
		rightChildren := make([]*node, rightChLen, nextTreeChildCap(rightChLen))
		copy(rightChildren, n.children[mid+1:])
		leftChLen := mid + 1
		leftChildren := make([]*node, leftChLen, nextTreeChildCap(leftChLen))
		copy(leftChildren, n.children[:leftChLen])
		n.children = leftChildren
		right.children = rightChildren
	}
	n.recompute()
	right.recompute()
	return promoted, right
}

func (n *node) deleteIfLSN(r Range, lsn logentry.LSN, heapBytes *int64) bool {
	idx, found := n.find(r)
	if found {
		if n.items[idx].LSN != lsn {
			return false
		}
		if len(n.children) == 0 {
			n.removeItemAt(idx)
			if len(n.items) > 0 {
				n.recompute()
			}
			return true
		}
		n.items[idx] = n.children[idx].removeMax(heapBytes)
		n.rebalanceChild(idx, heapBytes)
		if len(n.items) > 0 {
			n.recompute()
		}
		return true
	}
	if len(n.children) == 0 {
		return false
	}
	if !n.children[idx].deleteIfLSN(r, lsn, heapBytes) {
		return false
	}
	n.rebalanceChild(idx, heapBytes)
	if len(n.items) > 0 {
		n.recompute()
	}
	return true
}

func (n *node) removeMax(heapBytes *int64) Item {
	if len(n.children) == 0 {
		last := len(n.items) - 1
		it := n.items[last]
		n.items[last] = Item{}
		n.items = n.items[:last]
		if len(n.items) > 0 {
			n.recompute()
		}
		return it
	}
	lastChild := len(n.children) - 1
	it := n.children[lastChild].removeMax(heapBytes)
	n.rebalanceChild(lastChild, heapBytes)
	if len(n.items) > 0 {
		n.recompute()
	}
	return it
}

func (n *node) rebalanceChild(idx int, heapBytes *int64) {
	c := n.children[idx]
	if len(c.items) >= treeMinItems {
		return
	}
	if idx > 0 && len(n.children[idx-1].items) > treeMinItems {
		left := n.children[idx-1]
		before := c.ownHeapBytes()
		lastIdx := len(left.items) - 1
		c.insertItemAt(0, n.items[idx-1])
		n.items[idx-1] = left.items[lastIdx]
		left.items[lastIdx] = Item{}
		left.items = left.items[:lastIdx]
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
	if idx+1 < len(n.children) && len(n.children[idx+1].items) > treeMinItems {
		right := n.children[idx+1]
		before := c.ownHeapBytes()
		c.items = append(c.items, n.items[idx])
		n.items[idx] = right.items[0]
		right.removeItemAt(0)
		if len(right.children) > 0 {
			c.children = append(c.children, right.children[0])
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

func (n *node) mergeChildren(leftIdx int, heapBytes *int64) {
	left := n.children[leftIdx]
	right := n.children[leftIdx+1]
	before := left.ownHeapBytes() + right.ownHeapBytes()
	left.items = append(left.items, n.items[leftIdx])
	left.items = append(left.items, right.items...)
	if len(right.children) > 0 {
		left.children = append(left.children, right.children...)
	}
	*heapBytes += left.ownHeapBytes() - before
	n.removeItemAt(leftIdx)
	n.removeChildAt(leftIdx + 1)
	left.recompute()
}

func (n *node) overlapsAfter(r Range, snapshot logentry.LSN, visits *int) bool {
	if visits != nil {
		*visits++
	}
	if n.maxLSN <= snapshot {
		return false
	}
	if r.Upper != nil && bytes.Compare(n.minLower, r.Upper) >= 0 {
		return false
	}
	if !n.hasInf && bytes.Compare(n.maxEnd, r.Lower) <= 0 {
		return false
	}
	// Every interval in this subtree is non-empty and starts in [r.Lower, r.Upper),
	// so the interval carrying maxLSN > snapshot is guaranteed to overlap r.
	if bytes.Compare(r.Lower, n.minLower) <= 0 && (r.Upper == nil || bytes.Compare(n.maxLower, r.Upper) < 0) {
		return true
	}
	if len(n.children) == 0 {
		for _, it := range n.items {
			if r.Upper != nil && bytes.Compare(it.Range.Lower, r.Upper) >= 0 {
				break
			}
			if it.LSN > snapshot && (it.Range.Upper == nil || bytes.Compare(it.Range.Upper, r.Lower) > 0) {
				return true
			}
		}
		return false
	}
	for i, it := range n.items {
		if n.children[i].overlapsAfter(r, snapshot, visits) {
			return true
		}
		if r.Upper != nil && bytes.Compare(it.Range.Lower, r.Upper) >= 0 {
			return false
		}
		if it.LSN > snapshot && (it.Range.Upper == nil || bytes.Compare(it.Range.Upper, r.Lower) > 0) {
			return true
		}
	}
	return n.children[len(n.items)].overlapsAfter(r, snapshot, visits)
}

func (n *node) anyOverlapAfter(r Range, snapshot logentry.LSN, match func(Range) bool, visits *int) bool {
	if visits != nil {
		*visits++
	}
	if n.maxLSN <= snapshot {
		return false
	}
	if r.Upper != nil && bytes.Compare(n.minLower, r.Upper) >= 0 {
		return false
	}
	if !n.hasInf && bytes.Compare(n.maxEnd, r.Lower) <= 0 {
		return false
	}
	for i, it := range n.items {
		if len(n.children) > 0 && n.children[i].anyOverlapAfter(r, snapshot, match, visits) {
			return true
		}
		if r.Upper != nil && bytes.Compare(it.Range.Lower, r.Upper) >= 0 {
			return false
		}
		if it.LSN > snapshot && (it.Range.Upper == nil || bytes.Compare(it.Range.Upper, r.Lower) > 0) && match(it.Range) {
			return true
		}
	}
	return len(n.children) > 0 && n.children[len(n.items)].anyOverlapAfter(r, snapshot, match, visits)
}

func (n *node) anyPointInRangeAfter(lower, upper []byte, snapshot logentry.LSN, match func(key []byte) bool, visits *int) bool {
	if visits != nil {
		*visits++
	}
	if n.maxLSN <= snapshot || bytes.Compare(n.maxLower, lower) < 0 || bytes.Compare(n.minLower, upper) >= 0 {
		return false
	}
	// first is the first item whose Lower is at or after lower. The child
	// before it holds the items between it and the item before it.
	first := sort.Search(len(n.items), func(i int) bool { return bytes.Compare(n.items[i].Range.Lower, lower) >= 0 })
	for i := first; i <= len(n.items); i++ {
		if len(n.children) > 0 && n.children[i].anyPointInRangeAfter(lower, upper, snapshot, match, visits) {
			return true
		}
		if i == len(n.items) {
			break
		}
		it := n.items[i]
		if bytes.Compare(it.Range.Lower, upper) >= 0 {
			return false
		}
		if it.LSN > snapshot && match(it.Range.Lower) {
			return true
		}
	}
	return false
}

func (n *node) insertItemAt(idx int, it Item) {
	need := len(n.items) + 1
	if need > cap(n.items) {
		items := make([]Item, need, nextTreeItemCap(need))
		copy(items, n.items[:idx])
		copy(items[idx+1:], n.items[idx:])
		n.items = items
	} else {
		n.items = n.items[:need]
		copy(n.items[idx+1:], n.items[idx:])
	}
	n.items[idx] = it
}

func (n *node) removeItemAt(idx int) {
	copy(n.items[idx:], n.items[idx+1:])
	last := len(n.items) - 1
	n.items[last] = Item{}
	n.items = n.items[:last]
}

func (n *node) insertChildAt(idx int, ch *node) {
	need := len(n.children) + 1
	if need > cap(n.children) {
		children := make([]*node, need, nextTreeChildCap(need))
		copy(children, n.children[:idx])
		copy(children[idx+1:], n.children[idx:])
		n.children = children
	} else {
		n.children = n.children[:need]
		copy(n.children[idx+1:], n.children[idx:])
	}
	n.children[idx] = ch
}

func (n *node) removeChildAt(idx int) {
	copy(n.children[idx:], n.children[idx+1:])
	last := len(n.children) - 1
	n.children[last] = nil
	n.children = n.children[:last]
}
