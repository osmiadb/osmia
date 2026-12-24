package adjudicator

import (
	"bytes"
	"sort"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

const (
	treeOrder    = 32
	treeMaxItems = treeOrder - 1
	treeMinItems = treeOrder/2 - 1
)

// keyRange is a range of keys that the history and the bitmap cache keep:
// the keys from Lower up to Upper. Lower is in the range, and Upper is not. A
// nil Upper is after every key. It holds the two ends alone, because a write
// range never has the rows of a reverse bitmap read.
type keyRange struct {
	Lower, Upper []byte
}

// intervalItem is one non-empty write interval and the highest live LSN that
// wrote it.
type intervalItem struct {
	rng keyRange
	lsn logentry.LSN
}

// intervalNode is a node of an intervalTree. Every node holds at least one
// item, ordered lexicographically by (Lower, Upper) with Upper == nil treated
// as +infinity. Summary fields cover the node's own items and all descendant
// subtrees.
type intervalNode struct {
	items    []intervalItem
	children []*intervalNode

	minLower []byte
	maxLower []byte
	maxEnd   []byte
	hasInf   bool
	maxLSN   logentry.LSN
}

// intervalTree is a maxLSN-augmented slice-backed Interval B-Tree storing
// non-empty half-open write ranges deduplicated by (Lower, Upper).
type intervalTree struct {
	root  *intervalNode
	count int
}

// compareRange orders ranges lexicographically by (Lower, Upper), treating a
// nil Upper as greater than every finite byte slice.
func compareRange(a, b keyRange) int {
	if c := bytes.Compare(a.Lower, b.Lower); c != 0 {
		return c
	}
	if a.Upper == nil && b.Upper == nil {
		return 0
	}
	if a.Upper == nil {
		return 1
	}
	if b.Upper == nil {
		return -1
	}
	return bytes.Compare(a.Upper, b.Upper)
}

// upsert inserts r with lsn, or raises the stored LSN of r if r is already
// present and lsn is higher. r must be non-empty. It returns the LSN that the
// tree held for r before, and whether it held r.
func (t *intervalTree) upsert(r keyRange, lsn logentry.LSN) (logentry.LSN, bool) {
	if t.root == nil {
		n := &intervalNode{
			items: []intervalItem{{rng: r, lsn: lsn}},
		}
		n.recompute()
		t.root = n
		t.count = 1
		return 0, false
	}
	promoted, right, prev, inserted := t.root.upsert(r, lsn)
	if inserted {
		t.count++
	}
	if right != nil {
		root := &intervalNode{
			items:    []intervalItem{promoted},
			children: []*intervalNode{t.root, right},
		}
		root.recompute()
		t.root = root
	}
	return prev, !inserted
}

// deleteIfLSN removes r only when r is present and its stored LSN equals lsn.
func (t *intervalTree) deleteIfLSN(r keyRange, lsn logentry.LSN) bool {
	if t.root == nil {
		return false
	}
	if !t.root.deleteIfLSN(r, lsn) {
		return false
	}
	t.count--
	if len(t.root.items) == 0 {
		if len(t.root.children) > 0 {
			t.root = t.root.children[0]
		} else {
			t.root = nil
		}
	}
	return true
}

// lookupLSN returns the stored LSN for the exact range r, or false if absent.
func (t *intervalTree) lookupLSN(r keyRange) (logentry.LSN, bool) {
	for n := t.root; n != nil; {
		idx, found := n.find(r)
		if found {
			return n.items[idx].lsn, true
		}
		if len(n.children) == 0 {
			return 0, false
		}
		n = n.children[idx]
	}
	return 0, false
}

// overlapsAfter reports whether any interval in t with LSN > snapshot overlaps
// the non-empty range r.
func (t *intervalTree) overlapsAfter(r keyRange, snapshot logentry.LSN) bool {
	return t.overlapsAfterVisits(r, snapshot, nil)
}

// overlapsAfterVisits behaves like overlapsAfter and adds the number of
// visited nodes to *visits when visits is not nil.
func (t *intervalTree) overlapsAfterVisits(r keyRange, snapshot logentry.LSN, visits *int) bool {
	if t.root == nil {
		return false
	}
	return t.root.overlapsAfter(r, snapshot, visits)
}

// anyOverlapAfter reports whether match holds for an interval in t with LSN
// > snapshot that overlaps the non-empty range r.
func (t *intervalTree) anyOverlapAfter(r keyRange, snapshot logentry.LSN, match func(keyRange) bool, visits *int) bool {
	if t.root == nil {
		return false
	}
	return t.root.anyOverlapAfter(r, snapshot, match, visits)
}

// anyPointInRangeAfter reports whether match holds for an interval in t with
// LSN > snapshot whose Lower is from lower up to upper: lower is in the
// range, and upper is not. It is the query of a tree of points, whose
// intervals overlap the range exactly when their Lower is in it.
func (t *intervalTree) anyPointInRangeAfter(lower, upper []byte, snapshot logentry.LSN, match func(key []byte) bool, visits *int) bool {
	if t.root == nil {
		return false
	}
	return t.root.anyPointInRangeAfter(lower, upper, snapshot, match, visits)
}

func (n *intervalNode) find(r keyRange) (int, bool) {
	lo, hi := 0, len(n.items)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		c := compareRange(n.items[mid].rng, r)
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

func (n *intervalNode) recompute() {
	if len(n.children) == 0 {
		n.minLower = n.items[0].rng.Lower
		n.maxLower = n.items[len(n.items)-1].rng.Lower
	} else {
		n.minLower = n.children[0].minLower
		n.maxLower = n.children[len(n.children)-1].maxLower
	}
	var maxEnd []byte
	var hasInf bool
	var maxLSN logentry.LSN
	for _, it := range n.items {
		if it.lsn > maxLSN {
			maxLSN = it.lsn
		}
		if it.rng.Upper == nil {
			hasInf = true
			maxEnd = nil
		} else if !hasInf && (maxEnd == nil || bytes.Compare(it.rng.Upper, maxEnd) > 0) {
			maxEnd = it.rng.Upper
		}
	}
	for _, ch := range n.children {
		if ch.maxLSN > maxLSN {
			maxLSN = ch.maxLSN
		}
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
func (n *intervalNode) upsert(r keyRange, lsn logentry.LSN) (intervalItem, *intervalNode, logentry.LSN, bool) {
	idx, found := n.find(r)
	if found {
		prev := n.items[idx].lsn
		if lsn > prev {
			n.items[idx].lsn = lsn
			if lsn > n.maxLSN {
				n.maxLSN = lsn
			}
		}
		return intervalItem{}, nil, prev, false
	}
	if len(n.children) == 0 {
		n.insertItemAt(idx, intervalItem{rng: r, lsn: lsn})
		if len(n.items) > treeMaxItems {
			promoted, right := n.split()
			return promoted, right, 0, true
		}
		n.recompute()
		return intervalItem{}, nil, 0, true
	}
	promoted, right, prev, inserted := n.children[idx].upsert(r, lsn)
	if !inserted {
		if lsn > n.maxLSN {
			n.maxLSN = lsn
		}
		return intervalItem{}, nil, prev, false
	}
	if right != nil {
		n.insertItemAt(idx, promoted)
		n.insertChildAt(idx+1, right)
		if len(n.items) > treeMaxItems {
			up, sib := n.split()
			return up, sib, 0, true
		}
	}
	n.recompute()
	return intervalItem{}, nil, 0, true
}

func (n *intervalNode) split() (intervalItem, *intervalNode) {
	mid := len(n.items) / 2
	promoted := n.items[mid]

	rightItems := make([]intervalItem, len(n.items)-mid-1)
	copy(rightItems, n.items[mid+1:])
	clear(n.items[mid:])
	n.items = n.items[:mid]

	right := &intervalNode{items: rightItems}
	if len(n.children) > 0 {
		rightChildren := make([]*intervalNode, len(n.children)-mid-1)
		copy(rightChildren, n.children[mid+1:])
		clear(n.children[mid+1:])
		n.children = n.children[:mid+1]
		right.children = rightChildren
	}
	n.recompute()
	right.recompute()
	return promoted, right
}

func (n *intervalNode) deleteIfLSN(r keyRange, lsn logentry.LSN) bool {
	idx, found := n.find(r)
	if found {
		if n.items[idx].lsn != lsn {
			return false
		}
		if len(n.children) == 0 {
			n.removeItemAt(idx)
			if len(n.items) > 0 {
				n.recompute()
			}
			return true
		}
		n.items[idx] = n.children[idx].removeMax()
		n.rebalanceChild(idx)
		if len(n.items) > 0 {
			n.recompute()
		}
		return true
	}
	if len(n.children) == 0 {
		return false
	}
	if !n.children[idx].deleteIfLSN(r, lsn) {
		return false
	}
	n.rebalanceChild(idx)
	if len(n.items) > 0 {
		n.recompute()
	}
	return true
}

func (n *intervalNode) removeMax() intervalItem {
	if len(n.children) == 0 {
		last := len(n.items) - 1
		it := n.items[last]
		n.items[last] = intervalItem{}
		n.items = n.items[:last]
		if len(n.items) > 0 {
			n.recompute()
		}
		return it
	}
	lastChild := len(n.children) - 1
	it := n.children[lastChild].removeMax()
	n.rebalanceChild(lastChild)
	if len(n.items) > 0 {
		n.recompute()
	}
	return it
}

func (n *intervalNode) rebalanceChild(idx int) {
	c := n.children[idx]
	if len(c.items) >= treeMinItems {
		return
	}
	if idx > 0 && len(n.children[idx-1].items) > treeMinItems {
		left := n.children[idx-1]
		lastIdx := len(left.items) - 1
		c.insertItemAt(0, n.items[idx-1])
		n.items[idx-1] = left.items[lastIdx]
		left.items[lastIdx] = intervalItem{}
		left.items = left.items[:lastIdx]
		if len(left.children) > 0 {
			lastChild := len(left.children) - 1
			c.insertChildAt(0, left.children[lastChild])
			left.children[lastChild] = nil
			left.children = left.children[:lastChild]
		}
		left.recompute()
		c.recompute()
		return
	}
	if idx+1 < len(n.children) && len(n.children[idx+1].items) > treeMinItems {
		right := n.children[idx+1]
		c.items = append(c.items, n.items[idx])
		n.items[idx] = right.items[0]
		right.removeItemAt(0)
		if len(right.children) > 0 {
			c.children = append(c.children, right.children[0])
			right.removeChildAt(0)
		}
		c.recompute()
		right.recompute()
		return
	}
	if idx > 0 {
		n.mergeChildren(idx - 1)
	} else {
		n.mergeChildren(idx)
	}
}

func (n *intervalNode) mergeChildren(leftIdx int) {
	left := n.children[leftIdx]
	right := n.children[leftIdx+1]
	left.items = append(left.items, n.items[leftIdx])
	left.items = append(left.items, right.items...)
	if len(right.children) > 0 {
		left.children = append(left.children, right.children...)
	}
	n.removeItemAt(leftIdx)
	n.removeChildAt(leftIdx + 1)
	left.recompute()
}

func (n *intervalNode) overlapsAfter(r keyRange, snapshot logentry.LSN, visits *int) bool {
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
			if r.Upper != nil && bytes.Compare(it.rng.Lower, r.Upper) >= 0 {
				break
			}
			if it.lsn > snapshot && (it.rng.Upper == nil || bytes.Compare(it.rng.Upper, r.Lower) > 0) {
				return true
			}
		}
		return false
	}
	for i, it := range n.items {
		if n.children[i].overlapsAfter(r, snapshot, visits) {
			return true
		}
		if r.Upper != nil && bytes.Compare(it.rng.Lower, r.Upper) >= 0 {
			return false
		}
		if it.lsn > snapshot && (it.rng.Upper == nil || bytes.Compare(it.rng.Upper, r.Lower) > 0) {
			return true
		}
	}
	return n.children[len(n.items)].overlapsAfter(r, snapshot, visits)
}

func (n *intervalNode) anyOverlapAfter(r keyRange, snapshot logentry.LSN, match func(keyRange) bool, visits *int) bool {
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
		if r.Upper != nil && bytes.Compare(it.rng.Lower, r.Upper) >= 0 {
			return false
		}
		if it.lsn > snapshot && (it.rng.Upper == nil || bytes.Compare(it.rng.Upper, r.Lower) > 0) && match(it.rng) {
			return true
		}
	}
	return len(n.children) > 0 && n.children[len(n.items)].anyOverlapAfter(r, snapshot, match, visits)
}

func (n *intervalNode) anyPointInRangeAfter(lower, upper []byte, snapshot logentry.LSN, match func(key []byte) bool, visits *int) bool {
	if visits != nil {
		*visits++
	}
	if n.maxLSN <= snapshot || bytes.Compare(n.maxLower, lower) < 0 || bytes.Compare(n.minLower, upper) >= 0 {
		return false
	}
	// first is the first item whose Lower is at or after lower. The child
	// before it holds the items between it and the item before it.
	first := sort.Search(len(n.items), func(i int) bool { return bytes.Compare(n.items[i].rng.Lower, lower) >= 0 })
	for i := first; i <= len(n.items); i++ {
		if len(n.children) > 0 && n.children[i].anyPointInRangeAfter(lower, upper, snapshot, match, visits) {
			return true
		}
		if i == len(n.items) {
			break
		}
		it := n.items[i]
		if bytes.Compare(it.rng.Lower, upper) >= 0 {
			return false
		}
		if it.lsn > snapshot && match(it.rng.Lower) {
			return true
		}
	}
	return false
}

func (n *intervalNode) insertItemAt(idx int, it intervalItem) {
	n.items = append(n.items, intervalItem{})
	copy(n.items[idx+1:], n.items[idx:])
	n.items[idx] = it
}

func (n *intervalNode) removeItemAt(idx int) {
	copy(n.items[idx:], n.items[idx+1:])
	last := len(n.items) - 1
	n.items[last] = intervalItem{}
	n.items = n.items[:last]
}

func (n *intervalNode) insertChildAt(idx int, ch *intervalNode) {
	n.children = append(n.children, nil)
	copy(n.children[idx+1:], n.children[idx:])
	n.children[idx] = ch
}

func (n *intervalNode) removeChildAt(idx int) {
	copy(n.children[idx:], n.children[idx+1:])
	last := len(n.children) - 1
	n.children[last] = nil
	n.children = n.children[:last]
}
