package watchreg

import (
	"bytes"
	"sort"

	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
)

const (
	treeOrder    = 32
	treeMaxItems = treeOrder - 1
	treeMinItems = treeOrder/2 - 1
)

// keyRange is a non-empty half-open key interval [Lower, Upper). A nil Upper
// extends past every finite key.
type keyRange struct {
	Lower, Upper []byte
}

func isEmptyRange(r keyRange) bool {
	return r.Upper != nil && bytes.Compare(r.Lower, r.Upper) >= 0
}

func isPointRange(r keyRange) bool {
	return len(r.Upper) == len(r.Lower)+1 && r.Upper[len(r.Lower)] == 0 && bytes.Equal(r.Lower, r.Upper[:len(r.Lower)])
}

func cloneRange(r keyRange) keyRange {
	lower := bytes.Clone(r.Lower)
	if lower == nil {
		lower = []byte{}
	}
	var upper []byte
	if r.Upper != nil {
		upper = bytes.Clone(r.Upper)
	}
	return keyRange{Lower: lower, Upper: upper}
}

// intervalRef links one watchEntry into one intervalBucket with O(1) unlink.
// reversePrefix and reverseRows are populated only for buckets inside a
// reverse bitmap tree.
type intervalRef struct {
	entry         *watchEntry
	tree          *intervalTree
	bucket        *intervalBucket
	prev          *intervalRef
	next          *intervalRef
	reversePrefix []byte
	reverseRows   *bitmap.RoaringBitmap
}

// intervalBucket groups all active watches that share the exact same keyRange
// inside an intervalTree. Heap-allocating the bucket keeps intervalRef.bucket
// valid across B-Tree splits, merges, and item moves.
type intervalBucket struct {
	rng  keyRange
	head *intervalRef
	tail *intervalRef
}

func (b *intervalBucket) appendRef(ref *intervalRef) {
	ref.bucket = b
	ref.prev = b.tail
	ref.next = nil
	if b.tail != nil {
		b.tail.next = ref
	} else {
		b.head = ref
	}
	b.tail = ref
}

// unlinkRef removes ref from its bucket and reports whether the bucket is now
// empty.
func (b *intervalBucket) unlinkRef(ref *intervalRef) bool {
	if ref.prev != nil {
		ref.prev.next = ref.next
	} else {
		b.head = ref.next
	}
	if ref.next != nil {
		ref.next.prev = ref.prev
	} else {
		b.tail = ref.prev
	}
	ref.prev = nil
	ref.next = nil
	ref.bucket = nil
	return b.head == nil
}

type intervalItem struct {
	rng    keyRange
	bucket *intervalBucket
}

// intervalNode is a node of an order-32 maxEnd-augmented Interval B-Tree.
// Items are sorted lexicographically by (Lower, Upper) with Upper == nil
// ordered after every finite byte slice.
type intervalNode struct {
	items    []intervalItem
	children []*intervalNode

	minLower []byte
	maxLower []byte
	maxEnd   []byte
	hasInf   bool
}

// intervalTree stores non-empty half-open key intervals deduplicated by
// (Lower, Upper).
type intervalTree struct {
	root  *intervalNode
	count int
}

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

// upsertBucket returns the existing bucket for r or inserts and returns a new
// one. r must be non-empty and its slices must already be owned by the caller.
func (t *intervalTree) upsertBucket(r keyRange) *intervalBucket {
	if t.root == nil {
		b := &intervalBucket{rng: r}
		n := &intervalNode{
			items: []intervalItem{{rng: r, bucket: b}},
		}
		n.recompute()
		t.root = n
		t.count = 1
		return b
	}
	promoted, right, b, inserted := t.root.upsert(r)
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
	return b
}

// deleteBucket removes b from t when b is still stored at b.rng.
func (t *intervalTree) deleteBucket(b *intervalBucket) bool {
	if t.root == nil || b == nil {
		return false
	}
	if !t.root.deleteBucket(b) {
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

// collectOverlapping visits every bucket in t whose interval overlaps w. When
// visits is non-nil, *visits is incremented once per inspected tree node.
// Callers must not mutate t from fn.
func (t *intervalTree) collectOverlapping(w keyRange, visits *int, fn func(*intervalBucket)) {
	if t.root == nil || isEmptyRange(w) {
		return
	}
	t.root.collectOverlapping(w, visits, fn)
}

// collectPointsInRange visits every point bucket [k, k\x00) in t with
// w.Lower <= k and (w.Upper == nil || k < w.Upper). When visits is non-nil,
// *visits is incremented once per inspected tree node. Callers must not mutate
// t from fn.
func (t *intervalTree) collectPointsInRange(w keyRange, visits *int, fn func(*intervalBucket)) {
	if t.root == nil || isEmptyRange(w) {
		return
	}
	t.root.collectPointsInRange(w, visits, fn)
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
	for _, it := range n.items {
		if it.rng.Upper == nil {
			hasInf = true
			maxEnd = nil
		} else if !hasInf && (maxEnd == nil || bytes.Compare(it.rng.Upper, maxEnd) > 0) {
			maxEnd = it.rng.Upper
		}
	}
	for _, ch := range n.children {
		if ch.hasInf {
			hasInf = true
			maxEnd = nil
		} else if !hasInf && (maxEnd == nil || bytes.Compare(ch.maxEnd, maxEnd) > 0) {
			maxEnd = ch.maxEnd
		}
	}
	n.maxEnd = maxEnd
	n.hasInf = hasInf
}

func (n *intervalNode) upsert(r keyRange) (intervalItem, *intervalNode, *intervalBucket, bool) {
	idx, found := n.find(r)
	if found {
		return intervalItem{}, nil, n.items[idx].bucket, false
	}
	if len(n.children) == 0 {
		b := &intervalBucket{rng: r}
		n.insertItemAt(idx, intervalItem{rng: r, bucket: b})
		if len(n.items) > treeMaxItems {
			promoted, right := n.split()
			return promoted, right, b, true
		}
		n.recompute()
		return intervalItem{}, nil, b, true
	}
	promoted, right, b, inserted := n.children[idx].upsert(r)
	if !inserted {
		return intervalItem{}, nil, b, false
	}
	if right != nil {
		n.insertItemAt(idx, promoted)
		n.insertChildAt(idx+1, right)
		if len(n.items) > treeMaxItems {
			up, sib := n.split()
			return up, sib, b, true
		}
	}
	n.recompute()
	return intervalItem{}, nil, b, true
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

func (n *intervalNode) deleteBucket(b *intervalBucket) bool {
	idx, found := n.find(b.rng)
	if found {
		if n.items[idx].bucket != b {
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
	if !n.children[idx].deleteBucket(b) {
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

func (n *intervalNode) collectOverlapping(w keyRange, visits *int, fn func(*intervalBucket)) {
	if visits != nil {
		*visits++
	}
	if w.Upper != nil && bytes.Compare(n.minLower, w.Upper) >= 0 {
		return
	}
	if !n.hasInf && bytes.Compare(n.maxEnd, w.Lower) <= 0 {
		return
	}
	if len(n.children) == 0 {
		for _, it := range n.items {
			if w.Upper != nil && bytes.Compare(it.rng.Lower, w.Upper) >= 0 {
				return
			}
			if it.rng.Upper == nil || bytes.Compare(it.rng.Upper, w.Lower) > 0 {
				fn(it.bucket)
			}
		}
		return
	}
	for i, it := range n.items {
		n.children[i].collectOverlapping(w, visits, fn)
		if w.Upper != nil && bytes.Compare(it.rng.Lower, w.Upper) >= 0 {
			return
		}
		if it.rng.Upper == nil || bytes.Compare(it.rng.Upper, w.Lower) > 0 {
			fn(it.bucket)
		}
	}
	n.children[len(n.items)].collectOverlapping(w, visits, fn)
}

func (n *intervalNode) collectPointsInRange(w keyRange, visits *int, fn func(*intervalBucket)) {
	if visits != nil {
		*visits++
	}
	if bytes.Compare(n.maxLower, w.Lower) < 0 {
		return
	}
	if w.Upper != nil && bytes.Compare(n.minLower, w.Upper) >= 0 {
		return
	}
	first := sort.Search(len(n.items), func(i int) bool { return bytes.Compare(n.items[i].rng.Lower, w.Lower) >= 0 })
	for i := first; i <= len(n.items); i++ {
		if len(n.children) > 0 {
			n.children[i].collectPointsInRange(w, visits, fn)
		}
		if i == len(n.items) {
			break
		}
		it := n.items[i]
		if w.Upper != nil && bytes.Compare(it.rng.Lower, w.Upper) >= 0 {
			return
		}
		fn(it.bucket)
	}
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
