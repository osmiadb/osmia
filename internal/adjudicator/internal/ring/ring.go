// Package ring holds Tree, an ordered set of items with string keys that
// lists its items in cyclic order from any key.
//
// Tree is a B-Tree of order 32, ordered by the keys of its items as byte
// strings. These invariants hold after each call:
//
//   - A node holds at most maxItems items. Each node except the root holds
//     at least minItems items, and the root holds at least one item.
//   - A node that is not a leaf and holds n items has n+1 children, and
//     every leaf is at the same depth.
//   - The keys of the items in the order of the tree increase strictly: no
//     two items share a key.
//   - Len is the number of items, and Bytes is the number of nodes times the
//     size of one node. An empty tree holds no node.
//
// Insert splits each full node on its way down, so it never walks back up.
// Remove gives each node on its way down that holds only minItems items one
// more, by a borrow from a sibling or by a merge with one, so it also never
// walks back up. The shape of the tree depends only on the order of the
// calls: the package uses no map, no clock, and no randomness.
//
// A Tree is not safe for use by several goroutines at once.
package ring

import (
	"slices"
	"strings"
	"unsafe"
)

const (
	order    = 32
	maxItems = order - 1
	minItems = order/2 - 1
)

// Item is an item of a Tree. Key must return the same string for as long as
// the item is in a tree.
type Item interface {
	Key() string
}

// node is one node of a Tree. items[:n] are its items, and children[:n+1]
// its children when it is not a leaf.
type node[T Item] struct {
	items    [maxItems]T
	children [order]*node[T]
	n        int
	leaf     bool
}

// Tree is an ordered set of items. The zero Tree is empty and ready to use.
type Tree[T Item] struct {
	root  *node[T]
	count int
	nodes int
}

func cmpItem[T Item](it T, key string) int { return strings.Compare(it.Key(), key) }

// Len returns the number of items of t.
func (t *Tree[T]) Len() int { return t.count }

// Bytes returns the memory of the nodes of t.
func (t *Tree[T]) Bytes() int64 { return int64(t.nodes) * int64(uintptr(unsafe.Sizeof(*new(node[T])))) }

// Insert adds it to t. It returns false, and changes no item, when t holds an
// item with the key of it.
func (t *Tree[T]) Insert(it T) bool {
	if t.root == nil {
		n := &node[T]{leaf: true, n: 1}
		n.items[0] = it
		t.root = n
		t.nodes = 1
		t.count = 1
		return true
	}
	if t.root.n == maxItems {
		old := t.root
		root := &node[T]{}
		root.children[0] = old
		t.nodes++
		t.splitChild(root, 0)
		t.root = root
	}
	if !t.insertNonFull(t.root, it) {
		return false
	}
	t.count++
	return true
}

// splitChild splits the full child i of parent in two nodes of minItems
// items, and moves the middle item up to parent, which is not full.
func (t *Tree[T]) splitChild(parent *node[T], i int) {
	full := parent.children[i]
	right := &node[T]{leaf: full.leaf, n: minItems}
	t.nodes++
	mid := full.items[minItems]
	copy(right.items[:minItems], full.items[minItems+1:maxItems])
	clear(full.items[minItems:maxItems])
	if !full.leaf {
		copy(right.children[:minItems+1], full.children[minItems+1:order])
		clear(full.children[minItems+1 : order])
	}
	full.n = minItems
	copy(parent.items[i+1:parent.n+1], parent.items[i:parent.n])
	parent.items[i] = mid
	copy(parent.children[i+2:parent.n+2], parent.children[i+1:parent.n+1])
	parent.children[i+1] = right
	parent.n++
}

func (t *Tree[T]) insertNonFull(x *node[T], it T) bool {
	key := it.Key()
	i, found := slices.BinarySearchFunc(x.items[:x.n], key, cmpItem[T])
	if found {
		return false
	}
	if x.leaf {
		copy(x.items[i+1:x.n+1], x.items[i:x.n])
		x.items[i] = it
		x.n++
		return true
	}
	if x.children[i].n == maxItems {
		t.splitChild(x, i)
		switch c := strings.Compare(key, x.items[i].Key()); {
		case c == 0:
			return false
		case c > 0:
			i++
		}
	}
	return t.insertNonFull(x.children[i], it)
}

// Remove deletes the item with the key key from t. It returns false when t
// holds no such item.
func (t *Tree[T]) Remove(key string) bool {
	if t.root == nil {
		return false
	}
	found := t.deleteFrom(t.root, key)
	if found {
		t.count--
	}
	if t.root.n == 0 {
		t.nodes--
		if t.root.leaf {
			t.root = nil
		} else {
			t.root = t.root.children[0]
		}
	}
	return found
}

// deleteFrom deletes the item with the key key from the subtree of x, which
// holds more than minItems items unless it is the root.
func (t *Tree[T]) deleteFrom(x *node[T], key string) bool {
	var zero T
	i, found := slices.BinarySearchFunc(x.items[:x.n], key, cmpItem[T])
	if found {
		if x.leaf {
			copy(x.items[i:x.n-1], x.items[i+1:x.n])
			x.items[x.n-1] = zero
			x.n--
			return true
		}
		if x.children[i].n > minItems {
			pred := rightmost(x.children[i])
			x.items[i] = pred
			return t.deleteFrom(x.children[i], pred.Key())
		}
		if x.children[i+1].n > minItems {
			succ := leftmost(x.children[i+1])
			x.items[i] = succ
			return t.deleteFrom(x.children[i+1], succ.Key())
		}
		t.mergeChildren(x, i)
		return t.deleteFrom(x.children[i], key)
	}
	if x.leaf {
		return false
	}
	if x.children[i].n == minItems {
		switch {
		case i > 0 && x.children[i-1].n > minItems:
			borrowPrev(x, i)
		case i < x.n && x.children[i+1].n > minItems:
			borrowNext(x, i)
		default:
			if i == x.n {
				i--
			}
			t.mergeChildren(x, i)
		}
	}
	return t.deleteFrom(x.children[i], key)
}

func leftmost[T Item](x *node[T]) T {
	for !x.leaf {
		x = x.children[0]
	}
	return x.items[0]
}

func rightmost[T Item](x *node[T]) T {
	for !x.leaf {
		x = x.children[x.n]
	}
	return x.items[x.n-1]
}

// borrowPrev moves the last item of the child i-1 of x up to x, and the item
// of x between the two children down to the front of the child i.
func borrowPrev[T Item](x *node[T], i int) {
	var zero T
	child, left := x.children[i], x.children[i-1]
	copy(child.items[1:child.n+1], child.items[:child.n])
	child.items[0] = x.items[i-1]
	if !child.leaf {
		copy(child.children[1:child.n+2], child.children[:child.n+1])
		child.children[0] = left.children[left.n]
		left.children[left.n] = nil
	}
	x.items[i-1] = left.items[left.n-1]
	left.items[left.n-1] = zero
	left.n--
	child.n++
}

// borrowNext moves the first item of the child i+1 of x up to x, and the
// item of x between the two children down to the end of the child i.
func borrowNext[T Item](x *node[T], i int) {
	var zero T
	child, right := x.children[i], x.children[i+1]
	child.items[child.n] = x.items[i]
	if !child.leaf {
		child.children[child.n+1] = right.children[0]
		copy(right.children[:right.n], right.children[1:right.n+1])
		right.children[right.n] = nil
	}
	x.items[i] = right.items[0]
	copy(right.items[:right.n-1], right.items[1:right.n])
	right.items[right.n-1] = zero
	right.n--
	child.n++
}

// mergeChildren merges the child i+1 of x and the item of x between them
// into the child i. Both children hold minItems items.
func (t *Tree[T]) mergeChildren(x *node[T], i int) {
	var zero T
	left, right := x.children[i], x.children[i+1]
	left.items[minItems] = x.items[i]
	copy(left.items[minItems+1:maxItems], right.items[:minItems])
	if !left.leaf {
		copy(left.children[minItems+1:order], right.children[:minItems+1])
	}
	left.n = maxItems
	copy(x.items[i:x.n-1], x.items[i+1:x.n])
	x.items[x.n-1] = zero
	copy(x.children[i+1:x.n], x.children[i+2:x.n+1])
	x.children[x.n] = nil
	x.n--
	t.nodes--
}

// CollectFrom returns up to limit items of t in cyclic order: from the first
// item whose key is turn or after it, to the last item, and then from the
// first item on, up to the items whose keys are before turn.
func (t *Tree[T]) CollectFrom(turn string, limit int) []T {
	if t.root == nil || limit <= 0 {
		return nil
	}
	out := make([]T, 0, min(t.count, limit))
	ascendGe(t.root, turn, limit, &out)
	if len(out) < limit && turn != "" {
		ascendLt(t.root, turn, limit, &out)
	}
	return out
}

func ascendGe[T Item](x *node[T], turn string, limit int, out *[]T) {
	i, found := slices.BinarySearchFunc(x.items[:x.n], turn, cmpItem[T])
	if !found && !x.leaf {
		ascendGe(x.children[i], turn, limit, out)
	}
	for j := i; j < x.n && len(*out) < limit; j++ {
		*out = append(*out, x.items[j])
		if !x.leaf && len(*out) < limit {
			ascendAll(x.children[j+1], limit, out)
		}
	}
}

func ascendAll[T Item](x *node[T], limit int, out *[]T) {
	for j := 0; j < x.n && len(*out) < limit; j++ {
		if !x.leaf {
			ascendAll(x.children[j], limit, out)
			if len(*out) >= limit {
				return
			}
		}
		*out = append(*out, x.items[j])
	}
	if !x.leaf && len(*out) < limit {
		ascendAll(x.children[x.n], limit, out)
	}
}

func ascendLt[T Item](x *node[T], turn string, limit int, out *[]T) {
	for j := 0; j < x.n && len(*out) < limit; j++ {
		if !x.leaf {
			ascendLt(x.children[j], turn, limit, out)
			if len(*out) >= limit {
				return
			}
		}
		if x.items[j].Key() >= turn {
			return
		}
		*out = append(*out, x.items[j])
	}
	if !x.leaf && len(*out) < limit {
		ascendLt(x.children[x.n], turn, limit, out)
	}
}
