// Package heapx holds Heap, a binary heap of values of one type.
//
// A Heap keeps its items in a slice in the order of a binary heap: the item
// at index i is not after the items at 2i+1 and 2i+2 by the less function
// of the heap. Peek and Pop give the first item. Push, Pop, Remove, Fix and
// Replace take O(log n) comparisons; Peek and Len take O(1). The items stay
// in their own type, so a Push boxes no item in an interface.
//
// A Heap breaks no ties. When less orders neither of two items before the
// other, which of them comes first depends on the calls that made the heap.
// The same calls on the same items make the same moves, so the order is the
// same from run to run. A caller that needs an order of such items puts it
// in less. The moves are those of container/heap, so a Heap orders tied
// items as a container/heap adapter does after the same calls.
//
// A Heap made by NewIndexed calls its place function with each item that
// moves and the index to which it moved, before the call that moved it
// returns. It calls place with -1 for an item that leaves the heap. So the
// index that place gave last for an item in the heap is its index: the
// index that Fix and Remove take.
package heapx

import "iter"

// Heap is a binary heap with the first item by less on top. The zero Heap
// has no less function and panics on the first comparison: New and
// NewIndexed make a Heap.
type Heap[T any] struct {
	items []T
	less  func(a, b T) bool
	// place is nil for a Heap made by New.
	place func(x T, i int)
}

// New returns an empty Heap ordered by less: less(a, b) reports whether a
// comes before b.
func New[T any](less func(a, b T) bool) Heap[T] {
	return Heap[T]{less: less}
}

// NewIndexed returns an empty Heap ordered by less, which calls place with
// each item that moves and its new index, and with -1 for an item that
// leaves the heap.
func NewIndexed[T any](less func(a, b T) bool, place func(x T, i int)) Heap[T] {
	return Heap[T]{less: less, place: place}
}

// Len returns the number of items of h.
func (h *Heap[T]) Len() int { return len(h.items) }

// Peek returns the first item of h, or false when h is empty.
func (h *Heap[T]) Peek() (T, bool) {
	if len(h.items) == 0 {
		var zero T
		return zero, false
	}
	return h.items[0], true
}

// Push adds x to h.
func (h *Heap[T]) Push(x T) {
	n := len(h.items)
	h.items = append(h.items, x)
	h.placed(n)
	h.up(n)
}

// Pop removes the first item of h and returns it, or returns false when h
// is empty.
func (h *Heap[T]) Pop() (T, bool) {
	n := len(h.items) - 1
	if n < 0 {
		var zero T
		return zero, false
	}
	h.swap(0, n)
	h.down(0, n)
	return h.removeLast(), true
}

// Remove removes the item at the index i of h and returns it. It panics
// when i is not an index of h.
func (h *Heap[T]) Remove(i int) T {
	n := len(h.items) - 1
	if n != i {
		h.swap(i, n)
		if !h.down(i, n) {
			h.up(i)
		}
	}
	return h.removeLast()
}

// Fix moves the item at the index i of h to its place after the order of
// that item changed. It panics when i is not an index of h.
func (h *Heap[T]) Fix(i int) {
	_ = h.items[i]
	if !h.down(i, len(h.items)) {
		h.up(i)
	}
}

// Replace puts x at the index i of h in place of the item there, and moves
// x to its place. A Heap made by NewIndexed calls place with -1 for the
// item that x replaces. It panics when i is not an index of h.
func (h *Heap[T]) Replace(i int, x T) {
	old := h.items[i]
	h.items[i] = x
	if h.place != nil {
		h.place(old, -1)
	}
	h.placed(i)
	h.Fix(i)
}

// All returns an iterator over the items of h, in the order of the slice of
// the heap, not in the order of less. The iterator must not change h.
func (h *Heap[T]) All() iter.Seq[T] {
	return func(yield func(T) bool) {
		for _, x := range h.items {
			if !yield(x) {
				return
			}
		}
	}
}

// Clear removes every item of h, and keeps the memory of the slice for the
// next items.
func (h *Heap[T]) Clear() {
	if h.place != nil {
		for _, x := range h.items {
			h.place(x, -1)
		}
	}
	clear(h.items)
	h.items = h.items[:0]
}

// Take removes every item of h and returns them, in the order of the slice
// of the heap. The returned slice is the caller's: h makes a new slice for
// the next items.
func (h *Heap[T]) Take() []T {
	items := h.items
	h.items = nil
	if h.place != nil {
		for _, x := range items {
			h.place(x, -1)
		}
	}
	return items
}

func (h *Heap[T]) placed(i int) {
	if h.place != nil {
		h.place(h.items[i], i)
	}
}

func (h *Heap[T]) swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	if h.place != nil {
		h.place(h.items[i], i)
		h.place(h.items[j], j)
	}
}

func (h *Heap[T]) removeLast() T {
	n := len(h.items) - 1
	x := h.items[n]
	var zero T
	h.items[n] = zero
	h.items = h.items[:n]
	if h.place != nil {
		h.place(x, -1)
	}
	return x
}

func (h *Heap[T]) up(j int) {
	for {
		i := (j - 1) / 2 // parent
		if i == j || !h.less(h.items[j], h.items[i]) {
			break
		}
		h.swap(i, j)
		j = i
	}
}

// down moves the item at i0 down within the first n items, and reports
// whether it moved.
func (h *Heap[T]) down(i0, n int) bool {
	i := i0
	for {
		j1 := 2*i + 1
		if j1 >= n || j1 < 0 { // j1 < 0 after int overflow
			break
		}
		j := j1 // left child
		if j2 := j1 + 1; j2 < n && h.less(h.items[j2], h.items[j1]) {
			j = j2 // right child
		}
		if !h.less(h.items[j], h.items[i]) {
			break
		}
		h.swap(i, j)
		i = j
	}
	return i > i0
}
