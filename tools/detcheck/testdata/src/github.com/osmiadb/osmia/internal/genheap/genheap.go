// Package genheap has a generic type and is tracked for transitive facts only.
package genheap

type Heap[T any] struct {
	seen map[string]T
}

func (h *Heap[T]) Push(x T) { // want Push:"ranges over no map"
	for range h.seen {
	}
}
