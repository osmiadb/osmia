// Package usesgeneric uses methods of instantiated generic types.
package usesgeneric

import "github.com/osmiadb/osmia/internal/genheap"

func PushImported(h *genheap.Heap[int]) { // want PushImported:"uses Push"
	h.Push(1) // want `uses .*genheap\.Heap\[T\]\)\.Push which the state machine ranges over no map`
}

type local[T any] struct {
	seen map[string]T
}

func (l *local[T]) put() { // want put:"ranges over no map"
	for range l.seen { // want `ranges over no map`
	}
}

func PutLocal(l *local[int]) { // want PutLocal:"uses put"
	l.put()
}
