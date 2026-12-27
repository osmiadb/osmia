// Package genifacepkg invokes a method of a generic interface.
package genifacepkg

type Sink[T any] interface {
	Put(T) // want Put:"required deterministic by"
}

func Feed(s Sink[int]) {
	s.Put(1)
}
