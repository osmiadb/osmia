// Package genwirepkg binds a concrete type to a generic interface.
package genwirepkg

import "github.com/osmiadb/osmia/internal/storage/genifacepkg"

type badSink struct {
	m map[string]int
}

func (b *badSink) Put(int) { // want Put:"ranges over no map"
	for range b.m { // want `ranges over no map`
	}
}

func wire() genifacepkg.Sink[int] { // want wire:"binds .*badSink.Put to deterministic interface method Put"
	return &badSink{} // want `binds .*badSink\.Put to deterministic interface method Put`
}
