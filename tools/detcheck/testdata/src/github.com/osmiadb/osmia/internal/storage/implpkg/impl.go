package implpkg

import "weak"

type BadStore struct {
	m map[string]int
}

func (b *BadStore) Apply() { // want Apply:"ranges over no map"
	for range b.m { // want `ranges over no map`
	}
}

func (b *BadStore) Read() {}

func (b *BadStore) Step() { // want Step:"ranges over no map"
	for range b.m { // want `ranges over no map`
	}
}

type GoodStore struct{}

func (*GoodStore) Apply() {}
func (*GoodStore) Read()  {}
func (*GoodStore) Step()  {}

type BadReadOnly struct {
	m map[string]int
}

func (*BadReadOnly) Apply() {}
func (b *BadReadOnly) Read() { // want Read:"ranges over no map"
	for range b.m { // want `ranges over no map`
	}
}

type BadWeakStore struct {
	x int
}

func (b *BadWeakStore) Apply() { // want Apply:"calls no weak.Make"
	_ = weak.Make(&b.x) // want `calls no weak\.Make`
}
func (*BadWeakStore) Read() {}
func (*BadWeakStore) Step() {}
