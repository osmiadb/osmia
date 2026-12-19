// Package fencetoken is a stub of internal/fencetoken.
package fencetoken

type Digest struct{ sum [32]byte }

func (d Digest) Sum() [32]byte { return d.sum }

type FenceID struct{ b [16]byte }

func NewFenceID(b [16]byte) FenceID { return FenceID{b: b} }

func (id FenceID) IdentName() string { return "" }
