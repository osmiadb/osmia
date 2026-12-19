// Package fencetoken is a stub of internal/fencetoken.
package fencetoken

type FenceID struct{ b [16]byte }

func NewFenceID(b [16]byte) FenceID { return FenceID{b: b} }

func (id FenceID) IdentName() string { return "" }
