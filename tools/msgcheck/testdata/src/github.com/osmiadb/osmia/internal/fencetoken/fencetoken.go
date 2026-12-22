// Package fencetoken is a stub of internal/fencetoken.
package fencetoken

type Digest struct{ sum [32]byte }

func (d Digest) Sum() [32]byte { return d.sum }

type StaticDigest struct{ sum [32]byte }

func (d StaticDigest) Sum() [32]byte { return d.sum }

type BearerSecret struct{ raw string }

func NewBearerSecret(raw string) BearerSecret { return BearerSecret{raw: raw} }

func (s BearerSecret) Raw() string { return s.raw }

type FenceID struct{ b [16]byte }

func NewFenceID(b [16]byte) FenceID { return FenceID{b: b} }

func (id FenceID) IdentName() string { return "" }
