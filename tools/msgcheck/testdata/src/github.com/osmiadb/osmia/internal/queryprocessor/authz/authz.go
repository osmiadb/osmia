// Package authz is a stub of internal/queryprocessor/authz.
package authz

type TokenDigest struct{ sum [32]byte }

func (d TokenDigest) Sum() [32]byte { return d.sum }
