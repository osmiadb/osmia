// Package opt is a stub of internal/opt.
package opt

type Val[T any] struct {
	v  T
	ok bool
}

func (v Val[T]) Get() (T, bool) { return v.v, v.ok }
