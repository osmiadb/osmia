package keyspace_test

import "github.com/osmiadb/osmia/internal/opt"

// optWhen returns v when has is true, and no value otherwise.
func optWhen[T any](has bool, v T) opt.Val[T] {
	if !has {
		return opt.None[T]()
	}
	return opt.Some(v)
}
