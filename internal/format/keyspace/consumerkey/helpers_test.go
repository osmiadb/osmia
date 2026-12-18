package consumerkey_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
)

// testTenantType is the tenant type ID of the tenants of the tests.
const testTenantType = 1

// optWhen returns v when has is true, and no value otherwise.
func optWhen[T any](has bool, v T) opt.Val[T] {
	if !has {
		return opt.None[T]()
	}
	return opt.Some(v)
}

// keyOf returns a function that returns a key, and fails t on its error.
func keyOf(t testing.TB) func([]byte, error) []byte {
	return func(key []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
}

// spanOf returns a function that returns a span, and fails t on its error.
func spanOf(t testing.TB) func(keyspace.Span, error) keyspace.Span {
	return func(s keyspace.Span, err error) keyspace.Span {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
}
