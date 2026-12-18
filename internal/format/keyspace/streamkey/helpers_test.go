package streamkey_test

import "github.com/osmiadb/osmia/internal/opt"

// testTenantType is the tenant type ID of the tenants of the tests.
const testTenantType = 1

// optWhen returns v when has is true, and no value otherwise.
func optWhen[T any](has bool, v T) opt.Val[T] {
	if !has {
		return opt.None[T]()
	}
	return opt.Some(v)
}
