package tablekey_test

import (
	"encoding/binary"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
)

// testTenantType is the tenant type ID of the tenants of the tests.
const testTenantType = 1

// bucketedTenantID appends [2B bucket_id][tenant_id][0x00] for a tenant ID
// that has no byte 00.
func bucketedTenantID(t *testing.T, dst []byte, id string) []byte {
	t.Helper()
	dst = binary.BigEndian.AppendUint16(dst, keyspace.BucketOf(testTenantType, id))
	out, err := keyenc.AppendTenantID(dst, id)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// must returns the key or the span of a call that must not fail.
func must[T any](t *testing.T) func(v T, err error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}
