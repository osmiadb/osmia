package keyspace_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// FuzzDecodeKeyspaceKeys feeds arbitrary bytes to every KV key and prefix
// decoder in package keyspace, checking bounded allocation and strict
// canonical re-encoding.
func FuzzDecodeKeyspaceKeys(f *testing.F) {
	tenant := keyspace.ForTenant(testTenantType, "tenant-a")
	noTenant := keyspace.NoTenant()
	addErr := func(fn func() ([]byte, error)) {
		b, err := fn()
		if err != nil {
			f.Fatalf("seed build: %v", err)
		}
		f.Add(b)
	}

	addErr(func() ([]byte, error) { return keyspace.IdempotencyKeyPrefix(tenant) })
	f.Add(keyspace.JobKey(7))
	f.Add(keyspace.DescriptorKey(11))
	f.Add(keyspace.NameKey(1, "users"))
	addErr(func() ([]byte, error) { return keyspace.TenantFenceKey(tenant) })
	addErr(func() ([]byte, error) { return keyspace.TenantFenceKey(noTenant) })
	f.Add(keyspace.TokenKey(6))
	f.Add(keyspace.IssuerKey(6))
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		fuzzKeyspaceKeyDecoders(t, data)
	})
}

func fuzzKeyspaceKeyDecoders(t *testing.T, data []byte) {
	t.Helper()
	n := len(data)
	{
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tn, rest, err = keyspace.DecodeIdempotencyKeyPrefix(data) })
		if err == nil {
			checkCanonicalPrefix(t, "idempotency_key prefix", data, rest, func() ([]byte, error) { return keyspace.IdempotencyKeyPrefix(tn) })
		}
	}
	{
		var id ids.JobID
		var err error
		fuzzcheck.Alloc(t, n, func() { id, err = keyspace.DecodeJobKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "job key", data, keyspace.JobKey(id))
		}
	}
	{
		var id ids.ObjectID
		var err error
		fuzzcheck.Alloc(t, n, func() { id, err = keyspace.DecodeDescriptorKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "descriptor key", data, keyspace.DescriptorKey(id))
		}
	}
	{
		var ns ids.ObjectID
		var name string
		var err error
		fuzzcheck.Alloc(t, n, func() { ns, name, err = keyspace.DecodeNameKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "name key", data, keyspace.NameKey(ns, name))
		}
	}
	{
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tn, err = keyspace.DecodeTenantFenceKey(data) })
		if err == nil {
			checkCanonicalKey(t, "tenant_fence key", data, func() ([]byte, error) { return keyspace.TenantFenceKey(tn) })
		}
	}
	{
		var id ids.ObjectID
		var err error
		fuzzcheck.Alloc(t, n, func() { id, err = keyspace.DecodeTokenKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "token key", data, keyspace.TokenKey(id))
		}
	}
	{
		var id ids.ObjectID
		var err error
		fuzzcheck.Alloc(t, n, func() { id, err = keyspace.DecodeIssuerKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "issuer key", data, keyspace.IssuerKey(id))
		}
	}
}

func checkCanonicalKey(t *testing.T, what string, data []byte, reencode func() ([]byte, error)) {
	t.Helper()
	again, err := reencode()
	if err != nil {
		t.Fatalf("%s: re-encode failed: %v", what, err)
	}
	fuzzcheck.SameBytes(t, what, data, again)
}

func checkCanonicalPrefix(t *testing.T, what string, data, rest []byte, reencode func() ([]byte, error)) {
	t.Helper()
	consumed := data[:len(data)-len(rest)]
	again, err := reencode()
	if err != nil {
		t.Fatalf("%s: re-encode failed: %v", what, err)
	}
	fuzzcheck.SameBytes(t, what, consumed, again)
}

// FuzzDecodeTenantFence feeds arbitrary bytes to the decoder of the value of
// the kind tenant_fence, checking bounded allocation and that a value that
// it accepts is the encoding of what it returns.
func FuzzDecodeTenantFence(f *testing.F) {
	for _, s := range tenantFenceSeeds() {
		f.Add(keyspace.EncodeTenantFence(s))
	}
	f.Add([]byte{})
	f.Add(make([]byte, 56))
	f.Add(make([]byte, 58))
	f.Add(append([]byte{0x02}, make([]byte, 56)...))
	f.Add(append([]byte{0x03}, make([]byte, 56)...))
	f.Add(append([]byte{0x04}, make([]byte, 56)...))
	f.Add(append([]byte{0x05}, make([]byte, 56)...))
	f.Add(append([]byte{0x07}, make([]byte, 56)...))
	f.Add(append(append([]byte{0x01}, make([]byte, 56)...), 0x00))
	f.Add(append(append([]byte{0x01}, make([]byte, 56)...), 0x81, 0x00, 'a'))
	f.Add(append(append([]byte{0x01}, make([]byte, 56)...), 0x01, 0xff))
	f.Add(append(append([]byte{0x02}, make([]byte, 56)...), 0x01, 'i'))
	f.Add(append(append([]byte{0x03}, make([]byte, 56)...), 0x01, 'a', 0x01, 'b'))
	f.Add(append(append([]byte{0x06}, make([]byte, 56)...), 0x01, 'i', 0x01, 's'))
	f.Add(append(append([]byte{0x06}, make([]byte, 56)...), 0x01, 'i', 0x81, 0x00, 's'))
	f.Add(append(append([]byte{0x06}, make([]byte, 56)...), 0x01, 'i', 0x01, 0xff))
	f.Add(append(append([]byte{0x06}, make([]byte, 56)...), 0x01, 'i', 0x01, 's', 0x00))
	f.Add(append(append([]byte{0x06}, make([]byte, 56)...), 0x01, 'i', 0x80, 0x01, 'a'))
	f.Add(append(append([]byte{0x06}, make([]byte, 56)...), 0x01, 'i', 0x80, 0x81, 0x00, 'a'))
	f.Fuzz(func(t *testing.T, data []byte) {
		var v keyspace.TenantFence
		var err error
		fuzzcheck.Alloc(t, len(data), func() { v, err = keyspace.DecodeTenantFence(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "tenant_fence value", data, keyspace.EncodeTenantFence(v))
		}
	})
}
