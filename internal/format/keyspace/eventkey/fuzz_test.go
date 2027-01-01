package eventkey_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// FuzzDecodeEventKey feeds arbitrary bytes to every event_entry and event_meta
// key decoder in package eventkey, checking bounded allocation and canonical
// re-encoding.
func FuzzDecodeEventKey(f *testing.F) {
	tenant := keyspace.ForTenant(testTenantType, "tenant-a")
	addErr := func(fn func() ([]byte, error)) {
		b, err := fn()
		if err != nil {
			f.Fatalf("seed build: %v", err)
		}
		f.Add(b)
	}
	addErr(func() ([]byte, error) { return eventkey.EventTenantStatsKey(3, tenant) })
	addErr(func() ([]byte, error) { return eventkey.EventTenantStatsKey(3, keyspace.NoTenant()) })
	addErr(func() ([]byte, error) { return eventkey.EventBySeqKey(3, tenant, 1) })
	addErr(func() ([]byte, error) { return eventkey.EventByEmittedAtKey(3, tenant, -1, 1) })
	f.Add(eventkey.EventShardStatsKey(3))
	f.Add(eventkey.EventShardAgeKey(3, 10, 2))
	addErr(func() ([]byte, error) { return eventkey.EventShardMinPosKey(3, 10, tenant) })
	f.Add(eventkey.EventDiffPendingKey(3))
	f.Add([]byte{})
	f.Add([]byte{0x2e})
	f.Add([]byte{0x2f})
	f.Add([]byte{0xff, 0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		n := len(data)
		{
			var id ids.ObjectID
			var tn keyspace.Tenant
			var err error
			fuzzcheck.Alloc(t, n, func() { id, tn, err = eventkey.DecodeEventTenantStatsKey(data) })
			if err == nil {
				checkCanonical(t, "event tenant stats key", data, func() ([]byte, error) { return eventkey.EventTenantStatsKey(id, tn) })
			}
		}
		{
			var id ids.ObjectID
			var tn keyspace.Tenant
			var seq ids.StreamSeq
			var err error
			fuzzcheck.Alloc(t, n, func() { id, tn, seq, err = eventkey.DecodeEventBySeqKey(data) })
			if err == nil {
				checkCanonical(t, "event by seq key", data, func() ([]byte, error) { return eventkey.EventBySeqKey(id, tn, seq) })
			}
		}
		{
			var id ids.ObjectID
			var tn keyspace.Tenant
			var at ids.EpochMicros
			var seq ids.StreamSeq
			var err error
			fuzzcheck.Alloc(t, n, func() { id, tn, at, seq, err = eventkey.DecodeEventByEmittedAtKey(data) })
			if err == nil {
				checkCanonical(t, "event by emitted_at key", data, func() ([]byte, error) { return eventkey.EventByEmittedAtKey(id, tn, at, seq) })
			}
		}
		{
			var id ids.ObjectID
			var err error
			fuzzcheck.Alloc(t, n, func() { id, err = eventkey.DecodeEventShardStatsKey(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "event shard stats key", data, eventkey.EventShardStatsKey(id))
			}
		}
		{
			var id ids.ObjectID
			var at ids.EpochMicros
			var seq ids.StreamSeq
			var err error
			fuzzcheck.Alloc(t, n, func() { id, at, seq, err = eventkey.DecodeEventShardAgeKey(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "event shard age key", data, eventkey.EventShardAgeKey(id, at, seq))
			}
		}
		{
			var id ids.ObjectID
			var pos ids.StreamPos
			var tn keyspace.Tenant
			var err error
			fuzzcheck.Alloc(t, n, func() { id, pos, tn, err = eventkey.DecodeEventShardMinPosKey(data) })
			if err == nil {
				checkCanonical(t, "event shard min pos key", data, func() ([]byte, error) { return eventkey.EventShardMinPosKey(id, pos, tn) })
			}
		}
		{
			var id ids.ObjectID
			var err error
			fuzzcheck.Alloc(t, n, func() { id, err = eventkey.DecodeEventDiffPendingKey(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "event diff pending key", data, eventkey.EventDiffPendingKey(id))
			}
		}
		{
			var id ids.ObjectID
			var tn keyspace.Tenant
			var rest []byte
			var err error
			fuzzcheck.Alloc(t, n, func() { id, tn, rest, err = eventkey.DecodeEventEntryPrefix(data) })
			if err == nil {
				consumed := data[:n-len(rest)]
				checkCanonical(t, "event_entry prefix", consumed, func() ([]byte, error) { return eventkey.EventEntryPrefix(id, tn) })
			}
		}
		{
			var id ids.ObjectID
			var rest []byte
			var err error
			fuzzcheck.Alloc(t, n, func() { id, rest, err = eventkey.DecodeEventMetaPrefix(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "event_meta prefix", data[:n-len(rest)], eventkey.EventMetaPrefix(id))
			}
		}
	})
}

func checkCanonical(t *testing.T, what string, data []byte, reencode func() ([]byte, error)) {
	t.Helper()
	again, err := reencode()
	if err != nil {
		t.Fatalf("%s: re-encode failed: %v", what, err)
	}
	fuzzcheck.SameBytes(t, what, data, again)
}
