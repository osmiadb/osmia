package keyspace_test

import (
	"bytes"
	"crypto/sha256"
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

var allValueKinds = []keyspace.ValueKind{
	keyspace.Int64Kind,
	keyspace.StringKind,
	keyspace.BoolKind,
	keyspace.Uint64Kind,
	keyspace.Float64Kind,
	keyspace.Int128Kind,
	keyspace.Bytes16Kind,
}

func fuzzKeyKinds(flags byte) (hasTenant bool, kind keyspace.ValueKind, cols []keyspace.EntryColumn, pk []keyspace.ValueKind) {
	hasTenant = flags&1 != 0
	kind = allValueKinds[int(flags>>1)%len(allValueKinds)]
	kind2 := allValueKinds[int(flags>>4)%len(allValueKinds)]
	desc1 := flags&0x08 != 0
	desc2 := flags&0x80 != 0
	cols = []keyspace.EntryColumn{
		{Kind: kind, Descending: desc1},
		{Kind: kind2, Descending: desc2},
	}
	pk = []keyspace.ValueKind{kind}
	return hasTenant, kind, cols, pk
}

// FuzzDecodeKeyspaceKeys feeds arbitrary bytes to every KV key and prefix
// decoder in package keyspace, checking bounded allocation and strict
// canonical re-encoding.
func FuzzDecodeKeyspaceKeys(f *testing.F) {
	tenant := keyspace.ForTenant("tenant-a")
	noTenant := keyspace.NoTenant()
	id := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	hash := sha256.Sum256([]byte("part"))

	addErr := func(flags byte, fn func() ([]byte, error)) {
		b, err := fn()
		if err != nil {
			f.Fatalf("seed build: %v", err)
		}
		f.Add(flags, b)
	}

	// Valid seeds across all key kinds.
	addErr(0, func() ([]byte, error) { return keyspace.TableRowKey(1, noTenant, []keyspace.Value{keyspace.Int64(-5)}) })
	addErr(1, func() ([]byte, error) { return keyspace.TableRowKey(2, tenant, []keyspace.Value{keyspace.Int64(42)}) })
	addErr(0, func() ([]byte, error) {
		return keyspace.IndexEntryKey(1, 2, noTenant, []keyspace.EntryValue{keyspace.EntryOf(keyspace.Int64(7), false), keyspace.EntryNull(false)}, []keyspace.Value{keyspace.Int64(9)})
	})
	addErr(0x09, func() ([]byte, error) {
		return keyspace.UniqueEntryKey(1, 2, tenant, []keyspace.EntryValue{keyspace.EntryOf(keyspace.Int64(7), true), keyspace.EntryOf(keyspace.Int64(8), false)}, []keyspace.Value{keyspace.Int64(9)})
	})
	addErr(1, func() ([]byte, error) {
		return keyspace.BitmapForwardKey(1, 2, tenant, keyspace.BitmapOf(keyspace.Int64(5)), 3)
	})
	addErr(1, func() ([]byte, error) { return keyspace.BitmapReverseKey(1, 2, tenant, 99) })
	addErr(1, func() ([]byte, error) { return keyspace.AutoIncrementKey(1, 2, tenant) })
	addErr(0, func() ([]byte, error) { return keyspace.IdempotencyKeyPrefix(tenant) })
	f.Add(byte(0), keyspace.JobKey(7))
	f.Add(byte(0), keyspace.DescriptorKey(11))
	f.Add(byte(0), keyspace.NameKey(1, "users"))
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerStatePrefix(4, tenant) })
	f.Add(byte(0), keyspace.StreamStateKey(5))
	f.Add(byte(0), keyspace.TokenKey(6))
	f.Add(byte(0), keyspace.StreamEndKey(8))
	f.Add(byte(0), keyspace.ColumnarPartKey(9, -12, hash))
	addErr(0, func() ([]byte, error) { return keyspace.ColumnarTombstoneKey(9, tenant, 100) })
	addErr(1, func() ([]byte, error) { return keyspace.RowIdCounterKey(1, tenant) })
	addErr(1, func() ([]byte, error) { return keyspace.RowIdMapKey(1, tenant, 55) })
	addErr(1, func() ([]byte, error) { return keyspace.ColumnarSeqKey(9, tenant) })
	f.Add(byte(0), keyspace.ColumnarTableKey(9))
	addErr(0, func() ([]byte, error) { return keyspace.StreamTenantStatsKey(3, tenant) })
	addErr(0, func() ([]byte, error) { return keyspace.StreamBySeqKey(3, tenant, 1) })
	addErr(0, func() ([]byte, error) { return keyspace.StreamByEmittedAtKey(3, tenant, -1, 1) })
	addErr(0, func() ([]byte, error) { return keyspace.StreamByVisibleAtKey(3, tenant, 10, 2) })
	addErr(0, func() ([]byte, error) { return keyspace.StreamUnmatchedKey(3, tenant, 10, 2) })
	addErr(0, func() ([]byte, error) { return keyspace.StreamSchedByIDKey(3, tenant, id) })
	addErr(0, func() ([]byte, error) { return keyspace.StreamSchedByTimeKey(3, tenant, 10, 2) })
	addErr(0, func() ([]byte, error) { return keyspace.StreamSchedByNameKey(3, tenant, "n") })
	addErr(0, func() ([]byte, error) { return keyspace.StreamSchedBySeqKey(3, tenant, 2) })
	addErr(0, func() ([]byte, error) { return keyspace.StreamSchedByEmittedAtKey(3, tenant, 10, 2) })
	f.Add(byte(0), keyspace.StreamShardAgeKey(3, 10, 2))
	f.Add(byte(0), keyspace.StreamShardSchedKey(3, 10, 2))
	f.Add(byte(0), keyspace.StreamShardMinPosKey(3, 10, keyspace.StreamOwnerTenant))
	f.Add(byte(0), keyspace.StreamShardMinPosKey(3, 10, keyspace.StreamOwnerConsumer(7)))
	f.Add(byte(0), keyspace.StreamShardUnmatchedKey(3, 10, 2))
	f.Add(byte(0), keyspace.ConsumerShardMetaKey(4))
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerDLQAgeKey(4, 10, tenant) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerTenantStatsKey(4, tenant) })
	addErr(0, func() ([]byte, error) {
		return keyspace.ConsumerPendingKey(4, tenant, keyspace.ConsumerQueuePos{QueuedAt: 10, Gen: 1, Seq: 2}, id)
	})
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerInflightKey(4, tenant, id) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerTimerKey(4, tenant, 10, 2, id) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerOrderingKey(4, tenant, "ord") })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerDLQKey(4, tenant, 10, id) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerDLQByIDKey(4, tenant, id) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerHeldPosKey(4, tenant, keyspace.HeldByDLQ, 7) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerHeldPosKey(4, tenant, keyspace.HeldByRedrive, 7) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerSeekSkipKey(4, tenant, 10, 2) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerSeekKey(4, tenant) })
	f.Add(byte(0), []byte{})
	f.Add(byte(1), []byte{0xff, 0xff})

	f.Fuzz(func(t *testing.T, flags byte, data []byte) {
		hasTenant, kind, cols, pk := fuzzKeyKinds(flags)
		fuzzAllKeyspaceKeyDecoders(t, data, hasTenant, kind, cols, pk)
	})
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

func fuzzAllKeyspaceKeyDecoders(t *testing.T, data []byte, hasTenant bool, kind keyspace.ValueKind, cols []keyspace.EntryColumn, pk []keyspace.ValueKind) {
	t.Helper()
	n := len(data)

	// Generated prefix and exact-key decoders (zz_generated.go).
	{
		var id uint64
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { id, tn, rest, err = keyspace.DecodeTableRowPrefix(data, hasTenant) })
		if err == nil {
			checkCanonicalPrefix(t, "table_row prefix", data, rest, func() ([]byte, error) { return keyspace.TableRowPrefix(id, tn) })
		}
	}
	{
		var tid, iid uint64
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, iid, tn, rest, err = keyspace.DecodeIndexEntryPrefix(data, hasTenant) })
		if err == nil {
			checkCanonicalPrefix(t, "index_entry prefix", data, rest, func() ([]byte, error) { return keyspace.IndexEntryPrefix(tid, iid, tn) })
		}
	}
	{
		var tid, cid uint64
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, cid, tn, rest, err = keyspace.DecodeUniqueEntryPrefix(data, hasTenant) })
		if err == nil {
			checkCanonicalPrefix(t, "unique_entry prefix", data, rest, func() ([]byte, error) { return keyspace.UniqueEntryPrefix(tid, cid, tn) })
		}
	}
	{
		var tid, cid uint64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, cid, tn, err = keyspace.DecodeAutoIncrementKey(data, hasTenant) })
		if err == nil {
			checkCanonicalKey(t, "auto_increment key", data, func() ([]byte, error) { return keyspace.AutoIncrementKey(tid, cid, tn) })
		}
	}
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
		var id uint64
		var err error
		fuzzcheck.Alloc(t, n, func() { id, err = keyspace.DecodeJobKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "job key", data, keyspace.JobKey(id))
		}
	}
	{
		var id uint64
		var err error
		fuzzcheck.Alloc(t, n, func() { id, err = keyspace.DecodeDescriptorKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "descriptor key", data, keyspace.DescriptorKey(id))
		}
	}
	{
		var ns uint64
		var name string
		var err error
		fuzzcheck.Alloc(t, n, func() { ns, name, err = keyspace.DecodeNameKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "name key", data, keyspace.NameKey(ns, name))
		}
	}
	{
		var cid uint64
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, rest, err = keyspace.DecodeConsumerStatePrefix(data) })
		if err == nil {
			checkCanonicalPrefix(t, "consumer_state prefix", data, rest, func() ([]byte, error) { return keyspace.ConsumerStatePrefix(cid, tn) })
		}
	}
	{
		var id uint64
		var err error
		fuzzcheck.Alloc(t, n, func() { id, err = keyspace.DecodeStreamStateKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream_state key", data, keyspace.StreamStateKey(id))
		}
	}
	{
		var id uint64
		var err error
		fuzzcheck.Alloc(t, n, func() { id, err = keyspace.DecodeTokenKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "token key", data, keyspace.TokenKey(id))
		}
	}
	{
		var id uint64
		var err error
		fuzzcheck.Alloc(t, n, func() { id, err = keyspace.DecodeStreamEndKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream_end key", data, keyspace.StreamEndKey(id))
		}
	}
	{
		var id uint64
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { id, rest, err = keyspace.DecodeColumnarPartPrefix(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "columnar_part prefix", data[:n-len(rest)], keyspace.ColumnarPartPrefix(id))
		}
	}
	{
		var tid, lsn uint64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, lsn, err = keyspace.DecodeColumnarTombstoneKey(data) })
		if err == nil {
			checkCanonicalKey(t, "columnar_tombstone key", data, func() ([]byte, error) { return keyspace.ColumnarTombstoneKey(tid, tn, lsn) })
		}
	}
	{
		var tid uint64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, err = keyspace.DecodeRowIdCounterKey(data, hasTenant) })
		if err == nil {
			checkCanonicalKey(t, "row_id_counter key", data, func() ([]byte, error) { return keyspace.RowIdCounterKey(tid, tn) })
		}
	}
	{
		var tid, rid uint64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, rid, err = keyspace.DecodeRowIdMapKey(data, hasTenant) })
		if err == nil {
			checkCanonicalKey(t, "row_id_map key", data, func() ([]byte, error) { return keyspace.RowIdMapKey(tid, tn, rid) })
		}
	}
	{
		var tid uint64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, err = keyspace.DecodeColumnarSeqKey(data, hasTenant) })
		if err == nil {
			checkCanonicalKey(t, "columnar_seq key", data, func() ([]byte, error) { return keyspace.ColumnarSeqKey(tid, tn) })
		}
	}
	{
		var sid uint64
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, rest, err = keyspace.DecodeStreamEventPrefix(data) })
		if err == nil {
			checkCanonicalPrefix(t, "stream_event prefix", data, rest, func() ([]byte, error) { return keyspace.StreamEventPrefix(sid, tn) })
		}
	}
	{
		var sid uint64
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, rest, err = keyspace.DecodeStreamMetaPrefix(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream_meta prefix", data[:n-len(rest)], keyspace.StreamMetaPrefix(sid))
		}
	}
	{
		var tid uint64
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, err = keyspace.DecodeColumnarTableKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "columnar_table key", data, keyspace.ColumnarTableKey(tid))
		}
	}

	// Row, index, unique, bitmap, and columnar key decoders.
	{
		var tid uint64
		var tn keyspace.Tenant
		var vals []keyspace.Value
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, vals, err = keyspace.DecodeTableRowKey(data, hasTenant, pk) })
		if err == nil {
			checkCanonicalKey(t, "table_row key", data, func() ([]byte, error) { return keyspace.TableRowKey(tid, tn, vals) })
		}
	}
	{
		var tid, iid uint64
		var tn keyspace.Tenant
		var vals []keyspace.EntryValue
		var pkv []keyspace.Value
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, iid, tn, vals, pkv, err = keyspace.DecodeIndexEntryKey(data, hasTenant, cols, pk) })
		if err == nil {
			checkCanonicalKey(t, "index_entry key", data, func() ([]byte, error) { return keyspace.IndexEntryKey(tid, iid, tn, vals, pkv) })
		}
	}
	{
		var tid, cid uint64
		var tn keyspace.Tenant
		var vals []keyspace.EntryValue
		var pkv []keyspace.Value
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, cid, tn, vals, pkv, err = keyspace.DecodeUniqueEntryKey(data, hasTenant, cols, pk) })
		if err == nil {
			checkCanonicalKey(t, "unique_entry key", data, func() ([]byte, error) { return keyspace.UniqueEntryKey(tid, cid, tn, vals, pkv) })
		}
	}
	{
		var tid, iid, chunkID uint64
		var tn keyspace.Tenant
		var val keyspace.BitmapValue
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, iid, tn, val, chunkID, err = keyspace.DecodeBitmapForwardKey(data, hasTenant, kind) })
		if err == nil {
			checkCanonicalKey(t, "bitmap forward key", data, func() ([]byte, error) { return keyspace.BitmapForwardKey(tid, iid, tn, val, chunkID) })
		}
	}
	{
		var tid, iid, rid uint64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, iid, tn, rid, err = keyspace.DecodeBitmapReverseKey(data, hasTenant) })
		if err == nil {
			checkCanonicalKey(t, "bitmap reverse key", data, func() ([]byte, error) { return keyspace.BitmapReverseKey(tid, iid, tn, rid) })
		}
	}
	{
		var tid uint64
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, rest, err = keyspace.DecodeRowIdMapPrefix(data, hasTenant) })
		if err == nil {
			checkCanonicalPrefix(t, "row_id_map prefix", data, rest, func() ([]byte, error) {
				full, err := keyspace.RowIdMapKey(tid, tn, 0)
				if err != nil {
					return nil, err
				}
				return full[:len(full)-1], nil
			})
		}
	}
	{
		var tid uint64
		var day int32
		var hash [sha256.Size]byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, day, hash, err = keyspace.DecodeColumnarPartKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "columnar_part key", data, keyspace.ColumnarPartKey(tid, day, hash))
		}
	}
	{
		var tid uint64
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, rest, err = keyspace.DecodeColumnarTombstoneTenant(data) })
		if err == nil {
			checkCanonicalPrefix(t, "columnar_tombstone tenant", data, rest, func() ([]byte, error) {
				full, err := keyspace.ColumnarTombstoneKey(tid, tn, 0)
				if err != nil {
					return nil, err
				}
				return full[:len(full)-1], nil
			})
		}
	}

	// Stream key decoders (stream.go).
	fuzzStreamKeyDecoders(t, data)

	// Consumer key decoders (consumer.go).
	fuzzConsumerKeyDecoders(t, data)
}

func fuzzStreamKeyDecoders(t *testing.T, data []byte) {
	t.Helper()
	n := len(data)
	{
		var sid uint64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, err = keyspace.DecodeStreamTenantStatsKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream tenant stats key", data, func() ([]byte, error) { return keyspace.StreamTenantStatsKey(sid, tn) })
		}
	}
	{
		var sid, seq uint64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, seq, err = keyspace.DecodeStreamBySeqKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream by seq key", data, func() ([]byte, error) { return keyspace.StreamBySeqKey(sid, tn, seq) })
		}
	}
	{
		var sid, seq uint64
		var at int64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, at, seq, err = keyspace.DecodeStreamByEmittedAtKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream by emitted_at key", data, func() ([]byte, error) { return keyspace.StreamByEmittedAtKey(sid, tn, at, seq) })
		}
	}
	{
		var sid, seq uint64
		var at int64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, at, seq, err = keyspace.DecodeStreamByVisibleAtKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream by visible_at key", data, func() ([]byte, error) { return keyspace.StreamByVisibleAtKey(sid, tn, at, seq) })
		}
	}
	{
		var sid uint64
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, id, err = keyspace.DecodeStreamSchedByIDKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream sched by id key", data, func() ([]byte, error) { return keyspace.StreamSchedByIDKey(sid, tn, id) })
		}
	}
	{
		var sid, seq uint64
		var at int64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, at, seq, err = keyspace.DecodeStreamSchedByTimeKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream sched by time key", data, func() ([]byte, error) { return keyspace.StreamSchedByTimeKey(sid, tn, at, seq) })
		}
	}
	{
		var sid uint64
		var name string
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, name, err = keyspace.DecodeStreamSchedByNameKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream sched by name key", data, func() ([]byte, error) { return keyspace.StreamSchedByNameKey(sid, tn, name) })
		}
	}
	{
		var sid, seq uint64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, seq, err = keyspace.DecodeStreamSchedBySeqKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream sched by seq key", data, func() ([]byte, error) { return keyspace.StreamSchedBySeqKey(sid, tn, seq) })
		}
	}
	{
		var sid, seq uint64
		var at int64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, at, seq, err = keyspace.DecodeStreamSchedByEmittedAtKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream sched by emitted_at key", data, func() ([]byte, error) { return keyspace.StreamSchedByEmittedAtKey(sid, tn, at, seq) })
		}
	}
	{
		var sid, seq uint64
		var at int64
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, at, seq, err = keyspace.DecodeStreamShardAgeKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream shard age key", data, keyspace.StreamShardAgeKey(sid, at, seq))
		}
	}
	{
		var sid, seq uint64
		var at int64
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, at, seq, err = keyspace.DecodeStreamShardSchedKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream shard sched key", data, keyspace.StreamShardSchedKey(sid, at, seq))
		}
	}
	{
		var sid, pos uint64
		var owner keyspace.StreamOwner
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, pos, owner, err = keyspace.DecodeStreamShardMinPosKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream shard min pos key", data, keyspace.StreamShardMinPosKey(sid, pos, owner))
		}
	}
	{
		var sid, seq uint64
		var at int64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, at, seq, err = keyspace.DecodeStreamUnmatchedKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream unmatched key", data, func() ([]byte, error) { return keyspace.StreamUnmatchedKey(sid, tn, at, seq) })
		}
	}
	{
		var sid, seq uint64
		var at int64
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, at, seq, err = keyspace.DecodeStreamShardUnmatchedKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream shard unmatched key", data, keyspace.StreamShardUnmatchedKey(sid, at, seq))
		}
	}
}

func fuzzConsumerKeyDecoders(t *testing.T, data []byte) {
	t.Helper()
	n := len(data)
	{
		var cid uint64
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, err = keyspace.DecodeConsumerShardMetaKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "consumer shard meta key", data, keyspace.ConsumerShardMetaKey(cid))
		}
	}
	{
		var cid uint64
		var at int64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, at, tn, err = keyspace.DecodeConsumerDLQAgeKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer dlq age key", data, func() ([]byte, error) { return keyspace.ConsumerDLQAgeKey(cid, at, tn) })
		}
	}
	{
		var cid uint64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, err = keyspace.DecodeConsumerTenantStatsKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer tenant stats key", data, func() ([]byte, error) { return keyspace.ConsumerTenantStatsKey(cid, tn) })
		}
	}
	{
		var cid uint64
		var pos keyspace.ConsumerQueuePos
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, pos, id, err = keyspace.DecodeConsumerPendingKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer pending key", data, func() ([]byte, error) { return keyspace.ConsumerPendingKey(cid, tn, pos, id) })
		}
	}
	{
		var cid uint64
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, id, err = keyspace.DecodeConsumerInflightKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer inflight key", data, func() ([]byte, error) { return keyspace.ConsumerInflightKey(cid, tn, id) })
		}
	}
	{
		var cid, seq uint64
		var at int64
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, at, seq, id, err = keyspace.DecodeConsumerTimerKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer timer key", data, func() ([]byte, error) { return keyspace.ConsumerTimerKey(cid, tn, at, seq, id) })
		}
	}
	{
		var cid uint64
		var ord string
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, ord, err = keyspace.DecodeConsumerOrderingKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer ordering key", data, func() ([]byte, error) { return keyspace.ConsumerOrderingKey(cid, tn, ord) })
		}
	}
	{
		var cid uint64
		var at int64
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, at, id, err = keyspace.DecodeConsumerDLQKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer dlq key", data, func() ([]byte, error) { return keyspace.ConsumerDLQKey(cid, tn, at, id) })
		}
	}
	{
		var cid uint64
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, id, err = keyspace.DecodeConsumerDLQByIDKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer dlq by id key", data, func() ([]byte, error) { return keyspace.ConsumerDLQByIDKey(cid, tn, id) })
		}
	}
	{
		var cid, pos uint64
		var tn keyspace.Tenant
		var h keyspace.ConsumerHolder
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, h, pos, err = keyspace.DecodeConsumerHeldPosKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer held pos key", data, func() ([]byte, error) { return keyspace.ConsumerHeldPosKey(cid, tn, h, pos) })
		}
	}
	{
		var cid, seq uint64
		var at int64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, at, seq, err = keyspace.DecodeConsumerSeekSkipKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer seek skip key", data, func() ([]byte, error) { return keyspace.ConsumerSeekSkipKey(cid, tn, at, seq) })
		}
	}
	{
		var cid uint64
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, err = keyspace.DecodeConsumerSeekKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer seek key", data, func() ([]byte, error) { return keyspace.ConsumerSeekKey(cid, tn) })
		}
	}
}

// FuzzDecodeKeyspaceValues feeds arbitrary bytes to every KV value decoder in
// package keyspace, checking bounded allocation and strict canonical
// re-encoding.
func FuzzDecodeKeyspaceValues(f *testing.F) {
	ref := keyspace.StreamEventRef{Pos: 7, Size: 128}
	id := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	ev := keyspace.ConsumerEvent{StreamEventRef: ref, Seq: 9, EmittedAt: -5, VisibleAt: 10, Type: "ev", HasOrderingKey: true, OrderingKey: "ord"}

	if b, err := keyspace.EncodeBitmapValue(keyspace.BitmapNull()); err == nil {
		f.Add(byte(0), b)
	}
	if b, err := keyspace.EncodeBitmapValue(keyspace.BitmapOf(keyspace.Int64(42))); err == nil {
		f.Add(byte(0), b)
	}
	if b, err := keyspace.EncodeBitmapReverseArrayValues([]keyspace.Value{keyspace.Int64(1), keyspace.Int64(9)}); err == nil {
		f.Add(byte(0), b)
	}
	if b, err := keyspace.EncodeStreamTenantPart(keyspace.ForTenant("t")); err == nil {
		f.Add(byte(0), b)
	}
	f.Add(byte(0), keyspace.EncodeStreamBySeqValue(keyspace.StreamBySeqValue{StreamEventRef: ref, EmittedAt: 1, VisibleAt: 2}))
	f.Add(byte(0), keyspace.EncodeStreamByEmittedAtValue(keyspace.StreamByEmittedAtValue{StreamEventRef: ref, VisibleAt: 2}))
	f.Add(byte(0), keyspace.EncodeStreamByVisibleAtValue(keyspace.StreamByVisibleAtValue{StreamEventRef: ref, EmittedAt: 1, EventID: id, Type: "t", HasOrderingKey: true, OrderingKey: "k"}))
	f.Add(byte(0), keyspace.EncodeStreamScheduled(keyspace.StreamScheduled{StreamEventRef: ref, Seq: 1, EmittedAt: 1, VisibleAt: 2, AfterMicros: 3, Token: 4, HasName: true, Name: "n", Type: "t", HasOrderingKey: true, OrderingKey: "k"}))
	f.Add(byte(0), keyspace.EncodeStreamEventIDValue(id))
	f.Add(byte(0), keyspace.EncodeStreamTenantStats(keyspace.StreamTenantStats{VisibleCount: 1, MinLivePos: 2}))
	f.Add(byte(0), keyspace.EncodeStreamShardStats(keyspace.StreamShardStats{NextSeq: 1}))
	f.Add(byte(0), keyspace.EncodeConsumerShardMeta(keyspace.ConsumerShardMeta{StartVisibleAt: 1, LatestMode: true, BackfillDone: true}))
	f.Add(byte(0), keyspace.EncodeConsumerTenantStats(keyspace.ConsumerTenantStats{SeekEpoch: 1, LagCount: 2}))
	f.Add(byte(0), keyspace.EncodeConsumerTenantStats(keyspace.ConsumerTenantStats{SeekEpoch: 1, SeekFloor: keyspace.SeekFloorTime, SeekFloorAt: -3, HasSeekBackfill: true, SeekBackfillSeq: 4}))
	f.Add(byte(0), keyspace.EncodeConsumerPending(keyspace.ConsumerPending{Event: ev, RedriveCount: 1, FromRedrive: true}))
	f.Add(byte(0), keyspace.EncodeConsumerInflight(keyspace.ConsumerInflight{Event: ev, DueAt: 5, RetryWaiting: true, AckWaitMicros: 10, Token: 3, DeliverCount: 1, HasLastError: true, LastError: "err", FromRedrive: true}))
	f.Add(byte(0), keyspace.EncodeConsumerDeadLetter(keyspace.ConsumerDeadLetter{Event: ev, Reason: keyspace.DeadLetterTerm, HasLastError: true, LastError: "err", DeliverCount: 2, RedriveCount: 1}))
	f.Add(byte(0), keyspace.EncodeConsumerTimeValue(math.MinInt64))
	f.Add(byte(0), keyspace.EncodeConsumerHeldCount(1))
	f.Add(byte(0), []byte{})
	// Non-minimal varint regression seed.
	f.Add(byte(0), append(make([]byte, 36), 0x80, 0x00, 0x00))

	f.Fuzz(func(t *testing.T, flags byte, data []byte) {
		kind := allValueKinds[int(flags)%len(allValueKinds)]
		n := len(data)

		// Bitmap values (bitmap_entries.go).
		{
			var v keyspace.BitmapValue
			var rest []byte
			var err error
			fuzzcheck.Alloc(t, n, func() { v, rest, err = keyspace.DecodeBitmapValue(data, kind) })
			if err == nil {
				checkCanonicalPrefix(t, "bitmap value", data, rest, func() ([]byte, error) { return keyspace.EncodeBitmapValue(v) })
			}
		}
		{
			var v keyspace.BitmapValue
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeBitmapScalarValue(data, kind) })
			if err == nil {
				checkCanonicalKey(t, "bitmap scalar value", data, func() ([]byte, error) { return keyspace.EncodeBitmapValue(v) })
			}
		}
		{
			var raw [][]byte
			var err error
			fuzzcheck.Alloc(t, n, func() { raw, err = keyspace.DecodeBitmapReverseArrayEncoded(data) })
			if err == nil {
				for i, elem := range raw {
					if len(elem) < 2 || elem[0] != 0x00 {
						t.Fatalf("DecodeBitmapReverseArrayEncoded returned invalid element %d", i)
					}
					if i > 0 && bytes.Compare(raw[i-1], elem) >= 0 {
						t.Fatalf("DecodeBitmapReverseArrayEncoded returned unsorted element %d", i)
					}
				}
			}
		}
		{
			var vals []keyspace.Value
			var err error
			fuzzcheck.AllocPerByte(t, n, 32, func() { vals, err = keyspace.DecodeBitmapReverseArrayValues(data, kind) })
			if err == nil {
				checkCanonicalKey(t, "bitmap reverse array value", data, func() ([]byte, error) { return keyspace.EncodeBitmapReverseArrayValues(vals) })
			}
		}

		// Stream values (stream.go).
		{
			var tn keyspace.Tenant
			var err error
			fuzzcheck.Alloc(t, n, func() { tn, err = keyspace.DecodeStreamTenantPart(data) })
			if err == nil {
				checkCanonicalKey(t, "stream tenant part", data, func() ([]byte, error) { return keyspace.EncodeStreamTenantPart(tn) })
			}
		}
		{
			var v keyspace.StreamBySeqValue
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeStreamBySeqValue(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stream by seq value", data, keyspace.EncodeStreamBySeqValue(v))
			}
		}
		{
			var v keyspace.StreamByEmittedAtValue
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeStreamByEmittedAtValue(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stream by emitted_at value", data, keyspace.EncodeStreamByEmittedAtValue(v))
			}
		}
		{
			var v keyspace.StreamByVisibleAtValue
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeStreamByVisibleAtValue(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stream by visible_at value", data, keyspace.EncodeStreamByVisibleAtValue(v))
			}
		}
		{
			var v keyspace.StreamScheduled
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeStreamScheduled(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stream scheduled value", data, keyspace.EncodeStreamScheduled(v))
			}
		}
		{
			var v [16]byte
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeStreamEventIDValue(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stream event ID value", data, keyspace.EncodeStreamEventIDValue(v))
			}
		}
		{
			var v keyspace.StreamTenantStats
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeStreamTenantStats(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stream tenant stats", data, keyspace.EncodeStreamTenantStats(v))
			}
		}
		{
			var v keyspace.StreamShardStats
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeStreamShardStats(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stream shard stats", data, keyspace.EncodeStreamShardStats(v))
			}
		}

		// Consumer values (consumer.go).
		{
			var v keyspace.ConsumerShardMeta
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeConsumerShardMeta(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer shard meta", data, keyspace.EncodeConsumerShardMeta(v))
			}
		}
		{
			var v keyspace.ConsumerTenantStats
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeConsumerTenantStats(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer tenant stats", data, keyspace.EncodeConsumerTenantStats(v))
			}
		}
		{
			var v keyspace.ConsumerPending
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeConsumerPending(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer pending", data, keyspace.EncodeConsumerPending(v))
			}
		}
		{
			var v keyspace.ConsumerInflight
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeConsumerInflight(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer inflight", data, keyspace.EncodeConsumerInflight(v))
			}
		}
		{
			var v keyspace.ConsumerDeadLetter
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeConsumerDeadLetter(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer dead letter", data, keyspace.EncodeConsumerDeadLetter(v))
			}
		}
		{
			var v int64
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeConsumerTimeValue(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer time value", data, keyspace.EncodeConsumerTimeValue(v))
			}
		}
		{
			var v uint64
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeConsumerHeldCount(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer held count", data, keyspace.EncodeConsumerHeldCount(v))
			}
		}
	})
}
