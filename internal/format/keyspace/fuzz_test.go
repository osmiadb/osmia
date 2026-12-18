package keyspace_test

import (
	"bytes"
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/opt"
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

func fuzzKeyKinds(flags byte) (tenantType uint64, kind keyspace.ValueKind, cols []keyspace.EntryColumn, pk []keyspace.ValueKind) {
	if flags&1 != 0 {
		tenantType = testTenantType
	}
	kind = allValueKinds[int(flags>>1)%len(allValueKinds)]
	kind2 := allValueKinds[int(flags>>4)%len(allValueKinds)]
	desc1 := flags&0x08 != 0
	desc2 := flags&0x80 != 0
	cols = []keyspace.EntryColumn{
		{Kind: kind, Descending: desc1},
		{Kind: kind2, Descending: desc2},
	}
	pk = []keyspace.ValueKind{kind}
	return tenantType, kind, cols, pk
}

// FuzzDecodeKeyspaceKeys feeds arbitrary bytes to every KV key and prefix
// decoder in package keyspace, checking bounded allocation and strict
// canonical re-encoding.
func FuzzDecodeKeyspaceKeys(f *testing.F) {
	tenant := keyspace.ForTenant(testTenantType, "tenant-a")
	noTenant := keyspace.NoTenant()
	id := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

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
	addErr(0, func() ([]byte, error) { return keyspace.IndexEntryPrefix(1, 2, noTenant) })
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
	f.Add(byte(0), keyspace.ScheduleStateKey(5))
	addErr(0, func() ([]byte, error) { return keyspace.TenantFenceKey(tenant) })
	addErr(0, func() ([]byte, error) { return keyspace.TenantFenceKey(noTenant) })
	f.Add(byte(0), keyspace.TokenKey(6))
	f.Add(byte(0), keyspace.StreamEndKey(8))
	addErr(1, func() ([]byte, error) { return keyspace.RowIdCounterKey(1, tenant) })
	addErr(1, func() ([]byte, error) { return keyspace.RowIdMapKey(1, tenant, 55) })
	f.Add(byte(0), keyspace.ColumnarPartKey(1, [32]byte{1, 2, 3}))
	addErr(1, func() ([]byte, error) { return keyspace.ColumnarWatermarkKey(1, tenant) })
	addErr(0, func() ([]byte, error) { return keyspace.ColumnarWatermarkKey(1, noTenant) })
	addErr(1, func() ([]byte, error) { return keyspace.ColumnarMarkKey(1, tenant, 3) })
	addErr(1, func() ([]byte, error) {
		span, err := keyspace.ColumnarMarkSpan(1, tenant.Scope())
		return span.Start, err
	})
	addErr(0, func() ([]byte, error) { return keyspace.StreamTenantStatsKey(3, tenant) })
	addErr(0, func() ([]byte, error) { return keyspace.StreamBySeqKey(3, tenant, 1) })
	addErr(0, func() ([]byte, error) { return keyspace.StreamByEmittedAtKey(3, tenant, -1, 1) })
	addErr(0, func() ([]byte, error) { return keyspace.StreamByVisibleAtKey(3, tenant, 10, 2) })
	addErr(0, func() ([]byte, error) { return keyspace.StreamSchedByIDKey(3, tenant, id) })
	addErr(0, func() ([]byte, error) { return keyspace.StreamSchedByTimeKey(3, tenant, 10, 2) })
	addErr(0, func() ([]byte, error) { return keyspace.StreamSchedByNameKey(3, tenant, "n") })
	addErr(0, func() ([]byte, error) { return keyspace.StreamSchedBySeqKey(3, tenant, 2) })
	addErr(0, func() ([]byte, error) { return keyspace.StreamSchedByEmittedAtKey(3, tenant, 10, 2) })
	f.Add(byte(0), keyspace.StreamShardAgeKey(3, 10, 2))
	f.Add(byte(0), keyspace.StreamShardSchedKey(3, 10, 2))
	f.Add(byte(0), keyspace.StreamShardMinPosKey(3, 10, keyspace.StreamOwnerTenant))
	f.Add(byte(0), keyspace.StreamShardMinPosKey(3, 10, keyspace.StreamOwnerConsumer(7)))
	f.Add(byte(0), keyspace.ConsumerShardMetaKey(4))
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerDLQAgeKey(4, 10, tenant) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerTenantStatsKey(4, tenant) })
	addErr(0, func() ([]byte, error) {
		return keyspace.ConsumerPendingKey(4, tenant, keyspace.BandOutOfStream, keyspace.ConsumerQueuePos{QueuedAt: 10, EnqueueSeq: 2}, id)
	})
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerActiveKey(4, tenant, keyspace.BandOutOfStream, id) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerInflightKey(4, tenant, id) })
	addErr(0, func() ([]byte, error) {
		return keyspace.ConsumerStateDueKey(4, tenant, keyspace.BandInStream, keyspace.StateRetryWaiting, 10, 2)
	})
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerOrderingKey(4, tenant, keyspace.BandInStream, "ord") })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerUnsettledKey(4, tenant, keyspace.BandInStream, 2) })
	addErr(0, func() ([]byte, error) {
		return keyspace.ConsumerUnsettledByOrdKey(4, tenant, keyspace.BandOutOfStream, "ord", 2)
	})
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerDLQKey(4, tenant, 10, id) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerDLQByIDKey(4, tenant, id) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerDLQByOrdKey(4, tenant, "ord", 10, id) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerHeldPosKey(4, tenant, keyspace.HeldByDLQ, 7) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerHeldPosKey(4, tenant, keyspace.HeldByOutOfStream, 7) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerRedrivePosKey(4, tenant, 7) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerSeekSkipKey(4, tenant, 10, 2) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerWaitDueKey(4, 10, tenant) })
	addErr(0, func() ([]byte, error) { return keyspace.ConsumerSeekKey(4, tenant) })
	f.Add(byte(0), []byte{})
	f.Add(byte(1), []byte{0xff, 0xff})

	f.Fuzz(func(t *testing.T, flags byte, data []byte) {
		tenantType, kind, cols, pk := fuzzKeyKinds(flags)
		fuzzAllKeyspaceKeyDecoders(t, data, tenantType, kind, cols, pk)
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

func fuzzAllKeyspaceKeyDecoders(t *testing.T, data []byte, tenantType uint64, kind keyspace.ValueKind, cols []keyspace.EntryColumn, pk []keyspace.ValueKind) {
	t.Helper()
	n := len(data)

	// Generated prefix and exact-key decoders (zz_generated.go).
	{
		var id ids.ObjectID
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { id, tn, rest, err = keyspace.DecodeTableRowPrefix(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalPrefix(t, "table_row prefix", data, rest, func() ([]byte, error) { return keyspace.TableRowPrefix(id, tn) })
		}
	}
	{
		var iid ids.IndexID
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, iid, tn, rest, err = keyspace.DecodeIndexEntryPrefix(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalPrefix(t, "index_entry prefix", data, rest, func() ([]byte, error) { return keyspace.IndexEntryPrefix(tid, iid, tn) })
		}
	}
	{
		var tid ids.ObjectID
		var cid ids.ConstraintID
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, cid, tn, rest, err = keyspace.DecodeUniqueEntryPrefix(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalPrefix(t, "unique_entry prefix", data, rest, func() ([]byte, error) {
				return keyspace.UniqueEntryPrefix(tid, cid, tn)
			})
		}
	}
	{
		var cid ids.ColumnID
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, cid, tn, err = keyspace.DecodeAutoIncrementKey(data, ids.TenantTypeID(tenantType)) })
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
		var cid ids.ObjectID
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, rest, err = keyspace.DecodeConsumerStatePrefix(data) })
		if err == nil {
			checkCanonicalPrefix(t, "consumer_state prefix", data, rest, func() ([]byte, error) { return keyspace.ConsumerStatePrefix(cid, tn) })
		}
	}
	{
		var id ids.ObjectID
		var err error
		fuzzcheck.Alloc(t, n, func() { id, err = keyspace.DecodeScheduleStateKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "schedule_state key", data, keyspace.ScheduleStateKey(id))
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
		fuzzcheck.Alloc(t, n, func() { id, err = keyspace.DecodeStreamEndKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream_end key", data, keyspace.StreamEndKey(id))
		}
	}
	{
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, err = keyspace.DecodeRowIdCounterKey(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalKey(t, "row_id_counter key", data, func() ([]byte, error) { return keyspace.RowIdCounterKey(tid, tn) })
		}
	}
	{
		var rid ids.RowID
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, rid, err = keyspace.DecodeRowIdMapKey(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalKey(t, "row_id_map key", data, func() ([]byte, error) { return keyspace.RowIdMapKey(tid, tn, rid) })
		}
	}
	{
		var tid ids.ObjectID
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, rest, err = keyspace.DecodeColumnarPartPrefix(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "columnar_part prefix", data[:n-len(rest)], keyspace.ColumnarPartPrefix(tid))
		}
	}
	{
		var tid ids.ObjectID
		var digest [32]byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, digest, err = keyspace.DecodeColumnarPartKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "columnar_part key", data, keyspace.ColumnarPartKey(tid, digest))
		}
	}
	{
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, err = keyspace.DecodeColumnarWatermarkKey(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalKey(t, "columnar_watermark key", data, func() ([]byte, error) { return keyspace.ColumnarWatermarkKey(tid, tn) })
		}
	}
	{
		var cid ids.ChunkID
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, cid, err = keyspace.DecodeColumnarMarkKey(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalKey(t, "columnar_mark key", data, func() ([]byte, error) { return keyspace.ColumnarMarkKey(tid, tn, cid) })
		}
	}
	{
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, rest, err = keyspace.DecodeColumnarMarkPrefix(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalPrefix(t, "columnar_mark prefix", data, rest, func() ([]byte, error) {
				span, err := keyspace.ColumnarMarkSpan(tid, tn.Scope())
				return span.Start, err
			})
		}
	}
	{
		var sid ids.ObjectID
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, rest, err = keyspace.DecodeStreamEventPrefix(data) })
		if err == nil {
			checkCanonicalPrefix(t, "stream_event prefix", data, rest, func() ([]byte, error) { return keyspace.StreamEventPrefix(sid, tn) })
		}
	}
	{
		var sid ids.ObjectID
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, rest, err = keyspace.DecodeStreamMetaPrefix(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream_meta prefix", data[:n-len(rest)], keyspace.StreamMetaPrefix(sid))
		}
	}

	// Row, unique, and bitmap key decoders.
	{
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var vals []keyspace.Value
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, vals, err = keyspace.DecodeTableRowKey(data, ids.TenantTypeID(tenantType), pk) })
		if err == nil {
			checkCanonicalKey(t, "table_row key", data, func() ([]byte, error) { return keyspace.TableRowKey(tid, tn, vals) })
		}
	}
	{
		var cid ids.ConstraintID
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var vals []keyspace.EntryValue
		var pkv []keyspace.Value
		var err error
		fuzzcheck.Alloc(t, n, func() {
			tid, cid, tn, vals, pkv, err = keyspace.DecodeUniqueEntryKey(data, ids.TenantTypeID(tenantType), cols, pk)
		})
		if err == nil {
			checkCanonicalKey(t, "unique_entry key", data, func() ([]byte, error) {
				return keyspace.UniqueEntryKey(tid, cid, tn, vals, pkv)
			})
		}
	}
	{
		var chunkID ids.ChunkID
		var tid ids.ObjectID
		var iid ids.IndexID
		var tn keyspace.Tenant
		var val keyspace.BitmapValue
		var err error
		fuzzcheck.Alloc(t, n, func() {
			tid, iid, tn, val, chunkID, err = keyspace.DecodeBitmapForwardKey(data, ids.TenantTypeID(tenantType), kind)
		})
		if err == nil {
			checkCanonicalKey(t, "bitmap forward key", data, func() ([]byte, error) {
				return keyspace.BitmapForwardKey(tid, iid, tn, val, chunkID)
			})
		}
	}
	{
		var rid ids.RowID
		var iid ids.IndexID
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, iid, tn, rid, err = keyspace.DecodeBitmapReverseKey(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalKey(t, "bitmap reverse key", data, func() ([]byte, error) {
				return keyspace.BitmapReverseKey(tid, iid, tn, rid)
			})
		}
	}
	{
		var rid ids.RowID
		var ok bool
		fuzzcheck.Alloc(t, n, func() { rid, ok = keyspace.DecodeBitmapReverseSuffix(data) })
		if ok {
			checkCanonicalKey(t, "bitmap reverse suffix", data, func() ([]byte, error) {
				return keyspace.BitmapReverseRowSpan(nil, rid, rid).Start, nil
			})
		}
	}
	{
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, rest, err = keyspace.DecodeRowIdMapPrefix(data, ids.TenantTypeID(tenantType)) })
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

	// Stream key decoders (stream.go).
	fuzzStreamKeyDecoders(t, data)

	// Consumer key decoders (consumer.go).
	fuzzConsumerKeyDecoders(t, data)
}

func fuzzStreamKeyDecoders(t *testing.T, data []byte) {
	t.Helper()
	n := len(data)
	{
		var sid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, err = keyspace.DecodeStreamTenantStatsKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream tenant stats key", data, func() ([]byte, error) { return keyspace.StreamTenantStatsKey(sid, tn) })
		}
	}
	{
		var seq uint64
		var sid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, seq, err = keyspace.DecodeStreamBySeqKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream by seq key", data, func() ([]byte, error) { return keyspace.StreamBySeqKey(sid, tn, seq) })
		}
	}
	{
		var seq uint64
		var sid ids.ObjectID
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, at, seq, err = keyspace.DecodeStreamByEmittedAtKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream by emitted_at key", data, func() ([]byte, error) {
				return keyspace.StreamByEmittedAtKey(sid, tn, at, seq)
			})
		}
	}
	{
		var seq uint64
		var sid ids.ObjectID
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, at, seq, err = keyspace.DecodeStreamByVisibleAtKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream by visible_at key", data, func() ([]byte, error) {
				return keyspace.StreamByVisibleAtKey(sid, tn, at, seq)
			})
		}
	}
	{
		var sid ids.ObjectID
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, id, err = keyspace.DecodeStreamSchedByIDKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream sched by id key", data, func() ([]byte, error) { return keyspace.StreamSchedByIDKey(sid, tn, id) })
		}
	}
	{
		var seq uint64
		var sid ids.ObjectID
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, at, seq, err = keyspace.DecodeStreamSchedByTimeKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream sched by time key", data, func() ([]byte, error) {
				return keyspace.StreamSchedByTimeKey(sid, tn, at, seq)
			})
		}
	}
	{
		var sid ids.ObjectID
		var name string
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, name, err = keyspace.DecodeStreamSchedByNameKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream sched by name key", data, func() ([]byte, error) { return keyspace.StreamSchedByNameKey(sid, tn, name) })
		}
	}
	{
		var seq uint64
		var sid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, seq, err = keyspace.DecodeStreamSchedBySeqKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream sched by seq key", data, func() ([]byte, error) { return keyspace.StreamSchedBySeqKey(sid, tn, seq) })
		}
	}
	{
		var seq uint64
		var sid ids.ObjectID
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, at, seq, err = keyspace.DecodeStreamSchedByEmittedAtKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream sched by emitted_at key", data, func() ([]byte, error) {
				return keyspace.StreamSchedByEmittedAtKey(sid, tn, at, seq)
			})
		}
	}
	{
		var seq uint64
		var sid ids.ObjectID
		var at ids.EpochMicros
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, at, seq, err = keyspace.DecodeStreamShardAgeKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream shard age key", data, keyspace.StreamShardAgeKey(sid, at, seq))
		}
	}
	{
		var seq uint64
		var sid ids.ObjectID
		var at ids.EpochMicros
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, at, seq, err = keyspace.DecodeStreamShardSchedKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream shard sched key", data, keyspace.StreamShardSchedKey(sid, at, seq))
		}
	}
	{
		var pos uint64
		var sid ids.ObjectID
		var owner keyspace.StreamOwner
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, pos, owner, err = keyspace.DecodeStreamShardMinPosKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream shard min pos key", data, keyspace.StreamShardMinPosKey(sid, pos, owner))
		}
	}
}

func fuzzConsumerKeyDecoders(t *testing.T, data []byte) {
	t.Helper()
	n := len(data)
	{
		var cid ids.ObjectID
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, err = keyspace.DecodeConsumerShardMetaKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "consumer shard meta key", data, keyspace.ConsumerShardMetaKey(cid))
		}
	}
	{
		var cid ids.ObjectID
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, at, tn, err = keyspace.DecodeConsumerDLQAgeKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer dlq age key", data, func() ([]byte, error) { return keyspace.ConsumerDLQAgeKey(cid, at, tn) })
		}
	}
	{
		var cid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, err = keyspace.DecodeConsumerTenantStatsKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer tenant stats key", data, func() ([]byte, error) { return keyspace.ConsumerTenantStatsKey(cid, tn) })
		}
	}
	{
		var cid ids.ObjectID
		var b keyspace.ConsumerBand
		var pos keyspace.ConsumerQueuePos
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, b, pos, id, err = keyspace.DecodeConsumerPendingKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer pending key", data, func() ([]byte, error) { return keyspace.ConsumerPendingKey(cid, tn, b, pos, id) })
		}
	}
	{
		var cid ids.ObjectID
		var b keyspace.ConsumerBand
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, b, id, err = keyspace.DecodeConsumerInflightKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer inflight key", data, func() ([]byte, error) { return keyspace.ConsumerActiveKey(cid, tn, b, id) })
		}
	}
	{
		var seq uint64
		var cid ids.ObjectID
		var b keyspace.ConsumerBand
		var st keyspace.ConsumerDeliveryState
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, b, st, at, seq, err = keyspace.DecodeConsumerStateDueKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer state due key", data, func() ([]byte, error) {
				return keyspace.ConsumerStateDueKey(cid, tn, b, st, at, seq)
			})
		}
	}
	{
		var cid ids.ObjectID
		var b keyspace.ConsumerBand
		var ord string
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, b, ord, err = keyspace.DecodeConsumerOrderingKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer ordering key", data, func() ([]byte, error) { return keyspace.ConsumerOrderingKey(cid, tn, b, ord) })
		}
	}
	{
		var seq uint64
		var cid ids.ObjectID
		var b keyspace.ConsumerBand
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, b, seq, err = keyspace.DecodeConsumerUnsettledKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer unsettled key", data, func() ([]byte, error) { return keyspace.ConsumerUnsettledKey(cid, tn, b, seq) })
		}
	}
	{
		var seq uint64
		var cid ids.ObjectID
		var b keyspace.ConsumerBand
		var ord string
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, b, ord, seq, err = keyspace.DecodeConsumerUnsettledByOrdKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer unsettled by ordering key", data, func() ([]byte, error) { return keyspace.ConsumerUnsettledByOrdKey(cid, tn, b, ord, seq) })
		}
	}
	{
		var cid ids.ObjectID
		var ord string
		var at ids.EpochMicros
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, ord, at, id, err = keyspace.DecodeConsumerDLQByOrdKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer dlq by ordering key", data, func() ([]byte, error) {
				return keyspace.ConsumerDLQByOrdKey(cid, tn, ord, at, id)
			})
		}
	}
	{
		var cid ids.ObjectID
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, at, tn, err = keyspace.DecodeConsumerWaitDueKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer wait due key", data, func() ([]byte, error) { return keyspace.ConsumerWaitDueKey(cid, at, tn) })
		}
	}
	{
		var pos uint64
		var cid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, pos, err = keyspace.DecodeConsumerRedrivePosKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer redrive pos key", data, func() ([]byte, error) { return keyspace.ConsumerRedrivePosKey(cid, tn, pos) })
		}
	}
	{
		var cid ids.ObjectID
		var at ids.EpochMicros
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, at, id, err = keyspace.DecodeConsumerDLQKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer dlq key", data, func() ([]byte, error) { return keyspace.ConsumerDLQKey(cid, tn, at, id) })
		}
	}
	{
		var cid ids.ObjectID
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, id, err = keyspace.DecodeConsumerDLQByIDKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer dlq by id key", data, func() ([]byte, error) { return keyspace.ConsumerDLQByIDKey(cid, tn, id) })
		}
	}
	{
		var pos uint64
		var cid ids.ObjectID
		var tn keyspace.Tenant
		var h keyspace.ConsumerHolder
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, h, pos, err = keyspace.DecodeConsumerHeldPosKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer held pos key", data, func() ([]byte, error) { return keyspace.ConsumerHeldPosKey(cid, tn, h, pos) })
		}
	}
	{
		var seq uint64
		var cid ids.ObjectID
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, at, seq, err = keyspace.DecodeConsumerSeekSkipKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer seek skip key", data, func() ([]byte, error) {
				return keyspace.ConsumerSeekSkipKey(cid, tn, at, seq)
			})
		}
	}
	{
		var cid ids.ObjectID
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
	ev := keyspace.ConsumerEvent{StreamEventRef: ref, Seq: 9, EmittedAt: -5, VisibleAt: 10, OrderingKey: opt.Some("ord")}

	if b, err := keyspace.EncodeBitmapValue(keyspace.BitmapNull()); err == nil {
		f.Add(byte(0), b)
	}
	if b, err := keyspace.EncodeBitmapValue(keyspace.BitmapOf(keyspace.Int64(42))); err == nil {
		f.Add(byte(0), b)
	}
	if b, err := keyspace.EncodeBitmapReverseArrayValues([]keyspace.Value{keyspace.Int64(1), keyspace.Int64(9)}); err == nil {
		f.Add(byte(0), b)
	}
	if b, err := keyspace.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "t")); err == nil {
		f.Add(byte(0), b)
	}
	f.Add(byte(0), keyspace.EncodeStreamBySeqValue(keyspace.StreamBySeqValue{StreamEventRef: ref, EmittedAt: 1, VisibleAt: 2}))
	f.Add(byte(0), keyspace.EncodeStreamByEmittedAtValue(keyspace.StreamByEmittedAtValue{StreamEventRef: ref, VisibleAt: 2}))
	f.Add(byte(0), keyspace.EncodeStreamByVisibleAtValue(keyspace.StreamByVisibleAtValue{StreamEventRef: ref, EmittedAt: 1, EventID: id, OrderingKey: opt.Some("k")}))
	f.Add(byte(0), keyspace.EncodeStreamScheduled(keyspace.StreamScheduled{StreamEventRef: ref, Seq: 1, EmittedAt: 1, VisibleAt: 2, AfterMicros: 3, Token: 4, Name: opt.Some("n"), OrderingKey: opt.Some("k")}))
	f.Add(byte(0), keyspace.EncodeStreamEventIDValue(id))
	f.Add(byte(0), keyspace.EncodeStreamTenantStats(keyspace.StreamTenantStats{VisibleCount: 1, MinLivePos: 2}))
	f.Add(byte(0), keyspace.EncodeStreamShardStats(keyspace.StreamShardStats{NextSeq: 1}))
	f.Add(byte(0), keyspace.EncodeConsumerShardMeta(keyspace.ConsumerShardMeta{StartVisibleAt: 1, LatestMode: true, BackfillDone: true}))
	f.Add(byte(0), keyspace.EncodeConsumerShardMeta(keyspace.ConsumerShardMeta{ShardDLQBytes: 3, ShardInStreamRedrivenBytes: 4, ShardOutOfStreamBytes: 5, ConvergedPerTenantBytes: math.MaxUint64}))
	f.Add(byte(0), keyspace.EncodeConsumerTenantStats(keyspace.ConsumerTenantStats{DLQBytes: 1, InStreamRedrivenBytes: math.MaxUint64, OutOfStreamBytes: 2}))
	f.Add(byte(0), keyspace.EncodeConsumerTenantStats(keyspace.ConsumerTenantStats{SeekEpoch: 1, InStream: keyspace.ConsumerBandCounts{PendingCount: 2}}))
	f.Add(byte(0), keyspace.EncodeConsumerTenantStats(keyspace.ConsumerTenantStats{SeekEpoch: 1, SeekFloor: keyspace.SeekFloorTime, SeekFloorAt: -3, SeekBackfill: opt.Some(keyspace.ConsumerSeekBackfill{Seq: 4})}))
	f.Add(byte(0), keyspace.EncodeConsumerPending(keyspace.ConsumerPending{Event: ev, RedriveCount: 1, FromRedrive: true}))
	f.Add(byte(0), keyspace.EncodeConsumerPending(keyspace.ConsumerPending{Event: ev, DeliverCount: 2, DeferCount: 3, LastError: opt.Some("err")}))
	f.Add(byte(0), keyspace.EncodeConsumerPending(keyspace.ConsumerPending{Event: ev, DeferCount: 1}))
	f.Add(byte(0), keyspace.EncodeConsumerInflight(keyspace.ConsumerInflight{Event: ev, State: keyspace.StateDeferred, DueAt: 5, Place: keyspace.ConsumerQueuePos{QueuedAt: 4, EnqueueSeq: 9}, AckWaitMicros: 10, Token: 3, DeliverCount: 1, DeferCount: 2, LastError: opt.Some("err"), FromRedrive: true}))
	f.Add(byte(0), keyspace.EncodeConsumerDeadLetter(keyspace.ConsumerDeadLetter{Event: ev, Reason: keyspace.DeadLetterMaxDefer, LastError: opt.Some("err"), DeliverCount: 2, DeferCount: 3, RedriveCount: 1}))
	f.Add(byte(0), keyspace.EncodeConsumerTimeValue(math.MinInt64))
	f.Add(byte(0), keyspace.EncodeConsumerHeldCount(1))
	f.Add(byte(0), keyspace.EncodeConsumerUnsettled(keyspace.ConsumerUnsettled{EventID: id, Pos: 7, Place: keyspace.ConsumerQueuePos{QueuedAt: -1, EnqueueSeq: 2}}))
	// Mark chunks in the Array, the Run, and the Bitmap encoding.
	for _, step := range []uint16{1000, 1, 2} {
		var c bitmap.Chunk
		for o := uint16(0); o < 600; o += step {
			c.Set(o)
		}
		f.Add(byte(0), keyspace.EncodeColumnarMarkValue(-3, c))
	}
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

		// Columnar mark values (columnar.go).
		{
			var at ids.EpochMicros
			var c bitmap.Chunk
			var err error
			fuzzcheck.Alloc(t, n, func() { at, c, err = keyspace.DecodeColumnarMarkValue(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "columnar_mark value", data, keyspace.EncodeColumnarMarkValue(at, c))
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
			var v ids.EpochMicros
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeConsumerTimeValue(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer time value", data, keyspace.EncodeConsumerTimeValue(v))
			}
		}
		{
			var v keyspace.ConsumerUnsettled
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = keyspace.DecodeConsumerUnsettled(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer unsettled", data, keyspace.EncodeConsumerUnsettled(v))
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
	f.Add(append([]byte{1}, make([]byte, 56)...))
	f.Fuzz(func(t *testing.T, data []byte) {
		var v keyspace.TenantFence
		var err error
		fuzzcheck.Alloc(t, len(data), func() { v, err = keyspace.DecodeTenantFence(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "tenant_fence value", data, keyspace.EncodeTenantFence(v))
		}
	})
}

// FuzzDecodeScheduleState feeds arbitrary bytes to the decoder of the value
// of the kind schedule_state, checking bounded allocation and that a value
// that it accepts is the encoding of what it returns.
func FuzzDecodeScheduleState(f *testing.F) {
	for _, s := range scheduleStateSeeds() {
		f.Add(keyspace.EncodeScheduleState(s))
	}
	f.Add([]byte{})
	f.Add(make([]byte, 51))
	f.Add(make([]byte, 53))
	f.Fuzz(func(t *testing.T, data []byte) {
		var s keyspace.ScheduleState
		var err error
		fuzzcheck.Alloc(t, len(data), func() { s, err = keyspace.DecodeScheduleState(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "schedule_state value", data, keyspace.EncodeScheduleState(s))
		}
	})
}
