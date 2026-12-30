package streamkey_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// FuzzDecodeStreamKeys feeds arbitrary bytes to every KV key and prefix
// decoder in package streamkey, checking bounded allocation and strict
// canonical re-encoding.
func FuzzDecodeStreamKeys(f *testing.F) {
	tenant := keyspace.ForTenant(testTenantType, "tenant-a")
	id := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	addErr := func(fn func() ([]byte, error)) {
		b, err := fn()
		if err != nil {
			f.Fatalf("seed build: %v", err)
		}
		f.Add(b)
	}

	f.Add(streamkey.ScheduleStateKey(5))
	f.Add(streamkey.StreamEndKey(8))
	addErr(func() ([]byte, error) { return streamkey.StreamTenantStatsKey(3, tenant) })
	addErr(func() ([]byte, error) { return streamkey.StreamBySeqKey(3, tenant, 1) })
	addErr(func() ([]byte, error) { return streamkey.StreamByEmittedAtKey(3, tenant, -1, 1) })
	addErr(func() ([]byte, error) { return streamkey.StreamByVisibleAtKey(3, tenant, 10, 10, 2) })
	addErr(func() ([]byte, error) { return streamkey.StreamSchedByIDKey(3, tenant, id) })
	addErr(func() ([]byte, error) { return streamkey.StreamSchedByTimeKey(3, tenant, 10, 2) })
	addErr(func() ([]byte, error) { return streamkey.StreamSchedByNameKey(3, tenant, "n") })
	addErr(func() ([]byte, error) { return streamkey.StreamSchedBySeqKey(3, tenant, 2) })
	addErr(func() ([]byte, error) { return streamkey.StreamSchedByEmittedAtKey(3, tenant, 10, 2) })
	f.Add(streamkey.StreamShardAgeKey(3, 10, 2))
	f.Add(streamkey.StreamShardSchedKey(3, 10, 2))
	f.Add(streamkey.StreamShardMinPosKey(3, 10, streamkey.StreamOwnerTenant))
	f.Add(streamkey.StreamShardMinPosKey(3, 10, streamkey.StreamOwnerConsumer(7)))
	f.Add(streamkey.StreamDiffPendingKey(3))
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		fuzzStreamKeyDecoders(t, data)
	})
}

func fuzzStreamKeyDecoders(t *testing.T, data []byte) {
	t.Helper()
	n := len(data)
	{
		var sid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, err = streamkey.DecodeStreamTenantStatsKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream tenant stats key", data, func() ([]byte, error) { return streamkey.StreamTenantStatsKey(sid, tn) })
		}
	}
	{
		var seq ids.StreamSeq
		var sid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, seq, err = streamkey.DecodeStreamBySeqKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream by seq key", data, func() ([]byte, error) { return streamkey.StreamBySeqKey(sid, tn, seq) })
		}
	}
	{
		var seq ids.StreamSeq
		var sid ids.ObjectID
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, at, seq, err = streamkey.DecodeStreamByEmittedAtKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream by emitted_at key", data, func() ([]byte, error) {
				return streamkey.StreamByEmittedAtKey(sid, tn, at, seq)
			})
		}
	}
	{
		var seq ids.StreamSeq
		var sid ids.ObjectID
		var stamp ids.Stamp
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, stamp, at, seq, err = streamkey.DecodeStreamByVisibleAtKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream by visible_at key", data, func() ([]byte, error) {
				return streamkey.StreamByVisibleAtKey(sid, tn, stamp, at, seq)
			})
		}
	}
	{
		var sid ids.ObjectID
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, id, err = streamkey.DecodeStreamSchedByIDKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream sched by id key", data, func() ([]byte, error) { return streamkey.StreamSchedByIDKey(sid, tn, id) })
		}
	}
	{
		var seq ids.StreamSeq
		var sid ids.ObjectID
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, at, seq, err = streamkey.DecodeStreamSchedByTimeKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream sched by time key", data, func() ([]byte, error) {
				return streamkey.StreamSchedByTimeKey(sid, tn, at, seq)
			})
		}
	}
	{
		var sid ids.ObjectID
		var name string
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, name, err = streamkey.DecodeStreamSchedByNameKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream sched by name key", data, func() ([]byte, error) { return streamkey.StreamSchedByNameKey(sid, tn, name) })
		}
	}
	{
		var seq ids.StreamSeq
		var sid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, seq, err = streamkey.DecodeStreamSchedBySeqKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream sched by seq key", data, func() ([]byte, error) { return streamkey.StreamSchedBySeqKey(sid, tn, seq) })
		}
	}
	{
		var seq ids.StreamSeq
		var sid ids.ObjectID
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, at, seq, err = streamkey.DecodeStreamSchedByEmittedAtKey(data) })
		if err == nil {
			checkCanonicalKey(t, "stream sched by emitted_at key", data, func() ([]byte, error) {
				return streamkey.StreamSchedByEmittedAtKey(sid, tn, at, seq)
			})
		}
	}
	{
		var seq ids.StreamSeq
		var sid ids.ObjectID
		var at ids.EpochMicros
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, at, seq, err = streamkey.DecodeStreamShardAgeKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream shard age key", data, streamkey.StreamShardAgeKey(sid, at, seq))
		}
	}
	{
		var seq ids.StreamSeq
		var sid ids.ObjectID
		var at ids.EpochMicros
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, at, seq, err = streamkey.DecodeStreamShardSchedKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream shard sched key", data, streamkey.StreamShardSchedKey(sid, at, seq))
		}
	}
	{
		var pos ids.StreamPos
		var sid ids.ObjectID
		var owner streamkey.StreamOwner
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, pos, owner, err = streamkey.DecodeStreamShardMinPosKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream shard min pos key", data, streamkey.StreamShardMinPosKey(sid, pos, owner))
		}
	}
	{
		var sid ids.ObjectID
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, err = streamkey.DecodeStreamDiffPendingKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream diff pending key", data, streamkey.StreamDiffPendingKey(sid))
		}
	}
	{
		var id ids.ObjectID
		var err error
		fuzzcheck.Alloc(t, n, func() { id, err = streamkey.DecodeScheduleStateKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "schedule_state key", data, streamkey.ScheduleStateKey(id))
		}
	}
	{
		var id ids.ObjectID
		var err error
		fuzzcheck.Alloc(t, n, func() { id, err = streamkey.DecodeStreamEndKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream_end key", data, streamkey.StreamEndKey(id))
		}
	}
	{
		var sid ids.ObjectID
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, tn, rest, err = streamkey.DecodeStreamEventPrefix(data) })
		if err == nil {
			checkCanonicalPrefix(t, "stream_event prefix", data, rest, func() ([]byte, error) { return streamkey.StreamEventPrefix(sid, tn) })
		}
	}
	{
		var sid ids.ObjectID
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { sid, rest, err = streamkey.DecodeStreamMetaPrefix(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "stream_meta prefix", data[:n-len(rest)], streamkey.StreamMetaPrefix(sid))
		}
	}
}

// FuzzDecodeStreamValues feeds arbitrary bytes to every KV value decoder in
// package streamkey, checking bounded allocation and strict canonical
// re-encoding.
func FuzzDecodeStreamValues(f *testing.F) {
	ref := streamkey.StreamEventRef{Pos: 7, Size: 128}
	id := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	if b, err := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "t")); err == nil {
		f.Add(b)
	}
	f.Add(streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{StreamEventRef: ref, EmittedAt: 1, VisibleAt: 2}))
	f.Add(streamkey.EncodeStreamByEmittedAtValue(streamkey.StreamByEmittedAtValue{StreamEventRef: ref, VisibleAt: 2}))
	f.Add(streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{StreamEventRef: ref, EmittedAt: 1, EventID: id, OrderingKey: opt.Some("k")}))
	f.Add(streamkey.EncodeStreamScheduled(streamkey.StreamScheduled{StreamEventRef: ref, Seq: 1, EmittedAt: 1, VisibleAt: 2, AfterMicros: 3, Token: 4, Name: opt.Some("n"), OrderingKey: opt.Some("k")}))
	f.Add(streamkey.EncodeStreamEventIDValue(id))
	f.Add(streamkey.EncodeStreamTenantStats(streamkey.StreamTenantStats{VisibleCount: 1, MinLivePos: 2}))
	f.Add(streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: 1}))
	f.Add(streamkey.EncodeDiffPending(streamkey.DiffPending{Cursor: 9, NeedsPass: true}))
	f.Add([]byte{})
	f.Add(append(make([]byte, 36), 0x80, 0x00, 0x00))

	f.Fuzz(func(t *testing.T, data []byte) {
		n := len(data)

		{
			var tn keyspace.Tenant
			var err error
			fuzzcheck.Alloc(t, n, func() { tn, err = streamkey.DecodeStreamTenantPart(data) })
			if err == nil {
				checkCanonicalKey(t, "stream tenant part", data, func() ([]byte, error) { return streamkey.EncodeStreamTenantPart(tn) })
			}
		}
		{
			var v streamkey.StreamBySeqValue
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = streamkey.DecodeStreamBySeqValue(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stream by seq value", data, streamkey.EncodeStreamBySeqValue(v))
			}
		}
		{
			var v streamkey.StreamByEmittedAtValue
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = streamkey.DecodeStreamByEmittedAtValue(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stream by emitted_at value", data, streamkey.EncodeStreamByEmittedAtValue(v))
			}
		}
		{
			var v streamkey.StreamByVisibleAtValue
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = streamkey.DecodeStreamByVisibleAtValue(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stream by visible_at value", data, streamkey.EncodeStreamByVisibleAtValue(v))
			}
		}
		{
			var v streamkey.StreamScheduled
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = streamkey.DecodeStreamScheduled(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stream scheduled value", data, streamkey.EncodeStreamScheduled(v))
			}
		}
		{
			var v [16]byte
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = streamkey.DecodeStreamEventIDValue(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stream event ID value", data, streamkey.EncodeStreamEventIDValue(v))
			}
		}
		{
			var v streamkey.StreamTenantStats
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = streamkey.DecodeStreamTenantStats(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stream tenant stats", data, streamkey.EncodeStreamTenantStats(v))
			}
		}
		{
			var v streamkey.StreamShardStats
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = streamkey.DecodeStreamShardStats(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stream shard stats", data, streamkey.EncodeStreamShardStats(v))
			}
		}
		{
			var v streamkey.DiffPending
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = streamkey.DecodeDiffPending(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stream diff pending value", data, streamkey.EncodeDiffPending(v))
			}
		}
	})
}

// FuzzDecodeScheduleState feeds arbitrary bytes to the decoder of the value
// of the kind schedule_state, checking bounded allocation and that a value
// that it accepts is the encoding of what it returns.
func FuzzDecodeScheduleState(f *testing.F) {
	for _, s := range scheduleStateSeeds() {
		f.Add(streamkey.EncodeScheduleState(s))
	}
	f.Add([]byte{})
	f.Add(make([]byte, 77))
	f.Add(make([]byte, 79))
	f.Fuzz(func(t *testing.T, data []byte) {
		var s streamkey.ScheduleState
		var err error
		fuzzcheck.Alloc(t, len(data), func() { s, err = streamkey.DecodeScheduleState(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "schedule_state value", data, streamkey.EncodeScheduleState(s))
		}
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
