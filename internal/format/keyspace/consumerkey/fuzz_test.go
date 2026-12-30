package consumerkey_test

import (
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// FuzzDecodeConsumerKeys feeds arbitrary bytes to every KV key and prefix
// decoder in package consumerkey, checking bounded allocation and strict
// canonical re-encoding.
func FuzzDecodeConsumerKeys(f *testing.F) {
	tenant := keyspace.ForTenant(testTenantType, "tenant-a")
	id := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	addErr := func(fn func() ([]byte, error)) {
		b, err := fn()
		if err != nil {
			f.Fatalf("seed build: %v", err)
		}
		f.Add(b)
	}

	addErr(func() ([]byte, error) { return consumerkey.ConsumerStatePrefix(4, tenant) })
	f.Add(consumerkey.ConsumerShardMetaKey(4))
	addErr(func() ([]byte, error) { return consumerkey.ConsumerDLQAgeKey(4, 10, tenant) })
	addErr(func() ([]byte, error) { return consumerkey.ConsumerTenantStatsKey(4, tenant) })
	addErr(func() ([]byte, error) {
		return consumerkey.ConsumerPendingKey(4, tenant, consumerkey.BandOutOfStream, consumerkey.ConsumerQueuePos{QueuedAt: 10, EnqueueSeq: 2}, id)
	})
	addErr(func() ([]byte, error) {
		return consumerkey.ConsumerActiveKey(4, tenant, consumerkey.BandOutOfStream, id)
	})
	addErr(func() ([]byte, error) { return consumerkey.ConsumerInflightKey(4, tenant, id) })
	addErr(func() ([]byte, error) {
		return consumerkey.ConsumerStateDueKey(4, tenant, consumerkey.BandInStream, consumerkey.StateRetryWaiting, 10, 2)
	})
	addErr(func() ([]byte, error) {
		return consumerkey.ConsumerOrderingKey(4, tenant, consumerkey.BandInStream, "ord")
	})
	addErr(func() ([]byte, error) {
		return consumerkey.ConsumerUnsettledKey(4, tenant, consumerkey.BandInStream, 2)
	})
	addErr(func() ([]byte, error) {
		return consumerkey.ConsumerUnsettledByOrdKey(4, tenant, consumerkey.BandOutOfStream, "ord", 2)
	})
	addErr(func() ([]byte, error) { return consumerkey.ConsumerDLQKey(4, tenant, 10, id) })
	addErr(func() ([]byte, error) { return consumerkey.ConsumerDLQByIDKey(4, tenant, id) })
	addErr(func() ([]byte, error) { return consumerkey.ConsumerDLQByOrdKey(4, tenant, "ord", 10, id) })
	addErr(func() ([]byte, error) { return consumerkey.ConsumerHeldPosKey(4, tenant, consumerkey.HeldByDLQ, 7) })
	addErr(func() ([]byte, error) {
		return consumerkey.ConsumerHeldPosKey(4, tenant, consumerkey.HeldByOutOfStream, 7)
	})
	addErr(func() ([]byte, error) { return consumerkey.ConsumerRedrivePosKey(4, tenant, 7) })
	addErr(func() ([]byte, error) { return consumerkey.ConsumerSeekSkipKey(4, tenant, 10, 10, 2) })
	addErr(func() ([]byte, error) { return consumerkey.ConsumerWaitDueKey(4, 10, tenant) })
	addErr(func() ([]byte, error) { return consumerkey.ConsumerSeekKey(4, tenant) })
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		fuzzConsumerKeyDecoders(t, data)
	})
}

func fuzzConsumerKeyDecoders(t *testing.T, data []byte) {
	t.Helper()
	n := len(data)
	{
		var cid ids.ObjectID
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, err = consumerkey.DecodeConsumerShardMetaKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "consumer shard meta key", data, consumerkey.ConsumerShardMetaKey(cid))
		}
	}
	{
		var cid ids.ObjectID
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, at, tn, err = consumerkey.DecodeConsumerDLQAgeKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer dlq age key", data, func() ([]byte, error) { return consumerkey.ConsumerDLQAgeKey(cid, at, tn) })
		}
	}
	{
		var cid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, err = consumerkey.DecodeConsumerTenantStatsKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer tenant stats key", data, func() ([]byte, error) { return consumerkey.ConsumerTenantStatsKey(cid, tn) })
		}
	}
	{
		var cid ids.ObjectID
		var b consumerkey.ConsumerBand
		var pos consumerkey.ConsumerQueuePos
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, b, pos, id, err = consumerkey.DecodeConsumerPendingKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer pending key", data, func() ([]byte, error) { return consumerkey.ConsumerPendingKey(cid, tn, b, pos, id) })
		}
	}
	{
		var cid ids.ObjectID
		var b consumerkey.ConsumerBand
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, b, id, err = consumerkey.DecodeConsumerInflightKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer inflight key", data, func() ([]byte, error) { return consumerkey.ConsumerActiveKey(cid, tn, b, id) })
		}
	}
	{
		var seq ids.StreamSeq
		var cid ids.ObjectID
		var b consumerkey.ConsumerBand
		var st consumerkey.ConsumerDeliveryState
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, b, st, at, seq, err = consumerkey.DecodeConsumerStateDueKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer state due key", data, func() ([]byte, error) {
				return consumerkey.ConsumerStateDueKey(cid, tn, b, st, at, seq)
			})
		}
	}
	{
		var cid ids.ObjectID
		var b consumerkey.ConsumerBand
		var ord string
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, b, ord, err = consumerkey.DecodeConsumerOrderingKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer ordering key", data, func() ([]byte, error) { return consumerkey.ConsumerOrderingKey(cid, tn, b, ord) })
		}
	}
	{
		var seq ids.StreamSeq
		var cid ids.ObjectID
		var b consumerkey.ConsumerBand
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, b, seq, err = consumerkey.DecodeConsumerUnsettledKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer unsettled key", data, func() ([]byte, error) { return consumerkey.ConsumerUnsettledKey(cid, tn, b, seq) })
		}
	}
	{
		var seq ids.StreamSeq
		var cid ids.ObjectID
		var b consumerkey.ConsumerBand
		var ord string
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, b, ord, seq, err = consumerkey.DecodeConsumerUnsettledByOrdKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer unsettled by ordering key", data, func() ([]byte, error) { return consumerkey.ConsumerUnsettledByOrdKey(cid, tn, b, ord, seq) })
		}
	}
	{
		var cid ids.ObjectID
		var ord string
		var at ids.EpochMicros
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, ord, at, id, err = consumerkey.DecodeConsumerDLQByOrdKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer dlq by ordering key", data, func() ([]byte, error) {
				return consumerkey.ConsumerDLQByOrdKey(cid, tn, ord, at, id)
			})
		}
	}
	{
		var cid ids.ObjectID
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, at, tn, err = consumerkey.DecodeConsumerWaitDueKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer wait due key", data, func() ([]byte, error) { return consumerkey.ConsumerWaitDueKey(cid, at, tn) })
		}
	}
	{
		var pos ids.StreamPos
		var cid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, pos, err = consumerkey.DecodeConsumerRedrivePosKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer redrive pos key", data, func() ([]byte, error) { return consumerkey.ConsumerRedrivePosKey(cid, tn, pos) })
		}
	}
	{
		var cid ids.ObjectID
		var at ids.EpochMicros
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, at, id, err = consumerkey.DecodeConsumerDLQKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer dlq key", data, func() ([]byte, error) { return consumerkey.ConsumerDLQKey(cid, tn, at, id) })
		}
	}
	{
		var cid ids.ObjectID
		var id [16]byte
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, id, err = consumerkey.DecodeConsumerDLQByIDKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer dlq by id key", data, func() ([]byte, error) { return consumerkey.ConsumerDLQByIDKey(cid, tn, id) })
		}
	}
	{
		var pos ids.StreamPos
		var cid ids.ObjectID
		var tn keyspace.Tenant
		var h consumerkey.ConsumerHolder
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, h, pos, err = consumerkey.DecodeConsumerHeldPosKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer held pos key", data, func() ([]byte, error) { return consumerkey.ConsumerHeldPosKey(cid, tn, h, pos) })
		}
	}
	{
		var seq ids.StreamSeq
		var cid ids.ObjectID
		var stamp ids.Stamp
		var at ids.EpochMicros
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, stamp, at, seq, err = consumerkey.DecodeConsumerSeekSkipKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer seek skip key", data, func() ([]byte, error) {
				return consumerkey.ConsumerSeekSkipKey(cid, tn, stamp, at, seq)
			})
		}
	}
	{
		var cid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, err = consumerkey.DecodeConsumerSeekKey(data) })
		if err == nil {
			checkCanonicalKey(t, "consumer seek key", data, func() ([]byte, error) { return consumerkey.ConsumerSeekKey(cid, tn) })
		}
	}
	{
		var cid ids.ObjectID
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { cid, tn, rest, err = consumerkey.DecodeConsumerStatePrefix(data) })
		if err == nil {
			checkCanonicalPrefix(t, "consumer_state prefix", data, rest, func() ([]byte, error) { return consumerkey.ConsumerStatePrefix(cid, tn) })
		}
	}
}

// FuzzDecodeConsumerValues feeds arbitrary bytes to every KV value decoder
// in package consumerkey, checking bounded allocation and strict canonical
// re-encoding.
func FuzzDecodeConsumerValues(f *testing.F) {
	ref := streamkey.StreamEventRef{Pos: 7, Size: 128}
	id := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	ev := consumerkey.ConsumerEvent{StreamEventRef: ref, Seq: 9, EmittedAt: -5, VisibleAt: 10, OrderingKey: opt.Some("ord")}
	f.Add(consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{StartVisibleAt: 1, LatestMode: true, BackfillDone: true}))
	f.Add(consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{ShardDLQBytes: 3, ShardInStreamRedrivenBytes: 4, ShardOutOfStreamBytes: 5, ConvergedPerTenantBytes: math.MaxUint64}))
	f.Add(consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{DLQBytes: 1, InStreamRedrivenBytes: math.MaxUint64, OutOfStreamBytes: 2}))
	f.Add(consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{SeekEpoch: 1, InStream: consumerkey.ConsumerBandCounts{PendingCount: 2}}))
	f.Add(consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{SeekEpoch: 1, SeekFloor: consumerkey.SeekFloorTime, SeekFloorAt: -3, SeekBackfill: opt.Some(consumerkey.ConsumerSeekBackfill{Seq: 4})}))
	f.Add(consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev, RedriveCount: 1, FromRedrive: true}))
	f.Add(consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev, DeliverCount: 2, DeferCount: 3, LastError: opt.Some("err")}))
	f.Add(consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev, DeferCount: 1}))
	f.Add(consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{Event: ev, State: consumerkey.StateDeferred, DueAt: 5, Place: consumerkey.ConsumerQueuePos{QueuedAt: 4, EnqueueSeq: 9}, AckWaitMicros: 10, Token: 3, DeliverCount: 1, DeferCount: 2, LastError: opt.Some("err"), FromRedrive: true}))
	f.Add(consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{Event: ev, Reason: consumerkey.DeadLetterMaxDefer, LastError: opt.Some("err"), DeliverCount: 2, DeferCount: 3, RedriveCount: 1}))
	f.Add(consumerkey.EncodeConsumerTimeValue(math.MinInt64))
	f.Add(consumerkey.EncodeConsumerHeldCount(1))
	f.Add(consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: id, Pos: 7, Place: consumerkey.ConsumerQueuePos{QueuedAt: -1, EnqueueSeq: 2}}))
	f.Add(consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: id, Pos: 7, Place: consumerkey.ConsumerQueuePos{QueuedAt: -1, EnqueueSeq: 2}, AckWaitMicros: opt.Some[ids.DurationMicros](30_000_000)}))
	f.Add([]byte{})
	f.Add(append(make([]byte, 44), 0x80, 0x00, 0x00))

	f.Fuzz(func(t *testing.T, data []byte) {
		n := len(data)

		{
			var v consumerkey.ConsumerShardMeta
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = consumerkey.DecodeConsumerShardMeta(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer shard meta", data, consumerkey.EncodeConsumerShardMeta(v))
			}
		}
		{
			var v consumerkey.ConsumerTenantStats
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = consumerkey.DecodeConsumerTenantStats(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer tenant stats", data, consumerkey.EncodeConsumerTenantStats(v))
			}
		}
		{
			var v consumerkey.ConsumerPending
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = consumerkey.DecodeConsumerPending(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer pending", data, consumerkey.EncodeConsumerPending(v))
			}
		}
		{
			var v consumerkey.ConsumerInflight
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = consumerkey.DecodeConsumerInflight(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer inflight", data, consumerkey.EncodeConsumerInflight(v))
			}
		}
		{
			var v consumerkey.ConsumerDeadLetter
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = consumerkey.DecodeConsumerDeadLetter(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer dead letter", data, consumerkey.EncodeConsumerDeadLetter(v))
			}
		}
		{
			var v ids.EpochMicros
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = consumerkey.DecodeConsumerTimeValue(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer time value", data, consumerkey.EncodeConsumerTimeValue(v))
			}
		}
		{
			var v consumerkey.ConsumerUnsettled
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = consumerkey.DecodeConsumerUnsettled(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer unsettled", data, consumerkey.EncodeConsumerUnsettled(v))
			}
		}
		{
			var v uint64
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = consumerkey.DecodeConsumerHeldCount(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "consumer held count", data, consumerkey.EncodeConsumerHeldCount(v))
			}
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
