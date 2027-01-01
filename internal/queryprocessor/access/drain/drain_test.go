package drain

import (
	"errors"
	"maps"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

const testTenantTypeID = ids.TenantTypeID(7)

type memReader struct {
	now          time.Time
	liveErr      error
	kv           map[string][]byte
	lookups      int
	scans        int
	rangeEntries int
}

func newMemReader(now time.Time) *memReader {
	return &memReader{now: now, kv: map[string][]byte{}}
}

func (r *memReader) CheckLive() error { return r.liveErr }
func (r *memReader) Time() time.Time  { return r.now }

func (r *memReader) Lookup(key []byte) ([]byte, bool, error) {
	r.lookups++
	v, ok := r.kv[string(key)]
	return v, ok, nil
}

func (r *memReader) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	r.scans++
	keys := slices.Sorted(maps.Keys(r.kv))
	for _, k := range keys {
		if k < string(lower) {
			continue
		}
		if upper != nil && k >= string(upper) {
			break
		}
		if err := fn([]byte(k), r.kv[k]); err != nil {
			return err
		}
		r.rangeEntries++
	}
	return nil
}

type memCatalog struct {
	descs map[catalog.ObjectID]catalog.Descriptor
}

func (c memCatalog) Name(catalog.ObjectID, string) (catalog.NameTarget, bool, error) {
	return catalog.NameTarget{}, false, nil
}

func (c memCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	d, ok := c.descs[id]
	return d, ok, nil
}

func putDesc(r *memReader, c memCatalog, d catalog.Descriptor) {
	id := d.Object().ID
	r.kv[string(catalog.DescriptorKey(id))] = nil
	c.descs[id] = d
}

func mustTenant(t *testing.T, typeID ids.TenantTypeID, name string) (tenant.Key, keyspace.Tenant) {
	t.Helper()
	tn, err := tenant.Parse(typeID, name, "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	return tn, txn.KeyTenant(tn)
}

func streamWithConsumer(r *memReader, c memCatalog, streamID, consumerID catalog.ObjectID, start catalog.ConsumerStart) {
	s := catalog.NewStream(streamID)
	s.Schema.TenantType = testTenantTypeID
	putDesc(r, c, s)
	putDesc(r, c, &catalog.Consumer{
		ID:     consumerID,
		Stream: streamID,
		Start:  start,
	})
}

func putQueue(r *memReader, c memCatalog, queueID catalog.ObjectID) {
	q := &catalog.Queue{ID: queueID}
	q.Schema.TenantType = testTenantTypeID
	putDesc(r, c, q)
}

func putConsumerStats(t *testing.T, r *memReader, consumerID catalog.ObjectID, kt keyspace.Tenant, st consumerkey.ConsumerTenantStats) {
	t.Helper()
	key, err := consumerkey.ConsumerTenantStatsKey(consumerID, kt)
	if err != nil {
		t.Fatal(err)
	}
	r.kv[string(key)] = consumerkey.EncodeConsumerTenantStats(st)
}

func putStreamStats(t *testing.T, r *memReader, streamID catalog.ObjectID, kt keyspace.Tenant, st streamkey.StreamTenantStats) {
	t.Helper()
	key, err := streamkey.StreamTenantStatsKey(streamID, kt)
	if err != nil {
		t.Fatal(err)
	}
	r.kv[string(key)] = streamkey.EncodeStreamTenantStats(st)
}

func putOutboxCount(t *testing.T, r *memReader, kt keyspace.Tenant, count uint64) {
	t.Helper()
	key, err := outboxkey.OutboxSenderStatsKey(kt)
	if err != nil {
		t.Fatal(err)
	}
	r.kv[string(key)] = outboxkey.EncodeOutboxStats(outboxkey.OutboxStats{Count: count, Bytes: count * 8})
}

func wantNotDrained(t *testing.T, what string, err error, wantCategory string, wantCount uint64) {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.TenantNotDrained {
		t.Fatalf("%s = %v, want TENANT_NOT_DRAINED", what, err)
	}
	if cat, _ := de.Value(reasons.MetadataPendingCategory); cat != wantCategory {
		t.Errorf("%s pendingCategory = %q, want %q", what, cat, wantCategory)
	}
	if cnt, _ := de.Value(reasons.MetadataPendingCount); cnt != strconv.FormatUint(wantCount, 10) {
		t.Errorf("%s pendingCount = %q, want %d", what, cnt, wantCount)
	}
}

func TestCheckCountsEmitAsyncAgainstSenderOnly(t *testing.T) {
	now := time.UnixMicro(1_000_000)
	senderTN, senderKT := mustTenant(t, testTenantTypeID, "sender")
	receiverTN, _ := mustTenant(t, testTenantTypeID, "receiver")
	r := newMemReader(now)
	c := memCatalog{descs: map[catalog.ObjectID]catalog.Descriptor{}}
	ops := []txn.DrainOp{txn.DrainEmitAsync{Src: senderKT}}

	if err := Check(r, c, ops, receiverTN); err != nil {
		t.Fatalf("receiver drain check failed for sender's EMIT ASYNC INTO: %v", err)
	}
	wantNotDrained(t, "sender drain check", Check(r, c, ops, senderTN), "outbox", 1)
}

func TestCheckReportsEachUndrainedCategory(t *testing.T) {
	now := time.UnixMicro(1_000_000)
	tn, kt := mustTenant(t, testTenantTypeID, "acme")
	cases := []struct {
		name     string
		setup    func(t *testing.T, r *memReader, c memCatalog)
		category string
		count    uint64
	}{
		{
			name: "pending",
			setup: func(t *testing.T, r *memReader, c memCatalog) {
				streamWithConsumer(r, c, 10, 20, catalog.StartEarliest{})
				putConsumerStats(t, r, 20, kt, consumerkey.ConsumerTenantStats{
					InStream: consumerkey.ConsumerBandCounts{PendingCount: 2, DeliveringCount: 1},
				})
			},
			category: "pending",
			count:    3,
		},
		{
			name: "dlq",
			setup: func(t *testing.T, r *memReader, c memCatalog) {
				streamWithConsumer(r, c, 10, 20, catalog.StartEarliest{})
				putConsumerStats(t, r, 20, kt, consumerkey.ConsumerTenantStats{DLQCount: 4})
			},
			category: "dlq",
			count:    4,
		},
		{
			name: "scheduled",
			setup: func(t *testing.T, r *memReader, c memCatalog) {
				streamWithConsumer(r, c, 10, 20, catalog.StartEarliest{})
				putStreamStats(t, r, 10, kt, streamkey.StreamTenantStats{
					ScheduledCount:  2,
					NextScheduledAt: ids.EpochMicrosOf(now) + 100,
				})
			},
			category: "scheduled",
			count:    2,
		},
		{
			name: "outbox",
			setup: func(t *testing.T, r *memReader, _ memCatalog) {
				putOutboxCount(t, r, kt, 5)
			},
			category: "outbox",
			count:    5,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newMemReader(now)
			c := memCatalog{descs: map[catalog.ObjectID]catalog.Descriptor{}}
			tc.setup(t, r, c)
			wantNotDrained(t, tc.name, Check(r, c, nil, tn), tc.category, tc.count)
		})
	}
}

func TestCheckPromotesDueScheduledEvents(t *testing.T) {
	now := time.UnixMicro(2_000_000)
	nowMicros := ids.EpochMicrosOf(now)
	tn, kt := mustTenant(t, testTenantTypeID, "acme")
	r := newMemReader(now)
	c := memCatalog{descs: map[catalog.ObjectID]catalog.Descriptor{}}
	streamWithConsumer(r, c, 10, 20, catalog.StartEarliest{})
	putQueue(r, c, 30)

	// One due event on stream 10 (promoted to pending for consumer 20), one
	// future event on queue 30 (remains scheduled).
	dueKey, err := streamkey.StreamSchedByTimeKey(10, kt, nowMicros, 1)
	if err != nil {
		t.Fatal(err)
	}
	r.kv[string(dueKey)] = nil
	putStreamStats(t, r, 10, kt, streamkey.StreamTenantStats{ScheduledCount: 1, NextScheduledAt: nowMicros})
	putStreamStats(t, r, 30, kt, streamkey.StreamTenantStats{ScheduledCount: 1, NextScheduledAt: nowMicros + 5})

	// ACKing consumer 20 leaves only the future scheduled event on queue 30.
	wantNotDrained(t, "before ack", Check(r, c, nil, tn), "pending", 1)
	wantNotDrained(t, "after ack", Check(r, c, []txn.DrainOp{
		txn.DrainSettle{Consumer: 20, Tenant: kt, Action: commitrequest.SettleAck},
	}, tn), "scheduled", 1)

	// Consumer with StartTime saved as not taking later events before At does
	// not take the due event, even when the current clock is before At.
	rStart := newMemReader(now)
	cStart := memCatalog{descs: map[catalog.ObjectID]catalog.Descriptor{}}
	streamWithConsumer(rStart, cStart, 10, 21, catalog.StartTime{At: nowMicros + 10, Decision: catalog.StartDecisionCompares})
	rStart.kv[string(dueKey)] = nil
	putStreamStats(t, rStart, 10, kt, streamkey.StreamTenantStats{ScheduledCount: 1, NextScheduledAt: nowMicros})
	if err := Check(rStart, cStart, nil, tn); err != nil {
		t.Fatalf("due event before StartTime left tenant undrained: %v", err)
	}

	// Consumer whose saved StartTime decision is TakesLater=true takes a due
	// event even when the current clock is before At.
	rPast := newMemReader(now)
	cPast := memCatalog{descs: map[catalog.ObjectID]catalog.Descriptor{}}
	streamWithConsumer(rPast, cPast, 10, 22, catalog.StartTime{At: nowMicros + 10, Decision: catalog.StartDecisionTakesLater})
	rPast.kv[string(dueKey)] = nil
	putStreamStats(t, rPast, 10, kt, streamkey.StreamTenantStats{ScheduledCount: 1, NextScheduledAt: nowMicros})
	wantNotDrained(t, "saved TakesLater=true ignores current clock", Check(rPast, cPast, nil, tn), "pending", 1)
}

func TestCheckAppliesUncommittedOpsInOrder(t *testing.T) {
	now := time.UnixMicro(3_000_000)
	tn, kt := mustTenant(t, testTenantTypeID, "acme")
	otherTN, otherKT := mustTenant(t, testTenantTypeID, "other")
	r := newMemReader(now)
	c := memCatalog{descs: map[catalog.ObjectID]catalog.Descriptor{}}
	streamWithConsumer(r, c, 10, 20, catalog.StartEarliest{})
	streamWithConsumer(r, c, 11, 21, catalog.StartEarliest{})

	// Exercise Emit, Cancel, InsertDLQ, DeleteDLQ, Redrive, Settle (Ack/Term/Extend),
	// Truncate, and Purge (for another tenant vs this tenant).
	ops := []txn.DrainOp{
		// Unrelated tenant ops do not affect acme.
		txn.DrainEmit{Stream: 10, Tenant: otherKT},
		txn.DrainPurge{Tenant: otherTN, Force: true},
		// Emit 1 visible + 1 scheduled on stream 10, cancel scheduled.
		txn.DrainEmit{Stream: 10, Tenant: kt, MayBeScheduled: false},
		txn.DrainEmit{Stream: 10, Tenant: kt, MayBeScheduled: true},
		txn.DrainCancel{Stream: 10, Tenant: kt},
		// Extend does nothing; TERM moves visible pending -> DLQ; TERM with empty pending adds nothing.
		txn.DrainSettle{Consumer: 20, Tenant: kt, Action: commitrequest.SettleExtend},
		txn.DrainSettle{Consumer: 20, Tenant: kt, Action: commitrequest.SettleTerm},
		txn.DrainSettle{Consumer: 20, Tenant: kt, Action: commitrequest.SettleTerm},
		// Insert 2 into DLQ (dlq=3), delete 1 (dlq=2), redrive 2 (pending=2, dlq=0).
		txn.DrainInsertDLQ{Stream: 10, Consumer: 20, Tenant: kt},
		txn.DrainInsertDLQ{Stream: 10, Consumer: 20, Tenant: kt},
		txn.DrainDeleteDLQ{Consumer: 20, Tenant: kt, Count: 1},
		txn.DrainRedrive{Consumer: 20, Tenant: kt, Count: 2},
		// ACK 1 event on consumer 20 (pending=1, dlq=0).
		txn.DrainSettle{Consumer: 20, Tenant: kt, Action: commitrequest.SettleAck},
		// Emit on stream 11, truncate stream 10 (leaves only stream 11 pending).
		txn.DrainEmit{Stream: 11, Tenant: kt},
		txn.DrainTruncate{Stream: 10, Tenant: tn},
	}
	wantNotDrained(t, "stream 11 remains after truncating stream 10", Check(r, c, ops, tn), "pending", 1)

	// Truncating stream 11 too drains the tenant completely.
	opsDrained := append(slices.Clone(ops), txn.DrainTruncate{Stream: 11, Tenant: tn})
	if err := Check(r, c, opsDrained, tn); err != nil {
		t.Fatalf("expected drained after truncating both streams: %v", err)
	}

	// Plain purge clears snapshot counts and earlier ops for its tenant.
	putOutboxCount(t, r, kt, 2)
	wantNotDrained(t, "outbox remains before purge", Check(r, c, nil, tn), "outbox", 2)
	if err := Check(r, c, []txn.DrainOp{txn.DrainPurge{Tenant: tn, Force: false}}, tn); err != nil {
		t.Fatalf("expected drained after plain purge: %v", err)
	}
}

func TestCheckSkipsFailureAfterUncertainOpUntilPurgeForce(t *testing.T) {
	now := time.UnixMicro(4_000_000)
	tn, kt := mustTenant(t, testTenantTypeID, "acme")
	uncertainOps := []struct {
		name string
		op   txn.DrainOp
	}{
		{"nak", txn.DrainSettle{Consumer: 20, Tenant: kt, Action: commitrequest.SettleNak}},
		{"defer", txn.DrainSettle{Consumer: 20, Tenant: kt, Action: commitrequest.SettleDefer}},
	}
	for _, tc := range uncertainOps {
		t.Run(tc.name, func(t *testing.T) {
			r := newMemReader(now)
			c := memCatalog{descs: map[catalog.ObjectID]catalog.Descriptor{}}
			streamWithConsumer(r, c, 10, 20, catalog.StartEarliest{})
			putConsumerStats(t, r, 20, kt, consumerkey.ConsumerTenantStats{
				InStream: consumerkey.ConsumerBandCounts{PendingCount: 1},
			})

			// Uncertain op suppresses TENANT_NOT_DRAINED.
			if err := Check(r, c, []txn.DrainOp{tc.op}, tn); err != nil {
				t.Fatalf("expected nil after %s, got %v", tc.name, err)
			}
			// Plain PURGE does NOT clear unsure.
			afterPlainPurge := []txn.DrainOp{
				tc.op,
				txn.DrainPurge{Tenant: tn, Force: false},
				txn.DrainEmit{Stream: 10, Tenant: kt},
			}
			if err := Check(r, c, afterPlainPurge, tn); err != nil {
				t.Fatalf("expected plain purge to keep unsure after %s, got %v", tc.name, err)
			}
			// PURGE FORCE clears unsure, so a subsequent Emit fails.
			afterForcePurge := []txn.DrainOp{
				tc.op,
				txn.DrainPurge{Tenant: tn, Force: true},
				txn.DrainEmit{Stream: 10, Tenant: kt},
			}
			wantNotDrained(t, "after purge force and emit", Check(r, c, afterForcePurge, tn), "pending", 1)
		})
	}
}

func TestCheckReturnsCheckLiveErrorImmediately(t *testing.T) {
	sentinel := errors.New("tx failed")
	r := newMemReader(time.UnixMicro(5_000_000))
	r.liveErr = sentinel
	c := memCatalog{descs: map[catalog.ObjectID]catalog.Descriptor{}}
	tn, _ := mustTenant(t, testTenantTypeID, "acme")

	if err := Check(r, c, nil, tn); !errors.Is(err, sentinel) {
		t.Fatalf("Check = %v, want %v", err, sentinel)
	}
	if r.lookups != 0 || r.scans != 0 {
		t.Fatalf("Check performed %d lookups and %d scans after CheckLive error", r.lookups, r.scans)
	}
}

func TestCheckFlatInSettledStreamHistory(t *testing.T) {
	now := time.UnixMicro(6_000_000)
	tn, kt := mustTenant(t, testTenantTypeID, "acme")
	workmeter.Check(t, "drain check visits", workmeter.Sizes{Small: 10, Large: 100}, workmeter.Flat{Slack: 0}, func(n int) uint64 {
		r := newMemReader(now)
		c := memCatalog{descs: map[catalog.ObjectID]catalog.Descriptor{}}
		streamWithConsumer(r, c, 10, 20, catalog.StartEarliest{})
		for i := range n {
			seq := ids.StreamSeq(i + 1)
			stamp := ids.Stamp(100 + i)
			at := ids.EpochMicros(100 + i)
			key, err := streamkey.StreamByVisibleAtKey(10, kt, stamp, at, seq)
			if err != nil {
				t.Fatal(err)
			}
			r.kv[string(key)] = nil
		}
		r.kv[string(streamkey.StreamShardStatsKey(10))] = streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{
			NextSeq: ids.StreamSeq(n + 1),
		})
		putStreamStats(t, r, 10, kt, streamkey.StreamTenantStats{VisibleCount: uint64(n)})
		if err := Check(r, c, nil, tn); err != nil {
			t.Fatalf("Check after %d settled events failed: %v", n, err)
		}
		return uint64(r.lookups + r.rangeEntries)
	})
}
