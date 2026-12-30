package adjudicator

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

type completedSnapshot struct {
	hasShard bool
	shard    consumerkey.CompletedCounts
	tenants  map[string]consumerkey.CompletedCounts
	records  map[string]map[[16]byte]consumerkey.CompletedRecord
	recBytes map[string]map[[16]byte]uint64
	byTime   map[string]map[string]ids.EpochMicros
	ageIdx   map[uint16]ids.EpochMicros
	byIDIdx  map[uint16]ids.EpochMicros
	rawKeys  [][]byte
	rawVals  [][]byte
}

func (e *consumerEnv) readCompleted(t *testing.T, c Consumer, knownTenants ...string) completedSnapshot {
	t.Helper()
	e.cs.mu.Lock()
	e.cs.applyLocked()
	chunks := maps.Clone(e.cs.chunks)
	e.cs.mu.Unlock()

	snap := completedSnapshot{
		tenants:  map[string]consumerkey.CompletedCounts{},
		records:  map[string]map[[16]byte]consumerkey.CompletedRecord{},
		recBytes: map[string]map[[16]byte]uint64{},
		byTime:   map[string]map[string]ids.EpochMicros{},
		ageIdx:   map[uint16]ids.EpochMicros{},
		byIDIdx:  map[uint16]ids.EpochMicros{},
	}
	group := consumerkey.CompletedEventGroupSpan(c.ID)
	for _, k := range slices.Sorted(maps.Keys(chunks)) {
		key, val := []byte(k), chunks[k]
		if !group.Contains(key) {
			continue
		}
		snap.rawKeys = append(snap.rawKeys, bytes.Clone(key))
		snap.rawVals = append(snap.rawVals, bytes.Clone(val))
		_, tn, rest, err := consumerkey.DecodeCompletedEventPrefix(key)
		if err != nil {
			t.Fatalf("DecodeCompletedEventPrefix(%x): %v", key, err)
		}
		if len(rest) == 0 {
			t.Fatalf("completed_event key %x missing mark byte", key)
		}
		part, err := streamkey.EncodeStreamTenantPart(tn)
		if err != nil {
			t.Fatal(err)
		}
		pkey := string(part)
		switch rest[0] {
		case 0x00:
			if _, err := consumerkey.DecodeCompletedShardCountsKey(key); err != nil {
				t.Fatal(err)
			}
			sc, err := consumerkey.DecodeCompletedCounts(val)
			if err != nil {
				t.Fatal(err)
			}
			snap.hasShard, snap.shard = true, sc
		case 0x01:
			if _, _, err := consumerkey.DecodeCompletedCountsKey(key); err != nil {
				t.Fatal(err)
			}
			tc, err := consumerkey.DecodeCompletedCounts(val)
			if err != nil {
				t.Fatal(err)
			}
			snap.tenants[pkey] = tc
		case 0x02:
			_, _, evID, err := consumerkey.DecodeCompletedRecordKey(key)
			if err != nil {
				t.Fatal(err)
			}
			rec, err := consumerkey.DecodeCompletedRecord(val)
			if err != nil {
				t.Fatal(err)
			}
			sz, err := consumerkey.CompletedRecordBytes(key, val)
			if err != nil {
				t.Fatal(err)
			}
			if snap.records[pkey] == nil {
				snap.records[pkey] = map[[16]byte]consumerkey.CompletedRecord{}
				snap.recBytes[pkey] = map[[16]byte]uint64{}
			}
			snap.records[pkey][evID] = rec
			snap.recBytes[pkey][evID] = sz
		case 0x03:
			_, _, at, evID, err := consumerkey.DecodeCompletedByTimeKey(key)
			if err != nil {
				t.Fatal(err)
			}
			if len(val) != 0 {
				t.Fatalf("0x03 key %x has non-empty value %x", key, val)
			}
			if snap.byTime[pkey] == nil {
				snap.byTime[pkey] = map[string]ids.EpochMicros{}
			}
			snap.byTime[pkey][string(evID[:])] = at
		case 0x10:
			_, at, b, err := consumerkey.DecodeCompletedBucketAgeKey(key)
			if err != nil {
				t.Fatal(err)
			}
			if len(val) != 0 {
				t.Fatalf("0x10 key %x has non-empty value %x", key, val)
			}
			for _, tnStr := range knownTenants {
				if tnStr != "" && bytes.Contains(key, []byte(tnStr)) {
					t.Fatalf("SE-8 violation: 0x10 key %x contains tenant_id %q", key, tnStr)
				}
			}
			if prev, dup := snap.ageIdx[b]; dup {
				t.Fatalf("bucket %d has duplicate 0x10 entries: %d and %d", b, prev, at)
			}
			snap.ageIdx[b] = at
		case 0x11:
			_, b, err := consumerkey.DecodeCompletedBucketByIDKey(key)
			if err != nil {
				t.Fatal(err)
			}
			at, err := consumerkey.DecodeCompletedBucketOldestAt(val)
			if err != nil {
				t.Fatal(err)
			}
			for _, tnStr := range knownTenants {
				if tnStr != "" && (bytes.Contains(key, []byte(tnStr)) || bytes.Contains(val, []byte(tnStr))) {
					t.Fatalf("SE-8 violation: 0x11 key/value contains tenant_id %q", tnStr)
				}
			}
			snap.byIDIdx[b] = at
		default:
			t.Fatalf("unexpected completed_event mark %#02x in key %x", rest[0], key)
		}
	}

	// Verify 0x01/0x02/0x03 bijection and exact 0x02-only byte totals.
	var wantCount, wantSize uint64
	var wantOldest opt.Val[ids.EpochMicros]
	wantBuckets := map[uint16]ids.EpochMicros{}
	for pkey, tc := range snap.tenants {
		recs := snap.records[pkey]
		times := snap.byTime[pkey]
		if uint64(len(recs)) != tc.Count || len(times) != len(recs) {
			t.Fatalf("tenant %x: counts=%+v, len(0x02)=%d, len(0x03)=%d", pkey, tc, len(recs), len(times))
		}
		var tSize uint64
		var tOldest opt.Val[ids.EpochMicros]
		for evID, rec := range recs {
			if at, ok := times[string(evID[:])]; !ok || at != rec.CompletedAt {
				t.Fatalf("tenant %x event %x: 0x03 mismatch (got %v, ok=%t, want %d)", pkey, evID, at, ok, rec.CompletedAt)
			}
			tSize += snap.recBytes[pkey][evID]
			if cur, ok := tOldest.Get(); !ok || rec.CompletedAt < cur {
				tOldest = opt.Some(rec.CompletedAt)
			}
		}
		if tSize != tc.SizeBytes || tOldest != tc.OldestCompletedAt {
			t.Fatalf("tenant %x: counts=%+v, computed size=%d oldest=%v", pkey, tc, tSize, tOldest)
		}
		wantCount += tc.Count
		wantSize += tc.SizeBytes
		tOld, _ := tOldest.Get()
		if cur, ok := wantOldest.Get(); !ok || tOld < cur {
			wantOldest = opt.Some(tOld)
		}
		tn, err := streamkey.DecodeStreamTenantPart([]byte(pkey))
		if err != nil {
			t.Fatal(err)
		}
		b := tn.Bucket()
		if prev, ok := wantBuckets[b]; !ok || tOld < prev {
			wantBuckets[b] = tOld
		}
	}
	for pkey := range snap.records {
		if _, ok := snap.tenants[pkey]; !ok {
			t.Fatalf("tenant %x has 0x02 records without 0x01 counts", pkey)
		}
	}
	for pkey := range snap.byTime {
		if _, ok := snap.tenants[pkey]; !ok {
			t.Fatalf("tenant %x has 0x03 keys without 0x01 counts", pkey)
		}
	}
	if !maps.Equal(snap.ageIdx, wantBuckets) || !maps.Equal(snap.byIDIdx, wantBuckets) {
		t.Fatalf("bucket index mismatch: 0x10=%v 0x11=%v want=%v", snap.ageIdx, snap.byIDIdx, wantBuckets)
	}
	if wantCount == 0 {
		if snap.hasShard {
			t.Fatalf("shard 0x00 exists with %+v when count is 0", snap.shard)
		}
	} else {
		wantShard := consumerkey.CompletedCounts{Count: wantCount, SizeBytes: wantSize, OldestCompletedAt: wantOldest}
		if !snap.hasShard || snap.shard != wantShard {
			t.Fatalf("shard 0x00 = (has=%t, %+v), want %+v", snap.hasShard, snap.shard, wantShard)
		}
	}
	return snap
}

func countCompleted0x02Deletes(t *testing.T, e *consumerEnv, lsn logentry.LSN) int {
	t.Helper()
	n := 0
	for _, m := range e.j.entry(t, lsn).Mutations {
		del, ok := m.(logentry.TableDelete)
		if !ok {
			continue
		}
		if _, _, _, err := consumerkey.DecodeCompletedRecordKey(del.Key); err == nil {
			n++
		}
	}
	return n
}

func TestCompletedRecordsAllFourOutcomesAndSkipsDLQOnlyOps(t *testing.T) {
	c := testConsumer(10, 1)
	c.Start, c.MaxDeliver, c.MaxDefer = ConsumerStartEarliest, 2, 1
	c.AckWaitMicros = 2_000_000
	c.DeadLetterMaxAge = opt.Some[ids.DurationMicros](0)
	e := newConsumerEnv(newTestSet().add(c))
	catBefore := e.a.catalog
	sceneBefore := testport.SceneCount(testport.CompletedEventRecorded)

	var ops []commitrequest.StreamOp
	for i := range 5 {
		ops = append(ops, e.event(1, "acme", fmt.Sprintf("k%d", i)))
	}
	e.mustCommit(t, ops...)
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	ds := e.deliver(t, c, 5)
	if len(ds) != 5 {
		t.Fatalf("got %d deliveries, want 5", len(ds))
	}
	idOf := func(d commitrequest.Delivery) [16]byte {
		r, err := streamkey.DecodeReceipt(d.Receipt)
		if err != nil {
			t.Fatal(err)
		}
		return r.EventID
	}

	// 1. ACK preserving LastError from a prior NAK.
	e.mustCommit(t, settleOf(t, c, ds[0], commitrequest.SettleNak, "prior-nak"))
	againAck := e.deliver(t, c, 1)
	e.mustCommit(t, settleOf(t, c, againAck[0], commitrequest.SettleAck, ""))

	// 2. TERM.
	e.mustCommit(t, settleOf(t, c, ds[1], commitrequest.SettleTerm, "fatal-term"))

	// 3. MAX_DELIVER via SettleNak (even with dead_letter_max_age == 0).
	e.mustCommit(t, settleOf(t, c, ds[2], commitrequest.SettleNak, "nak-1"))
	againNak := e.deliver(t, c, 1)
	e.mustCommit(t, settleOf(t, c, againNak[0], commitrequest.SettleNak, "nak-2"))

	// 4. MAX_DEFER via SettleDefer.
	opDef1 := settleOf(t, c, ds[3], commitrequest.SettleDefer, "defer-1")
	opDef1.Delay = opt.Some(ids.DurationMicros(0))
	e.mustCommit(t, opDef1)
	againDef := e.deliver(t, c, 1)
	opDef2 := settleOf(t, c, againDef[0], commitrequest.SettleDefer, "defer-2")
	opDef2.Delay = opt.Some(ids.DurationMicros(0))
	e.mustCommit(t, opDef2)

	// 5. MAX_DELIVER via expireDeliveries (after advancing clock past AckWait
	// for attempt 1, waiting past retry backoff and redelivering, and advancing
	// past AckWait for attempt 2).
	e.clk.add(3 * time.Second)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	e.clk.add(2 * time.Second)
	e.deliver(t, c, 1)
	e.clk.add(3 * time.Second)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})

	// Non-terminal DLQ operations must NOT record 0x26.
	ins := commitrequest.ConsumerInsertDLQ{
		Stream: c.Stream, Consumer: c.ID,
		Event: logentry.StreamEvent{
			EventID: [16]byte{0xaa}, HasTenant: true, TenantTypeID: testTenantType, Tenant: "acme",
			Payload: logentry.NewEventBytes([]byte("manual")),
		},
		Reason: consumerkey.DeadLetterTerm, LastError: opt.Some("manual"),
	}
	e.mustCommit(t, ins)
	// Delete the manually inserted DLQ event before dead_letter_max_age == 0
	// expires the rest, confirming neither ConsumerDeleteDLQ nor DLQ age
	// expiry records 0x26.
	delManual := commitrequest.ConsumerDeleteDLQ{
		Stream: c.Stream, Consumer: c.ID, Tenant: keyspace.ForTenant(testTenantType, "acme"),
		Items: []commitrequest.DeadLetter{{DeadLetteredAt: ids.EpochMicrosOf(e.clk.now), EventID: [16]byte{0xaa}}},
	}
	e.mustCommit(t, delManual)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})

	if testport.Enabled && testport.SceneCount(testport.CompletedEventRecorded)-sceneBefore != 5 {
		t.Fatalf("CompletedEventRecorded delta = %d, want 5", testport.SceneCount(testport.CompletedEventRecorded)-sceneBefore)
	}
	if e.a.catalog != catBefore {
		t.Fatalf("CatalogVersion changed from %d to %d", catBefore, e.a.catalog)
	}

	snap := e.readCompleted(t, c, "acme")
	if snap.shard.Count != 5 {
		t.Fatalf("completed count = %d, want 5", snap.shard.Count)
	}
	part, err := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "acme"))
	if err != nil {
		t.Fatal(err)
	}
	recs := snap.records[string(part)]
	want := []struct {
		id      [16]byte
		seq     ids.StreamSeq
		outcome consumerkey.CompletedOutcome
		lastErr opt.Val[string]
		deliv   uint64
		deferN  uint64
	}{
		{idOf(ds[0]), ids.StreamSeq(ds[0].Seq), consumerkey.CompletedOutcomeAck, opt.Some("prior-nak"), 2, 0},
		{idOf(ds[1]), ids.StreamSeq(ds[1].Seq), consumerkey.CompletedOutcomeTerm, opt.Some("fatal-term"), 1, 0},
		{idOf(ds[2]), ids.StreamSeq(ds[2].Seq), consumerkey.CompletedOutcomeMaxDeliver, opt.Some("nak-2"), 2, 0},
		{idOf(ds[3]), ids.StreamSeq(ds[3].Seq), consumerkey.CompletedOutcomeMaxDefer, opt.Some("defer-2"), 1, 1},
		{idOf(ds[4]), ids.StreamSeq(ds[4].Seq), consumerkey.CompletedOutcomeMaxDeliver, opt.None[string](), 2, 0},
	}
	for _, w := range want {
		got, ok := recs[w.id]
		if !ok {
			t.Fatalf("missing completed_event record for %x", w.id)
		}
		if got.Seq != w.seq || got.Outcome != w.outcome || got.LastError != w.lastErr || got.DeliverCount != w.deliv || got.DeferCount != w.deferN {
			t.Errorf("record %x = %+v, want seq=%d outcome=%s lastErr=%v deliv=%d defer=%d", w.id, got, w.seq, w.outcome, w.lastErr, w.deliv, w.deferN)
		}
	}
	if _, leaked := recs[[16]byte{0xaa}]; leaked {
		t.Errorf("ConsumerInsertDLQ unexpectedly wrote a 0x26 record")
	}

	// Verify Queue and global Schedule tick recording with Seq == tick.Seq.
	q := testQueue(5, commitrequest.StreamLimits{MaxSize: opt.Some[uint64](1 << 20)})
	q.CompletedMaxAgeMicros, q.CompletedMaxSizeBytes = 24*3600*1_000_000, 64<<20
	sch := testSchedule(t, 6, "* * * * *", 1<<20)
	sch.CompletedMaxAgeMicros, sch.CompletedMaxSizeBytes = 7*24*3600*1_000_000, 64<<20
	e2, _ := scheduleEnv(t, sch)
	e2.changeCatalog(t, e2.set.add(q))
	e2.mustCommit(t, e2.queueEvent(q, "acme"))
	qds := e2.deliver(t, q, 1)
	e2.mustCommit(t, settleOf(t, q, qds[0], commitrequest.SettleAck, ""))
	qSnap := e2.readCompleted(t, q, "acme")
	if qSnap.shard.Count != 1 {
		t.Fatalf("queue completed count = %d, want 1", qSnap.shard.Count)
	}
	e2.at(time.Minute)
	e2.fire(t, sch)
	sds := e2.deliver(t, sch, 1)
	e2.mustCommit(t, settleOf(t, sch, sds[0], commitrequest.SettleAck, ""))
	sSnap := e2.readCompleted(t, sch)
	noPart, _ := streamkey.EncodeStreamTenantPart(keyspace.NoTenant())
	if sSnap.shard.Count != 1 || sSnap.records[string(noPart)][idOf(sds[0])].Seq != ids.StreamSeq(sds[0].Seq) {
		t.Fatalf("schedule completed snapshot = %+v, want 1 record with seq %d", sSnap, sds[0].Seq)
	}
}

func TestCompletedRedriveReplacesSingleRecordAndZeroAgeDeletesOld(t *testing.T) {
	c := testConsumer(10, 1)
	c.Start = ConsumerStartEarliest
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "acme", "a"), e.event(1, "acme", "b"))
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	ds := e.deliver(t, c, 2)
	idOf := func(d commitrequest.Delivery) [16]byte {
		r, err := streamkey.DecodeReceipt(d.Receipt)
		if err != nil {
			t.Fatal(err)
		}
		return r.EventID
	}

	e.mustCommit(t, settleOf(t, c, ds[0], commitrequest.SettleTerm, "err-1"))
	// REDRIVE and ACK in the SAME microsecond: must keep exactly 1 record and 1 0x03 key.
	e.mustCommit(t, e.redriveOf(t, c, ds[0]))
	r1 := e.deliver(t, c, 1)
	e.mustCommit(t, settleOf(t, c, r1[0], commitrequest.SettleAck, ""))
	snap := e.readCompleted(t, c, "acme")
	part, _ := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "acme"))
	if snap.shard.Count != 1 || snap.records[string(part)][idOf(ds[0])].Outcome != consumerkey.CompletedOutcomeAck || snap.records[string(part)][idOf(ds[0])].RedriveCount != 1 {
		t.Fatalf("same-microsecond redrive snapshot = %+v", snap)
	}

	// Re-TERM at later time, REDRIVE, and ACK again at even later time: still 1 record.
	e.clk.add(10 * time.Second)
	e.mustCommit(t, settleOf(t, c, ds[1], commitrequest.SettleTerm, "err-2"))
	e.clk.add(10 * time.Second)
	e.mustCommit(t, e.redriveOf(t, c, ds[1]))
	r2 := e.deliver(t, c, 1)
	e.clk.add(10 * time.Second)
	e.mustCommit(t, settleOf(t, c, r2[0], commitrequest.SettleAck, ""))
	snap = e.readCompleted(t, c, "acme")
	if snap.shard.Count != 2 || snap.records[string(part)][idOf(ds[1])].LastError != opt.Some("err-2") {
		t.Fatalf("later redrive snapshot = %+v", snap)
	}

	// ALTER completed_max_age = 0: new events record nothing.
	e.mustCommit(t, e.event(1, "acme", "c"), e.event(1, "acme", "d"))
	c0 := c
	c0.CompletedMaxAgeMicros = 0
	e.alter(t, c0)
	// New event settled under 0s writes nothing.
	fresh := e.deliver(t, c0, 2)
	e.mustCommit(t, settleOf(t, c0, fresh[0], commitrequest.SettleAck, ""))
	if got := e.readCompleted(t, c0, "acme").shard.Count; got != 2 {
		t.Fatalf("under completed_max_age=0, fresh ACK changed count to %d, want 2", got)
	}
	_ = fresh[1]
}

func TestCompletedZeroAgeDeletesPreAlterRecordOnRedrive(t *testing.T) {
	c := testConsumer(10, 1)
	c.Start = ConsumerStartEarliest
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "acme", "a"), e.event(1, "acme", "b"))
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	ds := e.deliver(t, c, 2)
	e.mustCommit(t, settleOf(t, c, ds[0], commitrequest.SettleTerm, "old-err"))
	e.clk.add(5 * time.Second)
	e.mustCommit(t, settleOf(t, c, ds[1], commitrequest.SettleAck, ""))
	if got := e.readCompleted(t, c, "acme").shard.Count; got != 2 {
		t.Fatalf("pre-ALTER count = %d, want 2", got)
	}
	c0 := c
	c0.CompletedMaxAgeMicros = 0
	e.alter(t, c0)
	e.mustCommit(t, e.redriveOf(t, c0, ds[0]))
	rd := e.deliver(t, c0, 1)
	e.mustCommit(t, settleOf(t, c0, rd[0], commitrequest.SettleAck, ""))
	snap := e.readCompleted(t, c0, "acme")
	if snap.shard.Count != 1 {
		t.Fatalf("after redrive+ACK under 0s, count = %d, want 1", snap.shard.Count)
	}
	// ConsumerExpire drains the remaining pre-ALTER record to 0.
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c0.ID})
	snap = e.readCompleted(t, c0, "acme")
	if snap.shard.Count != 0 || snap.hasShard {
		t.Fatalf("after expire under 0s, snapshot = %+v, want empty", snap)
	}
}

func TestCompletedSizeInlineCapAndExpireDrain(t *testing.T) {
	c := testConsumer(10, 1)
	c.Start, c.MaxInflightPerTenant, c.MaxInflight = ConsumerStartEarliest, 500, 500
	e := newConsumerEnv(newTestSet().add(c))
	const total = 270
	var ops []commitrequest.StreamOp
	for i := range total {
		ops = append(ops, e.event(1, "acme", fmt.Sprintf("k%03d", i)))
	}
	e.commitMany(t, ops)
	e.backfillAll(t, c)
	ds := e.deliverAll(t, c, 4, 300)
	if len(ds) != total {
		t.Fatalf("got %d deliveries, want %d", len(ds), total)
	}
	for i := range total - 1 {
		e.clk.add(time.Microsecond)
		e.mustCommit(t, settleOf(t, c, ds[i], commitrequest.SettleAck, ""))
	}
	before := e.readCompleted(t, c, "acme")
	if before.shard.Count != total-1 {
		t.Fatalf("count = %d, want %d", before.shard.Count, total-1)
	}

	// Shrink completed_max_bytes so almost all records exceed it.
	small := c
	small.CompletedMaxSizeBytes = 300
	e.alter(t, small)
	evictSceneBefore := testport.SceneCount(testport.CompletedEventEvictedSize)

	ans := e.mustCommit(t, settleOf(t, small, ds[total-1], commitrequest.SettleAck, ""))
	if !ans.More {
		t.Fatalf("inline eviction left excess bytes without More=true")
	}
	if wantDue := opt.Some(ids.EpochMicrosOf(ans.CommitTime)); ans.NextDue.Date != wantDue {
		t.Fatalf("inline eviction NextDue = %v, want %v", ans.NextDue.Date, wantDue)
	}
	if deleted := countCompleted0x02Deletes(t, e, ans.LSN); deleted != commitrequest.MaxCompletedEvictPerSettle {
		t.Fatalf("inline settle deleted %d 0x02 records, want %d", deleted, commitrequest.MaxCompletedEvictPerSettle)
	}
	if testport.Enabled && testport.SceneCount(testport.CompletedEventEvictedSize)-evictSceneBefore != commitrequest.MaxCompletedEvictPerSettle {
		t.Fatalf("CompletedEventEvictedSize delta = %d, want %d", testport.SceneCount(testport.CompletedEventEvictedSize)-evictSceneBefore, commitrequest.MaxCompletedEvictPerSettle)
	}
	afterInline := e.readCompleted(t, small, "acme")
	if afterInline.shard.Count != total-commitrequest.MaxCompletedEvictPerSettle {
		t.Fatalf("after inline eviction count = %d, want %d", afterInline.shard.Count, total-commitrequest.MaxCompletedEvictPerSettle)
	}

	// First ConsumerExpire deletes at most maxCompletedEvictPerExpire (256) and reports More=true.
	expAns := e.mustCommit(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: small.ID})
	if deleted := countCompleted0x02Deletes(t, e, expAns.LSN); deleted > maxCompletedEvictPerExpire || deleted != maxCompletedEvictPerExpire {
		t.Fatalf("first expire deleted %d 0x02 records, want %d", deleted, maxCompletedEvictPerExpire)
	}
	if !expAns.More {
		t.Fatalf("first expire did not set More=true while excess records remained")
	}
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: small.ID})
	final := e.readCompleted(t, small, "acme")
	if final.shard.SizeBytes > small.CompletedMaxSizeBytes {
		t.Fatalf("after expire drain, SizeBytes=%d > CompletedMaxSizeBytes=%d", final.shard.SizeBytes, small.CompletedMaxSizeBytes)
	}
}

func sameBucketTenants(t *testing.T) (a, b, other string) {
	t.Helper()
	a = "tenant-0"
	bA := keyspace.ForTenant(testTenantType, a).Bucket()
	for i := 1; i < 100_000; i++ {
		cand := fmt.Sprintf("tenant-%d", i)
		bc := keyspace.ForTenant(testTenantType, cand).Bucket()
		if bc == bA && b == "" {
			b = cand
		} else if bc != bA && other == "" {
			other = cand
		}
		if b != "" && other != "" {
			return a, b, other
		}
	}
	t.Fatal("failed to find two tenants in the same bucket")
	return "", "", ""
}

func TestCompletedAgeExpireAndSE8BucketIsolation(t *testing.T) {
	tnA, tnB, tnC := sameBucketTenants(t)
	c := testConsumer(10, 1)
	c.Start, c.CompletedMaxAgeMicros = ConsumerStartEarliest, 10_000_000
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, tnA, "a"), e.event(1, tnB, "b"), e.event(1, tnC, "c"))
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	ds := e.deliver(t, c, 3)
	byTn := map[string]commitrequest.Delivery{}
	for _, d := range ds {
		id, _ := d.Tenant.ID()
		byTn[id] = d
	}
	ansA := e.mustCommit(t, settleOf(t, c, byTn[tnA], commitrequest.SettleAck, ""))
	tA := ids.EpochMicrosOf(ansA.CommitTime)
	e.clk.add(2 * time.Second)
	ansB := e.mustCommit(t, settleOf(t, c, byTn[tnB], commitrequest.SettleAck, ""))
	tB := ids.EpochMicrosOf(ansB.CommitTime)
	e.clk.add(2 * time.Second)
	e.mustCommit(t, settleOf(t, c, byTn[tnC], commitrequest.SettleAck, ""))

	// SE-8: no 0x10/0x11 contains any tenant_id bytes.
	snap := e.readCompleted(t, c, tnA, tnB, tnC)
	sharedBucket := keyspace.ForTenant(testTenantType, tnA).Bucket()
	if snap.ageIdx[sharedBucket] != tA {
		t.Fatalf("shared bucket oldest = %d, want %d", snap.ageIdx[sharedBucket], tA)
	}

	// Truncate tnA (already ACKed all events, so !t.has): clears tnA's 0x26 and refreshes shared bucket to tB.
	e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(testTenantType, tnA)})
	snap = e.readCompleted(t, c, tnA, tnB, tnC)
	if snap.shard.Count != 2 || snap.ageIdx[sharedBucket] != tB {
		t.Fatalf("after truncate tnA: count=%d bucketOldest=%d, want count=2 bucketOldest=%d", snap.shard.Count, snap.ageIdx[sharedBucket], tB)
	}

	// Truncate tnB (last tenant in shared bucket): removes shared bucket's 0x10/0x11.
	e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(testTenantType, tnB)})
	snap = e.readCompleted(t, c, tnA, tnB, tnC)
	if _, exists := snap.ageIdx[sharedBucket]; exists || snap.shard.Count != 1 {
		t.Fatalf("after truncate tnB: snap=%+v, want shared bucket removed and count=1", snap)
	}

	// Age expiry deletes tnC and emits CompletedEventEvictedAge.
	ageSceneBefore := testport.SceneCount(testport.CompletedEventEvictedAge)
	e.clk.add(10 * time.Second)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if testport.Enabled && testport.SceneCount(testport.CompletedEventEvictedAge)-ageSceneBefore != 1 {
		t.Fatalf("CompletedEventEvictedAge delta = %d, want 1", testport.SceneCount(testport.CompletedEventEvictedAge)-ageSceneBefore)
	}
	snap = e.readCompleted(t, c, tnA, tnB, tnC)
	if snap.shard.Count != 0 || snap.hasShard {
		t.Fatalf("after age expire: snap=%+v, want empty", snap)
	}

	// Global Queue truncate clears 0x00, 0x01..0x03, 0x10, 0x11 completely.
	q := testQueue(20, commitrequest.StreamLimits{MaxSize: opt.Some[uint64](1 << 20)})
	q.TenantType = ids.NoTenantType
	q.CompletedMaxAgeMicros, q.CompletedMaxSizeBytes = 24*3600*1_000_000, 64<<20
	e2 := newConsumerEnv(newTestSet().add(q))
	e2.mustCommit(t, e2.queueEvent(q, ""))
	qds := e2.deliver(t, q, 1)
	e2.mustCommit(t, settleOf(t, q, qds[0], commitrequest.SettleAck, ""))
	if e2.readCompleted(t, q).shard.Count != 1 {
		t.Fatal("global queue did not record completed event")
	}
	e2.mustCommit(t, commitrequest.StreamTruncate{Stream: q.Stream, Tenant: keyspace.NoTenant()})
	if qSnap := e2.readCompleted(t, q); len(qSnap.rawKeys) != 0 {
		t.Fatalf("global queue truncate left %d completed_event keys", len(qSnap.rawKeys))
	}
}

func TestCompletedRecordedUnderDiskFull(t *testing.T) {
	c := testConsumer(10, 1)
	c.Start = ConsumerStartEarliest
	full := false
	set := newTestSet().add(c)
	e := &consumerEnv{streamEnv: &streamEnv{j: newJournal(0), clk: &streamClock{now: t0}}, set: set, ready: map[ids.ObjectID]int{}}
	e.cs = newChunkStore(e.j)
	e.a = Start(Config{
		Journal: e.j, Clock: e.clk, ReadChunk: e.cs.read, ReadState: e.cs.readState,
		IsDiskFull:    func() bool { return full },
		Consumers:     consumersOf(func(context.Context, logentry.LSN) (ConsumerSet, error) { return e.set, nil }),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(e.clk.WallNow().Time()) },
	})
	e.mustCommit(t, e.event(1, "acme", "a"))
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	ds := e.deliver(t, c, 1)
	catBefore := e.a.catalog
	full = true
	// Client-rejected write fails with DISK_FULL, while DiskFullAdmitClient /
	// DiskFullAllowInternal settlements still commit and record 0x26.
	req := Request{
		Snapshot:           e.j.last,
		StreamOps:          []commitrequest.StreamOp{settleOf(t, c, ds[0], commitrequest.SettleAck, "")},
		BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
		DiskFullPolicy:     commitrequest.DiskFullAdmitClient,
	}
	ans, err := e.a.Commit(t.Context(), req)
	if err != nil || ans.Kind != Committed {
		t.Fatalf("ACK under DISK_FULL = %+v, %v, want Committed", ans, err)
	}
	if e.a.catalog != catBefore {
		t.Fatalf("CatalogVersion changed from %d to %d", catBefore, e.a.catalog)
	}
	if snap := e.readCompleted(t, c, "acme"); snap.shard.Count != 1 {
		t.Fatalf("under DISK_FULL completed count = %d, want 1", snap.shard.Count)
	}
}

var cachedSameBucketTenants = sync.OnceValue(func() []string {
	target := keyspace.ForTenant(testTenantType, "tenant-0").Bucket()
	out := []string{"tenant-0"}
	for i := 1; len(out) < 256; i++ {
		cand := fmt.Sprintf("tenant-%d", i)
		if keyspace.ForTenant(testTenantType, cand).Bucket() == target {
			out = append(out, cand)
		}
	}
	slices.Sort(out)
	return out
})

func sameBucketTenantNames(t *testing.T, n int) []string {
	t.Helper()
	all := cachedSameBucketTenants()
	if n > len(all) {
		t.Fatalf("requested %d same-bucket tenants, have %d", n, len(all))
	}
	return all[:n]
}

func TestCompletedEvictSameBucketSixTenantsExactNextOldest(t *testing.T) {
	names := sameBucketTenantNames(t, 6)
	sharedBucket := keyspace.ForTenant(testTenantType, names[0]).Bucket()
	c := testConsumer(10, 1)
	c.Start, c.CompletedMaxAgeMicros = ConsumerStartEarliest, 10_000_000
	e := newConsumerEnv(newTestSet().add(c))
	var emitOps []commitrequest.StreamOp
	for _, tn := range names {
		emitOps = append(emitOps, e.event(1, tn, "k"))
	}
	e.mustCommit(t, emitOps...)
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	ds := e.deliver(t, c, 6)
	byTn := map[string]commitrequest.Delivery{}
	for _, d := range ds {
		id, _ := d.Tenant.ID()
		byTn[id] = d
	}
	// Settle names[0] first (evicted), then names[5..1] in descending
	// lexicographic order so the true second-oldest tenant (names[5]) is
	// visited last in bucket scan order.
	e.mustCommit(t, settleOf(t, c, byTn[names[0]], commitrequest.SettleAck, ""))
	e.clk.add(2 * time.Second)
	wantNext := ids.EpochMicrosOf(e.clk.now)
	for i := len(names) - 1; i >= 1; i-- {
		e.mustCommit(t, settleOf(t, c, byTn[names[i]], commitrequest.SettleAck, ""))
		e.clk.add(time.Second)
	}
	// Advance so only names[0] is older than 10s (t0 + 10.5s).
	e.clk.add(3500 * time.Millisecond)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	snap := e.readCompleted(t, c, names...)
	if snap.shard.Count != 5 {
		t.Fatalf("after expire count = %d, want 5", snap.shard.Count)
	}
	if snap.ageIdx[sharedBucket] != wantNext || snap.byIDIdx[sharedBucket] != wantNext {
		t.Fatalf("bucket %d index = (0x10=%d, 0x11=%d), want %d", sharedBucket, snap.ageIdx[sharedBucket], snap.byIDIdx[sharedBucket], wantNext)
	}
}

func TestCompletedDropConsumerEmitsNoMarkerless0x26Range(t *testing.T) {
	c := testConsumer(10, 1)
	c.Start = ConsumerStartEarliest
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "acme", "k"))
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	ds := e.deliver(t, c, 1)
	e.mustCommit(t, settleOf(t, c, ds[0], commitrequest.SettleAck, ""))
	if got := e.readCompleted(t, c, "acme").shard.Count; got != 1 {
		t.Fatalf("pre-drop completed count = %d, want 1", got)
	}

	beforeDrop := e.j.last
	stateSpan := consumerkey.ConsumerStateGroupSpan(c.ID)
	compSpan := consumerkey.CompletedEventGroupSpan(c.ID)
	ver := e.a.catalog + 1
	dropAns, err := e.a.Commit(t.Context(), Request{
		Snapshot: e.j.last,
		Writes: []Range{
			{Lower: stateSpan.Start, Upper: stateSpan.End},
			{Lower: compSpan.Start, Upper: compSpan.End},
		},
		Mutations: []logentry.Mutation{
			logentry.TableDeleteRange{Lower: stateSpan.Start, Upper: stateSpan.End},
			logentry.TableDeleteRange{Lower: compSpan.Start, Upper: compSpan.End},
		},
		BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
		CatalogChange:      opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(ver))}),
	})
	if err != nil || dropAns.Kind != Committed {
		t.Fatalf("drop consumer: %+v %v", dropAns, err)
	}
	for lsn := beforeDrop + 1; lsn < dropAns.LSN; lsn++ {
		for _, m := range e.j.entry(t, lsn).Mutations {
			var key []byte
			switch m := m.(type) {
			case logentry.TablePut:
				key = m.Key
			case logentry.TableDelete:
				key = m.Key
			case logentry.TableDeleteRange:
				key = m.Lower
			}
			if bytes.HasPrefix(key, keys.CompletedEvent.Tag()) {
				t.Fatalf("markerless detach entry lsn=%d emitted completed_event mutation %T(%x)", lsn, m, key)
			}
		}
	}
	var sawSyncRange bool
	for _, m := range e.j.entry(t, dropAns.LSN).Mutations {
		r, ok := m.(logentry.TableDeleteRange)
		if ok && bytes.Equal(r.Lower, compSpan.Start) && bytes.Equal(r.Upper, compSpan.End) {
			sawSyncRange = true
		}
	}
	if !sawSyncRange {
		t.Fatalf("catalog sync drop entry lsn=%d missing CompletedEventGroupSpan delete range", dropAns.LSN)
	}
	if snap := e.readCompleted(t, c, "acme"); len(snap.rawKeys) != 0 {
		t.Fatalf("post-drop completed_event keys = %d, want 0", len(snap.rawKeys))
	}
}

func TestCompletedEvictionsDecideInConstantRounds(t *testing.T) {
	const (
		n            = 256
		maxDecisions = 6
	)
	type modeSpec struct {
		name    string
		zeroAge bool
		sizeCap bool
	}
	modes := []modeSpec{
		{name: "age"},
		{name: "size", sizeCap: true},
		{name: "zero-age", zeroAge: true},
	}
	setup := func(t *testing.T, tenants []string, perTenant int, mode modeSpec) (*consumerEnv, Consumer) {
		t.Helper()
		total := len(tenants) * perTenant
		c := testConsumer(10, 1)
		c.Start = ConsumerStartEarliest
		c.MaxInflight = uint64(total + 16)
		c.MaxInflightPerTenant = uint64(total + 16)
		c.CompletedMaxAgeMicros = 10_000_000
		c.CompletedMaxSizeBytes = 64 << 20
		e := newConsumerEnv(newTestSet().add(c))
		var emitOps []commitrequest.StreamOp
		for _, tn := range tenants {
			for i := range perTenant {
				emitOps = append(emitOps, e.event(1, tn, fmt.Sprintf("k%03d", i)))
			}
		}
		e.commitMany(t, emitOps)
		e.backfillAll(t, c)
		ds := e.deliverAll(t, c, 4, total+16)
		if len(ds) != total {
			t.Fatalf("delivered %d events, want %d", len(ds), total)
		}
		for i := 0; i < total; i += 64 {
			var settleOps []commitrequest.StreamOp
			for j := i; j < min(i+64, total); j++ {
				settleOps = append(settleOps, settleOf(t, c, ds[j], commitrequest.SettleAck, ""))
			}
			e.mustCommit(t, settleOps...)
			e.clk.add(time.Microsecond)
		}
		switch {
		case mode.zeroAge:
			c.CompletedMaxAgeMicros = 0
			e.alter(t, c)
		case mode.sizeCap:
			c.CompletedMaxSizeBytes = 100
			e.alter(t, c)
		default:
			e.clk.add(20 * time.Second)
		}
		// Keep scheduler metadata warm while dropping the KV cache, matching
		// TestDLQEvictionsDecideInConstantRounds.
		e.run(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
		e.dropStreamCache()
		return e, c
	}

	manyBuckets := make([]string, n)
	for i := range n {
		manyBuckets[i] = fmt.Sprintf("mb-%04d", i)
	}
	sameBucket := sameBucketTenantNames(t, n)
	for _, layout := range []struct {
		name      string
		tenants   []string
		perTenant int
	}{
		{name: "single-tenant", tenants: []string{"acme"}, perTenant: n},
		{name: "many-buckets", tenants: manyBuckets, perTenant: 1},
		{name: "single-bucket", tenants: sameBucket, perTenant: 1},
	} {
		for _, mode := range modes {
			t.Run(fmt.Sprintf("%s/%s/n=%d", layout.name, mode.name, n), func(t *testing.T) {
				e, c := setup(t, layout.tenants, layout.perTenant, mode)
				ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
				snap := e.readCompleted(t, c)
				t.Logf("%s/%s n=%d decisions=%d more=%v remaining=%d", layout.name, mode.name, n, decisions, ans.More, snap.shard.Count)
				if decisions > maxDecisions {
					t.Errorf("%s/%s n=%d took %d decisions, want <= %d", layout.name, mode.name, n, decisions, maxDecisions)
				}
				if mode.sizeCap {
					if snap.shard.SizeBytes > c.CompletedMaxSizeBytes {
						t.Errorf("remaining SizeBytes=%d > %d", snap.shard.SizeBytes, c.CompletedMaxSizeBytes)
					}
				} else if snap.shard.Count != 0 || snap.hasShard {
					t.Errorf("remaining count=%d hasShard=%t, want empty", snap.shard.Count, snap.hasShard)
				}
			})
		}
	}

	for _, tenantCount := range []int{1, 32, 128} {
		t.Run(fmt.Sprintf("inline-settle-single-bucket/tenants=%d", tenantCount), func(t *testing.T) {
			tenants := sameBucketTenantNames(t, tenantCount)
			c := testConsumer(10, 1)
			c.Start = ConsumerStartEarliest
			c.MaxInflight = uint64(tenantCount + 16)
			c.MaxInflightPerTenant = uint64(tenantCount + 16)
			c.CompletedMaxAgeMicros = 10_000_000
			c.CompletedMaxSizeBytes = 64 << 20
			e := newConsumerEnv(newTestSet().add(c))
			var emitOps []commitrequest.StreamOp
			for _, tn := range tenants {
				emitOps = append(emitOps, e.event(1, tn, "k"))
			}
			e.commitMany(t, emitOps)
			e.backfillAll(t, c)
			ds := e.deliverAll(t, c, 4, tenantCount+16)
			byTn := map[string]commitrequest.Delivery{}
			for _, d := range ds {
				id, _ := d.Tenant.ID()
				byTn[id] = d
			}
			// Leave tenants[0] unsettled for the triggering settle; settle the
			// remaining tenants in reverse lexicographic order so the oldest
			// records sit at the end of the bucket scan.
			for i := tenantCount - 1; i >= 1; i-- {
				e.mustCommit(t, settleOf(t, c, byTn[tenants[i]], commitrequest.SettleAck, ""))
				e.clk.add(time.Microsecond)
			}
			c.CompletedMaxSizeBytes = 10
			e.alter(t, c)
			e.dropStreamCache()
			ans, decisions := countDecisions(e, t, settleOf(t, c, byTn[tenants[0]], commitrequest.SettleAck, ""))
			gotDel := countCompleted0x02Deletes(t, e, ans.LSN)
			snap := e.readCompleted(t, c, tenants...)
			t.Logf("inline-settle tenants=%d decisions=%d deleted=%d more=%v remaining=%d", tenantCount, decisions, gotDel, ans.More, snap.shard.Count)
			if decisions > maxDecisions {
				t.Errorf("inline-settle tenants=%d took %d decisions, want <= %d", tenantCount, decisions, maxDecisions)
			}
			if tenantCount == 1 {
				if gotDel != 1 || snap.shard.Count != 0 || snap.hasShard {
					t.Errorf("inline-settle tenants=1 deleted=%d remaining count=%d hasShard=%t, want deleted=1 and empty", gotDel, snap.shard.Count, snap.hasShard)
				}
			} else if gotDel != commitrequest.MaxCompletedEvictPerSettle {
				t.Errorf("inline-settle deleted %d records, want %d", gotDel, commitrequest.MaxCompletedEvictPerSettle)
			}
			if tenantCount > commitrequest.MaxCompletedEvictPerSettle {
				if wantDue := opt.Some(ids.EpochMicrosOf(ans.CommitTime)); ans.NextDue.Date != wantDue || !ans.More {
					t.Errorf("inline-settle excess left More=%t NextDue=%v, want More=true NextDue=%v", ans.More, ans.NextDue.Date, wantDue)
				}
			}
		})
	}
}

type readSpyStats struct {
	gets         int
	scans        int
	keysRead     int
	rec02Scanned int
	bytesRead    int
}

type spyStateRead struct {
	inner commitrequest.StateRead
	stats *readSpyStats
}

func (s *spyStateRead) LSN() logentry.LSN { return s.inner.LSN() }

func (s *spyStateRead) Get(key []byte) (opt.Val[[]byte], error) {
	v, err := s.inner.Get(key)
	s.stats.gets++
	if val, ok := v.Get(); ok {
		s.stats.keysRead++
		s.stats.bytesRead += len(key) + len(val)
	}
	return v, err
}

func (s *spyStateRead) Scan(lower, upper []byte, limit int) ([]commitrequest.KeyValue, error) {
	kvs, err := s.inner.Scan(lower, upper, limit)
	s.stats.scans++
	for _, kv := range kvs {
		s.stats.keysRead++
		s.stats.bytesRead += len(kv.Key) + len(kv.Value)
		if _, _, rest, derr := consumerkey.DecodeCompletedEventPrefix(kv.Key); derr == nil && len(rest) > 0 && rest[0] == 0x02 {
			s.stats.rec02Scanned++
		}
	}
	return kvs, err
}

func (s *spyStateRead) Close() error { return s.inner.Close() }

func newSpiedConsumerEnv(set *testSet) (*consumerEnv, *readSpyStats) {
	stats := &readSpyStats{}
	e := &consumerEnv{streamEnv: &streamEnv{j: newJournal(0), clk: &streamClock{now: t0}}, set: set, ready: map[ids.ObjectID]int{}}
	e.cs = newChunkStore(e.j)
	spied := func(ctx context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
		r, err := e.cs.readState(ctx, from)
		if err != nil {
			return nil, err
		}
		return &spyStateRead{inner: r, stats: stats}, nil
	}
	e.a = Start(Config{
		Journal: e.j, Clock: e.clk, ReadChunk: e.cs.read, ReadState: spied,
		Consumers: opt.Some(ConsumersConfig{
			Source: func(context.Context, logentry.LSN) (ConsumerSet, error) { return e.set, nil },
			Ready: func(idList []ids.ObjectID) {
				for _, id := range idList {
					e.ready[id]++
				}
			},
			NextDue: func(commitrequest.NextDue) {},
		}),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(e.clk.WallNow().Time()) },
	})
	return e, stats
}

func distinctBucketTenantNames(t *testing.T, n int) []string {
	t.Helper()
	seen := map[uint16]bool{}
	out := make([]string, 0, n)
	for i := 0; len(out) < n; i++ {
		name := fmt.Sprintf("bk-%05d", i)
		b := keyspace.ForTenant(testTenantType, name).Bucket()
		if seen[b] {
			continue
		}
		seen[b] = true
		out = append(out, name)
	}
	return out
}

func multiBucketTenantNames(t *testing.T, numBuckets, perBucket int) []string {
	t.Helper()
	byBucket := map[uint16][]string{}
	order := make([]uint16, 0, numBuckets)
	for i := 0; ; i++ {
		name := fmt.Sprintf("mb-%06d", i)
		b := keyspace.ForTenant(testTenantType, name).Bucket()
		if _, ok := byBucket[b]; !ok {
			if len(order) == numBuckets {
				continue
			}
			order = append(order, b)
		}
		if len(byBucket[b]) < perBucket {
			byBucket[b] = append(byBucket[b], name)
		}
		done := len(order) == numBuckets
		if done {
			for _, ob := range order {
				if len(byBucket[ob]) < perBucket {
					done = false
					break
				}
			}
			if done {
				out := make([]string, 0, numBuckets*perBucket)
				for _, ob := range order {
					out = append(out, byBucket[ob]...)
				}
				return out
			}
		}
	}
}

type seedRecord struct {
	tenant      string
	eventID     [16]byte
	seq         ids.StreamSeq
	completedAt ids.EpochMicros
	lastErr     opt.Val[string]
}

// seedCompletedRecords writes valid 0x00/0x01/0x02/0x03/0x10/0x11 keys for
// recs onto an empty completed_event group via journal entries so large layout
// tests run deterministically in milliseconds.
func seedCompletedRecords(t *testing.T, e *consumerEnv, c Consumer, recs []seedRecord) {
	t.Helper()
	var (
		muts         []logentry.Mutation
		shardCounts  consumerkey.CompletedCounts
		tenantCounts = map[string]consumerkey.CompletedCounts{}
		bucketOldest = map[uint16]ids.EpochMicros{}
	)
	flush := func() {
		if len(muts) == 0 {
			return
		}
		e.cs.mu.Lock()
		e.cs.applyLocked()
		e.cs.mu.Unlock()
		ans, err := e.a.Commit(t.Context(), Request{
			Snapshot:           e.j.last,
			Mutations:          muts,
			BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
		})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("seedCompletedRecords commit: %+v %v", ans, err)
		}
		muts = nil
	}
	for _, r := range recs {
		tn := keyspace.ForTenant(testTenantType, r.tenant)
		recKey, err := consumerkey.CompletedRecordKey(c.ID, tn, r.eventID)
		if err != nil {
			t.Fatal(err)
		}
		recVal, err := consumerkey.EncodeCompletedRecord(consumerkey.CompletedRecord{
			Seq:          r.seq,
			CompletedAt:  r.completedAt,
			Outcome:      consumerkey.CompletedOutcomeAck,
			DeliverCount: 1,
			LastError:    r.lastErr,
		})
		if err != nil {
			t.Fatal(err)
		}
		recBytes, err := consumerkey.CompletedRecordBytes(recKey, recVal)
		if err != nil {
			t.Fatal(err)
		}
		timeKey, err := consumerkey.CompletedByTimeKey(c.ID, tn, r.completedAt, r.eventID)
		if err != nil {
			t.Fatal(err)
		}
		muts = append(muts,
			logentry.TablePut{Key: recKey, Value: recVal},
			logentry.TablePut{Key: timeKey, Value: nil},
		)
		tc := tenantCounts[r.tenant]
		tc.Count++
		tc.SizeBytes += recBytes
		if prev, ok := tc.OldestCompletedAt.Get(); !ok || r.completedAt < prev {
			tc.OldestCompletedAt = opt.Some(r.completedAt)
		}
		tenantCounts[r.tenant] = tc
		shardCounts.Count++
		shardCounts.SizeBytes += recBytes
		if prev, ok := shardCounts.OldestCompletedAt.Get(); !ok || r.completedAt < prev {
			shardCounts.OldestCompletedAt = opt.Some(r.completedAt)
		}
		b := tn.Bucket()
		if prev, ok := bucketOldest[b]; !ok || r.completedAt < prev {
			bucketOldest[b] = r.completedAt
		}
		if len(muts) >= 2000 {
			flush()
		}
	}
	for _, tnStr := range slices.Sorted(maps.Keys(tenantCounts)) {
		tn := keyspace.ForTenant(testTenantType, tnStr)
		ck, err := consumerkey.CompletedCountsKey(c.ID, tn)
		if err != nil {
			t.Fatal(err)
		}
		cv, err := consumerkey.EncodeCompletedCounts(tenantCounts[tnStr])
		if err != nil {
			t.Fatal(err)
		}
		muts = append(muts, logentry.TablePut{Key: ck, Value: cv})
	}
	for _, b := range slices.Sorted(maps.Keys(bucketOldest)) {
		oldAt := bucketOldest[b]
		ak, err := consumerkey.CompletedBucketAgeKey(c.ID, oldAt, b)
		if err != nil {
			t.Fatal(err)
		}
		bk, err := consumerkey.CompletedBucketByIDKey(c.ID, b)
		if err != nil {
			t.Fatal(err)
		}
		muts = append(muts,
			logentry.TablePut{Key: ak, Value: nil},
			logentry.TablePut{Key: bk, Value: consumerkey.EncodeCompletedBucketOldestAt(oldAt)},
		)
	}
	sv, err := consumerkey.EncodeCompletedCounts(shardCounts)
	if err != nil {
		t.Fatal(err)
	}
	muts = append(muts, logentry.TablePut{Key: consumerkey.CompletedShardCountsKey(c.ID), Value: sv})
	flush()
	e.cs.mu.Lock()
	e.cs.applyLocked()
	e.cs.mu.Unlock()
	e.dropStreamCache()
}

func makeEventID(n uint64) [16]byte {
	var id [16]byte
	for i := range 8 {
		id[15-i] = byte(n >> (8 * i))
	}
	return id
}

func TestCompletedEvictionsStressLayouts(t *testing.T) {
	const maxDecisions = 6

	t.Run("single-bucket-T64-R400", func(t *testing.T) {
		tenants := sameBucketTenantNames(t, 64)
		c := testConsumer(10, 1)
		c.Start = ConsumerStartEarliest
		c.AckWaitMicros = 60_000_000
		c.MaxInflight = 64
		c.MaxInflightPerTenant = 64
		c.CompletedMaxAgeMicros = 10_000_000
		c.CompletedMaxSizeBytes = 64 << 20
		e, spy := newSpiedConsumerEnv(newTestSet().add(c))
		e.mustCommit(t, e.event(1, "live-t", "k0"))
		e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
		ds := e.deliver(t, c, 1)

		var recs []seedRecord
		baseAt := ids.EpochMicrosOf(t0)
		var seq uint64
		for r := range 400 {
			for _, tn := range tenants {
				seq++
				recs = append(recs, seedRecord{
					tenant:      tn,
					eventID:     makeEventID(seq),
					seq:         ids.StreamSeq(seq),
					completedAt: baseAt.Add(ids.DurationMicros(seq)),
				})
				_ = r
			}
		}
		seedCompletedRecords(t, e, c, recs)
		e.clk.add(20 * time.Second)
		e.dropStreamCache()
		*spy = readSpyStats{}

		ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
		expStats := *spy
		gotDel := countCompleted0x02Deletes(t, e, ans.LSN)
		t.Logf("T64xR400 expire: decisions=%d deleted=%d keysRead=%d rec02Scanned=%d bytesRead=%d",
			decisions, gotDel, expStats.keysRead, expStats.rec02Scanned, expStats.bytesRead)
		if decisions > maxDecisions {
			t.Errorf("T64xR400 expire decisions=%d, want <= %d", decisions, maxDecisions)
		}
		if gotDel != maxCompletedEvictPerExpire {
			t.Errorf("T64xR400 expire deleted=%d, want %d", gotDel, maxCompletedEvictPerExpire)
		}
		if expStats.rec02Scanned != 0 {
			t.Errorf("T64xR400 expire scanned %d 0x02 keys, want 0", expStats.rec02Scanned)
		}
		if expStats.keysRead > 2048 {
			t.Errorf("T64xR400 expire read %d keys, want <= 2048", expStats.keysRead)
		}

		// Cold-cache single settle at size cap.
		c.CompletedMaxSizeBytes = 100
		e.alter(t, c)
		e.dropStreamCache()
		*spy = readSpyStats{}
		sAns, sDecisions := countDecisions(e, t, settleOf(t, c, ds[0], commitrequest.SettleAck, ""))
		sStats := *spy
		sDel := countCompleted0x02Deletes(t, e, sAns.LSN)
		t.Logf("T64xR400 cold-settle: decisions=%d deleted=%d keysRead=%d rec02Scanned=%d bytesRead=%d",
			sDecisions, sDel, sStats.keysRead, sStats.rec02Scanned, sStats.bytesRead)
		if sDecisions > maxDecisions {
			t.Errorf("T64xR400 cold-settle decisions=%d, want <= %d", sDecisions, maxDecisions)
		}
		if sDel != commitrequest.MaxCompletedEvictPerSettle {
			t.Errorf("T64xR400 cold-settle deleted=%d, want %d", sDel, commitrequest.MaxCompletedEvictPerSettle)
		}
		if sStats.rec02Scanned != 0 {
			t.Errorf("T64xR400 cold-settle scanned %d 0x02 keys, want 0", sStats.rec02Scanned)
		}
	})

	t.Run("8x16x100-size-cap", func(t *testing.T) {
		tenants := multiBucketTenantNames(t, 8, 16)
		c := testConsumer(10, 1)
		c.Start = ConsumerStartEarliest
		c.AckWaitMicros = 60_000_000
		c.MaxInflight = 64
		c.MaxInflightPerTenant = 64
		c.CompletedMaxAgeMicros = 10_000_000
		c.CompletedMaxSizeBytes = 64 << 20
		e, spy := newSpiedConsumerEnv(newTestSet().add(c))
		e.mustCommit(t, e.event(1, "live-1", "k1"), e.event(1, "live-2", "k2"))
		e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
		ds := e.deliver(t, c, 2)

		var recs []seedRecord
		baseAt := ids.EpochMicrosOf(t0)
		var seq uint64
		// Interleave timestamps across all 8 buckets so every bucket competes
		// for the oldest 8 records.
		for r := range 100 {
			for _, tn := range tenants {
				seq++
				recs = append(recs, seedRecord{
					tenant:      tn,
					eventID:     makeEventID(seq),
					seq:         ids.StreamSeq(seq),
					completedAt: baseAt.Add(ids.DurationMicros(seq)),
				})
				_ = r
			}
		}
		seedCompletedRecords(t, e, c, recs)
		c.CompletedMaxSizeBytes = 100
		e.alter(t, c)

		// Cold-cache first settle.
		e.dropStreamCache()
		*spy = readSpyStats{}
		ans1, d1 := countDecisions(e, t, settleOf(t, c, ds[0], commitrequest.SettleAck, ""))
		st1 := *spy
		del1 := countCompleted0x02Deletes(t, e, ans1.LSN)
		t.Logf("8x16x100 cold-settle: decisions=%d deleted=%d keysRead=%d rec02Scanned=%d", d1, del1, st1.keysRead, st1.rec02Scanned)
		if d1 > maxDecisions {
			t.Errorf("8x16x100 cold-settle decisions=%d, want <= %d", d1, maxDecisions)
		}
		if del1 != commitrequest.MaxCompletedEvictPerSettle || st1.rec02Scanned != 0 || st1.keysRead > 512 {
			t.Errorf("8x16x100 cold-settle deleted=%d rec02Scanned=%d keysRead=%d, want 8, 0, <=512", del1, st1.rec02Scanned, st1.keysRead)
		}

		// Warm-cache second settle.
		e.clk.add(time.Microsecond)
		*spy = readSpyStats{}
		ans2, d2 := countDecisions(e, t, settleOf(t, c, ds[1], commitrequest.SettleAck, ""))
		st2 := *spy
		del2 := countCompleted0x02Deletes(t, e, ans2.LSN)
		t.Logf("8x16x100 warm-settle: decisions=%d deleted=%d keysRead=%d rec02Scanned=%d", d2, del2, st2.keysRead, st2.rec02Scanned)
		if d2 > maxDecisions {
			t.Errorf("8x16x100 warm-settle decisions=%d, want <= %d", d2, maxDecisions)
		}
		if del2 != commitrequest.MaxCompletedEvictPerSettle || st2.rec02Scanned != 0 || st2.keysRead > 512 {
			t.Errorf("8x16x100 warm-settle deleted=%d rec02Scanned=%d keysRead=%d, want 8, 0, <=512", del2, st2.rec02Scanned, st2.keysRead)
		}
	})

	t.Run("256x4x40-1KB-last-error", func(t *testing.T) {
		tenants := multiBucketTenantNames(t, 256, 4)
		c := testConsumer(10, 1)
		c.Start = ConsumerStartEarliest
		c.AckWaitMicros = 60_000_000
		c.CompletedMaxAgeMicros = 10_000_000
		c.CompletedMaxSizeBytes = 1 << 30
		e, spy := newSpiedConsumerEnv(newTestSet().add(c))
		e.mustCommit(t, e.event(1, "meta-t", "k0"))
		e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
		_ = e.deliver(t, c, 1)

		err1KB := opt.Some(string(bytes.Repeat([]byte("e"), 1000)))
		var recs []seedRecord
		baseAt := ids.EpochMicrosOf(t0)
		var seq uint64
		for r := range 40 {
			for _, tn := range tenants {
				seq++
				recs = append(recs, seedRecord{
					tenant:      tn,
					eventID:     makeEventID(seq),
					seq:         ids.StreamSeq(seq),
					completedAt: baseAt.Add(ids.DurationMicros(seq)),
					lastErr:     err1KB,
				})
				_ = r
			}
		}
		seedCompletedRecords(t, e, c, recs)
		e.clk.add(20 * time.Second)
		e.dropStreamCache()
		*spy = readSpyStats{}

		ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
		st := *spy
		gotDel := countCompleted0x02Deletes(t, e, ans.LSN)
		t.Logf("256x4x40 expire: decisions=%d deleted=%d keysRead=%d rec02Scanned=%d bytesRead=%d",
			decisions, gotDel, st.keysRead, st.rec02Scanned, st.bytesRead)
		if decisions > maxDecisions {
			t.Errorf("256x4x40 expire decisions=%d, want <= %d", decisions, maxDecisions)
		}
		if gotDel != maxCompletedEvictPerExpire {
			t.Errorf("256x4x40 expire deleted=%d, want %d", gotDel, maxCompletedEvictPerExpire)
		}
		if st.rec02Scanned != 0 {
			t.Errorf("256x4x40 expire scanned %d 0x02 keys, want 0", st.rec02Scanned)
		}
		// Total keys read is O(tenants + evicted), far below 40,960 records.
		if st.keysRead > 4096 {
			t.Errorf("256x4x40 expire read %d keys, want <= 4096 (O(tenants + evicted))", st.keysRead)
		}
		if st.bytesRead > 1<<20 {
			t.Errorf("256x4x40 expire read %d bytes, want <= 1 MiB", st.bytesRead)
		}
	})
}

func testCompletedHelper(st *kvstage.Stage) *consumerCompleted {
	return &consumerCompleted{diskFull: nil, core: &consumerDecider{
		kv:        st,
		cons:      nil,
		stamp:     0,
		now:       0,
		deletable: 0,
		monoCheck: clock.Mono{},
		monoStart: clock.Mono{},
		set:       nil,
		str: streamHooks{
			preloadAllocSeq: nil,
			allocSeq:        nil,
			freePos:         nil,
			queueLeave:      nil,
			queueEnter:      nil,
			queueFits:       nil,
			streamTenant:    nil,
		},
		sch: scheduleHooks{
			blockingTick: nil,
			tickLeft:     nil,
		},
		leave:        nil,
		leaveSizeDue: nil,
		leaveMono:    nil,
		setMore:      nil,
		fence:        nil,
		consMap:      nil,
		consList:     nil,
		scanned:      0,
	}}
}

func TestCompletedEvict300BucketsPaginationAndLookahead(t *testing.T) {
	buckets := distinctBucketTenantNames(t, 300)
	c := testConsumer(10, 1)
	c.Start = ConsumerStartEarliest
	c.AckWaitMicros = 60_000_000
	c.MaxInflight = 64
	c.MaxInflightPerTenant = 64
	c.CompletedMaxAgeMicros = 10_000_000
	c.CompletedMaxSizeBytes = 1 << 30
	e := newConsumerEnv(newTestSet().add(c))
	// Emit 12 real events across 12 distinct buckets for a batched 12-settle commit.
	var emitOps []commitrequest.StreamOp
	for i := range 12 {
		emitOps = append(emitOps, e.event(1, buckets[i], "live"))
	}
	e.mustCommit(t, emitOps...)
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	ds := e.deliver(t, c, 12)

	baseAt := ids.EpochMicrosOf(t0)
	recs := make([]seedRecord, 300)
	for i, tn := range buckets {
		recs[i] = seedRecord{
			tenant:      tn,
			eventID:     makeEventID(uint64(i + 1)),
			seq:         ids.StreamSeq(i + 1),
			completedAt: baseAt.Add(ids.DurationMicros(i + 1)),
		}
	}
	seedCompletedRecords(t, e, c, recs)
	e.clk.add(20 * time.Second)

	// ConsumerExpire evicts 256 oldest buckets and relies on the (limit+1)-th
	// 0x10 entry (buckets[256]) to compute newShardOldest.
	ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
	if decisions > 6 {
		t.Fatalf("300-bucket expire decisions=%d, want <= 6", decisions)
	}
	if gotDel := countCompleted0x02Deletes(t, e, ans.LSN); gotDel != maxCompletedEvictPerExpire {
		t.Fatalf("300-bucket expire deleted=%d, want %d", gotDel, maxCompletedEvictPerExpire)
	}
	snap := e.readCompleted(t, c)
	wantOldest := opt.Some(baseAt.Add(ids.DurationMicros(257)))
	if snap.shard.Count != 44 || snap.shard.OldestCompletedAt != wantOldest {
		t.Fatalf("after 300-bucket expire: shard=%+v, want count=44 oldest=%v", snap.shard, wantOldest)
	}

	// Drain remaining 44 buckets.
	e.run(t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
	if snap := e.readCompleted(t, c); snap.shard.Count != 0 || snap.hasShard {
		t.Fatalf("after second expire: snap=%+v, want empty", snap)
	}

	// Re-seed 300 buckets, exercise loadEvictAgeEntries pagination by staging
	// deletions on the first 5 0x10 keys while limit=256 (want=257), forcing a
	// second 0x10 window, and then run 12 settles in one commit at the size cap.
	seedCompletedRecords(t, e, c, recs)
	loads := kvstage.NewLoads()
	st := e.a.streams.cache.NewStage(loads)
	for i := range 5 {
		b := keyspace.ForTenant(testTenantType, buckets[i]).Bucket()
		ak, err := consumerkey.CompletedBucketAgeKey(c.ID, baseAt.Add(ids.DurationMicros(i+1)), b)
		if err != nil {
			t.Fatal(err)
		}
		st.Del(ak)
	}
	cc := testCompletedHelper(st)
	var ageEntries []evictBucketEntry
	ageRounds := 0
	for range 4 {
		ageRounds++
		res, ab, ok := cc.loadEvictAgeEntries(c.ID, 300, st.OverlayView(), 256, opt.None[ids.EpochMicros]()).Unwrap()
		if ok {
			ageEntries = res
			break
		}
		if ab.IsFault() {
			t.Fatalf("loadEvictAgeEntries fault: %v", ab.Err())
		}
		if err := e.a.streams.cache.Preload(t.Context(), loads, e.cs.readState); err != nil {
			t.Fatal(err)
		}
	}
	if ageRounds < 3 || len(ageEntries) != 257 {
		t.Fatalf("paginated loadEvictAgeEntries: rounds=%d len=%d, want >=3 rounds and 257 entries", ageRounds, len(ageEntries))
	}
	wantFirst := keyspace.ForTenant(testTenantType, buckets[5]).Bucket()
	if ageEntries[0].bucketID != wantFirst {
		t.Fatalf("paginated loadEvictAgeEntries[0].bucketID = %d, want %d", ageEntries[0].bucketID, wantFirst)
	}

	c.CompletedMaxSizeBytes = 100
	e.alter(t, c)
	var settleOps []commitrequest.StreamOp
	for _, d := range ds {
		settleOps = append(settleOps, settleOf(t, c, d, commitrequest.SettleAck, ""))
	}
	e.mustCommit(t, settleOps...)
	snap = e.readCompleted(t, c)
	if wantCount := uint64(300 + 12 - 12*commitrequest.MaxCompletedEvictPerSettle); snap.shard.Count != wantCount {
		t.Fatalf("after 12-settle commit on 300 buckets: count=%d, want %d", snap.shard.Count, wantCount)
	}
}

func TestCompletedEvictSkipPaginationRegrowAndEmptyTimeRetry(t *testing.T) {
	t.Run("skip-pagination-and-prefix-prune", func(t *testing.T) {
		same := sameBucketTenantNames(t, 6)
		otherAll := multiBucketTenantNames(t, 2, 8)
		b0 := keyspace.ForTenant(testTenantType, same[0]).Bucket()
		var b1Tenants []string
		for _, tn := range otherAll {
			if keyspace.ForTenant(testTenantType, tn).Bucket() != b0 {
				b1Tenants = append(b1Tenants, tn)
				if len(b1Tenants) == 8 {
					break
				}
			}
		}
		b1 := keyspace.ForTenant(testTenantType, b1Tenants[0]).Bucket()
		c := testConsumer(10, 1)
		c.Start = ConsumerStartEarliest
		c.CompletedMaxAgeMicros = 10_000_000
		c.CompletedMaxSizeBytes = 1 << 30
		e := newConsumerEnv(newTestSet().add(c))
		baseAt := ids.EpochMicrosOf(t0)
		var recs []seedRecord
		var seq uint64
		for _, tn := range same {
			seq++
			recs = append(recs, seedRecord{tenant: tn, eventID: makeEventID(seq), seq: ids.StreamSeq(seq), completedAt: baseAt.Add(ids.DurationMicros(seq))})
		}
		for _, tn := range b1Tenants {
			seq++
			recs = append(recs, seedRecord{tenant: tn, eventID: makeEventID(seq), seq: ids.StreamSeq(seq), completedAt: baseAt.Add(ids.DurationMicros(100 + seq))})
		}
		seedCompletedRecords(t, e, c, recs)
		e.dropStreamCache()

		// skipPerBucket=2 forces 3 pagination windows on bucket 0 (6 tenants)
		// and 4 pagination windows on bucket 1 (8 tenants).
		loads := kvstage.NewLoads()
		st := e.a.streams.cache.NewStage(loads)
		cc := testCompletedHelper(st)
		rc := &runConsumer{id: c.ID, def: c}
		need := []evictBucketEntry{
			{oldestAt: baseAt.Add(1), bucketID: b0},
			{oldestAt: baseAt.Add(107), bucketID: b1},
		}
		var bs evictBucketSet
		rounds := 0
		for range 8 {
			rounds++
			res, ab, ok := cc.scanEvictBuckets(rc, uint64(len(recs)), st.OverlayView(), need, 14, 2).Unwrap()
			if ok {
				bs = res
				break
			}
			if ab.IsFault() {
				t.Fatalf("scanEvictBuckets fault: %v", ab.Err())
			}
			if err := e.a.streams.cache.Preload(t.Context(), loads, e.cs.readState); err != nil {
				t.Fatal(err)
			}
		}
		if rounds < 4 || len(bs.allTenants) != 14 {
			t.Fatalf("skip pagination: rounds=%d tenants=%d, want >=4 rounds and 14 tenants", rounds, len(bs.allTenants))
		}

		// With limit=2, bucket 0 completes in round 3 while bucket 1 still has
		// round 4 remaining, so bucket 1 is pruned once bucket 0 finishes.
		loads2 := kvstage.NewLoads()
		st2 := e.a.streams.cache.NewStage(loads2)
		cc2 := testCompletedHelper(st2)
		var pruned evictBucketSet
		for range 8 {
			res, ab, ok := cc2.scanEvictBuckets(rc, uint64(len(recs)), st2.OverlayView(), need, 2, 2).Unwrap()
			if ok {
				pruned = res
				break
			}
			if ab.IsFault() {
				t.Fatalf("scanEvictBuckets prune fault: %v", ab.Err())
			}
			if err := e.a.streams.cache.Preload(t.Context(), loads2, e.cs.readState); err != nil {
				t.Fatal(err)
			}
		}
		if len(pruned.buckets) != 1 || pruned.buckets[0].bucketID != b0 || len(pruned.allTenants) != 6 {
			t.Fatalf("prefix prune: got %d buckets and %d tenants, want 1 bucket (%d) and 6 tenants", len(pruned.buckets), len(pruned.allTenants), b0)
		}
	})

	t.Run("prefix-prune-boundary", func(t *testing.T) {
		same := sameBucketTenantNames(t, 2)
		otherAll := multiBucketTenantNames(t, 2, 8)
		b0 := keyspace.ForTenant(testTenantType, same[0]).Bucket()
		var b1Tenants []string
		for _, tn := range otherAll {
			if keyspace.ForTenant(testTenantType, tn).Bucket() != b0 {
				b1Tenants = append(b1Tenants, tn)
				if len(b1Tenants) == 8 {
					break
				}
			}
		}
		// Sort b1Tenants so the lexicographically last tenant holds bucket 1's
		// oldest record and is discovered only on the final pagination round.
		slices.Sort(b1Tenants)
		b1 := keyspace.ForTenant(testTenantType, b1Tenants[0]).Bucket()
		c := testConsumer(10, 1)
		c.Start = ConsumerStartEarliest
		c.CompletedMaxAgeMicros = 10_000_000
		c.CompletedMaxSizeBytes = 1 << 30
		e := newConsumerEnv(newTestSet().add(c))
		baseAt := ids.EpochMicrosOf(t0)
		recs := []seedRecord{
			{tenant: same[0], eventID: makeEventID(1), seq: 1, completedAt: baseAt.Add(1)},
			// Newer than bucket 1's oldest, so bucket 0 alone does not prove
			// limit tenants older than bucket 1.
			{tenant: same[1], eventID: makeEventID(20), seq: 20, completedAt: baseAt.Add(200)},
		}
		b1Oldest := baseAt.Add(101)
		for i, tn := range b1Tenants {
			seq := uint64(i + 2)
			at := baseAt.Add(ids.DurationMicros(102 + i))
			if i == len(b1Tenants)-1 {
				at = b1Oldest
			}
			recs = append(recs, seedRecord{tenant: tn, eventID: makeEventID(seq), seq: ids.StreamSeq(seq), completedAt: at})
		}
		seedCompletedRecords(t, e, c, recs)
		e.dropStreamCache()

		loads := kvstage.NewLoads()
		st := e.a.streams.cache.NewStage(loads)
		cc := testCompletedHelper(st)
		rc := &runConsumer{id: c.ID, def: c}
		need := []evictBucketEntry{
			{oldestAt: baseAt.Add(1), bucketID: b0},
			{oldestAt: b1Oldest, bucketID: b1},
		}
		var res evictBucketSet
		for range 8 {
			got, ab, ok := cc.scanEvictBuckets(rc, uint64(len(recs)), st.OverlayView(), need, 2, 2).Unwrap()
			if ok {
				res = got
				break
			}
			if ab.IsFault() {
				t.Fatalf("scanEvictBuckets boundary fault: %v", ab.Err())
			}
			if err := e.a.streams.cache.Preload(t.Context(), loads, e.cs.readState); err != nil {
				t.Fatal(err)
			}
		}
		if len(res.buckets) != 2 || len(res.allTenants) != 10 {
			t.Fatalf("prefix-prune-boundary: got %d buckets and %d tenants, want 2 buckets and 10 tenants", len(res.buckets), len(res.allTenants))
		}
		var foundSecondOldest bool
		for _, et := range res.allTenants {
			if et.bucketID == b1 && et.oldest == b1Oldest {
				foundSecondOldest = true
			}
		}
		if !foundSecondOldest {
			t.Fatalf("prefix-prune-boundary: bucket 1 oldest tenant (%d) was pruned", b1Oldest)
		}
	})

	t.Run("growTime-single-tenant-skew", func(t *testing.T) {
		tenants := distinctBucketTenantNames(t, 2)
		c := testConsumer(10, 1)
		c.Start = ConsumerStartEarliest
		c.AckWaitMicros = 60_000_000
		c.CompletedMaxAgeMicros = 10_000_000
		c.CompletedMaxSizeBytes = 1 << 30
		e := newConsumerEnv(newTestSet().add(c))
		e.mustCommit(t, e.event(1, "meta-t", "k0"))
		e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
		_ = e.deliver(t, c, 1)
		baseAt := ids.EpochMicrosOf(t0)
		var recs []seedRecord
		var seq uint64
		// 200 oldest records in tenants[0], 100 newer records in tenants[1].
		// With 2 candidates and limit=256, initial 0x03 window is 129, so
		// pickLoop exhausts tenants[0] and must trigger growTime regrow.
		for range 200 {
			seq++
			recs = append(recs, seedRecord{tenant: tenants[0], eventID: makeEventID(seq), seq: ids.StreamSeq(seq), completedAt: baseAt.Add(ids.DurationMicros(seq))})
		}
		for range 100 {
			seq++
			recs = append(recs, seedRecord{tenant: tenants[1], eventID: makeEventID(seq), seq: ids.StreamSeq(seq), completedAt: baseAt.Add(ids.DurationMicros(seq))})
		}
		seedCompletedRecords(t, e, c, recs)
		e.clk.add(20 * time.Second)
		e.dropStreamCache()
		ans, decisions := countDecisions(e, t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
		if decisions > 6 {
			t.Fatalf("skewed growTime expire decisions=%d, want <= 6", decisions)
		}
		if gotDel := countCompleted0x02Deletes(t, e, ans.LSN); gotDel != maxCompletedEvictPerExpire {
			t.Fatalf("skewed growTime expire deleted=%d, want %d", gotDel, maxCompletedEvictPerExpire)
		}
		snap := e.readCompleted(t, c)
		if snap.shard.Count != 44 {
			t.Fatalf("after skewed expire count=%d, want 44", snap.shard.Count)
		}
	})

	t.Run("empty-0x03-window-retry", func(t *testing.T) {
		tenants := distinctBucketTenantNames(t, 2)
		c := testConsumer(10, 1)
		c.Start = ConsumerStartEarliest
		c.CompletedMaxAgeMicros = 10_000_000
		c.CompletedMaxSizeBytes = 1 << 30
		e := newConsumerEnv(newTestSet().add(c))
		baseAt := ids.EpochMicrosOf(t0)
		var recs []seedRecord
		for i := range 4 {
			seq := uint64(i + 1)
			recs = append(recs, seedRecord{tenant: tenants[0], eventID: makeEventID(seq), seq: ids.StreamSeq(seq), completedAt: baseAt.Add(ids.DurationMicros(seq))})
		}
		recs = append(recs, seedRecord{tenant: tenants[1], eventID: makeEventID(10), seq: 10, completedAt: baseAt.Add(10)})
		seedCompletedRecords(t, e, c, recs)
		e.dropStreamCache()

		tn0 := keyspace.ForTenant(testTenantType, tenants[0])
		// Use limit=9 (above MaxCompletedEvictPerSettle=8) with 9 candidates
		// so perTenant=1 and want=2, forcing the empty-window retry.
		moreTenants := distinctBucketTenantNames(t, 9)
		cands9 := make([]*evictTenant, 9)
		cands9[0] = &evictTenant{tenant: tn0, counts: consumerkey.CompletedCounts{Count: 4}}
		for i := 1; i < 9; i++ {
			cands9[i] = &evictTenant{tenant: keyspace.ForTenant(testTenantType, moreTenants[i]), counts: consumerkey.CompletedCounts{Count: 1}}
		}
		loads := kvstage.NewLoads()
		st := e.a.streams.cache.NewStage(loads)
		for i := range 2 {
			tk, err := consumerkey.CompletedByTimeKey(c.ID, tn0, baseAt.Add(ids.DurationMicros(i+1)), makeEventID(uint64(i+1)))
			if err != nil {
				t.Fatal(err)
			}
			st.Del(tk)
		}
		cc := testCompletedHelper(st)
		rc := &runConsumer{id: c.ID, def: c}
		if _, ab, ok := cc.loadCandidateTimeWindows(rc, st.OverlayView(), cands9, 9).Unwrap(); ok || ab.IsFault() {
			t.Fatalf("retry round 1 = (%v, ok=%t), want miss", ab, ok)
		}
		if err := e.a.streams.cache.Preload(t.Context(), loads, e.cs.readState); err != nil {
			t.Fatal(err)
		}
		// Round 2 sees len(live)==0 && !complete for tn0 and must return Missing to regrow.
		if _, ab, ok := cc.loadCandidateTimeWindows(rc, st.OverlayView(), cands9, 9).Unwrap(); ok || ab.IsFault() {
			t.Fatalf("retry round 2 = (%v, ok=%t), want empty-window retry miss", ab, ok)
		}
		if err := e.a.streams.cache.Preload(t.Context(), loads, e.cs.readState); err != nil {
			t.Fatal(err)
		}
		if _, ab, ok := cc.loadCandidateTimeWindows(rc, st.OverlayView(), cands9, 9).Unwrap(); !ok {
			t.Fatalf("retry round 3 aborted: %v", ab)
		}
		if len(cands9[0].timeEntries) != 2 {
			t.Fatalf("after empty-window retry tn0 has %d time entries, want 2", len(cands9[0].timeEntries))
		}
	})
}

func TestCompletedMultiSettleSameTenantOverMaxSize(t *testing.T) {
	const (
		maxDecisions = 7
		guardLimit   = 20
	)
	for _, old := range []int{10, 20, 40} {
		for _, batch := range []int{2, 3} {
			t.Run(fmt.Sprintf("old=%d/batch=%d", old, batch), func(t *testing.T) {
				c := testConsumer(10, 1)
				c.Start = ConsumerStartEarliest
				c.AckWaitMicros = 60_000_000
				c.MaxInflight = 16
				c.MaxInflightPerTenant = 16
				c.CompletedMaxAgeMicros = 10_000_000
				c.CompletedMaxSizeBytes = 64 << 20
				e := newConsumerEnv(newTestSet().add(c))

				baseAt := ids.EpochMicrosOf(t0)
				recs := make([]seedRecord, old)
				for i := range old {
					seq := uint64(i + 1)
					recs[i] = seedRecord{
						tenant:      "acme",
						eventID:     makeEventID(seq),
						seq:         ids.StreamSeq(seq),
						completedAt: baseAt.Add(ids.DurationMicros(seq)),
					}
				}
				seedCompletedRecords(t, e, c, recs)
				e.clk.add(time.Duration(old+10) * time.Microsecond)

				var emitOps []commitrequest.StreamOp
				for i := range batch {
					emitOps = append(emitOps, e.event(1, "acme", fmt.Sprintf("live-%d", i)))
				}
				e.mustCommit(t, emitOps...)
				e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
				ds := e.deliver(t, c, batch)
				if len(ds) != batch {
					t.Fatalf("delivered %d events, want %d", len(ds), batch)
				}

				// Keep delivery metadata warm (as after a normal deliver) while
				// 0x03/0x02 history remains cold from seedCompletedRecords.
				c.CompletedMaxSizeBytes = 10
				e.alter(t, c)

				var settleOps []commitrequest.StreamOp
				for _, d := range ds {
					settleOps = append(settleOps, settleOf(t, c, d, commitrequest.SettleAck, ""))
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				decisions := 0
				e.a.afterPreload = func(context.Context) {
					decisions++
					if decisions > guardLimit {
						cancel()
					}
				}
				defer func() { e.a.afterPreload = nil }()

				ans, err := e.a.Commit(ctx, Request{
					Snapshot:           e.j.last,
					StreamOps:          settleOps,
					BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
				})
				t.Logf("old=%d batch=%d decisions=%d err=%v", old, batch, decisions, err)
				if err != nil || ans.Kind != Committed {
					t.Fatalf("multi-settle commit (decisions=%d): ans=%+v err=%v", decisions, ans, err)
				}
				if decisions > maxDecisions {
					t.Fatalf("multi-settle took %d decisions, want <= %d", decisions, maxDecisions)
				}

				wantRemaining := old
				for range batch {
					wantRemaining++
					wantRemaining = max(0, wantRemaining-commitrequest.MaxCompletedEvictPerSettle)
				}
				snap := e.readCompleted(t, c, "acme")
				if snap.shard.Count != uint64(wantRemaining) {
					t.Fatalf("remaining count = %d, want %d", snap.shard.Count, wantRemaining)
				}
			})
		}
	}
}

// Two tenants' 0x03 windows run out in one pick loop after earlier settles of
// the same commit deleted most of their keys, so each window must grow past
// the tenant's remaining count to reach a live key.
func TestCompletedMultiSettleRegrowsTwoTenantWindows(t *testing.T) {
	const (
		perTenant    = 12
		batch        = 3
		maxDecisions = 10
		guardLimit   = 20
	)
	tenants := distinctBucketTenantNames(t, 2)
	c := testConsumer(10, 1)
	c.Start = ConsumerStartEarliest
	c.AckWaitMicros = 60_000_000
	c.CompletedMaxAgeMicros = 10_000_000
	c.CompletedMaxSizeBytes = 64 << 20
	e := newConsumerEnv(newTestSet().add(c))

	baseAt := ids.EpochMicrosOf(t0)
	var recs []seedRecord
	for i := range 2 * perTenant {
		seq := uint64(i + 1)
		recs = append(recs, seedRecord{
			tenant:      tenants[i%2],
			eventID:     makeEventID(seq),
			seq:         ids.StreamSeq(seq),
			completedAt: baseAt.Add(ids.DurationMicros(seq)),
		})
	}
	seedCompletedRecords(t, e, c, recs)
	e.clk.add(100 * time.Microsecond)

	var emitOps []commitrequest.StreamOp
	for i := range batch {
		emitOps = append(emitOps, e.event(1, "live-t", fmt.Sprintf("live-%d", i)))
	}
	e.mustCommit(t, emitOps...)
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	ds := e.deliver(t, c, batch)
	if len(ds) != batch {
		t.Fatalf("delivered %d events, want %d", len(ds), batch)
	}
	c.CompletedMaxSizeBytes = 10
	e.alter(t, c)

	var settleOps []commitrequest.StreamOp
	for _, d := range ds {
		settleOps = append(settleOps, settleOf(t, c, d, commitrequest.SettleAck, ""))
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	decisions := 0
	e.a.afterPreload = func(context.Context) {
		decisions++
		if decisions > guardLimit {
			cancel()
		}
	}
	defer func() { e.a.afterPreload = nil }()

	ans, err := e.a.Commit(ctx, Request{
		Snapshot:           e.j.last,
		StreamOps:          settleOps,
		BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
	})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("multi-settle commit (decisions=%d): ans=%+v err=%v", decisions, ans, err)
	}
	if decisions > maxDecisions {
		t.Fatalf("multi-settle took %d decisions, want <= %d", decisions, maxDecisions)
	}
	want := uint64(2*perTenant + batch - batch*commitrequest.MaxCompletedEvictPerSettle)
	if snap := e.readCompleted(t, c, tenants...); snap.shard.Count != want {
		t.Fatalf("remaining count = %d, want %d", snap.shard.Count, want)
	}
}

func TestCompletedEvictSurvivesUnrelatedStreamCommits(t *testing.T) {
	const (
		maxDecisions = 6
		guardLimit   = 30
	)
	commitUnrelated := func(t *testing.T, e *consumerEnv, seq int) {
		t.Helper()
		ans, err := e.a.Commit(t.Context(), Request{
			Snapshot:           e.j.last,
			StreamOps:          []commitrequest.StreamOp{e.event(2, "other", fmt.Sprintf("u-%d", seq))},
			BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
		})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("unrelated stream 2 commit %d: ans=%+v err=%v", seq, ans, err)
		}
	}

	setup := func(t *testing.T, perTenant int) (*consumerEnv, Consumer, []string) {
		t.Helper()
		tenants := sameBucketTenantNames(t, 16)
		c := testConsumer(10, 1)
		c.Start = ConsumerStartEarliest
		c.AckWaitMicros = 60_000_000
		c.MaxInflight = 16
		c.MaxInflightPerTenant = 16
		c.CompletedMaxAgeMicros = 10_000_000
		c.CompletedMaxSizeBytes = 64 << 20
		e := newConsumerEnv(newTestSet().add(c))
		baseAt := ids.EpochMicrosOf(t0)
		var recs []seedRecord
		var seq uint64
		for range perTenant {
			for _, tn := range tenants {
				seq++
				recs = append(recs, seedRecord{
					tenant:      tn,
					eventID:     makeEventID(seq),
					seq:         ids.StreamSeq(seq),
					completedAt: baseAt.Add(ids.DurationMicros(seq)),
				})
			}
		}
		seedCompletedRecords(t, e, c, recs)
		return e, c, tenants
	}

	runWithInterference := func(t *testing.T, e *consumerEnv, op commitrequest.StreamOp) (commitrequest.Answer, int, int) {
		t.Helper()
		decisions := 0
		stream2Commits := 0
		inHook := false
		e.a.afterPreload = func(context.Context) {
			if inHook {
				return
			}
			decisions++
			if decisions > guardLimit {
				return
			}
			inHook = true
			defer func() { inHook = false }()
			stream2Commits++
			commitUnrelated(t, e, stream2Commits)
		}
		defer func() { e.a.afterPreload = nil }()
		ans, err := e.a.Commit(t.Context(), Request{
			Snapshot:           e.j.last,
			StreamOps:          []commitrequest.StreamOp{op},
			BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
		})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("commit under interference: ans=%+v err=%v", ans, err)
		}
		return ans, decisions, stream2Commits
	}

	t.Run("size-cap-settle", func(t *testing.T) {
		e, c, tenants := setup(t, 4)
		e.mustCommit(t, e.event(1, "live-t", "k0"))
		e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
		ds := e.deliver(t, c, 1)
		c.CompletedMaxSizeBytes = 10
		e.alter(t, c)
		e.dropStreamCache()

		ans, decisions, stream2Commits := runWithInterference(t, e, settleOf(t, c, ds[0], commitrequest.SettleAck, ""))
		gotDel := countCompleted0x02Deletes(t, e, ans.LSN)
		t.Logf("size-cap-settle: decisions=%d stream2Commits=%d deleted=%d", decisions, stream2Commits, gotDel)
		if decisions > maxDecisions {
			t.Fatalf("size-cap-settle took %d decisions under unrelated stream 2 commits, want <= %d", decisions, maxDecisions)
		}
		if stream2Commits != decisions || stream2Commits == 0 {
			t.Fatalf("stream2Commits = %d, want %d (> 0)", stream2Commits, decisions)
		}
		if gotDel != commitrequest.MaxCompletedEvictPerSettle {
			t.Fatalf("size-cap-settle deleted %d records, want %d", gotDel, commitrequest.MaxCompletedEvictPerSettle)
		}
		if snap := e.readCompleted(t, c, tenants...); snap.shard.Count != uint64(64+1-commitrequest.MaxCompletedEvictPerSettle) {
			t.Fatalf("remaining count = %d, want %d", snap.shard.Count, 64+1-commitrequest.MaxCompletedEvictPerSettle)
		}
	})

	t.Run("consumer-expire", func(t *testing.T) {
		e, c, tenants := setup(t, 20)
		// Initialize consumer shard metadata without settling so ConsumerExpire runs.
		e.mustCommit(t, e.event(1, "meta-t", "k0"))
		e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
		_ = e.deliver(t, c, 1)
		e.clk.add(20 * time.Second)
		e.dropStreamCache()

		ans, decisions, stream2Commits := runWithInterference(t, e, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
		gotDel := countCompleted0x02Deletes(t, e, ans.LSN)
		t.Logf("consumer-expire: decisions=%d stream2Commits=%d deleted=%d", decisions, stream2Commits, gotDel)
		if decisions > maxDecisions {
			t.Fatalf("consumer-expire took %d decisions under unrelated stream 2 commits, want <= %d", decisions, maxDecisions)
		}
		if stream2Commits != decisions || stream2Commits == 0 {
			t.Fatalf("stream2Commits = %d, want %d (> 0)", stream2Commits, decisions)
		}
		if gotDel != maxCompletedEvictPerExpire {
			t.Fatalf("consumer-expire deleted %d records, want %d", gotDel, maxCompletedEvictPerExpire)
		}
		if snap := e.readCompleted(t, c, tenants...); snap.shard.Count != uint64(320-maxCompletedEvictPerExpire) {
			t.Fatalf("remaining count = %d, want %d", snap.shard.Count, 320-maxCompletedEvictPerExpire)
		}
	})
}
