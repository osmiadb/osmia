package adjudicator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/outboxstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

type stepMapStore struct {
	data   map[string][]byte
	rounds int
	at     logentry.LSN
}

func newStepMapStore() *stepMapStore {
	return &stepMapStore{data: map[string][]byte{}, at: 1}
}

func (s *stepMapStore) read(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
	s.rounds++
	return stepMapRead{data: s.data, at: max(s.at, from)}, nil
}

type stepMapRead struct {
	data map[string][]byte
	at   logentry.LSN
}

func (r stepMapRead) LSN() logentry.LSN { return r.at }

func (r stepMapRead) Get(key []byte) (opt.Val[[]byte], error) {
	v, ok := r.data[string(key)]
	if !ok {
		return opt.None[[]byte](), nil
	}
	return opt.Some(bytes.Clone(v)), nil
}

func (r stepMapRead) Scan(lower, upper []byte, limit int) ([]commitrequest.KeyValue, error) {
	keys := make([]string, 0, len(r.data))
	for k := range r.data {
		if bytes.Compare([]byte(k), lower) >= 0 && (len(upper) == 0 || bytes.Compare([]byte(k), upper) < 0) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	if limit > 0 && len(keys) > limit {
		keys = keys[:limit]
	}
	out := make([]commitrequest.KeyValue, 0, len(keys))
	for _, k := range keys {
		out = append(out, commitrequest.KeyValue{Key: []byte(k), Value: bytes.Clone(r.data[k])})
	}
	return out, nil
}

func (r stepMapRead) Close() error { return nil }

func stepEventID(n byte) [16]byte {
	var id [16]byte
	id[15] = n
	return id
}

func testStepTenant(n int) keyspace.Tenant {
	return keyspace.ForTenant(1, fmt.Sprintf("tenant-%02d", n))
}

func stepMust[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func stepConsumer(id ids.ObjectID, stream logentry.StreamID) Consumer {
	return Consumer{
		ID:                         id,
		Stream:                     stream,
		TenantType:                 1,
		Start:                      ConsumerStartEarliest,
		AckWaitMicros:              ids.DurationMicros(10 * time.Second / time.Microsecond),
		MaxDeliver:                 3,
		MaxDefer:                   3,
		RetryDelayMinMicros:        ids.DurationMicros(time.Second / time.Microsecond),
		RetryDelayMaxMicros:        ids.DurationMicros(10 * time.Second / time.Microsecond),
		DeadLetterMaxSizePerTenant: opt.Some[uint64](100),
	}
}

func newStepCache(set ConsumerSet) *streamCache {
	c := newStreamCache(1, 1<<20, nil, nil)
	c.cons.scheds = map[ids.ObjectID]*consumerSched{}
	c.cons.adopt(set)
	c.cons.maxBytes = maxSchedBytes
	c.cons.maxShardInflight = 100
	c.cons.maxVisits = 100
	c.cons.maxScan = 1000
	c.outbox = outboxstage.NewConfig("shard-a", func() ids.ShardMapEpoch { return 1 }, commitrequest.OutboxLimits{Group: 1 << 20, Sender: 1 << 20, Global: 1 << 20})
	return &c
}

func newStepTestRun(c *streamCache, loads *streamLoads, now time.Time) *runCoord {
	mono := clock.MonoFromElapsed(now.Sub(t0))
	et := entryTime{stamp: ids.StampOf(now), date: ids.EpochMicrosOf(now), monoCheck: mono, monoStart: mono}
	r, ok := c.newRun(loads, et, ids.EpochMicrosOf(now.Truncate(time.Microsecond)), 1)
	if !ok {
		panic("unexpected missing ConsumerSet in step test")
	}
	return r
}

func assertOneRound(t *testing.T, store *stepMapStore, c *streamCache, loads *streamLoads, attempt func(r *runCoord) kvstage.Step[struct{}]) {
	t.Helper()
	r := newStepTestRun(c, loads, t0)
	if _, ab, ok := attempt(r).Unwrap(); ok || ab.IsFault() {
		t.Fatalf("first cold attempt = (ok=%v, abort=%v), want preload miss", ok, ab.Err())
	}
	if err := c.preload(t.Context(), loads, store.read); err != nil {
		t.Fatalf("preload failed: %v", err)
	}
	if store.rounds != 1 {
		t.Fatalf("preload opened %d StateRead snapshots, want 1", store.rounds)
	}
	r = newStepTestRun(c, loads, t0)
	if _, ab, ok := attempt(r).Unwrap(); !ok {
		t.Fatalf("second attempt after 1 preload round = (ok=%v, abort=%v), want ready (remaining wants=%d)", ok, ab.Err(), loads.kv.WantCount())
	}
}

func TestStepGatherOneRoundBatchPreload(t *testing.T) {
	const batchN = 5

	t.Run("prepare multi-op", func(t *testing.T) {
		store := newStepMapStore()
		ops := make([]commitrequest.StreamOp, batchN)
		for i := range batchN {
			sid := logentry.StreamID(100 + i)
			store.data[string(streamkey.StreamShardStatsKey(sid))] = streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: 1})
			store.data[string(streamkey.StreamEndKey(sid))] = streamEndValue(0)
			ops[i] = commitrequest.StreamEmit{
				Stream: sid,
				Name:   testTargetIdent(fmt.Sprintf("s%d", i)),
				Event:  logentry.StreamEvent{EventID: stepEventID(byte(i + 1)), Payload: logentry.NewEventBytes([]byte("p"))},
			}
		}
		c := newStepCache(newTestSet())
		loads := newStreamLoads()
		et := entryTime{stamp: ids.StampOf(t0), date: ids.EpochMicrosOf(t0), monoCheck: clock.MonoFromElapsed(0), monoStart: clock.MonoFromElapsed(0)}
		if run, err := c.prepare(ops, loads, et, ids.EpochMicrosOf(t0), fenceStep{}, outboxStep{next: 1}); err != nil || run != nil {
			t.Fatalf("first prepare = (%v, %v), want (nil, nil)", run, err)
		}
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		if store.rounds != 1 {
			t.Fatalf("prepare preload opened %d rounds, want 1", store.rounds)
		}
		if run, err := c.prepare(ops, loads, et, ids.EpochMicrosOf(t0), fenceStep{}, outboxStep{next: 1}); err != nil || run == nil {
			t.Fatalf("second prepare = (%v, %v), want (run, nil)", run, err)
		}
	})

	t.Run("deliver/walkConsumer", func(t *testing.T) {
		store := newStepMapStore()
		const cid, sid = ids.ObjectID(10), logentry.StreamID(1)
		set := newTestSet().add(stepConsumer(cid, sid))
		store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{BackfillDone: true})
		for i := range batchN {
			tn := testStepTenant(i)
			stats := consumerkey.ConsumerTenantStats{InStream: consumerkey.ConsumerBandCounts{DeliveringCount: 1}}
			store.data[string(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))] = consumerkey.EncodeConsumerTenantStats(stats)
			dueKey := stepMust(consumerkey.ConsumerStateDueKey(cid, tn, consumerkey.BandInStream, consumerkey.StateDelivering, ids.EpochMicrosOf(t0.Add(time.Second)), ids.StreamSeq(i+1)))
			store.data[string(dueKey)] = consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: stepEventID(byte(i + 1)), Pos: ids.StreamPos(i), AckWaitMicros: opt.Some(ids.DurationMicrosOf(time.Second))})
		}
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.kv.WantPoint(consumerkey.ConsumerShardMetaKey(cid))
		group := consumerkey.ConsumerStateGroupSpan(cid)
		loads.kv.WantLoose(group, walkWindow)
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *runCoord) kvstage.Step[struct{}] {
			rc, step := r.con.decider.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			return r.con.decider.walkConsumer(rc)
		})
	})

	t.Run("deliver/prefetchTenants", func(t *testing.T) {
		store := newStepMapStore()
		const cid, sid = ids.ObjectID(11), logentry.StreamID(1)
		set := newTestSet().add(stepConsumer(cid, sid))
		store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{BackfillDone: true})
		tenants := make([]stepTenant, batchN)
		for i := range batchN {
			tn := testStepTenant(i)
			part := stepMust(streamkey.EncodeStreamTenantPart(tn))
			st := consumerkey.ConsumerTenantStats{InStream: consumerkey.ConsumerBandCounts{PendingCount: 1}}
			store.data[string(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))] = consumerkey.EncodeConsumerTenantStats(st)
			pkey := stepMust(consumerkey.ConsumerPendingKey(cid, tn, consumerkey.BandInStream, consumerkey.ConsumerQueuePos{QueuedAt: ids.EpochMicrosOf(t0)}, stepEventID(byte(i+1))))
			store.data[string(pkey)] = consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(i), Size: 4}, Seq: ids.StreamSeq(i + 1)}})
			tenants[i] = stepTenant{part: string(part), tenant: tn, stats: st}
		}
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.kv.WantPoint(consumerkey.ConsumerShardMetaKey(cid))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *runCoord) kvstage.Step[struct{}] {
			rc, step := r.con.decider.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			return r.con.deliver.prefetchTenants(rc, tenants)
		})
	})

	t.Run("deliver/prefetchVisits", func(t *testing.T) {
		store := newStepMapStore()
		const cid, sid = ids.ObjectID(12), logentry.StreamID(1)
		set := newTestSet().add(stepConsumer(cid, sid))
		store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{BackfillDone: true})
		visits := make([]visit, batchN)
		for i := range batchN {
			tn := testStepTenant(i)
			part := stepMust(streamkey.EncodeStreamTenantPart(tn))
			st := consumerkey.ConsumerTenantStats{InStream: consumerkey.ConsumerBandCounts{PendingCount: 1}}
			store.data[string(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))] = consumerkey.EncodeConsumerTenantStats(st)
			pkey := stepMust(consumerkey.ConsumerPendingKey(cid, tn, consumerkey.BandInStream, consumerkey.ConsumerQueuePos{QueuedAt: ids.EpochMicrosOf(t0)}, stepEventID(byte(i+1))))
			store.data[string(pkey)] = consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(i), Size: 4}, Seq: ids.StreamSeq(i + 1)}})
			visits[i] = visit{part: string(part), st: &schedTenant{part: string(part), lag: true}}
		}
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.kv.WantPoint(consumerkey.ConsumerShardMetaKey(cid))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *runCoord) kvstage.Step[struct{}] {
			rc, step := r.con.decider.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			return r.con.deliver.prefetchVisits(rc, visits)
		})
	})

	t.Run("settle/expireDeliveries", func(t *testing.T) {
		store := newStepMapStore()
		const cid, sid = ids.ObjectID(13), logentry.StreamID(1)
		set := newTestSet().add(stepConsumer(cid, sid))
		store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{
			BackfillDone: true, ShardInProcessCount: batchN, ShardDeliveringCount: batchN,
		})
		due := ids.EpochMicrosOf(t0.Add(-time.Second))
		timers := make([]*timer, batchN)
		for i := range batchN {
			tn := testStepTenant(i)
			part := stepMust(streamkey.EncodeStreamTenantPart(tn))
			id := stepEventID(byte(i + 1))
			st := consumerkey.ConsumerTenantStats{InStream: consumerkey.ConsumerBandCounts{DeliveringCount: 1}}
			store.data[string(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))] = consumerkey.EncodeConsumerTenantStats(st)
			inf := consumerkey.ConsumerInflight{
				Event: consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(i), Size: 4}, Seq: ids.StreamSeq(i + 1)},
				State: consumerkey.StateDelivering, DueAt: due, DeliverCount: 1,
			}
			store.data[string(stepMust(consumerkey.ConsumerActiveKey(cid, tn, consumerkey.BandInStream, id)))] = consumerkey.EncodeConsumerInflight(inf)
			timers[i] = &timer{id: id, part: string(part), band: consumerkey.BandInStream, due: clock.MonoFromElapsed(-time.Second), seq: ids.StreamSeq(i + 1), index: -1}
		}
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.kv.WantPoint(consumerkey.ConsumerShardMetaKey(cid))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		c.cons.sched(cid).expired = timers
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *runCoord) kvstage.Step[struct{}] {
			rc, step := r.con.decider.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			return r.con.settle.expireDeliveries(rc, batchN)
		})
	})

	t.Run("dlq/deadLetters and prefetchHolds", func(t *testing.T) {
		store := newStepMapStore()
		const cid, peerID, sid = ids.ObjectID(14), ids.ObjectID(15), logentry.StreamID(1)
		set := newTestSet().add(stepConsumer(cid, sid)).add(stepConsumer(peerID, sid))
		tn := testStepTenant(1)
		deadAt := ids.EpochMicrosOf(t0)
		store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{BackfillDone: true, ShardDLQCount: batchN})
		store.data[string(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))] = consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{DLQCount: batchN, HeldCount: batchN})
		items := make([]commitrequest.DeadLetter, batchN)
		for i := range batchN {
			id := stepEventID(byte(i + 1))
			d := consumerkey.ConsumerDeadLetter{
				Event:  consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(i), Size: 4}, Seq: ids.StreamSeq(i + 1)},
				Reason: consumerkey.DeadLetterTerm,
			}
			store.data[string(stepMust(consumerkey.ConsumerDLQKey(cid, tn, deadAt, id)))] = consumerkey.EncodeConsumerDeadLetter(d)
			store.data[string(stepMust(consumerkey.ConsumerHeldPosKey(cid, tn, consumerkey.HeldByDLQ, ids.StreamPos(i))))] = consumerkey.EncodeConsumerHeldCount(1)
			items[i] = commitrequest.DeadLetter{DeadLetteredAt: deadAt, EventID: id}
		}
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.kv.WantPoint(consumerkey.ConsumerShardMetaKey(cid))
		loads.kv.WantPoint(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		var loadedKVs []commitrequest.KeyValue
		assertOneRound(t, store, c, loads, func(r *runCoord) kvstage.Step[struct{}] {
			rc, step := r.con.decider.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			ct, ab, ok := r.con.decider.ctenant(rc, tn).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			kvs, ab, ok := r.con.dlq.deadLetters(rc, ct, items).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			loadedKVs = kvs
			return kvstage.Ready(struct{}{})
		})
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *runCoord) kvstage.Step[struct{}] {
			rc, step := r.con.decider.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			ct, ab, ok := r.con.decider.ctenant(rc, tn).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			return r.con.dlq.prefetchHolds(rc, ct, loadedKVs, true)
		})
	})

	t.Run("fence/eachFenced and giveBack", func(t *testing.T) {
		store := newStepMapStore()
		set := newTestSet()
		tn := testStepTenant(1)
		for i := range batchN {
			cid := ids.ObjectID(20 + i)
			sid := logentry.StreamID(20 + i)
			set = set.add(stepConsumer(cid, sid))
			store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{BackfillDone: true})
			store.data[string(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))] = consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{SeekEpoch: 1})
		}
		c := newStepCache(set)
		loads := newStreamLoads()
		assertOneRound(t, store, c, loads, func(r *runCoord) kvstage.Step[struct{}] {
			return r.con.fence.eachFenced(tn, func(*runConsumer, *runCTenant) kvstage.Step[struct{}] { return kvstage.Ready(struct{}{}) })
		})

		store2 := newStepMapStore()
		const cid, sid = ids.ObjectID(30), logentry.StreamID(30)
		set2 := newTestSet().add(stepConsumer(cid, sid))
		store2.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{
			BackfillDone: true, ShardInProcessCount: batchN, ShardDeliveringCount: batchN,
		})
		store2.data[string(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))] = consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{
			InStream: consumerkey.ConsumerBandCounts{DeliveringCount: batchN},
		})
		due := ids.EpochMicrosOf(t0.Add(time.Second))
		for i := range batchN {
			id := stepEventID(byte(i + 1))
			dueKey := stepMust(consumerkey.ConsumerStateDueKey(cid, tn, consumerkey.BandInStream, consumerkey.StateDelivering, due, ids.StreamSeq(i+1)))
			store2.data[string(dueKey)] = consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: id, Pos: ids.StreamPos(i), AckWaitMicros: opt.Some(ids.DurationMicrosOf(time.Second))})
			inf := consumerkey.ConsumerInflight{
				Event: consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(i), Size: 4}, Seq: ids.StreamSeq(i + 1)},
				State: consumerkey.StateDelivering, DueAt: due, DeliverCount: 1,
			}
			store2.data[string(stepMust(consumerkey.ConsumerActiveKey(cid, tn, consumerkey.BandInStream, id)))] = consumerkey.EncodeConsumerInflight(inf)
		}
		c2 := newStepCache(set2)
		loads2 := newStreamLoads()
		loads2.kv.WantPoint(consumerkey.ConsumerShardMetaKey(cid))
		loads2.kv.WantPoint(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))
		stateSpan := stepMust(consumerkey.ConsumerStateDueStateSpan(cid, tn, consumerkey.BandInStream, consumerkey.StateDelivering))
		loads2.kv.WantWindow(stateSpan, batchN+1)
		if err := c2.preload(t.Context(), loads2, store2.read); err != nil {
			t.Fatal(err)
		}
		store2.rounds = 0
		assertOneRound(t, store2, c2, loads2, func(r *runCoord) kvstage.Step[struct{}] {
			rc, step := r.con.decider.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			ct, ab, ok := r.con.decider.ctenant(rc, tn).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			return r.con.fence.giveBack(rc, ct, consumerkey.BandInStream)
		})
	})

	t.Run("seek/seekFill", func(t *testing.T) {
		store := newStepMapStore()
		const cid, sid = ids.ObjectID(40), logentry.StreamID(40)
		set := newTestSet().add(stepConsumer(cid, sid))
		tn := testStepTenant(1)
		at := ids.EpochMicrosOf(t0)
		store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{BackfillDone: true})
		store.data[string(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))] = consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{
			SeekEpoch: 1, SeekBackfill: opt.Some(consumerkey.ConsumerSeekBackfill{Stamp: ids.Stamp(at), At: at - 1, Until: ids.Stamp(at + 100)}),
		})
		store.data[string(stepMust(streamkey.StreamTenantStatsKey(sid, tn)))] = streamkey.EncodeStreamTenantStats(streamkey.StreamTenantStats{VisibleCount: batchN})
		for i := range batchN {
			seq := uint64(i + 1)
			vk := stepMust(streamkey.StreamByVisibleAtKey(sid, tn, ids.Stamp(at), at, ids.StreamSeq(seq)))
			vv := streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
				StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(i), Size: 4}, EmittedAt: at, EventID: stepEventID(byte(seq)),
			})
			store.data[string(vk)] = vv
		}
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.kv.WantPoint(consumerkey.ConsumerShardMetaKey(cid))
		loads.kv.WantPoint(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))
		loads.kv.WantPoint(stepMust(streamkey.StreamTenantStatsKey(sid, tn)))
		loads.kv.WantWindow(stepMust(streamkey.StreamByVisibleAtSpan(sid, tn)), streamWindow)
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *runCoord) kvstage.Step[struct{}] {
			rc, step := r.con.decider.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			ct, ab, ok := r.con.decider.ctenant(rc, tn).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			_, ab, ok = r.con.seek.seekFill(rc, ct, batchN).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			return kvstage.Ready(struct{}{})
		})
	})

	t.Run("convergeTenantDLQ", func(t *testing.T) {
		store := newStepMapStore()
		const cid, sid = ids.ObjectID(50), logentry.StreamID(50)
		set := newTestSet().add(stepConsumer(cid, sid))
		store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{
			BackfillDone: true, ConvergedPerTenantBytes: 500, ShardDLQCount: batchN,
		})
		for i := range batchN {
			tn := testStepTenant(i)
			at := ids.EpochMicrosOf(t0.Add(time.Duration(i) * time.Microsecond))
			store.data[string(stepMust(consumerkey.ConsumerDLQAgeKey(cid, at, tn)))] = nil
			store.data[string(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))] = consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{
				DLQCount: 1, DLQBytes: 10, OldestDLQAt: at,
			})
		}
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.kv.WantPoint(consumerkey.ConsumerShardMetaKey(cid))
		loads.kv.WantLoose(consumerkey.ConsumerDLQAgeSpan(cid), walkWindow)
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *runCoord) kvstage.Step[struct{}] {
			rc, step := r.con.decider.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			return r.con.dlq.convergeTenantDLQ(rc, batchN)
		})
	})

	t.Run("outboxDeliver", func(t *testing.T) {
		store := newStepMapStore()
		const sid = logentry.StreamID(60)
		src, dst := testStepTenant(1), testStepTenant(2)
		store.data[string(streamkey.StreamShardStatsKey(sid))] = streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: 1})
		store.data[string(streamkey.StreamEndKey(sid))] = streamEndValue(0)
		emitAt := ids.EpochMicrosOf(t0.Add(-time.Second))
		events := make([]commitrequest.OutboxDeliverEvent, batchN)
		for i := range batchN {
			events[i] = commitrequest.OutboxDeliverEvent{
				OriginShardID: "sender-1",
				Pos:           outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: logentry.LSN(i + 1)},
				Event: logentry.StreamEvent{
					EventID: stepEventID(byte(i + 1)), EmittedAt: emitAt,
					HasTenant: true, TenantTypeID: 1, Tenant: "tenant-02", Payload: logentry.NewEventBytes([]byte("p")),
				},
			}
		}
		op := commitrequest.OutboxDeliver{
			Group:  outboxkey.OutboxGroup{Src: src, Dst: dst, Target: sid},
			Name:   opt.Some(testTargetIdent("s")),
			Events: events,
		}
		c := newStepCache(newTestSet())
		loads := newStreamLoads()
		loads.kv.WantPoint(streamkey.StreamShardStatsKey(sid))
		loads.kv.WantPoint(streamkey.StreamEndKey(sid))
		loads.kv.WantPoint(stepMust(streamkey.StreamTenantStatsKey(sid, dst)))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *runCoord) kvstage.Step[struct{}] {
			return r.ob.Deliver(op)
		})
	})

	t.Run("outboxAck", func(t *testing.T) {
		store := newStepMapStore()
		src, dst := testStepTenant(1), testStepTenant(2)
		grp := outboxkey.OutboxGroup{Src: src, Dst: dst, Target: 61}
		hour, _ := outboxkey.OutboxHour(ids.StampOf(t0))
		store.data[string(stepMust(outboxkey.OutboxGroupKey(grp)))] = stepMust(outboxkey.EncodeOutboxGroupMeta(outboxkey.OutboxGroupMeta{
			PendingCount: batchN, PendingBytes: batchN * 10, OldestEmittedAtMicros: ids.StampOf(t0), TargetKind: outboxkey.OutboxTargetStream,
		}))
		store.data[string(stepMust(outboxkey.OutboxSenderStatsKey(src)))] = outboxkey.EncodeOutboxStats(outboxkey.OutboxStats{Count: batchN, Bytes: batchN * 10})
		store.data[string(outboxkey.OutboxShardStatsKey())] = outboxkey.EncodeOutboxStats(outboxkey.OutboxStats{Count: batchN, Bytes: batchN * 10})
		store.data[string(stepMust(outboxkey.OutboxSenderHourKey(src, hour)))] = outboxkey.EncodeOutboxCount(batchN)
		store.data[string(outboxkey.OutboxHourRefKey(outboxkey.HourBucket(hour)))] = outboxkey.EncodeOutboxCount(batchN)
		evs := make([]commitrequest.OutboxAckEvent, batchN)
		for i := range batchN {
			pos := outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: logentry.LSN(i + 1)}
			id := stepEventID(byte(i + 1))
			store.data[string(stepMust(outboxkey.OutboxEntryKey(grp, pos)))] = outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{
				EmitHour: hour, EmittedAtMicros: ids.StampOf(t0), EventID: id, RetainedSize: 10,
			})
			evs[i] = commitrequest.OutboxAckEvent{Pos: pos, EventID: id, Stored: true}
		}
		c := newStepCache(newTestSet())
		loads := newStreamLoads()
		loads.kv.WantPoint(stepMust(outboxkey.OutboxSenderStatsKey(src)))
		loads.kv.WantPoint(outboxkey.OutboxShardStatsKey())
		loads.kv.WantPoint(stepMust(outboxkey.OutboxSenderHourKey(src, hour)))
		loads.kv.WantPoint(outboxkey.OutboxHourRefKey(hour))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *runCoord) kvstage.Step[struct{}] {
			return r.ob.Ack(commitrequest.OutboxAck{Group: grp, Events: evs})
		})
	})

	t.Run("outboxRetireDedup", func(t *testing.T) {
		store := newStepMapStore()
		dst := testStepTenant(2)
		eventIDs := make([][16]byte, batchN)
		for i := range batchN {
			id := stepEventID(byte(i + 1))
			eventIDs[i] = id
			store.data[string(stepMust(outboxkey.InboxDedupEventKey(dst, id)))] = outboxkey.EncodeDedupCommittedAt(ids.StampOf(t0))
		}
		c := newStepCache(newTestSet())
		loads := newStreamLoads()
		assertOneRound(t, store, c, loads, func(r *runCoord) kvstage.Step[struct{}] {
			return r.ob.RetireDedup(commitrequest.OutboxRetireDedup{Dst: dst, EventIDs: eventIDs})
		})
	})

	t.Run("backfillEntries", func(t *testing.T) {
		store := newStepMapStore()
		const cid, sid = ids.ObjectID(70), logentry.StreamID(70)
		set := newTestSet().add(stepConsumer(cid, sid))
		tn := testStepTenant(1)
		at := ids.EpochMicrosOf(t0)
		entries := make([]commitrequest.KeyValue, batchN)
		for i := range batchN {
			seq := uint64(i + 1)
			vk := stepMust(streamkey.StreamByVisibleAtKey(sid, tn, ids.Stamp(at), at, ids.StreamSeq(seq)))
			vv := streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
				StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(i), Size: 4}, EmittedAt: at, EventID: stepEventID(byte(seq)),
			})
			entries[i] = commitrequest.KeyValue{Key: vk, Value: vv}
		}
		store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{})
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.kv.WantPoint(consumerkey.ConsumerShardMetaKey(cid))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *runCoord) kvstage.Step[struct{}] {
			rc, step := r.con.decider.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			_, _, st := r.con.seek.backfillEntries(rc, sid, tn, entries, batchN)
			return st
		})
	})

	t.Run("sweepPartial", func(t *testing.T) {
		store := newStepMapStore()
		hour := uint64(10)
		oldest := ids.Stamp(int64(hour) * outboxkey.MicrosPerHour)
		nowHour := hour + commitrequest.OutboxPartialSweepHours
		nowTime := time.UnixMicro(int64(nowHour) * outboxkey.MicrosPerHour).UTC()
		store.data[string(outboxkey.OutboxHourRefKey(outboxkey.HourBucket(hour)))] = outboxkey.EncodeOutboxCount(batchN)
		for i := range batchN {
			grp := outboxkey.OutboxGroup{Src: testStepTenant(i), Dst: testStepTenant(100), Target: 80}
			store.data[string(stepMust(outboxkey.OutboxGroupAgeKey(oldest, grp)))] = nil
			pos := outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: logentry.LSN(i + 1)}
			store.data[string(stepMust(outboxkey.OutboxEntryKey(grp, pos)))] = outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{
				EmitHour: outboxkey.HourBucket(hour), EmittedAtMicros: oldest, EventID: stepEventID(byte(i + 1)), RetainedSize: 10,
			})
		}
		c := newStepCache(newTestSet())
		loads := newStreamLoads()
		retEnd := outboxkey.RetiredDedupGroupSpan(nowHour - commitrequest.OutboxRetiredHours + 1).Start
		loads.kv.WantLoose(keyspace.Span{Start: keys.RetiredDedup.Tag(), End: retEnd}, 1)
		loads.kv.WantLoose(outboxkey.OutboxHourRefSpan(), streamWindow)
		end := ids.Stamp(int64(hour+1) * outboxkey.MicrosPerHour)
		loads.kv.WantLoose(keyspace.Span{Start: outboxkey.OutboxGroupAgeSpan().Start, End: outboxkey.OutboxGroupAgeFrom(end)}, streamWindow)
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		r := newStepTestRun(c, loads, nowTime)
		if _, ab, ok := r.ob.Sweep(commitrequest.OutboxSweep{}).Unwrap(); ok || ab.IsFault() {
			t.Fatalf("first cold Sweep = (ok=%v, abort=%v), want preload miss", ok, ab.Err())
		}
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatalf("preload failed: %v", err)
		}
		if store.rounds != 1 {
			t.Fatalf("preload opened %d StateRead snapshots, want 1", store.rounds)
		}
		r = newStepTestRun(c, loads, nowTime)
		if _, ab, ok := r.ob.Sweep(commitrequest.OutboxSweep{}).Unwrap(); !ok {
			t.Fatalf("second Sweep after 1 preload round = (ok=%v, abort=%v), want ready (remaining wants=%d)", ok, ab.Err(), loads.kv.WantCount())
		}
	})

	t.Run("dlq/insertDLQ", func(t *testing.T) {
		store := newStepMapStore()
		const cid, sid = ids.ObjectID(110), logentry.StreamID(110)
		set := newTestSet().add(stepConsumer(cid, sid))
		tn := testStepTenant(1)
		store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{BackfillDone: true})
		store.data[string(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))] = consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{})
		store.data[string(streamkey.StreamShardStatsKey(sid))] = streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: 1})
		store.data[string(streamkey.StreamEndKey(sid))] = streamEndValue(0)
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.kv.WantPoint(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))
		loads.kv.WantPoint(stepMust(consumerkey.ConsumerHeldPosKey(cid, tn, consumerkey.HeldByDLQ, 0)))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		op := commitrequest.ConsumerInsertDLQ{
			Consumer: cid,
			Stream:   sid,
			Reason:   consumerkey.DeadLetterTerm,
			Event:    logentry.StreamEvent{EventID: stepEventID(1), HasTenant: true, TenantTypeID: 1, Tenant: "tenant-01", Payload: logentry.NewEventBytes([]byte("p"))},
		}
		assertOneRound(t, store, c, loads, func(r *runCoord) kvstage.Step[struct{}] {
			return r.con.dlq.insertDLQ(op)
		})
	})
}

func TestDecodeFaultNeverMasksAsPreloadMiss(t *testing.T) {
	corrupt := []byte{0xff}

	t.Run("outboxDeliver", func(t *testing.T) {
		store := newStepMapStore()
		const sid = logentry.StreamID(90)
		src, dst := testStepTenant(1), testStepTenant(2)
		store.data[string(streamkey.StreamShardStatsKey(sid))] = streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: 1})
		store.data[string(streamkey.StreamEndKey(sid))] = streamEndValue(0)
		badID := stepEventID(1)
		coldID := stepEventID(2)
		store.data[string(stepMust(outboxkey.InboxDedupEventKey(dst, badID)))] = corrupt
		c := newStepCache(newTestSet())
		loads := newStreamLoads()
		loads.kv.WantPoint(streamkey.StreamShardStatsKey(sid))
		loads.kv.WantPoint(streamkey.StreamEndKey(sid))
		loads.kv.WantPoint(stepMust(streamkey.StreamTenantStatsKey(sid, dst)))
		loads.kv.WantPoint(stepMust(outboxkey.InboxDedupEventKey(dst, badID)))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		emitAt := ids.EpochMicrosOf(t0.Add(-time.Second))
		r := newStepTestRun(c, loads, t0)
		_, ab, ok := r.ob.Deliver(commitrequest.OutboxDeliver{
			Group: outboxkey.OutboxGroup{Src: src, Dst: dst, Target: sid},
			Name:  opt.Some(testTargetIdent("s")),
			Events: []commitrequest.OutboxDeliverEvent{
				{OriginShardID: "s1", Pos: outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1}, Event: logentry.StreamEvent{EventID: badID, EmittedAt: emitAt, HasTenant: true, TenantTypeID: 1, Tenant: "tenant-02"}},
				{OriginShardID: "s1", Pos: outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 2}, Event: logentry.StreamEvent{EventID: coldID, EmittedAt: emitAt, HasTenant: true, TenantTypeID: 1, Tenant: "tenant-02"}},
			},
		}).Unwrap()
		if ok || !ab.IsFault() {
			t.Fatalf("outboxDeliver = (ok=%v, abort=%v), want immediate Fault", ok, ab.Err())
		}
	})

	t.Run("outboxAck", func(t *testing.T) {
		store := newStepMapStore()
		src, dst := testStepTenant(1), testStepTenant(2)
		grp := outboxkey.OutboxGroup{Src: src, Dst: dst, Target: 91}
		pos1 := outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1}
		pos2 := outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 2}
		store.data[string(stepMust(outboxkey.OutboxEntryKey(grp, pos1)))] = corrupt
		c := newStepCache(newTestSet())
		loads := newStreamLoads()
		loads.kv.WantPoint(stepMust(outboxkey.OutboxGroupKey(grp)))
		loads.kv.WantPoint(stepMust(outboxkey.OutboxEntryKey(grp, pos1)))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		r := newStepTestRun(c, loads, t0)
		_, ab, ok := r.ob.Ack(commitrequest.OutboxAck{
			Group: grp,
			Events: []commitrequest.OutboxAckEvent{
				{Pos: pos1, EventID: stepEventID(1)},
				{Pos: pos2, EventID: stepEventID(2)},
			},
		}).Unwrap()
		if ok || !ab.IsFault() {
			t.Fatalf("outboxAck = (ok=%v, abort=%v), want immediate Fault", ok, ab.Err())
		}
	})

	t.Run("giveBack", func(t *testing.T) {
		store := newStepMapStore()
		const cid, sid = ids.ObjectID(92), logentry.StreamID(92)
		set := newTestSet().add(stepConsumer(cid, sid))
		tn := testStepTenant(1)
		due := ids.EpochMicrosOf(t0.Add(time.Second))
		store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{BackfillDone: true})
		store.data[string(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))] = consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{
			InStream: consumerkey.ConsumerBandCounts{DeliveringCount: 2},
		})
		for i := range 2 {
			id := stepEventID(byte(i + 1))
			dueKey := stepMust(consumerkey.ConsumerStateDueKey(cid, tn, consumerkey.BandInStream, consumerkey.StateDelivering, due, ids.StreamSeq(i+1)))
			store.data[string(dueKey)] = consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: id, Pos: ids.StreamPos(i), AckWaitMicros: opt.Some(ids.DurationMicrosOf(time.Second))})
		}
		store.data[string(stepMust(consumerkey.ConsumerActiveKey(cid, tn, consumerkey.BandInStream, stepEventID(1))))] = corrupt
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.kv.WantPoint(consumerkey.ConsumerShardMetaKey(cid))
		loads.kv.WantPoint(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))
		loads.kv.WantWindow(stepMust(consumerkey.ConsumerStateDueStateSpan(cid, tn, consumerkey.BandInStream, consumerkey.StateDelivering)), 3)
		loads.kv.WantPoint(stepMust(consumerkey.ConsumerActiveKey(cid, tn, consumerkey.BandInStream, stepEventID(1))))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		r := newStepTestRun(c, loads, t0)
		rc, step := r.con.decider.consumerOf(cid, sid)
		if found, ab, ok := step.Unwrap(); !ok || !found {
			t.Fatalf("consumerOf = (%v, %v, %v)", found, ab.Err(), ok)
		}
		ct, ab, ok := r.con.decider.ctenant(rc, tn).Unwrap()
		if !ok {
			t.Fatalf("ctenant = %v", ab.Err())
		}
		if _, ab, ok := r.con.fence.giveBack(rc, ct, consumerkey.BandInStream).Unwrap(); ok || !ab.IsFault() {
			t.Fatalf("giveBack = (ok=%v, abort=%v), want immediate Fault", ok, ab.Err())
		}
	})

	t.Run("convergeTenantDLQ", func(t *testing.T) {
		store := newStepMapStore()
		const cid, sid = ids.ObjectID(93), logentry.StreamID(93)
		set := newTestSet().add(stepConsumer(cid, sid))
		store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{BackfillDone: true, ConvergedPerTenantBytes: 500})
		t0tn, t1tn := testStepTenant(0), testStepTenant(1)
		at0, at1 := ids.EpochMicrosOf(t0), ids.EpochMicrosOf(t0.Add(time.Microsecond))
		store.data[string(stepMust(consumerkey.ConsumerDLQAgeKey(cid, at0, t0tn)))] = nil
		store.data[string(stepMust(consumerkey.ConsumerDLQAgeKey(cid, at1, t1tn)))] = nil
		store.data[string(stepMust(consumerkey.ConsumerTenantStatsKey(cid, t0tn)))] = corrupt
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.kv.WantPoint(consumerkey.ConsumerShardMetaKey(cid))
		loads.kv.WantLoose(consumerkey.ConsumerDLQAgeSpan(cid), walkWindow)
		loads.kv.WantPoint(stepMust(consumerkey.ConsumerTenantStatsKey(cid, t0tn)))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		r := newStepTestRun(c, loads, t0)
		rc, step := r.con.decider.consumerOf(cid, sid)
		if found, ab, ok := step.Unwrap(); !ok || !found {
			t.Fatalf("consumerOf = (%v, %v, %v)", found, ab.Err(), ok)
		}
		if _, ab, ok := r.con.dlq.convergeTenantDLQ(rc, 2).Unwrap(); ok || !ab.IsFault() {
			t.Fatalf("convergeTenantDLQ = (ok=%v, abort=%v), want immediate Fault", ok, ab.Err())
		}
	})

	t.Run("prepare multi-op", func(t *testing.T) {
		store := newStepMapStore()
		const s1, s2 = logentry.StreamID(94), logentry.StreamID(95)
		store.data[string(streamkey.StreamShardStatsKey(s1))] = corrupt
		c := newStepCache(newTestSet())
		loads := newStreamLoads()
		loads.kv.WantPoint(streamkey.StreamShardStatsKey(s1))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		ops := []commitrequest.StreamOp{
			commitrequest.StreamEmit{Stream: s1, Name: testTargetIdent("s1"), Event: logentry.StreamEvent{EventID: stepEventID(1)}},
			commitrequest.StreamEmit{Stream: s2, Name: testTargetIdent("s2"), Event: logentry.StreamEvent{EventID: stepEventID(2)}},
		}
		et := entryTime{stamp: ids.StampOf(t0), date: ids.EpochMicrosOf(t0), monoCheck: clock.MonoFromElapsed(0), monoStart: clock.MonoFromElapsed(0)}
		if run, err := c.prepare(ops, loads, et, ids.EpochMicrosOf(t0), fenceStep{}, outboxStep{next: 1}); run != nil || err == nil {
			t.Fatalf("prepare = (%v, %v), want (nil, decode error)", run, err)
		}
	})

	t.Run("prefetchHolds", func(t *testing.T) {
		store := newStepMapStore()
		const cid, sid = ids.ObjectID(96), logentry.StreamID(96)
		set := newTestSet().add(stepConsumer(cid, sid))
		tn := testStepTenant(1)
		store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{BackfillDone: true})
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.kv.WantPoint(consumerkey.ConsumerShardMetaKey(cid))
		loads.kv.WantPoint(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		r := newStepTestRun(c, loads, t0)
		rc, step := r.con.decider.consumerOf(cid, sid)
		if found, ab, ok := step.Unwrap(); !ok || !found {
			t.Fatalf("consumerOf = (%v, %v, %v)", found, ab.Err(), ok)
		}
		ct, ab, ok := r.con.decider.ctenant(rc, tn).Unwrap()
		if !ok {
			t.Fatalf("ctenant = %v", ab.Err())
		}
		kvs := []commitrequest.KeyValue{{Key: []byte("k"), Value: corrupt}}
		if _, ab, ok := r.con.dlq.prefetchHolds(rc, ct, kvs, true).Unwrap(); ok || !ab.IsFault() {
			t.Fatalf("prefetchHolds = (ok=%v, abort=%v), want immediate Fault", ok, ab.Err())
		}
	})

	t.Run("backfillEntries", func(t *testing.T) {
		store := newStepMapStore()
		const cid, sid = ids.ObjectID(97), logentry.StreamID(97)
		set := newTestSet().add(stepConsumer(cid, sid))
		tn := testStepTenant(1)
		store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{})
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.kv.WantPoint(consumerkey.ConsumerShardMetaKey(cid))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		r := newStepTestRun(c, loads, t0)
		rc, step := r.con.decider.consumerOf(cid, sid)
		if found, ab, ok := step.Unwrap(); !ok || !found {
			t.Fatalf("consumerOf = (%v, %v, %v)", found, ab.Err(), ok)
		}
		vk := stepMust(streamkey.StreamByVisibleAtKey(sid, tn, ids.StampOf(t0), ids.EpochMicrosOf(t0), 1))
		entries := []commitrequest.KeyValue{{Key: vk, Value: corrupt}}
		if _, _, st := r.con.seek.backfillEntries(rc, sid, tn, entries, 1); !isFaultForTest(st) {
			_, ab, ok := st.Unwrap()
			t.Fatalf("backfillEntries = (ok=%v, abort=%v), want immediate Fault", ok, ab.Err())
		}
	})

	t.Run("insertDLQ/corruptShardStats", func(t *testing.T) {
		store := newStepMapStore()
		const cid, sid = ids.ObjectID(111), logentry.StreamID(111)
		set := newTestSet().add(stepConsumer(cid, sid))
		store.data[string(streamkey.StreamShardStatsKey(sid))] = corrupt
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.kv.WantPoint(streamkey.StreamShardStatsKey(sid))
		loads.kv.WantPoint(streamkey.StreamEndKey(sid))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		r := newStepTestRun(c, loads, t0)
		op := commitrequest.ConsumerInsertDLQ{
			Consumer: cid,
			Stream:   sid,
			Reason:   consumerkey.DeadLetterTerm,
			Event:    logentry.StreamEvent{EventID: stepEventID(1), HasTenant: true, TenantTypeID: 1, Tenant: "tenant-01", Payload: logentry.NewEventBytes([]byte("p"))},
		}
		if _, ab, ok := r.con.dlq.insertDLQ(op).Unwrap(); ok || !ab.IsFault() {
			t.Fatalf("insertDLQ with corrupt StreamShardStatsKey = (ok=%v, abort=%v), want immediate Fault", ok, ab.Err())
		}
	})

	t.Run("insertDLQ/corruptStreamEnd", func(t *testing.T) {
		store := newStepMapStore()
		const cid, sid = ids.ObjectID(112), logentry.StreamID(112)
		set := newTestSet().add(stepConsumer(cid, sid))
		store.data[string(streamkey.StreamShardStatsKey(sid))] = streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: 1})
		store.data[string(streamkey.StreamEndKey(sid))] = corrupt
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.kv.WantPoint(streamkey.StreamShardStatsKey(sid))
		loads.kv.WantPoint(streamkey.StreamEndKey(sid))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		r := newStepTestRun(c, loads, t0)
		op := commitrequest.ConsumerInsertDLQ{
			Consumer: cid,
			Stream:   sid,
			Reason:   consumerkey.DeadLetterTerm,
			Event:    logentry.StreamEvent{EventID: stepEventID(1), HasTenant: true, TenantTypeID: 1, Tenant: "tenant-01", Payload: logentry.NewEventBytes([]byte("p"))},
		}
		if _, ab, ok := r.con.dlq.insertDLQ(op).Unwrap(); ok || !ab.IsFault() {
			t.Fatalf("insertDLQ with corrupt StreamEndKey = (ok=%v, abort=%v), want immediate Fault", ok, ab.Err())
		}
	})
}

func isFaultForTest[T any](s kvstage.Step[T]) bool {
	_, ab, ok := s.Unwrap()
	return !ok && ab.IsFault()
}

func TestPrepareDefersUserErrorBehindEarlierMiss(t *testing.T) {
	store := newStepMapStore()
	const s1, s2 = logentry.StreamID(98), logentry.StreamID(99)
	tn := testStepTenant(1)
	// s1 is cold (will miss); s2 is warm and full (will return BUFFER_FULL).
	store.data[string(streamkey.StreamShardStatsKey(s1))] = streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: 1})
	store.data[string(streamkey.StreamEndKey(s1))] = streamEndValue(0)
	store.data[string(streamkey.StreamShardStatsKey(s2))] = streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: 1, VisibleCount: 1, VisibleBytes: 100})
	store.data[string(streamkey.StreamEndKey(s2))] = streamEndValue(1)
	c := newStepCache(newTestSet())
	loads := newStreamLoads()
	// s1 is cold on its shard/tenant stats (will miss); its scheduled-by-ID
	// key is already preloaded (as initialWants does). s2 is warm and full
	// (will return BUFFER_FULL).
	loads.kv.WantPoint(stepMust(streamkey.StreamSchedByIDKey(s1, tn, stepEventID(1))))
	loads.kv.WantPoint(streamkey.StreamShardStatsKey(s2))
	loads.kv.WantPoint(streamkey.StreamEndKey(s2))
	loads.kv.WantPoint(stepMust(streamkey.StreamTenantStatsKey(s2, tn)))
	if err := c.preload(t.Context(), loads, store.read); err != nil {
		t.Fatal(err)
	}
	ops := []commitrequest.StreamOp{
		commitrequest.StreamCancel{Stream: s1, Tenant: tn, EventID: stepEventID(1), Token: 1, Target: mustReceiptTarget(t, commitrequest.ReceiptObjectStream, "public", "s1")},
		commitrequest.StreamEmit{
			Stream: s2, Name: testTargetIdent("s2"),
			Limits: commitrequest.StreamLimits{MaxSize: opt.Some[uint64](100)},
			Event:  logentry.StreamEvent{EventID: stepEventID(2), HasTenant: true, TenantTypeID: 1, Tenant: "tenant-01", Payload: logentry.NewEventBytes([]byte("too-big"))},
		},
	}
	// First pass: s1 misses, so s2's BUFFER_FULL must be deferred behind s1.
	et := entryTime{stamp: ids.StampOf(t0), date: ids.EpochMicrosOf(t0), monoCheck: clock.MonoFromElapsed(0), monoStart: clock.MonoFromElapsed(0)}
	if run, err := c.prepare(ops, loads, et, ids.EpochMicrosOf(t0), fenceStep{}, outboxStep{next: 1}); err != nil || run != nil {
		t.Fatalf("first prepare = (%v, %v), want (nil, nil)", run, err)
	}
	if err := c.preload(t.Context(), loads, store.read); err != nil {
		t.Fatal(err)
	}
	// Second pass: s1 is now loaded and reports RECEIPT_INVALID before s2.
	_, err := c.prepare(ops, loads, et, ids.EpochMicrosOf(t0), fenceStep{}, outboxStep{next: 1})
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.ReceiptInvalid {
		t.Fatalf("second prepare err = %v, want RECEIPT_INVALID", err)
	}
}

func TestApplyConsumersRingPlanCursorAndIdle(t *testing.T) {
	const cid, sid = ids.ObjectID(90), logentry.StreamID(1)
	c := newStepCache(newTestSet().add(stepConsumer(cid, sid)))
	s := c.cons.sched(cid)
	c.cons.scheds[cid] = s

	apply := func(plan *ringPlan) {
		r := newStepTestRun(c, newStreamLoads(), t0)
		r.con.decider.consList = append(r.con.decider.consList, &runConsumer{
			id: cid,
			delivery: runDeliveryState{
				waitDue:  nil,
				notify:   false,
				skips:    nil,
				released: nil,
				inserted: nil,
				plan:     plan,
				walk:     nil,
			},
		})
		c.applyConsumers(r)
	}

	// Absent cursor leaves s.cursor unchanged; absent idle clears idle state.
	c.cons.setBytes(s, &s.cursor, []byte("keep"))
	s.overflow = true
	c.cons.setIdle(s, opt.Some(idleOrigin{key: []byte("orig"), wrapped: true}))
	apply(&ringPlan{})
	if string(s.cursor) != "keep" {
		t.Fatalf("absent cursor changed s.cursor to %q, want %q", s.cursor, "keep")
	}
	if orig, ok := s.idle.Get(); ok {
		t.Fatalf("absent idle = (%+v, true), want None", orig)
	}
	checkSchedulerBudget(t, &c.cons)

	// Present idle sets both key and wrapped atomically.
	apply(&ringPlan{cursor: opt.Some([]byte("next")), idle: opt.Some(idleOrigin{key: []byte("walk"), wrapped: true})})
	if string(s.cursor) != "next" {
		t.Fatalf("present cursor set s.cursor to %q, want %q", s.cursor, "next")
	}
	if orig, ok := s.idle.Get(); !ok || string(orig.key) != "walk" || !orig.wrapped {
		t.Fatalf("present idle = (%+v, %t), want ({key:%q wrapped:true}, true)", orig, ok, "walk")
	}
	checkSchedulerBudget(t, &c.cons)

	// Present empty cursor clears s.cursor (distinguished from opt.None).
	apply(&ringPlan{cursor: opt.Some([]byte{})})
	if s.cursor != nil {
		t.Fatalf("present empty cursor left s.cursor = %q, want nil", s.cursor)
	}
	checkSchedulerBudget(t, &c.cons)
}

func TestDeliverWalkingEmitsIdlePlan(t *testing.T) {
	store := newStepMapStore()
	const cid, sid = ids.ObjectID(91), logentry.StreamID(1)
	c := newStepCache(newTestSet().add(stepConsumer(cid, sid)))
	s := c.cons.sched(cid)
	s.loaded = true
	s.overflow = true
	c.cons.scheds[cid] = s
	c.cons.maxScan = 0

	loads := newStreamLoads()
	loads.kv.WantPoint(consumerkey.ConsumerShardMetaKey(cid))
	loads.kv.WantLoose(consumerkey.ConsumerWaitDueSpan(cid), 2)
	if err := c.preload(t.Context(), loads, store.read); err != nil {
		t.Fatal(err)
	}
	r := newStepTestRun(c, loads, t0)
	rc, step := r.con.decider.consumerOf(cid, sid)
	found, ab, ok := step.Unwrap()
	if !ok || !found {
		t.Fatalf("consumerOf = (%v, %v, %v), want found", found, ab.Err(), ok)
	}
	if _, ab, ok := r.con.deliver.deliverWalking(rc, 1).Unwrap(); !ok {
		t.Fatalf("deliverWalking abort = %v, want Ready", ab.Err())
	}
	group := consumerkey.ConsumerStateGroupSpan(cid)
	gotIdle, ok := rc.delivery.plan.idle.Get()
	if !ok || !bytes.Equal(gotIdle.key, group.Start) || gotIdle.wrapped {
		t.Fatalf("plan.idle = (%+v, %t), want ({key:%x wrapped:false}, true)", gotIdle, ok, group.Start)
	}
	c.applyConsumers(r)
	applied, ok := s.idle.Get()
	if !ok || !bytes.Equal(applied.key, group.Start) || applied.wrapped {
		t.Fatalf("s.idle after applyConsumers = (%+v, %t), want ({key:%x wrapped:false}, true)", applied, ok, group.Start)
	}
	checkSchedulerBudget(t, &c.cons)
}

func runBackfillUntilReady(t *testing.T, store *stepMapStore, c *streamCache, loads *streamLoads, op commitrequest.ConsumerBackfill) *runCoord {
	t.Helper()
	for range 10 {
		r := newStepTestRun(c, loads, t0)
		_, ab, ok := r.con.seek.backfill(op).Unwrap()
		if ok {
			return r
		}
		if ab.IsFault() {
			t.Fatalf("backfill fault: %v", ab.Err())
		}
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatalf("preload failed: %v", err)
		}
	}
	t.Fatal("backfill did not become ready within 10 preload rounds")
	return nil
}

func hasTablePut(muts []logentry.Mutation, key []byte) bool {
	for _, m := range muts {
		if p, ok := m.(logentry.TablePut); ok && bytes.Equal(p.Key, key) {
			return true
		}
	}
	return false
}

func TestApplyConsumersBackfillCursor(t *testing.T) {
	const cid, sid = ids.ObjectID(92), logentry.StreamID(92)
	tn1, tn2 := testStepTenant(1), testStepTenant(2)
	if bytes.Compare(stepMust(streamkey.StreamEventSpan(sid, tn1.Scope())).Start, stepMust(streamkey.StreamEventSpan(sid, tn2.Scope())).Start) > 0 {
		tn1, tn2 = tn2, tn1
	}
	at := ids.EpochMicrosOf(t0)
	setup := func() (*stepMapStore, *streamCache, *consumerSched, []byte, []byte, []byte) {
		store := newStepMapStore()
		for i, tn := range []keyspace.Tenant{tn1, tn2} {
			seq := ids.StreamSeq(i + 1)
			store.data[string(stepMust(streamkey.StreamTenantStatsKey(sid, tn)))] = streamkey.EncodeStreamTenantStats(streamkey.StreamTenantStats{VisibleCount: 1})
			vk := stepMust(streamkey.StreamByVisibleAtKey(sid, tn, ids.Stamp(at), at, seq))
			store.data[string(vk)] = streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
				StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(i + 1), Size: 4},
				EmittedAt:      at,
				EventID:        stepEventID(byte(i + 1)),
			})
		}
		c := newStepCache(newTestSet().add(stepConsumer(cid, sid)))
		s := c.cons.sched(cid)
		c.cons.scheds[cid] = s
		scope1 := stepMust(streamkey.StreamEventSpan(sid, tn1.Scope()))
		pk1 := stepMust(consumerkey.ConsumerPendingKey(cid, tn1, consumerkey.BandInStream, consumerkey.VisibleQueuePos(consumerkey.ConsumerEvent{Stamp: ids.Stamp(at), VisibleAt: at, Seq: 1}), stepEventID(1)))
		pk2 := stepMust(consumerkey.ConsumerPendingKey(cid, tn2, consumerkey.BandInStream, consumerkey.VisibleQueuePos(consumerkey.ConsumerEvent{Stamp: ids.Stamp(at), VisibleAt: at, Seq: 2}), stepEventID(2)))
		return store, c, s, scope1.End, pk1, pk2
	}
	op := commitrequest.ConsumerBackfill{Consumer: cid, Stream: sid}

	t.Run("persistsCursorWhenStopped", func(t *testing.T) {
		store, c, s, wantPos, pk1, pk2 := setup()
		c.cons.maxScan = 0
		r1 := runBackfillUntilReady(t, store, c, newStreamLoads(), op)
		if !r1.more() {
			t.Fatal("first backfill run reported more=false, want true")
		}
		muts1 := r1.kv.Mutations()
		if !hasTablePut(muts1, pk1) || hasTablePut(muts1, pk2) {
			t.Fatalf("first backfill pending puts = (pk1=%v, pk2=%v), want (true, false)", hasTablePut(muts1, pk1), hasTablePut(muts1, pk2))
		}
		c.applyConsumers(r1)
		if !bytes.Equal(s.backfill, wantPos) {
			t.Fatalf("s.backfill after stopped backfill = %x, want %x", s.backfill, wantPos)
		}
		checkSchedulerBudget(t, &c.cons)

		// Next run resumes from s.backfill and skips tn1 even though pk1 is not stored.
		c.cons.maxScan = 1000
		r2 := runBackfillUntilReady(t, store, c, newStreamLoads(), op)
		muts2 := r2.kv.Mutations()
		if hasTablePut(muts2, pk1) || !hasTablePut(muts2, pk2) {
			t.Fatalf("resumed backfill pending puts = (pk1=%v, pk2=%v), want (false, true)", hasTablePut(muts2, pk1), hasTablePut(muts2, pk2))
		}
	})

	t.Run("clearsCursorWhenFinished", func(t *testing.T) {
		store, c, s, startPos, pk1, pk2 := setup()
		c.cons.setBytes(s, &s.backfill, startPos)
		r := runBackfillUntilReady(t, store, c, newStreamLoads(), op)
		muts := r.kv.Mutations()
		if hasTablePut(muts, pk1) || !hasTablePut(muts, pk2) {
			t.Fatalf("finished backfill pending puts = (pk1=%v, pk2=%v), want (false, true)", hasTablePut(muts, pk1), hasTablePut(muts, pk2))
		}
		if !r.con.decider.consMap[cid].meta.BackfillDone {
			t.Fatal("finished backfill left BackfillDone=false, want true")
		}
		c.applyConsumers(r)
		if s.backfill != nil {
			t.Fatalf("s.backfill after finished backfill = %x, want nil", s.backfill)
		}
		checkSchedulerBudget(t, &c.cons)
	})
}

func TestApplyConsumersConvergeTenantDLQClearsHeldWalk(t *testing.T) {
	store := newStepMapStore()
	const cid, sid = ids.ObjectID(94), logentry.StreamID(94)
	store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{
		BackfillDone: true, ConvergedPerTenantBytes: 100,
	})
	c := newStepCache(newTestSet().add(stepConsumer(cid, sid)))
	s := c.cons.sched(cid)
	c.cons.scheds[cid] = s
	c.cons.setBytes(s, &s.dlqWalk, []byte("cursor"))
	s.dlqWalkLimit = 200

	loads := newStreamLoads()
	loads.kv.WantPoint(consumerkey.ConsumerShardMetaKey(cid))
	if err := c.preload(t.Context(), loads, store.read); err != nil {
		t.Fatal(err)
	}
	r := newStepTestRun(c, loads, t0)
	rc, step := r.con.decider.consumerOf(cid, sid)
	if found, ab, ok := step.Unwrap(); !ok || !found {
		t.Fatalf("consumerOf = (%v, %v, %v), want found", found, ab.Err(), ok)
	}
	if _, ab, ok := r.con.dlq.convergeTenantDLQ(rc, 10).Unwrap(); !ok {
		t.Fatalf("convergeTenantDLQ abort = %v, want Ready", ab.Err())
	}
	c.applyConsumers(r)
	if s.dlqWalk != nil || s.dlqWalkLimit != 0 {
		t.Fatalf("after convergeTenantDLQ with no limit left: (dlqWalk=%q, dlqWalkLimit=%d), want (nil, 0)", s.dlqWalk, s.dlqWalkLimit)
	}
	checkSchedulerBudget(t, &c.cons)
}
