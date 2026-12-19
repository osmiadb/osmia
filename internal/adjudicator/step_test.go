package adjudicator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestStepOutcomesAndAbortInto(t *testing.T) {
	var zero Step[int]
	if v, ab, ok := zero.Unwrap(); ok || ab.IsFault() || ab.Err() != nil || v != 0 {
		t.Fatalf("zero Step[int].Unwrap() = (%v, %v, %v), want (0, miss, false)", v, ab, ok)
	}
	if v, ab, ok := Ready(42).Unwrap(); !ok || ab.IsFault() || v != 42 {
		t.Fatalf("Ready(42).Unwrap() = (%v, %v, %v), want (42, zero, true)", v, ab, ok)
	}
	if v, ab, ok := Missing[string]().Unwrap(); ok || ab.IsFault() || v != "" {
		t.Fatalf("Missing[string]().Unwrap() = (%q, %v, %v), want (\"\", miss, false)", v, ab, ok)
	}
	sentinel := errors.New("corrupt record")
	if v, ab, ok := Fault[int](sentinel).Unwrap(); ok || !ab.IsFault() || !errors.Is(ab.Err(), sentinel) || v != 0 {
		t.Fatalf("Fault(sentinel).Unwrap() = (%v, %v, %v), want (0, sentinel, false)", v, ab, ok)
	}

	_, missAbort, _ := Missing[int]().Unwrap()
	if _, ab, ok := missAbort.Into[string]().Unwrap(); ok || ab.IsFault() {
		t.Fatalf("missAbort.Into[string]() = (%v, %v), want miss", ab, ok)
	}
	_, faultAbort, _ := Fault[int](sentinel).Unwrap()
	if _, ab, ok := faultAbort.Into[string]().Unwrap(); ok || !ab.IsFault() || !errors.Is(ab.Err(), sentinel) {
		t.Fatalf("faultAbort.Into[string]() = (%v, %v), want sentinel", ab, ok)
	}

	defer func() {
		if r := recover(); r == nil {
			t.Fatal("Fault(nil) did not panic")
		}
	}()
	_ = Fault[int](nil)
}

func TestPreloadGatherPreservesFirstFault(t *testing.T) {
	errFirst := errors.New("first")
	errSecond := errors.New("second")

	var readyG PreloadGather
	if v, ab, ok := Gather(&readyG, Ready(7)); !ok || ab.IsFault() || v != 7 {
		t.Fatalf("Gather(Ready(7)) = (%v, %v, %v), want (7, zero, true)", v, ab, ok)
	}
	if _, ab, ok := readyG.Done().Unwrap(); !ok || ab.IsFault() {
		t.Fatalf("readyG.Done() = (%v, %v), want ready", ab, ok)
	}

	var missG PreloadGather
	if _, ab, ok := Gather(&missG, Missing[int]()); ok || ab.IsFault() {
		t.Fatalf("Gather(Missing) = (%v, %v), want miss", ab, ok)
	}
	if _, ab, ok := Gather(&missG, Ready(3)); !ok || ab.IsFault() {
		t.Fatalf("Gather(Ready) after Missing = (%v, %v), want ready", ab, ok)
	}
	if _, ab, ok := missG.Done().Unwrap(); ok || ab.IsFault() {
		t.Fatalf("missG.Done() = (%v, %v), want miss", ab, ok)
	}

	var faultThenMiss PreloadGather
	if _, ab, ok := Gather(&faultThenMiss, Fault[int](errFirst)); ok || !errors.Is(ab.Err(), errFirst) {
		t.Fatalf("Gather(Fault(first)) = (%v, %v), want first", ab, ok)
	}
	Gather(&faultThenMiss, Missing[int]())
	Gather(&faultThenMiss, Fault[int](errSecond))
	if _, ab, ok := faultThenMiss.Done().Unwrap(); ok || !errors.Is(ab.Err(), errFirst) {
		t.Fatalf("faultThenMiss.Done() = (%v, %v), want first", ab, ok)
	}

	var missThenFault PreloadGather
	Gather(&missThenFault, Missing[int]())
	if _, ab, ok := Gather(&missThenFault, Fault[int](errFirst)); ok || !errors.Is(ab.Err(), errFirst) {
		t.Fatalf("Gather(Fault(first)) after Missing = (%v, %v), want first", ab, ok)
	}
	if _, ab, ok := missThenFault.Done().Unwrap(); ok || !errors.Is(ab.Err(), errFirst) {
		t.Fatalf("missThenFault.Done() = (%v, %v), want first", ab, ok)
	}
}

func TestStepAndPreloadGatherZeroAllocs(t *testing.T) {
	sentinel := errors.New("decode failure")
	var sinkInt int
	var sinkErr error
	var sinkOK bool

	checkZero := func(name string, fn func()) {
		t.Helper()
		if n := testing.AllocsPerRun(100, fn); n != 0 {
			t.Fatalf("%s allocated %v times per run, want 0", name, n)
		}
	}

	checkZero("Ready+Unwrap", func() {
		v, ab, ok := Ready(99).Unwrap()
		sinkInt, sinkErr, sinkOK = v, ab.Err(), ok
	})
	checkZero("Missing+Into+Unwrap", func() {
		_, ab, ok := Missing[int]().Unwrap()
		_, ab2, ok2 := ab.Into[string]().Unwrap()
		sinkErr, sinkOK = ab2.Err(), ok || ok2
	})
	checkZero("Fault+Into+Unwrap", func() {
		_, ab, ok := Fault[int](sentinel).Unwrap()
		_, ab2, ok2 := ab.Into[string]().Unwrap()
		sinkErr, sinkOK = ab2.Err(), ok || ok2
	})
	checkZero("PreloadGather ready", func() {
		var g PreloadGather
		v1, _, ok1 := Gather(&g, Ready(11))
		v2, _, ok2 := Gather(&g, Ready(22))
		_, ab, ok3 := g.Done().Unwrap()
		sinkInt, sinkErr, sinkOK = v1+v2, ab.Err(), ok1 && ok2 && ok3
	})
	checkZero("PreloadGather miss", func() {
		var g PreloadGather
		_, _, ok1 := Gather(&g, Missing[int]())
		v2, _, ok2 := Gather(&g, Ready(5))
		_, ab, ok3 := g.Done().Unwrap()
		sinkInt, sinkErr, sinkOK = v2, ab.Err(), ok1 && ok2 && ok3
	})
	checkZero("PreloadGather fault", func() {
		var g PreloadGather
		_, _, ok1 := Gather(&g, Missing[int]())
		_, _, ok2 := Gather(&g, Fault[int](sentinel))
		_, ab, ok3 := g.Done().Unwrap()
		sinkErr, sinkOK = ab.Err(), ok1 && ok2 && ok3
	})
	_ = sinkInt
	_ = sinkErr
	_ = sinkOK
}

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
	c := newStreamCache(1, 1<<20)
	c.cons.scheds = map[ids.ObjectID]*consumerSched{}
	c.cons.adopt(set)
	c.cons.maxShardInflight = 100
	c.cons.maxVisits = 100
	c.cons.maxScan = 1000
	c.outbox = outboxConfig{
		shardID: "shard-a",
		epoch:   func() ids.ShardMapEpoch { return 1 },
		limits:  commitrequest.OutboxLimits{Group: 1 << 20, Sender: 1 << 20, Global: 1 << 20},
	}
	return &c
}

func newStepTestRun(c *streamCache, loads *streamLoads, now time.Time) *streamRun {
	r, ok := c.newRun(loads, now)
	if !ok {
		panic("unexpected missing ConsumerSet in step test")
	}
	return r
}

func assertOneRound(t *testing.T, store *stepMapStore, c *streamCache, loads *streamLoads, attempt func(r *streamRun) Step[struct{}]) {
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
		t.Fatalf("second attempt after 1 preload round = (ok=%v, abort=%v), want ready (remaining wants=%d)", ok, ab.Err(), len(loads.wants))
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
				Name:   fmt.Sprintf("s%d", i),
				Event:  logentry.StreamEvent{EventID: stepEventID(byte(i + 1)), Payload: []byte("p")},
			}
		}
		c := newStepCache(newTestSet())
		loads := newStreamLoads()
		if run, err := c.prepare(ops, loads, t0, fenceStep{}, outboxStep{next: 1}); err != nil || run != nil {
			t.Fatalf("first prepare = (%v, %v), want (nil, nil)", run, err)
		}
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		if store.rounds != 1 {
			t.Fatalf("prepare preload opened %d rounds, want 1", store.rounds)
		}
		if run, err := c.prepare(ops, loads, t0, fenceStep{}, outboxStep{next: 1}); err != nil || run == nil {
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
			dueKey := stepMust(consumerkey.ConsumerStateDueKey(cid, tn, consumerkey.BandInStream, consumerkey.StateDelivering, ids.EpochMicrosOf(t0.Add(time.Second)), uint64(i+1)))
			store.data[string(dueKey)] = consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: stepEventID(byte(i + 1)), Pos: uint64(i)})
		}
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.wantPoint(consumerkey.ConsumerShardMetaKey(cid))
		group := consumerkey.ConsumerStateGroupSpan(cid)
		loads.wantLoose(group, walkWindow)
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *streamRun) Step[struct{}] {
			rc, step := r.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			return r.walkConsumer(rc)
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
			store.data[string(pkey)] = consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: uint64(i), Size: 4}, Seq: uint64(i + 1)}})
			tenants[i] = stepTenant{part: string(part), tenant: tn, stats: st}
		}
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.wantPoint(consumerkey.ConsumerShardMetaKey(cid))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *streamRun) Step[struct{}] {
			rc, step := r.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			return r.prefetchTenants(rc, tenants)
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
			store.data[string(pkey)] = consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: uint64(i), Size: 4}, Seq: uint64(i + 1)}})
			visits[i] = visit{part: string(part), st: &schedTenant{part: string(part), lag: true}}
		}
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.wantPoint(consumerkey.ConsumerShardMetaKey(cid))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *streamRun) Step[struct{}] {
			rc, step := r.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			return r.prefetchVisits(rc, visits)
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
				Event: consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: uint64(i), Size: 4}, Seq: uint64(i + 1)},
				State: consumerkey.StateDelivering, DueAt: due, DeliverCount: 1,
			}
			store.data[string(stepMust(consumerkey.ConsumerActiveKey(cid, tn, consumerkey.BandInStream, id)))] = consumerkey.EncodeConsumerInflight(inf)
			timers[i] = &timer{id: id, part: string(part), band: consumerkey.BandInStream, due: due, seq: uint64(i + 1), index: -1}
		}
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.wantPoint(consumerkey.ConsumerShardMetaKey(cid))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		c.cons.sched(cid).expired = timers
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *streamRun) Step[struct{}] {
			rc, step := r.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			return r.expireDeliveries(rc, batchN)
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
				Event:  consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: uint64(i), Size: 4}, Seq: uint64(i + 1)},
				Reason: consumerkey.DeadLetterTerm,
			}
			store.data[string(stepMust(consumerkey.ConsumerDLQKey(cid, tn, deadAt, id)))] = consumerkey.EncodeConsumerDeadLetter(d)
			store.data[string(stepMust(consumerkey.ConsumerHeldPosKey(cid, tn, consumerkey.HeldByDLQ, uint64(i))))] = consumerkey.EncodeConsumerHeldCount(1)
			items[i] = commitrequest.DeadLetter{DeadLetteredAt: deadAt, EventID: id}
		}
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.wantPoint(consumerkey.ConsumerShardMetaKey(cid))
		loads.wantPoint(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		var loadedKVs []commitrequest.KeyValue
		assertOneRound(t, store, c, loads, func(r *streamRun) Step[struct{}] {
			rc, step := r.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			ct, ab, ok := r.ctenant(rc, tn).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			kvs, ab, ok := r.deadLetters(rc, ct, items).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			loadedKVs = kvs
			return Ready(struct{}{})
		})
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *streamRun) Step[struct{}] {
			rc, step := r.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			ct, ab, ok := r.ctenant(rc, tn).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			return r.prefetchHolds(rc, ct, loadedKVs, true)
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
		assertOneRound(t, store, c, loads, func(r *streamRun) Step[struct{}] {
			return r.eachFenced(tn, func(*runConsumer, *runCTenant) Step[struct{}] { return Ready(struct{}{}) })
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
			dueKey := stepMust(consumerkey.ConsumerStateDueKey(cid, tn, consumerkey.BandInStream, consumerkey.StateDelivering, due, uint64(i+1)))
			store2.data[string(dueKey)] = consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: id, Pos: uint64(i)})
			inf := consumerkey.ConsumerInflight{
				Event: consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: uint64(i), Size: 4}, Seq: uint64(i + 1)},
				State: consumerkey.StateDelivering, DueAt: due, DeliverCount: 1,
			}
			store2.data[string(stepMust(consumerkey.ConsumerActiveKey(cid, tn, consumerkey.BandInStream, id)))] = consumerkey.EncodeConsumerInflight(inf)
		}
		c2 := newStepCache(set2)
		loads2 := newStreamLoads()
		loads2.wantPoint(consumerkey.ConsumerShardMetaKey(cid))
		loads2.wantPoint(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))
		stateSpan := stepMust(consumerkey.ConsumerStateDueStateSpan(cid, tn, consumerkey.BandInStream, consumerkey.StateDelivering))
		loads2.wantWindow(stateSpan, batchN+1)
		if err := c2.preload(t.Context(), loads2, store2.read); err != nil {
			t.Fatal(err)
		}
		store2.rounds = 0
		assertOneRound(t, store2, c2, loads2, func(r *streamRun) Step[struct{}] {
			rc, step := r.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			ct, ab, ok := r.ctenant(rc, tn).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			return r.giveBack(rc, ct, consumerkey.BandInStream)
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
			SeekEpoch: 1, SeekBackfill: opt.Some(consumerkey.ConsumerSeekBackfill{At: at - 1, Until: at + 100}),
		})
		store.data[string(stepMust(streamkey.StreamTenantStatsKey(sid, tn)))] = streamkey.EncodeStreamTenantStats(streamkey.StreamTenantStats{VisibleCount: batchN})
		for i := range batchN {
			seq := uint64(i + 1)
			vk := stepMust(streamkey.StreamByVisibleAtKey(sid, tn, at, seq))
			vv := streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
				StreamEventRef: streamkey.StreamEventRef{Pos: uint64(i), Size: 4}, EmittedAt: at, EventID: stepEventID(byte(seq)),
			})
			store.data[string(vk)] = vv
		}
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.wantPoint(consumerkey.ConsumerShardMetaKey(cid))
		loads.wantPoint(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))
		loads.wantPoint(stepMust(streamkey.StreamTenantStatsKey(sid, tn)))
		loads.wantWindow(stepMust(streamkey.StreamByVisibleAtSpan(sid, tn)), streamWindow)
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *streamRun) Step[struct{}] {
			rc, step := r.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			ct, ab, ok := r.ctenant(rc, tn).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			_, ab, ok = r.seekFill(rc, ct, batchN).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			return Ready(struct{}{})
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
		loads.wantPoint(consumerkey.ConsumerShardMetaKey(cid))
		loads.wantLoose(consumerkey.ConsumerDLQAgeSpan(cid), walkWindow)
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *streamRun) Step[struct{}] {
			rc, step := r.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			return r.convergeTenantDLQ(rc, batchN)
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
				Pos:           outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: uint64(i + 1)},
				Event: logentry.StreamEvent{
					EventID: stepEventID(byte(i + 1)), EmittedAt: int64(emitAt),
					HasTenant: true, TenantTypeID: 1, Tenant: "tenant-02", Payload: []byte("p"),
				},
			}
		}
		op := commitrequest.OutboxDeliver{
			Group:  outboxkey.OutboxGroup{Src: src, Dst: dst, Target: sid},
			Name:   "s",
			Events: events,
		}
		c := newStepCache(newTestSet())
		loads := newStreamLoads()
		loads.wantPoint(streamkey.StreamShardStatsKey(sid))
		loads.wantPoint(streamkey.StreamEndKey(sid))
		loads.wantPoint(stepMust(streamkey.StreamTenantStatsKey(sid, dst)))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *streamRun) Step[struct{}] {
			return r.outboxDeliver(op)
		})
	})

	t.Run("outboxAck", func(t *testing.T) {
		store := newStepMapStore()
		src, dst := testStepTenant(1), testStepTenant(2)
		grp := outboxkey.OutboxGroup{Src: src, Dst: dst, Target: 61}
		hour, _ := outboxkey.OutboxHour(ids.EpochMicrosOf(t0))
		store.data[string(stepMust(outboxkey.OutboxGroupKey(grp)))] = stepMust(outboxkey.EncodeOutboxGroupMeta(outboxkey.OutboxGroupMeta{
			PendingCount: batchN, PendingBytes: batchN * 10, OldestEmittedAtMicros: ids.EpochMicrosOf(t0), TargetKind: outboxkey.OutboxTargetStream,
		}))
		store.data[string(stepMust(outboxkey.OutboxSenderStatsKey(src)))] = outboxkey.EncodeOutboxStats(outboxkey.OutboxStats{Count: batchN, Bytes: batchN * 10})
		store.data[string(outboxkey.OutboxShardStatsKey())] = outboxkey.EncodeOutboxStats(outboxkey.OutboxStats{Count: batchN, Bytes: batchN * 10})
		store.data[string(stepMust(outboxkey.OutboxSenderHourKey(src, hour)))] = outboxkey.EncodeOutboxCount(batchN)
		store.data[string(outboxkey.OutboxHourRefKey(hour))] = outboxkey.EncodeOutboxCount(batchN)
		evs := make([]commitrequest.OutboxAckEvent, batchN)
		for i := range batchN {
			pos := outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: uint64(i + 1)}
			id := stepEventID(byte(i + 1))
			store.data[string(stepMust(outboxkey.OutboxEntryKey(grp, pos)))] = outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{
				EmitHour: hour, EmittedAtMicros: ids.EpochMicrosOf(t0), EventID: id, RetainedSize: 10,
			})
			evs[i] = commitrequest.OutboxAckEvent{Pos: pos, EventID: id, Stored: true}
		}
		c := newStepCache(newTestSet())
		loads := newStreamLoads()
		loads.wantPoint(stepMust(outboxkey.OutboxSenderStatsKey(src)))
		loads.wantPoint(outboxkey.OutboxShardStatsKey())
		loads.wantPoint(stepMust(outboxkey.OutboxSenderHourKey(src, hour)))
		loads.wantPoint(outboxkey.OutboxHourRefKey(hour))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *streamRun) Step[struct{}] {
			return r.outboxAck(commitrequest.OutboxAck{Group: grp, Events: evs})
		})
	})

	t.Run("outboxRetireDedup", func(t *testing.T) {
		store := newStepMapStore()
		dst := testStepTenant(2)
		eventIDs := make([][16]byte, batchN)
		for i := range batchN {
			id := stepEventID(byte(i + 1))
			eventIDs[i] = id
			store.data[string(stepMust(outboxkey.InboxDedupEventKey(dst, id)))] = outboxkey.EncodeDedupCommittedAt(ids.EpochMicrosOf(t0))
		}
		c := newStepCache(newTestSet())
		loads := newStreamLoads()
		assertOneRound(t, store, c, loads, func(r *streamRun) Step[struct{}] {
			return r.outboxRetireDedup(commitrequest.OutboxRetireDedup{Dst: dst, EventIDs: eventIDs})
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
			vk := stepMust(streamkey.StreamByVisibleAtKey(sid, tn, at, seq))
			vv := streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
				StreamEventRef: streamkey.StreamEventRef{Pos: uint64(i), Size: 4}, EmittedAt: at, EventID: stepEventID(byte(seq)),
			})
			entries[i] = commitrequest.KeyValue{Key: vk, Value: vv}
		}
		store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{})
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.wantPoint(consumerkey.ConsumerShardMetaKey(cid))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *streamRun) Step[struct{}] {
			rc, step := r.consumerOf(cid, sid)
			found, ab, ok := step.Unwrap()
			if !ok || !found {
				return ab.Into[struct{}]()
			}
			rt := &runTenant{tenant: tn}
			_, _, st := r.backfillEntries(rc, r.stream(sid), rt, entries, batchN)
			return st
		})
	})

	t.Run("sweepPartial", func(t *testing.T) {
		store := newStepMapStore()
		hour := uint64(10)
		oldest := ids.EpochMicros(int64(hour) * outboxkey.MicrosPerHour)
		for i := range batchN {
			grp := outboxkey.OutboxGroup{Src: testStepTenant(i), Dst: testStepTenant(100), Target: 80}
			store.data[string(stepMust(outboxkey.OutboxGroupAgeKey(oldest, grp)))] = nil
			pos := outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: uint64(i + 1)}
			store.data[string(stepMust(outboxkey.OutboxEntryKey(grp, pos)))] = outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{
				EmitHour: hour, EmittedAtMicros: oldest, EventID: stepEventID(byte(i + 1)), RetainedSize: 10,
			})
		}
		c := newStepCache(newTestSet())
		loads := newStreamLoads()
		end := ids.EpochMicros(int64(hour+1) * outboxkey.MicrosPerHour)
		loads.wantLoose(keyspace.Span{Start: outboxkey.OutboxGroupAgeSpan().Start, End: outboxkey.OutboxGroupAgeFrom(end)}, streamWindow)
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		store.rounds = 0
		assertOneRound(t, store, c, loads, func(r *streamRun) Step[struct{}] {
			_, ab, ok := r.sweepPartial(hour, 10).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			return Ready(struct{}{})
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
		loads.wantPoint(streamkey.StreamShardStatsKey(sid))
		loads.wantPoint(streamkey.StreamEndKey(sid))
		loads.wantPoint(stepMust(streamkey.StreamTenantStatsKey(sid, dst)))
		loads.wantPoint(stepMust(outboxkey.InboxDedupEventKey(dst, badID)))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		emitAt := ids.EpochMicrosOf(t0.Add(-time.Second))
		r := newStepTestRun(c, loads, t0)
		_, ab, ok := r.outboxDeliver(commitrequest.OutboxDeliver{
			Group: outboxkey.OutboxGroup{Src: src, Dst: dst, Target: sid},
			Name:  "s",
			Events: []commitrequest.OutboxDeliverEvent{
				{OriginShardID: "s1", Pos: outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1}, Event: logentry.StreamEvent{EventID: badID, EmittedAt: int64(emitAt), HasTenant: true, TenantTypeID: 1, Tenant: "tenant-02"}},
				{OriginShardID: "s1", Pos: outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 2}, Event: logentry.StreamEvent{EventID: coldID, EmittedAt: int64(emitAt), HasTenant: true, TenantTypeID: 1, Tenant: "tenant-02"}},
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
		loads.wantPoint(stepMust(outboxkey.OutboxGroupKey(grp)))
		loads.wantPoint(stepMust(outboxkey.OutboxEntryKey(grp, pos1)))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		r := newStepTestRun(c, loads, t0)
		_, ab, ok := r.outboxAck(commitrequest.OutboxAck{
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
			dueKey := stepMust(consumerkey.ConsumerStateDueKey(cid, tn, consumerkey.BandInStream, consumerkey.StateDelivering, due, uint64(i+1)))
			store.data[string(dueKey)] = consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: id, Pos: uint64(i)})
		}
		store.data[string(stepMust(consumerkey.ConsumerActiveKey(cid, tn, consumerkey.BandInStream, stepEventID(1))))] = corrupt
		c := newStepCache(set)
		loads := newStreamLoads()
		loads.wantPoint(consumerkey.ConsumerShardMetaKey(cid))
		loads.wantPoint(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))
		loads.wantWindow(stepMust(consumerkey.ConsumerStateDueStateSpan(cid, tn, consumerkey.BandInStream, consumerkey.StateDelivering)), 3)
		loads.wantPoint(stepMust(consumerkey.ConsumerActiveKey(cid, tn, consumerkey.BandInStream, stepEventID(1))))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		r := newStepTestRun(c, loads, t0)
		rc, step := r.consumerOf(cid, sid)
		if found, ab, ok := step.Unwrap(); !ok || !found {
			t.Fatalf("consumerOf = (%v, %v, %v)", found, ab.Err(), ok)
		}
		ct, ab, ok := r.ctenant(rc, tn).Unwrap()
		if !ok {
			t.Fatalf("ctenant = %v", ab.Err())
		}
		if _, ab, ok := r.giveBack(rc, ct, consumerkey.BandInStream).Unwrap(); ok || !ab.IsFault() {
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
		loads.wantPoint(consumerkey.ConsumerShardMetaKey(cid))
		loads.wantLoose(consumerkey.ConsumerDLQAgeSpan(cid), walkWindow)
		loads.wantPoint(stepMust(consumerkey.ConsumerTenantStatsKey(cid, t0tn)))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		r := newStepTestRun(c, loads, t0)
		rc, step := r.consumerOf(cid, sid)
		if found, ab, ok := step.Unwrap(); !ok || !found {
			t.Fatalf("consumerOf = (%v, %v, %v)", found, ab.Err(), ok)
		}
		if _, ab, ok := r.convergeTenantDLQ(rc, 2).Unwrap(); ok || !ab.IsFault() {
			t.Fatalf("convergeTenantDLQ = (ok=%v, abort=%v), want immediate Fault", ok, ab.Err())
		}
	})

	t.Run("prepare multi-op", func(t *testing.T) {
		store := newStepMapStore()
		const s1, s2 = logentry.StreamID(94), logentry.StreamID(95)
		store.data[string(streamkey.StreamShardStatsKey(s1))] = corrupt
		c := newStepCache(newTestSet())
		loads := newStreamLoads()
		loads.wantPoint(streamkey.StreamShardStatsKey(s1))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		ops := []commitrequest.StreamOp{
			commitrequest.StreamEmit{Stream: s1, Name: "s1", Event: logentry.StreamEvent{EventID: stepEventID(1)}},
			commitrequest.StreamEmit{Stream: s2, Name: "s2", Event: logentry.StreamEvent{EventID: stepEventID(2)}},
		}
		if run, err := c.prepare(ops, loads, t0, fenceStep{}, outboxStep{next: 1}); run != nil || err == nil {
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
		loads.wantPoint(consumerkey.ConsumerShardMetaKey(cid))
		loads.wantPoint(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		r := newStepTestRun(c, loads, t0)
		rc, step := r.consumerOf(cid, sid)
		if found, ab, ok := step.Unwrap(); !ok || !found {
			t.Fatalf("consumerOf = (%v, %v, %v)", found, ab.Err(), ok)
		}
		ct, ab, ok := r.ctenant(rc, tn).Unwrap()
		if !ok {
			t.Fatalf("ctenant = %v", ab.Err())
		}
		kvs := []commitrequest.KeyValue{{Key: []byte("k"), Value: corrupt}}
		if _, ab, ok := r.prefetchHolds(rc, ct, kvs, true).Unwrap(); ok || !ab.IsFault() {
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
		loads.wantPoint(consumerkey.ConsumerShardMetaKey(cid))
		if err := c.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
		r := newStepTestRun(c, loads, t0)
		rc, step := r.consumerOf(cid, sid)
		if found, ab, ok := step.Unwrap(); !ok || !found {
			t.Fatalf("consumerOf = (%v, %v, %v)", found, ab.Err(), ok)
		}
		vk := stepMust(streamkey.StreamByVisibleAtKey(sid, tn, ids.EpochMicrosOf(t0), 1))
		entries := []commitrequest.KeyValue{{Key: vk, Value: corrupt}}
		if _, _, st := r.backfillEntries(rc, r.stream(sid), &runTenant{tenant: tn}, entries, 1); !st.isFaultForTest() {
			_, ab, ok := st.Unwrap()
			t.Fatalf("backfillEntries = (ok=%v, abort=%v), want immediate Fault", ok, ab.Err())
		}
	})
}

func (s Step[T]) isFaultForTest() bool {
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
	loads.wantPoint(stepMust(streamkey.StreamSchedByIDKey(s1, tn, stepEventID(1))))
	loads.wantPoint(streamkey.StreamShardStatsKey(s2))
	loads.wantPoint(streamkey.StreamEndKey(s2))
	loads.wantPoint(stepMust(streamkey.StreamTenantStatsKey(s2, tn)))
	if err := c.preload(t.Context(), loads, store.read); err != nil {
		t.Fatal(err)
	}
	ops := []commitrequest.StreamOp{
		commitrequest.StreamCancel{Stream: s1, Tenant: tn, EventID: stepEventID(1), Token: 1},
		commitrequest.StreamEmit{
			Stream: s2, Name: "s2",
			Limits: commitrequest.StreamLimits{MaxSize: opt.Some[uint64](100)},
			Event:  logentry.StreamEvent{EventID: stepEventID(2), HasTenant: true, TenantTypeID: 1, Tenant: "tenant-01", Payload: []byte("too-big")},
		},
	}
	// First pass: s1 misses, so s2's BUFFER_FULL must be deferred behind s1.
	if run, err := c.prepare(ops, loads, t0, fenceStep{}, outboxStep{next: 1}); err != nil || run != nil {
		t.Fatalf("first prepare = (%v, %v), want (nil, nil)", run, err)
	}
	if err := c.preload(t.Context(), loads, store.read); err != nil {
		t.Fatal(err)
	}
	// Second pass: s1 is now loaded and reports RECEIPT_INVALID before s2.
	_, err := c.prepare(ops, loads, t0, fenceStep{}, outboxStep{next: 1})
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.ReceiptInvalid {
		t.Fatalf("second prepare err = %v, want RECEIPT_INVALID", err)
	}
}
