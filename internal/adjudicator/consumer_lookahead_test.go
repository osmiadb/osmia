package adjudicator

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type pointCountRead struct {
	commitrequest.StateRead
	gets *int
}

func (r pointCountRead) Get(key []byte) (opt.Val[[]byte], error) {
	*r.gets++
	return r.StateRead.Get(key)
}

func countPointReads(e *consumerEnv, fn func()) int {
	prev := e.a.readState
	gets := 0
	e.a.readState = func(ctx context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
		r, err := prev(ctx, from)
		if err != nil {
			return nil, err
		}
		return pointCountRead{StateRead: r, gets: &gets}, nil
	}
	defer func() { e.a.readState = prev }()
	fn()
	return gets
}

func newConsumerEnvWithCache(set *testSet, cacheBytes int64) *consumerEnv {
	e := &consumerEnv{streamEnv: &streamEnv{j: newJournal(0), clk: &streamClock{now: t0}}, set: set, ready: map[ids.ObjectID]int{}}
	e.cs = newChunkStore(e.j)
	e.a = Start(Config{
		Journal: e.j, Clock: e.clk, ReadChunk: e.cs.read, ReadState: e.cs.readState,
		Consumers: opt.Some(ConsumersConfig{
			Source:  func(context.Context, logentry.LSN) (ConsumerSet, error) { return e.set, nil },
			Ready:   func([]ids.ObjectID) {},
			NextDue: func(commitrequest.NextDue) {},
		}),
		MaxStreamCacheBytes: cacheBytes,
		DeletableUpTo:       func() ids.EpochMicros { return ids.EpochMicrosOf(e.clk.WallNow().Time()) },
	})
	return e
}

func emitPrefixedKeys(t *testing.T, e *consumerEnv, c Consumer, tenant, prefix string, n int) {
	t.Helper()
	for i := 0; i < n; i += 50 {
		ops := make([]commitrequest.StreamOp, 0, min(50, n-i))
		for j := i; j < min(i+50, n); j++ {
			ops = append(ops, e.event(c.Stream, tenant, fmt.Sprintf("%s%d", prefix, j)))
		}
		e.mustCommit(t, ops...)
	}
}

func corruptPendingValue(t *testing.T, e *consumerEnv, c Consumer, tenant, orderingKey string) {
	t.Helper()
	span, err := consumerkey.ConsumerPendingSpan(c.ID, keyspace.ForTenant(testTenantType, tenant), consumerkey.BandInStream)
	if err != nil {
		t.Fatal(err)
	}
	e.cs.mu.Lock()
	e.cs.applyLocked()
	lo, _ := slices.BinarySearch(e.cs.keys, string(span.Start))
	hi, _ := slices.BinarySearch(e.cs.keys, string(span.End))
	found := false
	for _, k := range e.cs.keys[lo:hi] {
		p, decErr := consumerkey.DecodeConsumerPending(e.cs.chunks[k])
		if decErr != nil {
			continue
		}
		if key, ok := p.Event.OrderingKey.Get(); ok && key == orderingKey {
			e.cs.chunks[k] = []byte{0xff}
			found = true
			break
		}
	}
	e.cs.mu.Unlock()
	if !found {
		t.Fatalf("pending event with ordering key %q not found", orderingKey)
	}
	e.a.streams.cache.Reset(e.j.last)
}

func setupWarmBacklogEnv(t *testing.T, maxInflight int, backlog int) (*consumerEnv, Consumer) {
	t.Helper()
	c := testConsumer(1, 1)
	c.MaxInflight = uint64(maxInflight)
	c.MaxInflightPerTenant = uint64(maxInflight)
	e := newConsumerEnvWithCache(newTestSet().add(c), maxStreamCacheBytes)
	e.mustCommit(t, e.event(c.Stream, "t1", "held"))
	if ds := e.deliver(t, c, 1); len(ds) != 1 {
		t.Fatalf("deliver held returned %d deliveries, want 1", len(ds))
	}
	if ds := e.deliver(t, c, 1); len(ds) != 0 {
		t.Fatalf("warmup deliver returned %d deliveries, want 0", len(ds))
	}
	emitPrefixedKeys(t, e, c, "t1", "k", backlog)
	return e, c
}

func TestWorkLookaheadDistinctKeys(t *testing.T) {
	setup := func(t *testing.T, n int) (*consumerEnv, Consumer) {
		t.Helper()
		c := testConsumer(1, 1)
		c.MaxInflight = 300
		c.MaxInflightPerTenant = 300
		e := newConsumerEnvWithCache(newTestSet().add(c), maxStreamCacheBytes)
		e.mustCommit(t, e.event(c.Stream, "t1", "held"))
		if ds := e.deliver(t, c, 1); len(ds) != 1 {
			t.Fatalf("deliver held returned %d deliveries, want 1", len(ds))
		}
		emitPrefixedKeys(t, e, c, "t1", "k", n)
		return e, c
	}

	workmeter.Check(t, "distinct-key decisions", workmeter.Sizes{Small: 10, Large: 100}, workmeter.Flat{Slack: 4}, func(n int) uint64 {
		e, c := setup(t, n)
		ans, decisions := countDecisions(e, t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: n})
		if len(ans.Deliveries) != n {
			t.Fatalf("n=%d: delivered %d events, want %d", n, len(ans.Deliveries), n)
		}
		return uint64(decisions)
	})

	e, c := setup(t, 250)
	ans, decisions := countDecisions(e, t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 250})
	if len(ans.Deliveries) != 250 {
		t.Fatalf("n=250: delivered %d events, want 250", len(ans.Deliveries))
	}
	t.Logf("n=250: decisions=%d", decisions)
	if decisions > 10 {
		t.Fatalf("n=250: decisions=%d, want <= 10", decisions)
	}
}

func TestWorkLookaheadBothBands(t *testing.T) {
	workmeter.Check(t, "both-band decisions", workmeter.Sizes{Small: 50, Large: 100}, workmeter.Flat{Slack: 4}, func(n int) uint64 {
		c := testConsumer(1, 1)
		c.MaxDeliver = 1
		c.MaxInflight = 250
		c.MaxInflightPerTenant = 250
		e := newConsumerEnvWithCache(newTestSet().add(c), maxStreamCacheBytes)

		emitPrefixedKeys(t, e, c, "t1", "r-", n)
		ds := e.deliver(t, c, n)
		if len(ds) != n {
			t.Fatalf("n=%d: initial deliver returned %d events, want %d", n, len(ds), n)
		}
		e.settleAll(t, c, commitrequest.SettleTerm, ds...)
		e.clk.add(time.Hour)
		e.mustCommit(t, commitrequest.StreamExpire{Stream: c.Stream, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
		e.mustCommit(t, e.redriveOf(t, c, ds...))
		emitPrefixedKeys(t, e, c, "t1", "s-", n)

		ans, decisions := countDecisions(e, t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 2 * n})
		if len(ans.Deliveries) != 2*n {
			t.Fatalf("n=%d: delivered %d events, want %d", n, len(ans.Deliveries), 2*n)
		}
		return uint64(decisions)
	})
}

func TestWorkLookaheadWarmBacklog(t *testing.T) {
	workmeter.Check(t, "warm backlog point reads", workmeter.Sizes{Small: 1000, Large: 10000}, workmeter.Flat{Slack: 0}, func(n int) uint64 {
		e, c := setupWarmBacklogEnv(t, 250, n)
		var ans Answer
		reads := countPointReads(e, func() {
			ans = e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
		})
		if len(ans.Deliveries) != 1 {
			t.Fatalf("n=%d: delivered %d events, want 1", n, len(ans.Deliveries))
		}
		if reads != 5 {
			t.Fatalf("n=%d: point reads=%d, want 5", n, reads)
		}
		return uint64(reads)
	})
}

func TestWorkLookaheadStaysUnderTheScanWindow(t *testing.T) {
	workmeter.Check(t, "scan window point reads", workmeter.Sizes{Small: 700, Large: 1000}, workmeter.Flat{Slack: 0}, func(n int) uint64 {
		e, c := setupWarmBacklogEnv(t, 300, n)
		var ans Answer
		var decisions int
		reads := countPointReads(e, func() {
			ans, decisions = countDecisions(e, t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 150})
		})
		if len(ans.Deliveries) != 150 {
			t.Fatalf("n=%d: delivered %d events, want 150", n, len(ans.Deliveries))
		}
		t.Logf("backlog=%d: point reads=%d decisions=%d", n, reads, decisions)
		if reads == 0 || reads > 388 {
			t.Fatalf("n=%d: point reads=%d, want in (0, 388]", n, reads)
		}
		return uint64(reads)
	})
}

func TestWorkLookaheadManyTenants(t *testing.T) {
	workmeter.Check(t, "many tenants point reads", workmeter.Sizes{Small: 30, Large: 300}, workmeter.Flat{Slack: 0}, func(n int) uint64 {
		const tenants = 10
		c := testConsumer(1, 1)
		c.MaxInflight = 1000
		c.MaxInflightPerTenant = 100
		e := newConsumerEnvWithCache(newTestSet().add(c), maxStreamCacheBytes)
		for i := range tenants {
			tenant := fmt.Sprintf("t%d", i)
			e.mustCommit(t, e.event(c.Stream, tenant, "held"))
		}
		if ds := e.deliver(t, c, tenants); len(ds) != tenants {
			t.Fatalf("deliver held returned %d deliveries, want %d", len(ds), tenants)
		}
		for i := range tenants {
			emitPrefixedKeys(t, e, c, fmt.Sprintf("t%d", i), "k", n)
		}
		var ans Answer
		reads := countPointReads(e, func() {
			ans = e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: tenants})
		})
		if len(ans.Deliveries) != tenants {
			t.Fatalf("n=%d: delivered %d events, want %d", n, len(ans.Deliveries), tenants)
		}
		if reads == 0 || reads > 50 {
			t.Fatalf("n=%d: point reads=%d, want in (0, 50]", n, reads)
		}
		return uint64(reads)
	})
}

func TestWorkLookaheadSmallCache(t *testing.T) {
	c := testConsumer(1, 1)
	c.MaxInflight = 1000
	c.MaxInflightPerTenant = 1000
	e := newConsumerEnvWithCache(newTestSet().add(c), 64<<10)
	e.mustCommit(t, e.event(c.Stream, "t1", "held"))
	if ds := e.deliver(t, c, 1); len(ds) != 1 {
		t.Fatalf("deliver held returned %d deliveries, want 1", len(ds))
	}
	emitPrefixedKeys(t, e, c, "t1", "k", 600)

	delivered := 0
	reads := countPointReads(e, func() {
		for range 20 {
			ans := e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
			delivered += len(ans.Deliveries)
		}
	})
	if delivered != 20 {
		t.Fatalf("delivered %d events, want 20", delivered)
	}
	t.Logf("small cache: point reads=%d", reads)
	if reads == 0 || reads > 40 {
		t.Fatalf("point reads=%d, want in (0, 40]", reads)
	}
}

func TestLookaheadFaultsOnCorruptEvent(t *testing.T) {
	c := testConsumer(1, 1)
	c.MaxInflight = 100
	c.MaxInflightPerTenant = 100
	e := newConsumerEnvWithCache(newTestSet().add(c), maxStreamCacheBytes)
	e.mustCommit(t, e.event(c.Stream, "t1", "held"))
	if ds := e.deliver(t, c, 1); len(ds) != 1 {
		t.Fatalf("deliver held returned %d deliveries, want 1", len(ds))
	}
	e.mustCommit(t, e.event(c.Stream, "t1", "k1"), e.event(c.Stream, "t1", "k2"))
	corruptPendingValue(t, e, c, "t1", "k2")

	ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
	if err == nil {
		t.Fatalf("ConsumerDeliver succeeded with %+v, want error on corrupt lookahead event", ans)
	}
}

func TestLookaheadStopsAtTheRedelivery(t *testing.T) {
	c := testConsumer(1, 1)
	c.MaxInflight = 100
	c.MaxInflightPerTenant = 100
	e := newConsumerEnvWithCache(newTestSet().add(c), maxStreamCacheBytes)
	e.mustCommit(t,
		e.event(c.Stream, "t1", "held"),
		e.event(c.Stream, "t1", "other"),
		e.event(c.Stream, "t1", "held"),
		e.event(c.Stream, "t1", ""),
	)
	var ds []commitrequest.Delivery
	for range 3 {
		got := e.deliver(t, c, 1)
		if len(got) != 1 {
			t.Fatalf("deliver returned %d deliveries, want 1", len(got))
		}
		ds = append(ds, got[0])
	}
	if err := e.settle(t, c, ds[2], commitrequest.SettleNak, 0, true); err != nil {
		t.Fatalf("NAK unkeyed: %v", err)
	}
	if err := e.settle(t, c, ds[1], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatalf("ACK other: %v", err)
	}
	e.mustCommit(t, e.event(c.Stream, "t1", "k2"))
	corruptPendingValue(t, e, c, "t1", "k2")

	ans := e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
	if len(ans.Deliveries) != 1 || ans.Deliveries[0].EventID != ds[2].EventID {
		t.Fatalf("deliveries=%+v, want redelivery of %x", ans.Deliveries, ds[2].EventID)
	}
}

func TestLookaheadStopsAtTheGate(t *testing.T) {
	c := testConsumer(1, 1)
	n := commitrequest.MaxSeekEvents() + 10
	c.MaxInflight = uint64(n)
	c.MaxInflightPerTenant = uint64(n)
	c.AckWaitMicros = ids.DurationMicros((2 * time.Hour).Microseconds())
	e := newConsumerEnvWithCache(newTestSet().add(c), maxStreamCacheBytes)
	emitPrefixedKeys(t, e, c, "t1", "k", n)
	ds := deliverAll(e, t, c, n)
	e.settleAll(t, c, commitrequest.SettleAck, ds...)
	e.clk.add(time.Second)
	e.mustCommit(t, seekOf(c, "t1", commitrequest.SeekEarliest, 0, 0))
	e.clk.add(time.Second)
	e.mustCommit(t, e.event(c.Stream, "t1", "newer"))
	deliverAll(e, t, c, commitrequest.MaxSeekEvents()-1)
	corruptPendingValue(t, e, c, "t1", "newer")

	ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 1})
	if err != nil || ans.Kind != Committed || len(ans.Deliveries) != 1 {
		t.Fatalf("ConsumerDeliver before gate = %+v, %v, want Committed with 1 delivery", ans, err)
	}
	if got, ok := ans.Deliveries[0].OrderingKey.Get(); ok && got == "newer" {
		t.Fatalf("delivered event past gate with ordering key %q", got)
	}
}
