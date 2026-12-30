package adjudicator

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestAdjudicatorAgeUsesDeletableUpToOnceAndSizeIgnoresIt(t *testing.T) {
	t.Run("stream_max_age_waits_for_deletable_and_reads_once_per_decision", func(t *testing.T) {
		var calls atomic.Int32
		deletable := ids.EpochMicrosOf(t0)
		j := newJournal(0)
		clk := &streamClock{now: t0}
		cs := newChunkStore(j)
		a := Start(Config{
			Journal:       j,
			Clock:         clk,
			ReadChunk:     cs.read,
			ReadState:     cs.readState,
			DeletableUpTo: func() ids.EpochMicros { calls.Add(1); return deletable },
		})
		e := &streamEnv{j: j, clk: clk, cs: cs, a: a}
		maxAge := ids.DurationMicrosOf(time.Hour)
		e.mustCommit(t, e.emit(1, "a", 10, commitrequest.StreamLimits{MaxAge: opt.Some(maxAge)}))

		// W jumps 24h ahead while D stays at t0: StreamExpire must NOT delete
		// and must leave NextDue.DeleteDate (not NextDue.Date).
		clk.add(24 * time.Hour)
		calls.Store(0)
		ans := e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: maxAge})
		if got := calls.Load(); got != 1 {
			t.Fatalf("DeletableUpTo called %d times for one decision, want 1", got)
		}
		if ans.LSN != 0 {
			t.Fatalf("StreamExpire committed LSN %d while D behind W, want 0", ans.LSN)
		}
		if ans.NextDue.Date.IsSome() {
			t.Fatalf("StreamExpire set wall-clock NextDue.Date=%v instead of DeleteDate", ans.NextDue.Date)
		}
		wantDel := opt.Some(ids.EpochMicrosOf(t0.Add(time.Hour)))
		if ans.NextDue.DeleteDate != wantDel {
			t.Fatalf("StreamExpire NextDue.DeleteDate = %v, want %v", ans.NextDue.DeleteDate, wantDel)
		}

		// Size limit (max_bytes) still deletes immediately even while D is behind W.
		emitB := e.mustCommit(t, e.emit(1, "b", 20, commitrequest.StreamLimits{MaxSize: opt.Some[uint64](80), DropOldest: true}))
		raw, ok := e.streamKeys()[string(streamkey.StreamShardStatsKey(1))]
		if !ok {
			t.Fatal("missing stream shard stats key")
		}
		st, err := streamkey.DecodeStreamShardStats(raw)
		if err != nil {
			t.Fatal(err)
		}
		if st.VisibleCount != 1 {
			t.Fatalf("max_bytes with D behind W left VisibleCount=%d, want 1", st.VisibleCount)
		}

		// Advance both W and D to event "b"'s max_age without deletable exceeding clk.
		expB := emitB.CommitTime.Add(time.Hour)
		clk.add(expB.Sub(clk.WallNow().Time()))
		deletable = ids.EpochMicrosOf(expB)
		ans = e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: maxAge})
		if ans.LSN == 0 {
			t.Fatal("StreamExpire did not delete once D passed max_age")
		}
	})

	t.Run("dlq_and_completed_age_wait_for_deletable_while_size_evicts_immediately", func(t *testing.T) {
		deletable := ids.EpochMicrosOf(t0)
		c := testConsumer(10, 1)
		c.Start = ConsumerStartEarliest
		c.MaxDeliver = 1
		c.DeadLetterMaxAge = opt.Some(ids.DurationMicrosOf(time.Hour))
		c.CompletedMaxAgeMicros = ids.DurationMicrosOf(time.Hour)
		c.CompletedMaxSizeBytes = 1 << 20
		set := newTestSet().add(c)

		j := newJournal(0)
		clk := &streamClock{now: t0}
		cs := newChunkStore(j)
		var e *consumerEnv
		a := Start(Config{
			Journal:       j,
			Clock:         clk,
			ReadChunk:     cs.read,
			ReadState:     cs.readState,
			DeletableUpTo: func() ids.EpochMicros { return deletable },
			Consumers: opt.Some(ConsumersConfig{
				Source:  func(context.Context, logentry.LSN) (ConsumerSet, error) { return e.set, nil },
				Ready:   func([]ids.ObjectID) {},
				NextDue: func(commitrequest.NextDue) {},
			}),
		})
		e = &consumerEnv{streamEnv: &streamEnv{j: j, clk: clk, cs: cs, a: a}, set: set, ready: map[ids.ObjectID]int{}}

		// Emit one event and term it into DLQ (which also records a completed_event at t0).
		e.commitMany(t, []commitrequest.StreamOp{e.event(1, "acme", "k1")})
		e.backfillAll(t, c)
		ds := e.deliverAll(t, c, 1, 10)
		if len(ds) != 1 {
			t.Fatalf("deliveries = %d, want 1", len(ds))
		}
		termAns := e.mustCommit(t, settleOf(t, c, ds[0], commitrequest.SettleTerm, "bad"))

		// W jumps 24h ahead while D stays at t0: neither DLQ nor completed evicts.
		clk.add(24 * time.Hour)
		ans, err := e.commitOps(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("ConsumerExpire = (%+v, %v)", ans, err)
		}
		if st := e.checkConsumer(t, c); st.meta.ShardDLQCount != 1 {
			t.Fatalf("DLQ evicted while D behind W: count=%d", st.meta.ShardDLQCount)
		}
		if comp := e.readCompleted(t, c, "acme"); comp.shard.Count != 1 {
			t.Fatalf("completed evicted while D behind W: count=%d", comp.shard.Count)
		}
		if ans.NextDue.Date.IsSome() {
			t.Fatalf("ConsumerExpire age wait set NextDue.Date=%v instead of DeleteDate", ans.NextDue.Date)
		}
		wantDel := opt.Some(ids.EpochMicrosOf(termAns.CommitTime).Add(ids.DurationMicrosOf(time.Hour)))
		if ans.NextDue.DeleteDate != wantDel {
			t.Fatalf("ConsumerExpire NextDue.DeleteDate = %v, want %v", ans.NextDue.DeleteDate, wantDel)
		}

		// Lowering size limits forces immediate eviction even while D stays at t0.
		small := c
		small.DeadLetterMaxSize = opt.Some[uint64](1)
		e.alter(t, small)
		if _, err := e.commitOps(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: small.ID}); err != nil {
			t.Fatal(err)
		}
		if st := e.checkConsumer(t, small); st.meta.ShardDLQCount != 0 {
			t.Fatalf("DLQ size limit waited for D: count=%d", st.meta.ShardDLQCount)
		}
		small.CompletedMaxSizeBytes = 1
		e.alter(t, small)
		if _, err := e.commitOps(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: small.ID}); err != nil {
			t.Fatal(err)
		}
		if comp := e.readCompleted(t, small, "acme"); comp.shard.Count != 0 {
			t.Fatalf("completed size limit waited for D: count=%d", comp.shard.Count)
		}
	})
}

func TestAdjudicatorStartRequiresDeletableUpTo(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("adjudicator.Start with nil DeletableUpTo did not panic")
		}
	}()
	Start(Config{Journal: newJournal(0), Clock: fixedClock{}})
}

func TestAdjudicatorDeletableReadOrderAndClampToLeaderTime(t *testing.T) {
	var order []string
	// Event emitted at t0 with max_age / DLQ max_age / completed max_age = 1h
	// has deadline t0 + 1h. LeaderTime advances only to t0 + 30m (during the
	// DeletableUpTo callback itself), while DeletableUpTo returns t0 + 2h.
	// Reading DeletableUpTo before NowAtLeast and clamping to entry.LeaderTime
	// must keep all three records alive.
	clk := &streamClock{now: t0}
	var deletable ids.EpochMicros
	c := testConsumer(10, 1)
	c.Start = ConsumerStartEarliest
	c.MaxDeliver = 1
	c.DeadLetterMaxAge = opt.Some(ids.DurationMicrosOf(time.Hour))
	c.CompletedMaxAgeMicros = ids.DurationMicrosOf(time.Hour)
	c.CompletedMaxSizeBytes = 1 << 20
	set := newTestSet().add(c)

	j := newJournal(0)
	cs := newChunkStore(j)
	var e *consumerEnv
	advanceInDeletable := false
	a := Start(Config{
		Journal:   j,
		Clock:     &recordingStreamClock{inner: clk, events: &order},
		ReadChunk: cs.read,
		ReadState: cs.readState,
		DeletableUpTo: func() ids.EpochMicros {
			order = append(order, "deletable")
			if advanceInDeletable {
				clk.now = t0.Add(30 * time.Minute)
			}
			return deletable
		},
		Consumers: opt.Some(ConsumersConfig{
			Source:  func(context.Context, logentry.LSN) (ConsumerSet, error) { return e.set, nil },
			Ready:   func([]ids.ObjectID) {},
			NextDue: func(commitrequest.NextDue) {},
		}),
	})
	e = &consumerEnv{streamEnv: &streamEnv{j: j, clk: clk, cs: cs, a: a}, set: set, ready: map[ids.ObjectID]int{}}

	maxAge := ids.DurationMicrosOf(time.Hour)
	deletable = ids.EpochMicrosOf(t0)
	e.mustCommit(t, e.emit(2, "s_ev", 10, commitrequest.StreamLimits{MaxAge: opt.Some(maxAge)}))
	e.commitMany(t, []commitrequest.StreamOp{e.event(1, "acme", "k1")})
	e.backfillAll(t, c)
	ds := e.deliverAll(t, c, 1, 10)
	if len(ds) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(ds))
	}
	e.mustCommit(t, settleOf(t, c, ds[0], commitrequest.SettleTerm, "bad"))

	// Now force DeletableUpTo ahead of entry.LeaderTime and verify read order.
	order = nil
	advanceInDeletable = true
	deletable = ids.EpochMicrosOf(t0.Add(2 * time.Hour))
	ans := e.mustCommit(t, commitrequest.StreamExpire{Stream: 2, MaxAgeMicros: maxAge})
	if len(order) < 2 || order[0] != "deletable" || order[1] != "clock" {
		t.Fatalf("read order = %v, want [deletable clock ...]", order)
	}
	if ans.LSN != 0 {
		t.Fatalf("StreamExpire deleted event with deadline after entry.LeaderTime: LSN=%d", ans.LSN)
	}

	order = nil
	ans2, err := e.commitOps(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if err != nil || ans2.Kind != Committed {
		t.Fatalf("ConsumerExpire = (%+v, %v)", ans2, err)
	}
	if len(order) < 2 || order[0] != "deletable" || order[1] != "clock" {
		t.Fatalf("ConsumerExpire read order = %v, want [deletable clock ...]", order)
	}
	if st := e.checkConsumer(t, c); st.meta.ShardDLQCount != 1 {
		t.Fatalf("DLQ event deleted before entry.LeaderTime: count=%d", st.meta.ShardDLQCount)
	}
	if comp := e.readCompleted(t, c, "acme"); comp.shard.Count != 1 {
		t.Fatalf("completed event deleted before entry.LeaderTime: count=%d", comp.shard.Count)
	}
}

type recordingStreamClock struct {
	inner  *streamClock
	events *[]string
}

func (c *recordingStreamClock) WallNow() clock.Wall {
	*c.events = append(*c.events, "clock")
	return c.inner.WallNow()
}

func (c *recordingStreamClock) MonoNow() clock.Mono { return c.inner.MonoNow() }
