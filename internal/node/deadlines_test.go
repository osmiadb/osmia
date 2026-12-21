package node

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/consumerupkeep"
	"github.com/osmiadb/osmia/internal/node/internal/streamupkeep"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// stateReadClock is a clock that counts the reads of the clock by
// ConsumerState of an Adjudicator, each of which holds the token of serial.
type stateReadClock struct {
	clock.Clock
	reads atomic.Int64
}

func (c *stateReadClock) Now() time.Time {
	if calledFrom("(*Adjudicator).ConsumerState") {
		c.reads.Add(1)
	}
	return c.Clock.Now()
}

// settleOn commits the settlement action of the delivery with the receipt,
// of the Consumer id of the stream on sh, with the delay.
func settleOn(t *testing.T, n *Node, sh *shardUnit, stream catalog.ObjectID, id uint64, receipt string, action commitrequest.SettleAction, delay time.Duration) {
	t.Helper()
	r, err := streamkey.DecodeReceipt(receipt)
	if err != nil {
		t.Fatal(err)
	}
	op := commitrequest.ConsumerSettle{
		Stream: stream, Consumer: ids.ObjectID(id), Tenant: r.Tenant, EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(),
		Action: action, Delay: delayOf(delay), LatestMicros: testLatestTimestampMicros,
	}
	if _, err := n.consumerUpkeep.Commit(t.Context(), sh.id, op); err != nil {
		t.Fatal(err)
	}
	waitTestShardApplied(t, sh, sh.log.CommittedLSN())
}

// An idle node runs one pass of the transitions a minute, and its pass takes the token of serial of no Adjudicator for a Consumer with
// no delivery: the Consumer settled its only delivery.
func TestAnIdleNodeSweepsOnceAMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(fixedClock{t0})
		reads := &stateReadClock{Clock: clk}
		n, ex := steppedNode(t, reads)
		stream, id := deliveryConsumer(t, n, 30_000_000, 5, 1)
		d := deliverOn(t, n, n.global, stream, id, 1)
		settleOn(t, n, n.global, stream, id, d[0].Receipt, commitrequest.SettleAck, 0)
		for range 3 {
			advance(t, clk, time.Minute)
			boundedQuiet(t, ex)
		}
		reads.reads.Store(0)
		const minutes = 3
		steps := 0
		for range minutes * 60 {
			advance(t, clk, time.Second)
			steps += boundedQuiet(t, ex)
		}
		if want := minutes * len(n.dataShards); steps > want {
			t.Errorf("in %d minutes, the idle node ran %d steps of the pass of the transitions, want at most %d: one pass a minute", minutes, steps, want)
		}
		if got := reads.reads.Load(); got != 0 {
			t.Errorf("the passes read the state of a Consumer with no delivery %d times, want none", got)
		}
	})
}

// deadlineCase sets up a deadline of one kind on the node n, which runs on
// the executor ex and the clock clk, and returns its time, and a function
// that reports whether the transition of the deadline ran.
type deadlineCase func(t *testing.T, n *Node, ex *background.Executor, clk *clock.Virtual) (time.Time, func() bool)

// deadlineDelay is the time from the commit that leaves a deadline to the
// deadline: well within sweepInterval, so that only the deadline wakes the
// pass in time.
const deadlineDelay = 7 * time.Second

// deadlineCases holds a case of each kind of deadline that a commit leaves.
var deadlineCases = map[adjudicator.DeadlineKind]deadlineCase{
	adjudicator.DeadlineScheduled: func(t *testing.T, n *Node, _ *background.Executor, clk *clock.Virtual) (time.Time, func() bool) {
		def := testStream()
		def.ID = createStream(t, n, "s", *def)
		at := clk.Now().Add(deadlineDelay)
		emitScheduled(t, n, def.ID, *def, "", 1, at)
		return at, func() bool { return visibleCount(t, n.global, def.ID) == 1 }
	},
	adjudicator.DeadlineMaxAge: func(t *testing.T, n *Node, _ *background.Executor, clk *clock.Virtual) (time.Time, func() bool) {
		def := testStream()
		def.MaxAge = opt.Some(ids.DurationMicrosOf(deadlineDelay))
		def.ID = createStream(t, n, "s", *def)
		at := clk.Now().Add(deadlineDelay)
		emitEvents(t, n, def.ID, *def, "", 1)
		return at, func() bool { return visibleCount(t, n.global, def.ID) == 0 }
	},
	adjudicator.DeadlineAckWait: func(t *testing.T, n *Node, _ *background.Executor, clk *clock.Virtual) (time.Time, func() bool) {
		stream, id := deliveryConsumer(t, n, ids.DurationMicrosOf(deadlineDelay), 1, 1)
		at := clk.Now().Add(deadlineDelay)
		deliverOne(t, n, stream, id)
		return at, func() bool { return deadLetters(t, n, id) == 1 }
	},
	adjudicator.DeadlineRedelivery: func(t *testing.T, n *Node, ex *background.Executor, clk *clock.Virtual) (time.Time, func() bool) {
		stream, id := deliveryConsumer(t, n, ids.DurationMicrosOf(time.Hour), 5, 1)
		w, err := n.Delivery().Subscribe(t.Context(), "w", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(w.Close)
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		boundedQuiet(t, ex)
		d, err := w.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		at := clk.Now().Add(deadlineDelay)
		settleOn(t, n, n.global, stream, id, d.Receipt, commitrequest.SettleNak, deadlineDelay)
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		return at, func() bool {
			got, _ := queued(n, w)
			return got == 1
		}
	},
	adjudicator.DeadlineDLQAge: func(t *testing.T, n *Node, _ *background.Executor, clk *clock.Virtual) (time.Time, func() bool) {
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		c := consumerDef()
		c.AckWait, c.DeadLetterMaxAge = ids.DurationMicrosOf(time.Hour), opt.Some(ids.DurationMicrosOf(deadlineDelay))
		id := uint64(createConsumer(t, n, "w", def, "jobs", c))
		emitEvents(t, n, def.ID, *def, "", 1)
		d := deliverOn(t, n, n.global, def.ID, id, 1)
		at := clk.Now().Add(deadlineDelay)
		settleOn(t, n, n.global, def.ID, id, d[0].Receipt, commitrequest.SettleTerm, 0)
		if got := deadLetters(t, n, id); got != 1 {
			t.Fatalf("after the TERM, the DLQ has %d events, want 1", got)
		}
		return at, func() bool { return deadLetters(t, n, id) == 0 }
	},
	adjudicator.DeadlineScheduleFire: func(t *testing.T, n *Node, _ *background.Executor, clk *clock.Virtual) (time.Time, func() bool) {
		s := pausedScheduleDef()
		s.Cron, s.PausedAt, s.Anchor = "* * * * *", opt.None[ids.EpochMicros](), catalog.StampAt(ids.EpochMicrosOf(clk.Now()))
		id := createSchedule(t, n, "tick", s)
		at := clk.Now().Truncate(time.Minute).Add(time.Minute)
		return at, func() bool {
			st := readState(t, n.global, func(v *statemachine.View) (streamkey.ScheduleState, error) {
				return consumerupkeep.ReadScheduleState(v, id)
			})
			return st.HasLastScheduled && st.LastScheduledMicros == ids.EpochMicros(at.UnixMicro())
		}
	},
}

// testLatestTimestampMicros is the last instant of TIMESTAMP in microseconds
// since the Unix epoch: 9999-12-31 23:59:59.999999 UTC.
const testLatestTimestampMicros ids.EpochMicros = 253402300799999999

// visibleCount returns the number of the visible events of the stream id
// on sh, after sh applied every committed entry.
func visibleCount(t *testing.T, sh *shardUnit, id catalog.ObjectID) uint64 {
	t.Helper()
	waitTestShardApplied(t, sh, sh.log.CommittedLSN())
	return readStream(t, sh, id).stats.VisibleCount
}

// The pass of the transitions runs at the time of each kind of deadline
// that a commit leaves, and not before it, with no other wake: the last
// pass before the deadline started more than sweepInterval before it would
// be due. Each kind of adjudicator.DeadlineKinds has a case, so a new kind
// without one fails.
func TestThePassRunsAtEachKindOfDeadline(t *testing.T) {
	for _, kind := range adjudicator.DeadlineKinds() {
		t.Run(kind.String(), func(t *testing.T) {
			setup, ok := deadlineCases[kind]
			if !ok {
				t.Fatalf("the kind of deadline %s has no case", kind)
			}
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(fixedClock{t0.Add(13 * time.Second)})
				n, ex := steppedNode(t, clk)
				boundedQuiet(t, ex)
				at, ran := setup(t, n, ex, clk)
				boundedQuiet(t, ex)
				if d := at.Add(-time.Microsecond).Sub(clk.Now()); d > 0 {
					advance(t, clk, d)
				}
				boundedQuiet(t, ex)
				if ran() {
					t.Fatalf("the transition of the deadline at %s ran before it", at)
				}
				if n.streamUpkeep.TransitionsPass().After(streamupkeep.SweepInterval).Before(at.Add(time.Microsecond)) {
					t.Fatalf("the last pass started at %s, so the sweep comes before the deadline at %s", n.streamUpkeep.TransitionsPass().Started(), at)
				}
				advance(t, clk, time.Microsecond)
				boundedQuiet(t, ex)
				if !ran() {
					t.Errorf("the transition of the deadline at %s did not run at it", at)
				}
			})
		})
	}
}

// The end of a term of a Data Shard detaches only the workers that read
// the shard: the workers of its tenants and of every tenant. A worker of a
// tenant of another shard stays, and a worker of such a tenant can still
// subscribe, while a worker of a tenant of the shard cannot. The end of a
// term of Meta detaches every worker.
func TestTheEndOfATermDetachesOnlyTheWorkersOfItsShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		def := tenantStream()
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef())
		a, b := otherShardTenants(t)
		subscribe := func(tn tenant.Key) *delivery.Worker {
			t.Helper()
			w, err := n.Delivery().Subscribe(t.Context(), "w", tn, 0)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(w.Close)
			return w
		}
		onA, onB, all := subscribe(testTenant(t, a)), subscribe(testTenant(t, b)), subscribe(tenant.Key{})
		n.endTerm(shardOf(n, a))
		for _, c := range []struct {
			name   string
			w      *delivery.Worker
			closed bool
		}{{"the tenant of the shard", onA, true}, {"the tenant of another shard", onB, false}, {"every tenant", all, true}} {
			if _, closed := queued(n, c.w); closed != c.closed {
				t.Errorf("after the end of the term of the shard of %s, the worker of %s is closed: %t, want %t", a, c.name, closed, c.closed)
			}
		}
		if _, err := n.Delivery().Subscribe(t.Context(), "w", testTenant(t, a), 0); !hasReasonOf(err, reasons.LeaderUnavailable) {
			t.Errorf("a Subscribe of the tenant of the shard without a term = %v, want LEADER_UNAVAILABLE", err)
		}
		subscribe(testTenant(t, b))
		n.endTerm(n.meta)
		if _, closed := queued(n, onB); !closed {
			t.Error("after the end of the term of Meta, the worker of the tenant of another shard is open")
		}
	})
}
