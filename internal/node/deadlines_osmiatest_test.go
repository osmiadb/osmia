//go:build osmiatest

package node

import (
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
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/consumerupkeep"
	"github.com/osmiadb/osmia/internal/node/internal/streamupkeep"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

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
		at := clk.WallNow().Time().Add(deadlineDelay)
		emitScheduled(t, n, def.ID, *def, "", 1, at)
		return at, func() bool { return visibleCount(t, n.global, def.ID) == 1 }
	},
	adjudicator.DeadlineMaxAge: func(t *testing.T, n *Node, _ *background.Executor, clk *clock.Virtual) (time.Time, func() bool) {
		def := testStream()
		def.MaxAge = opt.Some(ids.DurationMicrosOf(deadlineDelay))
		def.ID = createStream(t, n, "s", *def)
		at := clk.WallNow().Time().Add(deadlineDelay)
		emitEvents(t, n, def.ID, *def, "", 1)
		return at, func() bool { return visibleCount(t, n.global, def.ID) == 0 }
	},
	adjudicator.DeadlineAckWait: func(t *testing.T, n *Node, _ *background.Executor, clk *clock.Virtual) (time.Time, func() bool) {
		stream, id := deliveryConsumer(t, n, ids.DurationMicrosOf(deadlineDelay), 1, 1)
		at := clk.WallNow().Time().Add(deadlineDelay)
		deliverOne(t, n, stream, id)
		return at, func() bool { return deadLetters(t, n, id) == 1 }
	},
	adjudicator.DeadlineRedelivery: func(t *testing.T, n *Node, ex *background.Executor, clk *clock.Virtual) (time.Time, func() bool) {
		stream, id := deliveryConsumer(t, n, ids.DurationMicrosOf(time.Hour), 5, 1)
		w, err := n.Delivery().Subscribe(t.Context(), "w", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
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
		at := clk.WallNow().Time().Add(deadlineDelay)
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
		at := clk.WallNow().Time().Add(deadlineDelay)
		settleOn(t, n, n.global, def.ID, id, d[0].Receipt, commitrequest.SettleTerm, 0)
		if got := deadLetters(t, n, id); got != 1 {
			t.Fatalf("after the TERM, the DLQ has %d events, want 1", got)
		}
		return at, func() bool { return deadLetters(t, n, id) == 0 }
	},
	adjudicator.DeadlineScheduleFire: func(t *testing.T, n *Node, _ *background.Executor, clk *clock.Virtual) (time.Time, func() bool) {
		s := pausedScheduleDef()
		s.Cron, s.PausedAt, s.Anchor = "* * * * *", opt.None[ids.EpochMicros](), catalog.CommitTimeAt(ids.EpochMicrosOf(clk.WallNow().Time()))
		id := createSchedule(t, n, "tick", s)
		at := clk.WallNow().Time().Truncate(time.Minute).Add(time.Minute)
		return at, func() bool {
			st := readState(t, n.global, func(v *statemachine.View) (streamkey.ScheduleState, error) {
				return consumerupkeep.ReadScheduleState(v, id)
			})
			return st.HasLastScheduled && st.LastScheduledMicros == ids.EpochMicros(at.UnixMicro())
		}
	},
}

// createSchedule creates the Schedule s with the name name in the namespace
// public, and returns its ID.
func createSchedule(t *testing.T, n *Node, name string, s catalog.Schedule) catalog.ObjectID {
	t.Helper()
	id, err := n.metaAdj.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	s.ID = catalog.ObjectID(id)
	target, err := catalog.EncodeNameTarget(s.Object())
	if err != nil {
		t.Fatal(err)
	}
	desc, err := catalog.EncodeDescriptor(&s)
	if err != nil {
		t.Fatal(err)
	}
	changeCatalog(t, n, []logentry.Mutation{
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, name), Value: target},
		logentry.TablePut{Key: catalog.DescriptorKey(s.ID), Value: desc},
	}, []commitrequest.Mark{{Key: catalog.IDCounterKey(), Prefix: catalog.IDCounterPrefix(), Value: commitrequest.HighestObjectID}})
	return s.ID
}

// pausedScheduleDef returns a Schedule with the default settings whose
// automatic firing PAUSE SCHEDULE stopped.
func pausedScheduleDef() catalog.Schedule {
	return catalog.Schedule{
		Cron:           "0 9 * * *",
		TimeZone:       "UTC",
		MaxSizeBytes:   64 << 20,
		PausedAt:       opt.Some[ids.EpochMicros](1),
		Anchor:         catalog.CommitTimeAt(ids.EpochMicros(1)),
		DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](1), AckWait: 300_000_000, MaxDeliver: 5, MaxDefer: 100, RetryDelayMin: 5_000_000, RetryDelayMax: 300_000_000},
	}
}

// visibleCount returns the number of the visible events of the stream id
// on sh, after sh applied every committed entry.
func visibleCount(t *testing.T, sh *shardUnit, id catalog.ObjectID) uint64 {
	t.Helper()
	waitTestShardApplied(t, sh, sh.log.CommittedLSN())
	return readStream(t, sh, id).stats.VisibleCount
}

// The pass of the transitions runs at the time of each kind of deadline
// that a commit leaves, and not before it, with no other wake: the last
// pass before the deadline started more than the sweep interval before it
// would be due. Each kind of adjudicator.DeadlineKinds has a case, so a new
// kind without one fails.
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
				if d := at.Add(-time.Microsecond).Sub(clk.WallNow().Time()); d > 0 {
					advance(t, clk, d)
				}
				boundedQuiet(t, ex)
				if ran() {
					t.Fatalf("the transition of the deadline at %s ran before it", at)
				}
				if n.streamUpkeep.TransitionsAfter(streamupkeep.SweepIntervalDuration()).Before(clk.MonoNow().Add(2 * time.Microsecond)) {
					t.Fatalf("the last pass started at %v, so the sweep comes before the deadline at %s", n.streamUpkeep.TransitionsStarted(), at)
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
