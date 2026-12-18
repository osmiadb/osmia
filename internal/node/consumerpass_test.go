package node

import (
	"errors"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// The tests in this file run the pass of the transitions on a stepped
// executor and a clock that stands, as the clock of the operating system
// that a test of the test-only build stops. A hook on the clock moves it
// right after the step of the pass on the Global Shard read the state of a Consumer,
// so that a deadline passes after the step decided that nothing was due.

// T0 is the time at which the clock of the tests in this file starts.
var t0 = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

// A deadline of a delivery that passes after the step of the pass read the
// state of its Consumer, and before the pass ends, makes the pass run again
// at once: the delivery expires without another move of the clock. A wake
// starts the pass at T0+1s, the deadline is at T0+1.5s, and the clock moves
// to T0+1.6s after the read.
func TestADeadlineThatPassesAfterTheReadOfAStepExpiresInThePass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, hooked := hookedClock()
		n, ex := steppedNode(t, hooked)
		stream, id := deliveryConsumer(t, n, 1_500_000, 1, 1)
		deliverOne(t, n, stream, id)
		ex.RunUntilQuiet()
		advance(t, clk, time.Second)
		hooked.afterRead(func() { advance(t, clk, 600*time.Millisecond) })
		n.transitions.wake()
		stepTo(t, ex, &n.transitions)
		if hooked.armed() || deadLetters(t, n, id) != 0 {
			t.Fatalf("after the step on the Global Shard, the hook is armed: %t, and the DLQ has %d events, want the clock moved after the read and no event", hooked.armed(), deadLetters(t, n, id))
		}
		ex.RunUntilQuiet()
		n.wakeTransitions(n.global)
		ex.RunUntilQuiet()
		if got := deadLetters(t, n, id); got != 1 {
			t.Errorf("the deadline passed after the read of the step on the Global Shard, and the DLQ has %d events, want 1", got)
		}
	})
}

// Two deliveries of one Consumer, with deadlines at T0+1.1s and T0+1.5s,
// both expire when their deadlines pass during a pass that a wake starts
// at T0+1s. The clock moves after the read of the step on the Global Shard, more steps
// run, and then the clock moves again. The expiry of the first delivery
// does not hide the deadline of the second, and a deadline that passed
// after a read is not lost: also when the read was in the step that
// expired the first delivery.
func TestTwoDeadlinesOfAConsumerThatPassDuringThePassBothExpire(t *testing.T) {
	for _, c := range []struct {
		name string
		// afterRead is the move of the clock after the read, and later the
		// move after the steps that follow it.
		afterRead, later time.Duration
		// first is true when the steps that follow the read run until the
		// first delivery expired, or until no step can run, and false when
		// one more step of the pass runs.
		first bool
	}{
		{"the first passes after the read and the second later", 200 * time.Millisecond, 400 * time.Millisecond, false},
		{"both pass after the read", 600 * time.Millisecond, 0, false},
		{"the second passes after the step that expired the first", 200 * time.Millisecond, 400 * time.Millisecond, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk, hooked := hookedClock()
				n, ex := steppedNode(t, hooked)
				stream, id := deliveryConsumer(t, n, 1_000_000, 1, 2)
				advance(t, clk, 100*time.Millisecond)
				deliverOne(t, n, stream, id)
				advance(t, clk, 400*time.Millisecond)
				deliverOne(t, n, stream, id)
				ex.RunUntilQuiet()
				advance(t, clk, 500*time.Millisecond)
				hooked.afterRead(func() { advance(t, clk, c.afterRead) })
				n.transitions.wake()
				stepTo(t, ex, &n.transitions)
				if hooked.armed() {
					t.Fatal("the step on the Global Shard did not read the state of the Consumer")
				}
				if c.first {
					stepUntil(t, ex, func() bool { return deadLetters(t, n, id) > 0 })
					if got := deadLetters(t, n, id); got != 1 {
						t.Fatalf("before the second move of the clock, the DLQ has %d events, want 1: the pass did not expire the first delivery at T0+1.2s", got)
					}
				} else {
					stepTo(t, ex, &n.transitions)
				}
				if c.later > 0 {
					advance(t, clk, c.later)
				}
				ex.RunUntilQuiet()
				n.wakeTransitions(n.global)
				ex.RunUntilQuiet()
				if got := deadLetters(t, n, id); got != 2 {
					t.Errorf("both deadlines passed during the pass, and the DLQ has %d events, want 2", got)
				}
			})
		})
	}
}

// The pass ends, and runs the work of each Consumer once, when work stays
// due after the pass ran it, when a Consumer leaves the catalog during the
// pass, and when many Consumers share a shard. A pass over the 9 Data
// Shards with no work takes 9 steps, and one more step for each request.
func TestThePassEndsAndRunsTheWorkOfAConsumerOnce(t *testing.T) {
	t.Run("a redelivery that waits for credit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk, hooked := hookedClock()
			n, ex := steppedNode(t, hooked)
			def := consumerDef()
			stream, id := deliveryConsumer(t, n, def.AckWait, def.MaxDeliver, 1)
			deliverOne(t, n, stream, id)
			advance(t, clk, time.Duration(def.AckWait)*time.Microsecond)
			boundedQuiet(t, ex)
			advance(t, clk, time.Duration(def.RetryDelayMax)*time.Microsecond)
			boundedQuiet(t, ex)
			v, err := n.global.machine.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			at, waiting, err := waitDue(v, ids.ObjectID(id))
			_ = v.Close()
			if err != nil || !waiting || at > ids.EpochMicros(clk.Now().UnixMicro()) {
				t.Fatalf("the earliest waiting event of the Consumer is due at %d, %v, %v, want a redelivery that is due", at, waiting, err)
			}
			n.transitions.wake()
			if got := boundedQuiet(t, ex); got != len(n.dataShards) {
				t.Errorf("a pass with a due redelivery took %d steps, want %d: no request, the Consumer can deliver", got, len(n.dataShards))
			}
		})
	})
	t.Run("a Consumer that leaves the catalog during the pass", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk, hooked := hookedClock()
			n, ex := steppedNode(t, hooked)
			stream, id := deliveryConsumer(t, n, 1_500_000, 1, 1)
			deliverOne(t, n, stream, id)
			ex.RunUntilQuiet()
			advance(t, clk, time.Second)
			n.transitions.wake()
			stepTo(t, ex, &n.transitions)
			def := catalog.NewStream(stream)
			commitMetaCatalog(t, n, []logentry.Mutation{
				logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "w")},
				logentry.TableDelete{Key: catalog.DescriptorKey(catalog.ObjectID(id))},
				logentry.TablePut{Key: catalog.DescriptorKey(stream), Value: mustEncode(catalog.EncodeDescriptor(def))},
			})
			if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
				t.Fatal(err)
			}
			advance(t, clk, 600*time.Millisecond)
			boundedQuiet(t, ex)
			n.transitions.wake()
			if got := boundedQuiet(t, ex); got != len(n.dataShards) {
				t.Errorf("a pass after the drop of the Consumer took %d steps, want %d: no work", got, len(n.dataShards))
			}
			if got := n.global.nextTransition.Load(); got != noTransition {
				t.Errorf("after the drop of the Consumer, the next transition of the Global Shard is %d, want none", got)
			}
		})
	})
	t.Run("many Consumers on one shard", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk, hooked := hookedClock()
			n, ex := steppedNode(t, hooked)
			const consumers = 20
			def := testStream()
			def.ID = createStream(t, n, "jobs", *def)
			var consumerIDs []uint64
			for i := range consumers {
				c := consumerDef()
				c.AckWait, c.MaxDeliver = ids.DurationMicros(1_000_000+i*50_000), 1
				consumerIDs = append(consumerIDs, uint64(createConsumer(t, n, "w"+string(rune('a'+i)), def, "jobs", c)))
			}
			emitEvents(t, n, def.ID, *def, "", 1)
			for _, id := range consumerIDs {
				deliverOne(t, n, def.ID, id)
			}
			ex.RunUntilQuiet()
			advance(t, clk, time.Second)
			hooked.afterRead(func() { advance(t, clk, 2*time.Second) })
			boundedQuiet(t, ex)
			for _, id := range consumerIDs {
				if got := deadLetters(t, n, id); got != 1 {
					t.Errorf("the DLQ of the Consumer %d has %d events, want 1", id, got)
				}
			}
			n.transitions.wake()
			if got := boundedQuiet(t, ex); got != len(n.dataShards) {
				t.Errorf("a pass after the expiries took %d steps, want %d: no work runs twice", got, len(n.dataShards))
			}
		})
	})
}

// hookClock is a clock that a hook moves right after a read of the state of
// a Consumer.
type hookClock struct {
	clock.Clock
	after atomic.Pointer[func()]
}

// hookedClock returns a clock that stands at T0, and a hookClock on it.
func hookedClock() (*clock.Virtual, *hookClock) {
	clk := clock.NewVirtual(fixedClock{t0})
	return clk, &hookClock{Clock: clk}
}

// afterRead makes the next read of the clock by ConsumerState of an
// Adjudicator run f after it read the time, once.
func (c *hookClock) afterRead(f func()) { c.after.Store(&f) }

// armed reports whether the hook of afterRead did not run yet.
func (c *hookClock) armed() bool { return c.after.Load() != nil }

func (c *hookClock) Now() time.Time {
	now := c.Clock.Now()
	if f := c.after.Load(); f != nil && calledFrom("(*Adjudicator).ConsumerState") && c.after.CompareAndSwap(f, nil) {
		(*f)()
	}
	return now
}

// calledFrom reports whether a caller of its caller is a function whose
// name ends with name.
func calledFrom(name string) bool {
	pcs := make([]uintptr, 32)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for {
		f, more := frames.Next()
		if strings.HasSuffix(f.Function, name) {
			return true
		}
		if !more {
			return false
		}
	}
}

// advance moves clk by d.
func advance(t *testing.T, clk *clock.Virtual, d time.Duration) {
	t.Helper()
	if _, err := clk.Advance(d); err != nil {
		t.Error(err)
	}
}

// steppedNode opens a node on a disk in memory on clk, with an executor in
// the stepped mode, and leads it. The test runs the steps. The first shard
// of a pass is the Global Shard.
func steppedNode(t *testing.T, clk clock.Clock) (*Node, *background.Executor) {
	t.Helper()
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	t.Cleanup(func() {
		if err := ex.Close(); err != nil {
			t.Error(err)
		}
	})
	n := leadNode(t, Options{FS: vfs.NewMem(), Dir: "data", Clock: clk, Executor: ex})
	if n.dataShards[0] != n.global {
		t.Fatalf("the first shard of a pass is %q, want %q", n.dataShards[0].id, n.global.id)
	}
	return n, ex
}

// stepTo runs the steps of ex, in the order in which their tasks became
// able to run, until it ran a step of the pass p.
func stepTo(t *testing.T, ex *background.Executor, p *shardPass) {
	t.Helper()
	for {
		ran, ok := ex.Step()
		if !ok {
			t.Fatalf("the executor ran no step of the %s", p.name)
		}
		if ran == p.name {
			return
		}
	}
}

// stepUntil runs the steps of ex until done reports true, or until no task
// can run. It fails the test when the steps do not end.
func stepUntil(t *testing.T, ex *background.Executor, done func() bool) {
	t.Helper()
	const most = 1000
	for steps := 0; !done(); steps++ {
		if _, ok := ex.Step(); !ok {
			return
		}
		if steps == most {
			t.Fatalf("the executor still runs steps after %d steps", most)
		}
	}
}

// boundedQuiet runs the steps of ex until no task can run, and returns the
// number of the steps of the pass of the transitions. It fails the test when
// the steps do not end.
func boundedQuiet(t *testing.T, ex *background.Executor) int {
	t.Helper()
	const most = 1000
	transitions := 0
	for steps := 0; ; steps++ {
		ran, ok := ex.Step()
		if !ok {
			return transitions
		}
		if ran == "stream transitions" {
			transitions++
		}
		if steps == most {
			t.Fatalf("the executor still runs steps after %d steps: the pass does not end", most)
		}
	}
}

// deliveryConsumer creates the Stream "jobs", and the Consumer "w" on it
// with the ack_wait and the max_deliver, and emits the events to the
// Stream on the Global Shard. It returns the IDs of the Stream and the Consumer.
func deliveryConsumer(t *testing.T, n *Node, ackWaitMicros ids.DurationMicros, maxDeliver uint64, events int) (catalog.ObjectID, uint64) {
	t.Helper()
	def := testStream()
	def.ID = createStream(t, n, "jobs", *def)
	c := consumerDef()
	c.AckWait, c.MaxDeliver = ackWaitMicros, maxDeliver
	id := uint64(createConsumer(t, n, "w", def, "jobs", c))
	emitEvents(t, n, def.ID, *def, "", events)
	return def.ID, id
}

// deliverOne commits a delivery of one event of the Consumer id of the
// stream on the Global Shard, and waits for its apply.
func deliverOne(t *testing.T, n *Node, stream catalog.ObjectID, id uint64) {
	t.Helper()
	deliverOn(t, n, n.global, stream, id, 1)
}

// deliverOn commits deliveries of count events of the Consumer id of the
// stream on sh, one in each request, waits for their apply, and returns
// them. A request of deliveries can end with more to do and no delivery,
// as the dispatcher finds, and the next one delivers.
func deliverOn(t *testing.T, n *Node, sh *shardUnit, stream catalog.ObjectID, id uint64, count int) []commitrequest.Delivery {
	t.Helper()
	var out []commitrequest.Delivery
	for len(out) < count {
		ans, err := n.consumerCommit(t.Context(), sh, commitrequest.ConsumerDeliver{Stream: stream, Consumer: ids.ObjectID(id), Max: 1})
		if err != nil || len(ans.Deliveries) > 1 || len(ans.Deliveries) == 0 && !ans.More {
			t.Fatalf("the request of deliveries = %+v, %v, want one event", ans, err)
		}
		if len(ans.Deliveries) == 1 {
			if err := waitShardAppliedLSN(t.Context(), sh, ans.LSN); err != nil {
				t.Fatal(err)
			}
			out = append(out, ans.Deliveries[0])
		}
	}
	return out
}

// deadLetters returns the number of the events in the DLQ of the Consumer
// id on the Global Shard.
func deadLetters(t *testing.T, n *Node, id uint64) uint64 {
	t.Helper()
	return deadLettersOn(t, n.global, ids.ObjectID(id))
}

// deadLettersOn returns the number of the events in the DLQ of the
// Consumer id on sh, after sh applied every committed entry: a step of the
// pass returns once its request committed, before the apply.
func deadLettersOn(t *testing.T, sh *shardUnit, id ids.ObjectID) uint64 {
	t.Helper()
	if err := waitShardApplied(t.Context(), sh); err != nil {
		t.Fatal(err)
	}
	meta := readState(t, sh, func(v *statemachine.View) (consumerkey.ConsumerShardMeta, error) {
		m, _, err := consumerMeta(v, id)
		return m, err
	})
	return meta.ShardDLQCount
}

// reopenedNode opens a node on a file system in memory, creates a table on
// it, and closes it. Then it opens the node again with o, and leads, so that
// the term of each shard starts after the entries of the first node.
func reopenedNode(t *testing.T, o Options) *Node {
	t.Helper()
	fs := vfs.NewMem()
	h, _, _ := testHalter()
	first, err := Open(withExecutor(t, Options{FS: fs, Dir: "data", Clock: o.Clock, Stop: h.Stop}))
	if err != nil {
		t.Fatal(err)
	}
	lead, err := first.Lead(t.Context())
	if err == nil {
		err = runSQL(t, lead, "CREATE TABLE before_term (id INT64, PRIMARY KEY (id))")
	}
	if err := errors.Join(err, first.Close(t.Context(), true)); err != nil {
		t.Fatal(err)
	}
	o.FS, o.Dir = fs, "data"
	return leadNode(t, o)
}

// A request of a Consumer reads nothing, so it commits at a snapshot before
// the term of its leader. A request that aborts did not run: the commit
// fails with LEADER_UNAVAILABLE, and the request can be sent again.
func TestARequestOfAConsumerCommitsAtASnapshotBeforeTheTerm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, hooked := hookedClock()
		ex := background.New(background.Options{Clock: hooked, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		n := reopenedNode(t, Options{Clock: hooked, Executor: ex})
		stream, id := deliveryConsumer(t, n, consumerDef().AckWait, consumerDef().MaxDeliver, 2)
		var reads []commitrequest.Range
		hook := func(_ *shardUnit, req *commitrequest.Request) { req.Snapshot, req.Reads = 0, reads }
		n.beforeConsumerCommit.Store(&hook)
		t.Cleanup(func() { n.beforeConsumerCommit.Store(nil) })
		deliverOne(t, n, stream, id)
		reads = []commitrequest.Range{{Lower: []byte{0}, Upper: []byte{0xff}}}
		_, err := n.consumerCommit(t.Context(), n.global, commitrequest.ConsumerDeliver{Stream: stream, Consumer: ids.ObjectID(id), Max: 1})
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.LeaderUnavailable {
			t.Fatalf("a request of a consumer that aborts = %v, want LEADER_UNAVAILABLE", err)
		}
	})
}
