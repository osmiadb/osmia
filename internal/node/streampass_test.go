package node

import (
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// The tests in this file let a request of a client run the work of a step
// of the pass of the transitions first: between the View of the step and
// its StreamPromote or StreamExpire. The request of the step then changes
// nothing, and the pass finishes the stream. A read of the pass sees only
// the first scheduled time and the oldest visible event of a stream, so
// the next time that stays is in no read: the answer of the request of the
// step gives it, and the pass is due at it.

// The events are scheduled at T0+1.1s and T0+1.5s, and the step runs at
// T0+1.1s. An EMIT of a client makes the first visible before the
// StreamPromote of the step. The clock moves to T0+1.6s before the pass
// reads the shard again, and the second becomes visible without another
// move of the clock.
func TestAScheduledEventAfterAPromoteThatAnotherRequestRanBecomesVisible(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, hooked := hookedClock()
		n, ex := steppedNode(t, hooked)
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		sh := n.global
		emitAt(t, sh, def.ID, *def, t0.Add(1100*time.Millisecond), t0.Add(1500*time.Millisecond))
		ex.RunUntilQuiet()
		advance(t, clk, 1100*time.Millisecond)
		stepBehindClient(t, n, ex, sh, clientEmit(sh, def.ID, *def))
		if got := readStream(t, sh, def.ID).stats.VisibleCount; got != 2 || !n.transitions.finished(passWork{promoteWork, def.ID}) {
			t.Fatalf("after the step, the stream has %d visible events, and the promote is finished: %t; want the event of the client and the first scheduled event, and a finished promote", got, n.transitions.finished(passWork{promoteWork, def.ID}))
		}
		advance(t, clk, 500*time.Millisecond)
		ex.RunUntilQuiet()
		n.wakeTransitions(sh)
		ex.RunUntilQuiet()
		if got := readStream(t, sh, def.ID).stats.VisibleCount; got != 3 {
			t.Errorf("the second scheduled event came at T0+1.5s, and the stream has %d visible events at T0+1.6s, want 3", got)
		}
	})
}

// A stream with a max_age of 1s has events visible at T0 and T0+0.4s, and
// the step runs at T0+1s. An EMIT of a client deletes the first, which is
// too old, before the StreamExpire of the step. The clock moves to T0+1.5s
// before the pass reads the shard again, and the second, too old at
// T0+1.4s, leaves without another move of the clock.
func TestAnEventThatExpiresAfterAnExpiryThatAnotherRequestRanLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, hooked := hookedClock()
		n, ex := steppedNode(t, hooked)
		def := catalog.Stream{OnFull: catalog.OnFullReject, HasMaxAge: true, MaxAgeMicros: 1_000_000}
		def.ID = createStream(t, n, "jobs", def)
		sh := n.global
		emitOne(t, sh, def.ID, def, 0)
		advance(t, clk, 400*time.Millisecond)
		emitOne(t, sh, def.ID, def, 1)
		ex.RunUntilQuiet()
		advance(t, clk, 600*time.Millisecond)
		stepBehindClient(t, n, ex, sh, clientEmit(sh, def.ID, def))
		if got := readStream(t, sh, def.ID).stats.VisibleCount; got != 2 || !n.transitions.finished(passWork{expireWork, def.ID}) {
			t.Fatalf("after the step, the stream has %d visible events, and the expiry is finished: %t; want the second event and the event of the client, and a finished expiry", got, n.transitions.finished(passWork{expireWork, def.ID}))
		}
		advance(t, clk, 500*time.Millisecond)
		ex.RunUntilQuiet()
		n.wakeTransitions(sh)
		ex.RunUntilQuiet()
		if got := readStream(t, sh, def.ID).stats.VisibleCount; got != 1 {
			t.Errorf("the second event was too old at T0+1.4s, and the stream has %d visible events at T0+1.5s, want the event of the client alone", got)
		}
	})
}

// stepBehindClient runs a step of ex on a goroutine of the bubble while the
// test holds the Adjudicator of sh alone, so that the request of the step
// waits for it. It commits the request of a client that req makes from the
// LSN of the Alone, lets the step go on, waits for it, and waits until sh
// applied every committed entry. The step must be a step of the pass of
// the transitions. The caller runs in a bubble of testing/synctest.
func stepBehindClient(t *testing.T, n *Node, ex *background.Executor, sh *shardUnit, req func(lsn logentry.LSN) commitrequest.Request) {
	t.Helper()
	alone, err := sh.adj.Load().Alone(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ran := make(chan string, 1)
	go func() {
		name, _ := ex.Step()
		ran <- name
	}()
	synctest.Wait()
	ans, err := alone.Commit(t.Context(), req(alone.LSN()))
	alone.End()
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("the request of the client = %+v, %v", ans, err)
	}
	sh.adj.Load().Release(ans.Ticket)
	if name := <-ran; name != n.transitions.name {
		t.Fatalf("the step that ran is of %q, want %q", name, n.transitions.name)
	}
	if err := n.waitShardApplied(t.Context(), sh); err != nil {
		t.Fatal(err)
	}
}

// clientEmit returns the request of a client that emits one event without
// a tenant to the stream id on sh.
func clientEmit(sh *shardUnit, id catalog.ObjectID, def catalog.Stream) func(lsn logentry.LSN) commitrequest.Request {
	return func(lsn logentry.LSN) commitrequest.Request {
		var eid [16]byte
		eid[0] = 0x05
		return commitrequest.Request{Snapshot: lsn, BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()), StreamOps: []commitrequest.StreamOp{
			commitrequest.StreamEmit{Stream: logentry.StreamID(id), Limits: adjudicatorLimits(def.Limits()), Event: logentry.StreamEvent{EventID: eid, Payload: logentry.NewEventBytes([]byte("client"))}},
		}}
	}
}

// emitOne commits the event i without a tenant to the stream id on sh, and
// waits until sh applied it.
func emitOne(t *testing.T, sh *shardUnit, id catalog.ObjectID, def catalog.Stream, i byte) {
	t.Helper()
	var eid [16]byte
	eid[0], eid[15] = 0x07, i
	commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()), StreamOps: []commitrequest.StreamOp{
		commitrequest.StreamEmit{Stream: logentry.StreamID(id), Limits: adjudicatorLimits(def.Limits()), Event: logentry.StreamEvent{EventID: eid, Payload: logentry.NewEventBytes([]byte("event"))}},
	}})
}

// emitAt commits one event without a tenant to the stream id for each time
// of times, VISIBLE AT that time, in one request on sh, and waits until sh
// applied it.
func emitAt(t *testing.T, sh *shardUnit, id catalog.ObjectID, def catalog.Stream, times ...time.Time) {
	t.Helper()
	var ops []commitrequest.StreamOp
	for i, at := range times {
		var eid [16]byte
		eid[0], eid[15] = 0x06, byte(i)
		ops = append(ops, commitrequest.StreamEmit{
			Stream: logentry.StreamID(id), Limits: adjudicatorLimits(def.Limits()),
			Event:    logentry.StreamEvent{EventID: eid, Payload: logentry.NewEventBytes([]byte("later"))},
			Schedule: commitrequest.Schedule{Kind: commitrequest.ScheduleAt, AtMicros: ids.EpochMicros(at.UnixMicro()), LatestMicros: math.MaxInt64, Token: uint64(i)},
		})
	}
	commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), StreamOps: ops, BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion())})
}

func TestStreamTimesNextExpiryWithOptVal(t *testing.T) {
	noAge := eventObject{id: 1}
	withAge := eventObject{id: 1, maxAge: opt.Some(ids.DurationMicros(500))}

	st := streamTimes{oldest: opt.Some(ids.EpochMicros(1000)), next: opt.Some(ids.EpochMicros(400))}
	if at, ok := st.nextExpiry(noAge); ok || at != 0 {
		t.Errorf("nextExpiry without maxAge = (%d, %t), want (0, false)", at, ok)
	}
	if at, ok := st.nextExpiry(withAge); !ok || at != 900 {
		t.Errorf("nextExpiry with oldest=1000, next=400, maxAge=500 = (%d, %t), want (900, true)", at, ok)
	}
	if at, ok := (streamTimes{oldest: opt.Some(ids.EpochMicros(1000))}).nextExpiry(withAge); !ok || at != 1500 {
		t.Errorf("nextExpiry with oldest=1000 only = (%d, %t), want (1500, true)", at, ok)
	}
	if at, ok := (streamTimes{next: opt.Some(ids.EpochMicros(700))}).nextExpiry(withAge); !ok || at != 1200 {
		t.Errorf("nextExpiry with next=700 only = (%d, %t), want (1200, true)", at, ok)
	}
	if at, ok := (streamTimes{}).nextExpiry(withAge); ok || at != 0 {
		t.Errorf("nextExpiry with no timestamps = (%d, %t), want (0, false)", at, ok)
	}
	if at, ok := (streamTimes{oldest: opt.Some(ids.EpochMicros(math.MaxInt64 - 100))}).nextExpiry(withAge); ok || at != 0 {
		t.Errorf("nextExpiry overflowing MaxInt64 = (%d, %t), want (0, false)", at, ok)
	}
}
