package adjudicator

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// A NAK or a DEFER with a delay makes the Consumer ready at once only when
// it leaves room under the cap of the deliveries of the shard: then a tenant
// on the same shard whose event waits for that room gets it at once. Below
// the cap, the Consumer could deliver before, so the settlement makes it
// ready for no delivery. Either way, the answer gives the time at which the
// event becomes due again.
func TestADelayedSettlementWakesTheConsumerOnlyAtTheShardCap(t *testing.T) {
	const shardCap = 2
	for name, action := range map[string]commitrequest.SettleAction{"NAK": commitrequest.SettleNak, "DEFER": commitrequest.SettleDefer} {
		for _, atCap := range []bool{true, false} {
			t.Run(fmt.Sprintf("a %s at the cap %t", name, atCap), func(t *testing.T) {
				c := testConsumer(10, 1)
				c.AckWaitMicros = time.Hour.Microseconds()
				e := newConsumerEnv(newTestSet().add(c))
				e.a.streams.cons.maxShardInflight = shardCap
				if !atCap {
					e.a.streams.cons.maxShardInflight = shardCap + 1
				}
				e.mustCommit(t, e.event(1, "a", ""), e.event(1, "a", ""))
				ds := e.deliver(t, c, shardCap)
				if len(ds) != shardCap {
					t.Fatalf("delivered %d events, want %d", len(ds), shardCap)
				}
				e.mustCommit(t, e.event(1, "b", ""))
				if atCap {
					if got := e.deliver(t, c, 1); len(got) != 0 {
						t.Fatalf("at the cap of the shard, the Consumer delivered %+v, want nothing", got)
					}
				}
				clear(e.ready)
				const delay = 7 * time.Second
				r, err := keyspace.DecodeReceipt(ds[0].Receipt)
				if err != nil {
					t.Fatal(err)
				}
				ans := e.mustCommit(t, commitrequest.ConsumerSettle{
					Stream: c.Stream, Consumer: c.ID, HasTenant: ds[0].HasTenant, TenantTypeID: ds[0].TenantTypeID, Tenant: ds[0].Tenant, EventID: r.EventID, SeekEpoch: r.SeekEpoch, Token: r.Token,
					Action: action, HasDelay: true, DelayMicros: delay.Microseconds(), LatestMicros: latestMicros,
				})
				if want := e.clk.Now().Add(delay).UnixMicro(); !ans.HasNextDue || ans.NextDue != want {
					t.Errorf("the answer of the settlement gives the next time %d (%t), want %d", ans.NextDue, ans.HasNextDue, want)
				}
				if got, want := e.ready[c.ID], map[bool]int{true: 1, false: 0}[atCap]; got != want {
					t.Fatalf("the settlement made the Consumer ready %d times, want %d", got, want)
				}
				if atCap {
					if got := e.deliver(t, c, 1); len(got) != 1 || got[0].Tenant != "b" {
						t.Errorf("after the settlement at the cap, the Consumer delivered %+v, want the event of the tenant b", got)
					}
				}
			})
		}
	}
}

// A run alone begins once the shard applied the last entry of the
// Adjudicator, and waits for that without the token of serial: a read of
// the state of a Consumer runs meanwhile, and no commit appends an entry
// before the run begins, or during it.
func TestARunAloneWaitsForTheApplyWithoutTheTokenOfSerial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		applied := make(chan struct{})
		j := newJournal(4)
		a := Start(Config{Journal: j, Clock: fixedClock{}, Floor: 4, WaitApplied: func(lsn logentry.LSN) <-chan struct{} {
			if lsn <= 4 {
				return closedChan()
			}
			return applied
		}})
		commit(t, a, write(4, "a"))
		alones := make(chan *Alone, 1)
		go func() {
			r, err := a.Alone(t.Context())
			if err != nil {
				t.Error(err)
			}
			alones <- r
		}()
		synctest.Wait()
		if len(alones) != 0 {
			t.Fatal("the run alone began before the shard applied the last entry")
		}
		if _, err := a.ConsumerState(t.Context(), 1); err != nil {
			t.Fatalf("a read of the state of a Consumer while the run alone waits: %v", err)
		}
		answers := make(chan Answer, 1)
		go func() {
			ans, err := a.Commit(context.WithoutCancel(t.Context()), write(5, "b"))
			if err != nil {
				t.Error(err)
			}
			answers <- ans
		}()
		synctest.Wait()
		if len(answers) != 0 {
			t.Fatal("a commit ran while the run alone waited for the apply")
		}
		close(applied)
		synctest.Wait()
		r := <-alones
		if r.LSN() != 5 {
			t.Errorf("the run alone reads the LSN %d, want 5", r.LSN())
		}
		if len(answers) != 0 {
			t.Fatal("a commit ran during the run alone")
		}
		r.End()
		if ans := <-answers; ans.Kind != Committed || ans.LSN != 6 {
			t.Errorf("the commit after the run alone = %+v, want Committed at LSN 6", ans)
		}
	})
}

// closedChan returns a closed channel.
func closedChan() <-chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}

// The drop of a Consumer whose state takes more than one entry lets other
// requests run between its entries, and the Consumer stays dropping across
// them: a request of its deliveries between them delivers nothing, so it
// adds no state that the drop already deleted. No state of the Consumer
// stays after the drop.
func TestTheDropOfAConsumerYieldsBetweenItsEntries(t *testing.T) {
	keep, drop := testConsumer(10, 1), testConsumer(11, 1)
	drop.MaxInflight = 10 * maxConsumerChanges
	e := newConsumerEnv(newTestSet().add(keep).add(drop))
	for i := 0; i <= maxConsumerChanges; i += 50 {
		var ops []commitrequest.StreamOp
		for j := i; j < min(i+50, maxConsumerChanges+1); j++ {
			ops = append(ops, e.event(1, fmt.Sprintf("t-%05d", j), ""))
		}
		e.mustCommit(t, ops...)
	}
	if got := e.deliver(t, drop, 3); len(got) == 0 {
		t.Fatal("the Consumer delivered nothing before its drop")
	}
	yields, inner := 0, false
	e.a.afterRetry = func(ctx context.Context) {
		if inner {
			return
		}
		inner = true
		defer func() { inner = false }()
		yields++
		ans, err := e.a.Commit(ctx, Request{Snapshot: e.j.last, StreamOps: []commitrequest.StreamOp{commitrequest.ConsumerDeliver{Stream: drop.Stream, Consumer: drop.ID, Max: 5}}, Catalog: e.a.catalog})
		if err != nil {
			t.Fatal(err)
		}
		if ans.LSN != 0 {
			e.a.Release(ans.Ticket)
		}
		if len(ans.Deliveries) != 0 {
			t.Errorf("between the entries of its drop, the Consumer delivered %d events, want none", len(ans.Deliveries))
		}
	}
	span := keyspace.ConsumerStateGroupSpan(drop.ID)
	e.changeCatalog(t, newTestSet().add(keep), logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	e.a.afterRetry = nil
	if yields == 0 {
		t.Error("the drop of the Consumer let no other request run between its entries")
	}
	if n := e.stateKeys(drop); n != 0 {
		t.Errorf("after the drop, the Consumer has %d keys of its state, want none", n)
	}
}

// A request whose Stream has more due scheduled events than one entry makes
// visible lets other requests run between the entries that make them
// visible, and all of them come before its own entry.
func TestThePromotionsBeforeARequestYieldBetweenTheirEntries(t *testing.T) {
	e := newStreamEnv(0)
	const events = 2*commitrequest.MaxPromotedEvents + 1
	for i := 0; i < events; i += 500 {
		var ops []commitrequest.StreamOp
		for j := i; j < min(i+500, events); j++ {
			ops = append(ops, at(e.emit(1, "", 10, commitrequest.StreamLimits{}), micros(time.Second), uint64(j)))
		}
		e.mustCommit(t, ops...)
	}
	e.clk.add(time.Second)
	start := e.j.last
	var seen []logentry.LSN
	e.a.afterRetry = func(context.Context) { seen = append(seen, e.j.last) }
	ans := e.mustCommit(t, e.emit(1, "", 10, commitrequest.StreamLimits{}))
	e.a.afterRetry = nil
	if want := start + 4; ans.LSN != want {
		t.Fatalf("the request committed at the LSN %d, want %d: after the %d entries that make its due events visible", ans.LSN, want, 3)
	}
	prev := start
	for _, lsn := range seen {
		if lsn-prev > 1 {
			t.Errorf("the entries %d to %d made due events visible with no other request between them", prev+1, lsn)
		}
		prev = lsn
	}
	if prev < start+2 {
		t.Errorf("the last pause between the entries that made due events visible came after the LSN %d, want one after each entry but the last", prev)
	}
}
