package adjudicator

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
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
				c.AckWaitMicros = ids.DurationMicros(time.Hour.Microseconds())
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
				r, err := streamkey.DecodeReceipt(ds[0].Receipt)
				if err != nil {
					t.Fatal(err)
				}
				ans := e.mustCommit(t, commitrequest.ConsumerSettle{
					Stream: c.Stream, Consumer: c.ID, Tenant: ds[0].Tenant, EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(),
					Action: action, Delay: opt.Some[ids.DurationMicros](ids.DurationMicros(delay.Microseconds())), LatestMicros: latestMicros,
				})
				if want := ans.CommitTime.Add(delay).UnixMicro(); !ans.NextDue.Date.IsSome() || ans.NextDue.Date != opt.Some(ids.EpochMicros(want)) {
					t.Errorf("the answer of the settlement gives the next time %v (%t), want %d", ans.NextDue.Date, ans.NextDue.Date.IsSome(), want)
				}
				if got, want := e.ready[c.ID], map[bool]int{true: 1, false: 0}[atCap]; got != want {
					t.Fatalf("the settlement made the Consumer ready %d times, want %d", got, want)
				}
				if atCap {
					if got := e.deliver(t, c, 1); len(got) != 1 || tenantID(got[0].Tenant) != "b" {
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
		},
			DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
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

// A run alone that waits for the apply of the entries before it fails with
// LEADER_UNAVAILABLE when the term ends, and does not wait for an apply
// that does not come.
func TestARunAloneFailsWhenTheTermEndsDuringItsWaitForTheApply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newJournal(4)
		a := Start(Config{Journal: j, Clock: fixedClock{}, Floor: 4, WaitApplied: func(lsn logentry.LSN) <-chan struct{} {
			if lsn <= 4 {
				return closedChan()
			}
			return make(chan struct{})
		},
			DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		commit(t, a, write(4, "a"))
		errs := make(chan error, 1)
		go func() {
			_, err := a.Alone(t.Context())
			errs <- err
		}()
		synctest.Wait()
		if len(errs) != 0 {
			t.Fatal("the run alone began before the shard applied the last entry")
		}
		a.StopWaiting()
		synctest.Wait()
		if len(errs) == 0 {
			t.Fatal("the run alone still waits for the apply after the end of the term")
		}
		if err := <-errs; !hasReason(err, reasons.LeaderUnavailable) {
			t.Fatalf("the run alone at the end of the term = %v, want LEADER_UNAVAILABLE", err)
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
		ans, err := e.a.Commit(ctx, Request{Snapshot: e.j.last, StreamOps: []commitrequest.StreamOp{commitrequest.ConsumerDeliver{Stream: drop.Stream, Consumer: drop.ID, Max: 5}}, BaseCatalogVersion: ids.CatalogVersion(e.a.catalog)})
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
	span := consumerkey.ConsumerStateGroupSpan(drop.ID)
	e.changeCatalog(t, newTestSet().add(keep), logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	e.a.afterRetry = nil
	if yields == 0 {
		t.Error("the drop of the Consumer let no other request run between its entries")
	}
	if n := e.stateKeys(drop); n != 0 {
		t.Errorf("after the drop, the Consumer has %d keys of its state, want none", n)
	}
}

// A SEEK, a REDRIVE, a DELETE FROM dead_letters(), and an INSERT INTO
// dead_letters() of a Consumer between the entries of its drop abort on a
// conflict, also in a run alone, so that they run again once the drop has
// its answer. They fail with no defect, and write nothing.
func TestTheOperationsOfAConsumerBetweenTheEntriesOfItsDropAbort(t *testing.T) {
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
	ds := e.deliver(t, drop, 1)
	if len(ds) != 1 {
		t.Fatalf("the Consumer delivered %d events before its drop, want 1", len(ds))
	}
	d := ds[0]
	ops := map[string]commitrequest.StreamOp{
		"SEEK": seekOf(drop, tenantID(d.Tenant), commitrequest.SeekEarliest, 0, 0),
		"REDRIVE": commitrequest.ConsumerRedrive{Stream: drop.Stream, Consumer: drop.ID, Tenant: d.Tenant,
			Items: []commitrequest.DeadLetter{{EventID: d.EventID}}},
		"DELETE FROM dead_letters()": commitrequest.ConsumerDeleteDLQ{Stream: drop.Stream, Consumer: drop.ID, Tenant: d.Tenant,
			Items: []commitrequest.DeadLetter{{EventID: d.EventID}}},
		"INSERT INTO dead_letters()": commitrequest.ConsumerInsertDLQ{Stream: drop.Stream, Consumer: drop.ID, Reason: consumerkey.DeadLetterMaxDeliver,
			Event: logentry.StreamEvent{EventID: [16]byte{0x09, 15: 1}, HasTenant: d.Tenant.HasTenant(), TenantTypeID: d.Tenant.TypeID(), Tenant: tenantID(d.Tenant), Payload: logentry.NewEventBytes([]byte("x"))}},
	}
	checked, inner := map[string]bool{}, false
	e.a.afterRetry = func(ctx context.Context) {
		if inner {
			return
		}
		inner = true
		defer func() { inner = false }()
		for name, op := range ops {
			for _, alone := range []bool{false, true} {
				before := e.j.last
				req := Request{Snapshot: e.j.last, StreamOps: []commitrequest.StreamOp{op}, BaseCatalogVersion: ids.CatalogVersion(e.a.catalog)}
				var ans Answer
				var err error
				if alone {
					r, aerr := e.a.Alone(ctx)
					if aerr != nil {
						t.Fatal(aerr)
					}
					req.Snapshot = r.LSN()
					ans, err = r.Commit(ctx, req)
				} else {
					ans, err = e.a.Commit(ctx, req)
				}
				if err != nil || ans.Kind != Aborted || ans.Reason != commitrequest.Conflict {
					t.Errorf("the %s (alone %t) between the entries of the drop = %+v, %v, want an abort on a conflict", name, alone, ans, err)
				}
				if e.j.last != before {
					t.Errorf("the %s (alone %t) between the entries of the drop appended up to the LSN %d after %d", name, alone, e.j.last, before)
				}
				checked[name] = true
			}
		}
	}
	span := consumerkey.ConsumerStateGroupSpan(drop.ID)
	e.changeCatalog(t, newTestSet().add(keep), logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	e.a.afterRetry = nil
	if len(checked) != len(ops) {
		t.Fatalf("the operations between the entries of the drop were %v, want each of %d", checked, len(ops))
	}
	if n := e.stateKeys(drop); n != 0 {
		t.Errorf("after the drop, the Consumer has %d keys of its state, want none", n)
	}
}

// A drop of a Consumer whose first step needs state that the cache does not
// hold, and whose request then fails before its entry, leaves the Consumer
// as it was: it is not dropping, and it delivers.
func TestADropOfAConsumerThatFailsBeforeItsEntryLeavesTheConsumerServing(t *testing.T) {
	keep, drop := testConsumer(10, 1), testConsumer(11, 1)
	e := newConsumerEnv(newTestSet().add(keep).add(drop))
	e.mustCommit(t, e.event(1, "a", ""), e.event(1, "b", ""))
	if got := e.deliver(t, drop, 1); len(got) != 1 {
		t.Fatalf("the Consumer delivered %d events before its drop, want 1", len(got))
	}
	e.dropStreamCache()
	failure := errors.New("a test failure of the reads of the state")
	retries := 0
	e.a.afterRetry = func(context.Context) {
		retries++
		e.cs.readErr = failure
	}
	span := consumerkey.ConsumerStateGroupSpan(drop.ID)
	_, err := e.a.Commit(t.Context(), Request{
		Snapshot: e.j.last, Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}},
		BaseCatalogVersion: ids.CatalogVersion(e.a.catalog), CatalogChange: opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(e.a.catalog + 1))}),
	})
	e.a.afterRetry = nil
	e.cs.readErr = nil
	if !errors.Is(err, failure) || retries != 1 {
		t.Fatalf("the drop = %v after %d tries again, want the failure of the reads after 1", err, retries)
	}
	if s := e.a.streams.cons.scheds[drop.ID]; s == nil || s.dropFence.Active() {
		t.Fatalf("after the drop that failed, the scheduler of the Consumer is %+v, want one that is not dropping", s)
	}
	if got := e.deliver(t, drop, 1); len(got) != 1 {
		t.Errorf("after the drop that failed, the Consumer delivered %d events, want 1", len(got))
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
