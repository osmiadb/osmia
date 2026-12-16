package node

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// orderTransport is an outboxTransport that records each send of a group
// that starts while a send of the same group is in flight. When met is not
// nil, each store waits until the stores of two senders started, so that a
// delivery that runs one shard at a time never ends.
type orderTransport struct {
	outboxTransport
	mu       sync.Mutex
	inFlight map[keyspace.OutboxGroup]bool
	senders  map[keyspace.Tenant]bool
	met      chan struct{}
	closed   bool
	overlaps []keyspace.OutboxGroup
}

func (o *orderTransport) deliver(ctx context.Context, s outboxSend) (outboxReceipt, error) {
	o.mu.Lock()
	if o.inFlight[s.group] {
		o.overlaps = append(o.overlaps, s.group)
	}
	o.inFlight[s.group] = true
	o.senders[s.group.Src] = true
	if o.met != nil && len(o.senders) >= 2 && !o.closed {
		close(o.met)
		o.closed = true
	}
	met := o.met
	o.mu.Unlock()
	if met != nil {
		<-met
	}
	r, err := o.outboxTransport.deliver(ctx, s)
	o.mu.Lock()
	delete(o.inFlight, s.group)
	o.mu.Unlock()
	return r, err
}

// checkGroupOrder fails the test unless the target to holds for the
// receiver dst the events of each group of groups, by the tag of their
// IDs, in the order of their emits.
func checkGroupOrder(t *testing.T, n *Node, to asyncTarget, dst string, groups map[byte][][16]byte) {
	t.Helper()
	got := map[byte][][16]byte{}
	for _, ev := range storedEvents(t, shardOf(n, dst), to.id) {
		if ev.HasTenant != (dst != "") || ev.Tenant != dst {
			continue
		}
		got[ev.EventID[1]] = append(got[ev.EventID[1]], ev.EventID)
	}
	for tag, ids := range groups {
		if fmt.Sprint(got[tag]) != fmt.Sprint(ids) {
			t.Errorf("the target %s holds %d events of the group %c for %q, want its %d events in the order of their emits", to.name, len(got[tag]), tag, dst, len(ids))
		}
	}
}

// The delivery of each Data Shard runs at the same time as the others in
// the free mode of the executor: the stores of two senders overlap. A
// delivery that runs one shard at a time never ends its first store, so the
// test does not end. In the free mode and in
// the stepped mode with a random order of the steps, the events of each
// group arrive in the order of their emits, over several batches, and no
// two sends of one group overlap.
func TestTheDeliveriesOfTheShardsRunAtOnceInTheOrderOfEachGroup(t *testing.T) {
	for _, mode := range []string{"free", "stepped"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				v := clock.NewVirtual(clock.Real{})
				opts := background.Options{Clock: v}
				if mode == "stepped" {
					rng := rand.New(rand.NewPCG(1, 2))
					opts.Stepped, opts.Pick = true, func(ready []string) int { return rng.IntN(len(ready)) }
				}
				ex := background.New(opts)
				t.Cleanup(func() {
					if err := ex.Close(); err != nil {
						t.Error(err)
					}
				})
				n := leadNode(t, Options{InMemory: true, Clock: v, Executor: ex})
				events, jobs := outboxTargets(t, n)
				ts := distinctTenants(t, 4)
				a, b, c, d := ts[0], ts[1], ts[2], ts[3]
				ot := &orderTransport{outboxTransport: n.outbox.t, inFlight: map[keyspace.OutboxGroup]bool{}, senders: map[keyspace.Tenant]bool{}}
				if mode == "free" {
					ot.met = make(chan struct{})
				}
				n.outbox.t = ot
				type group struct {
					src, dst string
					to       asyncTarget
				}
				groups := map[byte]group{
					'a': {a, c, events}, 'b': {a, d, events}, 'c': {b, c, events},
					'd': {"", c, events}, 'e': {a, "", jobs}, 'f': {b, "", jobs},
				}
				ids := map[byte][][16]byte{}
				for round := range 3 {
					for _, tag := range []byte("abcdef") {
						gr := groups[tag]
						count := 100
						if gr.to.id == jobs.id {
							count = 2
						}
						ids[tag] = append(ids[tag], emitAsyncIDs(t, n, gr.src, gr.to, gr.dst, count, func(i int) [16]byte {
							return [16]byte{0x0a, tag, 13: byte(round), 14: byte(i >> 8), 15: byte(i)}
						})...)
					}
				}
				ex.RunUntilQuiet()
				byTarget := map[string]map[byte][][16]byte{}
				for tag, gr := range groups {
					key := gr.to.name + "/" + gr.dst
					if byTarget[key] == nil {
						byTarget[key] = map[byte][][16]byte{}
					}
					byTarget[key][tag] = ids[tag]
				}
				for _, gr := range groups {
					checkGroupOrder(t, n, gr.to, gr.dst, byTarget[gr.to.name+"/"+gr.dst])
				}
				ot.mu.Lock()
				defer ot.mu.Unlock()
				if len(ot.overlaps) != 0 {
					t.Errorf("the sends of the groups %v overlapped with another send of the same group", ot.overlaps)
				}
			})
		})
	}
}

// stallTransport is an outboxTransport that fails each store to a receiver
// of stall with its error, and counts the stores of each group.
type stallTransport struct {
	outboxTransport
	mu    sync.Mutex
	stall map[keyspace.Tenant]reasons.Error
	tries map[keyspace.OutboxGroup]int
}

func (st *stallTransport) deliver(ctx context.Context, s outboxSend) (outboxReceipt, error) {
	st.mu.Lock()
	st.tries[s.group]++
	r, stalled := st.stall[s.group.Dst]
	st.mu.Unlock()
	if stalled {
		return outboxReceipt{}, dberr.New(r, "the test holds the receiver")
	}
	return st.outboxTransport.deliver(ctx, s)
}

// takeTries returns the stores of each group since the last call.
func (st *stallTransport) takeTries() map[keyspace.OutboxGroup]int {
	st.mu.Lock()
	defer st.mu.Unlock()
	out := st.tries
	st.tries = map[keyspace.OutboxGroup]int{}
	return out
}

// A shard with more than maxOutboxActiveGroupsPerShard groups that wait
// keeps the state of maxOutboxActiveGroupsPerShard of them, and the waits of
// the others in its summary: a group that moves events makes the passes of
// the shard come at once, and they do not try the groups that wait before
// their backoffs end, also the groups without a state. The group that moves
// events delivers each of its events. system.outbox shows for each group
// the reason of its own last try, or none for a group without a state, and
// never the reason of another group.
func TestManyWaitingGroupsDoNotSpinAndKeepTheirOwnReasons(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		n := streamNode(t, v, nil)
		events, jobs := outboxTargets(t, n)
		a := distinctTenants(t, 1)[0]
		sh := shardOf(n, a)
		const stalled = 5000
		st := &stallTransport{outboxTransport: n.outbox.t, stall: map[keyspace.Tenant]reasons.Error{}, tries: map[keyspace.OutboxGroup]int{}}
		n.outbox.t = st
		reasonOf := map[keyspace.OutboxGroup]reasons.Error{}
		for i := 0; i < stalled; i += 500 {
			var ops []commitrequest.StreamOp
			for j := range 500 {
				dst := fmt.Sprintf("stalled-%04d", i+j)
				r := reasons.BufferFull
				if (i+j)%2 == 1 {
					r = reasons.TenantQuotaExceeded
				}
				st.stall[tenantOf(dst)] = r
				reasonOf[keyspace.OutboxGroup{Src: tenantOf(a), Dst: tenantOf(dst), Target: uint64(events.id)}] = r
				ops = append(ops, commitrequest.OutboxEmit{
					Dst: tenantOf(dst), Target: uint64(events.id), TargetKind: events.kind, TargetSchema: catalog.PublicName, TargetName: events.name,
					Payload: keyspace.OutboxPayload{EventID: [16]byte{0x0c, 12: byte((i + j) >> 8), 13: byte(i + j)}, CatalogVersion: uint64(sh.catalogVersion()), Columns: eventPayload(t, events.schema, dst, []byte("s"))},
				})
			}
			commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), Tenant: tenantOf(a), StreamOps: ops, Catalog: sh.catalogVersion()})
		}
		n.outbox.wakeEmit(sh)
		healthy := keyspace.OutboxGroup{Src: tenantOf(a), Dst: keyspace.NoTenant(), Target: uint64(jobs.id)}
		checkReasons := func(when string) {
			t.Helper()
			own := 0
			for g, want := range reasonOf {
				r, ok := n.outbox.lastError(sh.id, g)
				switch {
				case ok && r == want.Reason():
					own++
				case ok:
					t.Fatalf("%s, system.outbox shows %q for a group whose last try failed with %s", when, r, want.Reason())
				}
			}
			if own != maxOutboxActiveGroupsPerShard {
				t.Errorf("%s, %d groups show the reason of their last try, want %d", when, own, maxOutboxActiveGroupsPerShard)
			}
			if r, ok := n.outbox.lastError(sh.id, healthy); ok {
				t.Errorf("%s, system.outbox shows %q for the group that moves events", when, r)
			}
		}
		backgroundtest.RunFor(t, n.o.Executor, v, 3*time.Second)
		if tries := st.takeTries(); len(tries) != stalled {
			t.Fatalf("the passes of %v tried %d groups, want %d", 3*time.Second, len(tries), stalled)
		}
		checkReasons("after the first passes")

		var ids [][16]byte
		const sends = 20
		for k := range sends {
			ids = append(ids, emitAsync(t, n, a, jobs, "", byte('A'+k), 1)...)
			backgroundtest.RunFor(t, n.o.Executor, v, 100*time.Millisecond)
		}
		backgroundtest.RunFor(t, n.o.Executor, v, outboxRetryMax)
		checkStored(t, n, jobs, "", ids)
		elapsed := sends*100*time.Millisecond + outboxRetryMax
		most := int(elapsed/outboxRetryMax) + 2
		tries := st.takeTries()
		for g := range reasonOf {
			if tries[g] > most {
				t.Fatalf("a group that waits was tried %d times in %v, want at most %d", tries[g], elapsed, most)
			}
		}
		checkReasons("after the sends of the other group")
	})
}

// wakeCounts returns the wakes of the delivery of each shard, by its ID,
// and the wakes of the upkeep.
func wakeCounts(e *outboxEngine) (map[string]uint64, uint64) {
	out := map[string]uint64{}
	for _, s := range e.order {
		out[s.sh.id] = s.wakes.Load()
	}
	return out, e.upkeepWakes.Load()
}

// A commit that can leave room in a target wakes only the delivery of the
// shards with a group that waits for room in that target for that
// receiver, and ends the backoff of the group, which then delivers with no
// move of the clock. A settlement of an event of a Consumer of a Stream
// leaves no room, and wakes neither the delivery nor the upkeep.
func TestARoomWakesOnlyTheGroupsThatWaitForIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		e := n.outbox
		events, jobs := outboxTargets(t, n)
		ts := distinctTenants(t, 2)
		a, b := ts[0], ts[1]
		st := &stallTransport{outboxTransport: n.outbox.t, stall: map[keyspace.Tenant]reasons.Error{tenantOf(b): reasons.TenantQuotaExceeded, keyspace.NoTenant(): reasons.BufferFull}, tries: map[keyspace.OutboxGroup]int{}}
		n.outbox.t = st
		toB := emitAsync(t, n, a, events, b, 'b', 2)
		toJobs := emitAsync(t, n, a, jobs, "", 'q', 2)
		n.o.Executor.RunUntilQuiet()
		sender := shardOf(n, a)
		committed := commitrequest.Answer{Kind: commitrequest.Committed}
		wakes := func(sh *shardUnit, op commitrequest.StreamOp) (map[string]uint64, uint64) {
			t.Helper()
			before, upkeep := wakeCounts(e)
			n.wakeForWork(sh, commitrequest.Request{StreamOps: []commitrequest.StreamOp{op}}, committed, nil)
			after, upkeepAfter := wakeCounts(e)
			woken := map[string]uint64{}
			for id, w := range after {
				if w != before[id] {
					woken[id] = w - before[id]
				}
			}
			return woken, upkeepAfter - upkeep
		}

		bID, _ := tenantOf(b).ID()
		streamSettle := commitrequest.ConsumerSettle{Stream: logentry.StreamID(events.id), Consumer: uint64(events.id) + 1000, HasTenant: true, TenantTypeID: testTenantType, Tenant: bID, Action: commitrequest.SettleAck}
		if woken, upkeep := wakes(shardOf(n, b), streamSettle); len(woken) != 0 || upkeep != 0 {
			t.Errorf("a settlement of a Consumer of a Stream woke the deliveries %v and the upkeep %d times, want none", woken, upkeep)
		}
		other := commitrequest.ConsumerSettle{Stream: logentry.StreamID(jobs.id), Consumer: uint64(jobs.id), HasTenant: true, TenantTypeID: testTenantType, Tenant: bID, Action: commitrequest.SettleAck}
		if room, _ := outboxRoomOf(n.global, other); e.senders[sender.id].waits(room.bucket()) {
			t.Fatal("the bucket of the room of the Queue for another receiver is the bucket of a group that waits; the test needs another one")
		}
		if woken, upkeep := wakes(n.global, other); len(woken) != 0 || upkeep != 0 {
			t.Errorf("a settlement of the Queue for a receiver with no group that waits woke the deliveries %v and the upkeep %d times, want none", woken, upkeep)
		}

		delete(st.stall, keyspace.NoTenant())
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, jobs, "", nil)
		queueSettle := commitrequest.ConsumerSettle{Stream: logentry.StreamID(jobs.id), Consumer: uint64(jobs.id), Action: commitrequest.SettleAck}
		woken, upkeep := wakes(n.global, queueSettle)
		if len(woken) != 1 || woken[sender.id] == 0 || upkeep != 0 {
			t.Errorf("a settlement of the Queue woke the deliveries %v and the upkeep %d times, want the delivery of shard %q alone", woken, upkeep, sender.id)
		}
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, jobs, "", toJobs)

		delete(st.stall, tenantOf(b))
		truncate := commitrequest.StreamTruncate{Stream: logentry.StreamID(events.id), HasTenant: true, TenantTypeID: testTenantType, Tenant: bID}
		if woken, _ := wakes(shardOf(n, b), truncate); len(woken) != 1 || woken[sender.id] == 0 {
			t.Errorf("a TRUNCATE of the Stream for the receiver woke the deliveries %v, want the delivery of shard %q alone", woken, sender.id)
		}
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, events, b, toB)
	})
}

// The operations of an entry that can leave room in a target name the
// target, and the receiver or every receiver of the shard of the entry.
func TestTheRoomOfAnOperation(t *testing.T) {
	sh := &shardUnit{id: "shard_3"}
	shop := keyspace.ForTenant(5, "shop")
	for _, c := range []struct {
		op   commitrequest.StreamOp
		want outboxRoom
		ok   bool
	}{
		{commitrequest.ConsumerSettle{Stream: 7, Consumer: 8, HasTenant: true, TenantTypeID: 5, Tenant: "shop"}, outboxRoom{}, false},
		{commitrequest.ConsumerSettle{Stream: 7, Consumer: 7, HasTenant: true, TenantTypeID: 5, Tenant: "shop"}, outboxRoom{shard: "shard_3", target: 7, tenant: shop}, true},
		{commitrequest.ConsumerSettle{Stream: 7, Consumer: 7}, outboxRoom{shard: "shard_3", target: 7, tenant: keyspace.NoTenant()}, true},
		{commitrequest.StreamTruncate{Stream: 9}, outboxRoom{shard: "shard_3", target: 9, tenant: keyspace.NoTenant()}, true},
		{commitrequest.StreamPurgeTenant{Stream: 9, TenantTypeID: 5, Tenant: "shop"}, outboxRoom{shard: "shard_3", target: 9, tenant: shop}, true},
		{commitrequest.StreamExpire{Stream: 9, MaxAgeMicros: 1}, outboxRoom{shard: "shard_3", target: 9, anyTenant: true}, true},
		{commitrequest.TenantPurge{TenantTypeID: 5, Tenant: "shop"}, outboxRoom{}, false},
		{commitrequest.OutboxEmit{}, outboxRoom{}, false},
	} {
		got, ok := outboxRoomOf(sh, c.op)
		if ok != c.ok || got != c.want {
			t.Errorf("outboxRoomOf(%T %+v) = %+v, %v, want %+v, %v", c.op, c.op, got, ok, c.want, c.ok)
		}
	}
}

// A wake after the disk of a shard has room again ends the backoffs of the
// groups whose receiver the shard holds, and of the groups of the shard,
// with no move of the clock; a wake of another shard does not.
func TestAWakeOfADiskThatHasRoomEndsTheBackoffsOfItsShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		events, _ := outboxTargets(t, n)
		ts := distinctTenants(t, 3)
		a, b, c := ts[0], ts[1], ts[2]
		for _, all := range []bool{false, true} {
			ft := &failingTransport{outboxTransport: n.outbox.t, failStore: true}
			n.outbox.t = ft
			tag := byte('d')
			if all {
				tag = 'e'
			}
			ids := emitAsync(t, n, a, events, b, tag, 2)
			n.o.Executor.RunUntilQuiet()
			ft.failStore = false
			n.o.Executor.RunUntilQuiet()
			if !all {
				n.outbox.wakeDiskRecovered(shardOf(n, c).id)
				n.o.Executor.RunUntilQuiet()
				checkStored(t, n, events, b, nil)
				n.outbox.wakeDiskRecovered(shardOf(n, b).id)
			} else {
				n.outbox.wakeAllDiskRecovered()
			}
			n.o.Executor.RunUntilQuiet()
			want := ids
			if all {
				want = append(emitAsyncIDsOf('d', 2), ids...)
			}
			checkStored(t, n, events, b, want)
			n.outbox.t = ft.outboxTransport
		}
	})
}

// emitAsyncIDsOf returns the IDs that emitAsync gives count events with the
// tag tag.
func emitAsyncIDsOf(tag byte, count int) [][16]byte {
	var out [][16]byte
	for i := range count {
		out = append(out, [16]byte{0x0a, tag, 14: byte(i >> 8), 15: byte(i)})
	}
	return out
}
