package node

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/outbox"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// orderTransport is an outbox.Transport that records each send of a group
// that starts while a send of the same group is in flight. When met is not
// nil, each store waits until the stores of two senders started, so that a
// delivery that runs one shard at a time never ends.
type orderTransport struct {
	outbox.Transport
	mu       sync.Mutex
	inFlight map[outboxkey.OutboxGroup]bool
	senders  map[keyspace.Tenant]bool
	met      chan struct{}
	closed   bool
	overlaps []outboxkey.OutboxGroup
}

func (o *orderTransport) Deliver(ctx context.Context, s outbox.Send) (outbox.Receipt, error) {
	o.mu.Lock()
	if o.inFlight[s.Group] {
		o.overlaps = append(o.overlaps, s.Group)
	}
	o.inFlight[s.Group] = true
	o.senders[s.Group.Src] = true
	if o.met != nil && len(o.senders) >= 2 && !o.closed {
		close(o.met)
		o.closed = true
	}
	met := o.met
	o.mu.Unlock()
	if met != nil {
		<-met
	}
	r, err := o.Transport.Deliver(ctx, s)
	o.mu.Lock()
	delete(o.inFlight, s.Group)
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
				ot := &orderTransport{Transport: n.outbox.Transport(), inFlight: map[outboxkey.OutboxGroup]bool{}, senders: map[keyspace.Tenant]bool{}}
				if mode == "free" {
					ot.met = make(chan struct{})
				}
				n.outbox.SetTransport(ot)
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

// stallTransport is an outbox.Transport that fails each store to a receiver
// of stall with its error, and counts the stores of each group.
type stallTransport struct {
	outbox.Transport
	mu    sync.Mutex
	stall map[keyspace.Tenant]reasons.Error
	tries map[outboxkey.OutboxGroup]int
}

func (st *stallTransport) Deliver(ctx context.Context, s outbox.Send) (outbox.Receipt, error) {
	st.mu.Lock()
	st.tries[s.Group]++
	r, stalled := st.stall[s.Group.Dst]
	st.mu.Unlock()
	if stalled {
		return outbox.Receipt{}, dberr.New(r, "the test holds the receiver")
	}
	return st.Transport.Deliver(ctx, s)
}

// takeTries returns the stores of each group since the last call.
func (st *stallTransport) takeTries() map[outboxkey.OutboxGroup]int {
	st.mu.Lock()
	defer st.mu.Unlock()
	out := st.tries
	st.tries = map[outboxkey.OutboxGroup]int{}
	return out
}

// A shard with more groups that wait than the bound of the states of a
// shard keeps the state of as many of them as the bound, and the waits of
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
		n.outbox.SetActiveMax(testOutboxActiveMax)
		events, jobs := outboxTargets(t, n)
		a := distinctTenants(t, 1)[0]
		sh := shardOf(n, a)
		const stalled = testOutboxActiveMax + testOutboxActiveMax/4
		st := &stallTransport{Transport: n.outbox.Transport(), stall: map[keyspace.Tenant]reasons.Error{}, tries: map[outboxkey.OutboxGroup]int{}}
		n.outbox.SetTransport(st)
		reasonOf := map[outboxkey.OutboxGroup]reasons.Error{}
		var ops []commitrequest.StreamOp
		for i := range stalled {
			dst := fmt.Sprintf("stalled-%04d", i)
			r := reasons.BufferFull
			if i%2 == 1 {
				r = reasons.TenantQuotaExceeded
			}
			st.stall[tenantOf(dst)] = r
			reasonOf[outboxkey.OutboxGroup{Src: tenantOf(a), Dst: tenantOf(dst), Target: events.id}] = r
			ops = append(ops, commitrequest.OutboxEmit{
				Dst: tenantOf(dst), Target: events.id, TargetKind: events.kind, TargetSchema: targetIdent(catalog.PublicName), TargetName: targetIdent(events.name),
				Payload: outboxkey.OutboxPayload{EventID: [16]byte{0x0c, 12: byte(i >> 8), 13: byte(i)}, CatalogVersion: ids.CatalogVersion(sh.catalogVersion()), Columns: eventPayload(t, events.schema, dst, []byte("s"))},
			})
		}
		commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), Tenant: tenantOf(a), StreamOps: ops, BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion())})
		n.outbox.WakeEmit(sh.id)
		healthy := outboxkey.OutboxGroup{Src: tenantOf(a), Dst: keyspace.NoTenant(), Target: jobs.id}
		checkReasons := func(when string) {
			t.Helper()
			own := 0
			for g, want := range reasonOf {
				r, ok := n.outbox.LastError(sh.id, g)
				switch {
				case ok && r == want.Reason():
					own++
				case ok:
					t.Fatalf("%s, system.outbox shows %q for a group whose last try failed with %s", when, r, want.Reason())
				}
			}
			if own != testOutboxActiveMax {
				t.Errorf("%s, %d groups show the reason of their last try, want %d", when, own, testOutboxActiveMax)
			}
			if r, ok := n.outbox.LastError(sh.id, healthy); ok {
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
		backgroundtest.RunFor(t, n.o.Executor, v, outbox.RetryMax)
		checkStored(t, n, jobs, "", ids)
		elapsed := sends*100*time.Millisecond + outbox.RetryMax
		most := int(elapsed/outbox.RetryMax) + 2
		tries := st.takeTries()
		for g := range reasonOf {
			if tries[g] > most {
				t.Fatalf("a group that waits was tried %d times in %v, want at most %d", tries[g], elapsed, most)
			}
		}
		checkReasons("after the sends of the other group")
	})
}

// A commit that can leave room in a target wakes only the delivery of the
// shards with a group that waits for room in that target for that
// receiver, and ends the backoff of the group, which then delivers with no
// move of the clock. A settlement of an event of a Consumer of a Stream
// leaves no room, and wakes neither the delivery nor the upkeep. The
// executor runs in the stepped mode, also with the flag -background-free,
// so that no step of a woken task runs between the counts of the wakes
// before and after a commit.
func TestARoomWakesOnlyTheGroupsThatWaitForIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := leadNode(t, manualExecutor(t, Options{InMemory: true, Clock: clock.NewVirtual(clock.Real{})}))
		e := n.outbox
		events, jobs := outboxTargets(t, n)
		ts := distinctTenants(t, 2)
		a, b := ts[0], ts[1]
		st := &stallTransport{Transport: n.outbox.Transport(), stall: map[keyspace.Tenant]reasons.Error{tenantOf(b): reasons.TenantQuotaExceeded, keyspace.NoTenant(): reasons.BufferFull}, tries: map[outboxkey.OutboxGroup]int{}}
		n.outbox.SetTransport(st)
		toB := emitAsync(t, n, a, events, b, 'b', 2)
		toJobs := emitAsync(t, n, a, jobs, "", 'q', 2)
		n.o.Executor.RunUntilQuiet()
		sender := shardOf(n, a)
		committed := commitrequest.Answer{Kind: commitrequest.Committed}
		wakes := func(sh *shardUnit, op commitrequest.StreamOp) (map[ids.ShardID]uint64, uint64) {
			t.Helper()
			before, upkeep := e.WakeCounts()
			n.streamUpkeep.WakeForCommit(sh.id, commitrequest.Request{StreamOps: []commitrequest.StreamOp{op}}, committed, nil)
			after, upkeepAfter := e.WakeCounts()
			woken := map[ids.ShardID]uint64{}
			for id, w := range after {
				if w != before[id] {
					woken[id] = w - before[id]
				}
			}
			return woken, upkeepAfter - upkeep
		}

		bID, _ := tenantOf(b).ID()
		streamSettle := commitrequest.ConsumerSettle{Stream: events.id, Consumer: ids.ObjectID(uint64(events.id) + 1000), Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), bID), Action: commitrequest.SettleAck}
		if woken, upkeep := wakes(shardOf(n, b), streamSettle); len(woken) != 0 || upkeep != 0 {
			t.Errorf("a settlement of a Consumer of a Stream woke the deliveries %v and the upkeep %d times, want none", woken, upkeep)
		}
		other := commitrequest.ConsumerSettle{Stream: jobs.id, Consumer: jobs.id, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), bID), Action: commitrequest.SettleAck}
		if room, _ := outbox.RoomOf(n.global.id, other); e.WaitsForRoom(sender.id, room) {
			t.Fatal("the bucket of the room of the Queue for another receiver is the bucket of a group that waits; the test needs another one")
		}
		if woken, upkeep := wakes(n.global, other); len(woken) != 0 || upkeep != 0 {
			t.Errorf("a settlement of the Queue for a receiver with no group that waits woke the deliveries %v and the upkeep %d times, want none", woken, upkeep)
		}

		delete(st.stall, keyspace.NoTenant())
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, jobs, "", nil)
		queueSettle := commitrequest.ConsumerSettle{Stream: jobs.id, Consumer: jobs.id, Action: commitrequest.SettleAck}
		woken, upkeep := wakes(n.global, queueSettle)
		if len(woken) != 1 || woken[sender.id] == 0 || upkeep != 0 {
			t.Errorf("a settlement of the Queue woke the deliveries %v and the upkeep %d times, want the delivery of shard %q alone", woken, upkeep, sender.id)
		}
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, jobs, "", toJobs)

		delete(st.stall, tenantOf(b))
		truncate := commitrequest.StreamTruncate{Stream: events.id, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), bID)}
		if woken, _ := wakes(shardOf(n, b), truncate); len(woken) != 1 || woken[sender.id] == 0 {
			t.Errorf("a TRUNCATE of the Stream for the receiver woke the deliveries %v, want the delivery of shard %q alone", woken, sender.id)
		}
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, events, b, toB)
	})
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
			ft := &failingTransport{Transport: n.outbox.Transport(), failStore: true}
			n.outbox.SetTransport(ft)
			tag := byte('d')
			if all {
				tag = 'e'
			}
			ids := emitAsync(t, n, a, events, b, tag, 2)
			n.o.Executor.RunUntilQuiet()
			ft.failStore = false
			n.o.Executor.RunUntilQuiet()
			if !all {
				n.outbox.WakeDiskRecovered(shardOf(n, c).id)
				n.o.Executor.RunUntilQuiet()
				checkStored(t, n, events, b, nil)
				n.outbox.WakeDiskRecovered(shardOf(n, b).id)
			} else {
				n.outbox.WakeAllDiskRecovered()
			}
			n.o.Executor.RunUntilQuiet()
			want := ids
			if all {
				want = append(emitAsyncIDsOf('d', 2), ids...)
			}
			checkStored(t, n, events, b, want)
			n.outbox.SetTransport(ft.Transport)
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

// testOutboxActiveMax is the bound of the states of a shard of the tests of
// the summary. The bound of the server is larger, and the summary works the
// same at each bound: a smaller one makes the shard reach it with fewer
// commits.
const testOutboxActiveMax = 128

// overflowEnv is a node whose shard keeps the state of testOutboxActiveMax
// groups that wait for a wake, and whose
// group x, past that bound, waits for a backoff of the summary. Its
// executor runs in the stepped mode, also with the flag -background-free,
// so that the test can stop a pass between two steps.
type overflowEnv struct {
	n  *Node
	v  *clock.Virtual
	ex *background.Executor
	sh *shardUnit
	st *stallTransport
	x  outboxkey.OutboxGroup
	// xKey is the key of the group x, which comes before the keys of the
	// other groups.
	xKey []byte
}

// newOverflowEnv returns an overflowEnv whose group x failed with r once.
func newOverflowEnv(t *testing.T, r reasons.Error) *overflowEnv {
	t.Helper()
	v := clock.NewVirtual(clock.Real{})
	ex := background.New(background.Options{Clock: v, Stepped: true})
	t.Cleanup(func() {
		if err := ex.Close(); err != nil {
			t.Error(err)
		}
	})
	n := leadNode(t, Options{InMemory: true, Clock: v, Executor: ex})
	n.outbox.SetActiveMax(testOutboxActiveMax)
	events, _ := outboxTargets(t, n)
	a := distinctTenants(t, 1)[0]
	sh := shardOf(n, a)
	st := &stallTransport{Transport: n.outbox.Transport(), stall: map[keyspace.Tenant]reasons.Error{}, tries: map[outboxkey.OutboxGroup]int{}}
	n.outbox.SetTransport(st)
	var ops []commitrequest.StreamOp
	for i := range testOutboxActiveMax {
		dst := fmt.Sprintf("held-%04d", i)
		st.stall[tenantOf(dst)] = reasons.TenantFenced
		ops = append(ops, commitrequest.OutboxEmit{
			Dst: tenantOf(dst), Target: events.id, TargetKind: events.kind, TargetSchema: targetIdent(catalog.PublicName), TargetName: targetIdent(events.name),
			Payload: outboxkey.OutboxPayload{EventID: [16]byte{0x0d, 12: byte(i >> 8), 13: byte(i)}, CatalogVersion: ids.CatalogVersion(sh.catalogVersion()), Columns: eventPayload(t, events.schema, dst, []byte("h"))},
		})
	}
	commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), Tenant: tenantOf(a), StreamOps: ops, BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion())})
	n.outbox.WakeEmit(sh.id)
	ex.RunUntilQuiet()
	if sum := n.outbox.ShardSummary(sh.id); sum.Groups != testOutboxActiveMax {
		t.Fatalf("the shard keeps the state of %d groups, want %d", sum.Groups, testOutboxActiveMax)
	}
	x := outboxkey.OutboxGroup{Src: tenantOf(a), Dst: tenantOf("a"), Target: events.id}
	st.stall[x.Dst] = r
	st.takeTries()
	emitAsync(t, n, a, events, "a", 'x', 1)
	ex.RunUntilQuiet()
	if tries := st.takeTries(); len(tries) != 1 || tries[x] != 1 {
		t.Fatalf("the pass after the emit tried the groups %v, want the group x once", tries)
	}
	if _, ok := n.outbox.LastError(sh.id, x); ok || !n.outbox.ShardSummary(sh.id).OverflowUsed {
		t.Fatal("the group x has a state of its own, want its wait in the summary")
	}
	xKey, err := outboxkey.OutboxDestIndexKey(x)
	if err != nil {
		t.Fatal(err)
	}
	return &overflowEnv{n: n, v: v, ex: ex, sh: sh, st: st, x: x, xKey: xKey}
}

// passBeyondX wakes the delivery of the shard, and runs its steps until its
// pass read the key of the group x and goes on.
func (o *overflowEnv) passBeyondX(t *testing.T) {
	t.Helper()
	o.n.outbox.WakeEmit(o.sh.id)
	pass := o.n.outbox.ShardSummary(o.sh.id).Pass
	for {
		if _, ok := o.ex.Step(); !ok {
			t.Fatal("the executor has no step to run before the pass reads the key of the group x")
		}
		sum := o.n.outbox.ShardSummary(o.sh.id)
		if sum.Pass == pass {
			continue
		}
		if !sum.InPass {
			t.Fatal("the pass ended in the step that read the key of the group x; the test needs a later step")
		}
		if sum.Cursor != nil && bytes.Compare(sum.Cursor, o.xKey) >= 0 {
			return
		}
	}
}

// overflowCases are the backoffs of the summary: by the shard of the
// receiver, for LEADER_UNAVAILABLE, and by the bucket of the room, for
// BUFFER_FULL. room is the room of a commit whose wake ends the backoff,
// or the room of the receiver alone for a backoff that a room does not end.
var overflowCases = []struct {
	name   string
	reason reasons.Error
	room   func(o *overflowEnv) outbox.Room
}{
	{"by the shard of the receiver", reasons.LeaderUnavailable, func(o *overflowEnv) outbox.Room {
		return outbox.Room{Shard: shardOf(o.n, "a").id, Target: o.x.Target, Tenant: o.x.Dst}
	}},
	{"by the bucket of the room", reasons.BufferFull, func(o *overflowEnv) outbox.Room {
		return outbox.Room{Shard: shardOf(o.n, "a").id, Target: o.x.Target, AnyTenant: true}
	}},
}

// retryAt returns the end of the one backoff of the summary.
func (o *overflowEnv) retryAt(t *testing.T) time.Duration {
	t.Helper()
	at := o.n.outbox.ShardSummary(o.sh.id).Backoffs
	if len(at) != 1 {
		t.Fatalf("the summary has %d backoffs, want 1", len(at))
	}
	return at[0]
}

// A group past the bound of the states of a shard waits for a backoff of
// the summary: by the shard of the receiver for LEADER_UNAVAILABLE, and by
// the bucket of the room for BUFFER_FULL.
//
//   - A commit that can leave room for the group, during a pass after the
//     pass read the key of the group, does not lose its next try: the
//     commit wakes the delivery, or the backoff keeps its time. The commit
//     is an expiry of the events of the Stream for each receiver of the
//     shard of the receiver for a backoff by the bucket of the room, and a
//     commit that leaves room for the receiver for a backoff by the shard of
//     the receiver, which a room does not end.
//   - A backoff that ends during a pass, after the pass read the key of the
//     group, stays, and a later pass tries the group.
//   - After the group delivers its events, its backoff does not make the
//     delivery run a pass each outbox.RetryMin: the delivery rests.
func TestTheBackoffsOfTheSummaryEndOnceAndNeverStall(t *testing.T) {
	for _, tc := range overflowCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := newOverflowEnv(t, tc.reason)
				o.passBeyondX(t)
				o.n.outbox.WakeRoom(tc.room(o))
				o.ex.RunUntilQuiet()
				backgroundtest.RunFor(t, o.ex, o.v, 2*outbox.RetryMax)
				if tries := o.st.takeTries(); tries[o.x] == 0 {
					t.Fatalf("the group x was not tried again in %v after the room", 2*outbox.RetryMax)
				}

				delete(o.st.stall, o.x.Dst)
				at := o.retryAt(t)
				o.passBeyondX(t)
				if tries := o.st.takeTries(); tries[o.x] != 0 || o.ex.Elapsed() >= at {
					t.Fatal("the pass tried the group x, or its backoff ended before the pass; the test needs a pass that does not")
				}
				if _, err := o.v.Advance(at - o.ex.Elapsed() + outbox.RetryMin); err != nil {
					t.Fatal(err)
				}
				backgroundtest.RunFor(t, o.ex, o.v, outbox.RetryMax)
				if tries := o.st.takeTries(); tries[o.x] != 1 {
					t.Fatalf("the group x was tried %d times after its backoff ended during a pass, want 1", tries[o.x])
				}

				ran := backgroundtest.RunFor(t, o.ex, o.v, outbox.RetryMax)
				if steps := ran[string("outbox delivery "+o.sh.id)]; steps != 0 {
					t.Errorf("the delivery ran %d steps in %v after the group x delivered its events, want 0", steps, outbox.RetryMax)
				}
			})
		})
	}
}

// A pass after which the shard keeps the state of fewer than
// testOutboxActiveMax groups forgets the summary, and the group
// that a backoff of the summary held back does not stall: here the pass
// drops the state of a held group whose events DROP OUTBOX discarded, and
// each other group with a state waits for a wake. The delivery runs
// another pass at once, which tries the group, and then rests.
func TestAPassThatForgetsTheSummaryTriesTheGroupsThatItHeldBack(t *testing.T) {
	for _, tc := range overflowCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := newOverflowEnv(t, tc.reason)
				at := o.retryAt(t)
				delete(o.st.stall, o.x.Dst)
				sh := o.sh
				commitOn(t, sh, commitrequest.Request{
					Snapshot:           sh.log.CommittedLSN(),
					StreamOps:          []commitrequest.StreamOp{commitrequest.OutboxDrop{To: true, Tenant: tenantOf("held-0000"), Max: commitrequest.MaxOutboxDiscardEvents}},
					BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
				})
				o.n.outbox.WakeEmit(sh.id)
				o.ex.RunUntilQuiet()
				sum := o.n.outbox.ShardSummary(sh.id)
				kept, used := sum.Groups, sum.OverflowUsed
				if kept != testOutboxActiveMax-1 || used || o.ex.Elapsed() >= at {
					t.Fatalf("after the drop the shard keeps the state of %d groups and a summary %v at %v, want %d groups and no summary before %v", kept, used, o.ex.Elapsed(), testOutboxActiveMax-1, at)
				}

				if _, err := o.v.Advance(at - o.ex.Elapsed() + outbox.RetryMin); err != nil {
					t.Fatal(err)
				}
				backgroundtest.RunFor(t, o.ex, o.v, outbox.RetryMax)
				if tries := o.st.takeTries(); tries[o.x] != 1 {
					t.Fatalf("the group x was tried %d times after the pass forgot the summary, want 1", tries[o.x])
				}
				ran := backgroundtest.RunFor(t, o.ex, o.v, outbox.RetryMax)
				if steps := ran[string("outbox delivery "+sh.id)]; steps != 0 {
					t.Errorf("the delivery ran %d steps in %v after the group x delivered its events, want 0", steps, outbox.RetryMax)
				}
			})
		})
	}
}

// TestReceiverDiskFullHoldsDeliverAndRecoveryResumes verifies that DISK_FULL on
// a receiver holds OutboxDeliver with last_error_reason = "DISK_FULL", leaves
// cleanup ops allowed as DiskFullAllowInternal, and resumes immediately with
// zero loss and zero duplicates once diskMon transitions full -> false.
func TestReceiverDiskFullHoldsDeliverAndRecoveryResumes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vc := clock.NewVirtual(clock.Real{})
		disk := newTestDiskFS(1 << 40)
		n := leadNode(t, withExecutor(t, Options{FS: disk, Dir: "data", Clock: vc}))
		vc.Freeze()
		events, _ := outboxTargets(t, n)
		ts := distinctTenants(t, 2)
		a, b := ts[0], ts[1]

		// First deliver and retire one batch so we verify Retire/Ack/Sweep stay internal during DISK_FULL.
		firstIDs := emitAsync(t, n, a, events, b, 'f', 1)
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, events, b, firstIDs)

		// Pause outbox, emit a second batch while disk has room, then enter DISK_FULL before resuming.
		if err := commitOutboxPaused(t.Context(), n, true); err != nil {
			t.Fatal(err)
		}
		heldIDs := emitAsync(t, n, a, events, b, 'h', 3)
		n.o.Executor.RunUntilQuiet()
		stop := uint64(n.diskMon.StopBytes())
		disk.avail.Store(stop - 1)
		if err := n.RefreshDiskSpace(); err != nil {
			t.Fatal(err)
		}
		if !n.diskMon.IsDiskFull() {
			t.Fatal("expected node to enter DISK_FULL")
		}
		if err := commitOutboxPaused(t.Context(), n, false); err != nil {
			t.Fatal(err)
		}
		n.outbox.WakeRetry()
		n.o.Executor.RunUntilQuiet()

		sender := shardOf(n, a)
		g := outboxkey.OutboxGroup{Src: tenantOf(a), Dst: tenantOf(b), Target: events.id}
		reason, ok := n.outbox.LastError(sender.id, g)
		if !ok || reason != reasons.DiskFull.Reason() {
			t.Fatalf("LastError = (%q, %t), want (%q, true)", reason, ok, reasons.DiskFull.Reason())
		}
		checkStored(t, n, events, b, firstIDs)

		// Cleanup ops (e.g. RetireDedup) remain allowed while DISK_FULL is active.
		if err := n.outbox.Transport().Retire(t.Context(), tenantOf(b), firstIDs, opt.Some(ids.StampOf(vc.WallNow().Time().Add(time.Microsecond)))); err != nil {
			t.Fatalf("Retire during DISK_FULL failed: %v", err)
		}

		// Recovery transitions full -> false and wakes held delivery via WakeAllDiskRecovered without clock advance.
		disk.avail.Store(stop + (1 << 30))
		if err := n.RefreshDiskSpace(); err != nil {
			t.Fatal(err)
		}
		if n.diskMon.IsDiskFull() {
			t.Fatal("expected node to exit DISK_FULL")
		}
		n.o.Executor.RunUntilQuiet()

		want := append(slices.Clone(firstIDs), heldIDs...)
		checkStored(t, n, events, b, want)
		if _, ok := n.outbox.LastError(sender.id, g); ok {
			t.Fatal("expected LastError to be cleared after delivery resumed")
		}
	})
}
