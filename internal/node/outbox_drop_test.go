package node

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// outboxDropEnv is a node whose outbox is paused, with the tenant type
// tk_string and the targets of EMIT ASYNC INTO: the Stream ev and the Queue
// q with TENANT KEY, and the Stream g without.
type outboxDropEnv struct {
	n    *Node
	lead *queryprocessor.Processor
}

// newOutboxDropEnv leads the node n, creates the targets, and pauses the
// outbox, so that no send takes the events that the tests discard.
func newOutboxDropEnv(t *testing.T, n *Node) *outboxDropEnv {
	t.Helper()
	e := &outboxDropEnv{n: n, lead: n.leader}
	tkTenant(t, e.lead, "x")
	if err := runSQL(t, e.lead,
		"CREATE STREAM ev (ws tk_string, n INT64) TENANT KEY (ws)",
		"CREATE QUEUE q (ws tk_string, n INT64) TENANT KEY (ws)",
		"CREATE STREAM g (n INT64)",
	); err != nil {
		t.Fatalf("create the targets: %v", err)
	}
	e.control(t, "PAUSE OUTBOX")
	return e
}

// tenant returns the tenant id of tk_string.
func (e *outboxDropEnv) tenant(t *testing.T, id string) keyspace.Tenant {
	t.Helper()
	tn := tkTenant(t, e.lead, id)
	return keyspace.ForTenant(tn.TypeID(), id)
}

// shardOf returns the Data Shard of the tenant id of tk_string.
func (e *outboxDropEnv) shardOf(t *testing.T, id string) *shardUnit {
	t.Helper()
	sh, err := e.n.outboxShard(e.tenant(t, id))
	if err != nil {
		t.Fatal(err)
	}
	return sh
}

// emit sends the statements sql from the tenant from of tk_string, or from
// no tenant for "".
func (e *outboxDropEnv) emit(t *testing.T, from string, sql ...string) {
	t.Helper()
	var tn tenant.Key
	if from != "" {
		tn = tkTenant(t, e.lead, from)
	}
	steps := make([]queryprocessor.Step, len(sql))
	for i, s := range sql {
		steps[i] = queryprocessor.Step{SQL: s}
	}
	if _, err := e.lead.ExecuteTx(t.Context(), tn, steps, nil, nil); err != nil {
		t.Fatalf("emit from %q: %v", from, err)
	}
}

// control runs sql with Control, and fails the test on an error.
func (e *outboxDropEnv) control(t *testing.T, sql string) queryprocessor.ControlResult {
	t.Helper()
	res, err := e.lead.Control(t.Context(), sql, nil)
	if err != nil {
		t.Fatalf("Control %q: %v", sql, err)
	}
	return res
}

// drop runs sql, a DROP OUTBOX, and fails the test unless it discards
// want events.
func (e *outboxDropEnv) drop(t *testing.T, sql string, want uint64) {
	t.Helper()
	if res := e.control(t, sql); res != (queryprocessor.ControlResult{Count: want, Changed: want > 0}) {
		t.Errorf("%s = %+v, want the count %d", sql, res, want)
	}
}

// targetID returns the object ID of the Stream or the Queue name.
func (e *outboxDropEnv) targetID(t *testing.T, name string) uint64 {
	t.Helper()
	v, err := e.n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	target, found, err := catalog.Get(v.Get).Name(catalog.PublicID, name)
	if err != nil || !found {
		t.Fatalf("the name %s = %+v, %t, %v", name, target, found, err)
	}
	return uint64(target.ID)
}

// cutoff returns the cutoff that the shard sh holds for the receiver dst,
// the target target, and the sender shard origin.
func cutoffOn(t *testing.T, sh *shardUnit, dst keyspace.Tenant, target uint64, origin string) (keyspace.OutboxCutoff, bool) {
	t.Helper()
	key, err := keyspace.InboxDedupCutoffKey(dst, target, origin)
	if err != nil {
		t.Fatal(err)
	}
	v := appliedView(t, sh)
	defer func() { _ = v.Close() }()
	value, found, err := v.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		return keyspace.OutboxCutoff{}, false
	}
	c, err := keyspace.DecodeOutboxCutoff(value)
	if err != nil {
		t.Fatal(err)
	}
	return c, true
}

// appliedView returns a view of sh after it applied each entry that its
// Journal committed.
func appliedView(t *testing.T, sh *shardUnit) *statemachine.View {
	t.Helper()
	if err := waitShardAppliedLSN(t.Context(), sh, sh.log.CommittedLSN()); err != nil {
		t.Fatal(err)
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// pendingOn returns the number of the events that the outbox of sh holds.
func pendingOn(t *testing.T, sh *shardUnit) uint64 {
	t.Helper()
	v := appliedView(t, sh)
	defer func() { _ = v.Close() }()
	value, found, err := v.Get(keyspace.OutboxShardStatsKey())
	if err != nil || !found {
		return 0
	}
	s, err := keyspace.DecodeOutboxStats(value)
	if err != nil {
		t.Fatal(err)
	}
	return s.Count
}

// pendingAll returns the number of the events that the outboxes of every
// Data Shard hold.
func (e *outboxDropEnv) pendingAll(t *testing.T) uint64 {
	t.Helper()
	var n uint64
	for _, sh := range e.n.dataShards {
		n += pendingOn(t, sh)
	}
	return n
}

// onDrop sets the hook that runs before each request of DROP OUTBOX until
// the end of the test.
func (e *outboxDropEnv) onDrop(t *testing.T, f func(*shardUnit)) {
	e.n.beforeOutboxDrop.Store(&f)
	t.Cleanup(func() { e.n.beforeOutboxDrop.Store(nil) })
}

func wantDropReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != want {
		t.Fatalf("%s = %v, want %v", what, err, want)
	}
}

// DROP OUTBOX TO discards the events for its receiver from every sender,
// to the target of ON or to any target, and DROP OUTBOX FROM the events of
// its sender to any receiver. Each counts the events that it discarded, and
// a statement that finds none reports no change. The events of other
// receivers and senders stay. The router reports the count of each shard
// that discarded events.
func TestOutboxDropDiscardsTheEventsThatItNames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newOutboxDropEnv(t, streamNode(t, clock.NewVirtual(clock.Real{}), nil))
		e.emit(t, "a",
			"EMIT ASYNC INTO ev (ws, n) VALUES ('x', 1), ('x', 2), ('y', 3)",
			"EMIT ASYNC INTO q (ws, n) VALUES ('x', 4)",
			"EMIT ASYNC INTO g (n) VALUES (5)",
		)
		e.emit(t, "b", "EMIT ASYNC INTO ev (ws, n) VALUES ('x', 6)")
		e.emit(t, "", "EMIT ASYNC INTO ev (ws, n) VALUES ('x', 7)", "EMIT ASYNC INTO g (n) VALUES (8)")
		if got := e.pendingAll(t); got != 8 {
			t.Fatalf("the outboxes hold %d events, want 8", got)
		}
		e.drop(t, "DROP OUTBOX TO TENANT tk_string 'x' ON ev", 4)
		e.drop(t, "DROP OUTBOX TO TENANT tk_string 'x' ON ev", 0)
		x := e.tenant(t, "x")
		counts, err := e.n.router.DropOutbox(t.Context(), queryprocessor.OutboxDrop{To: true, Tenant: x})
		if err != nil || len(counts) != 1 || counts[0] != (queryprocessor.ShardDiscardCount{ShardID: e.shardOf(t, "a").id, Count: 1}) {
			t.Errorf("DROP OUTBOX TO TENANT 'x' = %+v, %v, want the event of q on the shard of a", counts, err)
		}
		e.drop(t, "DROP OUTBOX FROM TENANT tk_string 'a'", 2)
		e.drop(t, "DROP OUTBOX TO GLOBAL", 1)
		if got := e.pendingAll(t); got != 0 {
			t.Errorf("the outboxes hold %d events after the drops, want 0", got)
		}
		e.drop(t, "DROP OUTBOX FROM GLOBAL", 0)
	})
}

// DROP OUTBOX TO records on the shard of the receiver the cutoff of each
// Data Shard as a sender: the epoch of the ShardMap and the last LSN that
// the shard appended before the statement. A cutoff of ON is of its target,
// and one without ON of the target 0.
func TestOutboxDropToRecordsTheCutoffOfEachShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newOutboxDropEnv(t, streamNode(t, clock.NewVirtual(clock.Real{}), nil))
		x, ev := e.tenant(t, "x"), e.targetID(t, "ev")
		dst := e.shardOf(t, "x")
		epoch := e.n.router.currentMap().Epoch
		appended := map[string]uint64{}
		for _, sh := range e.n.dataShards {
			appended[sh.id] = uint64(sh.adj.Load().AppendedLSN())
		}
		e.drop(t, "DROP OUTBOX TO TENANT tk_string 'x' ON ev", 0)
		for _, sh := range e.n.dataShards {
			want := keyspace.OutboxCutoff{Epoch: epoch, LSN: appended[sh.id]}
			if c, ok := cutoffOn(t, dst, x, ev, sh.id); !ok || c != want {
				t.Errorf("the cutoff of ev from %s = %+v, %t, want %+v", sh.id, c, ok, want)
			}
			if _, ok := cutoffOn(t, dst, x, 0, sh.id); ok {
				t.Errorf("DROP OUTBOX TO ON ev recorded a cutoff of every target from %s", sh.id)
			}
		}
		e.drop(t, "DROP OUTBOX TO TENANT tk_string 'x'", 0)
		for _, sh := range e.n.dataShards {
			if _, ok := cutoffOn(t, dst, x, 0, sh.id); !ok {
				t.Errorf("DROP OUTBOX TO recorded no cutoff of every target from %s", sh.id)
			}
		}
	})
}

// A Data Shard that the node does not lead fails DROP OUTBOX TO with
// LEADER_UNAVAILABLE before any shard discards or records anything, and
// DROP OUTBOX FROM when it is the shard of the sender.
func TestOutboxDropWithAShardThatTheNodeDoesNotLeadDiscardsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newOutboxDropEnv(t, streamNode(t, clock.NewVirtual(clock.Real{}), nil))
		e.emit(t, "a", "EMIT ASYNC INTO ev (ws, n) VALUES ('x', 1)")
		e.emit(t, "", "EMIT ASYNC INTO ev (ws, n) VALUES ('x', 2)")
		x := e.tenant(t, "x")
		dst := e.shardOf(t, "x")
		for _, down := range []*shardUnit{e.n.dataShards[len(e.n.dataShards)-1], dst} {
			adj := down.adj.Swap(nil)
			_, err := e.lead.Control(t.Context(), "DROP OUTBOX TO TENANT tk_string 'x'", nil)
			down.adj.Store(adj)
			wantDropReason(t, "DROP OUTBOX TO with "+down.id+" down", err, reasons.LeaderUnavailable)
			if got := e.pendingAll(t); got != 2 {
				t.Fatalf("a DROP OUTBOX TO that failed left %d events, want 2", got)
			}
			for _, sh := range e.n.dataShards {
				if _, ok := cutoffOn(t, dst, x, 0, sh.id); ok {
					t.Fatalf("a DROP OUTBOX TO that failed recorded the cutoff of %s", sh.id)
				}
			}
		}
		src := e.shardOf(t, "a")
		adj := src.adj.Swap(nil)
		_, err := e.lead.Control(t.Context(), "DROP OUTBOX FROM TENANT tk_string 'a'", nil)
		src.adj.Store(adj)
		wantDropReason(t, "DROP OUTBOX FROM with the shard of the sender down", err, reasons.LeaderUnavailable)
		e.drop(t, "DROP OUTBOX TO TENANT tk_string 'x'", 2)
	})
}

// A shard that fails after DROP OUTBOX TO recorded its cutoffs fails the
// statement with COMMIT_RESULT_UNKNOWN, and so does one that fails after
// another shard discarded events. A second run discards the rest. The
// Global Shard comes first among the Data Shards.
func TestOutboxDropThatFailsAfterItBeganIsOfUnknownResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newOutboxDropEnv(t, streamNode(t, clock.NewVirtual(clock.Real{}), nil))
		dst := e.shardOf(t, "x")
		senders := []*shardUnit{e.n.global, e.shardOf(t, "a"), e.shardOf(t, "b")}
		for i, down := range senders {
			if down == dst {
				continue
			}
			e.emit(t, "a", "EMIT ASYNC INTO ev (ws, n) VALUES ('x', 1)")
			e.emit(t, "b", "EMIT ASYNC INTO ev (ws, n) VALUES ('x', 2)")
			e.emit(t, "", "EMIT ASYNC INTO ev (ws, n) VALUES ('x', 3), ('x', 4)")
			var adj *adjudicator.Adjudicator
			e.onDrop(t, func(sh *shardUnit) {
				if sh == down && adj == nil {
					adj = sh.adj.Swap(nil)
				}
			})
			before := e.pendingAll(t)
			_, err := e.lead.Control(t.Context(), "DROP OUTBOX TO TENANT tk_string 'x'", nil)
			e.n.beforeOutboxDrop.Store(nil)
			if adj == nil {
				t.Fatalf("DROP OUTBOX TO sent nothing to %s", down.id)
			}
			down.adj.Store(adj)
			wantDropReason(t, fmt.Sprintf("DROP OUTBOX TO with %s down after the start", down.id), err, reasons.CommitResultUnknown)
			if pendingOn(t, down) == 0 {
				t.Fatalf("the failed DROP OUTBOX TO discarded the events of %s", down.id)
			}
			if i > 0 && e.pendingAll(t) == before {
				t.Errorf("the shards before %s discarded nothing", down.id)
			}
		}
		left := e.pendingAll(t)
		e.drop(t, "DROP OUTBOX TO TENANT tk_string 'x'", left)
		e.drop(t, "DROP OUTBOX TO TENANT tk_string 'x'", 0)
	})
}

// When the epoch of the ShardMap changes during DROP OUTBOX TO, it reads
// the cutoffs at the new epoch, records them, and discards the events up to
// them: an event that a sender emitted at the new epoch after the first
// cutoffs goes too.
func TestOutboxDropToChecksTheShardsAgainAfterTheEpochChanged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newOutboxDropEnv(t, streamNode(t, clock.NewVirtual(clock.Real{}), nil))
		e.emit(t, "a", "EMIT ASYNC INTO ev (ws, n) VALUES ('x', 1)")
		x, dst := e.tenant(t, "x"), e.shardOf(t, "x")
		m := e.n.router.currentMap()
		moved := false
		e.onDrop(t, func(sh *shardUnit) {
			if sh == dst || moved {
				return
			}
			moved = true
			next := m
			next.Epoch++
			e.n.router.setMap(next)
			e.emit(t, "b", "EMIT ASYNC INTO ev (ws, n) VALUES ('x', 2)")
		})
		e.drop(t, "DROP OUTBOX TO TENANT tk_string 'x'", 2)
		if !moved {
			t.Fatal("DROP OUTBOX TO discarded on no sender shard")
		}
		for _, sh := range e.n.dataShards {
			if c, ok := cutoffOn(t, dst, x, 0, sh.id); !ok || c.Epoch != m.Epoch+1 {
				t.Errorf("the cutoff from %s = %+v, %t, want one of the epoch %d", sh.id, c, ok, m.Epoch+1)
			}
		}
	})
}

// A shard with more events than one request discards discards them with
// several requests, each of at most MaxOutboxDiscardEvents events, also for
// the events of several groups.
func TestOutboxDropDiscardsManyEventsInBoundedEntries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newOutboxDropEnv(t, streamNode(t, clock.NewVirtual(clock.Real{}), nil))
		const per = 700
		values := make([]string, per)
		for i := range values {
			values[i] = fmt.Sprintf("('x', %d)", i)
		}
		total := 0
		for total <= commitrequest.MaxOutboxDiscardEvents {
			e.emit(t, "", "EMIT ASYNC INTO ev (ws, n) VALUES "+strings.Join(values, ", "), "EMIT ASYNC INTO q (ws, n) VALUES "+strings.Join(values, ", "))
			total += 2 * per
		}
		requests := 0
		e.onDrop(t, func(sh *shardUnit) {
			if sh == e.n.global {
				requests++
			}
		})
		e.drop(t, "DROP OUTBOX FROM GLOBAL", uint64(total))
		if want := (total + commitrequest.MaxOutboxDiscardEvents - 1) / commitrequest.MaxOutboxDiscardEvents; requests != want {
			t.Errorf("DROP OUTBOX FROM GLOBAL of %d events sent %d requests, want %d", total, requests, want)
		}
		if got := pendingOn(t, e.n.global); got != 0 {
			t.Errorf("the Global Shard holds %d events after the drop", got)
		}
	})
}

// The cutoffs of DROP OUTBOX TO last across a restart: a delivery of an
// event at or before the cutoff of its sender shard stores nothing, by the
// cutoff of its target or of every target, and an event after the cutoffs
// is stored. A later DROP OUTBOX TO does not move a cutoff back.
func TestOutboxDropCutoffsStopStaleDeliveriesAcrossARestart(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	open := func() *Node {
		t.Helper()
		n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open the node: %v", err)
		}
		if _, err := n.Lead(t.Context()); err != nil {
			t.Fatalf("lead: %v", err)
		}
		return n
	}
	n := open()
	e := newOutboxDropEnv(t, n)
	x, ev := e.tenant(t, "x"), e.targetID(t, "ev")
	dst := e.shardOf(t, "x")
	origin := e.n.global.id
	e.drop(t, "DROP OUTBOX TO TENANT tk_string 'x' ON ev", 0)
	onEv, _ := cutoffOn(t, dst, x, ev, origin)
	e.emit(t, "", "EMIT ASYNC INTO ev (ws, n) VALUES ('x', 1)")
	e.drop(t, "DROP OUTBOX TO TENANT tk_string 'x'", 1)
	every, _ := cutoffOn(t, dst, x, 0, origin)
	if every.LSN <= onEv.LSN {
		t.Fatalf("the cutoff of every target %+v is not after the cutoff of ev %+v", every, onEv)
	}
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatalf("close the node: %v", err)
	}
	n = open()
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("close the node: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("the node stopped the process with the codes %v", *codes)
		}
	})
	e = &outboxDropEnv{n: n, lead: n.leader}
	dst = e.shardOf(t, "x")
	if c, _ := cutoffOn(t, dst, x, 0, origin); c != every {
		t.Fatalf("after a restart the cutoff is %+v, want %+v", c, every)
	}
	e.control(t, "RESUME OUTBOX")
	at := func(lsn uint64) keyspace.OutboxPos {
		return keyspace.OutboxPos{OriginShardMapEpoch: every.Epoch, SourceLSN: lsn}
	}
	got := outboxDeliverOn(t, dst, keyspace.OutboxGroup{Dst: x, Target: ev}, origin, at(onEv.LSN), at(every.LSN), at(every.LSN+1))
	want := []commitrequest.OutboxDeliverKind{commitrequest.OutboxCutoffDropped, commitrequest.OutboxCutoffDropped, commitrequest.OutboxStored}
	if !slices.Equal(got, want) {
		t.Errorf("the delivery after a restart = %v, want %v", got, want)
	}
	e.drop(t, "DROP OUTBOX TO TENANT tk_string 'x'", 0)
	if c, _ := cutoffOn(t, dst, x, 0, origin); c.Epoch != every.Epoch || c.LSN < every.LSN {
		t.Errorf("a later DROP OUTBOX TO moved the cutoff from %+v to %+v", every, c)
	}
}

// outboxDeliverOn commits on sh a delivery of one event at each position of
// positions from the sender shard origin to the group g, and returns what
// it did with each.
func outboxDeliverOn(t *testing.T, sh *shardUnit, g keyspace.OutboxGroup, origin string, positions ...keyspace.OutboxPos) []commitrequest.OutboxDeliverKind {
	t.Helper()
	adj := sh.adj.Load()
	id, _ := g.Dst.ID()
	events := make([]commitrequest.OutboxDeliverEvent, len(positions))
	for i, p := range positions {
		events[i] = commitrequest.OutboxDeliverEvent{Pos: p, OriginShardID: origin, Event: logentry.StreamEvent{
			EventID: [16]byte{1, byte(i)}, EmittedAt: adj.LeaderTime().Add(-time.Second).UnixMicro(),
			HasTenant: true, TenantTypeID: g.Dst.TypeID(), Tenant: id,
		}}
	}
	ans := commitOn(t, sh, commitrequest.Request{
		Snapshot: sh.log.CommittedLSN(), Catalog: sh.catalogVersion(),
		StreamOps: []commitrequest.StreamOp{commitrequest.OutboxDeliver{Group: g, Name: "public.ev", Events: events}},
	})
	out := make([]commitrequest.OutboxDeliverKind, len(ans.OutboxDeliver))
	for i, o := range ans.OutboxDeliver {
		out[i] = o.Kind
	}
	return out
}

// DROP OUTBOX TO waits for the sends to its receiver that are in flight
// before it records or discards anything, and DROP OUTBOX FROM for the
// sends of its sender. The sends of other parties do not hold them.
func TestOutboxDropWaitsForTheSendsInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newOutboxDropEnv(t, streamNode(t, clock.NewVirtual(clock.Real{}), nil))
		e.emit(t, "a", "EMIT ASYNC INTO ev (ws, n) VALUES ('x', 1), ('y', 2)")
		x, y, a, ev := e.tenant(t, "x"), e.tenant(t, "y"), e.tenant(t, "a"), e.targetID(t, "ev")
		other, ok := e.n.outboxGate.begin(keyspace.OutboxGroup{Src: e.tenant(t, "b"), Dst: y, Target: ev})
		if !ok {
			t.Fatal("a send of another party did not begin")
		}
		defer other()
		for _, c := range []struct {
			sql  string
			send keyspace.OutboxGroup
		}{
			{"DROP OUTBOX TO TENANT tk_string 'x'", keyspace.OutboxGroup{Src: keyspace.NoTenant(), Dst: x, Target: ev}},
			{"DROP OUTBOX FROM TENANT tk_string 'a'", keyspace.OutboxGroup{Src: a, Dst: keyspace.NoTenant(), Target: ev}},
		} {
			end, ok := e.n.outboxGate.begin(c.send)
			if !ok {
				t.Fatalf("the send %+v did not begin", c.send)
			}
			before := e.pendingAll(t)
			var res queryprocessor.ControlResult
			var err error
			done := make(chan struct{})
			go func() {
				defer close(done)
				res, err = e.lead.Control(context.Background(), c.sql, nil)
			}()
			synctest.Wait()
			select {
			case <-done:
				t.Fatalf("%s returned with a send in flight", c.sql)
			default:
			}
			if got := e.pendingAll(t); got != before {
				t.Fatalf("%s discarded events with a send in flight", c.sql)
			}
			end()
			<-done
			if err != nil || res != (queryprocessor.ControlResult{Count: 1, Changed: true}) {
				t.Errorf("%s = %+v, %v, want the count 1", c.sql, res, err)
			}
		}
	})
}
