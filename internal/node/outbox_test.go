package node

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// distinctTenants returns k tenants of testTenantType, each on a Data Shard
// of its own.
func distinctTenants(t *testing.T, k int) []string {
	t.Helper()
	sm := shardmap.Default()
	seen := map[string]bool{}
	var out []string
	for i := 0; i < 500 && len(out) < k; i++ {
		tenant := fmt.Sprintf("tenant-%03d", i)
		if sid := sm.ShardForTenant(testTenantType, tenant); !seen[string(sid)] {
			seen[string(sid)] = true
			out = append(out, tenant)
		}
	}
	if len(out) < k {
		t.Fatalf("found %d tenants on shards of their own, want %d", len(out), k)
	}
	return out
}

// tenantOf returns the tenant of testTenantType with the ID id, or NoTenant
// for "".
func tenantOf(id string) keyspace.Tenant {
	if id == "" {
		return keyspace.NoTenant()
	}
	return keyspace.ForTenant(testTenantType, id)
}

// asyncTarget is a target of the events of EMIT ASYNC INTO of a test: its
// ID, its kind, its name, and its events.
type asyncTarget struct {
	id     catalog.ObjectID
	kind   outboxkey.OutboxTargetKind
	name   string
	schema catalog.EventSchema
}

// emitAsync commits, in one request of the sender src, count events of EMIT
// ASYNC INTO to the target to for the receiver dst, whose column p holds
// the hexadecimal of its event ID, and returns their IDs. src and dst are tenants of
// testTenantType, or "" for no tenant.
func emitAsync(t *testing.T, n *Node, src string, to asyncTarget, dst string, tag byte, count int) [][16]byte {
	t.Helper()
	return emitAsyncIDs(t, n, src, to, dst, count, func(i int) [16]byte { return [16]byte{0x0a, tag, 14: byte(i >> 8), 15: byte(i)} })
}

// emitAsyncIDs commits the events of emitAsync, with the event ID id(i)
// for the event i, and returns their IDs.
func emitAsyncIDs(t *testing.T, n *Node, src string, to asyncTarget, dst string, count int, id func(i int) [16]byte) [][16]byte {
	t.Helper()
	sh := shardOf(n, src)
	var ops []commitrequest.StreamOp
	var eventIDs [][16]byte
	for i := range count {
		id := id(i)
		eventIDs = append(eventIDs, id)
		ops = append(ops, commitrequest.OutboxEmit{
			Dst: tenantOf(dst), Target: to.id, TargetKind: to.kind, TargetSchema: catalog.PublicName, TargetName: to.name,
			Payload: outboxkey.OutboxPayload{
				EventID: id, CatalogVersion: ids.CatalogVersion(sh.catalogVersion()), OrderingKey: opt.Some("o"),
				Headers: []outboxkey.OutboxHeader{{Name: "h", Value: "v"}},
				Columns: eventPayload(t, to.schema, dst, fmt.Appendf(nil, "%x", id)),
			},
		})
	}
	commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), Tenant: tenantOf(src), StreamOps: ops, BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion())})
	n.outbox.wakeEmit(sh)
	return eventIDs
}

// storedEvents returns the events of the Stream or the Queue id on sh, in
// the order of their positions.
func storedEvents(t *testing.T, sh *shardUnit, id catalog.ObjectID) []logentry.StreamEvent {
	t.Helper()
	if err := waitShardApplied(t.Context(), sh); err != nil {
		t.Fatal(err)
	}
	s := readStream(t, sh, id)
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	var out []logentry.StreamEvent
	for _, pos := range s.live {
		raw, err := v.StreamEvent(logentry.StreamID(id), pos)
		if err != nil {
			t.Fatal(err)
		}
		ev, err := logentry.DecodeStreamEvent(raw)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, ev)
	}
	return out
}

// countKeys returns the number of the keys of span in the last state of sh.
func countKeys(t *testing.T, sh *shardUnit, span keyspace.Span) int {
	t.Helper()
	if err := waitShardApplied(t.Context(), sh); err != nil {
		t.Fatal(err)
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	count := 0
	if err := v.Scan(span.Start, span.End, func(_, _ []byte) error { count++; return nil }); err != nil {
		t.Fatal(err)
	}
	return count
}

// tagSpan returns the range of the keys of the kind k.
func tagSpan(k keys.Kind) keyspace.Span { return keyspace.Span{Start: k.Tag(), End: k.End()} }

// checkStored fails the test unless the events of the target to on the
// shard of dst with the receiver dst are the events eventIDs, in this order,
// each stored after its commit time, with the ordering key and the headers
// of its emit.
func checkStored(t *testing.T, n *Node, to asyncTarget, dst string, eventIDs [][16]byte) {
	t.Helper()
	var got [][16]byte
	for _, ev := range storedEvents(t, shardOf(n, dst), to.id) {
		if ev.HasTenant != (dst != "") || ev.Tenant != dst {
			continue
		}
		got = append(got, ev.EventID)
		if ev.VisibleAt <= ev.EmittedAt || !ev.HasOrderingKey || ev.OrderingKey != "o" || len(ev.Headers) != 1 {
			t.Errorf("the event %x of %s has the times %d and %d, the ordering key %q, and the headers %v, want a later visible_at, \"o\", and one header", ev.EventID, to.name, ev.EmittedAt, ev.VisibleAt, ev.OrderingKey, ev.Headers)
		}
	}
	if fmt.Sprint(got) != fmt.Sprint(eventIDs) {
		t.Errorf("the target %s holds the events %x for %q, want %x", to.name, got, dst, eventIDs)
	}
}

// outboxTargets creates a Stream with TENANT KEY and a global Queue.
func outboxTargets(t *testing.T, n *Node) (tenantStreamT, globalQueueT asyncTarget) {
	t.Helper()
	s := tenantStream()
	sid := createStream(t, n, "events", *s)
	q := testQueueDef()
	qid := createQueue(t, n, "jobs", q)
	return asyncTarget{id: sid, kind: outboxkey.OutboxTargetStream, name: "events", schema: s.Schema},
		asyncTarget{id: qid, kind: outboxkey.OutboxTargetQueue, name: "jobs", schema: q.Schema}
}

// The delivery stores the events of each group once, in the order of their
// emits, from a tenant to another tenant on another shard and to a global
// Queue, and from the Global Shard to a tenant. It removes them from the
// outbox, and the upkeep retires their records: no key of the outbox, of
// the events to retire, or of the records that are not retired is left.
func TestTheDeliveryStoresTheEventsOfEachGroupOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		events, jobs := outboxTargets(t, n)
		ts := distinctTenants(t, 2)
		a, b := ts[0], ts[1]
		toB := emitAsync(t, n, a, events, b, 'b', 3)
		toJobs := emitAsync(t, n, a, jobs, "", 'q', 2)
		toA := emitAsync(t, n, "", events, a, 'a', 2)
		toB = append(toB, emitAsync(t, n, a, events, b, 'c', 2)...)
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, events, b, toB)
		checkStored(t, n, jobs, "", toJobs)
		checkStored(t, n, events, a, toA)
		for _, sh := range n.dataShards {
			if got := countKeys(t, sh, tagSpan(keys.OutboxMeta)); got != countKeys(t, sh, outboxkey.OutboxHourRefSpan()) {
				t.Errorf("shard %q holds %d outbox_meta keys, want the counts of the hours alone", sh.id, got)
			}
			if got := countKeys(t, sh, tagSpan(keys.InboxDedup)); got != 0 {
				t.Errorf("shard %q holds %d records of stored events that are not retired, want 0", sh.id, got)
			}
		}
		if got := countKeys(t, shardOf(n, b), tagSpan(keys.RetiredDedup)); got != len(toB) {
			t.Errorf("the shard of the receiver holds %d retired records, want %d", got, len(toB))
		}
	})
}

// fenceTenant fences or unfences the tenant id of testTenantType.
func fenceTenant(t *testing.T, n *Node, id string, fence bool) {
	t.Helper()
	raw, err := fencetoken.GenerateFenceToken(bytes.NewReader(bytes.Repeat([]byte{2}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	token, err := fencetoken.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	tr := commitrequest.FenceTransition{Fence: commitrequest.FencePlain}
	if !fence {
		tr = commitrequest.FenceTransition{Unfence: commitrequest.UnfencePlain}
	}
	changeFence(t, n, id, token, tr)
}

// A fenced receiver and a fenced sender hold their groups alone: the events
// for the other receivers and of the other senders go, and system.outbox
// shows TENANT_FENCED for the group of the fenced receiver. UNFENCE TENANT
// wakes the delivery, which sends the held events without a loss.
func TestAFenceHoldsItsGroupsAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		events, jobs := outboxTargets(t, n)
		ts := distinctTenants(t, 3)
		a, b, c := ts[0], ts[1], ts[2]
		fenceTenant(t, n, b, true)
		toB := emitAsync(t, n, a, events, b, 'b', 2)
		toC := emitAsync(t, n, a, events, c, 'c', 2)
		fromC := emitAsync(t, n, c, jobs, "", 'q', 1)
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, events, b, nil)
		checkStored(t, n, events, c, toC)
		checkStored(t, n, jobs, "", fromC)
		g := outboxkey.OutboxGroup{Src: tenantOf(a), Dst: tenantOf(b), Target: events.id}
		if r, ok := n.outbox.lastError(shardOf(n, a).id, g); !ok || r != reasons.TenantFenced.Reason() {
			t.Errorf("the reason of the group of the fenced receiver = %q, %v, want TENANT_FENCED", r, ok)
		}

		fenceTenant(t, n, c, true)
		fromC = append(fromC, emitAsync(t, n, c, jobs, "", 'r', 1)...)
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, jobs, "", fromC[:1])
		fenceTenant(t, n, b, false)
		fenceTenant(t, n, c, false)
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, events, b, toB)
		checkStored(t, n, jobs, "", fromC)
		if _, ok := n.outbox.lastError(shardOf(n, a).id, g); ok {
			t.Error("the group that the unfence sent keeps the reason of its last try")
		}
	})
}

// A target without room for an event holds the group of the event alone,
// with the reason of the error: the events of the group that fit go, and
// so do the events for the other receivers. A change of the limits of the
// target wakes the delivery, which sends the rest.
func TestAFullTargetHoldsItsGroupAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		_, jobs := outboxTargets(t, n)
		full := tenantStream()
		full.HasMaxSizePerTenant, full.MaxSizePerTenantBytes = true, catalog.StreamMaxSizeMinBytes
		full.ID = createStream(t, n, "full", *full)
		small := asyncTarget{id: full.ID, kind: outboxkey.OutboxTargetStream, name: "full", schema: full.Schema}
		ts := distinctTenants(t, 2)
		a, b := ts[0], ts[1]
		big := func(tag byte, count int) [][16]byte {
			sh := shardOf(n, a)
			var ops []commitrequest.StreamOp
			var eventIDs [][16]byte
			for i := range count {
				id := [16]byte{0x0b, tag, 15: byte(i)}
				eventIDs = append(eventIDs, id)
				ops = append(ops, commitrequest.OutboxEmit{
					Dst: tenantOf(b), Target: small.id, TargetKind: small.kind, TargetSchema: catalog.PublicName, TargetName: small.name,
					Payload: outboxkey.OutboxPayload{EventID: id, CatalogVersion: ids.CatalogVersion(sh.catalogVersion()), Columns: eventPayload(t, small.schema, b, bytes.Repeat([]byte{tag}, int(catalog.StreamMaxSizeMinBytes)*2/5))},
				})
			}
			commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), Tenant: tenantOf(a), StreamOps: ops, BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion())})
			n.outbox.wakeEmit(sh)
			return eventIDs
		}
		ids := big('x', 3)
		toJobs := emitAsync(t, n, a, jobs, "", 'q', 1)
		n.o.Executor.RunUntilQuiet()
		var got [][16]byte
		for _, ev := range storedEvents(t, shardOf(n, b), small.id) {
			got = append(got, ev.EventID)
		}
		if fmt.Sprint(got) != fmt.Sprint(ids[:2]) {
			t.Fatalf("the full target holds %x, want the first two events %x", got, ids[:2])
		}
		checkStored(t, n, jobs, "", toJobs)
		g := outboxkey.OutboxGroup{Src: tenantOf(a), Dst: tenantOf(b), Target: small.id}
		if r, ok := n.outbox.lastError(shardOf(n, a).id, g); !ok || r != reasons.TenantQuotaExceeded.Reason() {
			t.Errorf("the reason of the group of the full target = %q, %v, want TENANT_QUOTA_EXCEEDED", r, ok)
		}

		full.MaxSizePerTenantBytes *= 4
		desc, err := catalog.EncodeDescriptor(full)
		if err != nil {
			t.Fatal(err)
		}
		changeCatalog(t, n, []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(full.ID), Value: desc}}, nil)
		got = nil
		for _, ev := range storedEvents(t, shardOf(n, b), small.id) {
			got = append(got, ev.EventID)
		}
		if fmt.Sprint(got) != fmt.Sprint(ids) {
			t.Fatalf("after the change of its limits, the target holds %x, want %x", got, ids)
		}
	})
}

// setOutboxPaused commits the state of the controls with the outbox paused
// or not, as PAUSE OUTBOX and RESUME OUTBOX do.
func setOutboxPaused(t *testing.T, n *Node, paused bool) {
	t.Helper()
	v, err := catalog.EncodeControlState(catalog.ControlState{OutboxPaused: paused})
	if err != nil {
		t.Fatal(err)
	}
	changeCatalog(t, n, []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: v}}, nil)
}

// While PAUSE OUTBOX pauses the delivery, the events wait in the outbox,
// and the groups wait for a wake with no reason; RESUME OUTBOX wakes the
// delivery, which stores them in the order of their emits.
func TestPauseOutboxHoldsTheEventsUntilResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		events, _ := outboxTargets(t, n)
		ts := distinctTenants(t, 2)
		setOutboxPaused(t, n, true)
		ids := emitAsync(t, n, ts[0], events, ts[1], 'p', 3)
		ids = append(ids, emitAsync(t, n, ts[0], events, ts[1], 'r', 1)...)
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, events, ts[1], nil)
		if _, ok := n.outbox.lastError(shardOf(n, ts[0]).id, outboxkey.OutboxGroup{Src: tenantOf(ts[0]), Dst: tenantOf(ts[1]), Target: events.id}); ok {
			t.Error("a group that PAUSE OUTBOX holds has a reason")
		}
		setOutboxPaused(t, n, false)
		checkStored(t, n, events, ts[1], ids)
	})
}

// failingTransport is an outboxTransport that fails the stores or the
// retirements of the events for a time, as a receiver that a sender cannot
// reach does. failAfterStore fails a store after the receiver committed it,
// as a crash of the sender between T3 and T4 does.
type failingTransport struct {
	outboxTransport
	failStore, failAfterStore, failRetire bool
}

func (f *failingTransport) deliver(ctx context.Context, s outboxSend) (outboxReceipt, error) {
	if f.failStore {
		return outboxReceipt{}, dberr.New(reasons.LeaderUnavailable, "the test reaches no receiver")
	}
	r, err := f.outboxTransport.deliver(ctx, s)
	if err == nil && f.failAfterStore {
		return outboxReceipt{}, dberr.New(reasons.LeaderUnavailable, "the test lost the answer of the store")
	}
	return r, err
}

func (f *failingTransport) retire(ctx context.Context, dst keyspace.Tenant, ids [][16]byte, after time.Time) error {
	if f.failRetire {
		return dberr.New(reasons.LeaderUnavailable, "the test fails the retirement")
	}
	return f.outboxTransport.retire(ctx, dst, ids, after)
}

// A sender that lost the answer of a store sends the events again, and the
// receiver stores each of them once: the second store finds the records of
// the first, and the sender removes the events after the commit time of
// the first store. A retirement that fails keeps the key of the events to
// retire until a later pass of the upkeep retires them.
func TestALostAnswerStoresEachEventOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		n := streamNode(t, v, nil)
		events, _ := outboxTargets(t, n)
		ts := distinctTenants(t, 2)
		a, b := ts[0], ts[1]
		ft := &failingTransport{outboxTransport: n.outbox.t, failAfterStore: true}
		n.outbox.t = ft
		ids := emitAsync(t, n, a, events, b, 'l', 3)
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, events, b, ids)
		if got := countKeys(t, shardOf(n, a), outboxkey.OutboxPendingRetireSpan()); got != 0 {
			t.Fatalf("the sender keeps %d keys of events to retire before its ack, want 0", got)
		}
		g := outboxkey.OutboxGroup{Src: tenantOf(a), Dst: tenantOf(b), Target: events.id}
		if r, ok := n.outbox.lastError(shardOf(n, a).id, g); !ok || r != reasons.LeaderUnavailable.Reason() {
			t.Errorf("the reason of the group whose answer was lost = %q, %v, want LEADER_UNAVAILABLE", r, ok)
		}

		ft.failAfterStore, ft.failRetire = false, true
		backgroundtest.RunFor(t, n.o.Executor, v, outboxRetryMax)
		checkStored(t, n, events, b, ids)
		if got := countKeys(t, shardOf(n, a), outboxkey.OutboxPendingRetireSpan()); got != 1 {
			t.Fatalf("the sender keeps %d keys of events to retire while the retirement fails, want 1", got)
		}
		if got := countKeys(t, shardOf(n, b), tagSpan(keys.InboxDedup)); got != len(ids) {
			t.Fatalf("the receiver keeps %d records that are not retired, want %d", got, len(ids))
		}
		ft.failRetire = false
		backgroundtest.RunFor(t, n.o.Executor, v, outboxRetryMax)
		if got := countKeys(t, shardOf(n, a), outboxkey.OutboxPendingRetireSpan()); got != 0 {
			t.Errorf("the sender keeps %d keys of events to retire, want 0", got)
		}
		if got := countKeys(t, shardOf(n, b), tagSpan(keys.InboxDedup)); got != 0 {
			t.Errorf("the receiver keeps %d records that are not retired, want 0", got)
		}
	})
}

// The keys of the events to retire survive a restart: the upkeep of the
// next node retires the records that the last node left.
func TestTheUpkeepRetiresWhatTheLastNodeLeft(t *testing.T) {
	h, _, codes := testHalter()
	opts := withExecutor(t, Options{FS: vfs.OS{}, Dir: t.TempDir(), Clock: clock.Real{}, Stop: h.Stop})
	n, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.Lead(t.Context()); err != nil {
		t.Fatal(err)
	}
	n.o.Executor.RunUntilQuiet()
	events, _ := outboxTargets(t, n)
	ts := distinctTenants(t, 2)
	n.outbox.t = &failingTransport{outboxTransport: n.outbox.t, failRetire: true}
	ids := emitAsync(t, n, ts[0], events, ts[1], 'k', 2)
	n.o.Executor.RunUntilQuiet()
	checkStored(t, n, events, ts[1], ids)
	if got := countKeys(t, shardOf(n, ts[0]), outboxkey.OutboxPendingRetireSpan()); got != 1 {
		t.Fatalf("the sender keeps %d keys of events to retire, want 1", got)
	}
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	opts.Executor = backgroundtest.New(t, opts.Clock)
	n = leadNode(t, opts)
	if got := countKeys(t, shardOf(n, ts[0]), outboxkey.OutboxPendingRetireSpan()); got != 0 {
		t.Errorf("after the restart, the sender keeps %d keys of events to retire, want 0", got)
	}
	if got := countKeys(t, shardOf(n, ts[1]), tagSpan(keys.InboxDedup)); got != 0 {
		t.Errorf("after the restart, the receiver keeps %d records that are not retired, want 0", got)
	}
	checkStored(t, n, events, ts[1], ids)
	if len(*codes) != 0 {
		t.Errorf("the first node stopped the process with the codes %v", *codes)
	}
}

// An install of a snapshot of a sender drops the state of its groups, and
// wakes the delivery, which tries them again.
func TestAnInstallForgetsTheStateOfTheGroups(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		events, _ := outboxTargets(t, n)
		ts := distinctTenants(t, 2)
		fenceTenant(t, n, ts[1], true)
		emitAsync(t, n, ts[0], events, ts[1], 'i', 1)
		n.o.Executor.RunUntilQuiet()
		sh := shardOf(n, ts[0])
		g := outboxkey.OutboxGroup{Src: tenantOf(ts[0]), Dst: tenantOf(ts[1]), Target: events.id}
		if _, ok := n.outbox.lastError(sh.id, g); !ok {
			t.Fatal("the group of the fenced receiver has no reason")
		}
		v, err := sh.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		// The pause holds the delivery that the install wakes: in the free
		// mode of the executor, it would try the group again and keep its
		// reason before the check below. The wait gives it the time to.
		n.o.Executor.Pause(background.Autonomous)
		_, err = n.installed(sh, v)
		if cerr := v.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, ok := n.outbox.lastError(sh.id, g); ok {
			t.Fatal("the install kept the state of the group")
		}
		n.o.Executor.Resume(background.Autonomous)
		n.o.Executor.RunUntilQuiet()
		if r, ok := n.outbox.lastError(sh.id, g); !ok || r != reasons.TenantFenced.Reason() {
			t.Errorf("after the install, the group has the reason %q, %v, want TENANT_FENCED again", r, ok)
		}
	})
}

// The drop of the target discards its events from the outbox, which logs
// outbox_event_discarded once for the target on the shard, and counts them
// in the discarded events of the cause target_dropped. The events for
// another target still go.
func TestTheDropOfTheTargetDiscardsItsEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var buf bytes.Buffer
		reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			t.Fatal(err)
		}
		o := withExecutor(t, Options{InMemory: true, Clock: clock.NewVirtual(clock.Real{}), Metrics: reg, Logger: logging.New(&buf, slog.LevelInfo)})
		n := leadNode(t, o)
		events, jobs := outboxTargets(t, n)
		ts := distinctTenants(t, 3)
		a, b, c := ts[0], ts[1], ts[2]
		setOutboxPaused(t, n, true)
		emitAsync(t, n, a, events, b, 'd', 2)
		emitAsync(t, n, a, events, c, 'e', 1)
		toJobs := emitAsync(t, n, a, jobs, "", 'q', 1)
		n.o.Executor.RunUntilQuiet()
		changeCatalog(t, n, []logentry.Mutation{
			logentry.TableDelete{Key: catalog.DescriptorKey(events.id)},
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, events.name)},
		}, nil)
		setOutboxPaused(t, n, false)
		checkStored(t, n, jobs, "", toJobs)
		sh := shardOf(n, a)
		if got := countKeys(t, sh, outboxkey.OutboxDestIndexAllSpan()); got != 0 {
			t.Errorf("the sender holds %d groups after the drop of their target, want 0", got)
		}
		if _, discarded := n.metricsAgg.outboxOf(sh.id); discarded[targetDroppedCause] != 3 {
			t.Errorf("the shard counts %v discarded events, want 3 of the cause target_dropped", discarded)
		}
		lines := strings.Count(buf.String(), `"event":"outbox_event_discarded"`)
		want := fmt.Sprintf(`"shard_id":%q,"target_type":"STREAM","target_schema":"public","target_name":"events","cause":"target_dropped"`, sh.id)
		if lines != 1 || !strings.Contains(buf.String(), want) {
			t.Errorf("the log has %d lines of outbox_event_discarded, want one with %s:\n%s", lines, want, buf.String())
		}
	})
}

// A group of a dropped target whose try waits while the delivery discards
// the events of another group of the target keeps the target logged: the
// delivery logs outbox_event_discarded once for the target on the shard,
// also when a later pass discards the events of the group that waited.
// The executor runs in the stepped mode, also with the flag
// -background-free, so that a pass between the two discards skips the
// group that waits.
func TestAGroupThatWaitsKeepsItsDroppedTargetLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var buf bytes.Buffer
		v := clock.NewVirtual(clock.Real{})
		n := leadNode(t, manualExecutor(t, Options{InMemory: true, Clock: v, Logger: logging.New(&buf, slog.LevelInfo)}))
		events, _ := outboxTargets(t, n)
		ts := distinctTenants(t, 3)
		a, b, c := ts[0], ts[1], ts[2]
		st := &stallTransport{outboxTransport: n.outbox.t, stall: map[keyspace.Tenant]reasons.Error{tenantOf(b): reasons.TenantQuotaExceeded, tenantOf(c): reasons.TenantQuotaExceeded}, tries: map[outboxkey.OutboxGroup]int{}}
		n.outbox.t = st
		emitAsync(t, n, a, events, b, 'd', 1)
		emitAsync(t, n, a, events, c, 'e', 1)
		n.o.Executor.RunUntilQuiet()
		delete(st.stall, tenantOf(b))
		changeCatalog(t, n, []logentry.Mutation{
			logentry.TableDelete{Key: catalog.DescriptorKey(events.id)},
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, events.name)},
		}, nil)
		sh := shardOf(n, a)
		gc := outboxkey.OutboxGroup{Src: tenantOf(a), Dst: tenantOf(c), Target: events.id}
		if got := countKeys(t, sh, outboxkey.OutboxDestIndexAllSpan()); got != 1 {
			t.Fatalf("the sender holds %d groups after the drop of their target, want the group of the receiver that waits", got)
		}
		if r, ok := n.outbox.lastError(sh.id, gc); !ok || r != reasons.TenantQuotaExceeded.Reason() {
			t.Fatalf("the group of the receiver that waits has the reason %q, %v, want TENANT_QUOTA_EXCEEDED", r, ok)
		}
		delete(st.stall, tenantOf(c))
		backgroundtest.RunFor(t, n.o.Executor, v, outboxRetryMax)
		if got := countKeys(t, sh, outboxkey.OutboxDestIndexAllSpan()); got != 0 {
			t.Errorf("the sender holds %d groups after the end of the backoff, want 0", got)
		}
		if lines := strings.Count(buf.String(), `"event":"outbox_event_discarded"`); lines != 1 {
			t.Errorf("the log has %d lines of outbox_event_discarded, want one for the target on the shard:\n%s", lines, buf.String())
		}
	})
}

// advanceHours moves the clock v by h hours, and runs the executor of n
// until quiet: each task whose time came in between runs once.
func advanceHours(t *testing.T, n *Node, v *clock.Virtual, h int) {
	t.Helper()
	if _, err := v.Advance(time.Duration(h) * time.Hour); err != nil {
		t.Fatal(err)
	}
	n.o.Executor.RunUntilQuiet()
}

// The upkeep sweeps the records of the retired events once they are
// commitrequest.OutboxRetiredHours hours old, and the count of an hour that
// is past and has no live event. An ack deletes the payloads of its events,
// and the upkeep sends no sweep that deletes nothing to a sender whose
// events of an hour wait, until the hour is
// commitrequest.OutboxPartialSweepHours hours old: then a sweep deletes the
// runs of the removed payloads of the hour again, in an entry of its own.
func TestTheUpkeepSweepsTheOldHours(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		n := streamNode(t, v, nil)
		events, _ := outboxTargets(t, n)
		ts := distinctTenants(t, 3)
		a, b, c := ts[0], ts[1], ts[2]
		fenceTenant(t, n, c, true)
		toB := emitAsync(t, n, a, events, b, 's', 2)
		emitAsync(t, n, a, events, c, 'w', 1)
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, events, b, toB)
		sender, receiver := shardOf(n, a), shardOf(n, b)
		if got := countKeys(t, sender, tagSpan(keys.OutboxPayload)); got != 1 {
			t.Fatalf("the sender holds %d payloads, want the one that waits", got)
		}
		if got := countKeys(t, receiver, tagSpan(keys.RetiredDedup)); got != len(toB) {
			t.Fatalf("the receiver holds %d retired records, want %d", got, len(toB))
		}
		lsn := sender.log.CommittedLSN()
		advanceHours(t, n, v, commitrequest.OutboxRetiredHours+1)
		if got := countKeys(t, receiver, tagSpan(keys.RetiredDedup)); got != 0 {
			t.Errorf("the receiver holds %d retired records after %d hours, want 0", got, commitrequest.OutboxRetiredHours+1)
		}
		advanceHours(t, n, v, commitrequest.OutboxPartialSweepHours-commitrequest.OutboxRetiredHours-3)
		if got := sender.log.CommittedLSN(); got != lsn {
			t.Errorf("the sender committed the entries up to LSN %d before the hour of its events is %d hours old, want none after LSN %d", got, commitrequest.OutboxPartialSweepHours, lsn)
		}
		advanceHours(t, n, v, 3)
		if got := sender.log.CommittedLSN(); got == lsn {
			t.Errorf("the sender committed no sweep after the hour of its events is %d hours old", commitrequest.OutboxPartialSweepHours)
		}
		if got := countKeys(t, sender, tagSpan(keys.OutboxPayload)); got != 1 {
			t.Errorf("the sender holds %d payloads after the partial sweep, want the one that waits", got)
		}
		fenceTenant(t, n, c, false)
		n.o.Executor.RunUntilQuiet()
		advanceHours(t, n, v, 1)
		for _, k := range []keys.Kind{keys.OutboxPayload, keys.OutboxMeta} {
			if got := countKeys(t, sender, tagSpan(k)); got != 0 {
				t.Errorf("the sender holds %d keys of the kind %v after the last event left and an hour passed, want 0", got, k)
			}
		}
	})
}

// hookTransport is an outboxTransport that calls afterDeliver once, after
// the first store whose receiver held the events back, and before the
// sender records why the group waits.
type hookTransport struct {
	outboxTransport
	afterDeliver func() error
	err          error
}

func (h *hookTransport) deliver(ctx context.Context, s outboxSend) (outboxReceipt, error) {
	r, err := h.outboxTransport.deliver(ctx, s)
	heldBack := err != nil || (len(r.outcomes) > 0 && r.outcomes[0].Kind == commitrequest.OutboxDeferredAfterPrefix)
	if heldBack && h.afterDeliver != nil {
		f := h.afterDeliver
		h.afterDeliver = nil
		h.err = f()
	}
	return r, err
}

// commitOutboxPaused commits the state of the controls with the outbox
// paused or not, and waits until every Data Shard applied it, as
// setOutboxPaused does, without running the executor.
func commitOutboxPaused(ctx context.Context, n *Node, paused bool) error {
	raw, err := catalog.EncodeControlState(catalog.ControlState{OutboxPaused: paused})
	if err != nil {
		return err
	}
	v, err := n.meta.machine.Views().View()
	if err != nil {
		return err
	}
	lsn, catalogVersion := v.LSN(), v.CatalogVersion()
	if err := v.Close(); err != nil {
		return err
	}
	req := commitrequest.Request{Snapshot: lsn, Mutations: []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: raw}}, BaseCatalogVersion: ids.CatalogVersion(catalogVersion), ChangesCatalog: true}
	ans, err := n.metaAdj.Commit(ctx, req)
	if err != nil {
		return err
	}
	if ans.Kind != commitrequest.Committed {
		return fmt.Errorf("the change of the controls ended with %+v", ans)
	}
	n.metaAdj.Release(ans.Ticket)
	if err := waitShardAppliedLSN(ctx, n.meta, ans.LSN); err != nil {
		return err
	}
	return n.syncer.SyncAllTo(ctx, ans.LSN)
}

// commitUnfence commits the unfence of the tenant id, as fenceTenant does.
func commitUnfence(ctx context.Context, n *Node, id string) error {
	raw, err := fencetoken.GenerateFenceToken(bytes.NewReader(bytes.Repeat([]byte{2}, 32)))
	if err != nil {
		return err
	}
	token, err := fencetoken.Parse(raw)
	if err != nil {
		return err
	}
	sh := shardOf(n, id)
	adj := sh.adj.Load()
	ans, err := adj.Commit(ctx, commitrequest.Request{
		Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()), Tenant: tenantOf(id),
		FencePrecondition: &commitrequest.FencePrecondition{Token: token}, FenceTransition: commitrequest.FenceTransition{Unfence: commitrequest.UnfencePlain},
	})
	if err != nil {
		return err
	}
	if ans.Kind != commitrequest.Committed {
		return fmt.Errorf("the unfence ended with %+v", ans)
	}
	adj.Release(ans.Ticket)
	return waitShardAppliedLSN(ctx, sh, ans.LSN)
}

// A RESUME OUTBOX or an unfence of the receiver that commits while a store
// is in flight, after the receiver held the events back and before the
// sender records that the group waits, ends that wait: the delivery sends
// the events with no other wake.
func TestAWakeDuringAStoreEndsTheWaitOfTheGroup(t *testing.T) {
	for _, tc := range []struct {
		name  string
		hold  func(t *testing.T, n *Node, b string)
		clear func(ctx context.Context, n *Node, b string) error
	}{
		{
			name:  "RESUME OUTBOX",
			hold:  func(t *testing.T, n *Node, _ string) { setOutboxPaused(t, n, true) },
			clear: func(ctx context.Context, n *Node, _ string) error { return commitOutboxPaused(ctx, n, false) },
		},
		{
			name:  "UNFENCE TENANT",
			hold:  func(t *testing.T, n *Node, b string) { fenceTenant(t, n, b, true) },
			clear: func(ctx context.Context, n *Node, b string) error { return commitUnfence(ctx, n, b) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
				events, _ := outboxTargets(t, n)
				ts := distinctTenants(t, 2)
				a, b := ts[0], ts[1]
				tc.hold(t, n, b)
				ctx := t.Context()
				ht := &hookTransport{outboxTransport: n.outbox.t, afterDeliver: func() error { return tc.clear(ctx, n, b) }}
				n.outbox.t = ht
				ids := emitAsync(t, n, a, events, b, 'w', 2)
				n.o.Executor.RunUntilQuiet()
				if ht.afterDeliver != nil {
					t.Fatal("the receiver did not hold the events back")
				}
				if ht.err != nil {
					t.Fatal(ht.err)
				}
				checkStored(t, n, events, b, ids)
			})
		})
	}
}

// A group whose sender a stop of the outboxSendGate holds waits with no
// reason, and does not keep the delivery busy; the release of the stop
// wakes the delivery, which sends the events of every group of the sender.
func TestTheReleaseOfAStopOfTheOutboxSendsTheHeldGroups(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		events, jobs := outboxTargets(t, n)
		ts := distinctTenants(t, 2)
		a, b := ts[0], ts[1]
		release, err := n.outboxGate.stopSource(t.Context(), tenantOf(a))
		if err != nil {
			t.Fatal(err)
		}
		toB := emitAsync(t, n, a, events, b, 'g', 2)
		toJobs := emitAsync(t, n, a, jobs, "", 'h', 1)
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, events, b, nil)
		checkStored(t, n, jobs, "", nil)
		for _, g := range []outboxkey.OutboxGroup{
			{Src: tenantOf(a), Dst: tenantOf(b), Target: events.id},
			{Src: tenantOf(a), Dst: keyspace.NoTenant(), Target: jobs.id},
		} {
			if r, ok := n.outbox.lastError(shardOf(n, a).id, g); ok {
				t.Errorf("the group %+v that the stop holds has the reason %q", g, r)
			}
		}
		release()
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, events, b, toB)
		checkStored(t, n, jobs, "", toJobs)
	})
}

// The upkeep sweeps the records that it retired onto the shard of the
// receiver when that shard comes before the shard of the sender in a pass,
// and the sender holds nothing else to sweep: the retirement failed until
// the sender swept the count of the hour of its events.
func TestTheUpkeepSweepsWhatItRetiredOntoAnEarlierShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		n := streamNode(t, v, nil)
		events, _ := outboxTargets(t, n)
		ts := distinctTenants(t, 2)
		a, b := ts[0], ts[1]
		index := func(id string) int { return slices.Index(n.dataShards, shardOf(n, id)) }
		if index(a) < index(b) {
			a, b = b, a
		}
		sender, receiver := shardOf(n, a), shardOf(n, b)
		ft := &failingTransport{outboxTransport: n.outbox.t, failRetire: true}
		n.outbox.t = ft
		ids := emitAsync(t, n, a, events, b, 'u', 2)
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, events, b, ids)
		advanceHours(t, n, v, 1)
		if got := countKeys(t, sender, outboxkey.OutboxHourRefSpan()); got != 0 {
			t.Fatalf("the sender holds %d counts of hours after an hour, want 0", got)
		}
		if got := countKeys(t, sender, outboxkey.OutboxPendingRetireSpan()); got != 1 {
			t.Fatalf("the sender keeps %d keys of events to retire while the retirement fails, want 1", got)
		}
		ft.failRetire = false
		backgroundtest.RunFor(t, n.o.Executor, v, outboxRetryMax)
		if got := countKeys(t, receiver, tagSpan(keys.RetiredDedup)); got != len(ids) {
			t.Fatalf("the receiver holds %d retired records, want %d", got, len(ids))
		}
		advanceHours(t, n, v, commitrequest.OutboxRetiredHours+2)
		if got := countKeys(t, receiver, tagSpan(keys.RetiredDedup)); got != 0 {
			t.Errorf("the receiver holds %d retired records after %d hours, want 0", got, commitrequest.OutboxRetiredHours+2)
		}
	})
}

// A FENCE TENANT of a sender whose group waits for its backoff ends the
// wait: after the backoff, the delivery comes to rest, and the group has no
// error of a last try. UNFENCE TENANT sends the events.
func TestAFenceEndsTheBackoffOfAGroupOfTheSender(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		n := streamNode(t, v, nil)
		events, _ := outboxTargets(t, n)
		ts := distinctTenants(t, 2)
		a, b := ts[0], ts[1]
		ft := &failingTransport{outboxTransport: n.outbox.t, failStore: true}
		n.outbox.t = ft
		ids := emitAsync(t, n, a, events, b, 'f', 2)
		n.o.Executor.RunUntilQuiet()
		g := outboxkey.OutboxGroup{Src: tenantOf(a), Dst: tenantOf(b), Target: events.id}
		if r, ok := n.outbox.lastError(shardOf(n, a).id, g); !ok || r != reasons.LeaderUnavailable.Reason() {
			t.Fatalf("the reason of the group that cannot reach its receiver = %q, %v, want LEADER_UNAVAILABLE", r, ok)
		}

		fenceTenant(t, n, a, true)
		ft.failStore = false
		backgroundtest.RunFor(t, n.o.Executor, v, outboxRetryMax)
		if r, ok := n.outbox.lastError(shardOf(n, a).id, g); ok {
			t.Errorf("the group of the fenced sender has the reason %q", r)
		}
		checkStored(t, n, events, b, nil)

		fenceTenant(t, n, a, false)
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, events, b, ids)
	})
}

// The time of the next pass of the delivery is after now, also when the
// backoff of a group ended and the pass did not try the group: after a shard
// failed, the pass comes outboxRetryMax later.
func TestTheNextPassOfTheDeliveryIsAfterNow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		n := streamNode(t, v, nil)
		e := n.outbox
		s := e.senders[n.dataShards[0].id]
		g := outboxkey.OutboxGroup{Src: keyspace.NoTenant(), Dst: keyspace.NoTenant(), Target: 1}
		e.waited(s, g, e.gens(s, g, -1), waitBackoff, reasons.LeaderUnavailable.Reason())
		defer e.forget(s, g)
		if _, err := v.Advance(outboxRetryMin); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			retryAll bool
			want     time.Duration
		}{{false, outboxRetryMin}, {true, outboxRetryMax}} {
			s.retryAll = tc.retryAll
			if got := e.nextTry(s).Sub(v.Now()); got != tc.want {
				t.Errorf("after a pass with a failed shard %t, the next pass comes in %v, want %v", tc.retryAll, got, tc.want)
			}
		}
		s.retryAll = false
	})
}

// DROP OUTBOX wakes the upkeep, which retires the records of the events that
// it discarded and, an hour later, sweeps the hours that hold no event.
func TestDropOutboxWakesTheUpkeep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		e := newOutboxDropEnv(t, streamNode(t, v, nil))
		n := e.n
		e.emit(t, "", "EMIT ASYNC INTO g (n) VALUES (1)")
		n.o.Executor.RunUntilQuiet()
		sh := n.global
		e.drop(t, "DROP OUTBOX TO GLOBAL", 1)
		n.o.Executor.RunUntilQuiet()
		if got := countKeys(t, sh, outboxkey.OutboxPendingRetireSpan()); got != 0 {
			t.Errorf("the sender keeps %d keys of events to retire after DROP OUTBOX, want 0", got)
		}
		advanceHours(t, n, v, 2)
		if got := countKeys(t, sh, outboxkey.OutboxHourRefSpan()); got != 0 {
			t.Errorf("the sender holds %d counts of hours after an hour, want 0", got)
		}
	})
}

// A pass of the upkeep is quiet (the scene "outbox_upkeep_quiet") when it
// ends with no work before a later time of the clock. A pass during which
// the clock passed the hour of a sweep that a shard that the pass had
// already left needs is not quiet, and has work at once: the next pass
// sweeps, and then it is quiet. So a quiet pass whose end read the clock
// after a move of the clock left no sweep due at that time.
func TestAPassOfTheUpkeepThatTheClockPassesIsNotQuiet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: v, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		n := leadNode(t, Options{InMemory: true, Clock: v, Executor: ex})
		e := n.outbox
		events, _ := outboxTargets(t, n)
		ts := distinctTenants(t, 3)
		index := func(id string) int { return slices.Index(n.dataShards, shardOf(n, id)) }
		slices.SortFunc(ts, func(x, y string) int { return index(x) - index(y) })
		a, b := ts[0], ts[1]
		sender := shardOf(n, a)
		quiet := func() uint64 { return testport.SceneCount("outbox_upkeep_quiet") }

		before := quiet()
		ids := emitAsync(t, n, a, events, b, 'q', 2)
		n.o.Executor.RunUntilQuiet()
		checkStored(t, n, events, b, ids)
		if testport.Enabled && quiet() == before {
			t.Fatal("the upkeep ended no quiet pass after it retired the records of the events, with the sweep of their hour at a later time")
		}
		if got := countKeys(t, sender, outboxkey.OutboxHourRefSpan()); got == 0 {
			t.Fatal("the sender holds no count of the hour of its events before the hour passed")
		}

		before = quiet()
		e.wakeUpkeep()
		stepUntil(t, ex, func() bool { return e.upInPass && e.upShard > index(a) })
		if !e.upInPass || e.upShard <= index(a) {
			t.Fatalf("the pass of the upkeep is at shard %d, in a pass %t, want a pass after the shard %d of the sender", e.upShard, e.upInPass, index(a))
		}
		if _, err := v.Advance(3 * time.Hour); err != nil {
			t.Fatal(err)
		}
		stepUntil(t, ex, func() bool { return !e.upInPass })
		if got := quiet() - before; got != 0 {
			t.Errorf("the pass of the upkeep that the clock passed the hour of the sweep of shard %d during recorded %d quiet passes, want 0", index(a), got)
		}
		n.o.Executor.RunUntilQuiet()
		if got := quiet() - before; testport.Enabled && got != 1 {
			t.Errorf("the upkeep recorded %d quiet passes after the move of the clock, want the one after the sweep", got)
		}
		if got := countKeys(t, sender, outboxkey.OutboxHourRefSpan()); got != 0 {
			t.Errorf("the sender holds %d counts of hours after the quiet pass, want 0", got)
		}
	})
}
