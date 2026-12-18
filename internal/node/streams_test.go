package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// streamNode opens a node in memory on clk, with the metrics in reg when it
// is not nil and an executor of backgroundtest, and leads. It returns when
// the executor is quiet. It closes the node at the end of the test.
func streamNode(t *testing.T, clk clock.Clock, reg *metrics.Registry) *Node {
	t.Helper()
	return leadNode(t, withExecutor(t, Options{InMemory: true, Clock: clk, Metrics: reg}))
}

// leadNode opens a node with o and the stop function of a test halter, and
// leads. It returns when the executor of the node is quiet. It closes the
// node at the end of the test.
func leadNode(t *testing.T, o Options) *Node {
	t.Helper()
	h, _, codes := testHalter()
	o.Stop = h.Stop
	n, err := Open(o)
	if err != nil {
		t.Fatalf("open the node: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("close the node: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("the node stopped the process with the codes %v", *codes)
		}
	})
	if _, err := n.Lead(t.Context()); err != nil {
		t.Fatalf("lead: %v", err)
	}
	// The first steps of the tasks of the leader take snapshots of the Data
	// Shards. A snapshot after the next expiry wakes the pass, so those
	// steps end here, before a test moves the clock.
	n.o.Executor.RunUntilQuiet()
	return n
}

// changeCatalog commits mutations that change the catalog on Meta, and syncs
// them to every Data Shard. The sync wakes the pass of the transitions, so
// changeCatalog returns when the executor of the node is quiet: the pass ran
// before the test moves the clock.
func changeCatalog(t *testing.T, n *Node, mutations []logentry.Mutation, marks []commitrequest.Mark) {
	t.Helper()
	v, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	lsn, catalogVersion := v.LSN(), v.CatalogVersion()
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	ans, err := n.metaAdj.Commit(t.Context(), commitrequest.Request{Snapshot: lsn, Mutations: mutations, Marks: marks, BaseCatalogVersion: ids.CatalogVersion(catalogVersion), ChangesCatalog: true})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("commit the change of the catalog = %+v, %v", ans, err)
	}
	n.metaAdj.Release(ans.Ticket)
	if err := waitShardAppliedLSN(t.Context(), n.meta, ans.LSN); err != nil {
		t.Fatal(err)
	}
	if err := n.syncer.SyncAllTo(t.Context(), ans.LSN); err != nil {
		t.Fatalf("sync the catalog: %v", err)
	}
	n.o.Executor.RunUntilQuiet()
}

// createStream creates the Stream def with the name name in the namespace
// public, and returns its ID.
func createStream(t *testing.T, n *Node, name string, def catalog.Stream) catalog.ObjectID {
	t.Helper()
	id, err := n.metaAdj.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	def.ID = catalog.ObjectID(id)
	target, err := catalog.EncodeNameTarget(def.Object())
	if err != nil {
		t.Fatal(err)
	}
	desc, err := catalog.EncodeDescriptor(&def)
	if err != nil {
		t.Fatal(err)
	}
	changeCatalog(t, n, []logentry.Mutation{
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, name), Value: target},
		logentry.TablePut{Key: catalog.DescriptorKey(def.ID), Value: desc},
	}, []commitrequest.Mark{{Key: catalog.IDCounterKey(), Prefix: catalog.IDCounterPrefix(), Value: commitrequest.HighestObjectID}})
	return def.ID
}

// limitsOf returns the limits of a Stream that an EMIT to it carries.
func limitsOf(def catalog.Stream) commitrequest.StreamLimits {
	lim := commitrequest.StreamLimits{
		MaxSize:          limitOf(def.HasMaxSize, def.MaxSizeBytes),
		MaxSizePerTenant: limitOf(def.HasMaxSizePerTenant, def.MaxSizePerTenantBytes),
		DropOldest:       def.OnFull == catalog.OnFullDropOldest,
	}
	if def.HasMaxAge {
		lim.MaxAge = opt.Some(ids.DurationMicros(def.MaxAgeMicros))
	}
	return lim
}

// shardOf returns the Data Shard of the events of tenant, or of the events
// with no tenant for "".
func shardOf(n *Node, tenant string) *shardUnit {
	if tenant == "" {
		return n.global
	}
	return n.byID[shardmap.Default().ShardForTenant(testTenantType, tenant)]
}

// payloadColumn is the column p of the events of the Streams and the Queues
// of the tests, which holds the payload of an event.
var payloadColumn = catalog.Column{ID: 9, Name: "p", Type: typestest.Nullable(types.Of(types.Bytes))}

// withPayload returns the events e with the column p after their columns.
func withPayload(e catalog.EventSchema) catalog.EventSchema {
	e.Columns = append(slices.Clone(e.Columns), payloadColumn)
	e.MaxColumnID = max(e.MaxColumnID, payloadColumn.ID)
	return e
}

// testStream returns the definition of a new Stream without TENANT KEY
// whose events have the column p.
func testStream() *catalog.Stream {
	def := catalog.NewStream(0)
	def.Schema = withPayload(catalog.EventSchema{})
	return def
}

// tenantStream returns the definition of a new Stream with TENANT KEY of
// the tenant type testTenantType whose events have the column p.
func tenantStream() *catalog.Stream {
	def := catalog.NewStream(0)
	def.Schema = withPayload(tenantSchema())
	return def
}

// eventPayload returns the bytes of the columns of an event of the events
// e of the tenant tenant, or of no tenant for "", whose column p holds p:
// the column of TENANT KEY holds the tenant, and the other columns NULL.
func eventPayload(t *testing.T, e catalog.EventSchema, tenant string, p []byte) []byte {
	t.Helper()
	values := make([]types.Value, len(e.Columns))
	for i, c := range e.Columns {
		switch {
		case c.ID == payloadColumn.ID:
			values[i] = types.BytesValue(string(p))
		case e.HasTenant() && c.ID == e.TenantColumn:
			values[i] = types.StringValue(tenant)
		default:
			values[i] = types.Null()
		}
	}
	data, err := access.EncodeEventColumns(e.Columns, values)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// payloadOf returns the value of the column p of the delivered event d, or
// nil when d has no such column or NULL in it.
func payloadOf(d Delivered) []byte {
	for i, c := range d.Columns {
		if c.Name == payloadColumn.Name && !d.Values[i].IsNull() {
			return []byte(d.Values[i].AsBytes())
		}
	}
	return nil
}

// emitEvents commits count events of the tenant to the stream id, in one
// request, and waits until the shard applied it.
func emitEvents(t *testing.T, n *Node, id catalog.ObjectID, def catalog.Stream, tenant string, count int) {
	t.Helper()
	sh := shardOf(n, tenant)
	var ops []commitrequest.StreamOp
	for i := range count {
		var eid [16]byte
		eid[0], eid[14], eid[15] = 0x01, byte(i>>8), byte(i)
		ops = append(ops, commitrequest.StreamEmit{Stream: logentry.StreamID(id), Limits: limitsOf(def), Event: logentry.StreamEvent{
			EventID: eid, HasTenant: tenant != "", TenantTypeID: testTenantType, Tenant: tenant, Payload: eventPayload(t, def.Schema, tenant, []byte(fmt.Sprintf("event %d", i))),
		}})
	}
	commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), StreamOps: ops, BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion())})
}

// emitScheduled commits count events of the tenant to the stream id, VISIBLE
// AT the time at, in one request, and waits until the shard applied it. It
// returns the receipts of the events.
func emitScheduled(t *testing.T, n *Node, id catalog.ObjectID, def catalog.Stream, tenant string, count int, at time.Time) []string {
	t.Helper()
	sh := shardOf(n, tenant)
	var ops []commitrequest.StreamOp
	for i := range count {
		var eid [16]byte
		eid[0], eid[1], eid[14], eid[15] = 0x02, byte(at.Unix()), byte(i>>8), byte(i)
		ops = append(ops, commitrequest.StreamEmit{
			Stream: logentry.StreamID(id), Limits: limitsOf(def),
			Event:    logentry.StreamEvent{EventID: eid, HasTenant: tenant != "", TenantTypeID: testTenantType, Tenant: tenant, Payload: eventPayload(t, def.Schema, tenant, []byte(fmt.Sprintf("later %d", i)))},
			Schedule: commitrequest.Schedule{Kind: commitrequest.ScheduleAt, AtMicros: ids.EpochMicros(at.UnixMicro()), LatestMicros: math.MaxInt64, Token: uint64(i)},
		})
	}
	ans := commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), StreamOps: ops, BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion())})
	var receipts []string
	for _, e := range ans.Emits {
		receipts = append(receipts, e.Receipt)
	}
	return receipts
}

// commitOn commits req on sh, and waits until sh applied it.
func commitOn(t *testing.T, sh *shardUnit, req commitrequest.Request) commitrequest.Answer {
	t.Helper()
	ans, err := sh.adj.Load().Commit(t.Context(), req)
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("commit on shard %q = %+v, %v", sh.id, ans, err)
	}
	sh.adj.Load().Release(ans.Ticket)
	if err := waitShardAppliedLSN(t.Context(), sh, ans.LSN); err != nil {
		t.Fatal(err)
	}
	return ans
}

// streamOn is what the state of sh holds of the stream id.
type streamOn struct {
	stats  streamkey.StreamShardStats
	end    uint64
	runs   int
	endLen int
	live   []uint64
}

// readStream reads what the last state of sh holds of the stream id: its
// counts, its end, and the positions whose events the state holds.
func readStream(t *testing.T, sh *shardUnit, id catalog.ObjectID) streamOn {
	t.Helper()
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := v.Close(); err != nil {
			t.Error(err)
		}
	}()
	var s streamOn
	if s.stats, err = shardStats(v, id); err != nil {
		t.Fatal(err)
	}
	root, found, err := v.StreamRoot(logentry.StreamID(id))
	if err != nil {
		t.Fatal(err)
	}
	if found {
		s.end = root.End
		for range root.Deleted.Ranges() {
			s.runs++
		}
		raw, _, err := v.Get(streamkey.StreamEndKey(id))
		if err != nil {
			t.Fatal(err)
		}
		s.endLen = len(raw)
	}
	for pos := range s.end {
		_, err := v.StreamEvent(logentry.StreamID(id), pos)
		switch {
		case err == nil:
			s.live = append(s.live, pos)
		case !errors.Is(err, statemachine.ErrNoEvent):
			t.Fatalf("StreamEvent(%d, %d): %v", id, pos, err)
		}
	}
	return s
}

// committed returns the LSN of the last entry of each Data Shard.
func committed(n *Node) []logentry.LSN {
	var out []logentry.LSN
	for _, sh := range n.dataShards {
		out = append(out, sh.log.CommittedLSN())
	}
	return out
}

// A pass of the transitions deletes the events whose max_age passed, in
// entries of at most commitrequest.MaxExpiredEvents events, and writes no
// entry when no event expired.
func TestAdvanceTransitionsDeletesTheExpiredEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		def := catalog.Stream{OnFull: catalog.OnFullReject, HasMaxAge: true, MaxAgeMicros: 10_000_000}
		// A stream with no event comes first in the catalog.
		createStream(t, n, "empty", def)
		id := createStream(t, n, "s", def)
		emitEvents(t, n, id, def, "", 2*commitrequest.MaxExpiredEvents+500)
		emitEvents(t, n, id, def, "tenant-a", 3)
		if _, err := clk.Advance(5 * time.Second); err != nil {
			t.Fatal(err)
		}
		emitEvents(t, n, id, def, "", 1)
		before := committed(n)
		if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
			t.Fatalf("AdvanceTransitions: %v", err)
		}
		if got := committed(n); fmt.Sprint(got) != fmt.Sprint(before) {
			t.Fatalf("a pass with no expired event wrote entries: the shards are at %v, and were at %v", got, before)
		}
		if _, err := clk.Advance(6 * time.Second); err != nil {
			t.Fatal(err)
		}
		if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
			t.Fatalf("AdvanceTransitions: %v", err)
		}
		global := readStream(t, n.global, id)
		if global.stats.VisibleCount != 1 || len(global.live) != 1 || global.live[0] != 2*commitrequest.MaxExpiredEvents+500 {
			t.Errorf("the Global Shard has %d events at %v, want the last one", global.stats.VisibleCount, global.live)
		}
		if global.runs != 1 {
			t.Errorf("the Global Shard has %d runs of deleted positions, want 1", global.runs)
		}
		if got, want := n.global.log.CommittedLSN()-before[0], logentry.LSN(3); got != want {
			t.Errorf("the expiry of the Global Shard wrote %d entries, want %d of at most %d events", got, want, commitrequest.MaxExpiredEvents)
		}
		tenant := readStream(t, shardOf(n, "tenant-a"), id)
		if tenant.stats.VisibleCount != 0 || len(tenant.live) != 0 {
			t.Errorf("the shard of tenant-a has %d events at %v, want none", tenant.stats.VisibleCount, tenant.live)
		}
		before = committed(n)
		if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
			t.Fatalf("AdvanceTransitions: %v", err)
		}
		if got := committed(n); fmt.Sprint(got) != fmt.Sprint(before) {
			t.Errorf("a second pass wrote entries: the shards are at %v, and were at %v", got, before)
		}
	})
}

// The pass of the transitions deletes the expired events at their time,
// which the commit of the events gave it, without a call of
// AdvanceTransitions.
func TestThePassDeletesTheExpiredEventsAtTheirTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		def := catalog.Stream{OnFull: catalog.OnFullReject, HasMaxAge: true, MaxAgeMicros: 1_000_000}
		id := createStream(t, n, "s", def)
		emitEvents(t, n, id, def, "", 3)
		backgroundtest.RunFor(t, n.o.Executor, clk, time.Duration(def.MaxAgeMicros)*time.Microsecond)
		if got := readStream(t, n.global, id); got.stats.VisibleCount != 0 || len(got.live) != 0 {
			t.Errorf("after max_age, the Global Shard has %d events at %v, want none", got.stats.VisibleCount, got.live)
		}
	})
}

// A snapshot of a Data Shard after the time at which its next event expires
// wakes the pass at once, without the timer. The clock of the node jumps
// past the expiry and makes no timers, as the clock of the operating system
// that a test of the test-only build moves, so the timer of the pass does
// not fire at the jump. The test checks the free mode of the executor, the
// one with a timer, so the node runs on the executor that Open makes: in
// the stepped mode, a step of the pass is due at the jump.
func TestASnapshotAfterTheNextExpiryWakesThePass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := leadNode(t, Options{InMemory: true, Clock: struct{ clock.Clock }{clk}})
		def := catalog.Stream{OnFull: catalog.OnFullReject, HasMaxAge: true, MaxAgeMicros: 1_000_000}
		id := createStream(t, n, "s", def)
		emitEvents(t, n, id, def, "", 3)
		if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
			t.Fatal(err)
		}
		// The goroutine of the timers of the executor reads the clock again
		// at each wake, also at a wake that the last steps gave it before
		// they ended: it waits before the clock jumps.
		synctest.Wait()
		if _, err := clk.Advance(2 * time.Second); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := readStream(t, n.global, id); got.stats.VisibleCount != 3 {
			t.Fatalf("before a snapshot, the Global Shard has %d events, want 3: the pass ran before the test woke it", got.stats.VisibleCount)
		}
		v, err := expiringViews{stateViews: stateViews{n.global.machine.Views()}, n: n, sh: n.global}.View()
		if err != nil {
			t.Fatal(err)
		}
		if err := v.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := readStream(t, n.global, id); got.stats.VisibleCount != 0 {
			t.Errorf("after the snapshot, the Global Shard has %d events, want none", got.stats.VisibleCount)
		}
	})
}

// A pass retires the positions that TRUNCATE STREAM left below the oldest
// event of the stream, and writes nothing when no such position is left.
// After many truncations, the end of the stream holds one run of deleted
// positions.
func TestThePassRetiresThePositionsThatTruncateLeft(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		def := catalog.Stream{OnFull: catalog.OnFullReject}
		// A stream with no event comes first in the catalog.
		createStream(t, n, "empty", def)
		id := createStream(t, n, "s", def)
		a, b := sameShardTenants(t)
		sh := shardOf(n, a)
		truncate := func(tenant string) {
			t.Helper()
			commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()), StreamOps: []commitrequest.StreamOp{
				commitrequest.StreamTruncate{Stream: id, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), tenant)},
			}})
		}
		pass := func() {
			t.Helper()
			if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
				t.Fatalf("AdvanceTransitions: %v", err)
			}
		}
		emitEvents(t, n, id, def, a, 1)
		for range 50 {
			emitEvents(t, n, id, def, b, 5)
			truncate(b)
			pass()
		}
		// The event of a is the oldest, so the positions of b after it stay.
		got := readStream(t, sh, id)
		if got.runs != 0 || len(got.live) != 1+50*5 {
			t.Fatalf("with an older live event, the stream has %d runs of deleted positions and %d positions with events, want 0 and %d", got.runs, len(got.live), 1+50*5)
		}
		truncate(a)
		pass()
		got = readStream(t, sh, id)
		if got.runs != 1 || len(got.live) != 0 || got.endLen > 8+8 {
			t.Errorf("after the retirement, the stream has %d runs of deleted positions, the events at %v, and an end of %d bytes, want 1 run, none, and at most %d bytes", got.runs, got.live, got.endLen, 8+8)
		}
		for range 50 {
			emitEvents(t, n, id, def, b, 3)
			truncate(b)
			pass()
		}
		got = readStream(t, sh, id)
		if got.runs != 1 || got.endLen > 8+8 {
			t.Errorf("after a long run of truncations and retirements, the stream has %d runs of deleted positions and an end of %d bytes, want 1 run in at most %d bytes", got.runs, got.endLen, 8+8)
		}
		before := committed(n)
		pass()
		if got := committed(n); fmt.Sprint(got) != fmt.Sprint(before) {
			t.Errorf("a pass with no position to retire wrote entries: the shards are at %v, and were at %v", got, before)
		}
	})
}

// sameShardTenants returns two tenants whose events are on one Data Shard.
func sameShardTenants(t *testing.T) (string, string) {
	t.Helper()
	sm := shardmap.Default()
	seen := map[string]string{}
	for i := range 200 {
		tenant := fmt.Sprintf("tenant-%03d", i)
		sid := sm.ShardForTenant(testTenantType, tenant)
		if other, ok := seen[string(sid)]; ok {
			return other, tenant
		}
		seen[string(sid)] = tenant
	}
	t.Fatal("no two tenants are on one shard")
	return "", ""
}

// The drop of a Stream deletes the keys of its events and of its counts,
// and its positions, on every Data Shard, through the delta of the catalog
// and through the diff of the catalogs.
func TestTheDropOfAStreamDeletesItsStateOnEveryDataShard(t *testing.T) {
	for _, path := range []string{"delta", "diff"} {
		t.Run(path, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := streamNode(t, clock.Real{}, nil)
				def := catalog.Stream{OnFull: catalog.OnFullReject}
				id := createStream(t, n, "s", def)
				other := createStream(t, n, "kept", def)
				for _, tenant := range []string{"", "tenant-a", "tenant-b"} {
					emitEvents(t, n, id, def, tenant, 3)
					emitEvents(t, n, other, def, tenant, 2)
				}
				drop := []logentry.Mutation{
					logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "s")},
					logentry.TableDelete{Key: catalog.DescriptorKey(id)},
				}
				if path == "diff" {
					// The deltas are gone, so the sync reads the diff of
					// the catalogs.
					n.syncer.mu.Lock()
					n.syncer.deltas, n.syncer.baseVersion = nil, 1<<40
					n.syncer.mu.Unlock()
				}
				changeCatalog(t, n, drop, nil)
				for _, sh := range n.dataShards {
					v, err := sh.machine.Views().View()
					if err != nil {
						t.Fatal(err)
					}
					for _, span := range []keyspace.Span{streamkey.StreamEventGroupSpan(id), streamkey.StreamMetaGroupSpan(id)} {
						if err := v.Scan(span.Start, span.End, func(key, _ []byte) error {
							return fmt.Errorf("the key %x of the dropped stream is left", key)
						}); err != nil {
							t.Errorf("shard %q: %v", sh.id, err)
						}
					}
					if _, found, err := v.StreamRoot(logentry.StreamID(id)); err != nil || found {
						t.Errorf("shard %q has the end of the dropped stream (%v, %v)", sh.id, found, err)
					}
					if err := v.Close(); err != nil {
						t.Fatal(err)
					}
				}
				for _, tenant := range []string{"", "tenant-a"} {
					if got := readStream(t, shardOf(n, tenant), other); len(got.live) != 2 {
						t.Errorf("the stream that was not dropped has the events at %v on the shard of %q, want 2", got.live, tenant)
					}
				}
				if err := n.checkpoint(); err != nil {
					t.Fatalf("checkpoint: %v", err)
				}
				// The stages of the Table / State layers remove the files
				// after their flushes.
				n.o.Executor.RunUntilQuiet()
				// A read before the drop finds no event once the Stream
				// layer removed the dropped stream.
				for _, tenant := range []string{"", "tenant-a", "tenant-b"} {
					sh := shardOf(n, tenant)
					if _, streams := sh.machine.Layers(); streams.Len(uint64(id)) != 0 {
						t.Errorf("after the drop, the stream layer of shard %q has positions of the dropped stream", sh.id)
					} else if _, err := streams.ReadPosition(uint64(id), 0, 0); !errors.Is(err, stream.ErrNotFound) {
						t.Errorf("after the checkpoint, the stream layer of shard %q still has the dropped stream: a read before the drop returned %v", sh.id, err)
					}
				}
			})
		})
	}
}

// The reader of the state of the Adjudicator reads the keys and the first
// keys of ranges, at most their limits, from one state at the LSN that it
// asks for or after it.
func TestReadStateReadsOneState(t *testing.T) {
	m, err := statemachine.Open(vfs.NewMem(), "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	apply := func(lsn logentry.LSN, mutations ...logentry.Mutation) {
		t.Helper()
		data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: time.Unix(int64(lsn), 0), Mutations: mutations})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(lsn, data); err != nil {
			t.Fatal(err)
		}
	}
	var mutations []logentry.Mutation
	for _, k := range []string{"a", "b", "c", "d"} {
		mutations = append(mutations, logentry.TablePut{Key: []byte(k), Value: []byte("v" + k)})
	}
	mutations = append(mutations, logentry.TablePut{Key: []byte("e"), Value: []byte{}})
	apply(1, mutations...)
	read := stateReader(m.Views())
	r, err := read(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	apply(2, logentry.TableDelete{Key: []byte("a")})
	if r.LSN() != 1 {
		t.Errorf("the read is of the state at %d, want 1", r.LSN())
	}
	for _, c := range []struct {
		lower, upper string
		limit        int
		want         string
	}{
		{"a", "z", 2, "[a=va b=vb]"},
		{"b", "d", 10, "[b=vb c=vc]"},
		{"a", "z", 0, "[]"},
		{"x", "z", 3, "[]"},
	} {
		kvs, err := r.Scan([]byte(c.lower), []byte(c.upper), c.limit)
		got := []string{}
		for _, kv := range kvs {
			got = append(got, string(kv.Key)+"="+string(kv.Value))
		}
		if err != nil || fmt.Sprint(got) != c.want {
			t.Errorf("Scan(%q, %q, %d) = %v, %v, want %s", c.lower, c.upper, c.limit, got, err, c.want)
		}
	}
	for key, want := range map[string]string{"a": "va", "e": "", "z": "<nil>"} {
		v, err := r.Get([]byte(key))
		value, found := v.Get()
		got := string(value)
		if !found {
			got = "<nil>"
		}
		if err != nil || got != want {
			t.Errorf("Get(%q) = %q, %v, want %q", key, got, err, want)
		}
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := read(ctx, 3); !errors.Is(err, context.Canceled) {
		t.Errorf("stateReader of an LSN that the state never reaches, with a canceled context = %v, want %v", err, context.Canceled)
	}
}

// /metrics has a series of each metric of the buffers for each Stream and
// each Queue, with its object_type, summed over the Data Shards, except the
// series that the rules omit: the max_size of a Stream with none.
func TestTheMetricsOfTheStreams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			t.Fatal(err)
		}
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, reg)
		limits := catalog.Stream{Schema: withPayload(tenantSchema()), OnFull: catalog.OnFullReject, HasMaxSize: true, MaxSizeBytes: 4 << 20}
		plain := catalog.Stream{Schema: withPayload(catalog.EventSchema{}), OnFull: catalog.OnFullReject}
		limitsID := createStream(t, n, "limited", limits)
		plainID := createStream(t, n, "plain", plain)
		q := testQueueDef()
		q.ID = createQueue(t, n, "jobs", q)
		a, b := otherShardTenants(t)
		for _, tenant := range []string{a, b} {
			emitEvents(t, n, limitsID, limits, tenant, 3)
		}
		emitEvents(t, n, plainID, plain, "", 3)
		// The scheduled events count in the events and their size.
		emitScheduled(t, n, plainID, plain, "", 2, clk.Now().Add(time.Hour))
		if err := emitQueue(t, n, q, 1, 10); err != nil {
			t.Fatal(err)
		}
		lines := scrapeMetricLines(t, reg)
		series := func(name, objectType, object string) string {
			return fmt.Sprintf(`%s{object_name=%q,object_type=%q,schema_name="public"}`, name, object, objectType)
		}
		// Each payload, "event N" or "later N", has 7 bytes, and each event
		// counts at least 64 bytes.
		limitsSize := 6 * max(64, len(eventPayload(t, limits.Schema, a, []byte("event 0"))))
		plainSize := 5 * max(64, len(eventPayload(t, plain.Schema, "", []byte("event 0"))))
		queueSize := max(64, len(eventPayload(t, q.Schema, "", bytes.Repeat([]byte{1}, 10))))
		for _, c := range []struct {
			name, objectType, object, value string
		}{
			{"osmia_buffer_events", "STREAM", "limited", "6"},
			{"osmia_buffer_events", "STREAM", "plain", "5"},
			{"osmia_buffer_events", "QUEUE", "jobs", "1"},
			{"osmia_buffer_size_bytes", "STREAM", "limited", fmt.Sprint(limitsSize)},
			{"osmia_buffer_size_bytes", "STREAM", "plain", fmt.Sprint(plainSize)},
			{"osmia_buffer_size_bytes", "QUEUE", "jobs", fmt.Sprint(queueSize)},
			{"osmia_buffer_max_size_bytes", "STREAM", "limited", "4.194304e+06"},
			{"osmia_buffer_max_size_bytes", "QUEUE", "jobs", "1.048576e+06"},
			{"osmia_emitted_events_total", "STREAM", "limited", "6"},
			{"osmia_emitted_events_total", "STREAM", "plain", "5"},
			{"osmia_emitted_events_total", "QUEUE", "jobs", "1"},
		} {
			key := series(c.name, c.objectType, c.object)
			if got, want := lines[key], key+" "+c.value; got != want {
				t.Errorf("/metrics has %q, want %q", got, want)
			}
		}
		if got, ok := lines[series("osmia_buffer_max_size_bytes", "STREAM", "plain")]; ok {
			t.Errorf("/metrics has %q, want no series", got)
		}
	})
}

// The metrics of the deliveries show each Queue next to the Consumers, with
// object_type QUEUE: the counters of its deliveries stay while it exists,
// and its events in process on each shard are split by their state.
func TestTheMetricsOfTheDeliveriesOfAQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			t.Fatal(err)
		}
		n := streamNode(t, clock.NewVirtual(clock.Real{}), reg)
		q := testQueueDef()
		q.ID = createQueue(t, n, "jobs", q)
		for b := range byte(2) {
			if err := emitQueue(t, n, q, b+1, 10); err != nil {
				t.Fatal(err)
			}
		}
		w, err := n.Subscribe(t.Context(), "jobs", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		if _, err := w.Next(t.Context()); err != nil {
			t.Fatal(err)
		}
		got, err := n.deliveryMetrics()
		if err != nil {
			t.Fatal(err)
		}
		i := slices.IndexFunc(got, func(d metrics.Delivery) bool { return d.ObjectType == metrics.ObjectQueue && d.ObjectName == "jobs" })
		if i < 0 {
			t.Fatalf("the metrics of the deliveries = %+v, want the Queue jobs", got)
		}
		d := got[i]
		if d.Workers != 1 || d.Delivered != 1 || d.PendingEvents != 1 {
			t.Errorf("the Queue has %d workers, %d deliveries, and %d pending events, want 1, 1, and 1", d.Workers, d.Delivered, d.PendingEvents)
		}
		var delivering, waiting uint64
		for _, sh := range d.Inflight {
			delivering += sh.Delivering
			waiting += sh.RetryWaiting + sh.Deferred
		}
		if len(d.Inflight) != len(n.dataShards) || delivering != 1 || waiting != 0 {
			t.Errorf("the events in process of the Queue = %+v, want one in delivery on one of the %d shards", d.Inflight, len(n.dataShards))
		}
		lines := scrapeMetricLines(t, reg)
		key := `osmia_delivered_events_total{object_name="jobs",object_type="QUEUE",schema_name="public"}`
		if got, want := lines[key], key+" 1"; got != want {
			t.Errorf("/metrics has %q, want %q", got, want)
		}
	})
}

// visibleOn reports whether the event of the tenant with the sequence number
// seq of the stream id is visible in the last state of its shard.
func visibleOn(t *testing.T, n *Node, id catalog.ObjectID, tenant string, seq uint64) bool {
	t.Helper()
	v, err := shardOf(n, tenant).machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := v.Close(); err != nil {
			t.Error(err)
		}
	}()
	key, err := streamkey.StreamBySeqKey(id, keyspace.ForTenant(testTenantType, tenant), seq)
	if tenant == "" {
		key, err = streamkey.StreamBySeqKey(id, keyspace.NoTenant(), seq)
	}
	if err != nil {
		t.Fatal(err)
	}
	_, found, err := v.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	return found
}

// A pass of the transitions makes the scheduled events whose visible_at came
// visible on every Data Shard, and writes no entry before their time or once
// they are visible. The time of the next transition of a shard is the time
// of its next scheduled event, and a snapshot after it wakes the pass. The
// clock of the node jumps and makes no timers, as in
// TestASnapshotAfterTheNextExpiryWakesThePass, so the node runs on the
// executor in the free mode that Open makes, as there.
func TestThePassMakesTheDueScheduledEventsVisible(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := leadNode(t, Options{InMemory: true, Clock: struct{ clock.Clock }{clk}})
		def := catalog.Stream{OnFull: catalog.OnFullReject}
		id := createStream(t, n, "s", def)
		due := clk.Now().Add(5 * time.Second)
		emitScheduled(t, n, id, def, "", 3, due)
		emitScheduled(t, n, id, def, "tenant-a", 2, due.Add(time.Second))
		if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
			t.Fatal(err)
		}
		if got, want := n.global.nextTransition.Load(), due.UnixMicro(); got != want {
			t.Fatalf("the next transition of the Global Shard is at %d, want the visible_at %d", got, want)
		}
		before := committed(n)
		// As in TestASnapshotAfterTheNextExpiryWakesThePass, the goroutine
		// of the timers waits before the clock jumps.
		synctest.Wait()
		if _, err := clk.Advance(5 * time.Second); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if visibleOn(t, n, id, "", 1) {
			t.Fatal("the event is visible before a pass ran")
		}
		v, err := expiringViews{stateViews: stateViews{n.global.machine.Views()}, n: n, sh: n.global}.View()
		if err != nil {
			t.Fatal(err)
		}
		if err := v.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		for seq := uint64(1); seq <= 3; seq++ {
			if !visibleOn(t, n, id, "", seq) {
				t.Errorf("after the snapshot woke the pass, the event %d of no tenant is not visible", seq)
			}
		}
		if visibleOn(t, n, id, "tenant-a", 1) {
			t.Error("the event of tenant-a is visible before its visible_at")
		}
		if _, err := clk.Advance(time.Second); err != nil {
			t.Fatal(err)
		}
		if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
			t.Fatal(err)
		}
		if !visibleOn(t, n, id, "tenant-a", 1) || !visibleOn(t, n, id, "tenant-a", 2) {
			t.Error("after AdvanceTransitions, the events of tenant-a are not visible")
		}
		if got := readStream(t, shardOf(n, "tenant-a"), id).stats; got.ScheduledCount != 0 || got.VisibleCount != 2 {
			t.Errorf("the shard of tenant-a has the counts %+v, want 2 visible events", got)
		}
		after := committed(n)
		if fmt.Sprint(after) == fmt.Sprint(before) {
			t.Fatal("the promotions wrote no entry")
		}
		if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
			t.Fatal(err)
		}
		if got := committed(n); fmt.Sprint(got) != fmt.Sprint(after) {
			t.Errorf("a pass with no due event wrote entries: the shards are at %v, and were at %v", got, after)
		}
		if got := n.global.nextTransition.Load(); got != noTransition {
			t.Errorf("the next transition of the Global Shard is at %d, want none", got)
		}
	})
}

// The retirement keeps the positions of the scheduled events: a scheduled
// event at the lowest position stays when the visible events after it
// expire and the positions that TRUNCATE left after it are dead, and the
// dead positions retire once no live event is below them.
func TestTheRetirementKeepsAScheduledEventAtALowPosition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		def := catalog.Stream{OnFull: catalog.OnFullReject, HasMaxAge: true, MaxAgeMicros: 10_000_000}
		id := createStream(t, n, "s", def)
		a, b := sameShardTenants(t)
		sh := shardOf(n, a)
		pass := func() {
			t.Helper()
			if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
				t.Fatalf("AdvanceTransitions: %v", err)
			}
		}
		truncate := func(tenant string) {
			t.Helper()
			commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()), StreamOps: []commitrequest.StreamOp{
				commitrequest.StreamTruncate{Stream: id, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), tenant)},
			}})
		}
		// The scheduled event of a is at the position 0.
		emitScheduled(t, n, id, def, a, 1, clk.Now().Add(time.Hour))
		emitEvents(t, n, id, def, a, 3)
		emitEvents(t, n, id, def, b, 2)
		truncate(b)
		if _, err := clk.Advance(5 * time.Second); err != nil {
			t.Fatal(err)
		}
		emitEvents(t, n, id, def, a, 1)
		if _, err := clk.Advance(6 * time.Second); err != nil {
			t.Fatal(err)
		}
		pass()
		got := readStream(t, sh, id)
		if fmt.Sprint(got.live) != "[0 4 5 6]" || got.stats.VisibleCount != 1 || got.stats.ScheduledCount != 1 {
			t.Fatalf("after the expiry, the stream has the events at %v and the counts %+v, want the scheduled event at 0, the dead positions 4 and 5 above it, and the visible event at 6", got.live, got.stats)
		}
		// At the visible_at of the scheduled event, which is not past
		// max_age yet.
		if _, err := clk.Advance(time.Hour - 11*time.Second); err != nil {
			t.Fatal(err)
		}
		pass()
		if !visibleOn(t, n, id, a, 1) {
			t.Fatal("the scheduled event at the position 0 did not become visible")
		}
		truncate(a)
		pass()
		got = readStream(t, sh, id)
		if len(got.live) != 0 || got.runs != 1 {
			t.Errorf("after the TRUNCATE of every tenant, the stream has the events at %v and %d runs of deleted positions, want none and 1", got.live, got.runs)
		}
	})
}

// A scheduled event survives a restart of the node, and becomes visible at
// its time after it.
func TestAScheduledEventBecomesVisibleAfterARestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		fsys := vfs.NewMem()
		h, _, codes := testHalter()
		open := func() *Node {
			t.Helper()
			n, err := Open(withExecutor(t, Options{FS: fsys, Dir: "data", Clock: clk, Stop: h.Stop}))
			if err != nil {
				t.Fatalf("open the node: %v", err)
			}
			if _, err := n.Lead(t.Context()); err != nil {
				t.Fatalf("lead: %v", err)
			}
			// The first removal of the expired idempotency records ends
			// before the test moves the clock, as in streamNode.
			n.o.Executor.RunUntilQuiet()
			return n
		}
		n := open()
		def := catalog.Stream{OnFull: catalog.OnFullReject}
		id := createStream(t, n, "s", def)
		emitScheduled(t, n, id, def, "tenant-a", 2, clk.Now().Add(time.Minute))
		if err := n.Close(t.Context(), false); err != nil {
			t.Fatalf("close the node: %v", err)
		}
		n = open()
		defer func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("close the node: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("the node stopped the process with the codes %v", *codes)
			}
		}()
		if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
			t.Fatal(err)
		}
		if got := readStream(t, shardOf(n, "tenant-a"), id).stats; got.ScheduledCount != 2 || visibleOn(t, n, id, "tenant-a", 1) {
			t.Fatalf("after the restart, the shard has the counts %+v, want 2 scheduled events", got)
		}
		if _, err := clk.Advance(time.Minute); err != nil {
			t.Fatal(err)
		}
		if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
			t.Fatal(err)
		}
		if !visibleOn(t, n, id, "tenant-a", 1) || !visibleOn(t, n, id, "tenant-a", 2) {
			t.Error("after the restart and the visible_at, the events are not visible")
		}
	})
}

// testTenantType is the tenant type of the tenants of the tests of the
// events, which emit their events with no statement.
const testTenantType = 7
