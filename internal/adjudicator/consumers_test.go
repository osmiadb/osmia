package adjudicator

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// testSet is a ConsumerSet of the tests. A filter matches a TYPE that it
// prefixes, and "#" matches every TYPE.
type testSet struct {
	catalog   logentry.LSN
	workQueue map[logentry.StreamID]bool
	byStream  map[logentry.StreamID][]uint64
	consumers map[uint64]Consumer
	filters   map[uint64]string
}

func newTestSet() *testSet {
	return &testSet{workQueue: map[logentry.StreamID]bool{}, byStream: map[logentry.StreamID][]uint64{}, consumers: map[uint64]Consumer{}, filters: map[uint64]string{}}
}

func (s *testSet) Catalog() logentry.LSN { return s.catalog }

func (s *testSet) Stream(id logentry.StreamID) (bool, []uint64, bool) {
	ids, ok := s.byStream[id]
	return s.workQueue[id], ids, ok
}

func (s *testSet) Consumer(id uint64) (Consumer, bool) {
	c, ok := s.consumers[id]
	return c, ok
}

func (s *testSet) Match(stream logentry.StreamID, typ string) []uint64 {
	var out []uint64
	for _, id := range s.byStream[stream] {
		if f := s.filters[id]; f == "#" || strings.HasPrefix(typ, f) {
			out = append(out, id)
		}
	}
	return out
}

// add returns a copy of s with the Consumer c of the filter filter.
func (s *testSet) add(c Consumer, filter string) *testSet {
	n := &testSet{catalog: s.catalog, workQueue: maps.Clone(s.workQueue), byStream: map[logentry.StreamID][]uint64{}, consumers: maps.Clone(s.consumers), filters: maps.Clone(s.filters)}
	for k, v := range s.byStream {
		n.byStream[k] = slices.Clone(v)
	}
	if _, ok := n.byStream[c.Stream]; !ok {
		n.byStream[c.Stream] = nil
	}
	n.byStream[c.Stream] = append(n.byStream[c.Stream], c.ID)
	n.consumers[c.ID], n.filters[c.ID] = c, filter
	return n
}

// consumerEnv is a streamEnv whose Streams have the Consumers of a testSet.
type consumerEnv struct {
	*streamEnv
	set   *testSet
	ready map[uint64]int
}

func newConsumerEnv(set *testSet) *consumerEnv {
	e := &consumerEnv{streamEnv: &streamEnv{j: newJournal(0), clk: &streamClock{now: t0}}, set: set, ready: map[uint64]int{}}
	e.cs = newChunkStore(e.j)
	e.a = Start(Config{
		Journal: e.j, Clock: e.clk, ReadChunk: e.cs.read, ReadRange: e.cs.readRange,
		Consumers: func(context.Context, logentry.LSN) (ConsumerSet, error) { return e.set, nil },
		ConsumersReady: func(ids []uint64) {
			for _, id := range ids {
				e.ready[id]++
			}
		},
	})
	return e
}

// alter gives the Consumer c its new settings in a new catalog version, as
// ALTER CONSUMER does.
func (e *consumerEnv) alter(t *testing.T, c Consumer) {
	t.Helper()
	n := e.set.add(c, e.set.filters[c.ID])
	n.byStream[c.Stream] = slices.DeleteFunc(n.byStream[c.Stream], func(id uint64) bool { return id == c.ID })
	n.byStream[c.Stream] = append(n.byStream[c.Stream], c.ID)
	slices.Sort(n.byStream[c.Stream])
	n.byStream[c.Stream] = slices.Compact(n.byStream[c.Stream])
	e.changeCatalog(t, n)
}

// changeCatalog commits a change of the catalog whose ConsumerSet is set.
func (e *consumerEnv) changeCatalog(t *testing.T, set *testSet, mutations ...logentry.Mutation) {
	t.Helper()
	version := e.a.catalog + 1
	set.catalog = version
	if len(mutations) == 0 {
		mutations = []logentry.Mutation{logentry.TablePut{Key: []byte("catalog"), Value: []byte{byte(version)}}}
	}
	ans, err := e.a.Commit(t.Context(), Request{Snapshot: e.j.last, Mutations: mutations, ChangesCatalog: true, Catalog: e.a.catalog, CatalogVersion: version})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("the change of the catalog = %+v, %v", ans, err)
	}
	e.a.Release(ans.LSN)
	e.set = set
}

// commitOps commits the operations as one request, built with the last
// catalog.
func (e *consumerEnv) commitOps(t *testing.T, ops ...commitrequest.StreamOp) (Answer, error) {
	t.Helper()
	ans, err := e.a.Commit(t.Context(), Request{Snapshot: e.j.last, StreamOps: ops, Catalog: e.a.catalog})
	if err == nil && ans.Kind == Committed && ans.LSN != 0 {
		e.a.Release(ans.LSN)
	}
	return ans, err
}

func (e *consumerEnv) mustCommit(t *testing.T, ops ...commitrequest.StreamOp) Answer {
	t.Helper()
	ans, err := e.commitOps(t, ops...)
	if err != nil || ans.Kind != Committed {
		t.Fatalf("commit of %d stream operations = %+v, %v, want Committed", len(ops), ans, err)
	}
	return ans
}

// testConsumer returns a Consumer of the stream with short times.
func testConsumer(id uint64, stream logentry.StreamID) Consumer {
	return Consumer{
		ID: id, Stream: stream, Start: ConsumerStartLatest, MaxInflightPerTenant: 16, AckWaitMicros: 10_000_000, MaxDeliver: 5,
		RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 8_000_000,
	}
}

// event returns an EMIT of an event of the TYPE typ, the tenant, and the
// ordering key to the stream.
func (e *consumerEnv) event(stream logentry.StreamID, tenant, typ, key string) commitrequest.StreamEmit {
	op := e.emit(stream, tenant, 10, commitrequest.StreamLimits{})
	op.Event.Type = typ
	op.Event.HasOrderingKey, op.Event.OrderingKey = key != "", key
	return op
}

// run commits the one operation op of a Consumer until its answer has no
// more work, and returns the deliveries.
func (e *consumerEnv) run(t *testing.T, op commitrequest.StreamOp) []commitrequest.Delivery {
	t.Helper()
	var out []commitrequest.Delivery
	for range 10000 {
		ans, err := e.commitOps(t, op)
		if err != nil || ans.Kind != Committed {
			t.Fatalf("commit of %T = %+v, %v", op, ans, err)
		}
		out = append(out, ans.Deliveries...)
		if !ans.More || (len(ans.Deliveries) > 0 && isDeliver(op)) {
			return out
		}
	}
	t.Fatalf("the operation %T still had more work after 10000 requests", op)
	return nil
}

func isDeliver(op commitrequest.StreamOp) bool {
	_, ok := op.(commitrequest.ConsumerDeliver)
	return ok
}

// deliver delivers at most n events of the Consumer c.
func (e *consumerEnv) deliver(t *testing.T, c Consumer, n int) []commitrequest.Delivery {
	t.Helper()
	return e.run(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: n})
}

// settle settles the delivery d with the action.
func (e *consumerEnv) settle(t *testing.T, c Consumer, d commitrequest.Delivery, action commitrequest.SettleAction, delay time.Duration, hasDelay bool) error {
	t.Helper()
	r, err := keyspace.DecodeReceipt(d.Receipt)
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.commitOps(t, commitrequest.ConsumerSettle{
		Stream: c.Stream, Consumer: c.ID, HasTenant: d.HasTenant, Tenant: d.Tenant, EventID: r.EventID, SeekEpoch: r.SeekEpoch, Token: r.Token,
		Action: action, HasDelay: hasDelay, DelayMicros: delay.Microseconds(),
	})
	return err
}

// consumerState is what the state holds of one Consumer: each key of its
// state, decoded.
type consumerState struct {
	meta    keyspace.ConsumerShardMeta
	hasMeta bool
	tenants map[string]*tenantState
	ages    map[string]int64
	owners  map[string]uint64
}

type tenantState struct {
	stats    keyspace.ConsumerTenantStats
	hasStats bool
	pending  map[[16]byte]keyspace.ConsumerPending
	places   map[[16]byte]keyspace.ConsumerQueuePos
	inflight map[[16]byte]keyspace.ConsumerInflight
	timers   map[[16]byte]int64
	locks    map[string][16]byte
	dlq      map[[16]byte]keyspace.ConsumerDeadLetter
	dlqByID  map[[16]byte]int64
	dlqAt    map[[16]byte]int64
	held     map[uint64]uint64
}

func (s *consumerState) tenant(part []byte) *tenantState {
	t, ok := s.tenants[string(part)]
	if !ok {
		t = &tenantState{pending: map[[16]byte]keyspace.ConsumerPending{}, places: map[[16]byte]keyspace.ConsumerQueuePos{}, inflight: map[[16]byte]keyspace.ConsumerInflight{}, timers: map[[16]byte]int64{},
			locks: map[string][16]byte{}, dlq: map[[16]byte]keyspace.ConsumerDeadLetter{}, dlqByID: map[[16]byte]int64{}, dlqAt: map[[16]byte]int64{}, held: map[uint64]uint64{}}
		s.tenants[string(part)] = t
	}
	return t
}

// readConsumer reads the state of the Consumer c, and of its owner keys in
// the keys of its Stream.
func (e *consumerEnv) readConsumer(t *testing.T, c Consumer) *consumerState {
	t.Helper()
	e.cs.mu.Lock()
	e.cs.applyLocked()
	chunks := maps.Clone(e.cs.chunks)
	e.cs.mu.Unlock()
	st := &consumerState{tenants: map[string]*tenantState{}, ages: map[string]int64{}, owners: map[string]uint64{}}
	group := keyspace.ConsumerStateGroupSpan(c.ID)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(chunks)) {
		key, v := []byte(k), chunks[k]
		if mins := keyspace.StreamShardMinPosSpan(uint64(c.Stream)); mins.Contains(key) {
			_, pos, owner, err := keyspace.DecodeStreamShardMinPosKey(key)
			must(err)
			if id, ok := owner.Consumer(); ok && id == c.ID {
				st.owners[string(v)] = pos
			}
			continue
		}
		if !group.Contains(key) {
			continue
		}
		_, tenant, rest, err := keyspace.DecodeConsumerStatePrefix(key)
		must(err)
		part, err := keyspace.EncodeStreamTenantPart(tenant)
		must(err)
		switch rest[0] {
		case 0x00:
			st.meta, err = keyspace.DecodeConsumerShardMeta(v)
			st.hasMeta = true
		case 0x01:
			ts := st.tenant(part)
			ts.stats, err = keyspace.DecodeConsumerTenantStats(v)
			ts.hasStats = true
		case 0x02:
			_, _, pos, id, derr := keyspace.DecodeConsumerPendingKey(key)
			must(derr)
			st.tenant(part).places[id] = pos
			st.tenant(part).pending[id], err = keyspace.DecodeConsumerPending(v)
		case 0x03:
			_, _, id, derr := keyspace.DecodeConsumerInflightKey(key)
			must(derr)
			st.tenant(part).inflight[id], err = keyspace.DecodeConsumerInflight(v)
		case 0x04:
			_, _, due, _, id, derr := keyspace.DecodeConsumerTimerKey(key)
			must(derr)
			st.tenant(part).timers[id] = due
		case 0x05:
			_, _, ok, derr := keyspace.DecodeConsumerOrderingKey(key)
			must(derr)
			st.tenant(part).locks[ok] = [16]byte(v)
		case 0x06:
			_, _, at, id, derr := keyspace.DecodeConsumerDLQKey(key)
			must(derr)
			ts := st.tenant(part)
			ts.dlq[id], err = keyspace.DecodeConsumerDeadLetter(v)
			ts.dlqAt[id] = at
		case 0x07:
			_, _, id, derr := keyspace.DecodeConsumerDLQByIDKey(key)
			must(derr)
			st.tenant(part).dlqByID[id], err = keyspace.DecodeConsumerTimeValue(v)
		case 0x08:
			_, _, pos, derr := keyspace.DecodeConsumerHeldPosKey(key)
			must(derr)
			st.tenant(part).held[pos], err = keyspace.DecodeConsumerHeldCount(v)
		case 0x09:
			_, at, ten, derr := keyspace.DecodeConsumerDLQAgeKey(key)
			must(derr)
			tp, perr := keyspace.EncodeStreamTenantPart(ten)
			must(perr)
			st.ages[string(tp)] = at
		default:
			t.Fatalf("consumer %d has a key with the mark %#x", c.ID, rest[0])
		}
		must(err)
	}
	return st
}

// checkConsumer checks the rules of the state of the Consumer c: the counts
// of each tenant and of the shard are the numbers of its keys, each event
// in process has one deadline and holds its ordering key, no ordering key
// has two events in process, the events in the DLQ and the events that came
// back from it hold their positions, an event that waits for a delivery has
// its place by visible_at and seq when it did not come back from the DLQ
// and a queue_gen above 0 when it did, no place is after the last place of the
// tenant, and the keys of the oldest events of the DLQ and of the lowest
// held positions name the tenants with a DLQ or a held position.
func (e *consumerEnv) checkConsumer(t *testing.T, c Consumer) *consumerState {
	t.Helper()
	st := e.readConsumer(t, c)
	var inflight, dlqCount, dlqBytes uint64
	for part, ts := range st.tenants {
		var stats keyspace.ConsumerTenantStats
		if ts.hasStats {
			stats = ts.stats
		}
		empty := len(ts.pending)+len(ts.inflight)+len(ts.dlq) == 0
		if ts.hasStats == empty {
			t.Fatalf("consumer %d: a tenant with %d pending, %d in process, and %d in the DLQ has counts: %v", c.ID, len(ts.pending), len(ts.inflight), len(ts.dlq), ts.hasStats)
		}
		if stats.LagCount != uint64(len(ts.pending)) || stats.InflightCount != uint64(len(ts.inflight)) || stats.BlockedKeyCount != uint64(len(ts.locks)) || stats.DLQCount != uint64(len(ts.dlq)) {
			t.Fatalf("consumer %d part %x: the counts %+v of a tenant do not count its %d pending, %d in process, %d locks, and %d in the DLQ", c.ID, part, stats, len(ts.pending), len(ts.inflight), len(ts.locks), len(ts.dlq))
		}
		oldest := int64(0)
		heldWant := map[uint64]uint64{}
		for id, p := range ts.pending {
			pos := ts.places[id]
			if oldest == 0 || pos.QueuedAt < oldest {
				oldest = pos.QueuedAt
			}
			if pos.Seq != p.Event.Seq || (pos.Gen != 0) != p.FromRedrive || (!p.FromRedrive && pos != keyspace.VisibleQueuePos(p.Event)) {
				t.Fatalf("consumer %d: an event that waits for a delivery, from the DLQ %v, has the place %+v and visible_at %d", c.ID, p.FromRedrive, pos, p.Event.VisibleAt)
			}
			if pos.QueuedAt > stats.LastQueuedAt || (pos.QueuedAt == stats.LastQueuedAt && pos.Gen > stats.LastQueueGen) {
				t.Fatalf("consumer %d: an event that waits for a delivery has the place %+v, after the last place %d, %d", c.ID, pos, stats.LastQueuedAt, stats.LastQueueGen)
			}
			if p.FromRedrive {
				heldWant[p.Event.Pos]++
			}
		}
		for _, f := range ts.inflight {
			if f.FromRedrive {
				heldWant[f.Event.Pos]++
			}
		}
		if stats.OldestPendingAt != oldest {
			t.Fatalf("consumer %d: a tenant has the oldest pending at %d, and its counts say %d", c.ID, oldest, stats.OldestPendingAt)
		}
		if len(ts.timers) != len(ts.inflight) {
			t.Fatalf("consumer %d: a tenant has %d deadlines for %d events in process", c.ID, len(ts.timers), len(ts.inflight))
		}
		keysHeld := map[string]bool{}
		for id, f := range ts.inflight {
			if due, ok := ts.timers[id]; !ok || due != f.DueAt {
				t.Fatalf("consumer %d: an event in process has the deadline %d and the timer %d", c.ID, f.DueAt, due)
			}
			if f.Event.HasOrderingKey {
				if keysHeld[f.Event.OrderingKey] {
					t.Fatalf("consumer %d: two events of the ordering key %q are in process", c.ID, f.Event.OrderingKey)
				}
				keysHeld[f.Event.OrderingKey] = true
				if ts.locks[f.Event.OrderingKey] != id {
					t.Fatalf("consumer %d: an event in process does not hold its ordering key %q", c.ID, f.Event.OrderingKey)
				}
			}
			if bytes.HasPrefix([]byte(part), []byte{0xff, 0xfe}) == false && c.MaxInflightPerTenant > 0 && uint64(len(ts.inflight)) > c.MaxInflightPerTenant {
				t.Fatalf("consumer %d: a tenant has %d events in process, more than %d", c.ID, len(ts.inflight), c.MaxInflightPerTenant)
			}
		}
		if len(keysHeld) != len(ts.locks) {
			t.Fatalf("consumer %d: %d ordering keys are held by %d events in process", c.ID, len(ts.locks), len(keysHeld))
		}
		var bytesOf uint64
		oldestDLQ := int64(0)
		for id, d := range ts.dlq {
			bytesOf += uint64(d.Event.Size)
			heldWant[d.Event.Pos]++
			if ts.dlqByID[id] != ts.dlqAt[id] {
				t.Fatalf("consumer %d: an event of the DLQ has two times", c.ID)
			}
			if oldestDLQ == 0 || ts.dlqAt[id] < oldestDLQ {
				oldestDLQ = ts.dlqAt[id]
			}
		}
		heldCount := uint64(0)
		for _, n := range heldWant {
			heldCount += n
		}
		if stats.DLQBytes != bytesOf || !maps.Equal(heldWant, ts.held) || stats.HeldCount != heldCount || len(ts.dlqByID) != len(ts.dlq) {
			t.Fatalf("consumer %d: the DLQ of a tenant has %d bytes and its events hold the positions %v, and the state says %d bytes, %v, and %d events", c.ID, bytesOf, heldWant, stats.DLQBytes, ts.held, stats.HeldCount)
		}
		if stats.OldestDLQAt != oldestDLQ {
			t.Fatalf("consumer %d: the oldest event of the DLQ of a tenant is at %d, and the counts say %d", c.ID, oldestDLQ, stats.OldestDLQAt)
		}
		if at, ok := st.ages[part]; ok != (len(ts.dlq) > 0) || (ok && at != oldestDLQ) {
			t.Fatalf("consumer %d: the key of the oldest event of the DLQ of a tenant is %d, %v, want %d", c.ID, at, ok, oldestDLQ)
		}
		if len(ts.held) > 0 {
			minPos := slices.Min(slices.Collect(maps.Keys(ts.held)))
			if stats.MinHeldPos != minPos || st.owners[part] != minPos {
				t.Fatalf("consumer %d: the lowest held position of a tenant is %d, and the counts say %d and the owner key %d", c.ID, minPos, stats.MinHeldPos, st.owners[part])
			}
		} else if _, ok := st.owners[part]; ok {
			t.Fatalf("consumer %d: a tenant with no held position has an owner key", c.ID)
		}
		inflight += uint64(len(ts.inflight))
		dlqCount += uint64(len(ts.dlq))
		dlqBytes += bytesOf
	}
	for part := range st.ages {
		if ts, ok := st.tenants[part]; !ok || len(ts.dlq) == 0 {
			t.Fatalf("consumer %d: a tenant with no DLQ has a key of its oldest event of the DLQ", c.ID)
		}
	}
	for part := range st.owners {
		if ts, ok := st.tenants[part]; !ok || len(ts.held) == 0 {
			t.Fatalf("consumer %d: a tenant with no held position has an owner key", c.ID)
		}
	}
	if st.hasMeta && (st.meta.ShardInflightCount != inflight || st.meta.ShardDLQCount != dlqCount || st.meta.ShardDLQBytes != dlqBytes) {
		t.Fatalf("consumer %d: the counts of the shard %+v do not count %d in process and %d events of %d bytes in the DLQ", c.ID, st.meta, inflight, dlqCount, dlqBytes)
	}
	if inflight > e.a.streams.cons.maxShardInflight {
		t.Fatalf("consumer %d has %d events in process on the shard, more than %d", c.ID, inflight, e.a.streams.cons.maxShardInflight)
	}
	checkSchedulerBudget(t, &e.a.streams.cons)
	return st
}

// checkSchedulerBudget checks invariant (I3): consumers.bytes stays within
// [0, consumers.maxBytes], matches the exact sum of every scheduler's
// members, ring nodes, and cursors, and a walking scheduler holds no members.
func checkSchedulerBudget(t *testing.T, cs *consumers) {
	t.Helper()
	if cs.bytes < 0 || cs.bytes > cs.maxBytes {
		t.Fatalf("scheduler bytes = %d, want 0..%d", cs.bytes, cs.maxBytes)
	}
	var total int64
	for id, s := range cs.scheds {
		want := int64(len(s.walk)+len(s.cursor)+len(s.idle)+len(s.backfill)) + int64(s.ring.nodes)*sizeOfRingNode
		if s.overflow && (len(s.members) != 0 || s.ring.count != 0 || s.ring.nodes != 0) {
			t.Fatalf("consumer %d: walking scheduler still holds %d members and %d/%d ring entries/nodes", id, len(s.members), s.ring.count, s.ring.nodes)
		}
		inRing := 0
		for part, st := range s.members {
			want += sizeOfSchedTenant + int64(len(part)+len(st.skip))
			if st.inRing {
				inRing++
			}
		}
		if inRing != s.ring.count {
			t.Fatalf("consumer %d: %d members marked inRing, ring count = %d", id, inRing, s.ring.count)
		}
		if s.bytes != want {
			t.Fatalf("consumer %d: scheduler bytes = %d, want exact %d", id, s.bytes, want)
		}
		total += want
	}
	if cs.bytes != total {
		t.Fatalf("total scheduler bytes = %d, want exact %d", cs.bytes, total)
	}
}

// A model of the events of a Consumer: what each event is, and the
// deliveries in process with their receipts.
type modelConsumer struct {
	state    map[[16]byte]string
	tenantOf map[[16]byte]string
	keyOf    map[[16]byte]string
	seqOf    map[[16]byte]uint64
	count    map[[16]byte]uint64
	due      map[[16]byte]int64
	receipt  map[[16]byte]commitrequest.Delivery
	stale    []commitrequest.Delivery
}

func newModelConsumer() *modelConsumer {
	return &modelConsumer{state: map[[16]byte]string{}, tenantOf: map[[16]byte]string{}, keyOf: map[[16]byte]string{}, seqOf: map[[16]byte]uint64{}, count: map[[16]byte]uint64{}, due: map[[16]byte]int64{}, receipt: map[[16]byte]commitrequest.Delivery{}}
}

// expired reports whether the delivery of the event id, which the model has
// in delivery, passed its deadline at the time of the clock of e.
func (m *modelConsumer) expired(e *consumerEnv, id [16]byte) bool {
	return m.due[id] <= e.clk.now.UnixMicro()
}

// sync takes into the model the deliveries whose deadline passed: such a
// delivery ends, and its receipt is stale, also before the expiry moves the
// event. An expiry moved the event to wait for a redelivery, or to the DLQ.
func (m *modelConsumer) sync(t *testing.T, e *consumerEnv, c Consumer) {
	t.Helper()
	st := e.readConsumer(t, c)
	for id, s := range m.state {
		if s != "delivering" {
			continue
		}
		var f keyspace.ConsumerInflight
		var found bool
		for _, ts := range st.tenants {
			if f, found = ts.inflight[id]; found {
				break
			}
		}
		switch {
		case !found:
			m.state[id] = "dlq"
		case f.RetryWaiting:
			m.state[id] = "retry"
		case f.DueAt != m.due[id]:
			t.Fatalf("an event in delivery has the deadline %d, and the model %d", f.DueAt, m.due[id])
		case m.expired(e, id):
		default:
			continue
		}
		m.stale = append(m.stale, m.receipt[id])
		if m.state[id] != "delivering" {
			delete(m.receipt, id)
		}
	}
}

// Random requests of EMIT, of deliveries, of settlements, of the passing of
// time, and of the changes over time keep the rules of the state of a
// Consumer, deliver only the events that the model says can be delivered,
// and take no settlement with a receipt that is not in process.
func TestTheDeliveriesKeepTheRulesOfTheStateOfAConsumer(t *testing.T) {
	for _, seed := range []uint64{1, 2, 3} {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rnd := rand.New(rand.NewPCG(seed, 7))
			c := testConsumer(10, 1)
			c.MaxInflightPerTenant, c.MaxDeliver = 3, 3
			e := newConsumerEnv(newTestSet().add(c, "#"))
			m := newModelConsumer()
			tenants := []string{"", "t1", "t2", "t3"}
			okeys := []string{"", "", "k1", "k2"}
			for step := range 400 {
				switch r := rnd.IntN(10); {
				case r < 3:
					op := e.event(1, tenants[rnd.IntN(len(tenants))], "e", okeys[rnd.IntN(len(okeys))])
					ans := e.mustCommit(t, op)
					id := op.Event.EventID
					m.state[id], m.tenantOf[id], m.keyOf[id], m.seqOf[id] = "pending", op.Event.Tenant, op.Event.OrderingKey, ans.Emits[0].Seq
				case r < 6:
					for _, d := range e.deliver(t, c, 1+rnd.IntN(4)) {
						id := d.EventID
						if s := m.state[id]; s != "pending" && s != "retry" {
							t.Fatalf("step %d: the delivery of an event that is %q", step, s)
						}
						if d.DeliverCount != m.count[id]+1 {
							t.Fatalf("step %d: the delivery %d of an event that had %d", step, d.DeliverCount, m.count[id])
						}
						if old, ok := m.receipt[id]; ok {
							m.stale = append(m.stale, old)
						}
						m.state[id], m.count[id], m.receipt[id] = "delivering", d.DeliverCount, d
						m.due[id] = e.clk.now.UnixMicro() + d.AckWaitMicros
					}
				case r < 8:
					var ids [][16]byte
					for id, s := range m.state {
						if s == "delivering" {
							ids = append(ids, id)
						}
					}
					slices.SortFunc(ids, func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) })
					if len(ids) == 0 {
						continue
					}
					id := ids[rnd.IntN(len(ids))]
					d := m.receipt[id]
					action := []commitrequest.SettleAction{commitrequest.SettleAck, commitrequest.SettleNak, commitrequest.SettleTerm, commitrequest.SettleExtend}[rnd.IntN(4)]
					err := e.settle(t, c, d, action, time.Duration(rnd.IntN(3))*time.Second, action == commitrequest.SettleNak)
					if m.expired(e, id) {
						if !hasReason(err, reasons.ReceiptInvalid) {
							t.Fatalf("step %d: a settlement of a delivery past its deadline = %v, want RECEIPT_INVALID", step, err)
						}
						continue
					}
					if err != nil {
						t.Fatalf("step %d: a settlement of a delivery in process: %v", step, err)
					}
					switch {
					case action == commitrequest.SettleAck:
						m.state[id] = "done"
					case action == commitrequest.SettleTerm, action == commitrequest.SettleNak && m.count[id] >= c.MaxDeliver:
						m.state[id] = "dlq"
					case action == commitrequest.SettleNak:
						m.state[id] = "retry"
					}
					if action != commitrequest.SettleExtend {
						m.stale = append(m.stale, d)
						delete(m.receipt, id)
					} else {
						m.due[id] = e.clk.now.UnixMicro() + c.AckWaitMicros
					}
				default:
					e.clk.add(time.Duration(rnd.IntN(8)) * time.Second)
					e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
				}
				m.sync(t, e, c)
				for _, d := range m.stale {
					if err := e.settle(t, c, d, commitrequest.SettleAck, 0, false); !hasReason(err, reasons.ReceiptInvalid) {
						t.Fatalf("step %d: an ACK with a receipt that is not in process = %v, want RECEIPT_INVALID", step, err)
					}
				}
				m.stale = nil
				st := e.checkConsumer(t, c)
				counts := map[string]int{}
				for _, ts := range st.tenants {
					for id := range ts.pending {
						counts["pending"]++
						if m.state[id] != "pending" {
							t.Fatalf("step %d: the state has a pending event that the model has %q", step, m.state[id])
						}
					}
					for id := range ts.dlq {
						counts["dlq"]++
						if m.state[id] != "dlq" {
							t.Fatalf("step %d: the state has an event in the DLQ that the model has %q", step, m.state[id])
						}
					}
					if len(ts.inflight) > 0 {
						counts["inflight"] += len(ts.inflight)
					}
				}
				want := map[string]int{}
				for _, s := range m.state {
					switch s {
					case "pending", "dlq":
						want[s]++
					case "delivering", "retry":
						want["inflight"]++
					}
				}
				if !maps.Equal(counts, want) {
					t.Fatalf("step %d: the state has %v, and the model %v", step, counts, want)
				}
			}
		})
	}
}

// Within a tenant, the events come in the order in which they became
// visible, and the tenants of a shard take turns: while two tenants have
// events to deliver, their numbers of deliveries differ by one at most. The
// events with no tenant take one turn among the tenants.
func TestTheTenantsOfAShardTakeTurns(t *testing.T) {
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant = 100
	e := newConsumerEnv(newTestSet().add(c, "#"))
	sizes := map[string]int{"a": 9, "b": 4, "c": 2, "": 6}
	for _, tn := range slices.Sorted(maps.Keys(sizes)) {
		var ops []commitrequest.StreamOp
		for range sizes[tn] {
			ops = append(ops, e.event(1, tn, "e", ""))
		}
		e.mustCommit(t, ops...)
	}
	got := map[string]int{}
	last := map[string]uint64{}
	for n := range 21 {
		ds := e.deliver(t, c, 1)
		if len(ds) != 1 {
			t.Fatalf("delivery %d gave %d events", n, len(ds))
		}
		d := ds[0]
		if d.Seq <= last[d.Tenant] {
			t.Fatalf("the tenant %q got seq %d after %d", d.Tenant, d.Seq, last[d.Tenant])
		}
		last[d.Tenant] = d.Seq
		got[d.Tenant]++
		var open []int
		for tn, size := range sizes {
			if got[tn] < size {
				open = append(open, got[tn])
			}
		}
		if len(open) > 1 && slices.Max(open)-slices.Min(open) > 1 {
			t.Fatalf("after %d deliveries the tenants with events have %v deliveries", n+1, open)
		}
	}
	if ds := e.deliver(t, c, 1); len(ds) != 0 {
		t.Fatalf("a delivery after every event gave %v", ds)
	}
	e.checkConsumer(t, c)
}

// A redelivery is not held back by max_inflight_per_tenant: the event
// already counts among the events in process of its tenant.
func TestARedeliveryIsNotHeldBackByTheLimitsOfTheEventsInProcess(t *testing.T) {
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant = 1
	e := newConsumerEnv(newTestSet().add(c, "#"))
	e.mustCommit(t, e.event(1, "a", "e", ""), e.event(1, "a", "e", ""))
	first := e.deliver(t, c, 5)
	if len(first) != 1 {
		t.Fatalf("the first deliveries are %d, want 1 at max_inflight_per_tenant 1", len(first))
	}
	if err := e.settle(t, c, first[0], commitrequest.SettleNak, 0, true); err != nil {
		t.Fatal(err)
	}
	again := e.deliver(t, c, 5)
	if len(again) != 1 || again[0].EventID != first[0].EventID || again[0].DeliverCount != 2 {
		t.Fatalf("after a NAK at the limit, the deliveries are %+v, want the event of the NAK again", again)
	}
	e.checkConsumer(t, c)
}

// backoff waits from retry_delay_min, doubles the wait with each delivery
// up to retry_delay_max, and adds a jitter of a quarter of the wait around
// it, within the two.
func TestTheBackoffOfANakDoublesWithItsJitter(t *testing.T) {
	c := Consumer{RetryDelayMinMicros: 1000, RetryDelayMaxMicros: 6000}
	for _, w := range []struct {
		n      uint64
		lo, hi int64
	}{{1, 1000, 1250}, {2, 1500, 2500}, {3, 3000, 5000}, {4, 4500, 6000}, {30, 4500, 6000}} {
		lo := backoff(c, w.n, func(int64) int64 { return 0 })
		hi := backoff(c, w.n, func(n int64) int64 { return n - 1 })
		if lo != w.lo || hi != w.hi {
			t.Errorf("backoff after %d deliveries spans %d to %d, want %d to %d", w.n, lo, hi, w.lo, w.hi)
		}
	}
	if got := backoff(Consumer{RetryDelayMinMicros: 7, RetryDelayMaxMicros: 7}, 3, func(int64) int64 { return 99 }); got != 7 {
		t.Errorf("backoff with equal delays = %d, want 7", got)
	}
}

// The ack_wait of a delivery passes: the receipt is no longer valid, and
// the event waits for a redelivery that is due at once. A delivery that
// reaches max_deliver moves to the DLQ, which holds its position.
func TestAnExpiredDeliveryIsDueAtOnceAndMaxDeliverMovesItToTheDLQ(t *testing.T) {
	c := testConsumer(10, 1)
	c.MaxDeliver = 2
	e := newConsumerEnv(newTestSet().add(c, "#"))
	e.mustCommit(t, e.event(1, "a", "e", ""))
	d := e.deliver(t, c, 1)[0]
	e.clk.add(10 * time.Second)
	if err := e.settle(t, c, d, commitrequest.SettleAck, 0, false); !hasReason(err, reasons.ReceiptInvalid) {
		t.Fatalf("an ACK at the deadline = %v, want RECEIPT_INVALID", err)
	}
	again := e.deliver(t, c, 1)
	if len(again) != 1 || again[0].DeliverCount != 2 {
		t.Fatalf("the deliveries after the deadline are %+v, want the event again", again)
	}
	e.clk.add(10 * time.Second)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	st := e.checkConsumer(t, c)
	if st.meta.ShardDLQCount != 1 || st.meta.ShardInflightCount != 0 {
		t.Fatalf("after the last deadline the counts are %+v, want the event in the DLQ", st.meta)
	}
	if ds := e.deliver(t, c, 1); len(ds) != 0 {
		t.Fatalf("an event in the DLQ was delivered: %+v", ds)
	}
}

// TRUNCATE STREAM deletes the state of each Consumer for the tenant with one
// range, and the keys under the keys of the shard and of the Stream that
// name the tenant, and leaves the counts of the shard of the other tenants.
func TestTruncateDeletesTheStateOfTheConsumersForTheTenant(t *testing.T) {
	c := testConsumer(10, 1)
	c.MaxDeliver = 1
	e := newConsumerEnv(newTestSet().add(c, "#"))
	for _, tn := range []string{"a", "b"} {
		e.mustCommit(t, e.event(1, tn, "e", "k"), e.event(1, tn, "e", ""), e.event(1, tn, "e", ""))
	}
	ds := e.deliver(t, c, 4)
	for _, d := range ds[:2] {
		if err := e.settle(t, c, d, commitrequest.SettleTerm, 0, false); err != nil {
			t.Fatal(err)
		}
	}
	before := e.checkConsumer(t, c)
	e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, HasTenant: true, Tenant: "a"})
	after := e.checkConsumer(t, c)
	partA, _ := keyspace.EncodeStreamTenantPart(keyspace.ForTenant("a"))
	if _, ok := after.tenants[string(partA)]; ok {
		t.Fatal("the state of the truncated tenant stays")
	}
	if _, ok := after.ages[string(partA)]; ok {
		t.Fatal("the key of the oldest event of the DLQ of the truncated tenant stays")
	}
	if _, ok := after.owners[string(partA)]; ok {
		t.Fatal("the owner key of the truncated tenant stays")
	}
	if len(before.tenants) != 2 || len(after.tenants) != 1 {
		t.Fatalf("the state had %d tenants before and %d after, want 2 and 1", len(before.tenants), len(after.tenants))
	}
	for _, d := range ds {
		if d.Tenant == "a" {
			if err := e.settle(t, c, d, commitrequest.SettleAck, 0, false); !hasReason(err, reasons.ReceiptInvalid) {
				t.Errorf("an ACK of a delivery of the truncated tenant = %v, want RECEIPT_INVALID", err)
			}
		}
	}
}

// The deletion of the oldest events by max_age deletes the state of the
// Consumers that is not in the DLQ, which ends the delivery and releases the
// ordering key, and keeps the position of an event in the DLQ.
func TestMaxAgeDeletesTheStateOfTheConsumersOutsideTheDLQ(t *testing.T) {
	c := testConsumer(10, 1)
	c.MaxDeliver = 1
	e := newConsumerEnv(newTestSet().add(c, "#"))
	e.mustCommit(t, e.event(1, "a", "e", "k"), e.event(1, "a", "e", ""), e.event(1, "a", "e", ""))
	ds := e.deliver(t, c, 2)
	if err := e.settle(t, c, ds[1], commitrequest.SettleTerm, 0, false); err != nil {
		t.Fatal(err)
	}
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: time.Minute.Microseconds()})
	st := e.checkConsumer(t, c)
	if st.meta.DroppedUnconsumedCount != 2 || st.meta.ShardDLQCount != 1 || st.meta.ShardInflightCount != 0 {
		t.Fatalf("after max_age the counts are %+v, want 2 dropped and 1 in the DLQ", st.meta)
	}
	if err := e.settle(t, c, ds[0], commitrequest.SettleAck, 0, false); !hasReason(err, reasons.ReceiptInvalid) {
		t.Errorf("an ACK of a deleted event = %v, want RECEIPT_INVALID", err)
	}
	e.cs.mu.Lock()
	deleted := maps.Clone(e.cs.streams[1].deleted)
	e.cs.mu.Unlock()
	if deleted[ds[1].Pos] || !deleted[ds[0].Pos] {
		t.Fatalf("the deleted positions are %v, want the one of the DLQ kept", deleted)
	}
}

// The DLQ keeps its events up to dead_letter_max_age and
// dead_letter_max_size on the shard: an older or an excess event leaves it,
// from the oldest across the tenants, and the position of an event that the
// Stream no longer holds is deleted.
func TestTheLimitsOfTheDLQDeleteItsOldestEvents(t *testing.T) {
	c := testConsumer(10, 1)
	c.MaxDeliver, c.HasDeadLetterMaxAge, c.DeadLetterMaxAge, c.HasDeadLetterMaxSize, c.DeadLetterMaxSize = 1, true, time.Hour.Microseconds(), true, 1<<20
	set := newTestSet()
	set.workQueue[1] = true
	e := newConsumerEnv(set.add(c, "#"))
	var ops []commitrequest.StreamOp
	for _, tn := range []string{"a", "b", "a", "b"} {
		ops = append(ops, e.event(1, tn, "e", ""))
	}
	e.mustCommit(t, ops...)
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	var ds []commitrequest.Delivery
	for range 2 {
		got := e.deliver(t, c, 2)
		if len(got) != 2 {
			t.Fatalf("got %d deliveries, want 2", len(got))
		}
		for _, d := range got {
			if err := e.settle(t, c, d, commitrequest.SettleTerm, 0, false); err != nil {
				t.Fatal(err)
			}
		}
		ds = append(ds, got...)
		e.clk.add(30 * time.Minute)
	}
	st := e.checkConsumer(t, c)
	if st.meta.ShardDLQCount != 4 {
		t.Fatalf("the DLQ has %d events, want 4", st.meta.ShardDLQCount)
	}
	e.clk.add(time.Minute)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	st = e.checkConsumer(t, c)
	if st.meta.ShardDLQCount != 2 || st.meta.DLQDroppedCount != 2 {
		t.Fatalf("after dead_letter_max_age the counts are %+v, want 2 left and 2 dropped", st.meta)
	}
	e.cs.mu.Lock()
	deleted := maps.Clone(e.cs.streams[1].deleted)
	e.cs.mu.Unlock()
	if !deleted[ds[0].Pos] || !deleted[ds[1].Pos] || deleted[ds[2].Pos] || deleted[ds[3].Pos] {
		t.Fatalf("the deleted positions are %v, want the positions of the 2 dropped events", deleted)
	}
	c.DeadLetterMaxSize = 10
	e.alter(t, c)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	st = e.checkConsumer(t, c)
	if st.meta.ShardDLQCount != 1 || st.meta.DLQDroppedCount != 3 {
		t.Fatalf("after a smaller dead_letter_max_size the counts are %+v, want 1 left", st.meta)
	}
}

// A Consumer of a 'WORKQUEUE' Stream takes the events that no Consumer took,
// in bounded entries, and the drop of the Consumer gives the events that it
// did not finish back, in bounded entries before the entry of the drop.
func TestAWorkQueueConsumerTakesAndGivesBackTheEvents(t *testing.T) {
	set := newTestSet()
	set.workQueue[1], set.byStream[1] = true, nil
	e := newConsumerEnv(set)
	const n = 2 * commitrequest.MaxBackfilledEvents
	for i := 0; i < n; i += 500 {
		var ops []commitrequest.StreamOp
		for j := i; j < min(n, i+500); j++ {
			typ := "a.e"
			if j%3 == 0 {
				typ = "b.e"
			}
			ops = append(ops, e.event(1, []string{"", "t1"}[j%2], typ, ""))
		}
		e.mustCommit(t, ops...)
	}
	unmatched := func() uint64 {
		e.cs.mu.Lock()
		defer e.cs.mu.Unlock()
		e.cs.applyLocked()
		st, _ := keyspace.DecodeStreamShardStats(e.cs.chunks[string(keyspace.StreamShardStatsKey(1))])
		return st.UnmatchedCount
	}
	if got := unmatched(); got != n {
		t.Fatalf("the Stream has %d events that no Consumer took, want %d", got, n)
	}
	c := testConsumer(10, 1)
	c.Start = ConsumerStartEarliest
	e.changeCatalog(t, e.set.add(c, "a."))
	before := e.j.last
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	if e.j.last-before < 2 {
		t.Fatalf("the backfill of %d events wrote %d entries, want them bounded", n, e.j.last-before)
	}
	st := e.checkConsumer(t, c)
	lag := 0
	for _, ts := range st.tenants {
		lag += len(ts.pending)
	}
	taken := n - (n+2)/3
	if lag != taken || unmatched() != uint64(n-taken) || !st.meta.BackfillDone {
		t.Fatalf("after the backfill the Consumer has %d pending and the Stream %d unmatched, want %d and %d", lag, unmatched(), taken, n-taken)
	}
	ds := e.deliver(t, c, 10)
	for _, d := range ds[:5] {
		if err := e.settle(t, c, d, commitrequest.SettleAck, 0, false); err != nil {
			t.Fatal(err)
		}
	}
	span := keyspace.ConsumerStateGroupSpan(c.ID)
	before = e.j.last
	dropped := newTestSet()
	dropped.workQueue[1], dropped.byStream[1] = true, nil
	e.changeCatalog(t, dropped, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	if e.j.last-before < 2 {
		t.Fatalf("the drop wrote %d entries, want the return of the events in entries of their own", e.j.last-before)
	}
	if got := unmatched(); got != uint64(n-5) {
		t.Fatalf("after the drop the Stream has %d events that no Consumer took, want %d", got, n-5)
	}
	e.cs.mu.Lock()
	for k := range e.cs.chunks {
		if kind, ok := keys.KindOf([]byte(k)); ok && kind == keys.ConsumerState {
			t.Errorf("the drop left a key of the state of the Consumer")
		}
		if mins := keyspace.StreamShardMinPosSpan(1); mins.Contains([]byte(k)) {
			if _, _, owner, _ := keyspace.DecodeStreamShardMinPosKey([]byte(k)); func() bool { _, ok := owner.Consumer(); return ok }() {
				t.Errorf("the drop left an owner key of the Consumer")
			}
		}
	}
	e.cs.mu.Unlock()
}

// A Consumer that starts at the earliest event of a 'LIMITS' Stream takes
// the events from before it, delivers nothing until it took them all, and a
// backfill that a new leader runs again adds no event twice.
func TestTheBackfillOfALimitsConsumerAddsEachEventOnce(t *testing.T) {
	e := newConsumerEnv(newTestSet())
	e.set.byStream[1] = nil
	const n = commitrequest.MaxBackfilledEvents + 300
	for i := 0; i < n; i += 500 {
		var ops []commitrequest.StreamOp
		for j := i; j < min(n, i+500); j++ {
			ops = append(ops, e.event(1, []string{"", "t1", "t2"}[j%3], "e", ""))
		}
		e.mustCommit(t, ops...)
	}
	c := testConsumer(10, 1)
	c.Start, c.MaxInflightPerTenant = ConsumerStartEarliest, 1000
	e.changeCatalog(t, e.set.add(c, "#"))
	if ds := e.deliver(t, c, 10); len(ds) != 0 {
		t.Fatalf("the Consumer delivered %d events before its backfill", len(ds))
	}
	ans, err := e.commitOps(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	if err != nil || !ans.More {
		t.Fatalf("the first step of the backfill = %+v, %v, want more", ans, err)
	}
	// A new leader on the same state runs the backfill from the start.
	e.a = Start(Config{Journal: e.j, Clock: e.clk, ReadChunk: e.cs.read, ReadRange: e.cs.readRange, Floor: e.j.last, CatalogVersion: e.set.catalog, LeaderTime: e.clk.now,
		Consumers: func(context.Context, logentry.LSN) (ConsumerSet, error) { return e.set, nil }})
	e.mustCommit(t, e.event(1, "t1", "e", ""))
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	st := e.checkConsumer(t, c)
	lag := 0
	for _, ts := range st.tenants {
		lag += len(ts.pending)
	}
	if lag != n+1 || !st.meta.BackfillDone {
		t.Fatalf("after the backfill the Consumer has %d pending, %+v, want %d and the backfill done", lag, st.meta, n+1)
	}
	seen := map[[16]byte]bool{}
	for len(seen) < n+1 {
		ds := e.deliver(t, c, commitrequest.MaxDeliveredEvents)
		if len(ds) == 0 {
			t.Fatalf("the Consumer delivered %d events, want %d", len(seen), n+1)
		}
		for _, d := range ds {
			if seen[d.EventID] {
				t.Fatalf("the Consumer delivered an event twice")
			}
			seen[d.EventID] = true
		}
	}
}

// commitMany commits the events ops in requests of at most 500 events.
func (e *consumerEnv) commitMany(t *testing.T, ops []commitrequest.StreamOp) {
	t.Helper()
	for len(ops) > 0 {
		n := min(len(ops), 500)
		e.mustCommit(t, ops[:n]...)
		ops = ops[n:]
	}
}

// deliverAll makes the deliveries of c for rounds decisions, at most max
// events each, and returns them.
func (e *consumerEnv) deliverAll(t *testing.T, c Consumer, rounds, max int) []commitrequest.Delivery {
	t.Helper()
	var out []commitrequest.Delivery
	for range rounds {
		out = append(out, e.deliver(t, c, max)...)
	}
	return out
}

// A tenant whose events that wait are held by an ordering key, more than a
// decision may read, does not stop the tenants after it: running out of the
// keys of a decision leaves the tenant in turn, and the scan goes on from
// its cursor in the next decision.
func TestALongRunOfHeldEventsDoesNotStopTheOtherTenants(t *testing.T) {
	for _, n := range []int{500, maxScan + 500} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			c := testConsumer(10, 1)
			c.MaxInflightPerTenant = 100
			e := newConsumerEnv(newTestSet().add(c, "#"))
			var ops []commitrequest.StreamOp
			for range n {
				ops = append(ops, e.event(1, "a", "e", "k"))
			}
			e.commitMany(t, ops)
			if first := e.deliver(t, c, 1); len(first) != 1 || first[0].Tenant != "a" {
				t.Fatalf("the first delivery is %+v, want one of the tenant a", first)
			}
			b := e.event(1, "b", "e", "")
			e.mustCommit(t, b)
			got := e.deliverAll(t, c, 20, 5)
			if len(got) != 1 || got[0].EventID != b.Event.EventID {
				t.Fatalf("the tenant b got %d deliveries, want its one event", len(got))
			}
			e.checkConsumer(t, c)
		})
	}
}

// Many tenants whose events that wait are all held by their ordering keys
// use up the keys of a decision, and a tenant after them with an event that
// a delivery can take still gets it.
func TestManyHeldTenantsDoNotStopATenantAfterThem(t *testing.T) {
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c, "#"))
	var ops []commitrequest.StreamOp
	for i := range 100 {
		for range 50 {
			ops = append(ops, e.event(1, fmt.Sprintf("t%02d", i), "e", "k"))
		}
	}
	e.commitMany(t, ops)
	if first := e.deliverAll(t, c, 5, commitrequest.MaxDeliveredEvents); len(first) != 100 {
		t.Fatalf("the first deliveries are %d, want one for each tenant", len(first))
	}
	ops = nil
	for i := range 100 {
		ops = append(ops, e.event(1, fmt.Sprintf("t%02d", i), "e", "k"))
	}
	// The event of z comes in an entry after theirs, so z joins the ring
	// after the held tenants.
	e.commitMany(t, ops)
	z := e.event(1, "z", "e", "")
	e.mustCommit(t, z)
	got := e.deliverAll(t, c, 20, 5)
	if len(got) != 1 || got[0].EventID != z.Event.EventID {
		t.Fatalf("the tenant z got %d deliveries, want its one event", len(got))
	}
}

// An event of a free ordering key after a run of held events longer than a
// decision may read is delivered: the scan goes on past the run across
// decisions. A release of the held key makes the scan start again at the
// oldest event, and an event that becomes visible after the run is found
// from the cursor.
func TestTheScanOfATenantGoesOnPastHeldEvents(t *testing.T) {
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant = 100
	e := newConsumerEnv(newTestSet().add(c, "#"))
	var ops []commitrequest.StreamOp
	for range maxScan + 500 {
		ops = append(ops, e.event(1, "a", "e", "k"))
	}
	k2 := e.event(1, "a", "e", "k2")
	e.commitMany(t, append(ops, k2))
	first := e.deliver(t, c, 1)
	if len(first) != 1 || first[0].EventID != ops[0].(commitrequest.StreamEmit).Event.EventID {
		t.Fatalf("the first delivery is %+v, want the oldest event", first)
	}
	got := e.deliverAll(t, c, 5, 5)
	if len(got) != 1 || got[0].EventID != k2.Event.EventID {
		t.Fatalf("the deliveries after the held run are %d, want the event of k2", len(got))
	}
	if err := e.settle(t, c, first[0], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatal(err)
	}
	next := e.deliver(t, c, 1)
	if len(next) != 1 || next[0].EventID != ops[1].(commitrequest.StreamEmit).Event.EventID {
		t.Fatalf("after the release of k the delivery is %+v, want the second event of k", next)
	}
	early := at(e.event(1, "a", "early", ""), e.clk.now.Add(time.Second).UnixMicro(), 9)
	e.mustCommit(t, early)
	e.clk.add(2 * time.Second)
	e.mustCommit(t, commitrequest.StreamPromote{Stream: 1})
	if got := e.deliver(t, c, 1); len(got) != 1 || got[0].EventID != early.Event.EventID {
		t.Fatalf("after an event became visible, the delivery is %+v, want it", got)
	}
	e.checkConsumer(t, c)
}

// A Consumer delivers 10,000 events of one shard at most, also with no
// tenant. At the limit, a NAK with no delay comes again at once, and an ACK
// makes room for one more event.
func TestAConsumerDeliversTenThousandEventsOfAShardAtMost(t *testing.T) {
	c := testConsumer(10, 1)
	c.AckWaitMicros = time.Hour.Microseconds()
	e := newConsumerEnv(newTestSet().add(c, "#"))
	var ops []commitrequest.StreamOp
	for range MaxShardInflight + 500 {
		ops = append(ops, e.event(1, "", "e", ""))
	}
	e.commitMany(t, ops)
	all := e.deliverAll(t, c, 30, commitrequest.MaxDeliveredEvents)
	if len(all) != MaxShardInflight {
		t.Fatalf("the Consumer delivered %d events, want %d", len(all), MaxShardInflight)
	}
	if err := e.settle(t, c, all[0], commitrequest.SettleNak, 0, true); err != nil {
		t.Fatal(err)
	}
	if re := e.deliver(t, c, 5); len(re) != 1 || re[0].EventID != all[0].EventID {
		t.Fatalf("after a NAK at the limit the deliveries are %d, want the event of the NAK", len(re))
	}
	if err := e.settle(t, c, all[1], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatal(err)
	}
	if next := e.deliver(t, c, 5); len(next) != 1 || next[0].DeliverCount != 1 {
		t.Fatalf("after an ACK at the limit the deliveries are %+v, want one new event", next)
	}
	e.checkConsumer(t, c)
}

// At the 10,000 shard in-process limit, thousands of waiting tenants in the
// ring ahead of a tenant with a due redelivery do not starve that redelivery
// or make ConsumerDeliver answer More=false, including when a decision hits
// the shard limit mid-batch.
func TestADueRedeliveryAtTheShardInflightLimitIsNotStarvedByWaitingTenants(t *testing.T) {
	c := testConsumer(10, 1)
	c.AckWaitMicros = time.Hour.Microseconds()
	e := newConsumerEnv(newTestSet().add(c, "#"))
	var ops []commitrequest.StreamOp
	for range MaxShardInflight {
		ops = append(ops, e.event(1, "", "e", ""))
	}
	e.commitMany(t, ops)
	all := e.deliverAll(t, c, 12, commitrequest.MaxDeliveredEvents)
	if len(all) != MaxShardInflight {
		t.Fatalf("delivered %d events, want %d", len(all), MaxShardInflight)
	}
	ops = nil
	for i := range 6000 {
		ops = append(ops, e.event(1, fmt.Sprintf("a-%05d", i), "e", ""))
	}
	e.commitMany(t, ops)
	if s := e.a.streams.cons.scheds[c.ID]; s.overflow || s.ring.count != 6000 {
		t.Fatalf("scheduler overflow=%v ring=%d, want ring mode with 6000 waiting tenants", s.overflow, s.ring.count)
	}
	if err := e.settle(t, c, all[0], commitrequest.SettleNak, 0, true); err != nil {
		t.Fatal(err)
	}
	ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: commitrequest.MaxDeliveredEvents})
	if err != nil || len(ans.Deliveries) != 1 || ans.Deliveries[0].EventID != all[0].EventID || ans.Deliveries[0].DeliverCount != 2 || ans.More {
		t.Fatalf("delivery at shard limit = %+v, %v, want redelivery of %x and More=false", ans, err, all[0].EventID)
	}

	// Free one shard slot and make a tenantless retry due at the same time: a
	// batch of 2 delivers one waiting tenant (reaching the shard limit
	// mid-decision) and still redelivers the due tenantless event.
	if err := e.settle(t, c, all[1], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatal(err)
	}
	if err := e.settle(t, c, all[2], commitrequest.SettleNak, 0, true); err != nil {
		t.Fatal(err)
	}
	ans, err = e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 2})
	if err != nil || len(ans.Deliveries) != 2 {
		t.Fatalf("mid-batch shard limit delivery = %+v, %v, want 2 deliveries", ans, err)
	}
	hasFirst, hasRetry := false, false
	for _, d := range ans.Deliveries {
		if d.DeliverCount == 1 && d.HasTenant {
			hasFirst = true
		}
		if d.EventID == all[2].EventID && d.DeliverCount == 2 {
			hasRetry = true
		}
	}
	if !hasFirst || !hasRetry {
		t.Fatalf("mid-batch shard limit deliveries = %+v, want one waiting tenant and the due redelivery", ans.Deliveries)
	}
	e.checkConsumer(t, c)
}

// Within a tenant, due redeliveries and unlocked pending events compete in
// (visible_at, seq) order: an older pending event whose ordering key was freed
// goes before a due redelivery of a newer event, and several due redeliveries
// of the same tenant go by (visible_at, seq) rather than by due_at.
func TestARedeliveryFollowsVisibleOrderWithPendingAndOtherDueRedeliveries(t *testing.T) {
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c, "#"))
	a, b, cc := e.event(1, "x", "e", "k1"), e.event(1, "x", "e", "k1"), e.event(1, "x", "e", "k2")
	e.mustCommit(t, a, b, cc)
	ds := e.deliver(t, c, 5)
	if len(ds) != 2 || ds[0].EventID != a.Event.EventID || ds[1].EventID != cc.Event.EventID {
		t.Fatalf("initial deliveries = %+v, want A and C", ds)
	}
	if err := e.settle(t, c, ds[1], commitrequest.SettleNak, time.Second, true); err != nil {
		t.Fatal(err)
	}
	if err := e.settle(t, c, ds[0], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatal(err)
	}
	e.clk.add(2 * time.Second)
	next := e.deliver(t, c, 1)
	if len(next) != 1 || next[0].EventID != b.Event.EventID || next[0].DeliverCount != 1 {
		t.Fatalf("first delivery after B unlocked and C became due = %+v, want older pending B (%x)", next, b.Event.EventID)
	}
	after := e.deliver(t, c, 1)
	if len(after) != 1 || after[0].EventID != cc.Event.EventID || after[0].DeliverCount != 2 {
		t.Fatalf("second delivery = %+v, want due redelivery of C (%x)", after, cc.Event.EventID)
	}
	if err := e.settle(t, c, next[0], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatal(err)
	}
	if err := e.settle(t, c, after[0], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatal(err)
	}

	// Two due redeliveries of the same tenant with inverted NAK delays still
	// redeliver in (visible_at, seq) order rather than due_at order.
	d1, d2 := e.event(1, "x", "e", "k3"), e.event(1, "x", "e", "k4")
	e.mustCommit(t, d1, d2)
	pair := e.deliver(t, c, 5)
	if len(pair) != 2 || pair[0].EventID != d1.Event.EventID || pair[1].EventID != d2.Event.EventID {
		t.Fatalf("pair deliveries = %+v, want D1 and D2", pair)
	}
	if err := e.settle(t, c, pair[0], commitrequest.SettleNak, 5*time.Second, true); err != nil {
		t.Fatal(err)
	}
	if err := e.settle(t, c, pair[1], commitrequest.SettleNak, time.Second, true); err != nil {
		t.Fatal(err)
	}
	e.clk.add(6 * time.Second)
	r1 := e.deliver(t, c, 1)
	if len(r1) != 1 || r1[0].EventID != d1.Event.EventID {
		t.Fatalf("first of two due redeliveries = %+v, want older D1 (%x)", r1, d1.Event.EventID)
	}
	r2 := e.deliver(t, c, 1)
	if len(r2) != 1 || r2[0].EventID != d2.Event.EventID {
		t.Fatalf("second of two due redeliveries = %+v, want newer D2 (%x)", r2, d2.Event.EventID)
	}
	e.checkConsumer(t, c)
}

// ringTree keeps its members in increasing order of their tenant parts and
// collects them in cyclic order from any turn position across splits,
// borrows, and merges.
func TestTheRingTreeOrdersAndWrapsTheTenants(t *testing.T) {
	rnd := rand.New(rand.NewPCG(11, 29))
	var tree ringTree
	held := map[string]*schedTenant{}
	all := make([]string, 300)
	for i := range all {
		all[i] = fmt.Sprintf("part-%03d", i)
	}
	check := func(turn string, limit int) {
		t.Helper()
		keys := slices.Sorted(maps.Keys(held))
		if tree.count != len(keys) {
			t.Fatalf("ring count = %d, want %d", tree.count, len(keys))
		}
		if (tree.count == 0) != (tree.nodes == 0) {
			t.Fatalf("ring count = %d with %d nodes", tree.count, tree.nodes)
		}
		idx, _ := slices.BinarySearch(keys, turn)
		var want []string
		for j := idx; j < len(keys) && len(want) < limit; j++ {
			want = append(want, keys[j])
		}
		for j := 0; j < idx && len(want) < limit; j++ {
			want = append(want, keys[j])
		}
		got := tree.collectFrom(turn, limit)
		gotParts := make([]string, len(got))
		for i, st := range got {
			gotParts[i] = st.part
		}
		if !slices.Equal(gotParts, want) {
			t.Fatalf("collectFrom(%q, %d) = %v, want %v", turn, limit, gotParts, want)
		}
	}
	for range 1500 {
		part := all[rnd.IntN(len(all))]
		if st, ok := held[part]; ok && rnd.IntN(2) == 0 {
			tree.remove(st)
			delete(held, part)
		} else if !ok {
			st := &schedTenant{part: part}
			tree.insert(st)
			held[part] = st
		}
		check(all[rnd.IntN(len(all))], 1+rnd.IntN(40))
		check("", len(held)+5)
	}
	for _, part := range slices.Sorted(maps.Keys(held)) {
		tree.remove(held[part])
		delete(held, part)
		check("", 10)
	}
}

type refEventStatus uint8

const (
	refScheduled refEventStatus = iota + 1
	refPending
	refDelivering
	refRetry
	refDone
	refDLQ
)

type refEvent struct {
	id          [16]byte
	tenant      string
	hasTenant   bool
	orderingKey string
	hasKey      bool
	visibleAt   int64
	seq         uint64
	status      refEventStatus
	deliveries  uint64
	dueAt       int64
	pendingKey  []byte
	receipt     commitrequest.Delivery
}

// schedRefModel is a reference model of the delivery scheduler of one
// Consumer on one shard.
type schedRefModel struct {
	events           []*refEvent
	byID             map[[16]byte]*refEvent
	waitingSinceLast map[string]map[string]bool
	shardCap         uint64
	maxTenantCapSeen uint64
}

func newSchedRefModel(shardCap, initialTenantCap uint64) *schedRefModel {
	return &schedRefModel{
		byID:             map[[16]byte]*refEvent{},
		waitingSinceLast: map[string]map[string]bool{},
		shardCap:         shardCap,
		maxTenantCapSeen: initialTenantCap,
	}
}

func (m *schedRefModel) addEmit(t *testing.T, consumerID uint64, now int64, op commitrequest.StreamEmit, em commitrequest.AssignedEmit) {
	t.Helper()
	tn := keyspace.NoTenant()
	if op.Event.HasTenant {
		tn = keyspace.ForTenant(op.Event.Tenant)
	}
	visAt := em.VisibleAt.UnixMicro()
	pkey, err := keyspace.ConsumerPendingKey(consumerID, tn, keyspace.ConsumerQueuePos{QueuedAt: visAt, Seq: em.Seq}, op.Event.EventID)
	if err != nil {
		t.Fatal(err)
	}
	status := refPending
	if visAt > now {
		status = refScheduled
	}
	ev := &refEvent{
		id:          op.Event.EventID,
		tenant:      op.Event.Tenant,
		hasTenant:   op.Event.HasTenant,
		orderingKey: op.Event.OrderingKey,
		hasKey:      op.Event.HasOrderingKey,
		visibleAt:   visAt,
		seq:         em.Seq,
		status:      status,
		pendingKey:  pkey,
	}
	m.events = append(m.events, ev)
	m.byID[ev.id] = ev
}

func (m *schedRefModel) promoteAt(now int64) {
	for _, ev := range m.events {
		if ev.status == refScheduled && ev.visibleAt <= now {
			ev.status = refPending
		}
	}
}

func (m *schedRefModel) truncateTenant(tn string) {
	hasTn := tn != ""
	for _, ev := range m.events {
		if ev.hasTenant == hasTn && ev.tenant == tn {
			ev.status = refDone
		}
	}
	delete(m.waitingSinceLast, tn)
	for _, wait := range m.waitingSinceLast {
		delete(wait, tn)
	}
}

func (m *schedRefModel) pruneWaiting(t *testing.T, step int, c Consumer, now int64) {
	t.Helper()
	picks, _ := m.snapshot(t, step, c, now)
	for _, wait := range m.waitingSinceLast {
		for tn := range wait {
			if picks[tn] == nil {
				delete(wait, tn)
			}
		}
	}
}

func (m *schedRefModel) hasExpiredDelivering(now int64) bool {
	for _, ev := range m.events {
		if ev.status == refDelivering && ev.dueAt <= now {
			return true
		}
	}
	return false
}

func (m *schedRefModel) expireAt(now int64, maxDeliver uint64, stillExpired []*timer) {
	rem := map[[16]byte]bool{}
	for _, x := range stillExpired {
		rem[x.id] = true
	}
	for _, ev := range m.events {
		if ev.status != refDelivering || ev.dueAt > now || rem[ev.id] {
			continue
		}
		if ev.deliveries >= maxDeliver {
			ev.status = refDLQ
		} else {
			ev.status = refRetry
		}
	}
}

// snapshot computes the exact set of tenants that have an event they may
// deliver at now, the expected next event for each such tenant in (visible_at,
// seq) order across due redeliveries and unlocked pending events, and the
// locked ordering keys per tenant.
func (m *schedRefModel) snapshot(t *testing.T, step int, c Consumer, now int64) (picks map[string]*refEvent, locks map[string]map[string]bool) {
	t.Helper()
	var shardInflight uint64
	tenantInflight := map[string]uint64{}
	locks = map[string]map[string]bool{}
	picks = map[string]*refEvent{}
	for _, ev := range m.events {
		if ev.status != refDelivering && ev.status != refRetry {
			continue
		}
		shardInflight++
		tenantInflight[ev.tenant]++
		if ev.hasKey {
			if locks[ev.tenant] == nil {
				locks[ev.tenant] = map[string]bool{}
			}
			if locks[ev.tenant][ev.orderingKey] {
				t.Fatalf("step %d: tenant %q has two events in process for ordering key %q", step, ev.tenant, ev.orderingKey)
			}
			locks[ev.tenant][ev.orderingKey] = true
		}
		if ev.status == refRetry && ev.dueAt <= now {
			cur := picks[ev.tenant]
			if cur == nil || refVisibleBefore(ev, cur) {
				picks[ev.tenant] = ev
			}
		}
	}
	if shardInflight > m.shardCap {
		t.Fatalf("step %d: shard has %d events in process, limit is %d", step, shardInflight, m.shardCap)
	}
	for tn, n := range tenantInflight {
		if tn != "" && n > m.maxTenantCapSeen {
			t.Fatalf("step %d: tenant %q has %d events in process, max limit seen is %d", step, tn, n, m.maxTenantCapSeen)
		}
	}
	if shardInflight < m.shardCap {
		for _, ev := range m.events {
			if ev.status != refPending {
				continue
			}
			if ev.hasTenant && tenantInflight[ev.tenant] >= c.MaxInflightPerTenant {
				continue
			}
			if ev.hasKey && locks[ev.tenant][ev.orderingKey] {
				continue
			}
			cur := picks[ev.tenant]
			if cur == nil || refVisibleBefore(ev, cur) {
				picks[ev.tenant] = ev
			}
		}
	}
	return picks, locks
}

func refVisibleBefore(a, b *refEvent) bool {
	if a.visibleAt != b.visibleAt {
		return a.visibleAt < b.visibleAt
	}
	if a.seq != b.seq {
		return a.seq < b.seq
	}
	return bytes.Compare(a.id[:], b.id[:]) < 0
}

func (m *schedRefModel) verifyAndApplyDelivery(t *testing.T, step int, c Consumer, now int64, d commitrequest.Delivery) {
	t.Helper()
	picks, _ := m.snapshot(t, step, c, now)
	for _, wait := range m.waitingSinceLast {
		for tn := range wait {
			if picks[tn] == nil {
				delete(wait, tn)
			}
		}
	}
	u := d.Tenant
	if !d.HasTenant {
		u = ""
	}
	want := picks[u]
	if want == nil {
		t.Fatalf("step %d: delivered event %x for tenant %q, which had no deliverable event in the model", step, d.EventID, u)
	}
	if wait := m.waitingSinceLast[u]; len(wait) > 0 {
		starved := slices.Sorted(maps.Keys(wait))[0]
		t.Fatalf("step %d: round-robin fairness broken: tenant %q received a second delivery before continuously deliverable tenant %q", step, u, starved)
	}
	if d.EventID != want.id {
		t.Fatalf("step %d: tenant %q delivered event %x (seq=%d count=%d), want %x (seq=%d status=%d)", step, u, d.EventID, d.Seq, d.DeliverCount, want.id, want.seq, want.status)
	}
	if d.DeliverCount != want.deliveries+1 {
		t.Fatalf("step %d: event %x has deliver_count %d, want %d", step, d.EventID, d.DeliverCount, want.deliveries+1)
	}
	if want.status == refPending {
		var shardInflight, tenantInflight uint64
		for _, ev := range m.events {
			if ev.status == refDelivering || ev.status == refRetry {
				shardInflight++
				if ev.tenant == u {
					tenantInflight++
				}
			}
		}
		if shardInflight >= m.shardCap || (d.HasTenant && tenantInflight >= c.MaxInflightPerTenant) {
			t.Fatalf("step %d: first delivery of %x violated caps (shard=%d/%d tenant=%d/%d)", step, d.EventID, shardInflight, m.shardCap, tenantInflight, c.MaxInflightPerTenant)
		}
	}
	for _, wait := range m.waitingSinceLast {
		delete(wait, u)
	}
	nextWait := map[string]bool{}
	for tn := range picks {
		if tn != u {
			nextWait[tn] = true
		}
	}
	m.waitingSinceLast[u] = nextWait
	want.status = refDelivering
	want.deliveries = d.DeliverCount
	want.dueAt = now + d.AckWaitMicros
	want.receipt = d
	m.pruneWaiting(t, step, c, now)
}

// verifyNoDeliverableNow checks invariant (I1) when a decision answers More=false.
func (m *schedRefModel) verifyNoDeliverableNow(t *testing.T, step int, c Consumer, now int64) {
	t.Helper()
	if m.hasExpiredDelivering(now) {
		t.Fatalf("step %d: decision answered More=false while an in-flight delivery had expired at %d", step, now)
	}
	picks, _ := m.snapshot(t, step, c, now)
	if len(picks) > 0 {
		tn := slices.Sorted(maps.Keys(picks))[0]
		ev := picks[tn]
		t.Fatalf("step %d: invariant (I1) broken: decision answered More=false while tenant %q could deliver event %x (status=%d)", step, tn, ev.id, ev.status)
	}
}

// verifyScanCursors checks invariant (I2): no pending-scan cursor skips a
// pending event whose ordering key is free.
func (m *schedRefModel) verifyScanCursors(t *testing.T, step int, e *consumerEnv, c Consumer) {
	t.Helper()
	s := e.a.streams.cons.scheds[c.ID]
	if s == nil {
		return
	}
	now := e.clk.now.UnixMicro()
	_, locks := m.snapshot(t, step, c, now)
	checkCursor := func(tn keyspace.Tenant, skip []byte) {
		if len(skip) == 0 {
			return
		}
		tnID, hasTn := tn.ID()
		if !hasTn {
			tnID = ""
		}
		for _, ev := range m.events {
			if ev.status != refPending || ev.hasTenant != hasTn || ev.tenant != tnID {
				continue
			}
			if bytes.Compare(ev.pendingKey, skip) < 0 && (!ev.hasKey || !locks[tnID][ev.orderingKey]) {
				t.Fatalf("step %d: invariant (I2) broken: scan cursor of tenant %q skipped unlocked pending event %x (seq=%d key=%q)", step, tnID, ev.id, ev.seq, ev.orderingKey)
			}
		}
	}
	for part, st := range s.members {
		if len(st.skip) == 0 {
			continue
		}
		tn, err := keyspace.DecodeStreamTenantPart([]byte(part))
		if err != nil {
			t.Fatal(err)
		}
		checkCursor(tn, st.skip)
	}
	if tn, _, isMid := pendingCursor(c.ID, s.cursor); isMid {
		checkCursor(tn, s.cursor)
	}
}

type schedModelConfig struct {
	seed         uint64
	bgTenants    int
	heldBurst    int
	steps        int
	shardCap     uint64
	visitCap     int
	wantOverflow bool
}

func runSchedulerModel(t *testing.T, cfg schedModelConfig) {
	t.Helper()
	rnd := rand.New(rand.NewPCG(cfg.seed, 99))
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant = 3
	c.MaxDeliver = 3
	c.AckWaitMicros = 6_000_000
	c.RetryDelayMinMicros = 1_000_000
	c.RetryDelayMaxMicros = 4_000_000
	e := newConsumerEnv(newTestSet().add(c, "#"))
	shardCap := uint64(MaxShardInflight)
	if cfg.shardCap > 0 {
		shardCap = cfg.shardCap
		e.a.streams.cons.maxShardInflight = shardCap
	}
	if cfg.visitCap > 0 {
		e.a.streams.cons.maxVisits = cfg.visitCap
	}
	m := newSchedRefModel(shardCap, c.MaxInflightPerTenant)

	commitEmits := func(emits []commitrequest.StreamEmit) {
		now := e.clk.now.UnixMicro()
		m.promoteAt(now)
		for len(emits) > 0 {
			n := min(len(emits), 500)
			ops := make([]commitrequest.StreamOp, n)
			for i := range n {
				ops[i] = emits[i]
			}
			ans := e.mustCommit(t, ops...)
			for i := range n {
				m.addEmit(t, c.ID, now, emits[i], ans.Emits[i])
			}
			emits = emits[n:]
		}
	}

	if cfg.bgTenants > 0 {
		bg := make([]commitrequest.StreamEmit, cfg.bgTenants)
		for i := range bg {
			bg[i] = e.event(1, fmt.Sprintf("bg-%04d", i), "e", "")
		}
		commitEmits(bg)
	}
	if cfg.heldBurst > 0 {
		burst := make([]commitrequest.StreamEmit, cfg.heldBurst)
		for i := range burst {
			burst[i] = e.event(1, "t-a", "e", "k1")
		}
		commitEmits(burst)
	}

	s := e.a.streams.cons.scheds[c.ID]
	if cfg.wantOverflow && (s == nil || !s.overflow) {
		t.Fatalf("seed %d: scheduler did not enter walking mode (bytes=%d/%d)", cfg.seed, e.a.streams.cons.bytes, e.a.streams.cons.maxBytes)
	}
	if !cfg.wantOverflow && s != nil && s.overflow {
		t.Fatalf("seed %d: scheduler entered walking mode under normal budget", cfg.seed)
	}

	hot := []string{"", "t-a", "t-b", "t-c", "t-d", "t-e"}
	okeys := []string{"", "k1", "k2", "k3"}
	batches := []int{1, 2, 4, 16, 128, commitrequest.MaxDeliveredEvents}

	stepDeliver := func(step, limit, maxDecisions int) {
		for range maxDecisions {
			now := e.clk.now.UnixMicro()
			m.promoteAt(now)
			cur := e.a.streams.cons.scheds[c.ID]
			wasLoaded := cur != nil && cur.loaded
			hadExpired := wasLoaded && m.hasExpiredDelivering(now)
			ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: limit})
			if err != nil || ans.Kind != Committed {
				t.Fatalf("step %d: ConsumerDeliver = %+v, %v", step, ans, err)
			}
			switch {
			case !wasLoaded:
				if len(ans.Deliveries) != 0 || !ans.More {
					t.Fatalf("step %d: loader step = %+v, want 0 deliveries and More=true", step, ans)
				}
			case hadExpired:
				if len(ans.Deliveries) != 0 || !ans.More {
					t.Fatalf("step %d: expiry step = %+v, want 0 deliveries and More=true", step, ans)
				}
				m.expireAt(now, c.MaxDeliver, e.a.streams.cons.scheds[c.ID].expired)
			default:
				for _, d := range ans.Deliveries {
					m.verifyAndApplyDelivery(t, step, c, now, d)
				}
				if !ans.More {
					m.verifyNoDeliverableNow(t, step, c, now)
					return
				}
			}
		}
		t.Fatalf("step %d: ConsumerDeliver did not reach More=false in %d decisions", step, maxDecisions)
	}

	oneDeliverSteps := func(step, limit, count int) {
		for range count {
			now := e.clk.now.UnixMicro()
			m.promoteAt(now)
			cur := e.a.streams.cons.scheds[c.ID]
			wasLoaded := cur != nil && cur.loaded
			hadExpired := wasLoaded && m.hasExpiredDelivering(now)
			ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: limit})
			if err != nil || ans.Kind != Committed {
				t.Fatalf("step %d: ConsumerDeliver = %+v, %v", step, ans, err)
			}
			switch {
			case !wasLoaded:
				if len(ans.Deliveries) != 0 || !ans.More {
					t.Fatalf("step %d: loader step = %+v", step, ans)
				}
			case hadExpired:
				if len(ans.Deliveries) != 0 || !ans.More {
					t.Fatalf("step %d: expiry step = %+v", step, ans)
				}
				m.expireAt(now, c.MaxDeliver, e.a.streams.cons.scheds[c.ID].expired)
			default:
				for _, d := range ans.Deliveries {
					m.verifyAndApplyDelivery(t, step, c, now, d)
				}
				if !ans.More {
					m.verifyNoDeliverableNow(t, step, c, now)
					return
				}
			}
		}
	}

	for step := range cfg.steps {
		switch r := rnd.IntN(15); {
		case r < 4:
			n := 1 + rnd.IntN(4)
			emits := make([]commitrequest.StreamEmit, n)
			now := e.clk.now.UnixMicro()
			for i := range emits {
				tn := hot[rnd.IntN(len(hot))]
				if cfg.bgTenants > 0 && rnd.IntN(5) == 0 {
					tn = fmt.Sprintf("bg-%04d", rnd.IntN(cfg.bgTenants))
				}
				op := e.event(1, tn, "e", okeys[rnd.IntN(len(okeys))])
				if rnd.IntN(4) == 0 {
					after := int64(250_000 * (1 + rnd.IntN(8)))
					op.Schedule = commitrequest.Schedule{
						Kind:         commitrequest.ScheduleAt,
						AtMicros:     now + after,
						LatestMicros: latestMicros,
						Token:        rnd.Uint64(),
					}
				}
				emits[i] = op
			}
			commitEmits(emits)
		case r < 8:
			limit := batches[rnd.IntN(len(batches))]
			oneDeliverSteps(step, limit, 1+rnd.IntN(3))
		case r < 11:
			var live []*refEvent
			for _, ev := range m.events {
				if ev.status == refDelivering {
					live = append(live, ev)
				}
			}
			if len(live) == 0 {
				continue
			}
			ev := live[rnd.IntN(len(live))]
			now := e.clk.now.UnixMicro()
			m.promoteAt(now)
			var action commitrequest.SettleAction
			var delay time.Duration
			hasDelay := false
			switch rnd.IntN(5) {
			case 0, 1:
				action = commitrequest.SettleAck
			case 2:
				action, hasDelay, delay = commitrequest.SettleNak, true, 0
			case 3:
				action, hasDelay, delay = commitrequest.SettleNak, true, time.Duration(1+rnd.IntN(4))*time.Second
			case 4:
				if rnd.IntN(2) == 0 {
					action = commitrequest.SettleTerm
				} else {
					action = commitrequest.SettleNak
				}
			}
			err := e.settle(t, c, ev.receipt, action, delay, hasDelay)
			if ev.dueAt <= now {
				if !hasReason(err, reasons.ReceiptInvalid) {
					t.Fatalf("step %d: settle of expired delivery %x = %v, want RECEIPT_INVALID", step, ev.id, err)
				}
				continue
			}
			if err != nil {
				t.Fatalf("step %d: settle of live delivery %x = %v", step, ev.id, err)
			}
			switch {
			case action == commitrequest.SettleAck:
				ev.status = refDone
			case action == commitrequest.SettleTerm, action == commitrequest.SettleNak && ev.deliveries >= c.MaxDeliver:
				ev.status = refDLQ
			case action == commitrequest.SettleNak && hasDelay:
				ev.status = refRetry
				ev.dueAt = now + delay.Microseconds()
			case action == commitrequest.SettleNak:
				ev.status = refRetry
				lo := backoff(c, ev.deliveries, func(int64) int64 { return 0 })
				hi := backoff(c, ev.deliveries, func(n int64) int64 { return n - 1 })
				tn := keyspace.NoTenant()
				if ev.hasTenant {
					tn = keyspace.ForTenant(ev.tenant)
				}
				ikey, err := keyspace.ConsumerInflightKey(c.ID, tn, ev.id)
				if err != nil {
					t.Fatal(err)
				}
				raw, _, err := e.cs.read(t.Context(), ikey, e.j.last)
				if err != nil || len(raw) == 0 {
					t.Fatalf("step %d: read inflight %x after jittered NAK = %d bytes, %v", step, ev.id, len(raw), err)
				}
				inf, err := keyspace.DecodeConsumerInflight(raw)
				if err != nil {
					t.Fatal(err)
				}
				if inf.DueAt < now+lo || inf.DueAt > now+hi {
					t.Fatalf("step %d: jittered NAK due = %d, want in [%d, %d]", step, inf.DueAt, now+lo, now+hi)
				}
				ev.dueAt = inf.DueAt
			}
		case r == 11 || r == 12:
			e.clk.add(time.Duration(500*(1+rnd.IntN(7))) * time.Millisecond)
			if rnd.IntN(2) == 0 {
				now := e.clk.now.UnixMicro()
				m.promoteAt(now)
				e.run(t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
				m.expireAt(now, c.MaxDeliver, nil)
			}
		case r == 13:
			tn := hot[rnd.IntN(len(hot))]
			now := e.clk.now.UnixMicro()
			m.promoteAt(now)
			e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, HasTenant: tn != "", Tenant: tn})
			m.truncateTenant(tn)
			ten := tenantOf(tn != "", tn)
			skey, err := keyspace.ConsumerTenantStatsKey(c.ID, ten)
			if err != nil {
				t.Fatal(err)
			}
			if it := e.a.streams.items[pointID(skey)]; it != nil {
				t.Fatalf("step %d: after truncate of %q, streamCache still holds statsKey (lsn=%d)", step, tn, it.lsn)
			}
		default:
			c.MaxInflightPerTenant = 1 + uint64(rnd.IntN(5))
			m.maxTenantCapSeen = max(m.maxTenantCapSeen, c.MaxInflightPerTenant)
			e.alter(t, c)
		}
		m.pruneWaiting(t, step, c, e.clk.now.UnixMicro())
		checkSchedulerBudget(t, &e.a.streams.cons)
		m.verifyScanCursors(t, step, e, c)
		if step == cfg.steps/2 {
			for _, ev := range m.events {
				if ev.status == refDelivering && ev.dueAt <= e.clk.now.UnixMicro() {
					now := e.clk.now.UnixMicro()
					m.promoteAt(now)
					e.run(t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
					m.expireAt(now, c.MaxDeliver, nil)
					break
				}
			}
			stepDeliver(step, commitrequest.MaxDeliveredEvents, 200)
			cCheck := c
			cCheck.MaxInflightPerTenant = m.maxTenantCapSeen
			e.checkConsumer(t, cCheck)
		}
	}
	e.clk.add(5 * time.Second)
	now := e.clk.now.UnixMicro()
	m.promoteAt(now)
	e.run(t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
	m.expireAt(now, c.MaxDeliver, nil)
	stepDeliver(cfg.steps, commitrequest.MaxDeliveredEvents, 400)
	cCheck := c
	cCheck.MaxInflightPerTenant = m.maxTenantCapSeen
	st := e.checkConsumer(t, cCheck)
	var gotPending, gotInflight, gotDLQ int
	for _, ts := range st.tenants {
		gotPending += len(ts.pending)
		gotInflight += len(ts.inflight)
		gotDLQ += len(ts.dlq)
	}
	var wantPending, wantInflight, wantDLQ int
	for _, ev := range m.events {
		switch ev.status {
		case refPending:
			wantPending++
		case refDelivering, refRetry:
			wantInflight++
		case refDLQ:
			wantDLQ++
		case refScheduled, refDone:
		}
	}
	if gotPending != wantPending || gotInflight != wantInflight || gotDLQ != wantDLQ {
		t.Fatalf("seed %d: KV counts (pending=%d inflight=%d dlq=%d) != model (%d %d %d)", cfg.seed, gotPending, gotInflight, gotDLQ, wantPending, wantInflight, wantDLQ)
	}
}

// Random sequences of immediate and scheduled EMITs, deliveries, ACK, NAK,
// TERM, TRUNCATE, ALTER max_inflight_per_tenant, and clock advances under the
// normal scheduler budget and at the shard in-process limit obey invariants
// (I1), (I2), and (I3), round-robin fairness (diff <= 1), (visible_at, seq)
// delivery order across pending events and due redeliveries, and both caps.
func TestTheSchedulerModelInvariantsHold(t *testing.T) {
	for _, tc := range []schedModelConfig{
		{seed: 1, bgTenants: 8, steps: 260},
		{seed: 2, bgTenants: 8, steps: 260},
		{seed: 3, bgTenants: 24, steps: 260, shardCap: 8, visitCap: 4},
		{seed: 4, bgTenants: 28, steps: 260, shardCap: 10, visitCap: 5},
	} {
		t.Run(fmt.Sprint(tc.seed), func(t *testing.T) {
			runSchedulerModel(t, tc)
		})
	}
}

// dlqItems returns the items of the events ds in the DLQ of the Consumer c,
// as the state holds them. Each event is of the tenant of ds[0].
func (e *consumerEnv) dlqItems(t *testing.T, c Consumer, ds ...commitrequest.Delivery) []commitrequest.DeadLetter {
	t.Helper()
	part, err := keyspace.EncodeStreamTenantPart(tenantOf(ds[0].HasTenant, ds[0].Tenant))
	if err != nil {
		t.Fatal(err)
	}
	ts := e.readConsumer(t, c).tenants[string(part)]
	var out []commitrequest.DeadLetter
	for _, d := range ds {
		at, ok := ts.dlqAt[d.EventID]
		if !ok {
			t.Fatalf("consumer %d: the event %x is not in the DLQ", c.ID, d.EventID)
		}
		out = append(out, commitrequest.DeadLetter{DeadLetteredAt: at, EventID: d.EventID})
	}
	return out
}

// redriveOf returns the REDRIVE of the events ds from the DLQ of c.
func (e *consumerEnv) redriveOf(t *testing.T, c Consumer, ds ...commitrequest.Delivery) commitrequest.ConsumerRedrive {
	t.Helper()
	return commitrequest.ConsumerRedrive{Stream: c.Stream, Consumer: c.ID, HasTenant: ds[0].HasTenant, Tenant: ds[0].Tenant, Items: e.dlqItems(t, c, ds...)}
}

// deleteOf returns the deletion of the events ds from the DLQ of c.
func (e *consumerEnv) deleteOf(t *testing.T, c Consumer, ds ...commitrequest.Delivery) commitrequest.ConsumerDeleteDLQ {
	t.Helper()
	return commitrequest.ConsumerDeleteDLQ{Stream: c.Stream, Consumer: c.ID, HasTenant: ds[0].HasTenant, Tenant: ds[0].Tenant, Items: e.dlqItems(t, c, ds...)}
}

// settleAll settles each delivery of ds with the action, in their order.
func (e *consumerEnv) settleAll(t *testing.T, c Consumer, action commitrequest.SettleAction, ds ...commitrequest.Delivery) {
	t.Helper()
	for _, d := range ds {
		if err := e.settle(t, c, d, action, 0, action == commitrequest.SettleNak); err != nil {
			t.Fatal(err)
		}
	}
}

// deletedPositions returns the positions of the Stream that the Stream
// layer deleted.
func (e *consumerEnv) deletedPositions(stream logentry.StreamID) map[uint64]bool {
	e.cs.mu.Lock()
	defer e.cs.mu.Unlock()
	e.cs.applyLocked()
	return maps.Clone(e.cs.streams[stream].deleted)
}

// The events of a REDRIVE wait after every event that waited before it, in
// the order of their sequence numbers within one REDRIVE, and the REDRIVEs
// of one request in their order: with a stopped clock, where they share the
// microsecond of the events before them, and with a clock that moves. A
// redriven event starts its deliveries again from 1, and counts its
// redrives.
func TestARedriveQueuesItsEventsAfterTheWaitingEvents(t *testing.T) {
	for _, stopped := range []bool{true, false} {
		c := testConsumer(10, 1)
		e := newConsumerEnv(newTestSet().add(c, "#"))
		tick := func() {
			if !stopped {
				e.clk.add(time.Second)
			}
		}
		first := []commitrequest.StreamOp{e.event(1, "a", "e", ""), e.event(1, "a", "e", ""), e.event(1, "a", "e", "")}
		e.mustCommit(t, first...)
		ds := e.deliver(t, c, 3)
		if len(ds) != 3 {
			t.Fatalf("got %d deliveries, want 3", len(ds))
		}
		tick()
		e.settleAll(t, c, commitrequest.SettleTerm, ds...)
		tick()
		later := []commitrequest.StreamEmit{e.event(1, "a", "e", ""), e.event(1, "a", "e", "")}
		e.mustCommit(t, later[0], later[1])
		tick()
		e.mustCommit(t, e.redriveOf(t, c, ds[2]), e.redriveOf(t, c, ds[1], ds[0]))
		st := e.checkConsumer(t, c)
		if st.meta.RedrivenCount != 3 || st.meta.ShardDLQCount != 0 {
			t.Fatalf("stopped %v: after the REDRIVEs the counts are %+v, want 3 redriven and an empty DLQ", stopped, st.meta)
		}
		got := e.deliver(t, c, 10)
		want := [][16]byte{later[0].Event.EventID, later[1].Event.EventID, ds[2].EventID, ds[0].EventID, ds[1].EventID}
		if len(got) != len(want) {
			t.Fatalf("stopped %v: got %d deliveries, want %d", stopped, len(got), len(want))
		}
		for i, d := range got {
			redriven := i >= 2
			if d.EventID != want[i] || d.DeliverCount != 1 || (d.RedriveCount == 1) != redriven {
				t.Fatalf("stopped %v: delivery %d is %x with %d deliveries and %d redrives, want %x", stopped, i, d.EventID, d.DeliverCount, d.RedriveCount, want[i])
			}
		}
		e.settleAll(t, c, commitrequest.SettleAck, got...)
		if st := e.checkConsumer(t, c); len(st.tenants) != 0 || len(st.owners) != 0 {
			t.Fatalf("stopped %v: after the ACKs the state has %d tenants and %d owner keys, want none", stopped, len(st.tenants), len(st.owners))
		}
	}
}

// A redriven event holds its position until it is settled: the deletion of
// the event by max_age keeps its state and its position, whether it waits
// for a delivery or is in delivery, a move to the DLQ and back keeps one
// hold, and its ACK deletes the position.
func TestARedrivenEventHoldsItsPositionUntilItIsSettled(t *testing.T) {
	c := testConsumer(10, 1)
	c.AckWaitMicros = (2 * time.Hour).Microseconds()
	e := newConsumerEnv(newTestSet().add(c, "#"))
	e.mustCommit(t, e.event(1, "a", "e", "k"), e.event(1, "a", "e", ""))
	ds := e.deliver(t, c, 2)
	e.settleAll(t, c, commitrequest.SettleTerm, ds...)
	e.mustCommit(t, e.redriveOf(t, c, ds...))
	e.checkConsumer(t, c)
	inflight := e.deliver(t, c, 1)
	if len(inflight) != 1 || inflight[0].EventID != ds[0].EventID {
		t.Fatalf("the delivery after the REDRIVE = %+v, want the first event", inflight)
	}
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: time.Minute.Microseconds()})
	st := e.checkConsumer(t, c)
	if deleted := e.deletedPositions(1); st.meta.DroppedUnconsumedCount != 0 || deleted[ds[0].Pos] || deleted[ds[1].Pos] {
		t.Fatalf("max_age dropped the redriven events: counts %+v, deleted %v", st.meta, deleted)
	}
	e.settleAll(t, c, commitrequest.SettleAck, inflight[0])
	if !e.deletedPositions(1)[ds[0].Pos] {
		t.Fatal("the ACK of the redriven event in delivery kept its position")
	}
	again := e.deliver(t, c, 1)
	if len(again) != 1 || again[0].Pos != ds[1].Pos || again[0].RedriveCount != 1 {
		t.Fatalf("the delivery after max_age = %+v, want the redriven event that waited", again)
	}
	e.settleAll(t, c, commitrequest.SettleNak, again[0])
	retry := e.deliver(t, c, 1)
	if len(retry) != 1 || retry[0].DeliverCount != 2 {
		t.Fatalf("the redelivery = %+v, want the second delivery", retry)
	}
	e.settleAll(t, c, commitrequest.SettleTerm, retry[0])
	e.checkConsumer(t, c)
	e.mustCommit(t, e.redriveOf(t, c, retry[0]))
	last := e.deliver(t, c, 1)
	if len(last) != 1 || last[0].RedriveCount != 2 || last[0].DeliverCount != 1 {
		t.Fatalf("the delivery after the second REDRIVE = %+v, want 2 redrives and 1 delivery", last)
	}
	e.settleAll(t, c, commitrequest.SettleAck, last[0])
	if !e.deletedPositions(1)[ds[1].Pos] {
		t.Fatal("the ACK of the redriven event kept its position")
	}
	if st := e.checkConsumer(t, c); len(st.tenants) != 0 {
		t.Fatalf("after the ACKs the state has %d tenants, want none", len(st.tenants))
	}
}

// On a 'WORKQUEUE' Stream, a redriven event left the Stream at its first move
// to the DLQ: an ACK deletes its position, a second TERM moves it to the DLQ
// again, and the drop of the Consumer deletes its position instead of
// giving it back to the events that no Consumer took.
func TestARedrivenEventOfAWorkQueueIsNotInTheStream(t *testing.T) {
	c := testConsumer(10, 1)
	c.Start = ConsumerStartEarliest
	set := newTestSet()
	set.workQueue[1] = true
	e := newConsumerEnv(set.add(c, "#"))
	e.mustCommit(t, e.event(1, "", "e", ""), e.event(1, "", "e", ""))
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	ds := e.deliver(t, c, 2)
	e.settleAll(t, c, commitrequest.SettleTerm, ds...)
	e.mustCommit(t, e.redriveOf(t, c, ds...))
	again := e.deliver(t, c, 2)
	if len(again) != 2 {
		t.Fatalf("got %d deliveries after the REDRIVE, want 2", len(again))
	}
	e.settleAll(t, c, commitrequest.SettleAck, again[0])
	e.settleAll(t, c, commitrequest.SettleTerm, again[1])
	if deleted := e.deletedPositions(1); !deleted[again[0].Pos] || deleted[again[1].Pos] {
		t.Fatalf("the deleted positions are %v, want the position of the ACK alone", deleted)
	}
	e.checkConsumer(t, c)
	e.mustCommit(t, e.redriveOf(t, c, again[1]))
	span := keyspace.ConsumerStateGroupSpan(c.ID)
	dropped := newTestSet()
	dropped.workQueue[1], dropped.byStream[1] = true, nil
	e.changeCatalog(t, dropped, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	e.cs.mu.Lock()
	e.cs.applyLocked()
	stats, err := keyspace.DecodeStreamShardStats(e.cs.chunks[string(keyspace.StreamShardStatsKey(1))])
	e.cs.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if stats.UnmatchedCount != 0 || !e.deletedPositions(1)[again[1].Pos] {
		t.Fatalf("after the drop the Stream has %d events that no Consumer took, and the deleted positions are %v, want none and the redriven one", stats.UnmatchedCount, e.deletedPositions(1))
	}
}

// A deletion from a DLQ deletes the position of an event only when nothing
// else holds it: the Stream, or the DLQ of another Consumer.
func TestADeletionFromTheDLQDeletesThePositionsThatNothingHolds(t *testing.T) {
	c1, c2 := testConsumer(10, 1), testConsumer(11, 1)
	c1.MaxDeliver, c2.MaxDeliver = 1, 1
	e := newConsumerEnv(newTestSet().add(c1, "#").add(c2, "#"))
	e.mustCommit(t, e.event(1, "a", "e", ""), e.event(1, "a", "e", ""), e.event(1, "a", "e", ""))
	byConsumer := map[uint64][]commitrequest.Delivery{}
	for _, c := range []Consumer{c1, c2} {
		ds := e.deliver(t, c, 3)
		e.settleAll(t, c, commitrequest.SettleTerm, ds...)
		byConsumer[c.ID] = ds
	}
	d1, d2 := byConsumer[c1.ID], byConsumer[c2.ID]
	e.mustCommit(t, e.deleteOf(t, c1, d1[0], d1[1]))
	if deleted := e.deletedPositions(1); len(deleted) != 0 {
		t.Fatalf("a deletion of events that the Stream holds deleted the positions %v", deleted)
	}
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: time.Minute.Microseconds()})
	e.mustCommit(t, e.deleteOf(t, c2, d2[0]), e.deleteOf(t, c1, d1[2]))
	if deleted := e.deletedPositions(1); !deleted[d1[0].Pos] || deleted[d1[1].Pos] || deleted[d1[2].Pos] {
		t.Fatalf("the deleted positions are %v, want the position that no DLQ holds alone", deleted)
	}
	for _, c := range []Consumer{c1, c2} {
		st := e.checkConsumer(t, c)
		if st.meta.DLQDroppedCount != 0 {
			t.Fatalf("consumer %d counts %d events that a limit of its DLQ deleted, want none", c.ID, st.meta.DLQDroppedCount)
		}
	}
}

// An event that an earlier operation of the same request removed from the
// DLQ, as dead_letter_max_size does after a TERM, is not in the DLQ for a
// REDRIVE or a deletion after it, which skip it.
func TestARedriveSkipsAnEventThatTheRequestRemovedFromTheDLQ(t *testing.T) {
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c, "#"))
	e.mustCommit(t, e.event(1, "a", "e", ""), e.event(1, "a", "e", ""))
	ds := e.deliver(t, c, 2)
	e.settleAll(t, c, commitrequest.SettleTerm, ds[0])
	c.HasDeadLetterMaxSize, c.DeadLetterMaxSize = true, e.checkConsumer(t, c).meta.ShardDLQBytes
	e.alter(t, c)
	r, err := keyspace.DecodeReceipt(ds[1].Receipt)
	if err != nil {
		t.Fatal(err)
	}
	term := commitrequest.ConsumerSettle{Stream: 1, Consumer: c.ID, HasTenant: true, Tenant: "a", EventID: r.EventID, SeekEpoch: r.SeekEpoch, Token: r.Token, Action: commitrequest.SettleTerm}
	e.mustCommit(t, term, e.redriveOf(t, c, ds[0]), e.deleteOf(t, c, ds[0]))
	st := e.checkConsumer(t, c)
	if st.meta.ShardDLQCount != 1 || st.meta.DLQDroppedCount != 1 || st.meta.RedrivenCount != 0 {
		t.Fatalf("the counts are %+v, want the event of the TERM in the DLQ and the older one dropped", st.meta)
	}
}

// TRUNCATE STREAM deletes the state of a tenant whose events came back from
// the DLQ with the key of its lowest held position, also when its DLQ is
// empty.
func TestTruncateDeletesTheHoldOfARedrivenEvent(t *testing.T) {
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c, "#"))
	e.mustCommit(t, e.event(1, "a", "e", ""))
	ds := e.deliver(t, c, 1)
	e.settleAll(t, c, commitrequest.SettleTerm, ds...)
	e.mustCommit(t, e.redriveOf(t, c, ds...))
	if st := e.checkConsumer(t, c); len(st.owners) != 1 || st.meta.ShardDLQCount != 0 {
		t.Fatalf("after the REDRIVE the state has %d owner keys and the counts %+v, want 1 owner key and an empty DLQ", len(st.owners), st.meta)
	}
	e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, HasTenant: true, Tenant: "a"})
	if st := e.checkConsumer(t, c); len(st.tenants) != 0 || len(st.owners) != 0 {
		t.Fatalf("after the TRUNCATE the state has %d tenants and %d owner keys, want none", len(st.tenants), len(st.owners))
	}
}

// A REDRIVE keeps the last reason of a NAK or a TERM: a later NAK with no
// reason leaves it, as for an event that never left the queue.
func TestARedriveKeepsTheLastError(t *testing.T) {
	c := testConsumer(10, 1)
	c.MaxDeliver = 1
	e := newConsumerEnv(newTestSet().add(c, "#"))
	e.mustCommit(t, e.event(1, "a", "e", ""))
	ds := e.deliver(t, c, 1)
	r, err := keyspace.DecodeReceipt(ds[0].Receipt)
	if err != nil {
		t.Fatal(err)
	}
	e.mustCommit(t, commitrequest.ConsumerSettle{Stream: 1, Consumer: c.ID, HasTenant: true, Tenant: "a", EventID: r.EventID, SeekEpoch: r.SeekEpoch, Token: r.Token,
		Action: commitrequest.SettleTerm, HasReason: true, Reason: "boom"})
	lastError := func() (bool, string) {
		part, _ := keyspace.EncodeStreamTenantPart(keyspace.ForTenant("a"))
		for _, d := range e.readConsumer(t, c).tenants[string(part)].dlq {
			return d.HasLastError, d.LastError
		}
		t.Fatal("the DLQ is empty")
		return false, ""
	}
	if has, le := lastError(); !has || le != "boom" {
		t.Fatalf("after the first TERM the last_error is %v %q, want boom", has, le)
	}
	e.mustCommit(t, e.redriveOf(t, c, ds[0]))
	again := e.deliver(t, c, 1)
	e.settleAll(t, c, commitrequest.SettleNak, again...)
	if has, le := lastError(); !has || le != "boom" {
		t.Fatalf("after a REDRIVE and a NAK with no reason the last_error is %v %q, want boom", has, le)
	}
}
