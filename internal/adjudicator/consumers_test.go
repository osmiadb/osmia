package adjudicator

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/ring"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// testSet is a ConsumerSet of the tests.
type testSet struct {
	catalog              logentry.LSN
	byStream             map[logentry.StreamID][]ids.ObjectID
	consumers            map[ids.ObjectID]Consumer
	outboxPaused         bool
	backgroundPaused     bool
	scheduleResumeMicros opt.Val[ids.EpochMicros]
	// onStream, when non-nil, runs in Stream, which a decision calls while
	// it prepares an EMIT.
	onStream func()
}

func newTestSet() *testSet {
	return &testSet{byStream: map[logentry.StreamID][]ids.ObjectID{}, consumers: map[ids.ObjectID]Consumer{}}
}

func (s *testSet) Catalog() logentry.LSN { return s.catalog }

func (s *testSet) Stream(id logentry.StreamID) ([]ids.ObjectID, bool) {
	if s.onStream != nil {
		s.onStream()
	}
	idList, ok := s.byStream[id]
	return idList, ok
}

func (s *testSet) Consumer(id ids.ObjectID) (Consumer, bool) {
	c, ok := s.consumers[id]
	return c, ok
}

func (s *testSet) OutboxPaused() bool { return s.outboxPaused }

func (s *testSet) BackgroundPaused() bool { return s.backgroundPaused }

func (s *testSet) ScheduleResumeMicros() opt.Val[ids.EpochMicros] { return s.scheduleResumeMicros }

func (s *testSet) OfTenantType(typeID ids.TenantTypeID) []ids.ObjectID {
	var out []ids.ObjectID
	for _, id := range slices.Sorted(maps.Keys(s.consumers)) {
		if s.consumers[id].TenantType == typeID {
			out = append(out, id)
		}
	}
	return out
}

// add returns a copy of s with the Consumer c.
func (s *testSet) add(c Consumer) *testSet {
	n := &testSet{
		catalog: s.catalog, byStream: map[logentry.StreamID][]ids.ObjectID{},
		consumers: maps.Clone(s.consumers), outboxPaused: s.outboxPaused,
		backgroundPaused: s.backgroundPaused, scheduleResumeMicros: s.scheduleResumeMicros,
	}
	for k, v := range s.byStream {
		n.byStream[k] = slices.Clone(v)
	}
	if _, ok := n.byStream[c.Stream]; !ok {
		n.byStream[c.Stream] = nil
	}
	n.byStream[c.Stream] = append(n.byStream[c.Stream], c.ID)
	n.consumers[c.ID] = c
	return n
}

// consumerEnv is a streamEnv whose Streams have the Consumers of a testSet.
type consumerEnv struct {
	*streamEnv
	set   *testSet
	ready map[ids.ObjectID]int
}

func newConsumerEnv(set *testSet) *consumerEnv {
	return newConsumerEnvWithBudget(set, 0)
}

// newConsumerEnvWithBudget is newConsumerEnv with the memory budget
// schedBytes of the schedulers of the deliveries (MaxConsumerSchedBytes), or
// the default budget for 0. A test of the walking schedulers lowers it, so
// that fewer tenants take the schedulers over their budget.
func newConsumerEnvWithBudget(set *testSet, schedBytes int64) *consumerEnv {
	e := &consumerEnv{streamEnv: &streamEnv{j: newJournal(0), clk: &streamClock{now: t0}}, set: set, ready: map[ids.ObjectID]int{}}
	e.cs = newChunkStore(e.j)
	e.a = Start(Config{
		Journal: e.j, Clock: e.clk, ReadChunk: e.cs.read, ReadState: e.cs.readState,
		Consumers: opt.Some(ConsumersConfig{
			Source: func(context.Context, logentry.LSN) (ConsumerSet, error) { return e.set, nil },
			Ready: func(idList []ids.ObjectID) {
				for _, id := range idList {
					e.ready[id]++
				}
			},
			NextDue: func(commitrequest.NextDue) {},
		}),
		MaxConsumerSchedBytes: schedBytes,
		DeletableUpTo:         func() ids.EpochMicros { return ids.EpochMicrosOf(e.clk.Now()) },
	})
	return e
}

// consumersOf returns the ConsumersConfig of source, whose Ready and NextDue
// do nothing.
func consumersOf(source ConsumerSource) opt.Val[ConsumersConfig] {
	return opt.Some(ConsumersConfig{Source: source, Ready: func([]ids.ObjectID) {}, NextDue: func(commitrequest.NextDue) {}})
}

// stateKeys returns the number of the keys of the state of the Consumer c in
// the store, which its walks read walkWindow at a time.
func (e *consumerEnv) stateKeys(c Consumer) int {
	e.cs.mu.Lock()
	defer e.cs.mu.Unlock()
	e.cs.applyLocked()
	span := consumerkey.ConsumerStateGroupSpan(c.ID)
	lo, _ := slices.BinarySearch(e.cs.keys, string(span.Start))
	hi, _ := slices.BinarySearch(e.cs.keys, string(span.End))
	return hi - lo
}

// checkWalksCross fails the test unless the walks of the Consumer c read
// more than min keys of its state, and its scheduler is over its budget. A
// test that checks the walks over more than one window, or over more than
// the reads of one decision, calls it, so that a smaller test fails instead
// of passing without the walks that it checks.
func (e *consumerEnv) checkWalksCross(t *testing.T, c Consumer, min int) {
	t.Helper()
	if s := e.a.streams.cons.scheds[c.ID]; s == nil || !s.overflow {
		t.Fatalf("the scheduler of the Consumer %d is within its budget of %d bytes, want it over the budget", c.ID, e.a.streams.cons.maxBytes)
	}
	if n := e.stateKeys(c); n <= min {
		t.Fatalf("the Consumer %d has %d keys of its state, want more than %d", c.ID, n, min)
	}
}

// alter gives the Consumer c its new settings in a new catalog version, as
// ALTER CONSUMER does.
func (e *consumerEnv) alter(t *testing.T, c Consumer) {
	t.Helper()
	n := e.set.add(c)
	n.byStream[c.Stream] = slices.DeleteFunc(n.byStream[c.Stream], func(id ids.ObjectID) bool { return id == c.ID })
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
	ans, err := e.a.Commit(t.Context(), Request{Snapshot: e.j.last, Mutations: mutations, BaseCatalogVersion: ids.CatalogVersion(e.a.catalog), CatalogChange: opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(version))})})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("the change of the catalog = %+v, %v", ans, err)
	}
	e.a.Release(ans.Ticket)
	e.set = set
}

// commitOps commits the operations as one request, built with the last
// catalog.
func (e *consumerEnv) commitOps(t *testing.T, ops ...commitrequest.StreamOp) (Answer, error) {
	t.Helper()
	ans, err := e.a.Commit(t.Context(), Request{Snapshot: e.j.last, StreamOps: ops, BaseCatalogVersion: ids.CatalogVersion(e.a.catalog)})
	if err == nil && ans.Kind == Committed && ans.LSN != 0 {
		e.a.Release(ans.Ticket)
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
		ID: ids.ObjectID(id), Stream: stream, TenantType: testTenantType, Start: ConsumerStartLatest, MaxInflightPerTenant: 16, MaxInflight: 16, MaxDefer: 3, AckWaitMicros: 10_000_000, MaxDeliver: 5,
		RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 8_000_000,
		CompletedMaxAgeMicros: 24 * 3600 * 1_000_000, CompletedMaxSizeBytes: 64 << 20,
	}
}

// event returns an EMIT of an event of the tenant and the ordering key to
// the stream.
func (e *consumerEnv) event(stream logentry.StreamID, tenant, key string) commitrequest.StreamEmit {
	op := e.emit(stream, tenant, 10, commitrequest.StreamLimits{})
	op.Event.HasOrderingKey, op.Event.OrderingKey = key != "", logentry.NewEventText(key)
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
	r, err := streamkey.DecodeReceipt(d.Receipt)
	if err != nil {
		t.Fatal(err)
	}
	kind, name := commitrequest.ReceiptObjectConsumer, fmt.Sprintf("c%d", c.ID)
	switch {
	case c.Limits.IsSchedule:
		kind, name = commitrequest.ReceiptObjectSchedule, fmt.Sprintf("sch%d", c.ID)
	case c.Limits.IsQueue:
		kind, name = commitrequest.ReceiptObjectQueue, fmt.Sprintf("q%d", c.ID)
	}
	target := mustReceiptTarget(t, kind, "public", name)
	_, err = e.commitOps(t, commitrequest.ConsumerSettle{
		Stream: c.Stream, Consumer: c.ID, Tenant: d.Tenant, EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(),
		Action: action, Delay: delayWhen(hasDelay, delay), LatestMicros: latestMicros, Target: target,
	})
	return err
}

// consumerState is what the state holds of one Consumer: each key of its
// state, decoded.
type consumerState struct {
	meta    consumerkey.ConsumerShardMeta
	hasMeta bool
	tenants map[string]*tenantState
	ages    map[string]int64
	waits   map[string]int64
	owners  map[string]uint64
	// seeking holds the tenants whose SEEK goes on in later entries.
	seeking map[string]bool
}

// stateRef is a key of an event in process by state: its state, its time,
// and its sequence number, and the value of the key.
type stateRef struct {
	state consumerkey.ConsumerDeliveryState
	due   int64
	seq   uint64
	ref   consumerkey.ConsumerUnsettled
}

type tenantState struct {
	stats    consumerkey.ConsumerTenantStats
	hasStats bool
	// pending and inflight hold the events of both bands, and bandOf the
	// band of each.
	pending   map[[16]byte]consumerkey.ConsumerPending
	places    map[[16]byte]consumerkey.ConsumerQueuePos
	inflight  map[[16]byte]consumerkey.ConsumerInflight
	bandOf    map[[16]byte]consumerkey.ConsumerBand
	states    map[[16]byte]stateRef
	locks     [2]map[string][16]byte
	unsettled [2]map[uint64]consumerkey.ConsumerUnsettled
	byOrd     [2]map[string][16]byte
	dlq       map[[16]byte]consumerkey.ConsumerDeadLetter
	dlqByID   map[[16]byte]int64
	dlqAt     map[[16]byte]int64
	dlqByOrd  map[string]bool
	// held and outHeld are the positions that the DLQ and the band out of
	// the Stream hold, redrivePos the positions of the events that came
	// back from the DLQ while the Stream has them, and skips the events
	// that the last SEEK does not give.
	held       map[uint64]uint64
	outHeld    map[uint64]uint64
	redrivePos map[uint64]bool
	skips      map[[3]int64]bool
}

func (s *consumerState) tenant(part []byte) *tenantState {
	t, ok := s.tenants[string(part)]
	if !ok {
		t = &tenantState{
			pending: map[[16]byte]consumerkey.ConsumerPending{}, places: map[[16]byte]consumerkey.ConsumerQueuePos{}, inflight: map[[16]byte]consumerkey.ConsumerInflight{},
			bandOf: map[[16]byte]consumerkey.ConsumerBand{}, states: map[[16]byte]stateRef{},
			locks:     [2]map[string][16]byte{{}, {}},
			unsettled: [2]map[uint64]consumerkey.ConsumerUnsettled{{}, {}},
			byOrd:     [2]map[string][16]byte{{}, {}},
			dlq:       map[[16]byte]consumerkey.ConsumerDeadLetter{}, dlqByID: map[[16]byte]int64{}, dlqAt: map[[16]byte]int64{}, dlqByOrd: map[string]bool{},
			held: map[uint64]uint64{}, outHeld: map[uint64]uint64{}, redrivePos: map[uint64]bool{}, skips: map[[3]int64]bool{},
		}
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
	st := &consumerState{tenants: map[string]*tenantState{}, ages: map[string]int64{}, waits: map[string]int64{}, owners: map[string]uint64{}, seeking: map[string]bool{}}
	group := consumerkey.ConsumerStateGroupSpan(c.ID)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(chunks)) {
		key, v := []byte(k), chunks[k]
		if mins := streamkey.StreamShardMinPosSpan(c.Stream); mins.Contains(key) {
			_, pos, owner, err := streamkey.DecodeStreamShardMinPosKey(key)
			must(err)
			if id, ok := owner.Consumer(); ok && id == c.ID {
				st.owners[string(v)] = uint64(pos)
			}
			continue
		}
		if !group.Contains(key) {
			continue
		}
		_, tenant, rest, err := consumerkey.DecodeConsumerStatePrefix(key)
		must(err)
		part, err := streamkey.EncodeStreamTenantPart(tenant)
		must(err)
		mark := rest[0]
		var b consumerkey.ConsumerBand
		switch {
		case mark >= 0x02 && mark <= 0x07:
			b, mark = consumerkey.BandInStream, mark-0x02
		case mark >= 0x10 && mark <= 0x15:
			b, mark = consumerkey.BandOutOfStream, mark-0x10
		default:
			mark += 0x20
		}
		switch mark {
		case 0x20:
			st.meta, err = consumerkey.DecodeConsumerShardMeta(v)
			st.hasMeta = true
		case 0x21:
			ts := st.tenant(part)
			ts.stats, err = consumerkey.DecodeConsumerTenantStats(v)
			ts.hasStats = true
		case 0x00:
			_, _, kb, pos, id, derr := consumerkey.DecodeConsumerPendingKey(key)
			must(derr)
			ts := st.tenant(part)
			if _, dup := ts.bandOf[id]; dup || kb != b {
				t.Fatalf("consumer %d has an event that waits for a delivery twice", c.ID)
			}
			ts.places[id], ts.bandOf[id] = pos, b
			ts.pending[id], err = consumerkey.DecodeConsumerPending(v)
		case 0x01:
			_, _, _, id, derr := consumerkey.DecodeConsumerInflightKey(key)
			must(derr)
			ts := st.tenant(part)
			if _, dup := ts.bandOf[id]; dup {
				t.Fatalf("consumer %d has an event in process twice", c.ID)
			}
			ts.bandOf[id] = b
			ts.inflight[id], err = consumerkey.DecodeConsumerInflight(v)
		case 0x02:
			_, _, _, state, due, seq, derr := consumerkey.DecodeConsumerStateDueKey(key)
			must(derr)
			u, uerr := consumerkey.DecodeConsumerUnsettled(v)
			must(uerr)
			ts := st.tenant(part)
			if _, dup := ts.states[u.EventID]; dup {
				t.Fatalf("consumer %d has two keys by state of one event", c.ID)
			}
			ts.states[u.EventID] = stateRef{state: state, due: int64(due), seq: uint64(seq), ref: u}
		case 0x03:
			_, _, _, ok, derr := consumerkey.DecodeConsumerOrderingKey(key)
			must(derr)
			st.tenant(part).locks[b][ok] = [16]byte(v)
		case 0x04:
			_, _, _, seq, derr := consumerkey.DecodeConsumerUnsettledKey(key)
			must(derr)
			st.tenant(part).unsettled[b][uint64(seq)], err = consumerkey.DecodeConsumerUnsettled(v)
		case 0x05:
			_, _, _, ord, seq, derr := consumerkey.DecodeConsumerUnsettledByOrdKey(key)
			must(derr)
			st.tenant(part).byOrd[b][fmt.Sprintf("%s/%d", ord, seq)] = [16]byte(v)
		case 0x28:
			_, _, pos, derr := consumerkey.DecodeConsumerRedrivePosKey(key)
			must(derr)
			st.tenant(part).redrivePos[uint64(pos)] = true
		case 0x29:
			_, _, stamp, at, seq, derr := consumerkey.DecodeConsumerSeekSkipKey(key)
			must(derr)
			st.tenant(part).skips[[3]int64{int64(stamp), int64(at), int64(seq)}] = true
		case 0x2A:
			_, _, at, id, derr := consumerkey.DecodeConsumerDLQKey(key)
			must(derr)
			ts := st.tenant(part)
			ts.dlq[id], err = consumerkey.DecodeConsumerDeadLetter(v)
			ts.dlqAt[id] = int64(at)
		case 0x2B:
			_, _, id, derr := consumerkey.DecodeConsumerDLQByIDKey(key)
			must(derr)
			var at ids.EpochMicros
			at, err = consumerkey.DecodeConsumerTimeValue(v)
			st.tenant(part).dlqByID[id] = int64(at)
		case 0x2C:
			_, _, ord, at, id, derr := consumerkey.DecodeConsumerDLQByOrdKey(key)
			must(derr)
			st.tenant(part).dlqByOrd[fmt.Sprintf("%s/%d/%x", ord, at, id)] = true
		case 0x2D, 0x36:
			_, _, h, pos, derr := consumerkey.DecodeConsumerHeldPosKey(key)
			must(derr)
			held := st.tenant(part).held
			if h == consumerkey.HeldByOutOfStream {
				held = st.tenant(part).outHeld
			}
			held[uint64(pos)], err = consumerkey.DecodeConsumerHeldCount(v)
		case 0x37:
			_, at, ten, derr := consumerkey.DecodeConsumerDLQAgeKey(key)
			must(derr)
			tp, perr := streamkey.EncodeStreamTenantPart(ten)
			must(perr)
			st.ages[string(tp)] = int64(at)
		case 0x38:
			_, ten, derr := consumerkey.DecodeConsumerSeekKey(key)
			must(derr)
			tp, perr := streamkey.EncodeStreamTenantPart(ten)
			must(perr)
			st.seeking[string(tp)] = true
		case 0x39:
			_, at, ten, derr := consumerkey.DecodeConsumerWaitDueKey(key)
			must(derr)
			tp, perr := streamkey.EncodeStreamTenantPart(ten)
			must(perr)
			if _, dup := st.waits[string(tp)]; dup {
				t.Fatalf("consumer %d has two keys of the earliest waiting event of a tenant", c.ID)
			}
			st.waits[string(tp)] = int64(at)
		default:
			t.Fatalf("consumer %d has a key with the mark %#x", c.ID, rest[0])
		}
		must(err)
	}
	return st
}

// checkConsumer checks the rules of the state of the Consumer c: the counts
// of each tenant, of each band, and of the shard are the numbers of its
// keys; each event that is not settled has its keys by sequence number and
// by ordering key, and each event in process one key by state; no ordering
// key has two events in process, and each holds its ordering key in its
// band; the events in the DLQ and in the band out of the Stream hold their
// positions, and the events in the Stream that came back from the DLQ have
// the key of their position; an event that waits for a delivery and did
// not come back from the DLQ has its place by visible_at and seq; no place
// is after the last place of the tenant; and the keys of the oldest events
// of the DLQ, of the earliest waiting events, and of the lowest held
// positions name the tenants with a DLQ, with waiting events that are not
// fenced, or with a held position.
func (e *consumerEnv) checkConsumer(t *testing.T, c Consumer) *consumerState {
	t.Helper()
	st := e.readConsumer(t, c)
	var delivering, inProcess, dlqCount, dlqBytes, outBytes, redrivenBytes uint64
	for part, ts := range st.tenants {
		var stats consumerkey.ConsumerTenantStats
		if ts.hasStats {
			stats = ts.stats
		}
		empty := len(ts.pending)+len(ts.inflight)+len(ts.dlq) == 0
		if ts.hasStats == (empty && stats.SeekEpoch == 0) {
			t.Fatalf("consumer %d: a tenant with %d pending, %d in process, %d in the DLQ, and %d SEEKs has counts: %v", c.ID, len(ts.pending), len(ts.inflight), len(ts.dlq), stats.SeekEpoch, ts.hasStats)
		}
		if stats.SeekEpoch == 0 && (stats.SeekFloor != consumerkey.SeekFloorNone || stats.SeekBackfill.IsSome()) {
			t.Fatalf("consumer %d: a tenant with no SEEK has the place of a SEEK in its counts %+v", c.ID, stats)
		}
		if st.seeking[part] != stats.SeekBackfill.IsSome() || (!stats.SeekBackfill.IsSome() && len(ts.skips) > 0) {
			t.Fatalf("consumer %d: a tenant with the backfill of a SEEK %v has the key of the SEEK %v and %d events that it does not give", c.ID, stats.SeekBackfill.IsSome(), st.seeking[part], len(ts.skips))
		}
		var counts [2]consumerkey.ConsumerBandCounts
		var unsettled [2]map[uint64]consumerkey.ConsumerUnsettled
		var byOrd [2]map[string][16]byte
		for b := range 2 {
			unsettled[b], byOrd[b] = map[uint64]consumerkey.ConsumerUnsettled{}, map[string][16]byte{}
		}
		heldWant, outWant, redriveWant := map[uint64]uint64{}, map[uint64]uint64{}, map[uint64]bool{}
		var bytesOut, bytesRedriven uint64
		note := func(id [16]byte, b consumerkey.ConsumerBand, ev consumerkey.ConsumerEvent, place consumerkey.ConsumerQueuePos, redriven bool) {
			unsettled[b][uint64(ev.Seq)] = consumerkey.ConsumerUnsettled{EventID: id, Pos: ev.Pos, Place: place}
			if ev.OrderingKey.IsSome() {
				byOrd[b][fmt.Sprintf("%s/%d", tenantFreeKey(ev.OrderingKey), ev.Seq)] = id
			}
			switch {
			case b == consumerkey.BandOutOfStream:
				outWant[uint64(ev.Pos)]++
				bytesOut += uint64(ev.Size)
			case redriven && !c.IsQueue:
				redriveWant[uint64(ev.Pos)] = true
				bytesRedriven += uint64(ev.Size)
			}
			if place.Stamp > stats.LastQueuedStamp || (place.Stamp == stats.LastQueuedStamp && place.EnqueueSeq >= stats.NextEnqueueSeq) {
				t.Fatalf("consumer %d: an event has the place %+v, at or after the next place %d, %d: %+v %v", c.ID, place, stats.LastQueuedStamp, stats.NextEnqueueSeq, ts.stats, ts.hasStats)
			}
		}
		for id, p := range ts.pending {
			b, pos := ts.bandOf[id], ts.places[id]
			n := &counts[b]
			if n.PendingCount == 0 || pos.Stamp < n.OldestPendingStamp || (pos.Stamp == n.OldestPendingStamp && pos.QueuedAt < n.OldestPendingAt) {
				n.OldestPendingStamp = pos.Stamp
				n.OldestPendingAt = pos.QueuedAt
			}
			n.PendingCount++
			if !p.FromRedrive && (b != consumerkey.BandInStream || pos != consumerkey.VisibleQueuePos(p.Event)) {
				t.Fatalf("consumer %d: an event that waits for a delivery, not from the DLQ, has the place %+v in the band %d and visible_at %d", c.ID, pos, b, p.Event.VisibleAt)
			}
			note(id, b, p.Event, pos, p.FromRedrive)
		}
		keysHeld := map[string]bool{}
		waitAt, waits := int64(0), 0
		for id, f := range ts.inflight {
			b := ts.bandOf[id]
			counts[b].Add(f.State, 1)
			note(id, b, f.Event, f.Place, f.FromRedrive)
			var wantAckWait opt.Val[ids.DurationMicros]
			if f.Delivering() {
				wantAckWait = opt.Some(f.AckWaitMicros)
			}
			if ref, ok := ts.states[id]; !ok || ref.state != f.State || ids.EpochMicros(ref.due) != f.DueAt || ids.StreamSeq(ref.seq) != f.Event.Seq || ref.ref != (consumerkey.ConsumerUnsettled{EventID: id, Pos: f.Event.Pos, Place: f.Place, AckWaitMicros: wantAckWait}) {
				t.Fatalf("consumer %d: an event in process %+v has the key by state %+v", c.ID, f, ref)
			}
			if !f.Delivering() {
				if waits == 0 || f.DueAt < ids.EpochMicros(waitAt) {
					waitAt = int64(f.DueAt)
				}
				waits++
			}
			if f.Event.OrderingKey.IsSome() {
				orderingKey, _ := f.Event.OrderingKey.Get()
				if keysHeld[orderingKey] {
					t.Fatalf("consumer %d: two events of the ordering key %v are in process", c.ID, f.Event.OrderingKey)
				}
				keysHeld[orderingKey] = true
				if ts.locks[b][orderingKey] != id {
					t.Fatalf("consumer %d: an event in process does not hold its ordering key %v", c.ID, f.Event.OrderingKey)
				}
				counts[b].BlockedKeyCount++
			}
		}
		if len(ts.states) != len(ts.inflight) {
			t.Fatalf("consumer %d: a tenant has %d keys by state for %d events in process", c.ID, len(ts.states), len(ts.inflight))
		}
		if len(keysHeld) != len(ts.locks[0])+len(ts.locks[1]) {
			t.Fatalf("consumer %d: %d ordering keys are held by %d events in process", c.ID, len(ts.locks[0])+len(ts.locks[1]), len(keysHeld))
		}
		for b := range 2 {
			if !maps.Equal(unsettled[b], ts.unsettled[b]) || !maps.Equal(byOrd[b], ts.byOrd[b]) {
				t.Fatalf("consumer %d: the band %d has the events that are not settled %v and %v, and its keys say %v and %v", c.ID, b, unsettled[b], byOrd[b], ts.unsettled[b], ts.byOrd[b])
			}
		}
		if stats.InStream != counts[0] || stats.OutOfStream != counts[1] {
			t.Fatalf("consumer %d part %x: the counts %+v %+v of a tenant do not count its events %+v %+v", c.ID, part, stats.InStream, stats.OutOfStream, counts[0], counts[1])
		}
		tenant, err := streamkey.DecodeStreamTenantPart([]byte(part))
		if err != nil {
			t.Fatal(err)
		}
		_, fenced := e.a.TenantFence(tenant)
		if w, ok := st.waits[part]; ok != (waits > 0 && !fenced) || (ok && w != waitAt) || (waits > 0 && stats.WaitDueAt != ids.EpochMicros(waitAt)) {
			t.Fatalf("consumer %d: a tenant with %d waiting events, the earliest at %d, fenced %v, has the key of its earliest waiting event %d, %v, and the counts say %d", c.ID, waits, waitAt, fenced, w, ok, stats.WaitDueAt)
		}
		if limit := c.inflightCap(tenant); stats.InProcess() > limit {
			t.Fatalf("consumer %d: a tenant has %d events in process, more than %d", c.ID, stats.InProcess(), limit)
		}
		var bytesOf uint64
		oldestDLQ := int64(0)
		ordWant := map[string]bool{}
		for id, d := range ts.dlq {
			bytesOf += uint64(d.Event.Size)
			heldWant[uint64(d.Event.Pos)]++
			if ts.dlqByID[id] != ts.dlqAt[id] {
				t.Fatalf("consumer %d: an event of the DLQ has two times", c.ID)
			}
			if oldestDLQ == 0 || ts.dlqAt[id] < oldestDLQ {
				oldestDLQ = ts.dlqAt[id]
			}
			if d.Event.OrderingKey.IsSome() {
				ordWant[fmt.Sprintf("%s/%d/%x", tenantFreeKey(d.Event.OrderingKey), ts.dlqAt[id], id)] = true
			}
		}
		if stats.DLQBytes != bytesOf || !maps.Equal(heldWant, ts.held) || !maps.Equal(outWant, ts.outHeld) || !maps.Equal(redriveWant, ts.redrivePos) ||
			len(ts.dlqByID) != len(ts.dlq) || !maps.Equal(ordWant, ts.dlqByOrd) {
			t.Fatalf("consumer %d: the DLQ of a tenant has %d bytes, its events hold the positions %v, the events out of the Stream %v, and the redriven events in the Stream are at %v, and the state says %d bytes, %v, %v, and %v",
				c.ID, bytesOf, heldWant, outWant, redriveWant, stats.DLQBytes, ts.held, ts.outHeld, ts.redrivePos)
		}
		if stats.OutOfStreamBytes != bytesOut || stats.InStreamRedrivenBytes != bytesRedriven {
			t.Fatalf("consumer %d: a tenant has %d bytes out of the Stream and %d bytes in the Stream that came back from the DLQ, and its counts say %d and %d", c.ID, bytesOut, bytesRedriven, stats.OutOfStreamBytes, stats.InStreamRedrivenBytes)
		}
		if held := stats.HeldBytes(); len(ts.dlq) > 0 && st.hasMeta && held > st.meta.ConvergedPerTenantBytes {
			t.Fatalf("consumer %d: a tenant with events in the DLQ holds %d bytes, more than the bound %d of the shard", c.ID, held, st.meta.ConvergedPerTenantBytes)
		}
		if out := uint64(len(ts.outHeld)); stats.HeldCount != uint64(len(ts.dlq))+out {
			t.Fatalf("consumer %d: a tenant counts %d events that hold positions, and has %d in the DLQ and %d out of the Stream", c.ID, stats.HeldCount, len(ts.dlq), out)
		}
		if stats.OldestDLQAt != ids.EpochMicros(oldestDLQ) {
			t.Fatalf("consumer %d: the oldest event of the DLQ of a tenant is at %d, and the counts say %d", c.ID, oldestDLQ, stats.OldestDLQAt)
		}
		if at, ok := st.ages[part]; ok != (len(ts.dlq) > 0) || (ok && at != oldestDLQ) {
			t.Fatalf("consumer %d: the key of the oldest event of the DLQ of a tenant is %d, %v, want %d", c.ID, at, ok, oldestDLQ)
		}
		allHeld := maps.Clone(ts.held)
		maps.Copy(allHeld, ts.outHeld)
		if len(allHeld) > 0 {
			minPos := slices.Min(slices.Collect(maps.Keys(allHeld)))
			if uint64(stats.MinHeldPos) != minPos || st.owners[part] != minPos {
				t.Fatalf("consumer %d: the lowest held position of a tenant is %d, and the counts say %d and the owner key %d", c.ID, minPos, stats.MinHeldPos, st.owners[part])
			}
		} else if _, ok := st.owners[part]; ok {
			t.Fatalf("consumer %d: a tenant with no held position has an owner key", c.ID)
		}
		delivering += stats.Of(consumerkey.StateDelivering)
		inProcess += stats.InProcess()
		dlqCount += uint64(len(ts.dlq))
		dlqBytes += bytesOf
		outBytes += bytesOut
		redrivenBytes += bytesRedriven
	}
	for part := range st.ages {
		if ts, ok := st.tenants[part]; !ok || len(ts.dlq) == 0 {
			t.Fatalf("consumer %d: a tenant with no DLQ has a key of its oldest event of the DLQ", c.ID)
		}
	}
	for part := range st.waits {
		if _, ok := st.tenants[part]; !ok {
			t.Fatalf("consumer %d: a tenant with no state has a key of its earliest waiting event", c.ID)
		}
	}
	for part := range st.owners {
		if ts, ok := st.tenants[part]; !ok || len(ts.held)+len(ts.outHeld) == 0 {
			t.Fatalf("consumer %d: a tenant with no held position has an owner key", c.ID)
		}
	}
	for part := range st.seeking {
		if ts, ok := st.tenants[part]; !ok || !ts.stats.SeekBackfill.IsSome() {
			t.Fatalf("consumer %d: a tenant with no backfill of a SEEK has the key of a SEEK", c.ID)
		}
	}
	m := st.meta
	if st.hasMeta && (m.ShardDeliveringCount != delivering || m.ShardInProcessCount != inProcess || m.ShardDLQCount != dlqCount || m.ShardDLQBytes != dlqBytes || m.ShardOutOfStreamBytes != outBytes ||
		m.ShardInStreamRedrivenBytes != redrivenBytes) {
		t.Fatalf("consumer %d: the counts of the shard %+v do not count %d in delivery, %d in process, %d events of %d bytes in the DLQ, %d bytes out of the Stream, and %d bytes in the Stream that came back from the DLQ", c.ID, m, delivering, inProcess, dlqCount, dlqBytes, outBytes, redrivenBytes)
	}
	if delivering > e.a.streams.cons.maxShardInflight {
		t.Fatalf("consumer %d has %d events in delivery on the shard, more than %d", c.ID, delivering, e.a.streams.cons.maxShardInflight)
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
		var idleLen int
		if orig, ok := s.idle.Get(); ok {
			idleLen = len(orig.key)
		}
		want := int64(len(s.walk)+len(s.cursor)+idleLen+len(s.backfill)+len(s.dlqWalk)) + s.ring.Bytes()
		if s.overflow && (len(s.members) != 0 || s.ring.Len() != 0 || s.ring.Bytes() != 0) {
			t.Fatalf("consumer %d: walking scheduler still holds %d members and %d ring entries and %d ring bytes", id, len(s.members), s.ring.Len(), s.ring.Bytes())
		}
		inRing := 0
		for part, st := range s.members {
			want += sizeOfSchedTenant + int64(len(part)+len(st.skip))
			if st.inRing {
				inRing++
			}
		}
		if inRing != s.ring.Len() {
			t.Fatalf("consumer %d: %d members marked inRing, ring count = %d", id, inRing, s.ring.Len())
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
	seqOf    map[[16]byte]ids.StreamSeq
	count    map[[16]byte]uint64
	due      map[[16]byte]int64
	receipt  map[[16]byte]commitrequest.Delivery
	stale    []commitrequest.Delivery
}

func newModelConsumer() *modelConsumer {
	return &modelConsumer{state: map[[16]byte]string{}, tenantOf: map[[16]byte]string{}, keyOf: map[[16]byte]string{}, seqOf: map[[16]byte]ids.StreamSeq{}, count: map[[16]byte]uint64{}, due: map[[16]byte]int64{}, receipt: map[[16]byte]commitrequest.Delivery{}}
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
		var f consumerkey.ConsumerInflight
		var found bool
		for _, ts := range st.tenants {
			if f, found = ts.inflight[id]; found {
				break
			}
		}
		switch {
		case !found:
			m.state[id] = "dlq"
		case !f.Delivering():
			m.state[id] = "retry"
		case f.DueAt != ids.EpochMicros(m.due[id]):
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
			c.MaxInflightPerTenant, c.MaxInflight, c.MaxDeliver = 3, 3, 3
			e := newConsumerEnv(newTestSet().add(c))
			m := newModelConsumer()
			tenants := []string{"t0", "t1", "t2", "t3"}
			okeys := []string{"", "", "k1", "k2"}
			for step := range 400 {
				switch r := rnd.IntN(10); {
				case r < 3:
					op := e.event(1, tenants[rnd.IntN(len(tenants))], okeys[rnd.IntN(len(okeys))])
					ans := e.mustCommit(t, op)
					id := op.Event.EventID
					m.state[id], m.tenantOf[id], m.keyOf[id], m.seqOf[id] = "pending", op.Event.Tenant, op.Event.OrderingKey.Raw(), ans.Emits[0].Seq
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
						m.due[id] = int64(ids.DurationMicros(e.a.Stamp().Time().UnixMicro()) + d.AckWaitMicros)
					}
				case r < 8:
					var idList [][16]byte
					for id, s := range m.state {
						if s == "delivering" {
							idList = append(idList, id)
						}
					}
					slices.SortFunc(idList, func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) })
					if len(idList) == 0 {
						continue
					}
					id := idList[rnd.IntN(len(idList))]
					d := m.receipt[id]
					action := []commitrequest.SettleAction{commitrequest.SettleAck, commitrequest.SettleNak, commitrequest.SettleTerm, commitrequest.SettleExtend}[rnd.IntN(4)]
					err := e.settle(t, c, d, action, time.Duration(rnd.IntN(3))*time.Second, action == commitrequest.SettleNak)
					if err != nil {
						t.Fatalf("step %d: a settlement of an INFLIGHT delivery before expiry: %v", step, err)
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
						m.due[id] = int64(ids.DurationMicros(e.a.Stamp().Time().UnixMicro()) + c.AckWaitMicros)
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
	c.MaxInflightPerTenant, c.MaxInflight = 100, 100
	e := newConsumerEnv(newTestSet().add(c))
	sizes := map[string]int{"a": 9, "b": 4, "c": 2, "": 6}
	for _, tn := range slices.Sorted(maps.Keys(sizes)) {
		var ops []commitrequest.StreamOp
		for range sizes[tn] {
			ops = append(ops, e.event(1, tn, ""))
		}
		e.mustCommit(t, ops...)
	}
	got := map[string]int{}
	last := map[string]ids.StreamSeq{}
	for n := range 21 {
		ds := e.deliver(t, c, 1)
		if len(ds) != 1 {
			t.Fatalf("delivery %d gave %d events", n, len(ds))
		}
		d := ds[0]
		if d.Seq <= last[tenantID(d.Tenant)] {
			t.Fatalf("the tenant %q got seq %d after %d", tenantID(d.Tenant), d.Seq, last[tenantID(d.Tenant)])
		}
		last[tenantID(d.Tenant)] = d.Seq
		got[tenantID(d.Tenant)]++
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

// A redelivery is not held back by max_delivering_per_tenant: the event
// already counts among the events in process of its tenant.
func TestARedeliveryIsNotHeldBackByTheLimitsOfTheEventsInProcess(t *testing.T) {
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant, c.MaxInflight = 1, 1
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "a", ""), e.event(1, "a", ""))
	first := e.deliver(t, c, 5)
	if len(first) != 1 {
		t.Fatalf("the first deliveries are %d, want 1 at max_delivering_per_tenant 1", len(first))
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
		if lo != ids.DurationMicros(w.lo) || hi != ids.DurationMicros(w.hi) {
			t.Errorf("backoff after %d deliveries spans %d to %d, want %d to %d", w.n, lo, hi, w.lo, w.hi)
		}
	}
	if got := backoff(Consumer{RetryDelayMinMicros: 7, RetryDelayMaxMicros: 7}, 3, func(int64) int64 { return 99 }); got != 7 {
		t.Errorf("backoff with equal delays = %d, want 7", got)
	}
}

// An INFLIGHT receipt stays valid after ack_wait elapses until ConsumerExpire
// commits; once ConsumerExpire transitions it to retry waiting, the receipt is
// invalid and the event waits for backoff before redelivery. A delivery that
// reaches max_deliver moves to the DLQ, which holds its position.
func TestAnExpiredDeliveryWaitsForItsBackoffAndMaxDeliverMovesItToTheDLQ(t *testing.T) {
	c := testConsumer(10, 1)
	c.MaxDeliver = 2
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "a", ""), e.event(1, "b", ""))
	ds := e.deliver(t, c, 2)
	d := ds[0]
	e.clk.add(10 * time.Second)
	if err := e.settle(t, c, ds[1], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatalf("an ACK of an INFLIGHT delivery before expiry = %v, want nil", err)
	}
	expiredAt := e.clk.now.UnixMicro()
	if again := e.deliver(t, c, 1); len(again) != 0 {
		t.Fatalf("the deliveries at the deadline are %+v, want none before the backoff", again)
	}
	if err := e.settle(t, c, d, commitrequest.SettleAck, 0, false); !hasReason(err, reasons.ReceiptInvalid) {
		t.Fatalf("an ACK after expiry committed = %v, want RECEIPT_INVALID", err)
	}
	st := e.checkConsumer(t, c)
	var f consumerkey.ConsumerInflight
	for _, ts := range st.tenants {
		for _, x := range ts.inflight {
			f = x
		}
	}
	lo, hi := ids.DurationMicros(expiredAt)+c.RetryDelayMinMicros, ids.DurationMicros(expiredAt)+c.RetryDelayMinMicros+c.RetryDelayMinMicros/4
	if f.State != consumerkey.StateRetryWaiting || int64(f.DueAt) < int64(lo) || int64(f.DueAt) > int64(hi) || st.meta.ShardDeliveringCount != 0 || st.meta.ShardInProcessCount != 1 {
		t.Fatalf("after the deadline the event has the state %d due at %d, and the shard %+v, want waiting for a redelivery due from %d to %d", f.State, f.DueAt, st.meta, lo, hi)
	}
	e.clk.add(2 * time.Second)
	again := e.deliver(t, c, 1)
	if len(again) != 1 || again[0].DeliverCount != 2 {
		t.Fatalf("the deliveries after the backoff are %+v, want the event again", again)
	}
	e.clk.add(10 * time.Second)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	st = e.checkConsumer(t, c)
	if st.meta.ShardDLQCount != 1 || st.meta.ShardInProcessCount != 0 {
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
	e := newConsumerEnv(newTestSet().add(c))
	for _, tn := range []string{"a", "b"} {
		e.mustCommit(t, e.event(1, tn, "k"), e.event(1, tn, ""), e.event(1, tn, ""))
	}
	ds := e.deliver(t, c, 4)
	for _, d := range ds[:2] {
		if err := e.settle(t, c, d, commitrequest.SettleTerm, 0, false); err != nil {
			t.Fatal(err)
		}
	}
	before := e.checkConsumer(t, c)
	e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a")})
	after := e.checkConsumer(t, c)
	partA, _ := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "a"))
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
		if tenantID(d.Tenant) == "a" {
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
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "a", "k"), e.event(1, "a", ""), e.event(1, "a", ""))
	ds := e.deliver(t, c, 2)
	if err := e.settle(t, c, ds[1], commitrequest.SettleTerm, 0, false); err != nil {
		t.Fatal(err)
	}
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
	st := e.checkConsumer(t, c)
	if st.meta.DroppedUnconsumedCount != 2 || st.meta.ShardDLQCount != 1 || st.meta.ShardInProcessCount != 0 {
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
// dead_letter_max_bytes on the shard: an older or an excess event leaves it,
// from the oldest across the tenants, and the position of an event that the
// Stream no longer holds is deleted: an event of a Queue leaves the Queue
// when it moves to the DLQ. The answer of a ConsumerExpire gives the time at
// which the oldest event that stays becomes too old.
func TestTheLimitsOfTheDLQDeleteItsOldestEvents(t *testing.T) {
	c := testQueue(1, commitrequest.StreamLimits{})
	c.MaxDeliver, c.DeadLetterMaxAge, c.DeadLetterMaxSize = 1, opt.Some(ids.DurationMicros(time.Hour.Microseconds())), opt.Some[uint64](1<<20)
	e := newConsumerEnv(newTestSet().add(c))
	var ops []commitrequest.StreamOp
	for _, tn := range []string{"a", "b", "a", "b"} {
		ops = append(ops, e.queueEvent(c, tn))
	}
	e.mustCommit(t, ops...)
	var ds []commitrequest.Delivery
	var termed []time.Time
	for range 2 {
		got := e.deliver(t, c, 2)
		if len(got) != 2 {
			t.Fatalf("got %d deliveries, want 2", len(got))
		}
		for i, d := range got {
			if err := e.settle(t, c, d, commitrequest.SettleTerm, 0, false); err != nil {
				t.Fatal(err)
			}
			if i == 0 {
				termed = append(termed, e.a.Stamp().Time())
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
	ans, err := e.commitOps(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if err != nil || ans.Kind != Committed || ans.More {
		t.Fatalf("the ConsumerExpire = %+v, %v, want committed with no more work", ans, err)
	}
	if next := termed[1].Add(time.Hour).UnixMicro(); !ans.NextDue.DeleteDate.IsSome() || ans.NextDue.DeleteDate != opt.Some(ids.EpochMicros(next)) {
		t.Errorf("the ConsumerExpire left the deadline %v (%t), want %d: the age of the events that stay", ans.NextDue.DeleteDate, ans.NextDue.DeleteDate.IsSome(), next)
	}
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
	c.DeadLetterMaxSize = opt.Some[uint64](64)
	e.alter(t, c)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	st = e.checkConsumer(t, c)
	if st.meta.ShardDLQCount != 1 || st.meta.DLQDroppedCount != 3 {
		t.Fatalf("after a smaller dead_letter_max_bytes the counts are %+v, want 1 left", st.meta)
	}
}

// A Consumer that starts at the earliest event of a 'LIMITS' Stream takes
// the events from before it, delivers nothing until it took them all, and a
// backfill that a new leader runs again adds no event twice.
func TestTheBackfillOfALimitsConsumerAddsEachEventOnce(t *testing.T) {
	useSmallThresholds(t)
	e := newConsumerEnv(newTestSet())
	e.set.byStream[1] = nil
	n := commitrequest.MaxBackfilledEvents() + 300
	for i := 0; i < n; i += 500 {
		var ops []commitrequest.StreamOp
		for j := i; j < min(n, i+500); j++ {
			ops = append(ops, e.event(1, []string{"", "t1", "t2"}[j%3], ""))
		}
		e.mustCommit(t, ops...)
	}
	c := testConsumer(10, 1)
	c.Start, c.MaxInflightPerTenant, c.MaxInflight = ConsumerStartEarliest, 1000, 1000
	e.changeCatalog(t, e.set.add(c))
	if ds := e.deliver(t, c, 10); len(ds) != 0 {
		t.Fatalf("the Consumer delivered %d events before its backfill", len(ds))
	}
	ans, err := e.commitOps(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	if err != nil || !ans.More {
		t.Fatalf("the first step of the backfill = %+v, %v, want more", ans, err)
	}
	// A new leader on the same state runs the backfill from the start.
	e.a = Start(Config{Journal: e.j, Clock: e.clk, ReadChunk: e.cs.read, ReadState: e.cs.readState, Floor: e.j.last, CatalogVersion: e.set.catalog, LeaderTime: opt.Some(ids.StampOf(e.clk.now)),
		Consumers:     consumersOf(func(context.Context, logentry.LSN) (ConsumerSet, error) { return e.set, nil }),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(e.clk.Now()) }})
	e.mustCommit(t, e.event(1, "t1", ""))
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
			c.MaxInflightPerTenant, c.MaxInflight = 100, 100
			e := newConsumerEnv(newTestSet().add(c))
			var ops []commitrequest.StreamOp
			for range n {
				ops = append(ops, e.event(1, "a", "k"))
			}
			e.commitMany(t, ops)
			if first := e.deliver(t, c, 1); len(first) != 1 || tenantID(first[0].Tenant) != "a" {
				t.Fatalf("the first delivery is %+v, want one of the tenant a", first)
			}
			b := e.event(1, "b", "")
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
	e := newConsumerEnv(newTestSet().add(c))
	var ops []commitrequest.StreamOp
	for i := range 100 {
		for range 50 {
			ops = append(ops, e.event(1, fmt.Sprintf("t%02d", i), "k"))
		}
	}
	e.commitMany(t, ops)
	if first := e.deliverAll(t, c, 5, commitrequest.MaxDeliveredEvents); len(first) != 100 {
		t.Fatalf("the first deliveries are %d, want one for each tenant", len(first))
	}
	ops = nil
	for i := range 100 {
		ops = append(ops, e.event(1, fmt.Sprintf("t%02d", i), "k"))
	}
	// The event of z comes in an entry after theirs, so z joins the ring
	// after the held tenants.
	e.commitMany(t, ops)
	z := e.event(1, "z", "")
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
	c.MaxInflightPerTenant, c.MaxInflight = 100, 100
	e := newConsumerEnv(newTestSet().add(c))
	var ops []commitrequest.StreamOp
	for range maxScan + 500 {
		ops = append(ops, e.event(1, "a", "k"))
	}
	k2 := e.event(1, "a", "k2")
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
	early := at(e.event(1, "a", ""), e.clk.now.Add(time.Second).UnixMicro(), 9)
	e.mustCommit(t, early)
	e.clk.add(2 * time.Second)
	e.mustCommit(t, commitrequest.StreamPromote{Stream: 1})
	if got := e.deliver(t, c, 1); len(got) != 1 || got[0].EventID != early.Event.EventID {
		t.Fatalf("after an event became visible, the delivery is %+v, want it", got)
	}
	e.checkConsumer(t, c)
}

// A Consumer delivers 10,000 events of one shard at most at a time, also
// with no tenant. At the limit, a NAK with no delay makes room for one
// delivery, which takes the event of the NAK again first, by its place, and
// an ACK makes room for one more event.
func TestAConsumerDeliversTenThousandEventsOfAShardAtMost(t *testing.T) {
	c := testConsumer(10, 1)
	c.TenantType = ids.NoTenantType
	c.AckWaitMicros, c.MaxInflight = ids.DurationMicros(time.Hour.Microseconds()), 2*MaxShardInflight
	e := newConsumerEnv(newTestSet().add(c))
	var ops []commitrequest.StreamOp
	for range MaxShardInflight + 500 {
		ops = append(ops, e.event(1, "", ""))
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

// The limit of the shard counts the events in delivery alone: a NAK makes
// room for one delivery, and the due redelivery of its event waits for a
// turn with the other tenants, as a first delivery does. The tenant with the
// due redelivery comes in turn also when the ring has more tenants with
// waiting events than a decision visits. The test lowers the shard limit
// and the visits of a decision: the order of the ring and the visits are the
// same at any size.
func TestADueRedeliveryAtTheShardInflightLimitWaitsForItsTurn(t *testing.T) {
	const shardCap, visits, waiting = 40, 8, 30
	c := testConsumer(10, 1)
	c.AckWaitMicros, c.MaxInflight, c.MaxInflightPerTenant = ids.DurationMicros(time.Hour.Microseconds()), 2*shardCap, 2*shardCap
	e := newConsumerEnv(newTestSet().add(c))
	e.a.streams.cons.maxShardInflight = shardCap
	e.a.streams.cons.maxVisits = visits
	var ops []commitrequest.StreamOp
	for range shardCap {
		ops = append(ops, e.event(1, "g", ""))
	}
	e.commitMany(t, ops)
	all := e.deliverAll(t, c, shardCap/visits+1, commitrequest.MaxDeliveredEvents)
	if len(all) != shardCap {
		t.Fatalf("delivered %d events, want %d", len(all), shardCap)
	}
	ops = nil
	for i := range waiting {
		ops = append(ops, e.event(1, fmt.Sprintf("a-%05d", i), ""))
	}
	e.commitMany(t, ops)
	if s := e.a.streams.cons.scheds[c.ID]; s.overflow || s.ring.Len() != waiting {
		t.Fatalf("scheduler overflow=%v ring=%d, want ring mode with %d waiting tenants", s.overflow, s.ring.Len(), waiting)
	}
	if err := e.settle(t, c, all[0], commitrequest.SettleNak, 0, true); err != nil {
		t.Fatal(err)
	}
	redelivered := false
	for round := 0; round <= waiting && !redelivered; round++ {
		ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: commitrequest.MaxDeliveredEvents})
		if err != nil || len(ans.Deliveries) != 1 || ans.More {
			t.Fatalf("round %d: delivery at shard limit = %+v, %v, want one delivery and More=false", round, ans, err)
		}
		d := ans.Deliveries[0]
		redelivered = d.EventID == all[0].EventID && d.DeliverCount == 2
		if st := e.checkConsumer(t, c); st.meta.ShardDeliveringCount != shardCap {
			t.Fatalf("round %d: %d events in delivery, want %d", round, st.meta.ShardDeliveringCount, shardCap)
		}
		if err := e.settle(t, c, d, commitrequest.SettleAck, 0, false); err != nil {
			t.Fatal(err)
		}
	}
	if !redelivered {
		t.Fatalf("the due redelivery did not come in %d turns", waiting+1)
	}
}

// Within a tenant, due redeliveries and unlocked pending events compete in
// (visible_at, seq) order: an older pending event whose ordering key was freed
// goes before a due redelivery of a newer event, and several due redeliveries
// of the same tenant go by (visible_at, seq) rather than by due_at.
func TestARedeliveryFollowsVisibleOrderWithPendingAndOtherDueRedeliveries(t *testing.T) {
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c))
	a, b, cc := e.event(1, "x", "k1"), e.event(1, "x", "k1"), e.event(1, "x", "k2")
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
	d1, d2 := e.event(1, "x", "k3"), e.event(1, "x", "k4")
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

// The ring of a scheduler keeps its members in increasing order of their
// tenant parts and collects them in cyclic order from any turn position across splits,
// borrows, and merges.
func TestTheRingTreeOrdersAndWrapsTheTenants(t *testing.T) {
	rnd := rand.New(rand.NewPCG(11, 29))
	var tree ring.Tree[*schedTenant]
	held := map[string]*schedTenant{}
	all := make([]string, 300)
	for i := range all {
		all[i] = fmt.Sprintf("part-%03d", i)
	}
	check := func(turn string, limit int) {
		t.Helper()
		keys := slices.Sorted(maps.Keys(held))
		if tree.Len() != len(keys) {
			t.Fatalf("ring count = %d, want %d", tree.Len(), len(keys))
		}
		if (tree.Len() == 0) != (tree.Bytes() == 0) {
			t.Fatalf("ring count = %d with %d bytes of nodes", tree.Len(), tree.Bytes())
		}
		idx, _ := slices.BinarySearch(keys, turn)
		var want []string
		for j := idx; j < len(keys) && len(want) < limit; j++ {
			want = append(want, keys[j])
		}
		for j := 0; j < idx && len(want) < limit; j++ {
			want = append(want, keys[j])
		}
		got := tree.CollectFrom(turn, limit)
		gotParts := make([]string, len(got))
		for i, st := range got {
			gotParts[i] = st.part
		}
		if !slices.Equal(gotParts, want) {
			t.Fatalf("CollectFrom(%q, %d) = %v, want %v", turn, limit, gotParts, want)
		}
	}
	for range 1500 {
		part := all[rnd.IntN(len(all))]
		if st, ok := held[part]; ok && rnd.IntN(2) == 0 {
			if !tree.Remove(st.part) {
				t.Fatalf("Remove(%q) found no member", st.part)
			}
			delete(held, part)
		} else if !ok {
			st := &schedTenant{part: part}
			if !tree.Insert(st) {
				t.Fatalf("Insert(%q) found a member with its part", part)
			}
			held[part] = st
		}
		check(all[rnd.IntN(len(all))], 1+rnd.IntN(40))
		check("", len(held)+5)
	}
	for _, part := range slices.Sorted(maps.Keys(held)) {
		if !tree.Remove(part) {
			t.Fatalf("Remove(%q) found no member", part)
		}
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
	stamp       ids.Stamp
	visibleAt   int64
	seq         ids.StreamSeq
	status      refEventStatus
	deliveries  uint64
	dueAt       int64
	pendingKey  []byte
	receipt     commitrequest.Delivery
}

// schedRefModel is a reference model of the delivery scheduler of one
// Consumer on one shard.
type schedRefModel struct {
	events []*refEvent
	byID   map[[16]byte]*refEvent
	// The tenants that wait since the last delivery of a tenant u are the
	// other tenants that could deliver at that delivery, could deliver at
	// each check since, and had no delivery since. checks counts the checks
	// (pruneWaiting), deliverableSince holds the first check of each tenant
	// that could deliver at every check since then, and lastDelivery the
	// check and the number of the last delivery of each tenant.
	checks           int
	deliveries       int
	deliverableSince map[string]int
	lastDelivery     map[string]refDelivery
	shardCap         uint64
	maxTenantCapSeen uint64
	// reached counts each kind of transition and of check that the run
	// reached (runSchedulerModel checks that it reached each one).
	reached map[string]int
}

type refDelivery struct {
	check, n int
}

func newSchedRefModel(shardCap, initialTenantCap uint64) *schedRefModel {
	return &schedRefModel{
		byID:             map[[16]byte]*refEvent{},
		deliverableSince: map[string]int{},
		lastDelivery:     map[string]refDelivery{},
		reached:          map[string]int{},
		shardCap:         shardCap,
		maxTenantCapSeen: initialTenantCap,
	}
}

func (m *schedRefModel) addEmit(t *testing.T, consumerID uint64, now int64, op commitrequest.StreamEmit, em commitrequest.AssignedEmit) {
	t.Helper()
	tn := keyspace.NoTenant()
	if op.Event.HasTenant {
		tn = keyspace.ForTenant(testTenantType, op.Event.Tenant)
	}
	visAt := em.VisibleAt.UnixMicro()
	pkey, err := consumerkey.ConsumerPendingKey(ids.ObjectID(consumerID), tn, consumerkey.BandInStream, consumerkey.ConsumerQueuePos{Stamp: ids.Stamp(visAt), QueuedAt: ids.EpochMicros(visAt), EnqueueSeq: consumerkey.EnqueueSeq(em.Seq)}, op.Event.EventID)
	if err != nil {
		t.Fatal(err)
	}
	status := refPending
	if visAt > now {
		status = refScheduled
	}
	m.reached["emit "+map[refEventStatus]string{refPending: "visible", refScheduled: "scheduled"}[status]]++
	ev := &refEvent{
		id:          op.Event.EventID,
		tenant:      op.Event.Tenant,
		hasTenant:   op.Event.HasTenant,
		orderingKey: op.Event.OrderingKey.Raw(),
		hasKey:      op.Event.HasOrderingKey,
		stamp:       ids.Stamp(visAt),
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
			m.reached["promotion"]++
		}
	}
}

// syncPromoted updates ev.pendingKey for events whose StreamByVisibleAtKey was
// written by entries after fromLSN so promoted events carry their promotion
// entry's stamp rather than their visible_at.
func (m *schedRefModel) syncPromoted(t *testing.T, e *consumerEnv, c Consumer, fromLSN logentry.LSN) {
	t.Helper()
	for lsn := fromLSN + 1; lsn <= e.j.last; lsn++ {
		entry := e.j.entry(t, lsn)
		for _, mu := range entry.Mutations {
			p, ok := mu.(logentry.TablePut)
			if !ok {
				continue
			}
			_, tn, stamp, visAt, seq, err := streamkey.DecodeStreamByVisibleAtKey(p.Key)
			if err != nil {
				continue
			}
			for _, ev := range m.events {
				if ev.seq == seq {
					pkey, perr := consumerkey.ConsumerPendingKey(c.ID, tn, consumerkey.BandInStream, consumerkey.ConsumerQueuePos{Stamp: stamp, QueuedAt: visAt, EnqueueSeq: consumerkey.EnqueueSeq(seq)}, ev.id)
					if perr != nil {
						t.Fatal(perr)
					}
					ev.stamp = stamp
					ev.pendingKey = pkey
					break
				}
			}
		}
	}
}

func (m *schedRefModel) truncateTenant(tn string) {
	hasTn := tn != ""
	for _, ev := range m.events {
		if ev.hasTenant == hasTn && ev.tenant == tn && ev.status != refDone {
			ev.status = refDone
			m.reached["truncation of an event"]++
		}
	}
	delete(m.lastDelivery, tn)
	delete(m.deliverableSince, tn)
}

// pruneWaiting removes each tenant that has no event it may deliver at now
// from the tenants that wait, and returns the snapshot of the model at now.
func (m *schedRefModel) pruneWaiting(t *testing.T, step int, c Consumer, now int64) (picks map[string]*refEvent) {
	t.Helper()
	picks, _ = m.snapshot(t, step, c, now)
	m.checks++
	for tn := range m.deliverableSince {
		if picks[tn] == nil {
			delete(m.deliverableSince, tn)
		}
	}
	for tn := range picks {
		if _, in := m.deliverableSince[tn]; !in {
			m.deliverableSince[tn] = m.checks
		}
	}
	return picks
}

// firstWaiting returns the first tenant in the order of the names that
// waits since the last delivery of the tenant u.
func (m *schedRefModel) firstWaiting(u string) (first string, found bool) {
	last, ok := m.lastDelivery[u]
	if !ok {
		return "", false
	}
	for tn, since := range m.deliverableSince {
		if tn == u || since > last.check {
			continue
		}
		if d, ok := m.lastDelivery[tn]; ok && d.n > last.n {
			continue
		}
		if !found || tn < first {
			first, found = tn, true
		}
	}
	return first, found
}

func (m *schedRefModel) hasExpiredDelivering(now int64) bool {
	for _, ev := range m.events {
		if ev.status == refDelivering && ev.dueAt <= now {
			return true
		}
	}
	return false
}

// expireAt takes into the model the deliveries that an expiry at now ended:
// those that passed their deadline and are not in stillExpired. Each moves
// to the DLQ at max_deliver, and else waits for a redelivery after the
// backoff of its deliveries, which the state gives with its jitter.
func (m *schedRefModel) expireAt(t *testing.T, e *consumerEnv, c Consumer, monoNow, stampNow int64, stillExpired []*timer) {
	t.Helper()
	rem := map[[16]byte]bool{}
	for _, x := range stillExpired {
		rem[x.id] = true
	}
	for _, ev := range m.events {
		if ev.status != refDelivering || ev.dueAt > monoNow || rem[ev.id] {
			continue
		}
		if ev.deliveries >= c.MaxDeliver {
			ev.status = refDLQ
			m.reached["expiry to the DLQ"]++
			continue
		}
		ev.status = refRetry
		m.reached["expiry to a redelivery"]++
		ev.dueAt = m.readDue(t, e, c, ev, stampNow)
	}
}

// readDue returns the time at which the redelivery of ev, which waits for
// it after the backoff of its deliveries from now, is due, and checks that
// it is within the backoff.
func (m *schedRefModel) readDue(t *testing.T, e *consumerEnv, c Consumer, ev *refEvent, now int64) int64 {
	t.Helper()
	lo := backoff(c, ev.deliveries, func(int64) int64 { return 0 })
	hi := backoff(c, ev.deliveries, func(n int64) int64 { return n - 1 })
	tn := keyspace.NoTenant()
	if ev.hasTenant {
		tn = keyspace.ForTenant(testTenantType, ev.tenant)
	}
	ikey, err := consumerkey.ConsumerInflightKey(c.ID, tn, ev.id)
	if err != nil {
		t.Fatal(err)
	}
	v, _, err := e.cs.read(t.Context(), ikey, e.j.last)
	raw, _ := v.Get()
	if err != nil || len(raw) == 0 {
		t.Fatalf("read inflight %x after a backoff = %d bytes, %v", ev.id, len(raw), err)
	}
	inf, err := consumerkey.DecodeConsumerInflight(raw)
	if err != nil {
		t.Fatal(err)
	}
	if inf.State != consumerkey.StateRetryWaiting || int64(inf.DueAt) < now+int64(lo) || int64(inf.DueAt) > now+int64(hi) {
		t.Fatalf("the backoff of %x is due at %d in the state %d, want waiting for a redelivery in [%d, %d]", ev.id, inf.DueAt, inf.State, ids.DurationMicros(now)+lo, ids.DurationMicros(now)+hi)
	}
	return int64(inf.DueAt)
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
		if ev.status == refDelivering {
			shardInflight++
		}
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
		t.Fatalf("step %d: shard has %d events in delivery, limit is %d", step, shardInflight, m.shardCap)
	}
	for tn, n := range tenantInflight {
		if n > m.maxTenantCapSeen {
			t.Fatalf("step %d: tenant %q has %d events in process, max limit seen is %d", step, tn, n, m.maxTenantCapSeen)
		}
	}
	if shardInflight >= m.shardCap {
		m.reached["shard at its limit"]++
		return map[string]*refEvent{}, locks
	}
	{
		for _, ev := range m.events {
			if ev.status != refPending {
				continue
			}
			if tenantInflight[ev.tenant] >= c.MaxInflight {
				m.reached["tenant at its limit"]++
				continue
			}
			if ev.hasKey && locks[ev.tenant][ev.orderingKey] {
				m.reached["ordering key held"]++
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
	if a.stamp != b.stamp {
		return a.stamp < b.stamp
	}
	if a.visibleAt != b.visibleAt {
		return a.visibleAt < b.visibleAt
	}
	if a.seq != b.seq {
		return a.seq < b.seq
	}
	return bytes.Compare(a.id[:], b.id[:]) < 0
}

// verifyAndApplyDeliveries checks the deliveries ds of one decision at now
// against the model, in their order, and applies each to the model.
func (m *schedRefModel) verifyAndApplyDeliveries(t *testing.T, step int, c Consumer, monoNow, stampNow int64, ds []commitrequest.Delivery) {
	t.Helper()
	if len(ds) == 0 {
		return
	}
	picks := m.pruneWaiting(t, step, c, stampNow)
	for _, d := range ds {
		picks = m.verifyAndApplyDelivery(t, step, c, monoNow, stampNow, d, picks)
	}
}

// verifyAndApplyDelivery checks the delivery d at stampNow against picks, the
// snapshot of the model after pruneWaiting at stampNow, applies d to the
// model, and returns the snapshot after it.
func (m *schedRefModel) verifyAndApplyDelivery(t *testing.T, step int, c Consumer, monoNow, stampNow int64, d commitrequest.Delivery, picks map[string]*refEvent) map[string]*refEvent {
	t.Helper()
	u := tenantID(d.Tenant)
	want := picks[u]
	if want == nil {
		t.Fatalf("step %d: delivered event %x for tenant %q, which had no deliverable event in the model", step, d.EventID, u)
	}
	if starved, found := m.firstWaiting(u); found {
		t.Fatalf("step %d: round-robin fairness broken: tenant %q received a second delivery before continuously deliverable tenant %q", step, u, starved)
	}
	if d.EventID != want.id {
		t.Fatalf("step %d: tenant %q delivered event %x (seq=%d count=%d), want %x (seq=%d status=%d)", step, u, d.EventID, d.Seq, d.DeliverCount, want.id, want.seq, want.status)
	}
	if d.DeliverCount != want.deliveries+1 {
		t.Fatalf("step %d: event %x has deliver_count %d, want %d", step, d.EventID, d.DeliverCount, want.deliveries+1)
	}
	{
		var shardInflight, tenantInflight uint64
		for _, ev := range m.events {
			if ev.status == refDelivering {
				shardInflight++
			}
			if (ev.status == refDelivering || ev.status == refRetry) && ev.tenant == u {
				tenantInflight++
			}
		}
		if shardInflight >= m.shardCap || (want.status == refPending && tenantInflight >= c.MaxInflight) {
			t.Fatalf("step %d: delivery of %x violated caps (shard=%d/%d tenant=%d/%d)", step, d.EventID, shardInflight, m.shardCap, tenantInflight, c.MaxInflight)
		}
	}
	m.reached[map[refEventStatus]string{refPending: "first delivery", refRetry: "redelivery"}[want.status]]++
	m.deliveries++
	m.lastDelivery[u] = refDelivery{check: m.checks, n: m.deliveries}
	want.status = refDelivering
	want.deliveries = d.DeliverCount
	want.dueAt = int64(ids.DurationMicros(monoNow) + d.AckWaitMicros)
	want.receipt = d
	return m.pruneWaiting(t, step, c, stampNow)
}

// verifyNoDeliverableNow checks invariant (I1) when a decision answers More=false.
func (m *schedRefModel) verifyNoDeliverableNow(t *testing.T, step int, c Consumer, monoNow, stampNow int64) {
	t.Helper()
	if m.hasExpiredDelivering(monoNow) {
		t.Fatalf("step %d: decision answered More=false while an in-flight delivery had expired at %d", step, monoNow)
	}
	m.reached["decision with no more to deliver"]++
	picks, _ := m.snapshot(t, step, c, stampNow)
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
	now := e.a.clock.peekNow().Time().UnixMicro()
	_, locks := m.snapshot(t, step, c, now)
	checkCursor := func(tn keyspace.Tenant, skip []byte) {
		if len(skip) == 0 {
			return
		}
		m.reached["scan cursor inside a tenant"]++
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
		tn, err := streamkey.DecodeStreamTenantPart([]byte(part))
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
	seed uint64
	// schedBytes is the budget of the schedulers, or the default for 0.
	schedBytes   int64
	bgTenants    int
	heldBurst    int
	steps        int
	shardCap     uint64
	visitCap     int
	wantOverflow bool
}

func runSchedulerModel(t *testing.T, cfg schedModelConfig) (reached map[string]int) {
	t.Helper()
	rnd := rand.New(rand.NewPCG(cfg.seed, 99))
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant, c.MaxInflight = 3, 3
	c.MaxDeliver = 3
	c.AckWaitMicros = 6_000_000
	c.RetryDelayMinMicros = 1_000_000
	c.RetryDelayMaxMicros = 4_000_000
	e := newConsumerEnvWithBudget(newTestSet().add(c), cfg.schedBytes)
	shardCap := uint64(MaxShardInflight)
	if cfg.shardCap > 0 {
		shardCap = cfg.shardCap
		e.a.streams.cons.maxShardInflight = shardCap
	}
	if cfg.visitCap > 0 {
		e.a.streams.cons.maxVisits = cfg.visitCap
	}
	m := newSchedRefModel(shardCap, c.MaxInflight)

	commitEmits := func(emits []commitrequest.StreamEmit) {
		m.promoteAt(e.a.clock.peekNow().Time().UnixMicro())
		for len(emits) > 0 {
			before := e.j.last
			n := min(len(emits), 500)
			ops := make([]commitrequest.StreamOp, n)
			for i := range n {
				ops[i] = emits[i]
			}
			ans := e.mustCommit(t, ops...)
			for i := range n {
				m.addEmit(t, uint64(c.ID), ans.CommitStamp.Time().UnixMicro(), emits[i], ans.Emits[i])
			}
			m.syncPromoted(t, e, c, before)
			emits = emits[n:]
		}
	}

	if cfg.bgTenants > 0 {
		bg := make([]commitrequest.StreamEmit, cfg.bgTenants)
		for i := range bg {
			bg[i] = e.event(1, fmt.Sprintf("bg-%04d", i), "")
		}
		commitEmits(bg)
	}
	if cfg.heldBurst > 0 {
		burst := make([]commitrequest.StreamEmit, cfg.heldBurst)
		for i := range burst {
			burst[i] = e.event(1, "t-a", "k1")
		}
		commitEmits(burst)
	}

	s := e.a.streams.cons.scheds[c.ID]
	if cfg.wantOverflow {
		e.checkWalksCross(t, c, walkWindow)
	}
	if !cfg.wantOverflow && s != nil && s.overflow {
		t.Fatalf("seed %d: scheduler entered walking mode under normal budget", cfg.seed)
	}

	hot := []string{"t-0", "t-a", "t-b", "t-c", "t-d", "t-e"}
	okeys := []string{"", "k1", "k2", "k3"}
	batches := []int{1, 2, 4, 16, 128, commitrequest.MaxDeliveredEvents}

	stepDeliver := func(step, limit, maxDecisions int) {
		for range maxDecisions {
			cur := e.a.streams.cons.scheds[c.ID]
			wasLoaded := cur != nil && cur.loaded
			before := e.j.last
			peek := e.a.clock.peekNow().Time().UnixMicro()
			ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: limit})
			if err != nil || ans.Kind != Committed {
				t.Fatalf("step %d: ConsumerDeliver = %+v, %v", step, ans, err)
			}
			commitNow := peek
			if ans.LSN != 0 {
				commitNow = ans.CommitStamp.Time().UnixMicro()
			}
			m.promoteAt(commitNow)
			m.syncPromoted(t, e, c, before)
			monoNow := e.clk.now.UnixMicro()
			hadExpired := wasLoaded && m.hasExpiredDelivering(monoNow)
			switch {
			case !wasLoaded:
				m.reached["loader step"]++
				if len(ans.Deliveries) != 0 || !ans.More {
					t.Fatalf("step %d: loader step = %+v, want 0 deliveries and More=true", step, ans)
				}
			case hadExpired:
				m.reached["expiry step"]++
				if len(ans.Deliveries) != 0 || !ans.More {
					t.Fatalf("step %d: expiry step = %+v, want 0 deliveries and More=true", step, ans)
				}
				m.expireAt(t, e, c, monoNow, commitNow, e.a.streams.cons.scheds[c.ID].expired)
			default:
				m.verifyAndApplyDeliveries(t, step, c, monoNow, commitNow, ans.Deliveries)
				if !ans.More {
					m.verifyNoDeliverableNow(t, step, c, monoNow, commitNow)
					return
				}
			}
		}
		t.Fatalf("step %d: ConsumerDeliver did not reach More=false in %d decisions", step, maxDecisions)
	}

	oneDeliverSteps := func(step, limit, count int) {
		for range count {
			cur := e.a.streams.cons.scheds[c.ID]
			wasLoaded := cur != nil && cur.loaded
			before := e.j.last
			peek := e.a.clock.peekNow().Time().UnixMicro()
			ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: limit})
			if err != nil || ans.Kind != Committed {
				t.Fatalf("step %d: ConsumerDeliver = %+v, %v", step, ans, err)
			}
			commitNow := peek
			if ans.LSN != 0 {
				commitNow = ans.CommitStamp.Time().UnixMicro()
			}
			m.promoteAt(commitNow)
			m.syncPromoted(t, e, c, before)
			monoNow := e.clk.now.UnixMicro()
			hadExpired := wasLoaded && m.hasExpiredDelivering(monoNow)
			switch {
			case !wasLoaded:
				m.reached["loader step"]++
				if len(ans.Deliveries) != 0 || !ans.More {
					t.Fatalf("step %d: loader step = %+v", step, ans)
				}
			case hadExpired:
				m.reached["expiry step"]++
				if len(ans.Deliveries) != 0 || !ans.More {
					t.Fatalf("step %d: expiry step = %+v", step, ans)
				}
				m.expireAt(t, e, c, monoNow, commitNow, e.a.streams.cons.scheds[c.ID].expired)
			default:
				m.verifyAndApplyDeliveries(t, step, c, monoNow, commitNow, ans.Deliveries)
				if !ans.More {
					m.verifyNoDeliverableNow(t, step, c, monoNow, commitNow)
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
				op := e.event(1, tn, okeys[rnd.IntN(len(okeys))])
				if rnd.IntN(4) == 0 {
					after := int64(250_000 * (1 + rnd.IntN(8)))
					op.Schedule = commitrequest.Schedule{
						Kind:         commitrequest.ScheduleAt,
						AtMicros:     ids.EpochMicros(now + after),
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
			before := e.j.last
			err := e.settle(t, c, ev.receipt, action, delay, hasDelay)
			if err != nil {
				t.Fatalf("step %d: settle of INFLIGHT delivery %x = %v", step, ev.id, err)
			}
			m.syncPromoted(t, e, c, before)
			if ev.dueAt <= now {
				m.reached["settlement of an expired delivery"]++
			}
			switch {
			case action == commitrequest.SettleAck:
				ev.status = refDone
				m.reached["ACK"]++
			case action == commitrequest.SettleTerm:
				ev.status = refDLQ
				m.reached["TERM"]++
			case action == commitrequest.SettleNak && ev.deliveries >= c.MaxDeliver:
				ev.status = refDLQ
				m.reached["NAK at max_deliver"]++
			case action == commitrequest.SettleNak && hasDelay:
				ev.status = refRetry
				ev.dueAt = e.a.Stamp().Time().UnixMicro() + delay.Microseconds()
				m.reached[map[bool]string{true: "NAK with no delay", false: "NAK with a delay"}[delay == 0]]++
			case action == commitrequest.SettleNak:
				ev.status = refRetry
				m.reached["NAK with backoff"]++
				ev.dueAt = m.readDue(t, e, c, ev, e.a.Stamp().Time().UnixMicro())
			}
		case r == 11 || r == 12:
			e.clk.add(time.Duration(500*(1+rnd.IntN(7))) * time.Millisecond)
			if rnd.IntN(2) == 0 {
				before := e.j.last
				e.run(t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
				commitNow := e.a.clock.peekNow().Time().UnixMicro()
				m.promoteAt(commitNow)
				m.syncPromoted(t, e, c, before)
				m.expireAt(t, e, c, e.clk.now.UnixMicro(), commitNow, nil)
				m.reached["ConsumerExpire"]++
			}
			m.reached["clock advance"]++
		case r == 13:
			tn := hot[rnd.IntN(len(hot))]
			now := e.a.clock.peekNow().Time().UnixMicro()
			m.promoteAt(now)
			before := e.j.last
			e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, Tenant: tenantOfParts(tn != "", testTenantType, tn)})
			m.syncPromoted(t, e, c, before)
			m.truncateTenant(tn)
			m.reached["TRUNCATE"]++
			ten := tenantOf(tn != "", testTenantType, tn)
			skey, err := consumerkey.ConsumerTenantStatsKey(c.ID, ten)
			if err != nil {
				t.Fatal(err)
			}
			if e.a.streams.cache.HasPoint(skey) {
				t.Fatalf("step %d: after truncate of %q, streamCache still holds statsKey", step, tn)
			}
		default:
			limit := 1 + uint64(rnd.IntN(5))
			c.MaxInflightPerTenant, c.MaxInflight = limit, limit
			m.maxTenantCapSeen = max(m.maxTenantCapSeen, c.MaxInflight)
			e.alter(t, c)
			m.reached["ALTER of max_delivering_per_tenant"]++
		}
		m.pruneWaiting(t, step, c, e.a.clock.peekNow().Time().UnixMicro())
		checkSchedulerBudget(t, &e.a.streams.cons)
		m.verifyScanCursors(t, step, e, c)
		if step == cfg.steps/2 {
			for _, ev := range m.events {
				if ev.status == refDelivering && ev.dueAt <= e.a.clock.peekNow().Time().UnixMicro() {
					before := e.j.last
					e.run(t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
					commitNow := e.a.clock.peekNow().Time().UnixMicro()
					m.promoteAt(commitNow)
					m.syncPromoted(t, e, c, before)
					m.expireAt(t, e, c, e.clk.now.UnixMicro(), commitNow, nil)
					break
				}
			}
			stepDeliver(step, commitrequest.MaxDeliveredEvents, 200)
			cCheck := c
			cCheck.MaxInflightPerTenant, cCheck.MaxInflight = m.maxTenantCapSeen, m.maxTenantCapSeen
			e.checkConsumer(t, cCheck)
		}
	}
	e.clk.add(5 * time.Second)
	now := e.clk.now.UnixMicro()
	m.promoteAt(now)
	e.run(t, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID})
	m.expireAt(t, e, c, now, e.a.clock.peekNow().Time().UnixMicro(), nil)
	stepDeliver(cfg.steps, commitrequest.MaxDeliveredEvents, 400)
	cCheck := c
	cCheck.MaxInflightPerTenant, cCheck.MaxInflight = m.maxTenantCapSeen, m.maxTenantCapSeen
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
	return m.reached
}

// Random sequences of immediate and scheduled EMITs, deliveries, ACK, NAK,
// TERM, TRUNCATE, ALTER max_delivering_per_tenant, and clock advances under the
// normal scheduler budget and at the shard in-process limit obey invariants
// (I1), (I2), and (I3), round-robin fairness (diff <= 1), (visible_at, seq)
// delivery order across pending events and due redeliveries, and both caps.
func TestTheSchedulerModelInvariantsHold(t *testing.T) {
	reached := map[string]int{}
	for _, tc := range []schedModelConfig{
		{seed: 1, bgTenants: 8, steps: 260},
		{seed: 2, bgTenants: 8, steps: 260},
		{seed: 3, bgTenants: 24, steps: 260, shardCap: 8, visitCap: 4},
		{seed: 4, bgTenants: 28, steps: 260, shardCap: 10, visitCap: 5},
	} {
		t.Run(fmt.Sprint(tc.seed), func(t *testing.T) {
			addReached(reached, runSchedulerModel(t, tc))
		})
	}
	checkReached(t, reached, 4)
}

// schedModelKinds are the kinds of transition and of check that the runs of
// one test of the scheduler model reach together (schedRefModel.reached).
var schedModelKinds = []string{
	"emit visible", "emit scheduled", "promotion", "loader step",
	"first delivery", "redelivery", "decision with no more to deliver",
	"ACK", "TERM", "NAK at max_deliver", "NAK with no delay", "NAK with a delay", "NAK with backoff",
	"settlement of an expired delivery", "clock advance", "ConsumerExpire", "expiry step",
	"expiry to a redelivery", "expiry to the DLQ", "TRUNCATE", "truncation of an event",
	"ALTER of max_delivering_per_tenant", "shard at its limit", "tenant at its limit",
	"ordering key held", "scan cursor inside a tenant",
}

// addReached adds the counts of a run of the model to to, and counts the
// run under the key "".
func addReached(to, from map[string]int) {
	for k, n := range from {
		to[k] += n
	}
	to[""]++
}

// checkReached fails the test unless its runs reached each of
// schedModelKinds, so that a smaller run fails instead of passing without a
// transition that the model checks. It checks only when all the runs of the
// test ran, runs of them: -run can choose some.
func checkReached(t *testing.T, reached map[string]int, runs int) {
	t.Helper()
	if t.Failed() || reached[""] != runs {
		return
	}
	delete(reached, "")
	for _, k := range schedModelKinds {
		if reached[k] == 0 {
			t.Errorf("the runs of the model did not reach %q (reached %v)", k, reached)
		}
	}
	for k := range reached {
		if !slices.Contains(schedModelKinds, k) {
			t.Errorf("the model reached %q, which is not one of schedModelKinds", k)
		}
	}
}

// dlqItems returns the items of the events ds in the DLQ of the Consumer c,
// as the state holds them. Each event is of the tenant of ds[0].
func (e *consumerEnv) dlqItems(t *testing.T, c Consumer, ds ...commitrequest.Delivery) []commitrequest.DeadLetter {
	t.Helper()
	part, err := streamkey.EncodeStreamTenantPart(tenantOf(ds[0].Tenant.HasTenant(), uint64(ds[0].Tenant.TypeID()), tenantID(ds[0].Tenant)))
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
		out = append(out, commitrequest.DeadLetter{DeadLetteredAt: ids.EpochMicros(at), EventID: d.EventID})
	}
	return out
}

// redriveOf returns the REDRIVE of the events ds from the DLQ of c.
func (e *consumerEnv) redriveOf(t *testing.T, c Consumer, ds ...commitrequest.Delivery) commitrequest.ConsumerRedrive {
	t.Helper()
	return commitrequest.ConsumerRedrive{Stream: c.Stream, Consumer: c.ID, Tenant: ds[0].Tenant, Items: e.dlqItems(t, c, ds...)}
}

// deleteOf returns the deletion of the events ds from the DLQ of c.
func (e *consumerEnv) deleteOf(t *testing.T, c Consumer, ds ...commitrequest.Delivery) commitrequest.ConsumerDeleteDLQ {
	t.Helper()
	return commitrequest.ConsumerDeleteDLQ{Stream: c.Stream, Consumer: c.ID, Tenant: ds[0].Tenant, Items: e.dlqItems(t, c, ds...)}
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
	if s := e.cs.streams[stream]; s != nil {
		return maps.Clone(s.deleted)
	}
	return nil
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
		e := newConsumerEnv(newTestSet().add(c))
		tick := func() {
			if !stopped {
				e.clk.add(time.Second)
			}
		}
		first := []commitrequest.StreamOp{e.event(1, "a", ""), e.event(1, "a", ""), e.event(1, "a", "")}
		e.mustCommit(t, first...)
		ds := e.deliver(t, c, 3)
		if len(ds) != 3 {
			t.Fatalf("got %d deliveries, want 3", len(ds))
		}
		tick()
		e.settleAll(t, c, commitrequest.SettleTerm, ds...)
		tick()
		later := []commitrequest.StreamEmit{e.event(1, "a", ""), e.event(1, "a", "")}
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
	c.AckWaitMicros = ids.DurationMicros((2 * time.Hour).Microseconds())
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "a", "k"), e.event(1, "a", ""))
	ds := e.deliver(t, c, 2)
	e.settleAll(t, c, commitrequest.SettleTerm, ds...)
	e.mustCommit(t, e.redriveOf(t, c, ds...))
	e.checkConsumer(t, c)
	inflight := e.deliver(t, c, 1)
	if len(inflight) != 1 || inflight[0].EventID != ds[0].EventID {
		t.Fatalf("the delivery after the REDRIVE = %+v, want the first event", inflight)
	}
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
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

// A deletion from a DLQ deletes the position of an event only when nothing
// else holds it: the Stream, or the DLQ of another Consumer.
func TestADeletionFromTheDLQDeletesThePositionsThatNothingHolds(t *testing.T) {
	c1, c2 := testConsumer(10, 1), testConsumer(11, 1)
	c1.MaxDeliver, c2.MaxDeliver = 1, 1
	e := newConsumerEnv(newTestSet().add(c1).add(c2))
	e.mustCommit(t, e.event(1, "a", ""), e.event(1, "a", ""), e.event(1, "a", ""))
	byConsumer := map[uint64][]commitrequest.Delivery{}
	for _, c := range []Consumer{c1, c2} {
		ds := e.deliver(t, c, 3)
		e.settleAll(t, c, commitrequest.SettleTerm, ds...)
		byConsumer[uint64(c.ID)] = ds
	}
	d1, d2 := byConsumer[uint64(c1.ID)], byConsumer[uint64(c2.ID)]
	e.mustCommit(t, e.deleteOf(t, c1, d1[0], d1[1]))
	if deleted := e.deletedPositions(1); len(deleted) != 0 {
		t.Fatalf("a deletion of events that the Stream holds deleted the positions %v", deleted)
	}
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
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
// DLQ, as dead_letter_max_bytes does after a TERM, is not in the DLQ for a
// REDRIVE or a deletion after it, which skip it.
func TestARedriveSkipsAnEventThatTheRequestRemovedFromTheDLQ(t *testing.T) {
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "a", ""), e.event(1, "a", ""))
	ds := e.deliver(t, c, 2)
	e.settleAll(t, c, commitrequest.SettleTerm, ds[0])
	c.DeadLetterMaxSize = opt.Some(e.checkConsumer(t, c).meta.ShardDLQBytes)
	e.alter(t, c)
	r, err := streamkey.DecodeReceipt(ds[1].Receipt)
	if err != nil {
		t.Fatal(err)
	}
	term := commitrequest.ConsumerSettle{Stream: 1, Consumer: c.ID, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a"), EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(), Action: commitrequest.SettleTerm}
	e.mustCommit(t, term, e.redriveOf(t, c, ds[0]), e.deleteOf(t, c, ds[0]))
	st := e.checkConsumer(t, c)
	if st.meta.ShardDLQCount != 1 || st.meta.DLQDroppedCount != 1 || st.meta.RedrivenCount != 0 {
		t.Fatalf("the counts are %+v, want the event of the TERM in the DLQ and the older one dropped", st.meta)
	}
}

// An event that comes back from the DLQ while the Stream has it waits in the
// band in the Stream, where the Stream holds its position: no key of a held
// position. When the Stream deletes it, it moves to the band out of the
// Stream, which holds its position. TRUNCATE STREAM deletes the state of the
// tenant with the key of its lowest held position.
func TestTruncateDeletesTheHoldOfARedrivenEvent(t *testing.T) {
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "a", ""))
	ds := e.deliver(t, c, 1)
	e.settleAll(t, c, commitrequest.SettleTerm, ds...)
	e.mustCommit(t, e.redriveOf(t, c, ds...))
	part, _ := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "a"))
	if st := e.checkConsumer(t, c); len(st.owners) != 0 || st.meta.ShardDLQCount != 0 || len(st.tenants[string(part)].redrivePos) != 1 {
		t.Fatalf("after the REDRIVE the state has %d owner keys and the counts %+v, want no owner key, an empty DLQ, and the key of the redriven position", len(st.owners), st.meta)
	}
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
	st := e.checkConsumer(t, c)
	if ts := st.tenants[string(part)]; len(st.owners) != 1 || ts.stats.OutOfStream.PendingCount != 1 || len(ts.redrivePos) != 0 || st.meta.ShardOutOfStreamBytes == 0 {
		t.Fatalf("after the Stream deleted the event the state has %d owner keys and the counts %+v %+v, want the event out of the Stream", len(st.owners), st.meta, ts.stats)
	}
	e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a")})
	if st := e.checkConsumer(t, c); len(st.tenants) != 0 || len(st.owners) != 0 || st.meta.ShardOutOfStreamBytes != 0 {
		t.Fatalf("after the TRUNCATE the state has %d tenants and %d owner keys, and the counts %+v, want none", len(st.tenants), len(st.owners), st.meta)
	}
}

// A REDRIVE keeps the last reason of a NAK or a TERM: a later NAK with no
// reason leaves it, as for an event that never left the queue.
func TestARedriveKeepsTheLastError(t *testing.T) {
	c := testConsumer(10, 1)
	c.MaxDeliver = 1
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "a", ""))
	ds := e.deliver(t, c, 1)
	r, err := streamkey.DecodeReceipt(ds[0].Receipt)
	if err != nil {
		t.Fatal(err)
	}
	e.mustCommit(t, commitrequest.ConsumerSettle{Stream: 1, Consumer: c.ID, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a"), EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(),
		Action: commitrequest.SettleTerm, Reason: opt.Some("boom")})
	lastError := func() (bool, string) {
		part, _ := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "a"))
		for _, d := range e.readConsumer(t, c).tenants[string(part)].dlq {
			lastError, _ := d.LastError.Get()
			return d.LastError.IsSome(), lastError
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

// seekOf returns the SEEK of the Consumer c for the tenant to the place to,
// with the time at or the sequence number seq of its place.
func seekOf(c Consumer, tenant string, to commitrequest.SeekTo, at int64, seq ids.StreamSeq) commitrequest.ConsumerSeek {
	return commitrequest.ConsumerSeek{Stream: c.Stream, Consumer: c.ID, Tenant: tenantOfParts(tenant != "", testTenantType, tenant), To: to, TimeMicros: ids.EpochMicros(at), Seq: seq}
}

// backfillAll runs the backfills of the Consumer c until they end.
func (e *consumerEnv) backfillAll(t *testing.T, c Consumer) {
	t.Helper()
	e.run(t, commitrequest.ConsumerBackfill{Stream: c.Stream, Consumer: c.ID})
}

// idList returns the event IDs of the deliveries ds, in their order.
func idList(ds []commitrequest.Delivery) [][16]byte {
	out := make([][16]byte, len(ds))
	for i, d := range ds {
		out[i] = d.EventID
	}
	return out
}

// emitIDs returns the event IDs of the EMITs ops, in their order.
func emitIDs(ops ...commitrequest.StreamOp) [][16]byte {
	var out [][16]byte
	for _, op := range ops {
		out = append(out, op.(commitrequest.StreamEmit).Event.EventID)
	}
	return out
}

// A SEEK of a tenant makes the receipts of its deliveries invalid at once,
// also for an EXTEND, and its events leave the events in process. The
// receipts of the other tenants stay valid. TO EARLIEST gives the tenant
// every event that the Stream keeps again, in the order of visible_at and
// seq, also the events that its deliveries settled before.
func TestASeekMakesTheReceiptsOfItsTenantInvalid(t *testing.T) {
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c))
	var a []commitrequest.StreamOp
	for range 4 {
		a = append(a, e.event(1, "a", ""))
	}
	b := e.event(1, "b", "")
	e.mustCommit(t, append(slices.Clone(a), b)...)
	ds := e.deliver(t, c, 5)
	if len(ds) != 5 {
		t.Fatalf("got %d deliveries, want 5", len(ds))
	}
	byTenant := map[string][]commitrequest.Delivery{}
	for _, d := range ds {
		byTenant[tenantID(d.Tenant)] = append(byTenant[tenantID(d.Tenant)], d)
	}
	e.settleAll(t, c, commitrequest.SettleAck, byTenant["a"][0])
	e.settleAll(t, c, commitrequest.SettleNak, byTenant["a"][1])
	e.mustCommit(t, seekOf(c, "a", commitrequest.SeekEarliest, 0, 0))
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	st := e.checkConsumer(t, c)
	if st.meta.ShardInProcessCount != 1 {
		t.Fatalf("after the SEEK the shard has %d events in process, want the event of b", st.meta.ShardInProcessCount)
	}
	for _, d := range byTenant["a"][2:] {
		for _, action := range []commitrequest.SettleAction{commitrequest.SettleAck, commitrequest.SettleNak, commitrequest.SettleTerm, commitrequest.SettleExtend} {
			if err := e.settle(t, c, d, action, 0, action == commitrequest.SettleNak); !hasReason(err, reasons.ReceiptInvalid) {
				t.Fatalf("a settlement %d of a receipt from before the SEEK = %v, want RECEIPT_INVALID", action, err)
			}
		}
	}
	e.settleAll(t, c, commitrequest.SettleExtend, byTenant["b"]...)
	got := e.deliver(t, c, 10)
	if want := emitIDs(a...); !slices.Equal(idList(got), want) {
		t.Fatalf("after the SEEK the deliveries are %x, want every event of a in order %x", idList(got), want)
	}
	e.settleAll(t, c, commitrequest.SettleAck, byTenant["b"]...)
	e.settleAll(t, c, commitrequest.SettleAck, got...)
	if st := e.checkConsumer(t, c); st.meta.ShardInProcessCount != 0 || len(e.deliver(t, c, 10)) != 0 {
		t.Fatalf("after the ACKs the counts are %+v, want nothing in process and nothing to deliver", st.meta)
	}
}

// An extension fails with VALUE_OUT_OF_RANGE when its time plus the ack_wait
// of the delivery is after LatestMicros, the end of the range of TIMESTAMP,
// and leaves the delivery as it was. An extension up to LatestMicros moves
// the deadline there.
func TestAnExtensionPastTheEndOfTimestampFails(t *testing.T) {
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "a", ""))
	d := e.deliver(t, c, 1)[0]
	r, err := streamkey.DecodeReceipt(d.Receipt)
	if err != nil {
		t.Fatal(err)
	}
	extend := func(latest int64) error {
		_, err := e.commitOps(t, commitrequest.ConsumerSettle{
			Stream: c.Stream, Consumer: c.ID, Tenant: d.Tenant, EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(),
			Action: commitrequest.SettleExtend, LatestMicros: ids.EpochMicros(latest),
		})
		return err
	}
	part, err := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "a"))
	if err != nil {
		t.Fatal(err)
	}
	inflight := func() consumerkey.ConsumerInflight {
		t.Helper()
		return e.checkConsumer(t, c).tenants[string(part)].inflight[r.EventID]
	}
	before := inflight()
	edge := ids.DurationMicros(e.a.Stamp().Next().Time().UnixMicro()) + c.AckWaitMicros
	if err := extend(int64(edge - 1)); !hasReason(err, reasons.ValueOutOfRange) {
		t.Fatalf("an extension past the end of TIMESTAMP = %v, want VALUE_OUT_OF_RANGE", err)
	}
	if after := inflight(); !reflect.DeepEqual(after, before) {
		t.Fatalf("after the extension that failed, the delivery is %+v, want %+v", after, before)
	}
	// The rejected request may consume a stamp before failing; recompute the
	// exact inclusive boundary for the next commit attempt.
	edge = ids.DurationMicros(e.a.Stamp().Next().Time().UnixMicro()) + c.AckWaitMicros
	if err := extend(int64(edge)); err != nil {
		t.Fatalf("an extension up to the end of TIMESTAMP = %v", err)
	}
	if got := inflight().DueAt; int64(got) != int64(edge) {
		t.Errorf("after the extension up to the end of TIMESTAMP, the deadline is %d, want %d", got, edge)
	}
}

// TO LATEST skips the visible events, in the order of the operations of a
// request: an EMIT before the SEEK is skipped, and an EMIT after it is
// delivered.
func TestASeekToLatestSkipsTheVisibleEvents(t *testing.T) {
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "a", ""), e.event(1, "a", ""))
	before, after := e.event(1, "a", ""), e.event(1, "a", "")
	e.mustCommit(t, before, seekOf(c, "a", commitrequest.SeekLatest, 0, 0), after)
	if got := e.deliver(t, c, 10); !slices.Equal(idList(got), emitIDs(after)) {
		t.Fatalf("the deliveries after the SEEK are %x, want the EMIT after it alone", idList(got))
	}
	e.checkConsumer(t, c)
}

// TO TIMESTAMP gives again the events whose visible_at is at the time or
// after it, and TO SEQ the events whose sequence number is the number or
// more, at the exact bound too. A place after the visible events skips the
// events before it that become visible later, also a scheduled event that
// was emitted before the SEEK, and takes the events after it.
func TestASeekToATimeOrASequenceNumberTakesTheEventsFromIt(t *testing.T) {
	for _, bySeq := range []bool{false, true} {
		c := testConsumer(10, 1)
		e := newConsumerEnv(newTestSet().add(c))
		var evs []commitrequest.StreamOp
		var as []Answer
		for range 4 {
			ev := e.event(1, "a", "")
			evs = append(evs, ev)
			as = append(as, e.mustCommit(t, ev))
			e.clk.add(time.Second)
		}
		place := func(i int) commitrequest.ConsumerSeek {
			if bySeq {
				return seekOf(c, "a", commitrequest.SeekSeq, 0, as[i].Emits[0].Seq)
			}
			return seekOf(c, "a", commitrequest.SeekTime, as[i].Emits[0].VisibleAt.UnixMicro(), 0)
		}
		e.mustCommit(t, place(2))
		if got := e.deliver(t, c, 10); !slices.Equal(idList(got), emitIDs(evs[2:]...)) {
			t.Fatalf("bySeq %v: after a SEEK to the third event the deliveries are %x, want the last two", bySeq, idList(got))
		}
		// A place ahead of every event: a scheduled event emitted before it
		// and the event after it are below it, and the next ones are not.
		sched := after(e.event(1, "a", ""), 2*time.Second, 1)
		e.mustCommit(t, sched)
		ahead := seekOf(c, "a", commitrequest.SeekTime, e.clk.now.Add(3*time.Second).UnixMicro(), 0)
		if bySeq {
			ahead = seekOf(c, "a", commitrequest.SeekSeq, 0, as[3].Emits[0].Seq+3)
		}
		e.mustCommit(t, ahead)
		skipped := e.event(1, "a", "")
		e.mustCommit(t, skipped)
		e.clk.add(3 * time.Second)
		taken := e.event(1, "a", "")
		e.mustCommit(t, taken)
		if got := e.deliver(t, c, 10); !slices.Equal(idList(got), emitIDs(taken)) {
			t.Fatalf("bySeq %v: after a SEEK ahead of the events the deliveries are %x, want the event at the place alone", bySeq, idList(got))
		}
		e.checkConsumer(t, c)
	}
}

// A SEEK does not change the DLQ: an event in it is not given again, and
// stays there with its position. An event that a deletion removed from the
// DLQ is given again when the Stream keeps it. The events that came back
// from the DLQ while the Stream has them are forgotten with the keys of
// their positions, and the SEEK gives them again as the Stream has them.
func TestASeekKeepsTheDLQAndForgetsTheRedrivenEvents(t *testing.T) {
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c))
	var evs []commitrequest.StreamOp
	for range 4 {
		evs = append(evs, e.event(1, "a", ""))
	}
	e.mustCommit(t, evs...)
	ds := e.deliver(t, c, 4)
	e.settleAll(t, c, commitrequest.SettleTerm, ds...)
	e.mustCommit(t, e.redriveOf(t, c, ds[0]), e.deleteOf(t, c, ds[1]))
	redelivered := e.deliver(t, c, 1)
	if len(redelivered) != 1 || redelivered[0].RedriveCount != 1 {
		t.Fatalf("the delivery after the REDRIVE = %+v, want the redriven event", redelivered)
	}
	st := e.checkConsumer(t, c)
	part, _ := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "a"))
	if ts := st.tenants[string(part)]; ts.stats.HeldCount != 2 || len(ts.redrivePos) != 1 {
		t.Fatalf("before the SEEK the counts are %+v, want the 2 events of the DLQ held, and the key of the redriven position", ts.stats)
	}
	e.mustCommit(t, seekOf(c, "a", commitrequest.SeekEarliest, 0, 0))
	st = e.checkConsumer(t, c)
	ts := st.tenants[string(part)]
	if ts.stats.HeldCount != 2 || len(ts.redrivePos) != 0 || uint64(ts.stats.MinHeldPos) != ds[2].Pos || st.owners[string(part)] != ds[2].Pos {
		t.Fatalf("after the SEEK the counts are %+v and the owner key %d, want the 2 events of the DLQ from %d", ts.stats, st.owners[string(part)], ds[2].Pos)
	}
	if err := e.settle(t, c, redelivered[0], commitrequest.SettleAck, 0, false); !hasReason(err, reasons.ReceiptInvalid) {
		t.Fatalf("the ACK of the redriven event after the SEEK = %v, want RECEIPT_INVALID", err)
	}
	got := e.deliver(t, c, 10)
	if want := emitIDs(evs[0], evs[1]); !slices.Equal(idList(got), want) {
		t.Fatalf("after the SEEK the deliveries are %x, want the redriven and the deleted events %x", idList(got), want)
	}
	if got[0].RedriveCount != 0 || got[0].DeliverCount != 1 {
		t.Fatalf("the event given again by the SEEK has %d redrives and %d deliveries, want 0 and 1", got[0].RedriveCount, got[0].DeliverCount)
	}
	if deleted := e.deletedPositions(1); len(deleted) != 0 {
		t.Fatalf("the SEEK deleted the positions %v of events that the Stream keeps", deleted)
	}
}

// A redriven event whose Stream deleted it is out of the Stream: it holds
// its position, and a SEEK keeps it with its state and the receipt of its
// delivery, while the SEEK gives the events that the Stream keeps. Its ACK
// then deletes its position.
func TestASeekKeepsAnEventOutOfTheStreamWithItsReceipt(t *testing.T) {
	c := testConsumer(10, 1)
	c.AckWaitMicros = ids.DurationMicros(2 * time.Hour.Microseconds())
	e := newConsumerEnv(newTestSet().add(c))
	first := e.event(1, "a", "k")
	e.mustCommit(t, first)
	ds := e.deliver(t, c, 1)
	e.settleAll(t, c, commitrequest.SettleTerm, ds...)
	e.mustCommit(t, e.redriveOf(t, c, ds...))
	re := e.deliver(t, c, 1)
	if len(re) != 1 || re[0].RedriveCount != 1 {
		t.Fatalf("the delivery after the REDRIVE = %+v, want the redriven event", re)
	}
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
	later := e.event(1, "a", "k")
	e.mustCommit(t, later)
	if lowest, ok := e.lowestLivePos(t, 1); !ok || lowest != ds[0].Pos {
		t.Fatalf("before the SEEK the lowest live position is %d, %v, want the redriven event at %d", lowest, ok, ds[0].Pos)
	}
	e.mustCommit(t, seekOf(c, "a", commitrequest.SeekEarliest, 0, 0))
	part, _ := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "a"))
	st := e.checkConsumer(t, c)
	if ts := st.tenants[string(part)]; len(st.owners) != 1 || ts.stats.OutOfStream.DeliveringCount != 1 || ts.stats.OutOfStream.BlockedKeyCount != 1 {
		t.Fatalf("after the SEEK the Consumer has %d owner keys and the counts %+v, want the event out of the Stream in delivery with its ordering key", len(st.owners), ts.stats)
	}
	if got := e.deliver(t, c, 10); len(got) != 0 {
		t.Fatalf("after the SEEK the deliveries are %x, want none while the event out of the Stream holds the ordering key", idList(got))
	}
	if err := e.settle(t, c, re[0], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatalf("the ACK of the event out of the Stream after the SEEK = %v", err)
	}
	if !e.deletedPositions(1)[ds[0].Pos] {
		t.Fatalf("the ACK of the event out of the Stream did not delete its position %d", ds[0].Pos)
	}
	if got := e.deliver(t, c, 10); !slices.Equal(idList(got), emitIDs(later)) {
		t.Fatalf("after the ACK the deliveries are %x, want the event that the Stream keeps", idList(got))
	}
	e.checkConsumer(t, c)
}

// lowestLivePos returns the lowest position that a key among the lowest
// positions of the live events of the stream holds, or false when none does.
func (e *consumerEnv) lowestLivePos(t *testing.T, stream logentry.StreamID) (uint64, bool) {
	t.Helper()
	e.cs.mu.Lock()
	e.cs.applyLocked()
	chunks := maps.Clone(e.cs.chunks)
	e.cs.mu.Unlock()
	span := streamkey.StreamShardMinPosSpan(stream)
	for _, k := range slices.Sorted(maps.Keys(chunks)) {
		if span.Contains([]byte(k)) {
			_, pos, _, err := streamkey.DecodeStreamShardMinPosKey([]byte(k))
			if err != nil {
				t.Fatal(err)
			}
			return uint64(pos), true
		}
	}
	return 0, false
}

// A SEEK of more events than its entry gives goes on in the ConsumerBackfills
// of the Consumer, and the tenant delivers meanwhile. Each event is given
// once: an event that becomes visible ahead of the cursor waits for the
// backfill, an event after the SEEK is taken as it becomes visible, and an
// event that was in the DLQ at the SEEK is not given, also when a REDRIVE
// or a deletion takes it from the DLQ before the backfill reaches it.
func TestASeekGivesTheRestOfItsEventsInBackfillSteps(t *testing.T) {
	useSmallThresholds(t)
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant, c.MaxInflight = 5000, 5000
	c.AckWaitMicros = ids.DurationMicros((2 * time.Hour).Microseconds())
	e := newConsumerEnv(newTestSet().add(c))
	var all [][16]byte
	var ops []commitrequest.StreamOp
	n := commitrequest.MaxSeekEvents() + commitrequest.MaxBackfilledEvents() + 10
	for range n {
		ops = append(ops, e.event(1, "a", ""))
	}
	sched := after(e.event(1, "a", ""), time.Minute, 1)
	e.commitMany(t, append(ops, sched))
	all = emitIDs(ops...)
	first := e.deliverAll(t, c, 2, commitrequest.MaxDeliveredEvents)
	if len(first) != n {
		t.Fatalf("got %d deliveries, want %d", len(first), n)
	}
	dead := first[n-3:]
	e.settleAll(t, c, commitrequest.SettleAck, first[:n-3]...)
	e.settleAll(t, c, commitrequest.SettleTerm, dead...)
	e.mustCommit(t, seekOf(c, "a", commitrequest.SeekEarliest, 0, 0))
	st := e.checkConsumer(t, c)
	part, _ := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "a"))
	if ts := st.tenants[string(part)]; len(ts.pending) != commitrequest.MaxSeekEvents() || !ts.stats.SeekBackfill.IsSome() {
		t.Fatalf("the entry of the SEEK gave %d events and a backfill %v, want %d and a backfill", len(ts.pending), ts.stats.SeekBackfill.IsSome(), commitrequest.MaxSeekEvents())
	}
	// An event of the same microsecond as the SEEK is ahead of the cursor.
	same := e.event(1, "a", "")
	e.mustCommit(t, same)
	// The last events, in the DLQ, leave it ahead of the cursor: one comes
	// back and is completed, one is deleted, and one stays.
	e.mustCommit(t, e.redriveOf(t, c, dead[2]), e.deleteOf(t, c, dead[1]))
	back := e.deliverAll(t, c, 100, 1000)
	e.settleAll(t, c, commitrequest.SettleAck, back...)
	e.clk.add(2 * time.Minute)
	newer := e.event(1, "a", "")
	e.mustCommit(t, newer)
	e.checkConsumer(t, c)
	e.backfillAll(t, c)
	if st := e.checkConsumer(t, c); st.tenants[string(part)].stats.SeekBackfill.IsSome() || len(st.seeking) != 0 {
		t.Fatal("the backfill of the SEEK did not end")
	}
	rest := e.deliverAll(t, c, 100, 1000)
	got := map[[16]byte]int{}
	for _, d := range append(back, rest...) {
		got[d.EventID]++
	}
	want := map[[16]byte]int{sched.Event.EventID: 1, newer.Event.EventID: 1, same.Event.EventID: 1}
	for _, id := range all[:n-3] {
		want[id] = 1
	}
	want[dead[2].EventID] = 1
	if !maps.Equal(got, want) {
		t.Fatalf("the deliveries after the SEEK give %d events, want %d events once each, with no event of the DLQ at the SEEK but the redriven one", len(got), len(want))
	}
}

// The backfill of the start_at of a Consumer skips a tenant that had a SEEK
// before it reached the tenant, and gives the other tenants their events.
func TestTheBackfillOfTheStartSkipsATenantWithASeek(t *testing.T) {
	c := testConsumer(10, 1)
	c.Start = ConsumerStartEarliest
	e := newConsumerEnv(newTestSet())
	a, b := e.event(1, "a", ""), e.event(1, "b", "")
	e.mustCommit(t, a, b)
	e.changeCatalog(t, e.set.add(c))
	e.mustCommit(t, seekOf(c, "a", commitrequest.SeekLatest, 0, 0))
	e.backfillAll(t, c)
	if got := e.deliver(t, c, 10); !slices.Equal(idList(got), emitIDs(b)) {
		t.Fatalf("after the backfill the deliveries are %x, want the event of b alone", idList(got))
	}
	e.checkConsumer(t, c)
}

// TRUNCATE STREAM ends the backfill of a SEEK of the tenant with the state
// of the tenant, and a second SEEK replaces the backfill of the first.
func TestTruncateAndASecondSeekEndTheBackfillOfASeek(t *testing.T) {
	useSmallThresholds(t)
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c))
	var ops []commitrequest.StreamOp
	for range commitrequest.MaxSeekEvents() + 5 {
		ops = append(ops, e.event(1, "a", ""))
	}
	e.commitMany(t, ops)
	e.mustCommit(t, seekOf(c, "a", commitrequest.SeekEarliest, 0, 0))
	if st := e.checkConsumer(t, c); len(st.seeking) != 1 {
		t.Fatalf("after the SEEK %d tenants have a backfill, want 1", len(st.seeking))
	}
	e.mustCommit(t, seekOf(c, "a", commitrequest.SeekLatest, 0, 0))
	if st := e.checkConsumer(t, c); len(st.seeking) != 0 || len(e.deliver(t, c, 10)) != 0 {
		t.Fatal("a SEEK TO LATEST kept the backfill of the SEEK before it")
	}
	e.mustCommit(t, seekOf(c, "a", commitrequest.SeekEarliest, 0, 0))
	e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a")})
	if st := e.checkConsumer(t, c); len(st.seeking) != 0 || len(st.tenants) != 0 {
		t.Fatalf("after the TRUNCATE %d tenants have a backfill and %d have state, want none", len(st.seeking), len(st.tenants))
	}
	e.backfillAll(t, c)
	if got := e.deliver(t, c, 10); len(got) != 0 {
		t.Fatalf("after the TRUNCATE the Consumer delivered %d events", len(got))
	}
}

// neededPositions returns the positions of the events of the stream that
// the state needs: the events in the DLQs of the Consumers cs, the events
// that wait for a delivery by them or are in process, and the visible
// events of the Stream.
func (e *consumerEnv) neededPositions(t *testing.T, stream logentry.StreamID, cs []Consumer) map[uint64]bool {
	t.Helper()
	need := map[uint64]bool{}
	for _, c := range cs {
		for _, ts := range e.readConsumer(t, c).tenants {
			for _, d := range ts.dlq {
				need[uint64(d.Event.Pos)] = true
			}
			for _, p := range ts.pending {
				need[uint64(p.Event.Pos)] = true
			}
			for _, f := range ts.inflight {
				need[uint64(f.Event.Pos)] = true
			}
		}
	}
	e.cs.mu.Lock()
	e.cs.applyLocked()
	chunks := maps.Clone(e.cs.chunks)
	e.cs.mu.Unlock()
	group := streamkey.StreamEventGroupSpan(stream)
	for k, v := range chunks {
		if !group.Contains([]byte(k)) {
			continue
		}
		if _, _, _, _, _, err := streamkey.DecodeStreamByVisibleAtKey([]byte(k)); err != nil {
			continue
		}
		ev, err := streamkey.DecodeStreamByVisibleAtValue(v)
		if err != nil {
			t.Fatal(err)
		}
		need[uint64(ev.Pos)] = true
	}
	return need
}

// A seeded random run of EMITs, deliveries, ACKs, NAKs, TERMs, EXTENDs,
// REDRIVEs, deletions from the DLQ, SEEKs, backfills, the expiry of the
// deliveries, the limits of the DLQ and of the Stream, TRUNCATE STREAM,
// PURGE TENANT, and the drop of a Consumer keeps the positions that the
// state needs: after each step, no position of an event in a DLQ, waiting
// for a delivery, in process, or visible in the Stream is deleted, and each
// is at or above the lowest key among the lowest positions of the live
// events of the Stream, below which the node retires the positions. The
// rules of the state of each Consumer hold after each step too.
func TestTheSeeksAndTheDLQsKeepTheNeededPositions(t *testing.T) {
	useSmallThresholds(t)
	seen := map[string]int{}
	for seed := range uint64(6) {
		rng := rand.New(rand.NewPCG(seed, 0x5eec))
		c1, c2 := testConsumer(10, 1), testConsumer(11, 1)
		c1.MaxDeliver, c1.DeadLetterMaxSize = 2, opt.Some[uint64](200)
		c2.MaxDeliver, c2.Start = 1, ConsumerStartEarliest
		c1.DeadLetterMaxAge = opt.Some(ids.DurationMicros((10 * time.Second).Microseconds()))
		e := newConsumerEnv(newTestSet().add(c1).add(c2))
		live := []Consumer{c1, c2}
		tenants := []string{"z", "x", "y"}
		var held []commitrequest.Delivery
		pick := func(n int) int { return rng.IntN(n) }
		consumer := func() Consumer { return live[pick(len(live))] }
		dlqOf := func(c Consumer, tenant string) []commitrequest.DeadLetter {
			part, err := streamkey.EncodeStreamTenantPart(tenantOf(tenant != "", testTenantType, tenant))
			if err != nil {
				t.Fatal(err)
			}
			ts := e.readConsumer(t, c).tenants[string(part)]
			if ts == nil {
				return nil
			}
			var out []commitrequest.DeadLetter
			idList := slices.SortedFunc(maps.Keys(ts.dlqAt), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) })
			for _, id := range idList {
				if pick(2) == 0 {
					out = append(out, commitrequest.DeadLetter{DeadLetteredAt: ids.EpochMicros(ts.dlqAt[id]), EventID: id})
				}
			}
			if len(out) == 0 && len(idList) > 0 {
				out = append(out, commitrequest.DeadLetter{DeadLetteredAt: ids.EpochMicros(ts.dlqAt[idList[0]]), EventID: idList[0]})
			}
			return out
		}
		// withDLQ returns a tenant with events in the DLQ of the Consumer c,
		// of the ones that have them. A REDRIVE or a deletion from a DLQ takes
		// one in one of two steps, so that it finds events in the DLQ.
		withDLQ := func(c Consumer) (string, bool) {
			var with []string
			for _, tenant := range tenants {
				part, _ := streamkey.EncodeStreamTenantPart(tenantOf(tenant != "", testTenantType, tenant))
				if ts := e.readConsumer(t, c).tenants[string(part)]; ts != nil && len(ts.dlqAt) > 0 {
					with = append(with, tenant)
				}
			}
			if len(with) == 0 {
				return "", false
			}
			return with[pick(len(with))], true
		}
		var lastSeq ids.StreamSeq
		// outHeld returns the first Consumer and tenant with redriven events
		// whose positions the band out of the Stream holds. A SEEK takes them
		// in one of two steps, so that it finds events that came back from
		// the DLQ.
		outHeld := func() (Consumer, string, bool) {
			for _, c := range live {
				for _, tenant := range tenants {
					part, _ := streamkey.EncodeStreamTenantPart(tenantOf(tenant != "", testTenantType, tenant))
					if ts := e.readConsumer(t, c).tenants[string(part)]; ts != nil && len(ts.outHeld) > 0 {
						return c, tenant, true
					}
				}
			}
			return Consumer{}, "", false
		}
		// seek moves the Consumer c for the tenant tenant to a random place.
		seek := func(c Consumer, tenant string) {
			part, _ := streamkey.EncodeStreamTenantPart(tenantOf(tenant != "", testTenantType, tenant))
			if ts := e.readConsumer(t, c).tenants[string(part)]; ts != nil && len(ts.outHeld) > 0 {
				seen["a SEEK of a tenant with redriven events"]++
			}
			to := commitrequest.SeekTo(1 + pick(4))
			at := e.clk.now.Add(time.Duration(pick(20)-15) * time.Second).UnixMicro()
			e.mustCommit(t, seekOf(c, tenant, to, at, ids.StreamSeq(pick(int(lastSeq)+3))))
			if len(e.readConsumer(t, c).seeking) > 0 {
				seen["a SEEK with a backfill"]++
			}
		}
		for step := range 400 {
			if step == 50 {
				// A burst that a SEEK gives in more than one entry.
				var ops []commitrequest.StreamOp
				for range commitrequest.MaxSeekEvents() + 20 {
					ev := e.event(1, "x", "")
					ev.Limits = commitrequest.StreamLimits{MaxAge: opt.Some[ids.DurationMicros](ids.DurationMicros((10 * time.Second).Microseconds()))}
					ops = append(ops, ev)
				}
				e.commitMany(t, ops)
				e.mustCommit(t, seekOf(c2, "x", commitrequest.SeekEarliest, 0, 0))
				if len(e.readConsumer(t, c2).seeking) > 0 {
					seen["a SEEK with a backfill"]++
				}
			}
			switch k := pick(14); {
			case k < 3:
				var ops []commitrequest.StreamOp
				for range 1 + pick(4) {
					ev := e.event(1, tenants[pick(3)], []string{"", "k1", "k2"}[pick(3)])
					ev.Limits = commitrequest.StreamLimits{MaxAge: opt.Some[ids.DurationMicros](ids.DurationMicros((10 * time.Second).Microseconds()))}
					if pick(4) == 0 {
						ev = after(ev, time.Duration(1+pick(3))*time.Second, uint64(step))
					}
					ops = append(ops, ev)
				}
				ans := e.mustCommit(t, ops...)
				for _, em := range ans.Emits {
					lastSeq = max(lastSeq, em.Seq)
				}
			case k < 5:
				c := consumer()
				held = append(held, e.deliver(t, c, 1+pick(5))...)
			case k < 8 && len(held) > 0:
				i := pick(len(held))
				d := held[i]
				j := slices.IndexFunc(live, func(c Consumer) bool { return c.ID == ids.ObjectID(consumerOfReceipt(t, d)) })
				if j < 0 {
					held = slices.Delete(held, i, i+1)
					continue
				}
				c := live[j]
				action := []commitrequest.SettleAction{commitrequest.SettleAck, commitrequest.SettleNak, commitrequest.SettleTerm, commitrequest.SettleExtend}[pick(4)]
				if err := e.settle(t, c, d, action, 0, action == commitrequest.SettleNak); err != nil && !hasReason(err, reasons.ReceiptInvalid) {
					t.Fatalf("seed %d step %d: a settlement = %v", seed, step, err)
				}
				if action != commitrequest.SettleExtend {
					held = slices.Delete(held, i, i+1)
				}
			case k == 8:
				c, tenant := consumer(), tenants[pick(3)]
				if dt, ok := withDLQ(c); ok && pick(2) == 0 {
					tenant = dt
				}
				if items := dlqOf(c, tenant); len(items) > 0 {
					op := commitrequest.ConsumerRedrive{Stream: 1, Consumer: c.ID, Tenant: tenantOfParts(tenant != "", testTenantType, tenant), Items: items}
					if pick(2) == 0 {
						seen["a REDRIVE"]++
						e.mustCommit(t, op)
						if hc, ht, ok := outHeld(); ok {
							seek(hc, ht)
						}
					} else {
						seen["a deletion from a DLQ"]++
						e.mustCommit(t, commitrequest.ConsumerDeleteDLQ{Stream: 1, Consumer: c.ID, Tenant: tenantOfParts(tenant != "", testTenantType, tenant), Items: items})
					}
				}
			case k == 9:
				c, tenant := consumer(), tenants[pick(3)]
				if hc, ht, ok := outHeld(); ok && pick(2) == 0 {
					c, tenant = hc, ht
				}
				seek(c, tenant)
			case k == 10:
				c := consumer()
				if pick(2) == 0 {
					e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
				} else if _, err := e.commitOps(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID}); err != nil {
					t.Fatal(err)
				}
			case k == 11:
				e.clk.add(time.Duration(pick(8)) * time.Second)
				for _, c := range live {
					e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
				}
				e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros((10 * time.Second).Microseconds())})
			case k == 12:
				if tenant := tenants[pick(3)]; tenant == "" || pick(2) == 0 {
					e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, Tenant: tenantOfParts(tenant != "", testTenantType, tenant)})
				} else {
					e.mustCommit(t, commitrequest.StreamPurgeTenant{Stream: 1, TenantTypeID: testTenantType, Tenant: tenant})
				}
			case k == 13 && len(live) == 2 && step > 300:
				span := consumerkey.ConsumerStateGroupSpan(c2.ID)
				e.changeCatalog(t, newTestSet().add(c1), logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
				live = live[:1]
				seen["the drop of a Consumer"]++
			}
			for _, c := range live {
				e.checkConsumer(t, c)
			}
			need := e.neededPositions(t, 1, live)
			deleted := e.deletedPositions(1)
			lowest, ok := e.lowestLivePos(t, 1)
			for p := range need {
				if deleted[p] || !ok || p < lowest {
					t.Fatalf("seed %d step %d: the position %d that the state needs is deleted %v, or below the lowest live position %d, %v", seed, step, p, deleted[p], lowest, ok)
				}
			}
			if len(deleted) > 0 {
				seen["a deleted position"]++
			}
			if st := e.readConsumer(t, c1); st.meta.DLQDroppedCount > 0 {
				seen["a deletion by a limit of the DLQ"]++
			}
		}
	}
	for _, scene := range []string{"a SEEK of a tenant with redriven events", "a SEEK with a backfill", "a REDRIVE", "a deletion from a DLQ", "the drop of a Consumer", "a deleted position", "a deletion by a limit of the DLQ"} {
		if seen[scene] == 0 {
			t.Errorf("no seed ran %s", scene)
		}
	}
}

// consumerOfReceipt returns the Consumer of the receipt of the delivery d.
func consumerOfReceipt(t *testing.T, d commitrequest.Delivery) uint64 {
	t.Helper()
	r, err := streamkey.DecodeReceipt(d.Receipt)
	if err != nil {
		t.Fatal(err)
	}
	return uint64(r.ObjectID)
}

// After a SEEK TO EARLIEST of more events than its entry gives, the events
// of one ordering key are delivered again in the order in which they became
// visible: an event of the key that becomes visible after the SEEK comes
// after every event that the SEEK gives.
func TestASeekKeepsTheOrderOfAnOrderingKey(t *testing.T) {
	useSmallThresholds(t)
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant, c.MaxInflight = 5000, 5000
	e := newConsumerEnv(newTestSet().add(c))
	n := commitrequest.MaxSeekEvents() + 10
	var ops []commitrequest.StreamOp
	for range n {
		ops = append(ops, e.event(1, "a", "k"))
	}
	e.commitMany(t, ops)
	for range n {
		e.settleAll(t, c, commitrequest.SettleAck, e.deliver(t, c, 1)...)
	}
	e.clk.add(time.Second)
	e.mustCommit(t, seekOf(c, "a", commitrequest.SeekEarliest, 0, 0))
	e.clk.add(time.Second)
	newer := e.event(1, "a", "k")
	e.mustCommit(t, newer)
	// A worker takes and settles the deliveries as they come, and the
	// ConsumerBackfill of the transitions runs later.
	var order [][16]byte
	take := func() {
		for {
			ds := e.deliver(t, c, 10)
			if len(ds) == 0 {
				return
			}
			order = append(order, idList(ds)...)
			e.settleAll(t, c, commitrequest.SettleAck, ds...)
		}
	}
	take()
	e.backfillAll(t, c)
	take()
	if want := append(emitIDs(ops...), newer.Event.EventID); !slices.Equal(order, want) {
		t.Fatalf("after the SEEK the ordering key gives %d deliveries, the newer event at %d, want %d in the order of the events", len(order), slices.Index(order, newer.Event.EventID), len(want))
	}
	e.checkConsumer(t, c)
}

// After a SEEK TO EARLIEST, the tenant delivers in the order of visible_at
// and seq: an event that becomes visible after the SEEK, and an event that
// a REDRIVE after the SEEK moves back, wait for the events that the SEEK
// gives in later entries. A redelivery of an event that the SEEK gave does
// not wait. The tenant delivers again once a step of the backfill gives it
// more events.
func TestASeekKeepsTheOrderOfItsTenant(t *testing.T) {
	useSmallThresholds(t)
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant, c.MaxInflight = 5000, 5000
	e := newConsumerEnv(newTestSet().add(c))
	n := commitrequest.MaxSeekEvents() + 10
	var ops []commitrequest.StreamOp
	for range n {
		ops = append(ops, e.event(1, "a", ""))
	}
	e.commitMany(t, ops)
	ds := e.deliverAll(t, c, 2, commitrequest.MaxDeliveredEvents)
	e.settleAll(t, c, commitrequest.SettleAck, ds[:n-1]...)
	e.settleAll(t, c, commitrequest.SettleTerm, ds[n-1])
	e.clk.add(time.Second)
	e.mustCommit(t, seekOf(c, "a", commitrequest.SeekEarliest, 0, 0))
	e.clk.add(time.Second)
	newer := e.event(1, "a", "")
	e.mustCommit(t, newer, e.redriveOf(t, c, ds[n-1]))
	first := e.deliverAll(t, c, 2, commitrequest.MaxDeliveredEvents)
	if want := emitIDs(ops[:commitrequest.MaxSeekEvents()]...); !slices.Equal(idList(first), want) {
		t.Fatalf("before the backfill the tenant gave %d deliveries, want the %d events of the entry of the SEEK in order", len(first), len(want))
	}
	e.settleAll(t, c, commitrequest.SettleNak, first[0])
	if again := e.deliver(t, c, 10); len(again) != 1 || again[0].EventID != first[0].EventID {
		t.Fatalf("the redelivery after a NAK = %x, want the event of the NAK alone", idList(again))
	}
	ready := e.ready[c.ID]
	e.backfillAll(t, c)
	if e.ready[c.ID] == ready {
		t.Fatal("the backfill of the SEEK did not say that the Consumer can deliver more")
	}
	rest := e.deliverAll(t, c, 2, commitrequest.MaxDeliveredEvents)
	want := append(emitIDs(ops[commitrequest.MaxSeekEvents():n-1]...), newer.Event.EventID, ds[n-1].EventID)
	if !slices.Equal(idList(rest), want) {
		t.Fatalf("after the backfill the tenant gave %d deliveries, want the rest of the SEEK, the newer event, and the redriven event: %d", len(rest), len(want))
	}
	e.checkConsumer(t, c)
}

// A new leader in the middle of the backfill of a SEEK reads the keys of the
// events that left the DLQ ahead of the cursor, and does not give them.
func TestANewLeaderGoesOnWithTheBackfillOfASeek(t *testing.T) {
	useSmallThresholds(t)
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant, c.MaxInflight = 5000, 5000
	c.AckWaitMicros = ids.DurationMicros((2 * time.Hour).Microseconds())
	e := newConsumerEnv(newTestSet().add(c))
	n := commitrequest.MaxSeekEvents() + 20
	var ops []commitrequest.StreamOp
	for range n {
		ops = append(ops, e.event(1, "a", ""))
	}
	e.commitMany(t, ops)
	ds := e.deliverAll(t, c, 2, commitrequest.MaxDeliveredEvents)
	e.settleAll(t, c, commitrequest.SettleAck, ds[:n-3]...)
	e.settleAll(t, c, commitrequest.SettleTerm, ds[n-3:]...)
	e.mustCommit(t, seekOf(c, "a", commitrequest.SeekEarliest, 0, 0))
	e.mustCommit(t, e.redriveOf(t, c, ds[n-1]), e.deleteOf(t, c, ds[n-2]))
	part, err := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "a"))
	if err != nil {
		t.Fatal(err)
	}
	if st := e.checkConsumer(t, c); len(st.tenants[string(part)].skips) != 2 {
		t.Fatalf("the REDRIVE and the deletion ahead of the backfill left %d keys of the events that it skips, want 2", len(st.tenants[string(part)].skips))
	}
	e.a = Start(Config{Journal: e.j, Clock: e.clk, ReadChunk: e.cs.read, ReadState: e.cs.readState, Floor: e.j.last, CatalogVersion: e.set.catalog, LeaderTime: opt.Some(ids.StampOf(e.clk.now)),
		Consumers:     consumersOf(func(context.Context, logentry.LSN) (ConsumerSet, error) { return e.set, nil }),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(e.clk.Now()) }})
	e.backfillAll(t, c)
	got := map[[16]byte]int{}
	for _, d := range e.deliverAll(t, c, 4, commitrequest.MaxDeliveredEvents) {
		got[d.EventID]++
	}
	want := map[[16]byte]int{ds[n-1].EventID: 1}
	for _, d := range ds[:n-3] {
		want[d.EventID] = 1
	}
	if !maps.Equal(got, want) {
		t.Fatalf("after the new leader the deliveries give %d events, want %d once each, with no event of the DLQ at the SEEK but the redriven one", len(got), len(want))
	}
	e.checkConsumer(t, c)
}

// A REDRIVE after a SEEK puts its event at the end of the queue of the
// tenant, after the events that the SEEK gives in later entries.
func TestARedriveAfterASeekGoesToTheEndOfTheQueue(t *testing.T) {
	useSmallThresholds(t)
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant, c.MaxInflight = 5000, 5000
	e := newConsumerEnv(newTestSet().add(c))
	n := commitrequest.MaxSeekEvents() + 10
	var ops []commitrequest.StreamOp
	for range n {
		ops = append(ops, e.event(1, "a", ""))
	}
	e.commitMany(t, ops)
	ds := e.deliverAll(t, c, 2, commitrequest.MaxDeliveredEvents)
	e.settleAll(t, c, commitrequest.SettleAck, ds[:n-1]...)
	e.settleAll(t, c, commitrequest.SettleTerm, ds[n-1])
	e.clk.add(time.Second)
	e.mustCommit(t, seekOf(c, "a", commitrequest.SeekEarliest, 0, 0))
	e.clk.add(time.Second)
	e.mustCommit(t, e.redriveOf(t, c, ds[n-1]))
	var order [][16]byte
	for _, d := range e.deliverAll(t, c, 2, commitrequest.MaxDeliveredEvents) {
		order = append(order, d.EventID)
	}
	e.backfillAll(t, c)
	order = append(order, idList(e.deliverAll(t, c, 2, commitrequest.MaxDeliveredEvents))...)
	if want := append(emitIDs(ops[:n-1]...), ds[n-1].EventID); !slices.Equal(order, want) {
		t.Fatalf("after the SEEK and the REDRIVE the tenant gave %d deliveries, the redriven event at %d, want %d with the redriven event last", len(order), slices.Index(order, ds[n-1].EventID), len(want))
	}
}

// pausedConsumer returns an env with the Consumer c of the Stream 1, which
// delivered three of the events of four tenants, NAKed the first delivery,
// and then was paused, and the three deliveries.
func pausedConsumer(t *testing.T) (*consumerEnv, Consumer, []commitrequest.Delivery) {
	t.Helper()
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "t1", ""), e.event(1, "t2", ""), e.event(1, "t3", ""), e.event(1, "t4", ""))
	ds := e.deliver(t, c, 3)
	if len(ds) != 3 {
		t.Fatalf("the first decision delivered %d events, want 3", len(ds))
	}
	if err := e.settle(t, c, ds[0], commitrequest.SettleNak, 0, true); err != nil {
		t.Fatal(err)
	}
	c.Paused = true
	e.alter(t, c)
	return e, c, ds
}

// A paused Consumer delivers no event: neither one that waits nor one that
// waits for a redelivery that is due. A delivery in process still settles,
// its ack_wait still passes, and an EMIT adds an event that waits. After the
// RESUME, the Consumer delivers each event that waited.
func TestAPausedConsumerDeliversNothing(t *testing.T) {
	e, c, ds := pausedConsumer(t)
	if got := e.deliver(t, c, 10); len(got) != 0 {
		t.Fatalf("the paused consumer delivered %d events, want none", len(got))
	}
	if err := e.settle(t, c, ds[1], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatalf("the ACK of a delivery of the paused consumer = %v", err)
	}
	e.mustCommit(t, e.event(1, "t5", ""))
	e.clk.add(time.Minute)
	if got := e.deliver(t, c, 10); len(got) != 0 {
		t.Fatalf("after the ack_wait passed, the paused consumer delivered %d events, want none", len(got))
	}
	st := e.checkConsumer(t, c)
	if st.meta.ShardDeliveringCount != 0 || st.meta.ShardInProcessCount != 2 {
		t.Fatalf("after the ack_wait passed, the paused consumer has %d events in delivery and %d in process, want 0 and 2", st.meta.ShardDeliveringCount, st.meta.ShardInProcessCount)
	}
	c.Paused = false
	e.alter(t, c)
	// The expired delivery waits for its retry delay from its expiry.
	e.clk.add(time.Minute)
	tenants := map[string]bool{}
	for {
		got := e.deliver(t, c, 10)
		if len(got) == 0 {
			break
		}
		for _, d := range got {
			tenants[tenantID(d.Tenant)] = true
		}
	}
	want := map[string]bool{"t1": true, "t2": true, "t3": true, "t4": true, "t5": true}
	delete(want, tenantID(ds[1].Tenant))
	if !maps.Equal(tenants, want) {
		t.Fatalf("after the RESUME the consumer delivered to the tenants %v, want %v", tenants, want)
	}
	e.checkConsumer(t, c)
}

// useSmallThresholds turns on the small thresholds of the test-only build
// for the test t, so that a SEEK and a backfill of tens of events take
// several entries, and at the end of t turns them back to what they were.
func useSmallThresholds(t *testing.T) {
	t.Helper()
	prev := testport.Threshold(0, 1) == 1
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(prev) })
}
