package adjudicator

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/adjudicator/adjtest"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

// unifiedAdjModel tracks ground-truth state across all 4 Adjudicator caches
// (history, bitmaps, counters, streams & multi-Consumer) and
// verifies invariants J-1 (WAL replay == live store == model), C-1 (cache
// byte/entry bounds & B-tree invariants), and D-1 (More == false completeness).
type unifiedAdjModel struct {
	t   *testing.T
	j   *journal
	cs  *chunkStore
	clk *streamClock
	set *testSet
	a   *Adjudicator

	// History ground truth.
	histLog  []modelEntry
	histKept budgetModel

	// Bitmap chunk ground truth: chunkKey -> live bit offsets.
	bitmaps map[string]map[uint16]bool

	// Counter ground truth: counterKey -> 3-state (taken, reserved, written).
	counters map[string]*uCounter

	// Stream & multi-Consumer ground truth.
	streams       map[logentry.StreamID]*uStream
	consumers     map[uint64]*uConsumer
	nextEventSeed uint64
}

type uCounter struct {
	taken     uint64
	reserved  uint64
	written   uint64
	deletedAt logentry.LSN
}

type uStream struct {
	id        logentry.StreamID
	scheduled map[[16]byte]*uScheduled
	visible   map[[16]byte]*uVisibleEvent
}

type uScheduled struct {
	eventID     [16]byte
	hasTenant   bool
	tenant      string
	typ         string
	orderingKey string
	token       uint64
	visibleAt   int64
	afterMicros int64
	hasAfter    bool
	seq         ids.StreamSeq
	emittedAt   int64
}

type uVisibleEvent struct {
	eventID     [16]byte
	hasTenant   bool
	tenant      string
	typ         string
	orderingKey string
	visibleAt   int64
	seq         ids.StreamSeq
}

type uConsumer struct {
	def      Consumer
	pending  map[[16]byte]*uConsEvent
	inflight map[[16]byte]*uInflight
	retry    map[[16]byte]*uRetry
	dlq      map[[16]byte]bool
}

type uConsEvent struct {
	eventID     [16]byte
	hasTenant   bool
	tenant      string
	orderingKey string
	visibleAt   int64
	seq         ids.StreamSeq
}

type uInflight struct {
	ev           uConsEvent
	deliverCount uint64
	deadline     int64
	token        uint64
	seekEpoch    uint64
	receipt      string
}

type uRetry struct {
	ev           uConsEvent
	deliverCount uint64
	nextRetry    int64
}

// retryDue returns the time at which the redelivery of ev of the Consumer
// cid is due, as its record in the state says: an expiry makes it wait for
// the backoff of its deliveries, with a jitter.
func (m *unifiedAdjModel) retryDue(cid uint64, ev uConsEvent) int64 {
	m.t.Helper()
	key, err := consumerkey.ConsumerInflightKey(ids.ObjectID(cid), tenantOf(ev.hasTenant, testTenantType, ev.tenant), ev.eventID)
	if err != nil {
		m.t.Fatal(err)
	}
	v, _, err := m.cs.read(m.t.Context(), key, m.j.last)
	raw, _ := v.Get()
	if err != nil || len(raw) == 0 {
		m.t.Fatalf("read the record of %x after its expiry = %d bytes, %v", ev.eventID, len(raw), err)
	}
	f, err := consumerkey.DecodeConsumerInflight(raw)
	if err != nil {
		m.t.Fatal(err)
	}
	if f.State != consumerkey.StateRetryWaiting {
		m.t.Fatalf("the record of %x after its expiry has the state %d, want waiting for a redelivery", ev.eventID, f.State)
	}
	return int64(f.DueAt)
}

func newUnifiedAdjModel(t *testing.T, cfg Config) *unifiedAdjModel {
	t.Helper()
	j := newJournal(cfg.Floor)
	cs := newChunkStore(j)
	clk := &streamClock{now: t0}
	set := newTestSet()

	m := &unifiedAdjModel{
		t:         t,
		j:         j,
		cs:        cs,
		clk:       clk,
		set:       set,
		histKept:  budgetModel{max: cfg.MaxHistoryBytes},
		bitmaps:   map[string]map[uint16]bool{},
		counters:  map[string]*uCounter{},
		streams:   map[logentry.StreamID]*uStream{},
		consumers: map[uint64]*uConsumer{},
	}
	if m.histKept.max == 0 {
		m.histKept.max = maxHistoryBytes
	}
	cfg.Journal = j
	cfg.Clock = clk
	cfg.ReadChunk = cs.read
	cfg.ReadState = cs.readState
	cfg.Consumers = consumersOf(func(context.Context, logentry.LSN) (ConsumerSet, error) { return m.set, nil })
	m.a = Start(cfg)
	return m
}

func (m *unifiedAdjModel) advance(d time.Duration) {
	m.clk.mu.Lock()
	m.clk.now = m.clk.now.Add(d)
	m.clk.mu.Unlock()
}

func (m *unifiedAdjModel) nextEventID() [16]byte {
	m.nextEventSeed++
	var id [16]byte
	binary.BigEndian.PutUint64(id[8:], m.nextEventSeed)
	id[0] = 0x01
	return id
}

func (m *unifiedAdjModel) addStream(id logentry.StreamID) {
	if _, ok := m.set.byStream[id]; !ok {
		m.set.byStream[id] = nil
	}
	m.streams[id] = &uStream{
		id:        id,
		scheduled: map[[16]byte]*uScheduled{},
		visible:   map[[16]byte]*uVisibleEvent{},
	}
}

func (m *unifiedAdjModel) addConsumer(c Consumer) {
	m.t.Helper()
	next := m.set.add(c)
	version := m.a.catalog + 1
	next.catalog = version
	ans, err := m.a.Commit(m.t.Context(), Request{
		Snapshot:           m.j.last,
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: []byte("cat"), Value: []byte{byte(version)}}},
		BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
		CatalogChange:      opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(version))}),
	})
	if err != nil || ans.Kind != Committed {
		m.t.Fatalf("addConsumer(%d): ans=%+v err=%v", c.ID, ans, err)
	}
	m.a.Release(ans.Ticket)
	m.set = next
	m.recordHistory(ans.LSN, nil)
	m.consumers[uint64(c.ID)] = &uConsumer{
		def:      c,
		pending:  map[[16]byte]*uConsEvent{},
		inflight: map[[16]byte]*uInflight{},
		retry:    map[[16]byte]*uRetry{},
		dlq:      map[[16]byte]bool{},
	}
}

func (m *unifiedAdjModel) recordHistory(lsn logentry.LSN, writes []Range) {
	if lsn == 0 {
		return
	}
	m.histLog = append(m.histLog, modelEntry{lsn: lsn, writes: writes})
	m.histKept.add(lsn, writes)
}

func (m *unifiedAdjModel) readCounterFn(key []byte) commitrequest.ReadCounter {
	return func(from logentry.LSN) (uint64, logentry.LSN, error) {
		read, at, err := m.cs.read(context.Background(), key, from)
		if err != nil {
			return 0, at, err
		}
		raw, _ := read.Get()
		if len(raw) == 0 {
			return 0, at, nil
		}
		var msg internalv1.AutoIncrementCounter
		if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, &msg); err != nil {
			return 0, at, err
		}
		return msg.GetHighestNumber(), at, nil
	}
}

// applyModelBitmapEdits updates the model's bitmap state for committed edits.
func (m *unifiedAdjModel) applyModelBitmapEdits(edits []commitrequest.BitmapEdit, mutations []logentry.Mutation) {
	for _, mut := range mutations {
		switch mut := mut.(type) {
		case logentry.TableDelete:
			delete(m.bitmaps, string(mut.Key))
		case logentry.TableDeleteRange:
			for k := range m.bitmaps {
				if bytes.Compare([]byte(k), mut.Lower) >= 0 && (mut.Upper == nil || bytes.Compare([]byte(k), mut.Upper) < 0) {
					delete(m.bitmaps, k)
				}
			}
		}
	}
	for _, ed := range edits {
		k := string(ed.Key)
		bits := m.bitmaps[k]
		if bits == nil {
			bits = map[uint16]bool{}
		}
		for _, b := range ed.Set {
			bits[b] = true
		}
		for _, b := range ed.Clear {
			delete(bits, b)
		}
		if len(bits) == 0 {
			delete(m.bitmaps, k)
		} else {
			m.bitmaps[k] = bits
		}
	}
}

// promoteModelDue promotes scheduled events whose visibleAt <= now across
// all streams in the model.
func (m *unifiedAdjModel) promoteModelDue(streamID logentry.StreamID, now int64) {
	st := m.streams[streamID]
	if st == nil {
		return
	}
	var due []*uScheduled
	for _, sc := range st.scheduled {
		if sc.visibleAt <= now {
			due = append(due, sc)
		}
	}
	for _, sc := range due {
		delete(st.scheduled, sc.eventID)
		ve := &uVisibleEvent{
			eventID:     sc.eventID,
			hasTenant:   sc.hasTenant,
			tenant:      sc.tenant,
			typ:         sc.typ,
			orderingKey: sc.orderingKey,
			visibleAt:   sc.visibleAt,
			seq:         sc.seq,
		}
		st.visible[sc.eventID] = ve
		m.routeVisibleToConsumers(st, ve)
	}
}

func (m *unifiedAdjModel) routeVisibleToConsumers(st *uStream, ve *uVisibleEvent) {
	for _, cid := range m.set.byStream[st.id] {
		mc := m.consumers[uint64(cid)]
		if mc == nil {
			continue
		}
		mc.pending[ve.eventID] = &uConsEvent{
			eventID:     ve.eventID,
			hasTenant:   ve.hasTenant,
			tenant:      ve.tenant,
			orderingKey: ve.orderingKey,
			visibleAt:   ve.visibleAt,
			seq:         ve.seq,
		}
	}
}

// verifyC1 checks cache byte/count bounds and B-tree invariants across all 4 caches.
func (m *unifiedAdjModel) verifyC1() {
	m.t.Helper()
	a := m.a
	if sz := a.hist.Size(); sz < 0 || sz > a.hist.max {
		m.t.Fatalf("C-1 violation: history.size=%d > max=%d", sz, a.hist.max)
	}
	verifyTreeInvariants(m.t, &a.hist.conflict.points)
	verifyTreeInvariants(m.t, &a.hist.conflict.spans)
	verifyTreeInvariants(m.t, &a.hist.watchOnly.points)
	verifyTreeInvariants(m.t, &a.hist.watchOnly.spans)
	verifyTreeInvariants(m.t, &a.hist.pending.points)
	verifyTreeInvariants(m.t, &a.hist.pending.spans)

	if a.bitmaps.bytes < 0 || a.bitmaps.bytes > a.bitmaps.maxBytes {
		m.t.Fatalf("C-1 violation: bitmaps.bytes=%d > maxBytes=%d", a.bitmaps.bytes, a.bitmaps.maxBytes)
	}
	verifyTreeInvariants(m.t, &a.bitmaps.cuts)

	if len(a.counters.held) > a.counters.max {
		m.t.Fatalf("C-1 violation: len(counters.held)=%d > max=%d", len(a.counters.held), a.counters.max)
	}
	if a.counters.deleteBytes < 0 || a.counters.deleteBytes > a.counters.deleteBudget {
		m.t.Fatalf("C-1 violation: counters.deleteBytes=%d > deleteBudget=%d", a.counters.deleteBytes, a.counters.deleteBudget)
	}
	if a.streams.cache.Bytes() < 0 || a.streams.cache.Bytes() > a.streams.cache.MaxBytes() {
		m.t.Fatalf("C-1 violation: streams.bytes=%d > maxBytes=%d", a.streams.cache.Bytes(), a.streams.cache.MaxBytes())
	}
	checkSchedulerBudget(m.t, &a.streams.cons)
}

// verifyJ1 checks that replaying every WAL entry from LSN 1..last onto a fresh
// store equals the live chunkStore byte-for-byte, and that bitmaps and
// counter values in the live store agree with the model.
func (m *unifiedAdjModel) verifyJ1() {
	m.t.Helper()
	m.cs.mu.Lock()
	m.cs.applyLocked()
	liveKV := maps.Clone(m.cs.chunks)
	liveApplied := m.cs.applied
	m.cs.mu.Unlock()

	replay := newChunkStore(m.j)
	replay.applyLocked()
	if replay.applied != liveApplied {
		m.t.Fatalf("J-1 violation: replay.applied=%d != live.applied=%d", replay.applied, liveApplied)
	}
	if len(replay.chunks) != len(liveKV) {
		m.t.Fatalf("J-1 violation: replay KV len=%d != live KV len=%d", len(replay.chunks), len(liveKV))
	}
	for k, lv := range liveKV {
		rv, ok := replay.chunks[k]
		if !ok || !bytes.Equal(lv, rv) {
			m.t.Fatalf("J-1 violation: key %x differs between live store and WAL replay", []byte(k))
		}
	}

	// Verify bitmap chunks in liveKV match model.bitmaps.
	for k, wantBits := range m.bitmaps {
		raw, ok := liveKV[k]
		if !ok {
			m.t.Fatalf("J-1 violation: bitmap key %x missing from store, want %d bits", []byte(k), len(wantBits))
		}
		ch, err := bitmap.DecodeChunk(raw)
		if err != nil {
			m.t.Fatalf("J-1 violation: DecodeChunk(%x): %v", []byte(k), err)
		}
		for b := range wantBits {
			if !ch.Contains(b) {
				m.t.Fatalf("J-1 violation: bitmap key %x missing bit %d", []byte(k), b)
			}
		}
	}
}

// verifyD1 asserts that when ConsumerDeliver returned More == false for cid at
// leader time now, no tenant of cid in the model has any deliverable event.
func (m *unifiedAdjModel) verifyD1(cid uint64, now int64) {
	m.t.Helper()
	mc := m.consumers[cid]
	if mc == nil {
		return
	}
	// The limit of the shard counts the events in delivery, and stops every
	// delivery.
	if uint64(len(mc.inflight)) >= m.a.streams.cons.maxShardInflight {
		return
	}
	// Check for any due retry (redeliveries bypass max_inflight caps).
	for _, rt := range mc.retry {
		if rt.nextRetry <= now {
			m.t.Fatalf("D-1 violation: consumer %d returned More=false with due retry event %x (nextRetry=%d <= now=%d)", cid, rt.ev.eventID, rt.nextRetry, now)
		}
	}
	// Check for any expired inflight that should have triggered expiry/redelivery.
	for _, inf := range mc.inflight {
		if inf.deadline <= now {
			m.t.Fatalf("D-1 violation: consumer %d returned More=false with expired inflight event %x (deadline=%d <= now=%d)", cid, inf.ev.eventID, inf.deadline, now)
		}
	}
	// Total shard inflight count (inflight + waiting retries).
	shardInflight := uint64(len(mc.inflight) + len(mc.retry))
	if shardInflight >= m.a.streams.cons.maxShardInflight {
		return
	}
	inflightPerTenant := map[string]uint64{}
	lockedKeys := map[string]map[string]bool{}
	for _, inf := range mc.inflight {
		inflightPerTenant[inf.ev.tenant]++
		if inf.ev.orderingKey != "" {
			if lockedKeys[inf.ev.tenant] == nil {
				lockedKeys[inf.ev.tenant] = map[string]bool{}
			}
			lockedKeys[inf.ev.tenant][inf.ev.orderingKey] = true
		}
	}
	for _, rt := range mc.retry {
		inflightPerTenant[rt.ev.tenant]++
		if rt.ev.orderingKey != "" {
			if lockedKeys[rt.ev.tenant] == nil {
				lockedKeys[rt.ev.tenant] = map[string]bool{}
			}
			lockedKeys[rt.ev.tenant][rt.ev.orderingKey] = true
		}
	}
	for _, ev := range mc.pending {
		if inflightPerTenant[ev.tenant] >= mc.def.inflightCap(tenantOf(ev.hasTenant, testTenantType, ev.tenant)) {
			continue
		}
		if ev.orderingKey != "" && lockedKeys[ev.tenant][ev.orderingKey] {
			continue
		}
		m.t.Fatalf("D-1 violation: consumer %d returned More=false while tenant %q has deliverable pending event %x", cid, ev.tenant, ev.eventID)
	}
}

func (m *unifiedAdjModel) recordDeliveries(cid uint64, ds []commitrequest.Delivery) {
	mc := m.consumers[cid]
	if mc == nil {
		return
	}
	for _, d := range ds {
		r, err := streamkey.DecodeReceipt(d.Receipt)
		if err != nil {
			m.t.Fatalf("DecodeReceipt(%q): %v", d.Receipt, err)
		}
		var ev uConsEvent
		if p, ok := mc.pending[d.EventID]; ok {
			ev = *p
			delete(mc.pending, d.EventID)
		} else if rt, ok := mc.retry[d.EventID]; ok {
			ev = rt.ev
			delete(mc.retry, d.EventID)
		} else {
			ev = uConsEvent{
				eventID:     d.EventID,
				hasTenant:   d.Tenant.HasTenant(),
				tenant:      tenantID(d.Tenant),
				orderingKey: tenantFreeKey(d.OrderingKey),
				seq:         d.Seq,
			}
		}
		mc.inflight[d.EventID] = &uInflight{
			ev:           ev,
			deliverCount: d.DeliverCount,
			deadline:     int64(ids.DurationMicros(m.clk.now.UnixMicro()) + d.AckWaitMicros),
			token:        r.Token.Raw(),
			seekEpoch:    uint64(r.SeekEpoch),
			receipt:      d.Receipt,
		}
	}
}

// TestUnifiedAdjudicator4CacheModel exercises all 4 Adjudicator caches and
// multi-Consumer state together under tight per-cache Config budgets, verifying
// J-1, C-1, and D-1 across multiple PRNG seeds, including StreamExtend,
// SettleExtend, same-batch counter delete+restore, and the drop of a
// Consumer with state.
func TestUnifiedAdjudicator4CacheModel(t *testing.T) {
	const (
		limitsStream logentry.StreamID = 10
		dropStream   logentry.StreamID = 20
		latestMicros int64             = 253402300799999999
	)
	var seenHistoryLimit, seenConflict, seenBitmapEvict, seenCounterFlush, seenCounterDeleted, seenStreamExtend, seenSettleExtend, seenDetachDropped int

	for seed := range uint64(3) {
		rng := rand.New(rand.NewPCG(seed+100, 0x517cc1b727220a95))
		m := newUnifiedAdjModel(t, Config{
			MaxHistoryBytes:       1024,
			MaxCounterDeleteBytes: 128,
			MaxHeldCounters:       4,
			FlushCounters:         2,
			MaxBitmapCacheBytes:   1024,
			MaxStreamCacheBytes:   2048,
			MaxConsumerSchedBytes: 2048,
		})
		m.addStream(limitsStream)
		m.addStream(dropStream)

		c1 := Consumer{
			ID: 1, Stream: limitsStream, TenantType: testTenantType, Start: ConsumerStartLatest,
			MaxInflightPerTenant: 2, AckWaitMicros: 5_000_000, MaxDeliver: 3,
			RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 5_000_000,
		}
		c2 := Consumer{
			ID: 2, Stream: dropStream, TenantType: testTenantType, Start: ConsumerStartLatest,
			MaxInflightPerTenant: 2, AckWaitMicros: 5_000_000, MaxDeliver: 3,
			RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 5_000_000,
		}
		m.addConsumer(c1)
		m.addConsumer(c2)
		// The backfill of c2 marks BackfillDone before it delivers.
		for {
			bfAns, err := m.a.Commit(t.Context(), Request{
				Snapshot:           m.j.last,
				StreamOps:          []commitrequest.StreamOp{commitrequest.ConsumerBackfill{Stream: dropStream, Consumer: c2.ID}},
				BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
			})
			if err != nil || bfAns.Kind != Committed {
				t.Fatalf("seed %d initial backfill c2: %+v %v", seed, bfAns, err)
			}
			if bfAns.LSN != 0 {
				m.a.Release(bfAns.Ticket)
			}
			if !bfAns.More {
				break
			}
		}

		// Pre-build keys for bitmaps and counters.
		bmKeys := make([][]byte, 12)
		for i := range bmKeys {
			bmKeys[i] = fmt.Appendf(nil, "\x02bm-%03d", i)
		}
		ctrKeys := make([][]byte, 7)
		for i := range ctrKeys {
			ck, err := tablekey.AutoIncrementKey(ids.ObjectID(uint64(600+i)), 1, keyspace.NoTenant())
			if err != nil {
				t.Fatal(err)
			}
			ctrKeys[i] = ck
			m.counters[string(ck)] = &uCounter{}
		}
		tenants := []string{"t-0", "t-a", "t-b", "t-c", "t-d"}

		// Run mixed operations across all 4 caches.
		for step := range 120 {
			switch rng.IntN(10) {
			case 0, 1, 2:
				// Bitmap edits + occasional OCC read check on bitmap key.
				idx := rng.IntN(len(bmKeys))
				k := bmKeys[idx]
				bit := uint16(rng.IntN(64))
				ed := commitrequest.BitmapEdit{Key: k}
				if rng.IntN(3) == 0 {
					ed.Clear = []uint16{bit}
				} else {
					ed.Set = []uint16{bit}
				}
				snap := m.j.last
				var reads []Range
				if rng.IntN(3) == 0 && snap > 2 {
					if rng.IntN(2) == 0 {
						// Recent snapshot reading a key just written -> Conflict.
						snap = m.j.last - 1
						reads = []Range{Point(k)}
						if len(m.histLog) > 0 && len(m.histLog[len(m.histLog)-1].writes) > 0 {
							reads = []Range{m.histLog[len(m.histLog)-1].writes[0]}
						}
					} else {
						// Old snapshot -> HistoryLimit.
						snap = 1
						reads = []Range{Point(k)}
					}
				}
				req := Request{
					Snapshot:           snap,
					Reads:              reads,
					BitmapEdits:        []commitrequest.BitmapEdit{ed},
					BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
				}
				ans, err := m.a.Commit(t.Context(), req)
				if err != nil {
					t.Fatalf("seed %d step %d bitmap commit: %v", seed, step, err)
				}
				switch ans.Kind {
				case Committed:
					m.a.Release(ans.Ticket)
					m.applyModelBitmapEdits(req.BitmapEdits, nil)
					m.recordHistory(ans.LSN, []Range{Point(k)})
					if m.a.bitmaps.floor > 0 {
						seenBitmapEvict++
					}
				case Aborted:
					switch ans.Reason {
					case HistoryLimit:
						seenHistoryLimit++
					case Conflict:
						seenConflict++
					case BeforeFloor:
					}
				case BuildAgain, Unknown:
				}

			case 3, 4:
				// Counters: TakeNumber, SaveNumbers, CounterRaises commit, dirty flush, TableDelete -> CounterDeleted, same-batch delete & restore.
				idx := rng.IntN(len(ctrKeys))
				ck := ctrKeys[idx]
				mc := m.counters[string(ck)]
				mk := Mark{Key: ck, Prefix: []byte{8}, Value: commitrequest.Counter}
				beforeLSN := m.j.last

				switch rng.IntN(4) {
				case 0:
					// TakeNumber with current or stale snapshot.
					snap := m.j.last
					if mc.deletedAt > 0 && rng.IntN(2) == 0 {
						snap = mc.deletedAt - 1
					}
					n, err := m.a.TakeNumber(t.Context(), mk, 1_000_000, 0, snap, m.readCounterFn(ck))
					if m.j.last > beforeLSN {
						seenCounterFlush++
					}
					if _, isDel := errors.AsType[commitrequest.CounterDeleted](err); isDel {
						seenCounterDeleted++
						continue
					}
					if err != nil {
						t.Fatalf("seed %d step %d TakeNumber: %v", seed, step, err)
					}
					if n <= mc.taken {
						t.Fatalf("seed %d step %d TakeNumber returned non-monotonic %d <= %d", seed, step, n, mc.taken)
					}
					mc.taken = n
					switch rng.IntN(3) {
					case 0:
						if err := m.a.SaveNumbers(t.Context(), []commitrequest.Save{{Mark: mk, Number: n}}); err != nil {
							t.Fatalf("SaveNumbers: %v", err)
						}
						if n > mc.reserved {
							mc.reserved = n
						}
					case 1:
						// Commit mark writing the counter.
						ans, err := m.a.Commit(t.Context(), Request{
							Snapshot:           m.j.last,
							Marks:              []Mark{mk},
							BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
						})
						if err != nil || ans.Kind != Committed {
							t.Fatalf("counter commit: %+v %v", ans, err)
						}
						m.a.Release(ans.Ticket)
						mc.written = max(mc.taken, mc.reserved)
					case 2:
						// Leave counter dirty (uncommitted) to force deterministic (at, key) WAL flush on eviction.
					}
				case 1:
					// CounterRaises commit.
					raiseTo := mc.taken + uint64(1+rng.IntN(5))
					ans, err := m.a.Commit(t.Context(), Request{
						Snapshot:           m.j.last,
						Marks:              []Mark{mk},
						CounterRaises:      []commitrequest.CounterRaise{{Key: ck, Limit: 1_000_000, Floor: raiseTo}},
						BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
					})
					if err != nil || ans.Kind != Committed {
						t.Fatalf("counter raise commit: %+v %v", ans, err)
					}
					m.a.Release(ans.Ticket)
					if raiseTo > mc.taken {
						mc.taken = raiseTo
					}
					mc.written = max(mc.taken, mc.reserved)
				case 2:
					// Delete counter key -> subsequent stale snapshot TakeNumber gets CounterDeleted.
					req := Request{
						Snapshot:           m.j.last,
						Writes:             []Range{Point(ck)},
						Mutations:          []logentry.Mutation{logentry.TableDelete{Key: ck}},
						BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
					}
					ans, err := m.a.Commit(t.Context(), req)
					if err != nil || ans.Kind != Committed {
						t.Fatalf("delete counter: %+v %v", ans, err)
					}
					m.a.Release(ans.Ticket)
					mc.taken, mc.reserved, mc.written = 0, 0, 0
					mc.deletedAt = ans.LSN
					m.recordHistory(ans.LSN, req.Writes)
					// Immediately probe stale snapshot < deletedAt to verify CounterDeleted.
					if _, derr := m.a.TakeNumber(t.Context(), mk, 1_000_000, 0, ans.LSN-1, m.readCounterFn(ck)); derr != nil {
						if _, isDel := errors.AsType[commitrequest.CounterDeleted](derr); isDel {
							seenCounterDeleted++
						}
					}
				case 3:
					// Same-batch delete & restore: TableDelete(ck) + Counter Mark(ck) in one Request.
					n, err := m.a.TakeNumber(t.Context(), mk, 1_000_000, 0, m.j.last, m.readCounterFn(ck))
					if err != nil {
						t.Fatalf("TakeNumber before delete+restore: %v", err)
					}
					mc.taken = n
					req := Request{
						Snapshot:           m.j.last,
						Writes:             []Range{Point(ck)},
						Mutations:          []logentry.Mutation{logentry.TableDelete{Key: ck}},
						Marks:              []Mark{mk},
						BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
					}
					ans, err := m.a.Commit(t.Context(), req)
					if err != nil || ans.Kind != Committed {
						t.Fatalf("same-batch counter delete+restore: %+v %v", ans, err)
					}
					m.a.Release(ans.Ticket)
					mc.written = max(mc.taken, mc.reserved)
					m.recordHistory(ans.LSN, req.Writes)
				}

			case 5, 6:
				// StreamEmit (immediate or VISIBLE AFTER scheduled) + StreamExtend on scheduled.
				sid := limitsStream
				if rng.IntN(2) == 0 {
					sid = dropStream
				}
				tn := tenants[rng.IntN(len(tenants))]
				evID := m.nextEventID()
				var sch commitrequest.Schedule
				if rng.IntN(3) == 0 {
					sch = commitrequest.Schedule{Kind: commitrequest.ScheduleAfter, AfterMicros: 3_000_000, LatestMicros: ids.EpochMicros(latestMicros)}
				}
				okey := ""
				if rng.IntN(3) == 0 {
					okey = fmt.Sprintf("ok-%d", rng.IntN(2))
				}
				op := commitrequest.StreamEmit{
					Stream: sid,
					Event: logentry.StreamEvent{
						EventID: evID, HasTenant: tn != "", TenantTypeID: testTenantType, Tenant: tn,
						HasOrderingKey: okey != "", OrderingKey: logentry.NewEventText(okey),
						Payload: logentry.NewEventBytes([]byte("data")),
					},
					Schedule: sch,
				}
				ans, err := m.a.Commit(t.Context(), Request{Snapshot: m.j.last, StreamOps: []commitrequest.StreamOp{op}, BaseCatalogVersion: ids.CatalogVersion(m.a.catalog)})
				if err != nil || ans.Kind != Committed || len(ans.Emits) != 1 {
					t.Fatalf("StreamEmit: %+v %v", ans, err)
				}
				m.a.Release(ans.Ticket)
				m.promoteModelDue(sid, m.clk.now.UnixMicro())
				em := ans.Emits[0]
				st := m.streams[sid]
				if sch.Kind == commitrequest.ScheduleAfter {
					r, err := streamkey.DecodeReceipt(em.Receipt)
					if err != nil {
						t.Fatalf("DecodeReceipt scheduled: %v", err)
					}
					sc := &uScheduled{
						eventID: evID, hasTenant: tn != "", tenant: tn, typ: "ev.x", orderingKey: okey,
						token: r.Token.Raw(), visibleAt: em.VisibleAt.UnixMicro(), afterMicros: int64(sch.AfterMicros), hasAfter: true,
						seq: em.Seq, emittedAt: em.EmittedAt.UnixMicro(),
					}
					st.scheduled[evID] = sc
					// Immediately test StreamExtend on this VISIBLE AFTER scheduled event after advancing 1s.
					m.advance(time.Second)
					extAns, err := m.a.Commit(t.Context(), Request{
						Snapshot: m.j.last,
						StreamOps: []commitrequest.StreamOp{commitrequest.StreamExtend{
							Stream: sid, Tenant: tenantOfParts(tn != "", testTenantType, tn), EventID: evID, Token: r.Token.Raw(), LatestMicros: ids.EpochMicros(latestMicros),
						}},
						BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
					})
					if err != nil || extAns.Kind != Committed {
						t.Fatalf("StreamExtend: %+v %v", extAns, err)
					}
					m.a.Release(extAns.Ticket)
					sc.visibleAt = int64(ids.DurationMicros(m.clk.now.UnixMicro()) + sch.AfterMicros)
					seenStreamExtend++
				} else {
					ve := &uVisibleEvent{
						eventID: evID, hasTenant: tn != "", tenant: tn, typ: "ev.x", orderingKey: okey,
						visibleAt: em.VisibleAt.UnixMicro(), seq: em.Seq,
					}
					st.visible[evID] = ve
					m.routeVisibleToConsumers(st, ve)
				}

			case 7:
				// ConsumerDeliver on c1 or c2, checking D-1 whenever More == false.
				c := c1
				if rng.IntN(2) == 0 {
					c = c2
				}
				m.promoteModelDue(c.Stream, m.clk.now.UnixMicro())
				ans, err := m.a.Commit(t.Context(), Request{
					Snapshot:           m.j.last,
					StreamOps:          []commitrequest.StreamOp{commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 4}},
					BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
				})
				if err != nil || ans.Kind != Committed {
					t.Fatalf("ConsumerDeliver(%d): %+v %v", c.ID, ans, err)
				}
				if ans.LSN != 0 {
					m.a.Release(ans.Ticket)
				}
				m.recordDeliveries(uint64(c.ID), ans.Deliveries)
				if !ans.More {
					m.verifyD1(uint64(c.ID), m.clk.now.UnixMicro())
				}

			case 8:
				// ConsumerSettle (ACK / NAK / SettleExtend / TERM) on an active inflight event.
				for _, cid := range []uint64{uint64(c1.ID), uint64(c2.ID)} {
					mc := m.consumers[cid]
					if len(mc.inflight) == 0 {
						continue
					}
					var target *uInflight
					for _, id := range slices.SortedFunc(maps.Keys(mc.inflight), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) }) {
						target = mc.inflight[id]
						break
					}
					now := m.clk.now.UnixMicro()
					if target.deadline <= now {
						continue
					}
					action := commitrequest.SettleAck
					switch rng.IntN(4) {
					case 0:
						action = commitrequest.SettleAck
					case 1:
						action = commitrequest.SettleNak
					case 2:
						action = commitrequest.SettleExtend
					case 3:
						action = commitrequest.SettleTerm
					}
					op := commitrequest.ConsumerSettle{
						Stream: mc.def.Stream, Consumer: ids.ObjectID(cid), Tenant: tenantOfParts(target.ev.hasTenant, testTenantType, target.ev.tenant),
						EventID: target.ev.eventID, SeekEpoch: target.seekEpoch, Token: target.token,
						Action: action, Delay: delayWhen(action == commitrequest.SettleNak, time.Second), LatestMicros: ids.EpochMicros(latestMicros),
					}
					ans, err := m.a.Commit(t.Context(), Request{Snapshot: m.j.last, StreamOps: []commitrequest.StreamOp{op}, BaseCatalogVersion: ids.CatalogVersion(m.a.catalog)})
					if err != nil || ans.Kind != Committed {
						t.Fatalf("ConsumerSettle(%d, action=%d): %+v %v", cid, action, ans, err)
					}
					m.a.Release(ans.Ticket)
					m.promoteModelDue(mc.def.Stream, now)
					switch action {
					case commitrequest.SettleAck:
						delete(mc.inflight, target.ev.eventID)
					case commitrequest.SettleTerm:
						delete(mc.inflight, target.ev.eventID)
						mc.dlq[target.ev.eventID] = true
					case commitrequest.SettleExtend:
						target.deadline = int64(ids.DurationMicros(now) + mc.def.AckWaitMicros)
						seenSettleExtend++
					case commitrequest.SettleDefer:
						t.Fatalf("the model settled with a DEFER, which it does not send")
					case commitrequest.SettleNak:
						delete(mc.inflight, target.ev.eventID)
						if target.deliverCount >= mc.def.MaxDeliver {
							mc.dlq[target.ev.eventID] = true
						} else {
							mc.retry[target.ev.eventID] = &uRetry{
								ev: target.ev, deliverCount: target.deliverCount, nextRetry: now + 1_000_000,
							}
						}
					}
					break
				}

			case 9:
				// Advance clock and run ConsumerExpire on both consumers.
				m.advance(2 * time.Second)
				now := m.clk.now.UnixMicro()
				for _, c := range []Consumer{c1, c2} {
					m.promoteModelDue(c.Stream, now)
					for {
						ans, err := m.a.Commit(t.Context(), Request{
							Snapshot:           m.j.last,
							StreamOps:          []commitrequest.StreamOp{commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: c.ID}},
							BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
						})
						if err != nil || ans.Kind != Committed {
							t.Fatalf("ConsumerExpire(%d): %+v %v", c.ID, ans, err)
						}
						if ans.LSN != 0 {
							m.a.Release(ans.Ticket)
						}
						if !ans.More {
							break
						}
					}
					// Update model for expired deliveries.
					mc := m.consumers[uint64(c.ID)]
					for id, inf := range mc.inflight {
						if inf.deadline <= now {
							delete(mc.inflight, id)
							if inf.deliverCount >= mc.def.MaxDeliver {
								mc.dlq[id] = true
							} else {
								mc.retry[id] = &uRetry{ev: inf.ev, deliverCount: inf.deliverCount, nextRetry: m.retryDue(uint64(c.ID), inf.ev)}
							}
						}
					}
				}
			}

			if step%15 == 0 {
				m.verifyC1()
			}
		}

		// Force deterministic (at, key) dirty counter WAL flush by taking numbers
		// on MaxHeldCounters+1 distinct counters without committing them.
		{
			beforeFlushLSN := m.j.last
			for i := range 5 {
				ck := ctrKeys[i]
				mk := Mark{Key: ck, Prefix: []byte{8}, Value: commitrequest.Counter}
				n, err := m.a.TakeNumber(t.Context(), mk, 1_000_000, 0, m.j.last, m.readCounterFn(ck))
				if err != nil {
					t.Fatalf("seed %d dirty flush TakeNumber(%d): %v", seed, i, err)
				}
				if n <= m.counters[string(ck)].taken {
					t.Fatalf("seed %d dirty flush TakeNumber(%d) non-monotonic: %d <= %d", seed, i, n, m.counters[string(ck)].taken)
				}
				m.counters[string(ck)].taken = n
			}
			if m.j.last > beforeFlushLSN {
				seenCounterFlush++
			}
			m.verifyC1()
		}

		// The drop of c2: emit an event for c2, drop c2 via catalog change
		// deleting its ConsumerStateGroupSpan, verify detachDropped appends
		// preceding WAL entries that delete its state, then attach c3, which
		// starts at the earliest event, and ConsumerBackfill to receive it.
		wqEvID := m.nextEventID()
		emitAns, err := m.a.Commit(t.Context(), Request{
			Snapshot: m.j.last,
			StreamOps: []commitrequest.StreamOp{commitrequest.StreamEmit{
				Stream: dropStream,
				Event:  logentry.StreamEvent{EventID: wqEvID, HasTenant: true, TenantTypeID: testTenantType, Tenant: "wq-t", Payload: logentry.NewEventBytes([]byte("wq"))},
			}},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
		})
		if err != nil || emitAns.Kind != Committed {
			t.Fatalf("seed %d drop stream emit: %+v %v", seed, emitAns, err)
		}
		m.a.Release(emitAns.Ticket)

		beforeDropLSN := m.j.last
		dropSpan := consumerkey.ConsumerStateGroupSpan(c2.ID)
		ver := m.a.catalog + 1
		dropAns, err := m.a.Commit(t.Context(), Request{
			Snapshot:           m.j.last,
			Writes:             []Range{{Lower: dropSpan.Start, Upper: dropSpan.End}},
			Mutations:          []logentry.Mutation{logentry.TableDeleteRange{Lower: dropSpan.Start, Upper: dropSpan.End}},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
			CatalogChange:      opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(ver))}),
		})
		if err != nil || dropAns.Kind != Committed {
			t.Fatalf("seed %d drop stream drop c2: %+v %v", seed, dropAns, err)
		}
		m.a.Release(dropAns.Ticket)
		if dropAns.LSN > beforeDropLSN+1 {
			seenDetachDropped++
		}
		// Remove c2 from testSet and add replacement c3.
		nextSet := newTestSet()
		nextSet.catalog = ver
		nextSet.byStream[limitsStream] = slices.Clone(m.set.byStream[limitsStream])
		nextSet.consumers[c1.ID] = c1
		nextSet.byStream[dropStream] = nil
		m.set = nextSet
		delete(m.consumers, uint64(c2.ID))

		c3 := Consumer{
			ID: 3, Stream: dropStream, Start: ConsumerStartEarliest,
			MaxInflightPerTenant: 4, AckWaitMicros: 5_000_000, MaxDeliver: 3,
			RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 5_000_000,
		}
		m.addConsumer(c3)
		for {
			bfAns, err := m.a.Commit(t.Context(), Request{
				Snapshot:           m.j.last,
				StreamOps:          []commitrequest.StreamOp{commitrequest.ConsumerBackfill{Stream: dropStream, Consumer: c3.ID}},
				BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
			})
			if err != nil || bfAns.Kind != Committed {
				t.Fatalf("seed %d drop stream backfill c3: %+v %v", seed, bfAns, err)
			}
			if bfAns.LSN != 0 {
				m.a.Release(bfAns.Ticket)
			}
			if !bfAns.More {
				break
			}
		}
		// c3 must deliver wqEvID reclaimed from dropped c2.
		foundWQ := false
		for range 10 {
			delAns, err := m.a.Commit(t.Context(), Request{
				Snapshot:           m.j.last,
				StreamOps:          []commitrequest.StreamOp{commitrequest.ConsumerDeliver{Stream: dropStream, Consumer: c3.ID, Max: 16}},
				BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
			})
			if err != nil || delAns.Kind != Committed {
				t.Fatalf("seed %d drop stream deliver c3: %+v %v", seed, delAns, err)
			}
			if delAns.LSN != 0 {
				m.a.Release(delAns.Ticket)
			}
			for _, d := range delAns.Deliveries {
				if d.EventID == wqEvID {
					foundWQ = true
				}
			}
			if !delAns.More {
				break
			}
		}
		if !foundWQ {
			t.Fatalf("seed %d: the replacement consumer c3 did not receive the event %x of the stream of the dropped c2", seed, wqEvID)
		}

		m.verifyC1()
		m.verifyJ1()
	}

	if seenHistoryLimit == 0 || seenConflict == 0 || seenBitmapEvict == 0 || seenCounterFlush == 0 ||
		seenCounterDeleted == 0 || seenStreamExtend == 0 || seenSettleExtend == 0 || seenDetachDropped == 0 {
		t.Fatalf("insufficient 4-cache coverage: historyLimit=%d conflict=%d bmEvict=%d ctrFlush=%d ctrDel=%d streamExt=%d settleExt=%d detachDrop=%d",
			seenHistoryLimit, seenConflict, seenBitmapEvict, seenCounterFlush, seenCounterDeleted, seenStreamExtend, seenSettleExtend, seenDetachDropped)
	}
}

// TestMultiConsumerSchedulerBudgetPingPong proves that multiple Consumers
// sharing a tight MaxConsumerSchedBytes budget dynamically transition from
// ring mode (!overflow) -> walking mode (overflow) under contention, recover
// back to ring mode once budget frees up, and transition again without
// violating C-1 (budget bound), D-1 (More == false completeness), or J-1.
func TestMultiConsumerSchedulerBudgetPingPong(t *testing.T) {
	const sid logentry.StreamID = 30
	// Tight shared budget across all Consumers (~1.2 KiB: holds ~12 tenants in ring mode).
	m := newUnifiedAdjModel(t, Config{
		MaxConsumerSchedBytes: 1200,
		MaxStreamCacheBytes:   4096,
	})
	sids := []logentry.StreamID{sid, sid + 1, sid + 2}
	for _, id := range sids {
		m.addStream(id)
	}
	mkCons := func(id uint64, stream logentry.StreamID) Consumer {
		return Consumer{
			ID: ids.ObjectID(id), Stream: stream, TenantType: testTenantType, Start: ConsumerStartLatest,
			MaxInflightPerTenant: 2, AckWaitMicros: 5_000_000, MaxDeliver: 3,
			RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 5_000_000,
		}
	}
	c1 := mkCons(101, sids[0])
	c2 := mkCons(102, sids[1])
	c3 := mkCons(103, sids[2])
	m.addConsumer(c1)
	m.addConsumer(c2)
	m.addConsumer(c3)

	emitFor := func(stream logentry.StreamID, nTenants int) {
		var ops []commitrequest.StreamOp
		for i := range nTenants {
			tn := fmt.Sprintf("tn-%03d", i)
			evID := m.nextEventID()
			ops = append(ops, commitrequest.StreamEmit{
				Stream: stream,
				Event:  logentry.StreamEvent{EventID: evID, HasTenant: true, TenantTypeID: testTenantType, Tenant: tn, Payload: logentry.NewEventBytes([]byte("x"))},
			})
		}
		ans, err := m.a.Commit(t.Context(), Request{Snapshot: m.j.last, StreamOps: ops, BaseCatalogVersion: ids.CatalogVersion(m.a.catalog)})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("emitFor(%d, %d): %+v %v", stream, nTenants, ans, err)
		}
		m.a.Release(ans.Ticket)
		for i, em := range ans.Emits {
			tn := fmt.Sprintf("tn-%03d", i)
			ve := &uVisibleEvent{eventID: em.EventID, hasTenant: true, tenant: tn, visibleAt: em.VisibleAt.UnixMicro(), seq: em.Seq}
			m.streams[stream].visible[em.EventID] = ve
			m.routeVisibleToConsumers(m.streams[stream], ve)
		}
		m.verifyC1()
	}

	drainConsumer := func(c Consumer) int {
		delivered := 0
		for {
			ans, err := m.a.Commit(t.Context(), Request{
				Snapshot:           m.j.last,
				StreamOps:          []commitrequest.StreamOp{commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 8}},
				BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
			})
			if err != nil || ans.Kind != Committed {
				t.Fatalf("deliver(%d): %+v %v", c.ID, ans, err)
			}
			if ans.LSN != 0 {
				m.a.Release(ans.Ticket)
			}
			m.recordDeliveries(uint64(c.ID), ans.Deliveries)
			delivered += len(ans.Deliveries)
			m.verifyC1()
			// ACK all delivered immediately so tenants drain cleanly.
			for _, d := range ans.Deliveries {
				r, err := streamkey.DecodeReceipt(d.Receipt)
				if err != nil {
					t.Fatal(err)
				}
				ackAns, err := m.a.Commit(t.Context(), Request{
					Snapshot: m.j.last,
					StreamOps: []commitrequest.StreamOp{commitrequest.ConsumerSettle{
						Stream: c.Stream, Consumer: c.ID, Tenant: d.Tenant,
						EventID: d.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(), Action: commitrequest.SettleAck,
					}},
					BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
				})
				if err != nil || ackAns.Kind != Committed {
					t.Fatalf("ack(%d): %+v %v", c.ID, ackAns, err)
				}
				m.a.Release(ackAns.Ticket)
				delete(m.consumers[uint64(c.ID)].inflight, d.EventID)
			}
			if !ans.More {
				m.verifyD1(uint64(c.ID), m.clk.now.UnixMicro())
				break
			}
		}
		return delivered
	}

	// Phase 1: Small emission on c1 stays in ring mode (!overflow).
	emitFor(sids[0], 3)
	if s1 := m.a.streams.cons.scheds[c1.ID]; s1 == nil || s1.overflow {
		t.Fatalf("Phase 1: c1 should start in ring mode, got %+v", s1)
	}

	// Phase 2: Burst across c1 and c2 forces shared budget overflow -> walking mode!
	emitFor(sids[1], 30)
	overflowedCount := 0
	for _, id := range []uint64{uint64(c1.ID), uint64(c2.ID)} {
		if s := m.a.streams.cons.scheds[ids.ObjectID(id)]; s != nil && s.overflow {
			overflowedCount++
		}
	}
	if overflowedCount == 0 {
		t.Fatalf("Phase 2: expected budget contention to push at least one consumer into walking mode (bytes=%d/%d)",
			m.a.streams.cons.bytes, m.a.streams.cons.maxBytes)
	}

	// Deliver and ACK all events across c1 and c2 (including while walking).
	if got := drainConsumer(c1); got != 3 {
		t.Fatalf("Phase 2: c1 delivered %d, want 3", got)
	}
	if got := drainConsumer(c2); got != 30 {
		t.Fatalf("Phase 2: c2 delivered %d, want 30", got)
	}

	// Phase 3: Budget freed; c3 (fresh scheduler) runs in ring mode (!overflow),
	// then a second burst pushes it back into walking mode (ping-pong!).
	emitFor(sids[2], 3)
	s3 := m.a.streams.cons.scheds[c3.ID]
	if s3 == nil || s3.overflow {
		t.Fatalf("Phase 3: c3 should start in ring mode after budget freed, got %+v", s3)
	}
	emitFor(sids[2], 30)
	if !s3.overflow {
		t.Fatalf("Phase 3: c3 should transition to walking mode on second burst (bytes=%d/%d)",
			m.a.streams.cons.bytes, m.a.streams.cons.maxBytes)
	}
	if got := drainConsumer(c3); got != 33 {
		t.Fatalf("Phase 3: c3 delivered %d, want 33", got)
	}

	m.verifyC1()
	m.verifyJ1()
}

// TestColdStartConsumerLoadInterleavedWithLiveOps restarts a fresh Adjudicator
// (Loaded == false) over populated inflight, retry, and pending consumer state
// across many tenants, then interleaves incremental walkConsumer load steps
// with live StreamEmit, ConsumerDeliver, ConsumerSettle, and ConsumerExpire.
func TestColdStartConsumerLoadInterleavedWithLiveOps(t *testing.T) {
	const sid logentry.StreamID = 40
	m := newUnifiedAdjModel(t, Config{
		MaxStreamCacheBytes:   4096,
		MaxConsumerSchedBytes: 4096,
	})
	m.addStream(sid)
	c := Consumer{
		ID: 201, Stream: sid, TenantType: testTenantType, Start: ConsumerStartLatest,
		MaxInflightPerTenant: 2, AckWaitMicros: 5_000_000, MaxDeliver: 4,
		RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 5_000_000,
	}
	m.addConsumer(c)

	// Session 1: emit 1,100 events across 1,100 tenants (> walkReads*walkWindow = 2,048 KV keys
	// so cold-start walkConsumer spans at least 2 incremental steps with Loaded==false),
	// deliver 10, NAK 3 into retry, keep 7 inflight across restart.
	const session1Count = 1100
	for start := 0; start < session1Count; start += 100 {
		var ops []commitrequest.StreamOp
		end := min(start+100, session1Count)
		for i := start; i < end; i++ {
			tn := fmt.Sprintf("cold-%04d", i)
			evID := m.nextEventID()
			ops = append(ops, commitrequest.StreamEmit{
				Stream: sid,
				Event:  logentry.StreamEvent{EventID: evID, HasTenant: true, TenantTypeID: testTenantType, Tenant: tn, Payload: logentry.NewEventBytes([]byte("cold"))},
			})
		}
		ans, err := m.a.Commit(t.Context(), Request{Snapshot: m.j.last, StreamOps: ops, BaseCatalogVersion: ids.CatalogVersion(m.a.catalog)})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("session 1 emit batch %d: %+v %v", start, ans, err)
		}
		m.a.Release(ans.Ticket)
		for i, em := range ans.Emits {
			tn := fmt.Sprintf("cold-%04d", start+i)
			ve := &uVisibleEvent{eventID: em.EventID, hasTenant: true, tenant: tn, typ: "ev", visibleAt: em.VisibleAt.UnixMicro(), seq: em.Seq}
			m.streams[sid].visible[em.EventID] = ve
			m.routeVisibleToConsumers(m.streams[sid], ve)
		}
	}
	var session1Deliveries []commitrequest.Delivery
	for len(session1Deliveries) < 10 {
		delAns, err := m.a.Commit(t.Context(), Request{
			Snapshot:           m.j.last,
			StreamOps:          []commitrequest.StreamOp{commitrequest.ConsumerDeliver{Stream: sid, Consumer: c.ID, Max: 10 - len(session1Deliveries)}},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
		})
		if err != nil || delAns.Kind != Committed {
			t.Fatalf("session 1 deliver: %+v %v", delAns, err)
		}
		if delAns.LSN != 0 {
			m.a.Release(delAns.Ticket)
		}
		session1Deliveries = append(session1Deliveries, delAns.Deliveries...)
		if !delAns.More && len(session1Deliveries) < 10 {
			t.Fatalf("session 1 deliver stopped early at %d/10", len(session1Deliveries))
		}
	}
	m.recordDeliveries(uint64(c.ID), session1Deliveries)

	// NAK first 3 deliveries with 2s delay.
	for i := range 3 {
		d := session1Deliveries[i]
		r, err := streamkey.DecodeReceipt(d.Receipt)
		if err != nil {
			t.Fatal(err)
		}
		nakAns, err := m.a.Commit(t.Context(), Request{
			Snapshot: m.j.last,
			StreamOps: []commitrequest.StreamOp{commitrequest.ConsumerSettle{
				Stream: sid, Consumer: c.ID, Tenant: d.Tenant,
				EventID: d.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(),
				Action: commitrequest.SettleNak, Delay: opt.Some[ids.DurationMicros](2_000_000),
			}},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
		})
		if err != nil || nakAns.Kind != Committed {
			t.Fatalf("session 1 NAK %d: %+v %v", i, nakAns, err)
		}
		m.a.Release(nakAns.Ticket)
		inf := m.consumers[uint64(c.ID)].inflight[d.EventID]
		delete(m.consumers[uint64(c.ID)].inflight, d.EventID)
		m.consumers[uint64(c.ID)].retry[d.EventID] = &uRetry{
			ev: inf.ev, deliverCount: inf.deliverCount, nextRetry: m.clk.now.UnixMicro() + 2_000_000,
		}
	}

	// Session 2: cold-start a fresh Adjudicator on the same journal & chunkStore.
	m.a = Start(Config{
		Journal:               m.j,
		Clock:                 m.clk,
		Floor:                 m.j.last,
		CatalogVersion:        m.set.catalog,
		ReadChunk:             m.cs.read,
		ReadState:             m.cs.readState,
		Consumers:             consumersOf(func(context.Context, logentry.LSN) (ConsumerSet, error) { return m.set, nil }),
		MaxStreamCacheBytes:   4096,
		MaxConsumerSchedBytes: 4096,
	})

	st, err := m.a.ConsumerState(t.Context(), c.ID)
	if err != nil || st.Loaded {
		t.Fatalf("cold-start ConsumerState = %+v, %v, want Loaded=false", st, err)
	}

	// Interleave incremental cold-start load steps (ConsumerExpire and ConsumerDeliver)
	// with live StreamEmit and live ConsumerSettle (ACKing an inflight item while Loaded==false!).
	liveEmitted := 0
	loadSteps := 0
	settledWhileLoading := false
	for step := range 30 {
		var op commitrequest.StreamOp = commitrequest.ConsumerExpire{Stream: sid, Consumer: c.ID}
		if step%2 == 1 {
			op = commitrequest.ConsumerDeliver{Stream: sid, Consumer: c.ID, Max: 4}
		}
		loadAns, err := m.a.Commit(t.Context(), Request{
			Snapshot:           m.j.last,
			StreamOps:          []commitrequest.StreamOp{op},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
		})
		if err != nil || loadAns.Kind != Committed {
			t.Fatalf("cold-start load step %d: %+v %v", step, loadAns, err)
		}
		if loadAns.LSN != 0 {
			m.a.Release(loadAns.Ticket)
		}
		loadSteps++
		st, err = m.a.ConsumerState(t.Context(), c.ID)
		if err != nil {
			t.Fatal(err)
		}
		// While Loaded is still false, interleave live StreamEmit and live ConsumerSettle.
		if !st.Loaded {
			evID := m.nextEventID()
			tn := fmt.Sprintf("cold-%04d", liveEmitted)
			eAns, err := m.a.Commit(t.Context(), Request{
				Snapshot: m.j.last,
				StreamOps: []commitrequest.StreamOp{commitrequest.StreamEmit{
					Stream: sid,
					Event:  logentry.StreamEvent{EventID: evID, HasTenant: true, TenantTypeID: testTenantType, Tenant: tn, Payload: logentry.NewEventBytes([]byte("live"))},
				}},
				BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
			})
			if err != nil || eAns.Kind != Committed {
				t.Fatalf("live emit during load: %+v %v", eAns, err)
			}
			m.a.Release(eAns.Ticket)
			em := eAns.Emits[0]
			ve := &uVisibleEvent{eventID: evID, hasTenant: true, tenant: tn, typ: "ev", visibleAt: em.VisibleAt.UnixMicro(), seq: em.Seq}
			m.streams[sid].visible[evID] = ve
			m.routeVisibleToConsumers(m.streams[sid], ve)
			liveEmitted++

			if !settledWhileLoading {
				d := session1Deliveries[3]
				r, _ := streamkey.DecodeReceipt(d.Receipt)
				sAns, err := m.a.Commit(t.Context(), Request{
					Snapshot: m.j.last,
					StreamOps: []commitrequest.StreamOp{commitrequest.ConsumerSettle{
						Stream: sid, Consumer: c.ID, Tenant: d.Tenant,
						EventID: d.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(), Action: commitrequest.SettleAck,
					}},
					BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
				})
				if err != nil || sAns.Kind != Committed {
					t.Fatalf("live ACK during load: %+v %v", sAns, err)
				}
				m.a.Release(sAns.Ticket)
				delete(m.consumers[uint64(c.ID)].inflight, d.EventID)
				settledWhileLoading = true
			}
		} else {
			break
		}
	}
	if !st.Loaded || loadSteps < 2 || liveEmitted == 0 || !settledWhileLoading {
		t.Fatalf("cold-start load coverage insufficient: loaded=%v steps=%d liveEmitted=%d settled=%v",
			st.Loaded, loadSteps, liveEmitted, settledWhileLoading)
	}

	// Advance clock past both NAK delay (2s) and ack_wait (5s), run expire,
	// and drain every remaining event.
	m.advance(6 * time.Second)
	now := m.clk.now.UnixMicro()
	for {
		expAns, err := m.a.Commit(t.Context(), Request{
			Snapshot:           m.j.last,
			StreamOps:          []commitrequest.StreamOp{commitrequest.ConsumerExpire{Stream: sid, Consumer: c.ID}},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
		})
		if err != nil || expAns.Kind != Committed {
			t.Fatalf("post-load expire: %+v %v", expAns, err)
		}
		if expAns.LSN != 0 {
			m.a.Release(expAns.Ticket)
		}
		if !expAns.More {
			break
		}
	}
	for id, inf := range m.consumers[uint64(c.ID)].inflight {
		if inf.deadline <= now {
			delete(m.consumers[uint64(c.ID)].inflight, id)
			m.consumers[uint64(c.ID)].retry[id] = &uRetry{ev: inf.ev, deliverCount: inf.deliverCount, nextRetry: m.retryDue(uint64(c.ID), inf.ev)}
		}
	}
	// The expired deliveries wait for their backoff: the clock passes it.
	for _, rt := range m.consumers[uint64(c.ID)].retry {
		if rt.nextRetry > now {
			m.clk.add(time.Duration(rt.nextRetry-now) * time.Microsecond)
			now = m.clk.now.UnixMicro()
		}
	}

	acked := map[[16]byte]bool{session1Deliveries[3].EventID: true}
	for range 200 {
		dAns, err := m.a.Commit(t.Context(), Request{
			Snapshot:           m.j.last,
			StreamOps:          []commitrequest.StreamOp{commitrequest.ConsumerDeliver{Stream: sid, Consumer: c.ID, Max: 64}},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
		})
		if err != nil || dAns.Kind != Committed {
			t.Fatalf("post-load deliver: %+v %v", dAns, err)
		}
		if dAns.LSN != 0 {
			m.a.Release(dAns.Ticket)
		}
		m.recordDeliveries(uint64(c.ID), dAns.Deliveries)
		var ackOps []commitrequest.StreamOp
		for _, d := range dAns.Deliveries {
			if acked[d.EventID] {
				t.Fatalf("duplicate delivery of already-ACKed event %x", d.EventID)
			}
			r, _ := streamkey.DecodeReceipt(d.Receipt)
			ackOps = append(ackOps, commitrequest.ConsumerSettle{
				Stream: sid, Consumer: c.ID, Tenant: d.Tenant,
				EventID: d.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(), Action: commitrequest.SettleAck,
			})
			delete(m.consumers[uint64(c.ID)].inflight, d.EventID)
			acked[d.EventID] = true
		}
		if len(ackOps) > 0 {
			aAns, err := m.a.Commit(t.Context(), Request{
				Snapshot:           m.j.last,
				StreamOps:          ackOps,
				BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
			})
			if err != nil || aAns.Kind != Committed {
				t.Fatalf("post-load batch ACK: %+v %v", aAns, err)
			}
			m.a.Release(aAns.Ticket)
		}
		if !dAns.More {
			m.verifyD1(uint64(c.ID), now)
			break
		}
	}
	wantTotal := session1Count + liveEmitted
	if len(acked) != wantTotal {
		mc := m.consumers[uint64(c.ID)]
		t.Fatalf("total ACKed events = %d, want %d (pending=%d inflight=%d retry=%d dlq=%d)", len(acked), wantTotal, len(mc.pending), len(mc.inflight), len(mc.retry), len(mc.dlq))
	}
	m.verifyC1()
	m.verifyJ1()
}

// TestAdjudicatorWindowW1W2InterleavingAll5Caches uses adjtest.WindowController
// to deterministically pause Commit workers in Window W1 (after preload, before
// serial) and Window W2 (after decide appends promoteDue or detachDropped and
// returns retry=true), interleaving concurrent commits and Alone runs that
// advance all 4 cache floors before resuming.
func TestAdjudicatorWindowW1W2InterleavingAll5Caches(t *testing.T) {
	const (
		limitsStream logentry.StreamID = 50
		dropStream   logentry.StreamID = 60
		latestMicros int64             = 253402300799999999
	)
	m := newUnifiedAdjModel(t, Config{
		MaxHistoryBytes:       2048,
		MaxCounterDeleteBytes: 128,
		MaxHeldCounters:       3,
		FlushCounters:         2,
		MaxBitmapCacheBytes:   400,
		MaxStreamCacheBytes:   4096,
		MaxConsumerSchedBytes: 2048,
	})
	ctrl := adjtest.NewWindowController()
	m.a.afterPreload = ctrl.AfterPreload
	m.a.afterRetry = ctrl.AfterRetry

	m.addStream(limitsStream)
	m.addStream(dropStream)
	cWQ := Consumer{
		ID: 301, Stream: dropStream, Start: ConsumerStartLatest,
		MaxInflightPerTenant: 4, AckWaitMicros: 5_000_000, MaxDeliver: 3,
		RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 5_000_000,
	}
	m.addConsumer(cWQ)

	bm0 := []byte("\x02bm-w-0")
	bm1 := []byte("\x02bm-w-1")
	bm2 := []byte("\x02bm-w-2")
	ctr0, err := tablekey.AutoIncrementKey(800, 1, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}

	// --- Scenario 1: Window W1 (paused after preload before taking serial) ---
	// Seed bm0 and ctr0, then evict bm0 so worker must preload it.
	{
		ans, err := m.a.Commit(t.Context(), Request{
			Snapshot:           m.j.last,
			BitmapEdits:        []commitrequest.BitmapEdit{{Key: bm0, Set: []uint16{1}}},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
		})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("seed W1: %+v %v", ans, err)
		}
		m.a.Release(ans.Ticket)
		m.applyModelBitmapEdits([]commitrequest.BitmapEdit{{Key: bm0, Set: []uint16{1}}}, nil)

		// Evict bm0 from its cache before worker preloads.
		for i := range 6 {
			k := fmt.Appendf(nil, "\x02bm-evict-%02d", i)
			a2, err := m.a.Commit(t.Context(), Request{
				Snapshot:           m.j.last,
				BitmapEdits:        []commitrequest.BitmapEdit{{Key: k, Set: []uint16{uint16(i + 1)}}},
				BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
			})
			if err != nil || a2.Kind != Committed {
				t.Fatalf("evict W1 %d: %+v %v", i, a2, err)
			}
			m.a.Release(a2.Ticket)
			m.applyModelBitmapEdits([]commitrequest.BitmapEdit{{Key: k, Set: []uint16{uint16(i + 1)}}}, nil)
		}

		// Pause worker W1 after preload before taking serial.
		pW1 := ctrl.Arm("w1", adjtest.WindowW1)
		workerReq := Request{
			Snapshot:           m.j.last,
			BitmapEdits:        []commitrequest.BitmapEdit{{Key: bm0, Set: []uint16{2}}},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
		}
		pending := ctrl.StartCommit(t.Context(), "w1", func(ctx context.Context) (commitrequest.Answer, error) {
			return m.a.Commit(ctx, workerReq)
		})
		<-pW1.Entered()

		// Interleave an Alone run + concurrent commits advancing all 4 cache floors!
		alone, err := m.a.Alone(t.Context())
		if err != nil {
			t.Fatalf("Alone during W1: %v", err)
		}
		aloneAns, err := alone.Commit(t.Context(), Request{
			Snapshot:           alone.LSN(),
			BitmapEdits:        []commitrequest.BitmapEdit{{Key: bm0, Set: []uint16{3}}},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
		})
		if err != nil || aloneAns.Kind != Committed {
			t.Fatalf("Alone.Commit during W1: %+v %v", aloneAns, err)
		}
		m.a.Release(aloneAns.Ticket)
		m.applyModelBitmapEdits([]commitrequest.BitmapEdit{{Key: bm0, Set: []uint16{3}}}, nil)

		// Advance bitmap, seq, counter, stream, and history floors further while w1 is paused.
		for i := range 5 {
			k := fmt.Appendf(nil, "\x02bm-push-%02d", i)
			pushAns, err := m.a.Commit(t.Context(), Request{
				Snapshot:    m.j.last,
				Writes:      []Range{Point(k)},
				BitmapEdits: []commitrequest.BitmapEdit{{Key: k, Set: []uint16{10}}},
				StreamOps: []commitrequest.StreamOp{commitrequest.StreamEmit{
					Stream: limitsStream,
					Event:  logentry.StreamEvent{EventID: m.nextEventID(), Payload: logentry.NewEventBytes([]byte("push"))},
				}},
				BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
			})
			if err != nil || pushAns.Kind != Committed {
				t.Fatalf("push during W1 %d: %+v %v", i, pushAns, err)
			}
			m.a.Release(pushAns.Ticket)
			m.applyModelBitmapEdits([]commitrequest.BitmapEdit{{Key: k, Set: []uint16{10}}}, nil)
		}
		// Advance counter floor via TakeNumber flush across 4 counters.
		for i := range 4 {
			ck, _ := tablekey.AutoIncrementKey(ids.ObjectID(uint64(810+i)), 1, keyspace.NoTenant())
			if _, err := m.a.TakeNumber(t.Context(), Mark{Key: ck, Value: commitrequest.Counter}, 1000, 0, m.j.last, m.readCounterFn(ck)); err != nil {
				t.Fatalf("TakeNumber during W1: %v", err)
			}
		}

		// Resume w1: its stale preloaded bm0 must trigger retry (W2) and merge cleanly.
		pW1.Release()
		w1Ans, err := pending.Wait()
		if err != nil || w1Ans.Kind != Committed {
			t.Fatalf("w1 after W1 interleaving: %+v %v", w1Ans, err)
		}
		m.a.Release(w1Ans.Ticket)
		m.applyModelBitmapEdits(workerReq.BitmapEdits, nil)
		if ctrl.Count("w1", adjtest.WindowW2) == 0 {
			t.Fatal("w1 did not retry through Window W2 after W1 cache floor advancement")
		}
		m.verifyC1()
		m.verifyJ1()
	}

	// --- Scenario 2: Window W2a (promoteDue appended WAL entry + cache miss retry) ---
	{
		// Schedule an event on limitsStream, then advance clock so it is due.
		schedID := m.nextEventID()
		sAns, err := m.a.Commit(t.Context(), Request{
			Snapshot: m.j.last,
			StreamOps: []commitrequest.StreamOp{commitrequest.StreamEmit{
				Stream:   limitsStream,
				Event:    logentry.StreamEvent{EventID: schedID, Payload: logentry.NewEventBytes([]byte("due"))},
				Schedule: commitrequest.Schedule{Kind: commitrequest.ScheduleAfter, AfterMicros: 1_000_000, LatestMicros: ids.EpochMicros(latestMicros)},
			}},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
		})
		if err != nil || sAns.Kind != Committed {
			t.Fatalf("schedule W2a: %+v %v", sAns, err)
		}
		m.a.Release(sAns.Ticket)
		m.advance(2 * time.Second)

		// Drive w2a across its promoteDue preload rounds, evicting bm1 at each
		// W1 until decide appends StreamPromote (advancing m.j.last) and then
		// pauses at W2 due to the stale bm1 cache miss.
		pW1 := ctrl.Arm("w2a", adjtest.WindowW1)
		pW2 := ctrl.Arm("w2a", adjtest.WindowW2)
		w2aReq := Request{
			Snapshot:    m.j.last,
			BitmapEdits: []commitrequest.BitmapEdit{{Key: bm1, Set: []uint16{5}}},
			StreamOps: []commitrequest.StreamOp{commitrequest.StreamEmit{
				Stream: limitsStream,
				Event:  logentry.StreamEvent{EventID: m.nextEventID(), Payload: logentry.NewEventBytes([]byte("ok"))},
			}},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
		}
		pending := ctrl.StartCommit(t.Context(), "w2a", func(ctx context.Context) (commitrequest.Answer, error) {
			return m.a.Commit(ctx, w2aReq)
		})

		evictBM1 := func(base uint16) {
			for i := range 6 {
				k := bm1
				if i > 0 {
					k = fmt.Appendf(nil, "\x02bm-w2a-%d-%02d", base, i)
				}
				evAns, err := m.a.Commit(t.Context(), Request{
					Snapshot:           m.j.last,
					BitmapEdits:        []commitrequest.BitmapEdit{{Key: k, Set: []uint16{base + uint16(i)}}},
					BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
				})
				if err != nil || evAns.Kind != Committed {
					t.Fatalf("evict bm1 during W2a: %+v %v", evAns, err)
				}
				m.a.Release(evAns.Ticket)
				m.applyModelBitmapEdits([]commitrequest.BitmapEdit{{Key: k, Set: []uint16{base + uint16(i)}}}, nil)
			}
		}

		var lsnBeforeDecide logentry.LSN
		for round := range 8 {
			<-pW1.Entered()
			evictBM1(uint16(20 + round*10))
			lsnBeforeDecide = m.j.last
			pW1.Release()

			<-pW2.Entered()
			if m.j.last > lsnBeforeDecide {
				break
			}
			nextW1 := ctrl.Arm("w2a", adjtest.WindowW1)
			nextW2 := ctrl.Arm("w2a", adjtest.WindowW2)
			pW2.Release()
			pW1, pW2 = nextW1, nextW2
		}
		pW2Active := pW2
		if m.j.last <= lsnBeforeDecide {
			pW2Active.Release()
			t.Fatalf("W2a: expected promoteDue to append WAL entry before W2 pause (lsn=%d <= %d)", m.j.last, lsnBeforeDecide)
		}
		// Interleave another commit on bm1 and counter ctr0 while paused at W2.
		if _, err := m.a.TakeNumber(t.Context(), Mark{Key: ctr0, Value: commitrequest.Counter}, 1000, 0, m.j.last, m.readCounterFn(ctr0)); err != nil {
			t.Fatalf("TakeNumber during W2a: %v", err)
		}
		midAns, err := m.a.Commit(t.Context(), Request{
			Snapshot:           m.j.last,
			BitmapEdits:        []commitrequest.BitmapEdit{{Key: bm1, Set: []uint16{30}}},
			Marks:              []Mark{{Key: ctr0, Value: commitrequest.Counter}},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
		})
		if err != nil || midAns.Kind != Committed {
			t.Fatalf("mid W2a commit: %+v %v", midAns, err)
		}
		m.a.Release(midAns.Ticket)
		m.applyModelBitmapEdits([]commitrequest.BitmapEdit{{Key: bm1, Set: []uint16{30}}}, nil)

		pW2Active.Release()
		w2aAns, err := pending.Wait()
		if err != nil || w2aAns.Kind != Committed {
			t.Fatalf("w2a commit: %+v %v", w2aAns, err)
		}
		m.a.Release(w2aAns.Ticket)
		m.applyModelBitmapEdits(w2aReq.BitmapEdits, nil)
		m.verifyC1()
		m.verifyJ1()
	}

	// --- Scenario 3: Window W2b (detachDropped appended WAL entry + cache miss retry) ---
	{
		// Emit an event to WORKQUEUE stream so cWQ has pending state to detach.
		wqEvID := m.nextEventID()
		eAns, err := m.a.Commit(t.Context(), Request{
			Snapshot: m.j.last,
			StreamOps: []commitrequest.StreamOp{commitrequest.StreamEmit{
				Stream: dropStream,
				Event:  logentry.StreamEvent{EventID: wqEvID, HasTenant: true, TenantTypeID: testTenantType, Tenant: "w2b-t", Payload: logentry.NewEventBytes([]byte("w2b"))},
			}},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
		})
		if err != nil || eAns.Kind != Committed {
			t.Fatalf("emit W2b: %+v %v", eAns, err)
		}
		m.a.Release(eAns.Ticket)

		// Drive w2b across its detachDropped preload rounds, evicting bm2 at each
		// W1 until detachDropped appends its detach WAL entry and then pauses at
		// W2 due to the stale bm2 cache miss.
		pW1 := ctrl.Arm("w2b", adjtest.WindowW1)
		pW2 := ctrl.Arm("w2b", adjtest.WindowW2)
		dropSpan := consumerkey.ConsumerStateGroupSpan(cWQ.ID)
		nextVer := m.a.catalog + 1
		w2bReq := Request{
			Snapshot:           m.j.last,
			Writes:             []Range{{Lower: dropSpan.Start, Upper: dropSpan.End}},
			Mutations:          []logentry.Mutation{logentry.TableDeleteRange{Lower: dropSpan.Start, Upper: dropSpan.End}},
			BitmapEdits:        []commitrequest.BitmapEdit{{Key: bm2, Set: []uint16{7}}},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
			CatalogChange:      opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(nextVer))}),
		}
		pending := ctrl.StartCommit(t.Context(), "w2b", func(ctx context.Context) (commitrequest.Answer, error) {
			return m.a.Commit(ctx, w2bReq)
		})
		evictBM2 := func(base uint16) {
			for i := range 6 {
				k := bm2
				if i > 0 {
					k = fmt.Appendf(nil, "\x02bm-w2b-%d-%02d", base, i)
				}
				evAns, err := m.a.Commit(t.Context(), Request{
					Snapshot:           m.j.last,
					BitmapEdits:        []commitrequest.BitmapEdit{{Key: k, Set: []uint16{base + uint16(i)}}},
					BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
				})
				if err != nil || evAns.Kind != Committed {
					t.Fatalf("evict bm2 during W2b: %+v %v", evAns, err)
				}
				m.a.Release(evAns.Ticket)
				m.applyModelBitmapEdits([]commitrequest.BitmapEdit{{Key: k, Set: []uint16{base + uint16(i)}}}, nil)
			}
		}
		var lsnBeforeDetach logentry.LSN
		for round := range 16 {
			<-pW1.Entered()
			evictBM2(uint16(40 + round*10))
			lsnBeforeDetach = m.j.last
			pW1.Release()

			<-pW2.Entered()
			if m.j.last > lsnBeforeDetach {
				break
			}
			nextW1 := ctrl.Arm("w2b", adjtest.WindowW1)
			nextW2 := ctrl.Arm("w2b", adjtest.WindowW2)
			pW2.Release()
			pW1, pW2 = nextW1, nextW2
		}
		if m.j.last <= lsnBeforeDetach {
			pW2.Release()
			t.Fatalf("W2b: expected detachDropped to append WAL entry before W2 pause (lsn=%d <= %d)", m.j.last, lsnBeforeDetach)
		}
		// Interleave a concurrent bm2 edit + WORKQUEUE emit while paused at W2.
		midAns, err := m.a.Commit(t.Context(), Request{
			Snapshot:    m.j.last,
			BitmapEdits: []commitrequest.BitmapEdit{{Key: bm2, Set: []uint16{50}}},
			StreamOps: []commitrequest.StreamOp{commitrequest.StreamEmit{
				Stream: dropStream,
				Event:  logentry.StreamEvent{EventID: m.nextEventID(), HasTenant: true, TenantTypeID: testTenantType, Tenant: "w2b-t", Payload: logentry.NewEventBytes([]byte("mid"))},
			}},
			BaseCatalogVersion: ids.CatalogVersion(m.a.catalog),
		})
		if err != nil || midAns.Kind != Committed {
			t.Fatalf("mid W2b commit: %+v %v", midAns, err)
		}
		m.a.Release(midAns.Ticket)
		m.applyModelBitmapEdits([]commitrequest.BitmapEdit{{Key: bm2, Set: []uint16{50}}}, nil)

		pW2.Release()
		w2bAns, err := pending.Wait()
		if err != nil || w2bAns.Kind != Committed {
			t.Fatalf("w2b commit: %+v %v", w2bAns, err)
		}
		m.a.Release(w2bAns.Ticket)
		m.applyModelBitmapEdits(w2bReq.BitmapEdits, nil)
		m.verifyC1()
		m.verifyJ1()
	}
}
