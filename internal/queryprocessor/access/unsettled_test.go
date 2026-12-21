package access

import (
	"bytes"
	"cmp"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

const unsettledConsumerID = 91

// unsettledEventsOf are the events count of the model of each test: more
// than two chunks of keys of one index, so that a read takes several.
const unsettledEventsOf = 3*unsettledChunk + 11

// modelEvent is an unsettled event of the model of the state of a
// Consumer: its band, its state (0 for an event that waits for a
// delivery), the time of its next change, and its ordering key, or "" for
// none.
type modelEvent struct {
	seq   uint64
	band  consumerkey.ConsumerBand
	state consumerkey.ConsumerDeliveryState
	due   int64
	key   string
}

// unsettledModel returns the unsettled events of the model, with seeded
// random states, times, ordering keys, and bands. Many events have one
// time, so that seq orders them.
func unsettledModel(seed uint64) []modelEvent {
	r := rand.New(rand.NewPCG(seed, 1))
	keys := []string{"", "a", "b", "c"}
	var out []modelEvent
	for seq := uint64(1); seq <= unsettledEventsOf; seq++ {
		e := modelEvent{seq: seq, state: consumerkey.ConsumerDeliveryState(r.IntN(4)), key: keys[r.IntN(len(keys))]}
		if r.IntN(4) == 0 {
			e.band = consumerkey.BandOutOfStream
		}
		if e.state != 0 {
			e.due = 1000 + int64(r.IntN(20))
		}
		out = append(out, e)
	}
	return out
}

// noReadTxn is a transaction of the state of a Consumer that fails the test
// on each read that the transaction records.
type noReadTxn struct {
	*streamMemTxn
	t *testing.T
}

func (noReadTxn) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (noReadTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func (m noReadTxn) Get(catalog.ReadSource, []byte) ([]byte, bool, error) {
	m.t.Error("the read of the unsettled events read a key through the transaction")
	return nil, false, nil
}

func (m noReadTxn) Scan(catalog.ReadSource, []byte, []byte, func(key, value []byte) error) error {
	m.t.Error("the read of the unsettled events scanned through the transaction")
	return nil
}

func (m noReadTxn) ScanReverse(catalog.ReadSource, []byte, []byte, func(key, value []byte) error) error {
	m.t.Error("the read of the unsettled events scanned through the transaction")
	return nil
}

func (m noReadTxn) RecordReadRange(catalog.ReadSource, []byte, []byte) error {
	m.t.Error("the read of the unsettled events recorded a range")
	return nil
}

func (m noReadTxn) RecordReadKey(catalog.ReadSource, []byte) error {
	m.t.Error("the read of the unsettled events recorded a key")
	return nil
}

// unsettledEventID returns the event ID of the event seq of the tenant
// number tn of a model.
func unsettledEventID(tn int, seq uint64) [16]byte {
	return [16]byte{0: byte(tn), 14: byte(seq >> 8), 15: byte(seq)}
}

// putUnsettled adds to tx the keys of the events es of the tenant kt, the
// tenant number tn, with their bytes at the positions from base.
func putUnsettled(t *testing.T, tx *streamMemTxn, kt keyspace.Tenant, tn int, base uint64, es []modelEvent) {
	t.Helper()
	put := func(key []byte, err error, value []byte) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		tx.keys[string(key)] = value
	}
	tid, has := kt.ID()
	for _, e := range es {
		id := unsettledEventID(tn, e.seq)
		data, err := logentry.EncodeStreamEvent(logentry.StreamEvent{EventID: id, Seq: 99, EmittedAt: 1, VisibleAt: 1, HasTenant: has, TenantTypeID: typestest.TenantTypeID, Tenant: tid, Payload: logentry.NewEventBytes(testPayload(t, kt, 10))})
		if err != nil {
			t.Fatal(err)
		}
		pos := base + e.seq
		tx.events[pos] = data
		place := consumerkey.ConsumerQueuePos{QueuedAt: ids.EpochMicros(int64(e.seq) * 10), EnqueueSeq: consumerkey.EnqueueSeq(e.seq)}
		ev := consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(pos), Size: uint32(len(data))}, Seq: ids.StreamSeq(e.seq), EmittedAt: 100, VisibleAt: 200, OrderingKey: optionalKey(e.key)}
		u := consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: id, Pos: ids.StreamPos(pos), Place: place})
		key, err := consumerkey.ConsumerUnsettledKey(unsettledConsumerID, kt, e.band, ids.StreamSeq(e.seq))
		put(key, err, u)
		if e.key != "" {
			key, err := consumerkey.ConsumerUnsettledByOrdKey(unsettledConsumerID, kt, e.band, e.key, ids.StreamSeq(e.seq))
			put(key, err, id[:])
		}
		if e.state == 0 {
			key, err := consumerkey.ConsumerPendingKey(unsettledConsumerID, kt, e.band, place, id)
			put(key, err, consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{Event: ev, DeliverCount: e.seq % 3, DeferCount: e.seq % 2, RedriveCount: e.seq}))
			continue
		}
		key, err = consumerkey.ConsumerActiveKey(unsettledConsumerID, kt, e.band, id)
		put(key, err, consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{Event: ev, State: e.state, DueAt: ids.EpochMicros(e.due), Place: place, DeliveredAt: 50, DeliverCount: e.seq, DeferCount: 2 * e.seq, RedriveCount: 3 * e.seq}))
		key, err = consumerkey.ConsumerStateDueKey(unsettledConsumerID, kt, e.band, e.state, ids.EpochMicros(e.due), ids.StreamSeq(e.seq))
		put(key, err, u)
	}
}

// newUnsettledTxn returns a transaction with the unsettled events es of each
// tenant of kts, and the Consumer of the events.
func newUnsettledTxn(t *testing.T, es []modelEvent, kts ...keyspace.Tenant) (noReadTxn, UnsettledOwner) {
	t.Helper()
	tx := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
	for i, kt := range kts {
		putUnsettled(t, tx, kt, i, 1000*uint64(i+1), es)
	}
	return noReadTxn{streamMemTxn: tx, t: t}, UnsettledOwner{ID: unsettledConsumerID, Stream: pageStreamID, Events: testEvents}
}

// want returns the events of es that the range rng takes, in the order of
// its index, or in the reverse order.
func (rng UnsettledRange) want(es []modelEvent, reverse bool) []modelEvent {
	var out []modelEvent
	for _, e := range es {
		ok := rng.seqIn(ids.StreamSeq(e.seq))
		if e.state == 0 {
			ok = ok && (rng.AllStates || rng.Pending) && !rng.DueLower.IsSome() && !rng.DueUpper.IsSome()
		} else {
			ok = ok && (rng.AllStates || slices.Contains(rng.States, e.state)) && rng.dueIn(ids.EpochMicros(e.due))
		}
		switch rng.Index {
		case UnsettledByOrderingKey:
			ok = ok && slices.Contains(rng.OrderingKeys, e.key)
		case UnsettledByState:
			ok = ok && e.state != 0
		case UnsettledBySeq:
		}
		if ok {
			out = append(out, e)
		}
	}
	slices.SortFunc(out, func(a, b modelEvent) int {
		switch rng.Index {
		case UnsettledByOrderingKey:
			return cmp.Or(cmp.Compare(a.key, b.key), cmp.Compare(a.seq, b.seq))
		case UnsettledByState:
			return cmp.Or(cmp.Compare(a.due, b.due), cmp.Compare(a.seq, b.seq))
		case UnsettledBySeq:
		}
		return cmp.Compare(a.seq, b.seq)
	})
	if reverse {
		slices.Reverse(out)
	}
	return out
}

// unsettledRanges are the ranges of the tests.
var unsettledRanges = []UnsettledRange{
	{AllStates: true},
	{AllStates: true, SeqLower: opt.Some[ids.StreamSeq](20), SeqUpper: opt.Some[ids.StreamSeq](150)},
	{Pending: true},
	{States: []consumerkey.ConsumerDeliveryState{consumerkey.StateDelivering, consumerkey.StateDeferred}, SeqUpper: opt.Some[ids.StreamSeq](100)},
	{States: []consumerkey.ConsumerDeliveryState{consumerkey.StateRetryWaiting}, DueLower: opt.Some[ids.EpochMicros](1005)},
	{Index: UnsettledByOrderingKey, AllStates: true, OrderingKeys: []string{"a"}},
	{Index: UnsettledByOrderingKey, AllStates: true, OrderingKeys: []string{"a", "c"}, SeqLower: opt.Some[ids.StreamSeq](9)},
	{Index: UnsettledByOrderingKey, Pending: true, OrderingKeys: []string{"b"}},
	{Index: UnsettledByState, States: []consumerkey.ConsumerDeliveryState{consumerkey.StateDelivering, consumerkey.StateRetryWaiting, consumerkey.StateDeferred}},
	{Index: UnsettledByState, States: []consumerkey.ConsumerDeliveryState{consumerkey.StateRetryWaiting, consumerkey.StateDeferred}, DueLower: opt.Some[ids.EpochMicros](1003), DueUpper: opt.Some[ids.EpochMicros](1015), SeqLower: opt.Some[ids.StreamSeq](30)},
}

// A read of the unsettled events of a tenant gives the events of the range
// in the order of its index, forward and in reverse, from both bands, and
// the values of the state of each event: its state, its times, and its
// counts. An event that waits for a delivery has no times, and the counts
// that it keeps for its next delivery. It reads
// more keys than one chunk, and records no read of the transaction.
func TestScanUnsettledGivesTheEventsOfTheRangeInTheOrderOfItsIndex(t *testing.T) {
	for _, seed := range []uint64{1, 2, 3} {
		es := unsettledModel(seed)
		kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
		tx, o := newUnsettledTxn(t, es, kt)
		for i, rng := range unsettledRanges {
			for _, reverse := range []bool{false, true} {
				var got []uint64
				_, err := ScanUnsettled(source.TransactionalEventScan(tx, tx), pageStatement(t), o, false, kt, rng, UnsettledPageOptions{Reverse: reverse}, func(v []types.Value, _ int) (PageAction, error) {
					seq := v[catalog.SeqColumn].AsUint64()
					got = append(got, seq)
					checkUnsettledValues(t, es[seq-1], v)
					return PageContinue, nil
				})
				if err != nil {
					t.Fatal(err)
				}
				var want []uint64
				for _, e := range rng.want(es, reverse) {
					want = append(want, e.seq)
				}
				if !slices.Equal(got, want) {
					t.Errorf("the seed %d, the range %d, reverse %v: the read gave %v, want %v", seed, i, reverse, got, want)
				}
			}
		}
	}
}

// checkUnsettledValues fails the test when the values v of the event e are
// not those of its state.
func checkUnsettledValues(t *testing.T, e modelEvent, v []types.Value) {
	t.Helper()
	base := catalog.EventSystemColumnCount
	if e.state == 0 {
		if v[base].AsString() != StatePending || !v[base+1].IsNull() || !v[base+2].IsNull() || v[base+3].AsUint64() != e.seq%3 || v[base+4].AsUint64() != e.seq%2 || v[base+5].AsUint64() != e.seq {
			t.Errorf("the event %d that waits for a delivery = %v, want PENDING, no times, the counts %d and %d, and the redrive count %d", e.seq, v[base:base+7], e.seq%3, e.seq%2, e.seq)
		}
		return
	}
	if v[base].AsString() != stateNames[e.state] || v[base+1].AsTimestamp().Micros() != 50 || v[base+2].AsTimestamp().Micros() != e.due ||
		v[base+3].AsUint64() != e.seq || v[base+4].AsUint64() != 2*e.seq || v[base+5].AsUint64() != 3*e.seq {
		t.Errorf("the event %d in process = %v, want %s due at %d with its counts", e.seq, v[base:base+7], stateNames[e.state], e.due)
	}
	if v[catalog.EmittedAtColumn].AsTimestamp().Micros() != 100 || v[catalog.VisibleAtColumn].AsTimestamp().Micros() != 200 || v[len(catalog.UnsettledSystemColumns())].AsString() != "acme" {
		t.Errorf("the event %d = %v, want the times of its state and its tenant", e.seq, v)
	}
}

// The pages of a read of the unsettled events of a tenant, each from the
// boundary of the page before in the order of the read, give the events of
// the range once each, in order, forward and backward: by seq, by one
// ordering key, and by due_at and then seq. The boundary is exclusive,
// and an inclusive one starts the page at it.
func TestScanUnsettledPagesGoOnFromTheirBoundary(t *testing.T) {
	es := unsettledModel(4)
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	tx, o := newUnsettledTxn(t, es, kt)
	for i, rng := range unsettledRanges {
		if rng.Index == UnsettledByOrderingKey && len(rng.OrderingKeys) > 1 {
			continue
		}
		for _, reverse := range []bool{false, true} {
			want := rng.want(es, reverse)
			var got []uint64
			opts := UnsettledPageOptions{Paged: true, Reverse: reverse}
			for pages := 0; ; pages++ {
				if pages > len(want)+1 {
					t.Fatalf("the range %d, reverse %v: the pages do not end", i, reverse)
				}
				var last []types.Value
				n := 0
				res, err := ScanUnsettled(source.TransactionalEventScan(tx, tx), pageStatement(t), o, false, kt, rng, opts, func(v []types.Value, _ int) (PageAction, error) {
					got = append(got, v[catalog.SeqColumn].AsUint64())
					last, n = v, n+1
					if n == 7 {
						return PageLookahead, nil
					}
					return PageContinue, nil
				})
				if err != nil {
					t.Fatal(err)
				}
				if !res.HasMore {
					break
				}
				b := UnsettledBoundary{Seq: ids.StreamSeq(last[catalog.SeqColumn].AsUint64())}
				if rng.Index == UnsettledByState {
					b.Due = ids.EpochMicros(last[catalog.EventSystemColumnCount+2].AsTimestamp().Micros())
				}
				opts.Boundary = opt.Some(b)
			}
			var wantSeqs []uint64
			for _, e := range want {
				wantSeqs = append(wantSeqs, e.seq)
			}
			if !slices.Equal(got, wantSeqs) {
				t.Errorf("the range %d, reverse %v: the pages gave %v, want %v", i, reverse, got, wantSeqs)
			}
			if len(want) < 2 {
				continue
			}
			b := want[1]
			incl := UnsettledPageOptions{Paged: true, Reverse: reverse, Boundary: opt.Some(UnsettledBoundary{Seq: ids.StreamSeq(b.seq), Due: ids.EpochMicros(b.due), Inclusive: true})}
			var first uint64
			if _, err := ScanUnsettled(source.TransactionalEventScan(tx, tx), pageStatement(t), o, false, kt, rng, incl, func(v []types.Value, _ int) (PageAction, error) {
				first = v[catalog.SeqColumn].AsUint64()
				return PageStop, nil
			}); err != nil {
				t.Fatal(err)
			}
			if first != b.seq {
				t.Errorf("the range %d, reverse %v: the page from the inclusive boundary %d starts at %d", i, reverse, b.seq, first)
			}
		}
	}
}

// A page ends before the event whose size would take the bytes that it read
// past its limit, after the first event, and says that it was cut off.
func TestScanUnsettledEndsAPageAtItsLimit(t *testing.T) {
	es := unsettledModel(5)
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	tx, o := newUnsettledTxn(t, es, kt)
	size := int64(len(tx.events[1001]))
	var got int
	res, err := ScanUnsettled(source.TransactionalEventScan(tx, tx), pageStatement(t), o, false, kt, UnsettledRange{AllStates: true}, UnsettledPageOptions{Paged: true, ScanLimit: mustBytesLimit(t, 3*size+size/2)}, func([]types.Value, int) (PageAction, error) {
		got++
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got != 3 || !res.HasMore || !res.CutOff || res.ScannedBytes != 3*size || res.LastScannedRow[catalog.SeqColumn].AsUint64() != 3 {
		t.Errorf("the page with the limit of 3.5 events = %d events and %+v, want 3 events cut off", got, res)
	}
}

// A read of every tenant gives the events of each tenant, one tenant after
// another, and no event with no tenant. A Queue has the band in the Stream
// alone.
func TestScanUnsettledOfEveryTenantReadsEachTenant(t *testing.T) {
	es := []modelEvent{{seq: 1}, {seq: 2, band: consumerkey.BandOutOfStream}, {seq: 3, state: consumerkey.StateDelivering, due: 5}}
	acme, beta := keyspace.ForTenant(typestest.TenantTypeID, "acme"), keyspace.ForTenant(typestest.TenantTypeID, "beta")
	tx := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
	putUnsettled(t, tx, beta, 1, 2000, es)
	putUnsettled(t, tx, keyspace.NoTenant(), 2, 3000, es)
	putUnsettled(t, tx, acme, 0, 1000, es)
	o := UnsettledOwner{ID: unsettledConsumerID, Stream: pageStreamID, Events: testEvents}
	read := func(o UnsettledOwner) []string {
		var got []string
		if _, err := ScanUnsettled(source.TransactionalEventScan(noReadTxn{streamMemTxn: tx, t: t}, noReadTxn{streamMemTxn: tx, t: t}), pageStatement(t), o, true, keyspace.Tenant{}, UnsettledRange{AllStates: true}, UnsettledPageOptions{}, func(v []types.Value, _ int) (PageAction, error) {
			got = append(got, v[len(catalog.UnsettledSystemColumns())].AsString()+string('0'+byte(v[catalog.SeqColumn].AsUint64())))
			return PageContinue, nil
		}); err != nil {
			t.Fatal(err)
		}
		return got
	}
	// The tenants come in the order of their keys.
	first, second := "acme", "beta"
	a, err := consumerkey.ConsumerStatePrefix(unsettledConsumerID, acme)
	if err != nil {
		t.Fatal(err)
	}
	b, err := consumerkey.ConsumerStatePrefix(unsettledConsumerID, beta)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Compare(b, a) < 0 {
		first, second = second, first
	}
	if got, want := read(o), []string{first + "1", first + "2", first + "3", second + "1", second + "2", second + "3"}; !slices.Equal(got, want) {
		t.Errorf("the read of every tenant = %v, want %v", got, want)
	}
	o.Queue = true
	if got, want := read(o), []string{first + "1", first + "3", second + "1", second + "3"}; !slices.Equal(got, want) {
		t.Errorf("the read of every tenant of a Queue = %v, want %v", got, want)
	}
}

// lookupCountTxn counts the reads of keys of the transaction of a read of
// the unsettled events.
type lookupCountTxn struct {
	noReadTxn
	lookups *int
}

func (lookupCountTxn) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (lookupCountTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func (m lookupCountTxn) Lookup(key []byte) ([]byte, bool, error) {
	*m.lookups++
	return m.noReadTxn.Lookup(key)
}

func (m lookupCountTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	*m.lookups++
	return m.noReadTxn.LookupRange(lower, upper, fn)
}

func (m lookupCountTxn) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	*m.lookups++
	return m.noReadTxn.LookupRangeReverse(lower, upper, fn)
}

// filteredModel returns n events, each in the state of state(seq) and due
// at due(seq).
func filteredModel(n uint64, state func(seq uint64) consumerkey.ConsumerDeliveryState, due func(seq uint64) int64) []modelEvent {
	var es []modelEvent
	for seq := uint64(1); seq <= n; seq++ {
		e := modelEvent{seq: seq, state: state(seq)}
		if e.state != 0 {
			e.due = due(seq)
		}
		es = append(es, e)
	}
	return es
}

// The scan bound of a page counts the entries of the index that the range
// does not take, too, so a long run of them ends a page that is cut off,
// with no row. The last scanned row of the page holds the order of the
// entry that the page read last, and the value of the column of TENANT
// KEY, and the next page goes on after it. The pages give the events of the
// range once each, in order, forward and backward: in process among events
// that wait for a delivery by seq, and before a lower bound of seq by
// due_at.
func TestScanUnsettledCountsTheEntriesThatTheRangeDoesNotTake(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	tenantEvents := *testEvents
	tenantEvents.TenantColumn, tenantEvents.TenantType = testEvents.Columns[0].ID, typestest.TenantTypeID
	inflight := map[uint64]bool{1: true, 2: true, 150: true, 299: true, 300: true}
	for _, c := range []struct {
		what string
		es   []modelEvent
		rng  UnsettledRange
	}{
		{"by seq", filteredModel(300, func(seq uint64) consumerkey.ConsumerDeliveryState {
			if inflight[seq] {
				return consumerkey.StateDelivering
			}
			return 0
		}, func(seq uint64) int64 { return 1000 + int64(seq%7) }), UnsettledRange{States: []consumerkey.ConsumerDeliveryState{consumerkey.StateDelivering}}},
		{"by due_at", filteredModel(300, func(uint64) consumerkey.ConsumerDeliveryState { return consumerkey.StateDeferred }, func(seq uint64) int64 { return 1000 + int64(seq%5) }),
			UnsettledRange{Index: UnsettledByState, States: []consumerkey.ConsumerDeliveryState{consumerkey.StateDeferred}, SeqLower: opt.Some[ids.StreamSeq](290)}},
	} {
		tx, o := newUnsettledTxn(t, c.es, kt)
		o.Events = &tenantEvents
		// The limits end the pages at many places of the runs.
		for limit := int64(400); limit < 1400; limit += 37 {
			for _, reverse := range []bool{false, true} {
				var want []uint64
				for _, e := range c.rng.want(c.es, reverse) {
					want = append(want, e.seq)
				}
				var got []uint64
				emptyCutOff := 0
				opts := UnsettledPageOptions{Paged: true, Reverse: reverse, ScanLimit: mustBytesLimit(t, limit)}
				for pages := 0; ; pages++ {
					if pages > len(c.es) {
						t.Fatalf("%s, the limit %d, reverse %v: the pages do not end", c.what, limit, reverse)
					}
					var last []types.Value
					n := 0
					res, err := ScanUnsettled(source.TransactionalEventScan(tx, tx), pageStatement(t), o, false, kt, c.rng, opts, func(v []types.Value, _ int) (PageAction, error) {
						got = append(got, v[catalog.SeqColumn].AsUint64())
						last, n = v, n+1
						if n == 2 {
							return PageLookahead, nil
						}
						return PageContinue, nil
					})
					if err != nil {
						t.Fatal(err)
					}
					if res.ScannedBytes > limit {
						t.Fatalf("%s, the limit %d, reverse %v: a page scanned %d bytes", c.what, limit, reverse, res.ScannedBytes)
					}
					if !res.HasMore {
						break
					}
					if res.CutOff {
						last = res.LastScannedRow
						if n == 0 {
							emptyCutOff++
							if v := last[len(catalog.UnsettledSystemColumns())]; v.Kind() != types.String || v.AsString() != "acme" {
								t.Fatalf("%s, the limit %d, reverse %v: the last scanned row of a page with no row has the tenant %v, want acme", c.what, limit, reverse, v)
							}
						}
					}
					b := UnsettledBoundary{Seq: ids.StreamSeq(last[catalog.SeqColumn].AsUint64())}
					if c.rng.Index == UnsettledByState {
						b.Due = ids.EpochMicros(last[catalog.UnsettledDueAtColumn].AsTimestamp().Micros())
					}
					opts.Boundary = opt.Some(b)
				}
				if !slices.Equal(got, want) {
					t.Errorf("%s, the limit %d, reverse %v: the pages gave %v, want %v", c.what, limit, reverse, got, want)
				}
				if emptyCutOff == 0 {
					t.Errorf("%s, the limit %d, reverse %v: no page was cut off in a run of the entries that the range does not take", c.what, limit, reverse)
				}
			}
		}
	}
}

// After fn asks for a lookahead, the read stops at the next entry of the
// index, before it reads the state of its event, and says that the read has
// more: also when the range does not take the events of the entries that
// follow.
func TestScanUnsettledLooksAheadOneEntry(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	es := filteredModel(300, func(seq uint64) consumerkey.ConsumerDeliveryState {
		if seq <= 3 {
			return consumerkey.StateDelivering
		}
		return 0
	}, func(uint64) int64 { return 1000 })
	tx, o := newUnsettledTxn(t, es, kt)
	lookups := 0
	ctx := lookupCountTxn{noReadTxn: tx, lookups: &lookups}
	n := 0
	res, err := ScanUnsettled(source.TransactionalEventScan(ctx, ctx), pageStatement(t), o, false, kt, UnsettledRange{States: []consumerkey.ConsumerDeliveryState{consumerkey.StateDelivering}}, UnsettledPageOptions{Paged: true}, func([]types.Value, int) (PageAction, error) {
		if n++; n == 3 {
			return PageLookahead, nil
		}
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// The read reads a chunk of keys of each band, and the state of each of
	// the three events.
	if n != 3 || !res.HasMore || res.CutOff || lookups > 2+3 {
		t.Errorf("the page of 3 events = %d events, %d reads of keys, and %+v, want 3 events, at most 5 reads, and more", n, lookups, res)
	}
}

func (noReadTxn) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}

// optionalKey returns the ordering key k, or none for "".
func optionalKey(k string) opt.Val[string] {
	if k == "" {
		return opt.None[string]()
	}
	return opt.Some(k)
}
