package access

import (
	"bytes"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

const dlqConsumerID = 88

// dlqAt holds the time at which each event of dlqStream moved to the DLQ,
// by its sequence number: the events 2 and 3 moved at one time, so their
// event IDs order them.
var dlqAt = map[uint64]ids.EpochMicros{1: 5000, 2: 3000, 3: 3000, 4: 1000, 5: 4000}

// dlqOrder is the order of the events of dlqStream in the DLQ.
var dlqOrder = []uint64{4, 2, 3, 5, 1}

// dlqEventID returns the event ID of the event seq of dlqStream.
func dlqEventID(seq uint64) [16]byte { return [16]byte{14: 0xdd, 15: byte(seq)} }

// dlqStream adds to tx the DLQ of the Consumer dlqConsumerID for the tenant
// kt: an event for each sequence number from 1 to 5, at the position base +
// its sequence number, whose payload has payloadBytes bytes and whose one
// header has two bytes. The bytes of each event hold other times than its
// value in the DLQ, so a read shows the times of the DLQ. An event of an
// odd sequence number moved with TERM and no reason, and one of an even
// sequence number with MAX_DELIVER and the reason "r<seq>".
func dlqStream(t *testing.T, tx *streamMemTxn, kt keyspace.Tenant, base uint64, payloadBytes int) {
	t.Helper()
	tid, has := kt.ID()
	for seq := uint64(1); seq <= 5; seq++ {
		id := dlqEventID(seq)
		e := logentry.StreamEvent{EventID: id, Seq: 99, EmittedAt: 1, VisibleAt: 1, HasTenant: has, TenantTypeID: typestest.TenantTypeID, Tenant: tid, Headers: []logentry.StreamHeader{{Name: "h", Value: logentry.NewEventText("v")}}, Payload: logentry.NewEventBytes(testPayload(t, kt, payloadBytes))}
		data, err := logentry.EncodeStreamEvent(e)
		if err != nil {
			t.Fatal(err)
		}
		pos := base + seq
		tx.events[pos] = data
		d := consumerkey.ConsumerDeadLetter{
			Event: consumerkey.ConsumerEvent{
				StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(pos), Size: uint32(e.Size())},
				Seq:            ids.StreamSeq(seq), EmittedAt: ids.EpochMicros(int64(seq) * 100), VisibleAt: ids.EpochMicros(int64(seq) * 200),
			},
			Reason: consumerkey.DeadLetterTerm, DeliverCount: seq, DeferCount: 3 * seq, RedriveCount: 2 * seq,
		}
		if seq%2 == 0 {
			d.Reason, d.LastError = consumerkey.DeadLetterMaxDeliver, opt.Some(fmt.Sprintf("r%d", seq))
		}
		key, err := consumerkey.ConsumerDLQKey(dlqConsumerID, kt, dlqAt[seq], id)
		if err != nil {
			t.Fatal(err)
		}
		tx.keys[string(key)] = consumerkey.EncodeConsumerDeadLetter(d)
	}
	age, err := consumerkey.ConsumerDLQAgeKey(dlqConsumerID, dlqAt[dlqOrder[0]], kt)
	if err != nil {
		t.Fatal(err)
	}
	tx.keys[string(age)] = []byte{}
}

// newDLQTxn returns a transaction with the DLQ of dlqStream for each tenant
// of kts, the first at the positions from 100, and the DLQ.
func newDLQTxn(t *testing.T, payloadBytes int, kts ...keyspace.Tenant) (schedMemTxn, catalog.DeadLetters) {
	t.Helper()
	tx := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
	for i, kt := range kts {
		dlqStream(t, tx, kt, 100*uint64(i+1), payloadBytes)
	}
	return schedMemTxn{tx}, catalog.DeadLetters{Kind: catalog.KindConsumer, ID: dlqConsumerID, EventsObjectID: pageStreamID, Events: testEvents}
}

// An event of a DLQ has the columns of an event of a Stream, with the
// times and the sequence number of its value in the DLQ, and then the time
// of its move from its key, its reason, its last error, and its counts. The
// events of a tenant are in the order of the time of their move, and of
// their event IDs at one time.
func TestAnEventOfTheDLQHasTheColumnsOfItsKeyAndValue(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	tx, d := newDLQTxn(t, 10, kt)
	var rows [][]types.Value
	err := ScanDeadLetters(source.TransactionalEventScan(tx, tx), nil, pageStatement(t), d, false, kt, DeadLetterRange{}, func(values []types.Value) error {
		rows = append(rows, values)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var order []uint64
	for _, v := range rows {
		seq := v[catalog.SeqColumn].AsUint64()
		order = append(order, seq)
		base := len(catalog.DeadLetterSystemColumns())
		if len(v) != base+len(testEvents.Columns) || v[catalog.EmittedAtColumn].AsTimestamp().Micros() != int64(seq)*100 || v[catalog.VisibleAtColumn].AsTimestamp().Micros() != int64(seq)*200 ||
			v[testTenantColumn(base)].AsString() != "acme" || ids.EpochMicros(v[catalog.DeadLetteredAtColumn].AsTimestamp().Micros()) != dlqAt[seq] ||
			v[catalog.DeliverCountColumn].AsUint64() != seq || v[catalog.DeferCountColumn].AsUint64() != 3*seq || v[catalog.RedriveCountColumn].AsUint64() != 2*seq {
			t.Errorf("the event %d = %v, want the times, the tenant, and the counts of its key and value", seq, v)
		}
		reason, lastError := "TERM", types.Null()
		if seq%2 == 0 {
			reason, lastError = "MAX_DELIVER", types.StringValue(fmt.Sprintf("r%d", seq))
		}
		if v[catalog.DeadLetterReasonColumn].AsString() != reason || !types.Identical(v[catalog.LastErrorColumn], lastError) {
			t.Errorf("the event %d has the reason %v and the last error %v, want %s and %v", seq, v[catalog.DeadLetterReasonColumn], v[catalog.LastErrorColumn], reason, lastError)
		}
	}
	if !slices.Equal(order, dlqOrder) {
		t.Errorf("the read gave the events %v, want %v", order, dlqOrder)
	}
	span, err := consumerkey.ConsumerDLQSpan(dlqConsumerID, kt)
	if err != nil {
		t.Fatal(err)
	}
	if len(tx.recordedRanges) != 1 || !bytes.Equal(tx.recordedRanges[0][0], span.Start) || !bytes.Equal(tx.recordedRanges[0][1], span.End) {
		t.Errorf("the read recorded the reads %x, want the DLQ of the tenant", tx.recordedRanges)
	}
}

// A read of the DLQ of every tenant finds the tenants by the keys of their
// oldest events in the DLQ, and reads the DLQ of each, recording the range
// of the keys of the oldest events and the DLQ of each tenant. It reads no
// event with no tenant.
func TestScanDeadLettersReadsEveryTenantWithEventsInTheDLQ(t *testing.T) {
	a, none := keyspace.ForTenant(typestest.TenantTypeID, "a"), keyspace.NoTenant()
	tx, d := newDLQTxn(t, 10, a, none)
	var got []string
	err := ScanDeadLetters(source.TransactionalEventScan(tx, tx), nil, pageStatement(t), d, true, keyspace.Tenant{}, DeadLetterRange{}, func(values []types.Value) error {
		tn := "NULL"
		if v := values[testTenantColumn(len(catalog.DeadLetterSystemColumns()))]; !v.IsNull() {
			tn = v.AsString()
		}
		got = append(got, fmt.Sprintf("%s/%d", tn, values[catalog.SeqColumn].AsUint64()))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 5 || slices.ContainsFunc(got, func(s string) bool { return strings.HasPrefix(s, "NULL/") }) {
		t.Errorf("the read of every tenant gave %v, want the 5 events of the tenant a", got)
	}
	if len(tx.recordedRanges) != 2 {
		t.Errorf("the read recorded %d ranges, want the keys of the oldest events and the DLQ of the tenant", len(tx.recordedRanges))
	}
}

// dlqPageOf reads a page of the DLQ of kt with ScanDeadLetterPage, ending it
// with a lookahead after size events, and returns the sequence numbers of
// the events that fn got.
func dlqPageOf(t *testing.T, tx schedMemTxn, d catalog.DeadLetters, kt keyspace.Tenant, opts DeadLetterPageOptions, size int) ([]uint64, PageScanResult) {
	t.Helper()
	var got []uint64
	res, err := ScanDeadLetterPage(source.TransactionalEventScan(tx, tx), nil, pageStatement(t), d, kt, opts, func(values []types.Value, _ int) (PageAction, error) {
		got = append(got, values[catalog.SeqColumn].AsUint64())
		if len(got) == size {
			return PageLookahead, nil
		}
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return got, res
}

// The scan bound of a page of a DLQ counts the size of each event that its
// value holds, at least 64 bytes: with events of 12 bytes, which count 64
// bytes, a limit of 192 bytes reads three events, and a limit of 191 bytes
// two. The first event is read whatever its size, and the page reads the
// bytes of no event after the bound.
func TestScanDeadLetterPageCountsTheSizeOfEachEvent(t *testing.T) {
	for _, c := range []struct {
		limit int64
		want  []uint64
	}{
		{192, []uint64{4, 2, 3}},
		{191, []uint64{4, 2}},
		{1, []uint64{4}},
	} {
		t.Run(fmt.Sprint(c.limit), func(t *testing.T) {
			tx, d := newDLQTxn(t, 10, keyspace.NoTenant())
			got, res := dlqPageOf(t, tx, d, keyspace.NoTenant(), DeadLetterPageOptions{ScanLimit: mustBytesLimit(t, c.limit)}, 100)
			if !slices.Equal(got, c.want) {
				t.Errorf("the page has the events %v, want %v", got, c.want)
			}
			if !res.HasMore || !res.CutOff || res.ScannedBytes != int64(64*len(c.want)) {
				t.Errorf("the result = %+v, want a cut off after %d bytes", res, 64*len(c.want))
			}
			var fetched []uint64
			for _, pos := range tx.fetched {
				fetched = append(fetched, pos-100)
			}
			if !slices.Equal(fetched, c.want) {
				t.Errorf("the scan read the events %v, want %v", fetched, c.want)
			}
		})
	}
}

// A page of a DLQ records the read of its keys from its boundary up to the
// key that it touched last: the lookahead, the last event before a cut off,
// or the end of the range. A boundary of dead_lettered_at and event_id
// orders the events of one time by event ID.
func TestScanDeadLetterPageRecordsTheTouchedSpan(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "a")
	key := func(seq uint64) []byte {
		k, err := consumerkey.ConsumerDLQKey(dlqConsumerID, kt, dlqAt[seq], dlqEventID(seq))
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	whole, err := consumerkey.ConsumerDLQSpan(dlqConsumerID, kt)
	if err != nil {
		t.Fatal(err)
	}
	at := func(seq uint64) DeadLetterPageOptions {
		return DeadLetterPageOptions{Boundary: opt.Some(DeadLetterBoundary{At: dlqAt[seq], ID: dlqEventID(seq)})}
	}
	with := func(o DeadLetterPageOptions, f func(*DeadLetterPageOptions)) DeadLetterPageOptions {
		f(&o)
		return o
	}
	for _, c := range []struct {
		name  string
		opts  DeadLetterPageOptions
		size  int
		want  []uint64
		lower []byte
		upper []byte
	}{
		{"forward from the start", DeadLetterPageOptions{}, 100, dlqOrder, whole.Start, whole.End},
		{"forward after a boundary", at(2), 2, []uint64{3, 5}, codec.KeyAfter(key(2)), codec.KeyAfter(key(1))},
		{"forward at a boundary", DeadLetterPageOptions{Boundary: opt.Some(DeadLetterBoundary{At: dlqAt[3], ID: dlqEventID(3), Inclusive: true})}, 2, []uint64{3, 5}, key(3), codec.KeyAfter(key(1))},
		{"forward to the end", at(5), 5, []uint64{1}, codec.KeyAfter(key(5)), whole.End},
		{"forward cut off", with(at(4), func(o *DeadLetterPageOptions) { o.ScanLimit = mustBytesLimit(t, 128) }), 5, []uint64{2, 3}, codec.KeyAfter(key(4)), codec.KeyAfter(key(3))},
		{"reverse before a boundary", with(at(1), func(o *DeadLetterPageOptions) { o.Reverse = true }), 2, []uint64{5, 3}, key(2), key(1)},
		{"reverse at a boundary", DeadLetterPageOptions{Reverse: true, Boundary: opt.Some(DeadLetterBoundary{At: dlqAt[1], ID: dlqEventID(1), Inclusive: true})}, 2, []uint64{1, 5}, key(3), codec.KeyAfter(key(1))},
		{"reverse to the start", with(at(3), func(o *DeadLetterPageOptions) { o.Reverse = true }), 5, []uint64{2, 4}, whole.Start, key(3)},
	} {
		t.Run(c.name, func(t *testing.T) {
			tx, d := newDLQTxn(t, 10, kt)
			got, _ := dlqPageOf(t, tx, d, kt, c.opts, c.size)
			if !slices.Equal(got, c.want) {
				t.Fatalf("the page has the events %v, want %v", got, c.want)
			}
			if len(tx.recordedRanges) != 1 || !bytes.Equal(tx.recordedRanges[0][0], c.lower) || !bytes.Equal(tx.recordedRanges[0][1], c.upper) {
				t.Errorf("the page recorded the reads %x, want [%x %x]", tx.recordedRanges, c.lower, c.upper)
			}
		})
	}
}

// dlqOrderingKeys holds the ordering key of each event of dlqIndexed, by its
// sequence number. The events 4 and 5 have none.
var dlqOrderingKeys = map[uint64]string{1: "k1", 2: "k2", 3: "k1"}

// dlqIndexed adds to tx the DLQ of dlqStream for the tenant kt, from the
// position 100, with the keys of its events by event ID and by ordering key,
// and the ordering keys of dlqOrderingKeys in the events.
func dlqIndexed(t *testing.T, tx *streamMemTxn, kt keyspace.Tenant) {
	t.Helper()
	dlqStream(t, tx, kt, 100, 10)
	for seq := uint64(1); seq <= 5; seq++ {
		id := dlqEventID(seq)
		byID, err := consumerkey.ConsumerDLQByIDKey(dlqConsumerID, kt, id)
		if err != nil {
			t.Fatal(err)
		}
		tx.keys[string(byID)] = consumerkey.EncodeConsumerTimeValue(dlqAt[seq])
		k, ok := dlqOrderingKeys[seq]
		if !ok {
			continue
		}
		key, err := consumerkey.ConsumerDLQKey(dlqConsumerID, kt, dlqAt[seq], id)
		if err != nil {
			t.Fatal(err)
		}
		d, err := consumerkey.DecodeConsumerDeadLetter(tx.keys[string(key)])
		if err != nil {
			t.Fatal(err)
		}
		ev, err := logentry.DecodeStreamEvent(tx.events[uint64(d.Event.Pos)])
		if err != nil {
			t.Fatal(err)
		}
		ev.HasOrderingKey, ev.OrderingKey = true, logentry.NewEventText(k)
		if tx.events[uint64(d.Event.Pos)], err = logentry.EncodeStreamEvent(ev); err != nil {
			t.Fatal(err)
		}
		d.Event.OrderingKey = opt.Some(k)
		tx.keys[string(key)] = consumerkey.EncodeConsumerDeadLetter(d)
		byOrd, err := consumerkey.ConsumerDLQByOrdKey(dlqConsumerID, kt, k, dlqAt[seq], id)
		if err != nil {
			t.Fatal(err)
		}
		tx.keys[string(byOrd)] = []byte{}
	}
}

// A read of the DLQ by event ID reads the one key of the event by its event
// ID, and a read by ordering key the keys of the ordering key, in the order
// of the DLQ, which the bounds of dead_lettered_at narrow. Each records the
// read of the keys of its index alone, so a move of an event of another
// ordering key to the DLQ is no conflict. A REDRIVE and a page read the
// same keys.
func TestAReadOfTheDLQByItsIndexesReadsTheirKeys(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	idKey := func(seq uint64) []byte {
		k, err := consumerkey.ConsumerDLQByIDKey(dlqConsumerID, kt, dlqEventID(seq))
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	ordKey := func(k string, at int64) []byte {
		key, err := consumerkey.ConsumerDLQByOrdKey(dlqConsumerID, kt, k, ids.EpochMicros(at), [16]byte{})
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	k1, err := consumerkey.ConsumerDLQByOrdSpan(dlqConsumerID, kt, "k1")
	if err != nil {
		t.Fatal(err)
	}
	k3, err := consumerkey.ConsumerDLQByOrdSpan(dlqConsumerID, kt, "k3")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name         string
		rng          DeadLetterRange
		want         []uint64
		lower, upper []byte
	}{
		{"by event ID", DeadLetterRange{Index: DeadLettersByEventID, EventID: dlqEventID(3)}, []uint64{3}, idKey(3), codec.KeyAfter(idKey(3))},
		{"by an event ID that the DLQ does not have", DeadLetterRange{Index: DeadLettersByEventID, EventID: dlqEventID(9)}, nil, idKey(9), codec.KeyAfter(idKey(9))},
		{"by ordering key", DeadLetterRange{Index: DeadLettersByOrderingKey, OrderingKey: "k1"}, []uint64{3, 1}, k1.Start, k1.End},
		{"by ordering key from a time", DeadLetterRange{Index: DeadLettersByOrderingKey, OrderingKey: "k1", Lower: opt.Some[ids.EpochMicros](3001)}, []uint64{1}, ordKey("k1", 3001), k1.End},
		{"by ordering key up to a time", DeadLetterRange{Index: DeadLettersByOrderingKey, OrderingKey: "k1", Upper: opt.Some[ids.EpochMicros](5000)}, []uint64{3}, k1.Start, ordKey("k1", 5000)},
		{"by an ordering key of no event", DeadLetterRange{Index: DeadLettersByOrderingKey, OrderingKey: "k3"}, nil, k3.Start, k3.End},
		{"by ordering key in no time", DeadLetterRange{Index: DeadLettersByOrderingKey, OrderingKey: "k1", Lower: opt.Some[ids.EpochMicros](5000), Upper: opt.Some[ids.EpochMicros](5000)}, nil, nil, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			for _, read := range []string{"scan", "match", "page"} {
				tx := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
				dlqIndexed(t, tx, kt)
				_, d := newDLQTxn(t, 10)
				var got []uint64
				var err error
				switch read {
				case "scan":
					err = ScanDeadLetters(source.TransactionalEventScan(schedMemTxn{tx}, schedMemTxn{tx}), nil, pageStatement(t), d, false, kt, c.rng, func(values []types.Value) error {
						got = append(got, values[catalog.SeqColumn].AsUint64())
						if seq := values[catalog.SeqColumn].AsUint64(); !types.Identical(values[catalog.OrderingKeyColumn], orderingKeyOf(seq)) {
							t.Errorf("the event %d has the ordering key %v", seq, values[catalog.OrderingKeyColumn])
						}
						return nil
					})
				case "match":
					err = MatchDeadLetters(source.TransactionalEventScan(schedMemTxn{tx}, schedMemTxn{tx}), nil, pageStatement(t), d, kt, c.rng, func(it commitrequest.DeadLetter, values func() ([]types.Value, error)) (bool, error) {
						v, err := values()
						if err != nil {
							return false, err
						}
						if it.EventID != v[catalog.EventIDColumn].AsUUID() || it.DeadLetteredAt != ids.EpochMicros(v[catalog.DeadLetteredAtColumn].AsTimestamp().Micros()) {
							t.Errorf("the item %+v does not name the event %v", it, v)
						}
						got = append(got, v[catalog.SeqColumn].AsUint64())
						return true, nil
					})
				case "page":
					got, _ = dlqPageOf(t, schedMemTxn{tx}, d, kt, DeadLetterPageOptions{Range: c.rng}, 100)
				}
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(got, c.want) {
					t.Errorf("the %s read the events %v, want %v", read, got, c.want)
				}
				switch {
				case c.lower == nil && len(tx.recordedRanges) != 0:
					t.Errorf("the %s recorded the reads %x, want none", read, tx.recordedRanges)
				case c.lower != nil && (len(tx.recordedRanges) != 1 || !bytes.Equal(tx.recordedRanges[0][0], c.lower) || !bytes.Equal(tx.recordedRanges[0][1], c.upper)):
					t.Errorf("the %s recorded the reads %x, want [%x %x]", read, tx.recordedRanges, c.lower, c.upper)
				}
				if len(tx.recordedKeys) != 0 {
					t.Errorf("the %s recorded the keys %x, want the range of its index alone", read, tx.recordedKeys)
				}
			}
		})
	}
}

// orderingKeyOf returns the value of _ordering_key of the event seq of
// dlqIndexed.
func orderingKeyOf(seq uint64) types.Value {
	if k, ok := dlqOrderingKeys[seq]; ok {
		return types.StringValue(k)
	}
	return types.Null()
}

// A page of a read by ordering key starts after its boundary in the keys of
// the ordering key, and a page of a read by event ID has the event only
// when it comes after the boundary in the order of the page. Each records
// the keys whose read decided the page.
func TestAPageOfTheDLQByItsIndexesStartsAtItsBoundary(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	at := func(rng DeadLetterRange, seq uint64, reverse, inclusive bool) DeadLetterPageOptions {
		return DeadLetterPageOptions{Range: rng, Reverse: reverse, Boundary: opt.Some(DeadLetterBoundary{At: dlqAt[seq], ID: dlqEventID(seq), Inclusive: inclusive})}
	}
	byOrd := DeadLetterRange{Index: DeadLettersByOrderingKey, OrderingKey: "k1"}
	byID := DeadLetterRange{Index: DeadLettersByEventID, EventID: dlqEventID(3)}
	for _, c := range []struct {
		name string
		opts DeadLetterPageOptions
		want []uint64
	}{
		{"by ordering key after the first event", at(byOrd, 3, false, false), []uint64{1}},
		{"by ordering key at the first event", at(byOrd, 3, false, true), []uint64{3, 1}},
		{"by ordering key before the last event", at(byOrd, 1, true, false), []uint64{3}},
		{"by ordering key after an event of another key", at(byOrd, 4, false, false), []uint64{3, 1}},
		{"by event ID after the event", at(byID, 3, false, false), nil},
		{"by event ID at the event", at(byID, 3, false, true), []uint64{3}},
		{"by event ID after an earlier event", at(byID, 2, false, false), []uint64{3}},
		{"by event ID before a later event", at(byID, 5, true, false), []uint64{3}},
		{"by event ID before an earlier event", at(byID, 4, true, false), nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			tx := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
			dlqIndexed(t, tx, kt)
			_, d := newDLQTxn(t, 10)
			got, _ := dlqPageOf(t, schedMemTxn{tx}, d, kt, c.opts, 100)
			if !slices.Equal(got, c.want) {
				t.Errorf("the page has the events %v, want %v", got, c.want)
			}
			if len(tx.recordedRanges) != 1 {
				t.Errorf("the page recorded the reads %x, want one range", tx.recordedRanges)
			}
		})
	}
}

// A page whose boundary is at or after the end of its range in the order of
// the page, by time or by ordering key, reads no key and records no read.
// A page by event ID whose event is not after its boundary still records
// the read of the key of the event, whose value decided the page.
func TestAPageOfTheDLQAfterItsRangeRecordsNoRead(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	at := func(rng DeadLetterRange, seq uint64, reverse bool) DeadLetterPageOptions {
		return DeadLetterPageOptions{Range: rng, Reverse: reverse, Boundary: opt.Some(DeadLetterBoundary{At: dlqAt[seq], ID: dlqEventID(seq)})}
	}
	idKey, err := consumerkey.ConsumerDLQByIDKey(dlqConsumerID, kt, dlqEventID(3))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name   string
		opts   DeadLetterPageOptions
		ranges [][2][]byte
	}{
		{"by time after the upper bound", at(DeadLetterRange{Upper: opt.Some[ids.EpochMicros](3000)}, 5, false), nil},
		{"by time before the lower bound", at(DeadLetterRange{Lower: opt.Some[ids.EpochMicros](4000)}, 4, true), nil},
		{"by ordering key after the upper bound", at(DeadLetterRange{Index: DeadLettersByOrderingKey, OrderingKey: "k1", Upper: opt.Some[ids.EpochMicros](3001)}, 1, false), nil},
		{"by ordering key before the lower bound", at(DeadLetterRange{Index: DeadLettersByOrderingKey, OrderingKey: "k1", Lower: opt.Some[ids.EpochMicros](4000)}, 3, true), nil},
		{"by event ID after the event", at(DeadLetterRange{Index: DeadLettersByEventID, EventID: dlqEventID(3)}, 5, false), [][2][]byte{{idKey, codec.KeyAfter(idKey)}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			tx := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
			dlqIndexed(t, tx, kt)
			_, d := newDLQTxn(t, 10)
			got, res := dlqPageOf(t, schedMemTxn{tx}, d, kt, c.opts, 100)
			if len(got) != 0 || res.HasMore {
				t.Errorf("the page has the events %v and more %v, want none", got, res.HasMore)
			}
			if len(tx.recordedRanges) != len(c.ranges) {
				t.Fatalf("the page recorded the reads %x, want %x", tx.recordedRanges, c.ranges)
			}
			for i, r := range c.ranges {
				if !bytes.Equal(tx.recordedRanges[i][0], r[0]) || !bytes.Equal(tx.recordedRanges[i][1], r[1]) {
					t.Errorf("the page recorded the reads %x, want %x", tx.recordedRanges, c.ranges)
				}
			}
		})
	}
}
