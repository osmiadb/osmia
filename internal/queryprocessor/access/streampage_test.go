package access

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// streamMemTxn holds the keys of the indexes of the events of a Stream, and
// the bytes of each event at its position.
type streamMemTxn struct {
	*pageMemTxn
	events map[uint64][]byte
	// fetched holds the sequence numbers of the events that StreamEvent read.
	fetched []uint64
}

func (*streamMemTxn) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (*streamMemTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func (m *streamMemTxn) LookupFirst(lower, upper []byte) (key, value []byte, found bool, err error) {
	err = m.LookupRange(lower, upper, func(k, v []byte) error {
		key, value, found = append([]byte(nil), k...), append([]byte(nil), v...), true
		return errPageStop
	})
	if errors.Is(err, errPageStop) {
		return key, value, true, nil
	}
	return nil, nil, false, err
}

func (m *streamMemTxn) LookupLast(lower, upper []byte) (key, value []byte, found bool, err error) {
	err = m.LookupRangeReverse(lower, upper, func(k, v []byte) error {
		key, value, found = append([]byte(nil), k...), append([]byte(nil), v...), true
		return errPageStop
	})
	if errors.Is(err, errPageStop) {
		return key, value, true, nil
	}
	return nil, nil, false, err
}

func (m *streamMemTxn) StreamEventAt(_ logentry.StreamID, key []byte, pos uint64) ([]byte, error) {
	return m.StreamEvent(key, pos)
}

func (m *streamMemTxn) StreamEvent(_ []byte, pos uint64) ([]byte, error) {
	data, ok := m.events[pos]
	if !ok {
		return nil, fmt.Errorf("no event at the position %d", pos)
	}
	m.fetched = append(m.fetched, pos)
	return data, nil
}

const pageStreamID = 77

// testEvents is the definition of the events of the Streams of the tests:
// the tenant of an event, or NULL, and a payload of bytes.
var testEvents = &catalog.EventSchema{
	ColumnSchema: catalog.ColumnSchema{
		Columns:     []catalog.Column{{ID: 1, Name: "tn", Type: nullString}, {ID: 2, Name: "p", Type: typestest.Nullable(types.Of(types.Bytes))}},
		MaxColumnID: 2,
	},
}

// testTenantColumn is the position of the column tn of testEvents in a read
// whose columns of the events start at base.
func testTenantColumn(base int) int { return base }

// testPayload returns the bytes of the columns of an event of testEvents of
// the tenant kt, which have n bytes.
func testPayload(t *testing.T, kt keyspace.Tenant, n int) []byte {
	t.Helper()
	tn := types.Null()
	if id, has := kt.ID(); has {
		tn = types.StringValue(id)
	}
	head, err := codec.EncodeEventColumns(testEvents.Columns[:1], []types.Value{tn})
	if err != nil {
		t.Fatal(err)
	}
	// The field of p has its column ID and its header, one byte each.
	k := n - len(head) - 2
	if k < 0 || k > 120 {
		t.Fatalf("no payload of %d bytes for the tenant %v", n, kt)
	}
	data, err := codec.EncodeEventColumns(testEvents.Columns, []types.Value{tn, types.BytesValue(strings.Repeat("p", k))})
	if err != nil {
		t.Fatal(err)
	}
	if len(data) != n {
		t.Fatalf("the payload has %d bytes, want %d", len(data), n)
	}
	return data
}

// testRef returns the Stream of the tests.
func testRef() catalog.StreamRef {
	return catalog.StreamRef{Kind: catalog.KindStream, ID: pageStreamID, Events: testEvents, Name: "public.s"}
}

// pageStream returns the events of the tenant kt of a Stream: an event for
// each sequence number from 1 to n, at the position of its sequence number,
// whose payload has payloadBytes bytes and whose one header has two bytes.
// emitted_at of an event is 100 microseconds for each sequence number,
// except that the events 3 and 4 have one emitted_at.
func pageStream(t *testing.T, kt keyspace.Tenant, n int, payloadBytes int) (*streamMemTxn, catalog.StreamRef) {
	t.Helper()
	tx := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
	for seq := uint64(1); seq <= uint64(n); seq++ {
		at := int64(seq) * 100
		if seq == 4 {
			at = 300
		}
		e := logentry.StreamEvent{Seq: ids.StreamSeq(seq), EmittedAt: ids.EpochMicros(at), VisibleAt: ids.EpochMicros(at), Headers: []logentry.StreamHeader{{Name: "h", Value: logentry.NewEventText("v")}}, Payload: logentry.NewEventBytes(testPayload(t, kt, payloadBytes))}
		data, err := logentry.EncodeStreamEvent(e)
		if err != nil {
			t.Fatal(err)
		}
		tx.events[seq] = data
		ref := streamkey.StreamEventRef{Pos: ids.StreamPos(seq), Size: uint32(e.Size())}
		bySeq, err := streamkey.StreamBySeqKey(pageStreamID, kt, ids.StreamSeq(seq))
		if err != nil {
			t.Fatal(err)
		}
		tx.keys[string(bySeq)] = streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{StreamEventRef: ref, Stamp: ids.Stamp(at), EmittedAt: ids.EpochMicros(at), VisibleAt: ids.EpochMicros(at)})
		byTime, err := streamkey.StreamByEmittedAtKey(pageStreamID, kt, ids.EpochMicros(at), ids.StreamSeq(seq))
		if err != nil {
			t.Fatal(err)
		}
		tx.keys[string(byTime)] = streamkey.EncodeStreamByEmittedAtValue(streamkey.StreamByEmittedAtValue{StreamEventRef: ref, VisibleAt: ids.EpochMicros(at)})
	}
	return tx, testRef()
}

func pageStatement(t *testing.T) *account.Statement {
	return account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
}

// pageOf reads a page with ScanStreamPage, ending it with a lookahead after
// size events, and returns the sequence numbers of the events that fn got.
func pageOf(t *testing.T, tx *streamMemTxn, s catalog.StreamRef, seq, time StreamRange, opts StreamPageOptions, size int) ([]uint64, PageScanResult) {
	t.Helper()
	var got []uint64
	res, err := ScanStreamPage(source.TransactionalEventScan(tx, tx), nil, pageStatement(t), s, seq, time, opts, func(values []types.Value, _ int) (PageAction, error) {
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

// The scan bound of a page counts the bytes of the payload and of the
// headers of each event, and at least 64 bytes: with events of 12 bytes,
// which count 64 bytes, a limit of 192 bytes reads three events, and a limit
// of 191 bytes two. The first event is read whatever its size.
func TestScanStreamPageCountsPayloadAndHeaderBytes(t *testing.T) {
	for _, c := range []struct {
		limit int64
		want  []uint64
	}{
		{192, []uint64{1, 2, 3}},
		{191, []uint64{1, 2}},
		{1, []uint64{1}},
	} {
		t.Run(fmt.Sprint(c.limit), func(t *testing.T) {
			tx, s := pageStream(t, keyspace.NoTenant(), 6, 10)
			got, res := pageOf(t, tx, s, StreamRange{}, StreamRange{Index: catalog.IndexEmittedAt}, StreamPageOptions{ScanLimit: mustBytesLimit(t, c.limit)}, 100)
			if !slices.Equal(got, c.want) {
				t.Errorf("the page has the events %v, want %v", got, c.want)
			}
			if !res.HasMore || !res.CutOff || res.ScannedBytes != int64(64*len(c.want)) {
				t.Errorf("the result = %+v, want a cut off after %d bytes", res, 64*len(c.want))
			}
			if last := res.LastScannedRow[catalog.SeqColumn].AsUint64(); last != c.want[len(c.want)-1] {
				t.Errorf("the last scanned event = %d, want %d", last, c.want[len(c.want)-1])
			}
			if !slices.Equal(tx.fetched, c.want) {
				t.Errorf("the scan read the events %v, want %v", tx.fetched, c.want)
			}
		})
	}
}

// The lookahead after a full page reads the key of the next event, and not
// the event, and does not count toward the scan bound: a page that fills the
// limit exactly still ends with the lookahead, not with a cut off.
func TestScanStreamPageLookaheadIsNotCounted(t *testing.T) {
	tx, s := pageStream(t, keyspace.NoTenant(), 6, 10)
	got, res := pageOf(t, tx, s, StreamRange{}, StreamRange{Index: catalog.IndexEmittedAt}, StreamPageOptions{ScanLimit: mustBytesLimit(t, 128)}, 2)
	if !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("the page has the events %v, want [1 2]", got)
	}
	if !res.HasMore || res.CutOff || res.ScannedBytes != 128 {
		t.Errorf("the result = %+v, want more events, no cut off, and 128 bytes", res)
	}
	if !slices.Equal(tx.fetched, []uint64{1, 2}) {
		t.Errorf("the scan read the events %v, want [1 2]", tx.fetched)
	}
}

// A page records the read of the keys by sequence number from its boundary
// up to the key that it touched last: the lookahead, the last event before a
// cut off, or the end of the range.
func TestScanStreamPageRecordsTheTouchedSpan(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "a")
	key := func(seq uint64) []byte {
		k, err := streamkey.StreamBySeqKey(pageStreamID, kt, ids.StreamSeq(seq))
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	whole, err := streamkey.StreamBySeqSpan(pageStreamID, kt)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name  string
		opts  StreamPageOptions
		size  int
		want  []uint64
		lower []byte
		upper []byte
	}{
		{"forward after a boundary", StreamPageOptions{Boundary: opt.Some(StreamBoundary{Seq: 2})}, 2, []uint64{3, 4}, key(3), codec.KeyAfter(key(5))},
		{"forward at a boundary", StreamPageOptions{Boundary: opt.Some(StreamBoundary{Seq: 2, Inclusive: true})}, 2, []uint64{2, 3}, key(2), codec.KeyAfter(key(4))},
		{"forward to the end", StreamPageOptions{Boundary: opt.Some(StreamBoundary{Seq: 4})}, 5, []uint64{5, 6}, key(5), whole.End},
		{"forward cut off", StreamPageOptions{Boundary: opt.Some(StreamBoundary{Seq: 1}), ScanLimit: mustBytesLimit(t, 128)}, 5, []uint64{2, 3}, key(2), codec.KeyAfter(key(3))},
		{"reverse before a boundary", StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 5})}, 2, []uint64{4, 3}, key(2), key(5)},
		{"reverse at a boundary", StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 5, Inclusive: true})}, 2, []uint64{5, 4}, key(3), key(6)},
		{"reverse to the start", StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 3})}, 5, []uint64{2, 1}, whole.Start, key(3)},
	} {
		t.Run(c.name, func(t *testing.T) {
			tx, s := pageStream(t, kt, 6, 10)
			got, _ := pageOf(t, tx, s, StreamRange{Tenant: kt}, StreamRange{Tenant: kt, Index: catalog.IndexEmittedAt}, c.opts, c.size)
			if !slices.Equal(got, c.want) {
				t.Fatalf("the page has the events %v, want %v", got, c.want)
			}
			if len(tx.recordedRanges) != 1 || !bytes.Equal(tx.recordedRanges[0][0], c.lower) || !bytes.Equal(tx.recordedRanges[0][1], c.upper) {
				t.Errorf("the page recorded the reads %x, want [%x %x]", tx.recordedRanges, c.lower, c.upper)
			}
		})
	}
}

// Bounds of emitted_at narrow a read by sequence number to the events whose
// emitted_at is in the bounds. The events 3 and 4 have one emitted_at, so a
// bound at that time takes both or neither.
func TestScanStreamPageNarrowsBySeqWithEmittedAt(t *testing.T) {
	for _, c := range []struct {
		name string
		time StreamRange
		want []uint64
	}{
		{"from the time of 3 and 4", StreamRange{Index: catalog.IndexEmittedAt, TimeLower: opt.Some[ids.EpochMicros](300)}, []uint64{3, 4, 5, 6}},
		{"after the time of 3 and 4", StreamRange{Index: catalog.IndexEmittedAt, TimeLower: opt.Some[ids.EpochMicros](301)}, []uint64{5, 6}},
		{"before the time of 3 and 4", StreamRange{Index: catalog.IndexEmittedAt, TimeUpper: opt.Some[ids.EpochMicros](300)}, []uint64{1, 2}},
		{"up to the time of 3 and 4", StreamRange{Index: catalog.IndexEmittedAt, TimeUpper: opt.Some[ids.EpochMicros](301)}, []uint64{1, 2, 3, 4}},
		{"after every event", StreamRange{Index: catalog.IndexEmittedAt, TimeLower: opt.Some[ids.EpochMicros](601)}, nil},
		{"between", StreamRange{Index: catalog.IndexEmittedAt, TimeLower: opt.Some[ids.EpochMicros](150), TimeUpper: opt.Some[ids.EpochMicros](550)}, []uint64{2, 3, 4, 5}},
	} {
		t.Run(c.name, func(t *testing.T) {
			tx, s := pageStream(t, keyspace.NoTenant(), 6, 10)
			got, _ := pageOf(t, tx, s, StreamRange{}, c.time, StreamPageOptions{}, 100)
			if !slices.Equal(got, c.want) {
				t.Errorf("the page has the events %v, want %v", got, c.want)
			}
		})
	}
}

// scheduledVisibleAt holds the visible_at of the scheduled events of
// scheduledStream, by sequence number. The index by visible_at has them in
// the order of the sequence numbers 2, 4, 3, 6, 1, 5: two events at each
// time, in the order of seq.
var scheduledVisibleAt = []int64{0, 3000, 1000, 2000, 1000, 3000, 2000}

// scheduledOrder is the order of the events of scheduledStream in the index
// by visible_at.
var scheduledOrder = []uint64{2, 4, 3, 6, 1, 5}

// schedMemTxn is a streamMemTxn whose Scan records the range that it
// reads.
type schedMemTxn struct{ *streamMemTxn }

func (schedMemTxn) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (schedMemTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func (m schedMemTxn) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	if err := m.RecordReadRange(src, lower, upper); err != nil {
		return err
	}
	return m.LookupRange(lower, upper, fn)
}

// scheduledStream adds to tx the scheduled events of the tenant kt of the
// Stream of pageStream: an event for each sequence number from 1 to 6, at
// the position base + its sequence number, whose payload has payloadBytes
// bytes and whose one header has two bytes. emitted_at of an event is 100
// microseconds for each sequence number, and its visible_at is in
// scheduledVisibleAt. The bytes of each event hold another visible_at, so
// a read shows the times of the key by event ID. The token of the receipt
// of an event is 7 times its sequence number.
func scheduledStream(t *testing.T, tx *streamMemTxn, kt keyspace.Tenant, base uint64, payloadBytes int) {
	t.Helper()
	tid, has := kt.ID()
	for seq := uint64(1); seq <= 6; seq++ {
		at, visible := seq*100, scheduledVisibleAt[seq]
		id := scheduledEventID(seq)
		e := logentry.StreamEvent{EventID: id, Seq: ids.StreamSeq(seq), EmittedAt: ids.EpochMicros(at), VisibleAt: ids.EpochMicros(at), HasTenant: has, TenantTypeID: typestest.TenantTypeID, Tenant: tid, Headers: []logentry.StreamHeader{{Name: "h", Value: logentry.NewEventText("v")}}, Payload: logentry.NewEventBytes(testPayload(t, kt, payloadBytes))}
		data, err := logentry.EncodeStreamEvent(e)
		if err != nil {
			t.Fatal(err)
		}
		pos := base + seq
		tx.events[pos] = data
		put := func(key []byte, err error, value []byte) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
			tx.keys[string(key)] = value
		}
		idValue := streamkey.EncodeStreamEventIDValue(id)
		byID, err := streamkey.StreamSchedByIDKey(pageStreamID, kt, id)
		put(byID, err, streamkey.EncodeStreamScheduled(streamkey.StreamScheduled{
			StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(pos), Size: uint32(e.Size())},
			Seq:            ids.StreamSeq(seq), EmittedAt: ids.EpochMicros(at), VisibleAt: ids.EpochMicros(visible), Token: 7 * seq,
		}))
		byTime, err := streamkey.StreamSchedByTimeKey(pageStreamID, kt, ids.EpochMicros(visible), ids.StreamSeq(seq))
		put(byTime, err, idValue)
		bySeq, err := streamkey.StreamSchedBySeqKey(pageStreamID, kt, ids.StreamSeq(seq))
		put(bySeq, err, idValue)
		byEmitted, err := streamkey.StreamSchedByEmittedAtKey(pageStreamID, kt, ids.EpochMicros(at), ids.StreamSeq(seq))
		put(byEmitted, err, idValue)
		byName, err := streamkey.StreamSchedByNameKey(pageStreamID, kt, fmt.Sprintf("n%d", seq))
		put(byName, err, idValue)
	}
	part, err := streamkey.EncodeStreamTenantPart(kt)
	if err != nil {
		t.Fatal(err)
	}
	// The key of the next scheduled event of the tenant has its position in
	// place of its sequence number, so that each tenant has its own key.
	tx.keys[string(streamkey.StreamShardSchedKey(pageStreamID, ids.EpochMicros(scheduledVisibleAt[scheduledOrder[0]]), ids.StreamSeq(base+scheduledOrder[0])))] = part
}

// scheduledEventID returns the event ID of the scheduled event seq of
// scheduledStream.
func scheduledEventID(seq uint64) [16]byte { return [16]byte{15: byte(seq)} }

// newScheduledTxn returns a transaction with the scheduled events of
// scheduledStream for each tenant of kts, the first at the positions from
// 100, and the Stream.
func newScheduledTxn(t *testing.T, payloadBytes int, kts ...keyspace.Tenant) (*streamMemTxn, catalog.StreamRef) {
	t.Helper()
	tx := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
	for i, kt := range kts {
		scheduledStream(t, tx, kt, 100*uint64(i+1), payloadBytes)
	}
	return tx, testRef()
}

// scheduledPageOf reads a page of the scheduled events of kt with
// ScanScheduledPage, of the range rng, ending it with a lookahead after size
// events, and returns the sequence numbers of the events that fn got.
func scheduledPageOf(t *testing.T, tx *streamMemTxn, s catalog.StreamRef, rng StreamRange, opts StreamPageOptions, size int) ([]uint64, PageScanResult) {
	t.Helper()
	var got []uint64
	res, err := ScanScheduledPage(source.TransactionalEventScan(tx, tx), nil, pageStatement(t), s, rng, opts, func(values []types.Value, _ int) (PageAction, error) {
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

// The scan bound of a page of the scheduled events counts the size of each
// event that its key by event ID holds, at least 64 bytes: with events of
// 12 bytes, which count 64 bytes, a limit of 192 bytes reads three events,
// and a limit of 191 bytes two. The first event
// is read whatever its size. The page reads the events in the order of
// visible_at and then of seq, and reads the bytes of no event after the
// bound.
func TestScanScheduledPageCountsTheSizeOfEachEvent(t *testing.T) {
	for _, c := range []struct {
		limit int64
		want  []uint64
	}{
		{192, []uint64{2, 4, 3}},
		{191, []uint64{2, 4}},
		{1, []uint64{2}},
	} {
		t.Run(fmt.Sprint(c.limit), func(t *testing.T) {
			tx, s := newScheduledTxn(t, 10, keyspace.NoTenant())
			got, res := scheduledPageOf(t, tx, s, StreamRange{Tenant: keyspace.NoTenant()}, StreamPageOptions{ScanLimit: mustBytesLimit(t, c.limit)}, 100)
			if !slices.Equal(got, c.want) {
				t.Errorf("the page has the events %v, want %v", got, c.want)
			}
			if !res.HasMore || !res.CutOff || res.ScannedBytes != int64(64*len(c.want)) {
				t.Errorf("the result = %+v, want a cut off after %d bytes", res, 64*len(c.want))
			}
			if last := res.LastScannedRow[catalog.SeqColumn].AsUint64(); last != c.want[len(c.want)-1] {
				t.Errorf("the last scanned event = %d, want %d", last, c.want[len(c.want)-1])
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

// A scheduled event has the times of its key by event ID, and the receipt
// that the token of that key and its tenant give.
func TestAScheduledEventHasTheTimesAndTheReceiptOfItsKey(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	tx, s := newScheduledTxn(t, 10, kt)
	var rows [][]types.Value
	err := ScanScheduled(source.TransactionalEventScan(tx, tx), nil, pageStatement(t), s, StreamRange{Tenant: kt}, func(values []types.Value) error {
		rows = append(rows, values)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 6 {
		t.Fatalf("the read gave %d events, want 6", len(rows))
	}
	for _, values := range rows {
		seq := values[catalog.SeqColumn].AsUint64()
		if len(values) != catalog.ReceiptColumn+1+len(testEvents.Columns) || values[catalog.EmittedAtColumn].AsTimestamp().Micros() != int64(seq)*100 || values[catalog.VisibleAtColumn].AsTimestamp().Micros() != scheduledVisibleAt[seq] || values[testTenantColumn(catalog.ReceiptColumn+1)].AsString() != "acme" {
			t.Errorf("the event %d = %v, want the times of its key by event ID and the tenant acme", seq, values)
			continue
		}
		r, err := streamkey.DecodeReceipt(values[catalog.ReceiptColumn].AsString())
		if err != nil {
			t.Fatal(err)
		}
		if want := (streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: pageStreamID, EventID: scheduledEventID(seq), Token: streamkey.NewReceiptToken(7 * seq), Tenant: kt}); r != want {
			t.Errorf("the receipt of the event %d = %+v, want %+v", seq, r, want)
		}
	}
}

// A page of the scheduled events records the read of the keys by visible_at
// from its boundary up to the key that it touched last: the lookahead, the
// last event before a cut off, or the end of the range. A boundary of
// visible_at and seq orders the events of one visible_at by seq. The bounds
// of visible_at of the range narrow the read on both sides of the boundary,
// and a boundary out of them reads and records nothing.
func TestScanScheduledPageRecordsTheTouchedSpan(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "a")
	key := func(seq uint64) []byte {
		k, err := streamkey.StreamSchedByTimeKey(pageStreamID, kt, ids.EpochMicros(scheduledVisibleAt[seq]), ids.StreamSeq(seq))
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	whole, err := streamkey.StreamSchedByTimeSpan(pageStreamID, kt)
	if err != nil {
		t.Fatal(err)
	}
	at := func(seq uint64) StreamPageOptions {
		return StreamPageOptions{Boundary: opt.Some(StreamBoundary{Seq: ids.StreamSeq(seq), At: ids.EpochMicros(scheduledVisibleAt[seq])})}
	}
	with := func(o StreamPageOptions, f func(*StreamPageOptions)) StreamPageOptions {
		f(&o)
		return o
	}
	incl := func(o *StreamPageOptions) {
		b, _ := o.Boundary.Get()
		b.Inclusive = true
		o.Boundary = opt.Some(b)
	}
	timeKey := func(at int64) []byte {
		k, err := streamkey.StreamSchedByTimeKey(pageStreamID, kt, ids.EpochMicros(at), 0)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	all := StreamRange{Tenant: kt}
	from2000 := StreamRange{Tenant: kt, TimeLower: opt.Some[ids.EpochMicros](2000)}
	to3000 := StreamRange{Tenant: kt, TimeUpper: opt.Some[ids.EpochMicros](3000)}
	between := StreamRange{Tenant: kt, TimeLower: opt.Some[ids.EpochMicros](2000), TimeUpper: opt.Some[ids.EpochMicros](3000)}
	for _, c := range []struct {
		name  string
		rng   StreamRange
		opts  StreamPageOptions
		size  int
		want  []uint64
		lower []byte
		upper []byte
	}{
		{"forward from the start", all, StreamPageOptions{}, 100, scheduledOrder, whole.Start, whole.End},
		{"forward after a boundary", all, at(2), 2, []uint64{4, 3}, codec.KeyAfter(key(2)), codec.KeyAfter(key(6))},
		{"forward at a boundary", all, with(at(4), incl), 2, []uint64{4, 3}, key(4), codec.KeyAfter(key(6))},
		{"forward to the end", all, at(1), 5, []uint64{5}, codec.KeyAfter(key(1)), whole.End},
		{"forward cut off", all, with(at(2), func(o *StreamPageOptions) { o.ScanLimit = mustBytesLimit(t, 128) }), 5, []uint64{4, 3}, codec.KeyAfter(key(2)), codec.KeyAfter(key(3))},
		{"reverse before a boundary", all, with(at(1), func(o *StreamPageOptions) { o.Reverse = true }), 2, []uint64{6, 3}, key(4), key(1)},
		{"reverse at a boundary", all, with(at(1), func(o *StreamPageOptions) { o.Reverse = true; incl(o) }), 2, []uint64{1, 6}, key(3), codec.KeyAfter(key(1))},
		{"reverse to the start", all, with(at(3), func(o *StreamPageOptions) { o.Reverse = true }), 5, []uint64{4, 2}, whole.Start, key(3)},
		{"forward between bounds", between, StreamPageOptions{}, 100, []uint64{3, 6}, timeKey(2000), timeKey(3000)},
		{"forward from a lower bound after a boundary", from2000, at(2), 100, []uint64{3, 6, 1, 5}, timeKey(2000), whole.End},
		{"forward from a boundary after a lower bound", from2000, at(3), 1, []uint64{6}, codec.KeyAfter(key(3)), codec.KeyAfter(key(1))},
		{"forward from a boundary after the upper bound", to3000, at(1), 100, nil, nil, nil},
		{"reverse from an upper bound before a boundary", between, with(at(5), func(o *StreamPageOptions) { o.Reverse = true }), 100, []uint64{6, 3}, timeKey(2000), timeKey(3000)},
		{"reverse from a boundary before an upper bound", to3000, with(at(6), func(o *StreamPageOptions) { o.Reverse = true; incl(o) }), 2, []uint64{6, 3}, key(4), codec.KeyAfter(key(6))},
		{"reverse from a boundary before the lower bound", from2000, with(at(4), func(o *StreamPageOptions) { o.Reverse = true }), 100, nil, nil, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			tx, s := newScheduledTxn(t, 10, kt)
			got, _ := scheduledPageOf(t, tx, s, c.rng, c.opts, c.size)
			if !slices.Equal(got, c.want) {
				t.Fatalf("the page has the events %v, want %v", got, c.want)
			}
			if c.lower == nil {
				if len(tx.recordedRanges) != 0 {
					t.Errorf("the page recorded the reads %x, want none", tx.recordedRanges)
				}
				return
			}
			if len(tx.recordedRanges) != 1 || !bytes.Equal(tx.recordedRanges[0][0], c.lower) || !bytes.Equal(tx.recordedRanges[0][1], c.upper) {
				t.Errorf("the page recorded the reads %x, want [%x %x]", tx.recordedRanges, c.lower, c.upper)
			}
		})
	}
}

// A read of the scheduled events of one tenant reads the index by sequence
// number between bounds of seq, the index by emitted_at between bounds of
// emitted_at, the index by visible_at between bounds of visible_at or whole
// without a bound, and the one key of a name or of an event ID, and records
// the read of the range that it read. A read of every tenant reads the
// events of each tenant with scheduled events.
func TestScanScheduledReadsTheIndexOfItsBounds(t *testing.T) {
	a, none := keyspace.ForTenant(typestest.TenantTypeID, "a"), keyspace.NoTenant()
	span := func(s keyspace.Span, err error) keyspace.Span {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	key := func(k []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	byTime := span(streamkey.StreamSchedByTimeSpan(pageStreamID, a))
	byEmitted := span(streamkey.StreamSchedByEmittedAtSpan(pageStreamID, a))
	for _, c := range []struct {
		name         string
		r            StreamRange
		want         []uint64
		lower, upper []byte
	}{
		{"no bound", StreamRange{Tenant: a, Index: catalog.IndexVisibleAt}, scheduledOrder, byTime.Start, byTime.End},
		{"bounds of visible_at", StreamRange{Tenant: a, Index: catalog.IndexVisibleAt, TimeLower: opt.Some[ids.EpochMicros](2000), TimeUpper: opt.Some[ids.EpochMicros](3000)}, []uint64{3, 6}, key(streamkey.StreamSchedByTimeKey(pageStreamID, a, 2000, 0)), key(streamkey.StreamSchedByTimeKey(pageStreamID, a, 3000, 0))},
		{"a name", StreamRange{Tenant: a, Index: catalog.IndexEventName, Name: "n4"}, []uint64{4}, key(streamkey.StreamSchedByNameKey(pageStreamID, a, "n4")), append(key(streamkey.StreamSchedByNameKey(pageStreamID, a, "n4")), 0)},
		{"a name of no event", StreamRange{Tenant: a, Index: catalog.IndexEventName, Name: "n9"}, nil, key(streamkey.StreamSchedByNameKey(pageStreamID, a, "n9")), append(key(streamkey.StreamSchedByNameKey(pageStreamID, a, "n9")), 0)},
		{"an event ID", StreamRange{Tenant: a, Index: catalog.IndexEventID, EventID: scheduledEventID(5)}, []uint64{5}, key(streamkey.StreamSchedByIDKey(pageStreamID, a, scheduledEventID(5))), append(key(streamkey.StreamSchedByIDKey(pageStreamID, a, scheduledEventID(5))), 0)},
		{"bounds of seq", StreamRange{Tenant: a, SeqLower: opt.Some[ids.StreamSeq](2), SeqUpper: opt.Some[ids.StreamSeq](5)}, []uint64{2, 3, 4}, key(streamkey.StreamSchedBySeqKey(pageStreamID, a, 2)), key(streamkey.StreamSchedBySeqKey(pageStreamID, a, 5))},
		{"a bound of emitted_at", StreamRange{Tenant: a, Index: catalog.IndexEmittedAt, TimeLower: opt.Some[ids.EpochMicros](300)}, []uint64{3, 4, 5, 6}, key(streamkey.StreamSchedByEmittedAtKey(pageStreamID, a, 300, 0)), byEmitted.End},
		{"bounds that leave nothing", StreamRange{Tenant: a, SeqLower: opt.Some[ids.StreamSeq](5), SeqUpper: opt.Some[ids.StreamSeq](5)}, nil, nil, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			tx, s := newScheduledTxn(t, 10, a, none)
			var got []uint64
			err := ScanScheduled(source.TransactionalEventScan(schedMemTxn{tx}, schedMemTxn{tx}), nil, pageStatement(t), s, c.r, func(values []types.Value) error {
				got = append(got, values[catalog.SeqColumn].AsUint64())
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, c.want) {
				t.Errorf("the read gave the events %v, want %v", got, c.want)
			}
			switch {
			case c.lower == nil && len(tx.recordedRanges) != 0:
				t.Errorf("the read recorded %x, want nothing", tx.recordedRanges)
			case c.lower != nil && (len(tx.recordedRanges) != 1 || !bytes.Equal(tx.recordedRanges[0][0], c.lower) || !bytes.Equal(tx.recordedRanges[0][1], c.upper)):
				t.Errorf("the read recorded %x, want [%x %x]", tx.recordedRanges, c.lower, c.upper)
			}
		})
	}

	tx, s := newScheduledTxn(t, 10, a, none, keyspace.ForTenant(typestest.TenantTypeID, "b"))
	got := map[string][]uint64{}
	err := ScanScheduled(source.TransactionalEventScan(tx, tx), nil, pageStatement(t), s, StreamRange{Every: true}, func(values []types.Value) error {
		tenant := "none"
		if v := values[testTenantColumn(catalog.ReceiptColumn+1)]; !v.IsNull() {
			tenant = v.AsString()
		}
		got[tenant] = append(got[tenant], values[catalog.SeqColumn].AsUint64())
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || !slices.Equal(got["a"], scheduledOrder) || !slices.Equal(got["b"], scheduledOrder) {
		t.Errorf("the read of every tenant gave %v, want the events of a and b, and none with no tenant", got)
	}
}

// A key of an index of the scheduled events whose event has no key by event
// ID fails the read.
func TestScanScheduledFailsOnAnEventWithNoKeyByEventID(t *testing.T) {
	tx, s := newScheduledTxn(t, 10, keyspace.NoTenant())
	byID, err := streamkey.StreamSchedByIDKey(pageStreamID, keyspace.NoTenant(), scheduledEventID(3))
	if err != nil {
		t.Fatal(err)
	}
	delete(tx.keys, string(byID))
	err = ScanScheduled(source.TransactionalEventScan(tx, tx), nil, pageStatement(t), s, StreamRange{}, func([]types.Value) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "has no key by event ID") {
		t.Errorf("the read = %v, want the error of an event with no key by event ID", err)
	}
}

// On a reverse page with a boundary where TimeUpper lowers the scan end below
// the unclipped upper bound (the boundary clamped to seq.SeqUpper),
// ScanStreamPage records one contiguous StreamBySeq range extending up to the
// unclipped upper bound, without recording the full _emitted_at range or
// conflicting with events at or past an exclusive boundary.
func TestScanStreamPageReverseBoundaryRecordsClippedTail(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "clip")
	s := testRef()
	seqKey := func(seq ids.StreamSeq) []byte {
		k, err := streamkey.StreamBySeqKey(pageStreamID, kt, seq)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	wholeSeq, err := streamkey.StreamBySeqSpan(pageStreamID, kt)
	if err != nil {
		t.Fatal(err)
	}
	emittedKey := func(at ids.EpochMicros, seq ids.StreamSeq) []byte {
		k, err := streamkey.StreamByEmittedAtKey(pageStreamID, kt, at, seq)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	newSnap := func(omit opt.Val[ids.StreamSeq]) *countingStreamTxn {
		skipSeq, hasOmit := omit.Get()
		tx := newCountingStreamTxn()
		for i := range 6 {
			seq := ids.StreamSeq(i + 1)
			if hasOmit && seq == skipSeq {
				continue
			}
			at := ids.EpochMicros((i + 1) * 100)
			tx.addBySeq(t, kt, seq, ids.Stamp(at), at, true)
		}
		tx.setStats(t, kt, 0)
		tx.sortEntries()
		return tx
	}
	lo := ids.EpochMicros(200)
	hi := ids.EpochMicros(400) // firstSeqFrom(400) == seq 4
	timeRng := StreamRange{Tenant: kt, Index: catalog.IndexEmittedAt, TimeLower: opt.Some(lo), TimeUpper: opt.Some(hi)}
	emittedWhole, err := streamkey.StreamByEmittedAtSpan(pageStreamID, kt)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name         string
		omitSeq      opt.Val[ids.StreamSeq]
		seqRng       StreamRange
		timeRng      StreamRange
		opts         StreamPageOptions
		pageSize     int
		wantRows     []uint64
		wantSeqRange opt.Val[[2][]byte]
		wantEmitted  bool
	}{
		{
			name:         "exclusive boundary past time upper full scan",
			seqRng:       StreamRange{Tenant: kt},
			timeRng:      timeRng,
			opts:         StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 8})},
			pageSize:     10,
			wantRows:     []uint64{3, 2},
			wantSeqRange: opt.Some([2][]byte{seqKey(2), seqKey(8)}),
		},
		{
			name:         "exclusive boundary past time upper partial lookahead",
			seqRng:       StreamRange{Tenant: kt},
			timeRng:      timeRng,
			opts:         StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 8})},
			pageSize:     1,
			wantRows:     []uint64{3},
			wantSeqRange: opt.Some([2][]byte{seqKey(2), seqKey(8)}),
		},
		{
			name:         "exclusive boundary past time upper byte cutoff",
			seqRng:       StreamRange{Tenant: kt},
			timeRng:      timeRng,
			opts:         StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 8}), ScanLimit: mustBytesLimit(t, 64)},
			pageSize:     10,
			wantRows:     []uint64{3},
			wantSeqRange: opt.Some([2][]byte{seqKey(3), seqKey(8)}),
		},
		{
			name:         "inclusive boundary at time upper clips boundary seq",
			seqRng:       StreamRange{Tenant: kt},
			timeRng:      timeRng,
			opts:         StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 4, Inclusive: true})},
			pageSize:     10,
			wantRows:     []uint64{3, 2},
			wantSeqRange: opt.Some([2][]byte{seqKey(2), seqKey(5)}),
		},
		{
			name:         "inclusive MaxUint64 boundary extends to tenant span end",
			seqRng:       StreamRange{Tenant: kt},
			timeRng:      timeRng,
			opts:         StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: math.MaxUint64, Inclusive: true})},
			pageSize:     10,
			wantRows:     []uint64{3, 2},
			wantSeqRange: opt.Some([2][]byte{seqKey(2), wholeSeq.End}),
		},
		{
			name:         "caller SeqUpper clamps clipped tail",
			seqRng:       StreamRange{Tenant: kt, SeqUpper: opt.Some[ids.StreamSeq](6)},
			timeRng:      timeRng,
			opts:         StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 9})},
			pageSize:     10,
			wantRows:     []uint64{3, 2},
			wantSeqRange: opt.Some([2][]byte{seqKey(2), seqKey(6)}),
		},
		{
			name:        "empty scan below time upper records emitted_at",
			seqRng:      StreamRange{Tenant: kt, SeqLower: opt.Some[ids.StreamSeq](3)},
			timeRng:     StreamRange{Tenant: kt, Index: catalog.IndexEmittedAt, TimeUpper: opt.Some[ids.EpochMicros](300)},
			opts:        StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 8})},
			pageSize:    10,
			wantRows:    nil,
			wantEmitted: true,
		},
		{
			name:         "caller SeqLower with clipped tail",
			seqRng:       StreamRange{Tenant: kt, SeqLower: opt.Some[ids.StreamSeq](3)},
			timeRng:      StreamRange{Tenant: kt, Index: catalog.IndexEmittedAt, TimeUpper: opt.Some[ids.EpochMicros](400)},
			opts:         StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 8})},
			pageSize:     10,
			wantRows:     []uint64{3},
			wantSeqRange: opt.Some([2][]byte{seqKey(3), seqKey(8)}),
		},
		{
			name:         "zero-entry non-empty span records clipped tail",
			omitSeq:      opt.Some[ids.StreamSeq](3),
			seqRng:       StreamRange{Tenant: kt, SeqLower: opt.Some[ids.StreamSeq](3)},
			timeRng:      StreamRange{Tenant: kt, Index: catalog.IndexEmittedAt, TimeUpper: opt.Some[ids.EpochMicros](400)},
			opts:         StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 8})},
			pageSize:     10,
			wantRows:     nil,
			wantSeqRange: opt.Some([2][]byte{seqKey(3), seqKey(8)}),
		},
		{
			name:         "exclusive boundary equal to time upper clips nothing",
			seqRng:       StreamRange{Tenant: kt},
			timeRng:      timeRng,
			opts:         StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 4})},
			pageSize:     10,
			wantRows:     []uint64{3, 2},
			wantSeqRange: opt.Some([2][]byte{seqKey(2), seqKey(4)}),
		},
		{
			name:         "time upper beyond all stamps clips nothing",
			seqRng:       StreamRange{Tenant: kt},
			timeRng:      StreamRange{Tenant: kt, Index: catalog.IndexEmittedAt, TimeLower: opt.Some(lo), TimeUpper: opt.Some[ids.EpochMicros](900)},
			opts:         StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 8})},
			pageSize:     10,
			wantRows:     []uint64{6, 5, 4, 3, 2},
			wantSeqRange: opt.Some([2][]byte{seqKey(2), seqKey(8)}),
		},
		{
			name:         "reverse first page without boundary keeps emitted_at range",
			seqRng:       StreamRange{Tenant: kt},
			timeRng:      timeRng,
			opts:         StreamPageOptions{Reverse: true},
			pageSize:     1,
			wantRows:     []uint64{3},
			wantSeqRange: opt.Some([2][]byte{seqKey(2), seqKey(4)}),
			wantEmitted:  true,
		},
		{
			name:        "empty scan between time lower and time upper records emitted_at",
			seqRng:      StreamRange{Tenant: kt},
			timeRng:     StreamRange{Tenant: kt, Index: catalog.IndexEmittedAt, TimeLower: opt.Some[ids.EpochMicros](420), TimeUpper: opt.Some[ids.EpochMicros](450)},
			opts:        StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 8})},
			pageSize:    10,
			wantRows:    nil,
			wantEmitted: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx := newSnap(tc.omitSeq)
			var got []uint64
			_, err := ScanStreamPage(source.TransactionalEventScan(tx, tx), nil, pageStatement(t), s, tc.seqRng, tc.timeRng, tc.opts, func(values []types.Value, _ int) (PageAction, error) {
				got = append(got, values[catalog.SeqColumn].AsUint64())
				if len(got) == tc.pageSize {
					return PageLookahead, nil
				}
				return PageContinue, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, tc.wantRows) {
				t.Fatalf("rows = %v, want %v", got, tc.wantRows)
			}
			seqRanges := 0
			matched := false
			wantSeq, checkSeq := tc.wantSeqRange.Get()
			for _, r := range tx.recordedFull {
				if bytes.HasPrefix(r[0], wholeSeq.Start) {
					seqRanges++
					if checkSeq && bytes.Equal(r[0], wantSeq[0]) && bytes.Equal(r[1], wantSeq[1]) {
						matched = true
					}
				}
			}
			if !checkSeq {
				if seqRanges != 0 {
					t.Errorf("StreamBySeq ranges = %x (count=%d), want none", tx.recordedFull, seqRanges)
				}
			} else if seqRanges != 1 || !matched {
				t.Errorf("StreamBySeq ranges = %x (count=%d), want single range [%x %x]", tx.recordedFull, seqRanges, wantSeq[0], wantSeq[1])
			}
			gotEmitted := slices.ContainsFunc(tx.recordedFull, func(r [2][]byte) bool {
				loWant, hiWant := emittedWhole.Start, emittedWhole.End
				if tlo, has := tc.timeRng.TimeLower.Get(); has {
					loWant = emittedKey(tlo, 0)
				}
				if thi, has := tc.timeRng.TimeUpper.Get(); has {
					hiWant = emittedKey(thi, 0)
				}
				return bytes.Equal(r[0], loWant) && bytes.Equal(r[1], hiWant)
			})
			if gotEmitted != tc.wantEmitted {
				t.Errorf("recorded full _emitted_at range = %v, want %v (ranges=%x)", gotEmitted, tc.wantEmitted, tx.recordedFull)
			}
		})
	}

	// Verify exact conflict precision against a late event at seq 7 and the
	// token event itself at seq 8 (exclusive boundary).
	tx := newSnap(opt.None[ids.StreamSeq]())
	var got []uint64
	_, err = ScanStreamPage(source.TransactionalEventScan(tx, tx), nil, pageStatement(t), s, StreamRange{Tenant: kt}, timeRng, StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 8})}, func(values []types.Value, _ int) (PageAction, error) {
		got = append(got, values[catalog.SeqColumn].AsUint64())
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	inRange := func(key []byte) bool {
		return slices.ContainsFunc(tx.recordedFull, func(r [2][]byte) bool {
			return bytes.Compare(key, r[0]) >= 0 && bytes.Compare(key, r[1]) < 0
		})
	}
	if !inRange(seqKey(7)) && !inRange(emittedKey(250, 7)) {
		t.Fatalf("late event at seq 7 (emitted=250) missed conflict (ranges=%x)", tx.recordedFull)
	}
	if inRange(seqKey(8)) || inRange(emittedKey(250, 8)) {
		t.Fatalf("token boundary event at seq 8 (emitted=250) caused needless conflict (ranges=%x)", tx.recordedFull)
	}
}

// TestScanStreamPageRecordedRangesMatchModel generates deterministic random
// stream snapshots, page options, and concurrent mutations (late async
// deliveries exceeding MaxEmitDelay, clock step-backs, scheduled promotions,
// and deletions). When neither snapshot hits a byte-limit cutoff, any change
// to the returned page or HasMore must be covered by a recorded OCC read range
// containing the mutation's StreamBySeq or StreamByEmittedAt key. When either
// snapshot hits CutOff, any change to the matching visible events within the
// first page's extent (through beforeRes.LastScannedRow in scan order when
// beforeRes.HasMore, or the full matching range otherwise) must be covered.
func TestScanStreamPageRecordedRangesMatchModel(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "prop")
	s := testRef()
	rng := rand.New(rand.NewPCG(2548, 2587))

	type modelEvent struct {
		seq       ids.StreamSeq
		stamp     ids.Stamp
		emittedAt ids.EpochMicros
		visible   bool
	}
	buildTxn := func(events []modelEvent) *countingStreamTxn {
		tx := newCountingStreamTxn()
		var maxDelay ids.DurationMicros
		for _, ev := range events {
			if d := ev.stamp.DelaySince(ev.emittedAt); d > maxDelay {
				maxDelay = d
			}
			if ev.visible {
				tx.addBySeq(t, kt, ev.seq, ev.stamp, ev.emittedAt, true)
			}
		}
		tx.setStats(t, kt, maxDelay)
		tx.sortEntries()
		return tx
	}
	runPage := func(tx *countingStreamTxn, seqRng, timeRng StreamRange, opts StreamPageOptions, pageSize int) ([]uint64, PageScanResult) {
		var got []uint64
		res, err := ScanStreamPage(source.TransactionalEventScan(tx, tx), nil, pageStatement(t), s, seqRng, timeRng, opts, func(values []types.Value, _ int) (PageAction, error) {
			got = append(got, values[catalog.SeqColumn].AsUint64())
			if len(got) == pageSize {
				return PageLookahead, nil
			}
			return PageContinue, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return got, res
	}
	keyInRecorded := func(ranges [][2][]byte, key []byte) bool {
		return slices.ContainsFunc(ranges, func(r [2][]byte) bool {
			return bytes.Compare(key, r[0]) >= 0 && bytes.Compare(key, r[1]) < 0
		})
	}

	optTime := func(p int) opt.Val[ids.EpochMicros] {
		if rng.IntN(p) == 0 {
			return opt.None[ids.EpochMicros]()
		}
		return opt.Some(ids.EpochMicros((rng.IntN(12) + 1) * 100))
	}
	optSeq := func(p int, maxSeq uint64) opt.Val[ids.StreamSeq] {
		if rng.IntN(p) == 0 {
			return opt.None[ids.StreamSeq]()
		}
		return opt.Some(ids.StreamSeq(rng.IntN(int(maxSeq) + 4)))
	}

	for trial := range 6000 {
		n := rng.IntN(9)
		events := make([]modelEvent, 0, n)
		curStamp := ids.Stamp(100)
		nextSeq := ids.StreamSeq(1)
		allowPriorDelay := rng.IntN(2) == 0
		for range n {
			curStamp += ids.Stamp(rng.IntN(2) * 150)
			if curStamp > 1100 {
				curStamp = 1100
			}
			emitted := curStamp.EpochMicros()
			if allowPriorDelay && rng.IntN(4) == 0 {
				// Simulate an earlier async emit or backward clock step.
				back := ids.DurationMicros((rng.IntN(5) + 1) * 100)
				if emitted > ids.EpochMicros(back) {
					emitted = emitted.Sub(back)
				}
			}
			events = append(events, modelEvent{
				seq:       nextSeq,
				stamp:     curStamp,
				emittedAt: emitted,
				visible:   rng.IntN(5) != 0,
			})
			nextSeq++
		}

		seqRng := StreamRange{
			Tenant:   kt,
			SeqLower: optSeq(3, uint64(nextSeq)),
			SeqUpper: optSeq(2, uint64(nextSeq)),
		}
		timeRng := StreamRange{
			Tenant:    kt,
			Index:     catalog.IndexEmittedAt,
			TimeLower: optTime(3),
			TimeUpper: optTime(2),
		}
		var bnd opt.Val[StreamBoundary]
		if rng.IntN(5) != 0 {
			var bSeq ids.StreamSeq
			switch rng.IntN(8) {
			case 0:
				bSeq = 0
			case 1:
				bSeq = math.MaxUint64
			default:
				// Include nextSeq+1/+2 to represent tokens from a newer snapshot.
				bSeq = ids.StreamSeq(rng.IntN(int(nextSeq) + 4))
			}
			bnd = opt.Some(StreamBoundary{Seq: bSeq, Inclusive: rng.IntN(3) == 0})
		}
		scanLimit := UnlimitedPageScan()
		if rng.IntN(4) == 0 {
			scanLimit = mustBytesLimit(t, int64(64*(rng.IntN(3)+1)))
		}
		opts := StreamPageOptions{
			Reverse:   rng.IntN(2) == 0,
			Boundary:  bnd,
			ScanLimit: scanLimit,
		}
		pageSize := rng.IntN(4) + 1

		baseTx := buildTxn(events)
		before, beforeRes := runPage(baseTx, seqRng, timeRng, opts, pageSize)
		baseRecorded := slices.Clone(baseTx.recordedFull)
		matchingWithinExtent := func(evts []modelEvent) []ids.StreamSeq {
			if lo, hasLo := timeRng.TimeLower.Get(); hasLo {
				if hi, hasHi := timeRng.TimeUpper.Get(); hasHi && lo >= hi {
					return nil
				}
			}
			effLower, effUpper := seqRng.SeqLower, seqRng.SeqUpper
			if bnd, has := opts.Boundary.Get(); has {
				b := bnd.Seq
				switch {
				case !opts.Reverse && bnd.Inclusive:
					if prev, ok := effLower.Get(); !ok || b > prev {
						effLower = opt.Some(b)
					}
				case !opts.Reverse && b == math.MaxUint64:
					return nil
				case !opts.Reverse:
					if prev, ok := effLower.Get(); !ok || b+1 > prev {
						effLower = opt.Some(b + 1)
					}
				case !bnd.Inclusive:
					if prev, ok := effUpper.Get(); !ok || b < prev {
						effUpper = opt.Some(b)
					}
				case b != math.MaxUint64:
					if prev, ok := effUpper.Get(); !ok || b+1 < prev {
						effUpper = opt.Some(b + 1)
					}
				}
			}
			var lastSeq opt.Val[ids.StreamSeq]
			if beforeRes.HasMore {
				if len(beforeRes.LastScannedRow) == 0 {
					t.Fatalf("trial %d: HasMore with empty LastScannedRow (before=%v res=%+v)", trial, before, beforeRes)
				}
				lastSeq = opt.Some(ids.StreamSeq(beforeRes.LastScannedRow[catalog.SeqColumn].AsUint64()))
			}
			var seqs []ids.StreamSeq
			for _, ev := range evts {
				if !ev.visible {
					continue
				}
				if lo, has := timeRng.TimeLower.Get(); has && ev.emittedAt < lo {
					continue
				}
				if hi, has := timeRng.TimeUpper.Get(); has && ev.emittedAt >= hi {
					continue
				}
				if lo, has := effLower.Get(); has && ev.seq < lo {
					continue
				}
				if hi, has := effUpper.Get(); has && ev.seq >= hi {
					continue
				}
				if last, has := lastSeq.Get(); has {
					if !opts.Reverse && ev.seq > last {
						continue
					}
					if opts.Reverse && ev.seq < last {
						continue
					}
				}
				seqs = append(seqs, ev.seq)
			}
			return seqs
		}

		// Build mutations covering late async delivery, clock step-back,
		// scheduled event promotion, visible event deletion, and a newer-token
		// pair where late1 lands between the clipped upper bound and a token
		// obtained from late2.
		type mutation struct {
			name    string
			targets []modelEvent
			next    []modelEvent
		}
		var muts []mutation
		lateEmitted := ids.EpochMicros((rng.IntN(12) + 1) * 100)
		lateStamp := max(curStamp, ids.Stamp(lateEmitted)) + ids.Stamp(rng.IntN(6)*200)
		lateEv := modelEvent{seq: nextSeq, stamp: lateStamp, emittedAt: lateEmitted, visible: true}
		muts = append(muts, mutation{"deliver_or_emit", []modelEvent{lateEv}, append(slices.Clone(events), lateEv)})
		if trial%4 == 0 {
			lateEv2 := modelEvent{seq: nextSeq + 1, stamp: lateStamp, emittedAt: lateEmitted, visible: true}
			muts = append(muts, mutation{"deliver_pair", []modelEvent{lateEv, lateEv2}, append(slices.Clone(events), lateEv, lateEv2)})
		}
		for i, ev := range events {
			cp := slices.Clone(events)
			if !ev.visible {
				cp[i].visible = true
				muts = append(muts, mutation{"promote", []modelEvent{ev}, cp})
			} else {
				cp[i].visible = false
				muts = append(muts, mutation{"delete", []modelEvent{ev}, cp})
			}
		}

		for _, m := range muts {
			afterTx := buildTxn(m.next)
			after, afterRes := runPage(afterTx, seqRng, timeRng, opts, pageSize)
			// When a byte-limit cutoff triggers on either snapshot, compare
			// matching visible events within the extent the first page covered
			// (without re-running the page on baseTx, which would mutate its
			// recorded ranges). Compare the single page and HasMore otherwise.
			var changed bool
			if beforeRes.CutOff || afterRes.CutOff {
				changed = !slices.Equal(matchingWithinExtent(events), matchingWithinExtent(m.next))
			} else {
				changed = !slices.Equal(before, after) || beforeRes.HasMore != afterRes.HasMore
			}
			if !changed {
				continue
			}
			hit := false
			for _, target := range m.targets {
				bySeq, err := streamkey.StreamBySeqKey(pageStreamID, kt, target.seq)
				if err != nil {
					t.Fatal(err)
				}
				byEmitted, err := streamkey.StreamByEmittedAtKey(pageStreamID, kt, target.emittedAt, target.seq)
				if err != nil {
					t.Fatal(err)
				}
				if keyInRecorded(baseRecorded, bySeq) || keyInRecorded(baseRecorded, byEmitted) {
					hit = true
					break
				}
			}
			if !hit {
				t.Fatalf("trial %d mut %s: page changed %v -> %v (res %+v -> %+v) without OCC conflict (seqRng=%+v timeRng=%+v opts=%+v pageSize=%d targets=%+v events=%+v ranges=%x)",
					trial, m.name, before, after, beforeRes, afterRes, seqRng, timeRng, opts, pageSize, m.targets, events, baseRecorded)
			}
		}
	}
}
