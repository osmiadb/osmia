package access

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// streamMemTxn holds the keys of the indexes of the events of a Stream, and
// the bytes of each event at its position.
type streamMemTxn struct {
	*pageMemTxn
	events map[uint64][]byte
	// fetched holds the sequence numbers of the events that StreamEvent read.
	fetched []uint64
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

// pageStream returns the events of the tenant kt of a Stream: an event for
// each sequence number from 1 to n, at the position of its sequence number,
// whose payload has payloadBytes bytes and whose one header has two bytes.
// emitted_at of an event is 100 microseconds for each sequence number,
// except that the events 3 and 4 have one emitted_at.
func pageStream(t *testing.T, kt keyspace.Tenant, n int, payloadBytes int) (*streamMemTxn, Stream) {
	t.Helper()
	tx := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
	for seq := uint64(1); seq <= uint64(n); seq++ {
		at := int64(seq) * 100
		if seq == 4 {
			at = 300
		}
		e := logentry.StreamEvent{Seq: seq, EmittedAt: at, VisibleAt: at, Type: "e", Headers: []logentry.StreamHeader{{Name: "h", Value: "v"}}, Payload: bytes.Repeat([]byte{'p'}, payloadBytes)}
		data, err := logentry.EncodeStreamEvent(e)
		if err != nil {
			t.Fatal(err)
		}
		tx.events[seq] = data
		ref := keyspace.StreamEventRef{Pos: seq, Size: uint32(e.Size())}
		bySeq, err := keyspace.StreamBySeqKey(pageStreamID, kt, seq)
		if err != nil {
			t.Fatal(err)
		}
		tx.keys[string(bySeq)] = keyspace.EncodeStreamBySeqValue(keyspace.StreamBySeqValue{StreamEventRef: ref, EmittedAt: at, VisibleAt: at})
		byTime, err := keyspace.StreamByEmittedAtKey(pageStreamID, kt, at, seq)
		if err != nil {
			t.Fatal(err)
		}
		tx.keys[string(byTime)] = keyspace.EncodeStreamByEmittedAtValue(keyspace.StreamByEmittedAtValue{StreamEventRef: ref, VisibleAt: at})
	}
	return tx, Stream{Def: &catalog.Stream{ID: pageStreamID}, Name: "public.s"}
}

func pageStatement(t *testing.T) *account.Statement {
	return account.NewRequest(t.Context(), tenant.ID{}, account.User).Transaction(func() error { return nil }).Statement()
}

// pageOf reads a page with ScanStreamPage, ending it with a lookahead after
// size events, and returns the sequence numbers of the events that fn got.
func pageOf(t *testing.T, tx *streamMemTxn, s Stream, seq, time StreamRange, opts StreamPageOptions, size int) ([]uint64, PageScanResult) {
	t.Helper()
	var got []uint64
	res, err := ScanStreamPage(tx, nil, pageStatement(t), s, seq, time, opts, func(values []types.Value, _ int) (PageAction, error) {
		got = append(got, values[SeqColumn].AsUint64())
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
// headers of each event: with events of 12 bytes, a limit of 36 bytes reads
// three events, and a limit of 35 bytes two. The first event is read
// whatever its size.
func TestScanStreamPageCountsPayloadAndHeaderBytes(t *testing.T) {
	for _, c := range []struct {
		limit int64
		want  []uint64
	}{
		{36, []uint64{1, 2, 3}},
		{35, []uint64{1, 2}},
		{1, []uint64{1}},
	} {
		t.Run(fmt.Sprint(c.limit), func(t *testing.T) {
			tx, s := pageStream(t, keyspace.NoTenant(), 6, 10)
			got, res := pageOf(t, tx, s, StreamRange{}, StreamRange{ByTime: true}, StreamPageOptions{ScanLimit: c.limit}, 100)
			if !slices.Equal(got, c.want) {
				t.Errorf("the page has the events %v, want %v", got, c.want)
			}
			if !res.HasMore || !res.CutOff || res.ScannedBytes != int64(12*len(c.want)) {
				t.Errorf("the result = %+v, want a cut off after %d bytes", res, 12*len(c.want))
			}
			if last := res.LastScannedRow[SeqColumn].AsUint64(); last != c.want[len(c.want)-1] {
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
	got, res := pageOf(t, tx, s, StreamRange{}, StreamRange{ByTime: true}, StreamPageOptions{ScanLimit: 24}, 2)
	if !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("the page has the events %v, want [1 2]", got)
	}
	if !res.HasMore || res.CutOff || res.ScannedBytes != 24 {
		t.Errorf("the result = %+v, want more events, no cut off, and 24 bytes", res)
	}
	if !slices.Equal(tx.fetched, []uint64{1, 2}) {
		t.Errorf("the scan read the events %v, want [1 2]", tx.fetched)
	}
}

// A page records the read of the keys by sequence number from its boundary
// up to the key that it touched last: the lookahead, the last event before a
// cut off, or the end of the range.
func TestScanStreamPageRecordsTheTouchedSpan(t *testing.T) {
	kt := keyspace.ForTenant("a")
	key := func(seq uint64) []byte {
		k, err := keyspace.StreamBySeqKey(pageStreamID, kt, seq)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	whole, err := keyspace.StreamBySeqSpan(pageStreamID, kt)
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
		{"forward after a boundary", StreamPageOptions{HasBoundary: true, Boundary: 2}, 2, []uint64{3, 4}, key(3), keyAfter(key(5))},
		{"forward at a boundary", StreamPageOptions{HasBoundary: true, Boundary: 2, Inclusive: true}, 2, []uint64{2, 3}, key(2), keyAfter(key(4))},
		{"forward to the end", StreamPageOptions{HasBoundary: true, Boundary: 4}, 5, []uint64{5, 6}, key(5), whole.End},
		{"forward cut off", StreamPageOptions{HasBoundary: true, Boundary: 1, ScanLimit: 24}, 5, []uint64{2, 3}, key(2), keyAfter(key(3))},
		{"reverse before a boundary", StreamPageOptions{Reverse: true, HasBoundary: true, Boundary: 5}, 2, []uint64{4, 3}, key(2), key(5)},
		{"reverse at a boundary", StreamPageOptions{Reverse: true, HasBoundary: true, Boundary: 5, Inclusive: true}, 2, []uint64{5, 4}, key(3), key(6)},
		{"reverse to the start", StreamPageOptions{Reverse: true, HasBoundary: true, Boundary: 3}, 5, []uint64{2, 1}, whole.Start, key(3)},
	} {
		t.Run(c.name, func(t *testing.T) {
			tx, s := pageStream(t, kt, 6, 10)
			got, _ := pageOf(t, tx, s, StreamRange{Tenant: kt}, StreamRange{Tenant: kt, ByTime: true}, c.opts, c.size)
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
		{"from the time of 3 and 4", StreamRange{ByTime: true, HasLower: true, TimeLower: 300}, []uint64{3, 4, 5, 6}},
		{"after the time of 3 and 4", StreamRange{ByTime: true, HasLower: true, TimeLower: 301}, []uint64{5, 6}},
		{"before the time of 3 and 4", StreamRange{ByTime: true, HasUpper: true, TimeUpper: 300}, []uint64{1, 2}},
		{"up to the time of 3 and 4", StreamRange{ByTime: true, HasUpper: true, TimeUpper: 301}, []uint64{1, 2, 3, 4}},
		{"after every event", StreamRange{ByTime: true, HasLower: true, TimeLower: 601}, nil},
		{"between", StreamRange{ByTime: true, HasLower: true, TimeLower: 150, HasUpper: true, TimeUpper: 550}, []uint64{2, 3, 4, 5}},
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
