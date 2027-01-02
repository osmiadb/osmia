package access

import (
	"bytes"
	"cmp"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

const testEventID = ids.ObjectID(90)

type countingEventLogTxn struct {
	entries      []sortedKV
	stats        map[string][]byte
	events       map[uint64][]byte
	keysRead     int
	segReads     int
	recordedFull [][2][]byte
}

func newCountingEventLogTxn() *countingEventLogTxn {
	return &countingEventLogTxn{
		stats:  map[string][]byte{},
		events: map[uint64][]byte{},
	}
}

func (m *countingEventLogTxn) sortEntries() {
	slices.SortFunc(m.entries, func(a, b sortedKV) int { return cmp.Compare(a.key, b.key) })
}

func (m *countingEventLogTxn) resetCounts() {
	m.keysRead = 0
	m.segReads = 0
	m.recordedFull = nil
}

func (m *countingEventLogTxn) Lookup(key []byte) ([]byte, bool, error) {
	m.keysRead++
	if v, ok := m.stats[string(key)]; ok {
		return v, true, nil
	}
	i, ok := slices.BinarySearchFunc(m.entries, string(key), func(e sortedKV, target string) int {
		return cmp.Compare(e.key, target)
	})
	if !ok {
		return nil, false, nil
	}
	return m.entries[i].value, true, nil
}

func (m *countingEventLogTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	lo, hi := string(lower), string(upper)
	i, _ := slices.BinarySearchFunc(m.entries, lo, func(e sortedKV, target string) int { return cmp.Compare(e.key, target) })
	for ; i < len(m.entries) && (upper == nil || m.entries[i].key < hi); i++ {
		m.keysRead++
		if err := fn([]byte(m.entries[i].key), m.entries[i].value); err != nil {
			return err
		}
	}
	return nil
}

func (m *countingEventLogTxn) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	lo, hi := string(lower), string(upper)
	i := len(m.entries)
	if upper != nil {
		i, _ = slices.BinarySearchFunc(m.entries, hi, func(e sortedKV, target string) int { return cmp.Compare(e.key, target) })
	}
	for i--; i >= 0 && m.entries[i].key >= lo; i-- {
		m.keysRead++
		if err := fn([]byte(m.entries[i].key), m.entries[i].value); err != nil {
			return err
		}
	}
	return nil
}

func (m *countingEventLogTxn) LookupFirst(lower, upper []byte) (key, value []byte, found bool, err error) {
	err = m.LookupRange(lower, upper, func(k, v []byte) error {
		key, value, found = bytes.Clone(k), bytes.Clone(v), true
		return errPageStop
	})
	if found {
		return key, value, true, nil
	}
	return nil, nil, false, err
}

func (m *countingEventLogTxn) LookupLast(lower, upper []byte) (key, value []byte, found bool, err error) {
	err = m.LookupRangeReverse(lower, upper, func(k, v []byte) error {
		key, value, found = bytes.Clone(k), bytes.Clone(v), true
		return errPageStop
	})
	if found {
		return key, value, true, nil
	}
	return nil, nil, false, err
}

func (m *countingEventLogTxn) RecordReadRange(_ catalog.ReadSource, lower, upper []byte) error {
	m.recordedFull = append(m.recordedFull, [2][]byte{bytes.Clone(lower), bytes.Clone(upper)})
	return nil
}
func (*countingEventLogTxn) RecordReadKey(catalog.ReadSource, []byte) error { return nil }
func (*countingEventLogTxn) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}
func (*countingEventLogTxn) RemainingReadRecord() int64              { return 1 << 30 }
func (m *countingEventLogTxn) Cursor() (txn.ReadCursor, error)       { return nil, fmt.Errorf("unused") }
func (m *countingEventLogTxn) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (m *countingEventLogTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}
func (m *countingEventLogTxn) StreamEvent([]byte, uint64) ([]byte, error) {
	return nil, fmt.Errorf("StreamEvent must not be called for EVENT logs")
}
func (m *countingEventLogTxn) StreamEventAt(streamID logentry.StreamID, _ []byte, pos uint64) ([]byte, error) {
	if streamID != logentry.StreamID(testEventID) {
		return nil, fmt.Errorf("unexpected streamID %d", streamID)
	}
	m.segReads++
	data, ok := m.events[pos]
	if !ok {
		return nil, fmt.Errorf("missing payload at pos %d", pos)
	}
	return data, nil
}

func (m *countingEventLogTxn) add(t *testing.T, kt keyspace.Tenant, seq ids.StreamSeq, stamp ids.Stamp, emitted ids.EpochMicros, withPayload bool) {
	t.Helper()
	var size uint32 = 64
	if withPayload {
		e := logentry.StreamEvent{
			EventID:   [16]byte{byte(seq)},
			Seq:       seq,
			EmittedAt: emitted,
			VisibleAt: emitted,
			Headers:   []logentry.StreamHeader{{Name: "h", Value: logentry.NewEventText("v")}},
			Payload:   logentry.NewEventBytes(testPayload(t, kt, 10)),
		}
		data, err := logentry.EncodeStreamEvent(e)
		if err != nil {
			t.Fatal(err)
		}
		m.events[uint64(seq)] = data
		size = uint32(e.Size())
	}
	k, err := eventkey.EventBySeqKey(testEventID, kt, seq)
	if err != nil {
		t.Fatal(err)
	}
	m.entries = append(m.entries, sortedKV{
		key:   string(k),
		value: eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{Pos: ids.StreamPos(seq), Size: size, Stamp: stamp, EmittedAt: emitted}),
	})
}

func (m *countingEventLogTxn) setStats(t *testing.T, kt keyspace.Tenant, maxLead ids.DurationMicros) {
	t.Helper()
	k, err := eventkey.EventTenantStatsKey(testEventID, kt)
	if err != nil {
		t.Fatal(err)
	}
	m.stats[string(k)] = eventkey.EncodeEventTenantStats(eventkey.EventTenantStats{MaxStampLead: maxLead})
}

func testEventRef() catalog.EventRef {
	def := catalog.NewEvent(testEventID)
	def.Columns = []catalog.Column{
		{ID: 1, Name: "tn", Type: typestest.Tenant(types.Of(types.String)), Stage: catalog.StagePublic},
		{ID: 2, Name: "p", Type: typestest.Nullable(types.Of(types.Bytes)), Stage: catalog.StagePublic},
	}
	def.MaxColumnID = 2
	def.TenantKey = opt.Some(catalog.TenantKeySpec{Column: 1, Type: typestest.TenantTypeID})
	return catalog.EventRef{ID: testEventID, Def: def, Name: "public.ev"}
}

func TestScanEventLogPageClippedTailAndMaxStampLead(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	ev := testEventRef()
	tx := newCountingEventLogTxn()
	// Events 1..10 at 100..1000, except event 9 has EmittedAt=750 with Stamp=900 (lead=150).
	for i := ids.StreamSeq(1); i <= 10; i++ {
		at := ids.EpochMicros(i * 100)
		stamp := ids.Stamp(at)
		if i == 9 {
			at = 750
		}
		tx.add(t, kt, i, stamp, at, true)
	}
	tx.setStats(t, kt, 150)
	tx.sortEntries()

	// Reverse page with boundary=10 (exclusive) and TimeUpper=650:
	// hiStamp = 650 + 150 = 800 -> upperSeq = 8 < unclippedUpper(10).
	timeRng := EventLogRange{Tenant: kt, Index: catalog.IndexEmittedAt, TimeLower: opt.Some[ids.EpochMicros](200), TimeUpper: opt.Some[ids.EpochMicros](650)}
	var got []uint64
	_, err := ScanEventLogPage(
		source.TransactionalEventScan(tx, tx), nil, pageStatement(t), ev,
		EventLogRange{Tenant: kt}, timeRng,
		StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 10}), ScanLimit: UnlimitedPageScan()},
		func(values []types.Value, _ int) (PageAction, error) {
			got = append(got, values[catalog.EventLogSeqColumn].AsUint64())
			return PageContinue, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []uint64{6, 5, 4, 3, 2}) {
		t.Fatalf("got seqs %v, want [6 5 4 3 2]", got)
	}
	wantUpper, err := eventkey.EventBySeqKey(testEventID, kt, 10)
	if err != nil {
		t.Fatal(err)
	}
	seqSpan, err := eventkey.EventBySeqSpan(testEventID, kt)
	if err != nil {
		t.Fatal(err)
	}
	anchored := false
	for _, r := range tx.recordedFull {
		if bytes.Compare(r[0], seqSpan.Start) >= 0 && bytes.Compare(r[1], seqSpan.End) <= 0 && bytes.Equal(r[1], wantUpper) {
			anchored = true
		}
	}
	if !anchored {
		t.Fatalf("reverse clipped-tail range did not anchor upper bound at seq 10; recorded=%d", len(tx.recordedFull))
	}

	// Out-of-range EmittedAt entry (seq 7 with EmittedAt=700 inside widened [200, 800)) was skipped without .seg read.
	if tx.segReads != len(got) {
		t.Fatalf("segReads = %d, want %d (must skip out-of-range EmittedAt without payload read)", tx.segReads, len(got))
	}

	// Inverted time bounds return empty with zero reads.
	tx.resetCounts()
	inv := EventLogRange{Tenant: kt, Index: catalog.IndexEmittedAt, TimeLower: opt.Some[ids.EpochMicros](500), TimeUpper: opt.Some[ids.EpochMicros](500)}
	res, err := ScanEventLogPage(source.TransactionalEventScan(tx, tx), nil, pageStatement(t), ev, EventLogRange{Tenant: kt}, inv, StreamPageOptions{}, func([]types.Value, int) (PageAction, error) {
		t.Fatal("unexpected row")
		return PageStop, nil
	})
	if err != nil || tx.keysRead != 0 || res.HasMore || res.CutOff || len(tx.recordedFull) != 0 {
		t.Fatalf("inverted bounds: err=%v keysRead=%d res=%+v ranges=%d", err, tx.keysRead, res, len(tx.recordedFull))
	}
}

func TestScanEventLogPageClippedTailSubcases(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	ev := testEventRef()
	wholeSeq, err := eventkey.EventBySeqSpan(testEventID, kt)
	if err != nil {
		t.Fatal(err)
	}
	seqKey := func(s ids.StreamSeq) []byte {
		k, err := eventkey.EventBySeqKey(testEventID, kt, s)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	timeRng := EventLogRange{Tenant: kt, Index: catalog.IndexEmittedAt, TimeLower: opt.Some[ids.EpochMicros](200), TimeUpper: opt.Some[ids.EpochMicros](400)}

	for _, tc := range []struct {
		name         string
		omitSeq      opt.Val[ids.StreamSeq]
		seqRng       EventLogRange
		opts         StreamPageOptions
		wantRows     []uint64
		wantSeqUpper []byte
	}{
		{
			name:         "inclusive boundary at time upper clips boundary seq",
			seqRng:       EventLogRange{Tenant: kt},
			opts:         StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 4, Inclusive: true}), ScanLimit: UnlimitedPageScan()},
			wantRows:     []uint64{3, 2},
			wantSeqUpper: seqKey(5),
		},
		{
			name:         "inclusive MaxUint64 boundary extends to tenant span end",
			seqRng:       EventLogRange{Tenant: kt},
			opts:         StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: math.MaxUint64, Inclusive: true}), ScanLimit: UnlimitedPageScan()},
			wantRows:     []uint64{3, 2},
			wantSeqUpper: wholeSeq.End,
		},
		{
			name:         "caller SeqUpper clamps clipped tail",
			seqRng:       EventLogRange{Tenant: kt, SeqUpper: opt.Some[ids.StreamSeq](6)},
			opts:         StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 9}), ScanLimit: UnlimitedPageScan()},
			wantRows:     []uint64{3, 2},
			wantSeqUpper: seqKey(6),
		},
		{
			name:         "zero-entry non-empty span records clipped tail",
			omitSeq:      opt.Some[ids.StreamSeq](3),
			seqRng:       EventLogRange{Tenant: kt, SeqLower: opt.Some[ids.StreamSeq](3)},
			opts:         StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 8}), ScanLimit: UnlimitedPageScan()},
			wantRows:     nil,
			wantSeqUpper: seqKey(8),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := newCountingEventLogTxn()
			omit, hasOmit := tc.omitSeq.Get()
			for i := ids.StreamSeq(1); i <= 9; i++ {
				if hasOmit && i == omit {
					continue
				}
				at := ids.EpochMicros(i * 100)
				tx.add(t, kt, i, ids.Stamp(at), at, true)
			}
			tx.setStats(t, kt, 0)
			tx.sortEntries()
			var got []uint64
			if _, err := ScanEventLogPage(
				source.TransactionalEventScan(tx, tx), nil, pageStatement(t), ev,
				tc.seqRng, timeRng, tc.opts,
				func(values []types.Value, _ int) (PageAction, error) {
					got = append(got, values[catalog.EventLogSeqColumn].AsUint64())
					return PageContinue, nil
				},
			); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, tc.wantRows) {
				t.Fatalf("got rows %v, want %v", got, tc.wantRows)
			}
			found := false
			for _, r := range tx.recordedFull {
				if bytes.Compare(r[0], wholeSeq.Start) >= 0 && bytes.Compare(r[1], wholeSeq.End) <= 0 && bytes.Equal(r[1], tc.wantSeqUpper) {
					found = true
				}
			}
			if !found {
				t.Fatalf("expected recorded EventBySeq upper=%x, got %d ranges", tc.wantSeqUpper, len(tx.recordedFull))
			}
		})
	}
}

func TestReadTenantEventStatsUsesMinPosNotEventScan(t *testing.T) {
	var kvEntries []sortedKV
	for i := range 3 {
		kt := keyspace.ForTenant(typestest.TenantTypeID, fmt.Sprintf("t%d", i))
		mp, err := eventkey.EventShardMinPosKey(testEventID, ids.StreamPos(i*100), kt)
		if err != nil {
			t.Fatal(err)
		}
		kvEntries = append(kvEntries, sortedKV{key: string(mp)})
		tk, err := eventkey.EventTenantStatsKey(testEventID, kt)
		if err != nil {
			t.Fatal(err)
		}
		kvEntries = append(kvEntries, sortedKV{key: string(tk), value: eventkey.EncodeEventTenantStats(eventkey.EventTenantStats{Count: 50, Bytes: 3200})})
		for s := range 50 {
			bk, _ := eventkey.EventBySeqKey(testEventID, kt, ids.StreamSeq(s+1))
			kvEntries = append(kvEntries, sortedKV{key: string(bk), value: make([]byte, eventkey.EventBySeqValueSize)})
		}
	}
	slices.SortFunc(kvEntries, func(a, b sortedKV) int { return cmp.Compare(a.key, b.key) })
	reads := 0
	look := func(lower, upper []byte, fn func(key, value []byte) error) error {
		lo, hi := string(lower), string(upper)
		i, _ := slices.BinarySearchFunc(kvEntries, lo, func(e sortedKV, target string) int { return cmp.Compare(e.key, target) })
		for ; i < len(kvEntries) && kvEntries[i].key < hi; i++ {
			reads++
			if err := fn([]byte(kvEntries[i].key), kvEntries[i].value); err != nil {
				return err
			}
		}
		return nil
	}
	var count int
	if err := ReadTenantEventStats(look, pageStatement(t), testEventID, tenant.Key{}, func(TenantEventStats) error {
		count++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// 3 EventShardMinPos keys + 3 EventTenantStats keys = 6 reads (never scanning the 150 EventBySeq keys).
	if count != 3 || reads != 6 {
		t.Fatalf("count=%d reads=%d, want count=3 reads=6", count, reads)
	}
}

func TestScanEventLogPageScanLimitCountsSkippedEntries(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	ev := testEventRef()
	tx := newCountingEventLogTxn()
	// Events 1..3 carry Stamp=200 with EmittedAt < TimeLower(150) (skipped on forward scan);
	// events 4..6 carry Stamp=300..320 with EmittedAt >= TimeUpper(250) (skipped on reverse scan);
	// event 7 carries Stamp=500 so firstEventSeqFrom(hiStamp=450) sets SeqUpper=7.
	for _, e := range []struct {
		seq     ids.StreamSeq
		stamp   ids.Stamp
		emitted ids.EpochMicros
	}{
		{1, 200, 50},
		{2, 200, 60},
		{3, 200, 70},
		{4, 300, 300},
		{5, 310, 310},
		{6, 320, 320},
		{7, 500, 500},
	} {
		tx.add(t, kt, e.seq, e.stamp, e.emitted, true)
	}
	tx.setStats(t, kt, 200)
	tx.sortEntries()

	k1, err := eventkey.EventBySeqKey(testEventID, kt, 1)
	if err != nil {
		t.Fatal(err)
	}
	entryBytes := int64(len(k1) + eventkey.EventBySeqValueSize)
	timeRng := EventLogRange{
		Tenant:    kt,
		Index:     catalog.IndexEmittedAt,
		TimeLower: opt.Some[ids.EpochMicros](150),
		TimeUpper: opt.Some[ids.EpochMicros](250),
	}

	for _, tc := range []struct {
		name    string
		reverse bool
		wantSeq uint64
	}{
		{name: "lower bound skip charges bytes and stops", reverse: false, wantSeq: 2},
		{name: "upper bound skip charges bytes and stops", reverse: true, wantSeq: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx.resetCounts()
			res, err := ScanEventLogPage(
				source.TransactionalEventScan(tx, tx), nil, pageStatement(t), ev,
				EventLogRange{Tenant: kt}, timeRng,
				StreamPageOptions{Reverse: tc.reverse, ScanLimit: mustBytesLimit(t, 2*entryBytes)},
				func([]types.Value, int) (PageAction, error) {
					t.Fatal("unexpected emitted row for skipped entries")
					return PageStop, nil
				},
			)
			if err != nil {
				t.Fatal(err)
			}
			if !res.CutOff || !res.HasMore {
				t.Fatalf("res = %+v, want CutOff=true HasMore=true", res)
			}
			if res.ScannedBytes != 2*entryBytes {
				t.Fatalf("ScannedBytes = %d, want %d", res.ScannedBytes, 2*entryBytes)
			}
			if tx.segReads != 0 {
				t.Fatalf("segReads = %d, want 0 for skipped entries", tx.segReads)
			}
			if gotSeq := res.LastScannedRow[catalog.EventLogSeqColumn].AsUint64(); gotSeq != tc.wantSeq {
				t.Fatalf("LastScannedRow[_seq] = %d, want %d", gotSeq, tc.wantSeq)
			}
			if gotTenant := res.LastScannedRow[catalog.EventLogSystemColumnCount].AsString(); gotTenant != "acme" {
				t.Fatalf("LastScannedRow[tn] = %q, want %q", gotTenant, "acme")
			}
		})
	}
}
