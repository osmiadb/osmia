package access

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type sortedKV struct {
	key   string
	value []byte
}

// countingStreamTxn serves StreamBySeq lookups from a sorted slice using
// binary search so large streams stay fast, counts every key read across
// Lookup and range scans, and records RecordReadRange calls.
type countingStreamTxn struct {
	entries        []sortedKV
	stats          map[string][]byte
	events         map[uint64][]byte
	keysRead       int
	recordedRanges [][3]string
	recordedFull   [][2][]byte
}

func newCountingStreamTxn() *countingStreamTxn {
	return &countingStreamTxn{
		stats:  map[string][]byte{},
		events: map[uint64][]byte{},
	}
}

func (m *countingStreamTxn) sortEntries() {
	slices.SortFunc(m.entries, func(a, b sortedKV) int {
		return cmp.Compare(a.key, b.key)
	})
}

func (m *countingStreamTxn) resetCounts() {
	m.keysRead = 0
	m.recordedRanges = nil
	m.recordedFull = nil
}

func (m *countingStreamTxn) Lookup(key []byte) ([]byte, bool, error) {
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

func (m *countingStreamTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	lo := string(lower)
	hi := string(upper)
	i, _ := slices.BinarySearchFunc(m.entries, lo, func(e sortedKV, target string) int {
		return cmp.Compare(e.key, target)
	})
	for ; i < len(m.entries) && (upper == nil || m.entries[i].key < hi); i++ {
		m.keysRead++
		if err := fn([]byte(m.entries[i].key), m.entries[i].value); err != nil {
			return err
		}
	}
	return nil
}

func (m *countingStreamTxn) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	lo := string(lower)
	hi := string(upper)
	i := len(m.entries)
	if upper != nil {
		i, _ = slices.BinarySearchFunc(m.entries, hi, func(e sortedKV, target string) int {
			return cmp.Compare(e.key, target)
		})
	}
	for i--; i >= 0 && m.entries[i].key >= lo; i-- {
		m.keysRead++
		if err := fn([]byte(m.entries[i].key), m.entries[i].value); err != nil {
			return err
		}
	}
	return nil
}

func (m *countingStreamTxn) RecordReadRange(_ catalog.ReadSource, lower, upper []byte) error {
	m.recordedRanges = append(m.recordedRanges, [3]string{"range", string(lower), string(upper)})
	m.recordedFull = append(m.recordedFull, [2][]byte{bytes.Clone(lower), bytes.Clone(upper)})
	return nil
}

func (*countingStreamTxn) RecordReadKey(catalog.ReadSource, []byte) error { return nil }
func (*countingStreamTxn) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}
func (*countingStreamTxn) RemainingReadRecord() int64            { return 1 << 30 }
func (m *countingStreamTxn) Cursor() (txn.ReadCursor, error)     { return rangeCursor{m}, nil }
func (*countingStreamTxn) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (*countingStreamTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}
func (m *countingStreamTxn) LookupFirst(lower, upper []byte) (key, value []byte, found bool, err error) {
	err = m.LookupRange(lower, upper, func(k, v []byte) error {
		key, value, found = bytes.Clone(k), bytes.Clone(v), true
		return errPageStop
	})
	if errors.Is(err, errPageStop) {
		return key, value, true, nil
	}
	return nil, nil, false, err
}

func (m *countingStreamTxn) LookupLast(lower, upper []byte) (key, value []byte, found bool, err error) {
	err = m.LookupRangeReverse(lower, upper, func(k, v []byte) error {
		key, value, found = bytes.Clone(k), bytes.Clone(v), true
		return errPageStop
	})
	if errors.Is(err, errPageStop) {
		return key, value, true, nil
	}
	return nil, nil, false, err
}

func (m *countingStreamTxn) StreamEventAt(_ logentry.StreamID, key []byte, pos uint64) ([]byte, error) {
	return m.StreamEvent(key, pos)
}
func (m *countingStreamTxn) StreamEvent(_ []byte, pos uint64) ([]byte, error) {
	data, ok := m.events[pos]
	if !ok {
		return nil, fmt.Errorf("missing event payload at pos %d", pos)
	}
	return data, nil
}

func (m *countingStreamTxn) addBySeq(t *testing.T, kt keyspace.Tenant, seq ids.StreamSeq, stamp ids.Stamp, emitted ids.EpochMicros, withPayload bool) {
	t.Helper()
	var size uint32 = 64
	if withPayload {
		e := logentry.StreamEvent{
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
	bySeq, err := streamkey.StreamBySeqKey(pageStreamID, kt, seq)
	if err != nil {
		t.Fatal(err)
	}
	val := streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{
		StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(seq), Size: size},
		Stamp:          stamp,
		EmittedAt:      emitted,
		VisibleAt:      emitted,
	})
	m.entries = append(m.entries, sortedKV{key: string(bySeq), value: val})
}

func (m *countingStreamTxn) setStats(t *testing.T, kt keyspace.Tenant, maxEmitDelay ids.DurationMicros) {
	t.Helper()
	k, err := streamkey.StreamTenantStatsKey(pageStreamID, kt)
	if err != nil {
		t.Fatal(err)
	}
	m.stats[string(k)] = streamkey.EncodeStreamTenantStats(streamkey.StreamTenantStats{
		MaxEmitDelay: maxEmitDelay,
	})
}

func runCountingPage(t *testing.T, tx *countingStreamTxn, s catalog.StreamRef, kt keyspace.Tenant, rng StreamRange, opts StreamPageOptions, pageSize int) ([]uint64, PageScanResult) {
	t.Helper()
	var got []uint64
	res, err := ScanStreamPage(source.TransactionalEventScan(tx, tx), nil, pageStatement(t), s, StreamRange{Tenant: kt}, rng, opts, func(values []types.Value, _ int) (PageAction, error) {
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

// A page over an old window of 1,000 events reads keys proportional to the
// window plus the logarithmic search steps, not the 10,000 or 100,000 later
// events, both forward and in descending _seq order.
func TestScanStreamPageUpperBoundScalesWithWindow(t *testing.T) {
	const (
		windowCount = 1000
		stepMicros  = 100
		bigLimit    = 1 << 30
	)
	kt := keyspace.ForTenant(typestest.TenantTypeID, "w")
	s := testRef()
	windowUpper := ids.EpochMicros((windowCount + 1) * stepMicros)
	rng := StreamRange{Tenant: kt, Index: catalog.IndexEmittedAt, TimeLower: opt.Some[ids.EpochMicros](stepMicros), TimeUpper: opt.Some(windowUpper)}

	build := func(laterCount int) *countingStreamTxn {
		tx := newCountingStreamTxn()
		total := windowCount + laterCount
		for i := range total {
			seq := ids.StreamSeq(i + 1)
			at := ids.EpochMicros((i + 1) * stepMicros)
			tx.addBySeq(t, kt, seq, ids.Stamp(at), at, i < windowCount)
		}
		tx.setStats(t, kt, 0)
		tx.sortEntries()
		return tx
	}

	for _, reverse := range []bool{false, true} {
		name := "asc"
		if reverse {
			name = "desc"
		}
		t.Run(name, func(t *testing.T) {
			tx10k := build(10_000)
			tx100k := build(100_000)

			got10k, _ := runCountingPage(t, tx10k, s, kt, rng, StreamPageOptions{Reverse: reverse, ScanLimit: mustBytesLimit(t, bigLimit)}, windowCount)
			reads10k := tx10k.keysRead

			got100k, _ := runCountingPage(t, tx100k, s, kt, rng, StreamPageOptions{Reverse: reverse, ScanLimit: mustBytesLimit(t, bigLimit)}, windowCount)
			reads100k := tx100k.keysRead

			if len(got10k) != windowCount || len(got100k) != windowCount {
				t.Fatalf("got %d and %d rows, want %d each", len(got10k), len(got100k), windowCount)
			}
			// 100k vs 10k differs by ~log2(10) ~ 3.3 steps per binary search; allow generous headroom
			// while rejecting any linear scan over the 90,000 extra events.
			if reads100k-reads10k > 24 {
				t.Fatalf("key reads jumped from %d (10k later) to %d (100k later); upper bound did not narrow _seq", reads10k, reads100k)
			}
			if reads100k > windowCount+120 {
				t.Fatalf("key reads = %d for %d-row window with 100k later events", reads100k, windowCount)
			}
		})
	}
}

// After one EMIT ASYNC INTO event arrives one hour after it was sent, the
// tenant's page reads its window plus one hour (and includes that event),
// while another tenant without delayed events reads only its own window.
func TestScanStreamPageAsyncEmitDistancePerTenant(t *testing.T) {
	const (
		secMicros  = 1_000_000
		windowSecs = 1000
		hourSecs   = 3600
		laterSecs  = 10_000
		bigLimit   = 1 << 30
	)
	ktA := keyspace.ForTenant(typestest.TenantTypeID, "a")
	ktB := keyspace.ForTenant(typestest.TenantTypeID, "b")
	s := testRef()
	tx := newCountingStreamTxn()
	asyncSeq := ids.StreamSeq(windowSecs + hourSecs + 1)

	populate := func(kt keyspace.Tenant, withAsync bool) {
		var seq ids.StreamSeq = 1
		for i := range windowSecs + hourSecs + laterSecs {
			at := ids.EpochMicros((i + 1) * secMicros)
			if withAsync && i == windowSecs+hourSecs {
				asyncAt := ids.EpochMicros(windowSecs * secMicros)
				tx.addBySeq(t, kt, seq, ids.Stamp(at), asyncAt, true)
				seq++
				continue
			}
			tx.addBySeq(t, kt, seq, ids.Stamp(at), at, i < windowSecs)
			seq++
		}
		var delay ids.DurationMicros
		if withAsync {
			delay = ids.Stamp((windowSecs + hourSecs + 1) * secMicros).DelaySince(ids.EpochMicros(windowSecs * secMicros))
		}
		tx.setStats(t, kt, delay)
	}
	populate(ktA, true)
	populate(ktB, false)
	tx.sortEntries()

	winA := StreamRange{Tenant: ktA, Index: catalog.IndexEmittedAt, TimeLower: opt.Some[ids.EpochMicros](secMicros), TimeUpper: opt.Some[ids.EpochMicros]((windowSecs + 1) * secMicros)}
	gotA, _ := runCountingPage(t, tx, s, ktA, winA, StreamPageOptions{ScanLimit: mustBytesLimit(t, bigLimit)}, windowSecs+10)
	readsA := tx.keysRead
	if len(gotA) != windowSecs+1 || !slices.Contains(gotA, uint64(asyncSeq)) {
		t.Fatalf("tenant A window got %d rows (contains async seq %d: %v), want %d including async event", len(gotA), asyncSeq, slices.Contains(gotA, uint64(asyncSeq)), windowSecs+1)
	}
	// Tenant A reads window + ~1h delay, stopping well before the 10,000 later events.
	if readsA > windowSecs+hourSecs+200 {
		t.Fatalf("tenant A read %d keys, want window (%d) + 1h (%d) + log search", readsA, windowSecs, hourSecs)
	}

	tx.resetCounts()
	winB := StreamRange{Tenant: ktB, Index: catalog.IndexEmittedAt, TimeLower: opt.Some[ids.EpochMicros](secMicros), TimeUpper: opt.Some[ids.EpochMicros]((windowSecs + 1) * secMicros)}
	gotB, _ := runCountingPage(t, tx, s, ktB, winB, StreamPageOptions{ScanLimit: mustBytesLimit(t, bigLimit)}, windowSecs+10)
	readsB := tx.keysRead
	if len(gotB) != windowSecs {
		t.Fatalf("tenant B window got %d rows, want %d", len(gotB), windowSecs)
	}
	if readsB > windowSecs+120 {
		t.Fatalf("tenant B read %d keys; async delay leaked across tenants", readsB)
	}
}

// Skipped keys inside the async-delay tail count toward the page scan bound,
// stopping the page with a token so walking all pages returns each row once.
func TestScanStreamPageSkippedKeysCountTowardScanBound(t *testing.T) {
	const (
		secMicros = 1_000_000
		skipCount = 20
	)
	kt := keyspace.ForTenant(typestest.TenantTypeID, "skip")
	s := testRef()
	tx := newCountingStreamTxn()
	tx.addBySeq(t, kt, 1, ids.Stamp(100*secMicros), ids.EpochMicros(100*secMicros), true)
	for i := range skipCount {
		at := ids.EpochMicros((5000 + i) * secMicros)
		tx.addBySeq(t, kt, ids.StreamSeq(2+i), ids.Stamp(at), at, false)
	}
	asyncSeq := ids.StreamSeq(2 + skipCount)
	asyncStamp := ids.Stamp((5000 + skipCount) * secMicros)
	tx.addBySeq(t, kt, asyncSeq, asyncStamp, ids.EpochMicros(200*secMicros), true)
	tx.setStats(t, kt, asyncStamp.DelaySince(ids.EpochMicros(200*secMicros)))
	tx.sortEntries()

	rng := StreamRange{Tenant: kt, Index: catalog.IndexEmittedAt, TimeLower: opt.Some[ids.EpochMicros](secMicros), TimeUpper: opt.Some[ids.EpochMicros](1000 * secMicros)}
	var (
		all   []uint64
		bound opt.Val[StreamBoundary]
		pages int
	)
	for {
		pages++
		if pages > 50 {
			t.Fatal("pagination did not terminate")
		}
		got, res := runCountingPage(t, tx, s, kt, rng, StreamPageOptions{
			Boundary:  bound,
			ScanLimit: mustBytesLimit(t, 400),
		}, 100)
		all = append(all, got...)
		if !res.HasMore {
			break
		}
		if !res.CutOff {
			t.Fatalf("page %d stopped with HasMore=true and CutOff=false", pages)
		}
		bound = opt.Some(StreamBoundary{Seq: ids.StreamSeq(res.LastScannedRow[catalog.SeqColumn].AsUint64())})
	}
	if pages < 2 {
		t.Fatalf("completed in %d page, want multiple pages when skipped keys count toward scan bound", pages)
	}
	want := []uint64{1, uint64(asyncSeq)}
	if !slices.Equal(all, want) {
		t.Fatalf("paginated rows = %v, want %v", all, want)
	}
}

// The first page after a lower bound performs a logarithmic binary search over
// the tenant's earlier events and is independent of other tenants' events.
func TestScanStreamPageLowerBoundBinarySearchScalesLogN(t *testing.T) {
	const (
		stepMicros = 100
		bigLimit   = 1 << 30
	)
	ktA := keyspace.ForTenant(typestest.TenantTypeID, "a")
	ktB := keyspace.ForTenant(typestest.TenantTypeID, "b")
	s := testRef()

	measure := func(beforeA, eventsB int) int {
		tx := newCountingStreamTxn()
		for i := range beforeA {
			at := ids.EpochMicros((i + 1) * stepMicros)
			tx.addBySeq(t, ktA, ids.StreamSeq(i+1), ids.Stamp(at), at, false)
		}
		targetAt := ids.EpochMicros((beforeA + 1) * stepMicros)
		tx.addBySeq(t, ktA, ids.StreamSeq(beforeA+1), ids.Stamp(targetAt), targetAt, true)
		for i := range eventsB {
			at := ids.EpochMicros((i + 1) * stepMicros)
			tx.addBySeq(t, ktB, ids.StreamSeq(i+1), ids.Stamp(at), at, false)
		}
		tx.setStats(t, ktA, 0)
		tx.sortEntries()
		rng := StreamRange{Tenant: ktA, Index: catalog.IndexEmittedAt, TimeLower: opt.Some(targetAt)}
		got, _ := runCountingPage(t, tx, s, ktA, rng, StreamPageOptions{ScanLimit: mustBytesLimit(t, bigLimit)}, 1)
		if !slices.Equal(got, []uint64{uint64(beforeA + 1)}) {
			t.Fatalf("got %v, want [%d]", got, beforeA+1)
		}
		return tx.keysRead
	}

	r10k := measure(10_000, 0)
	r100k := measure(100_000, 0)
	r100kWithOther := measure(100_000, 100_000)

	if r100k > 40 {
		t.Fatalf("100k lower-bound search read %d keys, want O(log N)", r100k)
	}
	if r100k-r10k > 10 {
		t.Fatalf("key reads jumped from %d (10k) to %d (100k), want logarithmic growth", r10k, r100k)
	}
	if r100kWithOther != r100k {
		t.Fatalf("key reads changed with other tenant events: %d vs %d", r100kWithOther, r100k)
	}
}

// ScanStreamPage records the _emitted_at read range when reaching the upper
// end of a forward scan and on the first page of a DESC scan, and skips it
// for partial forward pages and subsequent DESC pages.
func TestScanStreamPageRecordsEmittedAtReadRange(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "occ")
	s := testRef()
	tx := newCountingStreamTxn()
	for i := range 10 {
		at := ids.EpochMicros((i + 1) * 100)
		tx.addBySeq(t, kt, ids.StreamSeq(i+1), ids.Stamp(at), at, true)
	}
	tx.setStats(t, kt, 0)
	tx.sortEntries()

	lo := ids.EpochMicros(200)
	hi := ids.EpochMicros(800)
	rng := StreamRange{Tenant: kt, Index: catalog.IndexEmittedAt, TimeLower: opt.Some(lo), TimeUpper: opt.Some(hi)}
	wantLo, err := streamkey.StreamByEmittedAtKey(pageStreamID, kt, lo, 0)
	if err != nil {
		t.Fatal(err)
	}
	wantHi, err := streamkey.StreamByEmittedAtKey(pageStreamID, kt, hi, 0)
	if err != nil {
		t.Fatal(err)
	}
	hasEmitted := func() bool {
		for _, r := range tx.recordedFull {
			if bytes.Equal(r[0], wantLo) && bytes.Equal(r[1], wantHi) {
				return true
			}
		}
		return false
	}

	cases := []struct {
		name     string
		opts     StreamPageOptions
		pageSize int
		want     bool
	}{
		{"forward full reaches upper end", StreamPageOptions{}, 20, true},
		{"forward partial with lookahead", StreamPageOptions{}, 2, false},
		{"reverse first page records range", StreamPageOptions{Reverse: true}, 2, true},
		{"reverse page after boundary skips range", StreamPageOptions{Reverse: true, Boundary: opt.Some(StreamBoundary{Seq: 6})}, 2, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx.resetCounts()
			runCountingPage(t, tx, s, kt, rng, tc.opts, tc.pageSize)
			if got := hasEmitted(); got != tc.want {
				t.Fatalf("recorded _emitted_at range = %v, want %v", got, tc.want)
			}
		})
	}
}

// When both TimeLower and TimeUpper are present and TimeLower >= TimeUpper,
// ScanStreamPage returns an empty non-cutoff result without scanning any key
// even under a large MaxEmitDelay.
func TestScanStreamPageInvertedTimeBoundsSkipScan(t *testing.T) {
	kt := keyspace.ForTenant(typestest.TenantTypeID, "inv")
	s := testRef()
	tx := newCountingStreamTxn()
	for i := range 5 {
		at := ids.EpochMicros((i + 1) * 1000)
		tx.addBySeq(t, kt, ids.StreamSeq(i+1), ids.Stamp(at), at, true)
	}
	tx.setStats(t, kt, ids.DurationMicros(10_000_000))
	tx.sortEntries()

	for _, tc := range []struct {
		name   string
		lo, hi ids.EpochMicros
	}{
		{"greater", 5000, 1000},
		{"equal", 3000, 3000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx.resetCounts()
			rng := StreamRange{Tenant: kt, Index: catalog.IndexEmittedAt, TimeLower: opt.Some(tc.lo), TimeUpper: opt.Some(tc.hi)}
			got, res := runCountingPage(t, tx, s, kt, rng, StreamPageOptions{ScanLimit: mustBytesLimit(t, 128)}, 10)
			if len(got) != 0 || tx.keysRead != 0 || res.HasMore || res.CutOff || len(tx.recordedFull) != 0 {
				t.Fatalf("inverted bounds got rows=%v keysRead=%d res=%+v ranges=%d, want empty zero-read result", got, tx.keysRead, res, len(tx.recordedFull))
			}
		})
	}
}

// visibleReader.skippedRow populates the TENANT KEY column so page tokens built
// on skipped keys preserve the tenant column for ORDER BY <tenant_col>, _seq.
func TestScanStreamPageSkippedRowPopulatesTenantKey(t *testing.T) {
	const secMicros = 1_000_000
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	s := catalog.StreamRef{
		Kind: catalog.KindStream,
		ID:   pageStreamID,
		Name: "public.s",
		Events: &catalog.EventSchema{
			ColumnSchema: catalog.ColumnSchema{
				Columns: []catalog.Column{
					{ID: 1, Name: "tn", Type: types.Of(types.String)},
					{ID: 2, Name: "p", Type: typestest.Nullable(types.Of(types.Bytes))},
				},
				MaxColumnID:  2,
				TenantColumn: 1,
				TenantType:   typestest.TenantTypeID,
			},
		},
	}
	tx := newCountingStreamTxn()
	tx.addBySeq(t, kt, 1, ids.Stamp(100*secMicros), ids.EpochMicros(100*secMicros), true)
	for i := range 20 {
		at := ids.EpochMicros((5000 + i) * secMicros)
		tx.addBySeq(t, kt, ids.StreamSeq(2+i), ids.Stamp(at), at, false)
	}
	asyncSeq := ids.StreamSeq(22)
	asyncStamp := ids.Stamp(5020 * secMicros)
	tx.addBySeq(t, kt, asyncSeq, asyncStamp, ids.EpochMicros(200*secMicros), true)
	tx.setStats(t, kt, asyncStamp.DelaySince(ids.EpochMicros(200*secMicros)))
	tx.sortEntries()

	rng := StreamRange{Tenant: kt, Index: catalog.IndexEmittedAt, TimeLower: opt.Some[ids.EpochMicros](secMicros), TimeUpper: opt.Some[ids.EpochMicros](1000 * secMicros)}
	_, res := runCountingPage(t, tx, s, kt, rng, StreamPageOptions{ScanLimit: mustBytesLimit(t, 400)}, 100)
	if !res.CutOff || !res.HasMore {
		t.Fatalf("expected page cutoff on skipped keys, got %+v", res)
	}
	if res.LastScannedRow[catalog.EventSystemColumnCount].Kind() != types.String || res.LastScannedRow[catalog.EventSystemColumnCount].AsString() != "acme" {
		t.Fatalf("skipped LastScannedRow tenant col = %+v, want string \"acme\"", res.LastScannedRow[catalog.EventSystemColumnCount])
	}
}

// Scheduled-event lookahead checks only the index key without issuing a second
// lookup for the lookahead entry's by-ID record.
func TestScanScheduledPageLookaheadUsesSingleLookup(t *testing.T) {
	tx, s := newScheduledTxn(t, 10, keyspace.NoTenant())
	tx.lookupCount = 0
	got, res := scheduledPageOf(t, tx, s, StreamRange{Tenant: keyspace.NoTenant()}, StreamPageOptions{ScanLimit: UnlimitedPageScan()}, 1)
	if len(got) != 1 || !res.HasMore || res.CutOff {
		t.Fatalf("scheduled page got=%v res=%+v, want 1 row with HasMore=true CutOff=false", got, res)
	}
	if tx.lookupCount != 1 {
		t.Fatalf("scheduled lookahead performed %d lookups, want 1", tx.lookupCount)
	}
}
