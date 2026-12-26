package commithistory

import (
	"bytes"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/keyrange"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

type (
	Request = commitrequest.Request
	Range   = commitrequest.Range
)

const (
	BuildAgain   = commitrequest.BuildAgain
	Aborted      = commitrequest.Aborted
	Conflict     = commitrequest.Conflict
	HistoryLimit = commitrequest.HistoryLimit
	BeforeFloor  = commitrequest.BeforeFloor
)

var Point = commitrequest.Point

func points(keys ...string) []Range {
	rs := make([]Range, len(keys))
	for i, k := range keys {
		rs[i] = Point([]byte(k))
	}
	return rs
}

func overlap(a, b Range) bool {
	if keyrange.Of(a).Empty() || keyrange.Of(b).Empty() {
		return false
	}
	return (b.Upper == nil || bytes.Compare(a.Lower, b.Upper) < 0) && (a.Upper == nil || bytes.Compare(b.Lower, a.Upper) < 0)
}

// holdsKey reports whether the range r holds key.
func holdsKey(r Range, key []byte) bool {
	return bytes.Compare(key, r.Lower) >= 0 && (r.Upper == nil || bytes.Compare(key, r.Upper) < 0)
}

type modelEntry struct {
	lsn    logentry.LSN
	writes []Range
}

type budgetModel struct {
	max     int64
	size    int64
	limited logentry.LSN
	owner   map[string]logentry.LSN
	entries []budgetEntry
}

type budgetEntry struct {
	lsn  logentry.LSN
	size int64
	live int
}

func rangeKey(r Range) string { return fmt.Sprintf("%q %q %t", r.Lower, r.Upper, r.Upper == nil) }

func rangeBytes(r Range) int64 {
	if r.Upper != nil && bytes.Equal(r.Upper, append(bytes.Clone(r.Lower), 0)) {
		return int64(len(r.Lower))
	}
	return int64(len(r.Lower) + len(r.Upper))
}

func (m *budgetModel) add(lsn logentry.LSN, writes []Range) {
	if m.owner == nil {
		m.owner = map[string]logentry.LSN{}
	}
	var total int64
	for _, w := range writes {
		if !keyrange.Of(w).Empty() {
			total += rangeBytes(w)
		}
	}
	if total > m.max {
		m.owner, m.entries, m.size, m.limited = map[string]logentry.LSN{}, nil, 0, lsn
		return
	}
	e := budgetEntry{lsn: lsn}
	for _, w := range writes {
		if keyrange.Of(w).Empty() {
			continue
		}
		k, n := rangeKey(w), rangeBytes(w)
		if prev, ok := m.owner[k]; ok {
			if prev == lsn {
				continue
			}
			i := slices.IndexFunc(m.entries, func(o budgetEntry) bool { return o.lsn == prev })
			m.entries[i].size -= n
			m.entries[i].live--
			m.size -= n
		}
		m.owner[k] = lsn
		e.size += n
		e.live++
	}
	if e.live > 0 {
		m.entries = append(m.entries, e)
		m.size += e.size
	}
	if m.size > m.max && len(m.entries) > 0 {
		m.evictToBudget()
	}
}

func (m *budgetModel) evictToBudget() {
	for m.size > m.max && len(m.entries) > 0 {
		old := m.entries[0]
		m.entries = m.entries[1:]
		if old.live == 0 {
			continue
		}
		m.size -= old.size
		m.limited = max(m.limited, old.lsn)
		maps.DeleteFunc(m.owner, func(_ string, o logentry.LSN) bool { return o == old.lsn })
	}
}

// liveEntries returns the number of the entries that count a range.
func (m *budgetModel) liveEntries() int {
	n := 0
	for _, e := range m.entries {
		if e.live > 0 {
			n++
		}
	}
	return n
}

// TestHistoryPendingCountAndHotKeyQueueCompaction checks the pending-lane
// queue count across eviction and verifies that 100,000 updates of one key keep
// a bounded queue and bounded memory.
func TestHistoryPendingCountAndHotKeyQueueCompaction(t *testing.T) {
	h := NewCommitHistoryWithBudget(0, 10)
	h.RecordPending(logentry.NewTicket(1, 1), points("\x01a", "\x01b"))
	if h.Size() != 4 || h.conflict.limited != 0 || h.pending.count != 1 {
		t.Fatalf("after 4B pending: size=%d limited=%d pending=%d, want 4, 0, 1", h.Size(), h.conflict.limited, h.pending.count)
	}
	h.RecordPending(logentry.NewTicket(1, 2), points("\x01cdefg"))
	if h.Size() != 10 || h.conflict.limited != 0 || h.pending.count != 2 {
		t.Fatalf("after 10B pending: size=%d limited=%d pending=%d, want 10, 0, 2", h.Size(), h.conflict.limited, h.pending.count)
	}
	h.RecordPending(logentry.NewTicket(1, 3), points("\x01g"))
	if h.Size() != 8 || h.conflict.limited != 1 || h.pending.count != 2 {
		t.Fatalf("after 12B pending: size=%d limited=%d pending=%d, want 8, 1, 2", h.Size(), h.conflict.limited, h.pending.count)
	}
	h.RecordPending(logentry.NewTicket(1, 4), points("\x01hijklmnopq"))
	if h.Size() != 0 || h.conflict.limited != 4 || h.pending.count != 0 {
		t.Fatalf("after 11B entry: size=%d limited=%d pending=%d, want 0, 4, 0", h.Size(), h.conflict.limited, h.pending.count)
	}

	hot := NewCommitHistory(0)
	key := Point([]byte("the-hot-key"))
	const n = 100_000
	var queue, memory int64
	for i := range n {
		tk := logentry.NewTicket(1, logentry.LSN(i+1))
		hot.RecordPending(tk, []Range{key})
		hot.AddApplied(tk, []Range{key})
		queue = max(queue, int64(len(hot.conflict.entries)))
		memory = max(memory, hot.memoryLocked())
	}
	wantSize := int64(len("the-hot-key"))
	if hot.Size() != wantSize || hot.conflict.limited != 0 || hot.pending.count != 0 {
		t.Fatalf("history size=%d limited=%d pending=%d, want %d, 0, 0", hot.Size(), hot.conflict.limited, hot.pending.count, wantSize)
	}
	if queue > 4*minCompact || memory > 8192 {
		t.Fatalf("the queue reached %d entries and the memory %d bytes, want at most %d and 8192", queue, memory, 4*minCompact)
	}
}

// TestHistoryHotKeyOverwriteAndFIFOEvictionGuard verifies that deduplicating
// hot keys by max live LSN counts each range once, in the last entry that
// wrote it, preserves live conflicts when an older commit is evicted from the
// FIFO queue, removes the key only when the latest owner is evicted, handles
// duplicate ranges inside one commit, and respects exact half-open boundary
// adjacency.
func TestHistoryHotKeyOverwriteAndFIFOEvictionGuard(t *testing.T) {
	const maxBytes = 20
	h := NewCommitHistoryWithBudget(0, maxBytes)

	hotPoint := Point([]byte("hot"))
	hotSpan := Range{Lower: []byte("aa"), Upper: []byte("cc")}

	// Commit 1 writes hotPoint (3B) + hotSpan (4B) + pad01 (5B) = 12B.
	h.Add(1, []Range{hotPoint, hotSpan, Point([]byte("pad01"))})
	// Commit 2 overwrites hotPoint and hotSpan: commit 1 keeps pad01 (5B),
	// and commit 2 counts 7B, so the total stays 12B.
	h.Add(2, []Range{hotPoint, hotSpan})
	if h.Size() != 12 || h.conflict.limited != 0 || h.conflict.count-h.conflict.dead != 2 {
		t.Fatalf("after commit 2: size=%d limited=%d live=%d, want 12, 0, 2", h.Size(), h.conflict.limited, h.conflict.count-h.conflict.dead)
	}
	// Commit 3 writes pad02 (5B): 17B <= 20B.
	h.Add(3, []Range{Point([]byte("pad02"))})
	// Commit 4 has duplicate identical ranges in the same commit, which
	// count once: 5B. 22B > 20B evicts commit 1 (5B), leaving 17B. Commit 2
	// still owns hotPoint & hotSpan.
	dupKey := Point([]byte("dup01"))
	h.Add(4, []Range{dupKey, dupKey})
	if h.Size() != 17 || h.conflict.limited != 1 || h.conflict.count-h.conflict.dead != 3 {
		t.Fatalf("after commit 4: size=%d limited=%d live=%d, want 17, 1, 3", h.Size(), h.conflict.limited, h.conflict.count-h.conflict.dead)
	}
	if err := h.CheckInvariants(); err != nil {
		t.Fatal(err)
	}

	// Snapshot 1 is at limited (not before), and must still conflict with commit 2.
	if reason, read, ok := h.CheckConflict(0, 1, []Range{Point([]byte("zzz")), hotPoint}); !ok || reason != Conflict || read != 1 {
		t.Fatalf("check(1, hotPoint) = (%d, %d, %t), want (Conflict, 1, true)", reason, read, ok)
	}
	if reason, read, ok := h.CheckConflict(0, 1, []Range{{Lower: []byte("bb"), Upper: []byte("dd")}}); !ok || reason != Conflict || read != 0 {
		t.Fatalf("check(1, overlapping hotSpan) = (%d, %d, %t), want (Conflict, 0, true)", reason, read, ok)
	}
	// Exact boundary adjacency: [cc, dd) does not overlap [aa, cc), and
	// [hot\x00, pad02) sits strictly between Point("hot") and Point("pad02").
	if reason, _, ok := h.CheckConflict(0, 1, []Range{
		{Lower: []byte("cc"), Upper: []byte("dd")},
		{Lower: []byte("hot\x00"), Upper: []byte("pad02")},
		{Lower: []byte("00"), Upper: []byte("aa")},
		{Lower: []byte("a"), Upper: []byte("a")},
	}); ok {
		t.Fatalf("adjacent non-overlapping reads got abort reason=%d, want no conflict", reason)
	}
	// Snapshot 2 sees no conflict on hotPoint or hotSpan.
	if reason, _, ok := h.CheckConflict(0, 2, []Range{hotPoint, hotSpan}); ok {
		t.Fatalf("check(2, hotPoint+hotSpan) got abort reason=%d, want no conflict", reason)
	}

	// Commit 5 is 20B: 37B evicts commits 2, 3, and 4, leaving 20B.
	h.Add(5, []Range{Point([]byte("12345678901234567890"))})
	if h.Size() != 20 || h.conflict.limited != 4 || h.conflict.points.Count() != 1 || h.conflict.spans.Count() != 0 {
		t.Fatalf("after commit 5: size=%d limited=%d points=%d spans=%d, want 20, 4, 1, 0",
			h.Size(), h.conflict.limited, h.conflict.points.Count(), h.conflict.spans.Count())
	}
	if h.conflict.overlapsAfter(hotPoint, 1) || h.conflict.overlapsAfter(hotSpan, 1) {
		t.Fatal("evicted hotPoint/hotSpan still reported overlap")
	}
	// Snapshot 3 is now before limited (4) -> HistoryLimit.
	if reason, _, ok := h.CheckConflict(0, 3, []Range{hotPoint}); !ok || reason != HistoryLimit {
		t.Fatalf("check(3) after evicting commit 4 got (%d, %t), want (HistoryLimit, true)", reason, ok)
	}
	if err := h.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

// TestHistoryValidationZeroAllocs verifies that validating read ranges against
// history allocates zero objects on the heap.
func TestHistoryValidationZeroAllocs(t *testing.T) {
	h := NewCommitHistory(0)
	for i := 1; i <= 2000; i++ {
		k := fmt.Appendf(nil, "p/%06d", i)
		h.Add(logentry.LSN(i), []Range{Point(k)})
	}
	for i := 1; i <= 200; i++ {
		lo := fmt.Appendf(nil, "s/%06d", i*2)
		hi := fmt.Appendf(nil, "s/%06d", i*2+1)
		h.Add(logentry.LSN(2000+i), []Range{{Lower: lo, Upper: hi}})
	}
	h.Add(2201, []Range{{Lower: []byte("u/900000")}})

	cases := []struct {
		name  string
		snap  logentry.LSN
		reads []Range
		want  bool
	}{
		{"point_miss", 0, []Range{Point([]byte("p/001000x"))}, false},
		{"point_hit", 500, []Range{Point([]byte("p/001500"))}, true},
		{"span_hit", 2050, []Range{{Lower: []byte("s/000200"), Upper: []byte("s/000205")}}, true},
		{"wide_early_return", 0, []Range{{Lower: []byte("p/"), Upper: []byte("q/")}}, true},
		{"unbounded_hit", 2100, []Range{{Lower: []byte("u/950000")}}, true},
		{"empty_read", 0, []Range{{Lower: []byte("z"), Upper: []byte("a")}}, false},
	}

	for _, tc := range cases {
		if got := h.conflict.overlapsAfter(tc.reads[0], tc.snap); got != tc.want {
			t.Fatalf("%s: overlapsAfter = %t, want %t", tc.name, got, tc.want)
		}
		allocs := testing.AllocsPerRun(100, func() {
			_ = h.conflict.overlapsAfter(tc.reads[0], tc.snap)
		})
		if allocs != 0 {
			t.Errorf("%s: overlapsAfter allocated %v objects, want 0", tc.name, allocs)
		}
		checkAllocs := testing.AllocsPerRun(100, func() {
			_, _, _ = h.CheckConflict(0, tc.snap, tc.reads)
		})
		if checkAllocs != 0 {
			t.Errorf("%s: CommitHistory.CheckConflict allocated %v objects, want 0", tc.name, checkAllocs)
		}
	}
}

// TestHistoryPruningScalesSublinearlyWith10xEntries verifies deterministically
// that scaling CommitHistory by 10x (10,000 vs 100,000 entries) does not scale
// node visits proportionally during validation, exercising interval pruning,
// points/spans separation, maxLSN pruning, and O(1) guaranteed-overlap return.
func TestHistoryPruningScalesSublinearlyWith10xEntries(t *testing.T) {
	buildHistory := func(n int) *history {
		ch := NewCommitHistory(0)
		// Commit 1 writes a wide DeleteRange across the table prefix at LSN 1
		// so that points/spans separation is tested whenever snapshot >= 1.
		ch.Add(1, []Range{{Lower: []byte("t1/"), Upper: []byte("t1/\xff")}})
		for i := range n {
			k := fmt.Appendf(nil, "t1/k%07d", i*2)
			ch.Add(logentry.LSN(i+2), []Range{Point(k)})
		}
		// Add a few newer writes in a disjoint table prefix.
		for i := range 5 {
			k := fmt.Appendf(nil, "t2/k%07d", i)
			ch.Add(logentry.LSN(n+2+i), []Range{Point(k)})
		}
		return &ch.conflict
	}

	const smallN = 10_000
	const largeN = 100_000
	hSmall := buildHistory(smallN)
	hLarge := buildHistory(largeN)

	// Scenario 1: Old snapshot (LSN 1) with all N point writes after snapshot,
	// reading keys at the middle and right edge that were never overwritten.
	// Interval pruning + points/spans separation keep visits O(log N).
	midSmallKey := Point(fmt.Appendf(nil, "t1/k%07d", smallN-1))
	midLargeKey := Point(fmt.Appendf(nil, "t1/k%07d", largeN-1))
	gotSmall, visitsSmall := hSmall.overlapsAfterWithVisits(midSmallKey, 1)
	gotLarge, visitsLarge := hLarge.overlapsAfterWithVisits(midLargeKey, 1)
	if gotSmall || gotLarge {
		t.Fatalf("unread middle key reported overlap: small=%t large=%t", gotSmall, gotLarge)
	}
	if visitsLarge > 250 || visitsLarge > visitsSmall*3 {
		t.Fatalf("interval pruning (middle) scaled too fast: 10k visits=%d, 100k visits=%d", visitsSmall, visitsLarge)
	}
	rightSmallKey := Point(fmt.Appendf(nil, "t1/k%07d", smallN*2-1))
	rightLargeKey := Point(fmt.Appendf(nil, "t1/k%07d", largeN*2-1))
	gotRSmall, visitsRSmall := hSmall.overlapsAfterWithVisits(rightSmallKey, 1)
	gotRLarge, visitsRLarge := hLarge.overlapsAfterWithVisits(rightLargeKey, 1)
	if gotRSmall || gotRLarge {
		t.Fatalf("unread right key reported overlap: small=%t large=%t", gotRSmall, gotRLarge)
	}
	if visitsRLarge > 250 || visitsRLarge > visitsRSmall*3 {
		t.Fatalf("interval pruning (right) scaled too fast: 10k visits=%d, 100k visits=%d", visitsRSmall, visitsRLarge)
	}

	// Scenario 2: Wide read over all N old keys in t1/ with snapshot = N+1
	// (only t2/ writes are after snapshot). maxLSN pruning avoids descending
	// into the N old entries in t1/.
	wideT1 := Range{Lower: []byte("t1/"), Upper: []byte("t1/\xff")}
	gotSmall, maxLSNSmall := hSmall.overlapsAfterWithVisits(wideT1, logentry.LSN(smallN+1))
	gotLarge, maxLSNLarge := hLarge.overlapsAfterWithVisits(wideT1, logentry.LSN(largeN+1))
	if gotSmall || gotLarge {
		t.Fatalf("wide read on old snapshot boundary reported overlap: small=%t large=%t", gotSmall, gotLarge)
	}
	if maxLSNLarge > 250 || maxLSNLarge > max(maxLSNSmall*3, 10) {
		t.Fatalf("maxLSN pruning scaled too fast: 10k visits=%d, 100k visits=%d", maxLSNSmall, maxLSNLarge)
	}

	// Scenario 3: Wide read covering all N live keys after snapshot = 1 returns
	// true via O(1) guaranteed-overlap early return without descending into the
	// full subtree.
	gotSmall, earlySmall := hSmall.overlapsAfterWithVisits(wideT1, 1)
	gotLarge, earlyLarge := hLarge.overlapsAfterWithVisits(wideT1, 1)
	if !gotSmall || !gotLarge {
		t.Fatalf("wide read with live writes missed overlap: small=%t large=%t", gotSmall, gotLarge)
	}
	if earlySmall > 4 || earlyLarge > 4 {
		t.Fatalf("guaranteed-overlap early return visited too many nodes: 10k=%d, 100k=%d, want <= 4", earlySmall, earlyLarge)
	}
	unbounded := Range{Lower: []byte("t1/")}
	gotUnbSmall, unbSmall := hSmall.overlapsAfterWithVisits(unbounded, 1)
	gotUnbLarge, unbLarge := hLarge.overlapsAfterWithVisits(unbounded, 1)
	if !gotUnbSmall || !gotUnbLarge || unbSmall != 1 || unbLarge != 1 {
		t.Fatalf("unbounded early return: small=(%t,%d) large=(%t,%d), want (true,1)", gotUnbSmall, unbSmall, gotUnbLarge, unbLarge)
	}

	t.Logf("visits (10k -> 100k): interval_mid=%d->%d, interval_right=%d->%d, maxLSN_prune=%d->%d, early_return=%d->%d, unbounded_early=%d->%d",
		visitsSmall, visitsLarge, visitsRSmall, visitsRLarge, maxLSNSmall, maxLSNLarge, earlySmall, earlyLarge, unbSmall, unbLarge)
}

// reverseTenantType is the tenant type of the keys of the tests of reverse
// reads.
const reverseTenantType = 5

func reversePrefixOf(t *testing.T, tableID, indexID uint64, kt keyspace.Tenant) []byte {
	t.Helper()
	p, err := tablekey.BitmapReversePrefix(ids.ObjectID(tableID), ids.IndexID(indexID), kt)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func reverseKey(prefix []byte, rowID uint64) []byte {
	return tablekey.BitmapReverseRowSpan(prefix, ids.RowID(rowID), ids.RowID(rowID)).Start
}

func reverseRead(prefix []byte, ids ...uint64) Range {
	rows := bitmap.NewRoaring()
	for _, id := range ids {
		rows.Add(id)
	}
	return commitrequest.ReverseRead(prefix, rows)
}

// A reverse read conflicts with an entry after its snapshot exactly when the
// entry wrote the reverse key of one of its rows: a point write of the key,
// or a range that holds the key, such as the range of an index, of a table,
// or of a tenant, or a range whose ends are any bytes. A write of another
// key in the span of its rows does not conflict, nor does a write at or
// before its snapshot. The model checks each row of each read against each
// range of each entry.
func TestAReverseReadConflictsOnlyWithTheWritesOfTheKeysOfItsRows(t *testing.T) {
	rng := rand.New(rand.NewPCG(1519, 3))
	acme := keyspace.ForTenant(reverseTenantType, "acme")
	prefixes := [][]byte{
		reversePrefixOf(t, 7, 2, keyspace.NoTenant()),
		reversePrefixOf(t, 7, 3, keyspace.NoTenant()),
		reversePrefixOf(t, 8, 2, acme),
		reversePrefixOf(t, 8, 2, keyspace.ForTenant(reverseTenantType, "acme2")),
	}
	pool := []uint64{0, 1, 2, 0xf7, 0xf8, 0xff, 0x100, 0xffff, 0x10000, 1 << 32, math.MaxUint64 - 1, math.MaxUint64}
	for range 30 {
		pool = append(pool, rng.Uint64N(600))
	}
	for range 10 {
		pool = append(pool, rng.Uint64()>>rng.IntN(64))
	}
	pick := func() uint64 { return pool[rng.IntN(len(pool))] }
	// near returns bytes at or next to the reverse key of rowID: the key,
	// the key cut short, the key with a byte after it, or the key whose last
	// byte grew.
	near := func(prefix []byte, rowID uint64) []byte {
		k := reverseKey(prefix, rowID)
		switch rng.IntN(5) {
		case 0:
			return k[:len(k)-1]
		case 1:
			return append(k, 0)
		case 2:
			return append(k, 0xff)
		case 3:
			k[len(k)-1]++
			return k
		}
		return k
	}
	tableSpan := tablekey.IndexEntryGroupSpan(7)
	writeOf := func() Range {
		prefix := prefixes[rng.IntN(len(prefixes))]
		switch rng.IntN(20) {
		case 0:
			// The forward keys of the index, before its reverse keys.
			return Point(append(bytes.Clone(prefix[:len(prefix)-1]), 0x00, byte(rng.IntN(4))))
		case 1:
			s, err := tablekey.BitmapReverseSpan(8, 2, acme)
			if err != nil {
				t.Fatal(err)
			}
			return Range{Lower: s.Start, Upper: s.End}
		case 2:
			return Range{Lower: tableSpan.Start, Upper: tableSpan.End}
		case 3, 4, 5, 6, 7, 8, 9, 10, 11:
			r := pick()
			lower, upper := near(prefix, r), near(prefix, r+min(uint64(rng.IntN(3)), math.MaxUint64-r))
			if bytes.Compare(lower, upper) > 0 {
				lower, upper = upper, lower
			}
			if rng.IntN(8) == 0 {
				upper = nil
			}
			return Range{Lower: lower, Upper: upper}
		}
		return Point(reverseKey(prefix, pick()))
	}

	h := NewCommitHistory(0)
	var log []modelEntry
	for lsn := logentry.LSN(1); lsn <= 300; lsn++ {
		writes := make([]Range, 1+rng.IntN(2))
		for i := range writes {
			writes[i] = writeOf()
		}
		h.Add(lsn, writes)
		log = append(log, modelEntry{lsn: lsn, writes: writes})
	}
	var conflicts, clean, inSpanOnly, rangeInSpanOnly int
	for range 3000 {
		prefix := prefixes[rng.IntN(len(prefixes))]
		rowIDs := make([]uint64, 1+rng.IntN(5))
		for i := range rowIDs {
			rowIDs[i] = pick()
		}
		read := reverseRead(prefix, rowIDs...)
		snapshot := logentry.LSN(len(log) - rng.IntN(12))
		want, spanned, ranged := false, false, false
		for _, e := range log {
			if e.lsn <= snapshot {
				continue
			}
			for _, w := range e.writes {
				in := overlap(w, Range{Lower: read.Lower, Upper: read.Upper})
				spanned = spanned || in
				ranged = ranged || in && !keyrange.Of(w).IsPoint()
				for _, id := range rowIDs {
					want = want || holdsKey(w, reverseKey(prefix, id))
				}
			}
		}
		got, _ := h.conflict.overlapsAfterWithVisits(read, snapshot)
		if got != want {
			t.Fatalf("the reverse read of the rows %v under %x at the snapshot %d conflicts: %t, want %t", rowIDs, prefix, snapshot, got, want)
		}
		switch {
		case want:
			conflicts++
		case spanned:
			inSpanOnly++
			if ranged {
				rangeInSpanOnly++
			}
		default:
			clean++
		}
	}
	if conflicts < 300 || clean < 300 || inSpanOnly < 300 || rangeInSpanOnly < 100 {
		t.Fatalf("the reads have %d conflicts, %d reads with no write in their span, and %d with writes in their span of no key of their rows, %d of them range writes, want at least 300, 300, 300, and 100", conflicts, clean, inSpanOnly, rangeInSpanOnly)
	}
	t.Logf("%d conflicts, %d reads with no write in their span, %d with writes in their span of no key of their rows, %d of them range writes", conflicts, clean, inSpanOnly, rangeInSpanOnly)
}

// The check of a reverse read skips the subtrees of the writes at or before
// its snapshot, and of the writes outside the span of its rows, as the check
// of a range does: the nodes that it visits grow far slower than the
// history, and a read whose span is before or after every write visits the
// root alone.
func TestTheCheckOfAReverseReadPrunesTheHistory(t *testing.T) {
	prefix := reversePrefixOf(t, 7, 2, keyspace.NoTenant())
	other := reversePrefixOf(t, 7, 3, keyspace.NoTenant())
	build := func(n int) *history {
		ch := NewCommitHistory(0)
		for i := range n {
			ch.Add(logentry.LSN(i+1), []Range{Point(reverseKey(prefix, uint64(i)))})
		}
		for i := range n {
			ch.Add(logentry.LSN(n+i+1), []Range{{Lower: reverseKey(prefix, uint64(2*i)), Upper: reverseKey(prefix, uint64(2*i+1))}})
		}
		for i := range n {
			ch.Add(logentry.LSN(2*n+i+1), []Range{Point(reverseKey(other, uint64(i))), {Lower: reverseKey(other, uint64(2*i)), Upper: reverseKey(other, uint64(2*i+1))}})
		}
		return &ch.conflict
	}
	visits := func(n int) int {
		h := build(n)
		read := reverseRead(prefix, 3, uint64(n/2), uint64(n-1))
		got, v := h.overlapsAfterWithVisits(read, logentry.LSN(2*n))
		if got {
			t.Fatalf("a reverse read of rows whose keys no entry after the snapshot wrote conflicts in a history of %d", 3*n)
		}
		if got, _ := h.overlapsAfterWithVisits(read, logentry.LSN(n/2)); !got {
			t.Fatalf("a reverse read of a row whose key an entry after the snapshot wrote does not conflict in a history of %d", 3*n)
		}
		for _, outside := range [][]byte{reversePrefixOf(t, 1, 2, keyspace.NoTenant()), reversePrefixOf(t, 9, 2, keyspace.NoTenant())} {
			if got, v := h.overlapsAfterWithVisits(reverseRead(outside, 0, 1<<20), 0); got || v != 2 {
				t.Fatalf("a reverse read outside every write in a history of %d got (%t, %d visits), want (false, the 2 roots)", 3*n, got, v)
			}
		}
		return v
	}
	small, large := visits(10_000), visits(100_000)
	if large > 250 || large > 3*small {
		t.Fatalf("the check of a reverse read visits %d nodes in a history of 30k, and %d in one of 300k", small, large)
	}
	t.Logf("visits (30k -> 300k): %d -> %d", small, large)
}

// A reverse read with a source of its own is a read of the reverse keys of
// one prefix: the reverse key of the same row under another prefix does not
// conflict with it, even when the prefixes share their first bytes.
func TestAReverseReadIsOfOnePrefix(t *testing.T) {
	h := NewCommitHistory(0)
	near := reversePrefixOf(t, 7, 2, keyspace.ForTenant(reverseTenantType, "a"))
	longer := reversePrefixOf(t, 7, 2, keyspace.ForTenant(reverseTenantType, "ab"))
	for i, p := range [][]byte{near, longer} {
		h.Add(logentry.LSN(i+1), []Range{Point(reverseKey(p, 42))})
	}
	for _, tc := range []struct {
		prefix   []byte
		snapshot logentry.LSN
		want     bool
	}{{near, 0, true}, {near, 1, false}, {longer, 1, true}, {longer, 2, false}} {
		if got := h.conflict.overlapsAfter(reverseRead(tc.prefix, 42), tc.snapshot); got != tc.want {
			t.Errorf("the reverse read of row 42 under %s at %d conflicts: %t, want %t", fmt.Sprintf("%x", tc.prefix), tc.snapshot, got, tc.want)
		}
	}
}

func TestCommitHistoryTwoLanePendingIsolationAndWatchOnly(t *testing.T) {
	h := NewCommitHistory(0)
	row := Point([]byte("\x01row"))
	desc := Point([]byte("\x08desc"))
	name := Point([]byte("\x09name"))

	// Unapplied leader append enters pending only: visible to CheckConflict,
	// invisible to CheckWatch.
	t1 := logentry.NewTicket(2, 1)
	h.RecordPending(t1, []Range{row})
	if r, idx, ok := h.CheckConflict(0, 0, []Range{row}); !ok || r != Conflict || idx != 0 {
		t.Fatalf("CheckConflict with pending row = (%v, %d, %v), want (Conflict, 0, true)", r, idx, ok)
	}
	if got := h.CheckWatch(0, []Range{row}); got != WatchHistoryClean {
		t.Fatalf("CheckWatch leaked unapplied pending row: got %v, want WatchHistoryClean", got)
	}

	// Applying t1 moves row into conflict and puts extra watchWrites (0x08, 0x09)
	// into watchOnly only.
	h.AddApplied(t1, []Range{row, desc, name})
	if got, want := h.Size(), int64(len(row.Lower)+len(desc.Lower)+len(name.Lower)); got != want {
		t.Fatalf("Size after AddApplied = %d, want %d (no double count)", got, want)
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{desc, name}); ok {
		t.Fatalf("CheckConflict aborted on watchOnly catalog keys: reason=%v", r)
	}
	if r, idx, ok := h.CheckConflict(0, 0, []Range{desc, row}); !ok || r != Conflict || idx != 1 {
		t.Fatalf("CheckConflict on [desc, row] = (%v, %d, %v), want (Conflict, 1, true)", r, idx, ok)
	}
	for label, rng := range map[string]Range{"row": row, "desc": desc, "name": name} {
		if got := h.CheckWatch(0, []Range{rng}); got != WatchHistoryChanged {
			t.Errorf("CheckWatch(0, %s) = %v, want WatchHistoryChanged", label, got)
		}
		if got := h.CheckWatch(1, []Range{rng}); got != WatchHistoryClean {
			t.Errorf("CheckWatch(1, %s) = %v, want WatchHistoryClean", label, got)
		}
	}
}

func TestCommitHistoryApplyBeforeRecordPendingAndTermMismatch(t *testing.T) {
	h := NewCommitHistory(0)
	row := Point([]byte("\x01r1"))
	desc := Point([]byte("\x08d1"))
	// Matching Ticket (term, lsn): apply runs before RecordPending.
	t10 := logentry.NewTicket(2, 10)
	h.AddApplied(t10, []Range{row, desc})
	if r, _, ok := h.CheckConflict(0, 0, []Range{row}); ok {
		t.Fatalf("before RecordPending, CheckConflict saw %v, want clean", r)
	}
	h.RecordPending(t10, []Range{row})
	if got, want := h.Size(), int64(len(row.Lower)+len(desc.Lower)); got != want {
		t.Fatalf("Size after apply-first RecordPending = %d, want %d (no double count)", got, want)
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{row}); !ok || r != Conflict {
		t.Fatalf("after apply-first RecordPending, CheckConflict(row) = (%v, %v), want Conflict", r, ok)
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{desc}); ok {
		t.Fatalf("after apply-first RecordPending, CheckConflict(desc) = %v, want clean", r)
	}
	if got := h.CheckWatch(0, []Range{row}); got != WatchHistoryChanged {
		t.Fatalf("CheckWatch(row) = %v, want WatchHistoryChanged", got)
	}
	if got := h.CheckWatch(0, []Range{desc}); got != WatchHistoryChanged {
		t.Fatalf("CheckWatch(desc) = %v, want WatchHistoryChanged", got)
	}
	// Duplicate late RecordPending for the same already-consumed ticket is ignored.
	extra := Point([]byte("\x01extra"))
	h.RecordPending(t10, []Range{extra})
	if _, _, ok := h.CheckConflict(0, 0, []Range{extra}); ok {
		t.Fatal("duplicate RecordPending for consumed ticket entered conflict lane")
	}

	// Apply-first with empty watchWrites still matches appliedTail for the exact Ticket.
	t11 := logentry.NewTicket(2, 11)
	untracked := Point([]byte("synthetic-untracked"))
	h.AddApplied(t11, nil)
	h.RecordPending(t11, []Range{untracked})
	if r, _, ok := h.CheckConflict(0, 10, []Range{untracked}); !ok || r != Conflict {
		t.Fatalf("apply-first with empty watchWrites missed conflict: (%v, %v)", r, ok)
	}

	// Apply-first with a different term at the same LSN drops stale RecordPending.
	h2 := NewCommitHistory(0)
	stale := Point([]byte("\x01stale"))
	winner := Point([]byte("\x08winner"))
	h2.AddApplied(logentry.NewTicket(3, 5), []Range{winner})
	h2.RecordPending(logentry.NewTicket(2, 5), []Range{stale})
	if r, _, ok := h2.CheckConflict(0, 0, []Range{stale}); ok {
		t.Fatalf("different-term apply-first leaked stale write into conflict: %v", r)
	}
	if got := h2.CheckWatch(0, []Range{stale}); got != WatchHistoryClean {
		t.Fatalf("different-term apply-first leaked stale write into watch: %v", got)
	}
	if got := h2.CheckWatch(0, []Range{winner}); got != WatchHistoryChanged {
		t.Fatalf("different-term apply-first dropped winner write from watch: %v", got)
	}

	// Pending-first followed by a different-term AddApplied at the same LSN drops pending.
	h3 := NewCommitHistory(0)
	h3.RecordPending(logentry.NewTicket(2, 7), []Range{stale})
	h3.AddApplied(logentry.NewTicket(3, 7), []Range{winner})
	if r, _, ok := h3.CheckConflict(0, 0, []Range{stale}); ok {
		t.Fatalf("different-term AddApplied kept stale pending write in conflict: %v", r)
	}
	if got := h3.CheckWatch(0, []Range{winner}); got != WatchHistoryChanged {
		t.Fatalf("different-term AddApplied dropped winner write: %v", got)
	}
	if got := h3.Size(); got != int64(len(winner.Lower)) {
		t.Fatalf("different-term AddApplied size = %d, want %d", got, len(winner.Lower))
	}
}

func TestCommitHistoryDropTermPendingAndResetWatchFloor(t *testing.T) {
	h := NewCommitHistory(0)
	applied := Point([]byte("\x01app"))
	desc := Point([]byte("\x08dsc"))
	pend2 := Point([]byte("\x01p2"))
	pend3 := Point([]byte("\x01p3"))

	t1 := logentry.NewTicket(2, 1)
	h.RecordPending(t1, []Range{applied})
	h.AddApplied(t1, []Range{applied, desc})
	h.RecordPending(logentry.NewTicket(2, 2), []Range{pend2})
	h.RecordPending(logentry.NewTicket(3, 3), []Range{pend3})

	// DropTermPending(2) drops pend2 while keeping applied, desc, and pend3.
	h.DropTermPending(2)
	if r, _, ok := h.CheckConflict(0, 0, []Range{pend2}); ok {
		t.Fatalf("DropTermPending(2) kept pend2: %v", r)
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{applied}); !ok || r != Conflict {
		t.Fatalf("DropTermPending(2) dropped applied conflict write: (%v, %v)", r, ok)
	}
	if got := h.CheckWatch(0, []Range{desc}); got != WatchHistoryChanged {
		t.Fatalf("DropTermPending(2) dropped watchOnly write: %v", got)
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{pend3}); !ok || r != Conflict {
		t.Fatalf("DropTermPending(2) dropped term 3 pending write: (%v, %v)", r, ok)
	}

	// Late RecordPending for ended term 2 is ignored.
	late := Point([]byte("\x01late"))
	h.RecordPending(logentry.NewTicket(2, 4), []Range{late})
	if r, _, ok := h.CheckConflict(0, 0, []Range{late}); ok {
		t.Fatalf("late RecordPending after DropTermPending(2) entered pending: %v", r)
	}

	// ResetWatchFloor clears applied lanes, drops stale pending <= lsn, and
	// keeps watchFloor at lsn.
	h.ResetWatchFloor(5)
	if got := h.WatchFloor(); got != 5 {
		t.Fatalf("WatchFloor = %d, want 5", got)
	}
	if got := h.Size(); got != 0 {
		t.Fatalf("Size after ResetWatchFloor(5) = %d, want 0", got)
	}
	if got := h.CheckWatch(4, []Range{applied}); got != WatchHistoryTrimmed {
		t.Fatalf("CheckWatch(4) after ResetWatchFloor(5) = %v, want WatchHistoryTrimmed", got)
	}
	if got := h.CheckWatch(5, []Range{applied}); got != WatchHistoryClean {
		t.Fatalf("CheckWatch(5) after ResetWatchFloor(5) = %v, want WatchHistoryClean", got)
	}
}

func TestCommitHistoryPendingSupersedePreservesAppliedConflict(t *testing.T) {
	h := NewCommitHistory(0)
	k := Point([]byte("\x01k"))
	other := Point([]byte("\x01other"))
	t1 := logentry.NewTicket(2, 1)
	t2 := logentry.NewTicket(2, 2)
	t2Failover := logentry.NewTicket(3, 2)

	h.RecordPending(t1, []Range{k})
	h.RecordPending(t2, []Range{k})
	if got, want := h.Size(), int64(2*len(k.Lower)); got != want {
		t.Fatalf("Size with two pending writes to k = %d, want %d (retained bytes counted honestly)", got, want)
	}
	// Applying t1 must move t1's conflict write into conflict even though t2
	// wrote the same range while pending.
	h.AddApplied(t1, []Range{k})
	// Failover replaces t2 with a different-term entry writing other.
	h.AddApplied(t2Failover, []Range{other})
	if r, idx, ok := h.CheckConflict(0, 0, []Range{k}); !ok || r != Conflict || idx != 0 {
		t.Fatalf("CheckConflict(occFloor=0, snap=0, [k]) = (%v, %d, %v), want (Conflict, 0, true)", r, idx, ok)
	}
}

func TestCommitHistoryAppliedTailOverflowFailsClosed(t *testing.T) {
	h := NewCommitHistory(0)
	row := Point([]byte("\x01r"))
	dup := Point([]byte("\x01dup"))
	other := Point([]byte("\x01other"))
	t1 := logentry.NewTicket(2, 1)
	h.AddApplied(t1, []Range{row})
	// Apply appliedTailCap more entries so t1 is evicted from appliedTail.
	for i := range appliedTailCap {
		h.AddApplied(logentry.NewTicket(2, logentry.LSN(i+2)), nil)
	}
	// First RecordPending for in-ring t2 consumes t2; a duplicate RecordPending
	// for the same consumed ticket is ignored without bumping limited.
	t2 := logentry.NewTicket(2, 2)
	h.RecordPending(t2, []Range{row})
	h.RecordPending(t2, []Range{dup})
	if r, _, ok := h.CheckConflict(0, 0, []Range{dup}); ok {
		t.Fatalf("duplicate RecordPending for in-ring consumed ticket aborted: (%v, %v)", r, ok)
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{other}); ok {
		t.Fatalf("in-ring consumed ticket bumped conflict.limited: (%v, %v)", r, ok)
	}
	// Late RecordPending for t1 (older than the full ring's oldest LSN) fails closed.
	h.RecordPending(t1, []Range{row})
	if r, _, ok := h.CheckConflict(0, 0, []Range{other}); !ok || r != HistoryLimit {
		t.Fatalf("CheckConflict after appliedTail overflow = (%v, %v), want (HistoryLimit, true)", r, ok)
	}
}

func TestCommitHistoryResetWatchFloorChecksConflictFloorAndPreservesPendingLimited(t *testing.T) {
	h := NewCommitHistory(0)
	row := Point([]byte("\x01r"))
	// 1. CheckConflict enforces conflict.floor raised by ResetWatchFloor even
	// when the caller supplies a lower occFloor.
	h.ResetWatchFloor(5)
	if r, _, ok := h.CheckConflict(0, 4, []Range{row}); !ok || r != BeforeFloor {
		t.Fatalf("CheckConflict(occFloor=0, snap=4) after ResetWatchFloor(5) = (%v, %v), want (BeforeFloor, true)", r, ok)
	}

	// 2. Pending eviction with conflict.limited > lsn survives ResetWatchFloor(lsn).
	hp := NewCommitHistoryWithBudget(0, 10)
	hp.RecordPending(logentry.NewTicket(2, 5), []Range{Point([]byte("\x0112345"))}) // 6B
	hp.RecordPending(logentry.NewTicket(2, 8), []Range{Point([]byte("\x01abcde"))}) // 6B -> evicts LSN 5, limited=5
	hp.ResetWatchFloor(3)
	if r, _, ok := hp.CheckConflict(3, 4, []Range{row}); !ok || r != HistoryLimit {
		t.Fatalf("CheckConflict(3, 4) with pending limited=5 after ResetWatchFloor(3) = (%v, %v), want (HistoryLimit, true)", r, ok)
	}
	if r, _, ok := hp.CheckConflict(0, 2, []Range{row}); !ok || r != BeforeFloor {
		t.Fatalf("CheckConflict(0, 2) after ResetWatchFloor(3) = (%v, %v), want (BeforeFloor, true)", r, ok)
	}

	// 3. conflict.limited <= lsn is cleared by ResetWatchFloor(lsn).
	hp.ResetWatchFloor(5)
	if r, _, ok := hp.CheckConflict(5, 5, []Range{row}); ok {
		t.Fatalf("CheckConflict(5, 5) after ResetWatchFloor(5) = (%v, %v), want clean", r, ok)
	}
}

func TestCommitHistoryCombinedBudgetAndLaneSpecificLimits(t *testing.T) {
	// 1. Evicting watchOnly bumps watchOnly.limited without causing false
	// HistoryLimit in CheckConflict.
	h := NewCommitHistoryWithBudget(0, 10)
	h.AddApplied(logentry.NewTicket(1, 1), []Range{Point([]byte("\x0812345"))}) // 6B watchOnly
	t2 := logentry.NewTicket(1, 2)
	h.RecordPending(t2, []Range{Point([]byte("\x01abc"))}) // 4B pending -> 10B total
	h.AddApplied(t2, []Range{Point([]byte("\x01abc"))})    // 4B conflict + 6B watchOnly = 10B
	// Total 12B > 10B: evicts oldest (LSN 1, watchOnly 6B) -> 6B left.
	h.AddApplied(logentry.NewTicket(1, 3), []Range{Point([]byte("\x08x"))})
	if got := h.Size(); got != 6 {
		t.Fatalf("Size after watchOnly eviction = %d, want 6", got)
	}
	if got := h.CheckWatch(0, []Range{Point([]byte("\x08zz"))}); got != WatchHistoryTrimmed {
		t.Fatalf("CheckWatch(0) after watchOnly eviction = %v, want WatchHistoryTrimmed", got)
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{Point([]byte("\x01zz"))}); ok {
		t.Fatalf("watchOnly eviction caused false CheckConflict abort: %v", r)
	}

	// 2. Evicting conflict bumps both conflict.limited and watchOnly.limited.
	hc := NewCommitHistoryWithBudget(0, 10)
	tc1 := logentry.NewTicket(1, 1)
	hc.RecordPending(tc1, []Range{Point([]byte("\x0112345"))}) // 6B conflict
	hc.AddApplied(tc1, []Range{Point([]byte("\x0112345"))})
	hc.AddApplied(logentry.NewTicket(1, 2), []Range{Point([]byte("\x08abcde"))}) // 6B watchOnly -> evicts LSN 1
	if got := hc.Size(); got != 6 {
		t.Fatalf("Size after conflict eviction = %d, want 6", got)
	}
	if r, _, ok := hc.CheckConflict(0, 0, []Range{Point([]byte("\x01zz"))}); !ok || r != HistoryLimit {
		t.Fatalf("CheckConflict(0) after conflict eviction = (%v, %v), want HistoryLimit", r, ok)
	}
	if got := hc.CheckWatch(0, []Range{Point([]byte("\x08zz"))}); got != WatchHistoryTrimmed {
		t.Fatalf("CheckWatch(0) after conflict eviction = %v, want WatchHistoryTrimmed", got)
	}

	// 3. Evicting pending bumps conflict.limited without trimming watchOnly.
	hp := NewCommitHistoryWithBudget(0, 10)
	hp.RecordPending(logentry.NewTicket(1, 1), []Range{Point([]byte("\x0112345"))}) // 6B pending
	hp.RecordPending(logentry.NewTicket(1, 2), []Range{Point([]byte("\x01abcde"))}) // 6B pending -> evicts LSN 1
	if got := hp.Size(); got != 6 {
		t.Fatalf("Size after pending eviction = %d, want 6", got)
	}
	if r, _, ok := hp.CheckConflict(0, 0, []Range{Point([]byte("\x01zz"))}); !ok || r != HistoryLimit {
		t.Fatalf("CheckConflict(0) after pending eviction = (%v, %v), want HistoryLimit", r, ok)
	}
	if got := hp.CheckWatch(0, []Range{Point([]byte("\x08zz"))}); got != WatchHistoryClean {
		t.Fatalf("pending eviction trimmed CheckWatch: got %v, want WatchHistoryClean", got)
	}

	// 4. Two pending writes to the same range retain both pending entries'
	// bytes in the combined budget until applied into conflict, where
	// supersede collapses the applied size to one range.
	hs := NewCommitHistory(0)
	hot := Point([]byte("\x01hot"))
	s1 := logentry.NewTicket(2, 1)
	s2 := logentry.NewTicket(2, 2)
	hs.RecordPending(s1, []Range{hot})
	hs.RecordPending(s2, []Range{hot})
	if got, want := hs.Size(), int64(2*len(hot.Lower)); got != want {
		t.Fatalf("two pending writes size = %d, want %d", got, want)
	}
	hs.AddApplied(s1, []Range{hot})
	if got, want := hs.Size(), int64(2*len(hot.Lower)); got != want {
		t.Fatalf("size after s1 applied with s2 pending = %d, want %d", got, want)
	}
	if got := hs.CheckWatch(0, []Range{hot}); got != WatchHistoryChanged {
		t.Fatalf("CheckWatch(0) after s1 applied = %v, want WatchHistoryChanged", got)
	}
	if got := hs.CheckWatch(1, []Range{hot}); got != WatchHistoryClean {
		t.Fatalf("CheckWatch(1) while s2 pending = %v, want WatchHistoryClean", got)
	}
	if r, _, ok := hs.CheckConflict(0, 1, []Range{hot}); !ok || r != Conflict {
		t.Fatalf("CheckConflict(1) while s2 pending = (%v, %v), want Conflict", r, ok)
	}
	hs.AddApplied(s2, []Range{hot})
	if got := hs.Size(); got != int64(len(hot.Lower)) {
		t.Fatalf("size after s2 applied (conflict supersede) = %d, want %d", got, len(hot.Lower))
	}
	if got := hs.CheckWatch(1, []Range{hot}); got != WatchHistoryChanged {
		t.Fatalf("CheckWatch(1) after s2 applied = %v, want WatchHistoryChanged", got)
	}
}

func TestCommitHistorySizeObserverTracksEveryMutation(t *testing.T) {
	h := NewCommitHistory(0)
	var seen []int64
	checkLast := func(label string, want int64) {
		t.Helper()
		if got := h.Size(); got != want {
			t.Fatalf("%s: Size() = %d, want %d", label, got, want)
		}
		if len(seen) == 0 || seen[len(seen)-1] != want {
			t.Fatalf("%s: observer saw %v, want last=%d", label, seen, want)
		}
	}

	h.SetSizeObserver(func(n int64) { seen = append(seen, n) })
	checkLast("initial", 0)

	row := Point([]byte("\x01row"))    // 4B
	desc := Point([]byte("\x08dsc"))   // 4B
	watch := Point([]byte("\x09name")) // 5B
	pend2 := Point([]byte("\x01p2"))   // 3B
	pend3 := Point([]byte("\x01p34"))  // 4B
	direct := Point([]byte("\x01dir")) // 4B

	// RecordPending -> AddApplied with matching pending plus watchOnly.
	t1 := logentry.NewTicket(2, 1)
	h.RecordPending(t1, []Range{row})
	checkLast("RecordPending(t1)", 4)
	h.AddApplied(t1, []Range{row, desc})
	checkLast("AddApplied(t1+watchOnly)", 8)

	// AddApplied with watchOnly-only foreign entry (no matching pending entry).
	h.AddApplied(logentry.NewTicket(2, 2), []Range{watch})
	checkLast("AddApplied(watchOnly-only)", 13)

	// Duplicate pending write for an existing conflict key doubles size, then
	// AddApplied collapses conflict back to one copy.
	t3 := logentry.NewTicket(2, 3)
	h.RecordPending(t3, []Range{row})
	checkLast("RecordPending(dup row)", 17)
	h.AddApplied(t3, []Range{row})
	checkLast("AddApplied(dup row supersede)", 13)

	// Direct Add updates observer.
	h.Add(4, []Range{direct})
	checkLast("Add(direct)", 17)

	// DropTermPending drops only term 2 pending entries.
	h.RecordPending(logentry.NewTicket(2, 5), []Range{pend2})
	checkLast("RecordPending(term2 pend2)", 20)
	h.RecordPending(logentry.NewTicket(3, 6), []Range{pend3})
	checkLast("RecordPending(term3 pend3)", 24)
	h.DropTermPending(2)
	checkLast("DropTermPending(2)", 21)

	// ResetWatchFloor clears applied lanes while preserving pending above lsn.
	h.ResetWatchFloor(5)
	checkLast("ResetWatchFloor(5)", 4)

	// ResetFloor clears all remaining lanes.
	h.ResetFloor(6)
	checkLast("ResetFloor(6)", 0)

	// Clearing observer stops notifications.
	beforeClear := len(seen)
	h.SetSizeObserver(nil)
	h.Add(7, []Range{direct})
	if len(seen) != beforeClear {
		t.Fatalf("observer fired after SetSizeObserver(nil): %v", seen)
	}
}

func TestDecideConflictOrderAndRebuildReadIndex(t *testing.T) {
	h := NewCommitHistory(0)
	k1 := Point([]byte("\x01row1"))
	k2 := Point([]byte("\x01row2"))
	k3 := Point([]byte("\x01row3"))
	bf := Point([]byte("\x01bf1"))

	h.Add(2, []Range{k1})
	h.Add(4, []Range{k2})
	h.AddBackfill(5, []Range{bf})

	// 1. Reads conflict wins over RebuildReads and RowOriginWrites.
	ans, ok := h.DecideConflict(0, 5, 3, Request{
		Snapshot:        1,
		Reads:           []Range{k3, k1},
		RebuildReads:    commitrequest.RebuildReads{Snapshot: 1, Ranges: []Range{k2}},
		RowOriginWrites: []Range{bf},
	})
	if !ok || ans.Kind != Aborted || ans.Reason != Conflict || ans.Read != 1 || ans.LSN != 5 {
		t.Fatalf("Reads precedence = (%+v, %v), want Aborted Conflict Read=1 LSN=5", ans, ok)
	}

	// 2. RebuildReads conflict after L1 returns len(Reads)+j (preserving emptyRange placeholders).
	empty := Range{Lower: []byte{}, Upper: []byte{}}
	ans, ok = h.DecideConflict(0, 5, 3, Request{
		Snapshot:        1,
		Reads:           []Range{k3, empty},
		RebuildReads:    commitrequest.RebuildReads{Snapshot: 2, Ranges: []Range{k3, k2}},
		RowOriginWrites: []Range{bf},
	})
	if !ok || ans.Kind != Aborted || ans.Reason != Conflict || ans.Read != 3 || ans.LSN != 5 {
		t.Fatalf("RebuildReads conflict = (%+v, %v), want Aborted Conflict Read=3 LSN=5", ans, ok)
	}

	// 3. RebuildReads checked at L1: write at LSN 4 is invisible when L1 == 4.
	ans, ok = h.DecideConflict(0, 5, 3, Request{
		Snapshot:     1,
		Reads:        []Range{k3},
		RebuildReads: commitrequest.RebuildReads{Snapshot: 4, Ranges: []Range{k2}},
	})
	if ok {
		t.Fatalf("RebuildReads at L1=4 conflicted with LSN 4 write: %+v", ans)
	}

	// 4. RebuildReads before occFloor fails with BeforeFloor.
	ans, ok = h.DecideConflict(3, 5, 3, Request{
		Snapshot:     4,
		Reads:        []Range{k3},
		RebuildReads: commitrequest.RebuildReads{Snapshot: 2, Ranges: []Range{k3}},
	})
	if !ok || ans.Kind != Aborted || ans.Reason != BeforeFloor || ans.Read != 0 {
		t.Fatalf("RebuildReads before occFloor = (%+v, %v), want BeforeFloor Read=0", ans, ok)
	}

	// 5. Ordinary Reads and RebuildReads and Watch never conflict with BackfillWrites.
	if ans, ok := h.DecideConflict(0, 5, 3, Request{
		Snapshot:     1,
		Reads:        []Range{bf},
		RebuildReads: commitrequest.RebuildReads{Snapshot: 1, Ranges: []Range{bf}},
	}); ok {
		t.Fatalf("Reads/RebuildReads conflicted with BackfillWrites: %+v", ans)
	}
	if got := h.CheckWatch(1, []Range{bf}); got != WatchHistoryClean {
		t.Fatalf("CheckWatch saw backfill lane write: %v", got)
	}

	// 6. RowOriginWrites overlapping BackfillWrites after max(S0, L1) returns BuildAgain
	// with Catalog >= max(catalogLSN, appendedLSN).
	ans, ok = h.DecideConflict(0, 5, 3, Request{
		Snapshot:        1,
		Reads:           []Range{bf},
		RebuildReads:    commitrequest.RebuildReads{Snapshot: 4},
		RowOriginWrites: []Range{bf},
	})
	if !ok || ans.Kind != BuildAgain || ans.Catalog != 5 {
		t.Fatalf("RowOriginWrites overlap = (%+v, %v), want BuildAgain Catalog=5", ans, ok)
	}

	// 7. Once L1 advances to >= backfill LSN, RowOriginWrites no longer triggers BuildAgain.
	if ans, ok := h.DecideConflict(0, 5, 3, Request{
		Snapshot:        1,
		Reads:           []Range{bf},
		RebuildReads:    commitrequest.RebuildReads{Snapshot: 5},
		RowOriginWrites: []Range{bf},
	}); ok {
		t.Fatalf("RowOriginWrites at L1=5 still triggered BuildAgain: %+v", ans)
	}
}

func TestCommitHistoryBackfillPendingLifecycleAndFailClosedEviction(t *testing.T) {
	bf := Point([]byte("\x01bf_row"))
	other := Point([]byte("\x01other"))
	watch := Point([]byte("\x08watch"))

	// Unapplied pending backfill triggers BuildAgain without affecting Reads or Watch.
	h := NewCommitHistory(0)
	t1 := logentry.NewTicket(2, 1)
	h.RecordPendingWithBackfill(t1, nil, []Range{bf})
	if got := h.Size(); got != int64(len(bf.Lower)) {
		t.Fatalf("Size with pendingBackfill = %d, want %d", got, len(bf.Lower))
	}
	if ans, ok := h.DecideConflict(0, 1, 0, Request{Snapshot: 0, Reads: []Range{bf}}); ok {
		t.Fatalf("ordinary Reads conflicted with pendingBackfill: %+v", ans)
	}
	if got := h.CheckWatch(0, []Range{bf}); got != WatchHistoryClean {
		t.Fatalf("CheckWatch leaked pendingBackfill: %v", got)
	}
	if ans, ok := h.DecideConflict(0, 1, 0, Request{Snapshot: 0, RowOriginWrites: []Range{bf}}); !ok || ans.Kind != BuildAgain || ans.Catalog != 1 {
		t.Fatalf("RowOriginWrites vs pendingBackfill = (%+v, %v), want BuildAgain Catalog=1", ans, ok)
	}

	// Exact Ticket match on AddApplied moves pendingBackfill into backfill without superseding watchOnly.
	h.AddApplied(t1, []Range{bf, watch})
	if got, want := h.Size(), int64(2*len(bf.Lower)+len(watch.Lower)); got != want {
		t.Fatalf("Size after AddApplied(bf+watch) = %d, want %d", got, want)
	}
	if got := h.CheckWatch(0, []Range{bf}); got != WatchHistoryChanged {
		t.Fatalf("CheckWatch missed bf in watchOnly after AddApplied: %v", got)
	}
	if ans, ok := h.DecideConflict(0, 1, 0, Request{Snapshot: 0, RowOriginWrites: []Range{bf}}); !ok || ans.Kind != BuildAgain {
		t.Fatalf("RowOriginWrites vs applied backfill = (%+v, %v), want BuildAgain", ans, ok)
	}

	// Mismatched term AddApplied drops stale pendingBackfill.
	h2 := NewCommitHistory(0)
	h2.RecordPendingWithBackfill(logentry.NewTicket(2, 5), nil, []Range{bf})
	h2.AddApplied(logentry.NewTicket(3, 5), []Range{other})
	if ans, ok := h2.DecideConflict(0, 5, 0, Request{Snapshot: 0, RowOriginWrites: []Range{bf}}); ok {
		t.Fatalf("different-term AddApplied kept stale pendingBackfill: %+v", ans)
	}

	// Apply-before-RecordPendingWithBackfill moves directly into backfill when ticket matches.
	h3 := NewCommitHistory(0)
	t10 := logentry.NewTicket(4, 10)
	h3.AddApplied(t10, []Range{bf})
	h3.RecordPendingWithBackfill(t10, nil, []Range{bf})
	if ans, ok := h3.DecideConflict(0, 10, 0, Request{Snapshot: 0, RowOriginWrites: []Range{bf}}); !ok || ans.Kind != BuildAgain {
		t.Fatalf("apply-first RecordPendingWithBackfill missed backfill overlap: (%+v, %v)", ans, ok)
	}
	if got := h3.CheckWatch(0, []Range{bf}); got != WatchHistoryChanged {
		t.Fatalf("apply-first RecordPendingWithBackfill clobbered watchOnly: %v", got)
	}

	// Apply-before-RecordPendingWithBackfill overflow past appliedTailCap fails closed on backfill.limited.
	h4 := NewCommitHistory(0)
	h4.AddApplied(logentry.NewTicket(4, 1), []Range{bf})
	for i := range appliedTailCap + 2 {
		h4.AddApplied(logentry.NewTicket(4, logentry.LSN(i+2)), nil)
	}
	h4.RecordPendingWithBackfill(logentry.NewTicket(4, 1), nil, []Range{bf})
	if ans, ok := h4.DecideConflict(0, 100, 0, Request{Snapshot: 0, RowOriginWrites: []Range{other}}); !ok || ans.Kind != BuildAgain || ans.Catalog != 100 {
		t.Fatalf("overflow RecordPendingWithBackfill = (%+v, %v), want fail-closed BuildAgain Catalog=100", ans, ok)
	}

	// DropTermPending clears only ended term's pendingBackfill while preserving applied backfill and newer terms.
	h5 := NewCommitHistory(0)
	var observed int64
	h5.SetSizeObserver(func(n int64) { observed = n })
	h5.AddBackfill(1, []Range{bf})
	h5.RecordPendingWithBackfill(logentry.NewTicket(2, 2), nil, []Range{other})
	h5.RecordPendingWithBackfill(logentry.NewTicket(3, 3), nil, []Range{Point([]byte("\x01keep"))})
	h5.DropTermPending(2)
	if observed != h5.Size() {
		t.Fatalf("observer size %d != Size() %d after DropTermPending", observed, h5.Size())
	}
	if ans, ok := h5.DecideConflict(0, 3, 0, Request{Snapshot: 0, RowOriginWrites: []Range{other}}); ok {
		t.Fatalf("DropTermPending(2) kept term-2 pendingBackfill: %+v", ans)
	}
	if ans, ok := h5.DecideConflict(0, 3, 0, Request{Snapshot: 0, RowOriginWrites: []Range{bf}}); !ok || ans.Kind != BuildAgain {
		t.Fatalf("DropTermPending(2) dropped applied backfill: (%+v, %v)", ans, ok)
	}
	if ans, ok := h5.DecideConflict(0, 3, 0, Request{Snapshot: 0, RowOriginWrites: []Range{Point([]byte("\x01keep"))}}); !ok || ans.Kind != BuildAgain {
		t.Fatalf("DropTermPending(2) dropped term-3 pendingBackfill: (%+v, %v)", ans, ok)
	}

	// ResetWatchFloor clears backfill and pendingBackfill <= lsn while preserving pendingBackfill > lsn.
	h5.ResetWatchFloor(2)
	if ans, ok := h5.DecideConflict(0, 3, 0, Request{Snapshot: 2, RowOriginWrites: []Range{Point([]byte("\x01keep"))}}); !ok || ans.Kind != BuildAgain {
		t.Fatalf("ResetWatchFloor(2) dropped pendingBackfill at 3: (%+v, %v)", ans, ok)
	}
	h5.ResetFloor(4)
	if h5.Size() != 0 || observed != 0 {
		t.Fatalf("ResetFloor(4) left size=%d observed=%d, want 0", h5.Size(), observed)
	}

	// Budget eviction of backfill raises backfill.limited (NOT conflict.limited).
	hb := NewCommitHistoryWithBudget(0, int64(len(bf.Lower)))
	hb.AddBackfill(5, []Range{bf})
	hb.AddBackfill(6, []Range{other})
	if ans, ok := hb.DecideConflict(0, 6, 0, Request{Snapshot: 1, Reads: []Range{Point([]byte("\x01zz"))}}); ok {
		t.Fatalf("backfill eviction aborted ordinary reader: %+v", ans)
	}
	if ans, ok := hb.DecideConflict(0, 6, 0, Request{Snapshot: 4, RowOriginWrites: []Range{Point([]byte("\x01zz"))}}); !ok || ans.Kind != BuildAgain || ans.Catalog != 6 {
		t.Fatalf("backfill eviction missed fail-closed BuildAgain at anchor=4: (%+v, %v)", ans, ok)
	}
	if ans, ok := hb.DecideConflict(0, 6, 0, Request{Snapshot: 4, RebuildReads: commitrequest.RebuildReads{Snapshot: 5}, RowOriginWrites: []Range{Point([]byte("\x01zz"))}}); ok {
		t.Fatalf("backfill eviction spuriously triggered BuildAgain at anchor=5: %+v", ans)
	}
}

func TestDecideConflictChecksOccFloorAndBackfillFloor(t *testing.T) {
	origin := []Range{Point([]byte("\x01row1"))}
	req := Request{Snapshot: 2, RowOriginWrites: origin}

	// occFloor > anchor forces BuildAgain with Catalog >= occFloor.
	hOcc := NewCommitHistory(0)
	ans, ok := hOcc.DecideConflict(6, 3, 1, req)
	if !ok || ans.Kind != BuildAgain || ans.Catalog != 6 {
		t.Fatalf("occFloor=6 anchor=2 = (%+v, %v), want BuildAgain Catalog=6", ans, ok)
	}

	// ResetWatchFloor(6) advances backfill.floor and clears backfill.limited.
	hWatch := NewCommitHistoryWithBudget(0, 1)
	hWatch.AddBackfill(4, origin)
	hWatch.ResetWatchFloor(6)
	ans, ok = hWatch.DecideConflict(0, 3, 1, req)
	if !ok || ans.Kind != BuildAgain || ans.Catalog != 6 {
		t.Fatalf("ResetWatchFloor(6) anchor=2 = (%+v, %v), want BuildAgain Catalog=6", ans, ok)
	}

	// ResetFloor(6) advances backfill.floor and zeroes backfill.limited.
	hFloor := NewCommitHistory(0)
	hFloor.ResetFloor(6)
	ans, ok = hFloor.DecideConflict(0, 3, 1, req)
	if !ok || ans.Kind != BuildAgain || ans.Catalog != 6 {
		t.Fatalf("ResetFloor(6) anchor=2 = (%+v, %v), want BuildAgain Catalog=6", ans, ok)
	}

	// Anchor at or above floor does not trigger BuildAgain.
	if ans, ok := hFloor.DecideConflict(0, 3, 1, Request{Snapshot: 6, RowOriginWrites: origin}); ok {
		t.Fatalf("ResetFloor(6) anchor=6 unexpectedly returned (%+v, %v)", ans, ok)
	}
}

func TestCommitHistoryBoundsEvictionAndResetFloor(t *testing.T) {
	h := NewCommitHistoryWithBudget(5, 10)
	if got := h.Floor(); got != 5 {
		t.Fatalf("Floor = %d, want 5", got)
	}

	// Snapshot before floor aborts with BeforeFloor.
	if reason, _, aborted := h.Check(4, points("\x01a")); !aborted || reason != commitrequest.BeforeFloor {
		t.Fatalf("Check(4) = (%v, %v), want BeforeFloor", reason, aborted)
	}
	if _, _, aborted := h.Check(5, points("\x01a")); aborted {
		t.Fatalf("Check(5) unexpectedly aborted before any writes")
	}

	// Writes at or below floor are ignored.
	h.Add(5, points("\x01a"))
	if _, _, aborted := h.Check(5, points("\x01a")); aborted {
		t.Fatalf("Check(5) aborted on write at floor")
	}

	// Add entries up to budget (4 + 6 = 10 bytes).
	h.Add(6, points("\x01a", "\x01b"))
	h.Add(7, points("\x01cdefg"))
	if got := h.Size(); got != 10 {
		t.Fatalf("Size = %d, want 10", got)
	}
	if reason, idx, aborted := h.Check(5, points("\x01z", "\x01b")); !aborted || reason != commitrequest.Conflict || idx != 1 {
		t.Fatalf("Check(5, [z, b]) = (%v, %d, %v), want (Conflict, 1, true)", reason, idx, aborted)
	}
	if _, _, aborted := h.Check(6, points("\x01b")); aborted {
		t.Fatalf("Check(6, [b]) unexpectedly aborted at write LSN")
	}

	// Adding 2 more bytes evicts LSN 6 (limited=6).
	h.Add(8, points("\x01g"))
	if reason, _, aborted := h.Check(5, points("\x01z")); !aborted || reason != commitrequest.HistoryLimit {
		t.Fatalf("Check(5, [z]) after eviction = (%v, %v), want HistoryLimit", reason, aborted)
	}
	if _, _, aborted := h.Check(6, points("\x01z")); aborted {
		t.Fatalf("Check(6, [z]) at evicted LSN unexpectedly aborted")
	}

	// Wide range write (TRUNCATE) conflicts with point read inside it.
	h.Add(9, []commitrequest.Range{{Lower: []byte("\x01m"), Upper: []byte("\x01p")}})
	if reason, idx, aborted := h.Check(8, points("\x01n")); !aborted || reason != commitrequest.Conflict || idx != 0 {
		t.Fatalf("Check(8, [n]) against wide range = (%v, %d, %v), want (Conflict, 0, true)", reason, idx, aborted)
	}

	// ResetFloor clears history and raises floor.
	h.ResetFloor(20)
	if got := h.Floor(); got != 20 {
		t.Fatalf("Floor after ResetFloor = %d, want 20", got)
	}
	if got := h.Size(); got != 0 {
		t.Fatalf("Size after ResetFloor = %d, want 0", got)
	}
	if reason, _, aborted := h.Check(19, points("\x01z")); !aborted || reason != commitrequest.BeforeFloor {
		t.Fatalf("Check(19) after ResetFloor(20) = (%v, %v), want BeforeFloor", reason, aborted)
	}
	if _, _, aborted := h.Check(20, points("\x01n")); aborted {
		t.Fatalf("Check(20) after ResetFloor(20) unexpectedly aborted")
	}
}

func TestCommitHistoryConcurrentAccess(t *testing.T) {
	h := NewCommitHistory(0)
	const writers = 1
	const readers = 4
	w := testworkers.Start(writers+readers, func(id int) error {
		if id == 0 {
			for i := 1; i <= 200; i++ {
				h.Add(logentry.LSN(i), points(fmt.Sprintf("\x01k%04d", i)))
			}
			return nil
		}
		for i := range 200 {
			_, _, _ = h.Check(logentry.LSN(i), points(fmt.Sprintf("\x01k%04d", (i%50)+1)))
		}
		return nil
	})
	if err := w.Wait(); err != nil {
		t.Fatalf("concurrent CommitHistory access: %v", err)
	}
}

// TestCommitHistoryMatchesReferenceModelAcrossDeepTrees compares history
// directly against a simple ground-truth slice model across multi-level
// B-Trees, mixing point writes, hot-key overwrites across multiple LSNs,
// DeleteRange spans, unbounded upper ranges, exact adjacent boundaries, empty
// ranges, and FIFO eviction cycles.
func TestCommitHistoryMatchesReferenceModelAcrossDeepTrees(t *testing.T) {
	// Build a deterministic key pool with adjacent prefixes and hot keys.
	const numKeys = 180
	keyPool := make([][]byte, numKeys)
	keyPool[0] = nil
	for i := 1; i < numKeys; i++ {
		keyPool[i] = fmt.Appendf(nil, "k%03d", i)
	}
	hotKeys := [][]byte{[]byte("k010"), []byte("k050"), []byte("k100")}

	genRange := func(r *rand.Rand) Range {
		switch r.IntN(10) {
		case 0, 1:
			// Hot point key to force overwrites across LSNs.
			return Point(hotKeys[r.IntN(len(hotKeys))])
		case 2, 3, 4:
			// General point key across wide key space.
			return Point(keyPool[r.IntN(len(keyPool))])
		case 5, 6:
			// Bounded span (including adjacent and wide DeleteRange-like spans).
			lo := keyPool[r.IntN(len(keyPool))]
			hi := keyPool[r.IntN(len(keyPool))]
			return Range{Lower: lo, Upper: hi}
		case 7:
			// Adjacent boundary span [k_i, k_{i+1}) or [k_i, k_i\x00\x00).
			i := r.IntN(len(keyPool) - 1)
			return Range{Lower: keyPool[i], Upper: keyPool[i+1]}
		case 8:
			// Unbounded upper range (Upper == nil).
			return Range{Lower: keyPool[r.IntN(len(keyPool))]}
		default:
			// Hot DeleteRange span overwritten across LSNs.
			return Range{Lower: []byte("k040"), Upper: []byte("k060")}
		}
	}

	type refEntry struct {
		lsn    logentry.LSN
		writes []Range
	}

	var seenConflictFirst, seenConflictLater, seenClean, seenLimit, seenFloor int
	var maxPoints, maxSpans int

	for _, cfg := range []struct {
		seed   uint64
		budget int64
		steps  int
	}{
		{seed: 1, budget: 80, steps: 600},
		{seed: 2, budget: 600, steps: 1000},
		{seed: 3, budget: 2400, steps: 1400},
	} {
		r := rand.New(rand.NewPCG(cfg.seed, 761))
		floor := logentry.LSN(r.IntN(4))
		h := NewCommitHistoryWithBudget(floor, cfg.budget)
		var ref []refEntry
		kept := budgetModel{max: cfg.budget}
		lsn := floor

		for step := range cfg.steps {
			// Commit a new entry with 0..6 write ranges (sometimes with duplicates).
			nw := r.IntN(7)
			writes := make([]Range, nw)
			for i := range nw {
				if i > 0 && r.IntN(5) == 0 {
					writes[i] = writes[i-1]
				} else {
					writes[i] = genRange(r)
				}
			}
			lsn++
			h.Add(lsn, writes)

			ref = append(ref, refEntry{lsn: lsn, writes: writes})
			kept.add(lsn, writes)
			refLimited := kept.limited

			if h.Size() != kept.size || h.conflict.limited != refLimited || h.conflict.count-h.conflict.dead != kept.liveEntries() {
				t.Fatalf("seed %d step %d: history=(size=%d limited=%d live entries=%d), ref=(%d, %d, %d)",
					cfg.seed, step, h.Size(), h.conflict.limited, h.conflict.count-h.conflict.dead, kept.size, refLimited, kept.liveEntries())
			}
			maxPoints = max(maxPoints, h.conflict.points.Count())
			maxSpans = max(maxSpans, h.conflict.spans.Count())

			// Check 4 random validation queries against the ground-truth slice model.
			for range 4 {
				low := max(int(floor)-1, 0)
				snap := logentry.LSN(low + r.IntN(int(lsn)-low+2))
				nr := r.IntN(6)
				reads := make([]Range, nr)
				for i := range nr {
					reads[i] = genRange(r)
				}

				gotReason, gotRead, gotAbort := h.CheckConflict(floor, snap, reads)
				var wantReason commitrequest.Reason
				var wantRead int
				var wantAbort bool
				switch {
				case nr == 0:
				case snap < floor:
					wantReason, wantAbort = BeforeFloor, true
				case snap < refLimited:
					wantReason, wantAbort = HistoryLimit, true
				default:
					for ri, rd := range reads {
						if keyrange.Of(rd).Empty() {
							continue
						}
						for _, e := range ref {
							if e.lsn <= snap {
								continue
							}
							for _, w := range e.writes {
								if overlap(w, rd) {
									wantReason, wantRead, wantAbort = Conflict, ri, true
									break
								}
							}
							if wantAbort {
								break
							}
						}
						if wantAbort {
							break
						}
					}
				}

				if gotAbort != wantAbort || gotReason != wantReason || gotRead != wantRead {
					t.Fatalf("seed %d step %d snap %d reads %+v: got (%d, %d, %t), want (%d, %d, %t)",
						cfg.seed, step, snap, reads, gotReason, gotRead, gotAbort, wantReason, wantRead, wantAbort)
				}
				switch {
				case !gotAbort:
					seenClean++
				case gotReason == BeforeFloor:
					seenFloor++
				case gotReason == HistoryLimit:
					seenLimit++
				case gotReason == Conflict && gotRead == 0:
					seenConflictFirst++
				case gotReason == Conflict && gotRead > 0:
					seenConflictLater++
				}
			}

			if step%100 == 0 || step == cfg.steps-1 {
				if err := h.CheckInvariants(); err != nil {
					t.Fatal(err)
				}
			}
		}
	}

	if seenClean == 0 || seenFloor == 0 || seenLimit == 0 || seenConflictFirst == 0 || seenConflictLater == 0 {
		t.Fatalf("missing outcome coverage: clean=%d floor=%d limit=%d conflict0=%d conflictLater=%d",
			seenClean, seenFloor, seenLimit, seenConflictFirst, seenConflictLater)
	}
	if maxPoints <= keyrange.TreeMaxNodeItems || maxSpans <= keyrange.TreeMaxNodeItems {
		t.Fatalf("trees did not exceed single node: maxPoints=%d maxSpans=%d (TreeMaxNodeItems=%d)",
			maxPoints, maxSpans, keyrange.TreeMaxNodeItems)
	}
	t.Logf("max tree sizes: points=%d spans=%d; outcomes: clean=%d floor=%d limit=%d conflict0=%d conflictLater=%d",
		maxPoints, maxSpans, seenClean, seenFloor, seenLimit, seenConflictFirst, seenConflictLater)
}
