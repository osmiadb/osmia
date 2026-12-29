package commithistory

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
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

// TestHistoryPendingCountAndHotKeyQueueCompaction checks the pending-lane
// queue count across segment eviction and verifies that 100,000 updates of one
// key stay in one segment with bounded memory.
func TestHistoryPendingCountAndHotKeyQueueCompaction(t *testing.T) {
	h := NewCommitHistoryWithBudget(0, 10)
	h.RecordPending(logentry.NewTicket(1, 1), points("\x01a", "\x01b"))
	if h.Size() != 4 || h.conflict.limited != 0 || pendingCount(h.pending) != 1 {
		t.Fatalf("after 4B pending: size=%d limited=%d pending=%d, want 4, 0, 1", h.Size(), h.conflict.limited, pendingCount(h.pending))
	}
	h.RecordPending(logentry.NewTicket(1, 2), points("\x01cdefg"))
	if h.Size() != 10 || h.conflict.limited != 0 || pendingCount(h.pending) != 2 {
		t.Fatalf("after 10B pending: size=%d limited=%d pending=%d, want 10, 0, 2", h.Size(), h.conflict.limited, pendingCount(h.pending))
	}
	h.RecordPending(logentry.NewTicket(1, 3), points("\x01g"))
	if h.Size() > 10 || h.conflict.limited < 1 {
		t.Fatalf("after 12B pending: size=%d limited=%d pending=%d, want size<=10 and limited>=1", h.Size(), h.conflict.limited, pendingCount(h.pending))
	}
	h.RecordPending(logentry.NewTicket(1, 4), points("\x01hijklmnopq"))
	if h.Size() != 0 || h.conflict.limited != 4 || h.backfill.limited != 4 || pendingCount(h.pending) != 0 {
		t.Fatalf("after 11B entry: size=%d limited=(%d,%d) pending=%d, want 0, (4,4), 0", h.Size(), h.conflict.limited, h.backfill.limited, pendingCount(h.pending))
	}

	hot := NewCommitHistory(0)
	key := Point([]byte("the-hot-key"))
	const n = 100_000
	var segs int
	var memory int64
	for i := range n {
		tk := logentry.NewTicket(1, logentry.LSN(i+1))
		hot.RecordPending(tk, []Range{key})
		hot.AddApplied(tk, []Range{key})
		segs = max(segs, len(hot.segments))
		memory = max(memory, hot.memoryLocked())
	}
	wantSize := int64(len("the-hot-key"))
	if hot.Size() != wantSize || hot.conflict.limited != 0 || pendingCount(hot.pending) != 0 {
		t.Fatalf("history size=%d limited=%d pending=%d, want %d, 0, 0", hot.Size(), hot.conflict.limited, pendingCount(hot.pending), wantSize)
	}
	if segs != 1 || memory > 8192 {
		t.Fatalf("segments reached %d and memory %d bytes, want 1 and at most 8192", segs, memory)
	}
}

func pendingCount(segments []pendingSegment) int {
	total := 0
	for i := range segments {
		total += segments[i].liveCount()
	}
	return total
}

// TestHistoryHotKeyOverwriteAndFIFOEvictionGuard verifies that deduplicating
// hot keys within a segment counts each range once, preserves live conflicts
// across segment boundaries, removes keys only when their segment is dropped,
// handles duplicate ranges inside one commit, and respects exact half-open
// boundary adjacency.
func TestHistoryHotKeyOverwriteAndFIFOEvictionGuard(t *testing.T) {
	// With maxBytes=256, segBytes=16 so commits 1..2 share segment 0 while
	// later commits roll into new segments cleanly.
	const maxBytes = 256
	h := NewCommitHistoryWithBudget(0, maxBytes)

	hotPoint := Point([]byte("hot"))
	hotSpan := Range{Lower: []byte("aa"), Upper: []byte("cc")}

	// Commit 1 writes hotPoint (3B) + hotSpan (4B) + pad01 (5B) = 12B.
	h.Add(1, []Range{hotPoint, hotSpan, Point([]byte("pad01"))})
	// Commit 2 overwrites hotPoint and hotSpan inside segment 0: size stays 12B.
	h.Add(2, []Range{hotPoint, hotSpan})
	if h.Size() != 12 || h.conflict.limited != 0 || len(h.segments) != 1 {
		t.Fatalf("after commit 2: size=%d limited=%d segs=%d, want 12, 0, 1", h.Size(), h.conflict.limited, len(h.segments))
	}
	// Commit 3 has duplicate identical ranges in the same commit: 10B -> rolls into segment 1.
	dupKey := Point([]byte("dup0123456"))
	h.Add(3, []Range{dupKey, dupKey})
	if h.Size() != 22 || h.conflict.limited != 0 || len(h.segments) != 2 {
		t.Fatalf("after commit 3: size=%d limited=%d segs=%d, want 22, 0, 2", h.Size(), h.conflict.limited, len(h.segments))
	}
	if err := h.CheckInvariants(); err != nil {
		t.Fatal(err)
	}

	// Snapshot 1 must still conflict with commit 2 on hotPoint and hotSpan.
	if reason, read, ok := h.CheckConflict(0, 1, []Range{Point([]byte("zzz")), hotPoint}); !ok || reason != Conflict || read != 1 {
		t.Fatalf("check(1, hotPoint) = (%d, %d, %t), want (Conflict, 1, true)", reason, read, ok)
	}
	if reason, read, ok := h.CheckConflict(0, 1, []Range{{Lower: []byte("bb"), Upper: []byte("dd")}}); !ok || reason != Conflict || read != 0 {
		t.Fatalf("check(1, overlapping hotSpan) = (%d, %d, %t), want (Conflict, 0, true)", reason, read, ok)
	}
	// Exact boundary adjacency: [cc, dd) does not overlap [aa, cc), and
	// [hot\x00, pad01) sits strictly between Point("hot") and Point("pad01").
	if reason, _, ok := h.CheckConflict(0, 1, []Range{
		{Lower: []byte("cc"), Upper: []byte("dd")},
		{Lower: []byte("hot\x00"), Upper: []byte("pad01")},
		{Lower: []byte("00"), Upper: []byte("aa")},
		{Lower: []byte("a"), Upper: []byte("a")},
	}); ok {
		t.Fatalf("adjacent non-overlapping reads got abort reason=%d, want no conflict", reason)
	}
	// Snapshot 2 sees no conflict on hotPoint or hotSpan.
	if reason, _, ok := h.CheckConflict(0, 2, []Range{hotPoint, hotSpan}); ok {
		t.Fatalf("check(2, hotPoint+hotSpan) got abort reason=%d, want no conflict", reason)
	}

	// Commit 4 writes 250B, evicting segments 0 and 1 and raising all three
	// applied limited bounds to seg1.maxLSN (3).
	h.Add(4, []Range{Point(bytes.Repeat([]byte("k"), 250))})
	if h.Size() != 250 || h.conflict.limited != 3 || h.watchOnly.limited != 3 || h.backfill.limited != 3 {
		t.Fatalf("after commit 4: size=%d limited=(%d,%d,%d), want 250, (3,3,3)",
			h.Size(), h.conflict.limited, h.watchOnly.limited, h.backfill.limited)
	}
	if h.overlapsConflictLocked(hotPoint, 1) || h.overlapsConflictLocked(hotSpan, 1) {
		t.Fatal("evicted hotPoint/hotSpan still reported overlap")
	}
	// Snapshot 2 is now before limited (3) -> HistoryLimit.
	if reason, _, ok := h.CheckConflict(0, 2, []Range{hotPoint}); !ok || reason != HistoryLimit {
		t.Fatalf("check(2) after evicting segment 1 got (%d, %t), want (HistoryLimit, true)", reason, ok)
	}
	// Snapshot 3 is at limited (3) -> clean.
	if reason, _, ok := h.CheckConflict(0, 3, []Range{hotPoint}); ok {
		t.Fatalf("check(3) at limited got (%d, %t), want clean", reason, ok)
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
		if got := h.overlapsConflictLocked(tc.reads[0], tc.snap); got != tc.want {
			t.Fatalf("%s: overlapsAfter = %t, want %t", tc.name, got, tc.want)
		}
		allocs := testing.AllocsPerRun(100, func() {
			_ = h.overlapsConflictLocked(tc.reads[0], tc.snap)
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
	buildHistory := func(n int) *segment {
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
		if len(ch.segments) != 1 {
			t.Fatalf("expected 1 segment for %d entries, got %d", n, len(ch.segments))
		}
		return &ch.segments[0]
	}

	const smallN = 10_000
	const largeN = 100_000
	hSmall := buildHistory(smallN)
	hLarge := buildHistory(largeN)

	visitsOf := func(s *segment, r Range, snap logentry.LSN) (bool, int) {
		var v int
		ok := s.conflict.overlapsAfterVisits(&s.arena, r, snap, &v)
		return ok, v
	}

	// Scenario 1: Old snapshot (LSN 1) with all N point writes after snapshot,
	// reading keys at the middle and right edge that were never overwritten.
	// Interval pruning + points/spans separation keep visits O(log N).
	midSmallKey := Point(fmt.Appendf(nil, "t1/k%07d", smallN-1))
	midLargeKey := Point(fmt.Appendf(nil, "t1/k%07d", largeN-1))
	gotSmall, visitsSmall := visitsOf(hSmall, midSmallKey, 1)
	gotLarge, visitsLarge := visitsOf(hLarge, midLargeKey, 1)
	if gotSmall || gotLarge {
		t.Fatalf("unread middle key reported overlap: small=%t large=%t", gotSmall, gotLarge)
	}
	if visitsLarge > 250 || visitsLarge > visitsSmall*3 {
		t.Fatalf("interval pruning (middle) scaled too fast: 10k visits=%d, 100k visits=%d", visitsSmall, visitsLarge)
	}
	rightSmallKey := Point(fmt.Appendf(nil, "t1/k%07d", smallN*2-1))
	rightLargeKey := Point(fmt.Appendf(nil, "t1/k%07d", largeN*2-1))
	gotRSmall, visitsRSmall := visitsOf(hSmall, rightSmallKey, 1)
	gotRLarge, visitsRLarge := visitsOf(hLarge, rightLargeKey, 1)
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
	gotSmall, maxLSNSmall := visitsOf(hSmall, wideT1, logentry.LSN(smallN+1))
	gotLarge, maxLSNLarge := visitsOf(hLarge, wideT1, logentry.LSN(largeN+1))
	if gotSmall || gotLarge {
		t.Fatalf("wide read on old snapshot boundary reported overlap: small=%t large=%t", gotSmall, gotLarge)
	}
	if maxLSNLarge > 250 || maxLSNLarge > max(maxLSNSmall*3, 10) {
		t.Fatalf("maxLSN pruning scaled too fast: 10k visits=%d, 100k visits=%d", maxLSNSmall, maxLSNLarge)
	}

	// Scenario 3: Wide read covering all N live keys after snapshot = 1 returns
	// true via O(1) guaranteed-overlap early return without descending into the
	// full subtree.
	gotSmall, earlySmall := visitsOf(hSmall, wideT1, 1)
	gotLarge, earlyLarge := visitsOf(hLarge, wideT1, 1)
	if !gotSmall || !gotLarge {
		t.Fatalf("wide read with live writes missed overlap: small=%t large=%t", gotSmall, gotLarge)
	}
	if earlySmall > 4 || earlyLarge > 4 {
		t.Fatalf("guaranteed-overlap early return visited too many nodes: 10k=%d, 100k=%d, want <= 4", earlySmall, earlyLarge)
	}
	unbounded := Range{Lower: []byte("t1/")}
	gotUnbSmall, unbSmall := visitsOf(hSmall, unbounded, 1)
	gotUnbLarge, unbLarge := visitsOf(hLarge, unbounded, 1)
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
		got := h.overlapsConflictLocked(read, snapshot)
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
	build := func(n int) *segment {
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
		if len(ch.segments) != 1 {
			t.Fatalf("expected 1 segment for %d entries, got %d", 3*n, len(ch.segments))
		}
		return &ch.segments[0]
	}
	visitsOf := func(s *segment, r Range, snap logentry.LSN) (bool, int) {
		var v int
		ok := s.conflict.overlapsAfterVisits(&s.arena, r, snap, &v)
		return ok, v
	}
	visits := func(n int) int {
		h := build(n)
		read := reverseRead(prefix, 3, uint64(n/2), uint64(n-1))
		got, v := visitsOf(h, read, logentry.LSN(2*n))
		if got {
			t.Fatalf("a reverse read of rows whose keys no entry after the snapshot wrote conflicts in a history of %d", 3*n)
		}
		if got, _ := visitsOf(h, read, logentry.LSN(n/2)); !got {
			t.Fatalf("a reverse read of a row whose key an entry after the snapshot wrote does not conflict in a history of %d", 3*n)
		}
		for _, outside := range [][]byte{reversePrefixOf(t, 1, 2, keyspace.NoTenant()), reversePrefixOf(t, 9, 2, keyspace.NoTenant())} {
			if got, v := visitsOf(h, reverseRead(outside, 0, 1<<20), 0); got || v != 2 {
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
		if got := h.overlapsConflictLocked(reverseRead(tc.prefix, 42), tc.snapshot); got != tc.want {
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

func TestCommitHistoryOverlappingDeleteDeltaBeforeAddApplied(t *testing.T) {
	makeKey := func(prefix byte, id, keyLen int) Range {
		buf := make([]byte, keyLen)
		buf[0] = prefix
		copy(buf[1:], fmt.Sprintf("%0*d", keyLen-1, id))
		return Point(buf)
	}

	const seedCount = 256
	for _, tc := range []struct {
		name   string
		keyLen int
	}{
		{name: "shared_key_10B", keyLen: 10},
		{name: "non_shared_key_13B", keyLen: 13},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seedKeys := make([]Range, seedCount)
			for i := range seedCount {
				seedKeys[i] = makeKey(0x01, i, tc.keyLen)
			}
			probeKey := makeKey(0x02, 999999, tc.keyLen)
			seedBytes := int64(seedCount * tc.keyLen)
			keyBytes := int64(tc.keyLen)

			// Overlapping DELETE recorded pending while the seed INSERT is
			// applied double-counts all 256 keys until AddApplied folds them,
			// so observing Size before vs after AddApplied yields a negative delta.
			h := NewCommitHistory(0)
			var observed int64
			h.SetSizeObserver(func(n int64) { observed = n })
			seedTk := logentry.NewTicket(1, 1)
			delTk := logentry.NewTicket(1, 2)
			probeTk := logentry.NewTicket(1, 3)

			h.RecordPending(seedTk, seedKeys)
			h.AddApplied(seedTk, seedKeys)
			h.RecordPending(delTk, seedKeys)
			before := h.Size()
			if before != 2*seedBytes || observed != before {
				t.Fatalf("before AddApplied(delete): size=%d observed=%d, want %d", before, observed, 2*seedBytes)
			}
			h.AddApplied(delTk, seedKeys)
			h.RecordPending(probeTk, []Range{probeKey})
			h.AddApplied(probeTk, []Range{probeKey})
			after := h.Size()
			wantDelta := -int64(seedCount-1) * keyBytes
			if after != seedBytes+keyBytes || observed != after || after-before != wantDelta {
				t.Fatalf("after AddApplied: size=%d observed=%d delta=%d, want size=%d delta=%d",
					after, observed, after-before, seedBytes+keyBytes, wantDelta)
			}
			if err := h.CheckInvariants(); err != nil {
				t.Fatal(err)
			}

			// When the seed keys and probe key are disjoint, every valid
			// LSN-ordered pending vs applied interleaving (where seed at LSN 1
			// always applies before probe at LSN 2) yields the exact single-key
			// positive delta.
			for _, tcOrder := range []struct {
				name              string
				seedAppliedBefore bool
				seedAppliedAfter  bool
				probeAppliedAfter bool
			}{
				{name: "seed_pending/probe_pending", seedAppliedBefore: false, seedAppliedAfter: false, probeAppliedAfter: false},
				{name: "seed_applied/probe_pending", seedAppliedBefore: true, seedAppliedAfter: false, probeAppliedAfter: false},
				{name: "seed_pending/both_applied", seedAppliedBefore: false, seedAppliedAfter: true, probeAppliedAfter: true},
				{name: "seed_applied/probe_applied", seedAppliedBefore: true, seedAppliedAfter: false, probeAppliedAfter: true},
			} {
				t.Run(tcOrder.name, func(t *testing.T) {
					hd := NewCommitHistory(0)
					var obs int64
					hd.SetSizeObserver(func(n int64) { obs = n })
					st := logentry.NewTicket(1, 1)
					pt := logentry.NewTicket(1, 2)

					hd.RecordPending(st, seedKeys)
					if tcOrder.seedAppliedBefore {
						hd.AddApplied(st, seedKeys)
					}
					hBefore := hd.Size()
					if hBefore != seedBytes || obs != hBefore {
						t.Fatalf("hBefore=%d obs=%d, want %d", hBefore, obs, seedBytes)
					}
					hd.RecordPending(pt, []Range{probeKey})
					if tcOrder.seedAppliedAfter {
						hd.AddApplied(st, seedKeys)
					}
					if tcOrder.probeAppliedAfter {
						hd.AddApplied(pt, []Range{probeKey})
					}
					hAfter := hd.Size()
					if hAfter != seedBytes+keyBytes || obs != hAfter || hAfter-hBefore != keyBytes {
						t.Fatalf("hAfter=%d obs=%d delta=%d, want hAfter=%d delta=%d",
							hAfter, obs, hAfter-hBefore, seedBytes+keyBytes, keyBytes)
					}
					if !tcOrder.seedAppliedBefore && !tcOrder.seedAppliedAfter {
						hd.AddApplied(st, seedKeys)
					}
					if !tcOrder.probeAppliedAfter {
						hd.AddApplied(pt, []Range{probeKey})
					}
					if got := hd.Size(); got != seedBytes+keyBytes || obs != got {
						t.Fatalf("final size=%d obs=%d, want %d", got, obs, seedBytes+keyBytes)
					}
					if err := hd.CheckInvariants(); err != nil {
						t.Fatal(err)
					}
				})
			}
		})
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
	// 1. Dropping an applied segment raises conflict, watchOnly, and backfill
	// limited to max(limited, segment.maxLSN).
	h := NewCommitHistoryWithBudget(0, 10)
	h.AddApplied(logentry.NewTicket(1, 1), []Range{Point([]byte("\x0812345"))}) // 6B watchOnly
	t2 := logentry.NewTicket(1, 2)
	h.RecordPending(t2, []Range{Point([]byte("\x01abc"))}) // 4B pending -> 10B total
	h.AddApplied(t2, []Range{Point([]byte("\x01abc"))})    // 4B conflict + 6B watchOnly = 10B
	// Total 12B > 10B: drops oldest applied segment (seg0: 6B, maxLSN=1) -> 6B left.
	h.AddApplied(logentry.NewTicket(1, 3), []Range{Point([]byte("\x08x"))})
	if got := h.Size(); got != 6 {
		t.Fatalf("Size after applied segment drop = %d, want 6", got)
	}
	if h.conflict.limited != 1 || h.watchOnly.limited != 1 || h.backfill.limited != 1 {
		t.Fatalf("limited after applied drop = (%d,%d,%d), want (1,1,1)", h.conflict.limited, h.watchOnly.limited, h.backfill.limited)
	}
	if got := h.CheckWatch(0, []Range{Point([]byte("\x08zz"))}); got != WatchHistoryTrimmed {
		t.Fatalf("CheckWatch(0) after applied drop = %v, want WatchHistoryTrimmed", got)
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{Point([]byte("\x01zz"))}); !ok || r != HistoryLimit {
		t.Fatalf("CheckConflict(0) after applied drop = (%v, %v), want HistoryLimit", r, ok)
	}
	if ans, ok := h.DecideConflict(0, 3, 0, Request{Snapshot: 0, RowOriginWrites: []Range{Point([]byte("\x01zz"))}}); !ok || ans.Kind != BuildAgain {
		t.Fatalf("DecideConflict(RowOriginWrites) after applied drop = (%+v, %v), want BuildAgain", ans, ok)
	}

	// 2. Dropping a pending segment raises conflict.limited and backfill.limited
	// without raising watchOnly.limited.
	hp := NewCommitHistoryWithBudget(0, 10)
	hp.RecordPending(logentry.NewTicket(1, 1), []Range{Point([]byte("\x0112345"))}) // 6B pending
	hp.RecordPending(logentry.NewTicket(1, 2), []Range{Point([]byte("\x01abcde"))}) // 6B pending -> drops seg 1
	if got := hp.Size(); got != 6 {
		t.Fatalf("Size after pending eviction = %d, want 6", got)
	}
	if hp.conflict.limited != 1 || hp.backfill.limited != 1 || hp.watchOnly.limited != 0 {
		t.Fatalf("limited after pending drop = (%d,%d,%d), want (1,1,0)", hp.conflict.limited, hp.watchOnly.limited, hp.backfill.limited)
	}
	if r, _, ok := hp.CheckConflict(0, 0, []Range{Point([]byte("\x01zz"))}); !ok || r != HistoryLimit {
		t.Fatalf("CheckConflict(0) after pending eviction = (%v, %v), want HistoryLimit", r, ok)
	}
	if got := hp.CheckWatch(0, []Range{Point([]byte("\x08zz"))}); got != WatchHistoryClean {
		t.Fatalf("pending eviction trimmed CheckWatch: got %v, want WatchHistoryClean", got)
	}

	// 3. Two pending writes to the same range retain both pending entries'
	// bytes in the combined budget until applied into conflict, where
	// segment deduplication collapses the applied size to one range.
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

	// Budget eviction of an applied backfill segment raises limited on all
	// three applied write sets (conflict, watchOnly, backfill).
	hb := NewCommitHistoryWithBudget(0, int64(len(bf.Lower)))
	hb.AddBackfill(5, []Range{bf})
	hb.AddBackfill(6, []Range{other})
	if ans, ok := hb.DecideConflict(0, 6, 0, Request{Snapshot: 1, Reads: []Range{Point([]byte("\x01zz"))}}); !ok || ans.Kind != Aborted || ans.Reason != HistoryLimit {
		t.Fatalf("applied segment eviction missed HistoryLimit for conflict reader: (%+v, %v)", ans, ok)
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

	// Adding 2 more bytes exceeds the budget and drops the oldest segment.
	h.Add(8, points("\x01g"))
	if h.Size() > 10 {
		t.Fatalf("Size after crossing budget = %d, want <= 10", h.Size())
	}
	if reason, _, aborted := h.Check(5, points("\x01z")); !aborted || reason != commitrequest.HistoryLimit {
		t.Fatalf("Check(5, [z]) after eviction = (%v, %v), want HistoryLimit", reason, aborted)
	}
	if _, _, aborted := h.Check(h.conflict.limited, points("\x01z")); aborted {
		t.Fatalf("Check(limited=%d, [z]) unexpectedly aborted", h.conflict.limited)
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
	const numKeys = 260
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
		{seed: 4, budget: 24000, steps: 2000},
	} {
		r := rand.New(rand.NewPCG(cfg.seed, 761))
		floor := logentry.LSN(r.IntN(4))
		h := NewCommitHistoryWithBudget(floor, cfg.budget)
		var ref []refEntry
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
			if h.Size() > cfg.budget {
				t.Fatalf("seed %d step %d: history size=%d exceeds budget %d", cfg.seed, step, h.Size(), cfg.budget)
			}
			var segPoints, segSpans int
			for i := range h.segments {
				segPoints = max(segPoints, h.segments[i].conflict.points.count)
				segSpans = max(segSpans, h.segments[i].conflict.spans.Count())
			}
			maxPoints = max(maxPoints, segPoints)
			maxSpans = max(maxSpans, segSpans)

			// Check 4 random validation queries against the unbounded oracle.
			for range 4 {
				low := max(int(floor)-1, 0)
				snap := logentry.LSN(low + r.IntN(int(lsn)-low+2))
				nr := r.IntN(6)
				reads := make([]Range, nr)
				for i := range nr {
					reads[i] = genRange(r)
				}

				gotReason, gotRead, gotAbort := h.CheckConflict(floor, snap, reads)
				var oracleRead int
				var oracleConflict bool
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
								oracleRead, oracleConflict = ri, true
								break
							}
						}
						if oracleConflict {
							break
						}
					}
					if oracleConflict {
						break
					}
				}
				switch {
				case nr == 0:
					if gotAbort {
						t.Fatalf("seed %d step %d empty reads aborted with %d", cfg.seed, step, gotReason)
					}
				case snap < floor:
					if !gotAbort || gotReason != BeforeFloor {
						t.Fatalf("seed %d step %d snap %d < floor %d: got (%d, %t), want BeforeFloor", cfg.seed, step, snap, floor, gotReason, gotAbort)
					}
				case snap < h.conflict.limited:
					if !gotAbort || gotReason != HistoryLimit {
						t.Fatalf("seed %d step %d snap %d < limited %d: got (%d, %t), want HistoryLimit", cfg.seed, step, snap, h.conflict.limited, gotReason, gotAbort)
					}
				default:
					if gotAbort != oracleConflict || (oracleConflict && (gotReason != Conflict || gotRead != oracleRead)) {
						t.Fatalf("seed %d step %d snap %d reads %+v: got (%d, %d, %t), oracle (%d, %t)",
							cfg.seed, step, snap, reads, gotReason, gotRead, gotAbort, oracleRead, oracleConflict)
					}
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
	if maxPoints <= pointMaxItems || maxSpans <= keyrange.TreeMaxNodeItems {
		t.Fatalf("trees did not exceed single node: maxPoints=%d (pointMaxItems=%d) maxSpans=%d (TreeMaxNodeItems=%d)",
			maxPoints, pointMaxItems, maxSpans, keyrange.TreeMaxNodeItems)
	}
	t.Logf("max tree sizes: points=%d spans=%d; outcomes: clean=%d floor=%d limit=%d conflict0=%d conflictLater=%d",
		maxPoints, maxSpans, seenClean, seenFloor, seenLimit, seenConflictFirst, seenConflictLater)
}

func TestCommitHistoryAgeDropWithSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := NewCommitHistory(0)
		k := Point([]byte("\x01row"))
		other := Point([]byte("\x01other"))
		h.Add(1, []Range{k})
		if h.Size() != int64(len(k.Lower)) {
			t.Fatalf("initial size = %d, want %d", h.Size(), len(k.Lower))
		}

		// At HoldMax (5 min), nothing is dropped.
		<-clock.NewElapsedTimer(commitrequest.HoldMax).C()
		h.Trim()
		if h.Size() != int64(len(k.Lower)) || h.conflict.limited != 0 {
			t.Fatalf("at HoldMax: size=%d limited=%d, want %d and 0", h.Size(), h.conflict.limited, len(k.Lower))
		}

		// Advancing to 361 s drops the segment and raises limited across all
		// three applied write sets.
		<-clock.NewElapsedTimer(361*time.Second - commitrequest.HoldMax).C()
		h.Trim()
		if h.Size() != 0 {
			t.Fatalf("after 361 s trim: size=%d, want 0", h.Size())
		}
		if r, _, ok := h.CheckConflict(0, 0, []Range{other}); !ok || r != HistoryLimit {
			t.Fatalf("CheckConflict(0, 0, other) after age drop = (%v, %v), want HistoryLimit", r, ok)
		}
		if got := h.CheckWatch(0, []Range{other}); got != WatchHistoryTrimmed {
			t.Fatalf("CheckWatch(0, other) after age drop = %v, want WatchHistoryTrimmed", got)
		}
		if ans, ok := h.DecideConflict(0, 1, 0, Request{Snapshot: 0, RowOriginWrites: []Range{other}}); !ok || ans.Kind != BuildAgain {
			t.Fatalf("DecideConflict(RowOriginWrites) after age drop = (%+v, %v), want BuildAgain", ans, ok)
		}
	})
}

func TestCommitHistoryHeapAccuracy(t *testing.T) {
	measure := func(t *testing.T, name string, fill func(*CommitHistory), maxErrPct float64) {
		t.Helper()
		runtime.GC()
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		h := NewCommitHistory(0)
		fill(h)
		keyBytes := h.Size()
		if keyBytes < 1<<20 {
			t.Fatalf("%s: keyBytes=%d, want >= 1 MiB", name, keyBytes)
		}
		if err := h.CheckInvariants(); err != nil {
			t.Fatalf("%s: CheckInvariants: %v", name, err)
		}
		counted := h.Memory()
		runtime.GC()
		runtime.GC()
		runtime.ReadMemStats(&after)
		live := int64(after.HeapAlloc) - int64(before.HeapAlloc)
		if live <= 0 {
			t.Fatalf("%s: non-positive live heap delta %d", name, live)
		}
		diffPct := math.Abs(float64(counted-live)) * 100 / float64(live)
		ratio := float64(live) / float64(keyBytes)
		t.Logf("%s: keys=%.2f MiB counted=%.2f MiB live=%.2f MiB diff=%.2f%% live/keys=%.2fx",
			name, float64(keyBytes)/(1<<20), float64(counted)/(1<<20), float64(live)/(1<<20), diffPct, ratio)
		if diffPct > maxErrPct {
			t.Errorf("%s: counted=%d live=%d diff=%.2f%% exceeds %.2f%%", name, counted, live, diffPct, maxErrPct)
		}
		runtime.KeepAlive(h)
	}

	makeKey := func(i, size int) []byte {
		k := make([]byte, size)
		k[0] = byte(i >> 24)
		k[1] = byte(i >> 16)
		k[2] = byte(i >> 8)
		k[3] = byte(i)
		// Mix high bits so insertions spread across B-Tree leaves.
		h := uint64(i) * 11400714819323198485
		for j := 0; j+8 <= size; j += 8 {
			v := h ^ uint64(j)
			k[j] = byte(v >> 56)
			k[j+1] = byte(v >> 48)
			k[j+2] = byte(v >> 40)
			k[j+3] = byte(v >> 32)
			k[j+4] = byte(v >> 24)
			k[j+5] = byte(v >> 16)
			k[j+6] = byte(v >> 8)
			k[j+7] = byte(v)
		}
		return k
	}

	const tol = 3.0
	t.Run("points_16B", func(t *testing.T) {
		measure(t, "points_16B", func(h *CommitHistory) {
			const n = 100_000 // 1.53 MiB
			for i := range n {
				h.Add(logentry.LSN(i+1), []Range{Point(makeKey(i, 16))})
			}
		}, tol)
	})
	t.Run("points_100B", func(t *testing.T) {
		measure(t, "points_100B", func(h *CommitHistory) {
			const n = 16_000 // 1.53 MiB
			for i := range n {
				h.Add(logentry.LSN(i+1), []Range{Point(makeKey(i, 100))})
			}
		}, tol)
	})
	t.Run("points_4KiB", func(t *testing.T) {
		measure(t, "points_4KiB", func(h *CommitHistory) {
			const n = 400 // 1.56 MiB
			for i := range n {
				h.Add(logentry.LSN(i+1), []Range{Point(makeKey(i, 4096))})
			}
		}, tol)
	})
	t.Run("ranges_16B", func(t *testing.T) {
		measure(t, "ranges_16B", func(h *CommitHistory) {
			const n = 100_000 // 1.53 MiB (8B lower + 8B upper)
			for i := range n {
				lo := makeKey(i, 8)
				hi := bytes.Clone(lo)
				if hi[7] == 0xff {
					hi[6]++
					hi[7] = 0
				} else {
					hi[7]++
				}
				if bytes.Compare(lo, hi) >= 0 {
					continue
				}
				h.Add(logentry.LSN(i+1), []Range{{Lower: lo, Upper: hi}})
			}
		}, tol)
	})
	t.Run("ranges_40B", func(t *testing.T) {
		measure(t, "ranges_40B", func(h *CommitHistory) {
			const n = 40_000 // 1.53 MiB (20B lower + 20B upper)
			for i := range n {
				lo := makeKey(i, 20)
				hi := makeKey(i+1_000_000, 20)
				if bytes.Compare(lo, hi) >= 0 {
					lo, hi = hi, lo
				}
				if bytes.Equal(lo, hi) {
					continue
				}
				h.Add(logentry.LSN(i+1), []Range{{Lower: lo, Upper: hi}})
			}
		}, tol)
	})
	t.Run("pending_60B", func(t *testing.T) {
		measure(t, "pending_60B", func(h *CommitHistory) {
			const n = 25_000 // 1.43 MiB
			for i := range n {
				h.RecordPending(logentry.NewTicket(1, logentry.LSN(i+1)), []Range{Point(makeKey(i, 60))})
			}
		}, tol)
	})
	t.Run("small_ranges_7x40B", func(t *testing.T) {
		rangeAt := func(i int) Range {
			lo := makeKey(i, 20)
			hi := bytes.Clone(lo)
			hi[19] ^= 0xff
			if bytes.Compare(lo, hi) > 0 {
				lo, hi = hi, lo
			}
			return Range{Lower: lo, Upper: hi}
		}

		single := NewCommitHistory(0)
		for i := range 7 {
			single.Add(logentry.LSN(i+1), []Range{rangeAt(i)})
		}
		if err := single.CheckInvariants(); err != nil {
			t.Fatalf("single CheckInvariants: %v", err)
		}
		if got, want := single.Size(), int64(7*40); got != want {
			t.Fatalf("single keyBytes=%d, want %d", got, want)
		}
		if len(single.segments) != 1 {
			t.Fatalf("single segments=%d, want 1", len(single.segments))
		}
		if arena := single.segments[0].spanArena.heapBytes; arena > 2048 {
			t.Fatalf("single 7x40B spanArena.heapBytes=%d, want <= 2048 (geometric chunk growth)", arena)
		}
		if mem := single.Memory(); mem > 4096 {
			t.Fatalf("single 7x40B Memory()=%d, want <= 4096", mem)
		}

		runtime.GC()
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		now := clock.MonoFromElapsed(1000 * time.Second)
		h := NewCommitHistory(0, WithWindow(24*time.Hour), WithClock(func() clock.Mono { return now }))
		const segs = 1000
		lsn := logentry.LSN(0)
		for s := range segs {
			for i := range 7 {
				lsn++
				h.Add(lsn, []Range{rangeAt(s*7 + i)})
			}
			now = now.Add(SegmentSpan)
		}
		if len(h.segments) != segs {
			t.Fatalf("small segments=%d, want %d", len(h.segments), segs)
		}
		if err := h.CheckInvariants(); err != nil {
			t.Fatalf("small_ranges_7x40B CheckInvariants: %v", err)
		}
		counted := h.Memory()
		runtime.GC()
		runtime.GC()
		runtime.ReadMemStats(&after)
		live := int64(after.HeapAlloc) - int64(before.HeapAlloc)
		if live <= 0 {
			t.Fatalf("non-positive live heap delta %d", live)
		}
		diffPct := math.Abs(float64(counted-live)) * 100 / float64(live)
		ratio := float64(live) / float64(h.Size())
		t.Logf("small_ranges_7x40B (%d segs): keys=%.2f KiB counted=%.2f MiB live=%.2f MiB diff=%.2f%% live/keys=%.2fx",
			segs, float64(h.Size())/1024, float64(counted)/(1<<20), float64(live)/(1<<20), diffPct, ratio)
		if ratio > 12.0 {
			t.Errorf("small_ranges_7x40B live/keys=%.2fx exceeds 12.0x", ratio)
		}
		if diffPct > tol {
			t.Errorf("small_ranges_7x40B counted=%d live=%d diff=%.2f%% exceeds %.2f%%", counted, live, diffPct, tol)
		}
		runtime.KeepAlive(h)
	})
}

func TestCommitHistoryDeepPendingCompactionAndTermMismatch(t *testing.T) {
	type rec struct {
		tk     logentry.Ticket
		c, b   []Range
		at     clock.Mono
		landed bool
	}
	var hits, cleans, compactions, termMismatches int
	for seed := range uint64(12) {
		r := rand.New(rand.NewPCG(seed+1, 77))
		now := clock.MonoFromElapsed(1000 * time.Second)
		h := NewCommitHistory(0, WithClock(func() clock.Mono { return now }))
		rk := func() []byte {
			b := make([]byte, 3)
			b[0] = 1
			v := uint16(r.IntN(3000))
			b[1] = byte(v >> 8)
			b[2] = byte(v)
			return b
		}
		gen := func() []Range {
			out := make([]Range, r.IntN(4))
			for i := range out {
				if r.IntN(3) == 0 {
					lo := rk()
					hi := bytes.Clone(lo)
					hi[2] |= 7
					out[i] = Range{Lower: lo, Upper: append(hi, 1)}
				} else {
					out[i] = Point(rk())
				}
			}
			return out
		}
		var recs []rec
		applied, term := 0, logentry.Term(1)
		for step := range 5000 {
			filling := (step/400)%2 == 0
			now = now.Add(time.Duration(r.IntN(400)) * time.Millisecond)
			if len(recs) == applied || (filling && r.IntN(10) < 8) || (!filling && r.IntN(10) < 2) {
				x := rec{tk: logentry.NewTicket(term, logentry.LSN(len(recs)+1)), c: gen(), b: gen()}
				h.RecordPendingWithBackfill(x.tk, x.c, x.b)
				recs = append(recs, x)
			} else {
				x := &recs[applied]
				before := 0
				if len(h.pending) > 0 {
					before = h.pending[0].head
				}
				tk := x.tk
				if r.IntN(40) == 0 {
					tk = logentry.NewTicket(term+1, tk.LSN())
					x.c, x.b = nil, nil
					termMismatches++
				}
				h.AddApplied(tk, x.c)
				if before > 0 && len(h.pending) > 0 && h.pending[0].head == 0 {
					compactions++
				}
				x.at, x.landed = now, true
				applied++
			}
			if step%7 != 0 {
				continue
			}
			snap := logentry.LSN(max(0, len(recs)-r.IntN(700)))
			rd := Point(rk())
			if r.IntN(3) == 0 {
				lo := rk()
				rd = Range{Lower: lo, Upper: []byte{lo[0], lo[1] + 1}}
			}
			var wc, wb bool
			for _, x := range recs[snap:] {
				for _, w := range x.c {
					wc = wc || overlap(w, rd)
				}
				for _, w := range x.b {
					wb = wb || overlap(w, rd)
				}
			}
			for _, x := range recs {
				if x.landed && now.Sub(x.at) <= commitrequest.HoldMax && x.tk.LSN() <= h.conflict.limited {
					t.Fatalf("seed %d step %d: entry %d aged %v is at or below limited %d", seed, step, x.tk.LSN(), now.Sub(x.at), h.conflict.limited)
				}
			}
			if snap < h.conflict.limited {
				continue
			}
			_, _, gc := h.CheckConflict(0, snap, []Range{rd})
			_, gb := h.DecideConflict(0, 0, 0, Request{Snapshot: snap, RowOriginWrites: []Range{rd}})
			if gc != wc || gb != wb {
				t.Fatalf("seed %d step %d snap %d: conflict=%t want %t, backfill=%t want %t", seed, step, snap, gc, wc, gb, wb)
			}
			if wc || wb {
				hits++
			} else {
				cleans++
			}
			if err := h.CheckInvariants(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if compactions < 10 || termMismatches < 10 || hits == 0 || cleans == 0 {
		t.Fatalf("insufficient coverage: hits=%d cleans=%d compactions=%d termMismatches=%d", hits, cleans, compactions, termMismatches)
	}
	t.Logf("hits=%d cleans=%d compactions=%d termMismatches=%d", hits, cleans, compactions, termMismatches)
}

func TestCommitHistoryPendingSegmentRangeCap(t *testing.T) {
	const wantCap = 512
	now := clock.MonoFromElapsed(1000 * time.Second)
	h := NewCommitHistory(0, WithClock(func() clock.Mono { return now }))
	for i := range wantCap {
		h.RecordPending(logentry.NewTicket(1, logentry.LSN(i+1)), []Range{Point(fmt.Appendf(nil, "\x01k%04d", i))})
	}
	if len(h.pending) != 1 || h.pending[0].rangeCount != wantCap {
		t.Fatalf("at cap: segments=%d rangeCount=%d, want 1 and %d", len(h.pending), h.pending[0].rangeCount, wantCap)
	}
	h.RecordPending(logentry.NewTicket(1, wantCap+1), []Range{Point([]byte("\x01extra"))})
	if len(h.pending) != 2 || h.pending[1].rangeCount != 1 {
		t.Fatalf("after cap+1: segments=%d second rangeCount=%d, want 2 and 1", len(h.pending), h.pending[len(h.pending)-1].rangeCount)
	}
	if err := h.CheckInvariants(); err != nil {
		t.Fatal(err)
	}

	hMulti := NewCommitHistory(0, WithClock(func() clock.Mono { return now }))
	for i := range wantCap - 7 {
		hMulti.RecordPending(logentry.NewTicket(1, logentry.LSN(i+1)), []Range{Point(fmt.Appendf(nil, "\x01m%04d", i))})
	}
	batch := make([]Range, 10)
	for i := range batch {
		batch[i] = Point(fmt.Appendf(nil, "\x01b%02d", i))
	}
	hMulti.RecordPending(logentry.NewTicket(1, wantCap-6), batch)
	if len(hMulti.pending) != 2 || hMulti.pending[0].rangeCount != wantCap-7 || hMulti.pending[1].rangeCount != 10 {
		t.Fatalf("multi-range rollover: segments=%d counts=(%d,%d), want 2 and (%d,10)",
			len(hMulti.pending), hMulti.pending[0].rangeCount, hMulti.pending[len(hMulti.pending)-1].rangeCount, wantCap-7)
	}
	if err := hMulti.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestCommitHistoryTermMismatchRemovesPendingEntries(t *testing.T) {
	h := NewCommitHistory(0)
	cp := Point([]byte("\x01cp"))
	cs := Range{Lower: []byte("\x01cs_a"), Upper: []byte("\x01cs_z")}
	bp := Point([]byte("\x01bp"))
	bs := Range{Lower: []byte("\x01bs_a"), Upper: []byte("\x01bs_z")}
	keep := Point([]byte("\x01keep"))
	keepBF := Point([]byte("\x01keep_bf"))
	winner := Point([]byte("\x08winner"))

	h.RecordPendingWithBackfill(logentry.NewTicket(1, 1), []Range{cp, cs}, []Range{bp, bs})
	h.RecordPendingWithBackfill(logentry.NewTicket(1, 2), []Range{keep}, []Range{keepBF})

	// Different term wins LSN 1 while LSN 2 keeps the pending segment alive.
	h.AddApplied(logentry.NewTicket(2, 1), []Range{winner})
	if len(h.pending) != 1 || h.pending[0].liveCount() != 1 {
		t.Fatalf("pending after draining LSN 1: segments=%d live=%d, want 1 and 1", len(h.pending), h.pending[0].liveCount())
	}
	for _, tc := range []struct {
		label string
		rng   Range
	}{
		{"conflict point", cp},
		{"conflict span", cs},
	} {
		if r, _, ok := h.CheckConflict(0, 0, []Range{tc.rng}); ok {
			t.Fatalf("term-mismatched %s caused false conflict: %v", tc.label, r)
		}
		if got := h.CheckWatch(0, []Range{tc.rng}); got != WatchHistoryClean {
			t.Fatalf("term-mismatched %s leaked to watch: %v", tc.label, got)
		}
	}
	for _, tc := range []struct {
		label string
		rng   Range
	}{
		{"backfill point", bp},
		{"backfill span", bs},
	} {
		if ans, ok := h.DecideConflict(0, 1, 0, Request{Snapshot: 0, RowOriginWrites: []Range{tc.rng}}); ok {
			t.Fatalf("term-mismatched %s caused false BuildAgain: %+v", tc.label, ans)
		}
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{keep}); !ok || r != Conflict {
		t.Fatalf("live pending conflict keep = (%v, %t), want (Conflict, true)", r, ok)
	}
	if ans, ok := h.DecideConflict(0, 2, 0, Request{Snapshot: 0, RowOriginWrites: []Range{keepBF}}); !ok || ans.Kind != BuildAgain {
		t.Fatalf("live pending backfill keepBF = (%+v, %t), want BuildAgain", ans, ok)
	}
	if got := h.CheckWatch(0, []Range{winner}); got != WatchHistoryChanged {
		t.Fatalf("winner watch write = %v, want WatchHistoryChanged", got)
	}
	if err := h.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestCommitHistoryOutOfOrderPendingAndIncrementalHeapInvariant(t *testing.T) {
	h := NewCommitHistory(0)
	k5 := Point([]byte("\x01k5"))
	k6 := Point([]byte("\x01k6"))
	k10 := Point([]byte("\x01k10"))

	h.RecordPending(logentry.NewTicket(1, 5), []Range{k5})
	h.RecordPending(logentry.NewTicket(1, 10), []Range{k10})
	h.RecordPending(logentry.NewTicket(2, 6), []Range{k6})
	if !h.pendingOverlapping {
		t.Fatal("expected pendingOverlapping=true for out-of-order pending segment")
	}
	if err := h.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
	h.pendingOverlapping = false
	if err := h.CheckInvariants(); err == nil {
		t.Fatal("CheckInvariants accepted overlapping pending segments with pendingOverlapping=false")
	}
	h.pendingOverlapping = true

	// Draining through LSN 6 must not stop at segment 0's remaining LSN 10.
	h.AddApplied(logentry.NewTicket(1, 5), []Range{k5})
	h.AddApplied(logentry.NewTicket(2, 6), []Range{k6})
	for i := range h.pending {
		for _, rec := range h.pending[i].records[h.pending[i].head:] {
			if rec.lsn <= 6 {
				t.Fatalf("pending segment %d still holds lsn=%d after draining through 6", i, rec.lsn)
			}
		}
	}
	if r, _, ok := h.CheckConflict(0, 5, []Range{k6}); !ok || r != Conflict {
		t.Fatalf("CheckConflict(5, k6) = (%v, %t), want Conflict", r, ok)
	}
	if r, _, ok := h.CheckConflict(0, 6, []Range{k10}); !ok || r != Conflict {
		t.Fatalf("CheckConflict(6, k10) = (%v, %t), want Conflict", r, ok)
	}
	if got := h.CheckWatch(5, []Range{k6}); got != WatchHistoryChanged {
		t.Fatalf("CheckWatch(5, k6) = %v, want WatchHistoryChanged", got)
	}
	h.AddApplied(logentry.NewTicket(1, 10), []Range{k10})
	// The pending write of LSN 6 must have reached the applied conflict set.
	if r, _, ok := h.CheckConflict(0, 5, []Range{k6}); !ok || r != Conflict {
		t.Fatalf("CheckConflict(5, k6) after draining 10 = (%v, %t), want Conflict", r, ok)
	}
	if len(h.pending) != 0 || h.pendingOverlapping {
		t.Fatalf("after draining all pending: len=%d overlapping=%t, want 0 and false", len(h.pending), h.pendingOverlapping)
	}
	if err := h.CheckInvariants(); err != nil {
		t.Fatal(err)
	}

	// Incremental heapBytes drift must fail CheckInvariants for both applied and pending.
	h.appliedHeapBytes++
	if err := h.CheckInvariants(); err == nil {
		t.Fatal("CheckInvariants accepted drifted appliedHeapBytes")
	}
	h.appliedHeapBytes--
	h.RecordPending(logentry.NewTicket(3, 11), []Range{Point([]byte("\x01k11"))})
	h.pendingHeapBytes++
	if err := h.CheckInvariants(); err == nil {
		t.Fatal("CheckInvariants accepted drifted pendingHeapBytes")
	}
	h.pendingHeapBytes--
	if err := h.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestCommitHistoryResetsKeepHeapTotals(t *testing.T) {
	build := func() *CommitHistory {
		h := NewCommitHistory(0)
		h.Add(1, []Range{Point([]byte("\x01applied"))})
		h.RecordPending(logentry.NewTicket(1, 5), []Range{Point([]byte("\x01pending"))})
		if h.appliedHeapBytes == 0 || h.pendingHeapBytes == 0 {
			t.Fatalf("heap totals = (%d, %d), want both non-zero", h.appliedHeapBytes, h.pendingHeapBytes)
		}
		return h
	}

	h := build()
	h.ResetWatchFloor(2)
	if err := h.CheckInvariants(); err != nil {
		t.Fatalf("after ResetWatchFloor: %v", err)
	}
	want := int64(cap(h.pending)) * pendingSegmentBytes
	for i := range h.pending {
		want += h.pending[i].heapBytes()
	}
	if got := h.Memory(); want == 0 || got != want {
		t.Fatalf("Memory after ResetWatchFloor = %d, want %d (non-zero)", got, want)
	}

	h = build()
	h.ResetFloor(2)
	if err := h.CheckInvariants(); err != nil {
		t.Fatalf("after ResetFloor: %v", err)
	}
	if got := h.Memory(); got != 0 {
		t.Fatalf("Memory after ResetFloor = %d, want 0", got)
	}
}

func TestCommitHistoryPointSpillReplacesPointBytes(t *testing.T) {
	h := NewCommitHistory(0)
	k := Point([]byte("\x01abc"))
	h.Add(1, []Range{k})
	// The LSN delta does not fit the point index, so k moves into the spans.
	h.Add(1+1<<33, []Range{k})
	if got, want := h.Size(), int64(len(k.Lower)); got != want {
		t.Fatalf("Size after spill = %d, want %d", got, want)
	}
	if err := h.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestCommitHistoryCheckInvariantsRecountsStoredKeys(t *testing.T) {
	h := NewCommitHistory(0)
	h.Add(1, []Range{Point([]byte("\x01point")), {Lower: []byte("\x01m"), Upper: []byte("\x01p")}})
	if err := h.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
	// Drift every counter together, so only a count of the stored keys differs.
	h.segments[0].conflict.keyBytes++
	h.segments[0].keyBytes++
	h.appliedKeyBytes++
	if err := h.CheckInvariants(); err == nil {
		t.Fatal("CheckInvariants accepted a keyBytes counter that differs from the stored keys")
	}
}
