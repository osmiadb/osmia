package adjudicator

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

// A set of ranges holds the key of a point, the keys of a range up to its
// end, and every key after the start of a range with no end. A range with no
// key overlaps nothing. Both ways of the search, from the smaller set, give
// the same answers.
func TestASetOfRangesHoldsTheKeysOfEachRange(t *testing.T) {
	set := newRangeSet([]Range{
		{Lower: []byte("\x01c"), Upper: []byte("\x01f")},
		Point([]byte("\x01a")),
		{Lower: []byte("\x01d"), Upper: []byte("\x01e")},
		{Lower: []byte("\x01x")},
		{Lower: []byte("\x01m"), Upper: []byte("\x01m")},
	})
	if n := len(set.ranges); n != 4 {
		t.Fatalf("the set has %d ranges, want 4 without the empty one", n)
	}
	for key, want := range map[string]bool{
		"\x01":      false,
		"\x01a":     true,
		"\x01a\x00": false,
		"\x01b":     false,
		"\x01c":     true,
		"\x01e":     true,
		"\x01ez":    true,
		"\x01f":     false,
		"\x01m":     false,
		"\x01w":     false,
		"\x01x":     true,
		"\x02":      true,
	} {
		one := newRangeSet([]Range{Point([]byte(key))})
		if got := set.overlaps(one); got != want {
			t.Errorf("the set overlaps the point %q: %t, want %t", key, got, want)
		}
		// More points than ranges search the points for each range.
		many := []Range{Point([]byte(key))}
		for _, more := range []string{"\xff1", "\xff2", "\xff3", "\xff4", "\xff5"} {
			many = append(many, Point([]byte(key+more)))
		}
		wantMany := false
		for _, p := range many {
			for _, r := range set.ranges {
				wantMany = wantMany || overlap(p, r)
			}
		}
		if got := set.overlaps(newRangeSet(many)); got != wantMany || (want && !got) {
			t.Errorf("the set overlaps the points after %q: %t, want %t", key, got, wantMany)
		}
	}
	span := newRangeSet([]Range{{Lower: []byte("\x01b"), Upper: []byte("\x01c")}})
	if !set.overlaps(newRangeSet([]Range{{Lower: []byte("\x01b"), Upper: []byte("\x01d")}})) || set.overlaps(span) {
		t.Error("a range that holds the start of a range of the set must overlap it, and a range between two ranges of the set must not")
	}
}

// historyMetrics records the last size of the history.
type historyMetrics struct{ size int64 }

func (m *historyMetrics) TxHistorySize(bytes int64)                    { m.size = bytes }
func (m *historyMetrics) ConsumerCounted(ids.ObjectID, ConsumerCounts) {}
func (m *historyMetrics) StreamEmitted(ids.ObjectID, uint64)           {}
func (m *historyMetrics) ScheduleSkipped(ids.ObjectID, ScheduleSkips)  {}
func (m *historyMetrics) OutboxDelivered(uint64)                       {}
func (m *historyMetrics) OutboxDiscarded(string, uint64)               {}

// The history keeps its size within its budget: after each entry, it drops
// the oldest entries while the size is over the budget, and reports the size
// to its metric. A snapshot before an entry that the budget dropped aborts
// with HistoryLimit, also when no kept entry wrote into its reads. A
// snapshot at the dropped entry does not.
func addSingleHistory(h *history, maxBytes int64, lsn logentry.LSN, writes []commitrequest.Range) {
	h.addNoEvict(0, lsn, writes, nil)
	for h.size > maxBytes && h.count > 0 {
		evLSN := h.evictOneLive()
		if evLSN == 0 {
			break
		}
		h.limited = evLSN
	}
	h.maybeCompact()
}

func checkSingleHistory(h *history, snapshot logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool) {
	if len(reads) == 0 {
		return 0, 0, false
	}
	if snapshot < h.floor {
		return commitrequest.BeforeFloor, 0, true
	}
	if snapshot < h.limited {
		return commitrequest.HistoryLimit, 0, true
	}
	for i, r := range reads {
		if h.overlapsAfter(r, snapshot) {
			return commitrequest.Conflict, i, true
		}
	}
	return 0, 0, false
}

func TestTheHistoryKeepsItsSizeWithinItsBudget(t *testing.T) {
	m := &historyMetrics{}
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, Metrics: m})
	a.hist.setMax(10)
	reads := points("\x01z")
	type state struct {
		size    int64
		limited logentry.LSN
		entries int
	}
	check := func(what string, want state) {
		t.Helper()
		if got := (state{a.hist.Size(), a.hist.conflict.limited, a.hist.pending.count}); got != want || m.size != want.size {
			t.Errorf("after %s: %+v and the metric %d, want %+v", what, got, m.size, want)
		}
	}
	commit(t, a, write(0, "\x01a", "\x01b"))
	check("4 bytes", state{size: 4, entries: 1})
	commit(t, a, write(1, "\x01cdefg"))
	check("10 bytes, at the budget", state{size: 10, entries: 2})
	if ans := commit(t, a, Request{Snapshot: 0, Reads: reads}); ans.Kind != Committed {
		t.Errorf("a snapshot before every entry at the budget got %+v, want Committed", ans)
	}
	commit(t, a, write(2, "\x01g"))
	check("12 bytes, over the budget", state{size: 8, limited: 1, entries: 2})
	if ans := commit(t, a, Request{Snapshot: 0, Reads: reads}); ans.Kind != Aborted || ans.Reason != HistoryLimit || ans.LSN != 3 {
		t.Errorf("a snapshot before the entry that the budget dropped got %+v, want HistoryLimit that reads from LSN 3", ans)
	}
	if ans := commit(t, a, Request{Snapshot: 1, Reads: reads}); ans.Kind != Committed {
		t.Errorf("a snapshot at the entry that the budget dropped got %+v, want Committed", ans)
	}
	commit(t, a, write(3, "\x01hijklmnopq"))
	check("an entry of 11 bytes", state{size: 0, limited: 4, entries: 0})
	if ans := commit(t, a, Request{Snapshot: 3, Reads: reads}); ans.Kind != Aborted || ans.Reason != HistoryLimit {
		t.Errorf("a snapshot before the entry over the budget by itself got %+v, want HistoryLimit", ans)
	}
}

// A request that reads nothing commits at any snapshot: before the floor of
// the history, and before an entry that the budget dropped. No entry after
// its snapshot can write into its reads. A request at the same snapshot
// that reads a key aborts.
func TestARequestThatReadsNothingCommitsBeforeTheFloorAndTheLimit(t *testing.T) {
	const floor = 5
	j := newJournal(floor)
	a := Start(Config{Journal: j, Clock: fixedClock{}, Floor: floor})
	a.hist.setMax(4)
	commit(t, a, write(floor, "\x01abc"))
	commit(t, a, write(floor+1, "\x01d"))
	if a.hist.conflict.limited != floor+1 {
		t.Fatalf("the history dropped the entries before %d, want %d", a.hist.conflict.limited, floor+1)
	}
	for _, c := range []struct {
		snapshot logentry.LSN
		reason   commitrequest.Reason
	}{{floor - 3, BeforeFloor}, {floor, HistoryLimit}} {
		req := Request{Snapshot: c.snapshot, Writes: points("\x01e"), Mutations: puts("\x01e"), BaseCatalogVersion: ids.CatalogVersion(j.last)}
		if ans := commit(t, a, req); ans.Kind != Committed || ans.LSN == 0 {
			t.Errorf("a request at the snapshot %d that reads nothing got %+v, want an entry", c.snapshot, ans)
		}
		req.Reads = points("\x01z")
		if ans := commit(t, a, req); ans.Kind != Aborted || ans.Reason != c.reason {
			t.Errorf("a request at the snapshot %d that reads a key got %+v, want the reason %d", c.snapshot, ans, c.reason)
		}
	}
}

// verifyTreeInvariants checks all B-Tree ordering, occupancy, uniform leaf
// depth, and summary metadata invariants of tr.
func verifyTreeInvariants(t *testing.T, tr *intervalTree) {
	t.Helper()
	if tr.root == nil {
		if tr.count != 0 {
			t.Fatalf("empty tree has count %d, want 0", tr.count)
		}
		return
	}
	leafDepth := -1
	var total int
	var checkNode func(n *intervalNode, depth int, isRoot bool, minBound *keyRange, maxBound *keyRange) (minL, maxL, maxE []byte, hasInf bool, maxLSN logentry.LSN)
	checkNode = func(n *intervalNode, depth int, isRoot bool, minBound *keyRange, maxBound *keyRange) (minL, maxL, maxE []byte, hasInf bool, maxLSN logentry.LSN) {
		if len(n.items) == 0 {
			t.Fatalf("node at depth %d has 0 items", depth)
		}
		if len(n.items) > treeMaxItems {
			t.Fatalf("node at depth %d has %d items, want <= %d", depth, len(n.items), treeMaxItems)
		}
		if !isRoot && len(n.items) < treeMinItems {
			t.Fatalf("non-root node at depth %d has %d items, want >= %d", depth, len(n.items), treeMinItems)
		}
		isLeaf := len(n.children) == 0
		if isLeaf {
			if leafDepth == -1 {
				leafDepth = depth
			} else if depth != leafDepth {
				t.Fatalf("leaf at depth %d, want uniform depth %d", depth, leafDepth)
			}
		} else if len(n.children) != len(n.items)+1 {
			t.Fatalf("internal node has %d children for %d items", len(n.children), len(n.items))
		}

		total += len(n.items)
		for i, it := range n.items {
			if empty(it.rng) {
				t.Fatalf("tree holds empty range %+v", it.rng)
			}
			if i > 0 && compareRange(n.items[i-1].rng, it.rng) >= 0 {
				t.Fatalf("node items not strictly ordered at %d: %+v >= %+v", i, n.items[i-1].rng, it.rng)
			}
			if minBound != nil && compareRange(it.rng, *minBound) <= 0 {
				t.Fatalf("item %+v violates lower bound %+v", it.rng, *minBound)
			}
			if maxBound != nil && compareRange(it.rng, *maxBound) >= 0 {
				t.Fatalf("item %+v violates upper bound %+v", it.rng, *maxBound)
			}
			if it.lsn > maxLSN {
				maxLSN = it.lsn
			}
			if it.rng.Upper == nil {
				hasInf = true
				maxE = nil
			} else if !hasInf && (maxE == nil || bytes.Compare(it.rng.Upper, maxE) > 0) {
				maxE = it.rng.Upper
			}
		}
		if isLeaf {
			minL = n.items[0].rng.Lower
			maxL = n.items[len(n.items)-1].rng.Lower
		} else {
			for i, ch := range n.children {
				lo := minBound
				if i > 0 {
					lo = &n.items[i-1].rng
				}
				hi := maxBound
				if i < len(n.items) {
					hi = &n.items[i].rng
				}
				cMinL, cMaxL, cMaxE, cHasInf, cMaxLSN := checkNode(ch, depth+1, false, lo, hi)
				if i == 0 {
					minL = cMinL
				}
				if i == len(n.children)-1 {
					maxL = cMaxL
				}
				if cMaxLSN > maxLSN {
					maxLSN = cMaxLSN
				}
				if cHasInf {
					hasInf = true
					maxE = nil
				} else if !hasInf && (maxE == nil || bytes.Compare(cMaxE, maxE) > 0) {
					maxE = cMaxE
				}
			}
		}

		if !bytes.Equal(n.minLower, minL) {
			t.Fatalf("node minLower=%q, want %q", n.minLower, minL)
		}
		if !bytes.Equal(n.maxLower, maxL) {
			t.Fatalf("node maxLower=%q, want %q", n.maxLower, maxL)
		}
		if n.hasInf != hasInf {
			t.Fatalf("node hasInf=%t, want %t", n.hasInf, hasInf)
		}
		if !hasInf && !bytes.Equal(n.maxEnd, maxE) {
			t.Fatalf("node maxEnd=%q, want %q", n.maxEnd, maxE)
		}
		if n.maxLSN != maxLSN {
			t.Fatalf("node maxLSN=%d, want %d", n.maxLSN, maxLSN)
		}
		return minL, maxL, maxE, hasInf, maxLSN
	}
	checkNode(tr.root, 0, true, nil, nil)
	if total != tr.count {
		t.Fatalf("tree count=%d, actual items=%d", tr.count, total)
	}
}

// TestIntervalTreeSplitRebalanceMergeAndInvariants exercises multi-level B-Tree
// splits, hot-key LSN updates, stale-LSN delete guards, borrows, merges, and
// root collapse down to an empty tree, checking all invariants and query
// results against a linear oracle.
func TestIntervalTreeSplitRebalanceMergeAndInvariants(t *testing.T) {
	rng := rand.New(rand.NewPCG(761, 42))
	var tr intervalTree
	type entry struct {
		r   Range
		lsn logentry.LSN
	}
	oracle := map[string]entry{}
	keyOf := func(r Range) string {
		if r.Upper == nil {
			return fmt.Sprintf("%q|INF", r.Lower)
		}
		return fmt.Sprintf("%q|%q", r.Lower, r.Upper)
	}
	oracleOverlaps := func(q Range, snap logentry.LSN) bool {
		for _, e := range oracle {
			if e.lsn > snap && overlap(e.r, q) {
				return true
			}
		}
		return false
	}

	const nKeys = 2600
	var all []Range
	for i := range nKeys {
		k := fmt.Appendf(nil, "k%05d", i)
		var r Range
		switch i % 10 {
		case 0:
			r = Range{Lower: k, Upper: fmt.Appendf(nil, "k%05d", i+5)}
		case 1:
			if i%500 == 1 {
				r = Range{Lower: k}
			} else {
				r = Point(k)
			}
		default:
			r = Point(k)
		}
		all = append(all, r)
	}
	// Include empty-Lower bounded and unbounded ranges.
	all = append(all, Point(nil), Range{Lower: nil, Upper: []byte("k00010")}, Range{Lower: nil})

	// Insert in pseudo-random order to trigger splits across multiple levels.
	perm := rng.Perm(len(all))
	var lsn logentry.LSN
	for _, idx := range perm {
		lsn++
		r := all[idx]
		tr.upsert(keyRangeOf(r), lsn)
		oracle[keyOf(r)] = entry{r: r, lsn: lsn}
	}
	verifyTreeInvariants(t, &tr)
	if tr.count != len(oracle) {
		t.Fatalf("tree count=%d, want %d", tr.count, len(oracle))
	}

	// Overwrite a subset of keys with higher LSNs (including internal-node items)
	// and verify stale-LSN deletes leave them untouched.
	for i := range 300 {
		r := all[i*7%len(all)]
		oldLSN := oracle[keyOf(r)].lsn
		lsn++
		tr.upsert(keyRangeOf(r), lsn)
		oracle[keyOf(r)] = entry{r: r, lsn: lsn}
		if tr.deleteIfLSN(keyRangeOf(r), oldLSN) {
			t.Fatalf("deleteIfLSN removed %+v with stale LSN %d when live LSN is %d", r, oldLSN, lsn)
		}
	}
	verifyTreeInvariants(t, &tr)

	// Cross-check random queries across snapshots against the oracle.
	checkQueries := func() {
		t.Helper()
		for range 80 {
			snap := logentry.LSN(rng.IntN(int(lsn) + 2))
			lo := fmt.Appendf(nil, "k%05d", rng.IntN(nKeys+10))
			var q Range
			switch rng.IntN(4) {
			case 0:
				q = Point(lo)
			case 1:
				q = Range{Lower: lo, Upper: fmt.Appendf(nil, "k%05d", rng.IntN(nKeys+10))}
			case 2:
				q = Range{Lower: lo}
			case 3:
				q = Range{Lower: nil, Upper: lo}
			}
			if empty(keyRangeOf(q)) {
				continue
			}
			got := tr.overlapsAfter(keyRangeOf(q), snap)
			want := oracleOverlaps(q, snap)
			if got != want {
				t.Fatalf("overlapsAfter(%+v, %d) = %t, want %t", q, snap, got, want)
			}
		}
	}
	checkQueries()

	// Delete every item in a fresh pseudo-random order to exercise borrows,
	// merges, internal-node deletions, and root collapse.
	delPerm := rng.Perm(len(all))
	for step, idx := range delPerm {
		r := all[idx]
		e := oracle[keyOf(r)]
		if !tr.deleteIfLSN(keyRangeOf(r), e.lsn) {
			t.Fatalf("step %d: deleteIfLSN failed for live item %+v at LSN %d", step, r, e.lsn)
		}
		delete(oracle, keyOf(r))
		// Second delete of the same item must be a no-op.
		if tr.deleteIfLSN(keyRangeOf(r), e.lsn) {
			t.Fatalf("step %d: second deleteIfLSN succeeded for %+v", step, r)
		}
		if step%250 == 0 {
			verifyTreeInvariants(t, &tr)
			checkQueries()
		}
	}
	verifyTreeInvariants(t, &tr)
	if tr.root != nil || tr.count != 0 {
		t.Fatalf("after deleting all items: root=%v count=%d, want nil and 0", tr.root, tr.count)
	}
}

// TestHistoryHotKeyOverwriteAndFIFOEvictionGuard verifies that deduplicating
// hot keys by max live LSN counts each range once, in the last entry that
// wrote it, preserves live conflicts when an older commit is evicted from the
// FIFO queue, removes the key only when the latest owner is evicted, handles
// duplicate ranges inside one commit, and respects exact half-open boundary
// adjacency.
func TestHistoryHotKeyOverwriteAndFIFOEvictionGuard(t *testing.T) {
	var h history
	const maxBytes = 20

	hotPoint := Point([]byte("hot"))
	hotSpan := Range{Lower: []byte("aa"), Upper: []byte("cc")}

	// Commit 1 writes hotPoint (3B) + hotSpan (4B) + pad01 (5B) = 12B.
	addSingleHistory(&h, maxBytes, 1, []Range{hotPoint, hotSpan, Point([]byte("pad01"))})
	// Commit 2 overwrites hotPoint and hotSpan: commit 1 keeps pad01 (5B),
	// and commit 2 counts 7B, so the total stays 12B.
	addSingleHistory(&h, maxBytes, 2, []Range{hotPoint, hotSpan})
	if h.size != 12 || h.limited != 0 || h.count-h.dead != 2 {
		t.Fatalf("after commit 2: size=%d limited=%d live=%d, want 12, 0, 2", h.size, h.limited, h.count-h.dead)
	}
	// Commit 3 writes pad02 (5B): 17B <= 20B.
	addSingleHistory(&h, maxBytes, 3, []Range{Point([]byte("pad02"))})
	// Commit 4 has duplicate identical ranges in the same commit, which
	// count once: 5B. 22B > 20B evicts commit 1 (5B), leaving 17B. Commit 2
	// still owns hotPoint & hotSpan.
	dupKey := Point([]byte("dup01"))
	addSingleHistory(&h, maxBytes, 4, []Range{dupKey, dupKey})
	if h.size != 17 || h.limited != 1 || h.count-h.dead != 3 {
		t.Fatalf("after commit 4: size=%d limited=%d live=%d, want 17, 1, 3", h.size, h.limited, h.count-h.dead)
	}
	verifyTreeInvariants(t, &h.points)
	verifyTreeInvariants(t, &h.spans)

	// Snapshot 1 is at limited (not before), and must still conflict with commit 2.
	if reason, read, ok := checkSingleHistory(&h, 1, []Range{Point([]byte("zzz")), hotPoint}); !ok || reason != Conflict || read != 1 {
		t.Fatalf("check(1, hotPoint) = (%d, %d, %t), want (Conflict, 1, true)", reason, read, ok)
	}
	if reason, read, ok := checkSingleHistory(&h, 1, []Range{Range{Lower: []byte("bb"), Upper: []byte("dd")}}); !ok || reason != Conflict || read != 0 {
		t.Fatalf("check(1, overlapping hotSpan) = (%d, %d, %t), want (Conflict, 0, true)", reason, read, ok)
	}
	// Exact boundary adjacency: [cc, dd) does not overlap [aa, cc), and
	// [hot\x00, pad02) sits strictly between Point("hot") and Point("pad02").
	if reason, _, ok := checkSingleHistory(&h, 1, []Range{
		{Lower: []byte("cc"), Upper: []byte("dd")},
		{Lower: []byte("hot\x00"), Upper: []byte("pad02")},
		{Lower: []byte("00"), Upper: []byte("aa")},
		{Lower: []byte("a"), Upper: []byte("a")},
	}); ok {
		t.Fatalf("adjacent non-overlapping reads got abort reason=%d, want no conflict", reason)
	}
	// Snapshot 2 sees no conflict on hotPoint or hotSpan.
	if reason, _, ok := checkSingleHistory(&h, 2, []Range{hotPoint, hotSpan}); ok {
		t.Fatalf("check(2, hotPoint+hotSpan) got abort reason=%d, want no conflict", reason)
	}

	// Commit 5 is 20B: 37B evicts commits 2, 3, and 4, leaving 20B.
	addSingleHistory(&h, maxBytes, 5, []Range{Point([]byte("12345678901234567890"))})
	if h.size != 20 || h.limited != 4 || h.points.count != 1 || h.spans.count != 0 {
		t.Fatalf("after commit 5: size=%d limited=%d points=%d spans=%d, want 20, 4, 1, 0",
			h.size, h.limited, h.points.count, h.spans.count)
	}
	if h.overlapsAfter(hotPoint, 1) || h.overlapsAfter(hotSpan, 1) {
		t.Fatal("evicted hotPoint/hotSpan still reported overlap")
	}
	// Snapshot 3 is now before limited (4) -> HistoryLimit.
	if reason, _, ok := checkSingleHistory(&h, 3, []Range{hotPoint}); !ok || reason != HistoryLimit {
		t.Fatalf("check(3) after evicting commit 4 got (%d, %t), want (HistoryLimit, true)", reason, ok)
	}
	verifyTreeInvariants(t, &h.points)
	verifyTreeInvariants(t, &h.spans)
}

// TestUpdatesOfOneKeyKeepTheHistoryAtTheBytesOfTheKey writes one key in
// 100,000 entries. The history counts the key once, keeps a bounded queue
// and a bounded memory, drops no entry at its budget, and still finds the
// conflict of a read at each snapshot before the last entry, and none at the
// last one. The reservation of the memory of the node never makes it drop an
// entry: a budget whose reservation takes every pool changes nothing.
func TestUpdatesOfOneKeyKeepTheHistoryAtTheBytesOfTheKey(t *testing.T) {
	m := &historyMetrics{}
	j := newJournal(0)
	budget := memlimit.NewBudget(64 << 20)
	pressure := budget.Reservation()
	pressure.Add(1 << 40)
	a := Start(Config{Journal: j, Clock: fixedClock{}, Metrics: m, Memory: budget})
	key := Point([]byte("the-hot-key"))
	const n = 100_000
	var queue, memory int64
	for i := range n {
		req := Request{Snapshot: logentry.LSN(i), Reads: []Range{key}, Writes: []Range{key}, Mutations: puts("v")}
		if ans := commit(t, a, req); ans.Kind != Committed {
			t.Fatalf("commit %d: %+v, want Committed", i, ans)
		}
		queue = max(queue, int64(len(a.hist.pending.entries)))
		memory = max(memory, a.hist.memoryLocked())
	}
	if a.hist.Size() != int64(len("the-hot-key")) || m.size != a.hist.Size() || a.hist.conflict.limited != 0 {
		t.Fatalf("history size=%d metric=%d limited=%d, want %d, %d, 0", a.hist.Size(), m.size, a.hist.conflict.limited, len("the-hot-key"), len("the-hot-key"))
	}
	if queue > 4*minCompact || memory > 4096 {
		t.Fatalf("the queue reached %d entries and the memory %d bytes, want at most %d and 4096", queue, memory, 4*minCompact)
	}
	pressure.Close()
	if got := budget.Reserved(); got != a.hist.memoryLocked() {
		t.Fatalf("the reservation holds %d bytes, want the memory of the history %d", got, a.hist.memoryLocked())
	}
	for snap := range logentry.LSN(n) {
		if reason, _, ok := a.hist.CheckConflict(a.floor, snap, []Range{key}); !ok || reason != Conflict {
			t.Fatalf("check(%d) = (%d, %t), want a conflict", snap, reason, ok)
		}
	}
	if reason, _, ok := a.hist.CheckConflict(a.floor, n, []Range{key}); ok {
		t.Fatalf("check(%d) aborted with %d, want no conflict", n, reason)
	}
}

// TestHistoryBudget128MiBEvictionCycle exercises the default 128 MiB budget
// through a full eviction cycle, verifying byte accounting, the metric gauge,
// and tree invariants.
func TestHistoryBudget128MiBEvictionCycle(t *testing.T) {
	m := &historyMetrics{}
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, Metrics: m})
	if a.hist.max != maxHistoryBytes {
		t.Fatalf("default history max=%d, want %d", a.hist.max, maxHistoryBytes)
	}

	// Each commit writes 256 point keys of 4 KiB each = 1 MiB.
	const keySize = 4096
	const keysPerCommit = 256
	const commitBytes = keySize * keysPerCommit // 1 MiB
	padding := bytes.Repeat([]byte("x"), keySize-12)

	makeBatch := func(batch int) []Range {
		rs := make([]Range, keysPerCommit)
		for i := range keysPerCommit {
			k := make([]byte, 0, keySize)
			k = fmt.Appendf(k, "%06d:%05d", batch, i)
			k = append(k, padding...)
			rs[i] = Point(k)
		}
		return rs
	}

	var firstKey Range
	for batch := 1; batch <= 135; batch++ {
		ws := makeBatch(batch)
		if batch == 1 {
			firstKey = ws[0]
		}
		ans := commit(t, a, Request{
			Snapshot:           j.last,
			Writes:             ws,
			Mutations:          puts("w"),
			BaseCatalogVersion: ids.CatalogVersion(j.last),
		})
		if ans.Kind != Committed {
			t.Fatalf("batch %d got %+v, want Committed", batch, ans)
		}
		wantSize := int64(min(batch, 128)) * commitBytes
		wantLimited := logentry.LSN(max(0, batch-128))
		if a.hist.Size() != wantSize || m.size != wantSize || a.hist.conflict.limited != wantLimited {
			t.Fatalf("batch %d: size=%d metric=%d limited=%d, want %d, %d, %d",
				batch, a.hist.Size(), m.size, a.hist.conflict.limited, wantSize, wantSize, wantLimited)
		}
	}
	verifyTreeInvariants(t, &a.hist.pending.points)
	verifyTreeInvariants(t, &a.hist.pending.spans)

	if ans := commit(t, a, Request{Snapshot: 6, Reads: []Range{firstKey}}); ans.Kind != Aborted || ans.Reason != HistoryLimit {
		t.Fatalf("snapshot before evicted LSN 7 got %+v, want HistoryLimit", ans)
	}
	if ans := commit(t, a, Request{Snapshot: 7, Reads: []Range{firstKey}}); ans.Kind != Committed {
		t.Fatalf("snapshot at evicted LSN 7 reading evicted key got %+v, want Committed", ans)
	}
}

// TestHistoryValidationZeroAllocs verifies that validating read ranges against
// history allocates zero objects on the heap.
func TestHistoryValidationZeroAllocs(t *testing.T) {
	var h history
	for i := 1; i <= 2000; i++ {
		k := fmt.Appendf(nil, "p/%06d", i)
		addSingleHistory(&h, maxHistoryBytes, logentry.LSN(i), []Range{Point(k)})
	}
	for i := 1; i <= 200; i++ {
		lo := fmt.Appendf(nil, "s/%06d", i*2)
		hi := fmt.Appendf(nil, "s/%06d", i*2+1)
		addSingleHistory(&h, maxHistoryBytes, logentry.LSN(2000+i), []Range{{Lower: lo, Upper: hi}})
	}
	addSingleHistory(&h, maxHistoryBytes, 2201, []Range{{Lower: []byte("u/900000")}})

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
		if got := h.overlapsAfter(tc.reads[0], tc.snap); got != tc.want {
			t.Fatalf("%s: overlapsAfter = %t, want %t", tc.name, got, tc.want)
		}
		allocs := testing.AllocsPerRun(100, func() {
			_ = h.overlapsAfter(tc.reads[0], tc.snap)
		})
		if allocs != 0 {
			t.Errorf("%s: overlapsAfter allocated %v objects, want 0", tc.name, allocs)
		}
		checkAllocs := testing.AllocsPerRun(100, func() {
			_, _, _ = checkSingleHistory(&h, tc.snap, tc.reads)
		})
		if checkAllocs != 0 {
			t.Errorf("%s: history.check allocated %v objects, want 0", tc.name, checkAllocs)
		}
	}

	// Verify Adjudicator.Commit also performs zero allocations on the validation
	// path for read-only commits and conflict aborts.
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}})
	for i := 1; i <= 200; i++ {
		k := fmt.Appendf(nil, "p/%06d", i)
		commit(t, a, Request{Snapshot: j.last, Writes: []Range{Point(k)}, Mutations: puts("w"), BaseCatalogVersion: ids.CatalogVersion(j.last)})
	}
	ctx := t.Context()
	missReq := Request{Snapshot: 0, Reads: []Range{Point([]byte("p/000100x"))}}
	hitReq := Request{Snapshot: 0, Reads: []Range{Point([]byte("p/000100x")), Point([]byte("p/000100"))}}
	if ans, err := a.Commit(ctx, missReq); err != nil || ans.Kind != Committed {
		t.Fatalf("missReq got (%+v, %v), want Committed", ans, err)
	}
	if ans, err := a.Commit(ctx, hitReq); err != nil || ans.Kind != Aborted || ans.Reason != Conflict || ans.Read != 1 {
		t.Fatalf("hitReq got (%+v, %v), want Conflict on read 1", ans, err)
	}
	if allocs := testing.AllocsPerRun(100, func() { _, _ = a.Commit(ctx, missReq) }); allocs != 0 {
		t.Errorf("Adjudicator.Commit(read-only miss) allocated %v objects, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() { _, _ = a.Commit(ctx, hitReq) }); allocs != 0 {
		t.Errorf("Adjudicator.Commit(conflict abort) allocated %v objects, want 0", allocs)
	}
}

// TestHistoryPruningScalesSublinearlyWith10xEntries verifies deterministically
// that scaling CommitHistory by 10x (10,000 vs 100,000 entries) does not scale
// node visits proportionally during validation, exercising interval pruning,
// points/spans separation, maxLSN pruning, and O(1) guaranteed-overlap return.
func TestHistoryPruningScalesSublinearlyWith10xEntries(t *testing.T) {
	buildHistory := func(n int) *history {
		h := &history{}
		// Commit 1 writes a wide DeleteRange across the table prefix at LSN 1
		// so that points/spans separation is tested whenever snapshot >= 1.
		addSingleHistory(h, maxHistoryBytes, 1, []Range{{Lower: []byte("t1/"), Upper: []byte("t1/\xff")}})
		for i := range n {
			k := fmt.Appendf(nil, "t1/k%07d", i*2)
			addSingleHistory(h, maxHistoryBytes, logentry.LSN(i+2), []Range{Point(k)})
		}
		// Add a few newer writes in a disjoint table prefix.
		for i := range 5 {
			k := fmt.Appendf(nil, "t2/k%07d", i)
			addSingleHistory(h, maxHistoryBytes, logentry.LSN(n+2+i), []Range{Point(k)})
		}
		return h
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
