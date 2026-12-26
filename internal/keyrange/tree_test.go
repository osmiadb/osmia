package keyrange

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

// overlap reports whether a and b share any key.
func overlap(a, b commitrequest.Range) bool {
	if Of(a).Empty() || Of(b).Empty() {
		return false
	}
	return (b.Upper == nil || bytes.Compare(a.Lower, b.Upper) < 0) && (a.Upper == nil || bytes.Compare(b.Lower, a.Upper) < 0)
}

// A set of ranges holds the key of a point, the keys of a range up to its
// end, and every key after the start of a range with no end. A range with no
// key overlaps nothing. Both ways of the search, from the smaller set, give
// the same answers.
func TestASetOfRangesHoldsTheKeysOfEachRange(t *testing.T) {
	set := NewSet([]commitrequest.Range{
		{Lower: []byte("\x01c"), Upper: []byte("\x01f")},
		commitrequest.Point([]byte("\x01a")),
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
		one := NewSet([]commitrequest.Range{commitrequest.Point([]byte(key))})
		if got := set.overlaps(one); got != want {
			t.Errorf("the set overlaps the point %q: %t, want %t", key, got, want)
		}
		// More points than ranges search the points for each range.
		many := []commitrequest.Range{commitrequest.Point([]byte(key))}
		for _, more := range []string{"\xff1", "\xff2", "\xff3", "\xff4", "\xff5"} {
			many = append(many, commitrequest.Point([]byte(key+more)))
		}
		wantMany := false
		for _, p := range many {
			for _, r := range set.ranges {
				wantMany = wantMany || overlap(p, r)
			}
		}
		if got := set.overlaps(NewSet(many)); got != wantMany || (want && !got) {
			t.Errorf("the set overlaps the points after %q: %t, want %t", key, got, wantMany)
		}
	}
	span := NewSet([]commitrequest.Range{{Lower: []byte("\x01b"), Upper: []byte("\x01c")}})
	if !set.overlaps(NewSet([]commitrequest.Range{{Lower: []byte("\x01b"), Upper: []byte("\x01d")}})) || set.overlaps(span) {
		t.Error("a range that holds the start of a range of the set must overlap it, and a range between two ranges of the set must not")
	}
}

// TestIntervalTreeSplitRebalanceMergeAndInvariants exercises multi-level B-Tree
// splits, hot-key LSN updates, stale-LSN delete guards, borrows, merges, and
// root collapse down to an empty tree, checking all invariants and query
// results against a linear oracle.
func TestIntervalTreeSplitRebalanceMergeAndInvariants(t *testing.T) {
	rng := rand.New(rand.NewPCG(761, 42))
	var tr Tree
	type entry struct {
		r   commitrequest.Range
		lsn logentry.LSN
	}
	oracle := map[string]entry{}
	keyOf := func(r commitrequest.Range) string {
		if r.Upper == nil {
			return fmt.Sprintf("%q|INF", r.Lower)
		}
		return fmt.Sprintf("%q|%q", r.Lower, r.Upper)
	}
	oracleOverlaps := func(q commitrequest.Range, snap logentry.LSN) bool {
		for _, e := range oracle {
			if e.lsn > snap && overlap(e.r, q) {
				return true
			}
		}
		return false
	}

	const nKeys = 2600
	var all []commitrequest.Range
	for i := range nKeys {
		k := fmt.Appendf(nil, "k%05d", i)
		var r commitrequest.Range
		switch i % 10 {
		case 0:
			r = commitrequest.Range{Lower: k, Upper: fmt.Appendf(nil, "k%05d", i+5)}
		case 1:
			if i%500 == 1 {
				r = commitrequest.Range{Lower: k}
			} else {
				r = commitrequest.Point(k)
			}
		default:
			r = commitrequest.Point(k)
		}
		all = append(all, r)
	}
	// Include empty-Lower bounded and unbounded ranges.
	all = append(all, commitrequest.Point(nil), commitrequest.Range{Lower: nil, Upper: []byte("k00010")}, commitrequest.Range{Lower: nil})

	// Insert in pseudo-random order to trigger splits across multiple levels.
	perm := rng.Perm(len(all))
	var lsn logentry.LSN
	for _, idx := range perm {
		lsn++
		r := all[idx]
		tr.Upsert(Of(r), lsn)
		oracle[keyOf(r)] = entry{r: r, lsn: lsn}
	}
	if err := tr.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
	if tr.Count() != len(oracle) {
		t.Fatalf("tree count=%d, want %d", tr.Count(), len(oracle))
	}

	// Overwrite a subset of keys with higher LSNs (including internal-node items)
	// and verify stale-LSN deletes leave them untouched.
	for i := range 300 {
		r := all[i*7%len(all)]
		oldLSN := oracle[keyOf(r)].lsn
		lsn++
		tr.Upsert(Of(r), lsn)
		oracle[keyOf(r)] = entry{r: r, lsn: lsn}
		if tr.DeleteIfLSN(Of(r), oldLSN) {
			t.Fatalf("DeleteIfLSN removed %+v with stale LSN %d when live LSN is %d", r, oldLSN, lsn)
		}
	}
	if err := tr.CheckInvariants(); err != nil {
		t.Fatal(err)
	}

	// Cross-check random queries across snapshots against the oracle.
	checkQueries := func() {
		t.Helper()
		for range 80 {
			snap := logentry.LSN(rng.IntN(int(lsn) + 2))
			lo := fmt.Appendf(nil, "k%05d", rng.IntN(nKeys+10))
			var q commitrequest.Range
			switch rng.IntN(4) {
			case 0:
				q = commitrequest.Point(lo)
			case 1:
				q = commitrequest.Range{Lower: lo, Upper: fmt.Appendf(nil, "k%05d", rng.IntN(nKeys+10))}
			case 2:
				q = commitrequest.Range{Lower: lo}
			case 3:
				q = commitrequest.Range{Lower: nil, Upper: lo}
			}
			if Of(q).Empty() {
				continue
			}
			got := tr.OverlapsAfter(Of(q), snap)
			want := oracleOverlaps(q, snap)
			if got != want {
				t.Fatalf("OverlapsAfter(%+v, %d) = %t, want %t", q, snap, got, want)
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
		if !tr.DeleteIfLSN(Of(r), e.lsn) {
			t.Fatalf("step %d: DeleteIfLSN failed for live item %+v at LSN %d", step, r, e.lsn)
		}
		delete(oracle, keyOf(r))
		// Second delete of the same item must be a no-op.
		if tr.DeleteIfLSN(Of(r), e.lsn) {
			t.Fatalf("step %d: second DeleteIfLSN succeeded for %+v", step, r)
		}
		if step%250 == 0 {
			if err := tr.CheckInvariants(); err != nil {
				t.Fatal(err)
			}
			checkQueries()
		}
	}
	if err := tr.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
	if tr.root != nil || tr.Count() != 0 {
		t.Fatalf("after deleting all items: root=%v count=%d, want nil and 0", tr.root, tr.Count())
	}
}

// With a match that always holds, the queries of a reverse read on a tree
// answer as the check of a range does: AnyOverlapAfter on a tree of ranges,
// and AnyPointInRangeAfter on a tree of points.
func TestTheQueriesOfAReverseReadOnATreeAgreeWithTheCheckOfARange(t *testing.T) {
	rng := rand.New(rand.NewPCG(1519, 4))
	key := func() []byte { return fmt.Appendf(nil, "k%04d", rng.IntN(3000)) }
	var spans, points Tree
	for lsn := logentry.LSN(1); lsn <= 2000; lsn++ {
		lower := key()
		upper := append(bytes.Clone(lower), "z"...)
		if rng.IntN(20) == 0 {
			upper = nil
		}
		spans.Upsert(Range{Lower: lower, Upper: upper}, lsn)
		points.Upsert(Of(commitrequest.Point(key())), lsn)
	}
	always := func(Range) bool { return true }
	alwaysKey := func([]byte) bool { return true }
	for range 2000 {
		lower, upper := key(), key()
		if bytes.Compare(lower, upper) >= 0 {
			continue
		}
		q := Range{Lower: lower, Upper: upper}
		snapshot := logentry.LSN(rng.IntN(2001))
		if got, want := spans.AnyOverlapAfter(q, snapshot, always, nil), spans.OverlapsAfter(q, snapshot); got != want {
			t.Fatalf("AnyOverlapAfter(%q, %d) = %t, want %t", q, snapshot, got, want)
		}
		if got, want := points.AnyPointInRangeAfter(lower, upper, snapshot, alwaysKey, nil), points.OverlapsAfter(q, snapshot); got != want {
			t.Fatalf("AnyPointInRangeAfter(%q, %q, %d) = %t, want %t", lower, upper, snapshot, got, want)
		}
	}
}
