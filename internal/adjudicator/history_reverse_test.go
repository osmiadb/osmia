package adjudicator

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// reverseTenantType is the tenant type of the keys of the tests of reverse
// reads.
const reverseTenantType = 5

// reversePrefixOf returns the reverse prefix of the index indexID of the
// table tableID and the tenant kt.
func reversePrefixOf(t *testing.T, tableID, indexID uint64, kt keyspace.Tenant) []byte {
	t.Helper()
	p, err := tablekey.BitmapReversePrefix(ids.ObjectID(tableID), ids.IndexID(indexID), kt)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// reverseKey returns the reverse key of the row rowID under prefix.
func reverseKey(prefix []byte, rowID uint64) []byte {
	return tablekey.BitmapReverseRowSpan(prefix, ids.RowID(rowID), ids.RowID(rowID)).Start
}

// reverseRead returns the reverse read of the rows ids under prefix.
func reverseRead(prefix []byte, ids ...uint64) Range {
	rows := bitmap.NewRoaring()
	for _, id := range ids {
		rows.Add(id)
	}
	return commitrequest.ReverseRead(prefix, rows)
}

// holdsKey reports whether the range r holds key.
func holdsKey(r Range, key []byte) bool {
	return bytes.Compare(key, r.Lower) >= 0 && (r.Upper == nil || bytes.Compare(key, r.Upper) < 0)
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

	h := &history{}
	var log []modelEntry
	for lsn := logentry.LSN(1); lsn <= 300; lsn++ {
		writes := make([]Range, 1+rng.IntN(2))
		for i := range writes {
			writes[i] = writeOf()
		}
		addSingleHistory(h, maxHistoryBytes, lsn, writes)
		log = append(log, modelEntry{lsn: lsn, writes: writes})
	}
	var conflicts, clean, inSpanOnly, rangeInSpanOnly int
	for range 3000 {
		prefix := prefixes[rng.IntN(len(prefixes))]
		ids := make([]uint64, 1+rng.IntN(5))
		for i := range ids {
			ids[i] = pick()
		}
		read := reverseRead(prefix, ids...)
		snapshot := logentry.LSN(len(log) - rng.IntN(12))
		want, spanned, ranged := false, false, false
		for _, e := range log {
			if e.lsn <= snapshot {
				continue
			}
			for _, w := range e.writes {
				in := overlap(w, Range{Lower: read.Lower, Upper: read.Upper})
				spanned = spanned || in
				ranged = ranged || in && !point(keyRangeOf(w))
				for _, id := range ids {
					want = want || holdsKey(w, reverseKey(prefix, id))
				}
			}
		}
		got, _ := h.overlapsAfterWithVisits(read, snapshot)
		if got != want {
			t.Fatalf("the reverse read of the rows %v under %x at the snapshot %d conflicts: %t, want %t", ids, prefix, snapshot, got, want)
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
		h := &history{}
		for i := range n {
			addSingleHistory(h, maxHistoryBytes, logentry.LSN(i+1), []Range{Point(reverseKey(prefix, uint64(i)))})
		}
		for i := range n {
			addSingleHistory(h, maxHistoryBytes, logentry.LSN(n+i+1), []Range{{Lower: reverseKey(prefix, uint64(2*i)), Upper: reverseKey(prefix, uint64(2*i+1))}})
		}
		for i := range n {
			addSingleHistory(h, maxHistoryBytes, logentry.LSN(2*n+i+1), []Range{Point(reverseKey(other, uint64(i))), {Lower: reverseKey(other, uint64(2*i)), Upper: reverseKey(other, uint64(2*i+1))}})
		}
		return h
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

// A request whose reverse read meets an entry that wrote the reverse key of
// one of its rows aborts with the index of that read; one whose rows the
// entry did not write commits. A range delete aborts the reverse reads of
// the rows in it, and not those of the rows around it. The history of the
// SHARED tables checks a reverse read in the same way.
func TestAReverseReadOfARequestConflictsWithTheKeysOfItsRows(t *testing.T) {
	prefix := reversePrefixOf(t, 7, 2, keyspace.NoTenant())
	a := Start(Config{Journal: newJournal(0), Clock: fixedClock{}})
	k5 := string(reverseKey(prefix, 5))
	if ans := commit(t, a, write(0, k5)); ans.Kind != Committed || ans.LSN != 1 {
		t.Fatalf("the write of the reverse key of row 5 got %+v", ans)
	}
	if ans := commit(t, a, Request{Snapshot: 0, Reads: []Range{Point([]byte("x")), reverseRead(prefix, 4, 6)}}); ans.Kind != Committed {
		t.Fatalf("a reverse read of rows 4 and 6 around the written row 5 got %+v, want Committed", ans)
	}
	if ans := commit(t, a, Request{Snapshot: 0, Reads: []Range{Point([]byte("x")), reverseRead(prefix, 5, 9)}}); ans.Kind != Aborted || ans.Reason != Conflict || ans.Read != 1 {
		t.Fatalf("a reverse read of rows 5 and 9 got %+v, want a conflict on the read 1", ans)
	}
	del := Range{Lower: reverseKey(prefix, 100), Upper: reverseKey(prefix, 200)}
	ans := commit(t, a, Request{Snapshot: 1, Writes: []Range{del}, Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: del.Lower, Upper: del.Upper}}, BaseCatalogVersion: 1})
	if ans.Kind != Committed || ans.LSN != 2 {
		t.Fatalf("the range delete got %+v", ans)
	}
	if ans := commit(t, a, Request{Snapshot: 1, Reads: []Range{reverseRead(prefix, 99, 200, 201)}}); ans.Kind != Committed {
		t.Fatalf("a reverse read of the rows around the range delete got %+v, want Committed", ans)
	}
	if ans := commit(t, a, Request{Snapshot: 1, Reads: []Range{reverseRead(prefix, 99, 150, 201)}}); ans.Kind != Aborted || ans.Read != 0 {
		t.Fatalf("a reverse read of a row in the range delete got %+v, want a conflict on the read 0", ans)
	}

	shared := NewCommitHistory(0)
	shared.Add(1, []Range{Point(reverseKey(prefix, 1<<40))})
	reads := []Range{{Lower: []byte{}, Upper: []byte{}}, reverseRead(prefix, 1<<40-1, 1<<40+1), reverseRead(prefix, 7, 1<<40)}
	if reason, idx, aborted := shared.Check(0, reads); !aborted || reason != Conflict || idx != 2 {
		t.Fatalf("the shared reads got (%v, %d, %t), want a conflict on the read 2", reason, idx, aborted)
	}
}

// A reverse read with a source of its own is a read of the reverse keys of
// one prefix: the reverse key of the same row under another prefix does not
// conflict with it, even when the prefixes share their first bytes.
func TestAReverseReadIsOfOnePrefix(t *testing.T) {
	h := &history{}
	near := reversePrefixOf(t, 7, 2, keyspace.ForTenant(reverseTenantType, "a"))
	longer := reversePrefixOf(t, 7, 2, keyspace.ForTenant(reverseTenantType, "ab"))
	for i, p := range [][]byte{near, longer} {
		addSingleHistory(h, maxHistoryBytes, logentry.LSN(i+1), []Range{Point(reverseKey(p, 42))})
	}
	for _, tc := range []struct {
		prefix   []byte
		snapshot logentry.LSN
		want     bool
	}{{near, 0, true}, {near, 1, false}, {longer, 1, true}, {longer, 2, false}} {
		if got := h.overlapsAfter(reverseRead(tc.prefix, 42), tc.snapshot); got != tc.want {
			t.Errorf("the reverse read of row 42 under %s at %d conflicts: %t, want %t", fmt.Sprintf("%x", tc.prefix), tc.snapshot, got, tc.want)
		}
	}
}

// With a match that always holds, the queries of a reverse read on a tree
// answer as the check of a range does: anyOverlapAfter on a tree of ranges,
// and anyPointInRangeAfter on a tree of points.
func TestTheQueriesOfAReverseReadOnATreeAgreeWithTheCheckOfARange(t *testing.T) {
	rng := rand.New(rand.NewPCG(1519, 4))
	key := func() []byte { return fmt.Appendf(nil, "k%04d", rng.IntN(3000)) }
	var spans, points intervalTree
	for lsn := logentry.LSN(1); lsn <= 2000; lsn++ {
		lower := key()
		upper := append(bytes.Clone(lower), "z"...)
		if rng.IntN(20) == 0 {
			upper = nil
		}
		spans.upsert(keyRange{Lower: lower, Upper: upper}, lsn)
		points.upsert(keyRangeOf(Point(key())), lsn)
	}
	always := func(keyRange) bool { return true }
	alwaysKey := func([]byte) bool { return true }
	for range 2000 {
		lower, upper := key(), key()
		if bytes.Compare(lower, upper) >= 0 {
			continue
		}
		q := keyRange{Lower: lower, Upper: upper}
		snapshot := logentry.LSN(rng.IntN(2001))
		if got, want := spans.anyOverlapAfter(q, snapshot, always, nil), spans.overlapsAfter(q, snapshot); got != want {
			t.Fatalf("anyOverlapAfter(%q, %d) = %t, want %t", q, snapshot, got, want)
		}
		if got, want := points.anyPointInRangeAfter(lower, upper, snapshot, alwaysKey, nil), points.overlapsAfter(q, snapshot); got != want {
			t.Fatalf("anyPointInRangeAfter(%q, %q, %d) = %t, want %t", lower, upper, snapshot, got, want)
		}
	}
}
