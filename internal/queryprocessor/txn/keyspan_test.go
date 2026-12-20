package txn

import (
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A bounded span needs an upper bound: a nil one fails, as it does for
// Written and DeleteRange, which change nothing then. A span with no upper
// bound holds every key from its lower bound on.
func TestABoundedSpanRefusesANilUpperBound(t *testing.T) {
	if _, err := NewBoundedSpan([]byte("a"), nil); err == nil {
		t.Error("NewBoundedSpan with a nil upper bound succeeded")
	}
	s, err := NewBoundedSpan([]byte("a"), []byte("c"))
	if err != nil {
		t.Fatal(err)
	}
	if u, ok := s.Upper(); !ok || string(u) != "c" {
		t.Errorf("the upper bound of [a, c) is %q, %t", u, ok)
	}
	u := NewUnboundedSpan([]byte("b"))
	if _, ok := u.Upper(); ok {
		t.Error("a span with no upper bound has one")
	}
	for _, c := range []struct {
		key        string
		inS, inAll bool
	}{{"", false, false}, {"a", true, false}, {"b", true, true}, {"c", false, true}, {"\xff\xff", false, true}} {
		if got := s.Contains([]byte(c.key)); got != c.inS {
			t.Errorf("[a, c) holds %q: %t", c.key, got)
		}
		if got := u.Contains([]byte(c.key)); got != c.inAll {
			t.Errorf("[b, ∞) holds %q: %t", c.key, got)
		}
	}
	for _, c := range []struct {
		a, b KeySpan
		want bool
	}{
		{s, u, true},
		{u, NewUnboundedSpan([]byte("z")), true},
		{s, NewUnboundedSpan([]byte("c")), false},
		{u, KeySpan{lower: []byte("a"), upper: opt.Some([]byte("b"))}, false},
		{u, KeySpan{lower: []byte("x"), upper: opt.Some([]byte("x"))}, false},
	} {
		if c.a.Overlaps(c.b) != c.want || c.b.Overlaps(c.a) != c.want {
			t.Errorf("%v overlaps %v: %t, want %t", c.a, c.b, c.a.Overlaps(c.b), c.want)
		}
	}

	tx := New(newSnapshot(1), &counter{}, request(t))
	if err := tx.DeleteRange([]byte("a"), opt.Some([]byte(nil))); err == nil {
		t.Error("DeleteRange with a nil upper bound succeeded")
	}
	if _, err := tx.Written([]byte("a"), opt.Some([]byte(nil)), func([]byte, bool) error { return nil }); err == nil {
		t.Error("Written with a nil upper bound succeeded")
	}
	if !tx.WroteNothing() || tx.acct.Writes() != 0 {
		t.Errorf("a refused delete left writes of %d bytes", tx.acct.Writes())
	}
}

// A delete of the keys from a lower bound on hides each later key of the
// snapshot from the reads of the transaction, and from Written.
func TestADeleteWithNoUpperBoundHidesEveryLaterKey(t *testing.T) {
	tx := New(newSnapshot(1, "\x7fa", "1", "\x7fz", "2", "\x7f\xff", "3"), &counter{}, request(t))
	if err := tx.Put([]byte("\x7fy"), []byte("w")); err != nil {
		t.Fatal(err)
	}
	tx.writes.delRanges(deletion{ranges: []KeySpan{NewUnboundedSpan([]byte("\x7fm"))}})
	over := writesOver{t: tx, state: tx.snaps.PostStep()}
	for key, want := range map[string]bool{"\x7fa": true, "\x7fy": false, "\x7fz": false, "\x7f\xff": false} {
		if _, found, err := over.Get([]byte(key)); err != nil || found != want {
			t.Errorf("Get(%q) after the delete from \\x7fm on: found %t, %v, want %t", key, found, err, want)
		}
	}
	var seen []string
	if err := over.Scan([]byte("\x7f"), nil, func(key, _ []byte) error { seen = append(seen, string(key)); return nil }); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(seen, []string{"\x7fa"}) {
		t.Errorf("Scan after the delete from \\x7fm on: %q, want only \\x7fa", seen)
	}
	ranged, err := tx.Written([]byte("\x7fx"), opt.Some([]byte("\x7fz")), func([]byte, bool) error { return nil })
	if err != nil || !ranged {
		t.Errorf("Written over [\\x7fx, \\x7fz): ranged %t, %v, want true", ranged, err)
	}
	ranged, err = tx.Written([]byte("\x7fa"), opt.Some([]byte("\x7fb")), func([]byte, bool) error { return nil })
	if err != nil || ranged {
		t.Errorf("Written over [\\x7fa, \\x7fb): ranged %t, %v, want false", ranged, err)
	}
}

// Written with no upper bound gives every key from its lower bound on, and
// sees a bounded delete after it.
func TestWrittenWithNoUpperBoundReachesTheLastKey(t *testing.T) {
	tx := New(newSnapshot(1), &counter{}, request(t))
	if err := tx.Put([]byte("b"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Delete([]byte("\xff\xff")); err != nil {
		t.Fatal(err)
	}
	var keys []string
	ranged, err := tx.Written([]byte("a"), opt.None[[]byte](), func(key []byte, _ bool) error { keys = append(keys, string(key)); return nil })
	if err != nil || ranged || !slices.Equal(keys, []string{"b", "\xff\xff"}) {
		t.Errorf("Written from a on: %q, ranged %t, %v", keys, ranged, err)
	}
	deleteRange(t, tx, []byte("x"), []byte("y"))
	ranged, err = tx.Written([]byte("a"), opt.None[[]byte](), func([]byte, bool) error { return nil })
	if err != nil || !ranged {
		t.Errorf("Written from a on after the delete of [x, y): ranged %t, %v, want true", ranged, err)
	}
}

// A delete of a range counts no byte among the writes: a transaction can
// delete a range and still write WritesMax bytes. After the transaction fails
// with TX_TOO_LARGE, DeleteRange fails and records nothing.
func TestADeleteOfARangeCountsNoBytesAndStillHidesKeys(t *testing.T) {
	lower, upper := []byte("\x7fa"), []byte("\x7fb")
	big := []byte("big")

	t.Run("delete then full put", func(t *testing.T) {
		tx := New(newSnapshot(1, "\x7fa1", "v"), &counter{}, request(t))
		deleteRange(t, tx, lower, upper)
		if tx.acct.Writes() != 0 {
			t.Fatalf("Writes() after DeleteRange = %d, want 0", tx.acct.Writes())
		}
		if err := tx.Put(big, make([]byte, account.WritesMax-len(big))); err != nil {
			t.Fatalf("Put of WritesMax after DeleteRange = %v, want nil", err)
		}
		recount(t, "delete then full put", tx)
		if _, found, err := tx.Get(nil, []byte("\x7fa1")); err != nil || found {
			t.Errorf("Get(deleted key) = found %t, err %v; want false, nil", found, err)
		}
		if tx.acct.Writes() != account.WritesMax {
			t.Errorf("Writes() = %d, want %d", tx.acct.Writes(), account.WritesMax)
		}
	})

	t.Run("full put then delete", func(t *testing.T) {
		tx := New(newSnapshot(1, "\x7fa1", "v"), &counter{}, request(t))
		if err := tx.Put(big, make([]byte, account.WritesMax-len(big))); err != nil {
			t.Fatal(err)
		}
		deleteRange(t, tx, lower, upper)
		recount(t, "full put then delete", tx)
		if _, found, err := tx.Get(nil, []byte("\x7fa1")); err != nil || found {
			t.Errorf("Get(deleted key) = found %t, err %v; want false, nil", found, err)
		}
		if tx.acct.Writes() != account.WritesMax {
			t.Errorf("Writes() = %d, want %d", tx.acct.Writes(), account.WritesMax)
		}
	})

	t.Run("delete after overflow", func(t *testing.T) {
		tx := New(newSnapshot(1, "\x7fa1", "v"), &counter{}, request(t))
		wantTxTooLarge(t, "overflow put", tx.Put(big, make([]byte, account.WritesMax-len(big)+1)), "writes")
		wantTxTooLarge(t, "delete after overflow", tx.DeleteRange(lower, opt.Some(upper)), "writes")
		recount(t, "delete after overflow", tx)
		if len(tx.writes.deletes) != 0 {
			t.Errorf("the delete after overflow recorded %d deletes", len(tx.writes.deletes))
		}
	})
}

func TestKeySpanSubsumes(t *testing.T) {
	bounded := func(lo, hi string) KeySpan {
		s, err := NewBoundedSpan([]byte(lo), []byte(hi))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	unbounded := func(lo string) KeySpan { return NewUnboundedSpan([]byte(lo)) }

	cases := []struct {
		name string
		a, b KeySpan
		want bool
	}{
		{"equal bounded", bounded("a", "d"), bounded("a", "d"), true},
		{"strictly wider", bounded("a", "d"), bounded("b", "c"), true},
		{"same lower wider upper", bounded("a", "d"), bounded("a", "c"), true},
		{"wider lower same upper", bounded("a", "d"), bounded("b", "d"), true},
		{"narrower upper", bounded("a", "c"), bounded("a", "d"), false},
		{"narrower lower", bounded("b", "d"), bounded("a", "d"), false},
		{"partial overlap", bounded("a", "c"), bounded("b", "d"), false},
		{"adjacent", bounded("a", "b"), bounded("b", "c"), false},
		{"disjoint", bounded("a", "b"), bounded("c", "d"), false},
		{"equal unbounded", unbounded("a"), unbounded("a"), true},
		{"wider unbounded", unbounded("a"), unbounded("b"), true},
		{"narrower unbounded", unbounded("b"), unbounded("a"), false},
		{"unbounded covers bounded", unbounded("a"), bounded("a", "z"), true},
		{"bounded does not cover unbounded", bounded("a", "z"), unbounded("a"), false},
		{"everyKey covers bounded", everyKey, bounded("a", "z"), true},
		{"everyKey covers unbounded", everyKey, unbounded(""), true},
		{"non-empty unbounded does not cover everyKey", unbounded("a"), everyKey, false},
		{"bounded covers contained empty", bounded("a", "c"), bounded("b", "b"), true},
		{"empty does not cover non-empty", bounded("b", "b"), bounded("b", "c"), false},
		{"bounded does not cover empty outside bounds", bounded("a", "c"), bounded("z", "z"), false},
	}
	for _, tc := range cases {
		if got := tc.a.Subsumes(tc.b); got != tc.want {
			t.Errorf("%s: %v.Subsumes(%v) = %t, want %t", tc.name, tc.a, tc.b, got, tc.want)
		}
	}
}

type idRanges struct{ id int }

func (r idRanges) Build(tables []*catalog.Table) ([]keyspace.Span, error) {
	spans := make([]keyspace.Span, 0, len(tables))
	for _, tab := range tables {
		spans = append(spans, keyspace.Span{
			Start: fmt.Appendf(nil, "\x7ft%d/%d/", tab.ID, r.id),
			End:   fmt.Appendf(nil, "\x7ft%d/%d0", tab.ID, r.id),
		})
	}
	if len(spans) == 0 {
		return nil, fmt.Errorf("no tables")
	}
	return spans, nil
}

func (r idRanges) Equal(other Ranges) bool {
	o, ok := other.(idRanges)
	return ok && r == o
}

func TestRepeatedAndSubsumedDeleteRangesDeduplicate(t *testing.T) {
	spanEq := func(got KeySpan, lo string, hi opt.Val[string]) bool {
		if string(got.lower) != lo {
			return false
		}
		gu, gok := got.Upper()
		hu, hok := hi.Get()
		return gok == hok && (!gok || string(gu) == hu)
	}

	t.Run("repeat with intermediate put and bitmap", func(t *testing.T) {
		bmKey, err := tablekey.BitmapForwardKey(9, 2, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(10)), 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := New(newSnapshot(1, string(bmKey), "snap"), &counter{}, request(t))
		lo, hi := []byte("\x00"), []byte("\xff")
		deleteRange(t, tx, lo, hi)
		if err := tx.Put([]byte("\x7fa"), []byte("val")); err != nil {
			t.Fatal(err)
		}
		if err := tx.SetBitmapBit(bmKey, 5); err != nil {
			t.Fatal(err)
		}
		deleteRange(t, tx, lo, hi)
		if len(tx.writes.deletes) != 1 || len(tx.writes.deletes[0].ranges) != 1 {
			t.Fatalf("deletes = %+v, want 1 deletion with 1 span", tx.writes.deletes)
		}
		if !spanEq(tx.writes.deletes[0].ranges[0], string(lo), opt.Some(string(hi))) {
			t.Fatalf("span = %+v, want [%x, %x)", tx.writes.deletes[0].ranges[0], lo, hi)
		}
		if tx.acct.Writes() != 0 {
			t.Errorf("Writes() = %d, want 0", tx.acct.Writes())
		}
		if _, found, err := tx.Lookup([]byte("\x7fa")); err != nil || found {
			t.Errorf("Lookup(intermediate put) = found %t, err %v; want false, nil", found, err)
		}
		if _, found, err := tx.Lookup(bmKey); err != nil || found {
			t.Errorf("Lookup(intermediate bitmap) = found %t, err %v; want false, nil", found, err)
		}
		recount(t, "repeat delete", tx)
	})

	t.Run("narrower subsumed delete still erases intermediate put", func(t *testing.T) {
		tx := New(newSnapshot(1), &counter{}, request(t))
		deleteRange(t, tx, []byte("\x7fa"), []byte("\x7fd"))
		if err := tx.Put([]byte("\x7fb"), []byte("mid")); err != nil {
			t.Fatal(err)
		}
		deleteRange(t, tx, []byte("\x7fb"), []byte("\x7fc"))
		if len(tx.writes.deletes) != 1 || !spanEq(tx.writes.deletes[0].ranges[0], "\x7fa", opt.Some("\x7fd")) {
			t.Fatalf("deletes = %+v, want single span [\\x7fa, \\x7fd)", tx.writes.deletes)
		}
		if _, found, err := tx.Lookup([]byte("\x7fb")); err != nil || found {
			t.Errorf("Lookup(intermediate put) = found %t, err %v; want false, nil", found, err)
		}
		if tx.acct.Writes() != 0 {
			t.Errorf("Writes() = %d, want 0", tx.acct.Writes())
		}
		recount(t, "narrower subsumed delete", tx)
	})

	t.Run("wider delete replaces multiple narrower deletes", func(t *testing.T) {
		tx := New(newSnapshot(1), &counter{}, request(t))
		deleteRange(t, tx, []byte("\x7fb"), []byte("\x7fc"))
		deleteRange(t, tx, []byte("\x7fd"), []byte("\x7fe"))
		if len(tx.writes.deletes) != 2 {
			t.Fatalf("len(deletes) = %d, want 2", len(tx.writes.deletes))
		}
		deleteRange(t, tx, []byte("\x7fa"), []byte("\x7ff"))
		if len(tx.writes.deletes) != 1 || !spanEq(tx.writes.deletes[0].ranges[0], "\x7fa", opt.Some("\x7ff")) {
			t.Fatalf("deletes = %+v, want single span [\\x7fa, \\x7ff)", tx.writes.deletes)
		}
		recount(t, "wider delete", tx)
	})

	t.Run("unbounded delete subsumes bounded and narrower unbounded", func(t *testing.T) {
		tx := New(newSnapshot(1), &counter{}, request(t))
		if err := tx.DeleteRange([]byte("\x7fa"), opt.None[[]byte]()); err != nil {
			t.Fatal(err)
		}
		deleteRange(t, tx, []byte("\x7fb"), []byte("\x7fc"))
		if err := tx.DeleteRange([]byte("\x7fb"), opt.None[[]byte]()); err != nil {
			t.Fatal(err)
		}
		if len(tx.writes.deletes) != 1 || !spanEq(tx.writes.deletes[0].ranges[0], "\x7fa", opt.None[string]()) {
			t.Fatalf("deletes = %+v, want single span [\\x7fa, ∞)", tx.writes.deletes)
		}
		recount(t, "unbounded subsumes", tx)
	})

	t.Run("catalog-dependent deletes deduplicate and refresh ranges", func(t *testing.T) {
		tx := New(newSnapshot(3, definition(t, 7, 1)...), &counter{}, request(t))
		if err := tx.DeleteRanges(idRanges{id: 1}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put([]byte("\x7ft7/1/row"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		created := definition(t, 8, 1)
		if err := tx.Put([]byte(created[0]), []byte(created[1])); err != nil {
			t.Fatal(err)
		}
		if err := tx.DeleteRanges(idRanges{id: 1}); err != nil {
			t.Fatal(err)
		}
		if len(tx.writes.deletes) != 1 || len(tx.writes.deletes[0].ranges) != 2 {
			t.Fatalf("deletes after repeated idRanges{1} = %+v, want 1 deletion with 2 refreshed spans", tx.writes.deletes)
		}
		if _, found, err := tx.Lookup([]byte("\x7ft7/1/row")); err != nil || found {
			t.Errorf("Lookup(intermediate put) = found %t, err %v; want false, nil", found, err)
		}
		if err := tx.DeleteRanges(idRanges{id: 2}); err != nil {
			t.Fatal(err)
		}
		if len(tx.writes.deletes) != 2 {
			t.Fatalf("len(deletes) after distinct idRanges{2} = %d, want 2", len(tx.writes.deletes))
		}
		// A static span covering all snapshot ranges must not drop catalog-dependent deletions.
		deleteRange(t, tx, []byte("\x7ft"), []byte("\x7fu"))
		if len(tx.writes.deletes) != 3 {
			t.Fatalf("len(deletes) after covering static range = %d, want 3 (2 catalog-dependent + 1 static)", len(tx.writes.deletes))
		}
		recount(t, "catalog-dependent dedup", tx)
	})

	t.Run("distinct fixedRanges entries are kept", func(t *testing.T) {
		tx := New(newSnapshot(3), &counter{}, request(t))
		r := fixedRanges{{Start: []byte("\x7fa"), End: []byte("\x7fb")}}
		if err := tx.DeleteRanges(r); err != nil {
			t.Fatal(err)
		}
		if err := tx.DeleteRanges(r); err != nil {
			t.Fatal(err)
		}
		if len(tx.writes.deletes) != 2 {
			t.Fatalf("len(deletes) for fixedRanges = %d, want 2", len(tx.writes.deletes))
		}
		recount(t, "fixedRanges", tx)
	})
}

// A PutRow that the limit of the writes refuses writes no row, so the
// truncation of its table stays.
func TestARefusedPutRowKeepsTheTruncationOfItsTable(t *testing.T) {
	def := tableOf(t, 7, 2)
	tx := New(newSnapshot(3, definition(t, 7, 2)...), &counter{}, request(t))
	tx.Truncated(def, tenant.Key{})
	big := []byte("big")
	if err := tx.Put(big, make([]byte, account.WritesMax-len(big))); err != nil {
		t.Fatal(err)
	}
	rows := tablekey.TableRowGroupSpan(7)
	err := tx.PutRow(append(slices.Clone(rows.Start), 1), []byte("v"), fromRows{def: def})
	wantTxTooLarge(t, "the PutRow over the limit", err, "writes")
	wantTxTooLarge(t, "the transaction after PutRow over the limit", tx.CheckLive(), "writes")
	if !tx.HasTruncated(7, tenant.Key{}) {
		t.Error("HasTruncated after a refused PutRow: false")
	}
}

// Account changes nothing of the transaction: a read after it keeps the
// step of the statement that runs.
func TestAccountKeepsTheStepOfTheStatement(t *testing.T) {
	tx := New(newSnapshot(1, "\x7fk", "v"), &counter{}, request(t))
	if _, err := tx.BeginStatement(3); err != nil {
		t.Fatal(err)
	}
	if tx.Account() != tx.acct {
		t.Fatal("Account returns another account")
	}
	if _, _, err := tx.Get(nil, []byte("\x7fk")); err != nil {
		t.Fatal(err)
	}
	if reads := tx.Reads(); len(reads) != 1 || reads[0].Step != 3 {
		t.Errorf("the read after Account: %+v, want one read at the step 3", reads)
	}
}

// The value that a read of the transaction returns is the reader's: a
// change of it changes no write of the transaction.
func TestAReadOfAWriteReturnsACopy(t *testing.T) {
	tx := New(newSnapshot(1), &counter{}, request(t))
	if err := tx.Put([]byte("\x7fk"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	v, found, err := writesOver{t: tx, state: tx.snaps.PostStep()}.Get([]byte("\x7fk"))
	if err != nil || !found {
		t.Fatalf("Get: %q, %t, %v", v, found, err)
	}
	v[0] = 'X'
	if w, _ := tx.writes.get([]byte("\x7fk")); string(w.value) != "value" {
		t.Errorf("the write after a change of the value that Get returned: %q", w.value)
	}
}
