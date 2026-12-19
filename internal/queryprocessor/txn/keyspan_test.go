package txn

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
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
	if err := tx.writes.delRanges(deletion{ranges: []KeySpan{NewUnboundedSpan([]byte("\x7fm"))}}); err != nil {
		t.Fatal(err)
	}
	over := writesOver{t: tx, state: tx.snapshot}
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

// A delete of a range counts the bytes of its two bounds among the writes,
// up to the limit of the writes exactly: one byte more fails with
// TX_TOO_LARGE and deletes nothing.
func TestADeleteOfARangeCountsItsBoundsUpToTheLimit(t *testing.T) {
	lower, upper := []byte("\x7fa"), []byte("\x7fb")
	for _, over := range []int{0, 1} {
		tx := New(newSnapshot(1, "\x7fa1", "v"), &counter{}, request(t))
		big := []byte("big")
		if err := tx.Put(big, make([]byte, account.WritesMax-len(big)-len(lower)-len(upper)+over)); err != nil {
			t.Fatal(err)
		}
		err := tx.DeleteRange(lower, opt.Some(upper))
		recount(t, "the delete of a range", tx)
		_, found, gerr := tx.Get(nil, []byte("\x7fa1"))
		if gerr != nil && over == 0 {
			t.Fatal(gerr)
		}
		if over == 0 {
			if err != nil || found || tx.acct.Writes() != account.WritesMax {
				t.Errorf("the delete at the limit: %v, the key found %t, the writes %d bytes, want %d", err, found, tx.acct.Writes(), account.WritesMax)
			}
			continue
		}
		wantTxTooLarge(t, "the delete one byte over the limit", err, "writes")
		if len(tx.writes.deletes) != 0 {
			t.Errorf("the delete over the limit recorded %d deletes", len(tx.writes.deletes))
		}
	}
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
	v, found, err := writesOver{t: tx, state: tx.snapshot}.Get([]byte("\x7fk"))
	if err != nil || !found {
		t.Fatalf("Get: %q, %t, %v", v, found, err)
	}
	v[0] = 'X'
	if w, _ := tx.writes.get([]byte("\x7fk")); string(w.value) != "value" {
		t.Errorf("the write after a change of the value that Get returned: %q", w.value)
	}
}
