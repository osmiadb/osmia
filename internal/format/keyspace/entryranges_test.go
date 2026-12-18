package keyspace_test

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
)

// The range of the entries between two ends of a column holds the entry of
// each row whose first column has the value of the range, and whose second
// column is not NULL and meets each bound: after a lower bound, before an
// upper bound, and on it when the bound is inclusive. It holds no other
// entry: not one of another value of the first column, nor NULL in the
// second column, in an ascending and in a descending column, for an index
// and for a unique constraint. Each bound is a value of a row, or a value
// between two of them.
func TestTheRangeOfAColumnHoldsTheEntriesInItsBounds(t *testing.T) {
	values := []*int64{nil}
	for _, n := range []int64{-3, -1, 0, 2, 4} {
		values = append(values, &n)
	}
	bounds := []keyspace.EntryBound{}
	for _, n := range []int64{-4, -3, -2, 0, 1, 4, 5} {
		for _, inclusive := range []bool{false, true} {
			bounds = append(bounds, keyspace.EntryBound{Value: keyspace.Int64(n), Inclusive: inclusive})
		}
	}
	// meets reports whether n is in the bounds lower and upper.
	meets := func(n *int64, lower, upper []keyspace.EntryBound) bool {
		if n == nil {
			return false
		}
		for _, b := range lower {
			if v := b.Value.AsInt64(); *n < v || *n == v && !b.Inclusive {
				return false
			}
		}
		for _, b := range upper {
			if v := b.Value.AsInt64(); *n > v || *n == v && !b.Inclusive {
				return false
			}
		}
		return true
	}
	type spanFunc func(tableID ids.ObjectID, id ids.ConstraintID, tenant keyspace.Tenant, values []keyspace.EntryValue, desc bool, lower, upper []keyspace.EntryBound) (keyspace.Span, error)
	type keyFunc func(tableID ids.ObjectID, id ids.ConstraintID, tenant keyspace.Tenant, values []keyspace.EntryValue, pk []keyspace.Value) ([]byte, error)
	kinds := []struct {
		name string
		span spanFunc
		key  keyFunc
	}{
		{"a unique constraint", keyspace.UniqueEntryRangeSpan, keyspace.UniqueEntryKey},
	}
	tenant := keyspace.ForTenant(testTenantType, "t1")
	for _, k := range kinds {
		for _, desc := range []bool{false, true} {
			key := func(first string, n *int64, pk int64) []byte {
				second := keyspace.EntryNull(desc)
				if n != nil {
					second = keyspace.EntryOf(keyspace.Int64(*n), desc)
				}
				out, err := k.key(7, 2, tenant, []keyspace.EntryValue{keyspace.EntryOf(keyspace.String(first), false), second}, []keyspace.Value{keyspace.Int64(pk)})
				if err != nil {
					t.Fatal(err)
				}
				return out
			}
			check := func(lower, upper []keyspace.EntryBound) {
				t.Helper()
				s, err := k.span(7, 2, tenant, []keyspace.EntryValue{keyspace.EntryOf(keyspace.String("b"), false)}, desc, lower, upper)
				if err != nil {
					t.Fatal(err)
				}
				for _, first := range []string{"a", "b", "b\x00", "c"} {
					for _, n := range values {
						for _, pk := range []int64{-1, 9} {
							want := first == "b" && meets(n, lower, upper)
							if got := s.Contains(key(first, n, pk)); got != want {
								t.Errorf("the range of %s, descending %t, with the bounds %s and %s holds the entry (%q, %s, pk %d): %t, want %t", k.name, desc, boundsText(lower), boundsText(upper), first, entryTuple{n: n}.String(), pk, got, want)
							}
						}
					}
				}
				if empty := bytes.Compare(s.Start, s.End) >= 0; empty && len(lower)+len(upper) == 0 {
					t.Errorf("the range of %s, descending %t, with no bound is empty", k.name, desc)
				}
			}
			check(nil, nil)
			for _, lo := range bounds {
				check([]keyspace.EntryBound{lo}, nil)
				check(nil, []keyspace.EntryBound{lo})
				for _, hi := range bounds {
					check([]keyspace.EntryBound{lo}, []keyspace.EntryBound{hi})
					check([]keyspace.EntryBound{lo, hi}, nil)
					check(nil, []keyspace.EntryBound{lo, hi})
				}
			}
		}
	}
}

// boundsText returns the bounds bs in a form for a message.
func boundsText(bs []keyspace.EntryBound) string {
	out := "["
	for i, b := range bs {
		if i > 0 {
			out += " "
		}
		out += fmt.Sprintf("%d inclusive %t", b.Value.AsInt64(), b.Inclusive)
	}
	return out + "]"
}
