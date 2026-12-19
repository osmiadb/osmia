package txn

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

// TestAScanReadsTheWritesOfTheTransactionInItsRange runs random puts,
// deletes, deletes of ranges, and scans of a transaction against a model: a
// map of the keys that the transaction sees, and a map of the keys that it
// wrote. Each scan returns the keys of the model in its range, in order,
// with their values, and the writes of the transaction are the written keys
// of the model, in order. The transaction writes thousands of keys, in a
// random order, so that the scans see many of them.
func TestAScanReadsTheWritesOfTheTransactionInItsRange(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	const space = 5000
	key := func() []byte { return fmt.Appendf(nil, "k%05d", rng.IntN(space)) }
	s := newSnapshot(1)
	for i := range space {
		if i%7 == 0 {
			s.values[fmt.Sprintf("k%05d", i)] = []byte("snapshot")
		}
	}
	// seen is what the transaction reads, and written is the keys that it
	// wrote, with their last write: a value, or nil for a delete.
	seen := maps.Clone(s.values)
	written := map[string][]byte{}
	tx := New(s, &counter{}, request(t))
	for i := range 20000 {
		var what string
		switch op := rng.IntN(20); {
		case op < 12:
			k, v := key(), fmt.Appendf(nil, "v%d", i)
			if err := tx.Put(k, v); err != nil {
				t.Fatal(err)
			}
			seen[string(k)], written[string(k)] = v, v
			what = fmt.Sprintf("Put(%q)", k)
		case op < 15:
			k := key()
			if err := tx.Delete(k); err != nil {
				t.Fatal(err)
			}
			delete(seen, string(k))
			written[string(k)] = nil
			what = fmt.Sprintf("Delete(%q)", k)
		case op < 16:
			lower := key()
			upper := fmt.Appendf(nil, "%s~", lower[:len(lower)-1-rng.IntN(2)])
			deleteRange(t, tx, lower, upper)
			for _, m := range []map[string][]byte{seen, written} {
				maps.DeleteFunc(m, func(k string, _ []byte) bool { return k >= string(lower) && k < string(upper) })
			}
			what = fmt.Sprintf("DeleteRange(%q, %q)", lower, upper)
		default:
			lower, upper := key(), key()
			if rng.IntN(4) == 0 {
				upper = nil
			}
			var got []string
			err := tx.Scan(nil, lower, upper, func(k, v []byte) error {
				got = append(got, fmt.Sprintf("%s=%s", k, v))
				return nil
			})
			if err != nil {
				t.Fatalf("operation %d, Scan(%q, %q): %v", i, lower, upper, err)
			}
			var want []string
			for _, k := range slices.Sorted(maps.Keys(seen)) {
				if k >= string(lower) && (upper == nil || k < string(upper)) {
					want = append(want, fmt.Sprintf("%s=%s", k, seen[k]))
				}
			}
			if !slices.Equal(got, want) {
				t.Fatalf("operation %d, Scan(%q, %q) = %v, want %v", i, lower, upper, got, want)
			}
			continue
		}
		if k := key(); tx.Wrote(k) != hasKey(written, string(k)) {
			t.Fatalf("after operation %d, %s, Wrote(%q) = %t, want %t", i, what, k, tx.Wrote(k), hasKey(written, string(k)))
		}
	}
	recount(t, "the operations", tx)
	var got, want []string
	for _, m := range tx.Writes() {
		switch m := m.(type) {
		case logentry.TablePut:
			got = append(got, fmt.Sprintf("%s=%s", m.Key, m.Value))
		case logentry.TableDelete:
			got = append(got, fmt.Sprintf("%s deleted", m.Key))
		}
	}
	for _, k := range slices.Sorted(maps.Keys(written)) {
		if v := written[k]; v != nil {
			want = append(want, fmt.Sprintf("%s=%s", k, v))
		} else {
			want = append(want, k+" deleted")
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("the writes of the keys = %v, want %v", got, want)
	}
}

func hasKey(m map[string][]byte, k string) bool {
	_, ok := m[k]
	return ok
}
