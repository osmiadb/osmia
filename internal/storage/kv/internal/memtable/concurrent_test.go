package memtable

import (
	"bytes"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The concurrent test inserts versions of one state, and readers on other
// goroutines read while Insert runs. Each batch v deletes every key, and
// then writes the state of the version v. So a read that sees a whole batch
// sees exactly the state of one version, and a read that sees a part of a
// batch sees a mix.

// wholeKeys is the number of the keys of the versions.
const wholeKeys = 16

// wholeThreshold is the threshold of a large value of the concurrent test.
// The value of the key 3 is large.
const wholeThreshold = 64

func wholeFixed() base.Fixed {
	return base.Fixed{LargeValueThreshold: wholeThreshold, MemtableSize: 1 << 30, MemtableRangeDeletionsMax: 1 << 30}
}

func wholeKey(i int) []byte { return fmt.Appendf(nil, "k%02d", i) }

// wholeValue returns the value of the key i in the version v: the version,
// and the key, and, for the key 3, bytes up to more than the threshold.
func wholeValue(v uint64, i int) []byte {
	b := fmt.Appendf(nil, "%d/%d/", v, i)
	if i == 3 {
		b = append(b, strings.Repeat("x", wholeThreshold)...)
	}
	return b
}

// wholeBatch returns the operations of the version v. Each key has a value,
// a delete mark, or no write, by the version. A range deletion at the end
// removes the writes of the last two keys.
func wholeBatch(v uint64) []Op {
	ops := []Op{DeleteRange(base.Range{Upper: base.NoUpper()})}
	for i := range wholeKeys {
		switch (int(v) + i) % 4 {
		case 0:
		case 1:
			ops = append(ops, Delete(wholeKey(i)))
		default:
			ops = append(ops, Set(wholeKey(i), wholeValue(v, i)))
		}
	}
	return append(ops, DeleteRange(base.Range{Lower: wholeKey(wholeKeys - 2), Upper: base.UpperAt(wholeKey(wholeKeys))}))
}

// wholeState returns what a read at the version v sees of the key i: its
// value, a delete mark, or a range deletion. The version 0 has no batch.
func wholeState(v uint64, i int) (base.Item, Lookup) {
	if v == 0 {
		return base.Item{}, LookBelow
	}
	if i >= wholeKeys-2 {
		return base.Item{}, RangeDeleted
	}
	switch (int(v) + i) % 4 {
	case 0:
		return base.Item{}, RangeDeleted
	case 1:
		return base.Item{Key: wholeKey(i), Kind: base.KindDelete}, Written
	}
	return base.Item{Key: wholeKey(i), Kind: base.KindValue, Value: wholeValue(v, i)}, Written
}

// checkWhole walks m at n, and returns the version that the walk saw. It
// fails unless the walk saw the whole state of one version, and the gets at
// that version agree with it.
func checkWhole(m *Memtable, n uint64) (uint64, error) {
	items, err := walk(m.Walk(n, base.Range{Upper: base.NoUpper()}), base.Range{Upper: base.NoUpper()})
	if err != nil {
		return 0, err
	}
	v := uint64(0)
	for _, it := range items {
		if it.Kind == base.KindValue {
			v, err = strconv.ParseUint(string(it.Value[:bytes.IndexByte(it.Value, '/')]), 10, 64)
			if err != nil {
				return 0, fmt.Errorf("the item %q has the value %q", it.Key, it.Value)
			}
			break
		}
	}
	want := map[string]base.Item{}
	for i := range wholeKeys {
		if it, l := wholeState(v, i); l == Written {
			want[string(it.Key)] = it
		}
	}
	got := map[string]base.Item{}
	for _, it := range items {
		got[string(it.Key)] = it
	}
	if !maps.EqualFunc(got, want, sameItem) {
		return 0, fmt.Errorf("a walk at %d saw %v, which is not the state %v of the version %d", n, got, want, v)
	}
	revItems, err := walkReverse(m.Walk(v, base.Range{Upper: base.NoUpper()}), base.Range{Upper: base.NoUpper()})
	if err != nil {
		return 0, err
	}
	wantRev := slices.Clone(items)
	slices.Reverse(wantRev)
	if !slices.EqualFunc(revItems, wantRev, sameItem) {
		return 0, fmt.Errorf("a reverse walk at %d saw %v, want %v", v, revItems, wantRev)
	}
	for i := range wholeKeys {
		it, l := m.Get(wholeKey(i), v)
		wantIt, wantL := wholeState(v, i)
		if l != wantL || !sameItem(it, wantIt) {
			return 0, fmt.Errorf("a get of %q at %d gave %v, %s, want %v, %s", wholeKey(i), v, it, l, wantIt, wantL)
		}
	}
	return v, nil
}

// wholeVersions is the number of the versions that the writer inserts.
const wholeVersions = 200

func TestReadersOnSeveralGoroutinesSeeWholeBatchesWhileInsertRuns(t *testing.T) {
	m := New(wholeFixed())
	var done atomic.Bool
	calls := testworkers.Start(4, func(int) error {
		var seen uint64
		for {
			// Load done first: after it is true, the reads see the last
			// version.
			finished := done.Load()
			v, err := checkWhole(m, math.MaxUint64)
			if err != nil {
				return err
			}
			if v < seen {
				return fmt.Errorf("a read saw the version %d after the version %d", v, seen)
			}
			seen = v
			last := m.Last()
			if v, err = checkWhole(m, last); err != nil {
				return err
			}
			if v != last {
				return fmt.Errorf("a read at %d saw the version %d", last, v)
			}
			if finished {
				if seen != wholeVersions {
					return fmt.Errorf("a read after the last batch saw the version %d, want %d", seen, wholeVersions)
				}
				return nil
			}
		}
	})
	var insertErr error
	for v := uint64(1); v <= wholeVersions && insertErr == nil; v++ {
		insertErr = m.Insert(v, wholeBatch(v))
	}
	done.Store(true)
	if err := calls.Wait(); err != nil {
		t.Fatal(err)
	}
	if insertErr != nil {
		t.Fatal(insertErr)
	}
}

func TestAReadOfAPartOfABatchFailsTheCheck(t *testing.T) {
	m := New(wholeFixed())
	ops := wholeBatch(1)
	// The defect: the batch goes in as two batches, so a read at 1 sees a
	// part of it.
	if err := m.Insert(1, ops[:len(ops)/2]); err != nil {
		t.Fatal(err)
	}
	if err := m.Insert(2, ops[len(ops)/2:]); err != nil {
		t.Fatal(err)
	}
	if v, err := checkWhole(m, 1); err == nil {
		t.Fatalf("the check passed a read of a part of a batch, as the version %d", v)
	}
}

func TestAReadSkipsTheItemsOfABatchThatInsertHasNotFinished(t *testing.T) {
	m := New(wholeFixed())
	if err := m.Insert(1, wholeBatch(1)); err != nil {
		t.Fatal(err)
	}
	// The first half of the batch 2, as Insert adds it before it publishes
	// the batch.
	writes, dels := normalize(wholeBatch(2))
	for _, d := range dels {
		m.addDeletion(2, d.r, d.elapsed)
	}
	for _, w := range writes[:len(writes)/2] {
		m.addWrite(2, w)
	}
	for _, n := range []uint64{1, 2, math.MaxUint64} {
		if v, err := checkWhole(m, n); err != nil || v != 1 {
			t.Fatalf("a read at %d while the batch 2 goes in saw the version %d: %v", n, v, err)
		}
		for i := range wholeKeys {
			it, l := m.Get(wholeKey(i), n)
			wantIt, wantL := wholeState(1, i)
			if l != wantL || !sameItem(it, wantIt) {
				t.Fatalf("a get of %q at %d while the batch 2 goes in gave %v, %s, want %v, %s", wholeKey(i), n, it, l, wantIt, wantL)
			}
		}
		if s, ok := m.Covering(wholeKey(0), n); !ok || s != 1 {
			t.Fatalf("Covering(%q, %d) while the batch 2 goes in = %d, %t, want 1, true", wholeKey(0), n, s, ok)
		}
		d := m.DeletionsAt(n)
		if s, ok := d.Covering(wholeKey(0)); d.Len() != 1 || !ok || s != 1 {
			t.Fatalf("DeletionsAt(%d) while the batch 2 goes in has %d pieces, and covers %q with %d, %t, want 1 piece of the batch 1", n, d.Len(), wholeKey(0), s, ok)
		}
	}
	if m.Last() != 1 {
		t.Fatalf("Last = %d while the batch 2 goes in, want 1", m.Last())
	}
}
