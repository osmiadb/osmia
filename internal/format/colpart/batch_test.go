package colpart

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
)

// str returns a STRING value of n bytes.
func str(n int) []byte { return bytes.Repeat([]byte{'s'}, n) }

// fill writes n rows into b: a row ID, a primary key, a size, and one value
// of each column of cols, with every third row NULL.
func fill(b *ColBatch, n int, str []byte, cols map[uint64]Kind) {
	b.Reset()
	b.Len = n
	for i := range n {
		b.RowIDs = append(b.RowIDs, ids.RowID(i+1))
		b.PKs.Append(str)
		b.KVBytes = append(b.KVBytes, uint32(i))
	}
	for id, k := range cols {
		v := b.Col(ids.ColumnID(id), k)
		for i := range n {
			if i%3 == 0 {
				v.Nulls.Set(i)
			}
			switch k {
			case KindBool:
				v.Bools = append(v.Bools, i%2 == 0)
			case KindInt64:
				v.Int64s = append(v.Int64s, int64(i))
			case KindUint64:
				v.Uint64s = append(v.Uint64s, uint64(i))
			case KindFloat64:
				v.Float64s = append(v.Float64s, float64(i))
			case KindDecimal:
				v.Decimals = append(v.Decimals, Decimal128{Lo: uint64(i)})
			case KindBytes16:
				v.Bytes16 = append(v.Bytes16, [16]byte{byte(i)})
			case KindString:
				v.Strings.Append(str)
			case KindInvalid:
			}
		}
	}
	b.SelectAll()
}

// col returns the column id of b.
func col(b *ColBatch, id uint64) *Vec {
	for _, v := range b.Cols {
		if v.ID == ids.ColumnID(id) {
			return v
		}
	}
	return nil
}

var allKinds = map[uint64]Kind{
	1: KindBool, 2: KindInt64, 3: KindUint64, 4: KindFloat64,
	5: KindDecimal, 6: KindBytes16, 7: KindString,
}

// checkEmpty fails when b or one of its columns holds a row.
func checkEmpty(t *testing.T, b *ColBatch) {
	t.Helper()
	if b.Len != 0 || len(b.Sel) != 0 || len(b.RowIDs) != 0 || b.PKs.Len() != 0 || len(b.KVBytes) != 0 {
		t.Fatalf("after Reset: Len %d, Sel %d, RowIDs %d, PKs %d, KVBytes %d, want 0", b.Len, len(b.Sel), len(b.RowIDs), b.PKs.Len(), len(b.KVBytes))
	}
	for _, v := range b.Cols {
		id := v.ID
		if v.Len() != 0 || v.Nulls != (Bitset{}) || v.Oversized != (Bitset{}) || v.Scale != 0 {
			t.Fatalf("after Reset: column %d has %d values or a set bit", id, v.Len())
		}
		if v.Kind != allKinds[uint64(id)] {
			t.Fatalf("after Reset: column %d has the kind %d, want %d", id, v.Kind, allKinds[uint64(id)])
		}
	}
}

func TestResetEmptiesTheBatchAndItsColumns(t *testing.T) {
	var b ColBatch
	fill(&b, MaxBatchRows, str(256), allKinds)
	if len(b.Cols) != len(allKinds) {
		t.Fatalf("the batch has %d columns, want %d", len(b.Cols), len(allKinds))
	}
	for _, v := range b.Cols {
		if v.Len() != MaxBatchRows {
			t.Fatalf("column %d has %d values, want %d", v.ID, v.Len(), MaxBatchRows)
		}
		v.Scale = 2
		v.Oversized.Set(5)
	}
	b.Reset()
	checkEmpty(t, &b)
}

// TestAFullBatchAllocatesNothingInTheSteadyState refills one batch with full
// batches of the longest STRING values that the projection holds.
func TestAFullBatchAllocatesNothingInTheSteadyState(t *testing.T) {
	var b ColBatch
	s := str(256)
	fill(&b, MaxBatchRows, s, allKinds)
	if allocs := testing.AllocsPerRun(10, func() { fill(&b, MaxBatchRows, s, allKinds) }); allocs != 0 {
		t.Errorf("a refill of a full batch allocated %v times, want 0", allocs)
	}
}

// TestResetDropsMemoryPastAFullBatch fills a batch past the size of a full
// batch, and checks that Reset does not keep that memory.
func TestResetDropsMemoryPastAFullBatch(t *testing.T) {
	var b ColBatch
	fill(&b, MaxBatchRows+1, str(300), map[uint64]Kind{2: KindInt64, 7: KindString})
	b.Reset()
	checkEmpty(t, &b)
	for name, c := range map[string]int{
		"RowIDs":                      cap(b.RowIDs),
		"KVBytes":                     cap(b.KVBytes),
		"Sel":                         cap(b.Sel),
		"the ends of PKs":             cap(b.PKs.ends),
		"Int64s":                      cap(col(&b, 2).Int64s),
		"the ends of a STRING column": cap(col(&b, 7).Strings.ends),
	} {
		if c != MaxBatchRows {
			t.Errorf("%s has the capacity %d after Reset, want %d", name, c, MaxBatchRows)
		}
	}
	if c := cap(col(&b, 7).Strings.data); c != 0 {
		t.Errorf("the arena kept %d bytes, want 0", c)
	}

	// The arena of a full batch keeps its memory.
	fill(&b, MaxBatchRows, str(256), map[uint64]Kind{7: KindString})
	b.Reset()
	if c := cap(col(&b, 7).Strings.data); c != MaxArenaBytes {
		t.Errorf("the arena of a full batch kept %d bytes, want %d", c, MaxArenaBytes)
	}
}

// TestOnlyTheSliceOfTheKindHasMemory checks that a column holds memory for
// the values of its kind alone.
func TestOnlyTheSliceOfTheKindHasMemory(t *testing.T) {
	var b ColBatch
	fill(&b, 10, str(4), map[uint64]Kind{1: KindString})
	v := b.Col(1, KindInt64)
	if cap(v.Int64s) != MaxBatchRows {
		t.Errorf("Int64s has the capacity %d, want %d", cap(v.Int64s), MaxBatchRows)
	}
	if v.Strings.data != nil || v.Strings.ends != nil || v.Bools != nil || v.Uint64s != nil || v.Float64s != nil || v.Decimals != nil || v.Bytes16 != nil {
		t.Error("a column of KindInt64 kept the memory of another kind")
	}
}

func TestColGivesTheColumnItsKind(t *testing.T) {
	var b ColBatch
	v := b.Col(9, KindInt64)
	v.Int64s = append(v.Int64s, 1)
	v.Nulls.Set(0)
	w := b.Col(9, KindString)
	if w != v || len(b.Cols) != 1 || w.ID != 9 {
		t.Fatalf("Col added a column for a column that the batch has: %d columns", len(b.Cols))
	}
	if u := b.Col(4, KindBool); u == v || len(b.Cols) != 2 || u.ID != 4 || u.Kind != KindBool {
		t.Fatalf("Col did not add the column 4: %d columns", len(b.Cols))
	}
	if w.Kind != KindString || w.Len() != 0 || len(w.Int64s) != 0 || w.Nulls.Test(0) {
		t.Errorf("Col did not empty the column: kind %d, %d values", w.Kind, w.Len())
	}
	if (&Vec{}).Len() != 0 {
		t.Error("a Vec of KindInvalid has values")
	}
}

func TestArenaReturnsEachString(t *testing.T) {
	var a Arena
	want := [][]byte{{}, []byte("a"), {}, []byte("bcd"), bytes.Repeat([]byte{'x'}, 300)}
	for _, s := range want {
		a.Append(s)
	}
	if a.Len() != len(want) {
		t.Fatalf("Len = %d, want %d", a.Len(), len(want))
	}
	for i, s := range want {
		got := a.At(i)
		if !bytes.Equal(got, s) {
			t.Errorf("At(%d) = %q, want %q", i, got, s)
		}
		if cap(got) != len(got) {
			t.Errorf("At(%d) has room past its end, so an append would overwrite the next string", i)
		}
	}
}

func TestBitsetHoldsTheRowsThatItSets(t *testing.T) {
	var b Bitset
	rows := []int{0, 1, 63, 64, 1000, MaxBatchRows - 1}
	for _, r := range rows {
		b.Set(r)
	}
	for i := range MaxBatchRows {
		if got, want := b.Test(i), slices.Contains(rows, i); got != want {
			t.Errorf("Test(%d) = %v, want %v", i, got, want)
		}
	}
}

// TestKeepFiltersTheSelectionInOrder compares Keep with a filter of a copy
// of the selection, on random batches and random filters.
func TestKeepFiltersTheSelectionInOrder(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	var b ColBatch
	for range 200 {
		b.Reset()
		b.Len = r.IntN(MaxBatchRows + 1)
		b.SelectAll()
		if len(b.Sel) != b.Len {
			t.Fatalf("SelectAll selected %d rows of %d", len(b.Sel), b.Len)
		}
		for i, row := range b.Sel {
			if int(row) != i {
				t.Fatalf("SelectAll put the row %d at %d", row, i)
			}
		}
		for range 3 {
			drop := make([]bool, MaxBatchRows)
			for i := range drop {
				drop[i] = r.IntN(4) == 0
			}
			var want Selection
			for _, row := range b.Sel {
				if !drop[row] {
					want = append(want, row)
				}
			}
			b.Sel.Keep(func(row uint16) bool { return !drop[row] })
			if !slices.Equal(b.Sel, want) {
				t.Fatalf("Keep = %v, want %v", b.Sel, want)
			}
			if !slices.IsSorted(b.Sel) {
				t.Fatalf("Keep did not keep the order: %v", b.Sel)
			}
		}
	}
}

// TestAnArenaWithinTheBoundKeepsItsMemory fills an arena with strings whose
// lengths do not double up to MaxArenaBytes, so its growth must stop at the
// bound for Reset to keep it.
func TestAnArenaWithinTheBoundKeepsItsMemory(t *testing.T) {
	var a Arena
	a.Append(str(1))
	long := str(256)
	for range MaxBatchRows - 1 {
		a.Append(long)
	}
	a.Reset()
	if c := cap(a.data); c != MaxArenaBytes {
		t.Errorf("the arena kept %d bytes, want %d", c, MaxArenaBytes)
	}
}
