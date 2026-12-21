package exec

import (
	"cmp"
	"errors"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// sortRun returns a statement whose transaction ends when end returns an
// error.
func sortRun(t *testing.T, end func() error) *run {
	tx := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(end)
	return newIsolatedRun(nil, tx.Statement(), nil, nil, nil, newTableCache(tenant.Key{}), false)
}

// heldRows returns n rows, each with one key from 0 up to 9 in a seeded
// order, and its position in the row.
func heldRows(n int) []held {
	rng := rand.New(rand.NewPCG(3, 4))
	rows := make([]held, n)
	for i := range rows {
		rows[i] = held{row: []types.Value{types.Int64Value(int64(i))}, keys: []types.Value{types.Int64Value(rng.Int64N(10))}}
	}
	return rows
}

// byKey compares two rows by their keys.
func byKey(a, b held) int { return cmp.Compare(a.keys[0].AsInt64(), b.keys[0].AsInt64()) }

// The sort of a statement gives the order of a stable sort: the rows with
// equal keys keep their order. It holds for each length up to a few runs of
// the merge.
func TestTheSortOfAStatementIsStable(t *testing.T) {
	for _, n := range []int{0, 1, 2, 3, 7, 8, 9, 100, 1000, 5000} {
		rows := heldRows(n)
		want := slices.Clone(rows)
		slices.SortStableFunc(want, byKey)
		if err := sortStable(sortRun(t, func() error { return nil }).acct, rows, make([]held, n), byKey); err != nil {
			t.Fatal(err)
		}
		for i := range rows {
			if !types.Equal(rows[i].row[0], want[i].row[0]) {
				t.Fatalf("the sort of %d rows has the row %d at %d, want the row %d", n, rows[i].row[0].AsInt64(), i, want[i].row[0].AsInt64())
			}
		}
	}
}

// The sort of a statement passes each comparison through the account before
// it compares. When the transaction ended, the sort stops at the first
// check, which comes before the comparison 1024, and returns the error of
// the end.
func TestTheSortOfAStatementStopsAtTheEndOfItsTransaction(t *testing.T) {
	end := errors.New("the snapshot ended")
	r := sortRun(t, func() error { return end })
	comparisons := 0
	err := sortStable(r.acct, heldRows(5000), make([]held, 5000), func(a, b held) int {
		comparisons++
		return byKey(a, b)
	})
	if !errors.Is(err, end) || comparisons != 1023 {
		t.Errorf("the sort = %v after %d comparisons, want the end after 1023", err, comparisons)
	}
}

// ORDER BY compares values in the order of types.Compare, or its reverse,
// and puts NULL first or last as its item says, whatever the direction.
func TestCompareSortedPutsNullWhereTheItemSays(t *testing.T) {
	one, two, null := types.Int64Value(1), types.Int64Value(2), types.Null()
	for _, c := range []struct {
		a, b             types.Value
		desc, nullsFirst bool
		want             int
	}{
		{one, two, false, false, -1},
		{one, two, true, false, 1},
		{null, one, false, false, 1},
		{null, one, false, true, -1},
		{null, one, true, true, -1},
		{null, one, true, false, 1},
		{one, null, true, true, 1},
		{null, null, true, true, 0},
		{two, two, true, false, 0},
	} {
		if got := compareSorted(c.a, c.b, c.desc, c.nullsFirst); got != c.want {
			t.Errorf("compareSorted of %+v = %d, want %d", c, got, c.want)
		}
	}
}
