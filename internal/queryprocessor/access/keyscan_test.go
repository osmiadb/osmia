package access

import (
	"cmp"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The unique constraint of docs that a scan can read by, with the positions of
// its columns in the table.
var docKeys = []struct {
	key  catalog.Key
	cols []int
}{
	{catalog.UniqueKey(2), []int{2, 1}},
}

// compareValues compares two values of a column of docs that are not NULL:
// two STRINGs or two INT64s.
func compareValues(a, b types.Value) int {
	if a.Kind() == types.String {
		return cmp.Compare(a.AsString(), b.AsString())
	}
	return cmp.Compare(a.AsInt64(), b.AsInt64())
}

// meetsColumn reports whether the value v of a column, or NULL, meets the
// conditions c.
func meetsColumn(v types.Value, c Column) bool {
	for _, list := range c.Equal {
		if !slices.ContainsFunc(list, func(w types.Value) bool {
			return v.IsNull() && w.IsNull() || !v.IsNull() && !w.IsNull() && compareValues(v, w) == 0
		}) {
			return false
		}
	}
	for _, b := range c.Lower {
		if v.IsNull() || compareValues(v, b.Value) < 0 || compareValues(v, b.Value) == 0 && !b.Inclusive {
			return false
		}
	}
	for _, b := range c.Upper {
		if v.IsNull() || compareValues(v, b.Value) > 0 || compareValues(v, b.Value) == 0 && !b.Inclusive {
			return false
		}
	}
	return true
}

// randomDocRange returns a range of the unique key of docs from r: conditions
// of equality on the first columns, with values that no row has and with NULL
// for IS NULL, and then bounds on the next column, or none.
func randomDocRange(r *rand.Rand, cols []int) Range {
	value := func(pos int) types.Value {
		if pos == 2 {
			return types.Int64Value(int64(r.IntN(5) - 2))
		}
		if pos == 1 && r.IntN(4) == 0 {
			return types.Null()
		}
		return types.StringValue([]string{"", "a", "b", "c", "x", "y", "z", "w"}[r.IntN(8)])
	}
	var out Range
	for _, pos := range cols {
		var c Column
		switch r.IntN(4) {
		case 0:
			return out
		case 1:
			for range 1 + r.IntN(2) {
				v := value(pos)
				if v.IsNull() {
					continue
				}
				c.Lower = append(c.Lower, scanplan.Bound[types.Value]{Value: v, Inclusive: r.IntN(2) == 0})
			}
			for range r.IntN(2) {
				if v := value(pos); !v.IsNull() {
					c.Upper = append(c.Upper, scanplan.Bound[types.Value]{Value: v, Inclusive: r.IntN(2) == 0})
				}
			}
			out.Columns = append(out.Columns, c)
			return out
		}
		conditions := 1 + r.IntN(2)
		for range conditions {
			list := make([]types.Value, 1+r.IntN(3))
			for j := range list {
				list[j] = value(pos)
			}
			c.Equal = append(c.Equal, list)
		}
		if r.IntN(3) == 0 {
			if v := value(pos); !v.IsNull() {
				c.Upper = append(c.Upper, scanplan.Bound[types.Value]{Value: v, Inclusive: true})
			}
		}
		out.Columns = append(out.Columns, c)
	}
	return out
}

// A scan by a unique constraint passes each row of the tenant of the statement
// whose values meet the conditions of the range once, and no other row: with
// NULL in a column and for IS NULL.
func TestAScanByAnEntryKeyPassesEachRowOfItsRangesOnce(t *testing.T) {
	for _, tenanted := range []bool{false, true} {
		r := rand.New(rand.NewPCG(seed, 11))
		tbl := docs(t, 9, tenanted)
		m := &memTxn{keys: map[string][]byte{}}
		var rows [][]types.Value
		for id := range int64(40) {
			row := docRow(r, tbl, id)
			// Two rows have one value of the unique constraint at most when
			// a value is NULL.
			if slices.ContainsFunc(rows, func(o []types.Value) bool {
				return !row[1].IsNull() && types.Equal(o[1], row[1]) && types.Equal(o[2], row[2])
			}) {
				row[1] = types.Null()
			}
			rows = append(rows, row)
			if err := rowwrite.Apply(m, statement(t), &tbl, "the row", rowwrite.Change{New: checkedRow(t, tbl, row)}); err != nil {
				t.Fatal(err)
			}
		}
		read := tbl
		if tenanted {
			read.Tenant = tenantID(t, "t1")
		}
		for range 400 {
			k := docKeys[r.IntN(len(docKeys))]
			rng := randomDocRange(r, k.cols)
			rng.Key = k.key
			var want []int64
			for _, row := range rows {
				if tenanted && row[4].AsString() != "t1" {
					continue
				}
				meets := true
				for i, c := range rng.Columns {
					meets = meets && meetsColumn(row[k.cols[i]], c)
				}
				if meets {
					want = append(want, row[0].AsInt64())
				}
			}
			var got []int64
			err := Scan(source.TransactionalScan(m, m), statement(t), read, rng, nil, codec.Every(), nil, func(row codec.Row, _ int) (bool, error) {
				got = append(got, row.Values[0].AsInt64())
				return true, nil
			})
			slices.Sort(got)
			if err != nil || !slices.Equal(got, want) {
				t.Errorf("tenant %t: the scan by %+v of %s = %v, %v; want %v", tenanted, k.key, describeRange(rng), got, err, want)
			}
		}
	}
}

// describeRange returns the conditions of r in a form for a message.
func describeRange(r Range) string {
	out := ""
	for _, c := range r.Columns {
		out += fmt.Sprintf("[equal %v lower %v upper %v]", c.Equal, c.Lower, c.Upper)
	}
	return out
}

// A scan fails when an entry in its ranges has no row, and when it reads
// by a key that the table does not have, or by a key other than the
// primary key while it reads the rows of every tenant.
func TestAScanOfABrokenKeyFails(t *testing.T) {
	tbl := docs(t, 9, false)
	m := &memTxn{keys: map[string][]byte{}}
	row := []types.Value{types.Int64Value(1), types.StringValue("a"), types.Int64Value(0), types.ArrayValue(nil)}
	if err := rowwrite.Apply(m, statement(t), &tbl, "the row", rowwrite.Change{New: checkedRow(t, tbl, row)}); err != nil {
		t.Fatal(err)
	}
	pass := func(codec.Row, int) (bool, error) { return true, nil }
	byUnique := Range{Key: catalog.UniqueKey(2), Columns: []Column{{Equal: [][]types.Value{{types.Int64Value(0)}}}}}
	if err := Scan(source.TransactionalScan(m, m), statement(t), tbl, byUnique, nil, codec.Every(), nil, pass); err != nil {
		t.Fatalf("the scan by the unique constraint of a row = %v, want nil", err)
	}
	for name, r := range map[string]Range{
		"an index key (not supported by Scan)":             {Key: catalog.IndexKey(1)},
		"a unique constraint that the table does not have": {Key: catalog.UniqueKey(9)},
	} {
		if err := Scan(source.TransactionalScan(m, m), statement(t), tbl, r, nil, codec.Every(), nil, pass); err == nil {
			t.Errorf("the scan by %s = nil, want an error", name)
		}
	}
	every := docs(t, 9, true)
	if err := Scan(source.TransactionalScan(m, m), statement(t), every, Range{Key: catalog.UniqueKey(2)}, nil, codec.Every(), nil, pass); err == nil {
		t.Errorf("the scan of every tenant by a unique constraint = nil, want an error")
	}
	key, err := tbl.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Delete(key); err != nil {
		t.Fatal(err)
	}
	if err := Scan(source.TransactionalScan(m, m), statement(t), tbl, byUnique, nil, codec.Every(), nil, pass); err == nil {
		t.Errorf("the scan of an entry without its row = nil, want an error")
	}
}
