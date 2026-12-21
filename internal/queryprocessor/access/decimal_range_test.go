package access

import (
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func decOf(t testing.TB, s string) types.Value {
	t.Helper()
	d, err := decimal.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return types.DecimalValue(d)
}

func decimalOf(p, s int) types.Type { return typestest.Must(types.DecimalOf(p, s)) }

func mustKey(t testing.TB, tbl codec.Table, pk ...types.Value) []byte {
	t.Helper()
	key, err := tbl.RowKey(pk)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func tableOf(t testing.TB, id catalog.ObjectID, cols []types.Type, pk ...int) codec.Table {
	t.Helper()
	tbl := catalog.NewTable(id)
	for i, typ := range cols {
		if _, err := tbl.AddColumn(fmt.Sprintf("c%d", i+1), typ); err != nil {
			t.Fatal(err)
		}
	}
	ids := make([]catalog.ColumnID, len(pk))
	for i, p := range pk {
		ids[i] = catalog.ColumnID(p + 1)
	}
	if err := tbl.SetPrimaryKey("_pkey", ids); err != nil {
		t.Fatal(err)
	}
	return codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
}

// A range on a DECIMAL column holds the keys of the values in it and no
// other key, also when its bounds have more digits after the point than the
// column, or more digits before it, and is empty when no value of the
// column can be in it.
func TestARangeOnADecimalHoldsTheKeysOfItsValues(t *testing.T) {
	tbl := tableOf(t, 5, []types.Type{decimalOf(4, 2)}, 0)
	var keys [][]byte
	var vals []decimal.Decimal
	for n := -9999; n <= 9999; n += 37 {
		v := decOf(t, fmt.Sprintf("%d.%02d", n/100, abs(n%100)))
		if n < 0 && n > -100 {
			v = decOf(t, fmt.Sprintf("-0.%02d", -n))
		}
		keys = append(keys, mustKey(t, tbl, v))
		vals = append(vals, v.AsDecimal())
	}
	bounds := []string{"-100000", "-99.995", "-12.345", "-0.001", "0", "0.005", "1.2", "12.344", "12.345", "99.99", "99.991", "99.999", "100", "1e5"}
	for _, b := range bounds {
		if b == "1e5" {
			b = "100000"
		}
		bv := decOf(t, b)
		for _, op := range []string{">", ">=", "<", "<=", "="} {
			var c Column
			switch op {
			case ">", ">=":
				c.Lower = []scanplan.Bound[types.Value]{{Value: bv, Inclusive: op == ">="}}
			case "<", "<=":
				c.Upper = []scanplan.Bound[types.Value]{{Value: bv, Inclusive: op == "<="}}
			default:
				c.Equal = [][]types.Value{{bv}}
			}
			var spans []keyspace.Span
			err := Range{Columns: []Column{c}}.ranges(tbl, statementAccount(t), func(s keyspace.Span) error {
				spans = append(spans, s)
				return nil
			})
			if err != nil {
				t.Fatalf("c1 %s %s: ranges: %v", op, b, err)
			}
			for i, k := range keys {
				cmp := vals[i].Compare(bv.AsDecimal())
				holds := map[string]bool{">": cmp > 0, ">=": cmp >= 0, "<": cmp < 0, "<=": cmp <= 0, "=": cmp == 0}[op]
				in := slices.ContainsFunc(spans, func(s keyspace.Span) bool { return s.Contains(k) })
				if holds != in {
					t.Errorf("c1 %s %s: the ranges %x hold the key of %s: %v, want %v", op, b, spans, vals[i].Format(2), in, holds)
				}
			}
		}
	}
}

func abs(n int) int { return max(n, -n) }
