package access

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// pairs returns the table with the object ID 7:
//
//	a INT64, b STRING, c INT64, PRIMARY KEY (a, b)
func pairs(t *testing.T) Table {
	t.Helper()
	tbl := catalog.NewTable(7)
	for _, c := range []catalog.Column{{Name: "a", Type: int64Type}, {Name: "b", Type: stringType}, {Name: "c", Type: int64Type}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	return Table{TableRef: catalog.TableRef{Def: tbl, Name: "public.t"}}
}

// statementAccount returns the account of a statement that never stops.
func statementAccount(*testing.T) *account.Statement {
	return account.NewRequest(context.Background(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
}

// spansOf returns the keys of the ranges of r in tbl.
func spansOf(tbl Table, r Range) ([][2][]byte, error) {
	var out [][2][]byte
	err := r.ranges(tbl, statementAccount(nil), func(s keyspace.Span) error {
		out = append(out, [2][]byte{s.Start, s.End})
		return nil
	})
	return out, err
}

// pair returns the span from start up to end.
func pair(start, end []byte) [2][]byte { return [2][]byte{start, end} }

// sameSpans reports whether a and b are the same spans.
func sameSpans(a, b [][2][]byte) bool {
	return slices.EqualFunc(a, b, func(x, y [2][]byte) bool { return bytes.Equal(x[0], y[0]) && bytes.Equal(x[1], y[1]) })
}

// The keys of a range begin at the rows whose primary key begins with the
// values of the conditions of equality, and each bound moves an end inward:
// an inclusive bound to the first or the last row with its value, and
// another bound past them. A column with several values gives a range for
// each value, in the order of the keys, and each once. A value meets every
// condition of its column, or gives no range.
func TestTheKeysOfARangeFollowItsValuesAndBounds(t *testing.T) {
	tbl := pairs(t)
	span := func(vs ...types.Value) [2][]byte {
		s, err := tbl.keySpan(vs)
		if err != nil {
			t.Fatal(err)
		}
		return [2][]byte{s.Start, s.End}
	}
	i, s, null := types.Int64Value, types.StringValue, types.Null()
	after := func(v types.Value) scanplan.Bound[types.Value] { return scanplan.Bound[types.Value]{Value: v} }
	from := func(v types.Value) scanplan.Bound[types.Value] {
		return scanplan.Bound[types.Value]{Value: v, Inclusive: true}
	}
	is := func(vs ...types.Value) []types.Value { return vs }
	eq := func(vss ...[]types.Value) Column { return Column{Equal: vss} }
	keys := func(spans ...[2][]byte) [][2][]byte { return spans }
	all := span()
	for _, c := range []struct {
		name string
		r    Range
		want [][2][]byte
	}{
		{name: "no condition", want: keys(all)},
		{name: "a = 1", r: Range{Columns: []Column{eq(is(i(1)))}}, want: keys(span(i(1)))},
		{name: "a = 1, b = 'x'", r: Range{Columns: []Column{eq(is(i(1))), eq(is(s("x")))}}, want: keys(span(i(1), s("x")))},
		{name: "a = 1, b > 'x'", r: Range{Columns: []Column{eq(is(i(1))), {Lower: []scanplan.Bound[types.Value]{after(s("x"))}}}}, want: keys(pair(span(i(1), s("x"))[1], span(i(1))[1]))},
		{name: "a = 1, 'x' <= b < 'z'", r: Range{Columns: []Column{eq(is(i(1))), {Lower: []scanplan.Bound[types.Value]{from(s("x"))}, Upper: []scanplan.Bound[types.Value]{after(s("z"))}}}}, want: keys(pair(span(i(1), s("x"))[0], span(i(1), s("z"))[0]))},
		{name: "1 < a <= 5", r: Range{Columns: []Column{{Lower: []scanplan.Bound[types.Value]{after(i(1))}, Upper: []scanplan.Bound[types.Value]{from(i(5))}}}}, want: keys(pair(span(i(1))[1], span(i(5))[1]))},
		{name: "a > 1 and a > 3", r: Range{Columns: []Column{{Lower: []scanplan.Bound[types.Value]{after(i(1)), after(i(3))}}}}, want: keys(pair(span(i(3))[1], all[1]))},
		{name: "a < 5 and a <= 3", r: Range{Columns: []Column{{Upper: []scanplan.Bound[types.Value]{after(i(5)), from(i(3))}}}}, want: keys(pair(all[0], span(i(3))[1]))},
		{name: "a > 5 and a < 3", r: Range{Columns: []Column{{Lower: []scanplan.Bound[types.Value]{after(i(5))}, Upper: []scanplan.Bound[types.Value]{after(i(3))}}}}},
		{name: "a >= 5 and a < 5", r: Range{Columns: []Column{{Lower: []scanplan.Bound[types.Value]{from(i(5))}, Upper: []scanplan.Bound[types.Value]{after(i(5))}}}}},
		{name: "a = NULL", r: Range{Columns: []Column{eq(is(null))}}},
		{name: "a = 1, b < NULL", r: Range{Columns: []Column{eq(is(i(1))), {Upper: []scanplan.Bound[types.Value]{after(null)}}}}},
		{name: "a > NULL", r: Range{Columns: []Column{{Lower: []scanplan.Bound[types.Value]{after(null)}}}}},
		{name: "a IS NULL", r: Range{Columns: []Column{eq(is())}}},
		{name: "a IN (3, 1, 3)", r: Range{Columns: []Column{eq(is(i(3), i(1), i(3)))}}, want: keys(span(i(1)), span(i(3)))},
		{name: "a IN (1, NULL)", r: Range{Columns: []Column{eq(is(i(1), null))}}, want: keys(span(i(1)))},
		{name: "a IN (1, 2) and a = 2", r: Range{Columns: []Column{eq(is(i(1), i(2)), is(i(2)))}}, want: keys(span(i(2)))},
		{name: "a = 1 and a = 2", r: Range{Columns: []Column{eq(is(i(1)), is(i(2)))}}},
		{name: "a IN (1, 5) and a > 3", r: Range{Columns: []Column{{Equal: [][]types.Value{is(i(1), i(5))}, Lower: []scanplan.Bound[types.Value]{after(i(3))}}}}, want: keys(span(i(5)))},
		{name: "a IN (1, 5) and a <= 1", r: Range{Columns: []Column{{Equal: [][]types.Value{is(i(1), i(5))}, Upper: []scanplan.Bound[types.Value]{from(i(1))}}}}, want: keys(span(i(1)))},
		{
			name: "a IN (2, 1), b IN ('y', 'x')",
			r:    Range{Columns: []Column{eq(is(i(2), i(1))), eq(is(s("y"), s("x")))}},
			want: keys(span(i(1), s("x")), span(i(1), s("y")), span(i(2), s("x")), span(i(2), s("y"))),
		},
		{
			name: "a IN (2, 1), b > 'x'",
			r:    Range{Columns: []Column{eq(is(i(2), i(1))), {Lower: []scanplan.Bound[types.Value]{after(s("x"))}}}},
			want: keys(pair(span(i(1), s("x"))[1], span(i(1))[1]), pair(span(i(2), s("x"))[1], span(i(2))[1])),
		},
		{name: "a IN (2, 1), b = NULL", r: Range{Columns: []Column{eq(is(i(2), i(1))), eq(is(null))}}},
		{
			name: "a in [1, 3] or [7, 9]",
			r:    Range{Columns: []Column{{Within: []Interval{{Lo: i(1), Hi: i(3)}, {Lo: i(7), Hi: i(9)}}}}},
			want: keys(pair(span(i(1))[0], span(i(3))[1]), pair(span(i(7))[0], span(i(9))[1])),
		},
		{
			name: "a > 2 and a in [1, 3] or [7, 9]",
			r:    Range{Columns: []Column{{Lower: []scanplan.Bound[types.Value]{after(i(2))}, Within: []Interval{{Lo: i(1), Hi: i(3)}, {Lo: i(7), Hi: i(9)}}}}},
			want: keys(pair(span(i(2))[1], span(i(3))[1]), pair(span(i(7))[0], span(i(9))[1])),
		},
		{name: "a > 3 and a in [1, 3]", r: Range{Columns: []Column{{Lower: []scanplan.Bound[types.Value]{after(i(3))}, Within: []Interval{{Lo: i(1), Hi: i(3)}}}}}},
		{
			name: "a = 1, b in ['a', 'b']",
			r:    Range{Columns: []Column{eq(is(i(1))), {Within: []Interval{{Lo: s("a"), Hi: s("b")}}}}},
			want: keys(pair(span(i(1), s("a"))[0], span(i(1), s("b"))[1])),
		},
		{name: "a = 1 within [5, 6]: the values of equality alone", r: Range{Columns: []Column{{Equal: [][]types.Value{is(i(1))}, Within: []Interval{{Lo: i(5), Hi: i(6)}}}}}, want: keys(span(i(1)))},
	} {
		if got, err := spansOf(tbl, c.r); err != nil || !sameSpans(got, c.want) {
			t.Errorf("the keys of %s = %x, %v; want %x", c.name, got, err, c.want)
		}
	}
	for name, r := range map[string]Range{
		"a STRING value of an INT64 column":                {Columns: []Column{eq(is(s("1")))}},
		"a bound of a STRING column of the wrong kind":     {Columns: []Column{eq(is(i(1))), {Lower: []scanplan.Bound[types.Value]{after(i(2))}}}},
		"more columns than the primary key has":            {Columns: []Column{eq(is(i(1))), eq(is(s("x"))), {Lower: []scanplan.Bound[types.Value]{after(i(2))}}}},
		"a value of the wrong kind in a second condition":  {Columns: []Column{eq(is(i(1)), is(s("1")))}},
		"a value of the wrong kind in the list of a value": {Columns: []Column{eq(is(i(1), s("1")))}},
	} {
		if spans, err := spansOf(tbl, r); err == nil {
			t.Errorf("%s: the keys = %x, want an error", name, spans)
		}
	}
}

// A scan reads its ranges in the order of the keys, and passes each row of
// them once. A scan that its caller stops still adds each of its ranges to
// the reads of the transaction, and an error of the caller stops it at
// once.
func TestAScanReadsEachOfItsRangesInTheOrderOfTheKeys(t *testing.T) {
	tbl := pairs(t)
	m := &recordingTxn{memTxn: memTxn{keys: map[string][]byte{}}}
	i, s := types.Int64Value, types.StringValue
	for _, a := range []int64{1, 2, 3} {
		for _, b := range []string{"x", "y"} {
			m.put(t, tbl, []types.Value{i(a), s(b), i(0)})
		}
	}
	r := Range{Columns: []Column{{Equal: [][]types.Value{{i(3), i(1), i(3)}}}, {Equal: [][]types.Value{{s("y"), s("x")}}}}}
	read := func(stop int, fail error) ([][2]types.Value, error) {
		var got [][2]types.Value
		m.reads = nil
		err := Scan(m, statementAccount(t), tbl, r, nil, nil, func(row Row, _ int) (bool, error) {
			got = append(got, [2]types.Value{row.Values[0], row.Values[1]})
			if len(got) == stop {
				return false, fail
			}
			return true, nil
		})
		return got, err
	}
	key := func(a int64, b string) [2]types.Value { return [2]types.Value{i(a), s(b)} }
	same := func(a, b [][2]types.Value) bool {
		return slices.EqualFunc(a, b, func(x, y [2]types.Value) bool { return types.Equal(x[0], y[0]) && types.Equal(x[1], y[1]) })
	}
	want := [][2]types.Value{key(1, "x"), key(1, "y"), key(3, "x"), key(3, "y")}
	if got, err := read(0, nil); err != nil || !same(got, want) || len(m.reads) != 4 {
		t.Errorf("the scan of a IN (3, 1, 3) AND b IN ('y', 'x') reads %v and %d ranges, %v; want %v and 4 ranges", got, len(m.reads), err, want)
	}
	if got, err := read(1, nil); err != nil || !same(got, want[:1]) || len(m.reads) != 4 {
		t.Errorf("the scan stopped after a row reads %v and %d ranges, %v; want %v and 4 ranges", got, len(m.reads), err, want[:1])
	}
	stop := errors.New("the caller fails")
	if got, err := read(2, stop); !errors.Is(err, stop) || !same(got, want[:2]) || len(m.reads) != 2 {
		t.Errorf("the scan that fails at the second row reads %v and %d ranges, %v; want %v, 2 ranges, and the error of the caller", got, len(m.reads), err, want[:2])
	}
}

// recordingTxn is a memTxn that records the ranges that it scans.
type recordingTxn struct {
	memTxn
	reads [][2][]byte
}

func (m *recordingTxn) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	m.reads = append(m.reads, [2][]byte{lower, upper})
	return m.memTxn.Scan(src, lower, upper, fn)
}
