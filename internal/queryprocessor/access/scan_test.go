package access

import (
	"bytes"
	"context"
	"errors"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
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
func pairs(t *testing.T) codec.Table {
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
	return codec.Table{TableRef: catalog.TableRef{Def: tbl, Name: "public.t"}}
}

// statementAccount returns the account of a statement that never stops.
func statementAccount(*testing.T) *account.Statement {
	return account.NewRequest(context.Background(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
}

// spansOf returns the keys of the ranges of r in tbl.
func spansOf(tbl codec.Table, r Range) ([][2][]byte, error) {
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
		s, err := tbl.KeySpan(vs)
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
		{name: "a = 1 within [5, 6]: empty", r: Range{Columns: []Column{{Equal: [][]types.Value{is(i(1))}, Within: []Interval{{Lo: i(5), Hi: i(6)}}}}}},
		{name: "a IN (1, 5, 7) within [5, 6]: keeps 5", r: Range{Columns: []Column{{Equal: [][]types.Value{is(i(1), i(5), i(7))}, Within: []Interval{{Lo: i(5), Hi: i(6)}}}}}, want: keys(span(i(5)))},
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

// A scan reads its ranges in the order of the keys, or in its reverse, and
// passes each row of them once. Its reads are the keys that it read: each
// range that it read to its end, and of the range in which its caller
// stopped it or failed, the keys up to and including the row at which the
// caller stopped, from the start of the range, or from its end in reverse.
// It adds no range after that row.
func TestAScanReadsItsRangesUpToTheRowAtWhichItStops(t *testing.T) {
	tbl := pairs(t)
	m := newPageMemTxn()
	i, s := types.Int64Value, types.StringValue
	for _, a := range []int64{1, 2, 3} {
		for _, b := range []string{"x", "y"} {
			m.put(t, tbl, []types.Value{i(a), s(b), i(0)})
		}
	}
	span := func(a int64, b string) [2][]byte {
		sp, err := tbl.KeySpan([]types.Value{i(a), s(b)})
		if err != nil {
			t.Fatal(err)
		}
		return [2][]byte{sp.Start, sp.End}
	}
	key := func(a int64, b string) []byte {
		k, err := tbl.RowKey([]types.Value{i(a), s(b)})
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	r := Range{Columns: []Column{{Equal: [][]types.Value{{i(3), i(1), i(3)}}}, {Equal: [][]types.Value{{s("y"), s("x")}}}}}
	read := func(reverse bool, stop int, fail error) ([][2]types.Value, error) {
		var got [][2]types.Value
		m.recordedRanges = nil
		scan := Scan
		if reverse {
			scan = ScanReverse
		}
		err := scan(source.TransactionalScan(m, m), statementAccount(t), tbl, r, nil, codec.Every(), nil, func(row codec.Row, _ int) (bool, error) {
			got = append(got, [2]types.Value{row.Values[0], row.Values[1]})
			if len(got) == stop {
				return false, fail
			}
			return true, nil
		})
		return got, err
	}
	row := func(a int64, b string) [2]types.Value { return [2]types.Value{i(a), s(b)} }
	same := func(a, b [][2]types.Value) bool {
		return slices.EqualFunc(a, b, func(x, y [2]types.Value) bool { return types.Equal(x[0], y[0]) && types.Equal(x[1], y[1]) })
	}
	forward := [][2]types.Value{row(1, "x"), row(1, "y"), row(3, "x"), row(3, "y")}
	backward := slices.Clone(forward)
	slices.Reverse(backward)
	stop := errors.New("the caller fails")
	for _, c := range []struct {
		name    string
		reverse bool
		stop    int
		fail    error
		rows    [][2]types.Value
		reads   [][2][]byte
	}{
		{name: "the whole scan", rows: forward, reads: [][2][]byte{span(1, "x"), span(1, "y"), span(3, "x"), span(3, "y")}},
		{name: "a scan stopped at the first row", stop: 1, rows: forward[:1], reads: [][2][]byte{pair(span(1, "x")[0], codec.KeyAfter(key(1, "x")))}},
		{name: "a scan that fails at the second row", stop: 2, fail: stop, rows: forward[:2], reads: [][2][]byte{span(1, "x"), pair(span(1, "y")[0], codec.KeyAfter(key(1, "y")))}},
		{name: "the whole reverse scan", reverse: true, rows: backward, reads: [][2][]byte{span(3, "y"), span(3, "x"), span(1, "y"), span(1, "x")}},
		{name: "a reverse scan stopped at the first row", reverse: true, stop: 1, rows: backward[:1], reads: [][2][]byte{pair(key(3, "y"), span(3, "y")[1])}},
		{name: "a reverse scan stopped at the third row", reverse: true, stop: 3, rows: backward[:3], reads: [][2][]byte{span(3, "y"), span(3, "x"), pair(key(1, "y"), span(1, "y")[1])}},
	} {
		got, err := read(c.reverse, c.stop, c.fail)
		if !errors.Is(err, c.fail) || !same(got, c.rows) {
			t.Errorf("%s of a IN (3, 1, 3) AND b IN ('y', 'x') reads %v, %v; want %v, %v", c.name, got, err, c.rows, c.fail)
		}
		if !sameSpans(m.recordedRanges, c.reads) {
			t.Errorf("%s of a IN (3, 1, 3) AND b IN ('y', 'x') records the reads %x, want %x", c.name, m.recordedRanges, c.reads)
		}
	}
}

// A scan of one range by the primary key that LIMIT stops reads the keys up
// to and including the last row that it passed, from the start of the
// range, or from its end in reverse: a write of a row past it is out of the
// reads, and a write of a row inside it is in them. A scan of several ranges
// that stops in the first reads no other range.
func TestAStoppedScanOfThePrimaryKeyReadsThePrefixThatItPassed(t *testing.T) {
	tbl := pageTestTable(t)
	m := newPageMemTxn()
	acct := statementAccount(t)
	for id := int64(1); id <= 300; id++ {
		row, err := codec.Encode(tbl, []types.Value{types.Int64Value(id), types.Int64Value(1000 + id), types.StringValue("p")})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(m, acct, &tbl, "VALUES", rowwrite.Change{New: checkedRow(t, tbl, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	key := func(id int64) []byte {
		k, err := tbl.RowKey([]types.Value{types.Int64Value(id)})
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	// covered reports whether the reads of the scan hold the key k.
	covered := func(k []byte) bool {
		return slices.ContainsFunc(m.recordedRanges, func(r [2][]byte) bool {
			return bytes.Compare(r[0], k) <= 0 && (r[1] == nil || bytes.Compare(k, r[1]) < 0)
		})
	}
	scan := func(r Range, reverse bool, limit int) []int64 {
		t.Helper()
		m.recordedRanges, m.recordedKeys = nil, nil
		var ids []int64
		do := Scan
		if reverse {
			do = ScanReverse
		}
		if err := do(source.TransactionalScan(m, m), acct, tbl, r, nil, codec.Every(), nil, func(row codec.Row, _ int) (bool, error) {
			ids = append(ids, row.Values[0].AsInt64())
			return len(ids) < limit, nil
		}); err != nil {
			t.Fatal(err)
		}
		return ids
	}
	pk := Range{Key: catalog.PKKey()}
	if ids := scan(pk, false, 5); !slices.Equal(ids, []int64{1, 2, 3, 4, 5}) || len(m.recordedRanges) != 1 || !covered(key(1)) || !covered(key(5)) || covered(key(6)) || covered(codec.KeyAfter(key(5))) {
		t.Errorf("ORDER BY id LIMIT 5 gives %v, and reads %x", ids, m.recordedRanges)
	}
	if ids := scan(pk, true, 5); !slices.Equal(ids, []int64{300, 299, 298, 297, 296}) || len(m.recordedRanges) != 1 || !covered(key(300)) || !covered(key(296)) || covered(key(295)) {
		t.Errorf("ORDER BY id DESC LIMIT 5 gives %v, and reads %x", ids, m.recordedRanges)
	}
	// A key between two rows inside the prefix is in the reads, as an
	// insert there is.
	if ids := scan(pk, false, 5); len(ids) != 5 || !covered(codec.KeyAfter(key(3))) {
		t.Errorf("ORDER BY id LIMIT 5 reads %x, which do not hold a key between the rows 3 and 4", m.recordedRanges)
	}
	in := Range{Key: pk.Key, Columns: []Column{{Equal: [][]types.Value{{types.Int64Value(200), types.Int64Value(1), types.Int64Value(100)}}}}}
	if ids := scan(in, false, 1); !slices.Equal(ids, []int64{1}) || len(m.recordedRanges) != 1 || !covered(key(1)) || covered(key(100)) || covered(key(200)) {
		t.Errorf("id IN (1, 100, 200) ORDER BY id LIMIT 1 gives %v, and reads %x, want the range of 1 alone", ids, m.recordedRanges)
	}
	if ids := scan(in, true, 1); !slices.Equal(ids, []int64{200}) || len(m.recordedRanges) != 1 || !covered(key(200)) || covered(key(100)) || covered(key(1)) {
		t.Errorf("id IN (1, 100, 200) ORDER BY id DESC LIMIT 1 gives %v, and reads %x, want the range of 200 alone", ids, m.recordedRanges)
	}
	bounded := Range{Key: pk.Key, Columns: []Column{{Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(100)}}}}}
	if ids := scan(bounded, false, 5); !slices.Equal(ids, []int64{101, 102, 103, 104, 105}) || covered(key(100)) || !covered(key(101)) || !covered(key(105)) || covered(key(106)) {
		t.Errorf("WHERE id > 100 LIMIT 5 gives %v, and reads %x", ids, m.recordedRanges)
	}
}

// A scan through the entries of a unique constraint that LIMIT stops reads
// the entries up to and including the last that it passed, and the key of
// the row of each entry that it passed. A scan whose entries hold each
// column that the caller reads reads the entries alone.
func TestAStoppedScanOfAUniqueConstraintReadsThePrefixThatItPassed(t *testing.T) {
	tbl := pageTestTable(t)
	m := newPageMemTxn()
	acct := statementAccount(t)
	for id := int64(1); id <= 50; id++ {
		row, err := codec.Encode(tbl, []types.Value{types.Int64Value(id), types.Int64Value(1000 - id), types.StringValue("p")})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(m, acct, &tbl, "VALUES", rowwrite.Change{New: checkedRow(t, tbl, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	e, err := tbl.EntryKeysOf(catalog.UniqueKey(tbl.Def.Uniques[0].ID))
	if err != nil {
		t.Fatal(err)
	}
	// covered reports whether the reads of the scan hold a key of an entry
	// of the value k.
	covered := func(k int64) bool {
		sp, err := e.Span([]types.Value{types.Int64Value(k)})
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(m.recordedRanges, func(r [2][]byte) bool {
			return bytes.Compare(r[0], sp.End) < 0 && (r[1] == nil || bytes.Compare(sp.Start, r[1]) < 0)
		})
	}
	r := Range{Key: catalog.UniqueKey(tbl.Def.Uniques[0].ID)}
	for _, c := range []struct {
		reverse bool
		cols    []int
		ks      []int64
		past    int64
		rows    int
	}{
		{ks: []int64{950, 951, 952, 953, 954}, past: 955, rows: 5},
		{reverse: true, ks: []int64{999, 998, 997, 996, 995}, past: 994, rows: 5},
		{cols: []int{0, 1}, ks: []int64{950, 951, 952, 953, 954}, past: 955},
		{reverse: true, cols: []int{0, 1}, ks: []int64{999, 998, 997, 996, 995}, past: 994},
	} {
		m.recordedRanges, m.recordedKeys = nil, nil
		var ks []int64
		do := Scan
		if c.reverse {
			do = ScanReverse
		}
		if err := do(source.TransactionalScan(m, m), acct, tbl, r, c.cols, codec.Every(), nil, func(row codec.Row, _ int) (bool, error) {
			ks = append(ks, row.Values[1].AsInt64())
			return len(ks) < 5, nil
		}); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(ks, c.ks) || len(m.recordedRanges) != 1 || !covered(c.ks[0]) || !covered(c.ks[4]) || covered(c.past) {
			t.Errorf("a scan of k (reverse %t, columns %v) with LIMIT 5 gives %v, and reads %x", c.reverse, c.cols, ks, m.recordedRanges)
		}
		if len(m.recordedKeys) != c.rows {
			t.Errorf("a scan of k (reverse %t, columns %v) with LIMIT 5 reads %d rows, want %d", c.reverse, c.cols, len(m.recordedKeys), c.rows)
		}
	}
}
