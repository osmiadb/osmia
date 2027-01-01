package access

import (
	"bytes"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// uniqueTable returns the table public.items (id INT64, u Nullable(INT64),
// a INT64, b Nullable(INT64), s INT64), PRIMARY KEY (id), UNIQUE uq_u (u),
// UNIQUE uq_ab (a, b), INDEX (s).
func uniqueTable(t *testing.T) codec.Table {
	t.Helper()
	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	def := catalog.NewTable(41)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "u", Type: nullInt},
		{Name: "a", Type: types.Of(types.Int64)},
		{Name: "b", Type: nullInt},
		{Name: "s", Type: types.Of(types.Int64)},
	} {
		if _, err := def.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddUnique("uq_u", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddUnique("uq_ab", []catalog.ColumnID{3, 4}); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddIndex(5); err != nil {
		t.Fatal(err)
	}
	return codec.Prepare(catalog.TableRef{Def: def, Name: "public.items"})
}

// uniqueKey returns the key of the UNIQUE constraint name of tbl.
func uniqueKey(t *testing.T, tbl codec.Table, name string) catalog.Key {
	t.Helper()
	for _, u := range tbl.Def.Uniques {
		if u.Name == name {
			return catalog.UniqueKey(u.ID)
		}
	}
	t.Fatalf("no UNIQUE constraint %s", name)
	return catalog.Key{}
}

// A BitmapUnique leaf matches the rows of the entries of its ranges, NULL
// for IS NULL too, and under NOT the rows that it does not match whose
// first column is not NULL, or every row for IN (<query>) with no value:
// the same rows as the 3-valued value of its condition on each row, written
// before the statement or by it. It reads the entries of the constraint,
// and no key of a row: under NOT, every entry of the constraint for the
// tenant once, and the live rows, and for IN (<query>) with no value the
// live rows alone.
func TestABitmapUniqueLeafMatchesItsCondition(t *testing.T) {
	tbl := uniqueTable(t)
	m := newBitmapMemTxn()
	type row struct {
		id    int64
		rowID uint64
		u, b  types.Value
		a     int64
	}
	var rows []row
	add := func(id int64, u types.Value, a int64, b types.Value) {
		r := encoded(t, tbl, []types.Value{types.Int64Value(id), u, types.Int64Value(a), b, types.Int64Value(id % 3)})
		if err := rowwrite.Apply(m, statement(t), &tbl, "VALUES", rowwrite.Change{New: checkedRow(t, tbl, r.Values)}); err != nil {
			t.Fatal(err)
		}
		stored, err := tbl.DecodeStored(r.Key(), m.keys[string(r.Key())])
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row{id: id, rowID: uint64(stored.RowID()), u: u, a: a, b: b})
	}
	for id := range int64(24) {
		u := types.Int64Value(id * 10)
		if id%4 == 0 {
			u = types.Null()
		}
		b := types.Int64Value(id % 5)
		if id%6 == 1 {
			b = types.Null()
		}
		add(id, u, id/5, b)
	}
	uq, ab := uniqueKey(t, tbl, "uq_u"), uniqueKey(t, tbl, "uq_ab")
	i64 := types.Int64Value
	type truth int8
	const (
		isFalse truth = iota
		isUnknown
		isTrue
	)
	for _, c := range []struct {
		name  string
		rng   Range
		empty bool
		// nullFalse is true for a condition that is FALSE on the rows whose
		// u is NULL when it has no value.
		nullFalse bool
		// holds is the 3-valued value of the condition on a row.
		holds func(r row) truth
	}{
		{"u = 50", Range{Key: uq, Columns: []Column{{Equal: [][]types.Value{{i64(50)}}}}}, false, false, func(r row) truth {
			if r.u.IsNull() {
				return isUnknown
			}
			if types.Equal(r.u, i64(50)) {
				return isTrue
			}
			return isFalse
		}},
		{"u IN (10, 70, 999)", Range{Key: uq, Columns: []Column{{Equal: [][]types.Value{{i64(10), i64(70), i64(999)}}}}}, false, false, func(r row) truth {
			if r.u.IsNull() {
				return isUnknown
			}
			if slices.ContainsFunc([]types.Value{i64(10), i64(70), i64(999)}, func(v types.Value) bool { return types.Equal(v, r.u) }) {
				return isTrue
			}
			return isFalse
		}},
		{"u IS NULL", Range{Key: uq, Columns: []Column{{Equal: [][]types.Value{{types.Null()}}}}}, false, false, func(r row) truth {
			if r.u.IsNull() {
				return isTrue
			}
			return isFalse
		}},
		{"u > 100 AND u <= 190", Range{Key: uq, Columns: []Column{{
			Lower: []scanplan.Bound[types.Value]{{Value: i64(100)}},
			Upper: []scanplan.Bound[types.Value]{{Value: i64(190), Inclusive: true}},
		}}}, false, false, func(r row) truth {
			if r.u.IsNull() {
				return isUnknown
			}
			if v := r.u.AsInt64(); v > 100 && v <= 190 {
				return isTrue
			}
			return isFalse
		}},
		{"has([], u)", Range{Key: uq, Columns: []Column{{}}}, true, false, func(r row) truth {
			if r.u.IsNull() {
				return isUnknown
			}
			return isFalse
		}},
		{"u IN (<query with no row>)", Range{Key: uq, Columns: []Column{{}}}, true, true, func(row) truth {
			return isFalse
		}},
	} {
		match := KeyMatch(KeyMatchRange{Range: c.rng})
		if c.empty {
			if c.nullFalse {
				match = KeyMatchEmptyFalse{}
			} else {
				match = KeyMatchEmptyNullUnknown{}
			}
		}
		leaf := UniquePred{Key: uq, Source: namedSource("uq_u"), Match: match}
		for _, not := range []bool{false, true} {
			var e BitmapPredicate = leaf
			want := isTrue
			if not {
				e, want = NotPred{Child: leaf}, isFalse
			}
			m.resetCounters()
			res, err := EvalBitmap(source.TransactionalScan(m, m), statement(t), tbl, e)
			if err != nil {
				t.Fatalf("%s (NOT %v): %v", c.name, not, err)
			}
			var got, exp []uint64
			res.Rows.ForEach(func(id uint64) bool { got = append(got, id); return true })
			for _, r := range rows {
				if c.holds(r) == want {
					exp = append(exp, r.rowID)
				}
			}
			slices.Sort(exp)
			if !slices.Equal(got, exp) {
				t.Errorf("%s (NOT %v) gives the rows %v, want %v", c.name, not, got, exp)
			}
			switch {
			case c.empty && !not:
				// An empty range reads nothing for TRUE.
				if len(m.reads) != 0 {
					t.Errorf("%s reads %v, want nothing", c.name, m.reads)
				}
			case c.nullFalse:
				// FALSE is every live row, whatever the entries hold.
				if len(m.reads) != 1 || !isKind(m.reads[0], keys.RowIdMap) {
					t.Errorf("%s (NOT %v) reads %v, want row_id_map alone", c.name, not, m.reads)
				}
			default:
				checkUniqueReads(t, fmt.Sprintf("%s (NOT %v)", c.name, not), m, not)
				checkReadOnce(t, fmt.Sprintf("%s (NOT %v)", c.name, not), m)
			}
			if not && !c.nullFalse {
				uqID, ok := uq.Unique()
				if !ok {
					t.Fatalf("expected unique key, got %+v", uq)
				}
				all, err := tablekey.UniqueEntryValuesSpan(41, uqID, keyspace.NoTenant(), nil)
				if err != nil {
					t.Fatal(err)
				}
				if !coversSpan(m.reads, all) {
					t.Errorf("%s under NOT reads %v, which does not cover every entry of uq_u", c.name, m.reads)
				}
			}
			res.Release()
		}
	}

	// A composite prefix of uq_ab: a = 1 AND b >= 2, and a = 2 AND b IS NULL,
	// with a row that the statement writes.
	add(100, i64(5), 2, types.Null())
	for _, c := range []struct {
		name string
		rng  Range
		want func(r row) bool
	}{
		{"a = 1 AND b >= 2", Range{Key: ab, Columns: []Column{{Equal: [][]types.Value{{i64(1)}}}, {Lower: []scanplan.Bound[types.Value]{{Value: i64(2), Inclusive: true}}}}}, func(r row) bool {
			return r.a == 1 && !r.b.IsNull() && r.b.AsInt64() >= 2
		}},
		{"a = 2 AND b IS NULL", Range{Key: ab, Columns: []Column{{Equal: [][]types.Value{{i64(2)}}}, {Equal: [][]types.Value{{types.Null()}}}}}, func(r row) bool {
			return r.a == 2 && r.b.IsNull()
		}},
	} {
		m.resetCounters()
		res, err := EvalBitmap(source.TransactionalScan(m, m), statement(t), tbl, UniquePred{Key: ab, Source: namedSource("uq_ab"), Match: KeyMatchRange{Range: c.rng}})
		if err != nil {
			t.Fatal(err)
		}
		var got, exp []uint64
		res.Rows.ForEach(func(id uint64) bool { got = append(got, id); return true })
		for _, r := range rows {
			if c.want(r) {
				exp = append(exp, r.rowID)
			}
		}
		slices.Sort(exp)
		if !slices.Equal(got, exp) || len(exp) == 0 {
			t.Errorf("%s gives the rows %v, want %v", c.name, got, exp)
		}
		checkUniqueReads(t, c.name, m, false)
		res.Release()
	}

	// A leaf of several columns under NOT is a defect of the plan.
	_, err := EvalBitmap(source.TransactionalScan(m, m), statement(t), tbl, NotPred{Child: UniquePred{
		Key:    ab,
		Source: namedSource("uq_ab"),
		Match:  KeyMatchRange{Range: Range{Key: ab, Columns: []Column{{Equal: [][]types.Value{{i64(1)}}}, {Equal: [][]types.Value{{i64(2)}}}}}},
	}})
	if err == nil {
		t.Error("a BitmapUnique of two columns under NOT gives no error")
	}
}

// checkUniqueReads checks that the reads of m are reads of the entries of
// the unique constraints alone, and, under NOT, of row_id_map too: no key of
// a row. The read of the row of an entry adds nothing to the reads.
func checkUniqueReads(t *testing.T, what string, m *bitmapMemTxn, not bool) {
	t.Helper()
	kinds := map[keys.Kind]bool{}
	for _, r := range m.reads {
		k, _ := keys.KindOf(r.Lower)
		kinds[k] = true
	}
	if !kinds[keys.UniqueEntry] || kinds[keys.TableRow] || kinds[keys.RowIdMap] != not || len(kinds) != map[bool]int{false: 1, true: 2}[not] {
		t.Errorf("%s reads the kinds of keys %v, want unique_entry, and row_id_map under NOT", what, kinds)
	}
	if len(m.getCounts) != 0 {
		t.Errorf("%s gets %d keys, which adds them to the reads", what, len(m.getCounts))
	}
}

// checkReadOnce checks that the ranges of the entries that m reads do not
// overlap, and that m looks up the row of each entry once: the leaf scans
// no entry twice.
func checkReadOnce(t *testing.T, what string, m *bitmapMemTxn) {
	t.Helper()
	var rs []commitrequest.Range
	for _, r := range m.reads {
		if isKind(r, keys.UniqueEntry) {
			rs = append(rs, r)
		}
	}
	slices.SortFunc(rs, func(a, b commitrequest.Range) int { return bytes.Compare(a.Lower, b.Lower) })
	for i := 1; i < len(rs); i++ {
		if rs[i-1].Upper == nil || bytes.Compare(rs[i-1].Upper, rs[i].Lower) > 0 {
			t.Errorf("%s reads the overlapping ranges %v and %v", what, rs[i-1], rs[i])
		}
	}
	for key, n := range m.lookupCounts {
		if n > 1 {
			t.Errorf("%s looks up the row %x %d times", what, key, n)
		}
	}
}

// isKind reports whether the range r begins with a key of the kind k.
func isKind(r commitrequest.Range, k keys.Kind) bool {
	got, _ := keys.KindOf(r.Lower)
	return got == k
}

// coversSpan reports whether the union of the ranges reads holds each key
// of s.
func coversSpan(reads []commitrequest.Range, s keyspace.Span) bool {
	rs := slices.Clone(reads)
	slices.SortFunc(rs, func(a, b commitrequest.Range) int { return bytes.Compare(a.Lower, b.Lower) })
	at := s.Start
	for _, r := range rs {
		if bytes.Compare(r.Lower, at) > 0 {
			break
		}
		if r.Upper == nil || bytes.Compare(r.Upper, at) > 0 {
			at = r.Upper
			if at == nil {
				return true
			}
		}
	}
	return bytes.Compare(at, s.End) >= 0
}

// A condition IN (<query>) on the UNIQUE constraint of a target with no
// bitmap index is FALSE on every row of the target when the query gives no
// row: the rows whose column is NULL too. A condition whose range is empty
// for another reason is FALSE on the rows whose column is not NULL alone.
func TestAnEmptyInOnAUniqueTargetIsFalseOnEveryRow(t *testing.T) {
	def := catalog.NewTable(61)
	nullable, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []catalog.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "u", Type: nullable}} {
		if _, err := def.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddUnique("t_u_key", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.t"})
	m := newPageMemTxn()
	acct := statementAccount(t)
	for _, r := range [][]types.Value{
		{types.Int64Value(1), types.Int64Value(10)},
		{types.Int64Value(2), types.Null()},
		{types.Int64Value(3), types.Int64Value(30)},
	} {
		row, err := codec.Encode(tbl, r)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(m, acct, &tbl, "VALUES", rowwrite.Change{New: checkedRow(t, tbl, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	key := catalog.UniqueKey(def.Uniques[0].ID)
	for _, c := range []struct {
		name string
		pred UniqueTargetPred
		want []int64
	}{
		{name: "IN (<empty query>)", pred: UniqueTargetPred{Key: key, Match: KeyMatchEmptyFalse{}}, want: []int64{1, 2, 3}},
		{name: "an empty range", pred: UniqueTargetPred{Key: key, Match: KeyMatchEmptyNullUnknown{}}, want: []int64{1, 3}},
	} {
		scope := acct.Scope()
		truePKs, falsePKs, err := evalUniqueTargetPKs(source.TransactionalScan(m, m), acct, scope, tbl, c.pred, true, true, nil)
		scope.Release()
		if err != nil {
			t.Fatal(err)
		}
		var got []int64
		for _, pk := range falsePKs {
			got = append(got, pk[0].AsInt64())
		}
		slices.Sort(got)
		if len(truePKs) != 0 || !slices.Equal(got, c.want) {
			t.Errorf("%s is TRUE on %v and FALSE on %v, want TRUE on none and FALSE on %v", c.name, truePKs, got, c.want)
		}
	}
}
