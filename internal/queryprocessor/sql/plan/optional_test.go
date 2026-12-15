package plan

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// optionalReads returns, for each read of p in its order, whether only
// OPTIONAL terms make it.
func optionalReads(p Plan) []bool {
	var out []bool
	for _, r := range Reads(p) {
		out = append(out, r.Optional)
	}
	return out
}

// The subtree of an OPTIONAL term stays apart from the required terms: a
// range of the same column does not merge with it, and its Optional names
// the item. A read that only OPTIONAL terms use is Optional. A plan whose
// request can leave out each term reads the primary key too. The direct
// read of a primary key takes only required terms.
func TestTheBitmapOfAnOptionalTermStaysApart(t *testing.T) {
	tbl := keyed(t)
	for _, tc := range []struct {
		sql      string
		reads    string
		optional []bool
		items    []int
	}{
		{"SELECT * FROM t WHERE d >= $x AND OPTIONAL (d <= $y)", "TABLE public.t INDEX d (d)", []bool{false}, []int{0, 1}},
		{"SELECT * FROM t WHERE f = 1 AND OPTIONAL (d = $x)", "TABLE public.t INDEX d (d); TABLE public.t INDEX f (f)", []bool{true, false}, []int{0, 1}},
		{"SELECT * FROM t WHERE OPTIONAL (d = $x) AND OPTIONAL (f = $y)", "TABLE public.t PRIMARY_KEY (); TABLE public.t INDEX d (d); TABLE public.t INDEX f (f)", []bool{false, true, true}, []int{1, 2}},
		{"SELECT * FROM t WHERE OPTIONAL (d = $x AND f = $y)", "TABLE public.t PRIMARY_KEY (); TABLE public.t INDEX d (d); TABLE public.t INDEX f (f)", []bool{false, true, true}, nil},
		{"SELECT * FROM t WHERE a = 1 AND b = 'x' AND OPTIONAL (d = $x)", "TABLE public.t PRIMARY_KEY (a, b)", []bool{false}, nil},
		{"SELECT * FROM t WHERE a > 1 AND OPTIONAL (d = $x)", "TABLE public.t PRIMARY_KEY (a); TABLE public.t INDEX d (d)", []bool{false, true}, []int{0, 1}},
	} {
		p := planOf(t, tbl, tc.sql, nil)
		if got := formatReads(Reads(p)); got != tc.reads {
			t.Errorf("Reads(%s) = %q, want %q", tc.sql, got, tc.reads)
		}
		if got := optionalReads(p); !slices.Equal(got, tc.optional) {
			t.Errorf("the reads of %s are Optional %v, want %v", tc.sql, got, tc.optional)
		}
		bm := Scans(p)[0].Bitmap
		if tc.items == nil {
			continue
		}
		if bm == nil || bm.Where == nil || bm.Where.Kind != scanplan.BitmapAnd {
			t.Fatalf("the bitmap of %s = %+v, want an AND", tc.sql, bm)
		}
		var items []int
		for _, ch := range bm.Where.Children {
			items = append(items, ch.Optional)
		}
		if !slices.Equal(items, tc.items) {
			t.Errorf("the children of the AND of %s have the items %v, want %v", tc.sql, items, tc.items)
		}
	}
}

// IS NOT DISTINCT FROM on a column with an index holds its equality leaf
// and its IS NULL leaf, and is Exact under NOT. has(<array>, <column>)
// reads the index of the column, or the primary key by the elements of the
// array.
func TestIsNotDistinctFromAndHasOfAnArrayNarrowTheirColumn(t *testing.T) {
	tbl := keyed(t)
	for _, tc := range []struct {
		sql   string
		reads string
		check func(e *BitmapExpr) bool
	}{
		{"SELECT * FROM t WHERE d IS NOT DISTINCT FROM $x", "TABLE public.t INDEX d (d)", func(e *BitmapExpr) bool {
			return e.Kind == scanplan.BitmapNotDistinct && !e.Exact && e.Children[0].Kind == scanplan.BitmapEq && e.Children[1].Kind == scanplan.BitmapIsNull
		}},
		{"SELECT * FROM t WHERE $x IS NOT DISTINCT FROM d", "TABLE public.t INDEX d (d)", func(e *BitmapExpr) bool { return e.Kind == scanplan.BitmapNotDistinct }},
		{"SELECT * FROM t WHERE NOT (d IS NOT DISTINCT FROM $x)", "TABLE public.t INDEX d (d)", func(e *BitmapExpr) bool {
			return e.Kind == scanplan.BitmapNot && e.Children[0].Kind == scanplan.BitmapNotDistinct && e.Children[0].Exact
		}},
		{"SELECT * FROM t WHERE has($x, f)", "TABLE public.t INDEX f (f)", func(e *BitmapExpr) bool { return e.Kind == scanplan.BitmapInArray }},
		{"SELECT * FROM t WHERE has($x, a) AND f = 1", "TABLE public.t PRIMARY_KEY (a); TABLE public.t INDEX f (f)", func(e *BitmapExpr) bool {
			return e.Kind == scanplan.BitmapAnd && slices.ContainsFunc(e.Children, func(ch *BitmapExpr) bool {
				return ch.Kind == scanplan.BitmapPK && len(ch.KeyRange.Columns) == 1 && len(ch.KeyRange.Columns[0].Arrays) == 1
			})
		}},
		{"SELECT * FROM t WHERE has(e, 'x')", "TABLE public.t INDEX e (e)", func(e *BitmapExpr) bool { return e.Kind == scanplan.BitmapHas }},
		{"SELECT * FROM t WHERE g IS NOT DISTINCT FROM $x", "TABLE public.t PRIMARY_KEY ()", nil},
		{"SELECT * FROM t WHERE has($x, g)", "TABLE public.t PRIMARY_KEY ()", nil},
	} {
		p := planOf(t, tbl, tc.sql, nil)
		if got := formatReads(Reads(p)); got != tc.reads {
			t.Errorf("Reads(%s) = %q, want %q", tc.sql, got, tc.reads)
		}
		if tc.check == nil {
			continue
		}
		if bm := Scans(p)[0].Bitmap; bm == nil || !tc.check(bm.Where) {
			t.Errorf("the bitmap of %s = %+v, which is not the planned form", tc.sql, bm)
		}
	}
}

// IS NOT DISTINCT FROM on the leading column of the primary key of a table
// with an index on another column narrows the range of the key, as on a
// table without indexes: the longest prefix of a key wins. Under OPTIONAL,
// the range cannot hold it, and the bitmap plan reads it.
func TestIsNotDistinctFromOnTheLeadingKeyColumnNarrowsTheRange(t *testing.T) {
	tbl := catalog.NewTable(7)
	for _, name := range []string{"a", "b", "u1", "u2", "c"} {
		if _, err := tbl.AddColumn(name, types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddUnique("u_12", []catalog.ColumnID{3, 4}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddIndex(5); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		sql    string
		reads  string
		bitmap bool
	}{
		{"SELECT * FROM t WHERE a IS NOT DISTINCT FROM $x", "TABLE public.t PRIMARY_KEY (a)", false},
		{"SELECT * FROM t WHERE a IS NOT DISTINCT FROM $x AND b > 1", "TABLE public.t PRIMARY_KEY (a, b)", false},
		{"SELECT * FROM t WHERE a IS NOT DISTINCT FROM 1 AND u1 = 2 AND u2 > 3", "TABLE public.t UNIQUE u_12 (u1, u2)", false},
		{"SELECT * FROM t WHERE OPTIONAL (a IS NOT DISTINCT FROM $x)", "TABLE public.t PRIMARY_KEY ()", true},
		{"SELECT * FROM t WHERE a IS NOT DISTINCT FROM $x AND c = 1", "TABLE public.t PRIMARY_KEY (a); TABLE public.t INDEX c (c)", true},
	} {
		p := planOf(t, tbl, tc.sql, nil)
		if got := formatReads(Reads(p)); got != tc.reads {
			t.Errorf("Reads(%s) = %q, want %q", tc.sql, got, tc.reads)
		}
		if bm := Scans(p)[0].Bitmap; (bm != nil) != tc.bitmap {
			t.Errorf("the bitmap of %s = %+v, want a bitmap plan: %v", tc.sql, bm, tc.bitmap)
		}
	}
}

// A primary key leaf of an OPTIONAL term, which the range of the top-level
// AND cannot hold, narrows the read of the primary key through the bitmap
// plan, and the read claims no narrowing: a run that omits the term reads
// every row by the primary key. has(<array>, <column>) on a column of a key
// reads the key as IN does. A folded range of the primary key keeps the
// arrays of has(<array>, <column>).
func TestAPrimaryKeyLeafOutsideTheRangeNarrowsTheRead(t *testing.T) {
	tbl := keyed(t)
	p := planOf(t, tbl, "SELECT * FROM t WHERE OPTIONAL (a = $x)", nil)
	if got := formatReads(Reads(p)); got != "TABLE public.t PRIMARY_KEY ()" {
		t.Errorf("Reads(OPTIONAL (a = $x)) = %q, want the primary key without narrowing", got)
	}
	if bm := Scans(p)[0].Bitmap; bm == nil || bm.Where == nil || bm.Where.Kind != scanplan.BitmapPK {
		t.Errorf("the bitmap of OPTIONAL (a = $x) = %+v, want a scanplan.BitmapPK leaf", bm)
	}
	for _, sql := range []string{"has(ARRAY[1, 3], a)", "has(NULL, a)"} {
		has, in := planOf(t, tbl, "SELECT * FROM t WHERE "+sql, nil), planOf(t, tbl, "SELECT * FROM t WHERE a IN (1, 3)", nil)
		if got, want := formatReads(Reads(has)), formatReads(Reads(in)); got != want {
			t.Errorf("Reads(%s) = %q, want %q as for IN", sql, got, want)
		}
		if s := Scans(has)[0]; s.Bitmap != nil || len(s.Range.Columns) != 1 || len(s.Range.Columns[0].Arrays) != 1 {
			t.Errorf("the scan of %s = %+v, want a range of the array", sql, s)
		}
	}
	const sql = "SELECT * FROM t WHERE has(ARRAY[1, 3], a) AND a > 0 AND f = 1"
	bm := Scans(planOf(t, tbl, sql, nil))[0].Bitmap
	if bm == nil || bm.Where == nil || bm.Where.Kind != scanplan.BitmapAnd {
		t.Fatalf("the bitmap of %s = %+v, want an AND", sql, bm)
	}
	i := slices.IndexFunc(bm.Where.Children, func(ch *BitmapExpr) bool { return ch.Kind == scanplan.BitmapPK })
	if i < 0 {
		t.Fatalf("the AND of %s has no scanplan.BitmapPK", sql)
	}
	if col := bm.Where.Children[i].KeyRange.Columns[0]; len(col.Arrays) != 1 || len(col.Lower) != 1 {
		t.Errorf("the scanplan.BitmapPK of %s has %d arrays and %d lower bounds, want 1 and 1", sql, len(col.Arrays), len(col.Lower))
	}
}
