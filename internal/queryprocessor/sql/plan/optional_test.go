package plan

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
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
		items    []opt.Val[bind.OptionalID]
	}{
		{"SELECT * FROM t WHERE d >= $x AND OPTIONAL (d <= $y)", "TABLE public.t INDEX d (d)", []bool{false}, []opt.Val[bind.OptionalID]{opt.None[bind.OptionalID](), opt.Some(bind.OptionalID(0))}},
		{"SELECT * FROM t WHERE f = 1 AND OPTIONAL (d = $x)", "TABLE public.t INDEX d (d); TABLE public.t INDEX f (f)", []bool{true, false}, []opt.Val[bind.OptionalID]{opt.None[bind.OptionalID](), opt.Some(bind.OptionalID(0))}},
		{"SELECT * FROM t WHERE OPTIONAL (d = $x) AND OPTIONAL (f = $y)", "TABLE public.t PRIMARY_KEY (); TABLE public.t INDEX d (d); TABLE public.t INDEX f (f)", []bool{false, true, true}, []opt.Val[bind.OptionalID]{opt.Some(bind.OptionalID(0)), opt.Some(bind.OptionalID(1))}},
		{"SELECT * FROM t WHERE OPTIONAL (d = $x AND f = $y)", "TABLE public.t PRIMARY_KEY (); TABLE public.t INDEX d (d); TABLE public.t INDEX f (f)", []bool{false, true, true}, nil},
		{"SELECT * FROM t WHERE a = 1 AND b = 'x' AND OPTIONAL (d = $x)", "TABLE public.t PRIMARY_KEY (a, b)", []bool{false}, nil},
		{"SELECT * FROM t WHERE a > 1 AND OPTIONAL (d = $x)", "TABLE public.t PRIMARY_KEY (a); TABLE public.t INDEX d (d)", []bool{false, true}, []opt.Val[bind.OptionalID]{opt.None[bind.OptionalID](), opt.Some(bind.OptionalID(0))}},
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
		and, ok := bm.Where.(*AndPred)
		if !ok {
			t.Fatalf("the bitmap of %s = %+v, want an AND", tc.sql, bm)
		}
		var items []opt.Val[bind.OptionalID]
		for _, ch := range and.Children {
			if o, ok := ch.(*OptionalPred); ok {
				items = append(items, opt.Some(o.Item))
			} else {
				items = append(items, opt.None[bind.OptionalID]())
			}
		}
		if !slices.Equal(items, tc.items) {
			t.Errorf("the children of the AND of %s have the items %v, want %v", tc.sql, items, tc.items)
		}
	}
}

// IS NOT DISTINCT FROM on a column with an index holds its equality leaf
// and its IS NULL leaf, and sets UnderNot under NOT. has(<array>, <column>)
// reads the index of the column, or the primary key by the elements of the
// array.
func TestIsNotDistinctFromAndHasOfAnArrayNarrowTheirColumn(t *testing.T) {
	tbl := keyed(t)
	for _, tc := range []struct {
		sql   string
		reads string
		check func(e BitmapPredicate) bool
	}{
		{"SELECT * FROM t WHERE d IS NOT DISTINCT FROM $x", "TABLE public.t INDEX d (d)", func(e BitmapPredicate) bool {
			nd, ok := e.(*NotDistinctPred)
			if !ok || nd.UnderNot {
				return false
			}
			_, eqOK := nd.Eq.(*EqPred)
			_, nullOK := nd.Null.(*IsNullPred)
			return eqOK && nullOK
		}},
		{"SELECT * FROM t WHERE $x IS NOT DISTINCT FROM d", "TABLE public.t INDEX d (d)", func(e BitmapPredicate) bool {
			_, ok := e.(*NotDistinctPred)
			return ok
		}},
		{"SELECT * FROM t WHERE NOT (d IS NOT DISTINCT FROM $x)", "TABLE public.t INDEX d (d)", func(e BitmapPredicate) bool {
			n, ok := e.(*NotPred)
			if !ok {
				return false
			}
			nd, ok := n.Child.(*NotDistinctPred)
			return ok && nd.UnderNot
		}},
		{"SELECT * FROM t WHERE has($x, f)", "TABLE public.t INDEX f (f)", func(e BitmapPredicate) bool {
			_, ok := e.(*InArrayPred)
			return ok
		}},
		{"SELECT * FROM t WHERE has($x, a) AND f = 1", "TABLE public.t PRIMARY_KEY (a); TABLE public.t INDEX f (f)", func(e BitmapPredicate) bool {
			and, ok := e.(*AndPred)
			return ok && slices.ContainsFunc(and.Children, func(ch BitmapPredicate) bool {
				pk, ok := ch.(*PKPred)
				return ok && len(pk.KeyRange.Columns) == 1 && len(pk.KeyRange.Columns[0].Arrays) == 1
			})
		}},
		{"SELECT * FROM t WHERE has(e, 'x')", "TABLE public.t INDEX e (e)", func(e BitmapPredicate) bool {
			_, ok := e.(*HasPred)
			return ok
		}},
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
	if bm := Scans(p)[0].Bitmap; bm == nil {
		t.Errorf("the bitmap of OPTIONAL (a = $x) = nil, want an *OptionalPred(*PKPred)")
	} else if o, ok := bm.Where.(*OptionalPred); !ok {
		t.Errorf("the bitmap of OPTIONAL (a = $x) = %T, want *OptionalPred", bm.Where)
	} else if _, ok := o.Pred.(*PKPred); !ok {
		t.Errorf("the bitmap of OPTIONAL (a = $x).Pred = %T, want *PKPred", o.Pred)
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
	if bm == nil {
		t.Fatalf("the bitmap of %s = nil, want an AND", sql)
	}
	and, ok := bm.Where.(*AndPred)
	if !ok {
		t.Fatalf("the bitmap of %s = %+v, want an AND", sql, bm)
	}
	var pk *PKPred
	for _, ch := range and.Children {
		if p, ok := ch.(*PKPred); ok {
			pk = p
			break
		}
	}
	if pk == nil {
		t.Fatalf("the AND of %s has no *PKPred", sql)
	}
	if col := pk.KeyRange.Columns[0]; len(col.Arrays) != 1 || len(col.Lower) != 1 {
		t.Errorf("the *PKPred of %s has %d arrays and %d lower bounds, want 1 and 1", sql, len(col.Arrays), len(col.Lower))
	}
}
