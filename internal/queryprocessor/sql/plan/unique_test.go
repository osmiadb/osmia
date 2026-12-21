package plan

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// uniques returns the table public.t (id INT64, u1 Nullable(INT64), v INT64,
// u2 Nullable(INT64), w INT64, x INT64), PRIMARY KEY (id), UNIQUE zz_u1 (u1),
// UNIQUE aa_u1v (u1, v), UNIQUE mm_u2 (u2), INDEX (w), INDEX (x).
func uniques(t *testing.T) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(12)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "u1", Type: nullable(t, types.Of(types.Int64))},
		{Name: "v", Type: types.Of(types.Int64)},
		{Name: "u2", Type: nullable(t, types.Of(types.Int64))},
		{Name: "w", Type: types.Of(types.Int64)},
		{Name: "x", Type: types.Of(types.Int64)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	for _, u := range []struct {
		name string
		cols []catalog.ColumnID
	}{{"zz_u1", []catalog.ColumnID{2}}, {"aa_u1v", []catalog.ColumnID{2, 3}}, {"mm_u2", []catalog.ColumnID{4}}} {
		if _, err := tbl.AddUnique(u.name, u.cols); err != nil {
			t.Fatal(err)
		}
	}
	for _, col := range []catalog.ColumnID{5, 6} {
		if _, err := tbl.AddIndex(col); err != nil {
			t.Fatal(err)
		}
	}
	return tbl
}

// A single '=' on every column of a UNIQUE constraint reads by the
// constraint alone, whatever indexes WHERE and ORDER BY use. Otherwise a
// condition on the first column of a UNIQUE constraint narrows the bitmap
// of the rows as a read of the constraint: the one that narrows the most
// columns, then the first by name. EXPLAIN gives the read of the primary
// key, then those of the UNIQUE constraints by name, then those of the
// indexes by name.
func TestAUniqueConstraintNarrowsAReadOfIndexes(t *testing.T) {
	tbl := uniques(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT * FROM t WHERE u1 = 1 AND w = 2", "TABLE public.t UNIQUE zz_u1 (u1)"},
		{"SELECT * FROM t WHERE u1 = 1 AND v = 3 AND w = 2", "TABLE public.t UNIQUE aa_u1v (u1, v)"},
		{"SELECT * FROM t WHERE w = 2 AND u2 = 5 ORDER BY x DESC", "TABLE public.t UNIQUE mm_u2 (u2)"},
		{"SELECT * FROM t WHERE id = 1 AND u2 = 5", "TABLE public.t PRIMARY_KEY (id)"},
		{"SELECT * FROM t WHERE u1 > 1 AND w = 2", "TABLE public.t UNIQUE aa_u1v (u1); TABLE public.t INDEX w (w)"},
		{"SELECT * FROM t WHERE u1 IN (1, 3) AND v > 3 AND w = 2", "TABLE public.t UNIQUE aa_u1v (u1, v); TABLE public.t INDEX w (w)"},
		{"SELECT * FROM t WHERE u1 IN (1, 2) AND w = 2", "TABLE public.t UNIQUE aa_u1v (u1); TABLE public.t INDEX w (w)"},
		{"SELECT * FROM t WHERE (u2 = 1 OR u1 = 2) AND w = 2", "TABLE public.t UNIQUE aa_u1v (u1); TABLE public.t UNIQUE mm_u2 (u2); TABLE public.t INDEX w (w)"},
		{"SELECT * FROM t WHERE u2 = 1 OR w = 2", "TABLE public.t UNIQUE mm_u2 (u2); TABLE public.t INDEX w (w)"},
		{"SELECT * FROM t WHERE (u2 = 1 OR id = 2) AND x > 0", "TABLE public.t PRIMARY_KEY (id); TABLE public.t UNIQUE mm_u2 (u2); TABLE public.t INDEX x (x)"},
		{"SELECT * FROM t WHERE NOT (u2 = 1) AND w = 3", "TABLE public.t UNIQUE mm_u2 (u2); TABLE public.t INDEX w (w)"},
		{"SELECT * FROM t WHERE u2 IS NULL AND w = 3", "TABLE public.t UNIQUE mm_u2 (u2); TABLE public.t INDEX w (w)"},
		{"SELECT * FROM t WHERE u2 IS NOT DISTINCT FROM 4 AND w = 3", "TABLE public.t UNIQUE mm_u2 (u2); TABLE public.t INDEX w (w)"},
		{"SELECT * FROM t WHERE u2 BETWEEN 1 AND 9 ORDER BY w", "TABLE public.t UNIQUE mm_u2 (u2); TABLE public.t INDEX w ()"},
		{"SELECT * FROM t WHERE u2 IN (SELECT 1) AND w = 3", "TABLE public.t UNIQUE mm_u2 (u2); TABLE public.t INDEX w (w)"},
		// A condition on a UNIQUE constraint alone reads by the constraint.
		{"SELECT * FROM t WHERE u2 > 1", "TABLE public.t UNIQUE mm_u2 (u2)"},
		{"SELECT * FROM t WHERE u2 IN (1, 2)", "TABLE public.t UNIQUE mm_u2 (u2)"},
	} {
		if got := formatReads(Reads(planOf(t, tbl, c.sql, nil))); got != c.want {
			t.Errorf("Reads(%q) = %q, want %q", c.sql, got, c.want)
		}
	}

	// The UniquePred leaves carry the constraint, the first column, and
	// the number of the columns that they narrow.
	p := planOf(t, tbl, "SELECT * FROM t WHERE u1 IN (1, 3) AND v > 3 AND (w = 2 OR u2 = 7)", nil)
	bp := Scans(p)[0].Bitmap
	var leaves []*UniquePred
	var walk func(e BitmapPredicate)
	walk = func(e BitmapPredicate) {
		MatchBitmapPredicate(e, BitmapPredicateCases[struct{}]{
			Unique: func(u *UniquePred) struct{} {
				leaves = append(leaves, u)
				return struct{}{}
			},
			And: func(a *AndPred) struct{} {
				for _, ch := range a.Children {
					walk(ch)
				}
				return struct{}{}
			},
			Or: func(o *OrPred) struct{} {
				for _, ch := range o.Children {
					walk(ch)
				}
				return struct{}{}
			},
			Not:          func(n *NotPred) struct{} { walk(n.Child); return struct{}{} },
			Optional:     func(o *OptionalPred) struct{} { walk(o.Pred); return struct{}{} },
			Eq:           func(*EqPred) struct{} { return struct{}{} },
			In:           func(*InPred) struct{} { return struct{}{} },
			InQuery:      func(*InQueryPred) struct{} { return struct{}{} },
			InArray:      func(*InArrayPred) struct{} { return struct{}{} },
			Range:        func(*RangePred) struct{} { return struct{}{} },
			IsNull:       func(*IsNullPred) struct{} { return struct{}{} },
			Has:          func(*HasPred) struct{} { return struct{}{} },
			HasAny:       func(*HasAnyPred) struct{} { return struct{}{} },
			HasAll:       func(*HasAllPred) struct{} { return struct{}{} },
			PK:           func(*PKPred) struct{} { return struct{}{} },
			Link:         func(*LinkPred) struct{} { return struct{}{} },
			NotDistinct:  func(*NotDistinctPred) struct{} { return struct{}{} },
			TupleInQuery: func(*TupleInQueryPred) struct{} { return struct{}{} },
			SemiJoin:     func(*SemiJoinPred) struct{} { return struct{}{} },
		})
	}
	walk(bp.Where)
	type leaf struct {
		name string
		pos  catalog.ColPos
		cols int
	}
	var got []leaf
	for _, e := range leaves {
		_, name, _ := catalog.KeyName(tbl, e.Key, 0)
		got = append(got, leaf{name, e.Pos, e.KeyRangeCols})
		if e.Source == nil || e.Source.Key != e.Key || !slices.Contains(bp.Uniques, e.Source) {
			t.Errorf("the leaf of %s has the read %+v, not a read of its constraint in the plan", name, e.Source)
		}
	}
	slices.SortFunc(got, func(a, b leaf) int { return strings.Compare(a.name, b.name) })
	if want := []leaf{{"aa_u1v", 1, 2}, {"mm_u2", 3, 1}}; !slices.Equal(got, want) {
		t.Errorf("the BitmapUnique leaves are %v, want %v", got, want)
	}
}

// A scan whose rows a Sort or a heap page orders reads no index of ORDER
// BY: only an order by indexed columns, followed by the rest of the primary
// key when paginated, takes the rows in the order of the indexes.
func TestAScanThatIsNotInTheOrderOfAnIndexReadsNoIndexOfTheOrder(t *testing.T) {
	tbl := uniques(t)
	for _, c := range []struct {
		sql        string
		paginated  bool
		orderBy    int
		keyOrdered bool
	}{
		{"SELECT * FROM t WHERE w = 1 ORDER BY x", false, 1, true},
		{"SELECT * FROM t WHERE w = 1 ORDER BY x, w", false, 2, true},
		{"SELECT * FROM t WHERE w = 1 ORDER BY x, v", false, 0, false},
		{"SELECT * FROM t WHERE w = 1 ORDER BY x + 0", false, 0, false},
		{"SELECT * FROM t WHERE w = 1 ORDER BY x", true, 1, true},
		{"SELECT * FROM t WHERE w = 1 ORDER BY x, w", true, 2, true},
		{"SELECT * FROM t WHERE w = 1 ORDER BY x DESC, id ASC", true, 1, true},
		{"SELECT * FROM t WHERE w = 1 ORDER BY x, v", true, 0, false},
	} {
		parsed, perr := syntax.Parse(c.sql)
		if perr != nil {
			t.Fatal(perr)
		}
		cat := oneTable{t: tbl}
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: c.paginated})
		if err != nil {
			t.Fatal(err)
		}
		bp := Scans(Build(bound.Statement))[0].Bitmap
		if bp == nil || len(bp.OrderBy) != c.orderBy || bp.KeyOrdered != c.keyOrdered {
			t.Errorf("%s (paginated %v) orders by %+v, KeyOrdered %v, want %d indexes and %v", c.sql, c.paginated, bp, bp != nil && bp.KeyOrdered, c.orderBy, c.keyOrdered)
		}
	}
}

// A Sort under LIMIT whose keys can tie sorts the rows that tie by the
// columns of the primary key too, in ascending order, after the keys of
// ORDER BY: the items of the SELECT read the keys of ORDER BY alone. A Sort
// whose keys hold the primary key, and a Sort with no LIMIT, keep the keys
// of ORDER BY.
func TestASortUnderALimitSortsTiesByThePrimaryKey(t *testing.T) {
	tbl := uniques(t)
	for _, c := range []struct {
		sql  string
		keys []string
	}{
		{"SELECT v FROM t ORDER BY v LIMIT 2", []string{"v", "id"}},
		{"SELECT v, w FROM t WHERE x > 1 ORDER BY w DESC, v LIMIT 2", []string{"w", "v", "id"}},
		{"SELECT v FROM t ORDER BY v + 1 LIMIT 2", []string{"", "id"}},
		{"SELECT v FROM t ORDER BY v, id DESC LIMIT 2", []string{"v", "id DESC"}},
		{"SELECT v FROM t ORDER BY v", []string{"v"}},
		{"SELECT v FROM t ORDER BY v, u2 LIMIT 2", []string{"v", "u2", "id"}},
	} {
		p := planOf(t, tbl, c.sql, nil)
		var srt *Sort
		var proj *Project
		var walk func(n Node)
		walk = func(n Node) {
			switch x := n.(type) {
			case *Sort:
				srt = x
			case *Project:
				proj = x
			}
			for _, in := range n.Inputs() {
				walk(in)
			}
		}
		walk(p.(*Select).Root)
		var got []string
		for _, k := range srt.Keys {
			name := ""
			if slot, ok := k.DirectSlot.Get(); ok {
				name = tbl.Columns[slot].Name
			}
			if k.Desc && name == "id" {
				name += " DESC"
			}
			got = append(got, name)
		}
		if !slices.Equal(got, c.keys) {
			t.Errorf("the Sort of %s has the keys %q, want %q", c.sql, got, c.keys)
		}
		if len(proj.Items) != len(p.(*Select).Columns) {
			t.Errorf("%s gives %d items for %d columns", c.sql, len(proj.Items), len(p.(*Select).Columns))
		}
	}
}

// Two or more conditions on the first column of a UNIQUE constraint alone
// fold into one BitmapUnique, as two bounds of an index merge into one
// range: the leaf reads the entries between both bounds, not those after
// one and before the other.
func TestTheConditionsOnTheColumnOfAUniqueConstraintFoldIntoOneLeaf(t *testing.T) {
	tbl := uniques(t)
	for _, c := range []struct {
		sql          string
		lower, upper int
		same         int
	}{
		{"SELECT * FROM t WHERE u2 >= 10 AND u2 <= 20 AND w = 1", 1, 1, 0},
		{"SELECT * FROM t WHERE u2 > 10 AND u2 < 5 AND w = 1", 1, 1, 0},
		{"SELECT * FROM t WHERE u2 IS NOT DISTINCT FROM 4 AND u2 > 1 AND w = 3", 1, 0, 1},
	} {
		bp := Scans(planOf(t, tbl, c.sql, nil))[0].Bitmap
		if bp == nil {
			t.Fatalf("%s reads by nil, want the AND of a bitmap plan", c.sql)
		}
		and, ok := bp.Where.(*AndPred)
		if !ok {
			t.Fatalf("%s reads by %+v, want the AND of a bitmap plan", c.sql, bp)
		}
		var leaves []*UniquePred
		for _, ch := range and.Children {
			if u, ok := ch.(*UniquePred); ok {
				leaves = append(leaves, u)
			}
		}
		if len(leaves) != 1 || len(leaves[0].KeyRange.Columns) != 1 {
			t.Fatalf("%s has the UNIQUE leaves %+v, want one UniquePred of one column", c.sql, leaves)
		}
		col := leaves[0].KeyRange.Columns[0]
		if len(col.Lower) != c.lower || len(col.Upper) != c.upper || len(col.Same) != c.same {
			t.Errorf("%s narrows u2 by %+v, want %d lower, %d upper, and %d IS NOT DISTINCT FROM", c.sql, col, c.lower, c.upper, c.same)
		}
	}
}

// foldTable returns the table public.t (id INT64, a INT64, b INT64, n INT64,
// s INT64, u Nullable(INT64)), PRIMARY KEY (id), UNIQUE u_ab (a, b), UNIQUE
// u_n_id (n, id), UNIQUE uq_u (u), INDEX (a), INDEX (n), INDEX (s).
func foldTable(t *testing.T) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(13)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "a", Type: types.Of(types.Int64)},
		{Name: "b", Type: types.Of(types.Int64)},
		{Name: "n", Type: types.Of(types.Int64)},
		{Name: "s", Type: types.Of(types.Int64)},
		{Name: "u", Type: nullable(t, types.Of(types.Int64))},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	for _, u := range []struct {
		name string
		cols []catalog.ColumnID
	}{{"u_ab", []catalog.ColumnID{2, 3}}, {"u_n_id", []catalog.ColumnID{4, 1}}, {"uq_u", []catalog.ColumnID{6}}} {
		if _, err := tbl.AddUnique(u.name, u.cols); err != nil {
			t.Fatal(err)
		}
	}
	for _, col := range []catalog.ColumnID{2, 4, 5} {
		if _, err := tbl.AddIndex(col); err != nil {
			t.Fatal(err)
		}
	}
	return tbl
}

// A condition on a column with an index takes part in WHERE when the fold
// of a UNIQUE prefix holds it: the primary key does not read alone by its
// equality, and the keys of the folds combine in the bitmap plan. With no
// index in WHERE, the keys read by the longest prefix. A UNIQUE prefix that
// narrows the columns of a BitmapPK holds it, and the plan does not read
// the primary key for it.
func TestAFoldedIndexTakesPartInWhere(t *testing.T) {
	tbl := foldTable(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT * FROM t WHERE id IN (1, 2) AND a = 1 AND b > 5", "TABLE public.t PRIMARY_KEY (id); TABLE public.t UNIQUE u_ab (a, b)"},
		{"SELECT * FROM t WHERE id > 10 AND a = 1 AND b > 5", "TABLE public.t PRIMARY_KEY (id); TABLE public.t UNIQUE u_ab (a, b)"},
		{"SELECT * FROM t WHERE id IN (1, 2) AND a = 1", "TABLE public.t PRIMARY_KEY (id); TABLE public.t INDEX a (a)"},
		{"SELECT * FROM t WHERE id IN (1, 2) AND a = 1 AND b > 5 AND u > 3", "TABLE public.t PRIMARY_KEY (id); TABLE public.t UNIQUE u_ab (a, b); TABLE public.t UNIQUE uq_u (u)"},
		{"SELECT * FROM t WHERE has(ARRAY[2, 5], id) AND n = 2", "TABLE public.t UNIQUE u_n_id (n, id)"},
		{"SELECT * FROM t WHERE n = 1 AND id > 1", "TABLE public.t UNIQUE u_n_id (n, id)"},
		{"SELECT * FROM t WHERE n = 1 AND id > 1 AND s = 3", "TABLE public.t UNIQUE u_n_id (n, id); TABLE public.t INDEX s (s)"},
		// No index takes part in WHERE.
		{"SELECT * FROM t WHERE id IN (1, 2) AND u > 3", "TABLE public.t PRIMARY_KEY (id)"},
		{"SELECT * FROM t WHERE id > 10 AND u > 3", "TABLE public.t PRIMARY_KEY (id)"},
	} {
		if got := formatReads(Reads(planOf(t, tbl, c.sql, nil))); got != c.want {
			t.Errorf("Reads(%q) = %q, want %q", c.sql, got, c.want)
		}
	}
}

// A scan reads by an index of ORDER BY only when the scan in its order
// gives the rows in the order of ORDER BY. Otherwise the keys of WHERE
// choose the read, as for a query with no ORDER BY, and a Sort or a heap
// page orders the rows.
func TestAnOrderThatNoIndexGivesLeavesTheReadToWhere(t *testing.T) {
	tbl := uniques(t)
	for _, c := range []struct {
		sql       string
		paginated bool
		want      string
		bitmap    bool
	}{
		{"SELECT * FROM t ORDER BY x, v", false, "TABLE public.t PRIMARY_KEY ()", false},
		{"SELECT * FROM t ORDER BY x, v", true, "TABLE public.t PRIMARY_KEY ()", false},
		{"SELECT * FROM t WHERE id IN (1, 2) ORDER BY x, v", false, "TABLE public.t PRIMARY_KEY (id)", false},
		{"SELECT * FROM t WHERE id > 10 ORDER BY x, v", false, "TABLE public.t PRIMARY_KEY (id)", false},
		{"SELECT * FROM t WHERE u2 IN (1, 2) ORDER BY x, v", true, "TABLE public.t UNIQUE mm_u2 (u2)", false},
		{"SELECT * FROM t ORDER BY x", false, "TABLE public.t INDEX x ()", true},
		{"SELECT * FROM t ORDER BY x, id", false, "TABLE public.t INDEX x ()", true},
		{"SELECT * FROM t ORDER BY x DESC, id DESC", true, "TABLE public.t INDEX x ()", true},
		{"SELECT * FROM t WHERE id > 10 ORDER BY x", false, "TABLE public.t PRIMARY_KEY (id); TABLE public.t INDEX x ()", true},
	} {
		parsed, perr := syntax.Parse(c.sql)
		if perr != nil {
			t.Fatal(perr)
		}
		cat := oneTable{t: tbl}
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: c.paginated})
		if err != nil {
			t.Fatal(err)
		}
		p := Build(bound.Statement)
		if got := formatReads(Reads(p)); got != c.want {
			t.Errorf("Reads(%q, paginated %v) = %q, want %q", c.sql, c.paginated, got, c.want)
		}
		bp := Scans(p)[0].Bitmap
		if (bp != nil) != c.bitmap || bp != nil && !bp.KeyOrdered {
			t.Errorf("%s (paginated %v) reads by the bitmap plan %+v, want a key-ordered one: %v", c.sql, c.paginated, bp, c.bitmap)
		}
	}
}

// A scan that is not paginated gives its rows by the first column of the
// primary key in the order of the primary key, not of the index of that
// column. Such an order uses no index, and the keys of WHERE choose the
// read: a UNIQUE constraint reads alone by its equality or its range.
func TestAnOrderByTheFirstColumnOfThePrimaryKeyLeavesTheReadToWhere(t *testing.T) {
	tbl := catalog.NewTable(14)
	for _, c := range []catalog.Column{
		{Name: "a", Type: types.Of(types.Int64)},
		{Name: "b", Type: types.Of(types.Int64)},
		{Name: "u", Type: nullable(t, types.Of(types.Int64))},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddUnique("uq_u", []catalog.ColumnID{3}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddIndex(1); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"SELECT * FROM t WHERE u IN (1, 2) ORDER BY a",
		"SELECT * FROM t WHERE u > 5 ORDER BY a",
		"SELECT * FROM t WHERE u > 5 ORDER BY a DESC",
	} {
		p := planOf(t, tbl, sql, nil)
		if got, want := formatReads(Reads(p)), "TABLE public.t UNIQUE uq_u (u)"; got != want {
			t.Errorf("Reads(%q) = %q, want %q", sql, got, want)
		}
		if bp := Scans(p)[0].Bitmap; bp != nil {
			t.Errorf("%s reads by the bitmap plan %+v, want the range of uq_u", sql, bp)
		}
	}
}

// A paginated scan reads in the order of a UNIQUE constraint when the items
// of ORDER BY after the columns of the constraint are columns of the
// constraint or of the primary key. Another column after them, whose value
// can be as large as a row, takes a heap page: a page that ends past a row
// that WHERE excludes holds the values of the items on that row in its
// token.
func TestAnOrderOfAUniqueConstraintEndsWithColumnsOfAKey(t *testing.T) {
	tbl := uniques(t)
	for _, c := range []struct {
		sql    string
		unique bool
	}{
		{"SELECT * FROM t WHERE w = 1 AND u2 IS NOT NULL ORDER BY u2", true},
		{"SELECT * FROM t WHERE w = 1 AND u2 IS NOT NULL ORDER BY u2, id", true},
		{"SELECT * FROM t WHERE w = 1 AND u2 IS NOT NULL ORDER BY u2 DESC, id, u2, id DESC", true},
		{"SELECT * FROM t WHERE w = 1 AND u2 IS NOT NULL ORDER BY u2, v", false},
		{"SELECT * FROM t WHERE w = 1 AND u2 IS NOT NULL ORDER BY u2, id, x", false},
	} {
		parsed, perr := syntax.Parse(c.sql)
		if perr != nil {
			t.Fatal(perr)
		}
		cat := oneTable{t: tbl}
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: true})
		if err != nil {
			t.Fatal(err)
		}
		bp := Scans(Build(bound.Statement))[0].Bitmap
		got := bp != nil && bp.OrderByKey && bp.OrderKey.Kind() == catalog.UniqueKeyKind
		if got != c.unique {
			t.Errorf("%s reads in the order of a UNIQUE constraint: %v, want %v", c.sql, got, c.unique)
		}
	}
}
