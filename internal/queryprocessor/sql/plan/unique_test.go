package plan

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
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

	// The BitmapUnique leaves carry the constraint, the first column, and
	// the number of the columns that they narrow.
	p := planOf(t, tbl, "SELECT * FROM t WHERE u1 IN (1, 3) AND v > 3 AND (w = 2 OR u2 = 7)", nil)
	bp := Scans(p)[0].Bitmap
	var leaves []*BitmapExpr
	var walk func(e *BitmapExpr)
	walk = func(e *BitmapExpr) {
		if e.Kind == scanplan.BitmapUnique {
			leaves = append(leaves, e)
		}
		for _, ch := range e.Children {
			walk(ch)
		}
	}
	walk(bp.Where)
	type leaf struct {
		name      string
		pos, cols int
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
// BY: only an order by one indexed column, or by such a column and the rest
// of the primary key when paginated, takes the rows in the order of the
// index.
func TestAScanThatIsNotInTheOrderOfAnIndexReadsNoIndexOfTheOrder(t *testing.T) {
	tbl := uniques(t)
	for _, c := range []struct {
		sql        string
		paginated  bool
		orderBy    int
		keyOrdered bool
	}{
		{"SELECT * FROM t WHERE w = 1 ORDER BY x", false, 1, true},
		{"SELECT * FROM t WHERE w = 1 ORDER BY x, w", false, 0, false},
		{"SELECT * FROM t WHERE w = 1 ORDER BY x, v", false, 0, false},
		{"SELECT * FROM t WHERE w = 1 ORDER BY x + 0", false, 0, false},
		{"SELECT * FROM t WHERE w = 1 ORDER BY x", true, 1, true},
		{"SELECT * FROM t WHERE w = 1 ORDER BY x, w", true, 0, false},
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
			if k.Value.Slot >= 0 {
				name = tbl.Columns[k.Value.Slot].Name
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
