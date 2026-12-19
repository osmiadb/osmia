package plan

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// keyed returns the table with the object ID 7:
//
//	a INT64, b STRING, c INT64, d Nullable(INT64), e Array(STRING),
//	f INT64, g INT64, PRIMARY KEY (a, b)
//
// with the unique constraints uq_c (c) and uq_a (a), and single-column
// indexes on d, e, and f (leaving g unindexed).
func keyed(t *testing.T) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(7)
	for _, c := range []catalog.Column{
		{Name: "a", Type: types.Of(types.Int64)},
		{Name: "b", Type: types.Of(types.String)},
		{Name: "c", Type: types.Of(types.Int64)},
		{Name: "d", Type: nullable(t, types.Of(types.Int64))},
		{Name: "e", Type: arrayOf(t, types.Of(types.String))},
		{Name: "f", Type: types.Of(types.Int64)},
		{Name: "g", Type: types.Of(types.Int64)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	for _, u := range []struct {
		name string
		cols []catalog.ColumnID
	}{{"uq_c", []catalog.ColumnID{3}}, {"uq_a", []catalog.ColumnID{1}}} {
		if _, err := tbl.AddUnique(u.name, u.cols); err != nil {
			t.Fatal(err)
		}
	}
	// Add single-column indexes on f, d, e (deliberately out of byte order so
	// EXPLAIN byte-order sorting is exercised).
	for _, colID := range []catalog.ColumnID{6, 4, 5} {
		if _, err := tbl.AddIndex(colID); err != nil {
			t.Fatal(err)
		}
	}
	return tbl
}

func nullable(t *testing.T, typ types.Type) types.Type {
	t.Helper()
	n, err := types.NullableOf(typ)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func arrayOf(t *testing.T, typ types.Type) types.Type {
	t.Helper()
	a, err := types.ArrayOf(typ)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func formatReads(rs []Read) string {
	parts := make([]string, len(rs))
	for i, r := range rs {
		parts[i] = r.String()
	}
	return strings.Join(parts, "; ")
}

// Key selection follows Priority 1 (PK / UNIQUE full equality), Priority 2
// (single-column bitmap combination across AND / OR / NOT, with unindexed OR
// branches staying residual and EXPLAIN rows sorted by key_name byte order),
// and Priority 3 (longest PK / UNIQUE prefix, else ORDER BY bitmap index, else
// full PK scan).
func TestKeySelectionPriorities(t *testing.T) {
	tbl := keyed(t)
	for _, c := range []struct {
		sql    string
		params []types.Value
		want   string
	}{
		// Priority 3c: full PK scan when nothing narrows and ORDER BY has no index.
		{"SELECT * FROM t WHERE TRUE", nil, "TABLE public.t PRIMARY_KEY ()"},
		{"SELECT * FROM t WHERE b = 'x'", nil, "TABLE public.t PRIMARY_KEY ()"},
		{"SELECT * FROM t WHERE g = 1", nil, "TABLE public.t PRIMARY_KEY ()"},

		// Priority 1a: single '=' on all PK columns bypasses bitmap indexes.
		{"SELECT * FROM t WHERE a = 1 AND b = 'x' AND d = 2 AND f = 1", nil, "TABLE public.t PRIMARY_KEY (a, b)"},
		// Priority 1a: single '=' on all columns of a UNIQUE constraint bypasses bitmap indexes too.
		{"SELECT * FROM t WHERE c = 1 AND d = 2 AND f = 1", nil, "TABLE public.t UNIQUE uq_c (c)"},
		{"SELECT * FROM t WHERE a = 1 AND d = 2", nil, "TABLE public.t UNIQUE uq_a (a)"},
		{"SELECT * FROM t WHERE c = 1 AND d = 2 ORDER BY f", nil, "TABLE public.t UNIQUE uq_c (c)"},
		// Priority 1b: full equality (= / IN) on PK or UNIQUE when no bitmap index participates.
		{"SELECT * FROM t WHERE a = 1 AND b = 'x' AND c = 1", nil, "TABLE public.t PRIMARY_KEY (a, b)"},
		{"SELECT * FROM t WHERE a = 1 AND c = 1", nil, "TABLE public.t UNIQUE uq_a (a)"},
		{"SELECT * FROM t WHERE a IN (1, 2) AND b = 'x' AND d = 2", nil, "TABLE public.t PRIMARY_KEY (a, b); TABLE public.t INDEX d (d)"},
		{"SELECT * FROM t WHERE a = 1 AND b = 'x' ORDER BY d", nil, "TABLE public.t PRIMARY_KEY (a, b)"},
		{"SELECT * FROM t WHERE c = 1 ORDER BY d", nil, "TABLE public.t UNIQUE uq_c (c)"},

		// Priority 2: single-column bitmap combination.
		{"SELECT * FROM t WHERE d = 2", nil, "TABLE public.t INDEX d (d)"},
		{"SELECT * FROM t WHERE d IS NULL", nil, "TABLE public.t INDEX d (d)"},
		{"SELECT * FROM t WHERE d BETWEEN 1 AND 3", nil, "TABLE public.t INDEX d (d)"},
		// Multi-index AND: EXPLAIN sorted by key_name byte order (d < e < f), regardless of SQL or catalog order.
		{"SELECT * FROM t WHERE f = 1 AND d = 2", nil, "TABLE public.t INDEX d (d); TABLE public.t INDEX f (f)"},
		{"SELECT * FROM t WHERE f = 1 AND has(e, 'x') AND d = $p1", []types.Value{types.Int64Value(2)}, "TABLE public.t INDEX d (d); TABLE public.t INDEX e (e); TABLE public.t INDEX f (f)"},
		// Priority 2 beats Priority 3a, and narrows by the UNIQUE range too (BitmapUnique).
		{"SELECT * FROM t WHERE c > 1 AND d = 2", nil, "TABLE public.t UNIQUE uq_c (c); TABLE public.t INDEX d (d)"},
		{"SELECT * FROM t WHERE c IN (1, 2) AND d = 2", nil, "TABLE public.t UNIQUE uq_c (c); TABLE public.t INDEX d (d)"},
		{"SELECT * FROM t WHERE c = 1 OR d = 2", nil, "TABLE public.t UNIQUE uq_c (c); TABLE public.t INDEX d (d)"},
		{"SELECT * FROM t WHERE c IN (1, 2) ORDER BY d", nil, "TABLE public.t UNIQUE uq_c (c); TABLE public.t INDEX d ()"},
		{"SELECT * FROM t WHERE NOT (c = 1)", nil, "TABLE public.t UNIQUE uq_c (c)"},
		{"SELECT * FROM t WHERE c IS NULL AND d = 2", nil, "TABLE public.t UNIQUE uq_c (c); TABLE public.t INDEX d (d)"},
		// A column with a single-column index narrows by the index, not by the UNIQUE constraint.
		{"SELECT * FROM t WHERE a > 1 AND d = 2", nil, "TABLE public.t PRIMARY_KEY (a); TABLE public.t INDEX d (d)"},
		// Multi-valued Array predicates.
		{"SELECT * FROM t WHERE has(e, 'x')", nil, "TABLE public.t INDEX e (e)"},
		{"SELECT * FROM t WHERE has_any(e, ARRAY['x', 'y'])", nil, "TABLE public.t INDEX e (e)"},
		{"SELECT * FROM t WHERE has_any(ARRAY['x', 'y'], e)", nil, "TABLE public.t INDEX e (e)"},
		{"SELECT * FROM t WHERE has_all(e, $p1)", []types.Value{types.ArrayValue([]types.Value{types.StringValue("x")})}, "TABLE public.t INDEX e (e)"},
		{"SELECT * FROM t WHERE has_all(ARRAY['x'], e)", nil, "TABLE public.t PRIMARY_KEY ()"},
		{"SELECT * FROM t WHERE e = ARRAY['x']", nil, "TABLE public.t PRIMARY_KEY ()"},
		{"SELECT * FROM t WHERE has(e, b)", nil, "TABLE public.t PRIMARY_KEY ()"},
		// NOT over indexed predicates narrows via 3-valued bitmap negation.
		{"SELECT * FROM t WHERE NOT has(e, 'x')", nil, "TABLE public.t INDEX e (e)"},
		{"SELECT * FROM t WHERE NOT (f = 1 AND d = 2)", nil, "TABLE public.t INDEX d (d); TABLE public.t INDEX f (f)"},
		// NOT containing an unindexed AND branch stays residual so negation never drops rows.
		{"SELECT * FROM t WHERE NOT (f = 1 AND g = 2)", nil, "TABLE public.t PRIMARY_KEY ()"},
		// OR where all branches are indexed combines bitmaps.
		{"SELECT * FROM t WHERE f = 1 OR d = 2", nil, "TABLE public.t INDEX d (d); TABLE public.t INDEX f (f)"},
		{"SELECT * FROM t WHERE has(e, 'x') OR d = 2", nil, "TABLE public.t INDEX d (d); TABLE public.t INDEX e (e)"},
		// OR where one branch is unindexed leaves the entire OR residual.
		{"SELECT * FROM t WHERE d = 2 OR g = 1", nil, "TABLE public.t PRIMARY_KEY ()"},
		{"SELECT * FROM t WHERE (d = 2 OR g = 1) AND f = 3", nil, "TABLE public.t INDEX f (f)"},
		// Priority 2 with ORDER BY on another indexed column emits range_columns = [] for ORDER BY-only index.
		{"SELECT * FROM t WHERE f = 1 ORDER BY d", nil, "TABLE public.t INDEX d (); TABLE public.t INDEX f (f)"},
		{"SELECT * FROM t WHERE d = 2 ORDER BY f", nil, "TABLE public.t INDEX d (d); TABLE public.t INDEX f ()"},
		// Priority 2 with ORDER BY on same indexed column emits it once with range_columns = [col].
		{"SELECT * FROM t WHERE d > 2 ORDER BY d", nil, "TABLE public.t INDEX d (d)"},

		// Priority 3a: PK / UNIQUE prefix when no bitmap index narrows WHERE.
		{"SELECT * FROM t WHERE a > 1", nil, "TABLE public.t PRIMARY_KEY (a)"},
		{"SELECT * FROM t WHERE c > 1", nil, "TABLE public.t UNIQUE uq_c (c)"},
		{"SELECT * FROM t WHERE a = 1 AND b > 'x'", nil, "TABLE public.t UNIQUE uq_a (a)"}, // Priority 1 full equality on uq_a!

		// Priority 3b: ORDER BY-only bitmap index when WHERE has no narrowing predicate.
		{"SELECT * FROM t ORDER BY d", nil, "TABLE public.t INDEX d ()"},
		{"SELECT * FROM t WHERE g = 1 ORDER BY f DESC", nil, "TABLE public.t INDEX f ()"},
		// Priority 3c falls back to full PK scan when ORDER BY column is unindexed.
		{"SELECT * FROM t ORDER BY g", nil, "TABLE public.t PRIMARY_KEY ()"},
	} {
		p := planOf(t, tbl, c.sql, c.params)
		if got := formatReads(Reads(p)); got != c.want {
			t.Errorf("Reads(%q) = %q, want %q", c.sql, got, c.want)
		}
	}
}

// Priority 3a picks the longest PK/UNIQUE prefix when Priority 1 does not match.
func TestPriority3PrefixWithoutSingleColumnUnique(t *testing.T) {
	tbl := catalog.NewTable(8)
	for _, c := range []catalog.Column{
		{Name: "a", Type: types.Of(types.Int64)},
		{Name: "b", Type: types.Of(types.String)},
		{Name: "c", Type: types.Of(types.Int64)},
		{Name: "d", Type: types.Of(types.Int64)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddUnique("uq_cd", []catalog.ColumnID{3, 4}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddIndex(4); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql  string
		want string
	}{
		{"SELECT * FROM t WHERE a = 1", "TABLE public.t PRIMARY_KEY (a)"},
		{"SELECT * FROM t WHERE a = 1 AND b > 'x'", "TABLE public.t PRIMARY_KEY (a, b)"},
		{"SELECT * FROM t WHERE c = 1", "TABLE public.t UNIQUE uq_cd (c)"},
		{"SELECT * FROM t WHERE a = 1 AND c > 2", "TABLE public.t PRIMARY_KEY (a)"},
		// Priority 2 combines BitmapPK with indexed column d.
		{"SELECT * FROM t WHERE a = 1 AND d = 2", "TABLE public.t PRIMARY_KEY (a); TABLE public.t INDEX d (d)"},
		{"SELECT * FROM t WHERE a = 1 AND b > 'x' AND d = 2", "TABLE public.t PRIMARY_KEY (a, b); TABLE public.t INDEX d (d)"},
		// Priority 1a: single '=' on every column of uq_cd.
		{"SELECT * FROM t WHERE c = 1 AND d = 2", "TABLE public.t UNIQUE uq_cd (c, d)"},
		// Priority 2 narrows by the composite UNIQUE prefix, over the index of d.
		{"SELECT * FROM t WHERE c = 1 AND d > 2", "TABLE public.t UNIQUE uq_cd (c, d)"},
		{"SELECT * FROM t WHERE (c = 1 AND d IN (2, 3)) OR a = 5", "TABLE public.t PRIMARY_KEY (a); TABLE public.t UNIQUE uq_cd (c, d)"},
		// A single column of uq_cd with an index of its own narrows by the index.
		{"SELECT * FROM t WHERE c > 1 AND d = 2", "TABLE public.t UNIQUE uq_cd (c); TABLE public.t INDEX d (d)"},
	} {
		p := planOf(t, tbl, c.sql, nil)
		if got := formatReads(Reads(p)); got != c.want {
			t.Errorf("Reads(%q) = %q, want %q", c.sql, got, c.want)
		}
	}
}

// A tenanted table read without a tenant ID scans PRIMARY KEY unnarrowed even
// when WHERE has indexed predicates or PK equality.
func TestEveryTenantTableScansPrimaryKeyUnnarrowed(t *testing.T) {
	tbl := catalog.NewTable(9)
	for _, c := range []catalog.Column{
		{Name: "tenant_id", Type: typestest.Tenant(types.Of(types.Int64))},
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "d", Type: types.Of(types.Int64)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	tbl.TenantColumn, tbl.TenantType = 1, typestest.TenantTypeID
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CROSS TENANT SELECT * FROM t WHERE id = 1",
		"CROSS TENANT SELECT * FROM t WHERE d = 2 ORDER BY d",
	} {
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		c := oneTable{t: tbl}
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, bind.Request{Query: true})
		if err != nil {
			t.Fatalf("bind %q: %v", sql, err)
		}
		p := Build(bound.Statement)
		if got := formatReads(Reads(p)); got != "TABLE public.t PRIMARY_KEY ()" {
			t.Errorf("EveryTenant Reads(%q) = %q, want PRIMARY_KEY ()", sql, got)
		}
		if s := Scans(p)[0]; s.Bitmap != nil {
			t.Errorf("EveryTenant Scan(%q).Bitmap != nil", sql)
		}
	}
}

// Sibling range bounds on the same indexed column merge outside NOT to keep
// scan and OCC spans tight, and remain separate inside NOT so NULL bounds keep
// 3-valued FALSE AND UNKNOWN = FALSE semantics.
func TestBitmapRangeMergingRespectsNot(t *testing.T) {
	tbl := keyed(t)

	pOutside := planOf(t, tbl, "SELECT * FROM t WHERE d >= 1 AND d <= 5", nil)
	bmOutside := Scans(pOutside)[0].Bitmap
	if bmOutside == nil {
		t.Fatalf("outside NOT: expected bitmap plan")
	}
	if r, ok := bmOutside.Where.(*RangePred); !ok || len(r.Lower) != 1 || len(r.Upper) != 1 {
		t.Fatalf("outside NOT: got %T (%+v), want single merged *RangePred", bmOutside.Where, bmOutside.Where)
	}

	pInside := planOf(t, tbl, "SELECT * FROM t WHERE NOT (d BETWEEN 1 AND 5)", nil)
	bmInside := Scans(pInside)[0].Bitmap
	if bmInside == nil {
		t.Fatalf("inside NOT BETWEEN: expected bitmap plan")
	}
	if notP, ok := bmInside.Where.(*NotPred); !ok {
		t.Fatalf("inside NOT BETWEEN: got %T (%+v), want *NotPred(*AndPred(lower, upper))", bmInside.Where, bmInside.Where)
	} else if _, ok := notP.Child.(*AndPred); !ok {
		t.Fatalf("inside NOT BETWEEN child: got %T (%+v), want *AndPred(lower, upper)", notP.Child, notP.Child)
	}
}

// A query leaves out its Sort node when the scan gives rows in ORDER BY order:
// PK / UNIQUE key order or its reverse, Priority 2 0x01 bitmap order of one
// indexed ORDER BY column, or Priority 3 ORDER BY bitmap index scan. A scan
// by a key in the reverse order of ORDER BY reads its key in reverse.
func TestAQueryLeavesOutTheSortWhenItsScanGivesTheOrder(t *testing.T) {
	tbl := keyed(t)
	for _, c := range []struct {
		where   string
		order   string
		sorted  bool
		reverse bool
	}{
		{"TRUE", "a, b", false, false},
		{"TRUE", "b", true, false},
		{"a = 1", "a, b", false, false},
		{"a = 1", "b", false, false},
		{"a = 1", "b, a", false, false},
		{"a IN (1)", "b", false, false},
		{"a = 1", "b DESC", false, true},
		{"TRUE", "a DESC, b DESC", false, true},
		{"TRUE", "a DESC", false, true},
		// The UNIQUE constraint uq_a of a, which is not Nullable, orders
		// the rows by a alone.
		{"TRUE", "a DESC, b", false, false},
		// The order of uq_a takes only columns after the columns of uq_a,
		// so an expression after them needs a Sort.
		{"TRUE", "a DESC, g + 1", true, false},
		{"c = 1", "a DESC, g + 1", true, false},
		{"a < 5", "a DESC, b DESC", false, true},
		{"c = 1", "a DESC, b DESC", false, true},
		{"c > 1", "c DESC, a DESC, b DESC", false, true},
		{"c > 1", "c DESC, a, b", true, false},
		{"a IN (1, 2)", "b", true, false},
		{"a > 1", "b", true, false},
		{"c = 1", "a, b", false, false},
		{"c = 1", "b", true, false},
		{"c > 1", "a, b", true, false},
		{"c > 1", "c, a, b", false, false},
		// Priority 2 ordered by indexed columns skips Sort.
		{"d > 2", "d", false, false},
		{"d > 2", "d DESC NULLS FIRST", false, false},
		{"f = 1", "d DESC, f ASC", false, false},
		// Priority 2 with unindexed trailing ORDER BY column needs Sort.
		{"f = 1", "d, g", true, false},
		// Priority 2 with PK-prefix ORDER BY streams table_row in PK order.
		{"f = 1", "a, b", false, false},
		{"f = 1", "a DESC, b DESC", false, false},
		{"f = 1", "a DESC", false, false},
		{"f = 1", "a ASC, b DESC", false, false},
		// Priority 3 ORDER BY-only bitmap scan skips Sort for <col> or <col>, <pk...>.
		{"TRUE", "d", false, false},
		{"TRUE", "d DESC NULLS LAST", false, false},
		{"TRUE", "d DESC, a ASC, b ASC", false, false},
		{"TRUE", "d, g", true, false},
	} {
		sql := "SELECT * FROM t WHERE " + c.where + " ORDER BY " + c.order
		p := planOf(t, tbl, sql, nil)
		if got := sorts(p); got != c.sorted {
			t.Errorf("the plan of %s sorts: %t, want %t", sql, got, c.sorted)
		}
		if got := Scans(p)[0].Reverse; got != c.reverse {
			t.Errorf("the scan of %s reads in reverse: %t, want %t", sql, got, c.reverse)
		}
	}
	for sql, sorted := range map[string]bool{
		"SELECT ARRAY(SELECT x.b FROM t AS x WHERE x.a = t.a ORDER BY x.b) AS bs FROM t":      false,
		"SELECT ARRAY(SELECT x.b FROM t AS x WHERE x.a = t.a ORDER BY x.b DESC) AS bs FROM t": false,
		"SELECT ARRAY(SELECT x.b FROM t AS x WHERE x.a = t.a ORDER BY x.c) AS bs FROM t":      true,
	} {
		if got := sorts(planOf(t, tbl, sql, nil)); got != sorted {
			t.Errorf("the plan of %s sorts: %t, want %t", sql, got, sorted)
		}
	}
}

// sorts reports whether a node of the plan p or of its subqueries is a Sort.
func sorts(p Plan) bool {
	found := false
	var walk func(n Node)
	walk = func(n Node) {
		if _, ok := n.(*Sort); ok {
			found = true
		}
		for _, in := range n.Inputs() {
			walk(in)
		}
	}
	walk(p.(*Select).Root)
	for _, n := range Subqueries(p) {
		walk(n)
	}
	return found
}

func TestPaginatedKeyOrderDetection(t *testing.T) {
	tbl := keyed(t)
	singlePK := catalog.NewTable(8)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "d", Type: nullable(t, types.Of(types.Int64))},
		{Name: "f", Type: types.Of(types.Int64)},
	} {
		if _, err := singlePK.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := singlePK.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := singlePK.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := singlePK.AddIndex(3); err != nil {
		t.Fatal(err)
	}

	pagePlanOf := func(table *catalog.Table, sql string) *PagePlan {
		t.Helper()
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		c := oneTable{t: table}
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, bind.Request{Paginated: true})
		if err != nil {
			t.Fatalf("bind %q: %v", sql, err)
		}
		sel := Build(bound.Statement).(*Select)
		if sel.Page == nil {
			t.Fatalf("plan %q has nil Page", sql)
		}
		return sel.Page
	}
	for _, c := range []struct {
		tbl  *catalog.Table
		sql  string
		want KeyOrder
	}{
		{tbl, "SELECT a FROM t ORDER BY a, b", ForwardKeyOrder},
		{tbl, "SELECT a FROM t ORDER BY a DESC, b DESC", ReverseKeyOrder},
		{tbl, "SELECT a FROM t ORDER BY a DESC", ReverseKeyOrder}, // PK auto-completes b DESC
		// The UNIQUE constraint uq_a of a orders the rows by a alone.
		{tbl, "SELECT a FROM t ORDER BY a ASC, b DESC", ForwardKeyOrder},
		{tbl, "SELECT a FROM t WHERE a = 1 ORDER BY b", ForwardKeyOrder},
		{tbl, "SELECT a FROM t WHERE a = 1 ORDER BY b DESC", ReverseKeyOrder},
		// Unique key uq_c(c) with PK (a, b) auto-completed.
		{tbl, "SELECT a FROM t WHERE c > 1 ORDER BY c", ForwardKeyOrder},
		{tbl, "SELECT a FROM t WHERE c > 1 ORDER BY c DESC", ReverseKeyOrder},
		// Primary key prefix a > 1 with PK (a, b).
		{tbl, "SELECT a FROM t WHERE a > 1 ORDER BY a", ForwardKeyOrder},
		{tbl, "SELECT a FROM t WHERE a > 1 ORDER BY a DESC", ReverseKeyOrder},
		// Bitmap index key-order pagination: ORDER BY <indexed col>, <pk...>.
		{tbl, "SELECT a FROM t WHERE d > 2 ORDER BY d", ForwardKeyOrder},
		{tbl, "SELECT a FROM t WHERE d > 2 ORDER BY d DESC", ForwardKeyOrder},
		{tbl, "SELECT a FROM t WHERE d > 2 ORDER BY d NULLS FIRST", ForwardKeyOrder},
		{tbl, "SELECT a FROM t WHERE f = 1 ORDER BY d DESC", ForwardKeyOrder},
		{tbl, "SELECT a FROM t ORDER BY d DESC", ForwardKeyOrder},
		// Mixed PK directions after indexed col cannot use key-order pagination.
		{tbl, "SELECT a FROM t WHERE d > 2 ORDER BY d ASC, a ASC, b DESC", NoKeyOrder},
		// Bitmap WHERE + single-column PK ORDER BY uses key-order ScanPage.
		{singlePK, "SELECT id FROM t WHERE d > 2 ORDER BY id", ForwardKeyOrder},
		{singlePK, "SELECT id FROM t WHERE d > 2 ORDER BY id DESC", ReverseKeyOrder},
		// Unindexed ORDER BY column with bitmap WHERE uses heap pagination.
		{tbl, "SELECT a FROM t WHERE d > 2 ORDER BY g", NoKeyOrder},
		// Array index ORDER BY uses heap pagination.
		{tbl, "SELECT a FROM t WHERE has(e, 'x') ORDER BY g", NoKeyOrder},
	} {
		pp := pagePlanOf(c.tbl, c.sql)
		if pp.KeyOrder != c.want {
			t.Errorf("KeyOrder(%q) = %v, want %v", c.sql, pp.KeyOrder, c.want)
		}
	}
}

// When a composite PK range covers non-leading PK columns that also carry
// bitmap indexes, folding the PK range drops those covered bitmap leaves so
// Priority 1b / 3a stays on PRIMARY_KEY without a redundant bitmap index read.
func TestFoldCompositePKDropsNonLeadingPKLeaves(t *testing.T) {
	tbl := catalog.NewTable(20)
	for _, name := range []string{"task_id", "tag_id"} {
		if _, err := tbl.AddColumn(name, types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"SELECT * FROM t WHERE task_id IN (1, 2) AND tag_id = 3",
		"SELECT * FROM t WHERE task_id = 1 AND tag_id > 5",
	} {
		p := planOf(t, tbl, sql, nil)
		scans := Scans(p)
		if len(scans) != 1 {
			t.Fatalf("%q: got %d scans, want 1", sql, len(scans))
		}
		if scans[0].Bitmap != nil {
			t.Errorf("%q: planned bitmap scan %+v, want pure PRIMARY_KEY scan", sql, scans[0].Bitmap)
		}
		if got, want := formatReads(Reads(p)), "TABLE public.t PRIMARY_KEY (task_id, tag_id)"; got != want {
			t.Errorf("%q: reads = %q, want %q", sql, got, want)
		}
	}
}

// Non-paginated bitmap queries ordered by a PK prefix stream table_row in PK
// order (OrderByKey) without a Sort node.
func TestNonPaginatedOrderByPKPlan(t *testing.T) {
	tbl := keyed(t)
	for _, c := range []struct {
		sql      string
		wantDesc bool
	}{
		{"SELECT * FROM t WHERE f = 1 ORDER BY a, b LIMIT 2", false},
		{"SELECT * FROM t WHERE f = 1 ORDER BY a DESC, b DESC LIMIT 2", true},
		{"SELECT * FROM t WHERE f = 1 ORDER BY a DESC LIMIT 2", true},
	} {
		p := planOf(t, tbl, c.sql, nil)
		if sorts(p) {
			t.Errorf("%q: unexpected Sort node", c.sql)
		}
		scans := Scans(p)
		if len(scans) != 1 || scans[0].Bitmap == nil {
			t.Fatalf("%q: expected bitmap scan, got %+v", c.sql, scans)
		}
		if !scans[0].Bitmap.OrderByKey || scans[0].Bitmap.OrderPKDesc != c.wantDesc {
			t.Errorf("%q: OrderByKey=%v OrderPKDesc=%v, want true/%v", c.sql, scans[0].Bitmap.OrderByKey, scans[0].Bitmap.OrderPKDesc, c.wantDesc)
		}
	}
}
