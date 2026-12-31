package plan

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type multiTableCat struct {
	tables  map[string]*catalog.Table
	byID    map[catalog.ObjectID]*catalog.Table
	streams map[string]*catalog.Stream
}

func newMultiTableCat() multiTableCat {
	return multiTableCat{
		tables:  map[string]*catalog.Table{},
		byID:    map[catalog.ObjectID]*catalog.Table{},
		streams: map[string]*catalog.Stream{},
	}
}

func (c multiTableCat) addTable(name string, t *catalog.Table) {
	c.tables[name] = t
	c.byID[t.ID] = t
}

func (c multiTableCat) addStream(name string, s *catalog.Stream) {
	c.streams[name] = s
	c.byID[s.ID] = nil
}

func (c multiTableCat) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	if ns == catalog.PublicID {
		if t, ok := c.tables[name]; ok {
			return t.Object(), true, nil
		}
		if s, ok := c.streams[name]; ok {
			return s.Object(), true, nil
		}
	}
	return catalog.NameTarget{}, false, nil
}

func (c multiTableCat) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if t, ok := c.byID[id]; ok && t != nil {
		return t, true, nil
	}
	for _, s := range c.streams {
		if s.ID == id {
			return s, true, nil
		}
	}
	return nil, false, nil
}

func planWithCat(t *testing.T, cat multiTableCat, sql string, req bind.Request) Plan {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("Parse(%q): %v", sql, perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, req)
	if err != nil {
		t.Fatalf("Bind(%q): %v", sql, err)
	}
	return Build(bound.Statement)
}

func formatReadsWithScope(reads []Read) string {
	parts := make([]string, len(reads))
	for i, r := range reads {
		var b strings.Builder
		b.WriteString(r.String())
		b.WriteString(" ")
		b.WriteString(r.ReadScope())
		if r.Optional {
			b.WriteString(" OPT")
		}
		if r.SortBranch != "" {
			fmt.Fprintf(&b, " [%s]", r.SortBranch)
		}
		switch r.Order {
		case KeyOrderedPage:
			b.WriteString(" KO=T")
		case HeapPage:
			b.WriteString(" KO=F")
		case NotPaged:
		}
		if r.Path != "" && r.Path != r.Object {
			fmt.Fprintf(&b, " path=%s", r.Path)
		}
		parts[i] = b.String()
	}
	return strings.Join(parts, "; ")
}

func makeScopeCatalog(t *testing.T) multiTableCat {
	t.Helper()
	i64 := types.Of(types.Int64)
	ni64, err := types.NullableOf(i64)
	if err != nil {
		t.Fatal(err)
	}
	str := types.Of(types.String)
	cat := newMultiTableCat()

	// o: id PK, x INDEX, w INDEX, y INDEX, z INDEX, status INDEX, flag INDEX, u UNINDEXED, n Nullable(INT64) INDEX, e_id INDEX -> e
	e := catalog.NewTable(901)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "kind", Type: i64}, {Name: "other", Type: i64}} {
		if _, err := e.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := e.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	cat.addTable("e", e)

	o := catalog.NewTable(902)
	for _, c := range []catalog.Column{
		{Name: "id", Type: i64},
		{Name: "x", Type: i64},
		{Name: "w", Type: i64},
		{Name: "y", Type: i64},
		{Name: "z", Type: i64},
		{Name: "status", Type: str},
		{Name: "flag", Type: i64},
		{Name: "u", Type: i64},
		{Name: "n", Type: ni64},
		{Name: "e_id", Type: i64},
	} {
		if _, err := o.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := o.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	for _, cid := range []catalog.ColumnID{2, 3, 4, 5, 6, 7, 9, 10} {
		if _, err := o.AddIndex(cid); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := o.AddLink(catalog.Link{Name: "e", Columns: []catalog.ColumnID{10}, TargetTable: e.ID, TargetSchema: "public", TargetName: "e", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	cat.addTable("o", o)

	// j: inner table for semi-joins.
	j := catalog.NewTable(903)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "k", Type: i64}, {Name: "tag", Type: i64}} {
		if _, err := j.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := j.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	cat.addTable("j", j)

	// nb_null: 0-bitmap origin with nullable link to e (cannot pull back).
	nbNull := catalog.NewTable(904)
	for _, c := range []catalog.Column{{Name: "e_id", Type: ni64}, {Name: "seq", Type: i64}} {
		if _, err := nbNull.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := nbNull.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	if _, err := nbNull.AddLink(catalog.Link{Name: "e", Columns: []catalog.ColumnID{1}, TargetTable: e.ID, TargetSchema: "public", TargetName: "e", Enforced: false}); err != nil {
		t.Fatal(err)
	}
	cat.addTable("nb_null", nbNull)

	// comp_mid & comp_tgt: middle-hop PK prefix and partial target PK.
	compTgt := catalog.NewTable(905)
	for _, c := range []catalog.Column{{Name: "a", Type: i64}, {Name: "b", Type: i64}, {Name: "v", Type: i64}, {Name: "u1", Type: i64}, {Name: "u2", Type: i64}} {
		if _, err := compTgt.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := compTgt.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	uqID, err := compTgt.AddUnique("uq_t", []catalog.ColumnID{4, 5})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := compTgt.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	cat.addTable("comp_tgt", compTgt)

	compMid := catalog.NewTable(906)
	for _, c := range []catalog.Column{{Name: "a", Type: i64}, {Name: "b", Type: i64}, {Name: "ta", Type: i64}, {Name: "tb", Type: i64}} {
		if _, err := compMid.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := compMid.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := compMid.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := compMid.AddIndex(4); err != nil {
		t.Fatal(err)
	}
	if _, err := compMid.AddLink(catalog.Link{Name: "t", Columns: []catalog.ColumnID{3, 4}, TargetTable: compTgt.ID, TargetSchema: "public", TargetName: "comp_tgt", TargetUnique: uqID, Enforced: false}); err != nil {
		t.Fatal(err)
	}
	cat.addTable("comp_mid", compMid)

	// comp_orig: links to comp_mid.
	compOrig := catalog.NewTable(907)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "ma", Type: i64}, {Name: "mb", Type: i64}} {
		if _, err := compOrig.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := compOrig.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := compOrig.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := compOrig.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := compOrig.AddLink(catalog.Link{Name: "m", Columns: []catalog.ColumnID{2, 3}, TargetTable: compMid.ID, TargetSchema: "public", TargetName: "comp_mid", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	cat.addTable("comp_orig", compOrig)

	// Tenanted & shared tables for CROSS TENANT.
	td := catalog.NewTable(908)
	if _, err := td.AddColumn("ws", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if _, err := td.AddColumn("id", i64); err != nil {
		t.Fatal(err)
	}
	if _, err := td.AddColumn("s_id", i64); err != nil {
		t.Fatal(err)
	}
	td.TenantType = typestest.TenantTypeID
	td.TenantColumn = 1
	if err := td.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	sh := catalog.NewTable(909)
	sh.Shared = true
	if _, err := sh.AddColumn("id", i64); err != nil {
		t.Fatal(err)
	}
	if _, err := sh.AddColumn("v", i64); err != nil {
		t.Fatal(err)
	}
	if err := sh.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := td.AddLink(catalog.Link{Name: "s", Columns: []catalog.ColumnID{3}, TargetTable: sh.ID, TargetSchema: "public", TargetName: "sh", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	cat.addTable("td", td)
	cat.addTable("sh", sh)

	// Stream for event read_scope check.
	ev := catalog.NewStream(910)
	cat.addStream("ev", ev)

	return cat
}

func TestReadScopeAndWidths(t *testing.T) {
	cat := makeScopeCatalog(t)
	cases := []struct {
		name      string
		sql       string
		paginated bool
		query     bool
		want      string
	}{
		{
			name: "unnest_correlated_order",
			sql:  "SELECT o.id FROM o, unnest(ARRAY[o.id]) AS u ORDER BY o.flag, o.x",
			want: "TABLE public.o INDEX flag () FULL; TABLE public.o INDEX x () CANDIDATES",
		},
		{
			name: "unnest_only_empty",
			sql:  "SELECT u.k FROM unnest(ARRAY[1, 2]) AS u(k INT64)",
			want: "",
		},
		{
			name: "unnest_in_subquery",
			sql:  "SELECT id FROM o WHERE x IN (SELECT u.k FROM unnest(ARRAY[1, 2]) AS u(k INT64))",
			want: "TABLE public.o INDEX x (x) RANGE",
		},
		{
			name: "group_by_no_order",
			sql:  "SELECT status, count(*) FROM o GROUP BY status ORDER BY status",
			want: "TABLE public.o PRIMARY_KEY () FULL",
		},
		{
			name: "optional_order_exact_full",
			sql:  "SELECT id FROM o WHERE OPTIONAL (status = $s) ORDER BY status",
			want: "TABLE public.o INDEX status () FULL",
		},
		{
			name: "optional_and_nested_split",
			sql:  "SELECT id FROM o WHERE OPTIONAL (status = $s AND y = 5) ORDER BY status",
			want: "TABLE public.o INDEX status () FULL; TABLE public.o INDEX y (y) RANGE OPT",
		},
		{
			name: "two_separate_optionals",
			sql:  "SELECT id FROM o WHERE OPTIONAL (status = $s) AND OPTIONAL (y = $y) ORDER BY status",
			want: "TABLE public.o INDEX status () FULL; TABLE public.o INDEX y (y) RANGE OPT",
		},
		{
			name: "is_not_null_order_full",
			sql:  "SELECT id FROM o WHERE n IS NOT NULL ORDER BY n",
			want: "TABLE public.o INDEX n () FULL",
		},
		{
			name: "or_narrow_keeps_residual",
			sql:  "SELECT id FROM o WHERE (z = 1 AND y = 5) OR (z = 2 AND y = 5) ORDER BY z",
			want: "TABLE public.o INDEX y (y) RANGE; TABLE public.o INDEX z (z) RANGE",
		},
		{
			name: "later_order_candidates_and_range",
			sql:  "SELECT id FROM o WHERE (x > 0 OR w = 2) ORDER BY x, w",
			want: "TABLE public.o INDEX w () CANDIDATES; TABLE public.o INDEX w (w) RANGE; TABLE public.o INDEX x () ADAPTIVE; TABLE public.o INDEX x (x) RANGE",
		},
		{
			name: "cross_link_order_eq",
			sql:  "SELECT id FROM o WHERE e.kind = 7 ORDER BY e.kind",
			want: "TABLE public.o INDEX e_id (e_id) RANGE; TABLE public.e PRIMARY_KEY (id) RANGE path=o.e; TABLE public.e INDEX kind (kind) RANGE path=o.e",
		},
		{
			name: "cross_link_order_in",
			sql:  "SELECT id FROM o WHERE e.kind IN (7) ORDER BY e.kind",
			want: "TABLE public.o INDEX e_id (e_id) RANGE; TABLE public.e PRIMARY_KEY (id) RANGE path=o.e; TABLE public.e INDEX kind (kind) RANGE path=o.e",
		},
		{
			name:      "semi_join_order_unindexed_heap_page",
			sql:       "SELECT id FROM o WHERE x IN (SELECT k FROM j WHERE tag = 1) ORDER BY u",
			paginated: true,
			want:      "TABLE public.o PRIMARY_KEY () ADAPTIVE KO=F; TABLE public.o INDEX x (x) RANGE; TABLE public.j INDEX tag (tag) RANGE; TABLE public.j INDEX k (k) RANGE",
		},
		{
			name:      "semi_join_order_same_index_two_widths",
			sql:       "SELECT id FROM o WHERE x IN (SELECT k FROM j WHERE tag = 1) ORDER BY x",
			paginated: true,
			want:      "TABLE public.o INDEX x () ADAPTIVE KO=T; TABLE public.o INDEX x (x) RANGE; TABLE public.j INDEX tag (tag) RANGE; TABLE public.j INDEX k (k) RANGE",
		},
		{
			name:      "two_semi_joins",
			sql:       "SELECT id FROM o WHERE x IN (SELECT k FROM j WHERE tag = 1) AND y IN (SELECT k FROM j WHERE tag = 2) ORDER BY x",
			paginated: true,
			want:      "TABLE public.o INDEX x () ADAPTIVE KO=T; TABLE public.o INDEX x (x) RANGE; TABLE public.o INDEX y (y) RANGE; TABLE public.j INDEX tag (tag) RANGE; TABLE public.j INDEX k (k) RANGE; TABLE public.j INDEX tag (tag) RANGE; TABLE public.j INDEX k (k) RANGE",
		},
		{
			name: "link_cannot_switch_0bm_nullable",
			sql:  "SELECT seq FROM nb_null WHERE e.kind = 7",
			want: "TABLE public.nb_null PRIMARY_KEY () FULL; TABLE public.e PRIMARY_KEY (id) RANGE path=nb_null.e",
		},
		{
			name:  "cross_tenant_shared_lookup",
			sql:   "CROSS TENANT SELECT td.id FROM td WHERE td.s.v = 1",
			query: true,
			want:  "TABLE public.td PRIMARY_KEY () FULL; TABLE public.sh PRIMARY_KEY (id) RANGE path=td.s",
		},
		{
			name: "event_read_full_and_range",
			sql:  "SELECT _seq FROM ev WHERE _seq >= 1",
			want: "STREAM public.ev EVENT_SEQ (_seq) RANGE",
		},
		{
			name: "repeated_subqueries",
			sql:  "SELECT id FROM o WHERE x IN (SELECT k FROM j WHERE tag = 1) AND x IN (SELECT k FROM j WHERE tag = 1)",
			want: "TABLE public.o PRIMARY_KEY () ADAPTIVE; TABLE public.o INDEX x (x) RANGE; TABLE public.j INDEX tag (tag) RANGE; TABLE public.j INDEX k (k) RANGE; TABLE public.j INDEX tag (tag) RANGE; TABLE public.j INDEX k (k) RANGE",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := bind.Request{Paginated: tc.paginated, Query: tc.query, ReadOnly: tc.query}
			p := planWithCat(t, cat, tc.sql, req)
			got := formatReadsWithScope(Reads(p))
			if got != tc.want {
				t.Fatalf("Reads(%s):\ngot:  %s\nwant: %s", tc.sql, got, tc.want)
			}
		})
	}
}

func TestReadScopeSwitchReversedBranchesAndReadSame(t *testing.T) {
	cat := makeScopeCatalog(t)
	sql1 := "SELECT id FROM o WHERE x IN (SELECT k FROM j WHERE tag = 1) ORDER BY SWITCH $s WHEN 'a' THEN x WHEN 'b' THEN y END"
	sql2 := "SELECT id FROM o WHERE x IN (SELECT k FROM j WHERE tag = 1) ORDER BY SWITCH $s WHEN 'b' THEN y WHEN 'a' THEN x END"
	p1 := planWithCat(t, cat, sql1, bind.Request{Paginated: true})
	p2 := planWithCat(t, cat, sql2, bind.Request{Paginated: true})
	r1 := Reads(p1)
	r2 := Reads(p2)
	// Only the shortest width of x carries sort_branch and key_ordered.
	checkShort := func(name string, rs []Read) {
		var xRows []Read
		for _, r := range rs {
			if r.Object == "o" && r.KeyName == "x" {
				xRows = append(xRows, r)
			}
		}
		var branched int
		for _, xr := range xRows {
			if xr.SortBranch == "a" && len(xr.RangeColumns) == 0 && xr.Order == KeyOrderedPage {
				branched++
			}
			if len(xr.RangeColumns) > 0 && (xr.SortBranch != "" || xr.Order != NotPaged) {
				t.Errorf("%s: wider x row carried sort_branch=%q order=%v", name, xr.SortBranch, xr.Order)
			}
		}
		if branched != 1 {
			t.Errorf("%s: expected exactly 1 shortest-width branched x row, got %d in %v", name, branched, xRows)
		}
	}
	checkShort("order1", r1)
	checkShort("order2", r2)

	// Read.same ignores optional and scope.
	a := Read{ReadName: catalog.ReadName{ObjectType: catalog.ObjectTable, Schema: "public", Object: "o", KeyType: catalog.KeyTypePrimaryKey, Path: "o"}, Optional: true, Scope: ScopeCandidates}
	b := Read{ReadName: catalog.ReadName{ObjectType: catalog.ObjectTable, Schema: "public", Object: "o", KeyType: catalog.KeyTypePrimaryKey, Path: "o"}, Optional: false, Scope: ScopeFull}
	if !a.same(b) {
		t.Fatal("Read.same differed on optional/scope")
	}

	// Partial-prefix target PK stays separate from full-key hop lookup.
	pMid := planWithCat(t, cat, "SELECT id FROM comp_orig WHERE m.t.a > 1", bind.Request{})
	var tPKWidths [][]string
	for _, r := range Reads(pMid) {
		if r.Object == "comp_tgt" && r.KeyType == catalog.KeyTypePrimaryKey {
			tPKWidths = append(tPKWidths, r.RangeColumns)
		}
	}
	if len(tPKWidths) != 2 || !slices.Equal(tPKWidths[0], []string{"a"}) || !slices.Equal(tPKWidths[1], []string{"a", "b"}) {
		t.Fatalf("comp_tgt PK widths = %v, want [[a] [a b]] (reads=%s)", tPKWidths, formatReadsWithScope(Reads(pMid)))
	}
}

func TestReadScopeR1Fixes(t *testing.T) {
	cat := makeScopeCatalog(t)
	i64 := types.Of(types.Int64)

	comp3 := catalog.NewTable(920)
	for _, name := range []string{"a", "b", "c"} {
		if _, err := comp3.AddColumn(name, i64); err != nil {
			t.Fatal(err)
		}
	}
	if err := comp3.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	for _, cid := range []catalog.ColumnID{1, 2, 3} {
		if _, err := comp3.AddIndex(cid); err != nil {
			t.Fatal(err)
		}
	}
	cat.addTable("comp3", comp3)

	p0 := catalog.NewTable(921)
	if _, err := p0.AddColumn("id", i64); err != nil {
		t.Fatal(err)
	}
	if _, err := p0.AddColumn("v", i64); err != nil {
		t.Fatal(err)
	}
	if err := p0.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	cat.addTable("p0", p0)

	p0c3 := catalog.NewTable(922)
	for _, name := range []string{"a", "b", "c", "v"} {
		if _, err := p0c3.AddColumn(name, i64); err != nil {
			t.Fatal(err)
		}
	}
	if err := p0c3.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	cat.addTable("p0c3", p0c3)

	// F7: NOT (link) and link IS NOT DISTINCT FROM emit INDEX e_id () ADAPTIVE and FallbackSource.
	for _, sql := range []string{
		"SELECT id FROM o WHERE NOT (e.kind = 5)",
		"SELECT id FROM o WHERE e.kind IS NOT DISTINCT FROM 1",
		"SELECT id FROM o WHERE e.kind IS NOT DISTINCT FROM NULL",
	} {
		t.Run("f7_"+sql, func(t *testing.T) {
			p := planWithCat(t, cat, sql, bind.Request{})
			got := formatReadsWithScope(Reads(p))
			if !strings.Contains(got, "TABLE public.o INDEX e_id () ADAPTIVE") {
				t.Fatalf("%s missing ADAPTIVE e_id read: %s", sql, got)
			}
			sc := Scans(p)[0]
			if len(sc.Bitmap.LinkFallbacks) == 0 {
				t.Fatalf("%s missing LinkFallbacks", sql)
			}
		})
	}

	// F8: reachableOrderWidths matches ActiveNarrowWidth for OR + semi-joins, and missing width errors.
	for _, tc := range []struct {
		name string
		sql  string
		want []int
	}{
		{"semi_a_or_b", "SELECT a, b, c FROM comp3 WHERE a IN (SELECT k FROM j) AND (b = 1 OR b = 5) ORDER BY a, b, c", []int{0, 2}},
		{"semi_a_or_b_semi_c", "SELECT a, b, c FROM comp3 WHERE a IN (SELECT k FROM j) AND (b = 1 OR b = 5) AND c IN (SELECT k FROM j) ORDER BY a, b, c", []int{0, 2, 3}},
		{"a_eq_semi_b_or_c", "SELECT a, b, c FROM comp3 WHERE a = 1 AND b IN (SELECT k FROM j) AND (c = 2 OR c = 3) ORDER BY a, b, c", []int{1, 3}},
		{"or_a_semi_b", "SELECT a, b, c FROM comp3 WHERE b IN (SELECT k FROM j) AND (a = 1 OR a = 2) ORDER BY a, b, c", []int{1, 2}},
	} {
		t.Run("f8_"+tc.name, func(t *testing.T) {
			p := planWithCat(t, cat, tc.sql, bind.Request{})
			sc := Scans(p)[0]
			var got []int
			for _, ow := range sc.Bitmap.OrderWidths {
				got = append(got, ow.Width.Cols())
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("%s OrderWidths = %v, want %v", tc.sql, got, tc.want)
			}
			if _, err := sc.Bitmap.OrderWidthSource(scanplan.NarrowedCols(99)); err == nil {
				t.Fatalf("%s OrderWidthSource(99) returned nil error, want Internal", tc.sql)
			} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.Internal {
				t.Fatalf("%s OrderWidthSource(99) err = %v, want Internal", tc.sql, err)
			}
		})
	}

	// F9: non-bitmap Range semi-joins emit reachable prefix widths in EXPLAIN and error on missing width.
	for _, tc := range []struct {
		name string
		sql  string
		want []int
		text string
	}{
		{"pk_id_semi", "SELECT id FROM p0 WHERE id IN (SELECT k FROM j)", []int{0, 1}, "TABLE public.p0 PRIMARY_KEY () ADAPTIVE; TABLE public.p0 PRIMARY_KEY (id) RANGE"},
		{"pk_abc_a_eq_semi_b_c_eq", "SELECT a, b, c FROM p0c3 WHERE a = 1 AND b IN (SELECT k FROM j) AND c = 2", []int{1, 3}, "TABLE public.p0c3 PRIMARY_KEY (a) RANGE; TABLE public.p0c3 PRIMARY_KEY (a, b, c) RANGE"},
		{"pk_abc_tuple_semi", "SELECT a, b, c FROM p0c3 WHERE (a, b) IN (SELECT id, k FROM j)", []int{0, 2}, "TABLE public.p0c3 PRIMARY_KEY () ADAPTIVE; TABLE public.p0c3 PRIMARY_KEY (a, b) RANGE"},
	} {
		t.Run("f9_"+tc.name, func(t *testing.T) {
			p := planWithCat(t, cat, tc.sql, bind.Request{})
			sc := Scans(p)[0]
			var got []int
			for _, rw := range sc.RangeWidths {
				got = append(got, rw.Width.Cols())
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("%s RangeWidths = %v, want %v", tc.sql, got, tc.want)
			}
			if text := formatReadsWithScope(Reads(p)); !strings.Contains(text, tc.text) {
				t.Fatalf("%s Reads = %s, want substring %s", tc.sql, text, tc.text)
			}
			if _, err := sc.RangeWidthSource(scanplan.NarrowedCols(99)); err == nil {
				t.Fatalf("%s RangeWidthSource(99) returned nil error, want Internal", tc.sql)
			} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.Internal {
				t.Fatalf("%s RangeWidthSource(99) err = %v, want Internal", tc.sql, err)
			}
		})
	}
}
