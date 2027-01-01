package plan

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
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

func TestReachableWidthsAllSubsets(t *testing.T) {
	allSubsetWidths := func(ids []bind.SemiJoinID, widthOf func(map[bind.SemiJoinID]bool) int) []scanplan.NarrowCols {
		seen := map[int]bool{}
		for mask := range 1 << len(ids) {
			pulled := make(map[bind.SemiJoinID]bool, len(ids))
			for i, id := range ids {
				if mask&(1<<i) != 0 {
					pulled[id] = true
				}
			}
			seen[widthOf(pulled)] = true
		}
		var out []scanplan.NarrowCols
		for _, w := range slices.Sorted(func(yield func(int) bool) {
			for w := range seen {
				if !yield(w) {
					return
				}
			}
		}) {
			out = append(out, scanplan.NarrowedCols(w))
		}
		return out
	}

	t.Run("range", func(t *testing.T) {
		checkRange := func(name string, r Range, ids []bind.SemiJoinID) {
			t.Helper()
			got := reachableRangeWidths(r)
			want := allSubsetWidths(ids, func(p map[bind.SemiJoinID]bool) int {
				return ActiveRangeWidth(r, p).Cols()
			})
			if !slices.Equal(got, want) {
				t.Fatalf("%s: reachableRangeWidths = %v, want exact all-subset widths %v", name, got, want)
			}
		}

		// Targeted regression: (a, b) semi-tuple + b = 1 + c semi.
		checkRange("tuple_ab_eq_b_semi_c", Range{
			Columns: []Column{
				{Tuple: &TupleEq{Order: []int{0, 1}, Semi: opt.Some(bind.SemiJoinID(0))}},
				{Equal: []EqConstraint{{}}},
				{Queries: []QueryConstraint{{Semi: opt.Some(bind.SemiJoinID(1))}}},
			},
		}, []bind.SemiJoinID{0, 1})

		// Targeted: shared SemiJoinID across two columns.
		checkRange("shared_semi_id", Range{
			Columns: []Column{
				{Queries: []QueryConstraint{{Semi: opt.Some(bind.SemiJoinID(0))}}},
				{Queries: []QueryConstraint{{Semi: opt.Some(bind.SemiJoinID(1))}}},
				{Queries: []QueryConstraint{{Semi: opt.Some(bind.SemiJoinID(0))}}},
			},
		}, []bind.SemiJoinID{0, 1})

		// Targeted: non-semi gap returns ActiveRangeWidth(r, nil).
		checkRange("no_semi_with_gap", Range{
			Columns: []Column{
				{Lower: make([]scanplan.Bound[bind.EvalExpr], 1)},
				{Equal: []EqConstraint{{}}},
			},
		}, nil)

		rng := rand.New(rand.NewPCG(1, 2))
		checked := 0
		for range 20000 {
			n := 1 + rng.IntN(4)
			var r Range
			r.Columns = make([]Column, n)
			var ids []bind.SemiJoinID
			nextID := bind.SemiJoinID(0)
			allocSemi := func() bind.SemiJoinID {
				if len(ids) > 0 && rng.IntN(8) == 0 {
					return ids[rng.IntN(len(ids))]
				}
				id := nextID
				nextID++
				ids = append(ids, id)
				return id
			}
			for i := range n {
				c := &r.Columns[i]
				if rng.IntN(4) == 0 {
					c.Equal = []EqConstraint{{}}
				}
				if rng.IntN(3) == 0 {
					c.Queries = append(c.Queries, QueryConstraint{Semi: opt.Some(allocSemi())})
				}
				if rng.IntN(6) == 0 {
					c.Queries = append(c.Queries, QueryConstraint{})
				}
				if rng.IntN(4) == 0 {
					c.Lower = make([]scanplan.Bound[bind.EvalExpr], 1)
				}
				if n-i >= 2 && rng.IntN(5) == 0 {
					w := 2 + rng.IntN(n-i-1)
					c.Tuple = &TupleEq{Order: make([]int, w)}
					if rng.IntN(3) > 0 {
						c.Tuple.Semi = opt.Some(allocSemi())
					}
				}
			}
			if len(ids) > 8 {
				continue
			}
			checkRange(fmt.Sprintf("rand_%d", checked), r, ids)
			checked++
		}
		if checked < 10000 {
			t.Fatalf("only checked %d random range cases", checked)
		}
	})

	checkOrderDef := func(t *testing.T, def *catalog.Table, name string, pred BitmapPredicate, ids []bind.SemiJoinID, requireExact bool) (hasConservative bool, consCount int) {
		t.Helper()
		got, _, cons := reachableOrderWidthsReport(def, catalog.PKKey(), pred)
		widths := make([]int, 1<<len(ids))
		for mask := range 1 << len(ids) {
			pulled := make(map[bind.SemiJoinID]bool, len(ids))
			for i, id := range ids {
				if mask&(1<<i) != 0 {
					pulled[id] = true
				}
			}
			widths[mask] = ActiveNarrowWidth(def, catalog.PKKey(), pred, pulled).Cols()
		}
		// Monotonicity: adding any semi-join must never shrink ActiveNarrowWidth.
		for mask := range 1 << len(ids) {
			for i := range len(ids) {
				if mask&(1<<i) != 0 {
					continue
				}
				next := mask | (1 << i)
				if widths[next] < widths[mask] {
					t.Fatalf("%s: ActiveNarrowWidth not monotone: mask %b (%d) -> %b (%d)", name, mask, widths[mask], next, widths[next])
				}
			}
		}
		seenWant := map[int]bool{}
		for _, w := range widths {
			seenWant[w] = true
		}
		var want []scanplan.NarrowCols
		for _, w := range slices.Sorted(func(yield func(int) bool) {
			for w := range seenWant {
				if !yield(w) {
					return
				}
			}
		}) {
			want = append(want, scanplan.NarrowedCols(w))
		}
		// Soundness: zero missing widths across all predicates.
		for _, ww := range want {
			if !slices.Contains(got, ww) {
				t.Fatalf("%s: missing width %v (got=%v want=%v)", name, ww, got, want)
			}
		}
		if requireExact && !slices.Equal(got, want) {
			var fmtPred func(e BitmapPredicate) string
			fmtPred = func(e BitmapPredicate) string {
				switch p := e.(type) {
				case *EqPred:
					return fmt.Sprintf("eq(%d)", p.Pos)
				case *RangePred:
					return fmt.Sprintf("rng(%d)", p.Pos)
				case *AndPred:
					var s []string
					for _, c := range p.Children {
						s = append(s, fmtPred(c))
					}
					return "AND(" + strings.Join(s, ",") + ")"
				case *OrPred:
					var s []string
					for _, c := range p.Children {
						s = append(s, fmtPred(c))
					}
					return "OR(" + strings.Join(s, ",") + ")"
				case *SemiJoinPred:
					return fmt.Sprintf("SEMI[%d](%s)", p.Semi.ID, fmtPred(p.Leaf))
				case *PKPred:
					return fmt.Sprintf("PK(cols=%d)", len(p.KeyRange.Columns))
				case *UniquePred:
					return fmt.Sprintf("UQ(key=%v,cols=%d)", p.Key, len(p.KeyRange.Columns))
				case *NotPred, *OptionalPred, *InPred, *InQueryPred, *InArrayPred,
					*IsNullPred, *HasPred, *HasAnyPred, *HasAllPred, *LinkPred,
					*NotDistinctPred, *TupleInQueryPred:
					return fmt.Sprintf("%T", e)
				default:
					return fmt.Sprintf("%T", e)
				}
			}
			var masks []string
			for mask := range 1 << len(ids) {
				masks = append(masks, fmt.Sprintf("%b:%d", mask, widths[mask]))
			}
			t.Fatalf("%s: baseW=%v evalNil=%v reachableOrderWidths = %v, want exact all-subset widths %v (cons=%v)\nmasks=%v\npred=%s", name, narrowWidth(def, catalog.PKKey(), pred), ActiveNarrowWidth(def, catalog.PKKey(), pred, nil), got, want, cons, masks, fmtPred(pred))
		}
		surplus := 0
		for _, gw := range got {
			if !seenWant[gw.Cols()] {
				surplus++
			}
		}
		if surplus != len(cons) {
			t.Fatalf("%s: unwitnessed surplus count=%d != conservative=%v (got=%v want=%v)", name, surplus, cons, got, want)
		}
		return surplus > 0, surplus
	}

	t.Run("order", func(t *testing.T) {
		def := catalog.NewTable(990)
		for _, name := range []string{"a", "b", "c", "d"} {
			if _, err := def.AddColumn(name, types.Of(types.Int64)); err != nil {
				t.Fatal(err)
			}
		}
		if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2, 3, 4}); err != nil {
			t.Fatal(err)
		}
		eq := func(p int) BitmapPredicate { return &EqPred{Pos: catalog.ColPos(p)} }
		ineq := func(p int) BitmapPredicate { return &RangePred{Pos: catalog.ColPos(p)} }
		semi := func(id bind.SemiJoinID, leaf BitmapPredicate) BitmapPredicate {
			return &SemiJoinPred{Semi: bind.SemiJoinRef{ID: id}, Leaf: leaf}
		}
		checkOrder := func(name string, pred BitmapPredicate, ids []bind.SemiJoinID, requireExact bool) (bool, int) {
			t.Helper()
			return checkOrderDef(t, def, name, pred, ids, requireExact)
		}

		// Targeted regression: a IN semi AND b IN semi AND (a, b, c) IN semi -> [0, 1, 2, 3].
		checkOrder("semi_a_semi_b_semitup_abc", &AndPred{Children: []BitmapPredicate{
			semi(0, eq(0)),
			semi(1, eq(1)),
			semi(2, &PKPred{KeyRange: Range{Columns: []Column{{Tuple: &TupleEq{Order: []int{0, 1, 2}}}, {}, {}}}}),
		}}, []bind.SemiJoinID{0, 1, 2}, true)

		// Targeted multi-OR interaction: (a=1 OR a=2) AND ((c=1 AND d=1) OR (c=2 AND d=2)) AND semi(a) AND semi(b) AND semi(c).
		checkOrder("multi_or_needs_both_col0_and_col2_excluded", &AndPred{Children: []BitmapPredicate{
			&OrPred{Children: []BitmapPredicate{eq(0), eq(0)}},
			&OrPred{Children: []BitmapPredicate{
				&AndPred{Children: []BitmapPredicate{eq(2), eq(3)}},
				&AndPred{Children: []BitmapPredicate{eq(2), eq(3)}},
			}},
			semi(0, eq(0)),
			semi(1, eq(1)),
			semi(2, eq(2)),
		}}, []bind.SemiJoinID{0, 1, 2}, true)

		// Targeted R3-F1: (a=2 OR (a=1 AND ((c=1 AND d=1) OR c=3))) AND semi(b) AND semi(a) AND semi(c).
		// Must be strictly monotone and include full width 4 (reachable widths [1, 4]).
		r3f1Pred := &AndPred{Children: []BitmapPredicate{
			&OrPred{Children: []BitmapPredicate{
				eq(0),
				&AndPred{Children: []BitmapPredicate{
					eq(0),
					&OrPred{Children: []BitmapPredicate{
						&AndPred{Children: []BitmapPredicate{eq(2), eq(3)}},
						eq(2),
					}},
				}},
			}},
			semi(0, eq(1)),
			semi(1, eq(0)),
			semi(2, eq(2)),
		}}
		checkOrder("r3_f1_x4_nested_or", r3f1Pred, []bind.SemiJoinID{0, 1, 2}, true)
		if got := reachableOrderWidths(def, catalog.PKKey(), r3f1Pred); !slices.Equal(got, []scanplan.NarrowCols{1, 4}) {
			t.Fatalf("r3_f1_x4_nested_or widths = %v, want [1 4]", got)
		}

		// Targeted: non-narrowing arm (unindexed col x=99) and gap-blocked arm (c=3 behind a=1) stay at width 1.
		nonKeyEq := &EqPred{Pos: catalog.ColPos(99)}
		for _, tc := range []struct {
			name string
			pred BitmapPredicate
		}{
			{"unindexed_or_arm", &AndPred{Children: []BitmapPredicate{eq(0), &OrPred{Children: []BitmapPredicate{nonKeyEq, eq(1)}}}}},
			{"gap_blocked_or_arm", &AndPred{Children: []BitmapPredicate{eq(0), &OrPred{Children: []BitmapPredicate{eq(2), eq(1)}}}}},
		} {
			if got := ActiveNarrowWidth(def, catalog.PKKey(), tc.pred, nil); got != 1 {
				t.Fatalf("%s: ActiveNarrowWidth = %v, want 1", tc.name, got)
			}
		}

		// Targeted: previously non-monotone single OR is now monotone at width 2.
		checkOrder("monotone_single_or", &AndPred{Children: []BitmapPredicate{
			&OrPred{Children: []BitmapPredicate{
				eq(0),
				&AndPred{Children: []BitmapPredicate{eq(0), eq(1)}},
			}},
			semi(0, eq(0)),
		}}, []bind.SemiJoinID{0}, true)

		// Targeted: shared SemiJoinID across two SemiJoinPreds.
		checkOrder("shared_semi_id", &AndPred{Children: []BitmapPredicate{
			semi(0, eq(0)),
			semi(1, eq(1)),
			semi(0, eq(2)),
		}}, []bind.SemiJoinID{0, 1}, true)

		// Targeted: nested OrPred inside OrPred arm with non-OR semi-join leaves.
		checkOrder("nested_or_with_semis", &AndPred{Children: []BitmapPredicate{
			&OrPred{Children: []BitmapPredicate{
				&AndPred{Children: []BitmapPredicate{eq(0), &OrPred{Children: []BitmapPredicate{eq(1), eq(2)}}}},
				eq(0),
			}},
			semi(0, eq(1)),
			semi(1, eq(0)),
			semi(2, eq(2)),
		}}, []bind.SemiJoinID{0, 1, 2}, true)

		rng := rand.New(rand.NewPCG(3, 4))
		var randOr func(depth int) BitmapPredicate
		randOr = func(depth int) BitmapPredicate {
			arms := make([]BitmapPredicate, 2)
			for i := range arms {
				switch rng.IntN(5) {
				case 0:
					arms[i] = eq(rng.IntN(4))
				case 1:
					arms[i] = &AndPred{Children: []BitmapPredicate{eq(rng.IntN(4)), eq(rng.IntN(4))}}
				case 2:
					if depth > 0 {
						arms[i] = &AndPred{Children: []BitmapPredicate{eq(rng.IntN(4)), randOr(depth - 1)}}
					} else {
						arms[i] = ineq(rng.IntN(4))
					}
				case 3:
					arms[i] = &EqPred{Pos: catalog.ColPos(99)}
				default:
					arms[i] = ineq(rng.IntN(4))
				}
			}
			return &OrPred{Children: arms}
		}

		// No-OR and single-column depth-1 OR predicates must be exact (0 missing, 0 surplus).
		exactNoOr := 0
		for exactNoOr < 10000 {
			numTerms := 1 + rng.IntN(6)
			ch := make([]BitmapPredicate, 0, numTerms)
			var ids []bind.SemiJoinID
			nextID := bind.SemiJoinID(0)
			for range numTerms {
				p := rng.IntN(4)
				switch rng.IntN(6) {
				case 0:
					ch = append(ch, eq(p))
				case 1:
					ch = append(ch, ineq(p))
				default:
					id := nextID
					nextID++
					ids = append(ids, id)
					if rng.IntN(4) == 0 {
						w := 2 + rng.IntN(3)
						cols := make([]Column, w)
						cols[0].Tuple = &TupleEq{Order: make([]int, w)}
						ch = append(ch, semi(id, &PKPred{KeyRange: Range{Columns: cols}}))
					} else if rng.IntN(3) == 0 {
						ch = append(ch, semi(id, ineq(p)))
					} else {
						ch = append(ch, semi(id, eq(p)))
					}
				}
			}
			if len(ids) > 6 {
				continue
			}
			checkOrder(fmt.Sprintf("no_or_%d", exactNoOr), &AndPred{Children: ch}, ids, true)
			exactNoOr++
		}

		exactSingleCol := 0
		for exactSingleCol < 10000 {
			numTerms := 1 + rng.IntN(6)
			ch := make([]BitmapPredicate, 0, numTerms)
			var ids []bind.SemiJoinID
			nextID := bind.SemiJoinID(0)
			for range numTerms {
				p := rng.IntN(4)
				switch rng.IntN(5) {
				case 0:
					ch = append(ch, eq(p))
				case 1:
					ch = append(ch, ineq(p))
				case 2:
					ch = append(ch, randOr(0))
				default:
					id := nextID
					nextID++
					ids = append(ids, id)
					if rng.IntN(4) == 0 {
						ch = append(ch, semi(id, ineq(p)))
					} else {
						ch = append(ch, semi(id, eq(p)))
					}
				}
			}
			if len(ids) > 6 {
				continue
			}
			checkOrder(fmt.Sprintf("single_col_%d", exactSingleCol), &AndPred{Children: ch}, ids, true)
			exactSingleCol++
		}

		checked := 0
		conservativeCases := 0
		conservativeWidths := 0
		for checked < 100000 {
			numTerms := 1 + rng.IntN(6)
			ch := make([]BitmapPredicate, 0, numTerms)
			var ids []bind.SemiJoinID
			nextID := bind.SemiJoinID(0)
			allocSemi := func() bind.SemiJoinID {
				if len(ids) > 0 && rng.IntN(8) == 0 {
					return ids[rng.IntN(len(ids))]
				}
				id := nextID
				nextID++
				ids = append(ids, id)
				return id
			}
			for range numTerms {
				p := rng.IntN(4)
				switch rng.IntN(7) {
				case 0:
					ch = append(ch, eq(p))
				case 1:
					ch = append(ch, ineq(p))
				case 2:
					ch = append(ch, randOr(2))
				default:
					id := allocSemi()
					switch rng.IntN(4) {
					case 0:
						w := 2 + rng.IntN(3)
						cols := make([]Column, w)
						cols[0].Tuple = &TupleEq{Order: make([]int, w)}
						ch = append(ch, semi(id, &PKPred{KeyRange: Range{Columns: cols}}))
					case 1:
						// Multi-column leaf carrying ineq on an earlier col and eq on a later col.
						ch = append(ch, semi(id, &AndPred{Children: []BitmapPredicate{ineq(p), eq(rng.IntN(4))}}))
					case 2:
						ch = append(ch, semi(id, ineq(p)))
					default:
						ch = append(ch, semi(id, eq(p)))
					}
				}
			}
			if len(ids) > 6 {
				continue
			}
			hasCons, nCons := checkOrder(fmt.Sprintf("rand_%d", checked), &AndPred{Children: ch}, ids, false)
			if hasCons {
				conservativeCases++
				conservativeWidths += nCons
			}
			checked++
		}
		t.Logf("order brute-force: noOrExact=%d singleColDepth1Exact=%d nestedOrTuple=%d conservativeCases=%d conservativeWidths=%d", exactNoOr, exactSingleCol, checked, conservativeCases, conservativeWidths)
	})

	t.Run("order_n5_to_7", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(5, 7))
		checked := 0
		conservativeCases := 0
		conservativeWidths := 0
		for checked < 50000 {
			n := 5 + rng.IntN(3)
			def := catalog.NewTable(991)
			pkIDs := make([]catalog.ColumnID, n)
			for i := range n {
				id, err := def.AddColumn(fmt.Sprintf("c%d", i), types.Of(types.Int64))
				if err != nil {
					t.Fatal(err)
				}
				pkIDs[i] = id
			}
			if err := def.SetPrimaryKey("_pkey", pkIDs); err != nil {
				t.Fatal(err)
			}
			uqByMask := map[uint8]catalog.ConstraintID{}
			getUnique := func(cols []int) catalog.ConstraintID {
				var mask uint8
				for _, c := range cols {
					mask |= 1 << c
				}
				if id, ok := uqByMask[mask]; ok {
					return id
				}
				colIDs := make([]catalog.ColumnID, len(cols))
				for i, c := range cols {
					colIDs[i] = pkIDs[c]
				}
				id, err := def.AddUnique(fmt.Sprintf("u_%d", mask), colIDs)
				if err != nil {
					t.Fatal(err)
				}
				uqByMask[mask] = id
				return id
			}
			eq := func(p int) BitmapPredicate { return &EqPred{Pos: catalog.ColPos(p)} }
			ineq := func(p int) BitmapPredicate { return &RangePred{Pos: catalog.ColPos(p)} }
			semi := func(id bind.SemiJoinID, leaf BitmapPredicate) BitmapPredicate {
				return &SemiJoinPred{Semi: bind.SemiJoinRef{ID: id}, Leaf: leaf}
			}
			var randOr func(depth int) BitmapPredicate
			randOr = func(depth int) BitmapPredicate {
				arms := make([]BitmapPredicate, 2)
				for i := range arms {
					switch rng.IntN(5) {
					case 0:
						arms[i] = eq(rng.IntN(n))
					case 1:
						arms[i] = &AndPred{Children: []BitmapPredicate{eq(rng.IntN(n)), eq(rng.IntN(n))}}
					case 2:
						if depth > 0 {
							arms[i] = &AndPred{Children: []BitmapPredicate{eq(rng.IntN(n)), randOr(depth - 1)}}
						} else {
							arms[i] = &AndPred{Children: []BitmapPredicate{eq(rng.IntN(n)), ineq(rng.IntN(n))}}
						}
					case 3:
						arms[i] = &EqPred{Pos: catalog.ColPos(99)}
					default:
						arms[i] = ineq(rng.IntN(n))
					}
				}
				return &OrPred{Children: arms}
			}

			numTerms := 3 + rng.IntN(6)
			ch := make([]BitmapPredicate, 0, numTerms)
			var ids []bind.SemiJoinID
			nextID := bind.SemiJoinID(0)
			allocSemi := func() bind.SemiJoinID {
				if len(ids) > 0 && rng.IntN(8) == 0 {
					return ids[rng.IntN(len(ids))]
				}
				id := nextID
				nextID++
				ids = append(ids, id)
				return id
			}
			for range numTerms {
				p := rng.IntN(n)
				switch rng.IntN(8) {
				case 0:
					ch = append(ch, eq(p))
				case 1:
					ch = append(ch, ineq(p))
				case 2, 3:
					ch = append(ch, randOr(2))
				default:
					id := allocSemi()
					switch rng.IntN(5) {
					case 0, 1:
						w := 2 + rng.IntN(2)
						perm := rng.Perm(n)[:w]
						slices.Sort(perm)
						uq := getUnique(perm)
						cols := make([]Column, w)
						order := make([]int, w)
						for i := range w {
							order[i] = i
						}
						cols[0].Tuple = &TupleEq{Order: order}
						ch = append(ch, semi(id, &UniquePred{Key: catalog.UniqueKey(uq), KeyRange: Range{Columns: cols}}))
					case 2:
						w := 2 + rng.IntN(min(3, n-1))
						cols := make([]Column, w)
						cols[0].Tuple = &TupleEq{Order: make([]int, w)}
						ch = append(ch, semi(id, &PKPred{KeyRange: Range{Columns: cols}}))
					case 3:
						ch = append(ch, semi(id, &AndPred{Children: []BitmapPredicate{ineq(p), eq(rng.IntN(n))}}))
					default:
						if rng.IntN(3) == 0 {
							ch = append(ch, semi(id, ineq(p)))
						} else {
							ch = append(ch, semi(id, eq(p)))
						}
					}
				}
			}
			if len(ids) > 6 || len(ids) == 0 {
				continue
			}
			hasCons, nCons := checkOrderDef(t, def, fmt.Sprintf("wide_n%d_%d", n, checked), &AndPred{Children: ch}, ids, false)
			if hasCons {
				conservativeCases++
				conservativeWidths += nCons
			}
			checked++
		}
		t.Logf("order n=5..7 brute-force: checked=%d conservativeCases=%d conservativeWidths=%d", checked, conservativeCases, conservativeWidths)
	})
}

func TestReachableOrderWidthsHighColumnPolynomial(t *testing.T) {
	const k = 20
	cat := newMultiTableCat()
	tbl := catalog.NewTable(995)
	pkIDs := make([]catalog.ColumnID, k)
	for i := range k {
		id, err := tbl.AddColumn(fmt.Sprintf("c%d", i), types.Of(types.Int64))
		if err != nil {
			t.Fatal(err)
		}
		pkIDs[i] = id
	}
	if err := tbl.SetPrimaryKey("_pkey", pkIDs); err != nil {
		t.Fatal(err)
	}
	for _, id := range pkIDs {
		if _, err := tbl.AddIndex(id); err != nil {
			t.Fatal(err)
		}
	}
	cat.addTable("x20", tbl)

	sm := catalog.NewTable(996)
	if _, err := sm.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := sm.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	cat.addTable("sm", sm)

	var parts []string
	parts = append(parts, "(c0 = 1 OR c0 = 2)", "c19 = 5")
	for i := 1; i < k-1; i++ {
		parts = append(parts, fmt.Sprintf("c%d IN (SELECT id FROM sm)", i))
	}
	var cols []string
	for i := range k {
		cols = append(cols, fmt.Sprintf("c%d", i))
	}
	sql := fmt.Sprintf("SELECT %s FROM x20 WHERE %s ORDER BY %s", strings.Join(cols, ", "), strings.Join(parts, " AND "), strings.Join(cols, ", "))
	p := planWithCat(t, cat, sql, bind.Request{})
	sc := Scans(p)[0]
	var planWidths []scanplan.NarrowCols
	for _, ow := range sc.Bitmap.OrderWidths {
		planWidths = append(planWidths, ow.Width)
	}
	widths, evals, cons := reachableOrderWidthsReport(tbl, catalog.PKKey(), sc.Bitmap.Where)

	var want []scanplan.NarrowCols
	for w := 1; w <= k-2; w++ {
		want = append(want, scanplan.NarrowedCols(w))
	}
	want = append(want, scanplan.NarrowedCols(k))
	if !slices.Equal(planWidths, want) || !slices.Equal(widths, want) {
		t.Fatalf("k=20 planWidths=%v widths=%v, want %v", planWidths, widths, want)
	}
	if len(cons) != 0 {
		t.Fatalf("k=20 emitted conservative widths %v, want none", cons)
	}
	const maxEvals = 256
	if evals > maxEvals {
		t.Fatalf("k=20 used %d evaluations, want <= %d (polynomial)", evals, maxEvals)
	}
	t.Logf("k=20: widths=%d evals=%d conservative=%d", len(widths), evals, len(cons))
}

func TestReachableOrderWidthsMonotone3SATSound(t *testing.T) {
	// Monotone-3-SAT reduction instance:
	//   positive clauses: P0 = {0, 1}, P1 = {1, 2}, P2 = {0, 2}
	//   negative clause:  N0 = {0, 1, 2}
	//   columns: [y0, y1, y2, x0, x1, x2, z] (n = 7), target w = 6.
	def := catalog.NewTable(997)
	for _, name := range []string{"y0", "y1", "y2", "x0", "x1", "x2", "z"} {
		if _, err := def.AddColumn(name, types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2, 3, 4, 5, 6, 7}); err != nil {
		t.Fatal(err)
	}
	uq0, err := def.AddUnique("u0", []catalog.ColumnID{1, 3, 4})
	if err != nil {
		t.Fatal(err)
	}
	uq1, err := def.AddUnique("u1", []catalog.ColumnID{1, 2, 5})
	if err != nil {
		t.Fatal(err)
	}
	uq2, err := def.AddUnique("u2", []catalog.ColumnID{2, 3, 6})
	if err != nil {
		t.Fatal(err)
	}
	eq := func(p int) BitmapPredicate { return &EqPred{Pos: catalog.ColPos(p)} }
	tupSemi := func(id bind.SemiJoinID, uq catalog.ConstraintID) BitmapPredicate {
		return &SemiJoinPred{
			Semi: bind.SemiJoinRef{ID: id},
			Leaf: &UniquePred{Key: catalog.UniqueKey(uq), KeyRange: Range{Columns: []Column{{Tuple: &TupleEq{Order: []int{0, 1, 2}}}, {}, {}}}},
		}
	}
	pred := &AndPred{Children: []BitmapPredicate{
		&OrPred{Children: []BitmapPredicate{
			&AndPred{Children: []BitmapPredicate{eq(3), eq(4), eq(5)}},
			&AndPred{Children: []BitmapPredicate{eq(3), eq(4), eq(5)}},
		}},
		&OrPred{Children: []BitmapPredicate{eq(6), eq(6)}},
		tupSemi(0, uq0),
		tupSemi(1, uq1),
		tupSemi(2, uq2),
	}}
	got, evals, cons := reachableOrderWidthsReport(def, catalog.PKKey(), pred)
	seenWant := map[int]bool{}
	for mask := range 1 << 3 {
		pulled := map[bind.SemiJoinID]bool{}
		for i := range 3 {
			if mask&(1<<i) != 0 {
				pulled[bind.SemiJoinID(i)] = true
			}
		}
		seenWant[ActiveNarrowWidth(def, catalog.PKKey(), pred, pulled).Cols()] = true
	}
	for w := range seenWant {
		if !slices.Contains(got, scanplan.NarrowedCols(w)) {
			t.Fatalf("monotone-3sat missing reachable width %d (got=%v)", w, got)
		}
	}
	t.Logf("monotone-3sat: got=%v evals=%d conservative=%v", got, evals, cons)
}
