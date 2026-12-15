package plan

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// switchPlanOf returns the plan of the SELECT sql with ORDER BY SWITCH on the
// table tbl, paginated when paginated is true.
func switchPlanOf(t *testing.T, tbl *catalog.Table, sql string, paginated bool) *Select {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	c := oneTable{t: tbl}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, bind.Request{Paginated: paginated})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	sel := Build(bound.Statement).(*Select)
	if sel.Switch == nil || sel.Root != nil || sel.Page != nil {
		t.Fatalf("plan %q: Switch %v, Root %v, Page %v; want a Switch alone", sql, sel.Switch, sel.Root, sel.Page)
	}
	return sel
}

// explainRows formats the reads of p with their labels and page orders.
func explainRows(p Plan) string {
	var parts []string
	for _, r := range Reads(p) {
		parts = append(parts, fmt.Sprintf("%s [%s] %d", r.String(), r.SortBranch, r.Order))
	}
	return strings.Join(parts, "; ")
}

// Each branch of ORDER BY SWITCH chooses its reads for its own order, and
// a paginated SELECT completes the order of each branch with the primary key
// in the direction of the last item of the branch. EXPLAIN gives the top-level
// read of each branch once, with its label, in the order of the branches,
// and each read that the branches share once, without a label.
func TestEachBranchOfASwitchHasItsOwnPlan(t *testing.T) {
	tbl := keyed(t)
	sql := "SELECT a FROM t WHERE f = 1 ORDER BY SWITCH $s DEFAULT 'by_d' WHEN 'by_d' THEN d WHEN 'by_g' THEN g DESC WHEN 'by_pk' THEN a, b END"
	for _, tc := range []struct {
		paginated bool
		reads     string
	}{
		{false, "TABLE public.t INDEX f (f) [] 0; TABLE public.t INDEX d () [by_d] 0; TABLE public.t INDEX f (f) [by_g] 0; TABLE public.t PRIMARY_KEY () [by_pk] 0"},
		{true, "TABLE public.t INDEX f (f) [] 0; TABLE public.t INDEX d () [by_d] 1; TABLE public.t INDEX f (f) [by_g] 2; TABLE public.t PRIMARY_KEY () [by_pk] 1"},
	} {
		p := switchPlanOf(t, tbl, sql, tc.paginated)
		if got := explainRows(p); got != tc.reads {
			t.Errorf("paginated %v: the reads are %q, want %q", tc.paginated, got, tc.reads)
		}
		if !tc.paginated {
			continue
		}
		for i, want := range []struct {
			order KeyOrder
			desc  []bool
		}{
			{ForwardKeyOrder, []bool{false, false, false}},
			{NoKeyOrder, []bool{true, true, true}},
			{ForwardKeyOrder, []bool{false, false}},
		} {
			br := p.Switch.Branches[i]
			var desc []bool
			for _, k := range br.Page.Order {
				desc = append(desc, k.Desc)
			}
			if br.Page.KeyOrder != want.order || !slices.Equal(desc, want.desc) {
				t.Errorf("branch %s: KeyOrder %v, DESC of the order %v; want %v, %v", br.Label, br.Page.KeyOrder, desc, want.order, want.desc)
			}
		}
	}
}

// The reads of the indexes that WHERE narrows, which the branches share,
// come together before the top-level reads, also when an index that orders
// a branch sorts between them by its name.
func TestTheSharedReadsOfWhereComeTogetherBeforeTheBranches(t *testing.T) {
	tbl := catalog.NewTable(7)
	for _, name := range []string{"id", "a", "b", "c"} {
		if _, err := tbl.AddColumn(name, types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	for _, colID := range []catalog.ColumnID{2, 3, 4} {
		if _, err := tbl.AddIndex(colID); err != nil {
			t.Fatal(err)
		}
	}
	sql := "SELECT id FROM t WHERE a = 1 AND b = 2 AND c = 3 ORDER BY SWITCH $s WHEN 'br1' THEN a, c WHEN 'br2' THEN b END"
	for _, tc := range []struct {
		paginated bool
		reads     string
	}{
		{false, "TABLE public.t INDEX a (a) [] 0; TABLE public.t INDEX b (b) [] 0; TABLE public.t INDEX c (c) [] 0; TABLE public.t INDEX a (a) [br1] 0; TABLE public.t INDEX c (c) [br1] 0; TABLE public.t INDEX b (b) [br2] 0"},
		{true, "TABLE public.t INDEX a (a) [] 0; TABLE public.t INDEX b (b) [] 0; TABLE public.t INDEX c (c) [] 0; TABLE public.t INDEX a (a) [br1] 1; TABLE public.t INDEX c (c) [br1] 1; TABLE public.t INDEX b (b) [br2] 1"},
	} {
		if got := explainRows(switchPlanOf(t, tbl, sql, tc.paginated)); got != tc.reads {
			t.Errorf("paginated %v: the reads are %q, want %q", tc.paginated, got, tc.reads)
		}
	}
}
