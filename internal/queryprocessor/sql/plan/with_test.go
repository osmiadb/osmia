package plan

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// EXPLAIN shows each table that a query of WITH reads once, at its place
// in the text, whatever the number of the items that name the query, and
// nothing of a query of WITH that no item names. It shows the tables of
// each SELECT of a UNION, and no read for unnest.
func TestTheReadsOfWithUnionAndUnnestAreInTheOrderOfTheText(t *testing.T) {
	c := joined(t)
	for _, q := range []struct {
		sql  string
		want []string
	}{
		{"WITH w AS (SELECT a FROM t WHERE a = 1) SELECT * FROM u WHERE u.a IN (SELECT w.a FROM w)", []string{"TABLE public.t PRIMARY_KEY (a)", "TABLE public.u PRIMARY_KEY ()"}},
		{"WITH w AS (SELECT id FROM u) SELECT * FROM w AS x WHERE EXISTS (SELECT 1 FROM w AS y WHERE y.id = x.id)", []string{"TABLE public.u PRIMARY_KEY ()"}},
		{"WITH w AS (SELECT id FROM u), v AS (SELECT a FROM t) SELECT * FROM v", []string{"TABLE public.t PRIMARY_KEY ()"}},
		{"WITH w AS (SELECT id FROM u), v AS (SELECT id FROM w) SELECT a FROM t", []string{"TABLE public.t PRIMARY_KEY ()"}},
		{"WITH w AS (SELECT id FROM u), v AS (SELECT id FROM w) SELECT * FROM t WHERE t.c IN (SELECT v.id FROM v)", []string{"TABLE public.u PRIMARY_KEY ()", "TABLE public.t PRIMARY_KEY ()"}},
		{"SELECT a FROM t WHERE a = ? UNION SELECT id FROM u UNION ALL SELECT x FROM unnest(ARRAY[1]) AS x", []string{"TABLE public.t PRIMARY_KEY (a)", "TABLE public.u PRIMARY_KEY ()"}},
		{"SELECT u.id FROM u, unnest(ARRAY[u.a]) AS x WHERE EXISTS (SELECT 1 FROM t WHERE t.a = x)", []string{"TABLE public.u PRIMARY_KEY ()", "TABLE public.t PRIMARY_KEY (a)"}},
	} {
		p := Build(selectOf(t, c, q.sql, types.Of(types.Int64)))
		if got := readsOf(p); !slices.Equal(got, q.want) {
			t.Errorf("the reads of %q = %q, want %q", q.sql, got, q.want)
		}
	}
}

// The parts of a UNION each run their clauses, and the Union node gives
// their rows before ORDER BY and LIMIT, which read the rows of the result.
func TestTheNodesOfAUnion(t *testing.T) {
	c := joined(t)
	for _, q := range []struct {
		sql, want string
		dedup     int
	}{
		{"SELECT a FROM t UNION ALL SELECT id FROM u", "Union(Project(Scan), Project(Scan))", 0},
		{"SELECT a FROM t UNION SELECT id FROM u UNION ALL SELECT 1 ORDER BY a LIMIT 1", "Limit(Sort(Union(Project(Scan), Project(Scan), Project(OneRow))))", 2},
		{"SELECT a FROM t UNION ALL SELECT id FROM u UNION SELECT 1", "Union(Project(Scan), Project(Scan), Project(OneRow))", 3},
		{"WITH w AS (SELECT id FROM u) SELECT x FROM w, unnest(ARRAY[w.id]) AS x", "Project(Join(WithScan, Unnest))", 0},
	} {
		root := Build(selectOf(t, c, q.sql)).(*Select).Root
		if got := shape(root); got != q.want {
			t.Errorf("the nodes of %q = %s, want %s", q.sql, got, q.want)
		}
		var dedup int
		for n := root; n != nil; {
			if u, ok := n.(*Union); ok {
				dedup = u.Dedup
				break
			}
			if in := n.Inputs(); len(in) == 1 {
				n = in[0]
			} else {
				n = nil
			}
		}
		if dedup != q.dedup {
			t.Errorf("the Union of %q dedups %d parts, want %d", q.sql, dedup, q.dedup)
		}
	}
}
