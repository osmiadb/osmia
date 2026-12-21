package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func TestSemiScopeIsolatesNonTopLevelClauses(t *testing.T) {
	c := twoTables(t)
	for _, tc := range []struct {
		sql      string
		wantSemi int
	}{
		{"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id) AND id IN (SELECT id FROM u)", 2},
		{"SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.id = t.id)", 0},
		{"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id) OR id = 1", 0},
		{"SELECT id FROM t WHERE OPTIONAL (EXISTS (SELECT 1 FROM u WHERE u.id = t.id AND u.ref = $p))", 0},
		{"SELECT id FROM t WHERE OPTIONAL (id IN (SELECT id FROM u WHERE u.ref = $p))", 0},
		{"SELECT id FROM t WHERE (SELECT id FROM u WHERE u.ref = t.id AND EXISTS (SELECT 1 FROM u AS w WHERE w.id = u.id)) = 1", 0},
		{"SELECT id FROM t GROUP BY id HAVING EXISTS (SELECT 1 FROM u WHERE u.id = t.id)", 0},
	} {
		sel := selectIn(t, tc.sql, c)
		got := 0
		if sel.Where != nil {
			for _, term := range andTerms(sel.Where) {
				if term.Semi().IsSome() {
					got++
				}
			}
		}
		if got != tc.wantSemi {
			t.Errorf("%s: got %d top-level semi-joins, want %d", tc.sql, got, tc.wantSemi)
		}
	}
	// Verify non-top-level forms never even record closures into the active semiScope.
	for _, sql := range []string{
		"SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.id = t.id)",
		"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id) OR id = 1",
		"SELECT id FROM t WHERE OPTIONAL (EXISTS (SELECT 1 FROM u WHERE u.id = t.id AND u.ref = $p))",
		"SELECT id FROM t WHERE (SELECT id FROM u WHERE u.ref = t.id AND EXISTS (SELECT 1 FROM u AS w WHERE w.id = u.id)) = 1",
	} {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		q := p.Statement.(*syntax.Query)
		b := newBinder(configOf(Catalog{Uses: c, Reads: c}, Request{}), p.ParamNames, p.Params)
		sc := newScope(nil)
		if _, err := queryBinder(b).bindFrom(q.Selects[0].From, sc); err != nil {
			t.Fatalf("bindFrom %q: %v", sql, err)
		}
		semis := newSemiScope()
		condB := exprBinder(b)
		condB.s.ec.semis = semis
		if _, err := condB.condition(q.Selects[0].Where, sc, "WHERE"); err != nil {
			t.Fatalf("condition %q: %v", sql, err)
		}
		if len(semis.makers) != 0 {
			t.Errorf("%s: recorded %d non-top-level semi-join makers, want 0", sql, len(semis.makers))
		}
	}
}

func TestPlanSemiIsPureOverInputs(t *testing.T) {
	c := twoTables(t)
	p, perr := syntax.Parse("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id)")
	if perr != nil {
		t.Fatal(perr)
	}
	q := p.Statement.(*syntax.Query)
	b := newBinder(configOf(Catalog{Uses: c, Reads: c}, Request{}), p.ParamNames, p.Params)
	sc := newScope(nil)
	if _, err := queryBinder(b).bindFrom(q.Selects[0].From, sc); err != nil {
		t.Fatal(err)
	}
	exists := q.Selects[0].Where.(*syntax.Exists)
	sq, err := queryBinder(b).subquery(exists.Query, sc)
	if err != nil {
		t.Fatal(err)
	}
	origWhere := sq.Query.Where
	origSubqueries := len(b.s.out.subqueries)
	origNextSemi := b.s.out.nextSemi
	draft, ok := planSemiExists(false, sq, sc)
	if !ok || draft == nil {
		t.Fatalf("planSemiExists returned (%v, %v), want non-nil draft", draft, ok)
	}
	if sq.Query.Where != origWhere {
		t.Fatal("planSemiExists mutated sq.Query.Where")
	}
	if len(b.s.out.subqueries) != origSubqueries {
		t.Fatalf("planSemiExists changed subqueries count from %d to %d", origSubqueries, len(b.s.out.subqueries))
	}
	if b.s.out.nextSemi != origNextSemi {
		t.Fatalf("planSemiExists changed nextSemi from %d to %d", origNextSemi, b.s.out.nextSemi)
	}
	if _, ok := planSemiExists(true, sq, sc); ok {
		t.Fatal("planSemiExists allowed cross-tenant semi-join")
	}
}

func TestPrefetchSetDeduplicatesPreservingOrder(t *testing.T) {
	p0 := &Path{Index: 0}
	p1 := &Path{Index: 1}
	p2 := &Path{Index: 2}
	s := newPrefetchSet([]PathPrefetch{{Path: p2}, {Path: p0}, {Path: p2}})
	s.add(PathPrefetch{Path: p1})
	s.add(PathPrefetch{Path: p0})
	if len(s.list) != 3 {
		t.Fatalf("got %d prefetches, want 3", len(s.list))
	}
	want := []int{2, 0, 1}
	for i, idx := range want {
		if s.list[i].Path.Index != idx {
			t.Fatalf("list[%d].Path.Index = %d, want %d", i, s.list[i].Path.Index, idx)
		}
	}
}
