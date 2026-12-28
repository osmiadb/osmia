package bind

import (
	"reflect"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestReturningRejectsBareParamInUnionSubquery(t *testing.T) {
	c := twoTables(t)
	for _, sql := range []string{
		"INSERT INTO t (id, name) VALUES (1, 'a') RETURNING (SELECT $p UNION ALL SELECT 1) AS x",
		"DELETE FROM t RETURNING (SELECT $p UNION ALL SELECT 'a')",
	} {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		_, err := Bind(p, Catalog{Uses: c, Reads: c}, Request{})
		if err == nil {
			t.Fatalf("%s: expected TYPE_MISMATCH, got nil", sql)
		}
		if reasonOf(err) != reasons.TypeMismatch || !strings.Contains(err.Error(), "the parameter $p has no type from its static context") {
			t.Fatalf("%s: got %v, want TYPE_MISMATCH mentioning $p has no type from its static context", sql, err)
		}
	}
}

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
		{"SELECT id FROM t WHERE EXISTS (SELECT (SELECT 1 FROM u AS w WHERE w.id = u.id AND EXISTS (SELECT 1 FROM u AS z WHERE z.id = w.id)) FROM u WHERE u.id = t.id)", 0},
		{"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id) IN (SELECT id = 1 FROM u)", 0},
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
	// Verify non-top-level forms never record closures into the active semiScope.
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
		if _, err := b.bindFrom(q.Selects[0].From, sc); err != nil {
			t.Fatalf("bindFrom %q: %v", sql, err)
		}
		semis := newSemiScope()
		if _, err := b.bindWhereTerm(q.Selects[0].Where, sc, semis); err != nil {
			t.Fatalf("bindWhereTerm %q: %v", sql, err)
		}
		if len(semis.makers) != 0 {
			t.Errorf("%s: recorded %d non-top-level semi-join makers, want 0", sql, len(semis.makers))
		}
	}
	// Verify EXISTS nested inside the LHS of a top-level IN is never recorded.
	{
		const sql = "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id) IN (SELECT id = 1 FROM u)"
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		q := p.Statement.(*syntax.Query)
		b := newBinder(configOf(Catalog{Uses: c, Reads: c}, Request{}), p.ParamNames, p.Params)
		sc := newScope(nil)
		if _, err := b.bindFrom(q.Selects[0].From, sc); err != nil {
			t.Fatalf("bindFrom %q: %v", sql, err)
		}
		semis := newSemiScope()
		if _, err := b.bindWhereTerm(q.Selects[0].Where, sc, semis); err != nil {
			t.Fatalf("bindWhereTerm %q: %v", sql, err)
		}
		for x := range semis.makers {
			if _, isExists := x.Form().(ExistsForm); isExists {
				t.Fatalf("%s: recorded nested EXISTS on LHS of IN as a semi-join candidate", sql)
			}
		}
	}
}

func TestPlanSemiIsPureOverInputs(t *testing.T) {
	c := twoTables(t)
	p, perr := syntax.Parse("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id AND u.ref > 0)")
	if perr != nil {
		t.Fatal(perr)
	}
	q := p.Statement.(*syntax.Query)
	b := newBinder(configOf(Catalog{Uses: c, Reads: c}, Request{}), p.ParamNames, p.Params)
	sc := newScope(nil)
	if _, err := b.bindFrom(q.Selects[0].From, sc); err != nil {
		t.Fatal(err)
	}
	exists := q.Selects[0].Where.(*syntax.Exists)
	sq, err := b.subquery(exists.Query, sc)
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
	exDraft := draft.(existsSemiDraft)
	if exDraft.probeWhere == origWhere {
		t.Fatal("expected existsSemiDraft.probeWhere to be a newly constructed expression distinct from origWhere")
	}
	m := &semiMaterializer{out: b.s.out, pass: b.s.pass}
	draft.accept(m)
	if sq.Query.Where != exDraft.probeWhere {
		t.Fatal("semiMaterializer.exists did not write probeWhere onto sq.Query.Where")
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
	var z prefetchSet
	z.add(PathPrefetch{Path: p1})
	z.add(PathPrefetch{Path: p0})
	z.add(PathPrefetch{Path: p1})
	if len(z.list) != 2 || z.list[0].Path.Index != 1 || z.list[1].Path.Index != 0 {
		t.Fatalf("zero-value prefetchSet got %d entries, want [1, 0]", len(z.list))
	}
	var rz relPrefetchSet
	rz.add(relPrefetch{path: p2})
	rz.add(relPrefetch{path: p0})
	rz.add(relPrefetch{path: p2})
	if len(rz.list) != 2 || rz.list[0].path.Index != 2 || rz.list[1].path.Index != 0 {
		t.Fatalf("zero-value relPrefetchSet got %d entries, want [2, 0]", len(rz.list))
	}
}

func TestBinderDDLAndExprsBoundary(t *testing.T) {
	tbl := items(t)
	var usesReads, readReads, snapReads int
	uses := oneTable{t: tbl, reads: &usesReads}
	reads := oneTable{t: tbl, reads: &readReads}
	snap := oneTable{t: tbl, reads: &snapReads}
	cfg := bindConfig{catalog: Catalog{Uses: uses, Reads: reads, Snapshot: snap}, query: true, paginated: true, readOnly: true}
	lvl := &level{}
	sq := &BoundSubquery{}
	outerRule := &exprRule{def: tableDef{tbl}}
	sameCfg := func(got bindConfig) bool {
		return got.query == cfg.query &&
			got.paginated == cfg.paginated &&
			got.readOnly == cfg.readOnly &&
			got.scope == cfg.scope &&
			got.catalog.Uses == uses &&
			got.catalog.Reads == reads &&
			got.catalog.Snapshot == snap &&
			got.catalog.Scan == nil
	}
	for _, job := range []bool{false, true} {
		b := newBinder(cfg, []string{"p"}, 1)
		b.s.ec = exprCtx{
			cross:           true,
			excludingFenced: true,
			returning:       true,
			insertLevel:     lvl,
			insertSelects:   []*syntax.Select{{}},
			inTarget:        inTarget{at: lvl, t: types.Of(types.Int64)},
			job:             job,
			deferRowLiteral: true,
			optional:        opt.Some(OptionalID(2)),
			in:              sq,
			valueRow:        3,
			rule:            outerRule,
		}
		outerPass := b.s.pass
		outerOut := b.s.out

		db := b.ddl()
		if !sameCfg(db.s.cfg) || db.s.out != outerOut || db.s.job != job {
			t.Fatalf("job=%v: ddl() state = %+v, want cfg=%+v out=%p job=%v", job, db.s, cfg, outerOut, job)
		}

		eb := db.exprs()
		if !sameCfg(eb.s.cfg) || eb.s.out != outerOut {
			t.Fatalf("job=%v: exprs() did not preserve cfg/out", job)
		}
		if eb.s.pass == nil || eb.s.pass == outerPass {
			t.Fatalf("job=%v: exprs() reused or omitted passGates (got %p, outer %p)", job, eb.s.pass, outerPass)
		}
		wantEC := newExprCtx(job)
		if eb.s.ec.job != job || !reflect.DeepEqual(eb.s.ec, wantEC) {
			t.Fatalf("job=%v: exprs() ec = %+v, want %+v (job=%v)", job, eb.s.ec, wantEC, job)
		}

		keptRule := &exprRule{def: tableDef{tbl}}
		if _, err := db.kept(keptRule, "public.t", func(kb binder, _ *scope) (*Expr, error) {
			if kb.s.pass == nil || kb.s.pass == outerPass {
				t.Fatalf("job=%v: kept() reused or omitted passGates", job)
			}
			if kb.s.ec.job != job || kb.s.ec.rule != keptRule || kb.s.ec.cross || kb.s.ec.deferRowLiteral || kb.s.ec.optional.IsSome() {
				t.Fatalf("job=%v: kept() leaked outer exprCtx: %+v", job, kb.s.ec)
			}
			return nil, nil
		}); err != nil {
			t.Fatalf("job=%v: kept() unexpected error: %v", job, err)
		}
	}
}
