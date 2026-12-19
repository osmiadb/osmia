package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestExprFormCooccurringCallAndMutuallyExclusiveVariants(t *testing.T) {
	c := twoTables(t)

	// Co-occurring HasForm + CallApply works for has, has_any, and has_all.
	sel := selectIn(t, "SELECT id FROM u WHERE has(tags, 'a') AND has_any(tags, ARRAY['b']) AND has_all(tags, ARRAY['c'])", c)
	terms := andTerms(sel.Where)
	if len(terms) != 3 {
		t.Fatalf("expected 3 AND terms, got %d", len(terms))
	}
	wantKinds := []HasKind{HasElem, HasAny, HasAll}
	for i, term := range terms {
		hf, ok := term.Form().(HasForm)
		if !ok {
			t.Fatalf("term %d form = %T, want HasForm", i, term.Form())
		}
		if hf.Kind != wantKinds[i] {
			t.Errorf("term %d HasKind = %v, want %v", i, hf.Kind, wantKinds[i])
		}
		ca, ok := term.Call().Get()
		if !ok || len(ca.Args) != 2 || ca.Apply == nil {
			t.Fatalf("term %d Call() = (%v, %+v), want 2-arg CallApply co-occurring with HasForm", i, ok, ca)
		}
		arg2 := types.StringValue("a")
		if i > 0 {
			arg2 = types.ArrayValue([]types.Value{types.StringValue(string('a' + byte(i)))})
		}
		v, err := ca.Apply([]types.Value{
			types.ArrayValue([]types.Value{types.StringValue("a"), types.StringValue("c")}),
			arg2,
		}, &Env{Work: unbounded{}})
		if err != nil {
			t.Fatalf("term %d CallApply.Apply failed: %v", i, err)
		}
		want := i != 1
		if v.AsBool() != want {
			t.Errorf("term %d CallApply.Apply = %v, want %v", i, v.AsBool(), want)
		}
	}

	// NegatedForm variants are mutually exclusive with positive forms, Call, and Origin.
	negCases := []struct {
		where string
		want  NegatableKind
	}{
		{"u.id NOT BETWEEN 1 AND 5", NegatedBetween},
		{"u.id NOT IN (1, 2)", NegatedIn},
		{"u.ref IS NOT NULL", NegatedIsNull},
	}
	for _, tc := range negCases {
		w := selectIn(t, "SELECT u.id FROM u WHERE "+tc.where, c).Where
		nf, ok := w.Form().(NegatedForm)
		if !ok {
			t.Fatalf("%s: form = %T, want NegatedForm", tc.where, w.Form())
		}
		if nf.Of != tc.want {
			t.Errorf("%s: NegatableKind = %v, want %v", tc.where, nf.Of, tc.want)
		}
		if w.Call().IsSome() || w.Origin.IsSome() {
			t.Errorf("%s: unexpected Call=%v or Origin=%v on NegatedForm", tc.where, w.Call().IsSome(), w.Origin.IsSome())
		}
	}

	// ConstLeaf and ParamLeaf are mutually exclusive leaf variants.
	cmp := selectIn(t, "SELECT u.id FROM u WHERE u.id = 42 AND u.ref = $p", c)
	cTerms := andTerms(cmp.Where)
	constExpr := cTerms[0].Form().(CompareForm).Right
	if cf, ok := constExpr.Form().(ConstLeaf); !ok || cf.Value.AsInt64() != 42 {
		t.Fatalf("literal form = %T (%+v), want ConstLeaf(42)", constExpr.Form(), constExpr.Form())
	}
	if v, ok := constExpr.Constant(); !ok || v.AsInt64() != 42 {
		t.Errorf("literal Constant() = (%v, %v), want (42, true)", v, ok)
	}
	if constExpr.Call().IsSome() || constExpr.Origin.IsSome() {
		t.Errorf("ConstLeaf must not carry Call or Origin")
	}

	paramExpr := cTerms[1].Form().(CompareForm).Right
	if _, ok := paramExpr.Form().(ParamLeaf); !ok {
		t.Fatalf("param form = %T, want ParamLeaf", paramExpr.Form())
	}
	if _, ok := paramExpr.Constant(); ok {
		t.Errorf("ParamLeaf must not report Constant() == true")
	}
	if paramExpr.Call().IsSome() || paramExpr.Origin.IsSome() {
		t.Errorf("ParamLeaf must not carry Call or Origin")
	}

	// Negated subquery/tuple forms stay OtherForm and are not batched or semi-joins.
	for _, where := range []string{
		"u.id NOT IN (SELECT t.id FROM t)",
		"(u.id, u.ref) NOT IN ((1, 2))",
		"(u.id, u.ref) NOT IN (SELECT t.id, t.id FROM t)",
	} {
		w := selectIn(t, "SELECT u.id FROM u WHERE "+where, c).Where
		if _, ok := w.Form().(OtherForm); !ok {
			t.Errorf("%s: form = %T, want OtherForm", where, w.Form())
		}
		if w.Batched() || w.Semi().IsSome() {
			t.Errorf("%s: Batched=%v Semi=%v, want false/None", where, w.Batched(), w.Semi().IsSome())
		}
	}
}

func TestExistsFormIsNotBatched(t *testing.T) {
	c := twoTables(t)

	for _, sql := range []string{
		"SELECT EXISTS (SELECT 1 FROM t WHERE t.id = u.id) FROM u",
		"SELECT EXISTS (SELECT 1 FROM t) FROM u",
		"SELECT u.id FROM u WHERE EXISTS (SELECT 1 FROM t WHERE t.id = u.id)",
	} {
		sel := selectIn(t, sql, c)
		expr := sel.Items[0]
		if sel.Where != nil {
			expr = sel.Where
		}
		if _, ok := expr.Form().(ExistsForm); !ok {
			t.Fatalf("%s: form = %T, want ExistsForm", sql, expr.Form())
		}
		if expr.Batched() {
			t.Errorf("%s: ExistsForm.Batched() = true, want false", sql)
		}
	}

	// Contrast: correlated scalar subquery, ARRAY(<query>), IN (<query>), and
	// tuple IN (<query>) remain batched.
	for _, sql := range []string{
		"SELECT (SELECT max(t.id) FROM t WHERE t.id = u.id) FROM u",
		"SELECT ARRAY(SELECT t.id FROM t WHERE t.id = u.id) FROM u",
		"SELECT u.id IN (SELECT t.id FROM t WHERE t.id = u.id) FROM u",
		"SELECT (u.id, u.ref) IN (SELECT t.id, t.id FROM t WHERE t.id = u.id) FROM u",
	} {
		item := selectIn(t, sql, c).Items[0]
		if !item.Batched() {
			t.Errorf("%s: form %T Batched() = false, want true", sql, item.Form())
		}
	}
}

func TestColumnOriginExclusivityAndLinkColumnKey(t *testing.T) {
	c := linkTables(t)
	sel := selectIn(t, "SELECT o.id, o.cust.id, o.cust.name, EXISTS (SELECT 1 FROM orders AS i WHERE i.id = o.id AND EXISTS (SELECT 1 FROM orders AS j WHERE j.id = o.id AND j.id = i.id)) FROM orders AS o", c)

	checkOnlyVariant := func(name string, x *Expr, want string) {
		t.Helper()
		_, isLocal := x.LocalSlot()
		_, isOuter := x.OuterSlot()
		_, isLink := x.LinkColumn()
		got := ""
		if isLocal {
			got += "local"
		}
		if isOuter {
			got += "outer"
		}
		if isLink {
			got += "link"
		}
		if got != want {
			t.Errorf("%s: origin variants = %q, want %q", name, got, want)
		}
	}

	checkOnlyVariant("local o.id", sel.Items[0], "local")
	checkOnlyVariant("shortcut o.cust.id", sel.Items[1], "link")
	checkOnlyVariant("non-shortcut o.cust.name", sel.Items[2], "link")

	shortcutLC, ok := sel.Items[1].LinkColumn()
	if !ok {
		t.Fatalf("o.cust.id missing LinkColumn")
	}
	if keyIdx, ok := shortcutLC.Key.Get(); !ok || keyIdx != 0 {
		t.Errorf("shortcut LinkColumn.Key = (%d, %v), want (0, true)", keyIdx, ok)
	}
	targetLC, ok := sel.Items[2].LinkColumn()
	if !ok {
		t.Fatalf("o.cust.name missing LinkColumn")
	}
	if targetLC.Key.IsSome() {
		t.Errorf("non-shortcut LinkColumn.Key = %v, want None", targetLC.Key)
	}

	innerWhere := sel.Subqueries[1].Query.Where
	var foundOuter, foundDeep bool
	for _, term := range andTerms(innerWhere) {
		cf := term.Form().(CompareForm)
		if _, ok := cf.Right.OuterSlot(); ok {
			checkOnlyVariant("level-1 outer i.id", cf.Right, "outer")
			foundOuter = true
		} else if !cf.Right.Origin.IsSome() && cf.Right.Deps.Outer {
			checkOnlyVariant("level-2 outer o.id", cf.Right, "")
			foundDeep = true
		}
	}
	if !foundOuter || !foundDeep {
		t.Errorf("expected both level-1 outer (%v) and level-2 outer (%v) references", foundOuter, foundDeep)
	}

	// LinkColumnRef(nil) must fail rather than creating Some(nil).
	defer func() {
		if r := recover(); r == nil {
			t.Errorf("LinkColumnRef(nil) did not panic")
		}
	}()
	_ = LinkColumnRef(nil)
}

func TestExplainPreservesPathsAndSubqueries(t *testing.T) {
	c := linkTables(t)
	st, err := bindIn(t, "EXPLAIN SELECT o.id, o.cust.name FROM orders AS o", c, c)
	if err != nil {
		t.Fatal(err)
	}
	sel := st.(*Explain).Statement.(*Select)
	if len(sel.Paths) != 1 || sel.Paths[0] == nil || sel.Paths[0].Target.Def == nil {
		t.Fatalf("EXPLAIN paths = %+v, want 1 non-nil path with Target.Def", sel.Paths)
	}
	st2, err := bindIn(t, "EXPLAIN SELECT o.id FROM orders AS o WHERE EXISTS (SELECT 1 FROM customers AS c WHERE c.id = o.cust_id)", c, c)
	if err != nil {
		t.Fatal(err)
	}
	sel2 := st2.(*Explain).Statement.(*Select)
	if len(sel2.Subqueries) == 0 || sel2.Subqueries[0] == nil || sel2.Subqueries[0].Query == nil {
		t.Fatalf("EXPLAIN subqueries = %+v, want non-nil subquery", sel2.Subqueries)
	}
}

func TestZeroBasedOptionalIDAcrossOptionalFormAndOrderSwitch(t *testing.T) {
	var n int
	c := oneTable{t: itemsWithNote(t), reads: &n}
	sel := selectIn(t, "SELECT id FROM t WHERE OPTIONAL (name = $a) AND OPTIONAL (note = $b)", c)
	terms := andTerms(sel.Where)
	if len(terms) != 2 {
		t.Fatalf("got %d terms, want 2", len(terms))
	}
	for i, term := range terms {
		of, ok := term.Form().(OptionalForm)
		if !ok {
			t.Fatalf("term %d form = %T, want OptionalForm", i, term.Form())
		}
		if of.Item != OptionalID(i) {
			t.Errorf("term %d OptionalForm.Item = %d, want %d", i, of.Item, i)
		}
	}

	swSel := selectIn(t, "SELECT id FROM t ORDER BY SWITCH $ord DEFAULT 'a' WHEN 'a' THEN id WHEN 'b' THEN name END", c)
	if got := swSel.Switch.Item; got != opt.Some(OptionalID(0)) {
		t.Errorf("OrderSwitch.Item = %v, want Some(0)", got)
	}
}

func linkTables(t *testing.T) tables {
	t.Helper()
	custDef := catalog.NewTable(10)
	if _, err := custDef.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := custDef.AddColumn("name", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if err := custDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	orderDef := catalog.NewTable(11)
	if _, err := orderDef.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := orderDef.AddColumn("cust_id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := orderDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	orderDef.Links = []catalog.Link{
		{ID: 1, Name: "cust", Columns: []catalog.ColumnID{2}, TargetTable: 10, TargetSchema: catalog.PublicName, TargetName: "customers", Enforced: true},
	}
	return tables{"customers": custDef, "orders": orderDef}
}
