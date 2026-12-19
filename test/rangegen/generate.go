package rangegen

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/testkit/choice"
)

// Feature names a family of statements that GenerateScenario draws.
type Feature int

const (
	// FeatureFixed is a hand-written scenario of BuildSuite.
	FeatureFixed Feature = iota
	// FeatureRandom is a multi-index SELECT, UPDATE, or DELETE with AND, OR,
	// NOT, Array predicates, IN (<query>), or a correlated subquery.
	FeatureRandom
	// FeatureOptional is a SELECT whose WHERE has OPTIONAL items, present
	// or omitted, with an ORDER BY or without one.
	FeatureOptional
	// FeatureNotDistinct is a SELECT with <col> IS NOT DISTINCT FROM <expr>
	// or its NOT, of a value or of NULL, with other indexed terms.
	FeatureNotDistinct
	// FeatureNotDistinctPage is a paginated SELECT that reads in the order
	// of an index, whose column IS NOT DISTINCT FROM a value or NULL.
	FeatureNotDistinctPage
	// FeatureNoBitmap is a SELECT of the table nb, which has no bitmap
	// index, with IS NOT DISTINCT FROM or has(<array>, <col>) on the column
	// of its PRIMARY KEY or of its UNIQUE constraint.
	FeatureNoBitmap
	// FeatureSwitch is a SELECT with ORDER BY SWITCH, paginated or not.
	FeatureSwitch
	// FeatureCrossTenant is a CROSS TENANT SELECT whose WHERE has
	// <tenant column> = <expr>. It needs a ModeTenanted Cluster.
	FeatureCrossTenant
)

// String returns the name of f.
func (f Feature) String() string {
	names := [...]string{
		FeatureFixed:           "fixed",
		FeatureRandom:          "random",
		FeatureOptional:        "optional",
		FeatureNotDistinct:     "not_distinct",
		FeatureNotDistinctPage: "not_distinct_page",
		FeatureNoBitmap:        "no_bitmap",
		FeatureSwitch:          "switch",
		FeatureCrossTenant:     "cross_tenant",
	}
	if int(f) < len(names) {
		return names[f]
	}
	return "Feature(" + strconv.Itoa(int(f)) + ")"
}

// FeaturesOf returns the features that a Cluster of the mode m can run.
func FeaturesOf(m Mode) []Feature {
	out := []Feature{FeatureRandom, FeatureOptional, FeatureNotDistinct, FeatureNotDistinctPage, FeatureNoBitmap, FeatureSwitch}
	if m == ModeTenanted {
		out = append(out, FeatureCrossTenant)
	}
	return out
}

// GenerateScenario draws one scenario of the feature f from src, named name.
// The variant chooses among the forms of f that every run must cover, such
// as an IS NOT DISTINCT FROM of NULL under NOT, and src draws the rest. The
// probes of the scenario draw from src too, after it (SynthesizeProbes), so
// the shrinker of the choices of src shrinks the statement and its probe
// together.
func GenerateScenario(cluster *Cluster, f Feature, variant int, src *choice.Source, name string) Scenario {
	var stmt *StmtSpec
	switch f {
	case FeatureOptional:
		stmt = genOptional(cluster, src, variant)
	case FeatureNotDistinct:
		stmt = genNotDistinct(cluster, src, variant)
	case FeatureNotDistinctPage:
		stmt = genNotDistinctPage(cluster, src, variant)
	case FeatureNoBitmap:
		stmt = genNoBitmap(cluster, src, variant)
	case FeatureSwitch:
		stmt = genSwitch(cluster, src, variant)
	case FeatureCrossTenant:
		stmt = genCrossTenant(cluster, src)
	case FeatureRandom:
		stmt = genRandomStmt(cluster, src)
	case FeatureFixed:
		panic("rangegen: GenerateScenario of FeatureFixed, which names the hand-written scenarios of BuildSuite")
	}
	if stmt.SQL == "" {
		stmt.SQL = RenderSelectSQL(cluster, stmt)
	}
	sc := Scenario{
		Name:       name,
		Feature:    f,
		Tenant:     cluster.TargetTenant(),
		Target:     *PlanStmt(cluster, stmt),
		PageMode:   stmt.PageMode,
		PageSize:   stmt.PageSize,
		IsReadOnly: stmt.Kind == StmtSelect || stmt.Kind == StmtSelectCorrSub,
		src:        src,
	}
	if stmt.PageMode == PageForwardFollow {
		sc.PrimePages = 1
	}
	return sc
}

// addParam adds v to the parameters of stmt, and returns its name in SQL.
func addParam(stmt *StmtSpec, v Value) string {
	stmt.Params = append(stmt.Params, v)
	return "$p" + strconv.Itoa(len(stmt.Params))
}

// drawValue draws a value of the kind k: a value of the seed rows, or a
// value between them.
func drawValue(src *choice.Source, k sqltypes.Type) Value {
	if src.IntN(4) == 3 {
		return choice.Pick(src, ProbeConstants.Get(k))
	}
	return choice.Pick(src, SeedDomains.Get(k))
}

// drawOperand draws an operand of the kind k: a literal or a parameter, of
// NULL when null is true.
func drawOperand(src *choice.Source, stmt *StmtSpec, k sqltypes.Type, null bool) Operand {
	v := NullVal(k)
	if !null {
		v = drawValue(src, k)
	}
	if src.Bool() {
		return fixedOp(addParam(stmt, v), v)
	}
	return fixedOp(v.SQL(), v)
}

// arrayType returns the SQL type of an Array of the values of column c.
func arrayType(c ColumnDef) string {
	base := TypeName(c.Kind)
	if c.NominalType != "" {
		base = c.NominalType
	}
	return "Array(" + base + ")"
}

// genInArray draws has(<array>, <col>) on the scalar column col of t: an
// Array literal of values that a key holds, empty or NULL at times.
func genInArray(t *TableDef, cname string, col int, src *choice.Source) *Expr {
	c := t.Columns[col]
	if src.IntN(6) == 5 {
		return &Expr{Kind: ExprInArray, Col: col, ArrNull: true, SQL: "has(CAST(NULL AS " + arrayType(c) + "), " + cname + ")"}
	}
	var ops []Operand
	var items []string
	src.Repeat("elem", 3, func(int) {
		v := drawValue(src, c.Kind)
		if !KeyHolds(v) {
			v = SeedDomains.Get(c.Kind)[0]
		}
		ops = append(ops, fixedOp(v.SQL(), v))
		items = append(items, v.SQL())
	})
	return &Expr{
		Kind: ExprInArray,
		Col:  col,
		Ops:  ops,
		SQL:  "has(CAST(ARRAY[" + strings.Join(items, ", ") + "] AS " + arrayType(c) + "), " + cname + ")",
	}
}

// notDistinct returns <col> IS NOT DISTINCT FROM op.
func notDistinct(col int, cname string, op Operand) *Expr {
	return &Expr{Kind: ExprNotDistinct, Col: col, Op: op, SQL: cname + " IS NOT DISTINCT FROM " + op.SQL}
}

// notOf returns NOT (e).
func notOf(e *Expr) *Expr {
	return &Expr{Kind: ExprNot, Children: []*Expr{e}, SQL: "NOT (" + e.SQL + ")"}
}

// andOf returns the AND of terms, written without parentheses around it so
// that an OPTIONAL term stays a term of the top-level AND. The terms of a
// term that is an AND are terms of it, as bind takes them.
func andOf(terms []*Expr) *Expr {
	if len(terms) == 1 {
		return terms[0]
	}
	var children []*Expr
	parts := make([]string, len(terms))
	for i, x := range terms {
		parts[i] = x.SQL
		switch x.Kind {
		case ExprOr:
			parts[i] = "(" + x.SQL + ")"
			children = append(children, x)
		case ExprAnd:
			children = append(children, x.Children...)
		case ExprNot, ExprEq, ExprIn, ExprInQuery, ExprRange, ExprBetween,
			ExprIsNull, ExprIsNotNull, ExprNeq, ExprNotIn, ExprNotBetween,
			ExprHas, ExprHasAny, ExprHasAll, ExprArrEq, ExprNotDistinct,
			ExprInArray, ExprOptional:
			children = append(children, x)
		}
	}
	return &Expr{Kind: ExprAnd, Children: children, SQL: strings.Join(parts, " AND ")}
}

// pickProjection draws the projection of a SELECT of t: count(*), the
// primary key, the first indexed scalar column, or every column.
func pickProjection(t *TableDef, stmt *StmtSpec, src *choice.Source) {
	switch src.IntN(4) {
	case 0:
		stmt.Proj = ProjCount
	case 1:
		stmt.Proj = ProjPKOnly
		stmt.ProjCols = slices.Clone(t.PK)
	case 2:
		stmt.Proj = ProjCoveredReverseOrUnique
		switch {
		case len(t.ExtraScalars) > 0:
			stmt.ProjCols = []int{t.ExtraScalars[0]}
		case len(t.Uniques) > 0:
			stmt.ProjCols = append(slices.Clone(t.PK), t.Uniques[0].Columns...)
		default:
			stmt.ProjCols = slices.Clone(t.PK)
		}
	default:
		stmt.Proj = ProjAll
	}
}

// keyColumns returns the scalar columns of t that a key or an index holds,
// and its unindexed v: the indexed scalar columns, the columns of the primary
// key, and the columns of the UNIQUE constraints.
func keyColumns(t *TableDef) []int {
	cols := slices.Clone(t.ExtraScalars)
	add := func(c int) {
		if !slices.Contains(cols, c) && !t.Columns[c].IsTenant {
			cols = append(cols, c)
		}
	}
	for _, c := range t.PK {
		add(c)
	}
	for _, u := range t.Uniques {
		for _, c := range u.Columns {
			add(c)
		}
	}
	add(t.VCol)
	return cols
}

// genOptional draws a SELECT whose WHERE has OPTIONAL items. The variant
// makes each term OPTIONAL (1), adds ORDER BY (2), or mixes required and
// OPTIONAL terms (0 and 3).
func genOptional(cluster *Cluster, src *choice.Source, variant int) *StmtSpec {
	t := cluster.Tables[choice.Pick(src, []string{"p", "c_ref", "nb"})]
	stmt := &StmtSpec{Kind: StmtSelect, Table: t.Name, Absent: map[int]bool{}}
	pickProjection(t, stmt, src)
	allOptional := variant%4 == 1
	var terms []*Expr
	items := 0
	addTerm := func(i int) {
		if !allOptional && i > 0 && src.Bool() {
			terms = append(terms, genBoolExpr(t, "", stmt, src, nil, 1))
			return
		}
		first := len(stmt.Params)
		leaf := genOptionalLeaf(t, stmt, src)
		omitted := src.Bool()
		if omitted {
			for i := first; i < len(stmt.Params); i++ {
				stmt.Absent[i] = true
			}
		}
		terms = append(terms, &Expr{
			Kind:     ExprOptional,
			Col:      -1,
			Item:     items,
			Omitted:  omitted,
			Children: []*Expr{leaf},
			SQL:      "OPTIONAL (" + leaf.SQL + ")",
		})
		items++
	}
	addTerm(0)
	src.Repeat("term", 2, addTerm)
	stmt.Where = andOf(terms)
	if variant%4 == 2 {
		if stmt.Proj == ProjCount {
			stmt.Proj, stmt.ProjCols = ProjPKOnly, slices.Clone(t.PK)
		}
		col := t.PK[0]
		if len(t.ExtraScalars) > 0 && src.Bool() {
			col = t.ExtraScalars[0]
		}
		stmt.OrderBy = []SortKey{{Col: col}}
	}
	return stmt
}

// genOptionalLeaf draws the condition of an OPTIONAL item on t: '=', IS NOT
// DISTINCT FROM (or its NOT), or a lower bound with a parameter of its own,
// on an indexed, key, or unindexed column, or has(<tags>, $p).
func genOptionalLeaf(t *TableDef, stmt *StmtSpec, src *choice.Source) *Expr {
	if t.TagsCol >= 0 && src.IntN(5) == 4 {
		v := StrVal(choice.Pick(src, TagConstants))
		p := addParam(stmt, v)
		return &Expr{Kind: ExprHas, Col: t.TagsCol, Op: fixedOp(p, v), SQL: "has(" + t.Columns[t.TagsCol].Name + ", " + p + ")"}
	}
	col := choice.Pick(src, keyColumns(t))
	cname := t.Columns[col].Name
	k := t.Columns[col].Kind
	switch src.IntN(4) {
	case 1, 2:
		v := drawValue(src, k)
		if t.Columns[col].Nullable && src.IntN(3) == 0 {
			v = NullVal(k)
		}
		leaf := notDistinct(col, cname, fixedOp(addParam(stmt, v), v))
		if src.IntN(3) == 0 {
			return notOf(leaf)
		}
		return leaf
	case 3:
		v := drawValue(src, k)
		p := addParam(stmt, v)
		return &Expr{Kind: ExprRange, Col: col, Bounds: []RangeBound{{Op: fixedOp(p, v), Lower: true, Inclusive: true}}, SQL: cname + " >= " + p}
	default:
		v := drawValue(src, k)
		p := addParam(stmt, v)
		return &Expr{Kind: ExprEq, Col: col, Op: fixedOp(p, v), SQL: cname + " = " + p}
	}
}

// genNotDistinct draws a SELECT with <col> IS NOT DISTINCT FROM <expr> on a
// table with bitmap indexes, and other terms. The variant chooses a NULL
// <expr> (bit 1) and NOT around the term (bit 2).
func genNotDistinct(cluster *Cluster, src *choice.Source, variant int) *StmtSpec {
	t := cluster.Tables[choice.Pick(src, []string{"p", "c_ref", "c_lead"})]
	stmt := &StmtSpec{Kind: StmtSelect, Table: t.Name}
	pickProjection(t, stmt, src)
	col := choice.Pick(src, keyColumns(t))
	leaf := notDistinct(col, t.Columns[col].Name, drawOperand(src, stmt, t.Columns[col].Kind, variant&1 != 0))
	if variant&2 != 0 {
		leaf = notOf(leaf)
	}
	terms := []*Expr{leaf}
	src.Repeat("term", 2, func(int) {
		terms = append(terms, genBoolExpr(t, "", stmt, src, nil, 1))
	})
	stmt.Where = andOf(terms)
	return stmt
}

// genNotDistinctPage draws a paginated SELECT of p in the order of one of
// its indexed scalar columns, whose WHERE has that column IS NOT DISTINCT
// FROM a value (or NULL, for an odd variant), and at times another term.
// Variants 2 and 3 read the second page.
func genNotDistinctPage(cluster *Cluster, src *choice.Source, variant int) *StmtSpec {
	t := cluster.Tables["p"]
	col := choice.Pick(src, t.ExtraScalars)
	stmt := &StmtSpec{
		Kind: StmtSelect, Table: t.Name, Proj: ProjPKOnly,
		ProjCols: []int{t.PK[0], col, t.VCol},
		PageMode: PageForwardFirst, PageSize: 1,
	}
	if variant&2 != 0 {
		stmt.PageMode = PageForwardFollow
	}
	terms := []*Expr{notDistinct(col, t.Columns[col].Name, drawOperand(src, stmt, t.Columns[col].Kind, variant&1 != 0))}
	src.Maybe("term", func() {
		terms = append(terms, genScalarLeaf(t, "", stmt, src, nil))
	})
	stmt.Where = andOf(terms)
	desc := src.Bool()
	stmt.OrderBy = []SortKey{{Col: col, Desc: desc, NullsFirst: desc}}
	return stmt
}

// genNoBitmap draws a SELECT of nb with IS NOT DISTINCT FROM (variants 0
// and 1) or has(<array>, <col>) (variants 2 and 3) on its primary key id
// (even variants) or its UNIQUE column u (odd variants), at times under NOT,
// and other terms.
func genNoBitmap(cluster *Cluster, src *choice.Source, variant int) *StmtSpec {
	t := cluster.Tables["nb"]
	stmt := &StmtSpec{Kind: StmtSelect, Table: t.Name}
	pickProjection(t, stmt, src)
	col := t.PK[0]
	if variant&1 != 0 {
		col = t.Uniques[0].Columns[0]
	}
	cname := t.Columns[col].Name
	var leaf *Expr
	if variant&2 == 0 {
		leaf = notDistinct(col, cname, drawOperand(src, stmt, t.Columns[col].Kind, t.Columns[col].Nullable && src.IntN(3) == 0))
	} else {
		leaf = genInArray(t, cname, col, src)
	}
	if src.IntN(4) == 3 {
		leaf = notOf(leaf)
	}
	terms := []*Expr{leaf}
	src.Repeat("term", 2, func(int) {
		terms = append(terms, genBoolExpr(t, "", stmt, src, nil, 1))
	})
	stmt.Where = andOf(terms)
	return stmt
}

// switchBranches returns the branches that genSwitch draws from for t: the
// primary key both ways, an indexed column both ways, an unindexed column,
// an indexed column then an unindexed one, and two indexed columns.
func switchBranches(t *TableDef) []SwitchBranch {
	id, z, x := t.PK[0], t.ColPos("z"), t.ColPos("x")
	return []SwitchBranch{
		{Label: "by_id", Keys: []SortKey{{Col: id}}},
		{Label: "by_id_desc", Keys: []SortKey{{Col: id, Desc: true}}},
		{Label: "by_z", Keys: []SortKey{{Col: z}}},
		{Label: "by_z_desc", Keys: []SortKey{{Col: z, Desc: true, NullsFirst: true}}},
		{Label: "by_v", Keys: []SortKey{{Col: t.VCol}}},
		{Label: "by_x_v", Keys: []SortKey{{Col: x}, {Col: t.VCol, Desc: true, NullsFirst: true}}},
		{Label: "by_x_z", Keys: []SortKey{{Col: x, NullsFirst: true, ExplicitNF: true}, {Col: z, Desc: true, NullsFirst: true}}},
	}
}

// genSwitch draws a SELECT of p with ORDER BY SWITCH, a branch of which the
// request selects by its parameter, or by DEFAULT when it does not send
// it. Odd variants are paginated. Variant 1 has a branch that sorts its
// rows, and variant 3 one that reads in the order of the primary key.
func genSwitch(cluster *Cluster, src *choice.Source, variant int) *StmtSpec {
	t := cluster.Tables["p"]
	menu := switchBranches(t)
	stmt := &StmtSpec{Kind: StmtSelect, Table: t.Name, Proj: ProjPKOnly, ProjCols: []int{t.PK[0], t.ColPos("z"), t.VCol}}
	if src.Bool() {
		stmt.Proj, stmt.ProjCols = ProjAll, nil
	}
	var branches []SwitchBranch
	add := func(b SwitchBranch) {
		if !slices.ContainsFunc(branches, func(o SwitchBranch) bool { return o.Label == b.Label }) {
			branches = append(branches, b)
		}
	}
	switch variant % 4 {
	case 1:
		add(menu[4])
	case 3:
		add(menu[0])
	default:
		add(choice.Pick(src, menu))
	}
	src.Repeat("branch", 2, func(int) { add(choice.Pick(src, menu)) })
	src.Maybe("where", func() {
		stmt.Where = genScalarLeaf(t, "", stmt, src, nil)
	})
	sw := &SwitchSpec{Branches: branches, Selected: src.IntN(len(branches))}
	src.Maybe("default", func() {
		sw.Default = choice.Pick(src, branches).Label
	})
	sw.Param = len(stmt.Params)
	stmt.Params = append(stmt.Params, StrVal(branches[sw.Selected].Label))
	if sw.Default == branches[sw.Selected].Label && src.Bool() {
		stmt.Absent = map[int]bool{sw.Param: true}
	}
	stmt.Switch = sw
	stmt.OrderBy = branches[sw.Selected].Keys
	if variant%2 == 1 {
		stmt.PageMode, stmt.PageSize = PageForwardFirst, 2
		if src.Bool() {
			stmt.PageMode = PageForwardFollow
		}
	}
	return stmt
}

// genCrossTenant draws a CROSS TENANT SELECT whose WHERE has the tenant
// column = the target tenant, and at times another term.
func genCrossTenant(cluster *Cluster, src *choice.Source) *StmtSpec {
	t := cluster.Tables[choice.Pick(src, []string{"p", "c_ref", "nb"})]
	stmt := &StmtSpec{Kind: StmtSelect, Table: t.Name, CrossTenant: true}
	pickProjection(t, stmt, src)
	tv := StrVal(cluster.TargetTenant())
	op := fixedOp(tv.SQL(), tv)
	if src.Bool() {
		op = fixedOp(addParam(stmt, tv), tv)
	}
	tn := t.Columns[t.TenantCol].Name
	terms := []*Expr{{Kind: ExprEq, Col: t.TenantCol, Op: op, SQL: tn + " = " + op.SQL}}
	src.Maybe("term", func() {
		terms = append(terms, genScalarLeaf(t, "", stmt, src, nil))
	})
	stmt.Where = andOf(terms)
	return stmt
}

// genRandomStmt draws a multi-index statement across p, c_ref, and c_lead
// (AND, OR, NOT, Array has/has_any/has_all, IN (SELECT ...), correlated
// subqueries, ORDER BY, LIMIT, UPDATE, DELETE, and covering projections).
func genRandomStmt(cluster *Cluster, src *choice.Source) *StmtSpec {
	tName := choice.Pick(src, []string{"p", "c_ref", "c_lead"})
	t := cluster.Tables[tName]

	var stmt *StmtSpec
	switch src.IntN(7) {
	case 0, 1, 2, 3:
		// Single-table SELECT / UPDATE / DELETE with rich boolean/array/index WHERE.
		kind := src.IntN(6)
		if kind == 1 && tName == "p" {
			// Delete only on c_ref or c_lead so random deletes don't violate p's dependents.
			tName = "c_ref"
			t = cluster.Tables[tName]
		}
		stmt = &StmtSpec{Table: tName}
		src.Maybe("where", func() {
			stmt.Where = genWhere(t, "", stmt, src, nil)
		})
		switch kind {
		case 0:
			stmt.Kind = StmtUpdate
			stmt.IncV = true
			stmt.SQL = "UPDATE " + tName + " SET v = v + 1"
			if stmt.Where != nil {
				stmt.SQL += " WHERE " + stmt.Where.SQL
			}
		case 1:
			stmt.Kind = StmtDelete
			stmt.SQL = "DELETE FROM " + tName
			if stmt.Where != nil {
				stmt.SQL += " WHERE " + stmt.Where.SQL
			}
		default:
			stmt.Kind = StmtSelect
			pickProjection(t, stmt, src)
			// Optional ORDER BY on PK or indexed scalar column.
			if stmt.Proj == ProjCount {
				stmt.SQL = RenderSelectSQL(cluster, stmt)
				break
			}
			src.Maybe("order", func() {
				if src.Bool() && t.Columns[t.PK[0]].RefTarget == "" {
					stmt.OrderBy = []SortKey{{Col: t.PK[0]}}
					return
				}
				ordCol := choice.Pick(src, t.ExtraScalars)
				desc := src.Bool()
				nf := desc
				explicitNF := src.Bool()
				if explicitNF {
					nf = src.Bool()
				}
				stmt.OrderBy = []SortKey{{Col: ordCol, Desc: desc, NullsFirst: nf, ExplicitNF: explicitNF}}
			})
			if stmt.Where != nil && stmt.Proj != ProjCount {
				src.Maybe("limit", func() { stmt.Limit = 1 + src.IntN(2) })
			}
			stmt.SQL = RenderSelectSQL(cluster, stmt)
		}

	case 4:
		// Uncorrelated col IN (SELECT ...) dynamic bitmap narrowing on p or c_ref.
		aName := choice.Pick(src, []string{"p", "c_ref"})
		aTbl := cluster.Tables[aName]
		bName := choice.Pick(src, []string{"p", "c_ref"})
		bTbl := cluster.Tables[bName]
		// Find matching scalar column kind pair between aTbl indexed scalar and bTbl.
		aCol, bCol := -1, -1
		for _, ac := range aTbl.ExtraScalars {
			for bc, col := range bTbl.Columns {
				if col.IsTenant || col.Kind == sqltypes.Array || col.RefTarget != "" {
					continue
				}
				if aTbl.Columns[ac].Kind == col.Kind && aTbl.Columns[ac].NominalType == col.NominalType {
					aCol, bCol = ac, bc
					break
				}
			}
			if aCol >= 0 {
				break
			}
		}
		if aCol < 0 {
			aTbl, bTbl = cluster.Tables["p"], cluster.Tables["p"]
			aName, bName = "p", "p"
			aCol, bCol = aTbl.ColPos("x"), bTbl.ColPos("x")
		}
		stmt = &StmtSpec{Kind: StmtSelect, Table: aName, Alias: "a", Proj: ProjAll}
		subWhere := genWhere(bTbl, "b", stmt, src, nil)
		// GROUP BY keeps the IN from being a semi-join, whose read set
		// depends on the numbers of the rows at the run, which the shadow
		// does not model: the IN keeps the values of its query, and
		// narrows by them. GROUP BY gives the same values.
		bColName := bTbl.Columns[bCol].Name
		inSQL := "a." + aTbl.Columns[aCol].Name + " IN (SELECT b." + bColName + " FROM " + bName + " AS b WHERE " + subWhere.SQL + " GROUP BY b." + bColName + ")"
		inExpr := &Expr{
			Kind: ExprInQuery,
			Col:  aCol,
			InQuery: &InQuerySpec{
				SubTable: bName,
				SubAlias: "b",
				SubCol:   bCol,
				SubWhere: subWhere,
			},
			SQL: inSQL,
		}
		src.Maybe("not", func() { inExpr = notOf(inExpr) })
		if aTbl.TagsCol >= 0 {
			src.Maybe("array", func() {
				arrExpr := genArrayLeaf(aTbl, "a", stmt, src)
				inExpr = &Expr{Kind: ExprAnd, Children: []*Expr{inExpr, arrExpr}, SQL: inExpr.SQL + " AND " + arrExpr.SQL}
			})
		}
		stmt.Where = inExpr
		stmt.SQL = RenderSelectSQL(cluster, stmt)

	case 5:
		// Correlated subquery SELECT * FROM a AS a WHERE <outer> AND (SELECT count(*) FROM b AS b WHERE <sub>) >= 0.
		aTbl := cluster.Tables["p"]
		bTbl := cluster.Tables["c_ref"]
		if src.Bool() {
			aTbl, bTbl = bTbl, aTbl
		}
		stmt = &StmtSpec{
			Kind:     StmtSelectCorrSub,
			Table:    aTbl.Name,
			Alias:    "a",
			Proj:     ProjAll,
			SubTable: bTbl.Name,
			SubAlias: "b",
		}
		stmt.Where = genWhere(aTbl, "a", stmt, src, nil)
		stmt.SubWhere = genWhere(bTbl, "b", stmt, src, aTbl)
		stmt.SQL = RenderSelectSQL(cluster, stmt)

	default:
		// Array(STRING) bitmap predicate with AND / OR / NOT.
		aTbl := cluster.Tables[choice.Pick(src, []string{"p", "c_ref"})]
		stmt = &StmtSpec{Kind: StmtSelect, Table: aTbl.Name, Proj: ProjPKOnly, ProjCols: slices.Clone(aTbl.PK)}
		arr := genArrayLeaf(aTbl, "", stmt, src)
		src.Maybe("not", func() { arr = notOf(arr) })
		src.Maybe("other", func() {
			other := genScalarLeaf(aTbl, "", stmt, src, nil)
			if src.Bool() {
				arr = &Expr{Kind: ExprOr, Children: []*Expr{arr, other}, SQL: "(" + arr.SQL + " OR " + other.SQL + ")"}
			} else {
				arr = &Expr{Kind: ExprAnd, Children: []*Expr{arr, other}, SQL: "(" + arr.SQL + " AND " + other.SQL + ")"}
			}
		})
		stmt.Where = arr
		stmt.SQL = RenderSelectSQL(cluster, stmt)
	}
	return stmt
}

// genWhere draws the AND of one to three terms on t.
func genWhere(t *TableDef, alias string, stmt *StmtSpec, src *choice.Source, outerTbl *TableDef) *Expr {
	e := genBoolExpr(t, alias, stmt, src, outerTbl, 2)
	src.Repeat("term", 2, func(int) {
		e = chainExpr(ExprAnd, e, genBoolExpr(t, alias, stmt, src, outerTbl, 1))
	})
	return e
}

func chainExpr(kind ExprKind, a, b *Expr) *Expr {
	op := " AND "
	if kind == ExprOr {
		op = " OR "
	}
	var chs []*Expr
	if a.Kind == kind {
		chs = append(chs, a.Children...)
	} else {
		chs = append(chs, a)
	}
	if b.Kind == kind {
		chs = append(chs, b.Children...)
	} else {
		chs = append(chs, b)
	}
	return &Expr{Kind: kind, Children: chs, SQL: "(" + a.SQL + op + b.SQL + ")"}
}

// genBoolExpr draws a condition on t of at most depth levels of NOT, OR,
// and AND above its leaves. Each level is a scope "expr", so that the
// shrinker can replace a condition with one of its parts.
func genBoolExpr(t *TableDef, alias string, stmt *StmtSpec, src *choice.Source, outerTbl *TableDef, depth int) *Expr {
	var e *Expr
	src.Scope("expr", func() {
		if depth > 0 {
			switch n := src.IntN(10); {
			case n >= 8:
				e = notOf(genBoolExpr(t, alias, stmt, src, outerTbl, depth-1))
				return
			case n >= 6:
				l := genBoolExpr(t, alias, stmt, src, outerTbl, depth-1)
				e = chainExpr(ExprOr, l, genBoolExpr(t, alias, stmt, src, outerTbl, depth-1))
				return
			case n >= 4:
				l := genBoolExpr(t, alias, stmt, src, outerTbl, depth-1)
				e = chainExpr(ExprAnd, l, genBoolExpr(t, alias, stmt, src, outerTbl, depth-1))
				return
			}
		}
		if t.TagsCol >= 0 && src.IntN(5) == 4 {
			e = genArrayLeaf(t, alias, stmt, src)
			return
		}
		e = genScalarLeaf(t, alias, stmt, src, outerTbl)
	})
	return e
}

func genScalarLeaf(t *TableDef, alias string, stmt *StmtSpec, src *choice.Source, outerTbl *TableDef) *Expr {
	qual := func(c int) string {
		if alias != "" {
			return alias + "." + t.Columns[c].Name
		}
		return t.Columns[c].Name
	}
	// Candidate scalar columns (PK, indexed scalars, uniques, unindexed v; skip REF for range ops).
	var cols []int
	for i, c := range t.Columns {
		if c.IsTenant || c.Kind == sqltypes.Array || i == t.PadCol || c.RefTarget != "" {
			continue
		}
		cols = append(cols, i)
	}
	// Bias toward indexed scalars and PK/unique columns.
	var col int
	if len(t.ExtraScalars) > 0 && src.Bool() {
		col = choice.Pick(src, t.ExtraScalars)
	} else {
		col = choice.Pick(src, cols)
	}
	k := t.Columns[col].Kind
	cname := qual(col)

	pickOp := func() Operand {
		if outerTbl != nil && src.IntN(3) == 2 {
			var match []int
			for oc, c := range outerTbl.Columns {
				if !c.IsTenant && c.Kind == k && oc != outerTbl.PadCol && c.RefTarget == "" && c.NominalType == t.Columns[col].NominalType {
					match = append(match, oc)
				}
			}
			if len(match) > 0 {
				oc := choice.Pick(src, match)
				return corrOp("a."+outerTbl.Columns[oc].Name, oc)
			}
		}
		switch n := src.IntN(16); {
		case n < 10:
			v := choice.Pick(src, SeedDomains.Get(k))
			return fixedOp(v.SQL(), v)
		case n < 13:
			v := choice.Pick(src, ProbeConstants.Get(k))
			return fixedOp(v.SQL(), v)
		case n < 15:
			v := choice.Pick(src, SeedDomains.Get(k))
			return fixedOp(addParam(stmt, v), v)
		default:
			return fixedOp("NULL", NullVal(k))
		}
	}

	switch src.IntN(16) {
	case 0, 1, 2:
		o := pickOp()
		return &Expr{Kind: ExprEq, Col: col, Op: o, SQL: cname + " = " + o.SQL}
	case 3, 4:
		ops := []Operand{pickOp()}
		src.Repeat("op", 2, func(int) { ops = append(ops, pickOp()) })
		ss := make([]string, len(ops))
		for i, o := range ops {
			ss[i] = o.SQL
		}
		return &Expr{Kind: ExprIn, Col: col, Ops: ops, SQL: cname + " IN (" + strings.Join(ss, ", ") + ")"}
	case 5, 6, 7:
		type rop struct {
			sym   string
			lower bool
			incl  bool
		}
		ch := choice.Pick(src, []rop{{">=", true, true}, {"<", false, false}, {"<=", false, true}, {">", true, false}})
		o := pickOp()
		return &Expr{
			Kind:   ExprRange,
			Col:    col,
			Bounds: []RangeBound{{Op: o, Lower: ch.lower, Inclusive: ch.incl}},
			SQL:    cname + " " + ch.sym + " " + o.SQL,
		}
	case 8:
		lo, hi := pickOp(), pickOp()
		return &Expr{
			Kind: ExprBetween,
			Col:  col,
			Bounds: []RangeBound{
				{Op: lo, Lower: true, Inclusive: true},
				{Op: hi, Lower: false, Inclusive: true},
			},
			SQL: cname + " BETWEEN " + lo.SQL + " AND " + hi.SQL,
		}
	case 9:
		return &Expr{Kind: ExprIsNull, Col: col, SQL: cname + " IS NULL"}
	case 10:
		o := pickOp()
		return &Expr{Kind: ExprNeq, Col: col, Op: o, SQL: cname + " != " + o.SQL}
	case 11:
		return &Expr{Kind: ExprIsNotNull, Col: col, SQL: cname + " IS NOT NULL"}
	case 12, 13:
		return notDistinct(col, cname, pickOp())
	default:
		return genInArray(t, cname, col, src)
	}
}

func genArrayLeaf(t *TableDef, alias string, stmt *StmtSpec, src *choice.Source) *Expr {
	col := t.TagsCol
	cname := t.Columns[col].Name
	if alias != "" {
		cname = alias + "." + cname
	}
	pickElem := func() Operand {
		if src.IntN(8) == 7 {
			return fixedOp("NULL", NullVal(sqltypes.String))
		}
		v := StrVal(choice.Pick(src, TagConstants))
		if src.IntN(4) == 3 {
			return fixedOp(addParam(stmt, v), v)
		}
		return fixedOp(v.SQL(), v)
	}
	pickArr := func() Operand {
		var elems []string
		src.Repeat("elem", 2, func(int) { elems = append(elems, choice.Pick(src, TagConstants)) })
		v := ArrVal(elems...)
		if src.IntN(4) == 3 {
			return fixedOp(addParam(stmt, v), v)
		}
		return fixedOp(v.SQL(), v)
	}

	switch src.IntN(4) {
	case 0:
		o := pickElem()
		return &Expr{Kind: ExprHas, Col: col, Op: o, SQL: "has(" + cname + ", " + o.SQL + ")"}
	case 1:
		o := pickArr()
		return &Expr{Kind: ExprHasAny, Col: col, Op: o, SQL: "has_any(" + cname + ", " + o.SQL + ")"}
	case 2:
		o := pickArr()
		return &Expr{Kind: ExprHasAll, Col: col, Op: o, SQL: "has_all(" + cname + ", " + o.SQL + ")"}
	default:
		o := pickArr()
		return &Expr{Kind: ExprArrEq, Col: col, Op: o, SQL: cname + " = " + o.SQL}
	}
}

// drawTagArray draws an Array(STRING) value of the elements of alphabet.
func drawTagArray(src *choice.Source, alphabet []string) Value {
	var elems []string
	src.Repeat("elem", 3, func(int) { elems = append(elems, choice.Pick(src, alphabet)) })
	return Value{Kind: sqltypes.Array, Elems: elems}
}

// CoverageTags returns the forms of AllCoverageTags that the scenario sc
// runs: what its statement holds, and how its plan reads.
func CoverageTags(sc *Scenario) []string {
	stmt := sc.Target.Spec
	tags := map[string]bool{}
	var walk func(e *Expr, underNot bool)
	walk = func(e *Expr, underNot bool) {
		if e == nil {
			return
		}
		switch e.Kind {
		case ExprOptional:
			if e.Omitted {
				tags["optional_omitted"] = true
			} else {
				tags["optional_present"] = true
			}
		case ExprNotDistinct:
			name := "indf"
			if underNot {
				name = "not_indf"
			}
			if e.Op.Eval(nil).Null {
				tags[name+"_null"] = true
			} else {
				tags[name+"_value"] = true
			}
		case ExprAnd, ExprOr, ExprNot, ExprEq, ExprIn, ExprInQuery, ExprRange,
			ExprBetween, ExprIsNull, ExprIsNotNull, ExprNeq, ExprNotIn,
			ExprNotBetween, ExprHas, ExprHasAny, ExprHasAll, ExprArrEq,
			ExprInArray:
		}
		for _, ch := range e.Children {
			walk(ch, underNot || e.Kind == ExprNot)
		}
	}
	walk(stmt.Where, false)
	terms := topLevelTerms(stmt.Where)
	if len(terms) > 0 && !slices.ContainsFunc(terms, func(x *Expr) bool { return x.Kind != ExprOptional }) {
		tags["all_optional"] = true
	}
	if slices.ContainsFunc(terms, func(x *Expr) bool { return x.Kind == ExprOptional }) && len(stmt.OrderBy) > 0 {
		tags["optional_order_by"] = true
	}
	sp := sc.Target.MainScan
	if stmt.Table == "nb" && sp != nil && !stmt.CrossTenant {
		for _, x := range requiredTerms(stmt.Where) {
			form := map[ExprKind]string{ExprNotDistinct: "indf", ExprInArray: "has"}[x.Kind]
			if form == "" || !slices.Contains(sp.RangeCols, x.Col) {
				continue
			}
			switch sp.Kind {
			case PlanPK:
				tags["nb_pk_"+form] = true
			case PlanUnique:
				tags["nb_unique_"+form] = true
			case PlanBitmap:
			}
		}
	}
	if stmt.PageMode != PageNone && sp != nil && sp.Kind == PlanBitmap && len(sp.BMOrderCols) > 0 && sp.KeyOrder != KeyOrderNone {
		for _, x := range requiredTerms(stmt.Where) {
			if x.Kind == ExprNotDistinct && x.Col == sp.BMOrderCols[0].Col {
				tags["indf_key_ordered_page"] = true
			}
		}
	}
	if stmt.Switch != nil {
		for _, r := range sc.Target.Explain {
			if r.SortBranch == "" {
				continue
			}
			tags["switch_sort_branch"] = true
			switch r.KeyOrdered {
			case KeyOrderedTrue:
				tags["switch_key_ordered_true"] = true
			case KeyOrderedFalse:
				tags["switch_key_ordered_false"] = true
			case KeyOrderedNull:
			}
		}
		if stmt.PageMode != PageNone {
			if sp.KeyOrder == KeyOrderNone {
				tags["switch_page_sorts"] = true
			} else {
				tags["switch_page_key_ordered"] = true
			}
		}
	}
	if stmt.CrossTenant {
		tags["cross_tenant"] = true
	}
	out := make([]string, 0, len(tags))
	for tag := range tags {
		out = append(out, tag)
	}
	slices.Sort(out)
	return out
}

// AllCoverageTags returns every tag of CoverageTags, which a run of the
// features of FeaturesOf(ModeTenanted) covers.
func AllCoverageTags() []string {
	return []string{
		"all_optional",
		"cross_tenant",
		"indf_key_ordered_page",
		"indf_null",
		"indf_value",
		"nb_pk_has",
		"nb_pk_indf",
		"nb_unique_has",
		"nb_unique_indf",
		"not_indf_null",
		"not_indf_value",
		"optional_omitted",
		"optional_order_by",
		"optional_present",
		"switch_key_ordered_false",
		"switch_key_ordered_true",
		"switch_page_key_ordered",
		"switch_page_sorts",
		"switch_sort_branch",
	}
}

// Describe returns the statement of sc and its parameters in one line, for
// the report of a counterexample.
func (sc *Scenario) Describe() string {
	stmt := sc.Target.Spec
	var b strings.Builder
	fmt.Fprintf(&b, "%s [%s] %q", sc.Name, sc.Feature, stmt.SQL)
	for i, v := range stmt.Params {
		if stmt.Absent[i] {
			fmt.Fprintf(&b, " $p%d=<absent>", i+1)
			continue
		}
		fmt.Fprintf(&b, " $p%d=%s", i+1, v.SQL())
	}
	if sc.PageMode != PageNone {
		fmt.Fprintf(&b, " page=%s/%d", sc.PageMode, sc.PageSize)
	}
	return b.String()
}
