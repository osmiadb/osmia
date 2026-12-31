package queryprocessor

import (
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/testkit/choice"
)

func rdGenerateScenario(c *rdCluster, f rdFeature, variant int, src *choice.Source, name string) rdScenario {
	var stmt *rdStmtSpec
	switch f {
	case rdFeatureOptional:
		stmt = rdGenOptional(c, src, variant)
	case rdFeatureNotDistinct:
		stmt = rdGenNotDistinct(c, src, variant)
	case rdFeatureNotDistinctPage:
		stmt = rdGenNotDistinctPage(c, src, variant)
	case rdFeatureNoBitmap:
		stmt = rdGenNoBitmap(c, src, variant)
	case rdFeatureSwitch:
		stmt = rdGenSwitch(c, src, variant)
	case rdFeatureCrossTenant:
		stmt = rdGenCrossTenant(c, src)
	case rdFeatureRandom:
		stmt = rdGenRandomStmt(c, src)
	case rdFeatureFixed:
		panic("range duality: rdGenerateScenario called with rdFeatureFixed")
	}
	if stmt.sql == "" {
		stmt.sql = rdRenderSelectSQL(c, stmt)
	}
	sc := rdScenario{
		name:       name,
		feature:    f,
		tenant:     c.targetTenant(),
		target:     stmt,
		pageMode:   stmt.pageMode,
		pageSize:   stmt.pageSize,
		isReadOnly: stmt.isSelect(),
		src:        src,
	}
	if stmt.pageMode == rdPageForwardFollow {
		sc.primePages = 1
	}
	return sc
}

func rdGenOptional(c *rdCluster, src *choice.Source, variant int) *rdStmtSpec {
	t := c.tables[choice.Pick(src, []string{"p", "c_ref", "nb"})]
	stmt := &rdStmtSpec{kind: rdStmtSelect, table: t.name, absent: map[int]bool{}}
	rdPickProjection(t, stmt, src)
	allOptional := variant%4 == 1
	var terms []*rdExpr
	items := 0
	addTerm := func(i int) {
		if !allOptional && i > 0 && src.Bool() {
			terms = append(terms, rdGenBoolExpr(t, "", stmt, src, nil, 1))
			return
		}
		first := len(stmt.params)
		leaf := rdGenOptionalLeaf(t, stmt, src)
		omitted := src.Bool()
		if omitted {
			for idx := first; idx < len(stmt.params); idx++ {
				stmt.absent[idx] = true
			}
		}
		terms = append(terms, &rdExpr{
			kind:     rdExprOptional,
			col:      -1,
			item:     items,
			omitted:  omitted,
			children: []*rdExpr{leaf},
			sql:      "OPTIONAL (" + leaf.sql + ")",
		})
		items++
	}
	addTerm(0)
	src.Repeat("term", 2, addTerm)
	stmt.where = rdAndOf(terms)
	if variant%4 == 2 {
		if stmt.proj == rdProjCount {
			stmt.proj, stmt.projCols = rdProjPKOnly, slices.Clone(t.pk)
		}
		col := t.pk[0]
		if len(t.extraScalars) > 0 && src.Bool() {
			col = t.extraScalars[0]
		}
		stmt.orderBy = []rdSortKey{{col: col}}
	}
	return stmt
}

func rdGenOptionalLeaf(t *rdTableDef, stmt *rdStmtSpec, src *choice.Source) *rdExpr {
	if t.tagsCol >= 0 && src.IntN(5) == 4 {
		v := rdStrVal(choice.Pick(src, rdTagConstants))
		p := rdAddParam(stmt, v)
		return &rdExpr{kind: rdExprHas, col: t.tagsCol, op: rdFixedOp(p, v), sql: "has(" + t.columns[t.tagsCol].name + ", " + p + ")"}
	}
	col := choice.Pick(src, rdKeyColumns(t))
	cname := t.columns[col].name
	k := t.columns[col].kind
	switch src.IntN(4) {
	case 1, 2:
		v := rdDrawValue(src, k)
		if t.columns[col].nullable && src.IntN(3) == 0 {
			v = rdNullVal(k)
		}
		leaf := rdNotDistinct(col, cname, rdFixedOp(rdAddParam(stmt, v), v))
		if src.IntN(3) == 0 {
			return rdNotOf(leaf)
		}
		return leaf
	case 3:
		v := rdDrawValue(src, k)
		p := rdAddParam(stmt, v)
		return &rdExpr{kind: rdExprRange, col: col, bounds: []rdRangeBound{{op: rdFixedOp(p, v), lower: true, inclusive: true}}, sql: cname + " >= " + p}
	default:
		v := rdDrawValue(src, k)
		p := rdAddParam(stmt, v)
		return &rdExpr{kind: rdExprEq, col: col, op: rdFixedOp(p, v), sql: cname + " = " + p}
	}
}

func rdGenNotDistinct(c *rdCluster, src *choice.Source, variant int) *rdStmtSpec {
	t := c.tables[choice.Pick(src, []string{"p", "c_ref", "c_lead"})]
	stmt := &rdStmtSpec{kind: rdStmtSelect, table: t.name}
	rdPickProjection(t, stmt, src)
	col := choice.Pick(src, rdKeyColumns(t))
	leaf := rdNotDistinct(col, t.columns[col].name, rdDrawOperand(src, stmt, t.columns[col].kind, variant&1 != 0))
	if variant&2 != 0 {
		leaf = rdNotOf(leaf)
	}
	terms := []*rdExpr{leaf}
	src.Repeat("term", 2, func(int) {
		terms = append(terms, rdGenBoolExpr(t, "", stmt, src, nil, 1))
	})
	stmt.where = rdAndOf(terms)
	return stmt
}

func rdGenNotDistinctPage(c *rdCluster, src *choice.Source, variant int) *rdStmtSpec {
	t := c.tables["p"]
	col := choice.Pick(src, t.extraScalars)
	stmt := &rdStmtSpec{
		kind: rdStmtSelect, table: t.name, proj: rdProjPKOnly,
		projCols: []int{t.pk[0], col, t.vCol},
		pageMode: rdPageForwardFirst, pageSize: 1,
	}
	if variant&2 != 0 {
		stmt.pageMode = rdPageForwardFollow
	}
	terms := []*rdExpr{rdNotDistinct(col, t.columns[col].name, rdDrawOperand(src, stmt, t.columns[col].kind, variant&1 != 0))}
	src.Maybe("term", func() {
		terms = append(terms, rdGenScalarLeaf(t, "", stmt, src, nil))
	})
	stmt.where = rdAndOf(terms)
	desc := src.Bool()
	stmt.orderBy = []rdSortKey{{col: col, desc: desc, nullsFirst: desc}}
	return stmt
}

func rdGenNoBitmap(c *rdCluster, src *choice.Source, variant int) *rdStmtSpec {
	t := c.tables["nb"]
	stmt := &rdStmtSpec{kind: rdStmtSelect, table: t.name}
	rdPickProjection(t, stmt, src)
	col := t.pk[0]
	if variant&1 != 0 {
		col = t.uniques[0].columns[0]
	}
	cname := t.columns[col].name
	var leaf *rdExpr
	if variant&2 == 0 {
		leaf = rdNotDistinct(col, cname, rdDrawOperand(src, stmt, t.columns[col].kind, t.columns[col].nullable && src.IntN(3) == 0))
	} else {
		leaf = rdGenInArray(t, cname, col, src)
	}
	if src.IntN(4) == 3 {
		leaf = rdNotOf(leaf)
	}
	terms := []*rdExpr{leaf}
	src.Repeat("term", 2, func(int) {
		terms = append(terms, rdGenBoolExpr(t, "", stmt, src, nil, 1))
	})
	stmt.where = rdAndOf(terms)
	return stmt
}

func rdSwitchBranches(t *rdTableDef) []rdSwitchBranch {
	id, z, x := t.pk[0], t.colPos("z"), t.colPos("x")
	return []rdSwitchBranch{
		{label: "by_id", keys: []rdSortKey{{col: id}}},
		{label: "by_id_desc", keys: []rdSortKey{{col: id, desc: true}}},
		{label: "by_z", keys: []rdSortKey{{col: z}}},
		{label: "by_z_desc", keys: []rdSortKey{{col: z, desc: true, nullsFirst: true}}},
		{label: "by_v", keys: []rdSortKey{{col: t.vCol}}},
		{label: "by_x_v", keys: []rdSortKey{{col: x}, {col: t.vCol, desc: true, nullsFirst: true}}},
		{label: "by_x_z", keys: []rdSortKey{{col: x, nullsFirst: true, explicitNF: true}, {col: z, desc: true, nullsFirst: true}}},
	}
}

func rdGenSwitch(c *rdCluster, src *choice.Source, variant int) *rdStmtSpec {
	t := c.tables["p"]
	menu := rdSwitchBranches(t)
	stmt := &rdStmtSpec{kind: rdStmtSelect, table: t.name, proj: rdProjPKOnly, projCols: []int{t.pk[0], t.colPos("z"), t.vCol}}
	if src.Bool() {
		stmt.proj, stmt.projCols = rdProjAll, nil
	}
	var branches []rdSwitchBranch
	add := func(b rdSwitchBranch) {
		if !slices.ContainsFunc(branches, func(o rdSwitchBranch) bool { return o.label == b.label }) {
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
		stmt.where = rdGenScalarLeaf(t, "", stmt, src, nil)
	})
	sw := &rdSwitchSpec{branches: branches, selected: src.IntN(len(branches))}
	src.Maybe("default", func() {
		sw.defLabel = choice.Pick(src, branches).label
	})
	sw.param = len(stmt.params)
	stmt.params = append(stmt.params, rdStrVal(branches[sw.selected].label))
	if sw.defLabel == branches[sw.selected].label && src.Bool() {
		stmt.absent = map[int]bool{sw.param: true}
	}
	stmt.sw = sw
	stmt.orderBy = branches[sw.selected].keys
	if variant%2 == 1 {
		stmt.pageMode, stmt.pageSize = rdPageForwardFirst, 2
		if src.Bool() {
			stmt.pageMode = rdPageForwardFollow
		}
	}
	return stmt
}

func rdGenCrossTenant(c *rdCluster, src *choice.Source) *rdStmtSpec {
	t := c.tables[choice.Pick(src, []string{"p", "c_ref", "nb"})]
	stmt := &rdStmtSpec{kind: rdStmtSelect, table: t.name, crossTenant: true}
	rdPickProjection(t, stmt, src)
	tv := rdStrVal(c.targetTenant())
	op := rdFixedOp(tv.sql(), tv)
	if src.Bool() {
		op = rdFixedOp(rdAddParam(stmt, tv), tv)
	}
	tn := t.columns[t.tenantCol].name
	terms := []*rdExpr{{kind: rdExprEq, col: t.tenantCol, op: op, sql: tn + " = " + op.sql}}
	src.Maybe("term", func() {
		terms = append(terms, rdGenScalarLeaf(t, "", stmt, src, nil))
	})
	stmt.where = rdAndOf(terms)
	return stmt
}

func rdGenRandomStmt(c *rdCluster, src *choice.Source) *rdStmtSpec {
	tName := choice.Pick(src, []string{"p", "c_ref", "c_lead"})
	t := c.tables[tName]
	var stmt *rdStmtSpec
	switch src.IntN(7) {
	case 0, 1, 2, 3:
		kind := src.IntN(6)
		if kind == 1 && tName == "p" {
			tName = "c_ref"
			t = c.tables[tName]
		}
		stmt = &rdStmtSpec{table: tName}
		src.Maybe("where", func() {
			stmt.where = rdGenWhere(t, "", stmt, src, nil)
		})
		switch kind {
		case 0:
			stmt.kind = rdStmtUpdate
			stmt.sql = "UPDATE " + tName + " SET v = v + 1"
			if stmt.where != nil {
				stmt.sql += " WHERE " + stmt.where.sql
			}
		case 1:
			stmt.kind = rdStmtDelete
			stmt.sql = "DELETE FROM " + tName
			if stmt.where != nil {
				stmt.sql += " WHERE " + stmt.where.sql
			}
		default:
			stmt.kind = rdStmtSelect
			rdPickProjection(t, stmt, src)
			if stmt.proj == rdProjCount {
				stmt.sql = rdRenderSelectSQL(c, stmt)
				break
			}
			src.Maybe("order", func() {
				if src.Bool() && t.columns[t.pk[0]].refTarget == "" {
					stmt.orderBy = []rdSortKey{{col: t.pk[0]}}
					return
				}
				ordCol := choice.Pick(src, t.extraScalars)
				desc := src.Bool()
				nf := desc
				explicitNF := src.Bool()
				if explicitNF {
					nf = src.Bool()
				}
				stmt.orderBy = []rdSortKey{{col: ordCol, desc: desc, nullsFirst: nf, explicitNF: explicitNF}}
			})
			if stmt.where != nil {
				src.Maybe("limit", func() { stmt.limit = 1 + src.IntN(2) })
			}
			stmt.sql = rdRenderSelectSQL(c, stmt)
		}
	case 4:
		// Keep GROUP BY on the subquery so the IN stays a value-list lookup
		// rather than switching to a semi-join whose read set depends on row counts.
		aName := choice.Pick(src, []string{"p", "c_ref"})
		aTbl := c.tables[aName]
		bName := choice.Pick(src, []string{"p", "c_ref"})
		bTbl := c.tables[bName]
		aCol, bCol := -1, -1
		for _, ac := range aTbl.extraScalars {
			for bc, col := range bTbl.columns {
				if col.isTenant || col.kind == sqltypes.Array || col.refTarget != "" {
					continue
				}
				if aTbl.columns[ac].kind == col.kind && aTbl.columns[ac].nominalType == col.nominalType {
					aCol, bCol = ac, bc
					break
				}
			}
			if aCol >= 0 {
				break
			}
		}
		if aCol < 0 {
			aTbl, bTbl = c.tables["p"], c.tables["p"]
			aName, bName = "p", "p"
			aCol, bCol = aTbl.colPos("x"), bTbl.colPos("x")
		}
		stmt = &rdStmtSpec{kind: rdStmtSelect, table: aName, alias: "a", proj: rdProjAll}
		subWhere := rdGenWhere(bTbl, "b", stmt, src, nil)
		bColName := bTbl.columns[bCol].name
		inSQL := "a." + aTbl.columns[aCol].name + " IN (SELECT b." + bColName + " FROM " + bName + " AS b WHERE " + subWhere.sql + " GROUP BY b." + bColName + ")"
		inExpr := &rdExpr{kind: rdExprInQuery, col: aCol, sql: inSQL}
		src.Maybe("not", func() { inExpr = rdNotOf(inExpr) })
		if aTbl.tagsCol >= 0 {
			src.Maybe("array", func() {
				arrExpr := rdGenArrayLeaf(aTbl, "a", stmt, src)
				inExpr = &rdExpr{kind: rdExprAnd, children: []*rdExpr{inExpr, arrExpr}, sql: inExpr.sql + " AND " + arrExpr.sql}
			})
		}
		stmt.where = inExpr
		stmt.sql = rdRenderSelectSQL(c, stmt)
	case 5:
		aTbl, bTbl := c.tables["p"], c.tables["c_ref"]
		if src.Bool() {
			aTbl, bTbl = bTbl, aTbl
		}
		stmt = &rdStmtSpec{
			kind: rdStmtSelectCorrSub, table: aTbl.name, alias: "a", proj: rdProjAll,
			subTable: bTbl.name, subAlias: "b",
		}
		stmt.where = rdGenWhere(aTbl, "a", stmt, src, nil)
		stmt.subWhere = rdGenWhere(bTbl, "b", stmt, src, aTbl)
		stmt.sql = rdRenderSelectSQL(c, stmt)
	default:
		aTbl := c.tables[choice.Pick(src, []string{"p", "c_ref"})]
		stmt = &rdStmtSpec{kind: rdStmtSelect, table: aTbl.name, proj: rdProjPKOnly, projCols: slices.Clone(aTbl.pk)}
		arr := rdGenArrayLeaf(aTbl, "", stmt, src)
		src.Maybe("not", func() { arr = rdNotOf(arr) })
		src.Maybe("other", func() {
			other := rdGenScalarLeaf(aTbl, "", stmt, src, nil)
			if src.Bool() {
				arr = &rdExpr{kind: rdExprOr, children: []*rdExpr{arr, other}, sql: "(" + arr.sql + " OR " + other.sql + ")"}
			} else {
				arr = &rdExpr{kind: rdExprAnd, children: []*rdExpr{arr, other}, sql: "(" + arr.sql + " AND " + other.sql + ")"}
			}
		})
		stmt.where = arr
		stmt.sql = rdRenderSelectSQL(c, stmt)
	}
	return stmt
}

func rdGenWhere(t *rdTableDef, alias string, stmt *rdStmtSpec, src *choice.Source, outerTbl *rdTableDef) *rdExpr {
	e := rdGenBoolExpr(t, alias, stmt, src, outerTbl, 2)
	src.Repeat("term", 2, func(int) {
		e = rdChainExpr(rdExprAnd, e, rdGenBoolExpr(t, alias, stmt, src, outerTbl, 1))
	})
	return e
}

func rdGenBoolExpr(t *rdTableDef, alias string, stmt *rdStmtSpec, src *choice.Source, outerTbl *rdTableDef, depth int) *rdExpr {
	var e *rdExpr
	src.Scope("expr", func() {
		if depth > 0 {
			switch n := src.IntN(10); {
			case n >= 8:
				e = rdNotOf(rdGenBoolExpr(t, alias, stmt, src, outerTbl, depth-1))
				return
			case n >= 6:
				l := rdGenBoolExpr(t, alias, stmt, src, outerTbl, depth-1)
				e = rdChainExpr(rdExprOr, l, rdGenBoolExpr(t, alias, stmt, src, outerTbl, depth-1))
				return
			case n >= 4:
				l := rdGenBoolExpr(t, alias, stmt, src, outerTbl, depth-1)
				e = rdChainExpr(rdExprAnd, l, rdGenBoolExpr(t, alias, stmt, src, outerTbl, depth-1))
				return
			}
		}
		if t.tagsCol >= 0 && src.IntN(5) == 4 {
			e = rdGenArrayLeaf(t, alias, stmt, src)
			return
		}
		e = rdGenScalarLeaf(t, alias, stmt, src, outerTbl)
	})
	return e
}

func rdGenScalarLeaf(t *rdTableDef, alias string, stmt *rdStmtSpec, src *choice.Source, outerTbl *rdTableDef) *rdExpr {
	qual := func(c int) string {
		if alias != "" {
			return alias + "." + t.columns[c].name
		}
		return t.columns[c].name
	}
	var cols []int
	for i, c := range t.columns {
		if c.isTenant || c.kind == sqltypes.Array || i == t.padCol || c.refTarget != "" {
			continue
		}
		cols = append(cols, i)
	}
	var col int
	if len(t.extraScalars) > 0 && src.Bool() {
		col = choice.Pick(src, t.extraScalars)
	} else {
		col = choice.Pick(src, cols)
	}
	k := t.columns[col].kind
	cname := qual(col)

	pickOp := func() rdOperand {
		if outerTbl != nil && src.IntN(3) == 2 {
			var match []int
			for oc, c := range outerTbl.columns {
				if !c.isTenant && c.kind == k && oc != outerTbl.padCol && c.refTarget == "" && c.nominalType == t.columns[col].nominalType {
					match = append(match, oc)
				}
			}
			if len(match) > 0 {
				oc := choice.Pick(src, match)
				return rdCorrOp("a."+outerTbl.columns[oc].name, oc)
			}
		}
		switch n := src.IntN(16); {
		case n < 10:
			v := choice.Pick(src, rdSeedDomains.Get(k))
			return rdFixedOp(v.sql(), v)
		case n < 13:
			v := choice.Pick(src, rdProbeConstants.Get(k))
			return rdFixedOp(v.sql(), v)
		case n < 15:
			v := choice.Pick(src, rdSeedDomains.Get(k))
			return rdFixedOp(rdAddParam(stmt, v), v)
		default:
			return rdFixedOp("NULL", rdNullVal(k))
		}
	}

	switch src.IntN(18) {
	case 0, 1, 2:
		o := pickOp()
		return &rdExpr{kind: rdExprEq, col: col, op: o, sql: cname + " = " + o.sql}
	case 3, 4:
		ops := []rdOperand{pickOp()}
		src.Repeat("op", 2, func(int) { ops = append(ops, pickOp()) })
		ss := make([]string, len(ops))
		for i, o := range ops {
			ss[i] = o.sql
		}
		return &rdExpr{kind: rdExprIn, col: col, ops: ops, sql: cname + " IN (" + strings.Join(ss, ", ") + ")"}
	case 5, 6, 7:
		type rop struct {
			sym   string
			lower bool
			incl  bool
		}
		ch := choice.Pick(src, []rop{{">=", true, true}, {"<", false, false}, {"<=", false, true}, {">", true, false}})
		o := pickOp()
		return &rdExpr{kind: rdExprRange, col: col, bounds: []rdRangeBound{{op: o, lower: ch.lower, inclusive: ch.incl}}, sql: cname + " " + ch.sym + " " + o.sql}
	case 8:
		lo, hi := pickOp(), pickOp()
		return &rdExpr{kind: rdExprBetween, col: col, bounds: []rdRangeBound{{op: lo, lower: true, inclusive: true}, {op: hi, lower: false, inclusive: true}}, sql: cname + " BETWEEN " + lo.sql + " AND " + hi.sql}
	case 9:
		return &rdExpr{kind: rdExprIsNull, col: col, sql: cname + " IS NULL"}
	case 10:
		o := pickOp()
		return &rdExpr{kind: rdExprNeq, col: col, op: o, sql: cname + " != " + o.sql}
	case 11:
		return &rdExpr{kind: rdExprIsNotNull, col: col, sql: cname + " IS NOT NULL"}
	case 12, 13:
		return rdNotDistinct(col, cname, pickOp())
	case 14:
		ops := []rdOperand{pickOp()}
		src.Repeat("op", 2, func(int) { ops = append(ops, pickOp()) })
		ss := make([]string, len(ops))
		for i, o := range ops {
			ss[i] = o.sql
		}
		return &rdExpr{kind: rdExprNotIn, col: col, ops: ops, sql: cname + " NOT IN (" + strings.Join(ss, ", ") + ")"}
	case 15:
		lo, hi := pickOp(), pickOp()
		return &rdExpr{kind: rdExprNotBetween, col: col, bounds: []rdRangeBound{{op: lo, lower: true, inclusive: true}, {op: hi, lower: false, inclusive: true}}, sql: cname + " NOT BETWEEN " + lo.sql + " AND " + hi.sql}
	default:
		return rdGenInArray(t, cname, col, src)
	}
}

func rdGenArrayLeaf(t *rdTableDef, alias string, stmt *rdStmtSpec, src *choice.Source) *rdExpr {
	col := t.tagsCol
	cname := t.columns[col].name
	if alias != "" {
		cname = alias + "." + cname
	}
	pickElem := func() rdOperand {
		if src.IntN(8) == 7 {
			return rdFixedOp("NULL", rdNullVal(sqltypes.String))
		}
		v := rdStrVal(choice.Pick(src, rdTagConstants))
		if src.IntN(4) == 3 {
			return rdFixedOp(rdAddParam(stmt, v), v)
		}
		return rdFixedOp(v.sql(), v)
	}
	pickArr := func() rdOperand {
		var elems []string
		src.Repeat("elem", 2, func(int) { elems = append(elems, choice.Pick(src, rdTagConstants)) })
		v := rdArrVal(elems...)
		if src.IntN(4) == 3 {
			return rdFixedOp(rdAddParam(stmt, v), v)
		}
		return rdFixedOp(v.sql(), v)
	}
	switch src.IntN(4) {
	case 0:
		o := pickElem()
		return &rdExpr{kind: rdExprHas, col: col, op: o, sql: "has(" + cname + ", " + o.sql + ")"}
	case 1:
		o := pickArr()
		return &rdExpr{kind: rdExprHasAny, col: col, op: o, sql: "has_any(" + cname + ", " + o.sql + ")"}
	case 2:
		o := pickArr()
		return &rdExpr{kind: rdExprHasAll, col: col, op: o, sql: "has_all(" + cname + ", " + o.sql + ")"}
	default:
		o := pickArr()
		return &rdExpr{kind: rdExprArrEq, col: col, op: o, sql: cname + " = " + o.sql}
	}
}

func rdDrawTagArray(src *choice.Source, alphabet []string) rdValue {
	var elems []string
	src.Repeat("elem", 3, func(int) { elems = append(elems, choice.Pick(src, alphabet)) })
	return rdValue{kind: sqltypes.Array, elems: elems}
}

func rdMakeFreshPRow(t *rdTableDef, ten string, id int64, u1, u2 rdValue) []rdValue {
	row := make([]rdValue, len(t.columns))
	if t.hasTenant {
		row[t.tenantCol] = rdStrVal(ten)
	}
	row[t.colPos("id")] = rdIntVal(id)
	row[t.colPos("mgr")] = rdNullVal(sqltypes.Int64)
	row[t.colPos("x")] = rdNullVal(t.columns[t.colPos("x")].kind)
	row[t.colPos("y")] = rdNullVal(t.columns[t.colPos("y")].kind)
	row[t.colPos("z")] = rdNullVal(t.columns[t.colPos("z")].kind)
	row[t.colPos("u1")] = u1
	row[t.colPos("u2")] = u2
	row[t.colPos("tags")] = rdArrVal()
	row[t.colPos("v")] = rdIntVal(1)
	row[t.colPos("pad")] = rdStrVal("fresh")
	return row
}

func rdMakeFreshCRefRow(t *rdTableDef, ten string, k0, k1, parent rdValue) []rdValue {
	row := make([]rdValue, len(t.columns))
	if t.hasTenant {
		row[t.tenantCol] = rdStrVal(ten)
	}
	row[t.colPos("k0")] = k0
	row[t.colPos("k1")] = k1
	row[t.colPos("parent")] = parent
	row[t.colPos("x")] = rdNullVal(t.columns[t.colPos("x")].kind)
	row[t.colPos("y")] = rdNullVal(t.columns[t.colPos("y")].kind)
	row[t.colPos("u1")] = rdNullVal(t.columns[t.colPos("u1")].kind)
	row[t.colPos("tags")] = rdArrVal()
	row[t.colPos("v")] = rdIntVal(1)
	row[t.colPos("pad")] = rdStrVal("cref")
	return row
}

func rdMakeFreshCLeadRow(t *rdTableDef, ten string, parent, seq int64) []rdValue {
	row := make([]rdValue, len(t.columns))
	if t.hasTenant {
		row[t.tenantCol] = rdStrVal(ten)
	}
	row[t.colPos("parent")] = rdIntVal(parent)
	row[t.colPos("seq")] = rdIntVal(seq)
	row[t.colPos("x")] = rdNullVal(t.columns[t.colPos("x")].kind)
	row[t.colPos("v")] = rdIntVal(1)
	row[t.colPos("pad")] = rdStrVal("clead")
	return row
}

func rdMakeFreshNBRow(t *rdTableDef, ten string, id int64, u rdValue) []rdValue {
	row := make([]rdValue, len(t.columns))
	if t.hasTenant {
		row[t.tenantCol] = rdStrVal(ten)
	}
	row[t.colPos("id")] = rdIntVal(id)
	row[t.colPos("u")] = u
	row[t.colPos("w")] = rdNullVal(t.columns[t.colPos("w")].kind)
	row[t.colPos("v")] = rdIntVal(1)
	row[t.colPos("pad")] = rdStrVal("nb")
	return row
}

func rdBuildSuite(c *rdCluster, seed uint64) []rdScenario {
	ten := c.targetTenant()
	pTbl := c.tables["p"]
	cRefTbl := c.tables["c_ref"]
	cLeadTbl := c.tables["c_lead"]
	pRows := c.seedRows[ten]["p"]
	cRefRows := c.seedRows[ten]["c_ref"]

	xCol, yCol, zCol := pTbl.colPos("x"), pTbl.colPos("y"), pTbl.colPos("z")
	u1Col, u2Col, idCol, vCol := pTbl.colPos("u1"), pTbl.colPos("u2"), pTbl.colPos("id"), pTbl.colPos("v")
	pxVal := pRows[5][xCol]
	pu1Val := pRows[2][u1Col]

	sources := 0
	nextSource := func() *choice.Source {
		sources++
		return choice.FromSeed(seed*1_000_003 + uint64(sources))
	}
	makeSel := func(name string, s *rdStmtSpec, overlays ...*rdStmtSpec) rdScenario {
		if s.sql == "" {
			s.sql = rdRenderSelectSQL(c, s)
		}
		isReadOnly := s.isSelect()
		for _, o := range overlays {
			if !o.isSelect() {
				isReadOnly = false
			}
		}
		return rdScenario{
			name:         name,
			feature:      rdFeatureFixed,
			tenant:       ten,
			overlaySteps: overlays,
			target:       s,
			pageMode:     s.pageMode,
			pageSize:     s.pageSize,
			isReadOnly:   isReadOnly,
			src:          nextSource(),
		}
	}

	var suite []rdScenario
	eqX := &rdExpr{kind: rdExprEq, col: xCol, op: rdFixedOp(pxVal.sql(), pxVal), sql: "x = " + pxVal.sql()}
	geX := &rdExpr{kind: rdExprRange, col: xCol, bounds: []rdRangeBound{{op: rdFixedOp(pxVal.sql(), pxVal), lower: true, inclusive: true}}, sql: "x >= " + pxVal.sql()}
	geU1 := &rdExpr{kind: rdExprRange, col: u1Col, bounds: []rdRangeBound{{op: rdFixedOp(pu1Val.sql(), pu1Val), lower: true, inclusive: true}}, sql: "u1 >= " + pu1Val.sql()}
	geID0 := &rdExpr{kind: rdExprRange, col: idCol, bounds: []rdRangeBound{{op: rdFixedOp("0", rdIntVal(0)), lower: true, inclusive: true}}, sql: "id >= 0"}

	// All 8 projection modes.
	suite = append(suite, makeSel("proj_all_bitmap", &rdStmtSpec{kind: rdStmtSelect, table: "p", proj: rdProjAll, where: eqX}))
	suite = append(suite, makeSel("proj_count_bitmap", &rdStmtSpec{kind: rdStmtSelect, table: "p", proj: rdProjCount, where: eqX}))
	fixedCols := []int{xCol}
	if pTbl.hasTenant {
		fixedCols = []int{xCol, pTbl.tenantCol}
	}
	suite = append(suite, makeSel("proj_fixed_tenant", &rdStmtSpec{kind: rdStmtSelect, table: "p", proj: rdProjFixedAndTenant, projCols: fixedCols, where: eqX}))
	suite = append(suite, makeSel("proj_pk_only", &rdStmtSpec{kind: rdStmtSelect, table: "p", proj: rdProjPKOnly, projCols: []int{idCol}, where: eqX}))
	suite = append(suite, makeSel("proj_covered_reverse", &rdStmtSpec{kind: rdStmtSelect, table: "p", proj: rdProjCoveredReverseOrUnique, projCols: []int{yCol}, where: eqX}))
	suite = append(suite, makeSel("proj_covered_unique", &rdStmtSpec{kind: rdStmtSelect, table: "p", proj: rdProjCoveredReverseOrUnique, projCols: []int{idCol, u1Col}, where: geU1}))
	suite = append(suite, makeSel("proj_covered_order_only", &rdStmtSpec{kind: rdStmtSelect, table: "p", proj: rdProjCoveredReverseOrUnique, projCols: []int{xCol}, orderBy: []rdSortKey{{col: xCol}}}))
	suite = append(suite, makeSel("proj_groupby_barrier", &rdStmtSpec{kind: rdStmtSelect, table: "p", proj: rdProjGroupByBarrier, groupCol: xCol, where: geX, orderBy: []rdSortKey{{col: -1, desc: true}, {col: xCol}}}))

	cxVal := cRefRows[1][cRefTbl.colPos("x")]
	cGeX := &rdExpr{kind: rdExprRange, col: cRefTbl.colPos("x"), bounds: []rdRangeBound{{op: rdFixedOp(cxVal.sql(), cxVal), lower: true, inclusive: true}}, sql: "c.x >= " + cxVal.sql()}
	cParentEq20 := &rdExpr{kind: rdExprEq, col: cRefTbl.colPos("parent"), op: rdFixedOp("20", rdIntVal(20)), sql: "c.parent = 20"}
	cParentNull := &rdExpr{kind: rdExprIsNull, col: cRefTbl.colPos("parent"), sql: "c.parent IS NULL"}
	suite = append(suite, makeSel("proj_ref_1hop", &rdStmtSpec{kind: rdStmtSelect, table: "c_ref", alias: "c", proj: rdProjRefMultiHop, projCols: []int{cRefTbl.colPos("k0")}, paths: []rdPathChain{{startCol: cRefTbl.colPos("parent"), hops: []string{"parent"}, finalCol: "v"}}, where: cGeX}))
	suite = append(suite, makeSel("proj_ref_2hop", &rdStmtSpec{kind: rdStmtSelect, table: "c_ref", alias: "c", proj: rdProjRefMultiHop, projCols: []int{cRefTbl.colPos("k0")}, paths: []rdPathChain{{startCol: cRefTbl.colPos("parent"), hops: []string{"parent", "mgr"}, finalCol: "v"}}, where: cParentEq20}))
	suite = append(suite, makeSel("proj_ref_null", &rdStmtSpec{kind: rdStmtSelect, table: "c_ref", alias: "c", proj: rdProjRefMultiHop, projCols: []int{cRefTbl.colPos("k0")}, paths: []rdPathChain{{startCol: cRefTbl.colPos("parent"), hops: []string{"parent"}, finalCol: "v"}}, where: cParentNull}))
	suite = append(suite, makeSel("proj_ref_terminal_id", &rdStmtSpec{kind: rdStmtSelect, table: "c_ref", alias: "c", proj: rdProjRefTerminalPK, projCols: []int{cRefTbl.colPos("k0")}, paths: []rdPathChain{{startCol: cRefTbl.colPos("parent"), hops: []string{"parent"}, finalCol: "id"}}, where: cParentEq20}))
	suite = append(suite, makeSel("proj_ref_2hop_terminal_id", &rdStmtSpec{kind: rdStmtSelect, table: "c_ref", alias: "c", proj: rdProjRefTerminalPK, projCols: []int{cRefTbl.colPos("k0")}, paths: []rdPathChain{{startCol: cRefTbl.colPos("parent"), hops: []string{"parent", "mgr"}, finalCol: "id"}}, where: cParentEq20}))

	// Reverse-bitmap narrow AND scene (hits RecordReadReverseBitmap without scanning table_row or projecting y);
	// pick pRows[1] (y=NULL) and the domain max for y so both x-matching rows are excluded and moving
	// pRows[1].y into range flips count(*) from 0 to 1.
	yDom := rdSeedDomains.Get(pTbl.columns[yCol].kind)
	revXVal := pRows[1][xCol]
	revYVal := yDom[len(yDom)-1]
	revEqX := &rdExpr{kind: rdExprEq, col: xCol, op: rdFixedOp(revXVal.sql(), revXVal), sql: "x = " + revXVal.sql()}
	revGeY := &rdExpr{kind: rdExprRange, col: yCol, bounds: []rdRangeBound{{op: rdFixedOp(revYVal.sql(), revYVal), lower: true, inclusive: true}}, sql: "y >= " + revYVal.sql()}
	suite = append(suite, makeSel("reverse_bitmap_narrow_and", &rdStmtSpec{
		kind: rdStmtSelect, table: "p", proj: rdProjCount,
		where: rdAndOf([]*rdExpr{revEqX, revGeY}),
	}))
	suite = append(suite, makeSel("bitmap_not_eq_complementary", &rdStmtSpec{
		kind: rdStmtSelect, table: "p", proj: rdProjCount, where: rdNotOf(eqX),
	}))

	// All 5 pagination modes across PK, UNIQUE, Bitmap-OrderBy, Bitmap-OrderByKey, and Heap.
	for _, pm := range []struct {
		name  string
		mode  rdPageMode
		prime int
		size  uint32
	}{
		{"page_pk_fwd_first", rdPageForwardFirst, 0, 2},
		{"page_pk_fwd_follow", rdPageForwardFollow, 1, 2},
		{"page_pk_rev_prev", rdPageReversePrev, 3, 2},
		{"page_pk_rev_last_lookahead", rdPageReversePrev, 3, 1},
		{"page_pk_byte_cutoff", rdPageByteCutoff, 0, 20},
	} {
		sc := makeSel(pm.name, &rdStmtSpec{
			kind: rdStmtSelect, table: "p", proj: rdProjPKOnly, projCols: []int{idCol, vCol},
			orderBy: []rdSortKey{{col: idCol}}, pageMode: pm.mode, pageSize: pm.size,
		})
		sc.primePages = pm.prime
		suite = append(suite, sc)
	}
	// Exact lookahead-boundary page whose sole remaining row is p(50):
	// deleting p(50) flips next_page_token from present to empty.
	scLastLookahead := makeSel("page_pk_last_lookahead", &rdStmtSpec{
		kind: rdStmtSelect, table: "p", proj: rdProjPKOnly, projCols: []int{idCol, vCol},
		orderBy: []rdSortKey{{col: idCol}}, pageMode: rdPageForwardFollow, pageSize: 2,
	})
	scLastLookahead.primePages = 2
	suite = append(suite, scLastLookahead)

	u1Min := rdSeedDomains.Get(pTbl.columns[u1Col].kind)[0]
	u1NotNull := &rdExpr{kind: rdExprRange, col: u1Col, bounds: []rdRangeBound{{op: rdFixedOp(u1Min.sql(), u1Min), lower: true, inclusive: true}}, sql: "u1 >= " + u1Min.sql()}
	for _, pm := range []struct {
		name  string
		mode  rdPageMode
		prime int
		size  uint32
	}{
		{"page_uniq_fwd_first", rdPageForwardFirst, 0, 2},
		{"page_uniq_fwd_follow", rdPageForwardFollow, 1, 2},
		{"page_uniq_rev_prev", rdPageReversePrev, 3, 1},
		{"page_uniq_byte_cutoff", rdPageByteCutoff, 0, 20},
	} {
		sc := makeSel(pm.name, &rdStmtSpec{
			kind: rdStmtSelect, table: "p", proj: rdProjPKOnly, projCols: []int{idCol, u1Col, vCol},
			where: u1NotNull, orderBy: []rdSortKey{{col: u1Col}}, pageMode: pm.mode, pageSize: pm.size,
		})
		sc.primePages = pm.prime
		suite = append(suite, sc)
	}
	// Exact lookahead-boundary UNIQUE page whose sole lookahead row can be moved out of WHERE.
	var nonNullU1 []rdValue
	for _, r := range pRows {
		if !r[u1Col].null {
			nonNullU1 = append(nonNullU1, r[u1Col])
		}
	}
	slices.SortFunc(nonNullU1, rdCompare)
	if len(nonNullU1) >= 3 {
		lo := nonNullU1[len(nonNullU1)-3]
		u1Tail := &rdExpr{kind: rdExprRange, col: u1Col, bounds: []rdRangeBound{{op: rdFixedOp(lo.sql(), lo), lower: true, inclusive: true}}, sql: "u1 >= " + lo.sql()}
		suite = append(suite, makeSel("page_uniq_last_lookahead", &rdStmtSpec{
			kind: rdStmtSelect, table: "p", proj: rdProjPKOnly, projCols: []int{idCol, u1Col, vCol},
			where: u1Tail, orderBy: []rdSortKey{{col: u1Col}}, pageMode: rdPageForwardFirst, pageSize: 2,
		}))
	}

	for _, pm := range []struct {
		name  string
		mode  rdPageMode
		prime int
		size  uint32
	}{
		{"page_bm_fwd_first", rdPageForwardFirst, 0, 2},
		{"page_bm_fwd_follow", rdPageForwardFollow, 1, 2},
		{"page_bm_byte_cutoff", rdPageByteCutoff, 0, 20},
	} {
		sc := makeSel(pm.name, &rdStmtSpec{
			kind: rdStmtSelect, table: "p", proj: rdProjPKOnly, projCols: []int{idCol, zCol, vCol},
			orderBy: []rdSortKey{{col: zCol}}, pageMode: pm.mode, pageSize: pm.size,
		})
		sc.primePages = pm.prime
		suite = append(suite, sc)
	}
	suite = append(suite, makeSel("page_bm_order_pk", &rdStmtSpec{
		kind: rdStmtSelect, table: "p", proj: rdProjPKOnly, projCols: []int{idCol, xCol, vCol},
		where: geX, orderBy: []rdSortKey{{col: idCol}}, pageMode: rdPageForwardFirst, pageSize: 2,
	}))
	suite = append(suite, makeSel("page_heap_nonkey", &rdStmtSpec{
		kind: rdStmtSelect, table: "p", proj: rdProjPKOnly, projCols: []int{idCol, vCol},
		orderBy: []rdSortKey{{col: vCol}}, pageMode: rdPageNonKeyOrderHeap, pageSize: 2,
	}))

	// checkNoLink DELETE on unreferenced p(50).
	suite = append(suite, makeSel("check_nolink_delete_p50", &rdStmtSpec{
		kind: rdStmtDelete, table: "p", where: &rdExpr{kind: rdExprEq, col: idCol, op: rdFixedOp("50", rdIntVal(50)), sql: "id = 50"},
		sql: "DELETE FROM p WHERE id = 50",
	}))

	// UNIQUE multi-NULL coexistence, non-NULL collision, and ON CONFLICT DO UPDATE.
	nullInsRow := rdMakeFreshPRow(pTbl, ten, 60, rdNullVal(pTbl.columns[u1Col].kind), rdNullVal(pTbl.columns[u2Col].kind))
	suite = append(suite, makeSel("unique_multi_null_insert", &rdStmtSpec{kind: rdStmtInsert, table: "p", insertRow: nullInsRow, sql: pTbl.insertSQL(nullInsRow)}))
	freshU1 := rdOutOfDomainValue(pTbl.columns[u1Col].kind, 1)
	nonNullInsRow := rdMakeFreshPRow(pTbl, ten, 62, freshU1, rdNullVal(pTbl.columns[u2Col].kind))
	suite = append(suite, makeSel("unique_nonnull_insert", &rdStmtSpec{kind: rdStmtInsert, table: "p", insertRow: nonNullInsRow, sql: pTbl.insertSQL(nonNullInsRow)}))
	upsertRow := rdMakeFreshPRow(pTbl, ten, 64, pu1Val, rdNullVal(pTbl.columns[u2Col].kind))
	upsertRow[vCol] = rdIntVal(77)
	suite = append(suite, makeSel("upsert_on_conflict_u1", &rdStmtSpec{
		kind: rdStmtUpsert, table: "p", insertRow: upsertRow, upsertKey: "u1_single",
		sql: pTbl.insertSQL(upsertRow) + " ON CONFLICT (u1) DO UPDATE SET v = p.v + excluded.v + 1",
	}))

	// Uncommitted overlay steps in Tx A.
	ovUniqueX := rdOutOfDomainValue(pTbl.columns[xCol].kind, 4)
	ovStep0 := &rdStmtSpec{kind: rdStmtUpdate, table: "p", sql: "UPDATE p SET x = " + ovUniqueX.sql() + " WHERE id = 50"}
	ovStep1 := &rdStmtSpec{kind: rdStmtDelete, table: "p", sql: "DELETE FROM p WHERE id = 50"}
	suite = append(suite, makeSel("overlay_empty_chunk_phantom", &rdStmtSpec{
		kind: rdStmtSelect, table: "p", proj: rdProjCount,
		where: &rdExpr{kind: rdExprEq, col: xCol, op: rdFixedOp(ovUniqueX.sql(), ovUniqueX), sql: "x = " + ovUniqueX.sql()},
	}, ovStep0, ovStep1))

	leadInsRow := rdMakeFreshPRow(pTbl, ten, -15, rdNullVal(pTbl.columns[u1Col].kind), rdNullVal(pTbl.columns[u2Col].kind))
	suite = append(suite, makeSel("overlay_leading_insert_page", &rdStmtSpec{
		kind: rdStmtSelect, table: "p", proj: rdProjPKOnly, projCols: []int{idCol, vCol},
		orderBy: []rdSortKey{{col: idCol}}, pageMode: rdPageForwardFirst, pageSize: 2,
	}, &rdStmtSpec{kind: rdStmtInsert, table: "p", insertRow: leadInsRow, sql: pTbl.insertSQL(leadInsRow)}))

	step0Read := &rdStmtSpec{
		kind: rdStmtSelect, table: "p", proj: rdProjPKOnly, projCols: []int{idCol, vCol},
		where: &rdExpr{kind: rdExprEq, col: idCol, op: rdFixedOp("40", rdIntVal(40)), sql: "id = 40"},
	}
	step0Read.sql = rdRenderSelectSQL(c, step0Read)
	suite = append(suite, makeSel("overlay_min_step_attr", &rdStmtSpec{kind: rdStmtSelect, table: "p", proj: rdProjAll, where: eqX}, step0Read))

	// PK-leading child c_lead scan.
	suite = append(suite, makeSel("clead_pk_prefix", &rdStmtSpec{
		kind: rdStmtSelect, table: "c_lead", proj: rdProjAll,
		where: &rdExpr{kind: rdExprEq, col: cLeadTbl.colPos("parent"), op: rdFixedOp("10", rdIntVal(10)), sql: "parent = 10"},
	}))

	// Bitmap-order tie-group and sparse scenes (exercise small thresholds).
	var tieRows []*rdStmtSpec
	for i := range 5 {
		row := rdMakeFreshPRow(pTbl, ten, int64(101+i), rdNullVal(pTbl.columns[u1Col].kind), rdNullVal(pTbl.columns[u2Col].kind))
		tieRows = append(tieRows, &rdStmtSpec{kind: rdStmtInsert, table: "p", insertRow: row, sql: pTbl.insertSQL(row)})
	}
	for _, pm := range []rdPageMode{rdPageNone, rdPageForwardFirst, rdPageByteCutoff} {
		var size uint32
		switch pm {
		case rdPageForwardFirst:
			size = 2
		case rdPageByteCutoff:
			size = 20
		case rdPageNone, rdPageForwardFollow, rdPageReversePrev, rdPageNonKeyOrderHeap:
		}
		suite = append(suite, makeSel("order_tie_group_"+pm.String(), &rdStmtSpec{
			kind: rdStmtSelect, table: "p", proj: rdProjPKOnly, projCols: []int{idCol, xCol, vCol},
			orderBy: []rdSortKey{{col: xCol, nullsFirst: true, explicitNF: true}}, pageMode: pm, pageSize: size,
		}, tieRows...))
		suite = append(suite, makeSel("order_sparse_"+pm.String(), &rdStmtSpec{
			kind: rdStmtSelect, table: "p", proj: rdProjPKOnly, projCols: []int{idCol, xCol, zCol},
			where: geID0, orderBy: []rdSortKey{{col: xCol}, {col: zCol, desc: true, nullsFirst: true}}, pageMode: pm, pageSize: size,
		}))
	}
	suite = append(suite, makeSel("order_small_candidates", &rdStmtSpec{
		kind: rdStmtSelect, table: "p", proj: rdProjPKOnly, projCols: []int{idCol, xCol, zCol},
		where:   &rdExpr{kind: rdExprRange, col: idCol, bounds: []rdRangeBound{{op: rdFixedOp("30", rdIntVal(30)), lower: true, inclusive: true}}, sql: "id >= 30"},
		orderBy: []rdSortKey{{col: xCol}, {col: zCol, desc: true, nullsFirst: true}},
	}))

	return suite
}

func rdOmittedOnlyCols(t *rdTableDef, stmt *rdStmtSpec) []int {
	omitted := map[int]bool{}
	for _, x := range rdTopLevelTerms(stmt.where) {
		if x.kind == rdExprOptional && x.omitted {
			x.children[0].usedCols(omitted)
		}
	}
	if len(omitted) == 0 || stmt.proj == rdProjAll {
		return nil
	}
	read := map[int]bool{}
	stmt.where.usedCols(read)
	for _, c := range stmt.projCols {
		read[c] = true
	}
	if stmt.proj == rdProjGroupByBarrier {
		read[stmt.groupCol] = true
	}
	for _, k := range stmt.orderBy {
		if k.col >= 0 {
			read[k.col] = true
		}
	}
	var out []int
	for _, col := range slices.Sorted(maps.Keys(omitted)) {
		if !read[col] && !t.isPKCol(col) && col != t.tenantCol {
			out = append(out, col)
		}
	}
	return out
}

func rdAllCoverageTags() []string {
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

// rdCoverageTags extracts the 19 form/plan tags from sc and the engine's actual
// EXPLAIN rows.
func rdCoverageTags(c *rdCluster, sc *rdScenario, explainRows []plan.Read) []string {
	stmt := sc.target
	tags := map[string]bool{}
	var walk func(e *rdExpr, underNot bool)
	walk = func(e *rdExpr, underNot bool) {
		if e == nil {
			return
		}
		switch e.kind {
		case rdExprOptional:
			if e.omitted {
				tags["optional_omitted"] = true
			} else {
				tags["optional_present"] = true
			}
		case rdExprNotDistinct:
			name := "indf"
			if underNot {
				name = "not_indf"
			}
			if e.op.corrCol < 0 && e.op.fixedVal.null {
				tags[name+"_null"] = true
			} else {
				tags[name+"_value"] = true
			}
		case rdExprAnd, rdExprOr, rdExprNot, rdExprEq, rdExprIn, rdExprInQuery, rdExprRange,
			rdExprBetween, rdExprIsNull, rdExprIsNotNull, rdExprNeq, rdExprNotIn,
			rdExprNotBetween, rdExprHas, rdExprHasAny, rdExprHasAll, rdExprArrEq, rdExprInArray:
		}
		for _, ch := range e.children {
			walk(ch, underNot || e.kind == rdExprNot)
		}
	}
	walk(stmt.where, false)
	terms := rdTopLevelTerms(stmt.where)
	if len(terms) > 0 && !slices.ContainsFunc(terms, func(x *rdExpr) bool { return x.kind != rdExprOptional }) {
		tags["all_optional"] = true
	}
	if slices.ContainsFunc(terms, func(x *rdExpr) bool { return x.kind == rdExprOptional }) && len(stmt.orderBy) > 0 {
		tags["optional_order_by"] = true
	}
	if stmt.table == "nb" && !stmt.crossTenant {
		nbTbl := c.tables["nb"]
		for _, x := range rdRequiredTerms(stmt.where) {
			form := map[rdExprKind]string{rdExprNotDistinct: "indf", rdExprInArray: "has"}[x.kind]
			if form == "" {
				continue
			}
			colName := nbTbl.columns[x.col].name
			for _, er := range explainRows {
				if er.Object != "nb" {
					continue
				}
				if er.KeyType == "PRIMARY_KEY" && colName == "id" && slices.Contains(er.RangeColumns, "id") {
					tags["nb_pk_"+form] = true
				}
				if er.KeyType == "UNIQUE" && colName == "u" && slices.Contains(er.RangeColumns, "u") {
					tags["nb_unique_"+form] = true
				}
			}
		}
	}
	if stmt.pageMode != rdPageNone && len(stmt.orderBy) > 0 {
		ordCol := stmt.orderBy[0].col
		for _, er := range explainRows {
			if er.Order == plan.KeyOrderedPage && er.KeyType == "INDEX" && ordCol >= 0 {
				for _, x := range rdRequiredTerms(stmt.where) {
					if x.kind == rdExprNotDistinct && x.col == ordCol {
						tags["indf_key_ordered_page"] = true
					}
				}
			}
		}
	}
	if stmt.sw != nil {
		selectedBranch := stmt.sw.branches[stmt.sw.selected].label
		for _, er := range explainRows {
			if er.SortBranch == "" {
				continue
			}
			tags["switch_sort_branch"] = true
			switch er.Order {
			case plan.KeyOrderedPage:
				tags["switch_key_ordered_true"] = true
			case plan.HeapPage:
				tags["switch_key_ordered_false"] = true
			case plan.NotPaged:
			}
			if stmt.pageMode != rdPageNone && er.SortBranch == selectedBranch {
				switch er.Order {
				case plan.KeyOrderedPage:
					tags["switch_page_key_ordered"] = true
				case plan.HeapPage:
					tags["switch_page_sorts"] = true
				case plan.NotPaged:
				}
			}
		}
	}
	if stmt.crossTenant {
		tags["cross_tenant"] = true
	}
	return slices.Sorted(maps.Keys(tags))
}
