package querygen

import (
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
)

// columns returns the columns of sc and of the scopes around it whose type
// has the base of t, each with the level of its scope.
func columns(sc *scope, t *typ) (refs []ref, levels []int) {
	for ; sc != nil; sc = sc.outer {
		for _, c := range sc.cols {
			if c.t.base() == t.base() {
				refs = append(refs, c)
				levels = append(levels, sc.level)
			}
		}
	}
	return refs, levels
}

// column returns the text of a column of sc or of a scope around it whose
// type has the base of t, mostly of sc itself, and records the level that
// it reads. ok is false when no column has the type.
func (g *Gen) column(sc *scope, t *typ) (text string, ok bool) {
	refs, levels := columns(sc, t)
	if len(refs) == 0 {
		return "", false
	}
	i := g.r.IntN(len(refs))
	if levels[i] != sc.level && g.r.IntN(2) == 0 {
		// A column of the level itself, when it has one, half of the
		// times that the choice fell on an outer level.
		for j, l := range levels {
			if l == sc.level {
				i = j
				break
			}
		}
	}
	g.lowest = min(g.lowest, levels[i])
	if refs[i].isLink {
		g.hasLink = true
	}
	if refs[i].t.nominal != "" {
		g.mark("query_nominal_type")
	}
	return refs[i].text, true
}

// nullableColumn returns a statically Nullable column ref in sc (or outer
// scopes) matching t.base() when t != nil, or any statically Nullable scalar
// column when t == nil.
func (g *Gen) nullableColumn(sc *scope, t *typ) (ref, bool) {
	var refs []ref
	var levels []int
	for s := sc; s != nil; s = s.outer {
		for _, c := range s.cols {
			if !c.t.null {
				continue
			}
			if t != nil && c.t.base() != t.base() {
				continue
			}
			refs = append(refs, c)
			levels = append(levels, s.level)
		}
	}
	if len(refs) == 0 {
		return ref{}, false
	}
	i := g.r.IntN(len(refs))
	g.lowest = min(g.lowest, levels[i])
	if refs[i].isLink {
		g.hasLink = true
	}
	return refs[i], true
}

// exprType returns a type for an expression of sc: mostly the type of a
// column that sc reads, so that the expression depends on the rows.
func (g *Gen) exprType(sc *scope) *typ {
	if g.r.IntN(4) > 0 {
		var all []ref
		for s := sc; s != nil; s = s.outer {
			all = append(all, s.cols...)
		}
		if len(all) > 0 {
			t := *pick(g, all).t
			t.null = false
			return &t
		}
	}
	return pick(g, exprTypes)
}

// expr returns an expression of sc whose type has the base of t. depth is
// the depth of the operators that it can still nest.
func (g *Gen) expr(sc *scope, t *typ, depth int) string {
	for {
		switch n := g.r.IntN(10); {
		case n < 4:
			if c, ok := g.column(sc, t); ok {
				return c
			}
		case n < 6 || depth == 0:
			return g.literal(t)
		case n < 7:
			if s, ok := g.general(sc, t, depth-1); ok {
				return s
			}
		default:
			if s, ok := g.derived(sc, t, depth-1); ok {
				return s
			}
		}
	}
}

// operand returns the first operand of a comparison of sc, whose type has
// the base of t: most often a column, so that the comparison depends on
// the rows.
func (g *Gen) operand(sc *scope, t *typ, depth int) string {
	if g.r.IntN(4) > 0 {
		if c, ok := g.column(sc, t); ok {
			return c
		}
	}
	return g.expr(sc, t, depth)
}

// keyCond returns a condition on the primary key of a table of the level of
// sc, of a form that narrows the range of its read: comparisons with constants
// or other columns, pk IN (<query>), or composite PK-prefix predicates. ok is
// false when the level reads no table.
func (g *Gen) keyCond(sc *scope) (string, bool) {
	if len(sc.pks) == 0 {
		return "", false
	}
	pk := pick(g, sc.pks)
	var others []ref
	for _, c := range sc.cols {
		if c.t.base() == int64Type.base() && !strings.HasPrefix(c.text, pk.alias+".") {
			others = append(others, c)
		}
	}
	v := func() string {
		if len(others) > 0 && g.r.IntN(3) == 0 {
			o := pick(g, others)
			if o.isLink {
				g.hasLink = true
			}
			return o.text
		}
		return g.one("0", "1", "2", "3", "4", "5", "8")
	}
	lead := pk.alias + "." + pk.cols[0]
	if len(pk.cols) >= 2 && g.r.IntN(3) == 0 {
		second := pk.alias + "." + pk.cols[1]
		if g.inWhere {
			g.mark("composite_pk_prefix")
		}
		return lead + " = " + v() + " AND " + second + " " + g.one("=", "<", "<=", ">", ">=") + " " + v(), true
	}
	switch g.r.IntN(6) {
	case 0:
		return lead + " " + g.one("=", "<", "<=", ">", ">=") + " " + v(), true
	case 1:
		return v() + " " + g.one("=", "<", "<=", ">", ">=") + " " + lead, true
	case 2:
		return lead + " BETWEEN " + v() + " AND " + v(), true
	case 3:
		if sc.level < maxLevel && !g.noSub {
			sub := g.subquery(sc, shape{types: []*typ{int64Type}, limit: true})
			if g.inWhere {
				g.mark("pk_in_subquery")
			}
			return lead + " IN (" + sub + ")", true
		}
	case 4:
		if g.r.IntN(4) == 0 {
			return lead + " IS NULL", true
		}
	}
	return lead + " IN (" + v() + ", " + v() + ")", true
}

// paren returns s in parentheses.
func paren(s string) string { return "(" + s + ")" }

// multiColScalarSubquery returns a 2+-column scalar subquery returning
// Nullable(Struct(f0, f1, ...)) with exact field nullability matching st.
func (g *Gen) multiColScalarSubquery(sc *scope, st *typ) (string, bool) {
	if sc.level >= maxLevel || g.noSub || st.kind != sqltypes.Struct || len(st.fields) < 2 {
		return "", false
	}
	prevWhere := g.inWhere
	g.inWhere = false
	defer func() { g.inWhere = prevWhere }()

	saved, level := g.lowest, sc.level+1
	g.lowest = level
	sub := g.core(sc, shape{items: [2]int{1, 1}, tables: true, one: true, types: []*typ{int64Type}})
	sub.items = nil
	sub.itemFeats = nil
	for _, f := range st.fields {
		itFeats := g.captureFeatures(func() {
			e := g.expr(sub.sc, f.t, 1)
			if f.t.null {
				e = "CASE WHEN TRUE THEN " + e + " ELSE CAST(NULL AS " + f.t.base() + ") END"
			} else {
				e = "COALESCE(" + e + ", " + g.value(f.t) + ")"
			}
			sub.items = append(sub.items, item{text: e, alias: f.name, t: f.t})
		})
		sub.itemFeats = append(sub.itemFeats, itFeats)
	}
	g.mergeSelectCore(sub)
	s := sub.String()
	if g.lowest >= level && g.lifting {
		g.lifts = append(g.lifts, s)
	}
	g.lowest = min(saved, g.lowest)
	g.mark("multi_col_scalar_subquery")
	return s, true
}

// general returns an expression of the forms that make a value of any
// type: CASE, COALESCE, NULLIF, guarded non_null, and 1- or 2+-column scalar
// subqueries.
func (g *Gen) general(sc *scope, t *typ, depth int) (string, bool) {
	switch g.r.IntN(7) {
	case 0:
		s := "CASE WHEN " + g.pred(sc, depth) + " THEN " + g.expr(sc, t, depth)
		if g.r.IntN(3) == 0 {
			s += " WHEN " + g.pred(sc, depth) + " THEN " + g.expr(sc, t, depth)
		}
		if g.r.IntN(3) > 0 {
			s += " ELSE " + g.expr(sc, t, depth)
		}
		return s + " END", true
	case 1:
		u := g.exprType(sc)
		s := "CASE " + paren(g.expr(sc, u, depth))
		for range 1 + g.r.IntN(2) {
			s += " WHEN " + paren(g.expr(sc, u, depth)) + " THEN " + paren(g.expr(sc, t, depth))
		}
		if g.r.IntN(3) > 0 {
			s += " ELSE " + paren(g.expr(sc, t, depth))
		}
		return s + " END", true
	case 2:
		return "COALESCE(" + g.expr(sc, t, depth) + ", " + g.expr(sc, t, depth) + ")", true
	case 3:
		return "NULLIF(" + g.expr(sc, t, depth) + ", " + g.expr(sc, t, depth) + ")", true
	case 4:
		// Guarded non_null(c) inside CASE short-circuit.
		if c, ok := g.nullableColumn(sc, t); ok {
			g.mark("guarded_non_null")
			return "CASE WHEN " + c.text + " IS NOT NULL THEN non_null(" + c.text + ") ELSE " + g.expr(sc, t, depth) + " END", true
		}
		return "", false
	case 5:
		// 2+-column scalar subquery returning Nullable(Struct(...)).
		if t.kind == sqltypes.Struct && len(t.fields) >= 2 {
			if sub, ok := g.multiColScalarSubquery(sc, t); ok {
				return paren(sub), true
			}
		}
		return "", false
	}
	if sc.level >= maxLevel || g.noSub {
		return "", false
	}
	return paren(g.subquery(sc, shape{types: []*typ{t}, one: true})), true
}

// derived returns an expression of an operator or a function whose result
// has the base of t: arithmetic on t, nominal CAST/TIMESTAMP arithmetic, or a
// part or a measure of a value of another type. ok is false when the choice
// has no form for t.
func (g *Gen) derived(sc *scope, t *typ, depth int) (string, bool) {
	e := func(u *typ) string { return paren(g.expr(sc, u, depth)) }
	if t.nominal != "" {
		g.mark("query_nominal_type")
		switch t.base() {
		case nomInt64Type.base():
			switch g.r.IntN(3) {
			case 0:
				return "CAST(" + g.expr(sc, int64Type, depth) + " AS " + t.nominal + ")", true
			case 1:
				return e(nomRecordType) + ".a", true
			case 2:
				return e(nomMapType) + "[" + g.expr(sc, nomStringType, depth) + "]", true
			}
		case nomStringType.base():
			if g.r.IntN(2) == 0 {
				return e(nomRecordType) + ".b", true
			}
		case nomTimeType.base():
			switch g.r.IntN(4) {
			case 0:
				return e(t) + g.one(" + ", " - ") + e(g.one2(intervalType, nomIntervalType)), true
			case 1:
				g.mark("query_calendar_function")
				return "date_trunc(" + g.of(truncUnits) + ", " + g.expr(sc, t, depth) + ", " + g.of(timeZones) + ")", true
			case 2:
				g.mark("query_calendar_function")
				return "time_bucket(" + g.of(bucketWidths) + ", " + g.expr(sc, t, depth) + ")", true
			}
		case nomDateType.base():
			switch g.r.IntN(4) {
			case 0:
				return e(t) + g.one(" + ", " - ") + g.one("INTERVAL '1 day'", "INTERVAL '2 days'"), true
			case 1:
				g.mark("query_calendar_function")
				return "add_months(" + g.expr(sc, t, depth) + ", " + g.one("1", "-1", "13") + ")", true
			case 2:
				g.mark("query_calendar_function")
				return "date_trunc(" + g.of(dateTruncUnits) + ", " + g.expr(sc, t, depth) + ")", true
			}
		}
		return "CAST(" + g.expr(sc, t.scalarType(), depth) + " AS " + t.nominal + ")", true
	}
	switch t.base() {
	case boolType.base():
		return g.pred(sc, depth), true
	case int64Type.base():
		switch g.r.IntN(17) {
		case 14:
			return e(nomDateType) + " - " + e(nomDateType), true
		case 15:
			g.mark("query_calendar_function")
			return "date_part(" + g.of(partUnits) + ", " + g.expr(sc, g.one2(timeType, nomTimeType), depth) + ", " + g.of(timeZones) + ")", true
		case 16:
			g.mark("query_calendar_function")
			return "date_part(" + g.of(datePartUnits) + ", " + g.expr(sc, g.one2(dateType, nomDateType), depth) + ")", true
		case 0:
			return e(t) + g.one(" + ", " - ", " * ") + e(t), true
		case 1:
			// A divisor that is not a constant can be 0.
			d := g.one("1", "2", "3", "-2")
			if g.r.IntN(4) == 0 {
				d = e(t)
			}
			return e(t) + g.one(" / ", " % ") + d, true
		case 2:
			return "-" + e(t), true
		case 3:
			return "abs" + e(t), true
		case 4:
			return "char_length" + e(g.one2(stringType, nomStringType)), true
		case 5:
			return "byte_length" + e(g.one2(stringType, bytesType)), true
		case 6:
			return "length" + e(g.one2(int64sType, stringsType, nomInt64sType, nomStringsType)), true
		case 7:
			return e(dateType) + " - " + e(dateType), true
		case 8:
			return e(recordType) + ".a", true
		case 9:
			return e(mapType) + "['" + g.of(jsonKeys) + "']", true
		case 10:
			// An index past the end fails.
			if g.r.IntN(3) == 0 {
				return e(int64sType) + "[" + g.one("1", "2") + "]", true
			}
		case 11:
			return "CAST(" + g.expr(sc, float64Type, depth) + " AS INT64)", true
		case 12:
			return "CAST(" + g.expr(sc, uint64Type, depth) + " AS INT64)", true
		case 13:
			return "CAST(" + g.expr(sc, nomInt64Type, depth) + " AS INT64)", true
		}
	case uint64Type.base():
		switch g.r.IntN(4) {
		case 0:
			return e(t) + g.one(" + ", " * ") + e(t), true
		case 1:
			return "abs" + e(t), true
		case 2:
			return "CAST(abs" + e(int64Type) + " AS UINT64)", true
		case 3:
			return "CAST(" + g.expr(sc, nomUint64Type, depth) + " AS UINT64)", true
		}
	case decimalType.base():
		if g.r.IntN(2) == 0 {
			return "CAST(" + g.expr(sc, nomDecimalType, depth) + " AS " + t.base() + ")", true
		}
		return "CAST(" + g.expr(sc, int64Type, depth) + " AS " + t.base() + ")", true
	case sumType.base():
		switch g.r.IntN(3) {
		case 0:
			return e(g.one2(decimalType, sumType)) + g.one(" + ", " - ") + e(g.one2(decimalType, sumType)), true
		case 1:
			return e(decimalType) + " * " + g.one("2", "-1", "0"), true
		case 2:
			return "-" + e(sumType), true
		}
	case float64Type.base():
		switch g.r.IntN(6) {
		case 0:
			return e(t) + g.one(" + ", " - ", " * ") + e(t), true
		case 1:
			return e(t) + " / " + g.one("2e0", "-4e0", "0.5e0"), true
		case 2:
			return "-" + e(t), true
		case 3:
			return "abs" + e(t), true
		case 4:
			return "CAST(" + g.expr(sc, g.one2(int64Type, decimalType), depth) + " AS FLOAT64)", true
		case 5:
			return "CAST(" + g.expr(sc, nomFloat64Type, depth) + " AS FLOAT64)", true
		}
	case stringType.base():
		switch g.r.IntN(9) {
		case 0:
			return e(t) + " || " + e(t), true
		case 1:
			return g.one("lower", "upper", "trim") + e(g.one2(t, nomStringType)), true
		case 2:
			return e(recordType) + ".b", true
		case 3:
			return e(jsonType) + "->>'" + g.of(jsonKeys) + "'", true
		case 4:
			return "json_value(" + g.expr(sc, jsonType, depth) + ", " + g.of(jsonPaths) + ")", true
		case 5:
			return "CAST(" + g.expr(sc, g.one2(int64Type, dateType, uuidType, decimalType, float64Type, timeType, intervalType, boolType), depth) + " AS STRING)", true
		case 6:
			if g.r.IntN(3) == 0 {
				return e(stringsType) + "[1]", true
			}
		case 7:
			return "CAST(" + g.expr(sc, bytesType, depth) + " AS STRING)", true
		case 8:
			return "CAST(" + g.expr(sc, nomStringType, depth) + " AS STRING)", true
		}
	case bytesType.base():
		switch g.r.IntN(3) {
		case 0:
			return e(t) + " || " + e(t), true
		case 1:
			return "CAST(" + g.expr(sc, stringType, depth) + " AS BYTES)", true
		case 2:
			return "CAST(" + g.expr(sc, nomBytesType, depth) + " AS BYTES)", true
		}
	case timeType.base():
		switch g.r.IntN(6) {
		case 0:
			return e(t) + g.one(" + ", " - ") + e(intervalType), true
		case 1:
			g.mark("query_calendar_function")
			return "to_timestamp(" + g.expr(sc, g.one2(dateType, nomDateType), depth) + ", " + g.of(timeZones) + ")", true
		case 2:
			return "CAST(" + g.expr(sc, nomTimeType, depth) + " AS TIMESTAMP)", true
		case 3:
			g.mark("query_calendar_function")
			return "date_trunc(" + g.of(truncUnits) + ", " + g.expr(sc, t, depth) + ", " + g.of(timeZones) + ")", true
		case 4:
			g.mark("query_calendar_function")
			return "time_bucket(" + g.of(bucketWidths) + ", " + g.expr(sc, t, depth) + ")", true
		case 5:
			g.mark("query_calendar_function")
			return "parse_timestamp(" + g.of(localTimes) + ", " + g.of(timeZones) + ")", true
		}
	case dateType.base():
		switch g.r.IntN(5) {
		case 0:
			return e(t) + g.one(" + ", " - ") + g.one("INTERVAL '1 day'", "INTERVAL '2 days'", "INTERVAL '0 seconds'"), true
		case 1:
			g.mark("query_calendar_function")
			return "to_date(" + g.expr(sc, g.one2(timeType, nomTimeType), depth) + ", " + g.of(timeZones) + ")", true
		case 2:
			return "CAST(" + g.expr(sc, nomDateType, depth) + " AS DATE)", true
		case 3:
			g.mark("query_calendar_function")
			return "add_months(" + g.expr(sc, t, depth) + ", " + g.one("1", "-1", "13") + ")", true
		case 4:
			g.mark("query_calendar_function")
			return "date_trunc(" + g.of(dateTruncUnits) + ", " + g.expr(sc, t, depth) + ")", true
		}
	case intervalType.base():
		switch g.r.IntN(5) {
		case 4:
			return e(nomTimeType) + " - " + e(nomTimeType), true
		case 0:
			return e(timeType) + " - " + e(timeType), true
		case 1:
			return e(t) + g.one(" + ", " - ") + e(t), true
		case 2:
			return e(t) + " * " + g.one("2", "-1", "0"), true
		case 3:
			return "CAST(" + g.expr(sc, nomIntervalType, depth) + " AS INTERVAL)", true
		}
	case jsonType.base():
		switch g.r.IntN(3) {
		case 0:
			return e(t) + "->'" + g.of(jsonKeys) + "'", true
		case 1:
			return "json_query(" + g.expr(sc, t, depth) + ", " + g.of(jsonPaths) + ")", true
		case 2:
			return "CAST(" + g.expr(sc, g.one2(recordType, nomRecordType, mapType, int64sType, nomInt64sType), depth) + " AS JSON)", true
		}
	}
	return "", false
}

// one2 returns one of the types ts.
func (g *Gen) one2(ts ...*typ) *typ { return ts[g.r.IntN(len(ts))] }

// hasArrayType returns the type of an Array of has, has_any, or has_all:
// of scalars, or of Structs whose field b is NULL at times, so that = of
// two elements is UNKNOWN and the element does not match.
func (g *Gen) hasArrayType() *typ {
	a := g.one2(int64sType, stringsType, nomInt64sType, nomStringsType, recordsType)
	if a == recordsType {
		g.mark("has_struct_elem")
	}
	return a
}

// linkPred returns a cross-link predicate over a LINK path in sc, exercising
// equality, range, IS NULL, NOT, and NOT has of an Array over single-hop,
// multi-hop, and composite partial-NULL links.
func (g *Gen) linkPred(sc *scope, depth int) (string, bool) {
	byKind := map[linkPathKind][]ref{}
	var kinds []linkPathKind
	for _, c := range sc.cols {
		if c.isLink {
			if _, ok := byKind[c.linkKind]; !ok {
				kinds = append(kinds, c.linkKind)
			}
			byKind[c.linkKind] = append(byKind[c.linkKind], c)
		}
	}
	if len(kinds) == 0 {
		return "", false
	}
	// The multi-hop paths and the Arrays are few among the paths, so the
	// choice takes the kind of the path first, and a Nullable Array more
	// often than its share.
	linkRefs := byKind[pick(g, kinds)]
	var nullArrays []ref
	for _, c := range linkRefs {
		if c.t.kind == sqltypes.Array && c.t.null {
			nullArrays = append(nullArrays, c)
		}
	}
	if len(nullArrays) > 0 && g.r.IntN(4) == 0 {
		linkRefs = nullArrays
	}
	r := pick(g, linkRefs)
	g.hasLink = true
	baseT := *r.t
	baseT.null = false
	if g.inWhere {
		switch r.linkKind {
		case linkPathNone:
		case linkPathSingle:
			g.mark("cross_link_where_single")
		case linkPathComposite:
			g.mark("cross_link_where_composite")
		case linkPathMultiHop:
			g.mark("cross_link_where_multihop")
		}
	}
	if r.t.kind == sqltypes.Array && r.t.null && g.r.IntN(2) == 0 {
		// A Nullable link gives a NULL Array, and has of it is NULL, so
		// NOT has passes no row whose link has no target.
		if g.inWhere {
			g.mark("not_has_nullable_link_array")
		}
		return "NOT has(" + r.text + ", " + paren(g.value(r.t.elem)) + ")", true
	}
	switch g.r.IntN(4) {
	case 0:
		op := g.one(" IS NULL", " IS NOT NULL")
		if g.inWhere && op == " IS NULL" {
			g.mark("cross_link_where_is_null")
		}
		return r.text + op, true
	case 1:
		op := "="
		if baseT.ordered() {
			op = g.one("=", "!=", "<", "<=", ">", ">=")
		}
		return paren(r.text + " " + op + " " + paren(g.expr(sc, &baseT, depth))), true
	case 2:
		if g.inWhere {
			g.mark("cross_link_where_not")
		}
		return "NOT (" + r.text + " = " + paren(g.expr(sc, &baseT, depth)) + ")", true
	default:
		if depth > 0 {
			return paren(r.text+" = "+paren(g.expr(sc, &baseT, depth-1))) + g.one(" AND ", " OR ") + paren(g.pred(sc, depth-1)), true
		}
		return r.text + " = " + paren(g.value(&baseT)), true
	}
}

// pred returns a condition of sc: an expression of the type BOOL. depth is
// the depth of the operators that it can still nest.
func (g *Gen) pred(sc *scope, depth int) string {
	for {
		switch n := g.r.IntN(26); {
		case n < 2:
			if c, ok := g.keyCond(sc); ok {
				return c
			}
		case n < 4:
			if c, ok := g.linkPred(sc, depth); ok {
				return c
			}
		case n < 9:
			t := g.exprType(sc)
			op := g.one("=", "!=", "<>")
			if t.ordered() {
				op = g.one("=", "!=", "<", "<=", ">", ">=")
			}
			return paren(g.operand(sc, t, depth)) + " " + op + " " + paren(g.expr(sc, t, depth))
		case n < 10:
			return paren(g.operand(sc, g.exprType(sc), depth)) + g.one(" IS NULL", " IS NOT NULL")
		case n < 11:
			t := g.exprType(sc)
			return paren(g.operand(sc, t, depth)) + g.one(" IS DISTINCT FROM ", " IS NOT DISTINCT FROM ") + paren(g.expr(sc, t, depth))
		case n < 12:
			t := g.exprType(sc)
			if !t.ordered() {
				continue
			}
			return paren(g.operand(sc, t, depth)) + g.one(" BETWEEN ", " NOT BETWEEN ") + paren(g.expr(sc, t, depth)) + " AND " + paren(g.expr(sc, t, depth))
		case n < 13:
			t := g.exprType(sc)
			s := paren(g.operand(sc, t, depth)) + g.one(" IN (", " NOT IN (")
			for i := range 1 + g.r.IntN(3) {
				if i > 0 {
					s += ", "
				}
				s += paren(g.expr(sc, t, depth))
			}
			return s + ")"
		case n < 14:
			return paren(g.operand(sc, stringType, depth)) + g.one(" LIKE ", " NOT LIKE ") + g.of(likePatterns)
		case n < 16:
			if depth == 0 {
				continue
			}
			return paren(g.pred(sc, depth-1)) + g.one(" AND ", " OR ") + paren(g.pred(sc, depth-1))
		case n < 17:
			if depth == 0 {
				continue
			}
			return "NOT " + paren(g.pred(sc, depth-1))
		case n < 18:
			if sc.level >= maxLevel || g.noSub {
				continue
			}
			return g.one("", "NOT ") + "EXISTS (" + g.subquery(sc, shape{limit: true}) + ")"
		case n < 19:
			if sc.level >= maxLevel || g.noSub {
				continue
			}
			t := g.exprType(sc)
			return paren(g.operand(sc, t, depth)) + g.one(" IN (", " NOT IN (") + g.subquery(sc, shape{types: []*typ{t}, limit: true}) + ")"
		case n < 20:
			// Short-circuit guarded non_null(...) predicate.
			if c, ok := g.nullableColumn(sc, nil); ok {
				g.mark("guarded_non_null")
				baseT := *c.t
				baseT.null = false
				op := "="
				if baseT.ordered() {
					op = g.one("=", "!=", "<", "<=", ">", ">=")
				}
				rhs := paren(g.expr(sc, &baseT, depth))
				if g.r.IntN(2) == 0 {
					return "(" + c.text + " IS NOT NULL AND non_null(" + c.text + ") " + op + " " + rhs + ")"
				}
				return "(" + c.text + " IS NULL OR non_null(" + c.text + ") " + op + " " + rhs + ")"
			}
		case n < 21:
			// 2+-column scalar subquery predicate.
			st := g.one2(recordType, nomRecordType)
			if sub, ok := g.multiColScalarSubquery(sc, st); ok {
				if g.r.IntN(2) == 0 {
					return paren(sub) + g.one(" IS NULL", " IS NOT NULL")
				}
				return paren(sub) + ".a = " + paren(g.value(st.fields[0].t))
			}
		case n < 22:
			switch g.r.IntN(5) {
			case 0:
				a := g.hasArrayType()
				return "has(" + g.expr(sc, a, depth) + ", " + g.expr(sc, a.elem, depth) + ")"
			case 1:
				a := g.hasArrayType()
				return g.one("has_any(", "has_all(") + g.expr(sc, a, depth) + ", " + g.expr(sc, a, depth) + ")"
			case 2:
				return "json_exists(" + g.expr(sc, jsonType, depth) + ", " + g.of(jsonPaths) + ")"
			case 3:
				return "json_contains(" + g.expr(sc, jsonType, depth) + ", " + g.expr(sc, jsonType, depth) + ")"
			case 4:
				return paren(g.expr(sc, recordType, depth)) + ".a " + g.one("=", ">", "<=") + " " + strconv.Itoa(g.r.IntN(3))
			}
		case n < 24:
			if c, ok := g.column(sc, boolType); ok {
				return c
			}
		default:
			if depth == 0 {
				return g.literal(boolType)
			}
			if s, ok := g.general(sc, boolType, depth-1); ok {
				return s
			}
		}
	}
}
