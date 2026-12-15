package harness

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
)

// exprGen makes expressions of the load at random, with the parameters
// that they take. Each kind of value has its forms in exprForms: the
// operators and the functions that give a value of the kind, with operands
// that exprGen makes in turn, down to a depth. The leaves are the columns of
// exTable, parameters, and literals, in the places where a literal takes the
// type of the other operand. A new function goes into the forms of the kind
// of its value.
type exprGen struct {
	r      *rand.Rand
	params []history.Value
	// cols says that the expressions can read the columns of exTable.
	cols bool
	// qualify, when it is not "", is the name by which a column reference
	// names the table now and then.
	qualify string
}

// gkind is a kind of the values of the expressions that exprGen makes.
type gkind int

const (
	gInt gkind = iota
	gUint
	gFloat
	gDec
	gBool
	gStr
	gBytes
	gTs
	gDate
	gIv
	gArr
	gJSON
	gkinds
)

// exprForm makes an expression of a kind from the generator, at the depth
// d. A form of DECIMAL also returns the number of the digits after the point
// of its type.
type exprForm func(g *exprGen, d int) (string, int)

// exprForms holds the forms of each kind. A form that reads columns is in
// colForms instead.
var exprForms, colForms [gkinds][]exprForm

// leafColumns holds the names of the columns and fields of exprColumns of
// each kind, sorted.
var leafColumns [gkinds][]string

// exprColumns holds the kind of each column of exTable that an expression
// can read, and the number of digits after the point of a DECIMAL.
var exprColumns = map[string][2]int{
	"i": {int(gInt)}, "k": {int(gInt)}, "u": {int(gUint)}, "f": {int(gFloat)}, "d": {int(gDec), 4}, "e": {int(gDec), 2},
	"s": {int(gStr)}, "y": {int(gBytes)}, "ts": {int(gTs)}, "dt": {int(gDate)}, "iv": {int(gIv)}, "a": {int(gArr)},
	"st.x": {int(gInt)}, "st.w": {int(gStr)}, "st.z.v": {int(gDec), 4}, "st.z.a": {int(gArr)}, "j": {int(gJSON)},
}

// plain returns a form without digits after the point.
func plain(f func(g *exprGen, d int) string) exprForm {
	return func(g *exprGen, d int) (string, int) { return f(g, d), 0 }
}

// binop returns a form of the operator op on two operands of the kind k.
func binop(k gkind, op string) exprForm {
	return plain(func(g *exprGen, d int) string { return "(" + g.expr(k, d-1) + " " + op + " " + g.expr(k, d-1) + ")" })
}

// litop returns a form of the operator op on an operand of the kind k and a
// literal that lit makes.
func litop(k gkind, op string, lit func(g *exprGen) string) exprForm {
	return plain(func(g *exprGen, d int) string { return "(" + g.expr(k, d-1) + " " + op + " " + lit(g) + ")" })
}

// call returns a form of the function name on operands of the kinds args.
func call(name string, args ...gkind) exprForm {
	return plain(func(g *exprGen, d int) string {
		parts := make([]string, len(args))
		for i, k := range args {
			parts[i] = g.expr(k, d-1)
		}
		return name + "(" + strings.Join(parts, ", ") + ")"
	})
}

// conditional returns the forms of CASE, COALESCE, and NULLIF of the kind k,
// with the literals that lit makes.
func conditional(k gkind, lit func(g *exprGen) string) []exprForm {
	return []exprForm{
		plain(func(g *exprGen, d int) string {
			return "CASE WHEN " + g.boolean(d-1) + " THEN " + g.expr(k, d-1) + " ELSE " + lit(g) + " END"
		}),
		plain(func(g *exprGen, d int) string {
			return "CASE WHEN " + g.boolean(d-1) + " THEN " + g.expr(k, d-1) + " WHEN " + g.boolean(d-1) + " THEN " + lit(g) + " END"
		}),
		plain(func(g *exprGen, d int) string {
			return "CASE " + g.expr(k, d-1) + " WHEN " + lit(g) + " THEN " + g.expr(k, d-1) + " ELSE " + g.expr(k, d-1) + " END"
		}),
		plain(func(g *exprGen, d int) string {
			return "COALESCE(" + g.expr(k, d-1) + ", " + g.expr(k, d-1) + ", " + lit(g) + ")"
		}),
		plain(func(g *exprGen, d int) string { return "NULLIF(" + g.expr(k, d-1) + ", " + lit(g) + ")" }),
	}
}

func init() {
	for name, c := range exprColumns {
		leafColumns[c[0]] = append(leafColumns[c[0]], name)
	}
	for k := range leafColumns {
		slices.Sort(leafColumns[k])
	}
	intLit := func(g *exprGen) string { return strconv.Itoa(g.r.IntN(11) - 5) }
	smallLit := func(g *exprGen) string { return strconv.Itoa(1 + g.r.IntN(5)) }
	uintLit := func(g *exprGen) string { return strconv.Itoa(g.r.IntN(11)) }
	floatLit := func(g *exprGen) string { return []string{"0.1", "1.5", "2", "-0.5", "1e300", "0"}[g.r.IntN(6)] }
	strLit := func(g *exprGen) string { return quote(exStrings[g.r.IntN(len(exStrings))]) }
	ivLit := func(g *exprGen) string {
		return "INTERVAL '" + []string{"1 day", "-2 days", "3 hours", "1.5 seconds", "-1 day -1 microsecond"}[g.r.IntN(5)] + "'"
	}
	exprForms[gInt] = append([]exprForm{
		binop(gInt, "+"), binop(gInt, "-"), binop(gInt, "*"), binop(gInt, "/"), binop(gInt, "%"),
		litop(gInt, "+", intLit), litop(gInt, "/", intLit), litop(gInt, "%", smallLit),
		plain(func(g *exprGen, d int) string { return "(" + smallLit(g) + " * " + g.expr(gInt, d-1) + ")" }),
		plain(func(g *exprGen, d int) string { return "-(" + g.expr(gInt, d-1) + ")" }),
		call("abs", gInt), call("length", gArr), call("char_length", gStr), call("byte_length", gStr), call("byte_length", gBytes),
		plain(func(g *exprGen, d int) string { return "(" + g.expr(gDate, d-1) + " - " + g.expr(gDate, d-1) + ")" }),
		plain(func(g *exprGen, d int) string { return g.expr(gArr, d-1) + "[" + g.expr(gInt, 0) + "]" }),
	}, conditional(gInt, intLit)...)
	// CASE without ELSE, NULLIF, and the fields of the Nullable Struct st
	// give a NULL Array. The model has no CASE <Array> WHEN, the form at 2.
	arrLit := func(g *exprGen) string { return []string{"ARRAY[1, 2]", "ARRAY[-1]", "ARRAY[0, 0, 3]"}[g.r.IntN(3)] }
	exprForms[gArr] = slices.Delete(conditional(gArr, arrLit), 2, 3)
	exprForms[gUint] = append([]exprForm{
		binop(gUint, "+"), binop(gUint, "*"), binop(gUint, "/"), binop(gUint, "%"),
		litop(gUint, "-", uintLit), litop(gUint, "+", uintLit), call("abs", gUint),
	}, conditional(gUint, uintLit)...)
	exprForms[gFloat] = append([]exprForm{
		binop(gFloat, "+"), binop(gFloat, "-"), binop(gFloat, "*"), binop(gFloat, "/"),
		litop(gFloat, "*", floatLit), litop(gFloat, "+", floatLit),
		plain(func(g *exprGen, d int) string { return "-(" + g.expr(gFloat, d-1) + ")" }), call("abs", gFloat),
	}, conditional(gFloat, floatLit)...)
	exprForms[gDec] = []exprForm{
		decOp("+"), decOp("-"), decOp("*"), decOp("/"),
		func(g *exprGen, d int) (string, int) {
			x, s := g.dec(d - 1)
			lit := []string{"1.5", "0.001", "100", "-2.25"}[g.r.IntN(4)]
			return "(" + x + " * " + lit + ")", min(s+sqlmodel.ScaleOf(lit), sqlmodel.MaxDecimalDigits)
		},
		func(g *exprGen, d int) (string, int) {
			x, s := g.dec(d - 1)
			return "-(" + x + ")", s
		},
		func(g *exprGen, d int) (string, int) {
			x, s := g.dec(d - 1)
			return "abs(" + x + ")", s
		},
		func(g *exprGen, d int) (string, int) {
			x, _ := g.dec(d - 1)
			s := []int{0, 2, 4, 9}[g.r.IntN(4)]
			return []string{"round", "round_half_even"}[g.r.IntN(2)] + "(" + x + ", " + strconv.Itoa(s) + ")", s
		},
		func(g *exprGen, d int) (string, int) {
			s := []int{2, 4}[g.r.IntN(2)]
			lit := []string{"0", "1.5", "-0.25"}[g.r.IntN(3)]
			return "CASE WHEN " + g.boolean(d-1) + " THEN " + g.decOf(s, d-1) + " ELSE " + lit + " END", s
		},
		func(g *exprGen, d int) (string, int) {
			s := []int{2, 4}[g.r.IntN(2)]
			return "COALESCE(" + g.decOf(s, d-1) + ", " + g.decOf(s, d-1) + ", 0)", s
		},
	}
	exprForms[gBool] = []exprForm{
		plain(func(g *exprGen, d int) string { return g.comparison(d) }),
		plain(func(g *exprGen, d int) string { return g.comparison(d) }),
		plain(func(g *exprGen, d int) string {
			k := []gkind{gInt, gUint, gFloat, gStr, gTs, gDate, gIv}[g.r.IntN(7)]
			not := []string{"", "NOT "}[g.r.IntN(2)]
			return "(" + g.leaf(k) + " " + not + "BETWEEN " + g.param(k) + " AND " + g.param(k) + ")"
		}),
		plain(func(g *exprGen, d int) string {
			k := []gkind{gInt, gStr, gDate}[g.r.IntN(3)]
			not := []string{"", "NOT "}[g.r.IntN(2)]
			return "(" + g.leaf(k) + " " + not + "IN (" + g.param(k) + ", " + g.param(k) + ", " + g.param(k) + "))"
		}),
		plain(func(g *exprGen, d int) string {
			pattern := []string{"a%", "%b", "_", "a_b", "%\\%%", "a\\_b", "%", "日%", "a\\b"}[g.r.IntN(9)]
			escape := ""
			if strings.Contains(pattern, `\`) && g.r.IntN(4) > 0 {
				escape = ` ESCAPE '\'`
			}
			not := []string{"", "NOT "}[g.r.IntN(2)]
			return "(" + g.expr(gStr, d-1) + " " + not + "LIKE " + quote(pattern) + escape + ")"
		}),
		plain(func(g *exprGen, d int) string {
			return "(" + g.expr(gkind(g.r.IntN(int(gArr))), d-1) + " IS " + []string{"", "NOT "}[g.r.IntN(2)] + "NULL)"
		}),
		plain(func(g *exprGen, d int) string {
			k := []gkind{gInt, gStr, gDec, gTs}[g.r.IntN(4)]
			return "(" + g.expr(k, d-1) + " IS " + []string{"", "NOT "}[g.r.IntN(2)] + "DISTINCT FROM " + g.expr(k, d-1) + ")"
		}),
		plain(func(g *exprGen, d int) string { return "has(" + g.expr(gArr, d-1) + ", " + g.expr(gInt, d-1) + ")" }),
		plain(func(g *exprGen, d int) string {
			return []string{"has_any", "has_all"}[g.r.IntN(2)] + "(" + g.expr(gArr, d-1) + ", ARRAY[" + smallLit(g) + ", " + intLit(g) + "])"
		}),
		plain(func(g *exprGen, d int) string { return "NOT " + g.expr(gBool, d-1) }),
		plain(func(g *exprGen, d int) string { return "(" + g.boolean(d-1) + " AND " + g.boolean(d-1) + ")" }),
		plain(func(g *exprGen, d int) string { return "(" + g.boolean(d-1) + " OR " + g.boolean(d-1) + ")" }),
	}
	position := func(g *exprGen) string { return strconv.Itoa(g.r.IntN(6) - 1) }
	exprForms[gStr] = append([]exprForm{
		binop(gStr, "||"), litop(gStr, "||", strLit),
		call("lower", gStr), call("upper", gStr), call("trim", gStr),
		plain(func(g *exprGen, d int) string { return "trim(" + g.expr(gStr, d-1) + ", " + strLit(g) + ")" }),
		plain(func(g *exprGen, d int) string { return "substring(" + g.expr(gStr, d-1) + ", " + position(g) + ")" }),
		plain(func(g *exprGen, d int) string {
			return "substring(" + g.expr(gStr, d-1) + ", " + g.expr(gInt, 0) + ", " + position(g) + ")"
		}),
	}, conditional(gStr, strLit)...)
	exprForms[gBytes] = []exprForm{
		binop(gBytes, "||"), litop(gBytes, "||", func(g *exprGen) string { return "X'00ff'" }),
	}
	// The calendar functions take a time zone and a unit as literals.
	zoneLit := func(g *exprGen) string { return quote(exZones[g.r.IntN(len(exZones))]) }
	unitLit := func(units ...string) func(g *exprGen) string {
		return func(g *exprGen) string { return quote(units[g.r.IntN(len(units))]) }
	}
	truncUnit := unitLit("year", "quarter", "month", "week", "day", "hour", "minute", "second")
	dateTruncUnit := unitLit("year", "quarter", "month", "week")
	partUnit := unitLit("year", "quarter", "month", "day", "hour", "minute", "second", "dow")
	datePartUnit := unitLit("year", "quarter", "month", "day", "dow")
	exprForms[gInt] = append(exprForms[gInt],
		plain(func(g *exprGen, d int) string {
			return "date_part(" + partUnit(g) + ", " + g.expr(gTs, d-1) + ", " + zoneLit(g) + ")"
		}),
		plain(func(g *exprGen, d int) string {
			return "date_part(" + datePartUnit(g) + ", " + g.expr(gDate, d-1) + ")"
		}),
	)
	exprForms[gTs] = []exprForm{
		plain(func(g *exprGen, d int) string { return "(" + g.expr(gTs, d-1) + " + " + g.expr(gIv, d-1) + ")" }),
		plain(func(g *exprGen, d int) string { return "(" + g.expr(gTs, d-1) + " - " + g.expr(gIv, d-1) + ")" }),
		litop(gTs, "+", ivLit), litop(gTs, "-", ivLit),
		plain(func(g *exprGen, d int) string {
			return "date_trunc(" + truncUnit(g) + ", " + g.expr(gTs, d-1) + ", " + zoneLit(g) + ")"
		}),
		plain(func(g *exprGen, d int) string { return "to_timestamp(" + g.expr(gDate, d-1) + ", " + zoneLit(g) + ")" }),
		call("time_bucket", gIv, gTs),
		plain(func(g *exprGen, d int) string {
			text := quote(exLocalTimes[g.r.IntN(len(exLocalTimes))])
			if g.r.IntN(4) == 0 {
				text = g.expr(gStr, d-1)
			}
			return "parse_timestamp(" + text + ", " + zoneLit(g) + ")"
		}),
	}
	// A DATE moves by whole days, and fails with a part of a day.
	dayLit := func(g *exprGen) string {
		if g.r.IntN(8) == 0 {
			return ivLit(g)
		}
		return "INTERVAL '" + strconv.Itoa(g.r.IntN(41)-20) + " days'"
	}
	exprForms[gDate] = []exprForm{
		plain(func(g *exprGen, d int) string { return "(" + g.expr(gDate, d-1) + " + " + g.expr(gIv, d-1) + ")" }),
		litop(gDate, "-", dayLit), litop(gDate, "+", dayLit), litop(gDate, "-", dayLit), litop(gDate, "+", dayLit),
		plain(func(g *exprGen, d int) string { return "to_date(" + g.expr(gTs, d-1) + ", " + zoneLit(g) + ")" }),
		plain(func(g *exprGen, d int) string {
			return "date_trunc(" + dateTruncUnit(g) + ", " + g.expr(gDate, d-1) + ")"
		}),
		call("add_months", gDate, gInt),
	}
	exprForms[gIv] = []exprForm{
		binop(gIv, "+"), binop(gIv, "-"), litop(gIv, "*", intLit),
		plain(func(g *exprGen, d int) string { return "(" + g.expr(gIv, d-1) + " / " + g.expr(gInt, d-1) + ")" }),
		plain(func(g *exprGen, d int) string { return "(" + g.expr(gTs, d-1) + " - " + g.expr(gTs, d-1) + ")" }),
	}
	path := func(g *exprGen) string {
		return quote([]string{"$", "$.a", "$.b.c[2].d", "$.b.c[0]", "$[0]", "$[4]", "$.a.b", `$."a.b"`, "$.n", "$.s", "$.a[1].sku", "$[*]", "$.", "a"}[g.r.IntN(14)])
	}
	key := func(g *exprGen) string {
		return quote([]string{"a", "b", "n", "s", "a.b", "日本", "zz"}[g.r.IntN(7)])
	}
	member := func(g *exprGen, d int) string {
		return g.expr([]gkind{gInt, gStr, gBool, gJSON}[g.r.IntN(4)], d)
	}
	exprForms[gJSON] = []exprForm{
		plain(func(g *exprGen, d int) string { return "(" + g.expr(gJSON, d-1) + " -> " + key(g) + ")" }),
		plain(func(g *exprGen, d int) string { return "json_query(" + g.expr(gJSON, d-1) + ", " + path(g) + ")" }),
		plain(func(g *exprGen, d int) string {
			return "json_set(" + g.expr(gJSON, d-1) + ", " + path(g) + ", " + member(g, d-1) + ")"
		}),
		plain(func(g *exprGen, d int) string { return "json_remove(" + g.expr(gJSON, d-1) + ", " + path(g) + ")" }),
		plain(func(g *exprGen, d int) string {
			return "json_object(" + key(g) + ", " + member(g, d-1) + ", " + key(g) + ", " + member(g, d-1) + ")"
		}),
		plain(func(g *exprGen, d int) string { return "json_array(" + member(g, d-1) + ", " + member(g, d-1) + ")" }),
	}
	exprForms[gStr] = append(exprForms[gStr],
		plain(func(g *exprGen, d int) string { return "(" + g.expr(gJSON, d-1) + " ->> " + key(g) + ")" }),
		plain(func(g *exprGen, d int) string { return "json_value(" + g.expr(gJSON, d-1) + ", " + path(g) + ")" }),
	)
	exprForms[gBool] = append(exprForms[gBool],
		plain(func(g *exprGen, d int) string { return "json_exists(" + g.expr(gJSON, d-1) + ", " + path(g) + ")" }),
		plain(func(g *exprGen, d int) string {
			cand := quote([]string{`{"a":1}`, `[1]`, `{"a":[{"sku":"x"}]}`, `{}`, `[]`, `1.0`, `"x"`}[g.r.IntN(7)])
			return "json_contains(" + g.expr(gJSON, d-1) + ", " + cand + ")"
		}),
	)
	colForms[gInt] = []exprForm{
		// The rows at the keys 0 and 3 divide by 0.
		plain(func(g *exprGen, d int) string { return "(" + g.expr(gInt, d-1) + " / (" + g.col("k") + " % 3))" }),
		plain(func(g *exprGen, d int) string { return g.col("m") + "['" + exMapKeys[g.r.IntN(len(exMapKeys))] + "']" }),
		plain(func(g *exprGen, d int) string { return "(" + g.col("st") + ").z.a[" + smallLit(g) + "]" }),
	}
}

// decOp returns a form of the operator op on two DECIMALs, with the digits
// after the point of the type of its result.
func decOp(op string) exprForm {
	return func(g *exprGen, d int) (string, int) {
		x, s1 := g.dec(d - 1)
		y, s2 := g.dec(d - 1)
		s := max(s1, s2)
		switch op {
		case "*":
			s = min(s1+s2, sqlmodel.MaxDecimalDigits)
		case "/":
			s = max(s1, s2, 9)
		}
		return "(" + x + " " + op + " " + y + ")", s
	}
}

// quote returns the string literal of s.
func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// expr returns an expression of the kind k at the depth d: a leaf at the
// depth 0, and otherwise a leaf or a form.
func (g *exprGen) expr(k gkind, d int) string {
	text, _ := g.typed(k, d)
	return text
}

// typed returns an expression of the kind k at the depth d, and the digits
// after the point of a DECIMAL.
func (g *exprGen) typed(k gkind, d int) (string, int) {
	forms := exprForms[k]
	if g.cols {
		forms = append(forms[:len(forms):len(forms)], colForms[k]...)
	}
	if d <= 0 || len(forms) == 0 || g.r.IntN(3) == 0 {
		return g.leafTyped(k)
	}
	return forms[g.r.IntN(len(forms))](g, d)
}

// dec returns a DECIMAL at the depth d, and its digits after the point.
func (g *exprGen) dec(d int) (string, int) { return g.typed(gDec, d) }

// decOf returns a DECIMAL with s digits after the point at the depth d.
func (g *exprGen) decOf(s, d int) string {
	x, xs := g.dec(d)
	if xs != s {
		return "round(" + x + ", " + strconv.Itoa(s) + ")"
	}
	return x
}

// boolean returns a condition at the depth d.
func (g *exprGen) boolean(d int) string { return g.expr(gBool, max(d, 1)) }

// any returns an expression of any kind at the depth d.
func (g *exprGen) any(d int) string {
	if g.cols && g.r.IntN(8) == 0 {
		return g.col([]string{"a", "m", "st", "st.z"}[g.r.IntN(4)])
	}
	return g.expr(gkind(g.r.IntN(int(gkinds))), d)
}

// comparison returns a comparison of two expressions of one kind with an
// order, or of an expression and a literal that takes its type.
func (g *exprGen) comparison(d int) string {
	op := []string{"=", "!=", "<", "<=", ">", ">="}[g.r.IntN(6)]
	k := []gkind{gInt, gUint, gFloat, gDec, gStr, gBytes, gTs, gDate, gIv}[g.r.IntN(9)]
	left, right := g.expr(k, d-1), ""
	if g.r.IntN(3) == 0 {
		switch k {
		case gInt:
			right = "100"
		case gUint:
			right = "7"
		case gFloat:
			right = "0.5"
		case gDec:
			right = "1.234"
		case gStr:
			right = "'ab'"
		case gTs:
			right = "'2026-06-01T00:00:00Z'"
		case gDate:
			right = "'2026-06-01'"
		case gIv:
			right = "'1 day'"
		case gBool, gBytes, gArr, gJSON, gkinds:
		}
	}
	if right == "" {
		right = g.expr(k, d-1)
	}
	return "(" + left + " " + op + " " + right + ")"
}

// col returns a reference to the column, or to the field, name of exTable,
// which names the table now and then.
func (g *exprGen) col(name string) string {
	if g.qualify != "" && g.r.IntN(3) == 0 {
		return g.qualify + "." + name
	}
	return name
}

// leafTyped returns a leaf of the kind k: a column or a parameter, and its
// digits after the point.
func (g *exprGen) leafTyped(k gkind) (string, int) {
	if names := leafColumns[k]; g.cols && len(names) > 0 && g.r.IntN(3) > 0 {
		name := names[g.r.IntN(len(names))]
		return g.col(name), exprColumns[name][1]
	}
	switch k {
	case gDec:
		// A literal leaf would meet another literal, which keeps the type
		// of its form, so a DECIMAL leaf rounds one.
		lit := []string{"1.5", "0.0001", "100", "-12.25", "99999999.9999"}[g.r.IntN(5)]
		s := []int{2, 4}[g.r.IntN(2)]
		return "round(" + lit + ", " + strconv.Itoa(s) + ")", s
	case gArr:
		return "ARRAY[" + strconv.Itoa(g.r.IntN(5)-2) + ", " + strconv.Itoa(g.r.IntN(5)-2) + "]", 0
	case gBool:
		return g.param(gBool), 0
	case gInt, gUint, gFloat, gStr, gBytes, gTs, gDate, gIv, gJSON, gkinds:
	}
	return g.param(k), 0
}

// leaf returns a leaf of the kind k.
func (g *exprGen) leaf(k gkind) string {
	text, _ := g.leafTyped(k)
	return text
}

// paramColumns holds the column of exTable whose values the parameters of
// each kind take.
var paramColumns = map[gkind]string{
	gInt: "i", gUint: "u", gFloat: "f", gStr: "s", gBytes: "y", gTs: "ts", gDate: "dt", gIv: "iv", gJSON: "j",
}

// paramSQLTypes maps each generated parameter kind to its explicit SQL type
// for CAST(? AS <type>), so random expressions remain statically typed.
var paramSQLTypes = map[gkind]string{
	gBool:  "BOOL",
	gInt:   "INT64",
	gUint:  "UINT64",
	gFloat: "FLOAT64",
	gStr:   "STRING",
	gBytes: "BYTES",
	gTs:    "TIMESTAMP",
	gDate:  "DATE",
	gIv:    "INTERVAL",
	gJSON:  "JSON",
}

// param returns a parameter of the kind k, which is not NULL, and adds its
// value to the parameters.
func (g *exprGen) param(k gkind) string {
	var v history.Value
	switch {
	case k == gBool:
		v = history.BoolValue(g.r.IntN(2) == 0)
	case k == gInt && g.r.IntN(2) == 0:
		v = history.Int64Value(int64(g.r.IntN(9) - 4))
	default:
		col, ok := paramColumns[k]
		if !ok {
			panic(fmt.Sprintf("harness: no parameter of the kind %d", k))
		}
		ev := exValues{r: g.r}
		for v = ev.of(col); v.IsNull(); v = ev.of(col) {
		}
	}
	g.params = append(g.params, v)
	return "CAST(" + check.Mark(len(g.params)-1) + " AS " + paramSQLTypes[k] + ")"
}

// column returns an expression for the column c of exTable in an INSERT or
// an UPDATE: an expression of its kind, or a parameter for a column of a
// Map or a Struct.
func (g *exprGen) column(c string, d int) string {
	switch c {
	case "m", "st":
		if g.cols && g.r.IntN(2) == 0 {
			return c
		}
		ev := exValues{r: g.r}
		v := ev.of(c)
		g.params = append(g.params, v)
		return check.Mark(len(g.params) - 1)
	case "d":
		if g.r.IntN(4) == 0 {
			return g.expr(gDec, d)
		}
		return g.decOf(4, d)
	case "e":
		return g.decOf(2, d)
	}
	return g.expr(gkind(exprColumns[c][0]), d)
}

// exZones are the time zones that the expression load sends to the
// calendar functions: UTC, a zone without daylight saving time, a zone with
// it, and a zone with an offset of 45 minutes. The others had an offset
// with seconds before their first change.
var exZones = []string{"UTC", "Asia/Tokyo", "America/New_York", "Asia/Kathmandu"}

// exLocalTimes are the texts that the expression load sends to
// parse_timestamp: each form of a date, a time, and an offset, the ends of
// the range of TIMESTAMP, local times that America/New_York skips or reads
// twice, and texts of no form or of no day of the calendar.
var exLocalTimes = []string{
	"2026-01-15", "2026/1/5", " 2026-01-15 09:00 ", "2026-01-15t09:00:05", "2026-01-15T9:00:05.1234567",
	"2026-01-15 09:00 Z", "2026-01-15T09:00:00+09:00", "2026-01-15 09:00 -0530", "2026-01-15 09:00+05",
	"0001-01-01", "0001-01-01T00:00:00Z", "9999-12-31 23:59:59.999999", "9999-12-31T23:59:59.999999-01",
	"2026-03-08 02:30", "2026-11-01 01:30", "2026-03-08", "2026-11-01",
	"2026-02-30", "2026-01-15 24:00", "2026-01-15 23:59:60", "01/15/2026", "26-01-15", "2026-01-15 09:00 PST",
	"2026-01/15", "2026-01-15Z", "2026-01-15 09:00 +09:00:00",
}
