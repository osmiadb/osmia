package harness

import (
	"errors"
	"math"
	"math/big"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The checks run GROUP BY, HAVING, and the aggregate functions with the
// functions of this file. A SELECT part is grouped when it has GROUP BY or
// HAVING, or when an item calls an aggregate function. The rows that WHERE
// passes go to groups by the values of GROUP BY, NULL with NULL, in the
// order of their first rows. Without GROUP BY, they form one group, which
// exists also when it has no row. HAVING and the items of a group read its
// keys where they write the expression of a key of GROUP BY, or the name of
// an item of the SELECT that is a key, and else the first row of the
// group, whose values of GROUP BY are those of each row of the group. The
// aggregate functions read every row of the group, or with FILTER the rows
// whose condition is TRUE. GROUP BY ... FILL adds a group without rows for
// each bucket that no row has (analytics_check.go).
//
// A key of GROUP BY that is a name alone, which names no column of FROM or
// of the levels around it, is the item of the SELECT with that name after
// AS: the key is the expression of the item.
//
// The load calls count, sum, and avg of INT64, min and max, and percentile
// of INT64 (timefuncs.go), of the rows of a group or of their values with
// DISTINCT, and approx_count_distinct and approx_percentile
// (analytics_check.go) of the rows of a group. The functions ignore NULL.

// aggregateFuncs holds the names of the aggregate functions.
var aggregateFuncs = map[string]bool{
	"count": true, "sum": true, "avg": true, "min": true, "max": true, "percentile": true,
	"approx_count_distinct": true, "approx_percentile": true,
}

// rowGroup is the rows of one group of a grouped query, each as the frame
// of its FROM items, and its keys of GROUP BY.
type rowGroup struct {
	rows []*frame
	keys []groupKey
}

// groupKey is a key of GROUP BY of a group: its expression, the name of the
// item of the SELECT that it is, or "", and its outcome for the group.
type groupKey struct {
	expr  syntax.Expr
	alias string
	o     outcome
}

// keyOf returns the outcome of the key of g that the expression e reads,
// and false when e reads no key, or g is nil.
func (g *rowGroup) keyOf(e syntax.Expr) (outcome, bool) {
	if g == nil {
		return outcome{}, false
	}
	for _, k := range g.keys {
		if sameSyntax(k.expr, e) {
			return k.o, true
		}
		if ref, ok := e.(*syntax.ColumnRef); ok && k.alias != "" && len(ref.Parts) == 1 && ref.Parts[0].Name == k.alias {
			return k.o, true
		}
	}
	return outcome{}, false
}

// isGrouped reports whether the SELECT part s is grouped.
func isGrouped(s *syntax.Select) (bool, error) {
	if len(s.GroupBy) > 0 || s.Having != nil {
		return true, nil
	}
	found := false
	for _, it := range s.Items {
		if err := walkExpr(it.Expr, func(x syntax.Expr) error {
			if c, ok := x.(*syntax.Call); ok && aggregateFuncs[strings.ToLower(c.Name.Name)] {
				found = true
			}
			return nil
		}); err != nil {
			return false, err
		}
	}
	return found, nil
}

// groupKeys returns the keys of GROUP BY of s, with the FROM items items in
// the frame base of their level: the expression of each, and the name of
// the item of the SELECT that it is.
func groupKeys(s *syntax.Select, items []fromItem, base *frame) []groupKey {
	keys := make([]groupKey, len(s.GroupBy))
	probe := &frame{outer: base}
	for _, it := range items {
		probe.items = append(probe.items, rowScope{t: it.data.t, name: it.name})
	}
	for i, e := range s.GroupBy {
		keys[i].expr = e
		ref, ok := e.(*syntax.ColumnRef)
		if !ok || len(ref.Parts) != 1 {
			continue
		}
		if _, _, _, _, err := probe.lookup(ref); !errors.Is(err, errNoColumn) {
			continue
		}
		for _, it := range s.Items {
			if it.Alias != nil && it.Alias.Name == ref.Parts[0].Name {
				keys[i] = groupKey{expr: it.Expr, alias: it.Alias.Name}
			}
		}
	}
	return keys
}

// groups adds to out the row of each group of the grouped SELECT part s with
// the FROM items items, in the frame base of its level, that HAVING passes.
// A SELECT with FILL that fails reads no row.
func (qr *queryRun) groups(s *syntax.Select, items []fromItem, base *frame, out *relation) error {
	keys := groupKeys(s, items, base)
	var starts []int64
	if s.Fill != nil {
		exprs := make([]syntax.Expr, len(keys))
		for i, k := range keys {
			exprs[i] = k.expr
		}
		var o outcome
		var err error
		if starts, o, err = fillStarts(qr.evaluator(base), s.Fill, exprs); err != nil {
			return err
		}
		out.fails |= o.fails
		if !o.ok {
			out.ok = false
			return nil
		}
	}
	var groups []*rowGroup
	index := map[string]*rowGroup{}
	if s.From != nil {
		err := qr.join(items, s.Where, base, out, func(f *frame) error {
			f = &frame{items: append([]rowScope(nil), f.items...), outer: f.outer, with: f.with}
			ev := qr.evaluator(f)
			key := make([]Value, len(keys))
			outcomes := make([]outcome, len(keys))
			for i, k := range keys {
				o, err := ev.eval(k.expr, types.Type{})
				if err != nil {
					return err
				}
				out.fails |= o.fails
				out.ok = out.ok && o.ok
				key[i], outcomes[i] = resultValue(o.v), o
			}
			text := distinctText(key)
			g := index[text]
			if g == nil {
				g = &rowGroup{keys: slices.Clone(keys)}
				for i := range g.keys {
					g.keys[i].o = outcomes[i]
				}
				index[text] = g
				groups = append(groups, g)
			}
			g.rows = append(g.rows, f)
			return nil
		})
		if err != nil {
			return err
		}
	}
	if len(s.GroupBy) == 0 && len(groups) == 0 {
		groups = []*rowGroup{{}}
	}
	if s.Fill != nil {
		groups = filledGroups(groups, starts, keys[0])
	}
	for _, g := range groups {
		first := base
		if len(g.rows) > 0 {
			first = g.rows[0]
		}
		ev := qr.evaluator(first)
		ev.group = g
		if s.Having != nil {
			o, err := ev.eval(s.Having, boolType)
			if err != nil {
				return err
			}
			out.fails |= o.fails
			out.ok = out.ok && o.ok
			if !o.isTrue() {
				continue
			}
		}
		if err := qr.project(s.Items, ev, out); err != nil {
			return err
		}
	}
	return nil
}

// filledGroups returns the groups of GROUP BY ... FILL: the group of each
// start of starts, in their order, with the rows of the group of groups
// whose key is that start, or with no row, and then the other groups of
// groups, in their order. key is the key of GROUP BY, and has the type of
// the key of the first group, or TIMESTAMP when no group has a row.
func filledGroups(groups []*rowGroup, starts []int64, key groupKey) []*rowGroup {
	t := types.Of(types.Timestamp)
	byStart := map[int64]*rowGroup{}
	for _, g := range groups {
		if v := g.keys[0].o.v; v.Timestamp != nil {
			byStart[timestampMicros(v)] = g
			t = g.keys[0].o.t
		}
	}
	out := make([]*rowGroup, 0, len(starts)+len(groups))
	used := map[*rowGroup]bool{}
	for _, at := range starts {
		g := byStart[at]
		if g == nil {
			k := key
			k.o = give(timestampOfMicros(at), t)
			g = &rowGroup{keys: []groupKey{k}}
		}
		used[g] = true
		out = append(out, g)
	}
	for _, g := range groups {
		if !used[g] {
			out = append(out, g)
		}
	}
	return out
}

// aggregate returns the outcome of the call e of an aggregate function over
// the rows of the group of ev. The argument is evaluated on each row of the
// group, so its errors are certain.
func (ev *evaluator) aggregate(e *syntax.Call) (outcome, error) {
	name := strings.ToLower(e.Name.Name)
	if ev.group == nil {
		return outcome{}, notRunForm("the aggregate function %s outside a grouped query", name)
	}
	if e.Star {
		if name != "count" || e.Distinct {
			return outcome{}, notRunForm("%s(*)", name)
		}
		return give(Int64Value(int64(len(ev.group.rows))), int64Type), nil
	}
	args := e.Args
	var p *big.Rat
	var quantile syntax.Expr
	if name == "approx_percentile" && len(args) == 2 {
		quantile, args = args[1], args[:1]
	}
	if name == "percentile" && len(args) == 2 {
		var err error
		if p, err = percentileArg(args[1]); err != nil {
			return outcome{}, err
		}
		args = args[:1]
	}
	if len(args) != 1 || name == "percentile" && p == nil {
		return outcome{}, notRunForm("the aggregate function %s with %d arguments", name, len(e.Args))
	}
	var t types.Type
	var vs []Value
	var fails failures
	failed := false
	seen := map[string]bool{}
	for _, f := range ev.group.rows {
		rev := *ev
		rev.frame, rev.group = f, nil
		o, err := rev.eval(args[0], types.Type{})
		if err != nil {
			return outcome{}, err
		}
		fails |= o.fails
		if t.Kind() == 0 {
			t = o.t
		}
		switch {
		case !o.ok:
			failed = true
		case o.v.isNull():
		case e.Distinct && seen[distinctText([]Value{o.v})]:
		default:
			seen[distinctText([]Value{o.v})] = true
			vs = append(vs, o.v)
		}
	}
	var out outcome
	switch name {
	case "approx_count_distinct", "approx_percentile":
		if e.Distinct {
			return outcome{}, notRunForm("%s with DISTINCT", name)
		}
		var err error
		if out, err = sketchOf(name, vs, quantile); err != nil {
			return outcome{}, err
		}
	case "count":
		out = give(Int64Value(int64(len(vs))), int64Type)
	case "percentile":
		if t.Kind() != types.Int64 && t.Kind() != 0 {
			return outcome{}, notRunForm("percentile of %s", t)
		}
		out = percentileOf(vs, p)
	case "min", "max":
		out = give(NullValue(), orNull(t))
		for _, v := range vs {
			if out.v.isNull() {
				out.v = v
				continue
			}
			c, err := compareValues(v, out.v)
			if err != nil {
				return outcome{}, err
			}
			if name == "min" && c < 0 || name == "max" && c > 0 {
				out.v = v
			}
		}
	default:
		if t.Kind() != types.Int64 && t.Kind() != 0 {
			return outcome{}, notRunForm("%s of %s", name, t)
		}
		sum := new(big.Int)
		for _, v := range vs {
			sum.Add(sum, big.NewInt(*v.Int64))
		}
		out = sumOrAvg(name, sum, len(vs))
	}
	out.fails |= fails
	if failed {
		out.ok = false
	}
	return out, nil
}

// sumOrAvg returns the outcome of sum or avg, which name names, of n values
// of INT64 whose sum is sum: NULL for no value, an INT64 sum, which fails
// out of the range of INT64, and an avg of DECIMAL(38, 9), rounded half
// away from 0.
func sumOrAvg(name string, sum *big.Int, n int) outcome {
	if name == "sum" {
		t := orNull(int64Type)
		switch {
		case n == 0:
			return give(NullValue(), t)
		case sum.Cmp(big.NewInt(math.MaxInt64)) > 0 || sum.Cmp(big.NewInt(math.MinInt64)) < 0:
			return fail(t, failRange)
		}
		return give(Int64Value(sum.Int64()), t)
	}
	t := orNull(decimalType(avgScale))
	if n == 0 {
		return give(NullValue(), t)
	}
	r := roundRat(new(big.Rat).SetFrac(sum, big.NewInt(int64(n))), avgScale, false)
	v, ok := decimalValue(r, avgScale)
	if !ok {
		return fail(t, failRange)
	}
	return give(v, t)
}

// avgScale is the scale of avg of an integer.
const avgScale = 9
