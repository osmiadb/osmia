package sqlmodel

import (
	"math"
	"math/big"
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The model runs GROUP BY, HAVING, and the aggregate functions with the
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
// each bucket that no row has (analytics.go).
//
// A key of GROUP BY that is a name alone, which names no column of FROM or
// of the levels around it, is the item of the SELECT with that name after
// AS: the key is the expression of the item.
//
// The load calls count, sum, and avg of INT64, min and max, and percentile
// of INT64 (time.go), of the rows of a group or of their values with
// DISTINCT, and approx_count_distinct and approx_percentile
// (analytics.go) of the rows of a group. The functions ignore NULL.

// aggregateFuncs holds the names of the aggregate functions.
var aggregateFuncs = map[string]bool{
	"count": true, "sum": true, "avg": true, "min": true, "max": true, "percentile": true,
	"approx_count_distinct": true, "approx_percentile": true,
}

// rowGroup is the rows of one group of a grouped query, each as the frame
// of its FROM items, and the outcomes of its keys of GROUP BY.
type rowGroup struct {
	rows []*frame
	keys []outcome
}

// groups adds to out the row of each group of the grouped SELECT part s,
// whose binding is sb and whose FROM item has the rows it, or is nil, in the
// frame base of its level, that HAVING passes. A SELECT with FILL that fails
// reads no row.
func (qr *queryRun) groups(s *syntax.Select, sb *selectBind, it *tableData, base *frame, out *relation) error {
	keys := sb.keys
	var starts []int64
	if s.Fill != nil {
		var o outcome
		var err error
		if starts, o, err = fillStarts(qr.evaluator(base), s.Fill, keys); err != nil {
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
	if it != nil {
		err := qr.join(it, s.Where, base, out, func(f *frame) error {
			f = &frame{items: append([]rowScope(nil), f.items...), outer: f.outer, with: f.with}
			ev := qr.evaluator(f)
			key := make([]Value, len(keys))
			outcomes := make([]outcome, len(keys))
			for i, k := range keys {
				o, err := ev.eval(k, types.Type{})
				if err != nil {
					return err
				}
				out.fails |= o.fails
				out.ok = out.ok && o.ok
				key[i], outcomes[i] = ResultValue(o.v), o
			}
			text := distinctText(key)
			g := index[text]
			if g == nil {
				g = &rowGroup{keys: outcomes}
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
		groups = filledGroups(groups, starts)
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
		if err := qr.project(s, sb, ev, out); err != nil {
			return err
		}
	}
	return nil
}

// filledGroups returns the groups of GROUP BY ... FILL: the group of each
// start of starts, in their order, with the rows of the group of groups
// whose key is that start, or with no row, and then the other groups of
// groups, in their order. The key of a group with no row has the type of
// the key of the first group, or TIMESTAMP when no group has a row.
func filledGroups(groups []*rowGroup, starts []int64) []*rowGroup {
	t := types.Of(types.Timestamp)
	byStart := map[int64]*rowGroup{}
	for _, g := range groups {
		if v := g.keys[0].v; v.Timestamp != nil {
			byStart[timestampMicros(v)] = g
			t = g.keys[0].t
		}
	}
	out := make([]*rowGroup, 0, len(starts)+len(groups))
	used := map[*rowGroup]bool{}
	for _, at := range starts {
		g := byStart[at]
		if g == nil {
			g = &rowGroup{keys: []outcome{give(timestampOfMicros(at), t)}}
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
		return outcome{}, NotRunForm("the aggregate function %s outside a grouped query", name)
	}
	if e.Star {
		if name != "count" || e.Distinct {
			return outcome{}, NotRunForm("%s(*)", name)
		}
		return give(history.Int64Value(int64(len(ev.group.rows))), int64Type), nil
	}
	args := e.Args
	var p *big.Rat
	var quantile syntax.Expr
	if name == "approx_percentile" && len(args) == 2 {
		quantile, args = args[1], args[:1]
	}
	if name == "percentile" && len(args) == 2 {
		var err error
		if p, err = percentileArg(args[1], !ev.typing); err != nil {
			return outcome{}, err
		}
		args = args[:1]
	}
	if len(args) != 1 || name == "percentile" && p == nil {
		return outcome{}, NotRunForm("the aggregate function %s with %d arguments", name, len(e.Args))
	}
	if ev.typing && (name == "percentile" || name == "approx_percentile") {
		if e.Distinct && name == "approx_percentile" {
			return outcome{}, NotRunForm("%s with DISTINCT", name)
		}
		return give(history.NullValue(), orNull(float64Type)), nil
	}
	var t types.Type
	var vs []Value
	var fails Failures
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
		case o.v.IsNull():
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
			return outcome{}, NotRunForm("%s with DISTINCT", name)
		}
		var err error
		if out, err = sketchOf(name, vs, quantile); err != nil {
			return outcome{}, err
		}
	case "count":
		out = give(history.Int64Value(int64(len(vs))), int64Type)
	case "percentile":
		if t.Kind() != types.Int64 && t.Kind() != 0 {
			return outcome{}, NotRunForm("percentile of %s", t)
		}
		out = percentileOf(vs, p)
	case "min", "max":
		out = give(history.NullValue(), orNull(t))
		for _, v := range vs {
			if out.v.IsNull() {
				out.v = v
				continue
			}
			c, err := CompareValues(v, out.v)
			if err != nil {
				return outcome{}, err
			}
			if name == "min" && c < 0 || name == "max" && c > 0 {
				out.v = v
			}
		}
	default:
		if t.Kind() != types.Int64 && t.Kind() != 0 {
			return outcome{}, NotRunForm("%s of %s", name, t)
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
			return give(history.NullValue(), t)
		case sum.Cmp(big.NewInt(math.MaxInt64)) > 0 || sum.Cmp(big.NewInt(math.MinInt64)) < 0:
			return fail(t, FailRange)
		}
		return give(history.Int64Value(sum.Int64()), t)
	}
	t := orNull(decimalType(avgScale))
	if n == 0 {
		return give(history.NullValue(), t)
	}
	r := roundRat(new(big.Rat).SetFrac(sum, big.NewInt(int64(n))), avgScale, false)
	v, ok := decimalValue(r, avgScale)
	if !ok {
		return fail(t, FailRange)
	}
	return give(v, t)
}

// avgScale is the scale of avg of an integer.
const avgScale = 9
