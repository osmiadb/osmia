package harness

import (
	"math"
	"math/big"
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The checks run GROUP BY, HAVING, and the aggregate functions with the
// functions of this file. A SELECT part is grouped when it has GROUP BY or
// HAVING, or when an item calls an aggregate function. The rows that WHERE
// passes go to groups by the values of GROUP BY, NULL with NULL, in the
// order of their first rows. Without GROUP BY, they form one group, which
// exists also when it has no row. HAVING and the items of a group read the
// first row of the group, whose values of GROUP BY are those of each row of
// the group, and the aggregate functions read every row of the group.
//
// The load calls count, sum, and avg of INT64, min and max, and percentile
// of INT64 (timefuncs.go), of the rows of a group or of their values with
// DISTINCT. The functions ignore NULL.

// aggregateFuncs holds the names of the aggregate functions.
var aggregateFuncs = map[string]bool{"count": true, "sum": true, "avg": true, "min": true, "max": true, "percentile": true}

// rowGroup is the rows of one group of a grouped query, each as the frame
// of its FROM items.
type rowGroup struct {
	rows []*frame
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

// groups adds to out the row of each group of the grouped SELECT part s with
// the FROM items items, in the frame base of its level, that HAVING passes.
func (qr *queryRun) groups(s *syntax.Select, items []fromItem, base *frame, out *relation) error {
	var groups []*rowGroup
	index := map[string]*rowGroup{}
	if s.From != nil {
		err := qr.join(items, s.Where, base, out, func(f *frame) error {
			f = &frame{items: append([]rowScope(nil), f.items...), outer: f.outer, with: f.with}
			ev := qr.evaluator(f)
			key := make([]Value, len(s.GroupBy))
			for i, e := range s.GroupBy {
				o, err := ev.eval(e, types.Type{})
				if err != nil {
					return err
				}
				out.fails |= o.fails
				out.ok = out.ok && o.ok
				key[i] = resultValue(o.v)
			}
			text := distinctText(key)
			g := index[text]
			if g == nil {
				g = &rowGroup{}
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
