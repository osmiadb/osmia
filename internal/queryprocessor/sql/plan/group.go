package plan

import (
	"slices"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// Aggregate is the planned representation of a bind.Aggregate carrying only
// EvalExpr handles and the aggregate accumulator factory.
type Aggregate struct {
	bind.AggregateOp
	Arg    opt.Val[bind.EvalExpr]
	Filter opt.Val[bind.EvalExpr]
}

// aggregateOf converts a bound Aggregate into a planned Aggregate.
func aggregateOf(a *bind.Aggregate) *Aggregate {
	return &Aggregate{
		AggregateOp: a.AggregateOp,
		Arg:         a.Arg.AsOptEval(),
		Filter:      a.Filter.AsOptEval(),
	}
}

// aggregatesOf converts bound Aggregates into planned Aggregates.
func aggregatesOf(aggs []*bind.Aggregate) []*Aggregate {
	if aggs == nil {
		return nil
	}
	out := make([]*Aggregate, len(aggs))
	for i, a := range aggs {
		out[i] = aggregateOf(a)
	}
	return out
}

// Group gives one row for each group of the rows of Input: the rows whose
// values of Keys are equal, by the equality of GROUP BY. A Group with no
// keys has one group of every row, which it gives also when Input gives no
// row. A row of Group holds the value of each key for the rows of the group,
// and then the value of each aggregate over them. Keys and the arguments
// of Aggregates read the rows of Input. A Group with Fill also gives a row
// for each bucket of Fill that no row of Input has: the start of the
// bucket, and the value of each aggregate over no row.
type Group struct {
	Input            Node
	Keys             []bind.EvalExpr
	Aggregates       []*Aggregate
	Fill             opt.Val[bind.Fill]
	InputFoldedPlain bool
}

// Inputs returns the input of the node.
func (n *Group) Inputs() []Node { return []Node{n.Input} }

// Width returns the number of the keys and the aggregates.
func (n *Group) Width() int { return len(n.Keys) + len(n.Aggregates) }

// foldedPlainExpr reports whether x runs no subquery and is not Volatile, and
// reads targets of links only through the tenant column of the table of s, in
// a scan of one tenant.
func foldedPlainExpr(s *Scan, x *bind.Expr) bool {
	if x == nil || (!x.Queries && !x.Volatile) {
		return true
	}
	if x.Volatile {
		return false
	}
	if !s.Table.EveryTenant() && !fixedExprs(s.at, x) && tenantConstant(x, &s.Table, s.at) {
		return true
	}
	ops := x.Operands()
	return len(ops) > 0 && !slices.ContainsFunc(ops, func(op *bind.Expr) bool { return !foldedPlainExpr(s, op) })
}

// grouped returns the node of the rows that the items of the SELECT of q
// read: the rows of rows, the rows of FROM for which WHERE holds, after
// GROUP BY and HAVING. It is rows for a query that is not grouped.
func grouped(rows Node, q *bind.Query) Node {
	if !q.Grouped() {
		return rows
	}
	var fill opt.Val[bind.Fill]
	if q.Fill != nil {
		fill = opt.Some(*q.Fill)
	}
	var s *Scan
	var cond *bind.Expr
	switch in := rows.(type) {
	case *Scan:
		s = in
	case *Filter:
		s, _ = in.Input.(*Scan)
		cond = q.Where
	}
	foldedOK := s != nil && foldedPlainExpr(s, cond)
	if s != nil && q.Fill == nil {
		uses := []use{}
		if cond != nil {
			uses = append(uses, use{x: cond})
		}
		for _, k := range q.Keys {
			uses = append(uses, use{x: k})
		}
		for _, a := range q.Aggregates {
			for _, x := range []*bind.Expr{a.Arg, a.Filter} {
				if x != nil {
					uses = append(uses, use{x: x, optional: a.Optional})
				}
			}
		}
		if deps, ok := readDeps(s, uses); ok && len(deps.opaque) == 0 {
			s.uses = opt.Some(deps)
		}
	}
	var n Node = &Group{
		Input:            rows,
		Keys:             bind.AsEvalSlice(q.Keys),
		Aggregates:       aggregatesOf(q.Aggregates),
		Fill:             fill,
		InputFoldedPlain: foldedOK,
	}
	if q.Having != nil {
		n = &Filter{Input: n, Cond: q.Having.AsOptEval()}
	}
	return n
}
