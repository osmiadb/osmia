package plan

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// A query joins the items of its FROM in the order of the statement, with
// nested loops: for each row of the items before an item, it reads the rows
// of the item. So an item can read a range that the row of the items before
// it narrows, and the plan never changes the order of the items.

// Join gives the rows of its items, joined in their order. A row of Join
// holds the row of each item, in the order of the items.
type Join struct {
	Items []JoinItem
}

// JoinItem is an item of a Join: the rows of Input, joined to the rows of
// the items before it.
type JoinItem struct {
	Input Node
	// Where holds the terms of WHERE that the join evaluates once it has
	// the row of the items up to this one, in their order. They read that
	// row. A row for which one of them is not TRUE joins no row of the
	// items after this one.
	Where []bind.EvalExpr
}

// Inputs returns the inputs of the items, in their order.
func (n *Join) Inputs() []Node {
	inputs := make([]Node, len(n.Items))
	for i, item := range n.Items {
		inputs[i] = item.Input
	}
	return inputs
}

// Width returns the sum of the widths of the inputs of the items.
func (n *Join) Width() int {
	w := 0
	for _, item := range n.Items {
		w += item.Input.Width()
	}
	return w
}

// fromContext passes the query's WHERE clause and (for the first FROM item of
// a non-grouped, non-DISTINCT, non-UNION query) ORDER BY and order mode hints
// to a source planner.
//
//exhaustruct:enforce
type fromContext struct {
	where *bind.Expr
	order []bind.SortKey
	mode  orderMode
}

// from returns the node of the rows of FROM of q for which its WHERE
// holds: the rows of the query level. A query with no FROM has one row with
// no column.
func from(q *bind.Query) Node {
	return fromOpts(q, orderRegular)
}

func fromOpts(q *bind.Query, mode orderMode) Node {
	if len(q.From) == 0 {
		return filtered(&OneRow{}, q)
	}
	where := terms(q.Where)
	var scanOrder []bind.SortKey
	if !q.OrderByResult && !q.Grouped() && !q.Distinct && len(q.Parts) == 0 {
		scanOrder = q.Order
	}
	items := make([]JoinItem, len(q.From))
	offset := 0
	for i, item := range q.From {
		var order []bind.SortKey
		if i == 0 {
			order = scanOrder
		}
		ctx := fromContext{where: q.Where, order: order, mode: mode}
		items[i] = JoinItem{Input: source(item, Place{Item: i, Offset: offset}, ctx)}
		offset += len(item.Columns)
	}
	if len(items) == 1 {
		return filtered(items[0].Input, q)
	}
	place(where, items)
	return &Join{Items: items}
}

// filtered returns the node of the rows of n for which the WHERE of q
// holds. It is n for a query with no WHERE.
func filtered(n Node, q *bind.Query) Node {
	if q.Where == nil {
		return n
	}
	return &Filter{Input: n, Cond: q.Where.AsOptEval()}
}

// place gives each term of where, the terms of the WHERE of a query, to
// the item of items, the items of its FROM, after which the join evaluates
// it: the first item at which the row has every column that the term
// reads, and that is not before the item of the term before it. So a row
// that a term removes joins no row of the items after the item of the
// term, and the join reads nothing of them for it.
//
// The terms keep their order: for each row, a term is evaluated only when
// the terms before it are TRUE, as the AND of the terms is. A Volatile
// term has another value at each row of the whole join, so it is a term of
// the last item, and so are the terms after it.
func place(where []*bind.Expr, items []JoinItem) {
	at := 0
	for _, x := range where {
		if x.Volatile {
			at = len(items) - 1
		}
		// The term reads the first Deps.Items items.
		at = max(at, x.Deps.Items-1)
		items[at].Where = append(items[at].Where, x.AsEval())
	}
}

// terms returns the terms of the outermost chain of AND of the condition x,
// or x itself. It returns no term for a nil x.
func terms(x *bind.Expr) []*bind.Expr {
	if x == nil {
		return nil
	}
	return bind.MatchExprForm(x.Form(), bind.ExprFormCases[[]*bind.Expr]{
		And:          func(f bind.AndForm) []*bind.Expr { return f.Terms },
		Other:        func(bind.OtherForm) []*bind.Expr { return []*bind.Expr{x} },
		Compare:      func(bind.CompareForm) []*bind.Expr { return []*bind.Expr{x} },
		Or:           func(bind.OrForm) []*bind.Expr { return []*bind.Expr{x} },
		Not:          func(bind.NotForm) []*bind.Expr { return []*bind.Expr{x} },
		Between:      func(bind.BetweenForm) []*bind.Expr { return []*bind.Expr{x} },
		In:           func(bind.InForm) []*bind.Expr { return []*bind.Expr{x} },
		IsNull:       func(bind.IsNullForm) []*bind.Expr { return []*bind.Expr{x} },
		Negated:      func(bind.NegatedForm) []*bind.Expr { return []*bind.Expr{x} },
		Has:          func(bind.HasForm) []*bind.Expr { return []*bind.Expr{x} },
		Optional:     func(bind.OptionalForm) []*bind.Expr { return []*bind.Expr{x} },
		TupleIn:      func(bind.TupleInForm) []*bind.Expr { return []*bind.Expr{x} },
		InQuery:      func(bind.InQueryForm) []*bind.Expr { return []*bind.Expr{x} },
		TupleInQuery: func(bind.TupleInQueryForm) []*bind.Expr { return []*bind.Expr{x} },
		Exists:       func(bind.ExistsForm) []*bind.Expr { return []*bind.Expr{x} },
		Subquery:     func(bind.SubqueryForm) []*bind.Expr { return []*bind.Expr{x} },
		Const:        func(bind.ConstLeaf) []*bind.Expr { return []*bind.Expr{x} },
		Param:        func(bind.ParamLeaf) []*bind.Expr { return []*bind.Expr{x} },
	})
}

// Place is the place of an item in the FROM of its query.
type Place struct {
	// Item is the index of the item in the FROM.
	Item int
	// Offset is the slot of the first column of the item in the row of the
	// query.
	Offset int
}

// source returns the node of the rows of item, the item of a FROM at the
// place at.
func source(item bind.FromItem, at Place, ctx fromContext) Node {
	return bind.MatchSource(item.Source, bind.SourceHandlers[Node]{
		Table: func(t *bind.Table) Node {
			scan := buildScan(*t, item.At, ctx.where, ctx.order, ctx.mode, at)
			return &scan
		},
		Stream: func(s *bind.Stream) Node {
			return buildStreamScan(*s, false, item.At, ctx.where, at)
		},
		ScheduledEvents: func(s *bind.ScheduledEvents) Node {
			scan := buildStreamScan(s.Stream, true, item.At, ctx.where, at)
			scan.Stream.As = s.As
			scan.Stream.AsIdent = s.AsIdent
			return scan
		},
		DeadLetters: func(s *bind.DeadLetters) Node {
			return &DeadLetterScan{Source: *s, At: item.At, Keys: deadLetterKeys(*s, terms(ctx.where), at)}
		},
		UnsettledEvents: func(s *bind.UnsettledEvents) Node {
			return &UnsettledScan{Source: *s, At: item.At, Keys: unsettledKeys(*s, terms(ctx.where), at)}
		},
		CompletedEvents: func(s *bind.CompletedEvents) Node {
			return &CompletedScan{Source: *s, At: item.At, Keys: completedKeys(*s, terms(ctx.where), at)}
		},
		SystemView: func(src *bind.SystemView) Node {
			return &SystemView{View: src.View, Mode: src.Mode, width: len(item.Columns)}
		},
		Unnest: func(src *bind.Unnest) Node {
			cols := src.Cols
			if cols <= 0 {
				cols = 1
			}
			return &Unnest{Array: src.Array.AsEval(), Unpack: src.Unpack, Cols: cols}
		},
		WithRef: func(src *bind.WithRef) Node {
			return &WithScan{Query: src.Query.Meta.Index, Up: src.Up, Columns: len(item.Columns)}
		},
	})
}
