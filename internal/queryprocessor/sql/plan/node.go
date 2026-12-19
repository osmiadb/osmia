package plan

import (
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// The plan of a query is a tree of nodes. A node gives rows, and reads the
// rows of its inputs. A row holds one value for each slot, and the
// expressions of a node read the slots of the rows of its input. The node of
// the items of FROM gives the rows of the query level: the columns of the
// items, in their order.

// Node is a part of the plan of a query that gives rows. Each kind of node
// is a type of this package, in the file of its area.
type Node interface {
	// Inputs returns the nodes whose rows the node reads, in the order in
	// which the statement names them.
	Inputs() []Node
	// Width returns the number of the values of a row of the node.
	Width() int
}

// OrderKey is a planned ORDER BY item with precomputed direct slot indices.
type OrderKey struct {
	Expr               bind.EvalExpr
	Desc               bool
	NullsFirst         bool
	DirectSlot         opt.Val[int]
	DirectLinkLocalPos opt.Val[int]
}

// orderKeyOf converts a bound SortKey to a planned OrderKey, precomputing
// DirectSlot and DirectLinkLocalPos.
func orderKeyOf(k bind.SortKey) OrderKey {
	ok := OrderKey{
		Expr:       k.Value.AsEval(),
		Desc:       k.Desc,
		NullsFirst: k.NullsFirst,
	}
	if slot, local := k.Value.LocalSlot(); local {
		ok.DirectSlot = opt.Some(slot)
	}
	if lc, link := k.Value.LinkColumn(); link {
		if lp, direct := lc.DirectLocalPos(0); direct {
			ok.DirectLinkLocalPos = opt.Some(lp)
		}
	}
	return ok
}

// orderKeysOf converts a slice of bound SortKeys to planned OrderKeys.
func orderKeysOf(keys []bind.SortKey) []OrderKey {
	if keys == nil {
		return nil
	}
	out := make([]OrderKey, len(keys))
	for i, k := range keys {
		out[i] = orderKeyOf(k)
	}
	return out
}

// CorrelatedBatchSpec describes a batchable correlated subquery item of a
// Project node with precomputed outer correlation slots and dedup eligibility.
type CorrelatedBatchSpec struct {
	SubqueryIndex int
	SeekSlots     []int
	DedupSlots    []int
	CanDedup      bool
}

// OneRow gives one row with no column: the row of a query with no FROM.
type OneRow struct{}

// Filter gives the rows of Input for which Cond is TRUE.
type Filter struct {
	Input Node
	Cond  opt.Val[bind.EvalExpr]
}

// Sort gives the rows of Input in the order of Keys, whose expressions
// read the rows of Input. When Store is true, each row of Sort is the row
// of Input, and then the value of each key for it: a node above reads the
// value by which the sort placed the row, and does not evaluate the key
// again. Otherwise a row of Sort is the row of Input.
type Sort struct {
	Input Node
	Keys  []OrderKey
	Store bool
}

// Limit gives at most as many rows of Input as Limit counts, or every row
// when Limit is absent.
type Limit struct {
	Input Node
	Limit opt.Val[bind.EvalExpr]
}

// Project gives, for each row of Input, the row of the values of Items for
// it. Batch is true when every row emitted by Input is a finalized output row,
// allowing ascending multi-seek batching of SELECT-list link paths and
// correlated subqueries. Correlated, when non-nil, holds the precomputed
// CorrelatedBatchSpec for each item index that is a batchable correlated
// subquery.
type Project struct {
	Input      Node
	Items      []bind.EvalExpr
	Batch      bool
	Correlated []opt.Val[CorrelatedBatchSpec]
	// rawItems holds the bound expressions transiently during Build for
	// columnar and attachCorrelated, which clears it before Build returns.
	rawItems []*bind.Expr
}

// Inputs returns no node.
func (*OneRow) Inputs() []Node { return nil }

// Width returns 0.
func (*OneRow) Width() int { return 0 }

// Inputs returns the input of the node.
func (n *Filter) Inputs() []Node { return []Node{n.Input} }

// Width returns the width of the input.
func (n *Filter) Width() int { return n.Input.Width() }

// Inputs returns the input of the node.
func (n *Sort) Inputs() []Node { return []Node{n.Input} }

// Width returns the width of the input, and the number of the keys when
// the node stores them.
func (n *Sort) Width() int {
	if n.Store {
		return n.Input.Width() + len(n.Keys)
	}
	return n.Input.Width()
}

// Inputs returns the input of the node.
func (n *Limit) Inputs() []Node { return []Node{n.Input} }

// Width returns the width of the input.
func (n *Limit) Width() int { return n.Input.Width() }

// Inputs returns the input of the node.
func (n *Project) Inputs() []Node { return []Node{n.Input} }

// Width returns the number of the items.
func (n *Project) Width() int { return len(n.Items) }
