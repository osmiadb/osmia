package plan

import (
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

// OneRow gives one row with no column: the row of a query with no FROM.
type OneRow struct{}

// Filter gives the rows of Input for which Cond is TRUE.
type Filter struct {
	Input Node
	Cond  *bind.Expr
}

// Sort gives the rows of Input in the order of Keys, whose expressions
// read the rows of Input. When Store is true, each row of Sort is the row
// of Input, and then the value of each key for it: a node above reads the
// value by which the sort placed the row, and does not evaluate the key
// again. Otherwise a row of Sort is the row of Input.
type Sort struct {
	Input Node
	Keys  []bind.SortKey
	Store bool
}

// Limit gives at most as many rows of Input as Limit counts.
type Limit struct {
	Input Node
	Limit *bind.Expr
}

// Project gives, for each row of Input, the row of the values of Items for
// it. Batch is true when every row emitted by Input is a finalized output row,
// allowing ascending multi-seek batching of SELECT-list link paths and
// correlated subqueries.
type Project struct {
	Input Node
	Items []*bind.Expr
	Batch bool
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
