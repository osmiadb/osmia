package plan

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// Group gives one row for each group of the rows of Input: the rows whose
// values of Keys are equal, by the equality of GROUP BY. A Group with no
// keys has one group of every row, which it gives also when Input gives no
// row. A row of Group holds the value of each key for the rows of the group,
// and then the value of each aggregate over them. Keys and the arguments
// of Aggregates read the rows of Input. A Group with Fill also gives a row
// for each bucket of Fill that no row of Input has: the start of the
// bucket, and the value of each aggregate over no row.
type Group struct {
	Input      Node
	Keys       []*bind.Expr
	Aggregates []*bind.Aggregate
	Fill       *bind.Fill
}

// Inputs returns the input of the node.
func (n *Group) Inputs() []Node { return []Node{n.Input} }

// Width returns the number of the keys and the aggregates.
func (n *Group) Width() int { return len(n.Keys) + len(n.Aggregates) }

// grouped returns the node of the rows that the items of the SELECT of q
// read: the rows of rows, the rows of FROM for which WHERE holds, after
// GROUP BY and HAVING. It is rows for a query that is not grouped.
func grouped(rows Node, q *bind.Query) Node {
	if !q.Grouped() {
		return rows
	}
	var n Node = &Group{Input: rows, Keys: q.Keys, Aggregates: q.Aggregates, Fill: q.Fill}
	if q.Having != nil {
		n = &Filter{Input: n, Cond: q.Having}
	}
	return n
}
