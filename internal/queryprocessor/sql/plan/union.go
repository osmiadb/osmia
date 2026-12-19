package plan

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// Union gives the rows of its parts, one part after another, in their
// order. The rows of the first Dedup parts are each given once: a row that
// is equal to a row before it, by the equality of GROUP BY, is not given.
// The rows of the parts after them are given as they are. A row of Union
// is a row of a part: the values of the items of its SELECT.
type Union struct {
	Parts []Node
	Dedup int
}

// Inputs returns the parts, in their order.
func (n *Union) Inputs() []Node { return n.Parts }

// Width returns the width of the first part, which every part has.
func (n *Union) Width() int { return n.Parts[0].Width() }

// union returns the node of the rows of the result of q before ORDER BY,
// from the node first of the rows of its first SELECT part: the rows of the
// parts that UNION joins. It is first for a query with one part.
func (b *builder) union(first Node, q *bind.Query) Node {
	if len(q.Parts) == 0 {
		return first
	}
	parts := make([]Node, 1, 1+len(q.Parts))
	parts[0] = first
	for _, p := range q.Parts {
		parts = append(parts, b.part(p))
	}
	return &Union{Parts: parts, Dedup: q.Dedup}
}
