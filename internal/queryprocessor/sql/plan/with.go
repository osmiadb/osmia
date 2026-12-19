package plan

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

func init() {
	registerSource(func(src *bind.WithRef, item bind.FromItem, _ Place, _ fromContext) Node {
		return &WithScan{Query: src.Query.Meta.Index, Up: src.Up, Columns: len(item.Columns)}
	})
}

// WithScan gives the rows of a query of WITH, which an item of FROM names.
// Each run of the node runs the query again. The query is a subquery of the
// statement, so its node is in Subplans, and no condition of the item
// narrows its rows: the conditions of the item hold for its rows after the
// query.
type WithScan struct {
	// Query is the Index of the subquery of the query of WITH.
	Query int
	// Up is the number of the query levels between the level of the item
	// and the level that has the WITH.
	Up int
	// Columns is the number of the columns of the query.
	Columns int
}

// Inputs returns no node: the node of the query is a subquery of the
// statement.
func (*WithScan) Inputs() []Node { return nil }

// Width returns the number of the columns of the query.
func (n *WithScan) Width() int { return n.Columns }
