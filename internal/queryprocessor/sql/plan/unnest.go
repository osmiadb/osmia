package plan

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

func init() {
	registerSource(func(src *bind.Unnest, _ bind.FromItem, _ Place, _ fromContext) Node {
		return &Unnest{Array: src.Array}
	})
}

// Unnest gives one row for each element of the value of Array, in the order
// of the elements, with the element as its one value. Array reads the row
// of the items of FROM before the item, and is evaluated each time the node
// starts. It reads no table, so it is no read of EXPLAIN.
type Unnest struct {
	Array *bind.Expr
}

// Inputs returns no node.
func (*Unnest) Inputs() []Node { return nil }

// Width returns 1.
func (*Unnest) Width() int { return 1 }
