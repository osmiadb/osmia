package plan

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

func init() {
	registerSource(func(src *bind.Unnest, _ bind.FromItem, _ Place, _ fromContext) Node {
		cols := src.Cols
		if cols <= 0 {
			cols = 1
		}
		return &Unnest{Array: src.Array.AsEval(), Unpack: src.Unpack, Cols: cols}
	})
}

// Unnest gives one row for each element of the value of Array, in the order
// of the elements. When Unpack is false, the row has the element as its one
// value; when Unpack is true, the row has the Struct fields of the element as
// its Cols values. Array reads the row of the items of FROM before the item,
// and is evaluated each time the node starts. It reads no table, so it is no
// read of EXPLAIN.
type Unnest struct {
	Array  bind.EvalExpr
	Unpack bool
	Cols   int
}

// Inputs returns no node.
func (*Unnest) Inputs() []Node { return nil }

// Width returns the number of columns produced per element (at least 1).
func (n *Unnest) Width() int {
	if n.Cols > 0 {
		return n.Cols
	}
	return 1
}
