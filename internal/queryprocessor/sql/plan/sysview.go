package plan

import (
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

func init() {
	registerSource(func(src *bind.SystemView, item bind.FromItem, _ Place, _ fromContext) Node {
		return &SystemView{View: src.View, Mode: src.Mode, width: len(item.Columns)}
	})
}

// SystemView gives the rows of a view of the namespace system, each with
// one value for each column of the view. The conditions of the statement do
// not narrow what it reads: the statement evaluates them on each row. It
// reads no table, so it is no read of EXPLAIN.
type SystemView struct {
	View systemviews.View
	// Mode is the mode of the Query that reads the view.
	Mode  catalog.QueryMode
	width int
}

// Inputs returns no node.
func (*SystemView) Inputs() []Node { return nil }

// Width returns the number of the columns of the view.
func (n *SystemView) Width() int { return n.width }
