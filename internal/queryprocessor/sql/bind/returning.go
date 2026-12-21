package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Returning is what RETURNING adds to an INSERT, an UPDATE, or a DELETE:
// the rows that the statement returns, one for each row that it writes.
type Returning struct {
	// Columns are the columns of the rows, and Items the expression of each
	// column. The expressions read a row of the table: the row after the
	// statement for an INSERT and an UPDATE, and the row before it for a
	// DELETE. Both are nil when the statement has no RETURNING.
	Columns []Column
	Items   []*Expr
}

// bindReturning binds the items of RETURNING of an INSERT, an UPDATE, or a
// DELETE of the table t. items is nil when the statement has no RETURNING.
// The items read the columns of t by the rules of the items of a SELECT,
// and the columns of the rows have their names by the same rules.
func (b dmlBinder) bindReturning(items []*syntax.SelectItem, t Table) (Returning, error) {
	return b.returningIn(items, tableScope(t, nil))
}

// returningIn binds the items of RETURNING in the scope sc, the relation of
// the rows that the statement writes, as bindReturning does.
func (b dmlBinder) returningIn(items []*syntax.SelectItem, sc *scope) (Returning, error) {
	if items == nil {
		return Returning{}, nil
	}
	qb := queryBinder(b)
	qb.s.ec.returning = true
	res, err := qb.selectItems(items, sc)
	if err != nil {
		return Returning{}, err
	}
	return Returning{Columns: res.cols, Items: res.items}, nil
}

// bindInsertQuery binds the query q of INSERT ... SELECT into the columns
// targets of the row w, positions in the columns of w. An item of the
// SELECT takes the type of the column that it is written to, as a value of
// VALUES does. The query gives one column for each target, and the type of
// each column is one that the target takes: no value changes its type. It
// also reports whether the query is row-indexed and direct, as bindRowQuery
// does.
func (b dmlBinder) bindInsertQuery(q *syntax.Query, w writeRow, targets []int) (*Query, bool, bool, error) {
	sc := newScope(nil)
	sc.level.targets = make([]types.Type, len(targets))
	for i, pos := range targets {
		sc.level.targets[i] = w.cols[pos].Type
	}
	out, indexed, direct, err := b.bindRowQuery(q, sc)
	if err != nil {
		return nil, false, false, err
	}
	if len(out.Columns) != len(targets) {
		return nil, false, false, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the SELECT of the statement gives %d columns, and the statement inserts %d columns", len(out.Columns), len(targets)))
	}
	for i, pos := range targets {
		if col := w.cols[pos]; !col.Type.Accepts(out.Columns[i].Type) {
			return nil, false, false, typerule.Mismatch(itemAt(q.Selects[0].Items, i), dberr.Sprintf("the column %d of the SELECT has the type %s, and the column %s has the type %s", i+1, dberr.IdentOf(out.Columns[i].Type), dberr.IdentOf(col), dberr.IdentOf(col.Type)))
		}
	}
	return out, indexed, direct, nil
}

// itemAt returns the offset in the statement of the item of the SELECT
// items that gives the column at the index col of the result, or of the
// first '*' before it, whose columns are not counted here.
func itemAt(items []*syntax.SelectItem, col int) int {
	for i, item := range items {
		if item.Star || i == col {
			return item.At
		}
	}
	return items[len(items)-1].At
}
