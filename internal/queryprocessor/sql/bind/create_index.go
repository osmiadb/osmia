package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// appendOnlyIndex fails with INVALID_REQUEST when the Append-Only table t,
// whose name with its namespace is full, cannot have an index on the column
// col: the index skips the row groups that hold no value of the conditions
// of equality on a scalar, so it takes no BOOL and no Array, and the TIME
// INDEX already orders the rows by its column.
func appendOnlyIndex(t *catalog.Table, col catalog.Column, full string) error {
	switch k := col.Type.ValueType().Kind(); {
	case k == types.Bool || k == types.Array:
		//msgcheck:allow the message holds the names of a column, a table, and a type, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the index on the column %s of the Append-Only table %s has the type %s; an index of an Append-Only table takes a scalar with an order other than BOOL", col.Name, full, col.Type))
	case col.ID == t.TimeIndexColumn:
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the Append-Only table %s is the column of TIME INDEX, which needs no INDEX", col.Name, full))
	}
	return nil
}

// indexes binds the inline INDEX (<column>) declarations of CREATE TABLE s
// into t, whose columns, primary key, REF keys, and unique constraints are
// already bound. full is the name of the table with its namespace.
func (*binder) indexes(t *catalog.Table, s *syntax.CreateTable, full string) error {
	if len(s.Indexes) == 0 {
		return nil
	}
	short := s.Name.Name.Name
	for _, ix := range s.Indexes {
		pos, ok := t.ColumnIndexByName(ix.Column.Name)
		if !ok {
			return notFound("column", short+"."+ix.Column.Name)
		}
		col := t.Columns[pos]
		indexable := col.Type.Keyable()
		if col.Type.Kind() == types.Array {
			indexable = col.Type.Elem().Kind().Ordered()
		}
		if !indexable {
			//msgcheck:allow the message holds the names of a column, a table, and a type, which the rule allows
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the index on the column %s of the table %s has the type %s; an index does not take JSON, Struct, or Map, or an Array of them", col.Name, full, col.Type))
		}
		if t.AppendOnly {
			if err := appendOnlyIndex(t, col, full); err != nil {
				return err
			}
		}
		if idx := slices.IndexFunc(t.Indexes, func(e catalog.Index) bool { return e.Column == col.ID }); idx >= 0 {
			if t.Indexes[idx].Explicit {
				//msgcheck:allow the names of a column and a table are allowed in an error
				return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the table %s already declares INDEX (%s)", full, col.Name))
			}
			t.Indexes[idx].Explicit = true
			continue
		}
		if len(t.PrimaryKey.Columns) == 1 && t.PrimaryKey.Columns[0] == col.ID {
			//msgcheck:allow the names of a column and a table are allowed in an error
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s is the sole column of the primary key and needs no INDEX", col.Name, full))
		}
		if _, hasRef := t.RefKeyOf(col.ID); hasRef {
			//msgcheck:allow the names of a column and a table are allowed in an error
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the REF column %s of the table %s already owns an automatic index", col.Name, full))
		}
		if _, err := t.AddIndex(col.ID); err != nil {
			return err
		}
	}
	return checkEntrySets(t, full)
}
