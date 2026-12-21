package bind

import (
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// indexes binds the inline INDEX (<column>) declarations of CREATE TABLE s
// into t, whose columns, primary key, REF keys, and unique constraints are
// already bound. full is the name of the table with its namespace.
func (ddlBinder) indexes(t *catalog.Table, s *syntax.CreateTable, full string) error {
	if len(s.Indexes) == 0 {
		return nil
	}
	for _, ix := range s.Indexes {
		pos, ok := t.ColumnIndexByName(ix.Column.Name)
		if !ok {
			return notFoundIdent(catalog.ObjectColumn, dberr.Qualified(qualifiedIdent(full), dberr.IdentOf(ix.Column)))
		}
		col := t.Columns[pos]
		indexable := col.Type.Keyable()
		if col.Type.Kind() == types.Array {
			indexable = col.Type.Elem().Kind().Ordered()
		}
		if !indexable {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the index on the column %s of the table %s has the type %s; an index does not take JSON, Struct, or Map, or an Array of them", dberr.IdentOf(col), qualifiedIdent(full), dberr.IdentOf(col.Type)))
		}
		if slices.ContainsFunc(t.Indexes, func(e catalog.Index) bool { return e.Column == col.ID }) {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the table %s already declares INDEX (%s)", qualifiedIdent(full), dberr.IdentOf(col)))
		}
		if len(t.PrimaryKey.Columns) == 1 && t.PrimaryKey.Columns[0] == col.ID {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s is the sole column of the primary key and needs no INDEX", dberr.IdentOf(col), qualifiedIdent(full)))
		}
		if _, err := t.AddIndex(col.ID); err != nil {
			return err
		}
	}
	return checkEntrySets(t, full)
}
