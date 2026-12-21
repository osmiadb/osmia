package bind

import (
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// uniqueConstraints binds the UNIQUE constraints of the statement s, a step
// of CREATE TABLE, into t, in the order of the statement. Each has columns
// of t, each at most once, of a type that a primary key takes, and a name:
// the name of CONSTRAINT, or the name that t gives. The table has at most
// maxEntrySets indexes and unique constraints.
func (b ddlBinder) uniqueConstraints(t *catalog.Table, s *syntax.CreateTable, full string) error {
	for _, c := range s.Constraints {
		if c.Kind != syntax.ConstraintUnique {
			continue
		}
		ids := make([]catalog.ColumnID, len(c.Columns))
		names := make([]string, len(c.Columns))
		for i, ident := range c.Columns {
			pos, ok := t.ColumnIndexByName(ident.Name)
			if !ok {
				return notFoundIdent(catalog.ObjectColumn, dberr.Qualified(qualifiedIdent(full), dberr.IdentOf(ident)))
			}
			col := t.Columns[pos]
			switch {
			case slices.Contains(ids[:i], col.ID):
				return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a unique constraint of the table %s has the column %s twice", qualifiedIdent(full), dberr.IdentOf(col)))
			case !col.Type.Keyable():
				return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a unique constraint of the table %s has the column %s of the type %s; a column of a unique constraint does not have the type JSON, Array, Struct, or Map", qualifiedIdent(full), dberr.IdentOf(col), dberr.IdentOf(col.Type)))
			}
			ids[i] = col.ID
			names[i] = col.Name
		}
		if u, found := t.UniqueOn(ids); found {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the table %s already has the unique constraint %s on these columns; a table has at most one unique constraint on a set of columns", qualifiedIdent(full), dberr.IdentOf(u)))
		}
		name, err := constraintName(tableDef{t}, c.Name, catalog.GiveConstraintName(names, "key", t.HasConstraint), full)
		if err != nil {
			return err
		}
		if _, err := t.AddUnique(name, ids); err != nil {
			return err
		}
	}
	return checkEntrySets(t, full)
}
