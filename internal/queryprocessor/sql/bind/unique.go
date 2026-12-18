package bind

import (
	"fmt"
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
func (b *binder) uniqueConstraints(t *catalog.Table, s *syntax.CreateTable, full string) error {
	for _, c := range s.Constraints {
		if c.Kind != syntax.ConstraintUnique {
			continue
		}
		ids := make([]catalog.ColumnID, len(c.Columns))
		names := make([]string, len(c.Columns))
		for i, ident := range c.Columns {
			pos, ok := t.ColumnIndexByName(ident.Name)
			if !ok {
				return notFound(catalog.ObjectColumn, full+"."+ident.Name)
			}
			col := t.Columns[pos]
			switch {
			case slices.Contains(ids[:i], col.ID):
				//msgcheck:allow the names of a column and a table are allowed in an error
				return dberr.New(reasons.InvalidRequest, fmt.Sprintf("a unique constraint of the table %s has the column %s twice", full, col.Name))
			case !col.Type.Keyable():
				//msgcheck:allow the message holds the names of a column, a table, and a type, which the rule allows
				return dberr.New(reasons.InvalidRequest, fmt.Sprintf("a unique constraint of the table %s has the column %s of the type %s; a column of a unique constraint does not have the type JSON, Array, Struct, or Map", full, col.Name, col.Type))
			}
			ids[i] = col.ID
			names[i] = col.Name
		}
		if u, found := t.UniqueOn(ids); found {
			//msgcheck:allow the names of a table and a constraint are allowed in an error
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the table %s already has the unique constraint %s on these columns; a table has at most one unique constraint on a set of columns", full, u.Name))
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
