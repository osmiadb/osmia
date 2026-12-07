package bind

import "github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"

// alterColumns binds the actions of ALTER TABLE on the columns, their names,
// and their defaults, and the drops of indexes and constraints, into a:
// ADD COLUMN, DROP COLUMN, RENAME TO, RENAME COLUMN, SET DEFAULT, DROP
// DEFAULT, DROP INDEX, and DROP CONSTRAINT. This server runs none of them,
// so each fails with UNIMPLEMENTED.
func (b *binder) alterColumns(s *syntax.AlterTable, _ *AlterTable) error {
	return unbuiltAction(s)
}
