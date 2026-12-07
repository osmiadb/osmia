package bind

import "github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"

// alterTypes binds the actions of ALTER TABLE on the types and the fields of
// the columns, and the actions that add or rebuild an index or a constraint,
// into a: SET DATA TYPE, DROP EXPRESSION, ADD FIELD, RENAME FIELD, DROP
// FIELD, ADD INDEX, REBUILD INDEX, ADD CONSTRAINT, and REBUILD CONSTRAINT.
// This server runs none of them, so each fails with UNIMPLEMENTED.
func (b *binder) alterTypes(s *syntax.AlterTable, _ *AlterTable) error {
	return unbuiltAction(s)
}
