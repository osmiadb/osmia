package bind

import "github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"

// alterTTL binds the actions of ALTER TABLE on the TTL of the table and of
// its columns into a: SET TTL, DROP TTL, and ALTER COLUMN ... SET TTL and
// DROP TTL. This server runs none of them, so each fails with
// UNIMPLEMENTED.
func (b *binder) alterTTL(s *syntax.AlterTable, _ *AlterTable) error {
	return unbuiltAction(s)
}

// appendOnlyAction checks that the action of s is one that the Append-Only
// table of a takes. This server alters no Append-Only table, so it fails
// with UNIMPLEMENTED.
func (b *binder) appendOnlyAction(s *syntax.AlterTable, _ *AlterTable) error {
	return notBuilt("this server does not run ALTER TABLE ... " + s.Action.String() + " on an Append-Only table")
}
