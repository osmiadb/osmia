package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// alterActions holds one statement of each action of ALTER TABLE on the
// table t of items.
var alterActions = []string{
	"ALTER TABLE t ADD COLUMN n Nullable(INT64)",
	"ALTER TABLE t DROP COLUMN name",
	"ALTER TABLE t RENAME TO u",
	"ALTER TABLE t RENAME COLUMN name TO title",
	"ALTER TABLE t ALTER COLUMN name SET DEFAULT ''",
	"ALTER TABLE t ALTER COLUMN name DROP DEFAULT",
	"ALTER TABLE t ALTER COLUMN name SET DATA TYPE Nullable(STRING)",
	"ALTER TABLE t ALTER COLUMN name DROP EXPRESSION",
	"ALTER TABLE t ALTER COLUMN name ADD FIELD a Nullable(INT64)",
	"ALTER TABLE t ALTER COLUMN name RENAME FIELD a TO b",
	"ALTER TABLE t ALTER COLUMN name DROP FIELD a",
	"ALTER TABLE t ALTER COLUMN name SET TTL NOW() SET ''",
	"ALTER TABLE t ALTER COLUMN name DROP TTL",
	"ALTER TABLE t ADD INDEX (name) IN BACKGROUND",
	"ALTER TABLE t DROP INDEX (name)",
	"ALTER TABLE t REBUILD INDEX (name) IN BACKGROUND",
	"ALTER TABLE t ADD CONSTRAINT u UNIQUE (name) IN BACKGROUND",
	"ALTER TABLE t ADD CHECK (id > 0) IN BACKGROUND",
	"ALTER TABLE t DROP CONSTRAINT u",
	"ALTER TABLE t REBUILD CONSTRAINT u IN BACKGROUND",
	"ALTER TABLE t SET TTL NOW()",
	"ALTER TABLE t DROP TTL",
}

// Every action of ALTER TABLE binds through the definition that the
// transaction reads, on a standard table and on an Append-Only table. This
// server alters no Append-Only table, so each action on one fails with
// UNIMPLEMENTED.
func TestEachActionOfAlterTableReadsTheDefinition(t *testing.T) {
	appendOnly := &catalog.Table{ID: 7, KeyVersion: catalog.KeyVersion1, AppendOnly: true}
	for _, c := range []catalog.Column{{Name: "at", Type: types.Of(types.Timestamp)}, {Name: "name", Type: types.Of(types.String)}} {
		if _, err := appendOnly.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	appendOnly.TimeIndexColumn = 1
	for _, tbl := range []*catalog.Table{items(t), appendOnly} {
		for _, sql := range alterActions {
			var uses, reads, snap int
			_, err := bindAlter(t, sql, oneTable{t: tbl, reads: &uses}, oneTable{t: tbl, reads: &reads}, oneTable{t: tbl, reads: &snap})
			if got := reasonOf(err); tbl.AppendOnly && got != reasons.Unimplemented {
				t.Errorf("%s on a table with AppendOnly %v: %v, want UNIMPLEMENTED", sql, tbl.AppendOnly, err)
			}
			if reads == 0 || uses != 0 {
				t.Errorf("%s read the catalog of the reads %d times and the catalog of the uses %d times, want the reads alone", sql, reads, uses)
			}
		}
	}
}

// ALTER TABLE of a table that does not exist fails with OBJECT_NOT_FOUND
// before its action.
func TestAlterTableOfATableThatDoesNotExistFails(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	for _, sql := range []string{"ALTER TABLE nowhere ADD COLUMN n Nullable(INT64)", "ALTER TABLE other.t DROP COLUMN name"} {
		if _, err := bindIn(t, sql, c, c); reasonOf(err) != reasons.ObjectNotFound {
			t.Errorf("%s: %v, want OBJECT_NOT_FOUND", sql, err)
		}
	}
}
