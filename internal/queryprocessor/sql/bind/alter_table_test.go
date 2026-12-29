package bind

import (
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
	"ALTER TABLE t ALTER COLUMN name SET TTL (NOW()) SET ''",
	"ALTER TABLE t ALTER COLUMN name DROP TTL",
	"START JOB ALTER TABLE t ADD INDEX (name)",
	"ALTER TABLE t DROP INDEX (name)",
	"START JOB ALTER TABLE t REBUILD INDEX (name)",
	"START JOB ALTER TABLE t ADD LINK p (id) TO t",
	"ALTER TABLE t DROP LINK p",
	"START JOB ALTER TABLE t ADD CONSTRAINT u UNIQUE (name)",
	"START JOB ALTER TABLE t ADD CHECK (id > 0)",
	"ALTER TABLE t DROP CONSTRAINT u",
	"START JOB ALTER TABLE t REBUILD CONSTRAINT u",
	"ALTER TABLE t SET ttl = NOW()",
	"ALTER TABLE t SET ttl = NULL",
}

// Every action of ALTER TABLE binds through the definition that the
// transaction reads.
func TestEachActionOfAlterTableReadsTheDefinition(t *testing.T) {
	tbl := items(t)
	for _, sql := range alterActions {
		var uses, reads, snap int
		_, _ = bindAlter(t, sql, oneTable{t: tbl, reads: &uses}, oneTable{t: tbl, reads: &reads}, oneTable{t: tbl, reads: &snap})
		if reads == 0 || uses != 0 {
			t.Errorf("%s read the catalog of the reads %d times and the catalog of the uses %d times, want the reads alone", sql, reads, uses)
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

// ALTER TABLE of the TTL of a standard table and of its columns binds and
// validates TTL expressions.
func TestAlterTableOfTheTTLOfAStandardTable(t *testing.T) {
	tbl := items(t)
	var uses, reads, snap int
	for _, tc := range []struct {
		sql  string
		want reasons.Error
	}{
		{"ALTER TABLE t SET ttl = NOW()", reasons.InvalidRequest},
		{"ALTER TABLE t SET ttl = NULL", reasons.Error{}},
		{"ALTER TABLE t ALTER COLUMN name SET TTL (NOW()) SET ''", reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN name DROP TTL", reasons.Error{}},
	} {
		_, err := bindAlter(t, tc.sql, oneTable{t: tbl, reads: &uses}, oneTable{t: tbl, reads: &reads}, oneTable{t: tbl, reads: &snap})
		if reasonOf(err) != tc.want {
			t.Errorf("%s: %v, want %v", tc.sql, err, tc.want)
		}
	}
}

// ColumnDefault evaluates a computed DEFAULT expression of at least 2 KiB
// without panicking on a nil Work recorder.
func TestColumnDefaultEvaluatesLargeComputedExpression(t *testing.T) {
	tbl := items(t)
	col := tbl.Columns[1]
	long := strings.Repeat("a", 2000)
	col.Default = &catalog.Expression{SQL: "'" + long + "' || 'b'"}
	got, err := ColumnDefault(nil, tbl, col, time.Unix(1000, 0).UTC(), nil)
	if err != nil {
		t.Fatalf("ColumnDefault: %v", err)
	}
	if want := long + "b"; got.AsString() != want {
		t.Errorf("ColumnDefault = len %d, want len %d", len(got.AsString()), len(want))
	}
}
