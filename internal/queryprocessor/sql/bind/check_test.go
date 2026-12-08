package bind

import (
	"fmt"

	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// The table keeps the text of the condition of each CHECK constraint, which
// bound when CREATE TABLE made the constraint. A text that no longer parses
// or binds is a defect of the DB: an INSERT and an UPDATE of the table fail
// with an error that is no error of a request, and a SELECT binds.
func TestAStoredCheckThatDoesNotBindIsADefect(t *testing.T) {
	for _, cond := range []string{"id >", "nope > 0", "id + 1"} {
		tbl := items(t).Clone()
		if _, err := tbl.AddCheck("_check", catalog.Expression{SQL: cond}); err != nil {
			t.Fatal(err)
		}
		var reads int
		c := oneTable{t: tbl, reads: &reads}
		for _, sql := range []string{"INSERT INTO t (id) VALUES (1, 'a')", "UPDATE t SET name = 'b'"} {
			_, err := bindIn(t, sql, c, c)
			if err == nil || reasonOf(err) != (reasons.Error{}) {
				t.Errorf("bind %q with the condition %q = %v, want an error that is no error of a request", sql, cond, err)
			}
		}
		if _, err := bindIn(t, "SELECT * FROM t", c, c); err != nil {
			t.Errorf("bind of a SELECT with the condition %q: %v", cond, err)
		}
	}
}

// CHECK constraints, generated columns, and DEFAULT expressions forbid LINK
// traversal (even to a target primary key column or via multi-field projection)
// with INVALID_REQUEST, while reading the constituent column directly succeeds.
func TestAnExpressionOfATableForbidsLinkTraversal(t *testing.T) {
	const table = "CREATE TABLE nodes (id INT64, name STRING, parent_id Nullable(INT64), %s, PRIMARY KEY (id), LINK parent (parent_id) TO nodes%s)"
	for _, c := range []struct {
		column, constraint string
		alter              string
		want               reasons.Error
	}{
		{"up Nullable(INT64) AS (parent_id) STORED", "", "ADD COLUMN up Nullable(INT64) AS (parent_id) STORED", reasons.Error{}},
		{"x INT64", ", CHECK (parent_id <> id)", "ADD CHECK (parent_id <> id)", reasons.Error{}},
		{"up Nullable(INT64) AS (parent.id) STORED", "", "ADD COLUMN up Nullable(INT64) AS (parent.id) STORED", reasons.InvalidRequest},
		{"x INT64", ", CHECK (parent.id <> id)", "ADD CHECK (parent.id <> id)", reasons.InvalidRequest},
		{"up Nullable(STRING) AS (parent.name) STORED", "", "ADD COLUMN up Nullable(STRING) AS (parent.name) STORED", reasons.InvalidRequest},
		{"x INT64", ", CHECK (parent.name <> name)", "ADD CHECK (parent.name <> name)", reasons.InvalidRequest},
		{"x INT64", ", CHECK (parent.parent.id <> id)", "ADD CHECK (parent.parent.id <> id)", reasons.InvalidRequest},
		{"x INT64", ", CHECK (parent.(id) IS NOT NULL)", "ADD CHECK (parent.(id) IS NOT NULL)", reasons.InvalidRequest},
		{"x Nullable(INT64) DEFAULT parent.id", "", "ADD COLUMN x Nullable(INT64) DEFAULT parent.id", reasons.InvalidRequest},
	} {
		create := fmt.Sprintf(table, c.column, c.constraint)
		_, err := bindIn(t, create, tables{}, tables{})
		if got := reasonOf(err); got != c.want || (err != nil && c.want == (reasons.Error{})) {
			t.Errorf("%s: %v, want the reason %v", create, err, c.want)
		}
		s := newSchema(t, "CREATE TABLE nodes (id INT64, name STRING, parent_id Nullable(INT64), PRIMARY KEY (id), LINK parent (parent_id) TO nodes)")
		alter := "ALTER TABLE nodes " + c.alter
		_, err = s.alterIn(alter, tables{})
		if got := reasonOf(err); got != c.want || (err != nil && c.want == (reasons.Error{})) {
			t.Errorf("%s: %v, want the reason %v", alter, err, c.want)
		}
	}
	s := newSchema(t, "CREATE TABLE nodes (id INT64, parent_id Nullable(INT64), up Nullable(INT64) AS (parent_id) STORED, PRIMARY KEY (id), LINK parent (parent_id) TO nodes, CHECK (parent_id <> id))")
	if _, err := bindIn(t, "INSERT INTO nodes (id, parent_id) VALUES (2, 1)", s.tabs, s.tabs); err != nil {
		t.Errorf("an INSERT into the table that CREATE TABLE made: %v", err)
	}
}
