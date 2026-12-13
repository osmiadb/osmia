package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// CREATE TABLE checks each expression that the table keeps, so a kept text
// that does not parse, or does not bind, is a defect of the DB: a statement
// that binds it fails with INTERNAL. A statement that reads no kept
// expression still binds.
func TestAKeptExpressionThatDoesNotBindIsADefect(t *testing.T) {
	for _, c := range []struct {
		name string
		// keep sets the kept expression x on the column name of the table.
		keep  func(col *catalog.Column, x *catalog.Expression)
		text  string
		binds []string
	}{
		{"a DEFAULT that does not parse", setDefault, "'a' ||", []string{"INSERT INTO t (id) VALUES (1)"}},
		{"a DEFAULT that does not bind", setDefault, "nope", []string{"INSERT INTO t (id) VALUES (1)"}},
		{"a generated expression that does not parse", setGenerated, "'a' ||", []string{"INSERT INTO t (id) VALUES (1)", "UPDATE t SET n = 2"}},
		{"a generated expression that does not bind", setGenerated, "id + 1", []string{"INSERT INTO t (id) VALUES (1)", "UPDATE t SET n = 2"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			tbl := items(t)
			if _, err := tbl.AddColumn("n", types.Of(types.Int64)); err != nil {
				t.Fatal(err)
			}
			c.keep(&tbl.Columns[1], &catalog.Expression{SQL: c.text})
			var n int
			cat := oneTable{t: tbl, reads: &n}
			for _, sql := range c.binds {
				if _, err := bindIn(t, sql, cat, cat); reasonOf(err) != reasons.Internal {
					t.Errorf("bind %s = %v, want INTERNAL", sql, err)
				}
			}
			if _, err := bindIn(t, "SELECT * FROM t", cat, cat); err != nil {
				t.Errorf("bind SELECT * FROM t = %v, want the statement", err)
			}
		})
	}
}

func setDefault(col *catalog.Column, x *catalog.Expression)   { col.Default = x }
func setGenerated(col *catalog.Column, x *catalog.Expression) { col.Generated = x }
