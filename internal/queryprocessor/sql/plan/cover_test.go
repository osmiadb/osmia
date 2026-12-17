package plan

import (
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// indexed returns the table with the object ID 7:
//
//	id INT64, s Nullable(STRING), n INT64, u INT64, e Nullable(STRING),
//	PRIMARY KEY (id), INDEX (s), INDEX (n), UNIQUE (e)
func indexed(t *testing.T) *catalog.Table {
	t.Helper()
	nullString, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	tbl := catalog.NewTable(7)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "s", Type: nullString},
		{Name: "n", Type: types.Of(types.Int64)},
		{Name: "u", Type: types.Of(types.Int64)},
		{Name: "e", Type: nullString},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	for _, col := range []catalog.ColumnID{2, 3} {
		if _, err := tbl.AddIndex(col); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tbl.AddUnique("t_e_key", []catalog.ColumnID{5}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// A scan of a query gives the columns that the statement reads of its table,
// unless a Sort holds its rows: under a Sort, through the nodes that pass the
// rows up and through a query of WITH, up to a Group. The scan of the table
// of an UPDATE or a DELETE, and of a paginated SELECT, gives whole rows.
func TestAScanGivesTheColumnsThatTheStatementReadsUnlessASortHoldsItsRows(t *testing.T) {
	tbl := indexed(t)
	all := []int{0, 1, 2, 3, 4}
	for _, c := range []struct {
		sql       string
		paginated bool
		// want holds the Columns of each scan, in the order of Scans.
		want [][]int
	}{
		{sql: "SELECT id FROM t WHERE s = 'a'", want: [][]int{{0, 1}}},
		{sql: "SELECT count(*) FROM t WHERE s = 'a'", want: [][]int{{1}}},
		{sql: "SELECT * FROM t WHERE e = 'x'", want: [][]int{all}},
		{sql: "SELECT 1 FROM t", want: [][]int{{}}},
		{sql: "SELECT id FROM t WHERE s = 'a' ORDER BY u", want: [][]int{nil}},
		{sql: "SELECT id FROM t WHERE s = 'a' ORDER BY s", want: [][]int{{0, 1}}},
		{sql: "SELECT s, count(*) FROM t WHERE n = 1 GROUP BY s ORDER BY s", want: [][]int{{1, 2}}},
		{sql: "SELECT DISTINCT s FROM t WHERE n = 1 ORDER BY s", want: [][]int{nil}},
		{sql: "WITH w AS (SELECT id FROM t WHERE s = 'a') SELECT id FROM w", want: [][]int{{0, 1}}},
		{sql: "WITH w AS (SELECT id FROM t WHERE s = 'a') SELECT id FROM w ORDER BY id DESC", want: [][]int{nil}},
		{sql: "SELECT id FROM t WHERE n = 1 UNION ALL SELECT id FROM t WHERE s = 'b' ORDER BY id", want: [][]int{nil, nil}},
		{sql: "SELECT a.id FROM t AS a WHERE EXISTS (SELECT 1 FROM t AS b WHERE b.n = a.n ORDER BY b.u LIMIT 1)", want: [][]int{{0, 2}, nil}},
		{sql: "SELECT a.id FROM t AS a WHERE EXISTS (SELECT 1 FROM t AS b WHERE b.s = 'b')", want: [][]int{{0}, {1}}},
		{sql: "SELECT a.id FROM t AS a WHERE a.n IN (SELECT b.n FROM t AS b WHERE b.s = 'b')", want: [][]int{{0, 2}, {1, 2}, {1, 2}}},
		{sql: "SELECT a.id FROM t AS a WHERE a.n IN (SELECT b.n FROM t AS b WHERE b.s = a.s)", want: [][]int{{0, 1, 2}, {1, 2}}},
		{sql: "SELECT (SELECT b.u FROM t AS b WHERE b.e = 'x')", want: [][]int{{3, 4}}},
		{sql: "SELECT (SELECT b.id FROM t AS b WHERE b.e = 'x')", want: [][]int{{0, 4}}},
		{sql: "SELECT a.id FROM t AS a WHERE a.id IN (SELECT b.id FROM t AS b WHERE b.e > 'x')", want: [][]int{{0}, {0, 4}, {0, 4}}},
		{sql: "SELECT a.id FROM t AS a WHERE a.n IN (SELECT b.n FROM t AS b WHERE b.s = 'b' ORDER BY b.u LIMIT 3)", want: [][]int{{0, 2}, nil}},
		{sql: "SELECT a.id, (SELECT b.u FROM t AS b WHERE b.e = a.s) FROM t AS a WHERE a.n = 1", want: [][]int{{3, 4}, {0, 1, 2}}},
		{sql: "SELECT ARRAY(SELECT b.u FROM t AS b WHERE b.e = 'x')", want: [][]int{{3, 4}}},
		{sql: "SELECT t.id, x FROM t, unnest(ARRAY[1, 2]) AS x WHERE t.s = 'a'", want: [][]int{{0, 1}}},
		{sql: "SELECT t.id, x FROM t, unnest(ARRAY[1, 2]) AS x WHERE t.s = 'a' ORDER BY x", want: [][]int{nil}},
		{sql: "INSERT INTO t (id, s, n, u, e) SELECT id + 100, s, n, u, NULL FROM t WHERE s = 'a'", want: [][]int{{0, 1, 2, 3}}},
		{sql: "UPDATE t SET u = 1 WHERE s = 'a'", want: [][]int{nil}},
		{sql: "DELETE FROM t WHERE s = 'a'", want: [][]int{nil}},
		{sql: "SELECT id FROM t WHERE s = 'a' ORDER BY id", paginated: true, want: [][]int{nil}},
	} {
		parsed, perr := syntax.Parse(c.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", c.sql, perr)
		}
		cat := oneTable{t: tbl}
		s, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: c.paginated})
		if err != nil {
			t.Fatalf("bind %q: %v", c.sql, err)
		}
		var got [][]int
		for _, scan := range Scans(Build(s.Statement)) {
			got = append(got, scan.Columns)
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("the columns of the scans of %s (paginated %t) = %v, want %v", c.sql, c.paginated, got, c.want)
		}
	}
}
