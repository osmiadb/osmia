package exec

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// usedColumns is a Txn that keeps the columns that the statements use. It
// has no other method of a transaction.
type usedColumns struct {
	Txn
	read, written []catalog.ColumnID
	tables        int
}

func (u *usedColumns) UseTable(catalog.ObjectID, string, string) { u.tables++ }

func (u *usedColumns) UseColumns(def *catalog.Table, schema, object string, read, written []catalog.ColumnID) {
	if schema != "public" || object != "t" || def.ID != 7 {
		panic("the statement used another table than public.t")
	}
	u.read = append(u.read, read...)
	u.written = append(u.written, written...)
}

// A statement records the columns of its table that it reads: the columns
// that its expressions name, also through SELECT * and RETURNING, and each
// column that it writes by its name: the targets of an INSERT, of its DO
// UPDATE, and of an UPDATE. A DELETE writes no column.
func TestAStatementUsesTheColumnsThatItNames(t *testing.T) {
	tbl := catalog.NewTable(7)
	for _, c := range []catalog.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "k", Type: types.Of(types.String)}, {Name: "v", Type: types.Of(types.Int64)}, {Name: "w", Type: types.Of(types.String)}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql           string
		read, written []catalog.ColumnID
	}{
		{"SELECT v FROM t WHERE w = 'x'", []catalog.ColumnID{3, 4}, nil},
		{"SELECT * FROM t", []catalog.ColumnID{1, 2, 3, 4}, nil},
		{"SELECT count(*) FROM t", nil, nil},
		{"UPDATE t SET v = 1 WHERE w = 'x'", []catalog.ColumnID{4}, []catalog.ColumnID{3}},
		{"INSERT INTO t (id, k, v, w) VALUES (1, 'a', 2, 'b') RETURNING w", []catalog.ColumnID{4}, []catalog.ColumnID{1, 2, 3, 4}},
		{"INSERT INTO t (id, k, v, w) VALUES (1, 'a', 2, 'b') ON CONFLICT (id) DO UPDATE SET w = 'c'", nil, []catalog.ColumnID{1, 2, 3, 4, 4}},
		{"DELETE FROM t WHERE k = 'a'", []catalog.ColumnID{2}, nil},
	} {
		u := &usedColumns{}
		useTables(u, bindPlan(t, tbl, c.sql))
		slices.Sort(u.read)
		if !slices.Equal(u.read, c.read) || !slices.Equal(u.written, c.written) {
			t.Errorf("%s: reads %v and writes %v, want %v and %v", c.sql, u.read, u.written, c.read, c.written)
		}
	}
}
