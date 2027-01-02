package exec

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// usedColumns is a Txn that keeps the columns that the statements use. It
// has no other method of a transaction.
type usedColumns struct {
	Txn
	use    txn.ColumnUse
	tables int
}

func (u *usedColumns) UseTable(catalog.ObjectID, string, string, dberr.Ident)                { u.tables++ }
func (u *usedColumns) UseType(catalog.ObjectID, string, string, dberr.Ident)                 {}
func (u *usedColumns) UseStream(catalog.ObjectID, string, string, dberr.Ident)               {}
func (u *usedColumns) UseQueue(catalog.ObjectID, string, string, dberr.Ident)                {}
func (u *usedColumns) UseSchedule(catalog.ObjectID, string, string, dberr.Ident)             {}
func (u *usedColumns) UseEvent(catalog.ObjectID, string, string, dberr.Ident)                {}
func (u *usedColumns) UseLink(catalog.ObjectID, catalog.LinkID, string, string, dberr.Ident) {}
func (u *usedColumns) DeferDDLCheck(func(catalog.Reader) error)                              {}

func (u *usedColumns) UseColumns(def *catalog.Table, schema, object string, _ dberr.Ident, use txn.ColumnUse) {
	if schema != "public" || object != "t" || def.ID != 7 {
		panic("the statement used another table than public.t")
	}
	u.use.Read = append(u.use.Read, use.Read...)
	u.use.Written = append(u.use.Written, use.Written...)
	u.use.Defaults = append(u.use.Defaults, use.Defaults...)
	u.use.Generated = append(u.use.Generated, use.Generated...)
}
func (u *usedColumns) UseStreamColumns(catalog.StreamRef, string, string, dberr.Ident, txn.ColumnUse) {
}
func (u *usedColumns) UseDeadLettersColumns(catalog.DeadLetters, string, string, dberr.Ident, txn.ColumnUse) {
}
func (u *usedColumns) UseEventColumns(catalog.EventRef, string, string, dberr.Ident, txn.ColumnUse) {
}

// A statement records the columns of its table that it reads: the columns
// that its expressions name, also through SELECT * and RETURNING, and the
// columns that the expressions of the generated columns that it computes
// read. It records each column that it writes by its name: the targets of
// an INSERT, of its DO UPDATE, and of an UPDATE. A DELETE writes no column.
// An INSERT also records the columns whose DEFAULT it uses, the columns
// that it leaves out but the generated ones, and an INSERT and an UPDATE
// record each generated column, whose expression they compute.
func TestAStatementUsesTheColumnsThatItNames(t *testing.T) {
	tbl := catalog.NewTable(7)
	for _, c := range []catalog.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "k", Type: types.Of(types.String)}, {Name: "v", Type: types.Of(types.Int64)}, {Name: "w", Type: types.Of(types.String)}, {Name: "g", Type: types.Of(types.Int64)}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	tbl.Columns[3].Default = &catalog.Expression{SQL: "'x'"}
	tbl.Columns[4].Generated = &catalog.Expression{SQL: "v * 2"}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	type ids = []catalog.ColumnID
	for _, c := range []struct {
		sql string
		use txn.ColumnUse
	}{
		{"SELECT v FROM t WHERE w = 'x'", txn.ColumnUse{Read: ids{3, 4}}},
		{"SELECT * FROM t", txn.ColumnUse{Read: ids{1, 2, 3, 4, 5}}},
		{"SELECT count(*) FROM t", txn.ColumnUse{}},
		{"UPDATE t SET v = 1 WHERE w = 'x'", txn.ColumnUse{Read: ids{3, 4}, Written: ids{3}, Generated: ids{5}}},
		{"INSERT INTO t (id, k, v, w) VALUES (1, 'a', 2, 'b') RETURNING w", txn.ColumnUse{Read: ids{3, 4}, Written: ids{1, 2, 3, 4}, Generated: ids{5}}},
		{"INSERT INTO t (id, k, v, w) VALUES (1, 'a', 2, 'b') ON CONFLICT (id) DO UPDATE SET w = 'c'", txn.ColumnUse{Read: ids{3}, Written: ids{1, 2, 3, 4, 4}, Generated: ids{5}}},
		{"INSERT INTO t (id, k) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET v = 3", txn.ColumnUse{Read: ids{3}, Written: ids{1, 2, 3}, Defaults: ids{3, 4}, Generated: ids{5}}},
		{"INSERT INTO t (id, k) SELECT id, k FROM t", txn.ColumnUse{Read: ids{1, 2, 3}, Written: ids{1, 2}, Defaults: ids{3, 4}, Generated: ids{5}}},
		{"DELETE FROM t WHERE k = 'a'", txn.ColumnUse{Read: ids{2}}},
	} {
		u := &usedColumns{}
		useTables(u, bindPlan(t, tbl, c.sql))
		slices.Sort(u.use.Read)
		if !slices.Equal(u.use.Read, c.use.Read) || !slices.Equal(u.use.Written, c.use.Written) || !slices.Equal(u.use.Defaults, c.use.Defaults) || !slices.Equal(u.use.Generated, c.use.Generated) {
			t.Errorf("%s: uses %+v, want %+v", c.sql, u.use, c.use)
		}
	}
}

// bindPlan returns the plan of the statement sql over the table tbl.
func bindPlan(t *testing.T, tbl *catalog.Table, sql string) plan.Plan {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	c := oneTable{t: tbl}
	s, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, bind.Request{})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	return plan.Build(s.Statement)
}
