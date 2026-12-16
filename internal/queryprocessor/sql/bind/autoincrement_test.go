package bind

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// An AUTO_INCREMENT column has the type INT64 or UINT64, does not allow
// NULL, and is not the column of TENANT KEY. Another one fails with
// INVALID_REQUEST. A table can have more than one.
func TestAnAutoIncrementColumnIsAnIntegerWithoutNull(t *testing.T) {
	var n int
	cat := oneTable{t: items(t), reads: &n}
	for _, c := range []struct {
		sql  string
		want reasons.Error
		// auto names the AUTO_INCREMENT columns of the table.
		auto []string
	}{
		{"CREATE TABLE u (id INT64 AUTO_INCREMENT, PRIMARY KEY (id))", reasons.Error{}, []string{"id"}},
		{"CREATE TABLE u (id INT64, n UINT64 AUTO_INCREMENT, m INT64 AUTO_INCREMENT, PRIMARY KEY (id))", reasons.Error{}, []string{"n", "m"}},
		{"CREATE TABLE u (tn tk_string, id INT64 AUTO_INCREMENT, PRIMARY KEY (tn, id)) TENANT KEY (tn)", reasons.Error{}, []string{"id"}},
		{"CREATE TABLE u (id INT64, n STRING AUTO_INCREMENT, PRIMARY KEY (id))", reasons.InvalidRequest, nil},
		{"CREATE TABLE u (id INT64, n DECIMAL(10, 0) AUTO_INCREMENT, PRIMARY KEY (id))", reasons.InvalidRequest, nil},
		{"CREATE TABLE u (id INT64, n Nullable(INT64) AUTO_INCREMENT, PRIMARY KEY (id))", reasons.InvalidRequest, nil},
		{"CREATE TABLE u (tn tk_int64 AUTO_INCREMENT, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)", reasons.InvalidRequest, nil},
	} {
		s, err := bindIn(t, c.sql, cat, cat)
		if got := reasonOf(err); got != c.want {
			t.Errorf("%s: %v, want %q", c.sql, err, c.want.Reason())
			continue
		}
		if err != nil {
			continue
		}
		var auto []string
		for _, col := range s.(*CreateTable).Def.Columns {
			if col.AutoIncrement {
				auto = append(auto, col.Name)
			}
		}
		if !slices.Equal(auto, c.auto) {
			t.Errorf("%s: the AUTO_INCREMENT columns are %v, want %v", c.sql, auto, c.auto)
		}
	}
}

// The argument of last_insert_value() is a column of a table, written as
// <table>.<column> or <namespace>.<table>.<column>, and the call has the type
// of the column. Another argument fails with INVALID_REQUEST, and a table or
// a column that does not exist with OBJECT_NOT_FOUND.
func TestLastInsertValueNamesAColumnOfATable(t *testing.T) {
	var n int
	cat := oneTable{t: items(t), reads: &n}
	for sql, want := range map[string]reasons.Error{
		"SELECT last_insert_value(t.id) AS v":          {},
		"SELECT last_insert_value(public.t.name) AS v": {},
		"SELECT last_insert_value(id) AS v":            reasons.InvalidRequest,
		"SELECT last_insert_value(1) AS v":             reasons.InvalidRequest,
		"SELECT last_insert_value(a.b.c.d) AS v":       reasons.InvalidRequest,
		"SELECT last_insert_value(u.id) AS v":          reasons.ObjectNotFound,
		"SELECT last_insert_value(t.nope) AS v":        reasons.ObjectNotFound,
		"SELECT last_insert_value(nope.t.id) AS v":     reasons.ObjectNotFound,
	} {
		s, err := bindIn(t, sql, cat, cat)
		if got := reasonOf(err); got != want {
			t.Errorf("%s: %v, want %q", sql, err, want.Reason())
			continue
		}
		if err != nil {
			continue
		}
		wantType := types.Of(types.String)
		if sql == "SELECT last_insert_value(t.id) AS v" {
			wantType = types.Of(types.Int64)
		}
		if got := s.(*Select).Items[0].typ; !got.Equal(wantType) {
			t.Errorf("%s: the call has the type %s, want %s", sql, got, wantType)
		}
	}
}

// counted returns the table t of the tests of SET AUTO_INCREMENT: n, u, and
// q are AUTO_INCREMENT columns of the types INT64, UINT64, and the nominal
// type seq_no over UINT64, and name is not one.
func counted(t *testing.T) *catalog.Table {
	t.Helper()
	seq := types.NominalOf(types.NominalTarget{ID: 104, Schema: "public", Name: "seq_no"}, types.Of(types.Uint64))
	tbl := catalog.NewTable(7)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "n", Type: types.Of(types.Int64), AutoIncrement: true},
		{Name: "u", Type: types.Of(types.Uint64), AutoIncrement: true},
		{Name: "q", Type: seq, AutoIncrement: true},
		{Name: "name", Type: types.Of(types.String)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
		tbl.Columns[len(tbl.Columns)-1].AutoIncrement = c.AutoIncrement
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// SET AUTO_INCREMENT names an AUTO_INCREMENT column of a table. Its
// expression has the type of the column: a literal, NULL, and a bare
// parameter take the type, also a nominal type, and an expression of
// another type fails with TYPE_MISMATCH, also the base type of a nominal
// type. A column without AUTO_INCREMENT, a view of the namespace system,
// and a request with a tenant on a table without a tenant column fail with
// INVALID_REQUEST, and a table or a column that does not exist with
// OBJECT_NOT_FOUND.
func TestSetAutoIncrementTakesAValueOfTheTypeOfTheColumn(t *testing.T) {
	var n int
	cat := oneTable{t: counted(t), reads: &n}
	for _, c := range []struct {
		sql   string
		want  reasons.Error
		param string
	}{
		{"SET AUTO_INCREMENT ON t (n) = 5", reasons.Error{}, ""},
		{"SET AUTO_INCREMENT ON public.t (n) = NULL", reasons.Error{}, ""},
		{"SET AUTO_INCREMENT ON t (n) = $p", reasons.Error{}, "INT64"},
		{"SET AUTO_INCREMENT ON t (u) = $p", reasons.Error{}, "UINT64"},
		{"SET AUTO_INCREMENT ON t (q) = 5", reasons.Error{}, ""},
		{"SET AUTO_INCREMENT ON t (q) = $p", reasons.Error{}, "public.seq_no"},
		{"SET AUTO_INCREMENT ON t (q) = CAST(5 AS UINT64)", reasons.TypeMismatch, ""},
		{"SET AUTO_INCREMENT ON t (n) = CAST(5 AS UINT64)", reasons.TypeMismatch, ""},
		{"SET AUTO_INCREMENT ON t (u) = CAST(5 AS INT64)", reasons.TypeMismatch, ""},
		{"SET AUTO_INCREMENT ON t (n) = 'x'", reasons.TypeMismatch, ""},
		{"SET AUTO_INCREMENT ON t (name) = 5", reasons.InvalidRequest, ""},
		{"SET AUTO_INCREMENT ON t (nope) = 5", reasons.ObjectNotFound, ""},
		{"SET AUTO_INCREMENT ON nope (n) = 5", reasons.ObjectNotFound, ""},
		{"SET AUTO_INCREMENT ON system.tables (n) = 5", reasons.InvalidRequest, ""},
	} {
		b, err := bindInBound(t, c.sql, cat, cat)
		if got := reasonOf(err); got != c.want {
			t.Errorf("%s: %v, want %q", c.sql, err, c.want.Reason())
			continue
		}
		if err != nil || c.param == "" {
			continue
		}
		if len(b.Params) != 1 || b.Params[0].Type.NonNull().String() != c.param {
			t.Errorf("%s: the parameters are %+v, want one of the type %s", c.sql, b.Params, c.param)
		}
	}
	tn, err := tenant.Of(900, types.StringValue("a"), "")
	if err != nil {
		t.Fatal(err)
	}
	p, perr := syntax.Parse("SET AUTO_INCREMENT ON t (n) = 5")
	if perr != nil {
		t.Fatal(perr)
	}
	if _, err := Bind(p, Catalog{Uses: cat, Reads: cat}, Request{Scope: ScopeOf(tn)}); reasonOf(err) != reasons.InvalidRequest {
		t.Errorf("SET AUTO_INCREMENT with a tenant on a table without a tenant column: %v, want INVALID_REQUEST", err)
	}
}
