package bind

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
