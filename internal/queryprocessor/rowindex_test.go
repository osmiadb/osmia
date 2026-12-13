package queryprocessor

import (
	"math"
	"strconv"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// int64Array returns the Array of the INT64 values of ids.
func int64Array(values ...int64) types.Value {
	elems := make([]types.Value, len(values))
	for i, v := range values {
		elems[i] = types.Int64Value(v)
	}
	return types.ArrayValue(elems)
}

// An INSERT ... SELECT gives last_insert_value() its last row after it
// wrote them all, also when its query is a direct FROM unnest(<parameter>)
// that it writes as the query gives it, and with ON CONFLICT: the query
// reads the row of the statement before, and never a row of the statement
// itself.
func TestAnInsertSelectGivesLastInsertValueAfterItsLastRow(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l, step("CREATE TABLE t (id INT64, prev Nullable(INT64), PRIMARY KEY (id))"))
	for i, sql := range []string{
		"INSERT INTO t (id, prev) SELECT u.id, last_insert_value(t.id) FROM unnest($p1) AS u(id INT64)",
		"INSERT INTO t (id, prev) SELECT u.id, last_insert_value(t.id) FROM unnest($p1) AS u(id INT64) WHERE u.id > 0",
		"INSERT INTO t (id, prev) SELECT u.id, last_insert_value(t.id) FROM unnest($p1) AS u(id INT64) ON CONFLICT (id) DO NOTHING",
		"INSERT INTO t (id, prev) SELECT u.id, last_insert_value(t.id) FROM unnest($p1) AS u(id INT64) WHERE u.id > 0 ON CONFLICT (id) DO NOTHING",
	} {
		base := int64(100 * (i + 1))
		batch(t, l,
			step("INSERT INTO t (id) VALUES ($p1)", i64(base)),
			step(sql, int64Array(base+1, base+2)),
		)
		got := query(t, l, "SELECT id, prev FROM t WHERE id > "+strconv.FormatInt(base, 10)+" AND id < "+strconv.FormatInt(base+100, 10)+" ORDER BY id")
		wantRows(t, sql, got, [][]types.Value{{i64(base + 1), i64(base)}, {i64(base + 2), i64(base)}})
	}
}

// An error of one input row of a multi-row VALUES, or of a query that gives
// one row for each element of the array of a parameter, names the row by
// rowIndex, counted from 0: with ON CONFLICT and without it, when the
// statement binds, when it checks its parameters, and when it checks the
// links of its rows after the last row. A query with an aggregate function
// gives no row for each element, so its errors have no rowIndex; a query
// with a subquery still does.
func TestAnErrorOfAnInputRowNamesItsRow(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l,
		step("CREATE TABLE p (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id), CONSTRAINT v_min CHECK (v >= 0))"),
		step("CREATE TABLE c (id INT64, p INT64, PRIMARY KEY (id), LINK p_link (p) TO p ENFORCED, INDEX (p))"),
	)
	batch(t, l, step("INSERT INTO p (id) VALUES (1)"), step("INSERT INTO t (id, v) VALUES (50, 0)"))
	pair := func(id int64, v types.Value) types.Value {
		return types.StructValue([]types.Value{types.Int64Value(id), v})
	}
	pairs := func(elems ...types.Value) types.Value { return types.ArrayValue(elems) }
	const direct = "INSERT INTO t (id, v) SELECT u.id, u.v FROM unnest($p1) AS u(id INT64, v INT64)"
	for _, c := range []struct {
		sql    string
		params []types.Value
		reason reasons.Error
		row    int
	}{
		{"INSERT INTO t (id, v) VALUES (1, 0), ('x', 0)", nil, reasons.TypeMismatch, 1},
		{"INSERT INTO t (id, v) VALUES ('x', 0)", nil, reasons.TypeMismatch, -1},
		{"INSERT INTO t (id, v) VALUES (1, 0), ($p1, 0)", []types.Value{types.StringValue("x")}, reasons.TypeMismatch, 1},
		{"INSERT INTO t (id, v) VALUES ($p1, 0), ($p2, 0) ON CONFLICT (id) DO NOTHING", []types.Value{types.Int64Value(1), types.StringValue("x")}, reasons.TypeMismatch, 1},
		{"INSERT INTO t (id, v) VALUES ($p1, 0)", []types.Value{types.StringValue("x")}, reasons.TypeMismatch, -1},
		{"INSERT INTO t (id, v) VALUES (1, 0), (2, 0), (3, -1) ON CONFLICT (id) DO NOTHING", nil, reasons.CheckViolation, 2},
		{"INSERT INTO t (id, v) VALUES (20, 0), (50, 1) ON CONFLICT (id) DO UPDATE SET v = -1", nil, reasons.CheckViolation, 1},
		{direct + " ON CONFLICT (id) DO NOTHING", []types.Value{pairs(pair(5, types.Int64Value(0)), pair(6, types.Int64Value(-1)))}, reasons.CheckViolation, 1},
		{"INSERT INTO t (id, v) SELECT u.id, u.v FROM unnest($p1) AS u(id INT64, v INT64) WHERE u.id > 0 ON CONFLICT (id) DO NOTHING", []types.Value{pairs(pair(5, types.Int64Value(0)), pair(6, types.Int64Value(-1)))}, reasons.CheckViolation, -1},
		{"INSERT INTO c (id, p) VALUES (1, 1), (2, 9) ON CONFLICT (id) DO NOTHING", nil, reasons.ReferenceViolation, 1},
		{"INSERT INTO c (id, p) SELECT u.id, u.p FROM unnest($p1) AS u(id INT64, p INT64) ON CONFLICT (id) DO NOTHING", []types.Value{pairs(pair(1, types.Int64Value(1)), pair(2, types.Int64Value(1)), pair(3, types.Int64Value(9)))}, reasons.ReferenceViolation, 2},
		{direct, []types.Value{pairs(pair(7, types.Int64Value(0)), pair(8, types.StringValue("x")))}, reasons.TypeMismatch, 1},
		{direct, []types.Value{pairs(pair(7, types.Int64Value(0)), pair(8, types.Int64Value(0)), types.Null())}, reasons.InvalidValue, 2},
		{"INSERT INTO t (id, v) SELECT u.id + 1, 0 FROM unnest($p1) AS u(id INT64)", []types.Value{int64Array(30, math.MaxInt64)}, reasons.ValueOutOfRange, 1},
		{"INSERT INTO t (id, v) SELECT u.id + 1, 0 FROM unnest($p1) AS u(id INT64) ON CONFLICT (id) DO NOTHING", []types.Value{int64Array(30, math.MaxInt64)}, reasons.ValueOutOfRange, 1},
		{direct + " WHERE u.id > 0", []types.Value{pairs(pair(7, types.Int64Value(0)), pair(8, types.StringValue("x")))}, reasons.TypeMismatch, -1},
		{"INSERT INTO t (id, v) SELECT count(*), -1 FROM unnest($p1) AS u(id INT64)", []types.Value{int64Array()}, reasons.CheckViolation, -1},
		{"INSERT INTO t (id, v) SELECT count(*), 0 FROM unnest($p1) AS u(id INT64)", []types.Value{types.ArrayValue([]types.Value{types.Int64Value(1), types.Null()})}, reasons.InvalidValue, -1},
		{"INSERT INTO t (id, v) SELECT u.id, (SELECT 0) FROM unnest($p1) AS u(id INT64)", []types.Value{int64Array(9, 9)}, reasons.UniqueViolation, 1},
		{"INSERT INTO t (id, v) SELECT u.id, (SELECT 0) FROM unnest($p1) AS u(id INT64)", []types.Value{int64Array(10, 11, 1, 12)}, reasons.UniqueViolation, -2},
	} {
		if c.row == -2 {
			batch(t, l, step("INSERT INTO t (id, v) VALUES (1, 0)"))
			c.row = 2
		}
		_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step(c.sql, c.params...)}, nil, nil)
		wantReason(t, c.sql, err, c.reason)
		want := ""
		if c.row >= 0 {
			want = strconv.Itoa(c.row)
		}
		if got := errMeta(t, err)["rowIndex"]; got != want {
			t.Errorf("%s: rowIndex = %q, want %q", c.sql, got, want)
		}
	}
}
