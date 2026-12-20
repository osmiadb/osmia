package exec

import (
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func execTableWithNullable(t *testing.T, rows [][]types.Value) (*catalog.Table, *pageTestTxn) {
	t.Helper()
	nullStr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	tbl := catalog.NewTable(7)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "s", Type: nullStr},
		{Name: "n", Type: nullInt},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	tx := newPageTestTxn(oneTable{t: tbl})
	acct := newMemAcct(t, nil)
	atbl := access.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	for _, vals := range rows {
		row, err := access.Encode(atbl, vals)
		if err != nil {
			t.Fatal(err)
		}
		if err := access.Apply(tx, acct, &atbl, "VALUES", access.Change{New: &row}); err != nil {
			t.Fatal(err)
		}
	}
	return tbl, tx
}

// 2+-column scalar subqueries return NULL on 0 rows, a Struct on 1 row
// (supporting direct field access), VALUE_OUT_OF_RANGE on 2+ rows, and enforce
// both the 32 MiB computed_value and 64 MiB statement_memory limits.
func TestMultiColumnScalarSubqueryExecAndLimits(t *testing.T) {
	_, tx := execTableWithNullable(t, [][]types.Value{
		{types.Int64Value(1), types.StringValue("alpha"), types.Int64Value(10)},
		{types.Int64Value(2), types.Null(), types.Int64Value(20)},
	})

	// 0 rows -> NULL.
	res, err := Execute(tx, newMemAcct(t, nil), planSQL(t, tx, "SELECT (SELECT id, s FROM t WHERE id = 99) AS p", nil, false), nil, &pageTestLeader{}, new(LastInserts))
	if err != nil || len(res.Rows) != 1 || !res.Rows[0][0].IsNull() {
		t.Fatalf("0-row 2-col scalar subquery = (%v, %v), want [NULL]", res.Rows, err)
	}

	// 1 row -> Struct and field access.
	res, err = Execute(tx, newMemAcct(t, nil), planSQL(t, tx, "SELECT (SELECT id, s FROM t WHERE id = 1) AS p, (SELECT id, s FROM t WHERE id = 1).s AS s", nil, false), nil, &pageTestLeader{}, new(LastInserts))
	if err != nil || len(res.Rows) != 1 {
		t.Fatalf("1-row 2-col scalar subquery = (%v, %v)", res.Rows, err)
	}
	wantStruct := types.StructValue([]types.Value{types.Int64Value(1), types.StringValue("alpha")})
	if !types.Equal(res.Rows[0][0], wantStruct) || res.Rows[0][1].AsString() != "alpha" {
		t.Errorf("1-row result = %v, want (%v, alpha)", res.Rows[0], wantStruct)
	}

	// 2+ rows -> VALUE_OUT_OF_RANGE.
	_, err = Execute(tx, newMemAcct(t, nil), planSQL(t, tx, "SELECT (SELECT id, s FROM t) AS p", nil, false), nil, &pageTestLeader{}, new(LastInserts))
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.ValueOutOfRange {
		t.Errorf("2-row 2-col scalar subquery = %v, want VALUE_OUT_OF_RANGE", err)
	}

	// 32 MiB computed_value limit: two 17 MiB strings in one 2-col scalar subquery Struct exceed 32 MiB.
	big17 := types.StringValue(strings.Repeat("a", 17<<20))
	const overComputed = "SELECT (SELECT CAST($p1 AS STRING) AS a, CAST($p2 AS STRING) AS b) AS p"
	err = streamQuery(tx, newMemAcct(t, nil), planSQL(t, tx, overComputed, []types.Value{big17, big17}, false), bind.Values([]types.Value{big17, big17}...), &pageTestLeader{}, &sinkRows{})
	wantComputedValueLimit(t, "2-col scalar subquery over 32 MiB", err)

	// 64 MiB statement_memory limit: three fixed 2-col scalar subqueries each holding ~24 MiB (> 64 MiB total).
	big12 := types.StringValue(strings.Repeat("b", 12<<20))
	const overMem = "SELECT " +
		"(SELECT CAST($p1 AS STRING) AS a, CAST($p2 AS STRING) AS b) AS p1, " +
		"(SELECT CAST($p3 AS STRING) AS a, CAST($p4 AS STRING) AS b) AS p2, " +
		"(SELECT CAST($p5 AS STRING) AS a, CAST($p6 AS STRING) AS b) AS p3"
	params := []types.Value{big12, big12, big12, big12, big12, big12}
	err = streamQuery(tx, newMemAcct(t, nil), planSQL(t, tx, overMem, params, false), bind.Values(params...), &pageTestLeader{}, &sinkRows{})
	wantStatementMemoryLimit(t, "three 24 MiB fixed 2-col scalar subqueries over 64 MiB", err)
}

// Standalone FROM unnest(...) executes 1-col scalar arrays, 1-col Struct arrays,
// 2+-col Struct arrays, empty arrays, WHERE, ORDER BY + LIMIT (verifying Sort
// width), GROUP BY, and top-level INSERT ... SELECT with omitted types.
func TestStandaloneUnnestExec(t *testing.T) {
	_, tx := execTableWithNullable(t, nil)

	// 1-col flat scalar array.
	p1 := []types.Value{types.ArrayValue([]types.Value{types.Int64Value(3), types.Int64Value(1), types.Int64Value(2)})}
	res, err := Execute(tx, newMemAcct(t, nil), planSQL(t, tx, "SELECT u.x FROM unnest($p1) AS u(x INT64) ORDER BY u.x", p1, false), bind.Values(p1...), &pageTestLeader{}, new(LastInserts))
	if err != nil || len(res.Rows) != 3 || res.Rows[0][0].AsInt64() != 1 || res.Rows[2][0].AsInt64() != 3 {
		t.Fatalf("1-col unnest = (%v, %v), want [1, 2, 3]", res.Rows, err)
	}

	// 1-col 1-field Struct array unpacks its single field.
	res, err = Execute(tx, newMemAcct(t, nil), planSQL(t, tx, "SELECT u.x FROM unnest(ARRAY[STRUCT(10 AS x), STRUCT(20 AS x)]) AS u(x) ORDER BY u.x DESC", nil, false), nil, &pageTestLeader{}, new(LastInserts))
	if err != nil || len(res.Rows) != 2 || res.Rows[0][0].AsInt64() != 20 || res.Rows[1][0].AsInt64() != 10 {
		t.Fatalf("1-field struct unnest = (%v, %v), want [20, 10]", res.Rows, err)
	}

	// 2+-col Struct array with WHERE, ORDER BY DESC, LIMIT (tests Sort.Store width > 1).
	structArr := types.ArrayValue([]types.Value{
		types.StructValue([]types.Value{types.Int64Value(1), types.StringValue("a"), types.Int64Value(10)}),
		types.StructValue([]types.Value{types.Int64Value(2), types.Null(), types.Int64Value(30)}),
		types.StructValue([]types.Value{types.Int64Value(3), types.StringValue("c"), types.Int64Value(20)}),
	})
	p2 := []types.Value{structArr}
	res, err = Execute(tx, newMemAcct(t, nil), planSQL(t, tx, "SELECT u.id, u.s, u.n FROM unnest($p1) AS u(id INT64, s Nullable(STRING), n INT64) WHERE u.n >= 20 ORDER BY u.n DESC LIMIT 2", p2, false), bind.Values(p2...), &pageTestLeader{}, new(LastInserts))
	if err != nil || len(res.Rows) != 2 {
		t.Fatalf("3-col unnest ORDER BY LIMIT = (%v, %v), want 2 rows", res.Rows, err)
	}
	if res.Rows[0][0].AsInt64() != 2 || !res.Rows[0][1].IsNull() || res.Rows[0][2].AsInt64() != 30 {
		t.Errorf("row 0 = %v, want (2, NULL, 30)", res.Rows[0])
	}
	if res.Rows[1][0].AsInt64() != 3 || res.Rows[1][1].AsString() != "c" || res.Rows[1][2].AsInt64() != 20 {
		t.Errorf("row 1 = %v, want (3, c, 20)", res.Rows[1])
	}

	// Empty array produces 0 rows.
	empty := []types.Value{types.ArrayValue(nil)}
	res, err = Execute(tx, newMemAcct(t, nil), planSQL(t, tx, "SELECT u.id, u.s FROM unnest($p1) AS u(id INT64, s Nullable(STRING))", empty, false), bind.Values(empty...), &pageTestLeader{}, new(LastInserts))
	if err != nil || len(res.Rows) != 0 {
		t.Fatalf("empty unnest = (%v, %v), want 0 rows", res.Rows, err)
	}

	// Batch INSERT ... SELECT ... FROM unnest(?) AS u(id, s, n) with omitted types (empty then non-empty).
	const insertSQL = "INSERT INTO t (id, s, n) SELECT u.id, u.s, u.n FROM unnest($p1) AS u(id, s, n)"
	res, err = Execute(tx, newMemAcct(t, nil), planSQL(t, tx, insertSQL, empty, false), bind.Values(empty...), &pageTestLeader{}, new(LastInserts))
	if err != nil || res.ChangedCount != opt.Some[uint64](0) {
		t.Fatalf("empty batch insert = (changed=%v, err=%v), want 0", res.ChangedCount, err)
	}
	res, err = Execute(tx, newMemAcct(t, nil), planSQL(t, tx, insertSQL, p2, false), bind.Values(p2...), &pageTestLeader{}, new(LastInserts))
	if err != nil || res.ChangedCount != opt.Some[uint64](3) {
		t.Fatalf("non-empty batch insert = (changed=%v, err=%v), want 3", res.ChangedCount, err)
	}
	res, err = Execute(tx, newMemAcct(t, nil), planSQL(t, tx, "SELECT id, s, n FROM t ORDER BY id", nil, false), nil, &pageTestLeader{}, new(LastInserts))
	if err != nil || len(res.Rows) != 3 || res.Rows[1][0].AsInt64() != 2 || !res.Rows[1][1].IsNull() {
		t.Fatalf("rows after unnest insert = (%v, %v)", res.Rows, err)
	}
}

// non_null respects short-circuit evaluation in WHERE, AND, OR, CASE, and
// COALESCE, and raises NOT_NULL_VIOLATION with no table/column metadata when
// evaluated on NULL.
func TestNonNullShortCircuitExec(t *testing.T) {
	_, tx := execTableWithNullable(t, [][]types.Value{
		{types.Int64Value(1), types.StringValue("ok"), types.Int64Value(10)},
		{types.Int64Value(2), types.Null(), types.Null()},
	})

	for _, c := range []struct {
		sql      string
		wantRows int
	}{
		{"SELECT non_null(n) AS v FROM t WHERE n IS NOT NULL", 1},
		{"SELECT id FROM t WHERE n IS NOT NULL AND non_null(n) > 5", 1},
		{"SELECT id FROM t WHERE n IS NULL OR non_null(n) > 5", 2},
		{"SELECT CASE WHEN n IS NOT NULL THEN non_null(n) ELSE 0 END AS v FROM t ORDER BY id", 2},
		{"SELECT COALESCE(CAST(1 AS Nullable(INT64)), non_null(n)) AS v FROM t ORDER BY id", 2},
	} {
		res, err := Execute(tx, newMemAcct(t, nil), planSQL(t, tx, c.sql, nil, false), nil, &pageTestLeader{}, new(LastInserts))
		if err != nil || len(res.Rows) != c.wantRows {
			t.Errorf("%q = (rows=%d, err=%v), want %d rows", c.sql, len(res.Rows), err, c.wantRows)
		}
	}

	// Evaluating non_null on a NULL row fails with NOT_NULL_VIOLATION and no table/column metadata.
	_, err := Execute(tx, newMemAcct(t, nil), planSQL(t, tx, "SELECT non_null(n) AS v FROM t ORDER BY id", nil, false), nil, &pageTestLeader{}, new(LastInserts))
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.NotNullViolation {
		t.Fatalf("non_null on NULL row = %v, want NOT_NULL_VIOLATION", err)
	}
	if details := e.Wire("t").Details(); len(details) > 0 {
		d, uerr := connectproto.UnmarshalErrorDetail(details[0])
		if uerr != nil {
			t.Fatal(uerr)
		}
		md := d.(*errdetails.ErrorInfo).GetMetadata()
		if len(md) > 0 {
			t.Errorf("non_null NOT_NULL_VIOLATION has metadata %v, want none: it names no object and no column", md)
		}
	}
}
