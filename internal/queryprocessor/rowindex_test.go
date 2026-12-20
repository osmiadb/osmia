package queryprocessor

import (
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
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

// rowErrorsOf returns the input row and the reason of each RowError of res,
// as "<row>:<reason>".
func rowErrorsOf(res exec.Result) []string {
	out := make([]string, len(res.RowErrors))
	for i, re := range res.RowErrors {
		out[i] = strconv.Itoa(int(re.RowIndex)) + ":" + re.Reason.Reason()
	}
	return out
}

// With ON ROW ERROR SKIP, an INSERT writes the input rows that pass, and
// gives the input row and the error of each row that fails, in the order of
// the rows: a row that fails an expression, a CHECK constraint, the
// primary key, a unique constraint, or a link is skipped, also when it
// collides with a row that the statement wrote before it. RETURNING gives
// the rows that the statement wrote, with the positions of their input
// rows. A row that fails after it took an AUTO_INCREMENT number leaves the
// number unused, and last_insert_value() gives the last row that the
// statement wrote.
func TestOnRowErrorSkipWritesTheRowsThatPass(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l,
		step("CREATE TABLE p (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE t (id INT64, v INT64, code Nullable(STRING), seq INT64 AUTO_INCREMENT, parent Nullable(INT64), PRIMARY KEY (id), UNIQUE (code), INDEX (v), CONSTRAINT v_min CHECK (v >= 0), LINK pl (parent) TO p ENFORCED, INDEX (parent))"),
	)
	batch(t, l, step("INSERT INTO p (id) VALUES (1)"), step("INSERT INTO t (id, v, code) VALUES (100, 0, 'x')"))
	res := batch(t, l,
		step(`INSERT INTO t (id, v, code, parent) VALUES
			(1, 0, 'a', NULL), (2, -1, 'b', NULL), (100, 0, 'c', NULL), (3, 0, 'x', NULL),
			(4, CAST($p1 || '' AS INT64), 'd', NULL), (5, 0, 'e', 9), (6, 0, NULL, 1), (7, 0, 'a', NULL)
			ON ROW ERROR SKIP RETURNING id, seq`, types.StringValue("q")),
		step("SELECT last_insert_value(t.id) AS id, last_insert_value(t.seq) AS seq"),
	)
	got := res[0]
	if got.ChangedCount != opt.Some[uint64](2) || !slices.Equal(got.ReturnedRowIndices, []uint32{0, 6}) {
		t.Errorf("changed_count %v, returned rows %v, want 2 and [0 6]", got.ChangedCount, got.ReturnedRowIndices)
	}
	wantRows(t, "RETURNING", got, [][]types.Value{{i64(1), i64(2)}, {i64(6), i64(7)}})
	want := []string{"1:CHECK_VIOLATION", "2:UNIQUE_VIOLATION", "3:UNIQUE_VIOLATION", "4:INVALID_VALUE", "5:REFERENCE_VIOLATION", "7:UNIQUE_VIOLATION"}
	if g := rowErrorsOf(got); !slices.Equal(g, want) {
		t.Errorf("RowErrors %v, want %v", g, want)
	}
	for _, re := range got.RowErrors {
		if _, ok := re.Metadata["rowIndex"]; ok {
			t.Errorf("the RowError of the row %d has rowIndex in its metadata", re.RowIndex)
		}
		if re.Reason == reasons.ReferenceViolation && re.Metadata["link"] != "pl" {
			t.Errorf("the REFERENCE_VIOLATION of the row %d names the link %q, want pl", re.RowIndex, re.Metadata["link"])
		}
	}
	wantRows(t, "last_insert_value()", res[1], [][]types.Value{{i64(6), i64(7)}})
	wantRows(t, "the table", query(t, l, "SELECT id, code FROM t ORDER BY id"), [][]types.Value{{i64(1), types.StringValue("a")}, {i64(6), types.Null()}, {i64(100), types.StringValue("x")}})
	wantRows(t, "the index", query(t, l, "SELECT id FROM t WHERE v = 0 ORDER BY id"), [][]types.Value{{i64(1)}, {i64(6)}, {i64(100)}})

	// A statement whose rows all fail succeeds with no row, and keeps the
	// last_insert_value() of the transaction.
	res = batch(t, l,
		step("INSERT INTO t (id, v) VALUES (50, 0)"),
		step("INSERT INTO t (id, v) SELECT u.id, u.v FROM unnest($p1) AS u(id INT64, v INT64) ON ROW ERROR SKIP RETURNING id", types.ArrayValue([]types.Value{
			types.StructValue([]types.Value{i64(1), i64(0)}), types.StructValue([]types.Value{i64(51), i64(-1)}),
		})),
		step("SELECT last_insert_value(t.id) AS id"),
	)
	if res[1].ChangedCount != opt.Some[uint64](0) || len(res[1].Rows) != 0 || len(res[1].ReturnedRowIndices) != 0 || len(res[1].RowErrors) != 2 {
		t.Errorf("a statement whose rows all fail: changed_count %v, %d rows, returned rows %v, %d RowErrors, want 0, 0, [], 2", res[1].ChangedCount, len(res[1].Rows), res[1].ReturnedRowIndices, len(res[1].RowErrors))
	}
	wantRows(t, "last_insert_value() after no row", res[2], [][]types.Value{{i64(50)}})
}

// An INSERT whose input rows have positions gives the position of the input
// row of each row of RETURNING, with ON ROW ERROR SKIP and without it, also
// for one row of VALUES and when ON CONFLICT DO NOTHING skips a row. An
// INSERT ... SELECT from a table gives none. An error of one row of VALUES
// without ON ROW ERROR SKIP names no row.
func TestAnInsertReturnsThePositionsOfItsInputRows(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l, step("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
	for _, c := range []struct {
		sql    string
		params []types.Value
		want   []uint32
	}{
		{"INSERT INTO t (id) VALUES (1) RETURNING id", nil, []uint32{0}},
		{"INSERT INTO t (id) VALUES (1), (2), (3) ON CONFLICT DO NOTHING RETURNING id", nil, []uint32{1, 2}},
		{"INSERT INTO t (id) SELECT u.id FROM unnest($p1) AS u(id INT64) ON CONFLICT DO NOTHING RETURNING id", []types.Value{int64Array(3, 4, 1, 5)}, []uint32{1, 3}},
		{"INSERT INTO t (id) SELECT id + 10 FROM t RETURNING id", nil, nil},
		{"INSERT INTO t (id) VALUES (100)", nil, nil},
	} {
		res := batch(t, l, step(c.sql, c.params...))[0]
		if !slices.Equal(res.ReturnedRowIndices, c.want) || c.want == nil && res.ReturnedRowIndices != nil {
			t.Errorf("%s: returned rows %v, want %v", c.sql, res.ReturnedRowIndices, c.want)
		}
	}
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("INSERT INTO t (id) VALUES (1)")}, nil, nil)
	wantReason(t, "a row of VALUES that collides", err, reasons.UniqueViolation)
	if got, ok := errMeta(t, err)["rowIndex"]; ok {
		t.Errorf("the error of one row of VALUES has the rowIndex %q", got)
	}
}

// With ON ROW ERROR SKIP, an INSERT checks the link of each row when it
// writes the row: a row may name a row of the table before the statement,
// a row that an earlier row of the statement wrote, or itself, and a row
// that names a later row fails. Without ON ROW ERROR SKIP, the statement
// checks the links after its last row, so the same rows pass.
func TestOnRowErrorSkipChecksTheLinksOfEachRowInOrder(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l,
		step("CREATE TABLE s (id INT64, parent Nullable(INT64), PRIMARY KEY (id), LINK sp (parent) TO s ENFORCED, INDEX (parent))"),
		step("CREATE TABLE s2 (id INT64, parent Nullable(INT64), PRIMARY KEY (id), LINK sp (parent) TO s2 ENFORCED, INDEX (parent))"),
	)
	batch(t, l, step("INSERT INTO s (id) VALUES (10)"), step("INSERT INTO s2 (id) VALUES (10)"))
	const rows = " (id, parent) VALUES (1, 10), (2, 1), (3, 3), (4, 5), (5, 1)"
	res := batch(t, l, step("INSERT INTO s"+rows+" ON ROW ERROR SKIP"))[0]
	if res.ChangedCount != opt.Some[uint64](4) || !slices.Equal(rowErrorsOf(res), []string{"3:REFERENCE_VIOLATION"}) {
		t.Errorf("changed_count %v, RowErrors %v, want 4 and [3:REFERENCE_VIOLATION]", res.ChangedCount, rowErrorsOf(res))
	}
	if res := batch(t, l, step("INSERT INTO s2"+rows))[0]; res.ChangedCount != opt.Some[uint64](5) {
		t.Errorf("without ON ROW ERROR SKIP: changed_count %v, want 5", res.ChangedCount)
	}
}

// With ON ROW ERROR SKIP, an INSERT whose expressions read a subquery
// evaluates every input row on the state at the start of the statement, so
// the rows that the statement writes do not change what a later row reads.
// The RowErrors of the evaluation and of the writes come in the order of
// the rows. Without ON ROW ERROR SKIP, a row of VALUES reads the rows of
// the statement before it.
func TestOnRowErrorSkipEvaluatesTheRowsBeforeItWritesThem(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l, step("CREATE TABLE t (id INT64, n INT64, PRIMARY KEY (id), CONSTRAINT n_max CHECK (n < 10))"))
	batch(t, l, step("INSERT INTO t (id, n) VALUES (1, 0)"))
	const c = "(SELECT count(*) FROM t)"
	res := batch(t, l, step("INSERT INTO t (id, n) VALUES (1, "+c+"), (2, "+c+" / 0), (3, "+c+"), (4, "+c+" + 9) ON ROW ERROR SKIP RETURNING id, n"))[0]
	wantRows(t, "VALUES with a subquery", res, [][]types.Value{{i64(3), i64(1)}})
	if want := []string{"0:UNIQUE_VIOLATION", "1:DIVISION_BY_ZERO", "3:CHECK_VIOLATION"}; !slices.Equal(rowErrorsOf(res), want) {
		t.Errorf("RowErrors %v, want %v", rowErrorsOf(res), want)
	}
	res = batch(t, l, step("INSERT INTO t (id, n) SELECT u.id, "+c+" FROM unnest($p1) AS u(id INT64) ON ROW ERROR SKIP RETURNING id, n", int64Array(5, 1, 6)))[0]
	wantRows(t, "unnest with a subquery", res, [][]types.Value{{i64(5), i64(2)}, {i64(6), i64(2)}})
	if !slices.Equal(res.ReturnedRowIndices, []uint32{0, 2}) || !slices.Equal(rowErrorsOf(res), []string{"1:UNIQUE_VIOLATION"}) {
		t.Errorf("returned rows %v, RowErrors %v, want [0 2] and [1:UNIQUE_VIOLATION]", res.ReturnedRowIndices, rowErrorsOf(res))
	}
	res = batch(t, l, step("INSERT INTO t (id, n) VALUES (7, "+c+"), (8, "+c+") RETURNING id, n"))[0]
	wantRows(t, "VALUES with a subquery without ON ROW ERROR SKIP", res, [][]types.Value{{i64(7), i64(4)}, {i64(8), i64(5)}})
}

// With ON ROW ERROR SKIP, an INSERT ... ON CONFLICT checks the row that it
// would insert before it looks for a conflict, so a row that fails its
// CHECK constraint is a RowError also when DO NOTHING would leave it. DO
// UPDATE changes a row once: a later row that conflicts with it fails with
// the UNIQUE_VIOLATION of the key of ON CONFLICT, before WHERE, and the
// first change stays. A row for which WHERE does not hold changes nothing
// and is no RowError, so a later row may change the row. A row whose change
// breaks a constraint after SET leaves the row of the table as it was.
func TestOnRowErrorSkipWithOnConflict(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l, step("CREATE TABLE u (id INT64, code STRING, v INT64, PRIMARY KEY (id), UNIQUE (code), CONSTRAINT v_min CHECK (v >= 0))"))
	batch(t, l, step("INSERT INTO u (id, code, v) VALUES (1, 'a', 50), (2, 'b', 0)"))
	for _, c := range []struct {
		sql      string
		count    uint64
		returned []uint32
		errs     []string
	}{
		{"INSERT INTO u (id, code, v) VALUES (1, 'z', 0), (1, 'z', -1), (3, 'c', 0) ON CONFLICT DO NOTHING ON ROW ERROR SKIP RETURNING id", 1, []uint32{2}, []string{"1:CHECK_VIOLATION"}},
		{"INSERT INTO u (id, code, v) VALUES (1, 'a', 60), (1, 'a', 70) ON CONFLICT (id) DO UPDATE SET v = excluded.v WHERE excluded.v < 100 ON ROW ERROR SKIP RETURNING id", 1, []uint32{0}, []string{"1:UNIQUE_VIOLATION"}},
		{"INSERT INTO u (id, code, v) VALUES (2, 'b', 7), (2, 'b', 8) ON CONFLICT (id) DO UPDATE SET v = excluded.v WHERE excluded.v > 7 ON ROW ERROR SKIP RETURNING id", 1, []uint32{1}, nil},
		{"INSERT INTO u (id, code, v) VALUES (1, 'a', 10), (1, 'a', 200) ON CONFLICT (id) DO UPDATE SET v = excluded.v - 100 ON ROW ERROR SKIP RETURNING id", 1, []uint32{1}, []string{"0:CHECK_VIOLATION"}},
		{"INSERT INTO u (id, code, v) VALUES (1, 'a', 0) ON CONFLICT (id) DO UPDATE SET code = 'b' ON ROW ERROR SKIP RETURNING id", 0, []uint32{}, []string{"0:UNIQUE_VIOLATION"}},
	} {
		res := batch(t, l, step(c.sql))[0]
		if res.ChangedCount != opt.Some(c.count) || !slices.Equal(res.ReturnedRowIndices, c.returned) || !slices.Equal(rowErrorsOf(res), c.errs) {
			t.Errorf("%s: changed_count %v, returned rows %v, RowErrors %v, want %d, %v, %v", c.sql, res.ChangedCount, res.ReturnedRowIndices, rowErrorsOf(res), c.count, c.returned, c.errs)
		}
	}
	wantRows(t, "the table", query(t, l, "SELECT id, code, v FROM u ORDER BY id"), [][]types.Value{
		{i64(1), types.StringValue("a"), i64(100)}, {i64(2), types.StringValue("b"), i64(8)}, {i64(3), types.StringValue("c"), i64(0)},
	})
	wantRows(t, "the unique constraint", query(t, l, "SELECT id FROM u WHERE code = 'a'"), [][]types.Value{{i64(1)}})
	res := batch(t, l, step("INSERT INTO u (id, code, v) VALUES (3, 'c', 1), (3, 'c', 2) ON CONFLICT (code) DO UPDATE SET v = excluded.v ON ROW ERROR SKIP"))[0]
	if len(res.RowErrors) != 1 || res.RowErrors[0].Metadata["constraint"] != "_code_key" {
		t.Errorf("the second change of a row on the unique constraint gives %v, want a RowError that names _code_key", res.RowErrors)
	}
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("INSERT INTO u (id, code, v) VALUES (1, 'a', 1), (1, 'a', 2) ON CONFLICT (id) DO UPDATE SET v = excluded.v")}, nil, nil)
	wantReason(t, "a second change without ON ROW ERROR SKIP", err, reasons.InvalidRequest)
}

// An INSERT with ON ROW ERROR SKIP agrees with a model that inserts each
// input row alone, in its own transaction, in the order of the rows: the
// rows that pass, the reason of each row that fails, the positions of the
// rows of RETURNING, and the rows of the table are the same. The input rows
// are random, with values from small sets, so that they collide on the
// primary key and on the unique constraint, name rows that exist or do not,
// and fail their CHECK constraint and their expressions.
func TestOnRowErrorSkipAgreesWithOneRowAtATime(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	const def = " (id INT64, code Nullable(STRING), v INT64, parent Nullable(INT64), PRIMARY KEY (id), UNIQUE (code), INDEX (v), CONSTRAINT v_min CHECK (v >= 0), LINK lp (parent) TO %s ENFORCED, INDEX (parent))"
	batch(t, l, step("CREATE TABLE oa"+strings.ReplaceAll(def, "%s", "oa")), step("CREATE TABLE ob"+strings.ReplaceAll(def, "%s", "ob")))
	const unnest = " (id, code, v, parent) SELECT u.id, u.code, CAST(u.v AS INT64), u.parent FROM unnest($p1) AS u(id INT64, code Nullable(STRING), v STRING, parent Nullable(INT64))"
	for seed := range uint64(8) {
		r := rand.New(rand.NewPCG(seed, 0x6f7261636c65))
		base := int64(seed) * 100
		elems := make([]types.Value, 16)
		for i := range elems {
			code, parent := types.Null(), types.Null()
			if k := r.IntN(5); k > 0 {
				code = types.StringValue(strconv.FormatInt(base, 10) + string(rune('a'+k)))
			}
			if r.IntN(2) == 0 {
				parent = i64(base + 1 + int64(r.IntN(12)))
			}
			v := []string{"0", "0", "1", "1", "-1", "x"}[r.IntN(6)]
			elems[i] = types.StructValue([]types.Value{i64(base + 1 + int64(r.IntN(12))), code, types.StringValue(v), parent})
		}
		res := batch(t, l, step("INSERT INTO oa"+unnest+" ON ROW ERROR SKIP RETURNING id", types.ArrayValue(elems)))[0]
		var wantErrs []string
		var wantReturned []uint32
		for i, e := range elems {
			_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("INSERT INTO ob"+unnest, types.ArrayValue([]types.Value{e}))}, nil, nil)
			if err != nil {
				e, ok := errors.AsType[*dberr.Error](err)
				if !ok {
					t.Fatalf("seed %d: the row %d alone = %v", seed, i, err)
				}
				wantErrs = append(wantErrs, strconv.Itoa(i)+":"+e.Reason().Reason())
				continue
			}
			wantReturned = append(wantReturned, uint32(i))
		}
		if got := rowErrorsOf(res); !slices.Equal(got, wantErrs) || !slices.Equal(res.ReturnedRowIndices, wantReturned) || res.ChangedCount != opt.Some(uint64(len(wantReturned))) {
			t.Errorf("seed %d: RowErrors %v, returned rows %v, changed_count %v, want %v, %v, %d", seed, got, res.ReturnedRowIndices, res.ChangedCount, wantErrs, wantReturned, len(wantReturned))
		}
		in := " WHERE id > " + strconv.FormatInt(base, 10) + " AND id < " + strconv.FormatInt(base+100, 10) + " ORDER BY id"
		a, b := query(t, l, "SELECT id, code, v, parent FROM oa"+in), query(t, l, "SELECT id, code, v, parent FROM ob"+in)
		wantRows(t, "seed "+strconv.FormatUint(seed, 10), a, b.Rows)
		if len(wantErrs) == 0 || len(wantReturned) == 0 {
			t.Errorf("seed %d: %d rows fail and %d pass, want both", seed, len(wantErrs), len(wantReturned))
		}
	}
}
