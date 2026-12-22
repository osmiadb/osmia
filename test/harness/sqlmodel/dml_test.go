package sqlmodel_test

import (
	"errors"
	"math"
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// The object IDs of the tables of the tests of the writes.
const (
	idW   catalog.ObjectID = 300
	idPar catalog.ObjectID = 301
	idTen catalog.ObjectID = 302
)

// rulesState returns a state of the table par (id), with the row 1, and of
// the table w (k, x, n, g, r): x does not allow NULL and has CHECK (x >= 0),
// n is UNIQUE, g is generated as x * 2, and r has a link with ENFORCED to
// par. It also has the table ten of the tenant type h_tenant (g, k).
func rulesState(t *testing.T) *sqlmodel.State {
	t.Helper()
	par := catalog.NewTable(idPar)
	pid := must(par.AddColumn("id", types.Of(types.Int64)))
	if err := par.SetPrimaryKey("par_pk", []catalog.ColumnID{pid}); err != nil {
		t.Fatal(err)
	}
	w := catalog.NewTable(idW)
	k := must(w.AddColumn("k", types.Of(types.Int64)))
	must(w.AddColumn("x", types.Of(types.Int64)))
	n := must(w.AddColumn("n", nullable(t, types.Of(types.Int64))))
	must(w.AddColumn("g", nullable(t, types.Of(types.Int64))))
	w.Columns[3].Generated = &catalog.Expression{SQL: "x * 2"}
	r := must(w.AddColumn("r", nullable(t, types.Of(types.Int64))))
	if err := w.SetPrimaryKey("w_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	must(w.AddUnique("w_n", []catalog.ColumnID{n}))
	must(w.AddCheck("w_x", catalog.Expression{SQL: "x >= 0"}))
	must(w.AddLink(catalog.Link{Name: "parent", Columns: []catalog.ColumnID{r}, TargetTable: idPar, TargetSchema: catalog.PublicName, TargetName: "par", Enforced: true}))
	ten := catalog.NewTable(idTen)
	tenantType := types.NominalOf(types.NominalTarget{ID: ids.ObjectID(sqlmodel.TenantType), Schema: catalog.PublicName, Name: sqlmodel.TenantTypeName, IsTenant: true}, types.Of(types.String))
	g := must(ten.AddColumn("g", tenantType))
	tk := must(ten.AddColumn("k", types.Of(types.Int64)))
	if err := ten.SetPrimaryKey("ten_pk", []catalog.ColumnID{tk}); err != nil {
		t.Fatal(err)
	}
	ten.TenantColumn, ten.TenantType = g, ids.TenantTypeID(sqlmodel.TenantType)
	c := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	for name, tbl := range map[string]*catalog.Table{"par": par, "w": w, "ten": ten} {
		if err := c.PutTable(name, tbl); err != nil {
			t.Fatal(err)
		}
	}
	st := sqlmodel.NewState(c)
	if err := st.Put(idPar, []sqlmodel.Value{history.Int64Value(1)}); err != nil {
		t.Fatal(err)
	}
	return st
}

// exec binds sql with params against the catalog of the state of tx, and
// runs it.
func exec(t *testing.T, tx *sqlmodel.Tx, st *sqlmodel.State, sql string, params ...sqlmodel.Value) (*sqlmodel.Result, error) {
	t.Helper()
	b, err := sqlmodel.Bind(st.Catalog(), parse(t, sql), params)
	if err != nil {
		t.Fatalf("Bind %q: %v", sql, err)
	}
	return tx.Run(b)
}

func failsOf(err error) sqlmodel.Failures {
	var fe *sqlmodel.FailError
	if !errors.As(err, &fe) {
		return 0
	}
	return fe.Fails
}

func TestOnRowErrorSkipSkipsEachRowThatBreaksARule(t *testing.T) {
	st := rulesState(t)
	tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
	i64 := history.Int64Value
	res, err := exec(t, tx, st, "INSERT INTO w (k, x, n, r) VALUES "+
		"(1, 1, NULL, NULL), (2, NULL, NULL, NULL), (1, 5, NULL, NULL), (3, -1, NULL, NULL), (4, 2, NULL, 9), (5, 3, 7, 1), (6, 4, 7, NULL) "+
		"ON ROW ERROR SKIP RETURNING k, g")
	if err != nil {
		t.Fatal(err)
	}
	o := res.Outcomes
	if !slices.Equal(o.Returned, []uint32{0, 5}) || o.ChangedCount != opt.Some[uint64](2) {
		t.Errorf("the statement wrote the input rows %v, changed_count %v, want [0 5] and Some(2)", o.Returned, o.ChangedCount)
	}
	want := map[int]sqlmodel.Failures{1: sqlmodel.FailNotNull, 2: sqlmodel.FailUnique, 3: sqlmodel.FailCheck, 4: sqlmodel.FailReference, 6: sqlmodel.FailUnique}
	if !reflect.DeepEqual(o.Failed, want) {
		t.Errorf("the skipped rows = %v, want %v", o.Failed, want)
	}
	if o.Column[1] != "x" || o.Link[4] != "parent" {
		t.Errorf("the column of the NOT NULL row is %q and the link of the reference %q, want x and parent", o.Column[1], o.Link[4])
	}
	if wantRows := [][]sqlmodel.Value{{i64(1), i64(2)}, {i64(5), i64(6)}}; !reflect.DeepEqual(res.Rows, wantRows) {
		t.Errorf("RETURNING gives %v, want the generated column of the written rows %v", res.Rows, wantRows)
	}
	got := history.StepResult{ChangedCount: 2, ReturnedRowIndices: []uint32{0, 5}, RowErrors: []history.RowError{
		{RowIndex: 1, Reason: reasons.NotNullViolation.Reason(), Metadata: map[string]string{reasons.MetadataColumn.Name(): "x"}},
		{RowIndex: 2, Reason: reasons.UniqueViolation.Reason()},
		{RowIndex: 3, Reason: reasons.CheckViolation.Reason()},
		{RowIndex: 4, Reason: reasons.ReferenceViolation.Reason(), Metadata: map[string]string{reasons.MetadataLink.Name(): "parent"}},
		{RowIndex: 6, Reason: reasons.UniqueViolation.Reason()},
	}}
	if d := o.Diff(got); d != "" {
		t.Errorf("the result of the server that the model gives differs: %s", d)
	}
	got.ReturnedRowIndices = []uint32{5, 0}
	if d := o.Diff(got); d == "" {
		t.Error("returned_row_indices in another order passes")
	}
	got.ReturnedRowIndices, got.RowErrors = []uint32{0, 5}, got.RowErrors[1:]
	if d := o.Diff(got); d == "" {
		t.Error("a result that writes the row of NULL passes")
	}
}

func TestAStatementWithoutSkipFailsWithTheErrorOfARow(t *testing.T) {
	st := rulesState(t)
	for sql, want := range map[string]sqlmodel.Failures{
		"INSERT INTO w (k, x) VALUES (1, 1), (1, 2)":          sqlmodel.FailUnique,
		"INSERT INTO w (k, x) VALUES (1, -1)":                 sqlmodel.FailCheck,
		"INSERT INTO w (k, x, r) VALUES (1, 1, 9)":            sqlmodel.FailReference,
		"INSERT INTO w (k, x, n) VALUES (1, 1, 5), (2, 1, 5)": sqlmodel.FailUnique,
	} {
		_, err := exec(t, sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}), st, sql)
		if failsOf(err)&want == 0 {
			t.Errorf("%s = %v, want an error of %s", sql, err, want)
		}
	}
	tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
	if _, err := exec(t, tx, st, "INSERT INTO w (k, x, r) VALUES (1, 1, 1)"); err != nil {
		t.Fatal(err)
	}
	if _, err := exec(t, tx, st, "DELETE FROM par WHERE id = 1"); failsOf(err)&sqlmodel.FailDependents == 0 {
		t.Errorf("a DELETE of a row that a link names = %v, want DEPENDENTS_EXIST", err)
	}
}

func TestTheWritesOfATransactionReadEachOther(t *testing.T) {
	st := rulesState(t)
	tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
	i64 := history.Int64Value
	if _, err := exec(t, tx, st, "INSERT INTO w (k, x) VALUES (1, 1), (2, 2)"); err != nil {
		t.Fatal(err)
	}
	res, err := exec(t, tx, st, "UPDATE w SET x = x + 10 WHERE k = $p1 RETURNING g", i64(1))
	if err != nil {
		t.Fatal(err)
	}
	if want := [][]sqlmodel.Value{{i64(22)}}; !reflect.DeepEqual(res.Rows, want) {
		t.Errorf("UPDATE ... RETURNING g = %v, want the generated column of the new row %v", res.Rows, want)
	}
	res, err = exec(t, tx, st, "INSERT INTO w (k, x) VALUES (2, 5), (3, 6) ON CONFLICT (k) DO UPDATE SET x = excluded.x + w.x RETURNING k, x")
	if err != nil {
		t.Fatal(err)
	}
	if want := [][]sqlmodel.Value{{i64(2), i64(7)}, {i64(3), i64(6)}}; !reflect.DeepEqual(res.Rows, want) {
		t.Errorf("ON CONFLICT DO UPDATE ... RETURNING = %v, want %v", res.Rows, want)
	}
	if _, err := exec(t, tx, st, "DELETE FROM w WHERE x > 6"); err != nil {
		t.Fatal(err)
	}
	res, err = exec(t, tx, st, "SELECT k, x FROM w ORDER BY k")
	if err != nil {
		t.Fatal(err)
	}
	if want := [][]sqlmodel.Value{{i64(3), i64(6)}}; !reflect.DeepEqual(res.Rows, want) {
		t.Errorf("the rows after the writes = %v, want %v", res.Rows, want)
	}
	if err := st.Apply(tx.Changes()); err != nil {
		t.Fatal(err)
	}
	if rows := must(st.Rows(idW, "")); len(rows) != 1 {
		t.Errorf("the state after the changes has %d rows of w, want 1", len(rows))
	}
}

func TestBindRefusesTheWritesThatTheRulesOfTheTableForbid(t *testing.T) {
	st := rulesState(t)
	for _, sql := range []string{
		"INSERT INTO w (k, x, g) VALUES (1, 1, 2)",
		"UPDATE w SET g = 1",
		"INSERT INTO w (k, x) VALUES (1, 1) ON CONFLICT (k) DO UPDATE SET k = 2",
		"INSERT INTO w (k, x) VALUES (1, 1) ON CONFLICT (x) DO NOTHING",
	} {
		if _, err := sqlmodel.Bind(st.Catalog(), parse(t, sql), nil); !sqlmodel.NotRun(err) {
			t.Errorf("Bind %q = %v, want a form that the model does not run", sql, err)
		}
	}
}

func TestATenantFillsTheTenantColumnThatAnInsertLeavesOut(t *testing.T) {
	st := rulesState(t)
	tx := sqlmodel.NewTx(st, "tenant-a", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
	if _, err := exec(t, tx, st, "INSERT INTO ten (k) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	other := sqlmodel.NewTx(tx, "tenant-b", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
	res, err := exec(t, other, st, "SELECT k FROM ten")
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 0 {
		t.Errorf("another tenant reads %v, want no row", res.Rows)
	}
	every := sqlmodel.NewTx(tx, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
	res, err = exec(t, every, st, "SELECT g, k FROM ten")
	if err != nil {
		t.Fatal(err)
	}
	if want := [][]sqlmodel.Value{{history.StringValue("tenant-a"), history.Int64Value(1)}}; !reflect.DeepEqual(res.Rows, want) {
		t.Errorf("a read of every tenant = %v, want the row of the tenant %v", res.Rows, want)
	}
}

// An EMIT fills the column of TENANT KEY that it leaves out with the tenant
// of its transaction. An EMIT ASYNC INTO takes no tenant from its
// transaction: its receiver is the value of that column alone, so a row
// that leaves the column out has NULL in it, and breaks its NOT NULL.
func TestEmitAsyncTakesNoTenantFromItsTransaction(t *testing.T) {
	st := rulesState(t)
	for _, c := range []struct {
		sql    string
		failed bool
	}{
		{"EMIT INTO ten (k) VALUES (1)", false},
		{"EMIT ASYNC INTO ten (k) VALUES (1)", true},
		{"EMIT ASYNC INTO ten (g, k) VALUES ('b', 1)", false},
	} {
		b, err := sqlmodel.Bind(st.Catalog(), parse(t, c.sql), nil)
		if err != nil {
			t.Fatalf("Bind %q: %v", c.sql, err)
		}
		rows, err := sqlmodel.NewTx(st, "a", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Emit(b)
		if err != nil {
			t.Fatalf("Emit %q: %v", c.sql, err)
		}
		if len(rows) != 1 || rows[0].Failed != c.failed {
			t.Errorf("Emit %q in a transaction of the tenant a = %+v, want one row that fails %t", c.sql, rows, c.failed)
		}
	}
}

// ORDER BY and LIMIT of an UPDATE and of a DELETE choose the rows that the
// statement writes, and RETURNING gives them in the order of ORDER BY. SET
// and CHECK run on the chosen rows alone: x - 3 breaks the CHECK of x on
// each row that the statement does not choose. AS gives the row a name in
// place of the name of the table. LIMIT 0 writes nothing. A LIMIT whose
// rows ORDER BY does not decide is a form that the model does not run.
func TestOrderByAndLimitChooseTheRowsOfAWrite(t *testing.T) {
	st := rulesState(t)
	i64 := history.Int64Value
	start := func() *sqlmodel.Tx {
		tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
		if _, err := exec(t, tx, st, "INSERT INTO w (k, x) VALUES (1, 4), (2, 3), (3, 2), (4, 1), (5, 1)"); err != nil {
			t.Fatal(err)
		}
		return tx
	}
	for _, tc := range []struct {
		sql  string
		rows [][]sqlmodel.Value
		left []int64
	}{
		{"UPDATE w AS a SET x = a.x - 3 ORDER BY a.x DESC LIMIT 1 RETURNING a.k, a.x", [][]sqlmodel.Value{{i64(1), i64(1)}}, []int64{1, 2, 3, 4, 5}},
		{"UPDATE w SET x = x + 1 WHERE k > 1 ORDER BY x, k DESC LIMIT $p1 RETURNING k", [][]sqlmodel.Value{{i64(5)}, {i64(4)}, {i64(3)}}, []int64{1, 2, 3, 4, 5}},
		{"DELETE FROM w ORDER BY k DESC LIMIT 2 RETURNING k", [][]sqlmodel.Value{{i64(5)}, {i64(4)}}, []int64{1, 2, 3}},
		{"DELETE FROM w AS d WHERE d.x = 1 LIMIT 2 RETURNING d.k", [][]sqlmodel.Value{{i64(4)}, {i64(5)}}, []int64{1, 2, 3}},
		{"UPDATE w SET x = x - 9 LIMIT 0 RETURNING k", nil, []int64{1, 2, 3, 4, 5}},
	} {
		tx := start()
		res, err := exec(t, tx, st, tc.sql, i64(3))
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
			continue
		}
		if !reflect.DeepEqual(res.Rows, tc.rows) {
			t.Errorf("%s returns %v, want %v", tc.sql, res.Rows, tc.rows)
		}
		got, err := exec(t, tx, st, "SELECT k FROM w ORDER BY k")
		if err != nil {
			t.Fatal(err)
		}
		var left []int64
		for _, r := range got.Rows {
			left = append(left, *r[0].Int64)
		}
		if !slices.Equal(left, tc.left) {
			t.Errorf("after %s the rows are %v, want %v", tc.sql, left, tc.left)
		}
	}
	if _, err := exec(t, start(), st, "UPDATE w SET x = x - 3 ORDER BY x DESC LIMIT 3"); failsOf(err)&sqlmodel.FailCheck == 0 {
		t.Errorf("an UPDATE whose chosen row breaks the CHECK = %v, want CHECK_VIOLATION", err)
	}
	for _, sql := range []string{
		"UPDATE w SET x = 0 ORDER BY x LIMIT 1",
		"DELETE FROM w LIMIT 1",
	} {
		if _, err := exec(t, start(), st, sql); !sqlmodel.NotRun(err) {
			t.Errorf("%s = %v, want a form that the model does not run", sql, err)
		}
	}
	if _, err := sqlmodel.Bind(st.Catalog(), parse(t, "UPDATE w AS a SET x = 1 WHERE w.k = 1"), nil); err == nil {
		t.Error("an UPDATE with AS that reads the row by the name of its table binds")
	}
}

func TestSameStoredValueAndNoOpWriteElision(t *testing.T) {
	str := history.StringValue
	j := history.JSONValue
	i64 := history.Int64Value
	f64 := history.Float64Value
	negZero := math.Copysign(0, -1)
	if !math.Signbit(negZero) {
		t.Fatal("negZero is not IEEE 754 -0.0")
	}

	for _, c := range []struct {
		name      string
		a, b      sqlmodel.Value
		want      bool
		wantSameV bool
	}{
		{"null eq", history.NullValue(), history.NullValue(), true, true},
		{"float64 -0 vs 0", f64(negZero), f64(0.0), true, true},
		{"json 1 vs 1.0", j(`{"a":1}`), j(`{"a":1.0}`), false, true},
		{"json -0 vs 0", j(`-0`), j(`0`), false, true},
		{"json key order and whitespace", j(`{"b": 2, "a": 1}`), j(`{"a":1,"b":2}`), true, true},
		{"struct json 1 vs 1.0", history.StructValue(j(`{"a":1}`)), history.StructValue(j(`{"a":1.0}`)), false, true},
		{"map json 1 vs 1.0", history.MapValue(history.MapEntry{Key: str("k"), Value: j(`{"a":1}`)}), history.MapValue(history.MapEntry{Key: str("k"), Value: j(`{"a":1.0}`)}), false, true},
		{"array struct json -0 vs 0", history.ArrayValue(history.StructValue(j(`-0`))), history.ArrayValue(history.StructValue(j(`0`))), false, true},
	} {
		if got := sqlmodel.SameStoredValue(c.a, c.b); got != c.want {
			t.Errorf("%s: SameStoredValue = %v, want %v", c.name, got, c.want)
		}
		if got := sqlmodel.SameValue(c.a, c.b); got != c.wantSameV {
			t.Errorf("%s: SameValue = %v, want %v", c.name, got, c.wantSameV)
		}
	}

	const idDoc catalog.ObjectID = 350
	doc := catalog.NewTable(idDoc)
	dk := must(doc.AddColumn("k", types.Of(types.Int64)))
	must(doc.AddColumn("j", types.Of(types.JSON)))
	if err := doc.SetPrimaryKey("doc_pk", []catalog.ColumnID{dk}); err != nil {
		t.Fatal(err)
	}
	c := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	if err := c.PutTable("doc", doc); err != nil {
		t.Fatal(err)
	}
	st := sqlmodel.NewState(c)
	tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})

	ins, err := exec(t, tx, st, `INSERT INTO doc (k, j) VALUES (1, JSON '{"b":2,"a":1}'), (2, JSON '{"a":1}')`)
	if err != nil {
		t.Fatal(err)
	}
	if ins.MatchedCount.IsSome() || ins.ChangedCount != opt.Some[uint64](2) || ins.Outcomes.ChangedCount != opt.Some[uint64](2) || ins.Outcomes.MatchedCount.IsSome() {
		t.Fatalf("INSERT counts = %+v outcomes=%+v", ins, ins.Outcomes)
	}

	// Unchanged row 1 (reordered keys + whitespace) emits no Write; JSON 1 -> 1.0 on row 2 emits a Write.
	upd, err := exec(t, tx, st, `UPDATE doc SET j = CASE WHEN k = 1 THEN JSON '{"a": 1, "b": 2}' ELSE JSON '{"a": 1.0}' END ORDER BY k RETURNING k`)
	if err != nil {
		t.Fatal(err)
	}
	if upd.MatchedCount != opt.Some[uint64](2) || upd.ChangedCount != opt.Some[uint64](1) {
		t.Errorf("UPDATE counts = (m=%v c=%v), want (Some(2) Some(1))", upd.MatchedCount, upd.ChangedCount)
	}
	if len(upd.Writes) != 1 || *upd.Writes[0].New[0].Int64 != 2 {
		t.Errorf("UPDATE Writes = %+v, want only row k=2", upd.Writes)
	}
	if want := [][]sqlmodel.Value{{i64(1)}, {i64(2)}}; !reflect.DeepEqual(upd.Rows, want) {
		t.Errorf("UPDATE RETURNING = %v, want %v", upd.Rows, want)
	}

	// DO UPDATE: row 1 unchanged (matched=1, changed=0), row 2 changed (matched=1, changed=1), row 3 inserted (changed=1).
	up, err := exec(t, tx, st, `INSERT INTO doc (k, j) VALUES (1, JSON '{"a": 1, "b": 2}'), (2, JSON '{"a":2}'), (3, JSON '{"a":3}') ON CONFLICT (k) DO UPDATE SET j = excluded.j RETURNING k`)
	if err != nil {
		t.Fatal(err)
	}
	if up.MatchedCount != opt.Some[uint64](2) || up.ChangedCount != opt.Some[uint64](2) {
		t.Errorf("DO UPDATE counts = (m=%v c=%v), want (Some(2) Some(2))", up.MatchedCount, up.ChangedCount)
	}
	if up.Outcomes.MatchedCount != opt.Some[uint64](2) || up.Outcomes.ChangedCount != opt.Some[uint64](2) || !slices.Equal(up.Outcomes.Returned, []uint32{0, 1, 2}) {
		t.Errorf("DO UPDATE outcomes = %+v, want matched=Some(2) changed=Some(2) returned=[0 1 2]", up.Outcomes)
	}
	if len(up.Writes) != 2 {
		t.Errorf("DO UPDATE Writes = %d, want 2 (rows 2 and 3)", len(up.Writes))
	}

	// Duplicate target after unchanged DO UPDATE row still fails (strict) and skips (ON ROW ERROR SKIP).
	if _, err := exec(t, tx, st, `INSERT INTO doc (k, j) VALUES (1, JSON '{"b":2,"a":1}'), (1, JSON '{"a":9}') ON CONFLICT (k) DO UPDATE SET j = excluded.j`); failsOf(err)&sqlmodel.FailRequest == 0 {
		t.Errorf("duplicate after unchanged DO UPDATE strict = %v, want INVALID_REQUEST", err)
	}
	skip, err := exec(t, tx, st, `INSERT INTO doc (k, j) VALUES (1, JSON '{"b":2,"a":1}'), (1, JSON '{"a":9}') ON CONFLICT (k) DO UPDATE SET j = excluded.j ON ROW ERROR SKIP RETURNING k`)
	if err != nil {
		t.Fatal(err)
	}
	if skip.Outcomes.MatchedCount != opt.Some[uint64](1) || skip.Outcomes.ChangedCount != opt.Some[uint64](0) || skip.Outcomes.Failed[1] != sqlmodel.FailUnique {
		t.Errorf("duplicate after unchanged DO UPDATE SKIP outcomes = %+v", skip.Outcomes)
	}
	if len(skip.Writes) != 0 {
		t.Errorf("unchanged DO UPDATE SKIP Writes = %d, want 0", len(skip.Writes))
	}
}
