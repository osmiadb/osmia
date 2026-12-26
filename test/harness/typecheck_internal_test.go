package harness

import (
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"maps"
	"math"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// The operations of typeScriptRequests, by their numbers in the history.
const (
	typeOpDDL = iota
	typeOpSetup
	typeOpOrderedRead
	typeOpRead
	typeOpUpdate
	typeOpRangeRead
	// typeScriptLen is the number of the operations of typeScriptRequests.
	typeScriptLen
)

// typeScriptRequests are requests that one worker sends one after the
// other, with values in forms that the server changes: -0 for 0, a DECIMAL
// with fewer digits after the point than its scale, a TIMESTAMP before 1970
// with a part of a microsecond, and the entries of a Map out of the order of
// their keys. The table kf has a FLOAT64 key, and the reads of kf are in its
// order.
func typeScriptRequests() []workload.TxOp {
	negZero := history.Float64Value(math.Copysign(0, -1))
	batch := func(steps ...history.Step) workload.TxOp {
		return workload.ExecuteTxOp("", steps...)
	}
	query := func(sql string, params ...history.Value) workload.TxOp {
		return workload.QueryStepOp("", history.Step{SQL: sql, Params: params})
	}
	ddlOp := batch(
		history.Step{SQL: workload.CreateMarkerTable},
		history.Step{SQL: "CREATE TABLE kf (k FLOAT64, v INT64, PRIMARY KEY (k))"},
		history.Step{SQL: "CREATE TABLE tv (k INT64, d DECIMAL(10, 2), s Struct(a INT64, b Nullable(STRING)), m Map(FLOAT64, STRING), ts TIMESTAMP, PRIMARY KEY (k))"},
	)
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(10), TTLSeconds: 0})
	ddlOp.Body = exDDL
	return []workload.TxOp{
		typeOpDDL: ddlOp,
		typeOpSetup: batch(
			history.Step{SQL: "INSERT INTO kf (k, v) VALUES ($p1, $p2), ($p3, $p4), ($p5, $p6)", Params: []history.Value{history.Float64Value(2.5), history.Int64Value(1), negZero, history.Int64Value(2), history.Float64Value(-1.5), history.Int64Value(3)}},
			history.Step{SQL: "INSERT INTO tv (k, d, s, m, ts) VALUES ($p1, $p2, $p3, $p4, $p5)", Params: []history.Value{
				history.Int64Value(1), history.DecimalValue("1.5"), history.StructValue(history.Int64Value(7), history.NullValue()),
				history.MapValue(history.MapEntry{Key: history.Float64Value(2.5), Value: history.StringValue("b")}, history.MapEntry{Key: negZero, Value: history.StringValue("a")}),
				history.TimestampValue(-1, 999999500),
			}},
			workload.MarkerStep(1),
		),
		typeOpOrderedRead: query("SELECT * FROM kf ORDER BY k"),
		typeOpRead:        query("SELECT * FROM tv"),
		typeOpUpdate:      batch(history.Step{SQL: "UPDATE tv SET d = $p1 WHERE k = $p2", Params: []history.Value{history.DecimalValue("+2.500"), history.Int64Value(1)}}, workload.MarkerStep(2)),
		typeOpRangeRead:   query("SELECT * FROM kf WHERE k >= $p1 AND k < $p2 ORDER BY k", negZero, history.Float64Value(3)),
	}
}

// typeScriptRun runs typeScriptRequests on a server, and returns the
// history, the commits, and the content of the Table / State layer that the
// server kept at its stop, with a copy of its map of the tables.
func typeScriptRun(t *testing.T) ([]history.Op, []history.Commit, history.Model) {
	t.Helper()
	ops, commits, state := runScript(t, typeScriptRequests(), slices.Repeat([]history.Outcome{history.OK}, typeScriptLen))
	state.Tables = maps.Clone(state.Tables)
	return ops, commits, state
}

// The row of tv after the setup, as the history has it.
const typeScriptRow = `[{"int64":1},{"decimal":"1.50"},{"struct":[{"int64":7},{"null":true}]},` +
	`{"map":[{"key":{"float64":0},"value":{"string":"a"}},{"key":{"float64":2.5},"value":{"string":"b"}}]},` +
	`{"timestamp":"1969-12-31T23:59:59.999999Z"}]`

func TestTheChecksFindNoViolationInTheTypeScript(t *testing.T) {
	ops, commits, state := typeScriptRun(t)
	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	vs = append(vs, check.CheckState(state, sqlmodel.DefaultTenantLayout())...)
	if len(vs) > 0 {
		t.Errorf("the checks reported %v on the type script, want none", vs)
	}
	if got := history.RowSet(ops[typeOpRead].Response.Results[0].Rows); !slices.Equal(got, []string{typeScriptRow}) {
		t.Errorf("the read of tv returned %v, want %s", got, typeScriptRow)
	}
	if got, want := history.RowSet(ops[typeOpRangeRead].Response.Results[0].Rows), []string{`[{"float64":0},{"int64":2}]`, `[{"float64":2.5},{"int64":1}]`}; !slices.Equal(got, want) {
		t.Errorf("the read of a range of kf from -0 returned %v, want %v", got, want)
	}
}

func TestCheckTransactionsReportsARowOutOfTheOrderOfOrderBy(t *testing.T) {
	ops, commits, _ := typeScriptRun(t)
	ops = slices.Clone(ops)
	q := ops[typeOpOrderedRead]
	res := q.Response.Results[0]
	if len(res.Rows) != 3 {
		t.Fatalf("the read of kf got %d rows, want 3", len(res.Rows))
	}
	res.Rows = slices.Clone(res.Rows)
	res.Rows[0], res.Rows[1] = res.Rows[1], res.Rows[0]
	q.Response = &history.Response{Results: []history.StepResult{res}}
	ops[typeOpOrderedRead] = q
	checkReports(t, ops, commits, "TX-3", "operation 2 returned its rows out of the order of its ORDER BY", `the row 0 with [{"float64":0}] comes before the row 1 with [{"float64":-1.5}]`)
}

// A read that returns a value in another form than the rules of its type
// give sees no committed state.
func TestCheckTransactionsReportsAReadOfAValueInAnotherForm(t *testing.T) {
	ops, commits, _ := typeScriptRun(t)
	for _, tc := range []struct {
		name  string
		col   int
		value history.Value
	}{
		{"a DECIMAL without the digits of its scale", 1, history.DecimalValue("1.5")},
		{"a field of a Struct that is not NULL", 2, history.StructValue(history.Int64Value(7), history.StringValue(""))},
		{"a Map out of the order of its keys", 3, history.MapValue(history.MapEntry{Key: history.Float64Value(2.5), Value: history.StringValue("b")}, history.MapEntry{Key: history.Float64Value(0), Value: history.StringValue("a")})},
		{"a key of -0", 3, history.MapValue(history.MapEntry{Key: history.Float64Value(math.Copysign(0, -1)), Value: history.StringValue("a")}, history.MapEntry{Key: history.Float64Value(2.5), Value: history.StringValue("b")})},
		{"a TIMESTAMP cut toward 0", 4, history.TimestampValue(0, 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops := slices.Clone(ops)
			q := ops[typeOpRead]
			res := q.Response.Results[0]
			row := slices.Clone(res.Rows[0])
			row[tc.col] = tc.value
			res.Rows = [][]history.Value{row}
			q.Response = &history.Response{Results: []history.StepResult{res}}
			ops[typeOpRead] = q
			checkReports(t, ops, commits, "TX-4", "the reads of operation 3 see no committed state")
		})
	}
}

func TestCheckTransactionsReportsAnEntryThatWritesAnotherDecimal(t *testing.T) {
	ops, commits, _ := typeScriptRun(t)
	commits = slices.Clone(commits)
	tv := tableAfter(t, commits, "tv")
	u := commitOf(t, commits, 2)
	commits[u] = editEntry(t, commits[u], func(mutations []logentry.Mutation) []logentry.Mutation {
		for i, eff := range mutations {
			p, ok := eff.(logentry.TablePut)
			if !ok || !catalog.RowSpan(tv.ID).Contains(p.Key) {
				continue
			}
			st, err := (codec.Table{TableRef: catalog.TableRef{Def: tv}}).DecodeStored(p.Key, p.Value)
			if err != nil {
				t.Fatal(err)
			}
			kv, err := st.Row(nil, codec.Every())
			if err != nil {
				t.Fatal(err)
			}
			row := kv.Values()
			d, err := decimal.Parse("2.49")
			if err != nil {
				t.Fatal(err)
			}
			row[1] = types.DecimalValue(d)
			if _, p.Value, err = (codec.Table{TableRef: catalog.TableRef{Def: tv}}).EncodeRow(row); err != nil {
				t.Fatal(err)
			}
			mutations[i] = p
		}
		return mutations
	})
	checkReports(t, ops, commits, "TX-3", "operation 4", `writes the row [{"int64":1}]`, `{"decimal":"2.49"}`, `{"decimal":"2.50"}`, "on the state before the entry")
}

// The row of a Struct with NULL in a field that does not allow NULL does not
// decode.
func TestCheckStateReportsANullInAFieldOfAStructThatDoesNotAllowNull(t *testing.T) {
	_, _, state := typeScriptRun(t)
	tv := tableOf(t, state, "tv")
	// A definition of tv in which the field a of s allows NULL writes the
	// row with NULL in a.
	loose := *tv
	loose.Columns = slices.Clone(tv.Columns)
	s := typestest.Must(types.StructOf([]types.Field{{Name: "a", Type: typestest.Nullable(types.Of(types.Int64))}, {Name: "b", Type: typestest.Nullable(types.Of(types.String))}}))
	var err error
	if loose.Columns[2].Type, _, err = s.GiveFieldIDs(0); err != nil {
		t.Fatal(err)
	}
	for key, value := range state.Tables {
		if !catalog.RowSpan(tv.ID).Contains([]byte(key)) {
			continue
		}
		st, err := (codec.Table{TableRef: catalog.TableRef{Def: tv}}).DecodeStored([]byte(key), []byte(value))
		if err != nil {
			t.Fatal(err)
		}
		kv, err := st.Row(nil, codec.Every())
		if err != nil {
			t.Fatal(err)
		}
		row := kv.Values()
		row[2] = types.StructValue([]types.Value{types.Null(), types.Null()})
		_, out, err := codec.Table{TableRef: catalog.TableRef{Def: &loose}}.EncodeRow(row)
		if err != nil {
			t.Fatal(err)
		}
		state.Tables[key] = string(out)
	}
	stateReports(t, check.CheckState(state, sqlmodel.DefaultTenantLayout()), "of the table tv does not decode")
}

// tableAfter returns the definition of the table name after the commits.
func tableAfter(t *testing.T, commits []history.Commit, name string) *catalog.Table {
	t.Helper()
	tbl, ok := tablesAfter(t, commits)[name]
	if !ok {
		t.Fatalf("the commits have no table %s", name)
	}
	return tbl
}
