package conformance

import (
	"fmt"
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file create Append-Only tables, append rows to them with
// INSERT and structured AppendBatch, and read, truncate, purge, and drop
// them.

// The Append-Only table of the tests of this file: the facts of the orders
// of each tenant.
const createOrderFacts = "CREATE APPEND ONLY TABLE order_facts (tenant_id STRING, occurred_at TIMESTAMP, order_id INT64, amount INT64, note Nullable(STRING), TENANT KEY (tenant_id), TIME INDEX (occurred_at), INDEX (order_id), CHECK (amount >= 0))"

// orderFactsColumns are the columns of the table order_facts.
var orderFactsColumns = []*osmiav1.Column{
	{Name: "tenant_id", Type: "STRING"},
	{Name: "occurred_at", Type: "TIMESTAMP"},
	{Name: "order_id", Type: "INT64"},
	{Name: "amount", Type: "INT64"},
	{Name: "note", Type: "Nullable(STRING)"},
}

// daySeconds is the number of the seconds of a day.
const daySeconds = 86_400

// epochAt returns the TIMESTAMP value sec seconds after the Unix epoch.
func epochAt(sec int64) *osmiav1.Value { return timestampValue(sec, 0) }

// orderFact returns a row of the table order_facts at sec seconds after the
// Unix epoch, with no note.
func orderFact(tenant string, sec, order, amount int64) *osmiav1.Row {
	return values(stringValue(tenant), epochAt(sec), int64Value(order), int64Value(amount), nullValue())
}

// appendBatch returns a structured AppendBatch of the rows rows of the
// columns columns to the table table.
func appendBatch(table string, columns []string, rows ...*osmiav1.Row) *osmiav1.AppendBatch {
	return &osmiav1.AppendBatch{Table: table, Columns: columns, Rows: rows}
}

// appendFailure returns want with appendIndex set to i, and rowIndex set to
// row when row is not negative.
func appendFailure(want failure, i, row int) failure {
	want.metadata = maps.Clone(want.metadata)
	if want.metadata == nil {
		want.metadata = map[string]string{}
	}
	want.metadata["appendIndex"] = strconv.Itoa(i)
	if row >= 0 {
		want.metadata["rowIndex"] = strconv.Itoa(row)
	}
	return want
}

// The failures of the requests of the tests of this file.
var (
	invalidRequest = failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
	typeMismatch   = failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH"}
)

// An INSERT appends rows to an Append-Only table: from VALUES, with the
// DEFAULT of a column that it does not name and the tenant ID of the
// transaction in the tenant column, and from a query. RETURNING returns the
// rows, and last_insert_value() reads the last one. A SELECT in the same
// transaction, a later transaction, and a Query read the rows of the tenant,
// also after a restart of a server that keeps its data on the disk, and a
// transaction of another tenant reads none of them.
func TestAnInsertAppendsRowsThatLaterReadsSee(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createOrderFacts))
			res := cl.batchIn(t, "t1",
				sqlStep("INSERT INTO order_facts (occurred_at, order_id, amount) VALUES (?, 1, 10), (?, 2, 20)", epochAt(daySeconds), epochAt(3*daySeconds)),
				sqlStep("SELECT * FROM order_facts ORDER BY order_id"),
				sqlStep("INSERT INTO order_facts (occurred_at, order_id, amount, note) SELECT occurred_at + INTERVAL '1 hour', order_id + 10, amount + 1, 'copy' FROM order_facts WHERE order_id = 2 RETURNING order_id, note"),
				sqlStep("SELECT last_insert_value(order_facts.order_id) AS last"),
			)
			if res[0].GetCount() != 2 {
				t.Errorf("the INSERT has the count %d, want 2", res[0].GetCount())
			}
			want := []*osmiav1.Row{orderFact("t1", daySeconds, 1, 10), orderFact("t1", 3*daySeconds, 2, 20)}
			checkResult(t, "the SELECT after the INSERT", res[1], orderFactsColumns, want, true)
			checkResult(t, "INSERT ... SELECT ... RETURNING", res[2], []*osmiav1.Column{{Name: "order_id", Type: "INT64"}, {Name: "note", Type: "Nullable(STRING)"}}, []*osmiav1.Row{values(int64Value(12), stringValue("copy"))}, true)
			checkResult(t, "last_insert_value()", res[3], []*osmiav1.Column{{Name: "last", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(12))}, true)
			copied := values(stringValue("t1"), epochAt(3*daySeconds+3600), int64Value(12), int64Value(21), stringValue("copy"))
			want = append(want, copied)
			cl.checkIn(t, "t1", "SELECT * FROM order_facts", orderFactsColumns, want, false)
			cl.checkIn(t, "t2", "SELECT * FROM order_facts", orderFactsColumns, nil, false)
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				cl.checkIn(t, "t1", "SELECT * FROM order_facts", orderFactsColumns, want, false)
			}
		},
	})
}

// CREATE APPEND ONLY TABLE declares exactly one TIME INDEX on a TIMESTAMP
// column that does not allow NULL and is not generated. An Append-Only table
// has no primary key, no unique constraint, no AUTO_INCREMENT column, no
// REF column, and no TTL of a column, and no REF points to it. Its INDEX
// takes a scalar with an order other than BOOL, and not the column of TIME
// INDEX. Its TTL adds an INTERVAL literal of at least one day to the column
// of TIME INDEX. A standard table has no TIME INDEX. A failed statement
// creates no table.
func TestCreateAppendOnlyTableChecksItsDeclarations(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE products (id INT64, PRIMARY KEY (id))"))
			for _, tc := range []struct {
				sql  string
				want failure
			}{
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP)", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, at2 TIMESTAMP, TIME INDEX (at), TIME INDEX (at2))", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at Nullable(TIMESTAMP), TIME INDEX (at))", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at DATE, TIME INDEX (at))", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (base TIMESTAMP, at TIMESTAMP AS (base) STORED, TIME INDEX (at))", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, id INT64, TIME INDEX (at), PRIMARY KEY (id))", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, id INT64, TIME INDEX (at), UNIQUE (id))", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, n INT64 AUTO_INCREMENT, TIME INDEX (at))", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, p INT64, TIME INDEX (at), LINK p_link (p) TO products)", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, memo STRING TTL at + INTERVAL '30 days' SET '', TIME INDEX (at))", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, b BOOL, TIME INDEX (at), INDEX (b))", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, tags Array(STRING), TIME INDEX (at), INDEX (tags))", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, doc JSON, TIME INDEX (at), INDEX (doc))", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, TIME INDEX (at), INDEX (at))", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, n INT64, TIME INDEX (at), INDEX (n), INDEX (n))", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, other TIMESTAMP, TIME INDEX (at)) TTL other + INTERVAL '2 days'", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, TIME INDEX (at)) TTL at", invalidRequest},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, TIME INDEX (at)) TTL at + INTERVAL '23 hours'", invalidValue},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, TIME INDEX (at)) TTL at + INTERVAL '-2 days'", invalidValue},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, TIME INDEX (at)) TTL at + 5", failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "66"}}},
				{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, _n INT64, TIME INDEX (at))", invalidValue},
				{"CREATE TABLE f (id INT64, at TIMESTAMP, TIME INDEX (at), PRIMARY KEY (id))", invalidRequest},
			} {
				cl.execDDLFails(t, tc.want, sqlStep(tc.sql))
			}
			cl.execDDL(t, sqlStep("CREATE APPEND ONLY TABLE facts (at TIMESTAMP, n INT64, TIME INDEX (at)) TTL at + INTERVAL '1 day'"))
			cl.execDDLFails(t, invalidRequest, sqlStep("CREATE TABLE refs (id INT64, f TIMESTAMP, PRIMARY KEY (id), LINK f_link (f) TO facts)"))
			cl.checkBoth(t, "SELECT table_name, table_kind, time_index_column, ttl_interval FROM system.tables ORDER BY table_name", nil,
				[]*osmiav1.Column{{Name: "table_name", Type: "STRING"}, {Name: "table_kind", Type: "STRING"}, {Name: "time_index_column", Type: "Nullable(STRING)"}, {Name: "ttl_interval", Type: "Nullable(INTERVAL)"}},
				[]*osmiav1.Row{
					values(stringValue("facts"), stringValue("APPEND_ONLY"), stringValue("at"), intervalValue(daySeconds, 0)),
					values(stringValue("products"), stringValue("STANDARD"), nullValue(), nullValue()),
				}, true)
		},
	})
}

// UPDATE, DELETE, INSERT ... ON CONFLICT, and the DML of IN BACKGROUND do
// not change an Append-Only table.
func TestAnAppendOnlyTableRefusesUpdateDeleteAndUpsert(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createOrderFacts))
			cl.batchIn(t, "t1", sqlStep("INSERT INTO order_facts (occurred_at, order_id, amount) VALUES (?, 1, 10)", epochAt(daySeconds)))
			for _, sql := range []string{
				"UPDATE order_facts SET amount = 0",
				"DELETE FROM order_facts WHERE order_id = 1",
				"INSERT INTO order_facts (occurred_at, order_id, amount) VALUES ('2026-01-01 00:00:00', 1, 1) ON CONFLICT DO NOTHING",
				"UPDATE order_facts SET amount = 0 IN BACKGROUND",
				"DELETE FROM order_facts IN BACKGROUND",
				"INSERT INTO order_facts (occurred_at, order_id, amount) SELECT occurred_at, order_id, amount FROM order_facts IN BACKGROUND",
			} {
				cl.failsIn(t, "t1", invalidRequest, sqlStep(sql))
			}
			cl.checkIn(t, "t1", "SELECT * FROM order_facts", orderFactsColumns, []*osmiav1.Row{orderFact("t1", daySeconds, 1, 10)}, false)
		},
	})
}

// A structured AppendBatch appends rows to an Append-Only table after the
// statements of its batch, and returns their count. A column that it does
// not name gets its DEFAULT, the tenant column the tenant ID of the
// transaction, and a generated column the value of its expression. A batch
// with no row checks the table and the columns, and returns the count 0. A
// batch can have appends and no statement. An error of an AppendBatch has
// its index in appendIndex, and an error of a row the index of the row in
// rowIndex, and the whole transaction commits nothing.
func TestAnAppendBatchAppendsRowsWithTheRulesOfInsert(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("a structured AppendBatch is a field of ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE APPEND ONLY TABLE events (tenant_id STRING, at TIMESTAMP, kind STRING DEFAULT 'click', n INT64, twice INT64 AS (n * 2) STORED, TENANT KEY (tenant_id), TIME INDEX (at), CHECK (n >= 0))"),
				sqlStep("CREATE TABLE counters (id INT64, n INT64, TENANT KEY (tenant_id), tenant_id STRING, PRIMARY KEY (id))"),
			)
			eventColumns := []*osmiav1.Column{{Name: "tenant_id", Type: "STRING"}, {Name: "at", Type: "TIMESTAMP"}, {Name: "kind", Type: "STRING"}, {Name: "n", Type: "INT64"}, {Name: "twice", Type: "INT64"}}
			event := func(sec int64, kind string, n int64) *osmiav1.Row {
				return values(stringValue("t1"), epochAt(sec), stringValue(kind), int64Value(n), int64Value(2*n))
			}
			req := &osmiav1.ExecuteTxRequest{
				Tenant:     "t1",
				Statements: []*osmiav1.SqlStep{sqlStep("INSERT INTO counters (id, n) VALUES (1, 1)"), sqlStep("SELECT count(*) AS n FROM events")},
				Appends: []*osmiav1.AppendBatch{
					appendBatch("events", []string{"at", "n"}, values(epochAt(daySeconds), int64Value(1)), values(epochAt(2*daySeconds), int64Value(2))),
					appendBatch("public.events", []string{"n", "kind", "at"}, values(int64Value(3), stringValue("view"), epochAt(daySeconds+1))),
					appendBatch("events", []string{"at", "n"}),
				},
			}
			got, res := cl.executeTxResponse(t, req)
			if got.code != 0 {
				t.Fatalf("ExecuteTx with appends = %v, want its results", got)
			}
			var counts []uint64
			for _, a := range res.GetAppends() {
				counts = append(counts, a.GetCount())
			}
			if want := []uint64{2, 1, 0}; fmt.Sprint(counts) != fmt.Sprint(want) {
				t.Errorf("the appends have the counts %v, want %v", counts, want)
			}
			checkResult(t, "the SELECT before the appends", res.GetResults()[1], []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(0))}, true)
			want := []*osmiav1.Row{event(daySeconds, "click", 1), event(2*daySeconds, "click", 2), event(daySeconds+1, "view", 3)}
			cl.checkIn(t, "t1", "SELECT * FROM events", eventColumns, want, false)

			got, res = cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Tenant: "t1", Appends: []*osmiav1.AppendBatch{appendBatch("events", []string{"at", "n"}, values(epochAt(3*daySeconds), int64Value(4)))}})
			if got.code != 0 || len(res.GetAppends()) != 1 || res.GetAppends()[0].GetCount() != 1 {
				t.Fatalf("ExecuteTx with an append and no statement = %v, %v, want the count 1", got, res)
			}
			want = append(want, event(3*daySeconds, "click", 4))

			fine := appendBatch("events", []string{"at", "n"}, values(epochAt(4*daySeconds), int64Value(9)))
			for _, tc := range []struct {
				name    string
				appends []*osmiav1.AppendBatch
				want    failure
			}{
				{"a standard table", []*osmiav1.AppendBatch{fine, appendBatch("counters", []string{"id", "n"}, values(int64Value(2), int64Value(2)))}, appendFailure(invalidRequest, 1, -1)},
				{"a column twice", []*osmiav1.AppendBatch{appendBatch("events", []string{"at", "at"}, values(epochAt(1), epochAt(1)))}, appendFailure(invalidRequest, 0, -1)},
				{"a generated column", []*osmiav1.AppendBatch{appendBatch("events", []string{"at", "twice"}, values(epochAt(1), int64Value(1)))}, appendFailure(invalidRequest, 0, -1)},
				{"no table", []*osmiav1.AppendBatch{appendBatch("missing", []string{"at"})}, appendFailure(failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "table", "objectName": "public.missing"}}, 0, -1)},
				{"a row with too few values", []*osmiav1.AppendBatch{appendBatch("events", []string{"at", "n"}, values(epochAt(1), int64Value(1)), values(epochAt(1)))}, appendFailure(invalidRequest, 0, 1)},
				{"a row that breaks CHECK", []*osmiav1.AppendBatch{fine, appendBatch("events", []string{"at", "n"}, values(epochAt(1), int64Value(1)), values(epochAt(2), int64Value(-1)))}, appendFailure(wantCheckViolation("public.events", "_n_check"), 1, 1)},
				{"a value of another type", []*osmiav1.AppendBatch{appendBatch("events", []string{"at", "n"}, values(epochAt(1), int64Value(1)), values(epochAt(2), stringValue("2")))}, appendFailure(typeMismatch, 0, 1)},
				{"a NULL in a column that does not allow NULL", []*osmiav1.AppendBatch{appendBatch("events", []string{"at", "n"}, values(epochAt(1), nullValue()))}, appendFailure(failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{"table": "public.events", "column": "n"}}, 0, 0)},
				{"another tenant", []*osmiav1.AppendBatch{appendBatch("events", []string{"tenant_id", "at", "n"}, values(stringValue("t2"), epochAt(1), int64Value(1)))}, appendFailure(failure{code: connect.CodeInvalidArgument, reason: "TENANT_MISMATCH"}, 0, 0)},
			} {
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: "t1", Statements: []*osmiav1.SqlStep{sqlStep("INSERT INTO counters (id, n) VALUES (9, 9)")}, Appends: tc.appends})
				checkFailure(t, "ExecuteTx with "+tc.name, got, tc.want)
			}
			cl.checkIn(t, "t1", "SELECT * FROM events", eventColumns, want, false)
			cl.checkIn(t, "t1", "SELECT id FROM counters", []*osmiav1.Column{{Name: "id", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(1))}, false)
			ddl := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("CREATE TABLE more (id INT64, PRIMARY KEY (id))")}, Appends: []*osmiav1.AppendBatch{appendBatch("events", []string{"at", "n"})}})
			checkFailure(t, "ExecuteTx with DDL and an append", ddl, appendFailure(invalidRequest, 0, -1))
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				cl.checkIn(t, "t1", "SELECT * FROM events", eventColumns, want, false)
			}
		},
	})
}

// A request with an idempotency key and appends gets the first response
// with the counts of its appends again, and appends no row twice.
func TestAnAppendBatchWithAnIdempotencyKeyAppendsOnce(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("a structured AppendBatch is a field of ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createOrderFacts))
			req := &osmiav1.ExecuteTxRequest{Tenant: "t1", IdempotencyKey: "k", Appends: []*osmiav1.AppendBatch{
				appendBatch("order_facts", []string{"occurred_at", "order_id", "amount"}, values(epochAt(daySeconds), int64Value(1), int64Value(1)), values(epochAt(daySeconds), int64Value(2), int64Value(2))),
			}}
			for i, replayed := range []bool{false, true} {
				got, res := cl.executeTxResponse(t, req)
				if got.code != 0 || res.GetReplayed() != replayed || len(res.GetAppends()) != 1 || res.GetAppends()[0].GetCount() != 2 {
					t.Errorf("request %d = %v, %v, want the count 2 and replayed %v", i+1, got, res, replayed)
				}
			}
			cl.checkQueryIn(t, "t1", "SELECT count(*) AS n FROM order_facts", []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(2))}, false)
			other := proto.CloneOf(req)
			other.Appends[0].Rows = other.Appends[0].Rows[:1]
			checkFailure(t, "a request with the key and other appends", cl.executeTx(t, other), failure{code: connect.CodeFailedPrecondition, reason: "IDEMPOTENCY_KEY_REUSED"})
		},
	})
}

// The values of a row of an Append-Only table hold at most 1 MiB, and one
// INSERT or one structured AppendBatch appends the rows of at most 64 UTC
// days. A larger row fails with SIZE_LIMIT_EXCEEDED, and more days with
// TX_TOO_LARGE, both with the limit in the metadata.
func TestAnAppendRespectsTheLimitsOfARowAndOfItsDays(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("a structured AppendBatch is a field of ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createOrderFacts))
			rowLimit := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "row"}}
			daysLimit := failure{code: connect.CodeResourceExhausted, reason: "TX_TOO_LARGE", metadata: map[string]string{"limit": "writes"}}
			big := stringValue(strings.Repeat("x", 1<<20))
			cl.failsIn(t, "t1", rowLimit, sqlStep("INSERT INTO order_facts (occurred_at, order_id, amount, note) VALUES (?, 1, 1, ?)", epochAt(daySeconds), big))
			got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: "t1", Appends: []*osmiav1.AppendBatch{
				appendBatch("order_facts", []string{"occurred_at", "order_id", "amount", "note"}, values(epochAt(daySeconds), int64Value(1), int64Value(1), nullValue()), values(epochAt(daySeconds), int64Value(2), int64Value(1), big)),
			}})
			checkFailure(t, "an AppendBatch with a row over 1 MiB", got, appendFailure(rowLimit, 0, 1))
			cl.batchIn(t, "t1", sqlStep("INSERT INTO order_facts (occurred_at, order_id, amount, note) VALUES (?, 1, 1, ?)", epochAt(daySeconds), stringValue(strings.Repeat("x", 1<<19))))

			var days []string
			var rows []*osmiav1.Row
			for d := range 65 {
				days = append(days, fmt.Sprintf("(TIMESTAMP '1970-01-01T00:00:00Z' + INTERVAL '%d days', %d, 1)", d, d))
				rows = append(rows, values(epochAt(int64(d)*daySeconds), int64Value(int64(d)), int64Value(1)))
			}
			cl.batchIn(t, "t1", sqlStep("INSERT INTO order_facts (occurred_at, order_id, amount) VALUES "+strings.Join(days[:64], ", ")))
			cl.failsIn(t, "t1", daysLimit, sqlStep("INSERT INTO order_facts (occurred_at, order_id, amount) VALUES "+strings.Join(days, ", ")))
			got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: "t1", Appends: []*osmiav1.AppendBatch{appendBatch("order_facts", []string{"occurred_at", "order_id", "amount"}, rows...)}})
			checkFailure(t, "an AppendBatch over 64 days", got, appendFailure(daysLimit, 0, 64))
			cl.checkQueryIn(t, "t1", "SELECT count(*) AS n FROM order_facts", []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(65))}, false)
		},
	})
}

// EXPLAIN shows a read of an Append-Only table by its TIME INDEX, with no
// name of a key. The column of TIME INDEX narrows the range when a
// comparison, BETWEEN, '=', or IN on it narrows the read, and the indexed
// columns of '=' and IN are the indexes that skip row groups, in byte
// order.
func TestExplainShowsTheTimeIndexAndTheFilterIndexes(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE APPEND ONLY TABLE f (tenant_id STRING, at TIMESTAMP, a INT64, b STRING, c INT64, TENANT KEY (tenant_id), TIME INDEX (at), INDEX (b), INDEX (a))"))
			read := func(path string, narrows bool, filters ...string) *osmiav1.Row {
				cols := []*osmiav1.Value{}
				if narrows {
					cols = append(cols, stringValue("at"))
				}
				fs := []*osmiav1.Value{}
				for _, f := range filters {
					fs = append(fs, stringValue(f))
				}
				return values(stringValue("TABLE"), stringValue("public"), stringValue("f"), stringValue("TIME_INDEX"), nullValue(), arrayValue(cols...), arrayValue(fs...), stringValue(path))
			}
			for _, tc := range []struct {
				sql  string
				want *osmiav1.Row
			}{
				{"EXPLAIN SELECT * FROM f", read("f", false)},
				{"EXPLAIN SELECT * FROM f WHERE at >= TIMESTAMP '2026-01-01T00:00:00Z'", read("f", true)},
				{"EXPLAIN SELECT * FROM f AS x WHERE x.at BETWEEN TIMESTAMP '2026-01-01T00:00:00Z' AND TIMESTAMP '2026-01-02T00:00:00Z' AND x.c = 1", read("x", true)},
				{"EXPLAIN SELECT * FROM f WHERE a = 1 AND b IN ('x', 'y')", read("f", false, "a", "b")},
				{"EXPLAIN SELECT * FROM f WHERE b = 'x' AND at < TIMESTAMP '2026-01-01T00:00:00Z'", read("f", true, "b")},
				{"EXPLAIN SELECT * FROM f WHERE a > 1 OR b = 'x'", read("f", false)},
			} {
				for _, tenant := range []string{"t1", ""} {
					got, res := cl.query(t, &osmiav1.QueryRequest{Sql: tc.sql, Tenant: tenant})
					if got.code != 0 {
						t.Fatalf("Query of %s with the tenant %q = %v, want its rows", tc.sql, tenant, got)
					}
					checkRowSet(t, "Query of "+tc.sql, res.GetColumns(), res.GetRows(), explainColumns, []*osmiav1.Row{tc.want}, true)
				}
				checkResult(t, "ExecuteTx of "+tc.sql, cl.batchIn(t, "t1", sqlStep(tc.sql))[0], explainColumns, []*osmiav1.Row{tc.want}, true)
			}
		},
	})
}

// A transaction that read the rows of an Append-Only table in a range of
// their time index values conflicts with a later commit that appends a row
// in that range, and TX_CONFLICT names the read by the TIME INDEX. An append
// outside the range, an append of another tenant, and an append of another
// transaction do not conflict: an append reads nothing. TRUNCATE TABLE
// writes into every range of its rows.
func TestAReadOfAnAppendOnlyTableConflictsWithAnAppendInItsTimeRange(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createOrderFacts), sqlStep("CREATE TABLE log (tenant_id STRING, id INT64, TENANT KEY (tenant_id), PRIMARY KEY (id))"))
		conflict := readMetadata("public.order_facts", "TIME_INDEX", "", "occurred_at", "order_facts")
		whole := readMetadata("public.order_facts", "TIME_INDEX", "", "", "order_facts")
		insert := func(sec int64) string {
			return fmt.Sprintf("INSERT INTO order_facts (occurred_at, order_id, amount) VALUES (TIMESTAMP '1970-01-01T00:00:00Z' + INTERVAL '%d seconds', 1, 1)", sec)
		}
		for i, tc := range []struct {
			name   string
			read   string
			tenant string
			write  string
			want   map[string]string
		}{
			{"an append in the range", "SELECT count(*) FROM order_facts WHERE occurred_at BETWEEN TIMESTAMP '1970-01-02T00:00:00Z' AND TIMESTAMP '1970-01-03T00:00:00Z'", "t1", insert(daySeconds + 5), conflict},
			{"an append at the end of the range", "SELECT count(*) FROM order_facts WHERE occurred_at <= TIMESTAMP '1970-01-03T00:00:00Z' AND occurred_at > TIMESTAMP '1970-01-02T00:00:00Z'", "t1", insert(2 * daySeconds), conflict},
			{"an append after the range", "SELECT count(*) FROM order_facts WHERE occurred_at < TIMESTAMP '1970-01-03T00:00:00Z'", "t1", insert(2 * daySeconds), nil},
			{"an append before the range", "SELECT count(*) FROM order_facts WHERE occurred_at > TIMESTAMP '1970-01-03T00:00:00Z'", "t1", insert(2 * daySeconds), nil},
			{"an append of another tenant", "SELECT count(*) FROM order_facts", "t2", insert(2 * daySeconds), nil},
			{"an append when the read has no range", "SELECT count(*) FROM order_facts WHERE amount > 5", "t1", insert(9 * daySeconds), whole},
			{"a truncate", "SELECT count(*) FROM order_facts WHERE occurred_at = TIMESTAMP '1971-01-01T00:00:00Z'", "t1", "TRUNCATE TABLE order_facts", conflict},
			{"an append of a transaction that only appends", "", "t1", insert(2 * daySeconds), nil},
		} {
			a := cl.begin(t, &osmiav1.BeginTx{Tenant: "t1"})
			if tc.read != "" {
				a.run(t, sqlStep(tc.read))
			}
			a.run(t, sqlStep(insert(2*daySeconds)))
			a.run(t, sqlStep("INSERT INTO log (id) VALUES (?)", int64Value(int64(i+1))))
			cl.batchIn(t, tc.tenant, sqlStep(tc.write))
			got := a.commit(t)
			if tc.want == nil {
				if got.code != 0 {
					t.Errorf("the commit after %s = %v, want it to commit", tc.name, got)
				}
				continue
			}
			wantError(t, "the commit after "+tc.name, got, connect.CodeAborted, "TX_CONFLICT", tc.want)
		}
	}))
}

// TRUNCATE TABLE removes the rows of an Append-Only table that the
// transaction reads: the rows of its tenant, or of the shared table, and the
// rows that the transaction appended before it. The rows that it appends
// after it stay. PURGE TENANT removes the rows of the tenant in every
// Append-Only table, and DROP TABLE removes the table: a table that a later
// statement creates with the name has no row.
func TestTruncatePurgeAndDropRemoveTheRowsOfAnAppendOnlyTable(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createOrderFacts), sqlStep("CREATE APPEND ONLY TABLE shared_facts (at TIMESTAMP, n INT64, TIME INDEX (at))"))
			ins := func(order int64) *osmiav1.SqlStep {
				return sqlStep("INSERT INTO order_facts (occurred_at, order_id, amount) VALUES (?, ?, 1)", epochAt(order*daySeconds), int64Value(order))
			}
			ids := func(ns ...int64) []*osmiav1.Row {
				var out []*osmiav1.Row
				for _, n := range ns {
					out = append(out, values(int64Value(n)))
				}
				return out
			}
			idColumns := []*osmiav1.Column{{Name: "order_id", Type: "INT64"}}
			cl.batchIn(t, "t1", ins(1), ins(2))
			cl.batchIn(t, "t2", ins(3))
			res := cl.batchIn(t, "t1", ins(4), sqlStep("TRUNCATE TABLE order_facts"), ins(5), sqlStep("SELECT order_id FROM order_facts"))
			checkResult(t, "the SELECT after TRUNCATE TABLE", res[3], idColumns, ids(5), false)
			cl.checkIn(t, "t1", "SELECT order_id FROM order_facts", idColumns, ids(5), false)
			cl.checkIn(t, "t2", "SELECT order_id FROM order_facts", idColumns, ids(3), false)
			cl.checkQueryIn(t, "", "SELECT order_id FROM order_facts", idColumns, ids(3, 5), false)

			res = cl.batchIn(t, "t2", ins(6), sqlStep("PURGE TENANT 't2'"), ins(7), sqlStep("SELECT order_id FROM order_facts"))
			checkResult(t, "the SELECT after PURGE TENANT", res[3], idColumns, ids(7), false)
			cl.checkIn(t, "t2", "SELECT order_id FROM order_facts", idColumns, ids(7), false)
			cl.checkIn(t, "t1", "SELECT order_id FROM order_facts", idColumns, ids(5), false)

			cl.batch(t, sqlStep("INSERT INTO shared_facts (at, n) VALUES (?, 1), (?, 2)", epochAt(daySeconds), epochAt(2*daySeconds)))
			res = cl.batch(t, sqlStep("TRUNCATE TABLE shared_facts"), sqlStep("INSERT INTO shared_facts (at, n) VALUES (?, 3)", epochAt(daySeconds)), sqlStep("SELECT n FROM shared_facts"))
			checkResult(t, "the SELECT of the shared table after TRUNCATE TABLE", res[2], []*osmiav1.Column{{Name: "n", Type: "INT64"}}, ids(3), false)

			cl.execDDL(t, sqlStep("DROP TABLE order_facts"))
			cl.execDDL(t, sqlStep(createOrderFacts))
			cl.checkIn(t, "t1", "SELECT order_id FROM order_facts", idColumns, nil, false)
			cl.checkQueryIn(t, "", "SELECT order_id FROM order_facts", idColumns, nil, false)
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				cl.checkQueryIn(t, "", "SELECT order_id FROM order_facts", idColumns, nil, false)
				cl.checkBoth(t, "SELECT n FROM shared_facts", nil, []*osmiav1.Column{{Name: "n", Type: "INT64"}}, ids(3), false)
			}
		},
	})
}

// One batch that updates a standard table and appends to an Append-Only
// table of the same tenant commits both or neither, also across a stop of
// the process with SIGKILL after the commit.
func TestAnAppendCommitsAtomicallyWithTheUpdateOfAStandardTable(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: DiskOnly("the test stops the process with SIGKILL, and starts a server on its data directory"),
		send:   BatchOnly("a structured AppendBatch is a field of ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createOrderFacts), sqlStep(createInvoices))
			got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     "t1",
				Statements: []*osmiav1.SqlStep{sqlStep("INSERT INTO invoices (id, amount) VALUES (1, 10)"), sqlStep("INSERT INTO order_facts (occurred_at, order_id, amount) VALUES (?, 1, 10)", epochAt(daySeconds))},
				Appends:    []*osmiav1.AppendBatch{appendBatch("order_facts", []string{"occurred_at", "order_id", "amount"}, values(epochAt(daySeconds), int64Value(2), int64Value(20)))},
			})
			if got.code != 0 {
				t.Fatalf("the batch = %v, want its results", got)
			}
			failed := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     "t1",
				Statements: []*osmiav1.SqlStep{sqlStep("INSERT INTO invoices (id, amount) VALUES (2, 20)")},
				Appends:    []*osmiav1.AppendBatch{appendBatch("order_facts", []string{"occurred_at", "order_id", "amount"}, values(epochAt(daySeconds), int64Value(3), int64Value(-1)))},
			})
			checkFailure(t, "the batch with a row that breaks CHECK", failed, appendFailure(wantCheckViolation("public.order_facts", "_amount_check"), 0, 0))
			if err := s.p.proc.Kill(); err != nil {
				t.Fatalf("kill osmia: %v", err)
			}
			if code := s.p.wait(t); code != -1 {
				t.Fatalf("osmia exited with %d after SIGKILL, want -1", code)
			}
			s = startDiskServer(t, []string{"--data-dir", s.dataDir}, nil)
			cl = newClient(t, s, c.entryPoint)
			cl.checkIn(t, "t1", "SELECT id FROM invoices", []*osmiav1.Column{{Name: "id", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(1))}, false)
			cl.checkIn(t, "t1", "SELECT order_id FROM order_facts", []*osmiav1.Column{{Name: "order_id", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(1)), values(int64Value(2))}, false)
		},
	})
}

// startAppendOnlyClockIn starts a server for c whose clock can jump forward
// and run Append-Only TTL expiry on both --in-memory (via AdvanceClock) and
// --data-dir (by restarting on the same data directory with os_clock advanced,
// which runs an expiry round immediately on startup).
func startAppendOnlyClockIn(t *testing.T, c combination) (cl *client, now int64, advanceAndSweep func(d time.Duration)) {
	t.Helper()
	if c.configuration == configInMemory {
		s, cur, adv := startClockControlledIn(t, configInMemory)
		cl = newClient(t, s, c.entryPoint)
		return cl, cur.Unix(), func(d time.Duration) {
			t.Helper()
			adv(d)
		}
	}
	dir := t.TempDir()
	cur, err := time.Parse(time.RFC3339Nano, clockStart)
	if err != nil {
		t.Fatalf("parse clockStart: %v", err)
	}
	startAt := func(at time.Time) *osmiaServer {
		t.Helper()
		recordServerConfig(t, c.configuration)
		p, control := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
		control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + at.UTC().Format(time.RFC3339Nano) + `"}`)
		control(`{"op":"resume"}`)
		return awaitServer(t, p)
	}
	s := startAt(cur)
	cl = newClient(t, s, c.entryPoint)
	return cl, cur.Unix(), func(d time.Duration) {
		t.Helper()
		if code := s.stop(t); code != 0 {
			t.Fatalf("stop server before advancing TTL clock: exit %d", code)
		}
		cur = cur.Add(d)
		s = startAt(cur)
		*cl = *newClient(t, s, c.entryPoint)
	}
}

// The leader removes the UTC days of an Append-Only table with a TTL whose
// rows all passed the TTL, on the time of the leader: a day stays until the
// clock passes its TTL, and its rows are gone for each read after that. The
// rows of a later day stay.
func TestTheTTLOfAnAppendOnlyTableRemovesTheDaysThatPassedIt(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the test moves the clock between batches"),
		run: func(t *testing.T, c combination) {
			cl, now, advanceAndSweep := startAppendOnlyClockIn(t, c)
			cl.execDDL(t, sqlStep("CREATE APPEND ONLY TABLE metrics (at TIMESTAMP, n INT64, TIME INDEX (at)) TTL at + INTERVAL '2 days'"))
			var steps []*osmiav1.SqlStep
			for n := range int64(8) {
				steps = append(steps, sqlStep("INSERT INTO metrics (at, n) VALUES (?, ?)", epochAt(now), int64Value(n+1)))
			}
			steps = append(steps, sqlStep("INSERT INTO metrics (at, n) VALUES (?, 9)", epochAt(now+5*daySeconds)))
			cl.batch(t, steps...)
			nColumns := []*osmiav1.Column{{Name: "n", Type: "INT64"}}
			ns := func(from, to int64) []*osmiav1.Row {
				var out []*osmiav1.Row
				for n := from; n <= to; n++ {
					out = append(out, values(int64Value(n)))
				}
				return out
			}
			advanceAndSweep(time.Hour)
			cl.checkBoth(t, "SELECT n FROM metrics", nil, nColumns, ns(1, 9), false)
			advanceAndSweep(3 * 24 * time.Hour)
			checkAfterAdvance(t, c.configuration, cl, "", "SELECT n FROM metrics", ns(9, 9))
			cl.checkBoth(t, "SELECT n FROM metrics", nil, nColumns, ns(9, 9), false)
			cl.checkBoth(t, "SELECT count(*) AS n FROM metrics WHERE at < ?", []*osmiav1.Value{epochAt(now + daySeconds)}, nColumns, ns(0, 0), false)
		},
	})
}

// A write into an Append-Only table that another transaction dropped
// before the commit fails with OBJECT_NOT_FOUND, as a write into a standard
// table does: the drop is a change of the schema, and no conflict.
func TestAnAppendIntoADroppedTableFailsWithObjectNotFound(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createOrderFacts))
		w := cl.begin(t, &osmiav1.BeginTx{Tenant: "t1"})
		w.run(t, sqlStep("INSERT INTO order_facts (occurred_at, order_id, amount) VALUES (?, 1, 1)", epochAt(daySeconds)))
		cl.execDDL(t, sqlStep("DROP TABLE order_facts"))
		checkFailure(t, "CommitTx of an append into a dropped table", w.commit(t), missingTable("order_facts"))
	}))
}

// system.tables shows the kind, the TIME INDEX, the TTL, and the rows of an
// Append-Only table, system.table_tenants the rows of each tenant,
// system.indexes its indexes with no version of the encoding of their keys,
// and system.constraints its CHECK constraints, with no primary key. The
// rows are within the TTL, so a move of the clock between the appends, which
// runs the changes that the time makes on a server with --in-memory, leaves
// them.
func TestTheSystemViewsShowAnAppendOnlyTable(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createOrderFacts+" TTL occurred_at + INTERVAL '180 days'"))
			now := osClock.Now().Unix()
			cl.batchIn(t, "t1", sqlStep("INSERT INTO order_facts (occurred_at, order_id, amount) VALUES (?, 1, 1), (?, 2, 2)", epochAt(now), epochAt(now+daySeconds)))
			if c.configuration == configInMemory {
				advance(t, cl, time.Second)
			}
			cl.batchIn(t, "t2", sqlStep("INSERT INTO order_facts (occurred_at, order_id, amount) VALUES (?, 3, 3)", epochAt(now)))
			str := stringValue
			cl.checkBoth(t, "SELECT table_name, tenant_column, row_count, size_bytes > 0 AS sized, table_kind, time_index_column, ttl_interval FROM system.tables", nil,
				[]*osmiav1.Column{{Name: "table_name", Type: "STRING"}, {Name: "tenant_column", Type: "Nullable(STRING)"}, {Name: "row_count", Type: "UINT64"}, {Name: "sized", Type: "BOOL"}, {Name: "table_kind", Type: "STRING"}, {Name: "time_index_column", Type: "Nullable(STRING)"}, {Name: "ttl_interval", Type: "Nullable(INTERVAL)"}},
				[]*osmiav1.Row{values(str("order_facts"), str("tenant_id"), uint64Value(3), boolValue(true), str("APPEND_ONLY"), str("occurred_at"), intervalValue(180*daySeconds, 0))}, false)
			tenantColumns := []*osmiav1.Column{{Name: "tenant", Type: "STRING"}, {Name: "row_count", Type: "UINT64"}}
			cl.checkQueryIn(t, "", "SELECT tenant, row_count FROM system.table_tenants", tenantColumns, []*osmiav1.Row{values(str("t1"), uint64Value(2)), values(str("t2"), uint64Value(1))}, false)
			cl.checkIn(t, "t1", "SELECT tenant, row_count FROM system.table_tenants", tenantColumns, []*osmiav1.Row{values(str("t1"), uint64Value(2))}, false)
			cl.checkBoth(t, "SELECT table_name, column_name, multi_valued, key_encoding_version FROM system.indexes", nil,
				[]*osmiav1.Column{{Name: "table_name", Type: "STRING"}, {Name: "column_name", Type: "STRING"}, {Name: "multi_valued", Type: "BOOL"}, {Name: "key_encoding_version", Type: "Nullable(UINT64)"}},
				[]*osmiav1.Row{values(str("order_facts"), str("order_id"), boolValue(false), nullValue())}, false)
			cl.checkBoth(t, "SELECT table_name, constraint_name, constraint_type, definition FROM system.constraints", nil,
				[]*osmiav1.Column{{Name: "table_name", Type: "STRING"}, {Name: "constraint_name", Type: "STRING"}, {Name: "constraint_type", Type: "STRING"}, {Name: "definition", Type: "STRING"}},
				[]*osmiav1.Row{values(str("order_facts"), str("_amount_check"), str("CHECK"), str("amount >= 0"))}, false)
		},
	})
}

// One batch with a statement, a structured AppendBatch, and a structured
// Emit commits the rows and the event together: the response has the count
// of the append and the event of the emit. A batch whose AppendBatch fails
// commits neither its rows nor its event. PURGE TENANT removes the rows of
// the tenant in the Append-Only table and its events in the Stream in one
// statement.
func TestABatchAppendsAndEmitsInOneTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("a structured AppendBatch and a structured Emit are fields of ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createOrderFacts), sqlStep("CREATE STREAM ev"))
			columns := []string{"occurred_at", "order_id", "amount"}
			event := []*osmiav1.EmitMutation{{Stream: "ev", Type: "fact", Payload: []byte{1}}}
			res := cl.emitTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     "t1",
				Statements: []*osmiav1.SqlStep{sqlStep("INSERT INTO order_facts (occurred_at, order_id, amount) VALUES (?, 1, 1)", epochAt(daySeconds))},
				Appends:    []*osmiav1.AppendBatch{appendBatch("order_facts", columns, values(epochAt(daySeconds), int64Value(2), int64Value(2)))},
				Emits:      event,
			})
			if len(res.GetAppends()) != 1 || res.GetAppends()[0].GetCount() != 1 || len(res.GetEmits()) != 1 || res.GetEmits()[0].GetSeq() != 1 {
				t.Fatalf("the batch gives the appends %v and the emits %v, want the count 1 and the event at seq 1", res.GetAppends(), res.GetEmits())
			}
			idColumns := []*osmiav1.Column{{Name: "order_id", Type: "INT64"}}
			nColumns := []*osmiav1.Column{{Name: "n", Type: "INT64"}}
			cl.checkIn(t, "t1", "SELECT order_id FROM order_facts", idColumns, []*osmiav1.Row{values(int64Value(1)), values(int64Value(2))}, false)
			cl.checkIn(t, "t1", "SELECT count(*) AS n FROM ev", nColumns, []*osmiav1.Row{values(int64Value(1))}, false)

			got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:  "t1",
				Appends: []*osmiav1.AppendBatch{appendBatch("order_facts", columns, values(epochAt(daySeconds), int64Value(3), int64Value(-1)))},
				Emits:   event,
			})
			checkFailure(t, "a batch whose AppendBatch breaks CHECK", got, appendFailure(wantCheckViolation("public.order_facts", "_amount_check"), 0, 0))
			cl.checkIn(t, "t1", "SELECT order_id FROM order_facts", idColumns, []*osmiav1.Row{values(int64Value(1)), values(int64Value(2))}, false)
			cl.checkIn(t, "t1", "SELECT count(*) AS n FROM ev", nColumns, []*osmiav1.Row{values(int64Value(1))}, false)

			cl.batchIn(t, "t1", sqlStep("PURGE TENANT 't1'"))
			cl.checkIn(t, "t1", "SELECT order_id FROM order_facts", idColumns, nil, false)
			cl.checkIn(t, "t1", "SELECT count(*) AS n FROM ev", nColumns, []*osmiav1.Row{values(int64Value(0))}, false)
		},
	})
}
