package conformance

import (
	"fmt"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

// The tests in this file make a transaction conflict on a chosen read, and
// check that the metadata of TX_CONFLICT names that read with the items of
// the row of EXPLAIN that shows it.

// conflictTables are the tables and the rows of the tests of the metadata
// of TX_CONFLICT. w has an index on k, and u a unique constraint on email.
// orders links to customers, and employees to itself. A test drops gone.
// The Stream ev has the scheduled event with the name taken.
var conflictTables = []string{
	"CREATE TABLE w (id INT64, n INT64, k INT64, s STRING, PRIMARY KEY (id), INDEX (k))",
	"CREATE TABLE u (id INT64, email STRING, PRIMARY KEY (id), CONSTRAINT u_email UNIQUE (email))",
	"CREATE TABLE customers (id INT64, name STRING, PRIMARY KEY (id))",
	"CREATE TABLE orders (id INT64, customer REF(customers), PRIMARY KEY (id))",
	"CREATE TABLE employees (id INT64, name STRING, manager Nullable(REF(employees)), PRIMARY KEY (id))",
	"CREATE TABLE gone (id INT64, n INT64, PRIMARY KEY (id))",
	"CREATE TABLE log (id INT64, PRIMARY KEY (id))",
	"CREATE TABLE bm (id INT64, a INT64, b INT64, ord INT64, tags Array(STRING), parent REF(customers), PRIMARY KEY (id), INDEX (a), INDEX (b), INDEX (ord), INDEX (tags))",
	"CREATE STREAM ev",
	"INSERT INTO w (id, n, k, s) VALUES (1, 0, 1, 'a'), (2, 0, 2, 'b')",
	"INSERT INTO customers (id, name) VALUES (1, 'c'), (2, 'c2')",
	"INSERT INTO employees (id, name, manager) VALUES (1, 'boss', NULL), (2, 'staff', 1)",
	"INSERT INTO gone (id, n) VALUES (1, 0)",
	"INSERT INTO bm (id, a, b, ord, tags, parent) VALUES (1, 1, 2, 10, ARRAY['x'], 1), (2, 3, 4, 20, ARRAY['y'], 2)",
	"EMIT INTO ev TYPE 'e' VISIBLE AFTER INTERVAL '1 hour' NAMED 'taken'",
}

// eventNameMetadata is the metadata of TX_CONFLICT that names a read of an
// event name of the Stream ev.
var eventNameMetadata = map[string]string{"objectType": "stream", "objectName": "public.ev", "keyType": "EVENT_NAME"}

// readMetadata returns the metadata of TX_CONFLICT that names a read of the
// table object, with its namespace, by the key of the kind keyType with the
// name keyName, whose range the columns rangeColumns narrow, by the path
// path. An empty keyName or path is not in the metadata.
func readMetadata(object, keyType, keyName, rangeColumns, path string) map[string]string {
	m := map[string]string{"objectType": "table", "objectName": object, "keyType": keyType, "rangeColumns": rangeColumns}
	if keyName != "" {
		m["keyName"] = keyName
	}
	if path != "" {
		m["path"] = path
	}
	return m
}

// The commit of an interactive transaction fails with TX_CONFLICT when a
// transaction that committed after its snapshot wrote into a range that it
// read. The metadata names that read as the row of EXPLAIN does: a read by
// the primary key, under an alias, of every row, by an index, and of a
// path. It also names the reads that EXPLAIN shows no row for: the key of
// a row that an INSERT finds absent, for the primary key and for a unique
// constraint, and the name of an event that an EMIT or a CANCEL by name
// reads. It names the read of the check of a link, and the definition
// of a table that a DDL statement dropped, by the table alone. When the
// reads of two statements conflicted, it names the read of the first
// statement, also when the commit that wrote into it came later. The
// metadata of an interactive transaction has no stepIndex, and no value of
// a key.
func TestTxConflictNamesTheReadThatConflicted(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		var ddlSteps, dmlSteps []*osmiav1.SqlStep
		for i, sql := range conflictTables {
			if i < 9 {
				ddlSteps = append(ddlSteps, sqlStep(sql))
			} else {
				dmlSteps = append(dmlSteps, sqlStep(sql))
			}
		}
		cl.execDDL(t, ddlSteps...)
		cl.batch(t, dmlSteps...)
		for i, tc := range []struct {
			name string
			// reads are the statements of the transaction before its write
			// into log, and writes the batches that commit after its
			// snapshot, in their order.
			reads, writes []string
			want          map[string]string
		}{
			{"a read by the primary key", []string{"SELECT n FROM w WHERE id = 1"}, []string{"UPDATE w SET n = 1 WHERE id = 1"}, readMetadata("public.w", "PRIMARY_KEY", "", "id", "w")},
			{"a read under an alias", []string{"SELECT x.n FROM w AS x WHERE x.id = 2"}, []string{"UPDATE w SET n = 1 WHERE id = 2"}, readMetadata("public.w", "PRIMARY_KEY", "", "id", "x")},
			{"a read of every row", []string{"SELECT id FROM w WHERE s = 'none'"}, []string{"INSERT INTO w (id, n, k, s) VALUES (3, 0, 3, 'c')"}, readMetadata("public.w", "PRIMARY_KEY", "", "", "w")},
			{"a read by an index", []string{"SELECT id FROM w WHERE k = 7"}, []string{"INSERT INTO w (id, n, k, s) VALUES (4, 0, 7, 'd')"}, readMetadata("public.w", "INDEX", "k", "k", "w")},
			{"a read of a path", []string{"SELECT e.manager.name FROM employees AS e WHERE e.id = 2"}, []string{"UPDATE employees SET name = 'chief' WHERE id = 1"}, readMetadata("public.employees", "PRIMARY_KEY", "", "id", "e.manager")},
			{"the primary key of a row that an INSERT finds absent", []string{"INSERT INTO w (id, n, k, s) VALUES (5, 0, 5, 'e')"}, []string{"INSERT INTO w (id, n, k, s) VALUES (5, 1, 6, 'f')"}, readMetadata("public.w", "PRIMARY_KEY", "", "id", "")},
			{"the values of a unique constraint that an INSERT finds absent", []string{"INSERT INTO u (id, email) VALUES (1, 'a@example.com')"}, []string{"INSERT INTO u (id, email) VALUES (2, 'a@example.com')"}, readMetadata("public.u", "UNIQUE", "u_email", "email", "")},
			{"the check of a link", []string{"INSERT INTO orders (id, customer) VALUES (1, 1)"}, []string{"UPDATE customers SET name = 'd' WHERE id = 1"}, readMetadata("public.customers", "PRIMARY_KEY", "", "id", "")},
			{"the reads of two statements", []string{"SELECT n FROM w AS first WHERE id = 1", "SELECT n FROM w AS second WHERE id = 2"}, []string{"UPDATE w SET n = 2 WHERE id = 2", "UPDATE w SET n = 2 WHERE id = 1"}, readMetadata("public.w", "PRIMARY_KEY", "", "id", "first")},
			{"the definition of a table that a DDL statement dropped", []string{"SELECT n FROM gone WHERE id = 1"}, []string{"DROP TABLE gone"}, map[string]string{"objectType": "table", "objectName": "public.gone"}},
			{"a multi-index bitmap read hitting its first index", []string{"SELECT id FROM bm WHERE a = 1 AND b = 2 ORDER BY ord"}, []string{"INSERT INTO bm (id, a, b, ord, tags, parent) VALUES (10, 1, 99, 99, ARRAY[], 2)"}, readMetadata("public.bm", "INDEX", "a", "a", "bm")},
			{"a multi-index bitmap read hitting its second index", []string{"SELECT id FROM bm WHERE a = 1 AND b = 2 ORDER BY ord"}, []string{"INSERT INTO bm (id, a, b, ord, tags, parent) VALUES (11, 99, 2, 99, ARRAY[], 2)"}, readMetadata("public.bm", "INDEX", "b", "b", "bm")},
			{"a multi-index REF and Array read hitting REF", []string{"SELECT id FROM bm WHERE parent = 1 AND has(tags, 'x')"}, []string{"INSERT INTO bm (id, a, b, ord, tags, parent) VALUES (12, 99, 99, 99, ARRAY['z'], 1)"}, readMetadata("public.bm", "REF", "parent", "parent", "bm")},
			{"a multi-index REF and Array read hitting Array INDEX", []string{"SELECT id FROM bm WHERE parent = 1 AND has(tags, 'x')"}, []string{"INSERT INTO bm (id, a, b, ord, tags, parent) VALUES (13, 99, 99, 99, ARRAY['x'], 2)"}, readMetadata("public.bm", "INDEX", "tags", "tags", "bm")},
			{"the name of an event that an EMIT finds absent", []string{"EMIT INTO ev TYPE 'a' VISIBLE AFTER INTERVAL '1 hour' NAMED 'n'"}, []string{"EMIT INTO ev TYPE 'b' VISIBLE AFTER INTERVAL '1 hour' NAMED 'n'"}, eventNameMetadata},
			{"the name of an event that a CANCEL finds", []string{"CANCEL FROM ev NAMED 'taken'"}, []string{"CANCEL FROM ev NAMED 'taken'"}, eventNameMetadata},
			{"the name of an event that a CANCEL finds absent", []string{"CANCEL FROM ev NAMED 'none'"}, []string{"EMIT INTO ev TYPE 'b' VISIBLE AFTER INTERVAL '1 hour' NAMED 'none'"}, eventNameMetadata},
			{"an ORDER BY-only bitmap index read", []string{"SELECT id FROM bm ORDER BY ord"}, []string{"INSERT INTO bm (id, a, b, ord, tags, parent) VALUES (14, 99, 99, 5, ARRAY[], 2)"}, readMetadata("public.bm", "INDEX", "ord", "", "bm")},
		} {
			a := cl.begin(t, &osmiav1.BeginTx{})
			for _, sql := range tc.reads {
				a.run(t, sqlStep(sql))
			}
			a.run(t, sqlStep("INSERT INTO log (id) VALUES (?)", int64Value(int64(i+1))))
			for _, sql := range tc.writes {
				cl.batch(t, sqlStep(sql))
			}
			wantError(t, "the commit after "+tc.name+" conflicted", a.commit(t), connect.CodeAborted, "TX_CONFLICT", tc.want)
		}
	}))
}

// A long batch that conflicts in each of its runs gets TX_CONFLICT. Its
// metadata names the read of its last run that conflicted, and the index of
// the statement of the read in stepIndex.
func TestTxConflictOfABatchNamesTheReadAndItsStatement(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the server runs a batch again after a conflict, and an interactive transaction gets TX_CONFLICT"),
		run: func(t *testing.T, c combination) {
			r := startRetryServer(t, c)
			r.control(`{"op":"fault","kind":"clock","name":"` + faultShortBatchLimit + `","on":true}`)
			a := sqlBatch("SELECT n FROM w AS x WHERE id = 2", "UPDATE w SET n = n + 1 WHERE id = 1")
			got, _ := r.conflictEachRun(t, a, addTen)
			want := readMetadata("public.w", "PRIMARY_KEY", "", "id", "w")
			want["stepIndex"] = "1"
			wantError(t, "the long batch that keeps conflicting", got, connect.CodeAborted, "TX_CONFLICT", want)
			r.wantN(t, 10*concurrentRuns)
		},
	})
}

// A long batch that conflicts in each of its runs on a read of a structured
// AppendBatch or of a structured Emit gets TX_CONFLICT. Its metadata has
// the index of the AppendBatch in appendIndex or of the Emit in emitIndex,
// in place of stepIndex, and names the read as for a statement. Here the
// AppendBatch used a definition that DDL changes in each run, and the Emit
// read that no event has its name, and another batch emits an event with
// the name in each run: the metadata names the read of the event name.
func TestTxConflictOfABatchNamesTheStructuredFieldOfTheRead(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("structured fields are fields of ExecuteTx"),
		run: func(t *testing.T, c combination) {
			r := startRetryServer(t, c)
			r.cl.execDDL(t,
				sqlStep("CREATE APPEND ONLY TABLE other (at TIMESTAMP, n INT64, TIME INDEX (at))"),
				sqlStep("CREATE APPEND ONLY TABLE facts (at TIMESTAMP, n INT64, code STRING DEFAULT 'c', TIME INDEX (at))"),
				sqlStep("CREATE STREAM quiet"),
				sqlStep("CREATE STREAM s"))
			r.control(`{"op":"fault","kind":"clock","name":"` + faultShortBatchLimit + `","on":true}`)
			row := values(epochAt(daySeconds), int64Value(1))
			first := &osmiav1.ExecuteTxRequest{
				Statements: []*osmiav1.SqlStep{sqlStep("SELECT n FROM w WHERE id = 1")},
				Appends:    []*osmiav1.AppendBatch{appendBatch("other", []string{"at", "n"}, row), appendBatch("facts", []string{"at", "n"}, row)},
				Emits:      []*osmiav1.EmitMutation{{Stream: "quiet", Type: "a"}},
			}
			got, _ := r.conflictEachRunWith(t, first, func(i int) {
				r.cl.execDDL(t, sqlStep(fmt.Sprintf("ALTER TABLE facts ALTER COLUMN code SET DEFAULT 'd%d'", i)))
			})
			wantError(t, "the long batch whose AppendBatch keeps conflicting", got, connect.CodeAborted, "TX_CONFLICT",
				map[string]string{"objectType": "table", "objectName": "public.facts", "appendIndex": "1"})

			after := &osmiav1.EmitMutation_VisibleAfter{VisibleAfter: durationpb.New(time.Hour)}
			second := &osmiav1.ExecuteTxRequest{
				Statements: []*osmiav1.SqlStep{sqlStep("SELECT n FROM w WHERE id = 1")},
				Appends:    []*osmiav1.AppendBatch{appendBatch("other", []string{"at", "n"}, row)},
				Emits: []*osmiav1.EmitMutation{
					{Stream: "quiet", Type: "a"},
					{Stream: "s", Type: "b", Visibility: after, Name: "n", OnConflict: osmiav1.EmitMutation_ON_CONFLICT_IGNORE},
				},
			}
			got, _ = r.conflictEachRunWith(t, second, func(int) {
				r.cl.batch(t, sqlStep("EMIT INTO s TYPE 'x' PAYLOAD CAST('' AS BYTES) VISIBLE AFTER INTERVAL '1 hour' NAMED 'n'"))
				r.cl.batch(t, sqlStep("CANCEL (SELECT receipt FROM scheduled_events(s))"))
			})
			wantError(t, "the long batch whose Emit keeps conflicting", got, connect.CodeAborted, "TX_CONFLICT",
				map[string]string{"objectType": "stream", "objectName": "public.s", "keyType": "EVENT_NAME", "emitIndex": "1"})
		},
	})
}

// A batch whose read by an index conflicts once runs again on the state with
// the commit that it conflicted with, and commits.
func TestABatchWhoseReadByAnIndexConflictsCommitsWhenItRunsAgain(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the server runs a batch again after a conflict, and an interactive transaction gets TX_CONFLICT"),
		run: func(t *testing.T, c combination) {
			r := startRetryServer(t, c)
			r.cl.execDDL(t, sqlStep("CREATE TABLE x (id INT64, k INT64, n INT64, PRIMARY KEY (id), INDEX (k))"))
			r.cl.batch(t, sqlStep("INSERT INTO x (id, k, n) VALUES (1, 7, 0)"))
			got, res := heldBatch(t, r.cl, r.control, sqlBatch("UPDATE x SET n = n + 1 WHERE k = 7"), func() {
				r.cl.batch(t, sqlStep("UPDATE x SET n = n + 10 WHERE id = 1"))
			})
			wantCount(t, "the batch that reads by the index", got, res)
			q, rows := r.cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT n FROM x"})
			if q.code != 0 || len(rows.GetRows()) != 1 || rows.GetRows()[0].GetValues()[0].GetInt64Value() != 11 {
				t.Errorf("SELECT n FROM x = %v with the rows %v, want the row 11", q, rows.GetRows())
			}
			if conflicts, _, retried := r.counts(t); conflicts != 1 || retried != 1 {
				t.Errorf("the metrics count %v conflicts, and the scene %s has the count %v; want 1 conflict and 1 run again", conflicts, sceneBatchRetried, retried)
			}
		},
	})
}
