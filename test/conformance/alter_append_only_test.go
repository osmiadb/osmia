package conformance

import (
	"slices"
	"strings"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file run ALTER TABLE on Append-Only tables: the actions
// that an Append-Only table takes and refuses, the value of the rows from
// before an added column across flushes, merges, and restarts, the erasure
// of a dropped column from the files, SET TTL and DROP TTL with the clock,
// and the appends that commit across a change of the table.

// ALTER TABLE of an Append-Only table changes its columns, their names,
// their defaults and types, its name, its index, its CHECK constraint, and
// its TTL, and refuses what an Append-Only table does not have or does not
// change with INVALID_REQUEST. The rows that are there take the value of
// the DEFAULT of an added column at the time of the DDL, and a later append
// the DEFAULT of its own time. The system views show each change, and a
// restart of a server that keeps its data keeps the rows and the changes.
func TestAlterTableOfAnAppendOnlyTable(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE products (id INT64, PRIMARY KEY (id))"), sqlStep(createOrderFacts))
			now := osClock.Now().Unix()
			cl.batchIn(t, "t1", sqlStep("INSERT INTO order_facts (occurred_at, order_id, amount) VALUES (?, 1, 10), (?, 2, 20)", epochAt(now), epochAt(now+daySeconds)))
			for _, sql := range []string{
				"ALTER TABLE order_facts ADD COLUMN n INT64 AUTO_INCREMENT",
				"ALTER TABLE order_facts ADD COLUMN p Nullable(REF(products))",
				"ALTER TABLE order_facts ADD COLUMN x Nullable(STRING) TTL occurred_at + INTERVAL '1 day' SET NULL",
				"ALTER TABLE order_facts ADD COLUMN u UUID DEFAULT uuidv7()",
				"ALTER TABLE order_facts ADD COLUMN g Nullable(INT64) AS (amount * 2) STORED",
				"ALTER TABLE order_facts ADD CONSTRAINT u UNIQUE (order_id) IN BACKGROUND",
				"ALTER TABLE order_facts DROP COLUMN occurred_at",
				"ALTER TABLE order_facts DROP COLUMN tenant_id",
				"ALTER TABLE order_facts ALTER COLUMN occurred_at SET DATA TYPE TIMESTAMP('Asia/Tokyo')",
				"ALTER TABLE order_facts ALTER COLUMN order_id SET DATA TYPE REF(products)",
				"ALTER TABLE order_facts ALTER COLUMN note SET DATA TYPE STRING",
				"ALTER TABLE order_facts ALTER COLUMN note DROP EXPRESSION",
				"ALTER TABLE order_facts ALTER COLUMN note SET TTL occurred_at + INTERVAL '1 day' SET NULL",
				"ALTER TABLE order_facts ALTER COLUMN note DROP TTL",
				"ALTER TABLE order_facts REBUILD INDEX (order_id) IN BACKGROUND",
				"ALTER TABLE order_facts ADD INDEX (amount)",
				"ALTER TABLE order_facts ADD CHECK (amount < 100)",
			} {
				cl.execDDLFails(t, invalidRequest, sqlStep(sql))
			}
			cl.execDDL(t,
				sqlStep("ALTER TABLE order_facts ADD COLUMN region STRING DEFAULT 'jp'"),
				sqlStep("ALTER TABLE order_facts ADD COLUMN memo Nullable(STRING)"),
				sqlStep("ALTER TABLE order_facts ADD COLUMN price DECIMAL(12, 2) DEFAULT CAST('1.50' AS DECIMAL(12, 2))"),
				sqlStep("ALTER TABLE order_facts ADD COLUMN shape Nullable(Struct(a INT64))"))
			cl.execDDLFails(t, invalidRequest, sqlStep("ALTER TABLE order_facts ALTER COLUMN shape ADD FIELD b Nullable(INT64)"))
			cl.execDDL(t,
				sqlStep("ALTER TABLE order_facts ALTER COLUMN price SET DATA TYPE Nullable(DECIMAL(18, 2))"),
				sqlStep("ALTER TABLE order_facts RENAME COLUMN note TO remark"),
				sqlStep("ALTER TABLE order_facts ALTER COLUMN region SET DEFAULT 'us'"),
				sqlStep("ALTER TABLE order_facts DROP INDEX (order_id)"),
				sqlStep("ALTER TABLE order_facts DROP CONSTRAINT _amount_check"),
				sqlStep("ALTER TABLE order_facts SET TTL occurred_at + INTERVAL '30 days'"),
				sqlStep("ALTER TABLE order_facts DROP COLUMN shape"),
				sqlStep("ALTER TABLE order_facts RENAME TO facts"))
			cl.batchIn(t, "t1", sqlStep("INSERT INTO facts (occurred_at, order_id, amount, price) VALUES (?, 3, -1, NULL)", epochAt(now+2*daySeconds)))

			sv := stringValue
			factColumns := []*osmiav1.Column{{Name: "order_id", Type: "INT64"}, {Name: "amount", Type: "INT64"}, {Name: "remark", Type: "Nullable(STRING)"}, {Name: "region", Type: "STRING"}, {Name: "memo", Type: "Nullable(STRING)"}, {Name: "price", Type: "Nullable(DECIMAL(18, 2))"}}
			facts := []*osmiav1.Row{
				values(int64Value(1), int64Value(10), nullValue(), sv("jp"), nullValue(), decimalValue("1.50")),
				values(int64Value(2), int64Value(20), nullValue(), sv("jp"), nullValue(), decimalValue("1.50")),
				values(int64Value(3), int64Value(-1), nullValue(), sv("us"), nullValue(), nullValue()),
			}
			const factsQuery = "SELECT order_id, amount, remark, region, memo, price FROM facts ORDER BY order_id"
			cl.checkIn(t, "t1", factsQuery, factColumns, facts, true)
			tablesQuery := "SELECT table_name, table_kind, time_index_column, ttl_interval FROM system.tables WHERE table_name = 'facts'"
			tablesColumns := []*osmiav1.Column{{Name: "table_name", Type: "STRING"}, {Name: "table_kind", Type: "STRING"}, {Name: "time_index_column", Type: "Nullable(STRING)"}, {Name: "ttl_interval", Type: "Nullable(INTERVAL)"}}
			cl.checkBoth(t, tablesQuery, nil, tablesColumns, []*osmiav1.Row{values(sv("facts"), sv("APPEND_ONLY"), sv("occurred_at"), intervalValue(30*daySeconds, 0))}, false)
			query, columns := tableColumns("facts")
			cl.checkBoth(t, query, nil, columns, []*osmiav1.Row{
				columnRow("tenant_id", 1, "STRING", nil, nil),
				columnRow("occurred_at", 2, "TIMESTAMP", nil, nil),
				columnRow("order_id", 3, "INT64", nil, nil),
				columnRow("amount", 4, "INT64", nil, nil),
				columnRow("remark", 5, "Nullable(STRING)", nil, nil),
				columnRow("region", 6, "STRING", str("'us'"), nil),
				columnRow("memo", 7, "Nullable(STRING)", nil, nil),
				columnRow("price", 8, "Nullable(DECIMAL(18, 2))", str("CAST('1.50' AS DECIMAL(12, 2))"), nil),
			}, true)
			cl.checkBoth(t, "SELECT column_name FROM system.indexes WHERE table_name = 'facts'", nil, []*osmiav1.Column{{Name: "column_name", Type: "STRING"}}, nil, false)
			cl.checkBoth(t, "SELECT constraint_name FROM system.constraints WHERE table_name = 'facts'", nil, []*osmiav1.Column{{Name: "constraint_name", Type: "STRING"}}, nil, false)

			cl.execDDL(t, sqlStep("ALTER TABLE facts DROP COLUMN memo"), sqlStep("ALTER TABLE facts DROP TTL"))
			cl.checkBoth(t, tablesQuery, nil, tablesColumns, []*osmiav1.Row{values(sv("facts"), sv("APPEND_ONLY"), sv("occurred_at"), nullValue())}, false)
			cl.failsIn(t, "t1", notFoundOf("column", "facts.memo"), sqlStep("SELECT memo FROM facts"))
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
			}
			withoutMemo := slices.Concat(factColumns[:4], factColumns[5:])
			var rows []*osmiav1.Row
			for _, r := range facts {
				rows = append(rows, values(slices.Concat(r.GetValues()[:4], r.GetValues()[5:])...))
			}
			cl.checkIn(t, "t1", "SELECT order_id, amount, remark, region, price FROM facts ORDER BY order_id", withoutMemo, rows, true)
		},
	})
}

// appendWide appends n rows to the table logs of the erasure tests, which
// has the columns size and memo after its columns at, body, and note, each
// at the time at, with the size size and the memo memo, or NULL for nil.
// It returns the bytes of the body of each row.
func (e *erasureServer) appendWide(t *testing.T, at time.Time, n int, size int64, memo *string) erasureRows {
	t.Helper()
	var rows []*osmiav1.Row
	var out erasureRows
	for range n {
		body := make([]byte, erasureBodyBytes)
		for i := range body {
			body[i] = byte(e.r.Uint32())
		}
		out = append(out, body)
		m := nullValue()
		if memo != nil {
			m = stringValue(*memo)
		}
		rows = append(rows, values(timestampValue(at.Unix(), 0), &osmiav1.Value{Kind: &osmiav1.Value_BytesValue{BytesValue: body}}, stringValue(markerPayload), int64Value(size), m))
	}
	got := e.cl.executeTx(t, &osmiav1.ExecuteTxRequest{Appends: []*osmiav1.AppendBatch{appendBatch("logs", []string{"at", "body", "note", "size", "memo"}, rows...)}})
	if got.code != 0 {
		t.Fatalf("the append of %d rows to logs = %v, want it to commit", n, got)
	}
	return out
}

// stepBytes returns the bytes that the steps of the kind kind of the
// Columnar Store wrote.
func (e *erasureServer) stepBytes(t *testing.T, kind string) float64 {
	t.Helper()
	for _, m := range endpointsScrape(t, e.s)["osmia_columnar_step_bytes_total"].GetMetric() {
		if endpointsLabels(m)["kind"] == kind {
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

// A row that was in an Append-Only table when ADD COLUMN added a column
// holds the value of the DEFAULT of the column, in the rows of a .cpart file
// and of the memory alike, also an empty STRING or BYTES, and a row that an
// append gives NULL in the column holds NULL. The values stay the same after
// a merge and a rewrite write the rows again, and after a restart.
func TestTheRowsFromBeforeAColumnHoldItsDefaultAndANullStaysNull(t *testing.T) {
	parallel(t)
	e := startErasureServer(t)
	e.cl.execDDL(t, sqlStep("CREATE APPEND ONLY TABLE logs (at TIMESTAMP, body BYTES, note STRING, TIME INDEX (at))"))
	before := e.appendRows(t, "logs", "", erasureDay, erasureFlushRows)
	other := e.appendRows(t, "logs", "", erasureDay.Add(24*time.Hour), erasureFlushRows)
	e.checkStored(t, "the rows before the columns", before)
	e.checkStored(t, "the rows of another day before the columns", other)
	e.appendRecent(t, "logs", "", erasureDay)
	merged, rewritten := e.stepBytes(t, "merge"), e.stepBytes(t, "rewrite")
	e.cl.execDDL(t,
		sqlStep("ALTER TABLE logs ADD COLUMN size INT64 DEFAULT 5"),
		sqlStep("ALTER TABLE logs ADD COLUMN memo Nullable(STRING) DEFAULT 'm'"),
		sqlStep("ALTER TABLE logs ADD COLUMN e STRING DEFAULT ''"),
		sqlStep("ALTER TABLE logs ADD COLUMN eb BYTES DEFAULT X''"))
	x := "x"
	e.appendWide(t, erasureDay, erasureFlushRows/2, 7, nil)
	e.appendWide(t, erasureDay, erasureFlushRows/2, 7, &x)
	columns := []*osmiav1.Column{{Name: "size", Type: "INT64"}, {Name: "memo", Type: "Nullable(STRING)"}, {Name: "e", Type: "STRING"}, {Name: "eb", Type: "BYTES"}, {Name: "n", Type: "INT64"}}
	want := []*osmiav1.Row{
		values(int64Value(5), stringValue("m"), stringValue(""), bytesValue(), int64Value(2*erasureFlushRows+recentRows)),
		values(int64Value(7), nullValue(), stringValue(""), bytesValue(), int64Value(erasureFlushRows/2)),
		values(int64Value(7), stringValue("x"), stringValue(""), bytesValue(), int64Value(erasureFlushRows/2)),
	}
	const sql = "SELECT size, memo, e, eb, count(*) AS n FROM logs GROUP BY size, memo, e, eb"
	e.cl.checkBoth(t, sql, nil, columns, want, false)
	deadline := osClock.Now().Add(erasurePatience)
	for e.stepBytes(t, "merge") == merged {
		if osClock.Now().After(deadline) {
			t.Fatalf("no merge of the rows before and after the columns ran in %s", erasurePatience)
		}
		pause(t, 20*time.Millisecond)
	}
	e.checkpointed(t)
	e.cl.checkBoth(t, sql, nil, columns, want, false)
	e.cl.execDDL(t, sqlStep("ALTER TABLE logs DROP COLUMN note"))
	e.cl.checkBoth(t, sql, nil, columns, want, false)
	e.awaitGauge(t, "osmia_columnar_deleted_data_parts", 0)
	if e.stepBytes(t, "rewrite") == rewritten {
		t.Fatalf("no rewrite of the rows before the columns ran after DROP COLUMN")
	}
	e.cl.checkBoth(t, sql, nil, columns, want, false)
	e.stop(t)
	e.start(t)
	e.cl.checkBoth(t, sql, nil, columns, want, false)
}

// DROP COLUMN of an Append-Only table hides the column at once, and removes
// the bytes of its values from the files of the data directory, as the
// deletions of rows do (CL-4): the .cpart files that hold them are
// rewritten without them. The bytes of the other columns, and of another
// table, stay.
func TestDropColumnErasesTheBytesOfTheColumnFromTheFiles(t *testing.T) {
	parallel(t)
	e := startErasureServer(t)
	e.cl.execDDL(t,
		sqlStep("CREATE APPEND ONLY TABLE logs (at TIMESTAMP, body BYTES, note STRING, TIME INDEX (at))"),
		sqlStep("CREATE APPEND ONLY TABLE kept (at TIMESTAMP, body BYTES, note STRING, TIME INDEX (at))"))
	var gone erasureRows
	for day := range 2 {
		gone = append(gone, e.appendRows(t, "logs", "", erasureDay.Add(time.Duration(day)*24*time.Hour), erasureFlushRows)...)
	}
	kept := e.appendRows(t, "kept", "", erasureDay, erasureFlushRows)
	e.checkStored(t, "the column that the test drops", gone)
	e.checkStored(t, "the table that stays", kept)
	gone = append(gone, e.appendRecent(t, "logs", "", erasureDay)...)
	e.cl.execDDL(t, sqlStep("ALTER TABLE logs DROP COLUMN body"))
	e.cl.checkBoth(t, "SELECT * FROM logs WHERE note = ? LIMIT 1", []*osmiav1.Value{stringValue(markerPayload)},
		[]*osmiav1.Column{{Name: "at", Type: "TIMESTAMP"}, {Name: "note", Type: "STRING"}},
		[]*osmiav1.Row{values(timestampValue(erasureDay.Unix(), 0), stringValue(markerPayload))}, false)
	e.cl.checkBoth(t, "SELECT count(*) AS n FROM logs", nil, []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(int64(len(gone))))}, false)
	e.awaitGauge(t, "osmia_columnar_deleted_data_parts", 0)
	if n := e.rewriteBytes(t); n == 0 {
		t.Errorf("the rewrites wrote no bytes after DROP COLUMN, whose .cpart files hold the column")
	}
	e.checkBothForms(t, "DROP COLUMN", gone, kept)
}

// SET TTL gives an Append-Only table the TTL from the next change that the
// time makes, and DROP TTL stops it: the days that passed the TTL leave when
// the clock moves after SET TTL, and no day leaves after DROP TTL.
// system.tables shows the TTL, and no TTL after DROP TTL.
func TestSetTTLAndDropTTLChangeTheExpiryOfAnAppendOnlyTable(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:         entryPoints,
		configurations:      []configuration{configInMemory},
		configurationReason: "AdvanceClock moves the virtual clock of a server with --in-memory, and runs the changes that the time makes",
		sends:               batchOnly("the test moves the clock between batches"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE APPEND ONLY TABLE metrics (at TIMESTAMP, n INT64, TIME INDEX (at))"))
			now := advance(t, cl, time.Second).Unix()
			cl.batch(t,
				sqlStep("INSERT INTO metrics (at, n) VALUES (?, 1), (?, 2)", epochAt(now), epochAt(now)),
				sqlStep("INSERT INTO metrics (at, n) VALUES (?, 9)", epochAt(now+5*daySeconds)))
			nColumns := []*osmiav1.Column{{Name: "n", Type: "INT64"}}
			ttl := func(want *osmiav1.Value) {
				t.Helper()
				cl.checkBoth(t, "SELECT ttl_interval FROM system.tables WHERE table_name = 'metrics'", nil, []*osmiav1.Column{{Name: "ttl_interval", Type: "Nullable(INTERVAL)"}}, []*osmiav1.Row{values(want)}, false)
			}
			advance(t, cl, 3*24*time.Hour)
			cl.checkBoth(t, "SELECT n FROM metrics", nil, nColumns, int64Rows(1, 2, 9), false)
			cl.execDDL(t, sqlStep("ALTER TABLE metrics SET TTL at + INTERVAL '2 days'"))
			ttl(intervalValue(2*daySeconds, 0))
			advance(t, cl, time.Hour)
			cl.checkBoth(t, "SELECT n FROM metrics", nil, nColumns, int64Rows(9), false)
			cl.execDDL(t, sqlStep("ALTER TABLE metrics DROP TTL"))
			ttl(nullValue())
			cl.batch(t, sqlStep("INSERT INTO metrics (at, n) VALUES (?, 3)", epochAt(now)))
			advance(t, cl, 3*24*time.Hour)
			cl.checkBoth(t, "SELECT n FROM metrics", nil, nColumns, int64Rows(3, 9), false)
		},
	})
}

// An append that a batch built before another batch changed the table
// commits after the change: a column that the change added takes its
// DEFAULT, and a change of a name, of an index, or of the TTL leaves the
// append as it is. An append that writes a column that the change dropped
// fails with OBJECT_NOT_FOUND, and does not run again. No change makes a
// conflict.
func TestAnAppendCommitsAcrossAChangeOfItsAppendOnlyTable(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the hold point is on the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE APPEND ONLY TABLE facts (at TIMESTAMP, n Nullable(INT64), code STRING DEFAULT 'c', TIME INDEX (at), INDEX (code))"))
			now := osClock.Now().Unix()
			appendN := func(n int64) *osmiav1.ExecuteTxRequest {
				return &osmiav1.ExecuteTxRequest{Appends: []*osmiav1.AppendBatch{appendBatch("facts", []string{"at", "n"}, values(epochAt(now+n*daySeconds), int64Value(n)))}}
			}
			for i, change := range []string{
				"ALTER TABLE facts ADD COLUMN region STRING DEFAULT 'jp'",
				"ALTER TABLE facts RENAME COLUMN code TO kode",
				"ALTER TABLE facts DROP INDEX (kode)",
				"ALTER TABLE facts SET TTL at + INTERVAL '30 days'",
				"ALTER TABLE facts RENAME TO events",
			} {
				before := batchTxCounts(t, s)
				got, _ := heldBatch(t, cl, control, appendN(int64(i+1)), func() { cl.execDDL(t, sqlStep(change)) })
				if got.code != 0 {
					t.Fatalf("an append across %s = %v, want it to commit", change, got)
				}
				if after := batchTxCounts(t, s); after.conflicts != before.conflicts {
					t.Errorf("an append across %s made %v conflicts, want none", change, after.conflicts-before.conflicts)
				}
			}
			insert := &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("INSERT INTO events (at, n) VALUES (?, 6)", epochAt(now+6*daySeconds))}}
			got, _ := heldBatch(t, cl, control, insert, func() {
				cl.execDDL(t, sqlStep("ALTER TABLE events ADD COLUMN memo Nullable(STRING) DEFAULT 'm'"))
			})
			if got.code != 0 {
				t.Fatalf("an INSERT across ADD COLUMN = %v, want it to commit", got)
			}
			sv := stringValue
			cl.checkBoth(t, "SELECT n, kode, region, memo FROM events ORDER BY n", nil,
				[]*osmiav1.Column{{Name: "n", Type: "Nullable(INT64)"}, {Name: "kode", Type: "STRING"}, {Name: "region", Type: "STRING"}, {Name: "memo", Type: "Nullable(STRING)"}},
				[]*osmiav1.Row{
					values(int64Value(1), sv("c"), sv("jp"), sv("m")),
					values(int64Value(2), sv("c"), sv("jp"), sv("m")),
					values(int64Value(3), sv("c"), sv("jp"), sv("m")),
					values(int64Value(4), sv("c"), sv("jp"), sv("m")),
					values(int64Value(5), sv("c"), sv("jp"), sv("m")),
					values(int64Value(6), sv("c"), sv("jp"), sv("m")),
				}, true)

			before := batchTxCounts(t, s)
			got, _ = heldBatch(t, cl, control, &osmiav1.ExecuteTxRequest{Appends: []*osmiav1.AppendBatch{appendBatch("events", []string{"at", "n"}, values(epochAt(now+7*daySeconds), int64Value(7)))}}, func() {
				cl.execDDL(t, sqlStep("ALTER TABLE events DROP COLUMN n"))
			})
			if got.reason != "OBJECT_NOT_FOUND" || !strings.Contains(got.metadata["objectName"], "n") {
				t.Errorf("an append of a column that another batch dropped = %v, want OBJECT_NOT_FOUND of the column", got)
			}
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts {
				t.Errorf("the append of a dropped column made %v conflicts, want none", after.conflicts-before.conflicts)
			}
			cl.checkBoth(t, "SELECT count(*) AS n FROM events", nil, []*osmiav1.Column{{Name: "n", Type: "INT64"}}, int64Rows(6), false)
		},
	})
}

// TestScaleAlterTableOfAnAppendOnlyTableRewritesNoFile is a scale check of
// ADD COLUMN, RENAME COLUMN, SET DEFAULT, and SET TTL of an Append-Only
// table: the table has the rows of 2 days, and then of 10 times as many,
// each day in a .cpart file of its own. The changes write no .cpart file
// and no byte of a step, whatever the number of the files and of the rows,
// and every row reads the value of the added column at once.
func TestScaleAlterTableOfAnAppendOnlyTableRewritesNoFile(t *testing.T) {
	parallel(t)
	for _, days := range []int{2, 2 * scaleFactor} {
		e := startErasureServer(t)
		e.cl.execDDL(t, sqlStep("CREATE APPEND ONLY TABLE logs (at TIMESTAMP, body BYTES, note STRING, TIME INDEX (at))"))
		for day := range days {
			e.appendRows(t, "logs", "", erasureDay.Add(time.Duration(day)*24*time.Hour), erasureFlushRows)
		}
		e.checkpointed(t)
		cpartsOf := func() []string {
			cparts, _ := e.files(t, false)
			var out []string
			for path := range cparts {
				out = append(out, path)
			}
			slices.Sort(out)
			return out
		}
		files := cpartsOf()
		if len(files) < days {
			t.Fatalf("the rows of %d days are in %d .cpart files, want at least %d", days, len(files), days)
		}
		written := e.stepBytes(t, "merge") + e.stepBytes(t, "rewrite")
		e.cl.execDDL(t,
			sqlStep("ALTER TABLE logs ADD COLUMN size INT64 DEFAULT 5"),
			sqlStep("ALTER TABLE logs RENAME COLUMN note TO remark"),
			sqlStep("ALTER TABLE logs ALTER COLUMN size SET DEFAULT 6"),
			sqlStep("ALTER TABLE logs SET TTL at + INTERVAL '3650 days'"))
		e.cl.checkBoth(t, "SELECT size, count(*) AS n FROM logs GROUP BY size", nil,
			[]*osmiav1.Column{{Name: "size", Type: "INT64"}, {Name: "n", Type: "INT64"}},
			[]*osmiav1.Row{values(int64Value(5), int64Value(int64(days*erasureFlushRows)))}, false)
		e.checkpointed(t)
		if got := cpartsOf(); !slices.Equal(got, files) {
			t.Errorf("with %d days, the changes of the table changed the .cpart files from %d to %d", days, len(files), len(got))
		}
		if got := e.stepBytes(t, "merge") + e.stepBytes(t, "rewrite"); got != written {
			t.Errorf("with %d days, the steps wrote %v bytes after the changes of the table, want none", days, got-written)
		}
		e.stop(t)
	}
}
