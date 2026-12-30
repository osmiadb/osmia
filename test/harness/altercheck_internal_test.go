package harness

import (
	"bytes"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// alterScriptRequests are the requests of a script of ALTER TABLE on one
// table: it adds a column with a DEFAULT to rows that are there, drops a
// field of a Struct and adds a field of the same name, renames a column and
// renames the table, while a Transaction that wrote the table before the
// renames commits after them, drops the index of another table, whose row
// keeps its internal row ID until a write of it, and takes away the two
// links to that table, so that a delete of the row that they named
// succeeds. The reads at the end see the rows through the changes.
func alterScriptRequests() []workload.TxOp {
	ddl := func(m int64, sqls ...string) workload.TxOp {
		op := workload.ExecuteTxOp("")
		ex, _ := op.ExecuteTx()
		ex.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(m), TTLSeconds: 0})
		for _, sql := range sqls {
			ex.Steps = append(ex.Steps, history.Step{SQL: sql})
		}
		op.Body = ex
		return op
	}
	renames := ddl(7, "ALTER TABLE t RENAME COLUMN n TO m", "ALTER TABLE t RENAME TO u")
	return []workload.TxOp{
		ddl(1, workload.CreateMarkerTable, "CREATE TABLE t (k INT64, n INT64, s Struct(a INT64, b Nullable(STRING)), PRIMARY KEY (k))", "CREATE TABLE x (k INT64, n INT64, PRIMARY KEY (k), INDEX (n))",
			"CREATE TABLE y (k INT64, p Nullable(INT64), q Nullable(INT64), PRIMARY KEY (k), LINK pl (p) TO x ENFORCED, LINK ql (q) TO x ENFORCED, INDEX (p), INDEX (q))"),
		workload.ExecuteTxOp("", history.Step{SQL: "INSERT INTO t (k, n, s) VALUES (1, 10, $p1)", Params: []history.Value{history.StructValue(history.Int64Value(1), history.StringValue("x"))}}, history.Step{SQL: "INSERT INTO x (k, n) VALUES (1, 10)"}, history.Step{SQL: "INSERT INTO y (k, p, q) VALUES (1, 1, 1)"}, workload.MarkerStep(2)),
		ddl(3, "ALTER TABLE t ADD COLUMN c INT64 DEFAULT 5"),
		ddl(4, "ALTER TABLE t ALTER COLUMN s DROP FIELD a", "ALTER TABLE t ALTER COLUMN s ADD FIELD a Nullable(INT64)"),
		workload.ExecuteTxOp("", history.Step{SQL: "INSERT INTO t (k, n, s) VALUES (2, 20, $p1)", Params: []history.Value{history.StructValue(history.StringValue("y"), history.Int64Value(7))}}, workload.MarkerStep(5)),
		workload.BetweenTxOp("", []history.Step{{SQL: "UPDATE t SET n = n + 1 WHERE k = 1"}}, workload.NewBetweenPlain(renames), func([]history.StepResult) ([]history.Step, bool) {
			return []history.Step{workload.MarkerStep(6)}, false
		}),
		ddl(8, "ALTER TABLE x DROP INDEX (n)"),
		workload.ExecuteTxOp("", history.Step{SQL: "UPDATE x SET n = 11 WHERE k = 1"}, workload.MarkerStep(9)),
		ddl(10, "ALTER TABLE y DROP LINK pl", "ALTER TABLE y DROP LINK ql", "ALTER TABLE y DROP COLUMN q"),
		workload.ExecuteTxOp("", history.Step{SQL: "DELETE FROM x WHERE k = 1"}, workload.MarkerStep(11)),
		workload.QueryStepOp("", workload.SelectAll("u")),
	}
}

// alterScriptOutcomes are the outcomes of alterScriptRequests: each request
// succeeds, and the renames that the Transaction sends between its
// statements are an operation of their own before its end.
var alterScriptOutcomes = []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK, history.OK, history.OK, history.OK, history.OK, history.OK, history.OK, history.OK}

// TestCheckTransactionsFindsNoViolationInTheAlterScript runs the script of
// ALTER TABLE on a server: the checks follow the rows through each change,
// so the read at the end sees the value of the added column in the row from
// before it, and NULL in the field that the script added after the drop of
// a field of the same name. The Transaction across the renames commits with
// the names of its snapshot, and the serial run sends the names of the
// state before its entry.
func TestCheckTransactionsFindsNoViolationInTheAlterScript(t *testing.T) {
	ops, commits, layers := runScript(t, alterScriptRequests(), alterScriptOutcomes)
	c, err := check.Transactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Violations()) > 0 {
		t.Fatalf("CheckTransactions reported %v on the script of ALTER TABLE, want none", c.Violations())
	}
	if vs := check.CheckState(layers, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
		t.Fatalf("CheckState reported %v on the state of the script of ALTER TABLE, want none", vs)
	}
	last := ops[len(ops)-1]
	want := `[{"int64":1},{"int64":11},{"struct":[{"string":"x"},{"null":true}]},{"int64":5}]`
	if rows := last.Response.Results[0].Rows; len(rows) != 2 || history.RowText(rows[0]) != want && history.RowText(rows[1]) != want {
		t.Fatalf("the read of the script returned %v, want a row %s", rows, want)
	}
	tx := commitOf(t, commits, 6)
	steps, ok := c.BoundSteps(commits[tx].LSN)
	if !ok || len(steps) == 0 || steps[0].SQL != `UPDATE "u" SET "m" = "m" + 1 WHERE "k" = 1` {
		t.Fatalf("the Transaction across the renames runs as %v in the serial run, want the names of the state before its entry", steps)
	}
}

// TestCheckSerialRenamesTheSetColumnOfAnUpdateOfNoRow runs a Transaction
// whose UPDATE sets a column and matches no row, across RENAME COLUMN of
// that column. The Transaction commits after the rename with the names of
// its snapshot. Its UPDATE names a column that the state before its entry
// does not have, so the checks run it with the names of that state, and the
// serial run sends those names. In the table with a tenant column, another
// tenant has a row at the key of the UPDATE, and the UPDATE of the tenant of
// the Transaction matches no row.
func TestCheckSerialRenamesTheSetColumnOfAnUpdateOfNoRow(t *testing.T) {
	for _, c := range []struct {
		name, tenant string
		setup        []history.Step
	}{
		{name: "without a tenant", setup: []history.Step{{SQL: workload.CreateMarkerTable}, {SQL: "CREATE TABLE t (k INT64, n INT64, PRIMARY KEY (k))"}}},
		{name: "with a tenant", tenant: "a", setup: []history.Step{{SQL: workload.CreateTenantType}, {SQL: workload.CreateTenantMarkerTable}, {SQL: "CREATE TABLE t (g h_tenant, k INT64, n INT64, PRIMARY KEY (k)) TENANT KEY (g)"}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			rename := ddlOf(4, "ALTER TABLE t RENAME COLUMN n TO m")
			reqs := []workload.TxOp{
				ddlOf(1, func() []string {
					out := make([]string, len(c.setup))
					for i, s := range c.setup {
						out[i] = s.SQL
					}
					return out
				}()...),
				workload.BetweenTxOp(c.tenant, []history.Step{{SQL: "UPDATE t SET n = 1 WHERE k = 1"}}, workload.NewBetweenPlain(rename), func([]history.StepResult) ([]history.Step, bool) {
					return []history.Step{workload.MarkerStepIn(c.tenant, 3)}, false
				}),
			}
			outcomes := []history.Outcome{history.OK, history.OK, history.OK}
			if c.tenant != "" {
				other := workload.ExecuteTxOp("b", history.Step{SQL: "INSERT INTO t (k, n) VALUES (1, 10)"}, workload.MarkerStepIn("b", 2))
				reqs = slices.Insert(reqs, 1, other)
				outcomes = append(outcomes, history.OK)
			}
			ops, commits, state := runScript(t, reqs, outcomes)
			if res := ops[len(ops)-2].Response.Results; len(res) == 0 || res[0].MatchedCount != 0 || res[0].ChangedCount != 0 {
				t.Fatalf("the UPDATE of the Transaction gave %v, want the count 0", res)
			}
			ch, err := check.Transactions(ops, commits)
			if err != nil {
				t.Fatal(err)
			}
			if len(ch.Violations()) > 0 {
				t.Fatalf("CheckTransactions reported %v, want none", ch.Violations())
			}
			if vs := runSerialCheck(t, ops, commits, state); len(vs) > 0 {
				t.Fatalf("the checks of the serial run reported %v, want none", vs)
			}
			tx := commitOf(t, commits, 3)
			steps, ok := ch.BoundSteps(commits[tx].LSN)
			if !ok || len(steps) == 0 || steps[0].SQL != `UPDATE "t" SET "m" = 1 WHERE "k" = 1` {
				t.Fatalf("the Transaction across the rename runs as %v in the serial run, want the names of the state before its entry", steps)
			}
		})
	}
}

// TestCheckSerialRunsEachStatementAcrossARenameInTheNamesOfTheState runs a
// Transaction across RENAME COLUMN of a table, of a Stream, and of a Queue
// for each place of a statement that names a column: the value of SET, WHERE
// behind AND, WHERE of a DELETE, RETURNING, the select list of a read, the
// columns of an INSERT ... SELECT whose query returns no row, an EMIT, and a
// read of the events of a Stream and of the scheduled events of a Queue,
// with a write of a renamed table and alone, across RENAME COLUMN and RENAME
// TO. The Transaction touches no row that names the column, and commits after
// the renames with the names of its snapshot. The checks bind each
// statement before they read a row, so the history check runs it in the
// names of the state before its entry, and the serial run sends those
// names.
func TestCheckSerialRunsEachStatementAcrossARenameInTheNamesOfTheState(t *testing.T) {
	setup := []string{
		workload.CreateMarkerTable,
		"CREATE TABLE t (k INT64, n INT64, w Nullable(INT64), PRIMARY KEY (k))",
		"CREATE TABLE s (k INT64, PRIMARY KEY (k))",
		"CREATE STREAM alt_ev_rs (k INT64, c Nullable(INT64))",
		"CREATE QUEUE alt_ev_rq (k INT64, c Nullable(INT64))",
	}
	renames := []string{"ALTER TABLE t RENAME COLUMN n TO m", "ALTER STREAM alt_ev_rs RENAME COLUMN c TO d", "ALTER QUEUE alt_ev_rq RENAME COLUMN c TO d"}
	update := history.Step{SQL: "UPDATE t SET w = 1 WHERE k = 1 AND n = 0"}
	for _, c := range []struct {
		name  string
		steps []history.Step
		// want is the text of each statement in the serial run.
		want []string
		// only, when it is not nil, are the renames in place of renames.
		only []string
	}{
		{"a value of SET", []history.Step{{SQL: "UPDATE t SET w = n + 1 WHERE k = 1"}}, []string{`UPDATE "t" SET "w" = "m" + 1 WHERE "k" = 1`}, nil},
		{"WHERE behind AND", []history.Step{update}, []string{`UPDATE "t" SET "w" = 1 WHERE ("k" = 1) AND ("m" = 0)`}, nil},
		{"WHERE of a DELETE", []history.Step{{SQL: "DELETE FROM t WHERE k = 1 AND n = 0"}}, []string{`DELETE FROM "t" WHERE ("k" = 1) AND ("m" = 0)`}, nil},
		{"RETURNING", []history.Step{{SQL: "UPDATE t SET w = 1 WHERE k = 1 RETURNING n"}}, []string{`UPDATE "t" SET "w" = 1 WHERE "k" = 1 RETURNING "m" AS "n"`}, nil},
		{"the select list of a read", []history.Step{{SQL: "SELECT n FROM t WHERE k = 1"}}, []string{`SELECT "m" AS "n" FROM "t" WHERE "k" = 1`}, nil},
		{"INSERT ... SELECT of no row", []history.Step{{SQL: "INSERT INTO t (k, n) SELECT k, k FROM s"}}, []string{`INSERT INTO "t" ("k", "m") SELECT "k" AS "k", "k" AS "k" FROM "s"`}, nil},
		{"EMIT", []history.Step{{SQL: "EMIT INTO alt_ev_rs (k, c) VALUES (1, 2)"}}, []string{`EMIT INTO "alt_ev_rs" ("k", "d") VALUES (1, 2)`}, renames[1:2]},
		{"EMIT across RENAME TO", []history.Step{{SQL: "EMIT INTO alt_ev_rs (k, c) VALUES (1, 2)"}}, []string{`EMIT INTO "alt_ev_rt" ("k", "d") VALUES (1, 2)`}, []string{renames[1], "ALTER STREAM alt_ev_rs RENAME TO alt_ev_rt"}},
		{"a read of a Stream", []history.Step{{SQL: "SELECT _event_id, c FROM alt_ev_rs WHERE _seq = 1"}, update}, []string{`SELECT "_event_id" AS "_event_id", "d" AS "c" FROM "alt_ev_rs" WHERE "_seq" = 1`}, nil},
		{"a read of a Queue", []history.Step{{SQL: "SELECT _event_id, c FROM scheduled_events(alt_ev_rq)"}, update}, []string{`SELECT "_event_id" AS "_event_id", "d" AS "c" FROM scheduled_events("alt_ev_rq")`}, nil},
		{"a lone read of a Stream", []history.Step{{SQL: "SELECT _event_id, c FROM alt_ev_rs WHERE _seq = 1"}}, []string{`SELECT "_event_id" AS "_event_id", "d" AS "c" FROM "alt_ev_rs" WHERE "_seq" = 1`}, renames[1:2]},
		{"a lone read of a Stream across RENAME TO", []history.Step{{SQL: "SELECT _event_id, c FROM alt_ev_rs WHERE _seq = 1"}}, []string{`SELECT "_event_id" AS "_event_id", "d" AS "c" FROM "alt_ev_rt" AS "alt_ev_rs" WHERE "_seq" = 1`}, []string{renames[1], "ALTER STREAM alt_ev_rs RENAME TO alt_ev_rt"}},
		{"a lone read of a Queue", []history.Step{{SQL: "SELECT _event_id, c FROM scheduled_events(alt_ev_rq)"}}, []string{`SELECT "_event_id" AS "_event_id", "d" AS "c" FROM scheduled_events("alt_ev_rq")`}, renames[2:3]},
		{"a lone read of a Queue across RENAME TO", []history.Step{{SQL: "SELECT _event_id, c FROM scheduled_events(alt_ev_rq)"}}, []string{`SELECT "_event_id" AS "_event_id", "d" AS "c" FROM scheduled_events("alt_ev_rr")`}, []string{renames[2], "ALTER QUEUE alt_ev_rq RENAME TO alt_ev_rr"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			rename := ddlOf(4, renames...)
			if c.only != nil {
				rename = ddlOf(4, c.only...)
			}
			reqs := []workload.TxOp{
				ddlOf(1, setup...),
				workload.ExecuteTxOp("", history.Step{SQL: "INSERT INTO t (k, n) VALUES (2, 5)"}, history.Step{SQL: "EMIT INTO alt_ev_rs (k, c) VALUES (0, 1)"}, workload.MarkerStep(2)),
				workload.BetweenTxOp("", c.steps, workload.NewBetweenPlain(rename), func([]history.StepResult) ([]history.Step, bool) {
					return []history.Step{workload.MarkerStep(3)}, false
				}),
			}
			ops, commits, state := runScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.OK})
			ch, err := check.Transactions(ops, commits)
			if err != nil {
				t.Fatal(err)
			}
			if len(ch.Violations()) > 0 {
				t.Fatalf("CheckTransactions reported %v, want none", ch.Violations())
			}
			if vs := runSerialCheck(t, ops, commits, state); len(vs) > 0 {
				t.Fatalf("the checks of the serial run reported %v, want none", vs)
			}
			steps, ok := ch.BoundSteps(commits[commitOf(t, commits, 3)].LSN)
			if !ok || len(steps) < len(c.want) {
				t.Fatalf("the Transaction across the renames runs as %v in the serial run, want %q", steps, c.want)
			}
			for j, want := range c.want {
				if steps[j].SQL != want {
					t.Errorf("statement %d of the Transaction across the renames runs as %q in the serial run, want %q", j, steps[j].SQL, want)
				}
			}
		})
	}
}

// ddlOf returns a batch of the DDL statements sqls with the marker m in its
// key.
func ddlOf(m int64, sqls ...string) workload.TxOp {
	op := workload.ExecuteTxOp("")
	ex, _ := op.ExecuteTx()
	ex.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(m), TTLSeconds: 0})
	for _, sql := range sqls {
		ex.Steps = append(ex.Steps, history.Step{SQL: sql})
	}
	op.Body = ex
	return op
}

// editTable returns the commit c with the definition of the table that its
// entry writes changed by edit.
func editTable(t *testing.T, c history.Commit, edit func(*catalog.Table)) history.Commit {
	t.Helper()
	return editEntry(t, c, func(ms []logentry.Mutation) []logentry.Mutation {
		for i, m := range ms {
			put, ok := m.(logentry.TablePut)
			if !ok || !bytes.HasPrefix(put.Key, keys.Descriptor.Tag()) {
				continue
			}
			id, err := catalog.DecodeDescriptorKey(put.Key)
			if err != nil {
				t.Fatal(err)
			}
			d, err := catalog.DecodeDescriptor(id, put.Value)
			if err != nil {
				t.Fatal(err)
			}
			def, ok := d.(*catalog.Table)
			if !ok {
				continue
			}
			edit(def)
			if put.Value, err = catalog.EncodeDescriptor(def); err != nil {
				t.Fatal(err)
			}
			ms[i] = put
		}
		return ms
	})
}

// TestCheckTransactionsReportsAnAlterThatDoesNotFollowItsStatement edits the
// entries of the script of ALTER TABLE: ADD COLUMN that gives the rows from
// before the column another value than its DEFAULT, ADD FIELD that gives the
// new field another ID than the one after the highest ID of the column, a
// drop of links that leaves a link in the definition of their target, and
// a change that writes a row again. Each is a violation of TX-2.
func TestCheckTransactionsReportsAnAlterThatDoesNotFollowItsStatement(t *testing.T) {
	ops, commits, _ := runScript(t, alterScriptRequests(), alterScriptOutcomes)
	add, fields, row := commitOf(t, commits, 3), commitOf(t, commits, 4), commitOf(t, commits, 2)
	t.Run("origin", func(t *testing.T) {
		edited := slices.Clone(commits)
		edited[add] = editTable(t, commits[add], func(def *catalog.Table) {
			c := &def.Columns[len(def.Columns)-1]
			c.OriginDefault = []byte{2, 12}
		})
		checkReports(t, ops, edited, "TX-2", "that its ALTER TABLE statements do not give", "value from before it")
	})
	t.Run("field ID", func(t *testing.T) {
		edited := slices.Clone(commits)
		edited[fields] = editTable(t, commits[fields], func(def *catalog.Table) {
			i, ok := def.ColumnIndexByName("s")
			if !ok {
				t.Fatal("the table has no column s")
			}
			fs := slices.Clone(def.Columns[i].Type.Fields())
			fs[len(fs)-1].ID++
			typ, err := types.StructOf(fs)
			if err != nil {
				t.Fatal(err)
			}
			def.Columns[i].Type, def.Columns[i].MaxFieldID = typ, fs[len(fs)-1].ID
		})
		checkReports(t, ops, edited, "TX-2", "that its ALTER TABLE statements do not give", "a#4")
	})
	t.Run("links", func(t *testing.T) {
		unlink := commitOf(t, commits, 10)
		edited := slices.Clone(commits)
		edited[unlink] = editTable(t, commits[unlink], func(def *catalog.Table) {
			if len(def.IncomingTableLinks) == 0 {
				def.IncomingTableLinks = append(def.IncomingTableLinks, catalog.IncomingTableLink{ChildKind: catalog.KindTable, Table: def.ID, Link: 1, TableName: "public.x", LinkName: "pl"})
			}
		})
		checkReports(t, ops, edited, "TX-2", "whose links the statements of the batch take away", "links to the table")
	})
	t.Run("row", func(t *testing.T) {
		var put logentry.TablePut
		for _, m := range effectsOf(t, commits[row]) {
			if p, ok := m.(logentry.TablePut); ok && bytes.HasPrefix(p.Key, keys.TableRow.Tag()) && !bytes.HasPrefix(p.Key, mustRowPrefix(t, commits, workload.MarkerTable)) {
				put = p
			}
		}
		edited := slices.Clone(commits)
		edited[add] = editEntry(t, commits[add], func(ms []logentry.Mutation) []logentry.Mutation { return append(ms, put) })
		checkReports(t, ops, edited, "TX-2", "which no statement of the batch writes")
	})
}

// mustRowPrefix returns the prefix of the keys of the rows of the table name
// after the commits.
func mustRowPrefix(t *testing.T, commits []history.Commit, name string) []byte {
	t.Helper()
	span := rowSpanOf(t, commits, name)
	return span.Start
}

// partsScriptRequests are the requests of a script of the changes of the
// parts of the definitions of columns: a Transaction that names the column
// v in its insert runs across SET DEFAULT of v, and commits. Then an insert
// of a Struct of the shape before ADD FIELD fails with TYPE_MISMATCH after
// it, and an insert of the new shape succeeds.
func partsScriptRequests() []workload.TxOp {
	setDefault := ddlOf(3, "ALTER TABLE t ALTER COLUMN v SET DEFAULT 'y'")
	return []workload.TxOp{
		ddlOf(1, workload.CreateMarkerTable, "CREATE TABLE t (k INT64, v Nullable(STRING) DEFAULT 'x', s Struct(a INT64, b Nullable(STRING)), PRIMARY KEY (k))"),
		workload.BetweenTxOp("", []history.Step{{SQL: "INSERT INTO t (k, v, s) VALUES (1, 'x', $p1)", Params: []history.Value{history.StructValue(history.Int64Value(1), history.StringValue("a"))}}}, workload.NewBetweenPlain(setDefault), func([]history.StepResult) ([]history.Step, bool) {
			return []history.Step{workload.MarkerStep(2)}, false
		}),
		ddlOf(4, "ALTER TABLE t ALTER COLUMN s ADD FIELD c Nullable(INT64)"),
		workload.ExecuteTxOp("", history.Step{SQL: "INSERT INTO t (k, s) VALUES (2, $p1)", Params: []history.Value{history.StructValue(history.Int64Value(2), history.StringValue("b"))}}, workload.MarkerStep(5)),
		workload.ExecuteTxOp("", history.Step{SQL: "INSERT INTO t (k, s) VALUES (3, $p1)", Params: []history.Value{history.StructValue(history.Int64Value(3), history.StringValue("c"), history.NullValue())}}, workload.MarkerStep(6)),
	}
}

// The operations of partsScriptRequests in the history: the Transaction
// across SET DEFAULT, and the insert that fails with TYPE_MISMATCH.
const (
	partsOpAcross   = 1
	partsOpMismatch = 4
)

// partsScriptOutcomes are the outcomes of partsScriptRequests: SET DEFAULT
// is an operation of its own inside the Transaction, and the insert of the
// old shape of the Struct fails.
var partsScriptOutcomes = []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.Fail, history.OK}

// withStep returns ops with the statement j of operation i replaced by st.
func withStep(ops []history.Op, i, j int, st history.Step) []history.Op {
	ops = slices.Clone(ops)
	req := *ops[i].Request
	steps := slices.Clone(req.Steps())
	steps[j] = st
	var err error
	req, err = req.WithSteps(steps)
	if err != nil {
		panic(err)
	}
	ops[i].Request = &req
	return ops
}

// TestCheckTransactionsFollowsTheChangesOfTheParts runs the script of the
// changes of the parts on a server: the Transaction across SET DEFAULT that
// named v commits, and the insert of a Struct of the shape before ADD FIELD
// fails with TYPE_MISMATCH, which its statement gives on the state after
// the change. The checks find no violation.
func TestCheckTransactionsFollowsTheChangesOfTheParts(t *testing.T) {
	ops, commits, _ := runScript(t, partsScriptRequests(), partsScriptOutcomes)
	if got := ops[partsOpMismatch].Reason; got != reasons.TypeMismatch.Reason() {
		t.Fatalf("the insert of the old shape of the Struct failed with %q, want TYPE_MISMATCH", got)
	}
	if vs, err := check.CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Fatalf("CheckTransactions = %v, %v on the script of the changes of the parts, want no violation", vs, err)
	}
}

// TestCheckTransactionsReportsAWriteWithTheOldDefaultAcrossSetDefault edits
// the history of the script of the changes of the parts so that the
// Transaction across SET DEFAULT leaves v out of its insert, and so used
// the DEFAULT of v before the change: its entry holds the old DEFAULT 'x',
// and its statement gives the new DEFAULT 'y' on the state before the
// entry, so the checks report TX-3. As a Transaction of the kind
// StraddleUsedPartWrite, its commit breaks TX-3 in the check of the online
// changes too.
func TestCheckTransactionsReportsAWriteWithTheOldDefaultAcrossSetDefault(t *testing.T) {
	ops, commits, _ := runScript(t, partsScriptRequests(), partsScriptOutcomes)
	edited := withStep(ops, partsOpAcross, 0, history.Step{SQL: "INSERT INTO t (k, s) VALUES (1, $p1)", Params: ops[partsOpAcross].Request.Steps()[0].Params})
	checkReports(t, edited, commits, "TX-3", "operation 1", `{"string":"x"}`, `{"string":"y"}`, "and its statements write")
	txAcross, ok := edited[partsOpAcross].Request.Transaction()
	if !ok {
		t.Fatalf("operation %d is not a Transaction", partsOpAcross)
	}
	txAcross.Straddle = opt.Some(workload.StraddleUsedPartWrite)
	edited[partsOpAcross].Request.Body = txAcross
	onlineReports(t, check.CheckOnlineChanges(nil, edited, nil, nil, nil), "TX-3", "operation 1, a Transaction of the kind used_part_write across the change of operation 2, committed")
}

// TestCheckTransactionsReportsATypeMismatchThatNoStateGives edits the
// history of the script of the changes of the parts so that the insert that
// failed with TYPE_MISMATCH has a Struct of the shape after ADD FIELD,
// which fits the column on each state that the insert can read: the checks
// report TX-4. A Transaction across a change that failed is no Transaction
// that the check of the online changes judges, so the checks report its
// TYPE_MISMATCH the same way.
func TestCheckTransactionsReportsATypeMismatchThatNoStateGives(t *testing.T) {
	ops, commits, _ := runScript(t, partsScriptRequests(), partsScriptOutcomes)
	fits := history.Step{SQL: "INSERT INTO t (k, s) VALUES (2, $p1)", Params: []history.Value{history.StructValue(history.Int64Value(2), history.StringValue("b"), history.NullValue())}}
	edited := withStep(ops, partsOpMismatch, 0, fits)
	checkReports(t, edited, commits, "TX-4", "operation 4 failed with TYPE_MISMATCH", "on no committed state")
	exMismatch, ok := edited[partsOpMismatch].Request.ExecuteTx()
	if !ok {
		t.Fatalf("operation %d is not ExecuteTx", partsOpMismatch)
	}
	var txProbe opt.Val[history.TransactionProbe]
	if exMismatch.Probe == opt.Some(history.KeyReuseExecuteTxProbe()) {
		txProbe = opt.Some(history.KeyReuseTransactionProbe())
	}
	edited[partsOpMismatch].Request.Body = history.TransactionRequest{
		Key:        exMismatch.Key,
		TTLSeconds: exMismatch.TTLSeconds,
		Probe:      txProbe,
		ReadOnly:   exMismatch.ReadOnly,
		Straddle:   opt.Some(workload.StraddleUnusedPartWrite),
		Steps:      exMismatch.Steps,
	}
	checkReports(t, edited, commits, "TX-4", "operation 4 failed with TYPE_MISMATCH", "on no committed state")
}

// lateScriptRequests are the requests of a script whose insert of a Struct
// of the shape after ADD FIELD fails with UNIQUE_VIOLATION, at a key that
// is there. DROP FIELD starts after that insert ended.
func lateScriptRequests() []workload.TxOp {
	return []workload.TxOp{
		ddlOf(1, workload.CreateMarkerTable, "CREATE TABLE t (k INT64, s Struct(a INT64, b Nullable(STRING)), PRIMARY KEY (k))"),
		workload.ExecuteTxOp("", history.Step{SQL: "INSERT INTO t (k, s) VALUES (1, $p1)", Params: []history.Value{history.StructValue(history.Int64Value(1), history.StringValue("a"))}}, workload.MarkerStep(2)),
		ddlOf(3, "ALTER TABLE t ALTER COLUMN s ADD FIELD c Nullable(INT64)"),
		workload.ExecuteTxOp("", history.Step{SQL: "INSERT INTO t (k, s) VALUES (1, $p1)", Params: []history.Value{history.StructValue(history.Int64Value(1), history.StringValue("b"), history.NullValue())}}, workload.MarkerStep(4)),
		ddlOf(5, "ALTER TABLE t ALTER COLUMN s DROP FIELD a"),
	}
}

// TestCheckTransactionsReportsATypeMismatchThatOnlyALaterChangeGives edits
// the history of lateScriptRequests so that the insert failed with
// TYPE_MISMATCH, and adds an entry that no operation committed after the
// entry of DROP FIELD, as the upkeep of the Streams writes one. Only the
// state after DROP FIELD gives the insert TYPE_MISMATCH, and DROP FIELD
// started after the insert ended, so the insert cannot have read it: the
// checks report TX-4. With UNIQUE_VIOLATION, which each state that it can
// have read gives it, they report nothing.
func TestCheckTransactionsReportsATypeMismatchThatOnlyALaterChangeGives(t *testing.T) {
	ops, commits, _ := runScript(t, lateScriptRequests(), []history.Outcome{history.OK, history.OK, history.OK, history.Fail, history.OK})
	if got := ops[3].Reason; got != reasons.UniqueViolation.Reason() {
		t.Fatalf("the insert at a key that is there failed with %q, want UNIQUE_VIOLATION", got)
	}
	last := commits[len(commits)-1]
	e, err := logentry.DecodeEntry(last.LSN, last.Data)
	if err != nil {
		t.Fatal(err)
	}
	late, err := logentry.EncodeEntry(logentry.Entry{LSN: last.LSN + 1, LeaderTime: e.LeaderTime.Next()})
	if err != nil {
		t.Fatal(err)
	}
	commits = append(slices.Clone(commits), history.Commit{LSN: last.LSN + 1, Data: late})
	if vs, err := check.CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Fatalf("CheckTransactions = %v, %v with the late entry, want no violation", vs, err)
	}
	ops = slices.Clone(ops)
	ops[3].Reason = reasons.TypeMismatch.Reason()
	checkReports(t, ops, commits, "TX-4", "operation 3 failed with TYPE_MISMATCH", "on no committed state")
}

// TestCheckTransactionsFollowsALinkThatALaterChangeTakesAway runs a script
// whose batch writes the link p of a row of y and inserts a row of z at a
// key that is there, and fails with UNIQUE_VIOLATION. Then a change turns p
// into a column that links nowhere. The states that the batch can have read
// are before the change, where the write of p reads the row of x that it
// names, so the checks give the batch UNIQUE_VIOLATION on them and report
// nothing.
func TestCheckTransactionsFollowsALinkThatALaterChangeTakesAway(t *testing.T) {
	ops, commits, _ := runScript(t, []workload.TxOp{
		ddlOf(1, workload.CreateMarkerTable, "CREATE TABLE x (k INT64, PRIMARY KEY (k))", "CREATE TABLE y (k INT64, p Nullable(INT64), PRIMARY KEY (k), LINK pl (p) TO x ENFORCED, INDEX (p))", "CREATE TABLE z (k INT64, PRIMARY KEY (k))"),
		workload.ExecuteTxOp("", history.Step{SQL: "INSERT INTO x (k) VALUES (0), (1)"}, history.Step{SQL: "INSERT INTO y (k, p) VALUES (0, 0)"}, history.Step{SQL: "INSERT INTO z (k) VALUES (0)"}, workload.MarkerStep(2)),
		workload.ExecuteTxOp("", history.Step{SQL: "UPDATE y SET p = 1 WHERE k = 0"}, history.Step{SQL: "INSERT INTO z (k) VALUES (0)"}, workload.MarkerStep(3)),
		ddlOf(4, "ALTER TABLE y DROP LINK pl"),
	}, []history.Outcome{history.OK, history.OK, history.Fail, history.OK})
	if got := ops[2].Reason; got != reasons.UniqueViolation.Reason() {
		t.Fatalf("the batch with a row of z that is there failed with %q, want UNIQUE_VIOLATION", got)
	}
	if vs, err := check.CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Fatalf("CheckTransactions = %v, %v, want no violation", vs, err)
	}
}

func TestCrashTxLoadCoversRowsAndEventsAndOnlineDDL(t *testing.T) {
	l := newCrashTxLoad(Seed(1), sqlmodel.DefaultTenantLayout())
	var (
		hasAlterTenant  bool
		hasStraddle     bool
		hasPurge        bool
		hasDropStream   bool
		hasRowsAndEvent bool
	)
	var visit func(op workload.TxOp)
	visit = func(op workload.TxOp) {
		var kvStep, stStep bool
		if ex, ok := op.ExecuteTx(); ok && len(ex.Emits) > 0 {
			stStep = true
		}
		if tx, ok := op.Transaction(); ok {
			if cont, hasCont := tx.Continuation.Get(); hasCont {
				if btw, has := cont.Between.Get(); has {
					btw.Match(workload.TxBetweenCases[struct{}]{
						FenceRace: func(workload.BetweenFenceRace) struct{} { return struct{}{} },
						Forced:    func(workload.BetweenForced) struct{} { return struct{}{} },
						Straddle:  func(workload.BetweenStraddle) struct{} { hasStraddle = true; return struct{}{} },
						Plain:     func(workload.BetweenPlain) struct{} { return struct{}{} },
					})
					for _, b := range btw.Ops() {
						visit(b)
					}
				}
			}
		}
		op.Match(workload.TxOpBodyCases[struct{}]{
			ExecuteTx:         func(workload.ExecuteTxBody) struct{} { return struct{}{} },
			ExecuteTxPageWalk: func(workload.ExecuteTxPageWalkBody) struct{} { return struct{}{} },
			Query:             func(workload.QueryBody) struct{} { return struct{}{} },
			QueryPageWalk: func(b workload.QueryPageWalkBody) struct{} {
				if btw, has := b.Between.Get(); has {
					visit(btw)
				}
				return struct{}{}
			},
			Transaction:         func(workload.TransactionBody) struct{} { return struct{}{} },
			TransactionPageWalk: func(workload.TransactionPageWalkBody) struct{} { return struct{}{} },
		})
		for _, s := range op.Steps() {
			sql := s.SQL
			switch {
			case strings.HasPrefix(sql, "ALTER TABLE "+workload.AltTenantA+" "):
				hasAlterTenant = true
			case sql == "PURGE TENANT":
				hasPurge = true
			case strings.HasPrefix(sql, "DROP STREAM "):
				hasDropStream = true
			case strings.HasPrefix(sql, "EMIT INTO "):
				stStep = true
			case strings.HasPrefix(sql, "INSERT INTO "), strings.HasPrefix(sql, "UPDATE "), strings.HasPrefix(sql, "DELETE "):
				if !strings.Contains(sql, workload.MarkerTable) && !strings.Contains(sql, workload.TenantMarkerTable) {
					kvStep = true
				}
			}
		}
		if kvStep && stStep {
			hasRowsAndEvent = true
		}
	}
	for _, w := range l.Workers {
		for _, op := range w.Ops {
			visit(op)
		}
	}
	for name, ok := range map[string]bool{
		"tenanted standard ALTER TABLE":              hasAlterTenant,
		"DROP COLUMN straddle":                       hasStraddle,
		"PURGE TENANT":                               hasPurge,
		"DROP STREAM":                                hasDropStream,
		"atomic transaction of rows and of an event": hasRowsAndEvent,
	} {
		if !ok {
			t.Errorf("newCrashTxLoad(Seed(1)) missing %s coverage", name)
		}
	}
}

func TestAlterPlanCoversDataShardPartAndBitmapIndexStraddles(t *testing.T) {
	l := workload.NewTxLoad(1, sqlmodel.DefaultTenantLayout())
	var (
		hasCreateDAlty        bool
		hasBitmapPageStraddle bool
		hasDisjointIndexTx    bool
		hasScannedIndexTx     bool
		hasTenantUsedPartTx   bool
		hasTenantUnusedPartTx bool
		hasStraddleKeyReplay  bool
	)
	for _, op := range l.Setup {
		for _, st := range op.Steps() {
			if strings.Contains(st.SQL, "CREATE TABLE "+workload.AltTenantTypes+" ") {
				hasCreateDAlty = true
			}
		}
	}
	var visit func(op workload.TxOp)
	visit = func(op workload.TxOp) {
		op.Match(workload.TxOpBodyCases[struct{}]{
			ExecuteTx:         func(workload.ExecuteTxBody) struct{} { return struct{}{} },
			ExecuteTxPageWalk: func(workload.ExecuteTxPageWalkBody) struct{} { return struct{}{} },
			Query:             func(workload.QueryBody) struct{} { return struct{}{} },
			QueryPageWalk: func(b workload.QueryPageWalkBody) struct{} {
				if btw, has := b.Between.Get(); has {
					if op.Tenant == workload.AltOwnTenant {
						for _, st := range btw.Steps() {
							if st.SQL == "ALTER TABLE "+workload.AltTenantBitmap+" DROP INDEX (b1)" {
								hasBitmapPageStraddle = true
							}
						}
					}
					visit(btw)
				}
				return struct{}{}
			},
			Transaction: func(b workload.TransactionBody) struct{} {
				cont, hasCont := b.Continuation.Get()
				if !hasCont {
					return struct{}{}
				}
				if btw, has := cont.Between.Get(); has {
					if op.Tenant == workload.AltOwnTenant {
						btw.Match(workload.TxBetweenCases[struct{}]{
							FenceRace: func(workload.BetweenFenceRace) struct{} { return struct{}{} },
							Forced:    func(workload.BetweenForced) struct{} { return struct{}{} },
							Plain:     func(workload.BetweenPlain) struct{} { return struct{}{} },
							Straddle: func(v workload.BetweenStraddle) struct{} {
								switch v.Kind {
								case workload.StraddleIndexDisjointWrite:
									hasDisjointIndexTx = true
									if op.IdempotencyKey() != "" {
										hasStraddleKeyReplay = true
									}
								case workload.StraddleIndexScannedWrite:
									hasScannedIndexTx = true
								case workload.StraddleUsedPartWrite:
									hasTenantUsedPartTx = true
								case workload.StraddleUnusedPartWrite:
									hasTenantUnusedPartTx = true
								}
								return struct{}{}
							},
						})
					}
					for _, child := range btw.Ops() {
						visit(child)
					}
				}
				return struct{}{}
			},
			TransactionPageWalk: func(workload.TransactionPageWalkBody) struct{} { return struct{}{} },
		})
	}
	for _, w := range l.Workers {
		for _, op := range w.Ops {
			visit(op)
		}
	}
	for name, ok := range map[string]bool{
		"CREATE TABLE d_alty":            hasCreateDAlty,
		"bitmapIndexPageStraddle":        hasBitmapPageStraddle,
		"bitmapIndexDisjointTxStraddle":  hasDisjointIndexTx,
		"bitmapIndexScannedTxStraddle":   hasScannedIndexTx,
		"tenantPartStraddle used":        hasTenantUsedPartTx,
		"tenantPartStraddle unused":      hasTenantUnusedPartTx,
		"idempotency replay on straddle": hasStraddleKeyReplay,
	} {
		if !ok {
			t.Errorf("newTxLoad(Seed(1)) missing %s coverage", name)
		}
	}

	// Verify CheckOnlineChanges enforces TX_CONFLICT on StraddleIndexScannedWrite.
	dropOp := history.Op{
		ID: 1, Worker: 0, Invoked: 1, Ended: 2, Outcome: history.OK,
		Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "ALTER TABLE " + workload.AltTenantTypes + " DROP INDEX (b2)"}}}},
	}
	badCommit := []history.Op{
		{ID: 0, Worker: 0, Invoked: 0, Ended: 3, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some(workload.AltOwnTenant), Body: history.TransactionRequest{Straddle: opt.Some(workload.StraddleIndexScannedWrite)}}},
		dropOp,
	}
	onlineReports(t, check.CheckOnlineChanges(nil, badCommit, nil, nil, nil), "TX-3", "index_scanned_write", "committed", "TX_CONFLICT")
	goodConflict := []history.Op{
		{ID: 0, Worker: 0, Invoked: 0, Ended: 3, Outcome: history.Fail, Reason: reasons.TxConflict.Reason(), Request: &history.Request{Tenant: opt.Some(workload.AltOwnTenant), Body: history.TransactionRequest{Straddle: opt.Some(workload.StraddleIndexScannedWrite)}}},
		dropOp,
	}
	if vs := check.CheckOnlineChanges(nil, goodConflict, nil, nil, nil); len(vs) > 0 {
		t.Errorf("CheckOnlineChanges on TX_CONFLICT StraddleIndexScannedWrite = %v, want none", vs)
	}
}

// withOrigin returns the column c with the value v of the events from
// before it, as ADD COLUMN gives it.
func withOrigin(t *testing.T, c catalog.Column, v types.Value) catalog.Column {
	t.Helper()
	nsID, err := types.ParseName("schema", "public")
	if err != nil {
		t.Fatal(err)
	}
	objID, err := types.ParseName("object", "alt_ev_s")
	if err != nil {
		t.Fatal(err)
	}
	b, err := codec.OriginDefaultIdent(catalog.KindStream, "public.alt_ev_s", dberr.Qualified(dberr.IdentOf(nsID), dberr.IdentOf(objID)), c, v)
	if err != nil {
		t.Fatal(err)
	}
	c.HasOriginDefault, c.OriginDefault = true, b
	return c
}

// eventsScriptRequests are the requests of a script of ALTER STREAM and
// ALTER QUEUE: events, now and scheduled, before ADD COLUMN, ADD FIELD,
// and DROP COLUMN, an event after them, a link, a rename, and the reads of
// the events and of the scheduled events through the changes.
func eventsScriptRequests() []workload.TxOp {
	later := workload.PeriodValue(workload.AltEventsLater)
	emit := func(m int64, sql string, params ...history.Value) workload.TxOp {
		return workload.ExecuteTxOp("", history.Step{SQL: sql, Params: params}, workload.MarkerStep(m))
	}
	return []workload.TxOp{
		ddlOf(1, workload.CreateTenantType, workload.CreateMarkerTable, workload.CreateAltEvLink,
			"CREATE STREAM alt_ev_s (k INT64, w STRING, v Nullable(STRING) DEFAULT 'x', s Nullable(Struct(a INT64, b Nullable(STRING))), LINK el (k) TO alt_lnk) SET max_bytes = 4MiB",
			"CREATE QUEUE alt_ev_q (k INT64, w STRING) SET max_bytes = 4MiB"),
		emit(2, "EMIT INTO alt_ev_s (k, w, s) VALUES (1, 'a', $p1)", history.StructValue(history.Int64Value(1), history.StringValue("b"))),
		emit(3, "EMIT INTO alt_ev_s (k, w) VALUES (2, 'b') VISIBLE AFTER $p1", later),
		emit(4, "EMIT INTO alt_ev_q (k, w) VALUES (1, 'q') VISIBLE AFTER $p1", later),
		ddlOf(5, "ALTER STREAM alt_ev_s ADD COLUMN c INT64 DEFAULT 5"),
		ddlOf(6, "ALTER STREAM alt_ev_s ALTER COLUMN s ADD FIELD c Nullable(INT64)"),
		ddlOf(7, "ALTER QUEUE alt_ev_q ADD COLUMN c Nullable(STRING) DEFAULT 'qc'"),
		ddlOf(8, "ALTER STREAM alt_ev_s DROP COLUMN v"),
		emit(9, "EMIT INTO alt_ev_s (k, w, s) VALUES (3, 'c', $p1)", history.StructValue(history.Int64Value(3), history.NullValue(), history.Int64Value(4))),
		ddlOf(10, "ALTER STREAM alt_ev_s ADD LINK el2 (k) TO alt_lnk", "ALTER STREAM alt_ev_s RENAME TO alt_ev_s2"),
		workload.QueryStepOp("", history.Step{SQL: "SELECT * FROM alt_ev_s2 ORDER BY _seq"}),
		workload.QueryStepOp("", history.Step{SQL: "SELECT * FROM scheduled_events(alt_ev_s2)"}),
		workload.QueryStepOp("", history.Step{SQL: "SELECT * FROM scheduled_events(alt_ev_q)"}),
		workload.QueryStepOp("", history.Step{SQL: "SELECT * FROM alt_ev_s2" + workload.AltEvStraddleRead}),
	}
}

// The operations of eventsScriptRequests: the entry of ADD COLUMN c, the
// read of the events after the changes, and the read of the first event
// alone.
const (
	eventsOpAdd     = 4
	eventsOpRead    = 10
	eventsOpReadSeq = 13
)

// TestCheckTransactionsFollowsTheEventsScript runs eventsScriptRequests on a
// server: the checks find no violation, and the reads return the value of
// ADD COLUMN in the events from before the column, now and scheduled, and
// no dropped column. A read with another value, a read that returns an event
// twice, a read with ORDER BY _seq out of that order, a read that leaves an
// event out, and an ADD COLUMN that gives the events from before the column
// another value than its DEFAULT are violations.
func TestCheckTransactionsFollowsTheEventsScript(t *testing.T) {
	reqs := eventsScriptRequests()
	outcomes := make([]history.Outcome, len(reqs))
	for i := range outcomes {
		outcomes[i] = history.OK
	}
	ops, commits, layers := runScript(t, reqs, outcomes)
	c, err := check.Transactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Violations()) > 0 {
		t.Fatalf("CheckTransactions reported %v on the script of the changes of the events, want none", c.Violations())
	}
	if vs := check.CheckState(layers, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
		t.Fatalf("CheckState reported %v on the state of the script, want none", vs)
	}
	if c.Scenes()[check.SceneEventsOriginRead] < 1 || c.Scenes()[check.SceneEventsScheduledOrigin] < 2 || c.Scenes()[check.SceneEventsDroppedHidden] < 1 {
		t.Fatalf("the scenes of the script are %v, want the reads of the values of ADD COLUMN, now and scheduled, and of a dropped column", c.Scenes())
	}
	read := ops[eventsOpRead].Response.Results[0]
	cpos := slices.IndexFunc(read.Columns, func(col history.Column) bool { return col.Name == "c" })
	if len(read.Rows) != 2 || cpos < 0 || history.RowText([]history.Value{read.Rows[0][cpos]}) != `[{"int64":5}]` {
		t.Fatalf("the read of the events returned the columns %v and the rows %v, want two events and the value 5 of ADD COLUMN c in the first", read.Columns, read.Rows)
	}
	t.Run("another value", func(t *testing.T) {
		edited := slices.Clone(ops)
		resp := *ops[eventsOpRead].Response
		res := resp.Results[0]
		res.Rows = [][]history.Value{slices.Clone(res.Rows[0]), res.Rows[1]}
		res.Rows[0][cpos] = history.Int64Value(6)
		resp.Results = []history.StepResult{res}
		edited[eventsOpRead].Response = &resp
		checkReports(t, edited, commits, "EV-1", "with values that no definition", `{"int64":6}`)
	})
	t.Run("an event twice", func(t *testing.T) {
		edited := slices.Clone(ops)
		resp := *ops[eventsOpRead].Response
		res := resp.Results[0]
		res.Rows = [][]history.Value{res.Rows[0], res.Rows[0], res.Rows[1]}
		resp.Results = []history.StepResult{res}
		edited[eventsOpRead].Response = &resp
		checkReports(t, edited, commits, "EV-1", "twice")
	})
	t.Run("out of the order of _seq", func(t *testing.T) {
		edited := slices.Clone(ops)
		resp := *ops[eventsOpRead].Response
		res := resp.Results[0]
		res.Rows = [][]history.Value{res.Rows[1], res.Rows[0]}
		resp.Results = []history.StepResult{res}
		edited[eventsOpRead].Response = &resp
		checkReports(t, edited, commits, "TX-3", "ORDER BY _seq")
	})
	t.Run("an event left out", func(t *testing.T) {
		edited := slices.Clone(ops)
		resp := *ops[eventsOpRead].Response
		res := resp.Results[0]
		res.Rows = res.Rows[1:]
		resp.Results = []history.StepResult{res}
		edited[eventsOpRead].Response = &resp
		checkReports(t, edited, commits, "TX-2", "does not return its event")
	})
	// The read of the first event alone returns that event, and the checks
	// hold it to that event: another event, or none, is a violation.
	seqRead := ops[eventsOpReadSeq].Response.Results[0]
	if len(seqRead.Rows) != 1 || history.RowText(seqRead.Rows[0]) != history.RowText(read.Rows[0]) {
		t.Fatalf("the read of the event of _seq 1 returned the rows %v, want the first event %v", seqRead.Rows, read.Rows[0])
	}
	t.Run("another sequence number", func(t *testing.T) {
		edited := slices.Clone(ops)
		resp := *ops[eventsOpReadSeq].Response
		res := resp.Results[0]
		res.Rows = [][]history.Value{read.Rows[1]}
		resp.Results = []history.StepResult{res}
		edited[eventsOpReadSeq].Response = &resp
		checkReports(t, edited, commits, "TX-3", "reads the event of the sequence number 1")
	})
	t.Run("the event of the sequence number left out", func(t *testing.T) {
		edited := slices.Clone(ops)
		resp := *ops[eventsOpReadSeq].Response
		res := resp.Results[0]
		res.Rows = nil
		resp.Results = []history.StepResult{res}
		edited[eventsOpReadSeq].Response = &resp
		checkReports(t, edited, commits, "TX-2", "does not return its event")
	})
	t.Run("another value of ADD COLUMN", func(t *testing.T) {
		add := slices.IndexFunc(commits, func(cm history.Commit) bool { i, ok := c.CommitOp(cm.LSN); return ok && i == eventsOpAdd })
		edited := slices.Clone(commits)
		edited[add] = editEntry(t, commits[add], func(ms []logentry.Mutation) []logentry.Mutation {
			for k, m := range ms {
				put, ok := m.(logentry.TablePut)
				if !ok || !bytes.HasPrefix(put.Key, keys.Descriptor.Tag()) {
					continue
				}
				id, err := catalog.DecodeDescriptorKey(put.Key)
				if err != nil {
					t.Fatal(err)
				}
				d, err := catalog.DecodeDescriptor(id, put.Value)
				if err != nil {
					t.Fatal(err)
				}
				s, ok := d.(*catalog.Stream)
				if !ok {
					continue
				}
				col := &s.Schema.Columns[len(s.Schema.Columns)-1]
				*col = withOrigin(t, *col, types.Int64Value(6))
				if put.Value, err = catalog.EncodeDescriptor(s); err != nil {
					t.Fatal(err)
				}
				ms[k] = put
			}
			return ms
		})
		checkReports(t, ops, edited, "TX-2", "that its ALTER statements do not give", "value from before it")
	})
}

// TestEventCreateAndAlterWriteTheUsersOfATenantType runs a CREATE STREAM
// and a CREATE QUEUE of objects of the changes with the TENANT KEY of a
// tenant type, each alone in its batch, and an ALTER of each: the entries
// write the descriptor of the type, which lists its users, and the checks
// find no violation.
func TestEventCreateAndAlterWriteTheUsersOfATenantType(t *testing.T) {
	reqs := []workload.TxOp{
		ddlOf(1, workload.CreateTenantType, workload.CreateMarkerTable),
		ddlOf(2, "CREATE STREAM alt_ev_t (g h_tenant, k INT64) TENANT KEY (g)"),
		ddlOf(3, "CREATE QUEUE alt_ev_tq (g h_tenant, k INT64) TENANT KEY (g)"),
		ddlOf(4, "ALTER STREAM alt_ev_t ADD COLUMN c Nullable(INT64)"),
		ddlOf(5, "ALTER QUEUE alt_ev_tq ADD COLUMN c Nullable(INT64)"),
	}
	ops, commits, _ := runScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK})
	c, err := check.Transactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Violations()) > 0 {
		t.Fatalf("CheckTransactions reported %v on the users of a tenant type, want none", c.Violations())
	}
}

// TestEventStraddlesOnAServer runs a Transaction of each kind across an
// ALTER STREAM on a server, as the worker of the changes sends them: each
// ends as the rules of the changes say, and the checks find no violation.
func TestEventStraddlesOnAServer(t *testing.T) {
	straddle := func(kind string, first []history.Step, change workload.TxOp, rest []history.Step) workload.TxOp {
		return workload.BetweenTxOp("", first, workload.NewBetweenStraddle(kind, change), func([]history.StepResult) ([]history.Step, bool) { return rest, false })
	}
	read := history.Step{SQL: "SELECT _event_id, _seq, k FROM alt_ev_s" + workload.AltEvStraddleRead}
	reqs := []workload.TxOp{
		ddlOf(1, workload.CreateTenantType, workload.CreateMarkerTable, "CREATE STREAM alt_ev_s (k INT64, v Nullable(STRING) DEFAULT 'x', d0 Nullable(INT64), d1 Nullable(INT64), d2 Nullable(INT64), d3 Nullable(INT64))"),
		straddle(workload.StraddleReadOnly, []history.Step{{SQL: "SELECT _event_id, d0 FROM alt_ev_s" + workload.AltEvStraddleRead}}, ddlOf(2, "ALTER STREAM alt_ev_s DROP COLUMN d0"), []history.Step{read}),
		straddle(workload.StraddleDisjointWrite, []history.Step{read}, ddlOf(3, "ALTER STREAM alt_ev_s DROP COLUMN d1"), []history.Step{{SQL: "EMIT INTO alt_ev_s (k) VALUES (1)"}, workload.MarkerStep(4)}),
		straddle(workload.StraddleWriteDropped, []history.Step{read}, ddlOf(5, "ALTER STREAM alt_ev_s DROP COLUMN d2"), []history.Step{{SQL: "EMIT INTO alt_ev_s (k, d2) VALUES (2, 2)"}, workload.MarkerStep(6)}),
		straddle(workload.StraddleReadDroppedWrite, []history.Step{{SQL: "SELECT * FROM alt_ev_s" + workload.AltEvStraddleRead}}, ddlOf(7, "ALTER STREAM alt_ev_s DROP COLUMN d3"), []history.Step{{SQL: "EMIT INTO alt_ev_s (k) VALUES (3)"}, workload.MarkerStep(8)}),
		straddle(workload.StraddleAddColumnWrite, []history.Step{read}, ddlOf(9, "ALTER STREAM alt_ev_s ADD COLUMN c Nullable(INT64) DEFAULT 11"), []history.Step{{SQL: "EMIT INTO alt_ev_s (k) VALUES (4)"}, workload.MarkerStep(10)}),
		straddle(workload.StraddleUsedPartWrite, []history.Step{{SQL: "EMIT INTO alt_ev_s (k) VALUES (5)"}}, ddlOf(11, "ALTER STREAM alt_ev_s ALTER COLUMN v SET DEFAULT 'y'"), []history.Step{workload.MarkerStep(12)}),
		straddle(workload.StraddleUnusedPartWrite, []history.Step{{SQL: "EMIT INTO alt_ev_s (k, v) VALUES (6, 'v')"}}, ddlOf(13, "ALTER STREAM alt_ev_s ALTER COLUMN v SET DEFAULT 'z'"), []history.Step{workload.MarkerStep(14)}),
		workload.QueryStepOp("", history.Step{SQL: "SELECT * FROM alt_ev_s"}),
	}
	// Each Transaction is an operation before the change that its client
	// sends between its statements.
	outcomes := []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK, history.Fail, history.OK, history.Fail, history.OK, history.OK, history.OK, history.Fail, history.OK, history.OK, history.OK, history.OK}
	ops, commits, _ := runScript(t, reqs, outcomes)
	c, err := check.Transactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Violations()) > 0 {
		t.Fatalf("CheckTransactions reported %v on the Transactions across ALTER STREAM, want none", c.Violations())
	}
	for kind, scene := range check.EventStraddleScenes {
		if c.Scenes()[scene] != 1 {
			t.Errorf("the scene %s of the Transaction of the kind %s happened %d times, want once", scene, kind, c.Scenes()[scene])
		}
	}
}

// TestAReadOfOneEventCommitsAcrossAnEmit runs two Transactions on a server
// that read the events of a Stream, and between their statements an EMIT to
// the Stream that commits: the Transaction that reads the event of _seq 1
// alone, as altEvStraddleRead does, commits, and the one that reads every
// event fails with TX_CONFLICT.
func TestAReadOfOneEventCommitsAcrossAnEmit(t *testing.T) {
	emit := func(m, k int64) workload.TxOp {
		return workload.ExecuteTxOp("", history.Step{SQL: "EMIT INTO alt_ev_s (k) VALUES ($p1)", Params: []history.Value{history.Int64Value(k)}}, workload.MarkerStep(m))
	}
	tx := func(read string, m, k int64) workload.TxOp {
		between := emit(m, k)
		rest := []history.Step{{SQL: "EMIT INTO alt_ev_s (k) VALUES ($p1)", Params: []history.Value{history.Int64Value(k + 1)}}, workload.MarkerStep(m + 1)}
		return workload.BetweenTxOp("", []history.Step{{SQL: read}}, workload.NewBetweenPlain(between), func([]history.StepResult) ([]history.Step, bool) { return rest, false })
	}
	reqs := []workload.TxOp{
		ddlOf(1, workload.CreateTenantType, workload.CreateMarkerTable, "CREATE STREAM alt_ev_s (k INT64)"),
		emit(2, 0),
		tx("SELECT _event_id, _seq, k FROM alt_ev_s"+workload.AltEvStraddleRead, 3, 1),
		tx("SELECT _event_id, _seq, k FROM alt_ev_s", 5, 3),
	}
	// Each Transaction is an operation before the EMIT that its client
	// sends between its statements.
	ops, commits, _ := runScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.Fail, history.OK})
	if got := ops[4].Reason; got != reasons.TxConflict.Reason() {
		t.Fatalf("the Transaction that reads every event across an EMIT failed with %q (%s), want %s", got, ops[4].Error, reasons.TxConflict.Reason())
	}
	c, err := check.Transactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Violations()) > 0 {
		t.Fatalf("CheckTransactions reported %v on the Transactions across an EMIT, want none", c.Violations())
	}
}

// TestEventsPlanReadsOneEventInItsTransactions checks that each read of the
// visible events of altEvStream in a Transaction of the worker of the
// changes reads the event of one sequence number: the workers emit to the
// Stream while the Transaction runs, and a read of every event would
// conflict with their EMITs.
func TestEventsPlanReadsOneEventInItsTransactions(t *testing.T) {
	l := workload.NewTxLoad(1, sqlmodel.DefaultTenantLayout())
	reads := 0
	var visit func(op workload.TxOp, inTx bool)
	visit = func(op workload.TxOp, inTx bool) {
		inTx = inTx || op.Method() == history.MethodTransaction
		steps := slices.Clone(op.Steps())
		straddleKind := ""
		var children []workload.TxOp
		if tx, ok := op.Transaction(); ok {
			if cont, hasCont := tx.Continuation.Get(); hasCont {
				if btw, has := cont.Between.Get(); has {
					children = btw.Ops()
					btw.Match(workload.TxBetweenCases[struct{}]{
						FenceRace: func(workload.BetweenFenceRace) struct{} { return struct{}{} },
						Forced:    func(workload.BetweenForced) struct{} { return struct{}{} },
						Plain:     func(workload.BetweenPlain) struct{} { return struct{}{} },
						Straddle:  func(v workload.BetweenStraddle) struct{} { straddleKind = v.Kind; return struct{}{} },
					})
				}
				if straddleKind != "" && cont.Decide != nil {
					rest, _ := cont.Decide(nil)
					steps = append(steps, rest...)
				}
			}
		}
		for _, st := range steps {
			p, err := syntax.Parse(st.SQL)
			if err != nil {
				continue
			}
			name, scheduled, ok := check.StreamRead(p.Statement)
			if !inTx || !ok || scheduled || name != workload.AltEvStream {
				continue
			}
			reads++
			if seq, ok := check.SeqEqualRead(p.Statement.(*syntax.Query), st); !ok || seq != 1 {
				t.Errorf("a Transaction of the kind %q reads the events of %s with %q, want the event of _seq 1 alone", straddleKind, workload.AltEvStream, st.SQL)
			}
		}
		for _, b := range children {
			visit(b, inTx)
		}
	}
	for _, w := range l.Workers {
		for _, op := range w.Ops {
			visit(op, false)
		}
	}
	if reads == 0 {
		t.Fatalf("no Transaction of the plan reads the events of %s", workload.AltEvStream)
	}
}

// TestEventsPlanCoversEachChange checks that the worker of the changes of
// the load of each seed sends each instant change of a Stream and of a
// Queue, each change that the rules forbid as a request that fails by its
// plan, an EMIT over each lowered limit, and a Transaction of each kind
// across a change of the events.
func TestEventsPlanCoversEachChange(t *testing.T) {
	l := workload.NewTxLoad(1, sqlmodel.DefaultTenantLayout())
	actions := map[string]bool{}
	straddles := map[string]bool{}
	failures := map[string]bool{}
	straddleKindOf := func(op workload.TxOp) (string, []workload.TxOp) {
		tx, ok := op.Transaction()
		if !ok {
			return "", nil
		}
		cont, hasCont := tx.Continuation.Get()
		if !hasCont {
			return "", nil
		}
		btw, has := cont.Between.Get()
		if !has {
			return "", nil
		}
		kind := btw.Match(workload.TxBetweenCases[string]{
			FenceRace: func(workload.BetweenFenceRace) string { return "" },
			Forced:    func(workload.BetweenForced) string { return "" },
			Plain:     func(workload.BetweenPlain) string { return "" },
			Straddle:  func(v workload.BetweenStraddle) string { return v.Kind },
		})
		return kind, btw.Ops()
	}
	var visit func(op workload.TxOp)
	visit = func(op workload.TxOp) {
		kind, children := straddleKindOf(op)
		if kind != "" && len(children) > 0 {
			_, grand := straddleKindOf(children[0])
			if check.EventAlters(children[0].Steps()) || len(grand) > 0 && check.EventAlters(grand[0].Steps()) {
				straddles[kind] = true
			}
		}
		for _, st := range op.Steps() {
			p, err := syntax.Parse(st.SQL)
			if err != nil {
				continue
			}
			var e *syntax.AlterEvents
			switch s := p.Statement.(type) {
			case *syntax.AlterStream:
				e = &s.AlterEvents
			case *syntax.AlterQueue:
				e = &s.AlterEvents
			case *syntax.Emit:
				if op.FailsWith != "" && check.IsAlterEventsName(s.Stream.Name.Name) {
					failures[op.FailsWith] = true
				}
			}
			if e == nil || !check.IsAlterEventsName(e.Name.Name.Name) {
				continue
			}
			what := "SET"
			if e.Alter != nil {
				what = e.Alter.Action.String()
			}
			if op.FailsWith != "" {
				failures[what+" "+op.FailsWith] = true
				continue
			}
			actions[what] = true
			for _, s := range e.Settings {
				actions["SET "+s.Name.Name] = true
			}
		}
		for _, b := range children {
			visit(b)
		}
	}
	for _, w := range l.Workers {
		for _, op := range w.Ops {
			visit(op)
		}
	}
	for _, a := range []syntax.AlterAction{
		syntax.AlterAddColumn, syntax.AlterDropColumn, syntax.AlterRenameTable, syntax.AlterRenameColumn, syntax.AlterSetDefault, syntax.AlterDropDefault,
		syntax.AlterSetDataType, syntax.AlterDropExpression, syntax.AlterAddField, syntax.AlterRenameField, syntax.AlterDropField,
		syntax.AlterAddLink, syntax.AlterDropLink, syntax.AlterDropConstraint, syntax.AlterAddConstraint,
	} {
		if !actions[a.String()] {
			t.Errorf("the plan sends no ALTER STREAM or ALTER QUEUE ... %s", a)
		}
	}
	for _, s := range []string{"max_bytes", "max_bytes_per_tenant", "on_full", "max_age", "max_delivering", "max_delivering_per_tenant", "ack_wait", "max_deliver"} {
		if !actions["SET "+s] {
			t.Errorf("the plan sends no SET %s = ...", s)
		}
	}
	for kind := range check.EventStraddleScenes {
		if !straddles[kind] {
			t.Errorf("the plan sends no Transaction of the kind %s across a change of the events", kind)
		}
	}
	invalid := reasons.InvalidRequest.Reason()
	for _, f := range []string{
		syntax.AlterAddColumn.String() + " " + invalid, syntax.AlterAddColumn.String() + " " + reasons.CheckViolation.Reason(),
		syntax.AlterAddIndex.String() + " " + invalid, syntax.AlterAddLink.String() + " " + invalid, syntax.AlterAddConstraint.String() + " " + invalid,
		syntax.AlterSetDataType.String() + " " + invalid, syntax.AlterAddField.String() + " " + invalid, syntax.AlterDropColumn.String() + " " + invalid,
		syntax.AlterDropColumn.String() + " " + reasons.DependentsExist.Reason(), syntax.AlterSetDefault.String() + " " + invalid, "SET " + invalid,
		reasons.BufferFull.Reason(), reasons.TenantQuotaExceeded.Reason(),
	} {
		if !failures[f] {
			t.Errorf("the plan sends no request that fails by its plan with %s", f)
		}
	}
}
