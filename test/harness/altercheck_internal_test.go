package harness

import (
	"bytes"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/columnar"
)

// alterScriptRequests are the requests of a script of ALTER TABLE on one
// table: it adds a column with a DEFAULT to rows that are there, drops a
// field of a Struct and adds a field of the same name, renames a column and
// renames the table, while a Transaction that wrote the table before the
// renames commits after them, drops the index of another table, whose row
// keeps its internal row ID until a write of it, and takes away the two
// links to that table, so that a delete of the row that they named
// succeeds. The reads at the end see the rows through the changes.
func alterScriptRequests() []txOp {
	ddl := func(m int64, sqls ...string) txOp {
		op := txOp{method: MethodExecuteTx, key: ddlMarkerKey(m)}
		for _, sql := range sqls {
			op.steps = append(op.steps, Step{SQL: sql})
		}
		return op
	}
	renames := ddl(7, "ALTER TABLE t RENAME COLUMN n TO m", "ALTER TABLE t RENAME TO u")
	return []txOp{
		ddl(1, createMarkerTable, "CREATE TABLE t (k INT64, n INT64, s Struct(a INT64, b Nullable(STRING)), PRIMARY KEY (k))", "CREATE TABLE x (k INT64, n INT64, PRIMARY KEY (k), INDEX (n))",
			"CREATE TABLE y (k INT64, p Nullable(INT64), q Nullable(INT64), PRIMARY KEY (k), LINK pl (p) TO x, LINK ql (q) TO x)"),
		{method: MethodExecuteTx, steps: []Step{{SQL: "INSERT INTO t (k, n, s) VALUES (1, 10, ?)", Params: []Value{StructValue(Int64Value(1), StringValue("x"))}}, {SQL: "INSERT INTO x (k, n) VALUES (1, 10)"}, {SQL: "INSERT INTO y (k, p, q) VALUES (1, 1, 1)"}, markerStep(2)}},
		ddl(3, "ALTER TABLE t ADD COLUMN c INT64 DEFAULT 5"),
		ddl(4, "ALTER TABLE t ALTER COLUMN s DROP FIELD a", "ALTER TABLE t ALTER COLUMN s ADD FIELD a Nullable(INT64)"),
		{method: MethodExecuteTx, steps: []Step{{SQL: "INSERT INTO t (k, n, s) VALUES (2, 20, ?)", Params: []Value{StructValue(StringValue("y"), Int64Value(7))}}, markerStep(5)}},
		{method: MethodTransaction, steps: []Step{{SQL: "UPDATE t SET n = n + 1 WHERE k = 1"}}, between: &renames, decide: func([]StepResult) ([]Step, bool) {
			return []Step{markerStep(6)}, false
		}},
		ddl(8, "ALTER TABLE x DROP INDEX (n)"),
		{method: MethodExecuteTx, steps: []Step{{SQL: "UPDATE x SET n = 11 WHERE k = 1"}, markerStep(9)}},
		ddl(10, "ALTER TABLE y DROP LINK pl", "ALTER TABLE y DROP LINK ql", "ALTER TABLE y DROP COLUMN q"),
		{method: MethodExecuteTx, steps: []Step{{SQL: "DELETE FROM x WHERE k = 1"}, markerStep(11)}},
		{method: MethodQuery, steps: []Step{selectAll("u")}},
	}
}

// alterScriptOutcomes are the outcomes of alterScriptRequests: each request
// succeeds, and the renames that the Transaction sends between its
// statements are an operation of their own before its end.
var alterScriptOutcomes = []Outcome{OK, OK, OK, OK, OK, OK, OK, OK, OK, OK, OK, OK}

// TestCheckTransactionsFindsNoViolationInTheAlterScript runs the script of
// ALTER TABLE on a server: the checks follow the rows through each change,
// so the read at the end sees the value of the added column in the row from
// before it, and NULL in the field that the script added after the drop of
// a field of the same name. The Transaction across the renames commits with
// the names of its snapshot, and the serial run sends the names of the
// state before its entry.
func TestCheckTransactionsFindsNoViolationInTheAlterScript(t *testing.T) {
	ops, commits, layers := runScript(t, alterScriptRequests(), alterScriptOutcomes)
	c, err := checkTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.violations) > 0 {
		t.Fatalf("CheckTransactions reported %v on the script of ALTER TABLE, want none", c.violations)
	}
	if vs := CheckState(layers); len(vs) > 0 {
		t.Fatalf("CheckState reported %v on the state of the script of ALTER TABLE, want none", vs)
	}
	last := ops[len(ops)-1]
	want := `[{"int64":1},{"int64":11},{"struct":[{"string":"x"},{"null":true}]},{"int64":5}]`
	if rows := last.Response.Results[0].Rows; len(rows) != 2 || rowText(rows[0]) != want && rowText(rows[1]) != want {
		t.Fatalf("the read of the script returned %v, want a row %s", rows, want)
	}
	tx := commitOf(t, commits, 6)
	steps, ok := c.boundSteps[commits[tx].LSN]
	if !ok || len(steps) == 0 || steps[0].SQL != "UPDATE u SET m = m + 1 WHERE k = 1" {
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
		setup        []Step
	}{
		{name: "without a tenant", setup: []Step{{SQL: createMarkerTable}, {SQL: "CREATE TABLE t (k INT64, n INT64, PRIMARY KEY (k))"}}},
		{name: "with a tenant", tenant: "a", setup: []Step{{SQL: createTenantMarkerTable}, {SQL: "CREATE TABLE t (g STRING, k INT64, n INT64, TENANT KEY (g), PRIMARY KEY (k))"}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			rename := txOp{method: MethodExecuteTx, key: ddlMarkerKey(4), steps: []Step{{SQL: "ALTER TABLE t RENAME COLUMN n TO m"}}}
			reqs := []txOp{
				{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: c.setup},
				{method: MethodTransaction, tenant: c.tenant, steps: []Step{{SQL: "UPDATE t SET n = 1 WHERE k = 1"}}, between: &rename, decide: func([]StepResult) ([]Step, bool) {
					return []Step{markerStepIn(c.tenant, 3)}, false
				}},
			}
			outcomes := []Outcome{OK, OK, OK}
			if c.tenant != "" {
				other := txOp{method: MethodExecuteTx, tenant: "b", steps: []Step{{SQL: "INSERT INTO t (k, n) VALUES (1, 10)"}, markerStepIn("b", 2)}}
				reqs = slices.Insert(reqs, 1, other)
				outcomes = append(outcomes, OK)
			}
			ops, commits, state := runScript(t, reqs, outcomes)
			if res := ops[len(ops)-2].Response.Results; len(res) == 0 || res[0].Count != 0 {
				t.Fatalf("the UPDATE of the Transaction gave %v, want the count 0", res)
			}
			ch, err := checkTransactions(ops, commits)
			if err != nil {
				t.Fatal(err)
			}
			if len(ch.violations) > 0 {
				t.Fatalf("CheckTransactions reported %v, want none", ch.violations)
			}
			if vs := runSerialCheck(t, ops, commits, state); len(vs) > 0 {
				t.Fatalf("the checks of the serial run reported %v, want none", vs)
			}
			tx := commitOf(t, commits, 3)
			steps, ok := ch.boundSteps[commits[tx].LSN]
			if !ok || len(steps) == 0 || steps[0].SQL != "UPDATE t SET m = 1 WHERE k = 1" {
				t.Fatalf("the Transaction across the rename runs as %v in the serial run, want the names of the state before its entry", steps)
			}
		})
	}
}

// editTable returns the commit c with the definition of the table that its
// entry writes changed by edit.
func editTable(t *testing.T, c Commit, edit func(*catalog.Table)) Commit {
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
				def.IncomingTableLinks = append(def.IncomingTableLinks, catalog.IncomingTableLink{Table: def.ID, Link: 1, TableName: "public.x", LinkName: "pl"})
			}
		})
		checkReports(t, ops, edited, "TX-2", "whose links the statements of the batch take away", "links to the table")
	})
	t.Run("row", func(t *testing.T) {
		var put logentry.TablePut
		for _, m := range effectsOf(t, commits[row]) {
			if p, ok := m.(logentry.TablePut); ok && bytes.HasPrefix(p.Key, keys.TableRow.Tag()) && !bytes.HasPrefix(p.Key, mustRowPrefix(t, commits, markerTable)) {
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
func mustRowPrefix(t *testing.T, commits []Commit, name string) []byte {
	t.Helper()
	span := rowSpanOf(t, commits, name)
	return span.Start
}

// TestProjectValueMovesFieldsByTheirIDs projects a Struct through the drop
// of a field and the add of a field of the same name, which takes a new ID:
// the old value does not appear in the new field.
func TestProjectValueMovesFieldsByTheirIDs(t *testing.T) {
	from, err := types.StructOf([]types.Field{{Name: "a", ID: 1, Type: types.Of(types.Int64)}, {Name: "b", ID: 2, Type: types.Of(types.String)}})
	if err != nil {
		t.Fatal(err)
	}
	nullable, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	to, err := types.StructOf([]types.Field{{Name: "bb", ID: 2, Type: types.Of(types.String)}, {Name: "a", ID: 3, Type: nullable}})
	if err != nil {
		t.Fatal(err)
	}
	got := projectValue(StructValue(Int64Value(1), StringValue("x")), from, to)
	if want := StructValue(StringValue("x"), NullValue()); rowText([]Value{got}) != rowText([]Value{want}) {
		t.Fatalf("projectValue = %s, want %s", rowText([]Value{got}), rowText([]Value{want}))
	}
}

// TestRenameCandidatesFollowTheRenamesAfterTheStart checks the names that a
// transaction can have used: each rename after the start of the
// transaction, through the later renames, from the latest one.
func TestRenameCandidatesFollowTheRenamesAfterTheStart(t *testing.T) {
	c := &txChecker{
		ops:       []Op{{ID: 0, Outcome: OK, Invoked: 0, Ended: 1}, {ID: 1, Invoked: 2, Ended: 9}},
		committed: map[int][]logentry.LSN{0: {3}},
		model:     &txModel{renames: []rename{{lsn: 2, from: "x", to: "y"}, {lsn: 5, from: "a", to: "b"}, {lsn: 6, from: "b", to: "a"}, {lsn: 7, from: "c", to: "d"}}},
	}
	got := c.renameCandidates(1, 8)
	want := []map[string]string{{"c": "d"}, {"b": "a", "c": "d"}, {"c": "d"}}
	if len(got) != 2 || !maps.Equal(got[0], want[0]) || !maps.Equal(got[1], want[1]) {
		t.Fatalf("renameCandidates = %v, want %v", got, want[:2])
	}
	steps := renameSteps([]Step{{SQL: "UPDATE b SET bc = 1 WHERE c = 2"}}, got[1])
	if steps[0].SQL != "UPDATE a SET bc = 1 WHERE d = 2" {
		t.Fatalf("renameSteps = %q, want the whole words renamed", steps[0].SQL)
	}
}

// TestColumnSetsAlterGivesTheRowsFromBeforeTheValue checks the model of the
// Columnar Store across ColumnarAlterTable: the rows of the table from before
// an added column get its value, a later row with no field of it stays NULL,
// and a drop removes the field of each row.
func TestColumnSetsAlterGivesTheRowsFromBeforeTheValue(t *testing.T) {
	field := func(id uint32, payload byte) rowField { return rowField{column: id, payload: []byte{payload}} }
	value := func(fs ...rowField) []byte {
		v, err := alterRowValue(nil, nil, fs)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	cols := columnSets{}
	cols.appended(logentry.ColumnarAppend{TableID: 9, Columns: []logentry.ColumnarColumnSpec{{ColumnID: 1}, {ColumnID: 2}}})
	rows, err := cols.alter(logentry.ColumnarAlterTable{TableID: 9, Columns: []logentry.ColumnarAlterColumn{{ColumnID: 1}, {ColumnID: 2}, {ColumnID: 3, HasOriginDefault: true, OriginDefault: []byte{6}}}}, []columnar.Row{{Value: value(field(1, 1), field(2, 2))}})
	if err != nil {
		t.Fatal(err)
	}
	if want := value(field(1, 1), field(2, 2), field(3, 6)); !bytes.Equal(rows[0].Value, want) {
		t.Fatalf("the row from before the column is %x, want %x", rows[0].Value, want)
	}
	rows = append(rows, columnar.Row{Value: value(field(1, 4))})
	rows, err = cols.alter(logentry.ColumnarAlterTable{TableID: 9, Columns: []logentry.ColumnarAlterColumn{{ColumnID: 1}, {ColumnID: 3, HasOriginDefault: true, OriginDefault: []byte{6}}}, DroppedColumnIDs: []uint32{2}}, rows)
	if err != nil {
		t.Fatal(err)
	}
	if want := value(field(1, 1), field(3, 6)); !bytes.Equal(rows[0].Value, want) {
		t.Fatalf("the first row after the drop is %x, want %x", rows[0].Value, want)
	}
	if want := value(field(1, 4)); !bytes.Equal(rows[1].Value, want) {
		t.Fatalf("the row after the add is %x, want %x", rows[1].Value, want)
	}
}

// partsScriptRequests are the requests of a script of the changes of the
// parts of the definitions of columns: a Transaction that names the column
// v in its insert runs across SET DEFAULT of v, and commits. Then an insert
// of a Struct of the shape before ADD FIELD fails with TYPE_MISMATCH after
// it, and an insert of the new shape succeeds.
func partsScriptRequests() []txOp {
	ddl := func(m int64, sqls ...string) txOp {
		op := txOp{method: MethodExecuteTx, key: ddlMarkerKey(m)}
		for _, sql := range sqls {
			op.steps = append(op.steps, Step{SQL: sql})
		}
		return op
	}
	setDefault := ddl(3, "ALTER TABLE t ALTER COLUMN v SET DEFAULT 'y'")
	return []txOp{
		ddl(1, createMarkerTable, "CREATE TABLE t (k INT64, v Nullable(STRING) DEFAULT 'x', s Struct(a INT64, b Nullable(STRING)), PRIMARY KEY (k))"),
		{method: MethodTransaction, steps: []Step{{SQL: "INSERT INTO t (k, v, s) VALUES (1, 'x', ?)", Params: []Value{StructValue(Int64Value(1), StringValue("a"))}}}, between: &setDefault, decide: func([]StepResult) ([]Step, bool) {
			return []Step{markerStep(2)}, false
		}},
		ddl(4, "ALTER TABLE t ALTER COLUMN s ADD FIELD c Nullable(INT64)"),
		{method: MethodExecuteTx, steps: []Step{{SQL: "INSERT INTO t (k, s) VALUES (2, ?)", Params: []Value{StructValue(Int64Value(2), StringValue("b"))}}, markerStep(5)}},
		{method: MethodExecuteTx, steps: []Step{{SQL: "INSERT INTO t (k, s) VALUES (3, ?)", Params: []Value{StructValue(Int64Value(3), StringValue("c"), NullValue())}}, markerStep(6)}},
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
var partsScriptOutcomes = []Outcome{OK, OK, OK, OK, Fail, OK}

// withStep returns ops with the statement j of operation i replaced by st.
func withStep(ops []Op, i, j int, st Step) []Op {
	ops = slices.Clone(ops)
	req := *ops[i].Request
	req.Steps = slices.Clone(req.Steps)
	req.Steps[j] = st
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
	if vs, err := CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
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
	edited := withStep(ops, partsOpAcross, 0, Step{SQL: "INSERT INTO t (k, s) VALUES (1, ?)", Params: ops[partsOpAcross].Request.Steps[0].Params})
	checkReports(t, edited, commits, "TX-3", "operation 1", `{"string":"x"}`, `{"string":"y"}`, "and its statements write")
	edited[partsOpAcross].Request.Straddle = StraddleUsedPartWrite
	onlineReports(t, CheckOnlineChanges(nil, edited), "TX-3", "operation 1, a Transaction of the kind used_part_write across the change of operation 2, committed")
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
	fits := Step{SQL: "INSERT INTO t (k, s) VALUES (2, ?)", Params: []Value{StructValue(Int64Value(2), StringValue("b"), NullValue())}}
	edited := withStep(ops, partsOpMismatch, 0, fits)
	checkReports(t, edited, commits, "TX-4", "operation 4 failed with TYPE_MISMATCH", "on no committed state")
	edited[partsOpMismatch].Request.Straddle = StraddleUnusedPartWrite
	checkReports(t, edited, commits, "TX-4", "operation 4 failed with TYPE_MISMATCH", "on no committed state")
}

// lateScriptRequests are the requests of a script whose insert of a Struct
// of the shape after ADD FIELD fails with UNIQUE_VIOLATION, at a key that
// is there. DROP FIELD starts after that insert ended.
func lateScriptRequests() []txOp {
	ddl := func(m int64, sqls ...string) txOp {
		op := txOp{method: MethodExecuteTx, key: ddlMarkerKey(m)}
		for _, sql := range sqls {
			op.steps = append(op.steps, Step{SQL: sql})
		}
		return op
	}
	return []txOp{
		ddl(1, createMarkerTable, "CREATE TABLE t (k INT64, s Struct(a INT64, b Nullable(STRING)), PRIMARY KEY (k))"),
		{method: MethodExecuteTx, steps: []Step{{SQL: "INSERT INTO t (k, s) VALUES (1, ?)", Params: []Value{StructValue(Int64Value(1), StringValue("a"))}}, markerStep(2)}},
		ddl(3, "ALTER TABLE t ALTER COLUMN s ADD FIELD c Nullable(INT64)"),
		{method: MethodExecuteTx, steps: []Step{{SQL: "INSERT INTO t (k, s) VALUES (1, ?)", Params: []Value{StructValue(Int64Value(1), StringValue("b"), NullValue())}}, markerStep(4)}},
		ddl(5, "ALTER TABLE t ALTER COLUMN s DROP FIELD a"),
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
	ops, commits, _ := runScript(t, lateScriptRequests(), []Outcome{OK, OK, OK, Fail, OK})
	if got := ops[3].Reason; got != reasons.UniqueViolation.Reason() {
		t.Fatalf("the insert at a key that is there failed with %q, want UNIQUE_VIOLATION", got)
	}
	last := commits[len(commits)-1]
	e, err := logentry.DecodeEntry(last.LSN, last.Data)
	if err != nil {
		t.Fatal(err)
	}
	late, err := logentry.EncodeEntry(logentry.Entry{LSN: last.LSN + 1, LeaderTime: e.LeaderTime})
	if err != nil {
		t.Fatal(err)
	}
	commits = append(slices.Clone(commits), Commit{LSN: last.LSN + 1, Data: late})
	if vs, err := CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Fatalf("CheckTransactions = %v, %v with the late entry, want no violation", vs, err)
	}
	ops = slices.Clone(ops)
	ops[3].Reason = reasons.TypeMismatch.Reason()
	checkReports(t, ops, commits, "TX-4", "operation 3 failed with TYPE_MISMATCH", "on no committed state")
}

// TestUpperStopsAtACommitThatAnOperationCannotRead checks the last LSN that
// operation 0, which failed, can read: a commit of an operation that started
// after it ended stops it, and an entry that no operation committed after
// that does not count. In a run on more than one shard, a commit on a Data
// Shard does not stop it, as the order of the LSNs can put an entry of
// another shard that came before it after it, and a commit on Meta does.
func TestUpperStopsAtACommitThatAnOperationCannotRead(t *testing.T) {
	c := &txChecker{
		ops:       []Op{{ID: 0, Outcome: Fail, Invoked: 0, Ended: 3}, {ID: 1, Outcome: OK, Invoked: 4, Ended: 5}, {ID: 2, Outcome: OK, Invoked: 6, Ended: 7}},
		group:     []int{-1, -1, -1},
		committed: map[int][]logentry.LSN{1: {12}, 2: {14}},
		commitOp:  map[logentry.LSN]int{12: 1, 14: 2},
		lsns:      []logentry.LSN{10, 11, 12, 13, 14, 15},
	}
	if got := c.upper(0); got != 11 {
		t.Errorf("upper = %d in a run on one shard, want 11, before the commit of operation 1", got)
	}
	c.multiShard = true
	c.shardOf = map[logentry.LSN]string{10: shardmap.GlobalID, 11: shardmap.GlobalID, 12: shardmap.GlobalID, 13: shardmap.GlobalID, 14: shardmap.MetaID, 15: shardmap.GlobalID}
	if got := c.upper(0); got != 13 {
		t.Errorf("upper = %d in a run on more than one shard, want 13, before the commit of operation 2 on Meta", got)
	}
}

// TestCheckTransactionsFollowsALinkThatALaterChangeTakesAway runs a script
// whose batch writes the link p of a row of y and inserts a row of z at a
// key that is there, and fails with UNIQUE_VIOLATION. Then a change turns p
// into a column that links nowhere. The states that the batch can have read
// are before the change, where the write of p reads the row of x that it
// names, so the checks give the batch UNIQUE_VIOLATION on them and report
// nothing.
func TestCheckTransactionsFollowsALinkThatALaterChangeTakesAway(t *testing.T) {
	ddl := func(m int64, sqls ...string) txOp {
		op := txOp{method: MethodExecuteTx, key: ddlMarkerKey(m)}
		for _, sql := range sqls {
			op.steps = append(op.steps, Step{SQL: sql})
		}
		return op
	}
	ops, commits, _ := runScript(t, []txOp{
		ddl(1, createMarkerTable, "CREATE TABLE x (k INT64, PRIMARY KEY (k))", "CREATE TABLE y (k INT64, p Nullable(INT64), PRIMARY KEY (k), LINK pl (p) TO x)", "CREATE TABLE z (k INT64, PRIMARY KEY (k))"),
		{method: MethodExecuteTx, steps: []Step{{SQL: "INSERT INTO x (k) VALUES (0), (1)"}, {SQL: "INSERT INTO y (k, p) VALUES (0, 0)"}, {SQL: "INSERT INTO z (k) VALUES (0)"}, markerStep(2)}},
		{method: MethodExecuteTx, steps: []Step{{SQL: "UPDATE y SET p = 1 WHERE k = 0"}, {SQL: "INSERT INTO z (k) VALUES (0)"}, markerStep(3)}},
		ddl(4, "ALTER TABLE y DROP LINK pl"),
	}, []Outcome{OK, OK, Fail, OK})
	if got := ops[2].Reason; got != reasons.UniqueViolation.Reason() {
		t.Fatalf("the batch with a row of z that is there failed with %q, want UNIQUE_VIOLATION", got)
	}
	if vs, err := CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Fatalf("CheckTransactions = %v, %v, want no violation", vs, err)
	}
}

func TestCrashTxLoadCoversThreeStoreAndOnlineDDL(t *testing.T) {
	l := newCrashTxLoad(Seed(1))
	var (
		hasAlterSharedAO bool
		hasAlterTenant   bool
		hasAlterTenantAO bool
		hasStraddle      bool
		hasPurge         bool
		hasDropStream    bool
		hasThreeStore    bool
	)
	var visit func(op txOp)
	visit = func(op txOp) {
		if op.straddle != "" {
			hasStraddle = true
		}
		var kvStep, aoStep, stStep bool
		if len(op.appends) > 0 {
			aoStep = true
		}
		if len(op.emits) > 0 {
			stStep = true
		}
		for _, s := range op.steps {
			sql := s.SQL
			switch {
			case strings.HasPrefix(sql, "ALTER TABLE "+altAppend+" "):
				hasAlterSharedAO = true
			case strings.HasPrefix(sql, "ALTER TABLE "+altTenantA+" "):
				hasAlterTenant = true
			case strings.HasPrefix(sql, "ALTER TABLE "+altTenantAppend+" "):
				hasAlterTenantAO = true
			case strings.HasPrefix(sql, "PURGE TENANT "):
				hasPurge = true
			case strings.HasPrefix(sql, "DROP STREAM "):
				hasDropStream = true
			case strings.HasPrefix(sql, "EMIT INTO "):
				stStep = true
			case strings.HasPrefix(sql, "INSERT INTO "+aoTable+" "), strings.HasPrefix(sql, "INSERT INTO "+tnaoTable+" "):
				aoStep = true
			case strings.HasPrefix(sql, "INSERT INTO "), strings.HasPrefix(sql, "UPDATE "), strings.HasPrefix(sql, "DELETE "):
				if !strings.Contains(sql, markerTable) && !strings.Contains(sql, tenantMarkerTable) {
					kvStep = true
				}
			}
		}
		if kvStep && aoStep && stStep {
			hasThreeStore = true
		}
		if op.between != nil {
			visit(*op.between)
		}
		if op.pageWalk != nil && op.pageWalk.between != nil {
			visit(*op.pageWalk.between)
		}
	}
	for _, w := range l.workers {
		for _, op := range w.ops {
			visit(op)
		}
	}
	for name, ok := range map[string]bool{
		"shared Append-Only ALTER TABLE":   hasAlterSharedAO,
		"tenanted standard ALTER TABLE":    hasAlterTenant,
		"tenanted Append-Only ALTER TABLE": hasAlterTenantAO,
		"DROP COLUMN straddle":             hasStraddle,
		"PURGE TENANT":                     hasPurge,
		"DROP STREAM":                      hasDropStream,
		"atomic 3-store transaction":       hasThreeStore,
	} {
		if !ok {
			t.Errorf("newCrashTxLoad(Seed(1)) missing %s coverage", name)
		}
	}
}

func TestAlterPlanCoversDataShardPartAndBitmapIndexStraddles(t *testing.T) {
	l := newTxLoad(Seed(1))
	var (
		hasCreateDAlty         bool
		hasBitmapPageStraddle  bool
		hasDisjointIndexTx     bool
		hasScannedIndexTx      bool
		hasTenantUsedPartTx    bool
		hasTenantUnusedPartTx  bool
		hasStraddleKeyReplay   bool
	)
	for _, op := range l.setup {
		for _, st := range op.steps {
			if strings.Contains(st.SQL, "CREATE TABLE "+altTenantTypes+" ") {
				hasCreateDAlty = true
			}
		}
	}
	var visit func(op txOp)
	visit = func(op txOp) {
		if op.tenant == altOwnTenant && op.method == MethodQuery && op.pageWalk != nil && op.pageWalk.between != nil {
			for _, st := range op.pageWalk.between.steps {
				if st.SQL == "ALTER TABLE "+altTenantBitmap+" DROP INDEX (b1)" {
					hasBitmapPageStraddle = true
				}
			}
		}
		if op.tenant == altOwnTenant && op.method == MethodTransaction {
			switch op.straddle {
			case StraddleIndexDisjointWrite:
				hasDisjointIndexTx = true
				if op.key != "" {
					hasStraddleKeyReplay = true
				}
			case StraddleIndexScannedWrite:
				hasScannedIndexTx = true
			case StraddleUsedPartWrite:
				hasTenantUsedPartTx = true
			case StraddleUnusedPartWrite:
				hasTenantUnusedPartTx = true
			}
		}
		if op.between != nil {
			visit(*op.between)
		}
		if op.pageWalk != nil && op.pageWalk.between != nil {
			visit(*op.pageWalk.between)
		}
	}
	for _, w := range l.workers {
		for _, op := range w.ops {
			visit(op)
		}
	}
	for name, ok := range map[string]bool{
		"CREATE TABLE d_alty":             hasCreateDAlty,
		"bitmapIndexPageStraddle":         hasBitmapPageStraddle,
		"bitmapIndexDisjointTxStraddle":   hasDisjointIndexTx,
		"bitmapIndexScannedTxStraddle":    hasScannedIndexTx,
		"tenantPartStraddle used":         hasTenantUsedPartTx,
		"tenantPartStraddle unused":       hasTenantUnusedPartTx,
		"idempotency replay on straddle":  hasStraddleKeyReplay,
	} {
		if !ok {
			t.Errorf("newTxLoad(Seed(1)) missing %s coverage", name)
		}
	}

	// Verify CheckOnlineChanges enforces TX_CONFLICT on StraddleIndexScannedWrite.
	dropOp := Op{
		ID: 1, Worker: 0, Invoked: 1, Ended: 2, Outcome: OK,
		Request: &Request{Method: MethodExecuteTx, Steps: []Step{{SQL: "ALTER TABLE " + altTenantTypes + " DROP INDEX (b2)"}}},
	}
	badCommit := []Op{
		{ID: 0, Worker: 0, Invoked: 0, Ended: 3, Outcome: OK, Request: &Request{Method: MethodTransaction, Tenant: altOwnTenant, Straddle: StraddleIndexScannedWrite}},
		dropOp,
	}
	onlineReports(t, CheckOnlineChanges(nil, badCommit), "TX-3", "index_scanned_write", "committed", "TX_CONFLICT")
	goodConflict := []Op{
		{ID: 0, Worker: 0, Invoked: 0, Ended: 3, Outcome: Fail, Reason: reasons.TxConflict.Reason(), Request: &Request{Method: MethodTransaction, Tenant: altOwnTenant, Straddle: StraddleIndexScannedWrite}},
		dropOp,
	}
	if vs := CheckOnlineChanges(nil, goodConflict); len(vs) > 0 {
		t.Errorf("CheckOnlineChanges on TX_CONFLICT StraddleIndexScannedWrite = %v, want none", vs)
	}
}
