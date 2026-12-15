package harness

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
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
			"CREATE TABLE y (k INT64, p Nullable(INT64), q Nullable(INT64), PRIMARY KEY (k), LINK pl (p) TO x ENFORCED, LINK ql (q) TO x ENFORCED, INDEX (p), INDEX (q))"),
		{method: MethodExecuteTx, steps: []Step{{SQL: "INSERT INTO t (k, n, s) VALUES (1, 10, $p1)", Params: []Value{StructValue(Int64Value(1), StringValue("x"))}}, {SQL: "INSERT INTO x (k, n) VALUES (1, 10)"}, {SQL: "INSERT INTO y (k, p, q) VALUES (1, 1, 1)"}, markerStep(2)}},
		ddl(3, "ALTER TABLE t ADD COLUMN c INT64 DEFAULT 5"),
		ddl(4, "ALTER TABLE t ALTER COLUMN s DROP FIELD a", "ALTER TABLE t ALTER COLUMN s ADD FIELD a Nullable(INT64)"),
		{method: MethodExecuteTx, steps: []Step{{SQL: "INSERT INTO t (k, n, s) VALUES (2, 20, $p1)", Params: []Value{StructValue(StringValue("y"), Int64Value(7))}}, markerStep(5)}},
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
		{name: "with a tenant", tenant: "a", setup: []Step{{SQL: createTenantType}, {SQL: createTenantMarkerTable}, {SQL: "CREATE TABLE t (g h_tenant, k INT64, n INT64, PRIMARY KEY (k)) TENANT KEY (g)"}}},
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
				def.IncomingTableLinks = append(def.IncomingTableLinks, catalog.IncomingTableLink{ChildKind: catalog.KindTable, Table: def.ID, Link: 1, TableName: "public.x", LinkName: "pl"})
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
		{method: MethodTransaction, steps: []Step{{SQL: "INSERT INTO t (k, v, s) VALUES (1, 'x', $p1)", Params: []Value{StructValue(Int64Value(1), StringValue("a"))}}}, between: &setDefault, decide: func([]StepResult) ([]Step, bool) {
			return []Step{markerStep(2)}, false
		}},
		ddl(4, "ALTER TABLE t ALTER COLUMN s ADD FIELD c Nullable(INT64)"),
		{method: MethodExecuteTx, steps: []Step{{SQL: "INSERT INTO t (k, s) VALUES (2, $p1)", Params: []Value{StructValue(Int64Value(2), StringValue("b"))}}, markerStep(5)}},
		{method: MethodExecuteTx, steps: []Step{{SQL: "INSERT INTO t (k, s) VALUES (3, $p1)", Params: []Value{StructValue(Int64Value(3), StringValue("c"), NullValue())}}, markerStep(6)}},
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
	edited := withStep(ops, partsOpAcross, 0, Step{SQL: "INSERT INTO t (k, s) VALUES (1, $p1)", Params: ops[partsOpAcross].Request.Steps[0].Params})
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
	fits := Step{SQL: "INSERT INTO t (k, s) VALUES (2, $p1)", Params: []Value{StructValue(Int64Value(2), StringValue("b"), NullValue())}}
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
		{method: MethodExecuteTx, steps: []Step{{SQL: "INSERT INTO t (k, s) VALUES (1, $p1)", Params: []Value{StructValue(Int64Value(1), StringValue("a"))}}, markerStep(2)}},
		ddl(3, "ALTER TABLE t ALTER COLUMN s ADD FIELD c Nullable(INT64)"),
		{method: MethodExecuteTx, steps: []Step{{SQL: "INSERT INTO t (k, s) VALUES (1, $p1)", Params: []Value{StructValue(Int64Value(1), StringValue("b"), NullValue())}}, markerStep(4)}},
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
		ddl(1, createMarkerTable, "CREATE TABLE x (k INT64, PRIMARY KEY (k))", "CREATE TABLE y (k INT64, p Nullable(INT64), PRIMARY KEY (k), LINK pl (p) TO x ENFORCED, INDEX (p))", "CREATE TABLE z (k INT64, PRIMARY KEY (k))"),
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

func TestCrashTxLoadCoversRowsAndEventsAndOnlineDDL(t *testing.T) {
	l := newCrashTxLoad(Seed(1))
	var (
		hasAlterTenant  bool
		hasStraddle     bool
		hasPurge        bool
		hasDropStream   bool
		hasRowsAndEvent bool
	)
	var visit func(op txOp)
	visit = func(op txOp) {
		if op.straddle != "" {
			hasStraddle = true
		}
		var kvStep, stStep bool
		if len(op.emits) > 0 {
			stStep = true
		}
		for _, s := range op.steps {
			sql := s.SQL
			switch {
			case strings.HasPrefix(sql, "ALTER TABLE "+altTenantA+" "):
				hasAlterTenant = true
			case sql == "PURGE TENANT":
				hasPurge = true
			case strings.HasPrefix(sql, "DROP STREAM "):
				hasDropStream = true
			case strings.HasPrefix(sql, "EMIT INTO "):
				stStep = true
			case strings.HasPrefix(sql, "INSERT INTO "), strings.HasPrefix(sql, "UPDATE "), strings.HasPrefix(sql, "DELETE "):
				if !strings.Contains(sql, markerTable) && !strings.Contains(sql, tenantMarkerTable) {
					kvStep = true
				}
			}
		}
		if kvStep && stStep {
			hasRowsAndEvent = true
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
	l := newTxLoad(Seed(1))
	var (
		hasCreateDAlty        bool
		hasBitmapPageStraddle bool
		hasDisjointIndexTx    bool
		hasScannedIndexTx     bool
		hasTenantUsedPartTx   bool
		hasTenantUnusedPartTx bool
		hasStraddleKeyReplay  bool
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

// altEvLinkID is the object ID of the table that the links of the events of
// the unit tests name.
const altEvLinkID catalog.ObjectID = 100

// eventsDefOf returns the definition with the object ID id that the CREATE
// STREAM or the CREATE QUEUE sql gives, as the server gives it: the columns
// take the IDs from 1 in their order, the fields of each Struct the IDs
// from 1, the CHECK constraints the IDs from 1, the links the IDs from 1,
// and each link names altEvLinkID.
func eventsDefOf(t *testing.T, id catalog.ObjectID, sql string) eventDef {
	t.Helper()
	p, err := syntax.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	var ed *syntax.EventDef
	d := eventDef{}
	switch s := p.Statement.(type) {
	case *syntax.CreateStream:
		ed, d.stream = &s.EventDef, catalog.NewStream(id)
	case *syntax.CreateQueue:
		ed, d.queue = &s.EventDef, &catalog.Queue{ID: id}
	default:
		t.Fatalf("%q creates no Stream and no Queue", sql)
	}
	var e catalog.EventSchema
	for k, cd := range ed.Columns {
		typ, err := typeOf(cd.Type)
		if err != nil {
			t.Fatal(err)
		}
		typ, maxField, err := typ.GiveFieldIDs(0)
		if err != nil {
			t.Fatal(err)
		}
		c := catalog.Column{ID: catalog.ColumnID(k + 1), Name: cd.Name.Name, Type: typ, MaxFieldID: maxField}
		if cd.Default != nil {
			c.Default = &catalog.Expression{SQL: cd.DefaultText}
		}
		if cd.Generated != nil {
			c.Generated = &catalog.Expression{SQL: cd.GeneratedText}
		}
		e.Columns = append(e.Columns, c)
		if ed.TenantKey != nil && cd.Name.Name == ed.TenantKey.Name {
			e.TenantColumn = c.ID
		}
	}
	e.MaxColumnID = catalog.ColumnID(len(e.Columns))
	for _, ck := range ed.Constraints {
		e.MaxConstraintID++
		e.Checks = append(e.Checks, catalog.Check{ID: e.MaxConstraintID, Name: ck.Name.Name, Condition: catalog.Expression{SQL: ck.CheckText}})
	}
	for _, ld := range ed.Links {
		e.MaxLinkID++
		l := catalog.Link{ID: e.MaxLinkID, Name: ld.Name.Name, TargetTable: altEvLinkID, TargetSchema: "public", TargetName: ld.Target.Name.Name}
		for _, col := range ld.Columns {
			pos := slices.IndexFunc(e.Columns, func(c catalog.Column) bool { return c.Name == col.Name })
			l.Columns = append(l.Columns, e.Columns[pos].ID)
		}
		e.Links = append(e.Links, l)
	}
	if d.stream != nil {
		d.stream.Schema = e
	} else {
		d.queue.Schema = e
	}
	if err := applyEventSettings(d, ed.Settings); err != nil {
		t.Fatal(err)
	}
	return d
}

// The definitions of the unit tests of the changes of the events: a Stream
// with the parts that the changes change, and a Queue.
const (
	evTestStream = "CREATE STREAM alt_ev_s (k INT64, w STRING, s Nullable(Struct(a INT64, b Nullable(STRING))), p Nullable(DECIMAL(10, 2)), gx Nullable(INT64) AS (k * 10) STORED, v Nullable(STRING) DEFAULT 'x', lk Nullable(INT64), CONSTRAINT ck CHECK (k >= 0), LINK el (lk) TO alt_lnk) WITH (max_size = '64 MiB', max_size_per_tenant = '8 MiB')"
	evTestQueue  = "CREATE QUEUE alt_ev_q (k INT64, w STRING) WITH (max_size = '4 MiB', max_inflight = 4)"
)

// evTestID is the object ID of the definitions of the unit tests.
const evTestID catalog.ObjectID = 50

// eventsBatch returns a batch on a model whose state has the definition d of
// the object of the changes name from the LSN 1 on, and the table alt_lnk.
func eventsBatch(t *testing.T, name string, d eventDef) *batchRun {
	t.Helper()
	m := newTxModel()
	lnk := catalog.NewTable(altEvLinkID)
	lnk.Columns = []catalog.Column{{ID: 1, Name: "k", Type: types.Of(types.Int64)}, {ID: 2, Name: "w", Type: types.Of(types.String)}}
	lnk.MaxColumnID, lnk.PrimaryKey = 2, catalog.PrimaryKey{Columns: []catalog.ColumnID{1}}
	m.tables[altEvLinkID], m.names["alt_lnk"] = lnk, altEvLinkID
	id := d.id()
	m.events.versions[id] = []eventVersion{{lsn: 1, def: d, table: eventTable(id, d.schema())}}
	m.events.names[name] = id
	m.events.named = append(m.events.named, eventName{name: name, id: id, from: 1})
	return newBatchRun(m, &entryChanges{streamNames: map[string]catalog.ObjectID{}}, "")
}

// runEvents runs the statements sqls in the batch b.
func runEvents(b *batchRun, sqls ...string) error {
	for _, sql := range sqls {
		p, err := syntax.Parse(sql)
		if err != nil {
			return err
		}
		if _, err := b.run(p.Statement, nil); err != nil {
			return err
		}
	}
	return nil
}

// checkEventsEntry runs checkEventAlters on an entry at the LSN 2 whose
// leader time is at, which writes the definition got with the names names,
// after the statements of the batch b, and returns the violations.
func checkEventsEntry(b *batchRun, got eventDef, names map[string]catalog.ObjectID, at time.Time) []string {
	ch := &entryChanges{streams: map[catalog.ObjectID]*catalog.Stream{}, queues: map[catalog.ObjectID]*catalog.Queue{}, streamNames: names}
	if got.stream != nil {
		ch.streams[got.id()] = got.stream
	} else {
		ch.queues[got.id()] = got.queue
	}
	c := &txChecker{model: b.m, leaderTime: map[logentry.LSN]time.Time{2: at}, nowOrigins: map[logentry.LSN][]Value{}}
	var vs []string
	c.checkEventAlters(2, b, ch, func(invariant, format string, args ...any) {
		vs = append(vs, invariant+": "+fmt.Sprintf(format, args...))
	})
	return vs
}

// withOrigin returns the column c with the value v of the events from
// before it, as ADD COLUMN gives it.
func withOrigin(t *testing.T, c catalog.Column, v types.Value) catalog.Column {
	t.Helper()
	b, err := access.OriginDefault(catalog.ObjectStream, "public.alt_ev_s", c, v)
	if err != nil {
		t.Fatal(err)
	}
	c.HasOriginDefault, c.OriginDefault = true, b
	return c
}

// mustType returns the type of the text sql.
func mustType(t *testing.T, sql string) types.Type {
	t.Helper()
	p, err := syntax.Parse("CREATE TABLE x (c " + sql + ", PRIMARY KEY (c))")
	if err != nil {
		t.Fatal(err)
	}
	typ, terr := typeOf(p.Statement.(*syntax.CreateTable).Columns[0].Type)
	if terr != nil {
		t.Fatal(terr)
	}
	return typ
}

// structOf returns the type Nullable(Struct(...)) of the fields.
func structOf(t *testing.T, fields ...types.Field) types.Type {
	t.Helper()
	st, err := types.StructOf(fields)
	if err != nil {
		t.Fatal(err)
	}
	n, err := types.NullableOf(st)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// eventsCase is a batch of ALTER STREAM or ALTER QUEUE statements of a unit
// test, and edit, which makes the definition that the batch gives from the
// definition before it, as the server writes it. names are the names that
// the entry writes, and breaks are edits of that definition that the checks
// report, each with a text of the violation.
type eventsCase struct {
	name   string
	base   string
	stmts  []string
	edit   func(t *testing.T, d eventDef)
	names  map[string]catalog.ObjectID
	breaks map[string]func(t *testing.T, d eventDef)
}

// column returns the column name of d.
func column(t *testing.T, d eventDef, name string) *catalog.Column {
	t.Helper()
	e := schemaOf(d)
	pos := slices.IndexFunc(e.Columns, func(c catalog.Column) bool { return c.Name == name })
	if pos < 0 {
		t.Fatalf("the definition has no column %s", name)
	}
	return &e.Columns[pos]
}

// schemaOf returns the definition of the events of d, which the caller can
// change.
func schemaOf(d eventDef) *catalog.EventSchema {
	if d.stream != nil {
		return &d.stream.Schema
	}
	return &d.queue.Schema
}

// addColumn adds the column name of the type sql to d with the DEFAULT def,
// or none for "", and the value v of the events from before it.
func addColumn(t *testing.T, d eventDef, name, sql, def string, v types.Value) {
	t.Helper()
	e := schemaOf(d)
	e.MaxColumnID++
	c := catalog.Column{ID: e.MaxColumnID, Name: name, Type: mustType(t, sql)}
	if def != "" {
		c.Default = &catalog.Expression{SQL: def}
	}
	e.Columns = append(e.Columns, withOrigin(t, c, v))
}

// eventsCases are the batches of each instant change of a Stream and of a
// Queue that the load sends.
func eventsCases() []eventsCase {
	int64Field := func(name string, id types.FieldID) types.Field {
		n, _ := types.NullableOf(types.Of(types.Int64))
		return types.Field{Name: name, ID: id, Type: n}
	}
	stringField := func(name string, id types.FieldID) types.Field {
		n, _ := types.NullableOf(types.Of(types.String))
		return types.Field{Name: name, ID: id, Type: n}
	}
	otherSize := func(_ *testing.T, d eventDef) {
		if d.stream != nil {
			d.stream.MaxSizeBytes++
		} else {
			d.queue.MaxSizeBytes++
		}
	}
	setOrigin := func(name string, v types.Value) func(t *testing.T, d eventDef) {
		return func(t *testing.T, d eventDef) {
			c := column(t, d, name)
			*c = withOrigin(t, *c, v)
		}
	}
	return []eventsCase{
		{name: "lower max_size", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s SET (max_size = '1 MiB')"},
			edit:   func(_ *testing.T, d eventDef) { d.stream.MaxSizeBytes = 1 << 20 },
			breaks: map[string]func(*testing.T, eventDef){"settings": otherSize}},
		{name: "lower max_size_per_tenant and DROP_OLDEST", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s SET (max_size_per_tenant = '1 MiB', on_full = 'DROP_OLDEST')"},
			edit: func(_ *testing.T, d eventDef) {
				d.stream.MaxSizePerTenantBytes, d.stream.OnFull = 1<<20, catalog.OnFullDropOldest
			},
			breaks: map[string]func(*testing.T, eventDef){"settings": func(_ *testing.T, d eventDef) { d.stream.OnFull = catalog.OnFullReject }}},
		{name: "max_age and no max_size", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s SET (max_age = '720 hours', max_size = NULL)"},
			edit: func(_ *testing.T, d eventDef) {
				d.stream.HasMaxAge, d.stream.MaxAgeMicros = true, (720 * time.Hour).Microseconds()
				d.stream.HasMaxSize, d.stream.MaxSizeBytes = false, 0
			},
			breaks: map[string]func(*testing.T, eventDef){"settings": func(_ *testing.T, d eventDef) { d.stream.HasMaxAge = false }}},
		{name: "queue settings", base: evTestQueue, stmts: []string{"ALTER QUEUE alt_ev_q SET (max_inflight = 8, ack_wait = '10 seconds', max_deliver = 5, max_size = '1 MiB')"},
			edit: func(_ *testing.T, d eventDef) {
				d.queue.MaxInflight, d.queue.AckWaitMicros, d.queue.MaxDeliver, d.queue.MaxSizeBytes = 8, (10 * time.Second).Microseconds(), 5, 1<<20
			},
			breaks: map[string]func(*testing.T, eventDef){"settings": otherSize}},
		{name: "ADD COLUMN Nullable", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ADD COLUMN c1 Nullable(INT64)"},
			edit:   func(t *testing.T, d eventDef) { addColumn(t, d, "c1", "Nullable(INT64)", "", types.Null()) },
			breaks: map[string]func(*testing.T, eventDef){"value from before it": setOrigin("c1", types.Int64Value(1))}},
		{name: "ADD COLUMN with a constant DEFAULT", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ADD COLUMN c2 INT64 DEFAULT 7"},
			edit: func(t *testing.T, d eventDef) { addColumn(t, d, "c2", "INT64", "7", types.Int64Value(7)) },
			breaks: map[string]func(*testing.T, eventDef){
				"value from before it": setOrigin("c2", types.Int64Value(8)),
				"highest column ID": func(t *testing.T, d eventDef) {
					schemaOf(d).MaxColumnID++
					column(t, d, "c2").ID++
				},
			}},
		{name: "ADD COLUMN with the DEFAULT NOW() and DROP DEFAULT", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ADD COLUMN ct Nullable(TIMESTAMP) DEFAULT NOW()", "ALTER STREAM alt_ev_s ALTER COLUMN ct DROP DEFAULT"},
			edit: func(t *testing.T, d eventDef) {
				addColumn(t, d, "ct", "Nullable(TIMESTAMP)", "", timestampAt(clockStart))
			},
			breaks: map[string]func(*testing.T, eventDef){"after the leader time": setOrigin("ct", timestampAt(clockStart.Add(time.Hour)))}},
		{name: "DROP COLUMN", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s DROP COLUMN v"},
			edit: func(t *testing.T, d eventDef) {
				e := schemaOf(d)
				e.Columns = slices.DeleteFunc(e.Columns, func(c catalog.Column) bool { return c.Name == "v" })
			},
			breaks: map[string]func(*testing.T, eventDef){"in place of": func(t *testing.T, d eventDef) { column(t, d, "lk").Name = "v" }}},
		{name: "RENAME COLUMN", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s RENAME COLUMN w TO w2"},
			edit:   func(t *testing.T, d eventDef) { column(t, d, "w").Name = "w2" },
			breaks: map[string]func(*testing.T, eventDef){"in place of": func(t *testing.T, d eventDef) { column(t, d, "w2").Name = "w" }}},
		{name: "RENAME TO", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s RENAME TO alt_ev_s2"},
			edit:  func(*testing.T, eventDef) {},
			names: map[string]catalog.ObjectID{"alt_ev_s2": evTestID}},
		{name: "SET DEFAULT and DROP DEFAULT", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ALTER COLUMN v SET DEFAULT 'y'", "ALTER STREAM alt_ev_s ALTER COLUMN w SET DEFAULT 'z'", "ALTER STREAM alt_ev_s ALTER COLUMN w DROP DEFAULT"},
			edit:   func(t *testing.T, d eventDef) { column(t, d, "v").Default = &catalog.Expression{SQL: "'y'"} },
			breaks: map[string]func(*testing.T, eventDef){"DEFAULT": func(t *testing.T, d eventDef) { column(t, d, "v").Default = &catalog.Expression{SQL: "'x'"} }}},
		{name: "SET DATA TYPE", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ALTER COLUMN p SET DATA TYPE Nullable(DECIMAL(12, 2))", "ALTER STREAM alt_ev_s ALTER COLUMN w SET DATA TYPE Nullable(STRING)"},
			edit: func(t *testing.T, d eventDef) {
				column(t, d, "p").Type = mustType(t, "Nullable(DECIMAL(12, 2))")
				column(t, d, "w").Type = mustType(t, "Nullable(STRING)")
			},
			breaks: map[string]func(*testing.T, eventDef){"DECIMAL(10, 2)": func(t *testing.T, d eventDef) { column(t, d, "p").Type = mustType(t, "Nullable(DECIMAL(10, 2))") }}},
		{name: "DROP EXPRESSION", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ALTER COLUMN gx DROP EXPRESSION"},
			edit:   func(t *testing.T, d eventDef) { column(t, d, "gx").Generated = nil },
			breaks: map[string]func(*testing.T, eventDef){"k * 10": func(t *testing.T, d eventDef) { column(t, d, "gx").Generated = &catalog.Expression{SQL: "k * 10"} }}},
		{name: "ADD, RENAME, and DROP FIELD", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ALTER COLUMN s ADD FIELD c Nullable(INT64)", "ALTER STREAM alt_ev_s ALTER COLUMN s RENAME FIELD b TO bb", "ALTER STREAM alt_ev_s ALTER COLUMN s DROP FIELD a", "ALTER STREAM alt_ev_s ALTER COLUMN s ADD FIELD a Nullable(INT64)"},
			edit: func(t *testing.T, d eventDef) {
				c := column(t, d, "s")
				c.Type, c.MaxFieldID = structOf(t, stringField("bb", 2), int64Field("c", 3), int64Field("a", 4)), 4
			},
			breaks: map[string]func(*testing.T, eventDef){"a#1": func(t *testing.T, d eventDef) {
				c := column(t, d, "s")
				c.Type = structOf(t, stringField("bb", 2), int64Field("c", 3), types.Field{Name: "a", ID: 1, Type: int64Field("a", 1).Type})
			}}},
		{name: "ADD LINK and DROP LINK", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ADD LINK el2 (k) TO alt_lnk", "ALTER STREAM alt_ev_s DROP LINK el"},
			edit: func(_ *testing.T, d eventDef) {
				e := schemaOf(d)
				e.MaxLinkID++
				e.Links = []catalog.Link{{ID: e.MaxLinkID, Name: "el2", Columns: []catalog.ColumnID{1}, TargetTable: altEvLinkID, TargetSchema: "public", TargetName: "alt_lnk"}}
			},
			breaks: map[string]func(*testing.T, eventDef){"links": func(_ *testing.T, d eventDef) { schemaOf(d).Links = nil }}},
		{name: "DROP CONSTRAINT", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s DROP CONSTRAINT ck"},
			edit: func(_ *testing.T, d eventDef) { schemaOf(d).Checks = nil },
			breaks: map[string]func(*testing.T, eventDef){"CHECK constraints": func(_ *testing.T, d eventDef) {
				schemaOf(d).Checks = []catalog.Check{{ID: 1, Name: "ck", Condition: catalog.Expression{SQL: "k >= 0"}}}
			}}},
		{name: "ADD COLUMN and ADD CHECK", base: evTestStream, stmts: []string{"ALTER STREAM alt_ev_s ADD COLUMN st STRING DEFAULT 'V1'", "ALTER STREAM alt_ev_s ADD CONSTRAINT st_ck CHECK (st IN ('V1', 'V2'))"},
			edit: func(t *testing.T, d eventDef) {
				addColumn(t, d, "st", "STRING", "'V1'", types.StringValue("V1"))
				e := schemaOf(d)
				e.MaxConstraintID++
				e.Checks = append(e.Checks, catalog.Check{ID: e.MaxConstraintID, Name: "st_ck", Condition: catalog.Expression{SQL: "st IN ('V1', 'V2')"}})
			},
			breaks: map[string]func(*testing.T, eventDef){"CHECK constraints": func(_ *testing.T, d eventDef) { schemaOf(d).Checks = schemaOf(d).Checks[:1] }}},
		{name: "queue ADD COLUMN, RENAME COLUMN, and DROP COLUMN", base: evTestQueue, stmts: []string{"ALTER QUEUE alt_ev_q ADD COLUMN c Nullable(INT64) DEFAULT 6", "ALTER QUEUE alt_ev_q RENAME COLUMN c TO cr", "ALTER QUEUE alt_ev_q DROP COLUMN w"},
			edit: func(t *testing.T, d eventDef) {
				addColumn(t, d, "cr", "Nullable(INT64)", "6", types.Int64Value(6))
				e := schemaOf(d)
				e.Columns = slices.DeleteFunc(e.Columns, func(c catalog.Column) bool { return c.Name == "w" })
			},
			breaks: map[string]func(*testing.T, eventDef){"value from before it": setOrigin("cr", types.Null())}},
		{name: "queue RENAME TO", base: evTestQueue, stmts: []string{"ALTER QUEUE alt_ev_q RENAME TO alt_ev_q2"},
			edit:  func(*testing.T, eventDef) {},
			names: map[string]catalog.ObjectID{"alt_ev_q2": evTestID}},
	}
}

// TestEventAltersReplayEachChange runs each batch of eventsCases on the
// model of the events, and checks it against the definition that the
// server writes for it, which it accepts, and against each edit of that
// definition, which it reports as a violation of TX-2 or of TX-7. A RENAME
// TO whose entry does not move the name is a violation too.
func TestEventAltersReplayEachChange(t *testing.T) {
	at := clockStart.Add(time.Minute)
	for _, tc := range eventsCases() {
		t.Run(tc.name, func(t *testing.T) {
			name := "alt_ev_s"
			if strings.HasPrefix(tc.base, "CREATE QUEUE") {
				name = "alt_ev_q"
			}
			base := eventsDefOf(t, evTestID, tc.base)
			run := func(edit func(*testing.T, eventDef), names map[string]catalog.ObjectID) []string {
				b := eventsBatch(t, name, base)
				if err := runEvents(b, tc.stmts...); err != nil {
					t.Fatalf("the batch %q fails on the model: %v", tc.stmts, err)
				}
				got := base.clone()
				tc.edit(t, got)
				if edit != nil {
					edit(t, got)
				}
				return checkEventsEntry(b, got, names, at)
			}
			if vs := run(nil, tc.names); len(vs) > 0 {
				t.Fatalf("the checks report %q on the definition of the batch %q, want none", vs, tc.stmts)
			}
			for text, edit := range tc.breaks {
				vs := run(edit, tc.names)
				if len(vs) != 1 || !strings.Contains(vs[0], text) {
					t.Errorf("the checks report %q on the definition with the edit %q, want one violation that says %q", vs, text, text)
				}
			}
			if len(tc.names) > 0 {
				if vs := run(nil, map[string]catalog.ObjectID{}); len(vs) != 1 || !strings.Contains(vs[0], "RENAME TO") {
					t.Errorf("the checks report %q on an entry that keeps the name, want a violation of the RENAME TO", vs)
				}
			}
		})
	}
}

// TestEventAltersFailTheCheckOnTheValuesFromBefore runs ADD COLUMN and ADD
// CHECK in one batch whose condition is FALSE on the DEFAULT of the column:
// the statement fails with CHECK_VIOLATION on the model, as the server
// fails it.
func TestEventAltersFailTheCheckOnTheValuesFromBefore(t *testing.T) {
	b := eventsBatch(t, "alt_ev_s", eventsDefOf(t, evTestID, evTestStream))
	err := runEvents(b, "ALTER STREAM alt_ev_s ADD COLUMN sx STRING DEFAULT 'V3'", "ALTER STREAM alt_ev_s ADD CONSTRAINT sx_ck CHECK (sx IN ('V1', 'V2'))")
	fe, ok := errors.AsType[*failError](err)
	if !ok || fe.fails&failCheck == 0 {
		t.Fatalf("the batch fails with %v, want a failure of CHECK_VIOLATION", err)
	}
	b = eventsBatch(t, "alt_ev_s", eventsDefOf(t, evTestID, evTestStream))
	if err := runEvents(b, "ALTER STREAM alt_ev_s ADD COLUMN sx STRING DEFAULT 'V1'", "ALTER STREAM alt_ev_s ADD CONSTRAINT sx_ck CHECK (sx IN ('V1', 'V2'))"); err != nil {
		t.Fatalf("the batch whose DEFAULT holds fails with %v, want none", err)
	}
}

// TestEventAltersReportAWriteThatNoStatementGives checks the definitions that
// an entry writes and that no statement of its batch gives: of a Queue, and
// a name of an object of the changes.
func TestEventAltersReportAWriteThatNoStatementGives(t *testing.T) {
	b := eventsBatch(t, "alt_ev_q", eventsDefOf(t, evTestID, evTestQueue))
	vs := checkEventsEntry(b, eventsDefOf(t, evTestID, evTestQueue), map[string]catalog.ObjectID{"alt_ev_q9": evTestID}, clockStart)
	if len(vs) != 2 || !strings.Contains(vs[0], "the name alt_ev_q9") || !strings.Contains(vs[1], "no statement of the batch creates or changes") {
		t.Fatalf("the checks report %q, want the name and the definition that no statement gives", vs)
	}
}

// TestEventCreateFollowsItsStatement checks the definition of a CREATE
// STREAM of the load: its columns, TENANT KEY, and settings.
func TestEventCreateFollowsItsStatement(t *testing.T) {
	p, err := syntax.Parse(evTestStream)
	if err != nil {
		t.Fatal(err)
	}
	d := eventsDefOf(t, evTestID, evTestStream)
	if err := sameCreatedEvents(p.Statement, d); err != nil {
		t.Fatalf("sameCreatedEvents = %v on the definition of the statement, want nil", err)
	}
	other := d.clone()
	other.stream.MaxSizePerTenantBytes = 1
	if err := sameCreatedEvents(p.Statement, other); err == nil || !strings.Contains(err.Error(), "settings") {
		t.Errorf("sameCreatedEvents = %v on other settings, want an error of the settings", err)
	}
	other = d.clone()
	other.stream.Schema.Columns[1].Name = "w2"
	if err := sameCreatedEvents(p.Statement, other); err == nil || !strings.Contains(err.Error(), "columns") {
		t.Errorf("sameCreatedEvents = %v on other columns, want an error of the columns", err)
	}
}

// timestampAt returns the TIMESTAMP of the time at.
func timestampAt(at time.Time) types.Value {
	ts, _ := timeval.TimestampFromMicros(at.UnixMicro())
	return types.TimestampValue(ts)
}

// TestEventStraddlesEndAsTheChangesSay gives checkEventStraddles a
// Transaction of each kind across an ALTER STREAM of the same worker. Each
// that ends as the rules of the changes say counts its scene, a commit that
// the change forbids breaks TX-3, and another error OP-1. A Transaction
// across an ALTER TABLE is no Transaction across a change of the events.
func TestEventStraddlesEndAsTheChangesSay(t *testing.T) {
	change := Op{ID: 1, Worker: 0, Invoked: 2, Ended: 3, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Steps: []Step{{SQL: "ALTER STREAM alt_ev_s DROP COLUMN d0"}}}}
	tx := func(kind string, outcome Outcome, reason string) Op {
		return Op{ID: 0, Worker: 0, Invoked: 1, Ended: 4, Outcome: outcome, Reason: reason, Request: &Request{Method: MethodTransaction, Straddle: kind}}
	}
	conflict, notFound := reasons.TxConflict.Reason(), reasons.ObjectNotFound.Reason()
	for _, tc := range []struct {
		kind              string
		outcome           Outcome
		reason, invariant string
	}{
		{kind: StraddleReadOnly, outcome: OK},
		{kind: StraddleDisjointWrite, outcome: OK},
		{kind: StraddleAddColumnWrite, outcome: OK},
		{kind: StraddleUnusedPartWrite, outcome: OK},
		{kind: StraddleWriteDropped, outcome: Fail, reason: notFound},
		{kind: StraddleReadDroppedWrite, outcome: Fail, reason: conflict},
		{kind: StraddleUsedPartWrite, outcome: Fail, reason: conflict},
		{kind: StraddleUsedPartWrite, outcome: OK, invariant: "TX-3"},
		{kind: StraddleWriteDropped, outcome: OK, invariant: "TX-3"},
		{kind: StraddleReadDroppedWrite, outcome: OK, invariant: "TX-3"},
		{kind: StraddleDisjointWrite, outcome: Fail, reason: conflict, invariant: "OP-1"},
		{kind: StraddleUsedPartWrite, outcome: Fail, reason: reasons.LeaderUnavailable.Reason()},
	} {
		t.Run(tc.kind+"/"+string(tc.outcome)+tc.reason, func(t *testing.T) {
			c := &txChecker{ops: []Op{tx(tc.kind, tc.outcome, tc.reason), change}, scenes: Scenes{}}
			c.checkEventStraddles()
			scene := eventStraddleScenes[tc.kind]
			switch {
			case tc.invariant != "":
				if len(c.violations) != 1 || c.violations[0].Invariant != tc.invariant || c.scenes[scene] != 0 {
					t.Fatalf("checkEventStraddles reported %v and the scenes %v, want one violation of %s and no scene", c.violations, c.scenes, tc.invariant)
				}
			case noAnswer(tc.reason) && tc.outcome == Fail:
				if len(c.violations) > 0 || c.scenes[scene] != 0 {
					t.Fatalf("checkEventStraddles reported %v and the scenes %v on a failure without an answer, want neither", c.violations, c.scenes)
				}
			default:
				if len(c.violations) > 0 || c.scenes[scene] != 1 {
					t.Fatalf("checkEventStraddles reported %v and the scenes %v, want the scene %s alone", c.violations, c.scenes, scene)
				}
			}
		})
	}
	table := change
	table.Request = &Request{Method: MethodExecuteTx, Steps: []Step{{SQL: "ALTER TABLE alta DROP COLUMN dk0"}}}
	c := &txChecker{ops: []Op{tx(StraddleWriteDropped, OK, ""), table}, scenes: Scenes{}}
	c.checkEventStraddles()
	if len(c.violations) > 0 {
		t.Fatalf("checkEventStraddles reported %v on a Transaction across an ALTER TABLE, want none", c.violations)
	}
}

// TestCountAlterScenesCountsEventProbesAndLimits counts the scenes of the
// requests of the worker of the changes that failed by their plans: an
// ALTER STREAM that the rules forbid, and an EMIT over a lowered limit. A
// failure with another reason than the plan, and a failure of a request out
// of the plan, count no scene.
func TestCountAlterScenesCountsEventProbesAndLimits(t *testing.T) {
	planned := func(reason, failsWith, sql string) Op {
		return Op{Outcome: Fail, Reason: reason, Request: &Request{Method: MethodExecuteTx, Planned: true, FailsWith: failsWith, Steps: []Step{{SQL: sql}}}}
	}
	invalid, full, quota := reasons.InvalidRequest.Reason(), reasons.BufferFull.Reason(), reasons.TenantQuotaExceeded.Reason()
	emit := "EMIT INTO alt_ev_cap (k, pad) VALUES ($p1, $p2)"
	ops := []Op{
		planned(invalid, invalid, "ALTER STREAM alt_ev_s ADD INDEX (k)"),
		planned(reasons.CheckViolation.Reason(), reasons.CheckViolation.Reason(), "ALTER QUEUE alt_ev_q ADD COLUMN sx STRING DEFAULT 'V3'"),
		planned(full, full, emit),
		planned(quota, quota, emit),
		planned(full, quota, emit),
		planned(invalid, "", "ALTER STREAM alt_ev_s ADD INDEX (k)"),
	}
	ops = append(ops, Op{Outcome: Fail, Reason: full, Request: &Request{Method: MethodExecuteTx, FailsWith: full, Steps: []Step{{SQL: emit}}}})
	c := &txChecker{statements: make([][]syntax.Statement, len(ops))}
	s := countAlterScenes(ops, c, nil)
	if s[SceneEventsAlterProbe] != 2 || s[SceneEventsLimitRejected] != 2 {
		t.Fatalf("countAlterScenes = %v, want 2 probes and 2 rejections of a limit", s)
	}
	for _, name := range EventAlterSceneNames {
		if _, ok := s[name]; !ok {
			t.Errorf("countAlterScenes has no count of the scene %s", name)
		}
	}
}

// TestReadValuesFollowTheChangesOfTheEvents projects an event through ADD
// COLUMN, DROP COLUMN, SET DATA TYPE, and the changes of the fields of a
// Struct: a read with the definition after them returns the value of ADD
// COLUMN in the added column, the fields by their IDs, and no dropped
// column, and counts the scenes of a read of an event from before a column
// and of a dropped column. Another value, a dropped column, and a column out
// of the order of the definition are differences.
func TestReadValuesFollowTheChangesOfTheEvents(t *testing.T) {
	before := eventsDefOf(t, evTestID, "CREATE STREAM alt_ev_s (k INT64, w STRING, s Nullable(Struct(a INT64, b Nullable(STRING))), p DECIMAL(10, 2))")
	after := before.clone()
	e := schemaOf(after)
	e.Columns = slices.DeleteFunc(e.Columns, func(c catalog.Column) bool { return c.Name == "w" })
	n, _ := types.NullableOf(types.Of(types.Int64))
	sn, _ := types.NullableOf(types.Of(types.String))
	column(t, after, "s").Type = structOf(t, types.Field{Name: "bb", ID: 2, Type: sn}, types.Field{Name: "a", ID: 3, Type: n})
	column(t, after, "p").Type = mustType(t, "DECIMAL(12, 2)")
	addColumn(t, after, "c", "Nullable(INT64)", "3", types.Int64Value(3))
	ce := &committedEvent{event: logentry.StreamEvent{EventID: [16]byte{1}}, lsn: 5}
	c := &txChecker{model: newTxModel(), scenes: Scenes{}, commitOp: map[logentry.LSN]int{}}
	before.stream.Schema.Columns[2].Type = structOf(t, types.Field{Name: "a", ID: 1, Type: types.Of(types.Int64)}, types.Field{Name: "b", ID: 2, Type: sn})
	c.model.events.values[ce.event.EventID] = eventValues{cols: before.schema().Columns, values: []Value{Int64Value(1), StringValue("w1"), StructValue(Int64Value(2), StringValue("b1")), DecimalValue("1.50")}}
	tbl := eventTable(evTestID, after.schema())
	res := StepResult{Columns: []Column{{Name: "_event_id"}, {Name: "k"}, {Name: "s"}, {Name: "p"}, {Name: "c"}}}
	rc := readColumnsOf(res)
	row := []Value{UUIDValue("x"), Int64Value(1), StructValue(StringValue("b1"), NullValue()), DecimalValue("1.50"), Int64Value(3)}
	if d := c.readValuesDiff(tbl, rc, [][]Value{row}, []*committedEvent{ce}, true); d != "" {
		t.Fatalf("readValuesDiff = %q on the projection of the event, want none", d)
	}
	c.countReadScenes(Op{Request: &Request{}}, tbl, rc, true, []*committedEvent{ce}, false)
	if c.scenes[SceneEventsOriginRead] != 1 || c.scenes[SceneEventsDroppedHidden] != 1 {
		t.Fatalf("countReadScenes = %v, want a read of an event from before a column and of a dropped column", c.scenes)
	}
	// A read of other columns than the added one, and not of every column,
	// shows neither the value of ADD COLUMN nor the drop of a column.
	c.scenes = Scenes{}
	c.countReadScenes(Op{Request: &Request{}}, tbl, readColumnsOf(StepResult{Columns: []Column{{Name: "_event_id"}, {Name: "k"}}}), false, []*committedEvent{ce}, false)
	if len(c.scenes) != 0 {
		t.Fatalf("countReadScenes = %v on a read of the column k, want no scene", c.scenes)
	}
	for name, edit := range map[string]func(r []Value) ([]Value, readColumns){
		"in the column c": func(r []Value) ([]Value, readColumns) {
			r[4] = Int64Value(5)
			return r, rc
		},
		"in the column s": func(r []Value) ([]Value, readColumns) {
			r[2] = StructValue(StringValue("b1"), Int64Value(2))
			return r, rc
		},
		"no column w": func(r []Value) ([]Value, readColumns) {
			return append(r, StringValue("w1")), readColumnsOf(StepResult{Columns: append(slices.Clone(res.Columns), Column{Name: "w"})})
		},
		"not in the order": func(r []Value) ([]Value, readColumns) {
			return r, readColumnsOf(StepResult{Columns: []Column{{Name: "_event_id"}, {Name: "s"}, {Name: "k"}, {Name: "p"}, {Name: "c"}}})
		},
	} {
		r, cols := edit(slices.Clone(row))
		if d := c.readValuesDiff(tbl, cols, [][]Value{r}, []*committedEvent{ce}, true); !strings.Contains(d, name) {
			t.Errorf("readValuesDiff = %q with the edit of %s, want a difference that says it", d, name)
		}
	}
}

// TestEventLimitsHoldAtTheAppends checks EV-9 on an append to an object of
// the changes after a change that lowered its limits: the bytes of the
// object and of the tenant of the event are at most the limits of the
// definition before the entry.
func TestEventLimitsHoldAtTheAppends(t *testing.T) {
	d := eventsDefOf(t, evTestID, "CREATE STREAM alt_ev_cap (k INT64) WITH (max_size = '1 MiB', max_size_per_tenant = '1 MiB')")
	ce := &committedEvent{event: logentry.StreamEvent{HasTenant: true, Tenant: "a"}, stream: logentry.StreamID(evTestID), shard: "s"}
	for _, tc := range []struct {
		name          string
		all, ofTenant uint64
		want          string
	}{
		{name: "within the limits", all: 1 << 20, ofTenant: 1 << 20},
		{name: "over max_size", all: 1<<20 + 1, ofTenant: 1, want: "max_size of"},
		{name: "over max_size_per_tenant", all: 1, ofTenant: 1<<20 + 1, want: "max_size_per_tenant"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &txChecker{model: newTxModel(), streams: newStreamChecker(), scenes: Scenes{}}
			c.model.events.versions[evTestID] = []eventVersion{{lsn: 1, def: d, table: eventTable(evTestID, d.schema())}}
			scopes := scopesOf(ce)
			c.streams.bytes[scopes[0]], c.streams.bytes[scopes[1]] = tc.all, tc.ofTenant
			c.checkEventLimits(3, []*committedEvent{ce})
			switch {
			case tc.want == "" && len(c.violations) > 0:
				t.Fatalf("checkEventLimits reported %v, want none", c.violations)
			case tc.want != "" && (len(c.violations) != 1 || c.violations[0].Invariant != "EV-9" || !strings.Contains(c.violations[0].Message, tc.want)):
				t.Fatalf("checkEventLimits reported %v, want a violation of EV-9 of the %s", c.violations, tc.want)
			}
		})
	}
}

// eventsScriptRequests are the requests of a script of ALTER STREAM and
// ALTER QUEUE: events, now and scheduled, before ADD COLUMN, ADD FIELD,
// and DROP COLUMN, an event after them, a link, a rename, and the reads of
// the events and of the scheduled events through the changes.
func eventsScriptRequests() []txOp {
	ddl := func(m int64, sqls ...string) txOp {
		op := txOp{method: MethodExecuteTx, key: ddlMarkerKey(m)}
		for _, sql := range sqls {
			op.steps = append(op.steps, Step{SQL: sql})
		}
		return op
	}
	later := periodValue(altEventsLater)
	emit := func(m int64, sql string, params ...Value) txOp {
		return txOp{method: MethodExecuteTx, steps: []Step{{SQL: sql, Params: params}, markerStep(m)}}
	}
	return []txOp{
		ddl(1, createTenantType, createMarkerTable, createAltEvLink,
			"CREATE STREAM alt_ev_s (k INT64, w STRING, v Nullable(STRING) DEFAULT 'x', s Nullable(Struct(a INT64, b Nullable(STRING))), LINK el (k) TO alt_lnk) WITH (max_size = '4 MiB')",
			"CREATE QUEUE alt_ev_q (k INT64, w STRING) WITH (max_size = '4 MiB')"),
		emit(2, "EMIT INTO alt_ev_s (k, w, s) VALUES (1, 'a', $p1)", StructValue(Int64Value(1), StringValue("b"))),
		emit(3, "EMIT INTO alt_ev_s (k, w) VALUES (2, 'b') VISIBLE AFTER $p1", later),
		emit(4, "EMIT INTO alt_ev_q (k, w) VALUES (1, 'q') VISIBLE AFTER $p1", later),
		ddl(5, "ALTER STREAM alt_ev_s ADD COLUMN c INT64 DEFAULT 5"),
		ddl(6, "ALTER STREAM alt_ev_s ALTER COLUMN s ADD FIELD c Nullable(INT64)"),
		ddl(7, "ALTER QUEUE alt_ev_q ADD COLUMN c Nullable(STRING) DEFAULT 'qc'"),
		ddl(8, "ALTER STREAM alt_ev_s DROP COLUMN v"),
		emit(9, "EMIT INTO alt_ev_s (k, w, s) VALUES (3, 'c', $p1)", StructValue(Int64Value(3), NullValue(), Int64Value(4))),
		ddl(10, "ALTER STREAM alt_ev_s ADD LINK el2 (k) TO alt_lnk", "ALTER STREAM alt_ev_s RENAME TO alt_ev_s2"),
		{method: MethodQuery, steps: []Step{{SQL: "SELECT * FROM alt_ev_s2 ORDER BY _seq"}}},
		{method: MethodQuery, steps: []Step{{SQL: "SELECT * FROM scheduled_events(alt_ev_s2)"}}},
		{method: MethodQuery, steps: []Step{{SQL: "SELECT * FROM scheduled_events(alt_ev_q)"}}},
		{method: MethodQuery, steps: []Step{{SQL: "SELECT * FROM alt_ev_s2" + altEvStraddleRead}}},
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
	outcomes := make([]Outcome, len(reqs))
	for i := range outcomes {
		outcomes[i] = OK
	}
	ops, commits, layers := runScript(t, reqs, outcomes)
	c, err := checkTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.violations) > 0 {
		t.Fatalf("CheckTransactions reported %v on the script of the changes of the events, want none", c.violations)
	}
	if vs := CheckState(layers); len(vs) > 0 {
		t.Fatalf("CheckState reported %v on the state of the script, want none", vs)
	}
	if c.scenes[SceneEventsOriginRead] < 1 || c.scenes[SceneEventsScheduledOrigin] < 2 || c.scenes[SceneEventsDroppedHidden] < 1 {
		t.Fatalf("the scenes of the script are %v, want the reads of the values of ADD COLUMN, now and scheduled, and of a dropped column", c.scenes)
	}
	read := ops[eventsOpRead].Response.Results[0]
	cpos := slices.IndexFunc(read.Columns, func(col Column) bool { return col.Name == "c" })
	if len(read.Rows) != 2 || cpos < 0 || rowText([]Value{read.Rows[0][cpos]}) != `[{"int64":5}]` {
		t.Fatalf("the read of the events returned the columns %v and the rows %v, want two events and the value 5 of ADD COLUMN c in the first", read.Columns, read.Rows)
	}
	t.Run("another value", func(t *testing.T) {
		edited := slices.Clone(ops)
		resp := *ops[eventsOpRead].Response
		res := resp.Results[0]
		res.Rows = [][]Value{slices.Clone(res.Rows[0]), res.Rows[1]}
		res.Rows[0][cpos] = Int64Value(6)
		resp.Results = []StepResult{res}
		edited[eventsOpRead].Response = &resp
		checkReports(t, edited, commits, "EV-1", "with values that no definition", `{"int64":6}`)
	})
	t.Run("an event twice", func(t *testing.T) {
		edited := slices.Clone(ops)
		resp := *ops[eventsOpRead].Response
		res := resp.Results[0]
		res.Rows = [][]Value{res.Rows[0], res.Rows[0], res.Rows[1]}
		resp.Results = []StepResult{res}
		edited[eventsOpRead].Response = &resp
		checkReports(t, edited, commits, "EV-1", "twice")
	})
	t.Run("out of the order of _seq", func(t *testing.T) {
		edited := slices.Clone(ops)
		resp := *ops[eventsOpRead].Response
		res := resp.Results[0]
		res.Rows = [][]Value{res.Rows[1], res.Rows[0]}
		resp.Results = []StepResult{res}
		edited[eventsOpRead].Response = &resp
		checkReports(t, edited, commits, "TX-3", "ORDER BY _seq")
	})
	t.Run("an event left out", func(t *testing.T) {
		edited := slices.Clone(ops)
		resp := *ops[eventsOpRead].Response
		res := resp.Results[0]
		res.Rows = res.Rows[1:]
		resp.Results = []StepResult{res}
		edited[eventsOpRead].Response = &resp
		checkReports(t, edited, commits, "TX-2", "does not return its event")
	})
	// The read of the first event alone returns that event, and the checks
	// hold it to that event: another event, or none, is a violation.
	seqRead := ops[eventsOpReadSeq].Response.Results[0]
	if len(seqRead.Rows) != 1 || rowText(seqRead.Rows[0]) != rowText(read.Rows[0]) {
		t.Fatalf("the read of the event of _seq 1 returned the rows %v, want the first event %v", seqRead.Rows, read.Rows[0])
	}
	t.Run("another sequence number", func(t *testing.T) {
		edited := slices.Clone(ops)
		resp := *ops[eventsOpReadSeq].Response
		res := resp.Results[0]
		res.Rows = [][]Value{read.Rows[1]}
		resp.Results = []StepResult{res}
		edited[eventsOpReadSeq].Response = &resp
		checkReports(t, edited, commits, "TX-3", "reads the event of the sequence number 1")
	})
	t.Run("the event of the sequence number left out", func(t *testing.T) {
		edited := slices.Clone(ops)
		resp := *ops[eventsOpReadSeq].Response
		res := resp.Results[0]
		res.Rows = nil
		resp.Results = []StepResult{res}
		edited[eventsOpReadSeq].Response = &resp
		checkReports(t, edited, commits, "TX-2", "does not return its event")
	})
	t.Run("another value of ADD COLUMN", func(t *testing.T) {
		add := slices.IndexFunc(commits, func(cm Commit) bool { return c.commitOp[cm.LSN] == eventsOpAdd })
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
	ddl := func(m int64, sqls ...string) txOp {
		op := txOp{method: MethodExecuteTx, key: ddlMarkerKey(m)}
		for _, sql := range sqls {
			op.steps = append(op.steps, Step{SQL: sql})
		}
		return op
	}
	reqs := []txOp{
		ddl(1, createTenantType, createMarkerTable),
		ddl(2, "CREATE STREAM alt_ev_t (g h_tenant, k INT64) TENANT KEY (g)"),
		ddl(3, "CREATE QUEUE alt_ev_tq (g h_tenant, k INT64) TENANT KEY (g)"),
		ddl(4, "ALTER STREAM alt_ev_t ADD COLUMN c Nullable(INT64)"),
		ddl(5, "ALTER QUEUE alt_ev_tq ADD COLUMN c Nullable(INT64)"),
	}
	ops, commits, _ := runScript(t, reqs, []Outcome{OK, OK, OK, OK, OK})
	c, err := checkTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.violations) > 0 {
		t.Fatalf("CheckTransactions reported %v on the users of a tenant type, want none", c.violations)
	}
}

// TestEventStraddlesOnAServer runs a Transaction of each kind across an
// ALTER STREAM on a server, as the worker of the changes sends them: each
// ends as the rules of the changes say, and the checks find no violation.
func TestEventStraddlesOnAServer(t *testing.T) {
	ddl := func(m int64, sqls ...string) txOp {
		op := txOp{method: MethodExecuteTx, key: ddlMarkerKey(m)}
		for _, sql := range sqls {
			op.steps = append(op.steps, Step{SQL: sql})
		}
		return op
	}
	straddle := func(kind string, first []Step, change txOp, rest []Step) txOp {
		return txOp{method: MethodTransaction, straddle: kind, steps: first, between: &change, decide: func([]StepResult) ([]Step, bool) { return rest, false }}
	}
	read := Step{SQL: "SELECT _event_id, _seq, k FROM alt_ev_s" + altEvStraddleRead}
	reqs := []txOp{
		ddl(1, createTenantType, createMarkerTable, "CREATE STREAM alt_ev_s (k INT64, v Nullable(STRING) DEFAULT 'x', d0 Nullable(INT64), d1 Nullable(INT64), d2 Nullable(INT64), d3 Nullable(INT64))"),
		straddle(StraddleReadOnly, []Step{{SQL: "SELECT _event_id, d0 FROM alt_ev_s" + altEvStraddleRead}}, ddl(2, "ALTER STREAM alt_ev_s DROP COLUMN d0"), []Step{read}),
		straddle(StraddleDisjointWrite, []Step{read}, ddl(3, "ALTER STREAM alt_ev_s DROP COLUMN d1"), []Step{{SQL: "EMIT INTO alt_ev_s (k) VALUES (1)"}, markerStep(4)}),
		straddle(StraddleWriteDropped, []Step{read}, ddl(5, "ALTER STREAM alt_ev_s DROP COLUMN d2"), []Step{{SQL: "EMIT INTO alt_ev_s (k, d2) VALUES (2, 2)"}, markerStep(6)}),
		straddle(StraddleReadDroppedWrite, []Step{{SQL: "SELECT * FROM alt_ev_s" + altEvStraddleRead}}, ddl(7, "ALTER STREAM alt_ev_s DROP COLUMN d3"), []Step{{SQL: "EMIT INTO alt_ev_s (k) VALUES (3)"}, markerStep(8)}),
		straddle(StraddleAddColumnWrite, []Step{read}, ddl(9, "ALTER STREAM alt_ev_s ADD COLUMN c Nullable(INT64) DEFAULT 11"), []Step{{SQL: "EMIT INTO alt_ev_s (k) VALUES (4)"}, markerStep(10)}),
		straddle(StraddleUsedPartWrite, []Step{{SQL: "EMIT INTO alt_ev_s (k) VALUES (5)"}}, ddl(11, "ALTER STREAM alt_ev_s ALTER COLUMN v SET DEFAULT 'y'"), []Step{markerStep(12)}),
		straddle(StraddleUnusedPartWrite, []Step{{SQL: "EMIT INTO alt_ev_s (k, v) VALUES (6, 'v')"}}, ddl(13, "ALTER STREAM alt_ev_s ALTER COLUMN v SET DEFAULT 'z'"), []Step{markerStep(14)}),
		{method: MethodQuery, steps: []Step{{SQL: "SELECT * FROM alt_ev_s"}}},
	}
	// Each Transaction is an operation before the change that its client
	// sends between its statements.
	outcomes := []Outcome{OK, OK, OK, OK, OK, Fail, OK, Fail, OK, OK, OK, Fail, OK, OK, OK, OK}
	ops, commits, _ := runScript(t, reqs, outcomes)
	c, err := checkTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.violations) > 0 {
		t.Fatalf("CheckTransactions reported %v on the Transactions across ALTER STREAM, want none", c.violations)
	}
	for kind, scene := range eventStraddleScenes {
		if c.scenes[scene] != 1 {
			t.Errorf("the scene %s of the Transaction of the kind %s happened %d times, want once", scene, kind, c.scenes[scene])
		}
	}
}

// TestAReadOfOneEventCommitsAcrossAnEmit runs two Transactions on a server
// that read the events of a Stream, and between their statements an EMIT to
// the Stream that commits: the Transaction that reads the event of _seq 1
// alone, as altEvStraddleRead does, commits, and the one that reads every
// event fails with TX_CONFLICT.
func TestAReadOfOneEventCommitsAcrossAnEmit(t *testing.T) {
	emit := func(m, k int64) txOp {
		return txOp{method: MethodExecuteTx, steps: []Step{{SQL: "EMIT INTO alt_ev_s (k) VALUES ($p1)", Params: []Value{Int64Value(k)}}, markerStep(m)}}
	}
	tx := func(read string, m, k int64) txOp {
		between := emit(m, k)
		rest := []Step{{SQL: "EMIT INTO alt_ev_s (k) VALUES ($p1)", Params: []Value{Int64Value(k + 1)}}, markerStep(m + 1)}
		return txOp{method: MethodTransaction, steps: []Step{{SQL: read}}, between: &between, decide: func([]StepResult) ([]Step, bool) { return rest, false }}
	}
	reqs := []txOp{
		{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: "CREATE STREAM alt_ev_s (k INT64)"}}},
		emit(2, 0),
		tx("SELECT _event_id, _seq, k FROM alt_ev_s"+altEvStraddleRead, 3, 1),
		tx("SELECT _event_id, _seq, k FROM alt_ev_s", 5, 3),
	}
	// Each Transaction is an operation before the EMIT that its client
	// sends between its statements.
	ops, commits, _ := runScript(t, reqs, []Outcome{OK, OK, OK, OK, Fail, OK})
	if got := ops[4].Reason; got != reasons.TxConflict.Reason() {
		t.Fatalf("the Transaction that reads every event across an EMIT failed with %q (%s), want %s", got, ops[4].Error, reasons.TxConflict.Reason())
	}
	c, err := checkTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.violations) > 0 {
		t.Fatalf("CheckTransactions reported %v on the Transactions across an EMIT, want none", c.violations)
	}
}

// TestEventsPlanReadsOneEventInItsTransactions checks that each read of the
// visible events of altEvStream in a Transaction of the worker of the
// changes reads the event of one sequence number: the workers emit to the
// Stream while the Transaction runs, and a read of every event would
// conflict with their EMITs.
func TestEventsPlanReadsOneEventInItsTransactions(t *testing.T) {
	l := newTxLoad(Seed(1))
	reads := 0
	var visit func(op txOp, inTx bool)
	visit = func(op txOp, inTx bool) {
		inTx = inTx || op.method == MethodTransaction
		steps := slices.Clone(op.steps)
		if op.straddle != "" && op.decide != nil {
			rest, _ := op.decide(nil)
			steps = append(steps, rest...)
		}
		for _, st := range steps {
			p, err := syntax.Parse(st.SQL)
			if err != nil {
				continue
			}
			name, scheduled, ok := streamRead(p.Statement)
			if !inTx || !ok || scheduled || name != altEvStream {
				continue
			}
			reads++
			if seq, ok := seqEqualRead(p.Statement.(*syntax.Query), st); !ok || seq != 1 {
				t.Errorf("a Transaction of the kind %q reads the events of %s with %q, want the event of _seq 1 alone", op.straddle, altEvStream, st.SQL)
			}
		}
		if op.between != nil {
			visit(*op.between, inTx)
		}
	}
	for _, w := range l.workers {
		for _, op := range w.ops {
			visit(op, false)
		}
	}
	if reads == 0 {
		t.Fatalf("no Transaction of the plan reads the events of %s", altEvStream)
	}
}

// TestEventsPlanCoversEachChange checks that the worker of the changes of
// the load of each seed sends each instant change of a Stream and of a
// Queue, each change that the rules forbid as a request that fails by its
// plan, an EMIT over each lowered limit, and a Transaction of each kind
// across a change of the events.
func TestEventsPlanCoversEachChange(t *testing.T) {
	l := newTxLoad(Seed(1))
	actions := map[string]bool{}
	straddles := map[string]bool{}
	failures := map[string]bool{}
	var visit func(op txOp)
	visit = func(op txOp) {
		if op.straddle != "" && op.between != nil && (eventAlters(op.between.steps) || op.between.between != nil && eventAlters(op.between.between.steps)) {
			straddles[op.straddle] = true
		}
		for _, st := range op.steps {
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
				if op.failsWith != "" && isAlterEventsName(s.Stream.Name.Name) {
					failures[op.failsWith] = true
				}
			}
			if e == nil || !isAlterEventsName(e.Name.Name.Name) {
				continue
			}
			what := "SET"
			if e.Alter != nil {
				what = e.Alter.Action.String()
			}
			if op.failsWith != "" {
				failures[what+" "+op.failsWith] = true
				continue
			}
			actions[what] = true
			for _, s := range e.Settings {
				actions["SET "+s.Name.Name] = true
			}
		}
		if op.between != nil {
			visit(*op.between)
		}
	}
	for _, w := range l.workers {
		for _, op := range w.ops {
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
	for _, s := range []string{"max_size", "max_size_per_tenant", "on_full", "max_age", "max_inflight", "max_inflight_per_tenant", "ack_wait", "max_deliver"} {
		if !actions["SET "+s] {
			t.Errorf("the plan sends no SET (%s = ...)", s)
		}
	}
	for kind := range eventStraddleScenes {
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
