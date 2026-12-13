package harness

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// The tenants of tenantRequests.
const (
	tenantA = "tenant-a"
	tenantB = "tenant-b"
)

// The operations of tenantRequests, by their numbers in the history.
const (
	opTenantDDL = iota
	opTenantSetupPlain
	opTenantSetupA
	opTenantSetupB
	opInsertInA
	opQueryInA
	opUpdateInB
	opDeleteInB
	opTruncateInA
	opReadInB
	opTruncatePlain
	opQueryEveryTenant
	opInsertInB
	opTruncateForB
	opPurgeA
	opQueryAfterPurge
)

// The markers of the batches of tenantRequests.
const (
	markerTenantDDL = iota + 1
	markerTenantSetupPlain
	markerTenantSetupA
	markerTenantSetupB
	markerInsertInA
	markerUpdateInB
	markerDeleteInB
	markerTruncateInA
	markerTruncatePlain
	markerInsertInB
	markerTruncateForB
	markerPurgeA
)

// tenantRequests are requests that one worker sends one after the other, on
// the table t0 without a tenant column and the table tn0 with one.
func tenantRequests() []txOp {
	in := func(tn string, steps ...Step) txOp { return txOp{method: MethodExecuteTx, tenant: tn, steps: steps} }
	marker := func(m int64) Step { return markerStep(m) }
	markerIn := func(tn string, m int64) Step { return markerStepIn(tn, m) }
	row := func(k int64, m int64) []Value {
		return []Value{Int64Value(k), StringValue(fmt.Sprintf("m%d", m)), NullValue(), Int64Value(startAmount)}
	}
	insert := func(table string, rows ...[]Value) Step {
		s := Step{SQL: "INSERT INTO " + table + " " + insertColumns + " VALUES " + paramTuples(len(rows), 4)}
		for _, r := range rows {
			s.Params = append(s.Params, r...)
		}
		return s
	}
	key := Step{SQL: "SELECT * FROM tn0 WHERE k >= $p1 AND k < $p2", Params: []Value{Int64Value(0), Int64Value(10)}}
	return []txOp{
		opTenantDDL:        {method: MethodExecuteTx, steps: []Step{{SQL: createMarkerTable}, {SQL: createTenantType}, {SQL: createTenantMarkerTable}, {SQL: createData("t0", false)}, {SQL: createData("tn0", false)}}, key: ddlMarkerKey(markerTenantDDL)},
		opTenantSetupPlain: in("", insert("t0", row(1, markerTenantSetupPlain)), marker(markerTenantSetupPlain)),
		opTenantSetupA:     in(tenantA, insert("tn0", row(1, markerTenantSetupA), row(2, markerTenantSetupA)), markerIn(tenantA, markerTenantSetupA)),
		opTenantSetupB:     in(tenantB, insert("tn0", row(1, markerTenantSetupB), row(2, markerTenantSetupB)), markerIn(tenantB, markerTenantSetupB)),
		opInsertInA:        in(tenantA, insert("tn0", row(3, markerInsertInA)), markerIn(tenantA, markerInsertInA)),
		opQueryInA:         {method: MethodQuery, tenant: tenantA, steps: []Step{selectAll("tn0")}},
		opUpdateInB:        in(tenantB, Step{SQL: "UPDATE tn0 SET n = n + $p1, w = $p2 WHERE k = $p3", Params: []Value{Int64Value(5), StringValue(fmt.Sprintf("m%d", markerUpdateInB)), Int64Value(1)}}, markerIn(tenantB, markerUpdateInB)),
		opDeleteInB:        in(tenantB, Step{SQL: "DELETE FROM tn0 WHERE k = $p1", Params: []Value{Int64Value(2)}}, markerIn(tenantB, markerDeleteInB)),
		opTruncateInA:      in(tenantA, Step{SQL: "TRUNCATE TABLE tn0"}, insert("tn0", row(5, markerTruncateInA)), markerIn(tenantA, markerTruncateInA)),
		opReadInB:          in(tenantB, key),
		opTruncatePlain:    in("", Step{SQL: "TRUNCATE TABLE t0"}, marker(markerTruncatePlain)),
		opQueryEveryTenant: {method: MethodQuery, steps: []Step{selectAll("tn0")}},
		opInsertInB:        in(tenantB, insert("tn0", row(6, markerInsertInB)), markerIn(tenantB, markerInsertInB)),
		opTruncateForB:     in(tenantB, Step{SQL: "TRUNCATE TABLE tn0"}, markerIn(tenantB, markerTruncateForB)),
		opPurgeA:           in(tenantA, Step{SQL: "PURGE TENANT $p1", Params: []Value{StringValue(tenantA)}}, markerIn(tenantA, markerPurgeA)),
		opQueryAfterPurge:  {method: MethodQuery, steps: []Step{selectAll("tn0")}},
	}
}

// tenantScript runs tenantRequests on a server, each of which succeeds, and
// returns the history, the commits, the state of the server at its stop, and
// the content of its Table / State layer, with a copy of its map of the
// tables.
func tenantScript(t *testing.T) ([]Op, []Commit, State, Model) {
	t.Helper()
	reqs := tenantRequests()
	want := make([]Outcome, len(reqs))
	for i := range want {
		want[i] = OK
	}
	ops, commits, m := runScript(t, reqs, want)
	m.Tables = maps.Clone(m.Tables)
	return ops, commits, State{LSN: commits[len(commits)-1].LSN}, m
}

// tableIDOf returns the ID of the table name after the commits.
func tableIDOf(t *testing.T, commits []Commit, name string) catalog.ObjectID {
	t.Helper()
	id, _, _, err := keyspace.DecodeTableRowPrefix(rowSpanOf(t, commits, name).Start, 0)
	if err != nil {
		t.Fatal(err)
	}
	return catalog.ObjectID(id)
}

// tenantRowKey returns the key of the row of the tenant tn with the key k of
// the table name, after the commits.
func tenantRowKey(t *testing.T, commits []Commit, name, tn string, k int64) []byte {
	t.Helper()
	key, err := keyspace.TableRowKey(uint64(tableIDOf(t, commits, name)), keyspace.ForTenant(tenantType, tn), []keyspace.Value{keyspace.Int64(k)})
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// withRow returns op with the row row added to the result of its statement
// j.
func withRow(op Op, j int, row []Value) Op {
	res := &Response{Results: slices.Clone(op.Response.Results)}
	res.Results[j].Rows = append(slices.Clone(res.Results[j].Rows), row)
	op.Response = res
	return op
}

func TestTheChecksFindNoViolationInTheTenantScript(t *testing.T) {
	ops, commits, state, layers := tenantScript(t)
	if vs, err := CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Errorf("CheckTransactions reported %v, %v on the tenant script, want none", vs, err)
	}
	if vs := CheckState(layers); len(vs) > 0 {
		t.Errorf("CheckState reported %v on the tenant script, want none", vs)
	}
	if vs := CheckRemovedKeys(commits, state, layers); len(vs) > 0 {
		t.Errorf("CheckRemovedKeys reported %v on the tenant script, want none", vs)
	}
	if vs := runSerialCheck(t, ops, commits, layers); len(vs) > 0 {
		t.Errorf("the checks of the serial run reported %v on the tenant script, want none", vs)
	}
	// The reads see only the rows of their tenants: A has its rows 1, 2,
	// and 3, B its row 1 after its update and delete, and the Query without
	// a tenant ID sees B's row 1 and A's row 5 after the truncate of A. After
	// the truncate of B and the purge of A, tn0 has no row.
	for _, tc := range []struct {
		op   int
		rows int
	}{{opQueryInA, 3}, {opReadInB, 1}, {opQueryEveryTenant, 2}, {opQueryAfterPurge, 0}} {
		if got := len(ops[tc.op].Response.Results[0].Rows); got != tc.rows {
			t.Errorf("operation %d read %d rows, want %d", tc.op, got, tc.rows)
		}
	}
}

func TestCheckTransactionsReportsAReadOfAnotherTenant(t *testing.T) {
	ops, commits, _, _ := tenantScript(t)
	other := []Value{StringValue(tenantB), Int64Value(2), StringValue("m1"), NullValue(), Int64Value(startAmount)}
	for _, tc := range []struct {
		name string
		op   int
		tn   string
	}{
		{"a Query", opQueryInA, tenantA},
		{"a batch", opReadInB, tenantB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			edited := slices.Clone(ops)
			row := slices.Clone(other)
			if tc.tn == tenantB {
				row[0] = StringValue(tenantA)
			}
			edited[tc.op] = withRow(edited[tc.op], 0, row)
			checkReports(t, edited, commits, "TN-1", fmt.Sprintf("statement 0 of operation %d with the tenant %s reads 1 rows of other tenants of the table tn0", tc.op, tc.tn))
		})
	}
}

func TestCheckTransactionsReportsAWriteOfAnotherTenant(t *testing.T) {
	ops, commits, _, _ := tenantScript(t)
	keyA := tenantRowKey(t, commits, "tn0", tenantA, 1)
	_, valueA := putIn(t, commits[commitOf(t, commits, markerTenantSetupA)], keySpan(keyA))
	update := commitOf(t, commits, markerUpdateInB)
	for _, tc := range []struct {
		name  string
		add   logentry.Mutation
		words string
	}{
		{"a put", logentry.TablePut{Key: keyA, Value: []byte(valueA)}, "writes 1 rows of other tenants"},
		{"a delete", logentry.TableDelete{Key: keyA}, "deletes 1 rows of other tenants"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			edited := slices.Clone(commits)
			edited[update] = editEntry(t, edited[update], func(mutations []logentry.Mutation) []logentry.Mutation {
				return append(mutations, tc.add)
			})
			checkReports(t, ops, edited, "TN-1", fmt.Sprintf("operation %d with the tenant %s %s, such as the row %x of the tenant %s", opUpdateInB, tenantB, tc.words, keyA, tenantA))
		})
	}
}

func TestCheckTransactionsReportsATruncateOfAnotherTenant(t *testing.T) {
	ops, commits, _, _ := tenantScript(t)
	tn0 := rowSpanOf(t, commits, "tn0")
	keyB := tenantRowKey(t, commits, "tn0", tenantB, 1)
	truncate := commitOf(t, commits, markerTruncateInA)
	edited := slices.Clone(commits)
	// The entry deletes the rows of every tenant, as a truncate without a
	// tenant ID does.
	edited[truncate] = editEntry(t, edited[truncate], func(mutations []logentry.Mutation) []logentry.Mutation {
		for i, eff := range mutations {
			if r, ok := eff.(logentry.TableDeleteRange); ok && tn0.Contains(r.Lower) {
				mutations[i] = logentry.TableDeleteRange{Lower: tn0.Start, Upper: tn0.End}
			}
		}
		return mutations
	})
	checkReports(t, ops, edited, "TN-1", fmt.Sprintf("operation %d with the tenant %s deletes with its ranges 1 rows of other tenants, such as the row %x of the tenant %s", opTruncateInA, tenantA, keyB, tenantB))
	checkReports(t, ops, edited, "TX-2", fmt.Sprintf("operation %d", opTruncateInA), fmt.Sprintf("deletes the range [%x, %x), which no statement of the batch deletes", tn0.Start, tn0.End))
}

func TestCheckTransactionsReportsATruncateThatTheEntryDoesNotDo(t *testing.T) {
	ops, commits, _, _ := tenantScript(t)
	t0 := rowSpanOf(t, commits, "t0")
	truncate := commitOf(t, commits, markerTruncatePlain)
	edited := slices.Clone(commits)
	edited[truncate] = editEntry(t, edited[truncate], func(mutations []logentry.Mutation) []logentry.Mutation {
		return slices.DeleteFunc(mutations, func(eff logentry.Mutation) bool {
			r, ok := eff.(logentry.TableDeleteRange)
			return ok && string(r.Lower) == string(t0.Start)
		})
	})
	checkReports(t, ops, edited, "TX-2", fmt.Sprintf("operation %d", opTruncatePlain), fmt.Sprintf("does not delete the range [%x, %x) of its statements", t0.Start, t0.End))
}

func TestCheckRemovedKeysReportsARowThatATruncateLeaves(t *testing.T) {
	_, commits, state, layers := tenantScript(t)
	keyA := tenantRowKey(t, commits, "tn0", tenantA, 1)
	_, valueA := putIn(t, commits[commitOf(t, commits, markerTenantSetupA)], keySpan(keyA))
	plain := rowSpanOf(t, commits, "t0")
	rowT0, valueT0 := putIn(t, commits[commitOf(t, commits, markerTenantSetupPlain)], plain)
	truncateA := commits[commitOf(t, commits, markerTruncateInA)]
	truncatePlain := commits[commitOf(t, commits, markerTruncatePlain)]
	for _, tc := range []struct {
		name, key, value string
		at               logentry.LSN
	}{
		{"a row of the tenant", string(keyA), valueA, truncateA.LSN},
		{"a row of a table without a tenant column", rowT0, valueT0, truncatePlain.LSN},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := Model{Tables: maps.Clone(layers.Tables), Streams: layers.Streams}
			m.Tables[tc.key] = tc.value
			vs := CheckRemovedKeys(commits, state, m)
			want := fmt.Sprintf("has the key %x, which the range", tc.key)
			at := fmt.Sprintf("of the committed entry at LSN %d deleted, and no later entry puts", tc.at)
			if len(vs) != 1 || vs[0].Invariant != "TX-2" || !strings.Contains(vs[0].Message, want) || !strings.Contains(vs[0].Message, at) {
				t.Errorf("CheckRemovedKeys reported %v, want one violation of TX-2 that says %q and %q", vs, want, at)
			}
		})
	}
}

func TestSameDefinitionComparesTheTenantColumn(t *testing.T) {
	parse := func(sql string) *syntax.CreateTable {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		return p.Statement.(*syntax.CreateTable)
	}
	withTenant := parse(createData("tn0", false))
	without := parse(createData("t0", false))
	table := func(tenant bool) *catalog.Table {
		cols := []catalog.Column{
			{ID: 1, Name: "g", Type: types.NominalOf(types.NominalTarget{ID: 900, Schema: catalog.PublicName, Name: "h_tenant", IsTenant: true}, types.Of(types.String))},
			{ID: 2, Name: "k", Type: types.Of(types.Int64)},
			{ID: 3, Name: "w", Type: types.Of(types.String)},
			{ID: 4, Name: "b", Type: typestest.Nullable(types.Of(types.Bool))},
			{ID: 5, Name: "n", Type: types.Of(types.Int64)},
		}
		t := &catalog.Table{ID: 9, Columns: cols, MaxColumnID: 5, PrimaryKey: catalog.PrimaryKey{Columns: []catalog.ColumnID{2}}}
		if tenant {
			t.TenantColumn, t.TenantType = 1, 900
		} else {
			t.Columns = cols[1:]
			t.PrimaryKey.Columns = []catalog.ColumnID{2}
		}
		return t
	}
	sameDefinition := func(s *syntax.CreateTable, t *catalog.Table) error {
		return sameDefinitionWith(s, nil, t, testTenantType)
	}
	if err := sameDefinition(withTenant, table(true)); err != nil {
		t.Errorf("sameDefinition of a table with the tenant column of its statement: %v", err)
	}
	if err := sameDefinition(without, table(false)); err != nil {
		t.Errorf("sameDefinition of a table without a tenant column: %v", err)
	}
	noTenant := table(true)
	noTenant.TenantColumn = 0
	if err := sameDefinition(withTenant, noTenant); err == nil || !strings.Contains(err.Error(), `the tenant column is "" in the descriptor, and "g" in the statement`) {
		t.Errorf("sameDefinition of a table without the tenant column of its statement returned %v", err)
	}
}

// rowOfA5 is the row 5 of the tenant A of tn0, which the truncate of A
// inserted, and the purge of A removed.
func rowOfA5() []Value {
	return []Value{StringValue(tenantA), Int64Value(5), StringValue(fmt.Sprintf("m%d", markerTruncateInA)), NullValue(), Int64Value(startAmount)}
}

func TestCheckTransactionsReportsARowOfAPurgedTenant(t *testing.T) {
	ops, commits, _, _ := tenantScript(t)
	purgeAt := commits[commitOf(t, commits, markerPurgeA)].LSN
	wroteAt := commits[commitOf(t, commits, markerTruncateInA)].LSN
	words := fmt.Sprintf("statement 0 of operation %d reads 1 rows of purged tenants of the table tn0 after their purges, such as a row of the tenant %s that a batch committed at LSN %d wrote, before the PURGE TENANT of operation %d, committed at LSN %d", opQueryAfterPurge, tenantA, wroteAt, opPurgeA, purgeAt)
	t.Run("a read after the success of the purge", func(t *testing.T) {
		edited := slices.Clone(ops)
		edited[opQueryAfterPurge] = withRow(edited[opQueryAfterPurge], 0, rowOfA5())
		checkReports(t, edited, commits, "TN-2", words)
	})
	t.Run("a read in a later life than a purge with an unknown outcome", func(t *testing.T) {
		edited := slices.Clone(ops)
		edited[opPurgeA].Outcome, edited[opPurgeA].Response = Unknown, nil
		q := withRow(edited[opQueryAfterPurge], 0, rowOfA5())
		req := *q.Request
		req.Life = 1
		q.Request = &req
		edited[opQueryAfterPurge] = q
		checkReports(t, edited, commits, "TN-2", words)
	})
}

func TestCheckTransactionsReportsNothingForAReadThatCanPrecedeThePurge(t *testing.T) {
	ops, commits, _, _ := tenantScript(t)
	edited := slices.Clone(ops)
	// The purge has an unknown outcome, so the read in the same life can see
	// the state before it, which has the row 5 of A.
	edited[opPurgeA].Outcome, edited[opPurgeA].Response = Unknown, nil
	edited[opQueryAfterPurge] = withRow(edited[opQueryAfterPurge], 0, rowOfA5())
	vs, err := CheckTransactions(edited, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Errorf("CheckTransactions reported %v for a read that can see the state before the purge, want none", vs)
	}
}

func TestCheckTransactionsReportsAPurgeThatTheEntryDoesNotDo(t *testing.T) {
	ops, commits, _, _ := tenantScript(t)
	span, err := keyspace.TableRowSpan(uint64(tableIDOf(t, commits, "tn0")), keyspace.ForTenant(tenantType, tenantA).Scope())
	if err != nil {
		t.Fatal(err)
	}
	purge := commitOf(t, commits, markerPurgeA)
	edited := slices.Clone(commits)
	edited[purge] = editEntry(t, edited[purge], func(mutations []logentry.Mutation) []logentry.Mutation {
		return slices.DeleteFunc(mutations, func(eff logentry.Mutation) bool {
			r, ok := eff.(logentry.TableDeleteRange)
			return ok && string(r.Lower) == string(span.Start)
		})
	})
	checkReports(t, ops, edited, "TX-2", fmt.Sprintf("operation %d", opPurgeA), fmt.Sprintf("does not delete the range [%x, %x) of its statements", span.Start, span.End))
}

func TestCheckRemovedKeysReportsARowThatAPurgeLeaves(t *testing.T) {
	_, commits, state, layers := tenantScript(t)
	key := tenantRowKey(t, commits, "tn0", tenantA, 5)
	_, value := putIn(t, commits[commitOf(t, commits, markerTruncateInA)], keySpan(key))
	m := Model{Tables: maps.Clone(layers.Tables), Streams: layers.Streams}
	m.Tables[string(key)] = value
	vs := CheckRemovedKeys(commits, state, m)
	at := fmt.Sprintf("of the committed entry at LSN %d deleted, and no later entry puts", commits[commitOf(t, commits, markerPurgeA)].LSN)
	if len(vs) != 1 || vs[0].Invariant != "TX-2" || !strings.Contains(vs[0].Message, fmt.Sprintf("has the key %x", key)) || !strings.Contains(vs[0].Message, at) {
		t.Errorf("CheckRemovedKeys reported %v, want one violation of TX-2 for the key %x that says %q", vs, key, at)
	}
}

func TestCheckRemovedKeysReportsRowIDKeysLeftByPurge(t *testing.T) {
	reqs := []txOp{
		{method: MethodExecuteTx, steps: []Step{{SQL: createMarkerTable}, {SQL: createTenantType}, {SQL: createTenantMarkerTable}, {SQL: createRuleTables[2]}, {SQL: createRuleTables[6]}}, key: ddlMarkerKey(1)},
		{method: MethodExecuteTx, tenant: tenantA, steps: []Step{
			{SQL: "INSERT INTO " + tbmTable + " (id, cat, flag, tags, p, w) VALUES ($p1, $p2, $p3, $p4, $p5, $p6)", Params: []Value{Int64Value(1), Int64Value(10), BoolValue(true), ArrayValue(Int64Value(1), Int64Value(2)), NullValue(), StringValue("a")}},
			markerStepIn(tenantA, 2),
		}},
		{method: MethodExecuteTx, tenant: tenantA, steps: []Step{
			{SQL: "PURGE TENANT $p1", Params: []Value{StringValue(tenantA)}},
			markerStepIn(tenantA, 3),
		}},
	}
	_, commits, layers := runScript(t, reqs, []Outcome{OK, OK, OK})
	state := State{LSN: commits[len(commits)-1].LSN}
	ins := commits[commitOf(t, commits, 2)]
	purgeLSN := commits[commitOf(t, commits, 3)].LSN
	tid := uint64(tableIDOf(t, commits, tbmTable))
	kt := keyspace.ForTenant(tenantType, tenantA)
	mapSpan, err := keyspace.RowIdMapSpan(tid, kt.Scope())
	if err != nil {
		t.Fatal(err)
	}
	ctrKey, err := keyspace.RowIdCounterKey(tid, kt)
	if err != nil {
		t.Fatal(err)
	}
	mapKey, mapVal := putIn(t, ins, mapSpan)
	_, ctrVal := putIn(t, ins, keySpan(ctrKey))
	at := fmt.Sprintf("of the committed entry at LSN %d deleted, and no later entry puts", purgeLSN)
	for _, tc := range []struct {
		name string
		key  []byte
		val  string
	}{
		{"leftover row_id_map", []byte(mapKey), mapVal},
		{"leftover row_id_counter", ctrKey, ctrVal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := Model{Tables: maps.Clone(layers.Tables), Streams: layers.Streams}
			m.Tables[string(tc.key)] = tc.val
			vs := CheckRemovedKeys(commits, state, m)
			if len(vs) != 1 || vs[0].Invariant != "TX-2" || !strings.Contains(vs[0].Message, fmt.Sprintf("has the key %x", tc.key)) || !strings.Contains(vs[0].Message, at) {
				t.Errorf("CheckRemovedKeys reported %v, want one violation of TX-2 for %x saying %q", vs, tc.key, at)
			}
		})
	}
}

func TestCountKillsAfterPurgeCountsALifeWhoseLastBatchPurged(t *testing.T) {
	ops, commits, _, _ := tenantScript(t)
	c, err := checkTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		killed []int
		want   uint64
	}{
		{"a kill after the purge", []int{0}, 1},
		{"no kill", nil, 0},
		{"a kill of a life without batches", []int{1}, 0},
	} {
		if got := countKillsAfterPurge(c, tc.killed); got != tc.want {
			t.Errorf("%s: countKillsAfterPurge = %d, want %d", tc.name, got, tc.want)
		}
	}
	// The last batch is the truncate of B, without the purge.
	c, err = checkTransactions(ops[:opPurgeA], commits[:commitOf(t, commits, markerPurgeA)])
	if err != nil {
		t.Fatal(err)
	}
	if got := countKillsAfterPurge(c, []int{0}); got != 0 {
		t.Errorf("countKillsAfterPurge of a life whose last batch truncates = %d, want 0", got)
	}
}
