package harness

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
		opTenantDDL:        {method: MethodExecuteTx, steps: []Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: createData("t0", false)}, {SQL: createData("tn0", false)}}, key: ddlMarkerKey(markerTenantDDL)},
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
		opQueryEveryTenant: {method: MethodQuery, steps: []Step{{SQL: "CROSS TENANT " + selectAll("tn0").SQL}}},
		opInsertInB:        in(tenantB, insert("tn0", row(6, markerInsertInB)), markerIn(tenantB, markerInsertInB)),
		opTruncateForB:     in(tenantB, Step{SQL: "TRUNCATE TABLE tn0"}, markerIn(tenantB, markerTruncateForB)),
		opPurgeA:           in(tenantA, Step{SQL: "PURGE TENANT"}, markerIn(tenantA, markerPurgeA)),
		opQueryAfterPurge:  {method: MethodQuery, steps: []Step{{SQL: "CROSS TENANT " + selectAll("tn0").SQL}}},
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
		{method: MethodExecuteTx, steps: []Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: createRuleTables[2]}, {SQL: createRuleTables[6]}}, key: ddlMarkerKey(1)},
		{method: MethodExecuteTx, tenant: tenantA, steps: []Step{
			{SQL: "INSERT INTO " + tbmTable + " (id, cat, flag, tags, p, w) VALUES ($p1, $p2, $p3, $p4, $p5, $p6)", Params: []Value{Int64Value(1), Int64Value(10), BoolValue(true), ArrayValue(Int64Value(1), Int64Value(2)), NullValue(), StringValue("a")}},
			markerStepIn(tenantA, 2),
		}},
		{method: MethodExecuteTx, tenant: tenantA, steps: []Step{
			{SQL: "PURGE TENANT"},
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

// The tenants of tenantTypeRequests: three tenants of three tenant types
// with the same tenant ID 42, and the tenant 42 of h_tenant.
const (
	ttOrg    = "h_org/42"
	ttAcct   = "h_acct/42"
	ttMember = "h_member/42"
	ttPlain  = "42"
)

// The operations of tenantTypeRequests, by their numbers in the history.
const (
	opTTDDL = iota
	opTTShared
	opTTOrg
	opTTAcct
	opTTMember
	opTTPlain
	opTTForcedSetup
	opTTReadOrg
	opTTReadMemberNull
	opTTReadMemberLabel
	opTTCrossAcct
	opTTRefusedType
	opTTRefusedCross
	opTTRefusedPlain
	opTTRefusedKey
	opTTDeleteParent
	opTTDeleteMemberParent
	opTTForced
	opTTForcedRead
	opTTPurgeAcct
	opTTCrossPlain
	opTTCrossAcctAfter
	opTTCrossMember
)

// The markers of the batches of tenantTypeRequests.
const (
	markerTTDDL = iota + 1
	markerTTShared
	markerTTOrg
	markerTTAcct
	markerTTMember
	markerTTPlain
	markerTTForcedSetup
	markerTTRefusedKey
	markerTTDeleteParent
	markerTTDeleteMemberParent
	markerTTForcedBetween
	markerTTForced
	markerTTPurgeAcct
)

// tenantTypeRequests are requests that one worker sends one after the
// other on the tables of the load of the tenant types: the setup of the
// tenants with the ID 42 of four tenant types, reads with paths over links
// with ENFORCED and without it, CROSS TENANT reads, requests that the rules
// of staticRefusal refuse, deletes of rows that links name, a Transaction
// of ForcedGlobalBeforeRead, and the PURGE TENANT of the tenant 42 of
// h_acct.
func tenantTypeRequests() []txOp {
	w := func(m int64) Value { return StringValue(fmt.Sprintf("m%d", m)) }
	in := func(tn string, m int64, steps ...Step) txOp {
		return txOp{method: MethodExecuteTx, tenant: tn, steps: append(steps, markerStepIn(tn, m))}
	}
	query := func(tn, sql string, params ...Value) txOp {
		return txOp{method: MethodQuery, tenant: tn, steps: []Step{{SQL: sql, Params: params}}}
	}
	refused := func(op txOp) txOp {
		op.refusal = true
		return op
	}
	ddl := slices.Concat(tenantTypeCreateSteps(), []Step{{SQL: createMarkerTable}, {SQL: createTenantMarkerTable}}, ktCreateSteps())
	between := txOp{method: MethodExecuteTx, steps: []Step{
		{SQL: "UPDATE " + ktGlob + " SET v = v + 1, w = $p1 WHERE k = $p2", Params: []Value{w(markerTTForcedBetween), Int64Value(ktForcedKey)}},
		markerStep(markerTTForcedBetween),
	}}
	rest := []Step{
		{SQL: "SELECT k, v, w FROM " + ktShx + " WHERE k = 0"},
		{SQL: "UPDATE " + ktDev + " SET n = n + 1, w = $p1 WHERE k = 1", Params: []Value{w(markerTTForced)}},
		markerStepIn(ktForcedTenant, markerTTForced),
	}
	return []txOp{
		opTTDDL: {method: MethodExecuteTx, steps: ddl, key: ddlMarkerKey(markerTTDDL)},
		opTTShared: in("", markerTTShared,
			Step{SQL: "INSERT INTO " + ktSh + " (k, v, label, w) VALUES (0, 0, 'L0', $p1), (1, 10, 'L1', $p1)", Params: []Value{w(markerTTShared)}},
			Step{SQL: "INSERT INTO " + ktShx + " (k, v, w) VALUES (0, 0, $p1), (1, 0, $p1)", Params: []Value{w(markerTTShared)}},
			Step{SQL: "INSERT INTO " + ktGlob + " (k, v, w) VALUES (0, 0, $p1), ($p2, 0, $p1)", Params: []Value{w(markerTTShared), Int64Value(ktForcedKey)}}),
		opTTOrg: in(ttOrg, markerTTOrg,
			Step{SQL: "INSERT INTO " + ktWs + " (name, w) VALUES ('ws', $p1)", Params: []Value{w(markerTTOrg)}},
			Step{SQL: "INSERT INTO " + ktDoc + " (k, cfg, w) VALUES (1, 0, $p1), (2, 9, $p1), (3, NULL, $p1)", Params: []Value{w(markerTTOrg)}}),
		opTTAcct: in(ttAcct, markerTTAcct,
			Step{SQL: "INSERT INTO " + ktAcctP + " (x, y, label, w) VALUES (0, 0, 'p00', $p1), (0, 1, 'p01', $p1)", Params: []Value{w(markerTTAcct)}},
			Step{SQL: "INSERT INTO " + ktAcctC + " (x, y, seq, w) VALUES (0, 0, 1, $p1)", Params: []Value{w(markerTTAcct)}},
			Step{SQL: "INSERT INTO " + ktAcctI + " (id, x, y, w) VALUES (1, 0, 1, $p1), (2, NULL, 1, $p1)", Params: []Value{w(markerTTAcct)}}),
		opTTMember: in(ttMember, markerTTMember,
			Step{SQL: "INSERT INTO " + ktMemP + " (k, label, w) VALUES (1, 'a', $p1)", Params: []Value{w(markerTTMember)}},
			Step{SQL: "INSERT INTO " + ktMemT + " (k, p, n, w) VALUES (1, 1, 10, $p1), (2, 3, 20, $p1), (3, NULL, 30, $p1)", Params: []Value{w(markerTTMember)}}),
		opTTPlain: in(ttPlain, markerTTPlain,
			Step{SQL: "INSERT INTO " + ktHten + " (k, n, w) VALUES (1, 1, $p1), (2, 2, $p1)", Params: []Value{w(markerTTPlain)}}),
		opTTForcedSetup: in(ktForcedTenant, markerTTForcedSetup,
			Step{SQL: "INSERT INTO " + ktDev + " (k, n, w) VALUES (1, 1, $p1)", Params: []Value{w(markerTTForcedSetup)}}),
		opTTReadOrg:         query(ttOrg, "SELECT d.o, d.k, d.cfg, d.cf.v, d.cf.label, d.w FROM "+ktDoc+" AS d ORDER BY d.k"),
		opTTReadMemberNull:  query(ttMember, "SELECT t.m, t.k, t.p, t.pl.label, t.w FROM "+ktMemT+" AS t WHERE t.pl.label IS NULL ORDER BY t.k"),
		opTTReadMemberLabel: query(ttMember, "SELECT t.m, t.k, t.p, t.pl.label, t.w FROM "+ktMemT+" AS t WHERE t.pl.label = $p1 ORDER BY t.pl.label, t.k", StringValue("a")),
		opTTCrossAcct:       query("", ktCrossReads[2]),
		opTTRefusedType:     refused(query(ttOrg, "SELECT a, x, y, label, w FROM "+ktAcctP+" ORDER BY x, y")),
		opTTRefusedCross:    refused(query("", ktCrossRefused[1])),
		opTTRefusedPlain:    refused(query("", "SELECT o, k, cfg, w FROM "+ktDoc+" ORDER BY k")),
		opTTRefusedKey:      refused(in(ttAcct, markerTTRefusedKey, Step{SQL: "UPDATE " + ktAcctP + " SET y = 5 WHERE x = 0 AND y = 0"})),
		opTTDeleteParent:    in(ttAcct, markerTTDeleteParent, Step{SQL: "DELETE FROM " + ktAcctP + " WHERE x = 0 AND y = 0"}),
		opTTDeleteMemberParent: in(ttMember, markerTTDeleteMemberParent,
			Step{SQL: "DELETE FROM " + ktMemP + " WHERE k = 1"}),
		opTTForced: {method: MethodTransaction, tenant: ktForcedTenant, forced: ForcedGlobalBeforeRead,
			steps: []Step{{SQL: "SELECT d, k, n, w FROM " + ktDev + " WHERE k = 1"}}, between: &between,
			decide: func([]StepResult) ([]Step, bool) { return rest, false }},
		opTTForcedRead:     query(ktForcedTenant, "SELECT x.d, x.k, x.n, x.w, (SELECT s.v FROM "+ktShx+" AS s WHERE s.k = 0) AS v FROM "+ktDev+" AS x WHERE x.k = 1"),
		opTTPurgeAcct:      in(ttAcct, markerTTPurgeAcct, Step{SQL: "PURGE TENANT"}),
		opTTCrossPlain:     query("", "CROSS TENANT SELECT g, k, n, w FROM "+ktHten+" ORDER BY g, k"),
		opTTCrossAcctAfter: query("", "CROSS TENANT SELECT a, x, y, label, w FROM "+ktAcctP+" ORDER BY a, x, y"),
		opTTCrossMember:    query("", "CROSS TENANT SELECT t.m, t.k, t.p, t.pl.label, t.w FROM "+ktMemT+" AS t ORDER BY t.m, t.k"),
	}
}

// tenantTypeScript runs tenantTypeRequests on a server, and returns the
// history, the commits, the state of the server at its stop, and the
// content of its Table / State layer. The requests that the rules of
// staticRefusal refuse fail, and so does the delete of a row of ktAcctP
// that a link with ENFORCED names. The batch between the statements of the
// Transaction makes the history one operation longer than the requests.
func tenantTypeScript(t *testing.T) ([]Op, []Commit, State, Model) {
	t.Helper()
	reqs := tenantTypeRequests()
	want := make([]Outcome, len(reqs)+1)
	for i := range want {
		want[i] = OK
	}
	for _, i := range []int{opTTRefusedType, opTTRefusedCross, opTTRefusedPlain, opTTRefusedKey, opTTDeleteParent} {
		want[ttHistoryIndex(i)] = Fail
	}
	ops, commits, m := runScript(t, reqs, want)
	m.Tables = maps.Clone(m.Tables)
	return ops, commits, State{LSN: commits[len(commits)-1].LSN}, m
}

// ttHistoryIndex returns the index in the history of the operation of the
// request i of tenantTypeRequests: the batch between the statements of the
// Transaction opTTForced comes after it in the history.
func ttHistoryIndex(i int) int {
	if i > opTTForced {
		return i + 1
	}
	return i
}

func TestTheChecksFindNoViolationInTheTenantTypeScript(t *testing.T) {
	ops, commits, state, layers := tenantTypeScript(t)
	if vs, err := CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Errorf("CheckTransactions reported %v, %v on the tenant type script, want none", vs, err)
	}
	if vs := CheckState(layers); len(vs) > 0 {
		t.Errorf("CheckState reported %v on the tenant type script, want none", vs)
	}
	if vs := CheckRemovedKeys(commits, state, layers); len(vs) > 0 {
		t.Errorf("CheckRemovedKeys reported %v on the tenant type script, want none", vs)
	}
	if vs := runSerialCheck(t, ops, commits, layers); len(vs) > 0 {
		t.Errorf("the checks of the serial run reported %v on the tenant type script, want none", vs)
	}
	// The doc 2 of the tenant 42 of h_org names the row 9 of kt_sh, and
	// the row 2 of the tenant 42 of h_member the row 3 of kt_mem_p, which
	// do not exist: their paths give NULL, and the delete of the row 1 of
	// kt_mem_p leaves the row 1 naming no row. The purge of the tenant 42
	// of h_acct leaves the rows of the tenant 42 of h_tenant.
	for _, tc := range []struct {
		op   int
		rows int
	}{
		{opTTReadOrg, 3}, {opTTReadMemberNull, 2}, {opTTReadMemberLabel, 1}, {opTTCrossAcct, 2},
		{opTTCrossPlain, 2}, {opTTCrossAcctAfter, 0}, {opTTCrossMember, 3},
	} {
		if got := len(ops[ttHistoryIndex(tc.op)].Response.Results[0].Rows); got != tc.rows {
			t.Errorf("operation %d read %d rows, want %d", tc.op, got, tc.rows)
		}
	}
	if got := ops[ttHistoryIndex(opTTReadOrg)].Response.Results[0].Rows[1][4]; !got.isNull() {
		t.Errorf("the path of the doc 2 to a row of kt_sh that does not exist gave %v, want NULL", got)
	}
	// No key of the tenant 42 of h_acct remains in its tables, and the keys
	// of the tenant 42 of h_tenant do.
	c := &txChecker{model: newTxModel()}
	for _, cm := range commits {
		e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
		if err != nil {
			t.Fatal(err)
		}
		ch, err := c.model.decode(e)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.model.apply(cm.LSN, ch); err != nil {
			t.Fatal(err)
		}
	}
	keysIn := func(name, tn string) int {
		tbl := c.model.tables[c.model.names[name]]
		spans, err := tenantSpans(tbl, tn)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for k := range layers.Tables {
			for _, s := range spans {
				if s.Contains([]byte(k)) {
					n++
				}
			}
		}
		return n
	}
	for _, name := range []string{ktAcctP, ktAcctC, ktAcctI} {
		if n := keysIn(name, ttAcct); n != 0 {
			t.Errorf("the state has %d keys of the purged tenant %s in %s, want none", n, ttAcct, name)
		}
	}
	// Each row of the tenant 42 of h_tenant has its row ID map entry.
	if n := keysIn(ktHten, ttPlain); n != 4 {
		t.Errorf("the state has %d keys of the tenant %s in %s, want its 2 rows and their 2 row ID map entries", n, ttPlain, ktHten)
	}
}

func TestCheckTransactionsReportsAPurgeThatDeletesATenantOfAnotherType(t *testing.T) {
	ops, commits, _, _ := tenantTypeScript(t)
	purge := commitOf(t, commits, markerTTPurgeAcct)
	for _, tc := range []struct {
		table, tn string
	}{
		{ktHten, ttPlain},
		{ktDoc, ttOrg},
	} {
		t.Run(tc.tn, func(t *testing.T) {
			c := &txChecker{model: newTxModel()}
			for _, cm := range commits[:purge] {
				e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
				if err != nil {
					t.Fatal(err)
				}
				ch, err := c.model.decode(e)
				if err != nil {
					t.Fatal(err)
				}
				if err := c.model.apply(cm.LSN, ch); err != nil {
					t.Fatal(err)
				}
			}
			spans, err := tenantSpans(c.model.tables[c.model.names[tc.table]], tc.tn)
			if err != nil {
				t.Fatal(err)
			}
			// The entry of the purge of the tenant 42 of h_acct also deletes
			// the rows of the tenant 42 of another tenant type.
			edited := slices.Clone(commits)
			edited[purge] = editEntry(t, edited[purge], func(mutations []logentry.Mutation) []logentry.Mutation {
				return append(mutations, logentry.TableDeleteRange{Lower: spans[0].Start, Upper: spans[0].End})
			})
			checkReports(t, ops, edited, "TN-1", fmt.Sprintf("operation %d with the tenant %s deletes with its ranges", ttHistoryIndex(opTTPurgeAcct), ttAcct), "of the tenant "+tc.tn)
		})
	}
}

func TestCheckTransactionsReportsASuccessThatTheRulesOfTheModesRefuse(t *testing.T) {
	ops, commits, _, _ := tenantTypeScript(t)
	for _, tc := range []struct {
		name      string
		op        int
		invariant string
		words     string
	}{
		{"a read of a table of another tenant type", opTTRefusedType, "TN-1", "reads or writes the table kt_acct_p of the tenant type h_acct"},
		{"a correlated subquery without the TENANT KEY", opTTRefusedCross, "TX-3", "does not equate its TENANT KEY column"},
		{"a read of a table with TENANT KEY without CROSS TENANT", opTTRefusedPlain, "TX-3", "without CROSS TENANT reads or writes the table kt_doc"},
		{"an UPDATE of a column of the primary key", opTTRefusedKey, "TX-3", "assigns the column y of the primary key of the table kt_acct_p"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			i := ttHistoryIndex(tc.op)
			edited := slices.Clone(ops)
			edited[i].Outcome, edited[i].Reason, edited[i].Code, edited[i].Error = OK, "", "", ""
			edited[i].Response = &Response{Results: []StepResult{{}, {}}}
			checkReports(t, edited, commits, tc.invariant, fmt.Sprintf("operation %d succeeded, and the server refuses it with INVALID_REQUEST", i), tc.words)
		})
	}
}

func TestCheckTransactionsReportsACommitThatTheRulesOfTheModesRefuse(t *testing.T) {
	ops, commits, _, _ := tenantTypeScript(t)
	// The batch that wrote the rows of the tenant 42 of h_acct names the
	// tenant 42 of h_org in the history: the server refuses its writes of
	// the tables of h_acct, and its entry committed.
	edited := slices.Clone(ops)
	req := *edited[opTTAcct].Request
	req.Tenant = ttOrg
	edited[opTTAcct].Request = &req
	at := commits[commitOf(t, commits, markerTTAcct)].LSN
	checkReports(t, edited, commits, "TN-1", fmt.Sprintf("the committed entry at LSN %d is of operation %d, which the server refuses with INVALID_REQUEST", at, opTTAcct))
}

func TestCheckTransactionsReportsAReadThatLosesARowOfAMissingLinkTarget(t *testing.T) {
	ops, commits, _, _ := tenantTypeScript(t)
	// The row 2 of the tenant 42 of h_member names a row of kt_mem_p that
	// does not exist, so its path is NULL, and IS NULL holds for it.
	i := ttHistoryIndex(opTTReadMemberNull)
	edited := slices.Clone(ops)
	res := &Response{Results: slices.Clone(edited[i].Response.Results)}
	res.Results[0].Rows = res.Results[0].Rows[1:]
	edited[i].Response = res
	checkReports(t, edited, commits, "TX-4", fmt.Sprintf("the reads of operation %d see no committed state", i))
}

func TestCheckTransactionsReportsAConflictOfAGlobalWrite(t *testing.T) {
	ops, commits, _, _ := tenantTypeScript(t)
	// The Transaction of ForcedGlobalBeforeRead fails with TX_CONFLICT, and
	// commits nothing, after its batch wrote only kt_glob.
	conflicted := func() ([]Op, []Commit) {
		edited := slices.Clone(ops)
		edited[opTTForced].Outcome, edited[opTTForced].Reason = Fail, reasons.TxConflict.Reason()
		return edited, slices.Delete(slices.Clone(commits), commitOf(t, commits, markerTTForced), commitOf(t, commits, markerTTForced)+1)
	}
	t.Run("alone", func(t *testing.T) {
		edited, cs := conflicted()
		checkReports(t, edited, cs, "TX-3", fmt.Sprintf("operation %d, a Transaction with the tenant %s whose client sent a batch without a tenant that wrote only a GLOBAL table", opTTForced, ktForcedTenant))
	})
	t.Run("with a PAUSE in its time", func(t *testing.T) {
		edited, cs := conflicted()
		tx := edited[opTTForced]
		for _, o := range []Outcome{Fail, OK} {
			pause := ConsumeRecord{Kind: ConsumeControl, Consumer: queueName, At: tx.Invoked + 1, Control: &ControlRecord{Action: actionPause, Kind: kindQueue, Invoked: tx.Invoked, Outcome: o}}
			c, err := checkRunTransactions(edited, cs, nil, []ConsumeRecord{pause})
			if err != nil {
				t.Fatal(err)
			}
			reported := slices.ContainsFunc(c.violations, func(v Violation) bool { return strings.Contains(v.Message, "wrote only a GLOBAL table") })
			if reported != (o == Fail) {
				t.Errorf("with a PAUSE of the outcome %s in the time of the Transaction, CheckTransactions reported the conflict %t, want %t", o, reported, o == Fail)
			}
		}
	})
	t.Run("with a write of kt_shx in its time", func(t *testing.T) {
		edited, cs := conflicted()
		// The batch that wrote kt_shx runs on another worker while the
		// Transaction runs.
		edited[opTTShared].Worker = 1
		edited[opTTShared].Ended = edited[opTTForced].Invoked + 1
		vs, err := CheckTransactions(edited, cs)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range vs {
			if strings.Contains(v.Message, "wrote only a GLOBAL table") {
				t.Errorf("CheckTransactions reported %v, want no violation of the conflict of the Transaction", v)
			}
		}
	})
}
