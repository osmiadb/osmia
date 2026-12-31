package harness

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
func tenantRequests() []workload.TxOp {
	in := func(tn string, steps ...history.Step) workload.TxOp {
		return workload.ExecuteTxOp(tn, steps...)
	}
	marker := func(m int64) history.Step { return workload.MarkerStep(m) }
	markerIn := func(tn string, m int64) history.Step { return workload.MarkerStepIn(tn, m) }
	row := func(k int64, m int64) []history.Value {
		return []history.Value{history.Int64Value(k), history.StringValue(fmt.Sprintf("m%d", m)), history.NullValue(), history.Int64Value(workload.StartAmount)}
	}
	insert := func(table string, rows ...[]history.Value) history.Step {
		s := history.Step{SQL: "INSERT INTO " + table + " " + workload.InsertColumns + " VALUES " + workload.ParamTuples(len(rows), 4)}
		for _, r := range rows {
			s.Params = append(s.Params, r...)
		}
		return s
	}
	key := history.Step{SQL: "SELECT * FROM tn0 WHERE k >= $p1 AND k < $p2", Params: []history.Value{history.Int64Value(0), history.Int64Value(10)}}
	ddlOp := in("", history.Step{SQL: workload.CreateTenantType}, history.Step{SQL: workload.CreateMarkerTable}, history.Step{SQL: workload.CreateTenantMarkerTable}, history.Step{SQL: workload.CreateData("t0", false)}, history.Step{SQL: workload.CreateData("tn0", false)})
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(markerTenantDDL), TTLSeconds: 0})
	ddlOp.Body = exDDL
	return []workload.TxOp{
		opTenantDDL:        ddlOp,
		opTenantSetupPlain: in("", insert("t0", row(1, markerTenantSetupPlain)), marker(markerTenantSetupPlain)),
		opTenantSetupA:     in(tenantA, insert("tn0", row(1, markerTenantSetupA), row(2, markerTenantSetupA)), markerIn(tenantA, markerTenantSetupA)),
		opTenantSetupB:     in(tenantB, insert("tn0", row(1, markerTenantSetupB), row(2, markerTenantSetupB)), markerIn(tenantB, markerTenantSetupB)),
		opInsertInA:        in(tenantA, insert("tn0", row(3, markerInsertInA)), markerIn(tenantA, markerInsertInA)),
		opQueryInA:         workload.QueryStepOp(tenantA, workload.SelectAll("tn0")),
		opUpdateInB:        in(tenantB, history.Step{SQL: "UPDATE tn0 SET n = n + $p1, w = $p2 WHERE k = $p3", Params: []history.Value{history.Int64Value(5), history.StringValue(fmt.Sprintf("m%d", markerUpdateInB)), history.Int64Value(1)}}, markerIn(tenantB, markerUpdateInB)),
		opDeleteInB:        in(tenantB, history.Step{SQL: "DELETE FROM tn0 WHERE k = $p1", Params: []history.Value{history.Int64Value(2)}}, markerIn(tenantB, markerDeleteInB)),
		opTruncateInA:      in(tenantA, history.Step{SQL: "TRUNCATE TABLE tn0"}, insert("tn0", row(5, markerTruncateInA)), markerIn(tenantA, markerTruncateInA)),
		opReadInB:          in(tenantB, key),
		opTruncatePlain:    in("", history.Step{SQL: "TRUNCATE TABLE t0"}, marker(markerTruncatePlain)),
		opQueryEveryTenant: workload.QueryStepOp("", history.Step{SQL: "CROSS TENANT " + workload.SelectAll("tn0").SQL}),
		opInsertInB:        in(tenantB, insert("tn0", row(6, markerInsertInB)), markerIn(tenantB, markerInsertInB)),
		opTruncateForB:     in(tenantB, history.Step{SQL: "TRUNCATE TABLE tn0"}, markerIn(tenantB, markerTruncateForB)),
		opPurgeA:           in(tenantA, history.Step{SQL: "PURGE TENANT"}, markerIn(tenantA, markerPurgeA)),
		opQueryAfterPurge:  workload.QueryStepOp("", history.Step{SQL: "CROSS TENANT " + workload.SelectAll("tn0").SQL}),
	}
}

// tenantScript runs tenantRequests on a server, each of which succeeds, and
// returns the history, the commits, the state of the server at its stop, and
// the content of its Table / State layer, with a copy of its map of the
// tables.
func tenantScript(t *testing.T) ([]history.Op, []history.Commit, check.State, history.Model) {
	t.Helper()
	reqs := tenantRequests()
	want := make([]history.Outcome, len(reqs))
	for i := range want {
		want[i] = history.OK
	}
	ops, commits, m := runScript(t, reqs, want)
	m.Tables = maps.Clone(m.Tables)
	return ops, commits, check.State{LSN: commits[len(commits)-1].LSN}, m
}

// tableIDOf returns the ID of the table name after the commits.
func tableIDOf(t *testing.T, commits []history.Commit, name string) catalog.ObjectID {
	t.Helper()
	id, _, _, err := tablekey.DecodeTableRowPrefix(rowSpanOf(t, commits, name).Start, 0)
	if err != nil {
		t.Fatal(err)
	}
	return catalog.ObjectID(id)
}

// tenantRowKey returns the key of the row of the tenant tn with the key k of
// the table name, after the commits.
func tenantRowKey(t *testing.T, commits []history.Commit, name, tn string, k int64) []byte {
	t.Helper()
	key, err := tablekey.TableRowKey(tableIDOf(t, commits, name), keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn), []tablekey.Value{tablekey.Int64(k)})
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// withRow returns op with the row row added to the result of its statement
// j.
func withRow(op history.Op, j int, row []history.Value) history.Op {
	res := &history.Response{Results: slices.Clone(op.Response.Results)}
	res.Results[j].Rows = append(slices.Clone(res.Results[j].Rows), row)
	op.Response = res
	return op
}

func TestTheChecksFindNoViolationInTheTenantScript(t *testing.T) {
	ops, commits, state, layers := tenantScript(t)
	if vs, err := check.CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Errorf("CheckTransactions reported %v, %v on the tenant script, want none", vs, err)
	}
	if vs := check.CheckState(layers, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
		t.Errorf("CheckState reported %v on the tenant script, want none", vs)
	}
	if vs := check.CheckRemovedKeys(commits, state, layers); len(vs) > 0 {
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
	other := []history.Value{history.StringValue(tenantB), history.Int64Value(2), history.StringValue("m1"), history.NullValue(), history.Int64Value(workload.StartAmount)}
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
				row[0] = history.StringValue(tenantA)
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
			m := history.Model{Tables: maps.Clone(layers.Tables), Streams: layers.Streams}
			m.Tables[tc.key] = tc.value
			vs := check.CheckRemovedKeys(commits, state, m)
			want := fmt.Sprintf("has the key %x, which the range", tc.key)
			at := fmt.Sprintf("of the committed entry at LSN %d deleted, and no later entry puts", tc.at)
			if len(vs) != 1 || vs[0].Invariant != "TX-2" || !strings.Contains(vs[0].Message, want) || !strings.Contains(vs[0].Message, at) {
				t.Errorf("CheckRemovedKeys reported %v, want one violation of TX-2 that says %q and %q", vs, want, at)
			}
		})
	}
}

// rowOfA5 is the row 5 of the tenant A of tn0, which the truncate of A
// inserted, and the purge of A removed.
func rowOfA5() []history.Value {
	return []history.Value{history.StringValue(tenantA), history.Int64Value(5), history.StringValue(fmt.Sprintf("m%d", markerTruncateInA)), history.NullValue(), history.Int64Value(workload.StartAmount)}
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
		edited[opPurgeA].Outcome, edited[opPurgeA].Response = history.Unknown, nil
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
	edited[opPurgeA].Outcome, edited[opPurgeA].Response = history.Unknown, nil
	edited[opQueryAfterPurge] = withRow(edited[opQueryAfterPurge], 0, rowOfA5())
	vs, err := check.CheckTransactions(edited, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Errorf("CheckTransactions reported %v for a read that can see the state before the purge, want none", vs)
	}
}

func TestCheckTransactionsReportsAPurgeThatTheEntryDoesNotDo(t *testing.T) {
	ops, commits, _, _ := tenantScript(t)
	span, err := tablekey.TableRowSpan(tableIDOf(t, commits, "tn0"), keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tenantA).Scope())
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
	m := history.Model{Tables: maps.Clone(layers.Tables), Streams: layers.Streams}
	m.Tables[string(key)] = value
	vs := check.CheckRemovedKeys(commits, state, m)
	at := fmt.Sprintf("of the committed entry at LSN %d deleted, and no later entry puts", commits[commitOf(t, commits, markerPurgeA)].LSN)
	if len(vs) != 1 || vs[0].Invariant != "TX-2" || !strings.Contains(vs[0].Message, fmt.Sprintf("has the key %x", key)) || !strings.Contains(vs[0].Message, at) {
		t.Errorf("CheckRemovedKeys reported %v, want one violation of TX-2 for the key %x that says %q", vs, key, at)
	}
}

func TestCheckRemovedKeysReportsRowIDKeysLeftByPurge(t *testing.T) {
	ddlOp := workload.ExecuteTxOp("", history.Step{SQL: workload.CreateTenantType}, history.Step{SQL: workload.CreateMarkerTable}, history.Step{SQL: workload.CreateTenantMarkerTable}, history.Step{SQL: workload.CreateRuleTables[2]}, history.Step{SQL: workload.CreateRuleTables[6]})
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
	ddlOp.Body = exDDL
	reqs := []workload.TxOp{
		ddlOp,
		workload.ExecuteTxOp(tenantA,
			history.Step{SQL: "INSERT INTO " + workload.TbmTable + " (id, cat, flag, tags, p, w) VALUES ($p1, $p2, $p3, $p4, $p5, $p6)", Params: []history.Value{history.Int64Value(1), history.Int64Value(10), history.BoolValue(true), history.ArrayValue(history.Int64Value(1), history.Int64Value(2)), history.NullValue(), history.StringValue("a")}},
			workload.MarkerStepIn(tenantA, 2),
		),
		workload.ExecuteTxOp(tenantA,
			history.Step{SQL: "PURGE TENANT"},
			workload.MarkerStepIn(tenantA, 3),
		),
	}
	_, commits, layers := runScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK})
	state := check.State{LSN: commits[len(commits)-1].LSN}
	ins := commits[commitOf(t, commits, 2)]
	purgeLSN := commits[commitOf(t, commits, 3)].LSN
	tid := tableIDOf(t, commits, workload.TbmTable)
	kt := keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tenantA)
	mapSpan, err := tablekey.RowIdMapSpan(tid, kt.Scope())
	if err != nil {
		t.Fatal(err)
	}
	ctrKey, err := tablekey.RowIdCounterKey(tid, kt)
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
			m := history.Model{Tables: maps.Clone(layers.Tables), Streams: layers.Streams}
			m.Tables[string(tc.key)] = tc.val
			vs := check.CheckRemovedKeys(commits, state, m)
			if len(vs) != 1 || vs[0].Invariant != "TX-2" || !strings.Contains(vs[0].Message, fmt.Sprintf("has the key %x", tc.key)) || !strings.Contains(vs[0].Message, at) {
				t.Errorf("CheckRemovedKeys reported %v, want one violation of TX-2 for %x saying %q", vs, tc.key, at)
			}
		})
	}
}

func TestCountKillsAfterPurgeCountsALifeWhoseLastBatchPurged(t *testing.T) {
	ops, commits, _, _ := tenantScript(t)
	c, err := check.Transactions(ops, commits)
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
		if got := check.CountKillsAfterPurge(c, tc.killed); got != tc.want {
			t.Errorf("%s: countKillsAfterPurge = %d, want %d", tc.name, got, tc.want)
		}
	}
	// The last batch is the truncate of B, without the purge.
	c, err = check.Transactions(ops[:opPurgeA], commits[:commitOf(t, commits, markerPurgeA)])
	if err != nil {
		t.Fatal(err)
	}
	if got := check.CountKillsAfterPurge(c, []int{0}); got != 0 {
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
func tenantTypeRequests() []workload.TxOp {
	w := func(m int64) history.Value { return history.StringValue(fmt.Sprintf("m%d", m)) }
	in := func(tn string, m int64, steps ...history.Step) workload.TxOp {
		return workload.ExecuteTxOp(tn, append(steps, workload.MarkerStepIn(tn, m))...)
	}
	query := func(tn, sql string, params ...history.Value) workload.TxOp {
		return workload.QueryStepOp(tn, history.Step{SQL: sql, Params: params})
	}
	refused := func(op workload.TxOp) workload.TxOp {
		op.Body = op.Match(workload.TxOpBodyCases[workload.TxOpBody]{
			ExecuteTx: func(b workload.ExecuteTxBody) workload.TxOpBody {
				b.Mode = workload.BatchRefusalProbe()
				return b
			},
			ExecuteTxPageWalk: func(b workload.ExecuteTxPageWalkBody) workload.TxOpBody { return b },
			Query: func(b workload.QueryBody) workload.TxOpBody {
				b.Probe = opt.Some(history.RefusalQueryProbe())
				return b
			},
			QueryPageWalk:       func(b workload.QueryPageWalkBody) workload.TxOpBody { return b },
			Transaction:         func(b workload.TransactionBody) workload.TxOpBody { return b },
			TransactionPageWalk: func(b workload.TransactionPageWalkBody) workload.TxOpBody { return b },
		})
		return op
	}
	ddl := slices.Concat(workload.TenantTypeCreateSteps(), []history.Step{{SQL: workload.CreateMarkerTable}, {SQL: workload.CreateTenantMarkerTable}}, workload.KTCreateSteps())
	ddlOp := workload.ExecuteTxOp("", ddl...)
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(markerTTDDL), TTLSeconds: 0})
	ddlOp.Body = exDDL
	between := workload.ExecuteTxOp("",
		history.Step{SQL: "UPDATE " + workload.KTGlob + " SET v = v + 1, w = $p1 WHERE k = $p2", Params: []history.Value{w(markerTTForcedBetween), history.Int64Value(workload.KTForcedKey)}},
		workload.MarkerStep(markerTTForcedBetween),
	)
	rest := []history.Step{
		{SQL: "SELECT k, v, w FROM " + workload.KtShx + " WHERE k = 0"},
		{SQL: "UPDATE " + workload.KTDev + " SET n = n + 1, w = $p1 WHERE k = 1", Params: []history.Value{w(markerTTForced)}},
		workload.MarkerStepIn(workload.KTForcedTenant, markerTTForced),
	}
	return []workload.TxOp{
		opTTDDL: ddlOp,
		opTTShared: in("", markerTTShared,
			history.Step{SQL: "INSERT INTO " + workload.KTSh + " (k, v, label, w) VALUES (0, 0, 'L0', $p1), (1, 10, 'L1', $p1)", Params: []history.Value{w(markerTTShared)}},
			history.Step{SQL: "INSERT INTO " + workload.KtShx + " (k, v, w) VALUES (0, 0, $p1), (1, 0, $p1)", Params: []history.Value{w(markerTTShared)}},
			history.Step{SQL: "INSERT INTO " + workload.KTGlob + " (k, v, w) VALUES (0, 0, $p1), ($p2, 0, $p1)", Params: []history.Value{w(markerTTShared), history.Int64Value(workload.KTForcedKey)}}),
		opTTOrg: in(ttOrg, markerTTOrg,
			history.Step{SQL: "INSERT INTO " + workload.KTWs + " (name, w) VALUES ('ws', $p1)", Params: []history.Value{w(markerTTOrg)}},
			history.Step{SQL: "INSERT INTO " + workload.KTDoc + " (k, cfg, w) VALUES (1, 0, $p1), (2, 9, $p1), (3, NULL, $p1)", Params: []history.Value{w(markerTTOrg)}}),
		opTTAcct: in(ttAcct, markerTTAcct,
			history.Step{SQL: "INSERT INTO " + workload.KTAcctP + " (x, y, label, w) VALUES (0, 0, 'p00', $p1), (0, 1, 'p01', $p1)", Params: []history.Value{w(markerTTAcct)}},
			history.Step{SQL: "INSERT INTO " + workload.KTAcctC + " (x, y, seq, w) VALUES (0, 0, 1, $p1)", Params: []history.Value{w(markerTTAcct)}},
			history.Step{SQL: "INSERT INTO " + workload.KTAcctI + " (id, x, y, w) VALUES (1, 0, 1, $p1), (2, NULL, 1, $p1)", Params: []history.Value{w(markerTTAcct)}}),
		opTTMember: in(ttMember, markerTTMember,
			history.Step{SQL: "INSERT INTO " + workload.KTMemP + " (k, label, w) VALUES (1, 'a', $p1)", Params: []history.Value{w(markerTTMember)}},
			history.Step{SQL: "INSERT INTO " + workload.KTMemT + " (k, p, n, w) VALUES (1, 1, 10, $p1), (2, 3, 20, $p1), (3, NULL, 30, $p1)", Params: []history.Value{w(markerTTMember)}}),
		opTTPlain: in(ttPlain, markerTTPlain,
			history.Step{SQL: "INSERT INTO " + workload.KTHten + " (k, n, w) VALUES (1, 1, $p1), (2, 2, $p1)", Params: []history.Value{w(markerTTPlain)}}),
		opTTForcedSetup: in(workload.KTForcedTenant, markerTTForcedSetup,
			history.Step{SQL: "INSERT INTO " + workload.KTDev + " (k, n, w) VALUES (1, 1, $p1)", Params: []history.Value{w(markerTTForcedSetup)}}),
		opTTReadOrg:         query(ttOrg, "SELECT d.o, d.k, d.cfg, d.cf.v, d.cf.label, d.w FROM "+workload.KTDoc+" AS d ORDER BY d.k"),
		opTTReadMemberNull:  query(ttMember, "SELECT t.m, t.k, t.p, t.pl.label, t.w FROM "+workload.KTMemT+" AS t WHERE t.pl.label IS NULL ORDER BY t.k"),
		opTTReadMemberLabel: query(ttMember, "SELECT t.m, t.k, t.p, t.pl.label, t.w FROM "+workload.KTMemT+" AS t WHERE t.pl.label = $p1 ORDER BY t.pl.label, t.k", history.StringValue("a")),
		opTTCrossAcct:       query("", workload.KTCrossReads[2]),
		opTTRefusedType:     refused(query(ttOrg, "SELECT a, x, y, label, w FROM "+workload.KTAcctP+" ORDER BY x, y")),
		opTTRefusedCross:    refused(query("", workload.KTCrossRefused[1])),
		opTTRefusedPlain:    refused(query("", "SELECT o, k, cfg, w FROM "+workload.KTDoc+" ORDER BY k")),
		opTTRefusedKey:      refused(in(ttAcct, markerTTRefusedKey, history.Step{SQL: "UPDATE " + workload.KTAcctP + " SET y = 5 WHERE x = 0 AND y = 0"})),
		opTTDeleteParent:    in(ttAcct, markerTTDeleteParent, history.Step{SQL: "DELETE FROM " + workload.KTAcctP + " WHERE x = 0 AND y = 0"}),
		opTTDeleteMemberParent: in(ttMember, markerTTDeleteMemberParent,
			history.Step{SQL: "DELETE FROM " + workload.KTMemP + " WHERE k = 1"}),
		opTTForced: workload.BetweenTxOp(workload.KTForcedTenant,
			[]history.Step{{SQL: "SELECT d, k, n, w FROM " + workload.KTDev + " WHERE k = 1"}},
			workload.NewBetweenForced(workload.ForcedGlobalBeforeRead, between),
			func([]history.StepResult) ([]history.Step, bool) { return rest, false }),
		opTTForcedRead:     query(workload.KTForcedTenant, "SELECT x.d, x.k, x.n, x.w, (SELECT s.v FROM "+workload.KtShx+" AS s WHERE s.k = 0) AS v FROM "+workload.KTDev+" AS x WHERE x.k = 1"),
		opTTPurgeAcct:      in(ttAcct, markerTTPurgeAcct, history.Step{SQL: "PURGE TENANT"}),
		opTTCrossPlain:     query("", "CROSS TENANT SELECT g, k, n, w FROM "+workload.KTHten+" ORDER BY g, k"),
		opTTCrossAcctAfter: query("", "CROSS TENANT SELECT a, x, y, label, w FROM "+workload.KTAcctP+" ORDER BY a, x, y"),
		opTTCrossMember:    query("", "CROSS TENANT SELECT t.m, t.k, t.p, t.pl.label, t.w FROM "+workload.KTMemT+" AS t ORDER BY t.m, t.k"),
	}
}

// tenantTypeScript runs tenantTypeRequests on a server, and returns the
// history, the commits, the state of the server at its stop, and the
// content of its Table / State layer. The requests that the rules of
// staticRefusal refuse fail, and so does the delete of a row of ktAcctP
// that a link with ENFORCED names. The batch between the statements of the
// Transaction makes the history one operation longer than the requests.
func tenantTypeScript(t *testing.T) ([]history.Op, []history.Commit, check.State, history.Model) {
	t.Helper()
	reqs := tenantTypeRequests()
	want := make([]history.Outcome, len(reqs)+1)
	for i := range want {
		want[i] = history.OK
	}
	for _, i := range []int{opTTRefusedType, opTTRefusedCross, opTTRefusedPlain, opTTRefusedKey, opTTDeleteParent} {
		want[ttHistoryIndex(i)] = history.Fail
	}
	ops, commits, m := runScript(t, reqs, want)
	m.Tables = maps.Clone(m.Tables)
	return ops, commits, check.State{LSN: commits[len(commits)-1].LSN}, m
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
	if vs, err := check.CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Errorf("CheckTransactions reported %v, %v on the tenant type script, want none", vs, err)
	}
	if vs := check.CheckState(layers, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
		t.Errorf("CheckState reported %v on the tenant type script, want none", vs)
	}
	if vs := check.CheckRemovedKeys(commits, state, layers); len(vs) > 0 {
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
	if got := ops[ttHistoryIndex(opTTReadOrg)].Response.Results[0].Rows[1][4]; !got.IsNull() {
		t.Errorf("the path of the doc 2 to a row of kt_sh that does not exist gave %v, want NULL", got)
	}
	// No key of the tenant 42 of h_acct remains in its tables, and the keys
	// of the tenant 42 of h_tenant do.
	tables := tablesAfter(t, commits)
	keysIn := func(name, tn string) int {
		spans, err := check.TenantSpans(sqlmodel.DefaultTenantLayout(), tables[name], tn)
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
	for _, name := range []string{workload.KTAcctP, workload.KTAcctC, workload.KTAcctI} {
		if n := keysIn(name, ttAcct); n != 0 {
			t.Errorf("the state has %d keys of the purged tenant %s in %s, want none", n, ttAcct, name)
		}
	}
	// Each row of the tenant 42 of h_tenant has its row ID map entry.
	if n := keysIn(workload.KTHten, ttPlain); n != 4 {
		t.Errorf("the state has %d keys of the tenant %s in %s, want its 2 rows and their 2 row ID map entries", n, ttPlain, workload.KTHten)
	}
}

func TestCheckTransactionsReportsAPurgeThatDeletesATenantOfAnotherType(t *testing.T) {
	ops, commits, _, _ := tenantTypeScript(t)
	purge := commitOf(t, commits, markerTTPurgeAcct)
	for _, tc := range []struct {
		table, tn string
	}{
		{workload.KTHten, ttPlain},
		{workload.KTDoc, ttOrg},
	} {
		t.Run(tc.tn, func(t *testing.T) {
			spans, err := check.TenantSpans(sqlmodel.DefaultTenantLayout(), tablesAfter(t, commits[:purge])[tc.table], tc.tn)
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
			edited[i].Outcome, edited[i].Reason, edited[i].Code, edited[i].Error = history.OK, "", "", ""
			edited[i].Response = &history.Response{Results: []history.StepResult{{}, {}}}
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
	req.Tenant = opt.Some(ttOrg)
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
	res := &history.Response{Results: slices.Clone(edited[i].Response.Results)}
	res.Results[0].Rows = res.Results[0].Rows[1:]
	edited[i].Response = res
	checkReports(t, edited, commits, "TX-4", fmt.Sprintf("the reads of operation %d see no committed state", i))
}

func TestCheckTransactionsReportsAConflictOfAGlobalWrite(t *testing.T) {
	ops, commits, _, _ := tenantTypeScript(t)
	// The Transaction of ForcedGlobalBeforeRead fails with TX_CONFLICT, and
	// commits nothing, after its batch wrote only kt_glob.
	conflicted := func() ([]history.Op, []history.Commit) {
		edited := slices.Clone(ops)
		edited[opTTForced].Outcome, edited[opTTForced].Reason = history.Fail, reasons.TxConflict.Reason()
		return edited, slices.Delete(slices.Clone(commits), commitOf(t, commits, markerTTForced), commitOf(t, commits, markerTTForced)+1)
	}
	t.Run("alone", func(t *testing.T) {
		edited, cs := conflicted()
		checkReports(t, edited, cs, "TX-3", fmt.Sprintf("operation %d, a Transaction with the tenant %s whose client sent a batch without a tenant that wrote only a GLOBAL table", opTTForced, workload.KTForcedTenant))
	})
	t.Run("with a PAUSE in its time", func(t *testing.T) {
		edited, cs := conflicted()
		tx := edited[opTTForced]
		for _, o := range []history.Outcome{history.Fail, history.OK} {
			pause := history.ConsumeRecord{Kind: history.ConsumeControl, Consumer: workload.QueueName, At: tx.Invoked + 1, Control: &history.ControlRecord{Action: workload.ActionPause, Kind: workload.KindQueue, Invoked: tx.Invoked, Outcome: o}}
			c, err := check.CheckRunTransactions(edited, cs, nil, nil, []history.ConsumeRecord{pause}, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			reported := slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return strings.Contains(v.Message, "wrote only a GLOBAL table") })
			if reported != (o == history.Fail) {
				t.Errorf("with a PAUSE of the outcome %s in the time of the Transaction, CheckTransactions reported the conflict %t, want %t", o, reported, o == history.Fail)
			}
		}
	})
	t.Run("with a write of kt_shx in its time", func(t *testing.T) {
		edited, cs := conflicted()
		// The batch that wrote kt_shx runs on another worker while the
		// Transaction runs.
		edited[opTTShared].Worker = 1
		edited[opTTShared].Ended = edited[opTTForced].Invoked + 1
		vs, err := check.CheckTransactions(edited, cs)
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
