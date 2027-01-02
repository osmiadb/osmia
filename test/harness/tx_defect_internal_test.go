//go:build osmiatest

package harness

import (
	"context"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// The defects of the transactions and of the tenants run on a server. The
// setup of each load creates the tables, and inserts a row at each hot key
// of txLoad.tables that it creates, a row of each tenant at each hot key of
// the tables with a tenant column, and the rows of the tables of the rules.
// The requests after the setup meet the defects that the setup does not
// meet, one after the other. A read and a write across a commit meet in an
// interactive transaction, whose client sends the commit between its first
// statements and the statements that it decides. The last life reads every
// table.

// straddle returns a Transaction that runs read, then the batch between,
// and then the insert of its marker, and commits. The batch commits after
// the read and before the commit of the Transaction, and changes what read
// returns, so that the Transaction conflicts with it.
func straddle(p *workload.Planner, read history.Step, between []history.Step) []workload.TxOp {
	batch := workload.ExecuteTxOp("", p.Marked(between)...)
	mark := p.Marked(nil)
	return []workload.TxOp{workload.BetweenTxOp("", []history.Step{read}, workload.NewBetweenPlain(batch), func([]history.StepResult) ([]history.Step, bool) { return mark, false })}
}

// TestRunFaultsReportsACommitWithoutAConflictCheck runs a Transaction on a
// server with a defect of the commit: the leader checks no conflict on the
// rows that a transaction read. The Transaction reads a hot row, a batch
// changes the row, and the Transaction then commits. Its read differs from
// what its statement gives on the state before its entry, and the history
// check reports TX-3.
func TestRunFaultsReportsACommitWithoutAConflictCheck(t *testing.T) {
	checkDefect(t, "commit_without_conflict_check", ofInvariant("TX-3"), serverScript(func(l workload.TxLoad, p *workload.Planner) []workload.TxOp {
		name := l.Tables[0]
		return straddle(p, workload.PointRead(name, 0), []history.Step{{SQL: "UPDATE " + name + " SET n = n + 1, w = $p1 WHERE k = 0", Params: []history.Value{p.Writer()}}})
	}))
}

// TestRunFaultsReportsAStatementThatRecordsItsFirstTableOnly runs a
// Transaction on a server with a defect of the record of the reads: a
// statement records the reads of the rows of only the first table whose
// rows it reads. The statement of the Transaction reads the rows of
// ncTable whose link names a row of npTable with c = 0, which reads both
// tables. A batch then changes c of a row of npTable, and the Transaction
// commits. Its read differs from what its statement gives on the state
// before its entry, and the history check reports TX-3.
func TestRunFaultsReportsAStatementThatRecordsItsFirstTableOnly(t *testing.T) {
	checkDefect(t, "statement_records_first_table_only", ofInvariant("TX-3"), serverScript(func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
		read := history.Step{SQL: "SELECT c.id, c.w FROM " + workload.NcTable + " AS c WHERE c.p IN (SELECT x.id FROM " + workload.NpTable + " AS x WHERE x.c = 0)"}
		return straddle(p, read, []history.Step{{SQL: "UPDATE " + workload.NcTable + " SET w = $p1 WHERE id = 0", Params: []history.Value{p.Writer()}}})
	}))
}

// TestRunFaultsReportsASnapshotThatMissesTheLastCommit runs a batch and a
// Query of a tenant on a server with a defect of the snapshots: a batch
// that does not run alone, or a query, reads the view of the state of the
// snapshot before it, which can miss the last commit. The batch changes the
// row of the tenant at a hot key, and the Query, which starts after the
// batch committed, reads the view of the snapshot of the batch on the Data
// Shard of the tenant, without its change. The history check reports TX-4.
func TestRunFaultsReportsASnapshotThatMissesTheLastCommit(t *testing.T) {
	checkDefect(t, "snapshot_misses_last_commit", ofInvariant("TX-4"), serverScript(func(l workload.TxLoad, p *workload.Planner) []workload.TxOp {
		tn, name := l.Tenants[0], l.TenantTables[0]
		return []workload.TxOp{
			workload.ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{SQL: "UPDATE " + name + " SET n = n + 1, w = $p1 WHERE k = 0", Params: []history.Value{p.Writer()}}})...),
			workload.QueryStepOp(tn, workload.PointRead(name, 0)),
		}
	}))
}

// TestRunFaultsReportsANullInAColumnThatDoesNotAllowNull runs a batch on a
// server with a defect of the writes of rows: a statement writes NULL into
// a column that does not allow NULL. The batch sets the amount of a hot row
// to NULL, and the server commits it. The state check reports TX-5 for the
// entry and for the row in the state.
func TestRunFaultsReportsANullInAColumnThatDoesNotAllowNull(t *testing.T) {
	checkDefect(t, "null_in_not_null_column", ofInvariant("TX-5"), serverScript(func(l workload.TxLoad, p *workload.Planner) []workload.TxOp {
		name := l.Tables[0]
		return []workload.TxOp{workload.ExecuteTxOp("", p.Marked([]history.Step{{SQL: "UPDATE " + name + " SET n = $p1, w = $p2 WHERE k = 0", Params: []history.Value{history.NullValue(), p.Writer()}}})...)}
	}))
}

// TestRunFaultsReportsAnEntryThatAnUpdateKeeps runs a batch on a server
// with a defect of the entries: an UPDATE that changes the values of the
// columns of an index keeps the entry of the old values of the row. The
// batch changes the indexed column c of a row of npTable, so the state
// check reports TX-5 for an entry that no row gives.
func TestRunFaultsReportsAnEntryThatAnUpdateKeeps(t *testing.T) {
	checkDefect(t, "entry_kept_on_update", ofInvariant("TX-5"), serverScript(func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
		return []workload.TxOp{workload.ExecuteTxOp("", p.Marked([]history.Step{{SQL: "UPDATE " + workload.NpTable + " SET c = 1, w = $p1 WHERE id = 0", Params: []history.Value{p.Writer()}}})...)}
	}))
}

// TestRunFaultsReportsAStatementThatIgnoresItsTenant runs a Query with a
// tenant ID on a server with a defect of the statements: the tables of a
// statement of a transaction with a tenant ID do not get the tenant ID. A
// batch of another tenant of the Data Shard of the first tenant of the load
// (tenantOnShardOf) first inserts a row into a table with a tenant
// column. The Query of the first tenant then reads that row too, and the
// history check reports TN-1.
func TestRunFaultsReportsAStatementThatIgnoresItsTenant(t *testing.T) {
	checkDefect(t, "statement_ignores_tenant", ofInvariant("TN-1"), serverScript(func(l workload.TxLoad, p *workload.Planner) []workload.TxOp {
		name, other := l.TenantTables[0], workload.TenantOnShardOf(sqlmodel.DefaultTenantLayout(), l.Tenants[0], "other-tenant")
		insert := history.Step{SQL: "INSERT INTO " + name + " " + workload.InsertColumns + " VALUES ($p1, $p2, NULL, $p3)", Params: []history.Value{history.Int64Value(workload.UniqueKeys), p.Writer(), history.Int64Value(workload.StartAmount)}}
		return []workload.TxOp{
			workload.ExecuteTxOp(other, p.MarkedIn(other, []history.Step{insert})...),
			workload.QueryStepOp(l.Tenants[0], workload.SelectAll(name)),
		}
	}))
}

// TestRunFaultsReportsAPlanCacheThatCrossesTenants runs Queries of two
// tenants on a server with a defect of the cache of plans: a statement
// whose plan the cache gives runs in the tenant of the request that filled
// the entry. A batch of another tenant of the Data Shard of the first
// tenant of the load (tenantOnShardOf) first inserts a row into a table
// with a tenant column, and a Query of that tenant reads the table, which
// fills the entry of its text. The Query of the first tenant with the same
// text then takes the plan from the cache, reads the rows of the other
// tenant, and the history check reports TN-1.
func TestRunFaultsReportsAPlanCacheThatCrossesTenants(t *testing.T) {
	checkDefect(t, "plan_cache_crosses_tenants", ofInvariant("TN-1"), serverScript(func(l workload.TxLoad, p *workload.Planner) []workload.TxOp {
		name, other := l.TenantTables[0], workload.TenantOnShardOf(sqlmodel.DefaultTenantLayout(), l.Tenants[0], "other-tenant")
		insert := history.Step{SQL: "INSERT INTO " + name + " " + workload.InsertColumns + " VALUES ($p1, $p2, NULL, $p3)", Params: []history.Value{history.Int64Value(workload.UniqueKeys), p.Writer(), history.Int64Value(workload.StartAmount)}}
		return []workload.TxOp{
			workload.ExecuteTxOp(other, p.MarkedIn(other, []history.Step{insert})...),
			workload.QueryStepOp(other, workload.SelectAll(name)),
			workload.QueryStepOp(l.Tenants[0], workload.SelectAll(name)),
		}
	}))
}

// purgeFirstTenant is the script of a PURGE TENANT of the first tenant of
// the load, with its tenant ID, whose rows and events the setup wrote.
func purgeFirstTenant(l workload.TxLoad, p *workload.Planner) []workload.TxOp {
	tn := l.Tenants[0]
	return []workload.TxOp{workload.ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{SQL: "PURGE TENANT FORCE"}})...)}
}

// TestRunFaultsReportsAPurgeThatKeepsRowsOfLaterTables runs a PURGE TENANT
// on a server with a defect: it removes the rows of the tenant only from
// the first table with a tenant column. The setup inserts rows of each
// tenant into the tables with a tenant column, the read of every table in
// the last life returns the rows of the tenant in the later tables, and
// the history check reports TN-2.
func TestRunFaultsReportsAPurgeThatKeepsRowsOfLaterTables(t *testing.T) {
	checkDefect(t, "purge_keeps_later_tables", ofInvariant("TN-2"), serverScript(purgeFirstTenant))
}

// TestRunFaultsReportsARecordOfAKeyThatTheLeaderIgnores runs a batch with
// an idempotency key twice on a server, with a defect of the idempotency
// keys: the leader takes each record of a key for an expired one. The
// second send, after the answer of the first, runs the batch again, which
// fails on its marker, and the history check reports TX-6.
func TestRunFaultsReportsARecordOfAKeyThatTheLeaderIgnores(t *testing.T) {
	checkDefect(t, "idempotency_record_ignored", ofInvariant("TX-6"), serverScript(func(l workload.TxLoad, p *workload.Planner) []workload.TxOp {
		name := l.Tables[0]
		steps := p.Marked([]history.Step{{SQL: "UPDATE " + name + " SET n = n + 1, w = $p1 WHERE k = 0", Params: []history.Value{p.Writer()}}})
		op := workload.ExecuteTxOp("", steps...)
		ex, _ := op.ExecuteTx()
		ex.Idempotency = opt.Some(workload.BatchIdempotency{Key: "key-defect", TTLSeconds: workload.LongTTLSeconds})
		op.Body = ex
		return []workload.TxOp{op, op}
	}))
}

// TestRunFaultsReportsATenantRoutedToWrongShard runs a setup on a server
// with a defect of the routing: the requests of a tenant go to the next
// Data Shard. The setup writes the rows of each tenant, and the check of
// the placement of the rows reports SH-1.
func TestRunFaultsReportsATenantRoutedToWrongShard(t *testing.T) {
	checkDefect(t, "route_tenant_to_wrong_shard", ofInvariant("SH-1"), serverScript(setupOnly))
}

// TestRunFaultsReportsIgnoredMinCatalogVersion runs the changes of the
// definitions on a server with a defect of the routing: a request with
// x-osmia-min-catalog-version does not wait for the sync of that version
// to its shards. The requests of the worker of the changes carry the
// version of the change before them, and the check of the sync of the
// catalog reports SH-3.
func TestRunFaultsReportsIgnoredMinCatalogVersion(t *testing.T) {
	checkDefect(t, "ignore_min_catalog_version", ofInvariant("SH-3"), serverScript(alterWorker))
}

// clockBack returns the run of a defect of the clock on a server: its life
// with the load runs the setup of the load and a batch that inserts values
// of uuidv7() and NOW(), and its second life starts with the clock of the
// operating system, as the server reads it, stopped an hour before the
// start of the run, commits a marker batch on the shard that life 0 wrote,
// and reads every table, with the Query of uuidv7() and NOW().
func clockBack(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	at := clock.Real{}.WallNow().Time().Add(-time.Hour)
	lives := []serverLife{{load: true, small: true}, {small: true, bootClock: clockAt{at: at}}}
	var restartOps []workload.TxOp
	return runServerFault(ctx, root, serverRun{
		seed:    s,
		lives:   lives,
		defects: defects,
		script: func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
			insert := p.IDInsert(rand.New(rand.NewPCG(0, 0)), 0)
			restartOps = []workload.TxOp{workload.ExecuteTxOp("", p.Marked(nil)...)}
			return []workload.TxOp{workload.ExecuteTxOp("", p.Marked([]history.Step{insert})...)}
		},
		restart: func(ctx context.Context, srv scriptServer, life int) error {
			if life != 1 {
				return nil
			}
			return sendAll(ctx, srv.addr, history.EntryGRPC, srv.auth, life, srv.worker, restartOps, srv.rec)
		},
	})
}

// TestRunFaultsReportsALeaderTimeThatGoesBack runs a server whose clock
// goes back an hour between two lives, with a defect of the leader clock:
// the leader time goes back with the clock under it. The leader times of
// the entries of the second life go back, and the harness reports TX-7.
func TestRunFaultsReportsALeaderTimeThatGoesBack(t *testing.T) {
	checkDefect(t, "leader_time_goes_back", ofInvariant("TX-7"), clockBack)
}

// TestRunFaultsReportsAfterStampSkipsHLCAdvance runs the sequential 2-shard
// after_stamp workload with after_stamp_skips_hlc_advance enabled. Shard B
// commits at minCommitTime instead of strictly advancing past Shard A's
// stamp, and clockcheck reports TX-7. Each case keeps the after_stamp of the
// requests of one method only, so that its violation comes from that path.
func TestRunFaultsReportsAfterStampSkipsHLCAdvance(t *testing.T) {
	for _, method := range []string{history.MethodExecuteTx, history.MethodTransaction} {
		t.Run(method, func(t *testing.T) {
			checkDefect(t, testport.AfterStampSkipsHlcAdvance, ofViolation("TX-7", "which is not after after_stamp"), serverScript(func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
				ops := workload.AfterStampPlan(p)
				for i := range ops {
					if ops[i].Method() != method {
						ops[i].AfterLastStamp = false
					}
				}
				return ops
			}))
		})
	}
}

// TestRunFaultsReportsAUUIDv7ThatGoesBack runs a server whose clock goes
// back an hour between two lives, with a defect of uuidv7(): a UUID takes
// the millisecond of the clock under the leader, with a random counter. The
// Query of uuidv7() of the second life gets a UUID less than that of the
// values of the batch of the first life, and the history check reports
// that the values of uuidv7() do not grow in the order of their generation.
func TestRunFaultsReportsAUUIDv7ThatGoesBack(t *testing.T) {
	checkDefect(t, "uuidv7_goes_back", violationKind{name: "the order of uuidv7()", is: func(v history.Violation) bool {
		return v.Check == history.CheckNameHistory && strings.Contains(v.Message, "the values of uuidv7() grow in the order of their generation")
	}}, clockBack)
}

// TestRunFaultsReportsEventsWithoutTableChangesOnAServer runs the setup of
// the load on a server with a defect of the State Machine: it writes the
// events of an entry with an event, and drops the table changes of the
// entry. Each batch of the setup that writes rows emits events in the same
// entry, so the State Machine of the server drops its rows. The last life
// reads the state that the server kept at its stop, and the model check of
// each shard reports TX-2.
func TestRunFaultsReportsEventsWithoutTableChangesOnAServer(t *testing.T) {
	checkDefect(t, "events_without_table_changes", ofInvariant("TX-2"), serverScript(setupOnly))
}

func makeErrorWithInfo(t *testing.T, code connect.Code, reason string, md map[string]string) *connect.Error {
	t.Helper()
	ce := connect.NewError(code, "test error")
	det, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: reason, Metadata: md})
	if err != nil {
		t.Fatalf("NewErrorDetail: %v", err)
	}
	return ce.WithDetail(det)
}

func TestErrorInfoMetadataDecodingRejectsMalformedAndPreservesZero(t *testing.T) {
	t.Parallel()
	ce := makeErrorWithInfo(t, connect.CodeFailedPrecondition, reasons.AssertionFailed.Reason(), map[string]string{
		reasons.MetadataMatchedCount.Name(): "0",
		reasons.MetadataChangedCount.Name(): "0",
		reasons.MetadataStepIndex.Name():    "0",
		reasons.MetadataObjectType.Name():   "",
		reasons.MetadataObjectName.Name():   "",
	})
	info, err := errorInfoOf(ce)
	if err != nil {
		t.Fatalf("errorInfoOf valid zeros: %v", err)
	}
	if info.matchedCount != opt.Some[uint64](0) || info.changedCount != opt.Some[uint64](0) || info.stepIndex != opt.Some[uint32](0) {
		t.Errorf("got %+v, want all Some(0)", info)
	}
	if info.objectType != opt.Some("") || info.objectName != opt.Some("") {
		t.Errorf("got %+v, want objectType and objectName Some(\"\")", info)
	}

	obj := makeErrorWithInfo(t, connect.CodeFailedPrecondition, reasons.ReceiptInvalid.Reason(), map[string]string{
		reasons.MetadataObjectType.Name(): "STREAM",
		reasons.MetadataObjectName.Name(): "public.ev_scap",
	})
	infoObj, err := errorInfoOf(obj)
	if err != nil {
		t.Fatalf("errorInfoOf object metadata: %v", err)
	}
	if infoObj.objectType != opt.Some("STREAM") || infoObj.objectName != opt.Some("public.ev_scap") {
		t.Errorf("got %+v, want objectType Some(\"STREAM\") and objectName Some(\"public.ev_scap\")", infoObj)
	}

	absent := makeErrorWithInfo(t, connect.CodeFailedPrecondition, reasons.AssertionFailed.Reason(), map[string]string{})
	infoAbsent, err := errorInfoOf(absent)
	if err != nil {
		t.Fatalf("errorInfoOf absent: %v", err)
	}
	if infoAbsent.matchedCount.IsSome() || infoAbsent.changedCount.IsSome() || infoAbsent.stepIndex.IsSome() || infoAbsent.objectType.IsSome() || infoAbsent.objectName.IsSome() {
		t.Errorf("got %+v, want all None", infoAbsent)
	}

	for name, md := range map[string]map[string]string{
		"empty matched":     {reasons.MetadataMatchedCount.Name(): ""},
		"negative matched":  {reasons.MetadataMatchedCount.Name(): "-1"},
		"leading zero":      {reasons.MetadataChangedCount.Name(): "01"},
		"plus sign":         {reasons.MetadataStepIndex.Name(): "+0"},
		"non numeric":       {reasons.MetadataMatchedCount.Name(): "abc"},
		"stepIndex u32 ovf": {reasons.MetadataStepIndex.Name(): "4294967296"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			bad := makeErrorWithInfo(t, connect.CodeFailedPrecondition, reasons.AssertionFailed.Reason(), md)
			if _, err := errorInfoOf(bad); err == nil {
				t.Errorf("errorInfoOf(%v) succeeded, want error", md)
			}
		})
	}
	dup := makeErrorWithInfo(t, connect.CodeFailedPrecondition, reasons.AssertionFailed.Reason(), map[string]string{})
	det2, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: reasons.InvalidState.Reason()})
	if err != nil {
		t.Fatal(err)
	}
	dup = dup.WithDetail(det2)
	if _, err := errorInfoOf(dup); err == nil {
		t.Errorf("errorInfoOf accepted duplicate ErrorInfo details")
	}
}

func TestRequestEndAdmitsStepRefusalAndPreservesMetadata(t *testing.T) {
	t.Parallel()
	ce := makeErrorWithInfo(t, connect.CodeFailedPrecondition, reasons.InvalidState.Reason(), map[string]string{
		reasons.MetadataStepIndex.Name(): "1",
	})
	// Local connect.Error is treated as Unknown by requestEnd (only remote errors carry server ErrorInfo).
	stepRefReq := &history.Request{Body: history.ExecuteTxRequest{Probe: opt.Some(history.StepRefusalExecuteTxProbe())}}
	end, err := requestEnd(nil, ce, false, stepRefReq, false)
	if err != nil {
		t.Fatalf("requestEnd local error: %v", err)
	}
	if end.Outcome != history.Unknown {
		t.Errorf("requestEnd local = %+v, want Unknown", end)
	}
	// Remote error decoding and admission is exercised directly via TestStepParamsDynamicAssertNoOpAndErrorInfoMetadata.
	if !isStepRefusalReason(reasons.InvalidState.Reason()) ||
		!isStepRefusalReason(reasons.InvalidRequest.Reason()) ||
		!isStepRefusalReason(reasons.TypeMismatch.Reason()) ||
		!isStepRefusalReason(reasons.InvalidValue.Reason()) ||
		!isStepRefusalReason(reasons.AssertionFailed.Reason()) ||
		isStepRefusalReason(reasons.Internal.Reason()) {
		t.Errorf("isStepRefusalReason classification mismatch")
	}
}

func TestProtoStepStepParamsAndAssertValidation(t *testing.T) {
	t.Parallel()
	om := history.OmittedValue()
	valid, err := protoStep(history.Step{
		SQL:    "UPDATE t SET w = $p1 WHERE k = $p2 AND has($p3, w)",
		Params: []history.Value{history.StringValue("x"), om, om},
		StepParams: map[string]history.StepRef{
			"p2": history.SingleColumnRef(0, "k"),
			"p3": history.RowSetColumnsRef(1, "w", "k"),
		},
		Assert: opt.Some(history.Assert{
			Matched: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.CountTarget{N: 0}}),
			Changed: opt.Some(history.CountBound{Op: history.AssertMax, Target: history.ParamLenTarget{Name: "p3"}}),
		}),
	})
	if err != nil {
		t.Fatalf("protoStep valid step: %v", err)
	}
	if valid.GetStepParams()["p2"].GetColumn() != "k" {
		t.Errorf("p2 projection = %v, want column k", valid.GetStepParams()["p2"])
	}
	if got := valid.GetStepParams()["p3"].GetColumns().GetNames(); len(got) != 2 || got[0] != "w" || got[1] != "k" {
		t.Errorf("p3 projection = %v, want [w k]", got)
	}
	if valid.GetAssert().GetMatched().GetCount() != 0 || valid.GetAssert().GetMatched().GetOp() != osmiav1.BoundOp_BOUND_OP_EQ {
		t.Errorf("matched assert = %v, want eq 0", valid.GetAssert().GetMatched())
	}
	if valid.GetAssert().GetChanged().GetParamLen() != "p3" || valid.GetAssert().GetChanged().GetOp() != osmiav1.BoundOp_BOUND_OP_MAX {
		t.Errorf("changed assert = %v, want max param_len(p3)", valid.GetAssert().GetChanged())
	}
	paramStep, err := protoStep(history.Step{
		SQL:    "UPDATE t SET w = $p1 WHERE k = $p2",
		Params: []history.Value{history.StringValue("x"), history.Int64Value(1)},
		Assert: opt.Some(history.Assert{
			Matched: opt.Some(history.CountBound{Op: history.AssertMin, Target: history.ParamTarget{Name: "p2"}}),
		}),
	})
	if err != nil {
		t.Fatalf("protoStep ParamTarget: %v", err)
	}
	if paramStep.GetAssert().GetMatched().GetParam() != "p2" || paramStep.GetAssert().GetMatched().GetOp() != osmiav1.BoundOp_BOUND_OP_MIN {
		t.Errorf("matched param assert = %v, want min param(p2)", paramStep.GetAssert().GetMatched())
	}
	for name, st := range map[string]history.Step{
		"empty param name":    {SQL: "SELECT 1", StepParams: map[string]history.StepRef{"": history.SingleColumnRef(0, "k")}},
		"nil projection":      {SQL: "SELECT 1", StepParams: map[string]history.StepRef{"p1": {Step: 0}}},
		"empty single column": {SQL: "SELECT 1", StepParams: map[string]history.StepRef{"p1": history.SingleColumnRef(0, "")}},
		"empty columns":       {SQL: "SELECT 1", StepParams: map[string]history.StepRef{"p1": {Step: 0, Projection: history.RowSetColumns{}}}},
		"empty name in cols":  {SQL: "SELECT 1", StepParams: map[string]history.StepRef{"p1": history.RowSetColumnsRef(0, "k", "")}},
		"duplicate col name":  {SQL: "SELECT 1", StepParams: map[string]history.StepRef{"p1": history.RowSetColumnsRef(0, "k", "k")}},
		"invalid bound op":    {SQL: "SELECT 1", Assert: opt.Some(history.Assert{Matched: opt.Some(history.CountBound{Op: "bogus", Target: history.CountTarget{N: 1}})})},
		"nil bound target":    {SQL: "SELECT 1", Assert: opt.Some(history.Assert{Matched: opt.Some(history.CountBound{Op: history.AssertEq})})},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if _, err := protoStep(st); err == nil {
				t.Errorf("protoStep(%s) succeeded, want error", name)
			}
		})
	}
}
