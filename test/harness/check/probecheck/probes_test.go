package probecheck

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestChecksTolerateCrashTruncatedOps(t *testing.T) {
	// Missing EndRequestEvent produces Ended == -1, Cut == true, Unknown outcome, and nil Response.
	events := []history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{Tenant: opt.Some("ta"), Body: history.TransactionRequest{Forced: opt.Some(workload.ForcedGlobalBeforeRead)}}}},
		{Index: 1, Op: 0, Worker: 0, Kind: history.StepEvent{Step: history.Step{SQL: "SELECT 1", Assert: history.MatchedBound(history.AssertEq, 1)}}},
		{Index: 2, Op: 1, Worker: 1, Kind: history.InvokeRequestEvent{Request: history.Request{Body: history.ExecuteTxRequest{ReadOnly: true, Steps: []history.Step{{SQL: "UPDATE t SET n = 1"}}}}}},
	}
	ops, err := history.Ops(events)
	if err != nil {
		t.Fatalf("Ops: %v", err)
	}
	if ops[0].Ended >= 0 || ops[0].Response != nil {
		t.Fatalf("expected truncated op 0, got %+v", ops[0])
	}
	// Also test a completed forced conflict overlapping a truncated op with Ended == -1.
	ops = append(ops,
		history.Op{ID: 2, Worker: 2, Invoked: 5, Ended: 8, Outcome: history.Fail, Reason: reasons.TxConflict.Reason(), Request: &history.Request{Tenant: opt.Some("ta"), Body: history.TransactionRequest{Forced: opt.Some(workload.ForcedGlobalBeforeRead)}}},
		history.Op{ID: 3, Worker: 2, Invoked: 6, Ended: 7, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
	)
	c := NewChecker(len(ops))
	var findings checkcore.Findings
	env := Env{
		History:           &checkcore.HistoryIndex{Ops: ops, Statements: c.Statements()},
		Idempotency:       &checkcore.IdempotencyIndex{},
		Model:             nil,
		Findings:          &findings,
		Consumes:          nil,
		StaticRefusal:     func(*history.Request, []syntax.Statement) (string, string) { return "", "" },
		WrittenTable:      func(syntax.Statement) (string, bool) { return "", false },
		RowStatement:      func(syntax.Statement) ([]string, bool) { return nil, false },
		DryRunAt:          nil,
		MatchPageResult:   nil,
		ObsReadsShared:    nil,
		MatchTenantShared: nil,
		CompositeSource:   nil,
		CommitResults:     nil,
		TableChanges:      nil,
	}
	c.CheckForced(env)
	if !c.sharedConflictCause(env, 2) {
		t.Fatalf("expected truncated overlapping op 0 to count as potential conflict cause when Ended < 0")
	}
	CheckReadOnly(ops, &findings)
	c.CheckAsserts(ops, &findings)
	c.CheckStepResults(ops, &findings)
	c.CheckOrders(ops, &findings)
	if len(findings.Violations()) != 0 {
		t.Fatalf("truncated ops produced false violations: %v", findings.Violations())
	}
}
