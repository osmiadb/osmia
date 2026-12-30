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
		CanSnapshotExpire: nil,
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

// A TX_CONFLICT of a Transaction whose term records no read is a violation
// only when its snapshot cannot have expired.
func TestCheckForcedAllowsAConflictOfAnExpiredSnapshot(t *testing.T) {
	for _, forced := range []string{workload.ForcedOptionalOmitted, workload.ForcedGlobalBeforeRead, workload.ForcedGlobalBetweenRead} {
		for _, expired := range []bool{false, true} {
			ops := []history.Op{
				{ID: 0, Worker: 0, Invoked: 0, Ended: 5, Outcome: history.Fail, Reason: reasons.TxConflict.Reason(), Request: &history.Request{Tenant: opt.Some("ta"), Body: history.TransactionRequest{Forced: opt.Some(forced)}}, Response: &history.Response{Results: []history.StepResult{{Rows: [][]history.Value{{history.StringValue("v")}}}}}},
				{ID: 1, Worker: 0, Invoked: 1, Ended: 2, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Response: &history.Response{Results: []history.StepResult{{MatchedCount: 1}}}},
			}
			c := NewChecker(len(ops))
			var findings checkcore.Findings
			c.CheckForced(Env{
				History:           &checkcore.HistoryIndex{Ops: ops},
				Idempotency:       nil,
				Model:             nil,
				Findings:          &findings,
				Consumes:          nil,
				StaticRefusal:     nil,
				WrittenTable:      func(syntax.Statement) (string, bool) { return "", false },
				RowStatement:      nil,
				DryRunAt:          nil,
				MatchPageResult:   nil,
				ObsReadsShared:    nil,
				MatchTenantShared: nil,
				CompositeSource:   nil,
				CommitResults:     nil,
				TableChanges:      nil,
				CanSnapshotExpire: func(history.Op) bool { return expired },
			})
			vs := findings.Violations()
			switch {
			case expired && len(vs) != 0:
				t.Errorf("%s with an expired snapshot: got %v, want none", forced, vs)
			case !expired && (len(vs) != 1 || vs[0].Invariant != "TX-3"):
				t.Errorf("%s without an expired snapshot: got %v, want one TX-3", forced, vs)
			}
		}
	}
}
