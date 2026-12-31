package harness

import (
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestPickSQLCLIPageTargetInvalidatesMarkerAfterPromoteInsert(t *testing.T) {
	plan := workload.NewTxLoad(31, sqlmodel.DefaultTenantLayout())
	markerResult := func(ids ...int64) history.StepResult {
		rows := make([][]history.Value, len(ids))
		for i, id := range ids {
			rows[i] = []history.Value{history.Int64Value(id)}
		}
		return history.StepResult{
			Columns: []history.Column{{Name: "id"}},
			Rows:    rows,
		}
	}
	mkQuery := func(op int, sql string, res history.StepResult) []history.Event {
		return []history.Event{
			{Index: op * 2, Op: op, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{Life: 1, Body: history.QueryRequest{Step: history.Step{SQL: sql}}}}},
			{Index: op*2 + 1, Op: op, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.OK, Response: opt.Some(history.Response{Results: []history.StepResult{res}})}},
		}
	}
	mkInsertMarker := func(op int, outcome history.Outcome, finish string) []history.Event {
		return []history.Event{
			{Index: op * 2, Op: op, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{Life: 1, Body: history.ExecuteTxRequest{Steps: []history.Step{workload.MarkerStep(99)}}}}},
			{Index: op*2 + 1, Op: op, Worker: 0, Kind: history.EndRequestEvent{Outcome: outcome, Finish: opt.Some(finish)}},
		}
	}

	var stale []history.Event
	stale = append(stale, mkQuery(0, workload.SelectAll(workload.MarkerTable).SQL, markerResult(1, 2, 3))...)
	stale = append(stale, mkInsertMarker(1, history.OK, history.FinishCommit)...)
	if got, ok := pickSQLCLIPageTarget(31, plan, stale, 1); ok {
		t.Fatalf("pickSQLCLIPageTarget with marker insert after read = (%+v, true), want (_, false)", got)
	}

	var reread []history.Event
	reread = append(reread, stale...)
	reread = append(reread, mkQuery(2, workload.SelectAll(workload.MarkerTable).SQL, markerResult(1, 2, 3, 99))...)
	got, ok := pickSQLCLIPageTarget(31, plan, reread, 1)
	if !ok {
		t.Fatal("pickSQLCLIPageTarget after marker re-read returned ok=false, want true")
	}
	if got.table != workload.MarkerTable || len(got.wantRows) != 4 {
		t.Fatalf("pickSQLCLIPageTarget after marker re-read = (table=%q, rows=%d), want (%q, 4)", got.table, len(got.wantRows), workload.MarkerTable)
	}
}
