package check_test

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

// invoke returns the start of op by worker, with the entry e.
func invoke(t *testing.T, index, op, worker int, e logentry.Entry) history.Event {
	t.Helper()
	var mutations []history.EffectRecord
	for _, eff := range e.Mutations {
		switch eff := eff.(type) {
		case logentry.TablePut:
			mutations = append(mutations, history.EffectRecord{Put: &history.PutRecord{Key: string(eff.Key), Value: string(eff.Value)}})
		case logentry.TableDelete:
			mutations = append(mutations, history.EffectRecord{Delete: &history.DeleteRecord{Key: string(eff.Key)}})
		case logentry.StreamAppend:
			a := &history.AppendRecord{Stream: eff.Stream, Position: uint64(eff.Position)}
			for _, ev := range eff.Events {
				a.Events = append(a.Events, string(ev))
			}
			mutations = append(mutations, history.EffectRecord{Append: a})
		default:
			t.Fatalf("mutation of the type %T", eff)
		}
	}
	return history.Event{Index: index, Op: op, Worker: worker, Kind: history.InvokeEntryEvent{Entry: history.EntryRecord{LeaderTime: e.LeaderTime, Effects: mutations}}}
}

func end(index, op, worker int, o history.Outcome, lsn logentry.LSN, err string) history.Event {
	var lsnOpt opt.Val[logentry.LSN]
	if lsn != 0 {
		lsnOpt = opt.Some(lsn)
	}
	var errOpt opt.Val[string]
	if err != "" {
		errOpt = opt.Some(err)
	}
	return history.Event{Index: index, Op: op, Worker: worker, Kind: history.EndEntryEvent{Outcome: o, LSN: lsnOpt, Error: errOpt}}
}

// sampleHistory has two workers whose operations overlap, and an operation
// of each outcome. Operation 3 has no end.
func sampleHistory(t *testing.T) []history.Event {
	return []history.Event{
		invoke(t, 0, 0, 0, entryA),
		invoke(t, 1, 1, 1, entryB),
		end(2, 1, 1, history.Fail, 0, "append an entry: context canceled"),
		end(3, 0, 0, history.OK, 1, ""),
		invoke(t, 4, 2, 1, entryC),
		end(5, 2, 1, history.Unknown, 2, "the worker did not wait for the commit"),
		invoke(t, 6, 3, 0, entryD),
	}
}

func TestOpsPairsTheStartAndTheEndOfEachOperation(t *testing.T) {
	ops, err := history.Ops(sampleHistory(t))
	if err != nil {
		t.Fatalf("Ops: %v", err)
	}
	want := []history.Op{
		{ID: 0, Worker: 0, Entry: entryA, Outcome: history.OK, LSN: 1},
		{ID: 1, Worker: 1, Entry: entryB, Outcome: history.Fail, Error: "append an entry: context canceled"},
		{ID: 2, Worker: 1, Entry: entryC, Outcome: history.Unknown, LSN: 2, Error: "the worker did not wait for the commit"},
		{ID: 3, Worker: 0, Entry: entryD, Outcome: history.Unknown, Error: "the history has no end of the operation"},
	}
	if len(ops) != len(want) {
		t.Fatalf("Ops returned %d operations, want %d: %+v", len(ops), len(want), ops)
	}
	for i := range want {
		got := ops[i]
		if got.ID != want[i].ID || got.Worker != want[i].Worker || got.Outcome != want[i].Outcome || got.LSN != want[i].LSN || got.Error != want[i].Error {
			t.Errorf("operation %d is %+v, want %+v", i, got, want[i])
		}
		if !bytes.Equal(encode(t, got.Entry), encode(t, want[i].Entry)) {
			t.Errorf("operation %d has the entry %+v, want %+v", i, got.Entry, want[i].Entry)
		}
	}
}

func TestOpsRefusesAHistoryThatTheHarnessDoesNotRecord(t *testing.T) {
	h := sampleHistory(t)
	for _, tc := range []struct {
		name    string
		history []history.Event
	}{
		{"an index out of order", []history.Event{invoke(t, 1, 0, 0, entryA)}},
		{"an operation that starts out of order", []history.Event{invoke(t, 0, 1, 0, entryA)}},
		{"a start without an entry", []history.Event{{Index: 0, Op: 0}}},
		{"an end without a start", []history.Event{end(0, 0, 0, history.OK, 1, "")}},
		{"an operation that ends twice", append(h[:4:4], end(4, 0, 0, history.OK, 1, ""))},
		{"an end by another worker", []history.Event{invoke(t, 0, 0, 0, entryA), end(1, 0, 1, history.OK, 1, "")}},
		{"an unknown type", []history.Event{invoke(t, 0, 0, 0, entryA), {Index: 1, Op: 0, Kind: history.EndEntryEvent{Outcome: "done"}}}},
		{"a mutation with two members", []history.Event{{Index: 0, Op: 0, Kind: history.InvokeEntryEvent{Entry: history.EntryRecord{
			LeaderTime: at(0),
			Effects:    []history.EffectRecord{{Put: &history.PutRecord{Key: "k"}, Delete: &history.DeleteRecord{Key: "k"}}},
		}}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := history.Ops(tc.history); err == nil {
				t.Error("Ops returned no error")
			}
		})
	}
}

// transactionHistory has a Transaction of worker 0 that sends two
// statements and commits, while a batch of worker 1 runs.
func transactionHistory() []history.Event {
	read := history.Step{SQL: "SELECT * FROM t0 WHERE k >= $p1 AND k < $p2", Params: []history.Value{history.Int64Value(1), history.Int64Value(2)}}
	insert := history.Step{SQL: "INSERT INTO marker (id) VALUES ($p1)", Params: []history.Value{history.Int64Value(7)}}
	result := history.StepResult{Columns: []history.Column{{Name: "k", Type: "INT64"}}, Rows: [][]history.Value{{history.Int64Value(1)}}}
	return []history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tenant: opt.Some("a"), Body: history.TransactionRequest{}}}},
		{Index: 1, Op: 0, Worker: 0, Kind: history.StepEvent{Step: read}},
		{Index: 2, Op: 1, Worker: 1, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Body: history.ExecuteTxRequest{Steps: []history.Step{read}}}}},
		{Index: 3, Op: 0, Worker: 0, Kind: history.StepEvent{Step: insert}},
		{Index: 4, Op: 0, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.OK, Response: opt.Some(history.Response{Results: []history.StepResult{result, {ChangedCount: 1}}}), Finish: opt.Some(history.FinishCommit)}},
		{Index: 5, Op: 1, Worker: 1, Kind: history.EndRequestEvent{Outcome: history.Fail, Reason: opt.Some("TX_CONFLICT")}},
	}
}

// Ops gives a Transaction the statements of its events, in their order, and
// leaves the start of the history as it is.
func TestOpsPutsTheStatementsOfATransactionInItsRequest(t *testing.T) {
	h := transactionHistory()
	ops, err := history.Ops(h)
	if err != nil {
		t.Fatalf("Ops: %v", err)
	}
	tx := ops[0]
	var step1, step3 history.Step
	h[1].Match(history.EventKindCases[struct{}]{
		InvokeEntry:   func(history.InvokeEntryEvent) struct{} { return struct{}{} },
		InvokeRequest: func(history.InvokeRequestEvent) struct{} { return struct{}{} },
		Step:          func(k history.StepEvent) struct{} { step1 = k.Step; return struct{}{} },
		EndEntry:      func(history.EndEntryEvent) struct{} { return struct{}{} },
		EndRequest:    func(history.EndRequestEvent) struct{} { return struct{}{} },
	})
	h[3].Match(history.EventKindCases[struct{}]{
		InvokeEntry:   func(history.InvokeEntryEvent) struct{} { return struct{}{} },
		InvokeRequest: func(history.InvokeRequestEvent) struct{} { return struct{}{} },
		Step:          func(k history.StepEvent) struct{} { step3 = k.Step; return struct{}{} },
		EndEntry:      func(history.EndEntryEvent) struct{} { return struct{}{} },
		EndRequest:    func(history.EndRequestEvent) struct{} { return struct{}{} },
	})
	want := []history.Step{step1, step3}
	if !reflect.DeepEqual(tx.Request.Steps(), want) || tx.Request.Tenant != opt.Some("a") {
		t.Errorf("the Transaction has the request %+v, want the tenant a and the statements %+v", tx.Request, want)
	}
	if tx.Outcome != history.OK || tx.Finish != history.FinishCommit || tx.Cut || len(tx.Response.Results) != 2 {
		t.Errorf("the Transaction ended as %+v, want OK after CommitTx with 2 results", tx)
	}
	var startReq history.Request
	h[0].Match(history.EventKindCases[struct{}]{
		InvokeEntry:   func(history.InvokeEntryEvent) struct{} { return struct{}{} },
		InvokeRequest: func(k history.InvokeRequestEvent) struct{} { startReq = k.Request; return struct{}{} },
		Step:          func(history.StepEvent) struct{} { return struct{}{} },
		EndEntry:      func(history.EndEntryEvent) struct{} { return struct{}{} },
		EndRequest:    func(history.EndRequestEvent) struct{} { return struct{}{} },
	})
	if len(startReq.Steps()) != 0 {
		t.Errorf("Ops changed the start of the Transaction in the history to %+v", startReq)
	}
	if ops[1].Outcome != history.Fail || len(ops[1].Request.Steps()) != 1 {
		t.Errorf("the batch is %+v, want a failure with its one statement", ops[1])
	}
}

func TestOpsRefusesAStatementOutsideATransaction(t *testing.T) {
	h := transactionHistory()
	var step history.Step
	h[1].Match(history.EventKindCases[struct{}]{
		InvokeEntry:   func(history.InvokeEntryEvent) struct{} { return struct{}{} },
		InvokeRequest: func(history.InvokeRequestEvent) struct{} { return struct{}{} },
		Step:          func(k history.StepEvent) struct{} { step = k.Step; return struct{}{} },
		EndEntry:      func(history.EndEntryEvent) struct{} { return struct{}{} },
		EndRequest:    func(history.EndRequestEvent) struct{} { return struct{}{} },
	})
	for _, tc := range []struct {
		name    string
		history []history.Event
	}{
		{"a statement of a batch", append(h[:3:3], history.Event{Index: 3, Op: 1, Worker: 1, Kind: history.StepEvent{Step: step}})},
		{"a statement after the end", append(h[:5:5], history.Event{Index: 5, Op: 0, Worker: 0, Kind: history.StepEvent{Step: step}})},
		{"a statement before the start", []history.Event{{Index: 0, Op: 0, Kind: history.StepEvent{Step: step}}}},
		{"a statement of another worker", append(h[:1:1], history.Event{Index: 1, Op: 0, Worker: 1, Kind: history.StepEvent{Step: step}})},
		{"an event of a statement without one", append(h[:1:1], history.Event{Index: 1, Op: 0, Worker: 0})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := history.Ops(tc.history); err == nil {
				t.Error("Ops returned no error")
			}
		})
	}
}

func TestHistoryKeepsEveryEventInItsFile(t *testing.T) {
	h := append(sampleHistory(t), transactionHistory()...)
	for i := range h {
		h[i].Index = i
	}
	var buf bytes.Buffer
	if err := history.WriteHistory(&buf, h); err != nil {
		t.Fatalf("WriteHistory: %v", err)
	}
	if n := bytes.Count(buf.Bytes(), []byte("\n")); n != len(h) {
		t.Errorf("WriteHistory wrote %d lines for %d events", n, len(h))
	}
	got, err := history.ReadHistory(&buf)
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if !reflect.DeepEqual(got, h) {
		t.Errorf("ReadHistory returned\n%+v\nwant\n%+v", got, h)
	}
	if _, err := history.ReadHistory(bytes.NewReader([]byte("{\"index\":0,\"color\":\"red\"}\n"))); err == nil {
		t.Error("ReadHistory returned no error for an event with an unknown member")
	}
}

func TestCountScenes(t *testing.T) {
	r := goodRecord(t)
	got := check.CountScenes(sampleHistory(t), r.commits)
	want := check.Scenes{
		// Operation 1 starts while operation 0 of the other worker runs.
		check.SceneOverlap: 1,
		// Operation 2 ends with an unknown outcome, and operation 3 has no
		// end.
		check.SceneUnknown: 2,
		check.SceneFail:    1,
		// The entries A, C, and E have a table change and an event.
		check.SceneTableAndStream: 3,
		// A, C, and E have the leader times 0, 1, and 3 ms.
		check.SceneSameLeaderTime: 0,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("CountScenes returned %v, want %v", got, want)
	}
	r2 := newRecord(t)
	r2.commit(t, entryB)
	r2.commit(t, logentry.Entry{LeaderTime: entryB.LeaderTime, Mutations: []logentry.Mutation{put("k9", "x")}})
	if n := check.CountScenes(nil, r2.commits)[check.SceneSameLeaderTime]; n != 1 {
		t.Errorf("CountScenes counted %d entries with the leader time of the entry before, want 1", n)
	}
	if missing := got.Missing(check.SceneNames); !reflect.DeepEqual(missing, []string{check.SceneSameLeaderTime}) {
		t.Errorf("Missing returned %v, want [%s]", missing, check.SceneSameLeaderTime)
	}
}

// The statements of a Transaction do not end it: the batch of the other
// worker starts while the Transaction runs.
func TestCountScenesSkipsTheStatementsOfATransaction(t *testing.T) {
	got := check.CountScenes(transactionHistory(), nil)
	if got[check.SceneOverlap] != 1 || got[check.SceneFail] != 1 || got[check.SceneUnknown] != 0 {
		t.Errorf("CountScenes returned %v, want 1 overlap, 1 failure, and no unknown outcome", got)
	}
}

func TestCountScenesCountsARangeDeleteAsATableChange(t *testing.T) {
	r := newRecord(t)
	r.commit(t, logentry.Entry{LeaderTime: at(0), Mutations: []logentry.Mutation{
		emit(1, 0, "a.e0"),
		logentry.TableDeleteRange{Lower: []byte("k1"), Upper: []byte("k2")},
	}})
	if n := check.CountScenes(nil, r.commits)[check.SceneTableAndStream]; n != 1 {
		t.Errorf("CountScenes counted %d entries with a table change and an event, want 1", n)
	}
}
