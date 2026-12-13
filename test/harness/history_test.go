package harness_test

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/test/harness"
)

// invoke returns the start of op by worker, with the entry e.
func invoke(t *testing.T, index, op, worker int, e logentry.Entry) harness.Event {
	t.Helper()
	var mutations []harness.EffectRecord
	for _, eff := range e.Mutations {
		switch eff := eff.(type) {
		case logentry.TablePut:
			mutations = append(mutations, harness.EffectRecord{Put: &harness.PutRecord{Key: string(eff.Key), Value: string(eff.Value)}})
		case logentry.TableDelete:
			mutations = append(mutations, harness.EffectRecord{Delete: &harness.DeleteRecord{Key: string(eff.Key)}})
		case logentry.StreamAppend:
			a := &harness.AppendRecord{Stream: eff.Stream, Position: eff.Position}
			for _, ev := range eff.Events {
				a.Events = append(a.Events, string(ev))
			}
			mutations = append(mutations, harness.EffectRecord{Append: a})
		default:
			t.Fatalf("mutation of the type %T", eff)
		}
	}
	return harness.Event{Index: index, Op: op, Worker: worker, Type: "invoke", Entry: &harness.EntryRecord{LeaderTime: e.LeaderTime, Effects: mutations}}
}

func end(index, op, worker int, o harness.Outcome, lsn logentry.LSN, err string) harness.Event {
	return harness.Event{Index: index, Op: op, Worker: worker, Type: string(o), LSN: lsn, Error: err}
}

// sampleHistory has two workers whose operations overlap, and an operation
// of each outcome. Operation 3 has no end.
func sampleHistory(t *testing.T) []harness.Event {
	return []harness.Event{
		invoke(t, 0, 0, 0, entryA),
		invoke(t, 1, 1, 1, entryB),
		end(2, 1, 1, harness.Fail, 0, "append an entry: context canceled"),
		end(3, 0, 0, harness.OK, 1, ""),
		invoke(t, 4, 2, 1, entryC),
		end(5, 2, 1, harness.Unknown, 2, "the worker did not wait for the commit"),
		invoke(t, 6, 3, 0, entryD),
	}
}

func TestOpsPairsTheStartAndTheEndOfEachOperation(t *testing.T) {
	ops, err := harness.Ops(sampleHistory(t))
	if err != nil {
		t.Fatalf("Ops: %v", err)
	}
	want := []harness.Op{
		{ID: 0, Worker: 0, Entry: entryA, Outcome: harness.OK, LSN: 1},
		{ID: 1, Worker: 1, Entry: entryB, Outcome: harness.Fail, Error: "append an entry: context canceled"},
		{ID: 2, Worker: 1, Entry: entryC, Outcome: harness.Unknown, LSN: 2, Error: "the worker did not wait for the commit"},
		{ID: 3, Worker: 0, Entry: entryD, Outcome: harness.Unknown, Error: "the history has no end of the operation"},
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
		history []harness.Event
	}{
		{"an index out of order", []harness.Event{invoke(t, 1, 0, 0, entryA)}},
		{"an operation that starts out of order", []harness.Event{invoke(t, 0, 1, 0, entryA)}},
		{"a start without an entry", []harness.Event{{Index: 0, Op: 0, Type: "invoke"}}},
		{"an end without a start", []harness.Event{end(0, 0, 0, harness.OK, 1, "")}},
		{"an operation that ends twice", append(h[:4:4], end(4, 0, 0, harness.OK, 1, ""))},
		{"an end by another worker", []harness.Event{invoke(t, 0, 0, 0, entryA), end(1, 0, 1, harness.OK, 1, "")}},
		{"an unknown type", []harness.Event{invoke(t, 0, 0, 0, entryA), {Index: 1, Op: 0, Type: "done"}}},
		{"a mutation with two members", []harness.Event{{Index: 0, Op: 0, Type: "invoke", Entry: &harness.EntryRecord{
			LeaderTime: at(0),
			Effects:    []harness.EffectRecord{{Put: &harness.PutRecord{Key: "k"}, Delete: &harness.DeleteRecord{Key: "k"}}},
		}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := harness.Ops(tc.history); err == nil {
				t.Error("Ops returned no error")
			}
		})
	}
}

// transactionHistory has a Transaction of worker 0 that sends two
// statements and commits, while a batch of worker 1 runs.
func transactionHistory() []harness.Event {
	read := harness.Step{SQL: "SELECT * FROM t0 WHERE k >= $p1 AND k < $p2", Params: []harness.Value{harness.Int64Value(1), harness.Int64Value(2)}}
	insert := harness.Step{SQL: "INSERT INTO marker (id) VALUES ($p1)", Params: []harness.Value{harness.Int64Value(7)}}
	result := harness.StepResult{Columns: []harness.Column{{Name: "k", Type: "INT64"}}, Rows: [][]harness.Value{{harness.Int64Value(1)}}}
	return []harness.Event{
		{Index: 0, Op: 0, Worker: 0, Type: "invoke", Request: &harness.Request{Method: harness.MethodTransaction, EntryPoint: harness.EntryGRPC, Tenant: "a"}},
		{Index: 1, Op: 0, Worker: 0, Type: "step", Step: &read},
		{Index: 2, Op: 1, Worker: 1, Type: "invoke", Request: &harness.Request{Method: harness.MethodExecuteTx, EntryPoint: harness.EntryGRPC, Steps: []harness.Step{read}}},
		{Index: 3, Op: 0, Worker: 0, Type: "step", Step: &insert},
		{Index: 4, Op: 0, Worker: 0, Type: "ok", Response: &harness.Response{Results: []harness.StepResult{result, {Count: 1}}}, Finish: harness.FinishCommit},
		{Index: 5, Op: 1, Worker: 1, Type: "fail", Reason: "TX_CONFLICT"},
	}
}

// Ops gives a Transaction the statements of its events, in their order, and
// leaves the start of the history as it is.
func TestOpsPutsTheStatementsOfATransactionInItsRequest(t *testing.T) {
	h := transactionHistory()
	ops, err := harness.Ops(h)
	if err != nil {
		t.Fatalf("Ops: %v", err)
	}
	tx := ops[0]
	want := []harness.Step{*h[1].Step, *h[3].Step}
	if !reflect.DeepEqual(tx.Request.Steps, want) || tx.Request.Tenant != "a" {
		t.Errorf("the Transaction has the request %+v, want the tenant a and the statements %+v", tx.Request, want)
	}
	if tx.Outcome != harness.OK || tx.Finish != harness.FinishCommit || tx.Cut || len(tx.Response.Results) != 2 {
		t.Errorf("the Transaction ended as %+v, want OK after CommitTx with 2 results", tx)
	}
	if len(h[0].Request.Steps) != 0 {
		t.Errorf("Ops changed the start of the Transaction in the history to %+v", h[0].Request)
	}
	if ops[1].Outcome != harness.Fail || len(ops[1].Request.Steps) != 1 {
		t.Errorf("the batch is %+v, want a failure with its one statement", ops[1])
	}
}

func TestOpsRefusesAStatementOutsideATransaction(t *testing.T) {
	h := transactionHistory()
	step := *h[1].Step
	for _, tc := range []struct {
		name    string
		history []harness.Event
	}{
		{"a statement of a batch", append(h[:3:3], harness.Event{Index: 3, Op: 1, Worker: 1, Type: "step", Step: &step})},
		{"a statement after the end", append(h[:5:5], harness.Event{Index: 5, Op: 0, Worker: 0, Type: "step", Step: &step})},
		{"a statement before the start", []harness.Event{{Index: 0, Op: 0, Type: "step", Step: &step}}},
		{"a statement of another worker", append(h[:1:1], harness.Event{Index: 1, Op: 0, Worker: 1, Type: "step", Step: &step})},
		{"an event of a statement without one", append(h[:1:1], harness.Event{Index: 1, Op: 0, Worker: 0, Type: "step"})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := harness.Ops(tc.history); err == nil {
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
	if err := harness.WriteHistory(&buf, h); err != nil {
		t.Fatalf("WriteHistory: %v", err)
	}
	if n := bytes.Count(buf.Bytes(), []byte("\n")); n != len(h) {
		t.Errorf("WriteHistory wrote %d lines for %d events", n, len(h))
	}
	got, err := harness.ReadHistory(&buf)
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if !reflect.DeepEqual(got, h) {
		t.Errorf("ReadHistory returned\n%+v\nwant\n%+v", got, h)
	}
	if _, err := harness.ReadHistory(bytes.NewReader([]byte("{\"index\":0,\"color\":\"red\"}\n"))); err == nil {
		t.Error("ReadHistory returned no error for an event with an unknown member")
	}
}

func TestCountScenes(t *testing.T) {
	r := goodRecord(t)
	got := harness.CountScenes(sampleHistory(t), r.commits)
	want := harness.Scenes{
		// Operation 1 starts while operation 0 of the other worker runs.
		harness.SceneOverlap: 1,
		// Operation 2 ends with an unknown outcome, and operation 3 has no
		// end.
		harness.SceneUnknown: 2,
		harness.SceneFail:    1,
		// The entries A, C, and E have a table change and an event.
		harness.SceneTableAndStream: 3,
		// A, C, and E have the leader times 0, 1, and 3 ms.
		harness.SceneSameLeaderTime: 0,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("CountScenes returned %v, want %v", got, want)
	}
	r2 := newRecord(t)
	r2.commit(t, entryB)
	r2.commit(t, logentry.Entry{LeaderTime: entryB.LeaderTime, Mutations: []logentry.Mutation{put("k9", "x")}})
	if n := harness.CountScenes(nil, r2.commits)[harness.SceneSameLeaderTime]; n != 1 {
		t.Errorf("CountScenes counted %d entries with the leader time of the entry before, want 1", n)
	}
	if missing := got.Missing(harness.SceneNames); !reflect.DeepEqual(missing, []string{harness.SceneSameLeaderTime}) {
		t.Errorf("Missing returned %v, want [%s]", missing, harness.SceneSameLeaderTime)
	}
}

// The statements of a Transaction do not end it: the batch of the other
// worker starts while the Transaction runs.
func TestCountScenesSkipsTheStatementsOfATransaction(t *testing.T) {
	got := harness.CountScenes(transactionHistory(), nil)
	if got[harness.SceneOverlap] != 1 || got[harness.SceneFail] != 1 || got[harness.SceneUnknown] != 0 {
		t.Errorf("CountScenes returned %v, want 1 overlap, 1 failure, and no unknown outcome", got)
	}
}

func TestCountScenesCountsARangeDeleteAsATableChange(t *testing.T) {
	r := newRecord(t)
	r.commit(t, logentry.Entry{LeaderTime: at(0), Mutations: []logentry.Mutation{
		emit(1, 0, "a.e0"),
		logentry.TableDeleteRange{Lower: []byte("k1"), Upper: []byte("k2")},
	}})
	if n := harness.CountScenes(nil, r.commits)[harness.SceneTableAndStream]; n != 1 {
		t.Errorf("CountScenes counted %d entries with a table change and an event, want 1", n)
	}
}
