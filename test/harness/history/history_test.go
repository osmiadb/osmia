package history_test

import (
	"bytes"
	"encoding/json/v2"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func at(s int) time.Time { return time.Unix(int64(s), 0).UTC() }

func put(k, v string) logentry.Mutation {
	return logentry.TablePut{Key: []byte(k), Value: []byte(v)}
}

func commitsOf(t *testing.T, entries ...logentry.Entry) []history.Commit {
	t.Helper()
	out := make([]history.Commit, len(entries))
	for i, e := range entries {
		data, err := logentry.EncodeEntry(e)
		if err != nil {
			t.Fatalf("EncodeEntry %d: %v", i, err)
		}
		out[i] = history.Commit{LSN: logentry.LSN(i + 1), Data: data}
	}
	return out
}

func TestOpsJoinsTheEventsOfEachOperation(t *testing.T) {
	entry, err := history.RecordOf(logentry.Entry{LeaderTime: at(1), Mutations: []logentry.Mutation{put("k", "v")}})
	if err != nil {
		t.Fatalf("RecordOf: %v", err)
	}
	h := []history.Event{
		{Index: 0, Op: 0, Worker: 1, Type: history.TypeInvoke, Entry: entry},
		{Index: 1, Op: 1, Worker: 2, Type: history.TypeInvoke, Request: &history.Request{Method: history.MethodTransaction, Steps: []history.Step{{SQL: "dropped"}}}},
		{Index: 2, Op: 1, Worker: 2, Type: history.TypeStep, Step: &history.Step{SQL: "SELECT 1"}},
		{Index: 3, Op: 0, Worker: 1, Type: string(history.OK), LSN: 7},
		{Index: 4, Op: 1, Worker: 2, Type: string(history.Fail), Reason: "TX_CONFLICT", CommitSteps: 1, Finish: history.FinishCommit},
		{Index: 5, Op: 2, Worker: 3, Type: history.TypeInvoke, Request: &history.Request{Method: history.MethodQuery}},
	}
	ops, err := history.Ops(h)
	if err != nil {
		t.Fatalf("Ops: %v", err)
	}
	if len(ops) != 3 {
		t.Fatalf("Ops gave %d operations, want 3", len(ops))
	}
	if ops[0].Outcome != history.OK || ops[0].LSN != 7 || ops[0].Ended != 3 || len(ops[0].Entry.Mutations) != 1 {
		t.Errorf("operation 0 = %+v, want an OK entry at LSN 7 that ended at event 3", ops[0])
	}
	if got := ops[1].Request; len(got.Steps) != 1 || got.Steps[0].SQL != "SELECT 1" || got.CommitSteps != 1 || ops[1].Finish != history.FinishCommit {
		t.Errorf("the request of the Transaction = %+v, want only the statement of its step event and CommitSteps 1", got)
	}
	if ops[2].Outcome != history.Unknown || ops[2].Error != history.ErrNoEnd || ops[2].Ended != -1 {
		t.Errorf("operation 2 = %+v, want the outcome Unknown of an operation without an end", ops[2])
	}
}

func TestOpsRefusesAHistoryThatTheHarnessDoesNotRecord(t *testing.T) {
	req := &history.Request{Method: history.MethodExecuteTx}
	cases := map[string][]history.Event{
		"out of order":       {{Index: 1, Type: history.TypeInvoke, Request: req}},
		"second start":       {{Index: 0, Op: 1, Type: history.TypeInvoke, Request: req}},
		"end without start":  {{Index: 0, Op: 0, Type: string(history.OK)}},
		"two ends":           {{Index: 0, Type: history.TypeInvoke, Request: req}, {Index: 1, Type: string(history.OK)}, {Index: 2, Type: string(history.Fail)}},
		"step of a batch":    {{Index: 0, Type: history.TypeInvoke, Request: req}, {Index: 1, Type: history.TypeStep, Step: &history.Step{}}},
		"unknown type":       {{Index: 0, Type: history.TypeInvoke, Request: req}, {Index: 1, Type: "done"}},
		"entry and request":  {{Index: 0, Type: history.TypeInvoke, Request: req, Entry: &history.EntryRecord{}}},
		"two effect members": {{Index: 0, Type: history.TypeInvoke, Entry: &history.EntryRecord{Effects: []history.EffectRecord{{Put: &history.PutRecord{}, Delete: &history.DeleteRecord{}}}}}},
	}
	for name, h := range cases {
		if _, err := history.Ops(h); err == nil {
			t.Errorf("%s: Ops accepted the history", name)
		}
	}
}

func TestEntryRecordKeepsEachMutation(t *testing.T) {
	e := logentry.Entry{LeaderTime: at(3), Mutations: []logentry.Mutation{
		put("a", "1"),
		logentry.TableDelete{Key: []byte("b")},
		logentry.TableDeleteRange{Lower: []byte("c"), Upper: []byte("d")},
		logentry.StreamAppend{Stream: 4, Position: 2, Events: [][]byte{[]byte("x"), []byte("y")}},
	}}
	r, err := history.RecordOf(e)
	if err != nil {
		t.Fatalf("RecordOf: %v", err)
	}
	got, err := r.Entry()
	if err != nil {
		t.Fatalf("Entry: %v", err)
	}
	if !reflect.DeepEqual(got, e) {
		t.Errorf("Entry of RecordOf = %+v, want %+v", got, e)
	}
	if _, err := history.RecordOf(logentry.Entry{Mutations: []logentry.Mutation{logentry.StreamDelete{Stream: 1}}}); err == nil {
		t.Error("RecordOf recorded a StreamDelete, which a history does not hold")
	}
}

func TestHistoryKeepsEveryEventInItsFile(t *testing.T) {
	h := []history.Event{
		{Index: 0, Type: history.TypeInvoke, Request: &history.Request{Method: history.MethodExecuteTx, Steps: []history.Step{{SQL: "INSERT", Params: []history.Value{history.Int64Value(1), history.OmittedValue()}}}}},
		{Index: 1, Type: string(history.OK), Response: &history.Response{Results: []history.StepResult{{
			Count:              1,
			Rows:               [][]history.Value{{history.StructValue(history.StringValue("x"), history.NullValue())}},
			RowErrors:          []history.RowError{{RowIndex: 1, Reason: "UNIQUE_VIOLATION"}},
			ReturnedRowIndices: []uint32{0},
		}}}},
	}
	var b bytes.Buffer
	if err := history.WriteHistory(&b, h); err != nil {
		t.Fatalf("WriteHistory: %v", err)
	}
	if lines := strings.Count(b.String(), "\n"); lines != len(h) {
		t.Errorf("WriteHistory wrote %d lines, want %d", lines, len(h))
	}
	got, err := history.ReadHistory(bytes.NewReader(b.Bytes()))
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if !reflect.DeepEqual(got, h) {
		t.Errorf("ReadHistory = %+v, want %+v", got, h)
	}
	if _, err := history.ReadHistory(strings.NewReader(`{"index":0,"surprise":1}` + "\n")); err == nil {
		t.Error("ReadHistory read an event with a member that Event does not have")
	}
}

func TestValueHasExactlyOneMember(t *testing.T) {
	if !history.NullValue().IsNull() || history.NullValue().IsOmitted() || !history.OmittedValue().IsOmitted() {
		t.Error("NULL and an omitted parameter are not told apart")
	}
	if (history.Value{Null: true, Int64: new(int64)}).IsNull() {
		t.Error("a value with two members is NULL")
	}
	rows := [][]history.Value{{history.Int64Value(2)}, {history.Int64Value(1)}}
	if got := history.RowSet(rows); !slices.Equal(got, []string{`[{"int64":1}]`, `[{"int64":2}]`}) {
		t.Errorf("RowSet = %v, want the sorted texts of the rows", got)
	}
	ts := history.TimestampValue(1, 500_000_000)
	if *ts.Timestamp != "1970-01-01T00:00:01.5Z" {
		t.Errorf("TimestampValue = %s, want RFC 3339 in UTC", *ts.Timestamp)
	}
	if got, err := history.ParseTimestamp(*ts.Timestamp); err != nil || got.UnixNano() != 1_500_000_000 {
		t.Errorf("ParseTimestamp = %v, %v, want the instant of TimestampValue", got, err)
	}
}

func TestModelOfAppliesTheCommittedEntries(t *testing.T) {
	commits := commitsOf(t,
		logentry.Entry{LeaderTime: at(0), Mutations: []logentry.Mutation{put("k1", "a"), put("k2", "a"), put("k5", "a"), logentry.StreamAppend{Stream: 1, Events: [][]byte{[]byte("e0"), []byte("e1")}}}},
		logentry.Entry{LeaderTime: at(1), Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: []byte("k2"), Upper: []byte("k5")}, put("k3", "b"), logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}}}}},
	)
	got, err := history.ModelOf(commits, 2)
	if err != nil {
		t.Fatalf("ModelOf: %v", err)
	}
	wantTables := map[string]string{"k1": "a", "k3": "b", "k5": "a"}
	for k, v := range wantTables {
		if got.Tables[k] != v {
			t.Errorf("ModelOf has %q at %s, want %q", got.Tables[k], k, v)
		}
	}
	if _, ok := got.Tables[history.StreamEndKey(1)]; !ok {
		t.Error("ModelOf has no stream_end key of the stream that the entries changed")
	}
	if want := []history.StreamEvent{{Pos: 1, Data: "e1"}}; !slices.Equal(got.Streams[1], want) {
		t.Errorf("ModelOf has the events %v of stream 1, want %v", got.Streams[1], want)
	}
	if vs := history.CheckModel(commits, 2, got); len(vs) > 0 {
		t.Errorf("CheckModel found violations in the model of the commits: %v", vs)
	}
	if _, err := history.ModelOf(commits, 3); err == nil {
		t.Error("ModelOf built a model at an LSN that the commits do not reach")
	}
}

func TestCheckModelReportsLayersThatDoNotHoldTheCommittedEntries(t *testing.T) {
	commits := commitsOf(t, logentry.Entry{LeaderTime: at(0), Mutations: []logentry.Mutation{put("k1", "a"), put("k2", "a")}})
	want, err := history.ModelOf(commits, 1)
	if err != nil {
		t.Fatalf("ModelOf: %v", err)
	}
	layers := history.Model{Tables: maps.Clone(want.Tables), Streams: map[logentry.StreamID][]history.StreamEvent{}}
	delete(layers.Tables, "k1")
	layers.Tables["k2"] = "b"
	layers.Tables["k9"] = "z"
	vs := history.CheckModel(commits, 1, layers)
	if len(vs) != 3 {
		t.Fatalf("CheckModel = %v, want a violation for the missing, the changed, and the extra key", vs)
	}
	for i, k := range []string{"k1", "k2", "k9"} {
		if vs[i].Invariant != "TX-2" || vs[i].Check != history.CheckNameHistory || !strings.Contains(vs[i].Message, `"`+k+`"`) {
			t.Errorf("violation %d = %v, want a TX-2 violation of the history check about %s", i, vs[i], k)
		}
	}
}

func TestModelJSONKeepsBytesThatAreNotUTF8(t *testing.T) {
	m := history.Model{Tables: map[string]string{"\xff\x00": "\xfe"}, Streams: map[logentry.StreamID][]history.StreamEvent{3: {{Pos: 2, Data: "x"}}}}
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var got history.Model
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !reflect.DeepEqual(got, m) {
		t.Errorf("the model after JSON = %+v, want %+v", got, m)
	}
}
