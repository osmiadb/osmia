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

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func at(s int) ids.Stamp { return ids.StampOf(time.Unix(int64(s), 0).UTC()) }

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
		{Index: 0, Op: 0, Worker: 1, Kind: history.InvokeEntryEvent{Entry: *entry}},
		{Index: 1, Op: 1, Worker: 2, Kind: history.InvokeRequestEvent{Request: history.Request{Body: history.TransactionRequest{Steps: []history.Step{{SQL: "dropped"}}}}}},
		{Index: 2, Op: 1, Worker: 2, Kind: history.StepEvent{Step: history.Step{SQL: "SELECT 1"}}},
		{Index: 3, Op: 0, Worker: 1, Kind: history.EndEntryEvent{Outcome: history.OK, LSN: opt.Some(logentry.LSN(7))}},
		{Index: 4, Op: 1, Worker: 2, Kind: history.EndRequestEvent{Outcome: history.Fail, Reason: opt.Some("TX_CONFLICT"), Finish: opt.Some(history.FinishCommit)}},
		{Index: 5, Op: 2, Worker: 3, Kind: history.InvokeRequestEvent{Request: history.Request{Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 2"}}}}},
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
	tx, ok := ops[1].Request.Transaction()
	if !ok || len(tx.Steps) != 1 || tx.Steps[0].SQL != "SELECT 1" || ops[1].Finish != history.FinishCommit {
		t.Errorf("the request of the Transaction = %+v, want only the statement of its step event", ops[1].Request)
	}
	if ops[2].Outcome != history.Unknown || ops[2].Error != history.ErrNoEnd || ops[2].Ended != -1 {
		t.Errorf("operation 2 = %+v, want the outcome Unknown of an operation without an end", ops[2])
	}
}

func TestOpsRefusesAHistoryThatTheHarnessDoesNotRecord(t *testing.T) {
	req := history.Request{Body: history.ExecuteTxRequest{}}
	entry := history.EntryRecord{}
	cases := map[string][]history.Event{
		"out of order":         {{Index: 1, Kind: history.InvokeRequestEvent{Request: req}}},
		"second start":         {{Index: 0, Op: 1, Kind: history.InvokeRequestEvent{Request: req}}},
		"end without start":    {{Index: 0, Op: 0, Kind: history.EndRequestEvent{Outcome: history.OK}}},
		"two ends":             {{Index: 0, Kind: history.InvokeRequestEvent{Request: req}}, {Index: 1, Kind: history.EndRequestEvent{Outcome: history.OK}}, {Index: 2, Kind: history.EndRequestEvent{Outcome: history.Fail}}},
		"step of a batch":      {{Index: 0, Kind: history.InvokeRequestEvent{Request: req}}, {Index: 1, Kind: history.StepEvent{}}},
		"end kind mismatch":    {{Index: 0, Kind: history.InvokeRequestEvent{Request: req}}, {Index: 1, Kind: history.EndEntryEvent{Outcome: history.OK}}},
		"entry end on request": {{Index: 0, Kind: history.InvokeEntryEvent{Entry: entry}}, {Index: 1, Kind: history.EndRequestEvent{Outcome: history.OK}}},
		"nil kind":             {{Index: 0}},
		"nil request body":     {{Index: 0, Kind: history.InvokeRequestEvent{}}},
		"invalid outcome":      {{Index: 0, Kind: history.InvokeRequestEvent{Request: req}}, {Index: 1, Kind: history.EndRequestEvent{Outcome: "done"}}},
		"two effect members":   {{Index: 0, Kind: history.InvokeEntryEvent{Entry: history.EntryRecord{Effects: []history.EffectRecord{{Put: &history.PutRecord{}, Delete: &history.DeleteRecord{}}}}}}},
	}
	for name, h := range cases {
		if _, err := history.Ops(h); err == nil {
			t.Errorf("%s: Ops accepted the history", name)
		}
	}
}

func TestRequestJSONRoundTripAllVariants(t *testing.T) {
	visAt := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	after := int64(500)
	delay := int64(250)
	cases := map[string]history.Request{
		"execute_tx_minimal": {
			EntryPoint: history.EntryGRPC,
			Life:       0,
			Body:       history.ExecuteTxRequest{},
		},
		"execute_tx_full": {
			EntryPoint:        history.EntryHTTPJSON,
			Life:              2,
			Tenant:            opt.Some("h_org/acme"),
			FenceToken:        opt.Some("tok-1"),
			MinCatalogVersion: opt.Some("42"),
			Planned:           true,
			FailsWith:         opt.Some("TX_TOO_LARGE"),
			Body: history.ExecuteTxRequest{
				Key:         opt.Some("k-1"),
				TTLSeconds:  opt.Some(int64(3600)),
				Probe:       opt.Some(history.FoldPairExecuteTxProbe()),
				ReadOnly:    true,
				DryRun:      true,
				Steps:       []history.Step{{SQL: "INSERT INTO t VALUES ($p1)", Params: []history.Value{history.Int64Value(1)}}},
				Emits:       []history.Emit{{Stream: "ev", Type: "t", OrderingKey: "o", Headers: map[string]string{"h": "v"}, Payload: []byte("p"), VisibleAt: &visAt, VisibleAfter: &after, Name: "n", IgnoreConflict: true}},
				Settlements: []history.Settlement{{Receipt: "r", Action: history.SettleNak, Target: "c", DelayMicros: &delay, Tenant: "acme"}},
			},
		},
		"execute_tx_some_zero_optionals": {
			EntryPoint:        history.EntryGRPC,
			Tenant:            opt.Some(""),
			FenceToken:        opt.Some(""),
			MinCatalogVersion: opt.Some(""),
			FailsWith:         opt.Some(""),
			Body: history.ExecuteTxRequest{
				Key:        opt.Some(""),
				TTLSeconds: opt.Some(int64(0)),
			},
		},
		"query_minimal": {
			EntryPoint: history.EntryGRPC,
			Life:       1,
			Body: history.QueryRequest{
				Step: history.Step{SQL: "SELECT 1"},
			},
		},
		"query_full": {
			EntryPoint:        history.EntryHTTPJSON,
			Life:              3,
			Tenant:            opt.Some("tenant-0"),
			FenceToken:        opt.Some("tok-q"),
			MinCatalogVersion: opt.Some("9"),
			Planned:           true,
			FailsWith:         opt.Some("INVALID_VALUE"),
			Body: history.QueryRequest{
				Step:      history.Step{SQL: "SELECT * FROM t", PageSize: 2, PageToken: "pt", PageDir: history.PageForward},
				PageChain: opt.Some(0),
				Probe:     opt.Some(history.LimitQueryProbe("fill_buckets")),
			},
		},
		"transaction_minimal": {
			EntryPoint: history.EntryGRPC,
			Life:       0,
			Body:       history.TransactionRequest{},
		},
		"transaction_full": {
			EntryPoint:        history.EntryGRPC,
			Life:              4,
			Tenant:            opt.Some("tenant-1"),
			FenceToken:        opt.Some("tok-tx"),
			MinCatalogVersion: opt.Some("7"),
			Planned:           true,
			FailsWith:         opt.Some("TX_CONFLICT"),
			Body: history.TransactionRequest{
				Key:         opt.Some("k-tx"),
				TTLSeconds:  opt.Some(int64(60)),
				Fingerprint: opt.Some("fp-1"),
				Probe:       opt.Some(history.KeyReuseTransactionProbe()),
				ReadOnly:    true,
				FenceRace:   opt.Some("replace"),
				Forced:      opt.Some("optional_active"),
				Straddle:    opt.Some("disjoint_write"),
				Steps:       []history.Step{{SQL: "SELECT 1"}, {SQL: "INSERT INTO marker VALUES (1)"}},
			},
		},
	}
	for name, want := range cases {
		t.Run(name, func(t *testing.T) {
			b, err := json.Marshal(want)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			var got history.Request
			if err := json.Unmarshal(b, &got); err != nil {
				t.Fatalf("Unmarshal(%s): %v", b, err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("round-trip mismatch\ngot:  %+v\nwant: %+v\njson: %s", got, want, b)
			}
		})
	}
}

func TestRequestJSONRejectsInvalidPayloads(t *testing.T) {
	if _, err := json.Marshal(history.Request{EntryPoint: history.EntryGRPC}); err == nil {
		t.Error("Marshal accepted Request with nil Body")
	}
	cases := map[string]string{
		"missing method":              `{"entry_point":"grpc","life":0}`,
		"unknown method":              `{"method":"Nope","entry_point":"grpc","life":0}`,
		"unknown field":               `{"method":"Query","entry_point":"grpc","life":0,"step":{"sql":"SELECT 1"},"surprise":1}`,
		"query with dry_run":          `{"method":"Query","entry_point":"grpc","life":0,"step":{"sql":"SELECT 1"},"dry_run":true}`,
		"query with steps array":      `{"method":"Query","entry_point":"grpc","life":0,"steps":[{"sql":"SELECT 1"}]}`,
		"exec with page_chain":        `{"method":"ExecuteTx","entry_point":"grpc","life":0,"page_chain":1}`,
		"tx with dry_run":             `{"method":"Transaction","entry_point":"grpc","life":0,"dry_run":true}`,
		"tx with emits":               `{"method":"Transaction","entry_point":"grpc","life":0,"emits":[]}`,
		"unknown exec probe":          `{"method":"ExecuteTx","entry_point":"grpc","life":0,"probe":"bogus"}`,
		"unknown query probe":         `{"method":"Query","entry_point":"grpc","life":0,"step":{"sql":"SELECT 1"},"probe":{"kind":"bogus"}}`,
		"query limit probe no limit":  `{"method":"Query","entry_point":"grpc","life":0,"step":{"sql":"SELECT 1"},"probe":{"kind":"limit"}}`,
		"query page probe with limit": `{"method":"Query","entry_point":"grpc","life":0,"step":{"sql":"SELECT 1"},"probe":{"kind":"page","limit":"fill_buckets"}}`,
		"unknown tx probe":            `{"method":"Transaction","entry_point":"grpc","life":0,"probe":"fold_pair"}`,
	}
	for name, raw := range cases {
		var r history.Request
		if err := json.Unmarshal([]byte(raw), &r); err == nil {
			t.Errorf("%s: Unmarshal accepted %s", name, raw)
		}
	}
	if _, err := json.Marshal(history.Request{EntryPoint: history.EntryGRPC, Body: history.ExecuteTxRequest{Probe: opt.Some(history.ExecuteTxProbe{})}}); err == nil {
		t.Error("Marshal accepted zero-value ExecuteTxProbe")
	}
	if _, err := json.Marshal(history.Request{EntryPoint: history.EntryGRPC, Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}, Probe: opt.Some(history.QueryProbe{})}}); err == nil {
		t.Error("Marshal accepted zero-value QueryProbe")
	}
	if _, err := json.Marshal(history.Request{EntryPoint: history.EntryGRPC, Body: history.TransactionRequest{Probe: opt.Some(history.TransactionProbe{})}}); err == nil {
		t.Error("Marshal accepted zero-value TransactionProbe")
	}
	for name, probe := range map[string]history.ExecuteTxProbe{
		"key_reuse":    history.KeyReuseExecuteTxProbe(),
		"redrive":      history.RedriveExecuteTxProbe(),
		"fold_pair":    history.FoldPairExecuteTxProbe(),
		"boundary":     history.BoundaryExecuteTxProbe(),
		"refusal":      history.RefusalExecuteTxProbe(),
		"step_refusal": history.StepRefusalExecuteTxProbe(),
	} {
		want := history.Request{EntryPoint: history.EntryGRPC, Body: history.ExecuteTxRequest{Probe: opt.Some(probe)}}
		b, err := json.Marshal(want)
		if err != nil {
			t.Fatalf("exec probe %s Marshal: %v", name, err)
		}
		var got history.Request
		if err := json.Unmarshal(b, &got); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("exec probe %s round-trip = (%+v, %v), want %+v", name, got, err, want)
		}
	}
	for name, probe := range map[string]history.QueryProbe{
		"page":       history.PageQueryProbe(),
		"bitmap_mem": history.BitmapMemQueryProbe(),
		"boundary":   history.BoundaryQueryProbe(),
		"refusal":    history.RefusalQueryProbe(),
		"limit":      history.LimitQueryProbe("fill_buckets"),
	} {
		want := history.Request{EntryPoint: history.EntryGRPC, Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}, Probe: opt.Some(probe)}}
		b, err := json.Marshal(want)
		if err != nil {
			t.Fatalf("query probe %s Marshal: %v", name, err)
		}
		var got history.Request
		if err := json.Unmarshal(b, &got); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("query probe %s round-trip = (%+v, %v), want %+v", name, got, err, want)
		}
	}
	for name, probe := range map[string]history.TransactionProbe{
		"key_reuse":    history.KeyReuseTransactionProbe(),
		"step_refusal": history.StepRefusalTransactionProbe(),
	} {
		want := history.Request{EntryPoint: history.EntryGRPC, Body: history.TransactionRequest{Probe: opt.Some(probe)}}
		b, err := json.Marshal(want)
		if err != nil {
			t.Fatalf("tx probe %s Marshal: %v", name, err)
		}
		var got history.Request
		if err := json.Unmarshal(b, &got); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("tx probe %s round-trip = (%+v, %v), want %+v", name, got, err, want)
		}
	}
}

func TestEventJSONRoundTripAllVariants(t *testing.T) {
	entry, err := history.RecordOf(logentry.Entry{LeaderTime: at(10), Mutations: []logentry.Mutation{put("k", "v")}})
	if err != nil {
		t.Fatalf("RecordOf: %v", err)
	}
	cases := map[string]history.Event{
		"invoke_entry": {
			Index: 0, Op: 0, Worker: 1,
			Kind: history.InvokeEntryEvent{Entry: *entry},
		},
		"invoke_request_execute": {
			Index: 1, Op: 1, Worker: 2,
			Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "SELECT 1"}}}}},
		},
		"invoke_request_query": {
			Index: 2, Op: 2, Worker: 2,
			Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryHTTPJSON, Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 2"}}}},
		},
		"invoke_request_tx": {
			Index: 3, Op: 3, Worker: 3,
			Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Body: history.TransactionRequest{Straddle: opt.Some("read_only")}}},
		},
		"step": {
			Index: 4, Op: 3, Worker: 3,
			Kind: history.StepEvent{Step: history.Step{SQL: "SELECT 3", Params: []history.Value{history.Int64Value(3)}}},
		},
		"end_entry_ok": {
			Index: 5, Op: 0, Worker: 1,
			Kind: history.EndEntryEvent{Outcome: history.OK, LSN: opt.Some(logentry.LSN(9))},
		},
		"end_entry_fail_minimal": {
			Index: 6, Op: 0, Worker: 1,
			Kind: history.EndEntryEvent{Outcome: history.Fail},
		},
		"end_entry_unknown_with_zero_lsn": {
			Index: 7, Op: 0, Worker: 1,
			Kind: history.EndEntryEvent{Outcome: history.Unknown, LSN: opt.Some(logentry.LSN(0)), Error: opt.Some("timeout")},
		},
		"end_request_ok": {
			Index: 8, Op: 1, Worker: 2,
			Kind: history.EndRequestEvent{
				Outcome: history.OK,
				Response: opt.Some(history.Response{
					Results:        []history.StepResult{{MatchedCount: 1, ChangedCount: 1, Rows: [][]history.Value{{history.Int64Value(1)}}}},
					Replayed:       true,
					CatalogVersion: "5",
					Stamp:          opt.Some("s1.tok"),
					Emits:          []history.EmitResult{{EventID: "id-1", Seq: 2, Receipt: "rcpt"}},
				}),
				Finish: opt.Some(history.FinishCommit),
				Cut:    true,
			},
		},
		"end_request_fail": {
			Index: 9, Op: 2, Worker: 2,
			Kind: history.EndRequestEvent{
				Outcome:    history.Fail,
				Code:       opt.Some("resource_exhausted"),
				Reason:     opt.Some("TX_TOO_LARGE"),
				ErrorLimit: opt.Some("writes"),
				Error:      opt.Some("too many writes"),
			},
		},
		"end_request_unknown": {
			Index: 10, Op: 3, Worker: 3,
			Kind: history.EndRequestEvent{Outcome: history.Unknown, Cut: true, Error: opt.Some("cut")},
		},
	}
	for name, want := range cases {
		t.Run(name, func(t *testing.T) {
			b, err := json.Marshal(want)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			var got history.Event
			if err := json.Unmarshal(b, &got); err != nil {
				t.Fatalf("Unmarshal(%s): %v", b, err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("round-trip mismatch\ngot:  %+v\nwant: %+v\njson: %s", got, want, b)
			}
		})
	}
}

func TestEventJSONRejectsInvalidPayloads(t *testing.T) {
	if _, err := json.Marshal(history.Event{Index: 0}); err == nil {
		t.Error("Marshal accepted Event with nil Kind")
	}
	if _, err := json.Marshal(history.Event{Index: 0, Kind: history.EndEntryEvent{Outcome: "bad"}}); err == nil {
		t.Error("Marshal accepted EndEntryEvent with invalid outcome")
	}
	if _, err := json.Marshal(history.Event{Index: 0, Kind: history.EndRequestEvent{Outcome: "bad"}}); err == nil {
		t.Error("Marshal accepted EndRequestEvent with invalid outcome")
	}
	cases := map[string]string{
		"unknown type":          `{"index":0,"type":"done"}`,
		"invoke empty":          `{"index":0,"type":"invoke"}`,
		"invoke both":           `{"index":0,"type":"invoke","entry":{"leader_time":"2026-01-01T00:00:00Z","effects":[]},"request":{"method":"Query","entry_point":"grpc","life":0,"step":{"sql":"SELECT 1"}}}`,
		"invoke extra field":    `{"index":0,"type":"invoke","request":{"method":"Query","entry_point":"grpc","life":0,"step":{"sql":"SELECT 1"}},"lsn":1}`,
		"step missing step":     `{"index":0,"type":"step"}`,
		"step extra field":      `{"index":0,"type":"step","step":{"sql":"SELECT 1"},"cut":true}`,
		"end missing kind":      `{"index":0,"type":"ok"}`,
		"end unknown kind":      `{"index":0,"type":"ok","end":"other"}`,
		"end entry with cut":    `{"index":0,"type":"ok","end":"entry","cut":true}`,
		"end request with lsn":  `{"index":0,"type":"ok","end":"request","lsn":3}`,
		"end unknown extra key": `{"index":0,"type":"fail","end":"entry","surprise":1}`,
	}
	for name, raw := range cases {
		var ev history.Event
		if err := json.Unmarshal([]byte(raw), &ev); err == nil {
			t.Errorf("%s: Unmarshal accepted %s", name, raw)
		}
	}
}

func TestEntryRecordKeepsEachMutation(t *testing.T) {
	e := logentry.Entry{LeaderTime: at(3), Date: opt.Some(ids.EpochMicrosOf(at(2).Time())), Mutations: []logentry.Mutation{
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
		{Index: 0, Kind: history.InvokeRequestEvent{Request: history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT", Params: []history.Value{history.Int64Value(1), history.OmittedValue()}}}}}}},
		{Index: 1, Kind: history.EndRequestEvent{Outcome: history.OK, Response: opt.Some(history.Response{Results: []history.StepResult{{
			ChangedCount:       1,
			Rows:               [][]history.Value{{history.StructValue(history.StringValue("x"), history.NullValue())}},
			RowErrors:          []history.RowError{{RowIndex: 1, Reason: "UNIQUE_VIOLATION"}},
			ReturnedRowIndices: []uint32{0},
		}}})}},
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

func TestEmptyCompositeValuesRoundTripThroughJSON(t *testing.T) {
	var (
		nilValues  []history.Value
		nilEntries []history.MapEntry
	)
	cases := []struct {
		name string
		val  history.Value
		want string
	}{
		{"empty_array", history.ArrayValue(), `{"array":[]}`},
		{"nil_slice_array", history.ArrayValue(nilValues...), `{"array":[]}`},
		{"empty_struct", history.StructValue(), `{"struct":[]}`},
		{"nil_slice_struct", history.StructValue(nilValues...), `{"struct":[]}`},
		{"empty_map", history.MapValue(), `{"map":[]}`},
		{"nil_slice_map", history.MapValue(nilEntries...), `{"map":[]}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, err := json.Marshal(tc.val, json.Deterministic(true))
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			if string(b) != tc.want {
				t.Fatalf("Marshal = %s, want %s", b, tc.want)
			}
			var got history.Value
			if err := json.Unmarshal(b, &got); err != nil {
				t.Fatalf("Unmarshal(%s): %v", b, err)
			}
			if !reflect.DeepEqual(got, tc.val) {
				t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, tc.val)
			}
		})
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

func TestStepRefJSONRoundTripAndValidation(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   history.StepRef
		want string
	}{
		{"single column", history.SingleColumnRef(0, "k"), `{"step":0,"column":"k"}`},
		{"row set single", history.RowSetColumnsRef(2, "k"), `{"step":2,"columns":["k"]}`},
		{"row set multi", history.RowSetColumnsRef(1, "k", "w"), `{"step":1,"columns":["k","w"]}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b, err := json.Marshal(tc.in)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			if string(b) != tc.want {
				t.Errorf("Marshal = %s, want %s", b, tc.want)
			}
			var got history.StepRef
			if err := json.Unmarshal(b, &got); err != nil {
				t.Fatalf("Unmarshal(%s): %v", b, err)
			}
			if !reflect.DeepEqual(got, tc.in) {
				t.Errorf("round trip = %+v, want %+v", got, tc.in)
			}
		})
	}
	// Verify Step omits empty step_params and preserves populated step_params.
	plainBytes, err := json.Marshal(history.Step{SQL: "SELECT 1"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(plainBytes), "step_params") {
		t.Errorf("empty step_params marshaled as %s", plainBytes)
	}
	step := history.Step{
		SQL:        "UPDATE t SET w = $p1 WHERE k = $p2",
		Params:     []history.Value{history.StringValue("a"), history.OmittedValue()},
		StepParams: map[string]history.StepRef{"p2": history.SingleColumnRef(0, "k")},
	}
	stepBytes, err := json.Marshal(step)
	if err != nil {
		t.Fatal(err)
	}
	var gotStep history.Step
	if err := json.Unmarshal(stepBytes, &gotStep); err != nil {
		t.Fatalf("Unmarshal Step: %v", err)
	}
	if !reflect.DeepEqual(gotStep, step) {
		t.Errorf("Step round trip = %+v, want %+v", gotStep, step)
	}

	for name, bad := range map[string]string{
		"null":              `null`,
		"missing step":      `{"column":"k"}`,
		"null step":         `{"step":null,"column":"k"}`,
		"neither":           `{"step":0}`,
		"both":              `{"step":0,"column":"k","columns":["k"]}`,
		"null column":       `{"step":0,"column":null}`,
		"null columns":      `{"step":0,"columns":null}`,
		"empty column":      `{"step":0,"column":""}`,
		"empty columns":     `{"step":0,"columns":[]}`,
		"empty col name":    `{"step":0,"columns":["k",""]}`,
		"duplicate columns": `{"step":0,"columns":["k","k"]}`,
		"unknown field":     `{"step":0,"column":"k","extra":1}`,
	} {
		t.Run("unmarshal_reject_"+name, func(t *testing.T) {
			t.Parallel()
			var got history.StepRef
			if err := json.Unmarshal([]byte(bad), &got); err == nil {
				t.Errorf("Unmarshal(%s) succeeded as %+v, want error", bad, got)
			}
		})
	}
	for name, bad := range map[string]history.StepRef{
		"nil projection":    {Step: 0},
		"empty column":      history.SingleColumnRef(0, ""),
		"empty columns":     history.RowSetColumnsRef(0),
		"empty col element": history.RowSetColumnsRef(0, "k", ""),
		"duplicate columns": history.RowSetColumnsRef(0, "k", "k"),
	} {
		t.Run("marshal_reject_"+name, func(t *testing.T) {
			t.Parallel()
			if _, err := json.Marshal(bad); err == nil {
				t.Errorf("Marshal(%+v) succeeded, want error", bad)
			}
		})
	}
}

func TestEndRequestErrorMetadataDistinguishesZeroFromAbsent(t *testing.T) {
	t.Parallel()
	h := []history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Body: history.ExecuteTxRequest{}}}},
		{Index: 1, Op: 0, Worker: 0, Kind: history.EndRequestEvent{
			Outcome:           history.Fail,
			Reason:            opt.Some("ASSERTION_FAILED"),
			ErrorMatchedCount: opt.Some[uint64](0),
			ErrorChangedCount: opt.Some[uint64](0),
			ErrorStepIndex:    opt.Some[uint32](0),
		}},
		{Index: 2, Op: 1, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Body: history.ExecuteTxRequest{}}}},
		{Index: 3, Op: 1, Worker: 0, Kind: history.EndRequestEvent{
			Outcome: history.Fail,
			Reason:  opt.Some("ASSERTION_FAILED"),
		}},
	}
	var buf bytes.Buffer
	if err := history.WriteHistory(&buf, h); err != nil {
		t.Fatalf("WriteHistory: %v", err)
	}
	got, err := history.ReadHistory(&buf)
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if !reflect.DeepEqual(got, h) {
		t.Fatalf("round-trip history mismatch:\ngot:  %+v\nwant: %+v", got, h)
	}
	ops, err := history.Ops(got)
	if err != nil {
		t.Fatalf("Ops: %v", err)
	}
	if ops[0].ErrorMatchedCount != opt.Some[uint64](0) || ops[0].ErrorChangedCount != opt.Some[uint64](0) || ops[0].ErrorStepIndex != opt.Some[uint32](0) {
		t.Errorf("op 0 metadata = (m=%v c=%v s=%v), want all Some(0)", ops[0].ErrorMatchedCount, ops[0].ErrorChangedCount, ops[0].ErrorStepIndex)
	}
	if ops[1].ErrorMatchedCount.IsSome() || ops[1].ErrorChangedCount.IsSome() || ops[1].ErrorStepIndex.IsSome() {
		t.Errorf("op 1 metadata = (m=%v c=%v s=%v), want all None", ops[1].ErrorMatchedCount, ops[1].ErrorChangedCount, ops[1].ErrorStepIndex)
	}
}

func TestStepEventAndEndRequestRejectLegacyCommitStepFields(t *testing.T) {
	cases := map[string]string{
		"step commit_step":       `{"index":0,"op":0,"worker":1,"type":"step","step":{"sql":"SELECT 1"},"commit_step":true}`,
		"end commit_steps":       `{"index":0,"op":0,"worker":1,"type":"ok","end":"request","commit_steps":1}`,
		"tx invoke commit_steps": `{"index":0,"op":0,"worker":1,"type":"invoke","request":{"method":"Transaction","entry_point":"grpc","life":0,"commit_steps":1}}`,
	}
	for name, raw := range cases {
		var ev history.Event
		if err := json.Unmarshal([]byte(raw), &ev); err == nil {
			t.Errorf("%s: Unmarshal accepted legacy field in %s", name, raw)
		}
	}
}

func TestOpsCollectsTransactionStepEventsInOrder(t *testing.T) {
	s1 := history.Step{SQL: "SELECT 1"}
	s2 := history.Step{SQL: "SELECT 2"}
	s3 := history.Step{SQL: "SELECT 3"}
	cases := []struct {
		name        string
		events      []history.Event
		wantSteps   int
		wantOutcome history.Outcome
	}{
		{
			name: "truncated transaction keeps recorded step events",
			events: []history.Event{
				{Index: 0, Op: 0, Worker: 1, Kind: history.InvokeRequestEvent{Request: history.Request{Body: history.TransactionRequest{}}}},
				{Index: 1, Op: 0, Worker: 1, Kind: history.StepEvent{Step: s1}},
				{Index: 2, Op: 0, Worker: 1, Kind: history.StepEvent{Step: s2}},
			},
			wantSteps:   2,
			wantOutcome: history.Unknown,
		},
		{
			name: "complete transaction collects step events and ignores invoke steps",
			events: []history.Event{
				{Index: 0, Op: 0, Worker: 1, Kind: history.InvokeRequestEvent{Request: history.Request{Body: history.TransactionRequest{Steps: []history.Step{s1}}}}},
				{Index: 1, Op: 0, Worker: 1, Kind: history.StepEvent{Step: s2}},
				{Index: 2, Op: 0, Worker: 1, Kind: history.StepEvent{Step: s3}},
				{Index: 3, Op: 0, Worker: 1, Kind: history.EndRequestEvent{Outcome: history.OK, Finish: opt.Some(history.FinishCommit)}},
			},
			wantSteps:   2,
			wantOutcome: history.OK,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ops, err := history.Ops(tc.events)
			if err != nil {
				t.Fatalf("Ops: %v", err)
			}
			if len(ops) != 1 {
				t.Fatalf("len(ops) = %d, want 1", len(ops))
			}
			tx, ok := ops[0].Request.Transaction()
			if !ok {
				t.Fatalf("op 0 is not a Transaction: %+v", ops[0].Request)
			}
			if len(tx.Steps) != tc.wantSteps || ops[0].Outcome != tc.wantOutcome {
				t.Errorf("op 0 = (steps=%d outcome=%s), want (%d %s)", len(tx.Steps), ops[0].Outcome, tc.wantSteps, tc.wantOutcome)
			}
		})
	}
}

func TestStepRefMatchClonesRowSetColumns(t *testing.T) {
	ref := history.RowSetColumnsRef(0, "k", "w")
	got := ref.Match(history.StepProjectionCases[[]string]{
		SingleColumn: func(history.SingleColumn) []string {
			t.Fatal("unexpected SingleColumn branch")
			return nil
		},
		RowSetColumns: func(p history.RowSetColumns) []string {
			p.Names[0] = "mutated"
			return p.Names
		},
	})
	if !slices.Equal(got, []string{"mutated", "w"}) {
		t.Fatalf("callback slice = %v, want [mutated w]", got)
	}
	again := ref.Match(history.StepProjectionCases[[]string]{
		SingleColumn: func(history.SingleColumn) []string { return nil },
		RowSetColumns: func(p history.RowSetColumns) []string {
			return p.Names
		},
	})
	if !slices.Equal(again, []string{"k", "w"}) {
		t.Fatalf("original StepRef mutated to %v, want [k w]", again)
	}
}

func TestOpsPreservesProbesOnTruncatedInvokeOnlyRequests(t *testing.T) {
	execProbes := []struct {
		name      string
		probe     history.ExecuteTxProbe
		wantReuse bool
	}{
		{"exec_key_reuse", history.KeyReuseExecuteTxProbe(), true},
		{"exec_redrive", history.RedriveExecuteTxProbe(), false},
		{"exec_fold_pair", history.FoldPairExecuteTxProbe(), false},
		{"exec_boundary", history.BoundaryExecuteTxProbe(), false},
		{"exec_refusal", history.RefusalExecuteTxProbe(), false},
		{"exec_step_refusal", history.StepRefusalExecuteTxProbe(), false},
	}
	queryProbes := []struct {
		name  string
		probe history.QueryProbe
	}{
		{"query_page", history.PageQueryProbe()},
		{"query_bitmap_mem", history.BitmapMemQueryProbe()},
		{"query_boundary", history.BoundaryQueryProbe()},
		{"query_refusal", history.RefusalQueryProbe()},
		{"query_limit", history.LimitQueryProbe("fill_buckets")},
	}
	txProbes := []struct {
		name      string
		probe     history.TransactionProbe
		wantReuse bool
	}{
		{"tx_key_reuse", history.KeyReuseTransactionProbe(), true},
		{"tx_step_refusal", history.StepRefusalTransactionProbe(), false},
	}

	var events []history.Event
	add := func(req history.Request) {
		events = append(events, history.Event{
			Index:  len(events),
			Op:     len(events),
			Worker: 0,
			Kind:   history.InvokeRequestEvent{Request: req},
		})
	}
	for _, tc := range execProbes {
		add(history.Request{EntryPoint: history.EntryGRPC, Body: history.ExecuteTxRequest{Key: opt.Some("k"), Probe: opt.Some(tc.probe)}})
	}
	for _, tc := range queryProbes {
		add(history.Request{EntryPoint: history.EntryGRPC, Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}, Probe: opt.Some(tc.probe)}})
	}
	for _, tc := range txProbes {
		add(history.Request{EntryPoint: history.EntryGRPC, Body: history.TransactionRequest{Key: opt.Some("k"), Probe: opt.Some(tc.probe)}})
	}
	// FailsWith alone without a sealed KeyReuse*Probe must not classify as key reuse.
	add(history.Request{EntryPoint: history.EntryGRPC, FailsWith: opt.Some("IDEMPOTENCY_KEY_REUSED"), Body: history.ExecuteTxRequest{Key: opt.Some("k")}})
	add(history.Request{EntryPoint: history.EntryGRPC, FailsWith: opt.Some("IDEMPOTENCY_KEY_REUSED"), Body: history.TransactionRequest{Key: opt.Some("k")}})

	ops, err := history.Ops(events)
	if err != nil {
		t.Fatalf("Ops: %v", err)
	}
	if len(ops) != len(events) {
		t.Fatalf("len(ops) = %d, want %d", len(ops), len(events))
	}
	idx := 0
	for _, tc := range execProbes {
		op := ops[idx]
		idx++
		ex, ok := op.Request.ExecuteTx()
		if !ok || op.Outcome != history.Unknown || op.Error != history.ErrNoEnd || op.Ended != -1 || ex.Probe != opt.Some(tc.probe) {
			t.Errorf("%s: op = %+v (req=%+v), want Unknown with preserved probe %+v", tc.name, op, op.Request, tc.probe)
		}
		if got := op.Request.IsKeyReuseProbe(); got != tc.wantReuse {
			t.Errorf("%s: IsKeyReuseProbe() = %t, want %t", tc.name, got, tc.wantReuse)
		}
	}
	for _, tc := range queryProbes {
		op := ops[idx]
		idx++
		q, ok := op.Request.Query()
		if !ok || op.Outcome != history.Unknown || op.Error != history.ErrNoEnd || op.Ended != -1 || q.Probe != opt.Some(tc.probe) {
			t.Errorf("%s: op = %+v (req=%+v), want Unknown with preserved probe %+v", tc.name, op, op.Request, tc.probe)
		}
		if op.Request.IsKeyReuseProbe() {
			t.Errorf("%s: IsKeyReuseProbe() = true, want false", tc.name)
		}
	}
	for _, tc := range txProbes {
		op := ops[idx]
		idx++
		tx, ok := op.Request.Transaction()
		if !ok || op.Outcome != history.Unknown || op.Error != history.ErrNoEnd || op.Ended != -1 || tx.Probe != opt.Some(tc.probe) {
			t.Errorf("%s: op = %+v (req=%+v), want Unknown with preserved probe %+v", tc.name, op, op.Request, tc.probe)
		}
		if got := op.Request.IsKeyReuseProbe(); got != tc.wantReuse {
			t.Errorf("%s: IsKeyReuseProbe() = %t, want %t", tc.name, got, tc.wantReuse)
		}
	}
	for _, label := range []string{"exec_fails_with_only", "tx_fails_with_only"} {
		op := ops[idx]
		idx++
		if op.Request.IsKeyReuseProbe() {
			t.Errorf("%s: IsKeyReuseProbe() = true without sealed probe", label)
		}
	}
}

func TestRequestAndConsumeAuthMetadataRoundTrip(t *testing.T) {
	reqCases := map[string]history.Request{
		"admin_exec": {
			EntryPoint: history.EntryGRPC,
			Life:       1,
			TokenName:  opt.Some("admin"),
			RoleNames:  []string{"admin", "reader"},
			Body:       history.ExecuteTxRequest{Steps: []history.Step{{SQL: "SELECT 1"}}},
		},
		"empty_token_name_query": {
			EntryPoint: history.EntryHTTPJSON,
			Life:       0,
			TokenName:  opt.Some(""),
			Body:       history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
		},
		"unauthenticated_tx": {
			EntryPoint: history.EntryGRPC,
			Life:       0,
			Body:       history.TransactionRequest{},
		},
	}
	for name, want := range reqCases {
		t.Run("request_"+name, func(t *testing.T) {
			b, err := json.Marshal(want)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			if strings.Contains(string(b), "osmia_tok_") || strings.Contains(string(b), "bearer") {
				t.Fatalf("serialized request unexpectedly contains secret material: %s", b)
			}
			var got history.Request
			if err := json.Unmarshal(b, &got); err != nil {
				t.Fatalf("Unmarshal(%s): %v", b, err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("Request round-trip mismatch\ngot:  %+v\nwant: %+v\njson: %s", got, want, b)
			}
		})
	}
	consumeCases := map[string]history.ConsumeRecord{
		"authenticated": {
			Index:     1,
			At:        4,
			Worker:    2,
			Life:      1,
			Kind:      history.ConsumeDelivery,
			Consumer:  "c_fan",
			TokenName: opt.Some("admin"),
			RoleNames: []string{"admin"},
		},
		"empty_token_name": {
			Index:     2,
			At:        5,
			Worker:    2,
			Life:      1,
			Kind:      history.ConsumeDisconnect,
			Consumer:  "c_fan",
			TokenName: opt.Some(""),
		},
		"unauthenticated": {
			Index:    3,
			At:       6,
			Worker:   2,
			Life:     0,
			Kind:     history.ConsumeDisconnect,
			Consumer: "c_fan",
		},
		"subscribe_failed_with_gen": {
			Index:     4,
			At:        9,
			Worker:    40,
			Life:      0,
			Kind:      history.ConsumeSubscribeFailed,
			Consumer:  "c_work",
			Conn:      2,
			OneTenant: "auth-dyn-0-1",
			TokenName: opt.Some("t_dyn_0"),
			TokenGen:  opt.Some(history.TokenGeneration(2)),
			RoleNames: []string{"auth_dyn_0"},
			SubscribeFailure: &history.SubscribeFailureRecord{
				Invoked: 7,
				Code:    "permission_denied",
				Reason:  "PERMISSION_DENIED",
				Error:   "permission_denied: missing CONSUME",
			},
		},
	}
	for name, want := range consumeCases {
		t.Run("consume_"+name, func(t *testing.T) {
			b, err := json.Marshal(want)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			if strings.Contains(string(b), "osmia_tok_") || strings.Contains(string(b), "bearer") {
				t.Fatalf("serialized consume record unexpectedly contains secret material: %s", b)
			}
			var got history.ConsumeRecord
			if err := json.Unmarshal(b, &got); err != nil {
				t.Fatalf("Unmarshal(%s): %v", b, err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("ConsumeRecord round-trip mismatch\ngot:  %+v\nwant: %+v\njson: %s", got, want, b)
			}
		})
	}
}
