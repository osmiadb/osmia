package history

import (
	"bytes"
	"encoding/json/v2"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestBackupSidecarRoundTripAndRejectsInvalid(t *testing.T) {
	dbID, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000901")
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	sidecar := BackupSidecar{
		Life: 2,
		PreSend: []BackupPreSendRecord{
			{
				Index:      0,
				Life:       2,
				Op:         0,
				EventIndex: 0,
				Action: BackupPreSendAction{Kind: BackupTableWrite{
					Table: "bk_cfg",
					Key:   0,
					Value: "",
				}},
				SentAt: t0,
				Marker: opt.Some(int64(0)),
			},
			{
				Index:      1,
				Life:       2,
				Op:         1,
				EventIndex: 1,
				Action: BackupPreSendAction{Kind: BackupSharedReadWrite{
					Tenant:   "bk-src",
					Table:    "bk_out",
					Key:      42,
					Value:    "expected-v1",
					RefTable: "bk_cfg",
					RefKey:   0,
				}},
				SentAt: t0.Add(time.Second),
				Marker: opt.Some(int64(1001)),
			},
			{
				Index:      2,
				Life:       2,
				Op:         2,
				EventIndex: 2,
				Action: BackupPreSendAction{Kind: BackupStreamEmit{
					Tenant:  "bk-src",
					Stream:  "bk_ev",
					Payload: "",
				}},
				SentAt: t0.Add(2 * time.Second),
			},
			{
				Index:      3,
				Life:       2,
				Op:         3,
				EventIndex: 3,
				Action: BackupPreSendAction{Kind: BackupOutboxEmit{
					Tenant:    "bk-src",
					DstTenant: "bk-dst-0",
					Stream:    "bk_ob_dst",
					Payload:   "ob-payload",
				}},
				SentAt: t0.Add(3 * time.Second),
				Marker: opt.Some(int64(1002)),
			},
			{
				Index:      4,
				Life:       2,
				Op:         4,
				EventIndex: 4,
				Action: BackupPreSendAction{Kind: BackupScheduleTrigger{
					Schedule: "bk_sched",
				}},
				SentAt: t0.Add(4 * time.Second),
				Marker: opt.Some(int64(1003)),
			},
		},
		Observations: []BackupObservation{
			{Kind: ArchiveObservation{
				Life:          2,
				At:            3,
				Bucket:        "bk-bucket",
				Prefix:        "run-1/",
				ObjectCount:   9,
				WatermarkLSNs: map[ids.ShardID]logentry.LSN{shardmap.GlobalID: 12, shardmap.DataShardID(1): 8},
				HighTimes:     map[ids.ShardID]backupfmt.UnixNanos{shardmap.GlobalID: backupfmt.UnixNanos(t0.UnixNano())},
				BaseLSNs:      map[ids.ShardID][]logentry.LSN{shardmap.GlobalID: {1, 5}},
			}},
			{Kind: RestoreObservation{
				Life:   2,
				At:     4,
				Target: opt.Some(backupfmt.UnixNanos(t0.UnixNano())),
				Mode:   RestoreMode{Kind: RestoreModeRestore{PausedAt: opt.Some(ids.EpochMicros(t0.UnixMicro()))}},
				Outcome: RestoreOutcome{Kind: RestorePublished{
					NewDBID:     dbID,
					RestoredDir: "/tmp/restored",
				}},
			}},
			{Kind: RestoreObservation{
				Life: 2,
				At:   5,
				Mode: RestoreMode{Kind: RestoreModeClone{PausedAt: opt.None[ids.EpochMicros]()}},
				Outcome: RestoreOutcome{Kind: RestoreRefusedGap{
					Error: "gap",
					Shard: shardmap.GlobalID,
					First: 3,
					Last:  3,
				}},
			}},
			{Kind: RestoreObservation{
				Life: 2,
				At:   6,
				Mode: RestoreMode{Kind: RestoreModeRestore{PausedAt: opt.None[ids.EpochMicros]()}},
				Outcome: RestoreOutcome{Kind: RestoreRefusedArchive{
					Error: "corrupt archive",
				}},
			}},
			{Kind: QuiesceObservation{
				Life:     2,
				StartAt:  1,
				EndAt:    opt.Some(4),
				ViaCLI:   true,
				PausedAt: opt.Some(ids.EpochMicros(t0.UnixMicro())),
			}},
		},
	}

	path := filepath.Join(t.TempDir(), "life-2.backup.json")
	if err := WriteBackupSidecarFile(path, sidecar); err != nil {
		t.Fatalf("WriteBackupSidecarFile: %v", err)
	}
	got, err := ReadBackupSidecarFile(path)
	if err != nil {
		t.Fatalf("ReadBackupSidecarFile: %v", err)
	}
	if !reflect.DeepEqual(got, sidecar) {
		t.Fatalf("sidecar round-trip mismatch:\ngot:  %+v\nwant: %+v", got, sidecar)
	}

	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"unknown top-level member", `{"life":0,"unknown":true}`},
		{"cross-variant field on archive", `{"life":0,"observations":[{"kind":"archive","target":123}]}`},
		{"unknown observation kind", `{"life":0,"observations":[{"kind":"bogus"}]}`},
		{"restore missing mode and outcome", `{"life":0,"observations":[{"kind":"restore","life":0,"at":0}]}`},
		{"restore published restore missing paused_at", `{"life":0,"observations":[{"kind":"restore","life":0,"at":0,"mode":{"kind":"restore"},"outcome":{"kind":"published","new_db_id":"019512ef-0000-7000-8000-000000000901","restored_dir":"d"}}]}`},
		{"restore deprecated quiesced tag", `{"life":0,"observations":[{"kind":"restore","life":0,"at":0,"mode":{"kind":"quiesced","paused_at":1},"outcome":{"kind":"published","new_db_id":"019512ef-0000-7000-8000-000000000901","restored_dir":"d"}}]}`},
		{"restore published clone missing paused_at", `{"life":0,"observations":[{"kind":"restore","life":0,"at":0,"mode":{"kind":"clone"},"outcome":{"kind":"published","new_db_id":"019512ef-0000-7000-8000-000000000901","restored_dir":"d"}}]}`},
		{"restore refused_gap restore with paused_at", `{"life":0,"observations":[{"kind":"restore","life":0,"at":0,"mode":{"kind":"restore","paused_at":0},"outcome":{"kind":"refused_gap","error":"g","shard":"global","first":1,"last":2}}]}`},
		{"restore refused_gap clone with paused_at", `{"life":0,"observations":[{"kind":"restore","life":0,"at":0,"mode":{"kind":"clone","paused_at":123},"outcome":{"kind":"refused_gap","error":"g","shard":"global","first":1,"last":2}}]}`},
		{"restore refused_archive restore with paused_at", `{"life":0,"observations":[{"kind":"restore","life":0,"at":0,"mode":{"kind":"restore","paused_at":123},"outcome":{"kind":"refused_archive","error":"x"}}]}`},
		{"restore refused_archive clone with paused_at", `{"life":0,"observations":[{"kind":"restore","life":0,"at":0,"mode":{"kind":"clone","paused_at":0},"outcome":{"kind":"refused_archive","error":"x"}}]}`},
		{"restore published with gap field", `{"life":0,"observations":[{"kind":"restore","life":0,"at":0,"mode":{"kind":"restore"},"outcome":{"kind":"published","new_db_id":"019512ef-0000-7000-8000-000000000901","restored_dir":"d","shard":"global"}}]}`},
		{"restore refused_gap zero first", `{"life":0,"observations":[{"kind":"restore","life":0,"at":0,"mode":{"kind":"restore"},"outcome":{"kind":"refused_gap","error":"g","shard":"global","first":0,"last":2}}]}`},
		{"restore refused_gap inverted range", `{"life":0,"observations":[{"kind":"restore","life":0,"at":0,"mode":{"kind":"restore"},"outcome":{"kind":"refused_gap","error":"g","shard":"global","first":5,"last":4}}]}`},
		{"restore published zero db id", `{"life":0,"observations":[{"kind":"restore","life":0,"at":0,"mode":{"kind":"restore"},"outcome":{"kind":"published","new_db_id":"00000000-0000-0000-0000-000000000000","restored_dir":"d"}}]}`},
		{"pre-send cross-variant field", `{"life":0,"pre_send":[{"index":0,"life":0,"op":0,"event_index":0,"action":{"kind":"schedule_trigger","schedule":"s","table":"t"}}]}`},
		{"pre-send unknown action kind", `{"life":0,"pre_send":[{"index":0,"life":0,"op":0,"event_index":0,"action":{"kind":"not_an_action"}}]}`},
		{"pre-send empty table", `{"life":0,"pre_send":[{"index":0,"life":0,"op":0,"event_index":0,"action":{"kind":"table_write","table":"","key":1,"value":"v"}}]}`},
		{"pre-send empty tenant", `{"life":0,"pre_send":[{"index":0,"life":0,"op":0,"event_index":0,"action":{"kind":"table_write","tenant":"","table":"t","key":1,"value":"v"}}]}`},
	} {
		t.Run("reject "+tc.name, func(t *testing.T) {
			if _, err := ReadBackupSidecar(strings.NewReader(tc.raw)); err == nil {
				t.Fatalf("ReadBackupSidecar accepted invalid JSON: %s", tc.raw)
			}
		})
	}

	bad := BackupSidecar{
		Life: 0,
		PreSend: []BackupPreSendRecord{
			{Index: 0, Life: 0, Op: 0, EventIndex: 0, Action: BackupPreSendAction{}},
		},
	}
	var buf bytes.Buffer
	if err := WriteBackupSidecar(&buf, bad); err == nil {
		t.Fatal("WriteBackupSidecar accepted empty action")
	}

	for _, mode := range []RestoreMode{
		{},
		{Kind: (*RestoreModeRestore)(nil)},
		{Kind: (*RestoreModeClone)(nil)},
	} {
		if err := mode.Validate(); err == nil {
			t.Fatalf("RestoreMode(%T).Validate() = nil, want error", mode.Kind)
		}
		if _, err := mode.MarshalJSON(); err == nil {
			t.Fatalf("RestoreMode(%T).MarshalJSON() = nil, want error", mode.Kind)
		}
	}
}

func TestBackupSidecarTruncationAndZeroValuePreservation(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 9, 30, 0, 0, time.UTC)
	fullEvents := []Event{
		{
			Index:  0,
			Op:     0,
			Worker: 0,
			Kind: InvokeRequestEvent{Request: Request{
				EntryPoint: EntryGRPC,
				Life:       0,
				Tenant:     opt.Some("bk-src"),
				Body:       TransactionRequest{},
			}},
		},
		{
			Index:  1,
			Op:     0,
			Worker: 0,
			Kind: StepEvent{Step: Step{
				SQL:    "SELECT v FROM bk_cfg WHERE k = $p1",
				Params: []Value{Int64Value(1)},
			}},
		},
		{
			Index:  2,
			Op:     0,
			Worker: 0,
			Kind: StepEvent{Step: Step{
				SQL:    "INSERT INTO bk_out (k, cfg_k, seen_v, label) VALUES ($p1, $p2, $p3, $p4)",
				Params: []Value{Int64Value(10), Int64Value(1), Int64Value(99), StringValue("committed-payload")},
			}},
		},
		{
			Index:  3,
			Op:     0,
			Worker: 0,
			Kind: EndRequestEvent{
				Outcome: OK,
				Finish:  opt.Some(FinishCommit),
			},
		},
	}
	sidecar := BackupSidecar{
		Life: 0,
		PreSend: []BackupPreSendRecord{{
			Index:      0,
			Life:       0,
			Op:         0,
			EventIndex: 0,
			Action: BackupPreSendAction{Kind: BackupSharedReadWrite{
				Tenant:   "bk-src",
				Table:    "bk_out",
				Key:      10,
				Value:    "committed-payload",
				RefTable: "bk_cfg",
				RefKey:   1,
			}},
			SentAt: t0,
			Marker: opt.Some(int64(5001)),
		}},
		Observations: []BackupObservation{{
			Kind: ArchiveObservation{
				Life:          0,
				At:            3,
				Bucket:        "bk-bkt",
				ObjectCount:   4,
				WatermarkLSNs: map[ids.ShardID]logentry.LSN{shardmap.DataShardID(1): 1},
			},
		}},
	}

	var fullJSONL bytes.Buffer
	if err := WriteHistory(&fullJSONL, fullEvents); err != nil {
		t.Fatalf("WriteHistory: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(fullJSONL.String(), "\n"), "\n")
	if len(lines) != 4 {
		t.Fatalf("serialized %d lines, want 4", len(lines))
	}
	roundTrippedEvents, err := ReadHistory(strings.NewReader(strings.Join(lines[:3], "\n") + "\n"))
	if err != nil {
		t.Fatalf("ReadHistory truncated prefix: %v", err)
	}
	var scBuf bytes.Buffer
	if err := WriteBackupSidecar(&scBuf, sidecar); err != nil {
		t.Fatalf("WriteBackupSidecar: %v", err)
	}
	roundTrippedSidecar, err := ReadBackupSidecar(&scBuf)
	if err != nil {
		t.Fatalf("ReadBackupSidecar: %v", err)
	}
	prefix, err := ReconstructBackupPrefix(roundTrippedEvents, roundTrippedSidecar)
	if err != nil {
		t.Fatalf("ReconstructBackupPrefix: %v", err)
	}
	if !slices.Equal(prefix.UnendedOps, []int{0}) {
		t.Fatalf("UnendedOps = %v, want [0]", prefix.UnendedOps)
	}
	op := prefix.Ops[0]
	if op.Outcome != Unknown || op.Ended != -1 {
		t.Fatalf("unended op outcome/ended = (%q, %d), want (unknown, -1)", op.Outcome, op.Ended)
	}
	tx, ok := op.Request.Transaction()
	if !ok || len(tx.Steps) != 2 {
		t.Fatalf("reconstructed tx steps = %+v (ok=%v), want 2 pre-send steps", tx, ok)
	}

	// Explicit zero values (empty Value, Key 0, RefKey 0, Marker 0) survive JSON round-trip.
	zeroRec := BackupSidecar{
		Life: 0,
		PreSend: []BackupPreSendRecord{{
			Index:      0,
			Life:       0,
			Op:         0,
			EventIndex: 0,
			Action: BackupPreSendAction{Kind: BackupSharedReadWrite{
				Tenant:   "bk-src",
				Table:    "bk_out",
				Key:      0,
				Value:    "",
				RefTable: "bk_cfg",
				RefKey:   0,
			}},
			Marker: opt.Some(int64(0)),
		}},
	}
	raw, err := json.Marshal(zeroRec)
	if err != nil {
		t.Fatal(err)
	}
	rt, err := ReadBackupSidecar(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	rw, ok := rt.PreSend[0].Action.Kind.(BackupSharedReadWrite)
	if !ok || rw.Key != 0 || rw.RefKey != 0 || rw.Value != "" {
		t.Fatalf("zero fields lost across JSON round-trip: %+v", rt.PreSend[0].Action.Kind)
	}
	if v, ok := rt.PreSend[0].Marker.Get(); !ok || v != 0 {
		t.Fatalf("Marker zero value lost across JSON round-trip: (%v, %v)", v, ok)
	}
}

func TestBackupEventEmitJSONRoundTripAndValidation(t *testing.T) {
	valid := BackupSidecar{
		Life: 0,
		PreSend: []BackupPreSendRecord{{
			Index:      0,
			Life:       0,
			Op:         1,
			EventIndex: 2,
			Action: BackupPreSendAction{Kind: BackupEventEmit{
				Tenant:  "bk-src",
				Event:   "bk_ev_log",
				Payload: "ev-payload",
			}},
			Marker: opt.Some(int64(9)),
		}},
	}
	raw, err := json.Marshal(valid)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	rt, err := ReadBackupSidecar(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("ReadBackupSidecar: %v", err)
	}
	got, ok := rt.PreSend[0].Action.Kind.(BackupEventEmit)
	if !ok || got.Tenant != "bk-src" || got.Event != "bk_ev_log" || got.Payload != "ev-payload" {
		t.Fatalf("round-trip = %#v", rt.PreSend[0].Action.Kind)
	}
	for name, bad := range map[string]string{
		"missing kind tag":    `{"tenant":"bk-src","event":"bk_ev_log","payload":"p"}`,
		"empty event":         `{"kind":"event_emit","tenant":"bk-src","event":"","payload":"p"}`,
		"empty tenant":        `{"kind":"event_emit","tenant":"","event":"bk_ev_log","payload":"p"}`,
		"cross-variant field": `{"kind":"event_emit","tenant":"bk-src","event":"bk_ev_log","stream":"bk_ev","payload":"p"}`,
	} {
		t.Run(name, func(t *testing.T) {
			var a BackupPreSendAction
			if err := json.Unmarshal([]byte(bad), &a); err == nil {
				t.Fatalf("Unmarshal(%s) succeeded, want error", bad)
			}
		})
	}
}

func TestBackupCausalPairRecordRoundTripAndValidation(t *testing.T) {
	pair := BackupCausalPairRecord{
		First: BackupTableWrite{
			Tenant: opt.Some("bk-src"),
			Table:  "bk_out",
			Key:    11,
			Value:  "cp-t0",
		},
		FirstMarker: 101,
		Second: BackupTableWrite{
			Table: "bk_cfg",
			Key:   11,
			Value: "cp-g0",
		},
		SecondMarker: 102,
	}
	sc := BackupSidecar{
		Life:        1,
		CausalPairs: []BackupCausalPairRecord{pair},
	}
	path := filepath.Join(t.TempDir(), "life-1.backup.json")
	if err := WriteBackupSidecarFile(path, sc); err != nil {
		t.Fatalf("WriteBackupSidecarFile: %v", err)
	}
	got, err := ReadBackupSidecarFile(path)
	if err != nil {
		t.Fatalf("ReadBackupSidecarFile: %v", err)
	}
	if !reflect.DeepEqual(got, sc) {
		t.Fatalf("sidecar round-trip mismatch:\ngot:  %+v\nwant: %+v", got, sc)
	}
	prefix, err := ReconstructBackupPrefix(nil, got)
	if err != nil {
		t.Fatalf("ReconstructBackupPrefix: %v", err)
	}
	if !reflect.DeepEqual(prefix.CausalPairs, sc.CausalPairs) {
		t.Fatalf("prefix CausalPairs = %+v, want %+v", prefix.CausalPairs, sc.CausalPairs)
	}

	invalid := []struct {
		name string
		pair BackupCausalPairRecord
	}{
		{
			name: "first missing tenant",
			pair: BackupCausalPairRecord{
				First:        BackupTableWrite{Table: "bk_out", Key: 11, Value: "t"},
				FirstMarker:  101,
				Second:       BackupTableWrite{Table: "bk_cfg", Key: 11, Value: "g"},
				SecondMarker: 102,
			},
		},
		{
			name: "first empty tenant",
			pair: BackupCausalPairRecord{
				First:        BackupTableWrite{Tenant: opt.Some(""), Table: "bk_out", Key: 11, Value: "t"},
				FirstMarker:  101,
				Second:       BackupTableWrite{Table: "bk_cfg", Key: 11, Value: "g"},
				SecondMarker: 102,
			},
		},
		{
			name: "second has tenant",
			pair: BackupCausalPairRecord{
				First:        BackupTableWrite{Tenant: opt.Some("bk-src"), Table: "bk_out", Key: 11, Value: "t"},
				FirstMarker:  101,
				Second:       BackupTableWrite{Tenant: opt.Some("bk-src"), Table: "bk_cfg", Key: 11, Value: "g"},
				SecondMarker: 102,
			},
		},
		{
			name: "empty first table",
			pair: BackupCausalPairRecord{
				First:        BackupTableWrite{Tenant: opt.Some("bk-src"), Table: "", Key: 11, Value: "t"},
				FirstMarker:  101,
				Second:       BackupTableWrite{Table: "bk_cfg", Key: 11, Value: "g"},
				SecondMarker: 102,
			},
		},
		{
			name: "empty second table",
			pair: BackupCausalPairRecord{
				First:        BackupTableWrite{Tenant: opt.Some("bk-src"), Table: "bk_out", Key: 11, Value: "t"},
				FirstMarker:  101,
				Second:       BackupTableWrite{Table: "", Key: 11, Value: "g"},
				SecondMarker: 102,
			},
		},
		{
			name: "zero first marker",
			pair: BackupCausalPairRecord{
				First:        BackupTableWrite{Tenant: opt.Some("bk-src"), Table: "bk_out", Key: 11, Value: "t"},
				FirstMarker:  0,
				Second:       BackupTableWrite{Table: "bk_cfg", Key: 11, Value: "g"},
				SecondMarker: 102,
			},
		},
		{
			name: "zero second marker",
			pair: BackupCausalPairRecord{
				First:        BackupTableWrite{Tenant: opt.Some("bk-src"), Table: "bk_out", Key: 11, Value: "t"},
				FirstMarker:  101,
				Second:       BackupTableWrite{Table: "bk_cfg", Key: 11, Value: "g"},
				SecondMarker: 0,
			},
		},
	}
	for _, tc := range invalid {
		t.Run("reject "+tc.name, func(t *testing.T) {
			bad := BackupSidecar{Life: 1, CausalPairs: []BackupCausalPairRecord{tc.pair}}
			var buf bytes.Buffer
			if err := WriteBackupSidecar(&buf, bad); err == nil {
				t.Fatalf("WriteBackupSidecar accepted invalid causal pair %+v", tc.pair)
			}
			if _, err := ReconstructBackupPrefix(nil, bad); err == nil {
				t.Fatalf("ReconstructBackupPrefix accepted invalid causal pair %+v", tc.pair)
			}
		})
	}
	t.Run("reject unknown member", func(t *testing.T) {
		raw := `{"life":1,"causal_pairs":[{"first":{"tenant":"bk-src","table":"bk_out","key":11,"value":"t"},"first_marker":101,"second":{"table":"bk_cfg","key":11,"value":"g"},"second_marker":102,"extra":true}]}`
		if _, err := ReadBackupSidecar(strings.NewReader(raw)); err == nil {
			t.Fatalf("ReadBackupSidecar accepted unknown causal pair member: %s", raw)
		}
	})
}
