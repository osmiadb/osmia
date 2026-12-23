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
				Action:     BackupActionSharedReadWrite,
				Tenant:     "bk-src",
				Table:      "bk_out",
				Key:        42,
				Value:      opt.Some("expected-v1"),
				RefTable:   opt.Some("bk_cfg"),
				RefKey:     opt.Some(int64(7)),
				SentAt:     t0,
				Marker:     opt.Some(int64(1001)),
			},
			{
				Index:      1,
				Life:       2,
				Op:         1,
				EventIndex: 2,
				Action:     BackupActionOutboxEmit,
				Tenant:     "bk-src",
				Stream:     opt.Some("bk_ob_dst"),
				SentAt:     t0.Add(time.Second),
				Marker:     opt.Some(int64(1002)),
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
				Life:        2,
				At:          4,
				Target:      opt.Some(backupfmt.UnixNanos(t0.UnixNano())),
				Quiesce:     true,
				NewDBID:     opt.Some(dbID),
				RestoredDir: "/tmp/restored",
				PausedAt:    opt.Some(ids.EpochMicros(t0.UnixMicro())),
			}},
			{Kind: RestoreObservation{
				Life:         2,
				At:           5,
				RefusedError: opt.Some("gap"),
				GapShard:     opt.Some(shardmap.GlobalID),
				GapFirst:     opt.Some(logentry.LSN(3)),
				GapLast:      opt.Some(logentry.LSN(3)),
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

	if _, err := ReadBackupSidecar(strings.NewReader(`{"life":0,"unknown":true}`)); err == nil {
		t.Fatal("ReadBackupSidecar accepted unknown top-level member")
	}
	if _, err := ReadBackupSidecar(strings.NewReader(`{"life":0,"observations":[{"kind":"archive","target":123}]}`)); err == nil {
		t.Fatal("ReadBackupSidecar accepted cross-variant field on archive observation")
	}
	if _, err := ReadBackupSidecar(strings.NewReader(`{"life":0,"observations":[{"kind":"bogus"}]}`)); err == nil {
		t.Fatal("ReadBackupSidecar accepted unknown observation kind")
	}
	bad := BackupSidecar{
		Life: 0,
		PreSend: []BackupPreSendRecord{
			{Index: 0, Life: 0, Op: 0, EventIndex: 0, Action: "not_an_action"},
		},
	}
	var buf bytes.Buffer
	if err := WriteBackupSidecar(&buf, bad); err == nil {
		t.Fatal("WriteBackupSidecar accepted invalid action kind")
	}
}

func TestBackupCrashBeforeReplyPrefixReplayCatchesCorruptedWAL(t *testing.T) {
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
			Action:     BackupActionSharedReadWrite,
			Tenant:     "bk-src",
			Table:      "bk_out",
			Key:        10,
			Value:      opt.Some("committed-payload"),
			RefTable:   opt.Some("bk_cfg"),
			RefKey:     opt.Some(int64(1)),
			SentAt:     t0,
			Marker:     opt.Some(int64(5001)),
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

	// Simulate commit -> crash before reply by serializing the full event stream,
	// truncating before the EndRequest line, and round-tripping both JSON artifacts.
	var fullJSONL bytes.Buffer
	if err := WriteHistory(&fullJSONL, fullEvents); err != nil {
		t.Fatalf("WriteHistory: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(fullJSONL.String(), "\n"), "\n")
	if len(lines) != 4 {
		t.Fatalf("serialized %d lines, want 4", len(lines))
	}
	truncatedJSONL := strings.Join(lines[:3], "\n") + "\n"
	roundTrippedEvents, err := ReadHistory(strings.NewReader(truncatedJSONL))
	if err != nil {
		t.Fatalf("ReadHistory truncated prefix: %v", err)
	}
	if len(roundTrippedEvents) != 3 {
		t.Fatalf("round-tripped %d events, want 3 (no EndRequest)", len(roundTrippedEvents))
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
	if got := tx.Steps[1].Params[3].String; got == nil || *got != "committed-payload" {
		t.Fatalf("reconstructed step payload = %v, want committed-payload", got)
	}

	// Minimal oracle replay checking pre-send expectations against committed WAL
	// entries: must accept the matching entry and catch a deliberately corrupted
	// WAL value even with EndRequest absent from the event stream.
	verifyWAL := func(walEntries []logentry.Entry) []string {
		var violations []string
		for _, pre := range prefix.PreSendByOp[0] {
			wantVal, _ := pre.Value.Get()
			found := false
			for _, e := range walEntries {
				for _, mut := range e.Mutations {
					put, ok := mut.(logentry.TablePut)
					if !ok || string(put.Key) != pre.Table+"/10" {
						continue
					}
					found = true
					if string(put.Value) != wantVal {
						violations = append(violations, "OP-2: WAL value mismatch for unended op 0")
					}
				}
			}
			if !found {
				violations = append(violations, "OP-2: committed WAL entry missing for unended op 0")
			}
		}
		return violations
	}

	goodWAL := []logentry.Entry{{
		LSN:        1,
		LeaderTime: t0,
		Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("bk_out/10"), Value: []byte("committed-payload")}},
	}}
	if vs := verifyWAL(goodWAL); len(vs) != 0 {
		t.Fatalf("good WAL produced unexpected violations: %v", vs)
	}

	corruptedWAL := []logentry.Entry{{
		LSN:        1,
		LeaderTime: t0,
		Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("bk_out/10"), Value: []byte("corrupted-payload")}},
	}}
	if vs := verifyWAL(corruptedWAL); len(vs) != 1 || !strings.Contains(vs[0], "OP-2") {
		t.Fatalf("corrupted WAL violations = %v, want OP-2 mismatch", vs)
	}

	// Ensure marshaled sidecar preserves explicit opt.Val zero values.
	zeroRec := BackupSidecar{
		Life: 0,
		PreSend: []BackupPreSendRecord{{
			Index:      0,
			Life:       0,
			Op:         0,
			EventIndex: 0,
			Action:     BackupActionWrite,
			RefKey:     opt.Some(int64(0)),
			Marker:     opt.Some(int64(0)),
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
	if v, ok := rt.PreSend[0].RefKey.Get(); !ok || v != 0 {
		t.Fatalf("RefKey zero value lost across JSON round-trip: (%v, %v)", v, ok)
	}
	if v, ok := rt.PreSend[0].Marker.Get(); !ok || v != 0 {
		t.Fatalf("Marker zero value lost across JSON round-trip: (%v, %v)", v, ok)
	}
}
