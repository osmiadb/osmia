package backupcheck_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/test/harness/check/backupcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func mustCol(t *testing.T, tbl *catalog.Table, name string, typ types.Type) catalog.ColumnID {
	t.Helper()
	vn, err := types.ParseName("column", name)
	if err != nil {
		t.Fatal(err)
	}
	id, err := tbl.AddColumn(vn.String(), typ)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustEventCol(t *testing.T, es *catalog.EventSchema, name string, typ types.Type) catalog.ColumnID {
	t.Helper()
	vn, err := types.ParseName("column", name)
	if err != nil {
		t.Fatal(err)
	}
	id, err := es.AddColumn(vn.String(), typ)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustDescPut(t *testing.T, d catalog.Descriptor) logentry.Mutation {
	t.Helper()
	val, err := catalog.EncodeDescriptor(d)
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: catalog.DescriptorKey(d.Object().ID), Value: val}
}

func mustNamePut(t *testing.T, name string, target catalog.NameTarget) logentry.Mutation {
	t.Helper()
	val, err := catalog.EncodeNameTarget(target)
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: keyspace.NameKey(catalog.PublicID, name), Value: val}
}

func mustRowPut(t *testing.T, tbl *catalog.Table, vals []types.Value) logentry.TablePut {
	t.Helper()
	row, err := codec.Encode(codec.Prepare(catalog.TableRef{Def: tbl}), vals)
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: row.Key(), Value: row.Value()}
}

type preSendFixture struct {
	t0          time.Time
	layout      sqlmodel.TenantLayout
	src         string
	dst         string
	srcShard    ids.ShardID
	baseTypeID  ids.TenantTypeID
	cfgTbl      *catalog.Table
	outTbl      *catalog.Table
	markerTbl   *catalog.Table
	tnMarkerTbl *catalog.Table
	evStream    *catalog.Stream
	obStream    *catalog.Stream
	sched       *catalog.Schedule
	catalogMuts []logentry.Mutation
}

func newPreSendFixture(t *testing.T) preSendFixture {
	t.Helper()
	t0 := time.Date(2026, 6, 1, 9, 30, 0, 0, time.UTC)
	layout := sqlmodel.DefaultTenantLayout()
	src, dst, srcShard, _ := workload.BackupTenantPair(layout)
	baseTypeID := layout.Base()
	tenantType := types.NominalOf(types.NominalTarget{
		ID:       ids.ObjectID(baseTypeID),
		Schema:   catalog.PublicName,
		Name:     "h_tenant",
		IsTenant: true,
	}, types.Of(types.String))

	cfgTbl := catalog.NewTable(10)
	cfgTbl.KeyVersion = catalog.NewTableKeyVersion
	cfgK := mustCol(t, cfgTbl, "k", types.Of(types.Int64))
	mustCol(t, cfgTbl, "v", types.Of(types.Int64))
	mustCol(t, cfgTbl, "label", types.Of(types.String))
	if err := cfgTbl.SetPrimaryKey("bk_cfg_pk", []catalog.ColumnID{cfgK}); err != nil {
		t.Fatal(err)
	}

	outTbl := catalog.NewTable(11)
	outTbl.KeyVersion = catalog.NewTableKeyVersion
	outG := mustCol(t, outTbl, "g", tenantType)
	outK := mustCol(t, outTbl, "k", types.Of(types.Int64))
	mustCol(t, outTbl, "cfg_k", types.Of(types.Int64))
	mustCol(t, outTbl, "seen_v", types.Of(types.Int64))
	mustCol(t, outTbl, "label", types.Of(types.String))
	outTbl.TenantColumn = outG
	outTbl.TenantType = baseTypeID
	if err := outTbl.SetPrimaryKey("bk_out_pk", []catalog.ColumnID{outK}); err != nil {
		t.Fatal(err)
	}

	markerTbl := catalog.NewTable(12)
	markerTbl.KeyVersion = catalog.NewTableKeyVersion
	mkID := mustCol(t, markerTbl, "id", types.Of(types.Int64))
	if err := markerTbl.SetPrimaryKey("marker_pk", []catalog.ColumnID{mkID}); err != nil {
		t.Fatal(err)
	}

	tnMarkerTbl := catalog.NewTable(13)
	tnMarkerTbl.KeyVersion = catalog.NewTableKeyVersion
	tnMkG := mustCol(t, tnMarkerTbl, "g", tenantType)
	tnMkID := mustCol(t, tnMarkerTbl, "id", types.Of(types.Int64))
	tnMarkerTbl.TenantColumn = tnMkG
	tnMarkerTbl.TenantType = baseTypeID
	if err := tnMarkerTbl.SetPrimaryKey("tn_marker_pk", []catalog.ColumnID{tnMkID}); err != nil {
		t.Fatal(err)
	}

	evStream := catalog.NewStream(14)
	evG := mustEventCol(t, &evStream.Schema, "g", tenantType)
	mustEventCol(t, &evStream.Schema, "type", types.Of(types.String))
	mustEventCol(t, &evStream.Schema, "payload", types.Of(types.Bytes))
	evStream.Schema.TenantColumn = evG
	evStream.Schema.TenantType = baseTypeID

	obStream := catalog.NewStream(15)
	obG := mustEventCol(t, &obStream.Schema, "g", tenantType)
	mustEventCol(t, &obStream.Schema, "type", types.Of(types.String))
	mustEventCol(t, &obStream.Schema, "payload", types.Of(types.Bytes))
	obStream.Schema.TenantColumn = obG
	obStream.Schema.TenantType = baseTypeID

	sched := &catalog.Schedule{
		ID:           16,
		Cron:         "* * * * *",
		TimeZone:     "UTC",
		Anchor:       catalog.CommitTimeAt(ids.EpochMicrosOf(t0)),
		MaxSizeBytes: 64 << 20,
		DeliveryPolicy: catalog.DeliveryPolicy{
			MaxInflight:   opt.Some[uint64](1),
			AckWait:       workload.Micros(5 * time.Second),
			MaxDeliver:    2,
			MaxDefer:      10,
			RetryDelayMin: workload.Micros(time.Second),
			RetryDelayMax: workload.Micros(2 * time.Second),
		},
	}

	catalogMuts := []logentry.Mutation{
		mustDescPut(t, cfgTbl), mustNamePut(t, workload.BackupSharedTable, cfgTbl.Object()),
		mustDescPut(t, outTbl), mustNamePut(t, workload.BackupTenantOutTable, outTbl.Object()),
		mustDescPut(t, markerTbl), mustNamePut(t, workload.MarkerTable, markerTbl.Object()),
		mustDescPut(t, tnMarkerTbl), mustNamePut(t, workload.TenantMarkerTable, tnMarkerTbl.Object()),
		mustDescPut(t, evStream), mustNamePut(t, workload.BackupStream, evStream.Object()),
		mustDescPut(t, obStream), mustNamePut(t, workload.BackupOutboxStream, obStream.Object()),
		mustDescPut(t, sched), mustNamePut(t, workload.BackupSchedule, sched.Object()),
	}

	return preSendFixture{
		t0:          t0,
		layout:      layout,
		src:         src,
		dst:         dst,
		srcShard:    srcShard,
		baseTypeID:  baseTypeID,
		cfgTbl:      cfgTbl,
		outTbl:      outTbl,
		markerTbl:   markerTbl,
		tnMarkerTbl: tnMarkerTbl,
		evStream:    evStream,
		obStream:    obStream,
		sched:       sched,
		catalogMuts: catalogMuts,
	}
}

type preSendFaults struct {
	omitMarker5001 bool
	outLabel       string
	cfgLabel       string
	evPayload      string
	obPayload      string
	omitTick       bool
}

func TestCheckPreSendCrashBeforeReplyCatchesCorruptedWAL(t *testing.T) {
	fx := newPreSendFixture(t)

	// Simulate commit -> crash before reply (EndRequest absent) -> JSONL truncation -> sidecar JSON round-trip.
	fullEvents := []history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Life: 0, Tenant: opt.Some(fx.src), Body: history.TransactionRequest{}}}},
		{Index: 1, Op: 0, Worker: 0, Kind: history.StepEvent{Step: history.Step{SQL: "SELECT v FROM bk_cfg WHERE k = $p1", Params: []history.Value{history.Int64Value(0)}}}},
		{Index: 2, Op: 0, Worker: 0, Kind: history.StepEvent{Step: history.Step{SQL: "INSERT INTO bk_out (k, cfg_k, seen_v, label) VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{history.Int64Value(0), history.Int64Value(0), history.Int64Value(99), history.StringValue("")}}}},
		{Index: 3, Op: 0, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.OK, Finish: opt.Some(history.FinishCommit)}},
	}
	var fullJSONL bytes.Buffer
	if err := history.WriteHistory(&fullJSONL, fullEvents); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(fullJSONL.String(), "\n"), "\n")
	truncatedEvents, err := history.ReadHistory(strings.NewReader(strings.Join(lines[:3], "\n") + "\n"))
	if err != nil {
		t.Fatal(err)
	}

	sidecar := history.BackupSidecar{
		Life: 0,
		PreSend: []history.BackupPreSendRecord{
			{
				Index: 0, Life: 0, Op: 0, EventIndex: 0, SentAt: fx.t0,
				Action: history.BackupPreSendAction{Kind: history.BackupSharedReadWrite{
					Tenant: fx.src, Table: workload.BackupTenantOutTable, Key: 0, Value: "", RefTable: workload.BackupSharedTable, RefKey: 0,
				}},
				Marker: opt.Some(int64(0)),
			},
			{
				Index: 1, Life: 0, Op: 1, EventIndex: 3, SentAt: fx.t0,
				Action: history.BackupPreSendAction{Kind: history.BackupTableWrite{
					Table: workload.BackupSharedTable, Key: 1, Value: "cfg-v1",
				}},
				Marker: opt.Some(int64(5001)),
			},
			{
				Index: 2, Life: 0, Op: 2, EventIndex: 4, SentAt: fx.t0,
				Action: history.BackupPreSendAction{Kind: history.BackupStreamEmit{
					Tenant: fx.src, Stream: workload.BackupStream, Payload: "ev-payload",
				}},
				Marker: opt.Some(int64(5002)),
			},
			{
				Index: 3, Life: 0, Op: 3, EventIndex: 5, SentAt: fx.t0,
				Action: history.BackupPreSendAction{Kind: history.BackupOutboxEmit{
					Tenant: fx.src, DstTenant: fx.dst, Stream: workload.BackupOutboxStream, Payload: "ob-payload",
				}},
				Marker: opt.Some(int64(5003)),
			},
			{
				Index: 4, Life: 0, Op: 4, EventIndex: 6, SentAt: fx.t0,
				Action: history.BackupPreSendAction{Kind: history.BackupScheduleTrigger{
					Schedule: workload.BackupSchedule,
				}},
				Marker: opt.Some(int64(5004)),
			},
		},
	}
	var scBuf bytes.Buffer
	if err := history.WriteBackupSidecar(&scBuf, sidecar); err != nil {
		t.Fatal(err)
	}
	rtSidecar, err := history.ReadBackupSidecar(&scBuf)
	if err != nil {
		t.Fatal(err)
	}
	prefix, err := history.ReconstructBackupPrefix(truncatedEvents, rtSidecar)
	if err != nil {
		t.Fatal(err)
	}

	buildEntries := func(faults preSendFaults) []backupcheck.PreSendEntry {
		evCols, err := codec.EncodeEventColumns(fx.evStream.Schema.Columns, []types.Value{
			types.StringValue(fx.src), types.StringValue("bk.job"), types.BytesValue(faults.evPayload),
		})
		if err != nil {
			t.Fatal(err)
		}
		evBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{
			EventID:      [16]byte{1},
			Seq:          1,
			EmittedAt:    ids.EpochMicrosOf(fx.t0),
			VisibleAt:    ids.EpochMicrosOf(fx.t0),
			HasTenant:    true,
			TenantTypeID: fx.baseTypeID,
			Tenant:       fx.src,
			Payload:      logentry.NewEventBytes(evCols),
		})
		if err != nil {
			t.Fatal(err)
		}
		obCols, err := codec.EncodeEventColumns(fx.obStream.Schema.Columns, []types.Value{
			types.StringValue(fx.dst), types.StringValue("bk.ob"), types.BytesValue(faults.obPayload),
		})
		if err != nil {
			t.Fatal(err)
		}
		obHour, ok := outboxkey.OutboxHour(ids.StampOf(fx.t0))
		if !ok {
			t.Fatal("OutboxHour returned false")
		}
		obKey, err := outboxkey.OutboxPayloadKey(
			obHour,
			outboxkey.OutboxGroup{Src: fx.layout.Keyspace(fx.src), Dst: fx.layout.Keyspace(fx.dst), Target: fx.obStream.ID},
			outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1, EmitOrdinal: 0},
		)
		if err != nil {
			t.Fatal(err)
		}
		obVal, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{
			EventID:         [16]byte{2},
			EmittedAtMicros: ids.StampOf(fx.t0),
			CatalogVersion:  1,
			OriginShardID:   fx.srcShard,
			Columns:         obCols,
		})
		if err != nil {
			t.Fatal(err)
		}
		tickBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{
			EventID:     [16]byte{3},
			Seq:         1,
			EmittedAt:   ids.EpochMicrosOf(fx.t0),
			VisibleAt:   ids.EpochMicrosOf(fx.t0),
			HasTick:     true,
			ScheduledAt: fx.t0.UnixMicro(),
			Trigger:     logentry.TickManual,
		})
		if err != nil {
			t.Fatal(err)
		}
		globalMuts := []logentry.Mutation{
			mustRowPut(t, fx.cfgTbl, []types.Value{types.Int64Value(1), types.Int64Value(99), types.StringValue(faults.cfgLabel)}),
		}
		if !faults.omitMarker5001 {
			globalMuts = append(globalMuts, mustRowPut(t, fx.markerTbl, []types.Value{types.Int64Value(5001)}))
		}
		if !faults.omitTick {
			globalMuts = append(globalMuts, logentry.StreamAppend{Stream: fx.sched.ID, Events: [][]byte{tickBytes}})
		}
		globalMuts = append(globalMuts, mustRowPut(t, fx.markerTbl, []types.Value{types.Int64Value(5004)}))
		return []backupcheck.PreSendEntry{
			{Shard: shardmap.MetaID, Time: backupfmt.UnixNanos(fx.t0.UnixNano()), Entry: logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(fx.t0), Mutations: fx.catalogMuts}},
			{Shard: shardmap.GlobalID, Time: backupfmt.UnixNanos(fx.t0.UnixNano()), Entry: logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(fx.t0), Mutations: globalMuts}},
			{Shard: fx.srcShard, Time: backupfmt.UnixNanos(fx.t0.UnixNano()), Entry: logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(fx.t0), Mutations: []logentry.Mutation{
				mustRowPut(t, fx.outTbl, []types.Value{types.StringValue(fx.src), types.Int64Value(0), types.Int64Value(0), types.Int64Value(99), types.StringValue(faults.outLabel)}),
				mustRowPut(t, fx.tnMarkerTbl, []types.Value{types.StringValue(fx.src), types.Int64Value(0)}),
				logentry.StreamAppend{Stream: fx.evStream.ID, Events: [][]byte{evBytes}},
				mustRowPut(t, fx.tnMarkerTbl, []types.Value{types.StringValue(fx.src), types.Int64Value(5002)}),
				logentry.TablePut{Key: obKey, Value: obVal},
				mustRowPut(t, fx.tnMarkerTbl, []types.Value{types.StringValue(fx.src), types.Int64Value(5003)}),
			}}},
		}
	}

	clean := preSendFaults{cfgLabel: "cfg-v1", evPayload: "ev-payload", obPayload: "ob-payload"}
	var goodFindings checkcore.Findings
	if err := backupcheck.CheckPreSend(backupcheck.PreSendInput{
		Prefix:   prefix,
		Layout:   fx.layout,
		Entries:  buildEntries(clean),
		CutTime:  opt.Some(backupfmt.UnixNanos(fx.t0.UnixNano())),
		Findings: &goodFindings,
	}); err != nil {
		t.Fatalf("CheckPreSend(good): %v", err)
	}
	if vs := goodFindings.Violations(); len(vs) != 0 {
		t.Fatalf("CheckPreSend(good) reported unexpected violations: %+v", vs)
	}

	for _, tc := range []struct {
		name   string
		mutate func(*preSendFaults)
		want   string
	}{
		{"marker", func(f *preSendFaults) { f.omitMarker5001 = true }, "marker 5001"},
		{"shared_read_write", func(f *preSendFaults) { f.outLabel = "corrupted-value" }, "shared_read_write"},
		{"table_write", func(f *preSendFaults) { f.cfgLabel = "cfg-corrupted" }, "table_write"},
		{"stream_emit", func(f *preSendFaults) { f.evPayload = "ev-corrupted" }, "stream_emit"},
		{"outbox_emit", func(f *preSendFaults) { f.obPayload = "ob-corrupted" }, "outbox_emit"},
		{"schedule_trigger", func(f *preSendFaults) { f.omitTick = true }, "schedule_trigger"},
	} {
		t.Run("corrupted_"+tc.name, func(t *testing.T) {
			faults := clean
			tc.mutate(&faults)
			var badFindings checkcore.Findings
			if err := backupcheck.CheckPreSend(backupcheck.PreSendInput{
				Prefix:   prefix,
				Layout:   fx.layout,
				Entries:  buildEntries(faults),
				CutTime:  opt.Some(backupfmt.UnixNanos(fx.t0.UnixNano())),
				Findings: &badFindings,
			}); err != nil {
				t.Fatalf("CheckPreSend(%s): %v", tc.name, err)
			}
			vs := badFindings.Violations()
			if len(vs) != 1 || vs[0].Invariant != "OP-2" || !strings.Contains(vs[0].Message, tc.want) {
				t.Fatalf("CheckPreSend(%s) violations = %+v, want 1 OP-2 containing %q", tc.name, vs, tc.want)
			}
		})
	}
}

func TestCheckPreSendUnendedOpOutcomes(t *testing.T) {
	fx := newPreSendFixture(t)
	buildPrefix := func(okEnded bool) history.BackupPrefix {
		op := history.Op{ID: 0, Outcome: history.Unknown, Ended: -1}
		var unended []int
		if okEnded {
			op.Outcome = history.OK
			op.Ended = 1
		} else {
			unended = []int{0}
		}
		return history.BackupPrefix{
			Ops:        []history.Op{op},
			UnendedOps: unended,
			PreSendByOp: map[int][]history.BackupPreSendRecord{
				0: {{
					Index: 0, Life: 0, Op: 0, EventIndex: 0, SentAt: fx.t0,
					Action: history.BackupPreSendAction{Kind: history.BackupSharedReadWrite{
						Tenant: fx.src, Table: workload.BackupTenantOutTable, Key: 0, Value: "u-v1", RefTable: workload.BackupSharedTable, RefKey: 1,
					}},
					Marker: opt.Some(int64(5010)),
				}},
			},
		}
	}

	for _, tc := range []struct {
		name      string
		okEnded   bool
		hasMarker bool
		dataLabel opt.Val[string]
		wantMsg   string
	}{
		{"crash_before_commit_both_absent", false, false, opt.None[string](), ""},
		{"partial_marker_only", false, true, opt.None[string](), "shared_read_write"},
		{"partial_data_only", false, false, opt.Some("u-v1"), "marker 5010"},
		{"partial_marker_with_mismatched_data", false, true, opt.Some("wrong"), "shared_read_write"},
		{"crash_after_commit_both_present", false, true, opt.Some("u-v1"), ""},
		{"ok_ended_both_absent_fails", true, false, opt.None[string](), "shared_read_write"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var muts []logentry.Mutation
			if tc.hasMarker {
				muts = append(muts, mustRowPut(t, fx.tnMarkerTbl, []types.Value{types.StringValue(fx.src), types.Int64Value(5010)}))
			}
			if lbl, ok := tc.dataLabel.Get(); ok {
				muts = append(muts, mustRowPut(t, fx.outTbl, []types.Value{types.StringValue(fx.src), types.Int64Value(0), types.Int64Value(1), types.Int64Value(99), types.StringValue(lbl)}))
			}
			entries := []backupcheck.PreSendEntry{
				{Shard: shardmap.MetaID, Time: backupfmt.UnixNanos(fx.t0.UnixNano()), Entry: logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(fx.t0), Mutations: fx.catalogMuts}},
				{Shard: fx.srcShard, Time: backupfmt.UnixNanos(fx.t0.UnixNano()), Entry: logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(fx.t0), Mutations: muts}},
			}
			var f checkcore.Findings
			if err := backupcheck.CheckPreSend(backupcheck.PreSendInput{
				Prefix:   buildPrefix(tc.okEnded),
				Layout:   fx.layout,
				Entries:  entries,
				CutTime:  opt.Some(backupfmt.UnixNanos(fx.t0.UnixNano())),
				Findings: &f,
			}); err != nil {
				t.Fatalf("CheckPreSend: %v", err)
			}
			vs := f.Violations()
			if tc.wantMsg == "" {
				if len(vs) != 0 {
					t.Fatalf("unexpected violations: %+v", vs)
				}
				return
			}
			if !slices.ContainsFunc(vs, func(v history.Violation) bool {
				return v.Invariant == "OP-2" && strings.Contains(v.Message, tc.wantMsg)
			}) {
				t.Fatalf("violations = %+v, want OP-2 containing %q", vs, tc.wantMsg)
			}
		})
	}
}

func TestCheckPreSendManualTriggerPerEntryPairing(t *testing.T) {
	fx := newPreSendFixture(t)
	encodeTick := func(id byte, seq ids.StreamSeq) []byte {
		t.Helper()
		b, err := logentry.EncodeStreamEvent(logentry.StreamEvent{
			EventID:     [16]byte{id},
			Seq:         seq,
			EmittedAt:   ids.EpochMicrosOf(fx.t0),
			VisibleAt:   ids.EpochMicrosOf(fx.t0),
			HasTick:     true,
			ScheduledAt: fx.t0.UnixMicro(),
			Trigger:     logentry.TickManual,
		})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	checkCase := func(t *testing.T, prefix history.BackupPrefix, globalEntries [][]logentry.Mutation) []history.Violation {
		t.Helper()
		entries := []backupcheck.PreSendEntry{
			{Shard: shardmap.MetaID, Time: backupfmt.UnixNanos(fx.t0.UnixNano()), Entry: logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(fx.t0), Mutations: fx.catalogMuts}},
		}
		for i, muts := range globalEntries {
			entries = append(entries, backupcheck.PreSendEntry{
				Shard: shardmap.GlobalID,
				Time:  backupfmt.UnixNanos(fx.t0.UnixNano()),
				Entry: logentry.Entry{LSN: logentry.LSN(i + 1), LeaderTime: ids.StampOf(fx.t0), Mutations: muts},
			})
		}
		var f checkcore.Findings
		if err := backupcheck.CheckPreSend(backupcheck.PreSendInput{
			Prefix:   prefix,
			Layout:   fx.layout,
			Entries:  entries,
			CutTime:  opt.Some(backupfmt.UnixNanos(fx.t0.UnixNano())),
			Findings: &f,
		}); err != nil {
			t.Fatalf("CheckPreSend: %v", err)
		}
		return f.Violations()
	}
	twoTriggerPrefix := func(op1OK bool, op1Marker opt.Val[int64], op2OK bool, op2Marker opt.Val[int64]) history.BackupPrefix {
		op0 := history.Op{ID: 0, Outcome: history.OK, Ended: 1}
		if !op1OK {
			op0 = history.Op{ID: 0, Outcome: history.Unknown, Ended: -1}
		}
		op1 := history.Op{ID: 1, Outcome: history.Unknown, Ended: -1}
		var unended []int
		if !op1OK {
			unended = append(unended, 0)
		}
		if op2OK {
			op1.Outcome = history.OK
			op1.Ended = 3
		} else {
			unended = append(unended, 1)
		}
		return history.BackupPrefix{
			Ops:        []history.Op{op0, op1},
			UnendedOps: unended,
			PreSendByOp: map[int][]history.BackupPreSendRecord{
				0: {{
					Index: 0, Life: 0, Op: 0, EventIndex: 0, SentAt: fx.t0,
					Action: history.BackupPreSendAction{Kind: history.BackupScheduleTrigger{Schedule: workload.BackupSchedule}},
					Marker: op1Marker,
				}},
				1: {{
					Index: 1, Life: 0, Op: 1, EventIndex: 2, SentAt: fx.t0,
					Action: history.BackupPreSendAction{Kind: history.BackupScheduleTrigger{Schedule: workload.BackupSchedule}},
					Marker: op2Marker,
				}},
			},
		}
	}

	tick1 := encodeTick(10, 1)
	tick2 := encodeTick(11, 2)
	entry1 := []logentry.Mutation{
		logentry.StreamAppend{Stream: fx.sched.ID, Events: [][]byte{tick1}},
		mustRowPut(t, fx.markerTbl, []types.Value{types.Int64Value(5004)}),
	}

	for _, tc := range []struct {
		name      string
		prefix    history.BackupPrefix
		entries   [][]logentry.Mutation
		wantCount int
		wantMsg   string
	}{
		{
			name:      "two_triggers_earlier_ok_second_unended_neither_present",
			prefix:    twoTriggerPrefix(true, opt.Some(int64(5004)), false, opt.Some(int64(5005))),
			entries:   [][]logentry.Mutation{entry1},
			wantCount: 0,
		},
		{
			name:   "two_triggers_earlier_ok_second_unended_marker_without_tick",
			prefix: twoTriggerPrefix(true, opt.Some(int64(5004)), false, opt.Some(int64(5005))),
			entries: [][]logentry.Mutation{
				entry1,
				{mustRowPut(t, fx.markerTbl, []types.Value{types.Int64Value(5005)})},
			},
			wantCount: 1,
			wantMsg:   "pre-send op 1 schedule_trigger",
		},
		{
			name:   "two_triggers_earlier_ok_second_ok_marker_without_tick",
			prefix: twoTriggerPrefix(true, opt.Some(int64(5004)), true, opt.Some(int64(5005))),
			entries: [][]logentry.Mutation{
				entry1,
				{mustRowPut(t, fx.markerTbl, []types.Value{types.Int64Value(5005)})},
			},
			wantCount: 1,
			wantMsg:   "pre-send op 1 schedule_trigger",
		},
		{
			name:   "two_triggers_earlier_ok_second_unended_tick_without_marker",
			prefix: twoTriggerPrefix(true, opt.Some(int64(5004)), false, opt.Some(int64(5005))),
			entries: [][]logentry.Mutation{
				entry1,
				{logentry.StreamAppend{Stream: fx.sched.ID, Events: [][]byte{tick2}}},
			},
			wantCount: 1,
			wantMsg:   "without a marker",
		},
		{
			name:      "two_triggers_earlier_ok_second_ok_markerless_neither_present",
			prefix:    twoTriggerPrefix(true, opt.Some(int64(5004)), true, opt.None[int64]()),
			entries:   [][]logentry.Mutation{entry1},
			wantCount: 1,
			wantMsg:   "pre-send op 1 schedule_trigger",
		},
		{
			name:   "two_triggers_markerless_ok_does_not_mask_unended_marker_without_tick",
			prefix: twoTriggerPrefix(false, opt.Some(int64(5004)), true, opt.None[int64]()),
			entries: [][]logentry.Mutation{
				{mustRowPut(t, fx.markerTbl, []types.Value{types.Int64Value(5004)})},
				{logentry.StreamAppend{Stream: fx.sched.ID, Events: [][]byte{tick2}}},
			},
			wantCount: 1,
			wantMsg:   "pre-send op 0 schedule_trigger",
		},
		{
			name: "single_trigger_unended_tick_without_marker",
			prefix: history.BackupPrefix{
				Ops:        []history.Op{{ID: 0, Outcome: history.Unknown, Ended: -1}},
				UnendedOps: []int{0},
				PreSendByOp: map[int][]history.BackupPreSendRecord{
					0: {{
						Index: 0, Life: 0, Op: 0, EventIndex: 0, SentAt: fx.t0,
						Action: history.BackupPreSendAction{Kind: history.BackupScheduleTrigger{Schedule: workload.BackupSchedule}},
						Marker: opt.Some(int64(5004)),
					}},
				},
			},
			entries: [][]logentry.Mutation{
				{logentry.StreamAppend{Stream: fx.sched.ID, Events: [][]byte{tick1}}},
			},
			wantCount: 1,
			wantMsg:   "without a marker",
		},
		{
			name: "single_trigger_unended_marker_without_tick",
			prefix: history.BackupPrefix{
				Ops:        []history.Op{{ID: 0, Outcome: history.Unknown, Ended: -1}},
				UnendedOps: []int{0},
				PreSendByOp: map[int][]history.BackupPreSendRecord{
					0: {{
						Index: 0, Life: 0, Op: 0, EventIndex: 0, SentAt: fx.t0,
						Action: history.BackupPreSendAction{Kind: history.BackupScheduleTrigger{Schedule: workload.BackupSchedule}},
						Marker: opt.Some(int64(5004)),
					}},
				},
			},
			entries: [][]logentry.Mutation{
				{mustRowPut(t, fx.markerTbl, []types.Value{types.Int64Value(5004)})},
			},
			wantCount: 1,
			wantMsg:   "pre-send op 0 schedule_trigger",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs := checkCase(t, tc.prefix, tc.entries)
			if len(vs) != tc.wantCount {
				t.Fatalf("violations = %+v, want %d violation(s)", vs, tc.wantCount)
			}
			if tc.wantMsg != "" && (vs[0].Invariant != "OP-2" || !strings.Contains(vs[0].Message, tc.wantMsg)) {
				t.Fatalf("violations = %+v, want OP-2 containing %q", vs, tc.wantMsg)
			}
		})
	}
}

func TestCheckRestoreWithPrefix(t *testing.T) {
	fx := newPreSendFixture(t)
	sm := shardmap.Default()
	oldID := testDBID(t, "019512ef-0000-7000-8000-000000000101")
	newID := testDBID(t, "019512ef-0000-7000-8000-000000000102")
	tBase := backupfmt.UnixNanos(fx.t0.UnixNano())
	tSafe := backupfmt.UnixNanos(fx.t0.Add(time.Minute).UnixNano())

	prefix := history.BackupPrefix{
		Ops: []history.Op{
			{ID: 0, Outcome: history.OK, Ended: 1},
			{ID: 1, Outcome: history.OK, Ended: 3},
		},
		PreSendByOp: map[int][]history.BackupPreSendRecord{
			0: {{
				Index: 0, Life: 0, Op: 0, EventIndex: 0, SentAt: fx.t0,
				Action: history.BackupPreSendAction{Kind: history.BackupTableWrite{
					Table: workload.BackupSharedTable, Key: 1, Value: "cfg-v1",
				}},
				Marker: opt.Some(int64(5001)),
			}},
			1: {{
				Index: 1, Life: 0, Op: 1, EventIndex: 2, SentAt: fx.t0,
				Action: history.BackupPreSendAction{Kind: history.BackupSharedReadWrite{
					Tenant: fx.src, Table: workload.BackupTenantOutTable, Key: 0, Value: "out-v1", RefTable: workload.BackupSharedTable, RefKey: 1,
				}},
				Marker: opt.Some(int64(5002)),
			}},
		},
	}

	buildArchive := func(outLabel string) map[string][]byte {
		baseMut := map[ids.ShardID][]logentry.Mutation{
			shardmap.MetaID: fx.catalogMuts,
			shardmap.GlobalID: {
				mustRowPut(t, fx.cfgTbl, []types.Value{types.Int64Value(1), types.Int64Value(99), types.StringValue("cfg-v1")}),
				mustRowPut(t, fx.markerTbl, []types.Value{types.Int64Value(5001)}),
			},
			fx.srcShard: {
				mustRowPut(t, fx.outTbl, []types.Value{types.StringValue(fx.src), types.Int64Value(0), types.Int64Value(1), types.Int64Value(99), types.StringValue(outLabel)}),
				mustRowPut(t, fx.tnMarkerTbl, []types.Value{types.StringValue(fx.src), types.Int64Value(5002)}),
			},
		}
		return buildSynthArchiveWith(t, oldID, sm, baseMut, nil, nil, tBase, tSafe)
	}

	t.Run("clean", func(t *testing.T) {
		objs := buildArchive("out-v1")
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs,
			RestoredFS:     fsys,
			RestoredDir:    dir,
			NewHistory:     testHistoryFromDBID(t, newID, 1),
			Mode:           backupcheck.ModeRestore{PausedAt: testRestorePausedAt},
			Prefix:         opt.Some(prefix),
			Layout:         fx.layout,
			Findings:       f,
		}); err != nil {
			t.Fatal(err)
		}
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
	})

	t.Run("archive_corruption", func(t *testing.T) {
		// Both archive and restored DB carry the corrupted label so compareShard
		// passes and only pre-send archive verification catches OP-2.
		objs := buildArchive("arch-corrupted")
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs,
			RestoredFS:     fsys,
			RestoredDir:    dir,
			NewHistory:     testHistoryFromDBID(t, newID, 1),
			Mode:           backupcheck.ModeRestore{PausedAt: testRestorePausedAt},
			Prefix:         opt.Some(prefix),
			Layout:         fx.layout,
			Findings:       f,
		}); err != nil {
			t.Fatal(err)
		}
		vs := f.Violations()
		if !slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == "OP-2" && strings.Contains(v.Message, "shared_read_write") && strings.Contains(v.Message, "missing or mismatched in backup archive")
		}) {
			t.Fatalf("violations = %+v, want OP-2 shared_read_write archive mismatch", vs)
		}
	})

	t.Run("restored_corruption", func(t *testing.T) {
		objs := buildArchive("out-v1")
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != fx.srcShard {
				return
			}
			next := m.AppliedLSN() + 1
			stamp := ids.StampOf(fx.t0)
			if last, ok := m.LeaderTime().Get(); ok && last.Next() > stamp {
				stamp = last.Next()
			}
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN:            next,
				LeaderTime:     stamp,
				CatalogVersion: m.CatalogVersion(),
				Mutations: []logentry.Mutation{
					mustRowPut(t, fx.outTbl, []types.Value{types.StringValue(fx.src), types.Int64Value(0), types.Int64Value(1), types.Int64Value(99), types.StringValue("restored-corrupted")}),
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(next, enc); err != nil {
				t.Fatal(err)
			}
		}, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs,
			RestoredFS:     fsys,
			RestoredDir:    dir,
			NewHistory:     testHistoryFromDBID(t, newID, 1),
			Mode:           backupcheck.ModeRestore{PausedAt: testRestorePausedAt},
			Prefix:         opt.Some(prefix),
			Layout:         fx.layout,
			Findings:       f,
		}); err != nil {
			t.Fatal(err)
		}
		vs := f.Violations()
		if !slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == "OP-2" && strings.Contains(v.Message, "shared_read_write") && strings.Contains(v.Message, "missing or mismatched in restored database")
		}) {
			t.Fatalf("violations = %+v, want OP-2 shared_read_write restored database mismatch", vs)
		}
	})
}

func TestCheckPreSendReportsRestoredRowCellDefects(t *testing.T) {
	fx := newPreSendFixture(t)
	def := catalog.NewTable(91)
	def.Shared = true
	pk := mustCol(t, def, "id", types.Of(types.Int64))
	bodyCol := mustCol(t, def, "body", types.Of(types.Bytes))
	if err := def.SetPrimaryKey("pk", []catalog.ColumnID{pk}); err != nil {
		t.Fatal(err)
	}
	rk, err := codec.Table{Def: def}.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("r"), 600)
	badPayload := bytes.Clone(payload)
	badPayload[0] ^= 0xff
	mark := rowvalue.Mark{
		EncodedLength: uint64(len(payload)),
		MemorySize:    uint64(types.ValueSlotBytes + len(payload)),
		SHA256:        sha256.Sum256(payload),
	}
	rv := rowvalue.EncodeMarkField(rowvalue.AppendRowIDPrefix(nil, 1), uint32(bodyCol), mark)
	ck, err := rowvalue.CellKey(rk, uint32(bodyCol))
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name    string
		muts    []logentry.Mutation
		wantErr string
	}{
		{
			name: "clean",
			muts: []logentry.Mutation{
				logentry.TablePut{Key: rk, Value: rv},
				logentry.TablePut{Key: ck, Value: payload},
			},
		},
		{
			name:    "missing cell",
			muts:    []logentry.Mutation{logentry.TablePut{Key: rk, Value: rv}},
			wantErr: "missing row_cell " + hex.EncodeToString(ck),
		},
		{
			name:    "orphan cell",
			muts:    []logentry.Mutation{logentry.TablePut{Key: ck, Value: payload}},
			wantErr: "orphan row_cell " + hex.EncodeToString(ck),
		},
		{
			name: "wrong bytes",
			muts: []logentry.Mutation{
				logentry.TablePut{Key: rk, Value: rv},
				logentry.TablePut{Key: ck, Value: badPayload},
			},
			wantErr: "row_cell " + hex.EncodeToString(ck) + " SHA-256 mismatch",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := statemachine.Open(vfs.NewMem(), "restored", statemachine.Options{
				Tables:  kv.Options{Clock: clock.Real{}, Timeline: kv.InspectMode{}},
				Streams: stream.Options{Timeline: stream.InspectMode{}},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if cerr := m.Close(); cerr != nil {
					t.Errorf("Close: %v", cerr)
				}
			}()
			muts := append([]logentry.Mutation{
				mustDescPut(t, def),
				mustNamePut(t, "big_docs", catalog.NameTarget{Kind: catalog.KindTable, ID: def.ID}),
			}, tc.muts...)
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN:        1,
				LeaderTime: ids.StampOf(fx.t0),
				Mutations:  muts,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(1, enc); err != nil {
				t.Fatal(err)
			}
			f := checkcore.NewFindings(nil, nil)
			if err := backupcheck.CheckPreSend(backupcheck.PreSendInput{
				Layout:   fx.layout,
				Restored: []*statemachine.Machine{m},
				Findings: f,
			}); err != nil {
				t.Fatalf("CheckPreSend: %v", err)
			}
			vs := f.Violations()
			if tc.wantErr == "" {
				if len(vs) != 0 {
					t.Fatalf("CheckPreSend violations = %+v, want none", vs)
				}
				return
			}
			if !slices.ContainsFunc(vs, func(v history.Violation) bool {
				return v.Invariant == "OP-2" && strings.Contains(v.Message, tc.wantErr)
			}) {
				t.Fatalf("CheckPreSend violations = %+v, want OP-2 containing %q", vs, tc.wantErr)
			}
		})
	}
}

func buildEventPreSendFixture(t *testing.T, n int) (backupcheck.PreSendInput, *statemachine.Machine) {
	t.Helper()
	fx := newPreSendFixture(t)
	evDef := catalog.NewEvent(99)
	tenantType := types.NominalOf(types.NominalTarget{
		ID:       ids.ObjectID(fx.baseTypeID),
		Schema:   catalog.PublicName,
		Name:     "h_tenant",
		IsTenant: true,
	}, types.Of(types.String))
	evDef.Columns = []catalog.Column{
		{ID: 1, Name: "g", Type: tenantType},
		{ID: 2, Name: "type", Type: types.Of(types.String)},
		{ID: 3, Name: "payload", Type: types.Of(types.Bytes)},
	}
	evDef.MaxColumnID = 3
	evDef.TenantKey = opt.Some(catalog.TenantKeySpec{Column: 1, Type: fx.baseTypeID})

	tn := fx.layout.Keyspace(fx.src)
	catMuts := []logentry.Mutation{
		mustDescPut(t, evDef),
		mustNamePut(t, workload.BackupEvent, catalog.NameTarget{Kind: catalog.KindEvent, ID: evDef.ID}),
	}
	entries := []backupcheck.PreSendEntry{{
		Shard: shardmap.MetaID,
		Time:  backupfmt.UnixNanos(fx.t0.UnixNano()),
		Entry: logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(fx.t0), Mutations: catMuts},
	}}
	preSendByOp := map[int][]history.BackupPreSendRecord{}
	ops := make([]history.Op, 0, n)
	m, err := statemachine.Open(vfs.NewMem(), "restored-ev", statemachine.Options{
		Tables:  kv.Options{Clock: clock.Real{}, Timeline: kv.InspectMode{}},
		Streams: stream.Options{Timeline: stream.InspectMode{}},
	})
	if err != nil {
		t.Fatal(err)
	}
	applyEnc := func(lsn logentry.LSN, ts time.Time, muts []logentry.Mutation) {
		enc, err := logentry.EncodeEntry(logentry.Entry{LSN: lsn, LeaderTime: ids.StampOf(ts), Mutations: muts})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(lsn, enc); err != nil {
			t.Fatal(err)
		}
	}
	applyEnc(1, fx.t0, catMuts)

	for i := range n {
		seq := ids.StreamSeq(i + 1)
		pos := ids.StreamPos(i)
		ts := fx.t0.Add(time.Duration(i+1) * time.Millisecond)
		payload := []byte("bk-evlog-" + strings.Repeat("x", 8) + string(rune('a'+i%26)) + "-" + strings.Repeat("0", 4) + hex.EncodeToString([]byte{byte(i >> 8), byte(i)}))
		evCols, err := codec.EncodeEventColumns(evDef.Columns, []types.Value{
			types.StringValue(fx.src),
			types.StringValue("bk.event"),
			types.BytesValue(string(payload)),
		})
		if err != nil {
			t.Fatal(err)
		}
		ev := logentry.StreamEvent{
			EventID:      [16]byte{byte(i >> 8), byte(i + 1)},
			Seq:          seq,
			EmittedAt:    ids.EpochMicrosOf(ts),
			VisibleAt:    ids.EpochMicrosOf(ts),
			HasTenant:    true,
			TenantTypeID: fx.baseTypeID,
			Tenant:       fx.src,
			Payload:      logentry.NewEventBytes(evCols),
		}
		rawEv, err := logentry.EncodeStreamEvent(ev)
		if err != nil {
			t.Fatal(err)
		}
		seqKey, err := eventkey.EventBySeqKey(evDef.ID, tn, seq)
		if err != nil {
			t.Fatal(err)
		}
		seqVal := eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{Pos: pos, Size: uint32(ev.Size()), EmittedAt: ev.EmittedAt})
		muts := []logentry.Mutation{
			logentry.TablePut{Key: seqKey, Value: seqVal},
			logentry.StreamAppend{Stream: logentry.StreamID(evDef.ID), Position: logentry.StreamPos(pos), Events: [][]byte{rawEv}},
		}
		lsn := logentry.LSN(i + 2)
		entries = append(entries, backupcheck.PreSendEntry{
			Shard: fx.srcShard,
			Time:  backupfmt.UnixNanos(ts.UnixNano()),
			Entry: logentry.Entry{LSN: lsn, LeaderTime: ids.StampOf(ts), Mutations: muts},
		})
		applyEnc(lsn, ts, muts)
		ops = append(ops, history.Op{ID: i, Ended: i + 1, Outcome: history.OK})
		preSendByOp[i] = []history.BackupPreSendRecord{{
			Index:  i,
			Op:     i,
			Action: history.BackupPreSendAction{Kind: history.BackupEventEmit{Tenant: fx.src, Event: workload.BackupEvent, Payload: string(payload)}},
		}}
	}
	return backupcheck.PreSendInput{
		Prefix:   history.BackupPrefix{Ops: ops, PreSendByOp: preSendByOp},
		Layout:   fx.layout,
		Entries:  entries,
		Restored: []*statemachine.Machine{m},
		Findings: checkcore.NewFindings(nil, nil),
	}, m
}

func TestCheckPreSendEventVerification(t *testing.T) {
	in, m := buildEventPreSendFixture(t, 2)
	defer func() { _ = m.Close() }()
	if err := backupcheck.CheckPreSend(in); err != nil {
		t.Fatal(err)
	}
	if vs := in.Findings.Violations(); len(vs) != 0 {
		t.Fatalf("unexpected violations: %+v", vs)
	}

	// Missing payload in restored shard must report OP-2.
	inMissing, mMissing := buildEventPreSendFixture(t, 1)
	defer func() { _ = mMissing.Close() }()
	emptyRestored, err := statemachine.Open(vfs.NewMem(), "empty-ev", statemachine.Options{
		Tables:  kv.Options{Clock: clock.Real{}, Timeline: kv.InspectMode{}},
		Streams: stream.Options{Timeline: stream.InspectMode{}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = emptyRestored.Close() }()
	inMissing.Restored = []*statemachine.Machine{emptyRestored}
	inMissing.Findings = checkcore.NewFindings(nil, nil)
	if err := backupcheck.CheckPreSend(inMissing); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(inMissing.Findings.Violations(), func(v history.Violation) bool {
		return v.Invariant == "OP-2" && strings.Contains(v.Message, "restored database")
	}) {
		t.Fatalf("violations = %+v, want OP-2 naming restored database", inMissing.Findings.Violations())
	}

	// Missing payload in backup archive must report OP-2 even when restored DB is valid.
	inArchMissing, mArch := buildEventPreSendFixture(t, 1)
	defer func() { _ = mArch.Close() }()
	inArchMissing.Entries = inArchMissing.Entries[:1] // keep catalog only, drop event entry
	inArchMissing.Findings = checkcore.NewFindings(nil, nil)
	if err := backupcheck.CheckPreSend(inArchMissing); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(inArchMissing.Findings.Violations(), func(v history.Violation) bool {
		return v.Invariant == "OP-2" && strings.Contains(v.Message, "backup archive")
	}) {
		t.Fatalf("violations = %+v, want OP-2 naming backup archive", inArchMissing.Findings.Violations())
	}
}

func TestCheckPreSendEventMultiShardPosIsolation(t *testing.T) {
	openSM := func(name string, muts []logentry.Mutation) *statemachine.Machine {
		t.Helper()
		m, err := statemachine.Open(vfs.NewMem(), name, statemachine.Options{
			Tables:  kv.Options{Clock: clock.Real{}, Timeline: kv.InspectMode{}},
			Streams: stream.Options{Timeline: stream.InspectMode{}},
		})
		if err != nil {
			t.Fatal(err)
		}
		enc, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: ids.Stamp(1), Mutations: muts})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(1, enc); err != nil {
			t.Fatal(err)
		}
		return m
	}

	t.Run("restored index on shard A does not resolve against payload on shard B at pos 0", func(t *testing.T) {
		in, orig := buildEventPreSendFixture(t, 1)
		defer func() { _ = orig.Close() }()
		rec := in.Entries[1].Entry.Mutations // [EventBySeq put, StreamAppend]
		idxM := openSM("idx-a", rec[:1])
		defer func() { _ = idxM.Close() }()
		payM := openSM("pay-b", rec[1:])
		defer func() { _ = payM.Close() }()
		in.Restored = []*statemachine.Machine{payM, idxM}
		in.Findings = checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckPreSend(in); err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(in.Findings.Violations(), func(v history.Violation) bool {
			return v.Invariant == "OP-2" && strings.Contains(v.Message, "restored database")
		}) {
			t.Fatalf("violations = %+v, want OP-2 for missing payload on index shard", in.Findings.Violations())
		}
	})

	t.Run("restored cross-tenant payload on shard B does not verify shard A index at pos 0", func(t *testing.T) {
		fx := newPreSendFixture(t)
		in, orig := buildEventPreSendFixture(t, 1)
		defer func() { _ = orig.Close() }()
		rec := in.Entries[1].Entry.Mutations
		idxM := openSM("idx-src", rec[:1])
		defer func() { _ = idxM.Close() }()

		evDef := catalog.NewEvent(99)
		tenantType := types.NominalOf(types.NominalTarget{
			ID: ids.ObjectID(fx.baseTypeID), Schema: catalog.PublicName, Name: "h_tenant", IsTenant: true,
		}, types.Of(types.String))
		evDef.Columns = []catalog.Column{
			{ID: 1, Name: "g", Type: tenantType},
			{ID: 2, Name: "type", Type: types.Of(types.String)},
			{ID: 3, Name: "payload", Type: types.Of(types.Bytes)},
		}
		evDef.MaxColumnID = 3
		evDef.TenantKey = opt.Some(catalog.TenantKeySpec{Column: 1, Type: fx.baseTypeID})
		dstCols, err := codec.EncodeEventColumns(evDef.Columns, []types.Value{
			types.StringValue(fx.dst), types.StringValue("bk.event"), types.BytesValue("dst-payload"),
		})
		if err != nil {
			t.Fatal(err)
		}
		dstRaw, err := logentry.EncodeStreamEvent(logentry.StreamEvent{
			EventID: [16]byte{0xee}, Seq: 1, EmittedAt: ids.EpochMicrosOf(fx.t0), VisibleAt: ids.EpochMicrosOf(fx.t0),
			HasTenant: true, TenantTypeID: fx.baseTypeID, Tenant: fx.dst, Payload: logentry.NewEventBytes(dstCols),
		})
		if err != nil {
			t.Fatal(err)
		}
		dstPayM := openSM("pay-dst", []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evDef.ID), Position: 0, Events: [][]byte{dstRaw}}})
		defer func() { _ = dstPayM.Close() }()

		in.Restored = []*statemachine.Machine{dstPayM, idxM}
		in.Findings = checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckPreSend(in); err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(in.Findings.Violations(), func(v history.Violation) bool {
			return v.Invariant == "OP-2" && strings.Contains(v.Message, "restored database")
		}) {
			t.Fatalf("violations = %+v, want OP-2 when another shard holds pos 0", in.Findings.Violations())
		}
	})

	t.Run("archive index on shard A does not resolve against payload on shard B at pos 0", func(t *testing.T) {
		in, orig := buildEventPreSendFixture(t, 1)
		defer func() { _ = orig.Close() }()
		rec := in.Entries[1].Entry.Mutations
		otherShard := ids.ShardID("shard_other")
		in.Entries = []backupcheck.PreSendEntry{
			in.Entries[0],
			{Shard: otherShard, Time: in.Entries[1].Time, Entry: logentry.Entry{LSN: 1, LeaderTime: in.Entries[1].Entry.LeaderTime, Mutations: rec[1:]}},
			{Shard: in.Entries[1].Shard, Time: in.Entries[1].Time, Entry: logentry.Entry{LSN: 1, LeaderTime: in.Entries[1].Entry.LeaderTime, Mutations: rec[:1]}},
		}
		in.Restored = nil
		in.Findings = checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckPreSend(in); err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(in.Findings.Violations(), func(v history.Violation) bool {
			return v.Invariant == "OP-2" && strings.Contains(v.Message, "backup archive")
		}) {
			t.Fatalf("violations = %+v, want OP-2 for cross-shard archive pos 0", in.Findings.Violations())
		}
	})
}
