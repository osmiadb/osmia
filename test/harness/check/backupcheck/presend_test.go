package backupcheck_test

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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

func TestCheckPreSendCrashBeforeReplyCatchesCorruptedWAL(t *testing.T) {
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

	// Build real descriptors matching BackupObjectSetupOps.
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
		Anchor:       catalog.StampAt(ids.EpochMicrosOf(t0)),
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

	// Simulate commit -> crash before reply (EndRequest absent) -> JSONL truncation -> sidecar JSON round-trip.
	fullEvents := []history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Life: 0, Tenant: opt.Some(src), Body: history.TransactionRequest{}}}},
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
				Index: 0, Life: 0, Op: 0, EventIndex: 0, SentAt: t0,
				Action: history.BackupPreSendAction{Kind: history.BackupSharedReadWrite{
					Tenant: src, Table: workload.BackupTenantOutTable, Key: 0, Value: "", RefTable: workload.BackupSharedTable, RefKey: 0,
				}},
				Marker: opt.Some(int64(0)),
			},
			{
				Index: 1, Life: 0, Op: 1, EventIndex: 3, SentAt: t0,
				Action: history.BackupPreSendAction{Kind: history.BackupTableWrite{
					Table: workload.BackupSharedTable, Key: 1, Value: "cfg-v1",
				}},
				Marker: opt.Some(int64(5001)),
			},
			{
				Index: 2, Life: 0, Op: 2, EventIndex: 4, SentAt: t0,
				Action: history.BackupPreSendAction{Kind: history.BackupStreamEmit{
					Tenant: src, Stream: workload.BackupStream, Payload: "ev-payload",
				}},
				Marker: opt.Some(int64(5002)),
			},
			{
				Index: 3, Life: 0, Op: 3, EventIndex: 5, SentAt: t0,
				Action: history.BackupPreSendAction{Kind: history.BackupOutboxEmit{
					Tenant: src, DstTenant: dst, Stream: workload.BackupOutboxStream, Payload: "ob-payload",
				}},
				Marker: opt.Some(int64(5003)),
			},
			{
				Index: 4, Life: 0, Op: 4, EventIndex: 6, SentAt: t0,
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

	evCols, err := codec.EncodeEventColumns(evStream.Schema.Columns, []types.Value{
		types.StringValue(src), types.StringValue("bk.job"), types.BytesValue("ev-payload"),
	})
	if err != nil {
		t.Fatal(err)
	}
	evBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{
		EventID:      [16]byte{1},
		Seq:          1,
		EmittedAt:    ids.EpochMicrosOf(t0),
		VisibleAt:    ids.EpochMicrosOf(t0),
		HasTenant:    true,
		TenantTypeID: baseTypeID,
		Tenant:       src,
		Payload:      logentry.NewEventBytes(evCols),
	})
	if err != nil {
		t.Fatal(err)
	}
	obCols, err := codec.EncodeEventColumns(obStream.Schema.Columns, []types.Value{
		types.StringValue(dst), types.StringValue("bk.ob"), types.BytesValue("ob-payload"),
	})
	if err != nil {
		t.Fatal(err)
	}
	obHour, ok := outboxkey.OutboxHour(ids.EpochMicrosOf(t0))
	if !ok {
		t.Fatal("OutboxHour returned false")
	}
	obKey, err := outboxkey.OutboxPayloadKey(
		obHour,
		outboxkey.OutboxGroup{Src: layout.Keyspace(src), Dst: layout.Keyspace(dst), Target: obStream.ID},
		outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1, EmitOrdinal: 0},
	)
	if err != nil {
		t.Fatal(err)
	}
	obVal, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{
		EventID:         [16]byte{2},
		EmittedAtMicros: ids.EpochMicrosOf(t0),
		CatalogVersion:  1,
		OriginShardID:   srcShard,
		Columns:         obCols,
	})
	if err != nil {
		t.Fatal(err)
	}
	tickBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{
		EventID:     [16]byte{3},
		Seq:         1,
		EmittedAt:   ids.EpochMicrosOf(t0),
		VisibleAt:   ids.EpochMicrosOf(t0),
		HasTick:     true,
		ScheduledAt: t0.UnixMicro(),
		Trigger:     logentry.TickManual,
	})
	if err != nil {
		t.Fatal(err)
	}

	buildEntries := func(outLabel string) []backupcheck.PreSendEntry {
		return []backupcheck.PreSendEntry{
			{Shard: shardmap.MetaID, Time: backupfmt.UnixNanos(t0.UnixNano()), Entry: logentry.Entry{LSN: 1, LeaderTime: t0, Mutations: catalogMuts}},
			{Shard: shardmap.GlobalID, Time: backupfmt.UnixNanos(t0.UnixNano()), Entry: logentry.Entry{LSN: 1, LeaderTime: t0, Mutations: []logentry.Mutation{
				mustRowPut(t, cfgTbl, []types.Value{types.Int64Value(1), types.Int64Value(99), types.StringValue("cfg-v1")}),
				mustRowPut(t, markerTbl, []types.Value{types.Int64Value(5001)}),
				logentry.StreamAppend{Stream: sched.ID, Events: [][]byte{tickBytes}},
				mustRowPut(t, markerTbl, []types.Value{types.Int64Value(5004)}),
			}}},
			{Shard: srcShard, Time: backupfmt.UnixNanos(t0.UnixNano()), Entry: logentry.Entry{LSN: 1, LeaderTime: t0, Mutations: []logentry.Mutation{
				mustRowPut(t, outTbl, []types.Value{types.StringValue(src), types.Int64Value(0), types.Int64Value(0), types.Int64Value(99), types.StringValue(outLabel)}),
				mustRowPut(t, tnMarkerTbl, []types.Value{types.StringValue(src), types.Int64Value(0)}),
				logentry.StreamAppend{Stream: evStream.ID, Events: [][]byte{evBytes}},
				mustRowPut(t, tnMarkerTbl, []types.Value{types.StringValue(src), types.Int64Value(5002)}),
				logentry.TablePut{Key: obKey, Value: obVal},
				mustRowPut(t, tnMarkerTbl, []types.Value{types.StringValue(src), types.Int64Value(5003)}),
			}}},
		}
	}

	var goodFindings checkcore.Findings
	if err := backupcheck.CheckPreSend(backupcheck.PreSendInput{
		Prefix:   prefix,
		Layout:   layout,
		Entries:  buildEntries(""),
		CutTime:  opt.Some(backupfmt.UnixNanos(t0.UnixNano())),
		Findings: &goodFindings,
	}); err != nil {
		t.Fatalf("CheckPreSend(good): %v", err)
	}
	if vs := goodFindings.Violations(); len(vs) != 0 {
		t.Fatalf("CheckPreSend(good) reported unexpected violations: %+v", vs)
	}

	var badFindings checkcore.Findings
	if err := backupcheck.CheckPreSend(backupcheck.PreSendInput{
		Prefix:   prefix,
		Layout:   layout,
		Entries:  buildEntries("corrupted-value"),
		CutTime:  opt.Some(backupfmt.UnixNanos(t0.UnixNano())),
		Findings: &badFindings,
	}); err != nil {
		t.Fatalf("CheckPreSend(corrupted): %v", err)
	}
	vs := badFindings.Violations()
	if len(vs) != 1 || vs[0].Invariant != "OP-2" || !strings.Contains(vs[0].Message, "shared_read_write") {
		t.Fatalf("CheckPreSend(corrupted) violations = %+v, want 1 OP-2 shared_read_write mismatch", vs)
	}
}
