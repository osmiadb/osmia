//go:build osmiatest

package jobcheck

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestDMLCheckExternalRowCellsIgnoredWithoutFalsePositive(t *testing.T) {
	restore := codec.SetCellSplitForTest(512)
	defer restore()

	tbl := makeDMLGlobalTable(40)
	frozen := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	frozenTS, err := timeval.TimestampFromUnix(frozen.Unix(), int32(frozen.Nanosecond()))
	if err != nil {
		t.Fatal(err)
	}
	bigPre := bytes.Repeat([]byte("p"), 700)
	bigPost := bytes.Repeat([]byte("q"), 700)
	ct := codec.Table{TableRef: catalog.TableRef{Def: tbl}}

	preRow, err := codec.Encode(ct, []types.Value{types.Int64Value(1), types.Int64Value(1), types.Null(), types.BytesValue(string(bigPre))})
	if err != nil || len(preRow.Cells()) != 1 {
		t.Fatalf("encode pre row: cells=%d err=%v", len(preRow.Cells()), err)
	}
	preCellKey, err := rowvalue.CellKey(preRow.Key(), 4)
	if err != nil {
		t.Fatal(err)
	}
	postRow, err := codec.Encode(ct, []types.Value{types.Int64Value(1), types.Int64Value(2), types.TimestampValue(frozenTS), types.BytesValue(string(bigPost))})
	if err != nil || len(postRow.Cells()) != 1 {
		t.Fatalf("encode post row: cells=%d err=%v", len(postRow.Cells()), err)
	}
	postCellKey, err := rowvalue.CellKey(postRow.Key(), 4)
	if err != nil {
		t.Fatal(err)
	}

	jid := dmlTestJobID(9)
	spec := jobfmt.DMLJobSpec{
		Scope:             jobfmt.DMLGlobal{LeaseEpoch: 1},
		Statement:         jobfmt.DMLUpdate{},
		TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)),
		TargetTableID:     tbl.ID,
		FrozenNow:         ids.EpochMicrosOf(frozen),
	}
	noTn := keyspace.NoTenant()
	activeKey := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, jid) })
	payloadKey := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, jid) })
	termKey := keyspace.JobKey(jid)
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: shardmap.GlobalID}}}

	frames := []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tbl), encodeNamePut(t, "ext", tbl.ID)}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: preRow.Key(), Value: preRow.Value()},
			logentry.TablePut{Key: preCellKey, Value: preRow.Cells()[0].Payload},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: payloadKey, Value: mustEncodePayload(t, "UPDATE ext SET n = n + 1, ts = NOW(), big = $b", jobfmt.NamedParamValue{Name: "b", ValueBytes: mustEncodeParam(t, types.BytesValue(string(bigPost)))})},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: postRow.Key(), Value: postRow.Value()},
			logentry.TablePut{Key: postCellKey, Value: postRow.Cells()[0].Payload},
			logentry.TableDelete{Key: activeKey},
			logentry.TableDelete{Key: payloadKey},
			logentry.TablePut{Key: termKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusSucceeded{FinishedAt: 200}, 0, 1)},
		}}},
	}
	f := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: frames, Findings: f}); err != nil {
		t.Fatal(err)
	}
	if vs := f.Violations(); len(vs) != 0 {
		t.Fatalf("external cell DML replay violations = %+v, want none", vs)
	}
}

func TestDMLCheckGlobalCellDeleteHistory(t *testing.T) {
	restore := codec.SetCellSplitForTest(512)
	defer restore()

	tt := ids.TenantTypeID(sqlmodel.TenantType)
	tn := keyspace.ForTenant(tt, "t1")
	sid := ids.ShardID("shard_1")
	big := bytes.Repeat([]byte("z"), 700)
	sh := &catalog.Table{
		ID: 196, Shared: true, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}, {ID: 2, Name: "big", Type: types.Of(types.Bytes)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	shCT := codec.Table{TableRef: catalog.TableRef{Def: sh}}
	shRow, err := codec.Encode(shCT, []types.Value{types.Int64Value(1), types.BytesValue(string(big))})
	if err != nil || len(shRow.Cells()) != 1 {
		t.Fatalf("encode global shared row: cells=%d err=%v", len(shRow.Cells()), err)
	}
	cellKey, err := rowvalue.CellKey(shRow.Key(), 2)
	if err != nil {
		t.Fatal(err)
	}
	td := makeDMLTenantTable(197, tt)
	tnK, tnV, _ := encodeRowKV(t, td, []types.Value{types.StringValue("t1"), types.Int64Value(1), types.Int64Value(10), types.BytesValue("a")})
	_, tnVNew, _ := encodeRowKV(t, td, []types.Value{types.StringValue("t1"), types.Int64Value(1), types.Int64Value(11), types.BytesValue("a")})
	jid := dmlTestJobID(0x49)
	spec := jobfmt.DMLJobSpec{Scope: jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false}, Statement: jobfmt.DMLUpdate{}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: td.ID, FrozenNow: 100}
	sAK := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn, jid) })
	sPK := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn, jid) })
	sTK := mustKey(t, func() ([]byte, error) { return keyspace.TenantJobKey(tn, jid) })
	payload, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{
		RawSQL:             "UPDATE tdc SET n = n + 1 WHERE EXISTS (SELECT 1 FROM shc WHERE shc.id = tdc.id AND length(shc.big) > 100)",
		Params:             nil,
		ReferencedTableIDs: []ids.ObjectID{sh.ID},
	})
	if err != nil {
		t.Fatal(err)
	}
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: sid}}}
	f := checkcore.NewFindings(nil, nil)
	err = Check(Input{ShardMap: sm, Findings: f, RawFrames: []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, sh), encodeNamePut(t, "shc", sh.ID)}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: shRow.Key(), Value: shRow.Value()},
			logentry.TablePut{Key: cellKey, Value: shRow.Cells()[0].Payload},
		}}},
		// Delete only the external cell at Global LSN 3 so RefLSN=3 observes the deletion.
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TableDelete{Key: cellKey},
		}}},
		{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, sh), encodeNamePut(t, "shc", sh.ID), makeDescPut(t, td), encodeNamePut(t, "tdc", td.ID)}}},
		{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: tnK, Value: tnV},
			logentry.TablePut{Key: sAK, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: sPK, Value: payload},
		}}},
		{ShardID: sid, LSN: 3, RefLSN: opt.Some(logentry.LSN(3)), Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: tnK, Value: tnVNew},
			logentry.TableDelete{Key: sAK},
			logentry.TableDelete{Key: sPK},
			logentry.TablePut{Key: sTK, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusSucceeded{FinishedAt: 20}, 0, 1)},
		}}},
	}})
	if err == nil || !strings.Contains(err.Error(), "cell") {
		t.Fatalf("err = %v, want missing cell decode error after Global LSN 3 cell delete; got violations=%+v", err, f.Violations())
	}
}
