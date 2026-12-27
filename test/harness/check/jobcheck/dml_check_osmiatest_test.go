//go:build osmiatest

package jobcheck

import (
	"bytes"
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
