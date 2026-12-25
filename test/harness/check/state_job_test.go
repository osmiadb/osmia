package check

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestStatePendingDDLPartialExceptionsAndDanglingRejection(t *testing.T) {
	const tableID ids.ObjectID = 10
	jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000501")
	base := &catalog.Table{
		ID:              tableID,
		Shared:          true,
		KeyVersion:      catalog.KeyVersion1,
		MaxColumnID:     2,
		MaxConstraintID: 1,
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: types.Of(types.Int64)},
			{ID: 2, Name: "k", Type: types.Of(types.Int64)},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	delOnly, err := catalog.BeginOnlineDDL(base, jid, catalog.StartAddIndex{Column: 2, KeyVersion: catalog.NewEntryKeyVersion})
	if err != nil {
		t.Fatal(err)
	}
	wo, err := catalog.PromoteToWriteOnly(delOnly, jid)
	if err != nil {
		t.Fatal(err)
	}
	woRaw, err := catalog.EncodeDescriptor(wo)
	if err != nil {
		t.Fatal(err)
	}
	recRaw, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            jid,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (k)",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     1,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: tableID, CatalogVersion: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	ct := codec.Table{Def: base}
	rk1, rv1, err := ct.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(10)})
	if err != nil {
		t.Fatal(err)
	}
	rk2, rv2, err := ct.EncodeRow([]types.Value{types.Int64Value(2), types.Int64Value(20)})
	if err != nil {
		t.Fatal(err)
	}
	// Row 1 backfilled with RowID 1; row 2 still un-backfilled (RowID 0).
	ix := wo.Indexes[0]
	spec, err := codec.BitmapIndexByID(wo, ix.ID)
	if err != nil {
		t.Fatal(err)
	}
	enc1, _ := spec.Encode([]types.Value{types.Int64Value(1), types.Int64Value(10)})
	_, kt1, pk1, _ := tablekey.DecodeTableRowPrefix(rk1, 0)
	mapKey1, _ := tablekey.RowIdMapKey(tableID, kt1, 1)
	fwdKey1, _ := tablekey.BitmapForwardKeyEncoded(tableID, ix.ID, kt1, enc1.FwdVals[0], tablekey.BitmapChunkID(1))
	revKey1, _ := tablekey.BitmapReverseKey(tableID, ix.ID, kt1, 1)
	var bm bitmap.Chunk
	bm.Set(tablekey.BitmapChunkOffset(1))
	ctrKey, _ := tablekey.RowIdCounterKey(tableID, keyspace.NoTenant())

	ctrVal, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: 1})
	if err != nil {
		t.Fatal(err)
	}
	clean := history.Model{
		Tables: map[string]string{
			string(catalog.DescriptorKey(tableID)): string(woRaw),
			string(keyspace.JobKey(jid)):           string(recRaw),
			string(rk1):                            string(codec.PrependRowID(rv1, 1)),
			string(rk2):                            string(rv2),
			string(ctrKey):                         string(ctrVal),
			string(mapKey1):                        string(pk1),
			string(fwdKey1):                        string(bm.Encode()),
			string(revKey1):                        string(enc1.RevVal),
		},
	}
	if vs := RuleViolations(clean); len(vs) != 0 {
		t.Fatalf("clean partial-backfill state violations = %+v, want none", vs)
	}

	// Dangling 0x02 entry under unfinished PendingDDL must be rejected.
	dangling := history.Model{Tables: map[string]string{}}
	for k, v := range clean.Tables {
		dangling.Tables[k] = v
	}
	ghostFwd, _ := tablekey.BitmapForwardKeyEncoded(tableID, ix.ID, kt1, enc1.FwdVals[0], 9)
	dangling.Tables[string(ghostFwd)] = string(bm.Encode())
	if vs := RuleViolations(dangling); len(vs) == 0 || !strings.Contains(vs[0].Message, "no row of the table gives") {
		t.Fatalf("dangling 0x02 violations = %+v, want dangling rejection", vs)
	}

	// Dangling 0x19 row_id_map entry under unfinished PendingDDL must be rejected.
	danglingMap := history.Model{Tables: map[string]string{}}
	for k, v := range clean.Tables {
		danglingMap.Tables[k] = v
	}
	ghostMap, _ := tablekey.RowIdMapKey(tableID, kt1, 99)
	danglingMap.Tables[string(ghostMap)] = string(pk1)
	if vs := RuleViolations(danglingMap); len(vs) == 0 || !strings.Contains(vs[0].Message, "no row of the table gives") {
		t.Fatalf("dangling 0x19 violations = %+v, want dangling rejection", vs)
	}

	// Premature StagePublic with row 2 still un-backfilled must fail TX-5!
	pub, _, err := catalog.FinalizeOnlineDDL(wo, jid, nil)
	if err != nil {
		t.Fatal(err)
	}
	pubRaw, _ := catalog.EncodeDescriptor(pub)
	premature := history.Model{Tables: map[string]string{}}
	for k, v := range clean.Tables {
		premature.Tables[k] = v
	}
	premature.Tables[string(catalog.DescriptorKey(tableID))] = string(pubRaw)
	if vs := RuleViolations(premature); len(vs) == 0 {
		t.Fatal("premature StagePublic with un-backfilled row passed RuleViolations, want TX-5 violation")
	}

	// Verify ExtractJobFrames preserves raw catsync, localLSN, RefLSN, and DroppedSpans before epoch filtering.
	pubEntryRaw, err := logentry.EncodeEntry(logentry.Entry{
		LSN:            1,
		CatalogVersion: 1,
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: woRaw}},
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := ExtractJobFrames([]commitlog.FrameEntry{
		{ShardID: shardmap.GlobalID, LSN: 7, Data: pubEntryRaw},
	})
	if err != nil || len(raw) != 1 || !raw[0].IsSync || raw[0].LSN != 7 {
		t.Fatalf("ExtractJobFrames = (%+v, %v), want 1 sync frame at local LSN 7", raw, err)
	}
}
