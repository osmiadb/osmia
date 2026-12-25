package txmodel

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func makeSharedTestTable(t *testing.T, id ids.ObjectID) *catalog.Table {
	t.Helper()
	tbl := &catalog.Table{
		ID:              id,
		Shared:          true,
		KeyVersion:      catalog.KeyVersion1,
		MaxColumnID:     2,
		MaxIndexID:      0,
		MaxConstraintID: 1,
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: types.Of(types.Int64)},
			{ID: 2, Name: "k", Type: types.Of(types.Int64)},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	return tbl
}

func makeJobRec(jid ids.JobID, tableID ids.ObjectID, status jobfmt.JobStatus, stopSeq, processed uint64) jobfmt.JobRecord {
	return jobfmt.JobRecord{
		ID:            jid,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (k)",
		Status:        status,
		ProcessedRows: processed,
		StartedAt:     100,
		StopSeq:       stopSeq,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: tableID, CatalogVersion: 1},
	}
}

func runJobCheck(t *testing.T, m *Model, shard ids.ShardID, lsn logentry.LSN, e logentry.Entry) (JobCommit, []string) {
	t.Helper()
	ch, err := m.Decode(e)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	jc, ok := ClassifyJobCommit(m, shard, lsn, e.CatalogVersion, ch)
	if !ok {
		t.Fatalf("ClassifyJobCommit returned ok=false for entry %+v", e)
	}
	var got []string
	CheckJobCommit(m, shard, jc, ch, func(inv, format string, args ...any) {
		got = append(got, inv+": "+strings.TrimSpace(format))
	})
	return jc, got
}

func TestJobCommitsAllSixShapesAndNegativeExtraRowRejection(t *testing.T) {
	m := NewModel(sqlmodel.DefaultTenantLayout())
	const tableID ids.ObjectID = 10
	tbl := makeSharedTestTable(t, tableID)
	tblRaw, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	ct := codec.Table{Def: tbl}
	row1Key, row1Val, err := ct.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(11)})
	if err != nil {
		t.Fatal(err)
	}
	row2Key, row2Val, err := ct.EncodeRow([]types.Value{types.Int64Value(2), types.Int64Value(22)})
	if err != nil {
		t.Fatal(err)
	}
	baseEntry := logentry.Entry{
		LSN:            1,
		CatalogVersion: 1,
		LeaderTime:     time.Unix(1, 0).UTC(),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: tblRaw},
			logentry.TablePut{Key: row1Key, Value: row1Val},
			logentry.TablePut{Key: row2Key, Value: row2Val},
		},
	}
	baseCh, err := m.Decode(baseEntry)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(1, baseCh, nil); err != nil {
		t.Fatal(err)
	}

	jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000201")
	delOnlyTbl, err := catalog.BeginOnlineDDL(tbl, jid, catalog.StartAddIndex{Column: 2, KeyVersion: catalog.NewEntryKeyVersion})
	if err != nil {
		t.Fatal(err)
	}
	delOnlyRaw, err := catalog.EncodeDescriptor(delOnlyTbl)
	if err != nil {
		t.Fatal(err)
	}
	recRun := makeJobRec(jid, tableID, jobfmt.StatusRunning{}, 0, 0)
	recRunRaw, err := jobfmt.EncodeJobRecord(recRun)
	if err != nil {
		t.Fatal(err)
	}

	// 1. JobRegisterCommit (with two puts simulating stampJobSend + 1 idempotency key).
	idemPrefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	regEntry := logentry.Entry{
		LSN:            2,
		CatalogVersion: 2,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: delOnlyRaw},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: recRunRaw},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: recRunRaw},
			logentry.TablePut{Key: append(bytes.Clone(idemPrefix), "k-reg"...), Value: []byte{1}},
		},
	}
	jc, vs := runJobCheck(t, m, shardmap.MetaID, 2, regEntry)
	if _, ok := jc.(JobRegisterCommit); !ok || len(vs) != 0 {
		t.Fatalf("JobRegisterCommit = (%T, %v), want clean JobRegisterCommit", jc, vs)
	}
	regCh, _ := m.Decode(regEntry)
	_ = m.Apply(2, regCh, nil)

	// 2. JobStageCommit (Promote: DeleteOnly -> WriteOnly, no 0x06 put).
	woTbl, err := catalog.PromoteToWriteOnly(delOnlyTbl, jid)
	if err != nil {
		t.Fatal(err)
	}
	woRaw, err := catalog.EncodeDescriptor(woTbl)
	if err != nil {
		t.Fatal(err)
	}
	promEntry := logentry.Entry{
		LSN:            3,
		CatalogVersion: 3,
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: woRaw}},
	}
	jc, vs = runJobCheck(t, m, shardmap.MetaID, 3, promEntry)
	if sc, ok := jc.(JobStageCommit); !ok || sc.Action != JobStagePromote || len(vs) != 0 {
		t.Fatalf("JobStagePromote = (%T %+v, %v), want clean promote", jc, sc, vs)
	}
	promCh, _ := m.Decode(promEntry)
	_ = m.Apply(3, promCh, nil)

	// 3. JobBackfillChunkCommit (valid SHARED ADD INDEX chunk on row 1).
	ix := woTbl.Indexes[0]
	spec, err := codec.BitmapIndexByID(woTbl, ix.ID)
	if err != nil {
		t.Fatal(err)
	}
	enc1, err := spec.Encode([]types.Value{types.Int64Value(1), types.Int64Value(11)})
	if err != nil {
		t.Fatal(err)
	}
	const rid1 ids.RowID = 1
	row1WithID := codec.PrependRowID(row1Val, rid1)
	_, kt1, pk1, _ := tablekey.DecodeTableRowPrefix(row1Key, 0)
	mapKey1, _ := tablekey.RowIdMapKey(tableID, kt1, rid1)
	fwdKey1, _ := tablekey.BitmapForwardKeyEncoded(tableID, ix.ID, kt1, enc1.FwdVals[0], tablekey.BitmapChunkID(rid1))
	revKey1, _ := tablekey.BitmapReverseKey(tableID, ix.ID, kt1, rid1)
	var bm1 bitmap.Chunk
	bm1.Set(tablekey.BitmapChunkOffset(rid1))
	ctrKey, _ := tablekey.RowIdCounterKey(tableID, keyspace.NoTenant())
	prog1, _ := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         jid,
		StopSeq:       0,
		ProcessedRows: 1,
		Cursor:        jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: pk1},
	})
	ctrVal, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: 1})
	if err != nil {
		t.Fatal(err)
	}
	chunkEntry := logentry.Entry{
		LSN:            4,
		CatalogVersion: 3,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: ctrKey, Value: ctrVal},
			logentry.TablePut{Key: row1Key, Value: row1WithID},
			logentry.TablePut{Key: mapKey1, Value: pk1},
			logentry.TablePut{Key: fwdKey1, Value: bm1.Encode()},
			logentry.TablePut{Key: revKey1, Value: enc1.RevVal},
			logentry.TablePut{Key: keyspace.JobProgressKey(0, 0, jid), Value: prog1},
		},
	}
	jc, vs = runJobCheck(t, m, shardmap.GlobalID, 4, chunkEntry)
	if _, ok := jc.(JobBackfillChunkCommit); !ok || len(vs) != 0 {
		t.Fatalf("valid JobBackfillChunkCommit = (%T, %v), want clean", jc, vs)
	}

	// Negative test: modifying an unrelated row's column value in a valid backfill chunk MUST fail TX-2!
	row2BadKey, row2BadVal, err := ct.EncodeRow([]types.Value{types.Int64Value(2), types.Int64Value(999)})
	if err != nil {
		t.Fatal(err)
	}
	badChunkEntry := logentry.Entry{
		LSN:            4,
		CatalogVersion: 3,
		Mutations: append(chunkEntry.Mutations,
			logentry.TablePut{Key: row2BadKey, Value: codec.PrependRowID(row2BadVal, 2)},
		),
	}
	_, badVs := runJobCheck(t, m, shardmap.GlobalID, 4, badChunkEntry)
	if len(badVs) == 0 || !strings.HasPrefix(badVs[0], "TX-2:") {
		t.Fatalf("extra-row chunk violations = %v, want TX-2 violation", badVs)
	}

	// Apply valid chunk 1.
	chunkCh, _ := m.Decode(chunkEntry)
	_ = m.Apply(4, chunkCh, nil)

	// 4. JobControlCommit (PAUSE -> stop_seq 1, then RESUME -> stop_seq 2).
	pausedTbl, err := catalog.SetPendingDDLPaused(woTbl, jid, true)
	if err != nil {
		t.Fatal(err)
	}
	pausedTblRaw, _ := catalog.EncodeDescriptor(pausedTbl)
	recPaused := makeJobRec(jid, tableID, jobfmt.StatusPaused{}, 1, 1)
	recPausedRaw, _ := jobfmt.EncodeJobRecord(recPaused)
	pauseEntry := logentry.Entry{
		LSN:            5,
		CatalogVersion: 5,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: pausedTblRaw},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: recPausedRaw},
		},
	}
	jc, vs = runJobCheck(t, m, shardmap.MetaID, 5, pauseEntry)
	if _, ok := jc.(JobControlCommit); !ok || len(vs) != 0 {
		t.Fatalf("JobControlCommit PAUSE = (%T, %v), want clean", jc, vs)
	}
	pauseCh, _ := m.Decode(pauseEntry)
	_ = m.Apply(5, pauseCh, nil)

	resumedTbl, err := catalog.SetPendingDDLPaused(pausedTbl, jid, false)
	if err != nil {
		t.Fatal(err)
	}
	resumedTblRaw, _ := catalog.EncodeDescriptor(resumedTbl)
	recResumed := makeJobRec(jid, tableID, jobfmt.StatusRunning{}, 2, 1)
	recResumedRaw, _ := jobfmt.EncodeJobRecord(recResumed)
	resumeEntry := logentry.Entry{
		LSN:            6,
		CatalogVersion: 6,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: resumedTblRaw},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: recResumedRaw},
		},
	}
	jc, vs = runJobCheck(t, m, shardmap.MetaID, 6, resumeEntry)
	if _, ok := jc.(JobControlCommit); !ok || len(vs) != 0 {
		t.Fatalf("JobControlCommit RESUME = (%T, %v), want clean", jc, vs)
	}
	resumeCh, _ := m.Decode(resumeEntry)
	_ = m.Apply(6, resumeCh, nil)

	// JobStageCommit (ProgressUpdate).
	recProg := makeJobRec(jid, tableID, jobfmt.StatusRunning{}, 2, 2)
	recProgRaw, _ := jobfmt.EncodeJobRecord(recProg)
	progEntry := logentry.Entry{
		LSN:            7,
		CatalogVersion: 6,
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: keyspace.JobKey(jid), Value: recProgRaw}},
	}
	jc, vs = runJobCheck(t, m, shardmap.MetaID, 7, progEntry)
	if sc, ok := jc.(JobStageCommit); !ok || sc.Action != JobStageProgress || len(vs) != 0 {
		t.Fatalf("JobStageProgress = (%T %+v, %v), want clean", jc, sc, vs)
	}
	progCh, _ := m.Decode(progEntry)
	_ = m.Apply(7, progCh, nil)

	// JobStageCommit (Fail -> aborts PendingDDL and drops index span).
	abortedTbl, _, err := catalog.AbortOnlineDDL(resumedTbl, jid, nil)
	if err != nil {
		t.Fatal(err)
	}
	abortedRaw, _ := catalog.EncodeDescriptor(abortedTbl)
	dropped, err := catalog.DroppedSpans(resumedTbl, abortedTbl)
	if err != nil {
		t.Fatal(err)
	}
	recFail := makeJobRec(jid, tableID, jobfmt.StatusFailed{
		FinishedAt: opt.Some(ids.EpochMicros(999)),
		Failure:    jobfmt.JobFailure{Reason: reasons.UniqueViolation, Message: "dup"},
	}, 2, 2)
	recFailRaw, _ := jobfmt.EncodeJobRecord(recFail)
	failMuts := []logentry.Mutation{
		logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: abortedRaw},
		logentry.TablePut{Key: keyspace.JobKey(jid), Value: recFailRaw},
	}
	for _, sp := range dropped {
		failMuts = append(failMuts, logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End})
	}
	failEntry := logentry.Entry{LSN: 8, CatalogVersion: 8, Mutations: failMuts}
	jc, vs = runJobCheck(t, m, shardmap.MetaID, 8, failEntry)
	if sc, ok := jc.(JobStageCommit); !ok || sc.Action != JobStageFail || len(vs) != 0 {
		t.Fatalf("JobStageFail = (%T %+v, %v), want clean", jc, sc, vs)
	}
	failCh, _ := m.Decode(failEntry)
	_ = m.Apply(8, failCh, nil)

	// 5. JobProgressCleanupCommit (delete orphan 0x27 for terminal job).
	cleanEntry := logentry.Entry{
		LSN:            9,
		CatalogVersion: 8,
		Mutations:      []logentry.Mutation{logentry.TableDelete{Key: keyspace.JobProgressKey(0, 0, jid)}},
	}
	jc, vs = runJobCheck(t, m, shardmap.GlobalID, 9, cleanEntry)
	if _, ok := jc.(JobProgressCleanupCommit); !ok || len(vs) != 0 {
		t.Fatalf("JobProgressCleanupCommit = (%T, %v), want clean", jc, vs)
	}

	// 6. JobRetentionGCCommit (delete terminal 0x06 job record).
	gcEntry := logentry.Entry{
		LSN:            10,
		CatalogVersion: 8,
		Mutations:      []logentry.Mutation{logentry.TableDelete{Key: keyspace.JobKey(jid)}},
	}
	jc, vs = runJobCheck(t, m, shardmap.MetaID, 10, gcEntry)
	if _, ok := jc.(JobRetentionGCCommit); !ok || len(vs) != 0 {
		t.Fatalf("JobRetentionGCCommit = (%T, %v), want clean", jc, vs)
	}
}
