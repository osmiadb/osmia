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
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func makeSharedTestTable(t *testing.T, id ids.ObjectID) *catalog.Table {
	t.Helper()
	return &catalog.Table{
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

func mustEncodeDesc(t *testing.T, d catalog.Descriptor) []byte {
	t.Helper()
	b, err := catalog.EncodeDescriptor(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustEncodeJob(t *testing.T, rec jobfmt.JobRecord) []byte {
	t.Helper()
	b, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustEncodeProg(t *testing.T, p jobfmt.JobProgress) []byte {
	t.Helper()
	b, err := jobfmt.EncodeJobProgress(p)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func runJobCheck(t *testing.T, m *Model, shard ids.ShardID, lsn logentry.LSN, e logentry.Entry) (JobCommit, []string) {
	t.Helper()
	ch, err := m.Decode(e)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	jc, ok := ClassifyJobCommit(m, opt.Some(shard), opt.Some(e.LeaderTime), ch)
	if !ok {
		t.Fatalf("ClassifyJobCommit returned ok=false on shard %q for entry %+v", shard, e)
	}
	var got []string
	CheckJobCommit(m, opt.Some(shard), jc, ch, func(inv, format string, args ...any) {
		got = append(got, inv+": "+strings.TrimSpace(format))
	})
	return jc, got
}

func mustEncodeName(t *testing.T, kind catalog.ObjectKind, id catalog.ObjectID) []byte {
	t.Helper()
	b, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: kind, ID: id})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func seedBaseModel(t *testing.T, tbl *catalog.Table, rows ...[]types.Value) (*Model, [][]byte, [][]byte) {
	t.Helper()
	m := NewModel(sqlmodel.DefaultTenantLayout())
	ct := codec.Table{Def: tbl}
	muts := []logentry.Mutation{
		logentry.TablePut{Key: catalog.DescriptorKey(tbl.ID), Value: mustEncodeDesc(t, tbl)},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "t"), Value: mustEncodeName(t, catalog.KindTable, tbl.ID)},
	}
	var rks, rvs [][]byte
	for _, r := range rows {
		rk, rv, err := ct.EncodeRow(r)
		if err != nil {
			t.Fatal(err)
		}
		rks = append(rks, rk)
		rvs = append(rvs, rv)
		muts = append(muts, logentry.TablePut{Key: rk, Value: rv})
	}
	e := logentry.Entry{LSN: 1, CatalogVersion: 1, LeaderTime: ids.StampOf(time.Unix(1, 0).UTC()), Mutations: muts}
	ch, err := m.Decode(e)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.ApplyOnShard(opt.Some(shardmap.GlobalID), 1, ch, nil); err != nil {
		t.Fatal(err)
	}
	return m, rks, rvs
}

func requireTX2(t *testing.T, what string, vs []string) {
	t.Helper()
	if len(vs) == 0 || !strings.HasPrefix(vs[0], "TX-2:") {
		t.Fatalf("%s violations = %v, want TX-2 violation", what, vs)
	}
}

func TestJobCommitsAllShapesAndNegativeMutations(t *testing.T) {
	const tableID ids.ObjectID = 10
	const unrelatedID ids.ObjectID = 99
	tbl := makeSharedTestTable(t, tableID)
	unrelated := makeSharedTestTable(t, unrelatedID)
	m, rks, rvs := seedBaseModel(t, tbl,
		[]types.Value{types.Int64Value(1), types.Int64Value(11)},
		[]types.Value{types.Int64Value(2), types.Int64Value(22)},
	)
	row1Key, row1Val := rks[0], rvs[0]
	row2Key, row2Val := rks[1], rvs[1]

	jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000201")
	delOnlyTbl, err := catalog.BeginOnlineDDL(tbl, jid, catalog.StartAddIndex{Column: 2, KeyVersion: catalog.NewEntryKeyVersion})
	if err != nil {
		t.Fatal(err)
	}
	recRun := makeJobRec(jid, tableID, jobfmt.StatusRunning{}, 0, 0)
	idemPrefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	regEntry := logentry.Entry{
		LSN:            2,
		CatalogVersion: 2,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, delOnlyTbl)},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recRun)},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recRun)},
			logentry.TablePut{Key: append(bytes.Clone(idemPrefix), "k-reg"...), Value: []byte{1}},
		},
	}
	// F5: Register on Data Shard must be rejected by ClassifyJobCommit AND CheckJobCommit.
	regCh, err := m.Decode(regEntry)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := ClassifyJobCommit(m, opt.Some(shardmap.GlobalID), opt.None[ids.Stamp](), regCh); ok {
		t.Fatal("ClassifyJobCommit accepted Register on Data Shard")
	}
	var wrongShardVs []string
	CheckJobCommit(m, opt.Some(shardmap.GlobalID), JobRegisterCommit{Meta: JobCommitMeta{JobID: jid}, Record: recRun, TableID: tableID}, regCh, func(inv, format string, args ...any) {
		wrongShardVs = append(wrongShardVs, inv+": "+format)
	})
	requireTX2(t, "Register on Data Shard", wrongShardVs)

	// F1: Register renaming an existing column must fail TX-2.
	renamedDel := delOnlyTbl.Clone()
	renamedDel.Columns[1].Name = "k_renamed"
	_, vs := runJobCheck(t, m, shardmap.MetaID, 2, logentry.Entry{
		LSN: 2, CatalogVersion: 2,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, renamedDel)},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recRun)},
		},
	})
	requireTX2(t, "Register column rename", vs)

	// F1: Register rewriting an unrelated table must fail TX-2.
	_, vs = runJobCheck(t, m, shardmap.MetaID, 2, logentry.Entry{
		LSN: 2, CatalogVersion: 2,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, delOnlyTbl)},
			logentry.TablePut{Key: catalog.DescriptorKey(unrelatedID), Value: mustEncodeDesc(t, unrelated)},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recRun)},
		},
	})
	requireTX2(t, "Register unrelated table", vs)

	// Valid Register.
	jc, vs := runJobCheck(t, m, shardmap.MetaID, 2, regEntry)
	if _, ok := jc.(JobRegisterCommit); !ok || len(vs) != 0 {
		t.Fatalf("JobRegisterCommit = (%T, %v), want clean", jc, vs)
	}
	if err := m.ApplyOnShard(opt.Some(shardmap.MetaID), 2, regCh, nil); err != nil {
		t.Fatal(err)
	}

	// 2. JobPromoteCommit (DeleteOnly -> WriteOnly, no 0x06 put).
	woTbl, err := catalog.PromoteToWriteOnly(delOnlyTbl, jid)
	if err != nil {
		t.Fatal(err)
	}
	promEntry := logentry.Entry{
		LSN: 3, CatalogVersion: 3,
		Mutations: []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, woTbl)}},
	}
	promCh, err := m.Decode(promEntry)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := ClassifyJobCommit(m, opt.Some(shardmap.GlobalID), opt.None[ids.Stamp](), promCh); ok {
		t.Fatal("ClassifyJobCommit accepted Promote on Data Shard")
	}
	renamedWO := woTbl.Clone()
	renamedWO.Columns[1].Name = "k_bad"
	_, vs = runJobCheck(t, m, shardmap.MetaID, 3, logentry.Entry{
		LSN: 3, CatalogVersion: 3,
		Mutations: []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, renamedWO)}},
	})
	requireTX2(t, "Promote column rename", vs)

	jc, vs = runJobCheck(t, m, shardmap.MetaID, 3, promEntry)
	if _, ok := jc.(JobPromoteCommit); !ok || len(vs) != 0 {
		t.Fatalf("JobPromoteCommit = (%T, %v), want clean", jc, vs)
	}
	if err := m.ApplyOnShard(opt.Some(shardmap.MetaID), 3, promCh, nil); err != nil {
		t.Fatal(err)
	}

	// 3. JobBackfillChunkCommit (valid SHARED ADD INDEX chunk on row 1).
	ix := woTbl.Indexes[0]
	spec, err := codec.BitmapIndexByID(woTbl, ix.ID)
	if err != nil {
		t.Fatal(err)
	}
	enc1, _ := spec.Encode([]types.Value{types.Int64Value(1), types.Int64Value(11)})
	const rid1 ids.RowID = 1
	_, kt1, pk1, _ := tablekey.DecodeTableRowPrefix(row1Key, 0)
	mapKey1, _ := tablekey.RowIdMapKey(tableID, kt1, rid1)
	fwdKey1, _ := tablekey.BitmapForwardKeyEncoded(tableID, ix.ID, kt1, enc1.FwdVals[0], tablekey.BitmapChunkID(rid1))
	revKey1, _ := tablekey.BitmapReverseKey(tableID, ix.ID, kt1, rid1)
	var bm1 bitmap.Chunk
	bm1.Set(tablekey.BitmapChunkOffset(rid1))
	ctrKey, _ := tablekey.RowIdCounterKey(tableID, keyspace.NoTenant())
	ctrVal, _ := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: 1})
	progKey := keyspace.JobProgressKey(0, 0, jid)
	prog1 := mustEncodeProg(t, jobfmt.JobProgress{
		JobID: jid, StopSeq: 0, ProcessedRows: 1,
		Cursor: jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: pk1},
	})
	chunkEntry := logentry.Entry{
		LSN: 4, CatalogVersion: 3,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: ctrKey, Value: ctrVal},
			logentry.TablePut{Key: row1Key, Value: codec.PrependRowID(row1Val, rid1)},
			logentry.TablePut{Key: mapKey1, Value: pk1},
			logentry.TablePut{Key: fwdKey1, Value: bm1.Encode()},
			logentry.TablePut{Key: revKey1, Value: enc1.RevVal},
			logentry.TablePut{Key: progKey, Value: prog1},
		},
	}
	chunkCh, err := m.Decode(chunkEntry)
	if err != nil {
		t.Fatal(err)
	}
	// F5: chunk on Meta Shard must be rejected by ClassifyJobCommit AND checkBackfillChunk.
	if _, ok := ClassifyJobCommit(m, opt.Some(shardmap.MetaID), opt.None[ids.Stamp](), chunkCh); ok {
		t.Fatal("ClassifyJobCommit accepted BackfillChunk on Meta Shard")
	}
	var chunkMetaVs []string
	checkBackfillChunk(m, opt.Some(shardmap.MetaID), JobBackfillChunkCommit{
		Meta: JobCommitMeta{JobID: jid}, TableID: opt.Some(tableID), ProgressKey: string(progKey),
		Progress: jobfmt.JobProgress{JobID: jid, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: pk1}},
	}, chunkCh, func(inv, format string, args ...any) {
		chunkMetaVs = append(chunkMetaVs, inv+": "+format)
	})
	requireTX2(t, "BackfillChunk on Meta Shard", chunkMetaVs)

	// F2: CursorBucketDone skipping eligible rows must fail TX-2!
	progDoneSkip := mustEncodeProg(t, jobfmt.JobProgress{
		JobID: jid, StopSeq: 0, ProcessedRows: 0,
		Cursor: jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1},
	})
	_, vs = runJobCheck(t, m, shardmap.GlobalID, 4, logentry.Entry{
		LSN: 4, CatalogVersion: 3,
		Mutations: []logentry.Mutation{logentry.TablePut{Key: progKey, Value: progDoneSkip}},
	})
	requireTX2(t, "Index CursorBucketDone skipping eligible rows", vs)

	// F2: Missing row_id_map entry on rewritten SHARED row must fail TX-2!
	_, vs = runJobCheck(t, m, shardmap.GlobalID, 4, logentry.Entry{
		LSN: 4, CatalogVersion: 3,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: ctrKey, Value: ctrVal},
			logentry.TablePut{Key: row1Key, Value: codec.PrependRowID(row1Val, rid1)},
			logentry.TablePut{Key: fwdKey1, Value: bm1.Encode()},
			logentry.TablePut{Key: revKey1, Value: enc1.RevVal},
			logentry.TablePut{Key: progKey, Value: prog1},
		},
	})
	requireTX2(t, "Index chunk missing row_id_map", vs)

	// Negative test: modifying row 2's column value in chunk 1 MUST fail TX-2.
	ct := codec.Table{Def: tbl}
	row2BadKey, row2BadVal, _ := ct.EncodeRow([]types.Value{types.Int64Value(2), types.Int64Value(999)})
	_, vs = runJobCheck(t, m, shardmap.GlobalID, 4, logentry.Entry{
		LSN: 4, CatalogVersion: 3,
		Mutations: append(append([]logentry.Mutation(nil), chunkEntry.Mutations...),
			logentry.TablePut{Key: row2BadKey, Value: codec.PrependRowID(row2BadVal, 2)},
		),
	})
	requireTX2(t, "Index chunk altered row 2", vs)
	_ = row2Key
	_ = row2Val

	// Valid chunk 1.
	jc, vs = runJobCheck(t, m, shardmap.GlobalID, 4, chunkEntry)
	if _, ok := jc.(JobBackfillChunkCommit); !ok || len(vs) != 0 {
		t.Fatalf("valid JobBackfillChunkCommit = (%T, %v), want clean", jc, vs)
	}
	if err := m.ApplyOnShard(opt.Some(shardmap.GlobalID), 4, chunkCh, nil); err != nil {
		t.Fatal(err)
	}

	// 4. JobControlCommit (PAUSE): missing descriptor write MUST fail TX-2!
	recPaused := makeJobRec(jid, tableID, jobfmt.StatusPaused{}, 1, 1)
	_, vs = runJobCheck(t, m, shardmap.MetaID, 5, logentry.Entry{
		LSN: 5, CatalogVersion: 5,
		Mutations: []logentry.Mutation{logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recPaused)}},
	})
	requireTX2(t, "PAUSE missing descriptor write", vs)

	pausedTbl, err := catalog.SetPendingDDLPaused(woTbl, jid, true)
	if err != nil {
		t.Fatal(err)
	}
	pauseEntry := logentry.Entry{
		LSN: 5, CatalogVersion: 5,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, pausedTbl)},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recPaused)},
		},
	}
	jc, vs = runJobCheck(t, m, shardmap.MetaID, 5, pauseEntry)
	if _, ok := jc.(JobControlCommit); !ok || len(vs) != 0 {
		t.Fatalf("JobControlCommit PAUSE = (%T, %v), want clean", jc, vs)
	}
	pauseCh, _ := m.Decode(pauseEntry)
	if err := m.ApplyOnShard(opt.Some(shardmap.MetaID), 5, pauseCh, nil); err != nil {
		t.Fatal(err)
	}

	// RESUME.
	resumedTbl, _ := catalog.SetPendingDDLPaused(pausedTbl, jid, false)
	recResumed := makeJobRec(jid, tableID, jobfmt.StatusRunning{}, 2, 1)
	resumeEntry := logentry.Entry{
		LSN: 6, CatalogVersion: 6,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, resumedTbl)},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recResumed)},
		},
	}
	jc, vs = runJobCheck(t, m, shardmap.MetaID, 6, resumeEntry)
	if _, ok := jc.(JobControlCommit); !ok || len(vs) != 0 {
		t.Fatalf("JobControlCommit RESUME = (%T, %v), want clean", jc, vs)
	}
	resumeCh, _ := m.Decode(resumeEntry)
	if err := m.ApplyOnShard(opt.Some(shardmap.MetaID), 6, resumeCh, nil); err != nil {
		t.Fatal(err)
	}

	// JobProgressCommit (valid + decreasing processed_rows rejected).
	recProg := makeJobRec(jid, tableID, jobfmt.StatusRunning{}, 2, 2)
	progEntry := logentry.Entry{
		LSN: 7, CatalogVersion: 6,
		Mutations: []logentry.Mutation{logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recProg)}},
	}
	jc, vs = runJobCheck(t, m, shardmap.MetaID, 7, progEntry)
	if _, ok := jc.(JobProgressCommit); !ok || len(vs) != 0 {
		t.Fatalf("JobProgressCommit = (%T, %v), want clean", jc, vs)
	}
	recProgBack := makeJobRec(jid, tableID, jobfmt.StatusRunning{}, 2, 0)
	_, vs = runJobCheck(t, m, shardmap.MetaID, 7, logentry.Entry{
		LSN: 7, CatalogVersion: 6,
		Mutations: []logentry.Mutation{logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recProgBack)}},
	})
	requireTX2(t, "JobProgressCommit decreasing processed_rows", vs)
	progCh, _ := m.Decode(progEntry)
	if err := m.ApplyOnShard(opt.Some(shardmap.MetaID), 7, progCh, nil); err != nil {
		t.Fatal(err)
	}

	// F1: Finalize writing an ABORT descriptor must fail TX-2!
	abortedTbl, _, _ := catalog.AbortOnlineDDL(resumedTbl, jid, nil)
	dropped, _ := catalog.DroppedSpans(resumedTbl, abortedTbl)
	recSucc := makeJobRec(jid, tableID, jobfmt.StatusSucceeded{FinishedAt: 999}, 2, 2)
	badFinMuts := []logentry.Mutation{
		logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, abortedTbl)},
		logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recSucc)},
	}
	for _, sp := range dropped {
		badFinMuts = append(badFinMuts, logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End})
	}
	jc, vs = runJobCheck(t, m, shardmap.MetaID, 8, logentry.Entry{LSN: 8, CatalogVersion: 8, Mutations: badFinMuts})
	if _, ok := jc.(JobFinalizeCommit); !ok {
		t.Fatalf("expected JobFinalizeCommit, got %T", jc)
	}
	requireTX2(t, "Finalize writing ABORT descriptor", vs)

	// JobFailCommit (valid + wrong FINALIZE descriptor rejected).
	recFail := makeJobRec(jid, tableID, jobfmt.StatusFailed{
		FinishedAt:   opt.Some(ids.EpochMicros(999)),
		Failure:      jobfmt.JobFailure{Reason: reasons.UniqueViolation, Message: "dup"},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}, 2, 2)
	finalizedTbl, _, _ := catalog.FinalizeOnlineDDL(resumedTbl, jid, nil)
	_, vs = runJobCheck(t, m, shardmap.MetaID, 8, logentry.Entry{
		LSN: 8, CatalogVersion: 8,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, finalizedTbl)},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recFail)},
		},
	})
	requireTX2(t, "Fail writing Finalize descriptor", vs)

	failMuts := []logentry.Mutation{
		logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, abortedTbl)},
		logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recFail)},
	}
	for _, sp := range dropped {
		failMuts = append(failMuts, logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End})
	}
	failEntry := logentry.Entry{LSN: 8, CatalogVersion: 8, Mutations: failMuts}
	jc, vs = runJobCheck(t, m, shardmap.MetaID, 8, failEntry)
	if _, ok := jc.(JobFailCommit); !ok || len(vs) != 0 {
		t.Fatalf("JobFailCommit = (%T, %v), want clean", jc, vs)
	}
	failCh, _ := m.Decode(failEntry)
	if err := m.ApplyOnShard(opt.Some(shardmap.MetaID), 8, failCh, nil); err != nil {
		t.Fatal(err)
	}

	// 5. JobProgressCleanupCommit (valid + Meta shard rejected).
	cleanEntry := logentry.Entry{
		LSN: 9, CatalogVersion: 8,
		Mutations: []logentry.Mutation{logentry.TableDelete{Key: keyspace.JobProgressKey(0, 0, jid)}},
	}
	cleanCh, _ := m.Decode(cleanEntry)
	if _, ok := ClassifyJobCommit(m, opt.Some(shardmap.MetaID), opt.None[ids.Stamp](), cleanCh); ok {
		t.Fatal("ClassifyJobCommit accepted ProgressCleanup on Meta Shard")
	}
	jc, vs = runJobCheck(t, m, shardmap.GlobalID, 9, cleanEntry)
	if _, ok := jc.(JobProgressCleanupCommit); !ok || len(vs) != 0 {
		t.Fatalf("JobProgressCleanupCommit = (%T, %v), want clean", jc, vs)
	}

	// 6. JobRetentionGCCommit (valid + Data Shard rejected + unknown job rejected).
	gcEntry := logentry.Entry{
		LSN: 10, CatalogVersion: 8,
		Mutations: []logentry.Mutation{logentry.TableDelete{Key: keyspace.JobKey(jid)}},
	}
	gcCh, _ := m.Decode(gcEntry)
	if _, ok := ClassifyJobCommit(m, opt.Some(shardmap.GlobalID), opt.None[ids.Stamp](), gcCh); ok {
		t.Fatal("ClassifyJobCommit accepted RetentionGC on Data Shard")
	}
	jc, vs = runJobCheck(t, m, shardmap.MetaID, 10, gcEntry)
	if _, ok := jc.(JobRetentionGCCommit); !ok || len(vs) != 0 {
		t.Fatalf("JobRetentionGCCommit = (%T, %v), want clean", jc, vs)
	}
	unknownJID, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000299")
	_, vs = runJobCheck(t, m, shardmap.MetaID, 10, logentry.Entry{
		LSN: 10, CatalogVersion: 8,
		Mutations: []logentry.Mutation{logentry.TableDelete{Key: keyspace.JobKey(unknownJID)}},
	})
	requireTX2(t, "RetentionGC unknown job", vs)

	// F6: applyJobMutations decode error propagates from Model.Apply.
	badApplyCh := NewEntryChanges()
	badApplyCh.Jobs = []logentry.Mutation{logentry.TablePut{Key: keyspace.JobKey(jid), Value: []byte("corrupt")}}
	if err := m.Apply(11, badApplyCh, nil); err == nil {
		t.Fatal("Model.Apply swallowed corrupt job mutation error")
	}
}

func TestJobCommitsChunkKindsAndControlKillAbort(t *testing.T) {
	// Unique, validation (CHECK), AddColumn (constant DEFAULT), and
	// Register/Abort with nominal type users.
	jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000250")
	const tblID ids.ObjectID = 20
	base := &catalog.Table{
		ID: tblID, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: types.Of(types.Int64)},
			{ID: 2, Name: "v", Type: types.Of(types.Int64)},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	ct := codec.Table{Def: base}
	rk1, rv1, err := ct.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(5)})
	if err != nil {
		t.Fatal(err)
	}
	progKey := keyspace.JobProgressKey(0, 0, jid)
	doneProg := mustEncodeProg(t, jobfmt.JobProgress{
		JobID: jid, StopSeq: 0, ProcessedRows: 1,
		Cursor: jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1},
	})

	// 1. Unique chunk: skip -> TX-2, valid -> clean.
	t.Run("unique", func(t *testing.T) {
		m, _, _ := seedBaseModel(t, base, []types.Value{types.Int64Value(1), types.Int64Value(5)})
		del, _ := catalog.BeginOnlineDDL(base, jid, catalog.StartAddUnique{Name: "uq_v", Columns: []catalog.ColumnID{2}, KeyVersion: catalog.NewEntryKeyVersion})
		wo, _ := catalog.PromoteToWriteOnly(del, jid)
		ch, _ := m.Decode(logentry.Entry{LSN: 2, CatalogVersion: 2, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: mustEncodeDesc(t, wo)},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, makeJobRec(jid, tblID, jobfmt.StatusRunning{}, 0, 0))},
		}})
		_ = m.ApplyOnShard(opt.Some(shardmap.MetaID), 2, ch, nil)

		_, vs := runJobCheck(t, m, shardmap.GlobalID, 3, logentry.Entry{
			LSN: 3, CatalogVersion: 2, Mutations: []logentry.Mutation{logentry.TablePut{Key: progKey, Value: doneProg}},
		})
		requireTX2(t, "unique chunk skipping row", vs)

		uks, _ := codec.Table{Def: wo}.UniqueKeys([]types.Value{types.Int64Value(1), types.Int64Value(5)})
		_, vs = runJobCheck(t, m, shardmap.GlobalID, 3, logentry.Entry{
			LSN: 3, CatalogVersion: 2, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: uks[0], Value: nil},
				logentry.TablePut{Key: progKey, Value: doneProg},
			},
		})
		if len(vs) != 0 {
			t.Fatalf("valid unique chunk violations = %v", vs)
		}
	})

	// 2. Validation (ADD CHECK): violating row -> TX-2; clean row -> 0 violations.
	t.Run("validation_check", func(t *testing.T) {
		mBad, _, _ := seedBaseModel(t, base, []types.Value{types.Int64Value(1), types.Int64Value(-1)})
		wo, _ := catalog.BeginOnlineDDL(base, jid, catalog.StartAddCheck{Name: "ck_pos", Condition: catalog.Expression{SQL: "v >= 0"}})
		ch, _ := mBad.Decode(logentry.Entry{LSN: 2, CatalogVersion: 2, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: mustEncodeDesc(t, wo)},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, makeJobRec(jid, tblID, jobfmt.StatusRunning{}, 0, 0))},
		}})
		_ = mBad.ApplyOnShard(opt.Some(shardmap.MetaID), 2, ch, nil)
		_, vs := runJobCheck(t, mBad, shardmap.GlobalID, 3, logentry.Entry{
			LSN: 3, CatalogVersion: 2, Mutations: []logentry.Mutation{logentry.TablePut{Key: progKey, Value: doneProg}},
		})
		requireTX2(t, "validation CHECK skipped violating row", vs)

		mOK, _, _ := seedBaseModel(t, base, []types.Value{types.Int64Value(1), types.Int64Value(5)})
		chOK, _ := mOK.Decode(logentry.Entry{LSN: 2, CatalogVersion: 2, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: mustEncodeDesc(t, wo)},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, makeJobRec(jid, tblID, jobfmt.StatusRunning{}, 0, 0))},
		}})
		_ = mOK.ApplyOnShard(opt.Some(shardmap.MetaID), 2, chOK, nil)
		_, vs = runJobCheck(t, mOK, shardmap.GlobalID, 3, logentry.Entry{
			LSN: 3, CatalogVersion: 2, Mutations: []logentry.Mutation{logentry.TablePut{Key: progKey, Value: doneProg}},
		})
		if len(vs) != 0 {
			t.Fatalf("valid CHECK chunk violations = %v", vs)
		}
	})

	// 3. AddColumn constant DEFAULT, and Register/KILL with nominal types.
	t.Run("add_column_default_and_auto", func(t *testing.T) {
		m, _, _ := seedBaseModel(t, base, []types.Value{types.Int64Value(1), types.Int64Value(5)})
		del, err := catalog.BeginOnlineDDL(base, jid, catalog.StartBackfillColumn{Column: catalog.Column{
			Name:    "dcol",
			Type:    types.Of(types.Int64),
			Default: &catalog.Expression{SQL: "42"},
		}})
		if err != nil {
			t.Fatal(err)
		}
		wo, err := catalog.PromoteToWriteOnly(del, jid)
		if err != nil {
			t.Fatal(err)
		}
		ch, _ := m.Decode(logentry.Entry{LSN: 2, CatalogVersion: 2, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: mustEncodeDesc(t, wo)},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, makeJobRec(jid, tblID, jobfmt.StatusRunning{}, 0, 0))},
		}})
		_ = m.ApplyOnShard(opt.Some(shardmap.MetaID), 2, ch, nil)

		// Wrong default value (99 != 42) must fail TX-2.
		ctWO := codec.Table{Def: wo}
		_, badVal, err := ctWO.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(5), types.Int64Value(99)})
		if err != nil {
			t.Fatal(err)
		}
		_, vs := runJobCheck(t, m, shardmap.GlobalID, 3, logentry.Entry{
			LSN: 3, CatalogVersion: 2, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: rk1, Value: badVal},
				logentry.TablePut{Key: progKey, Value: doneProg},
			},
		})
		requireTX2(t, "AddColumn wrong DEFAULT value", vs)

		// Skipped row must fail TX-2.
		_, vs = runJobCheck(t, m, shardmap.GlobalID, 3, logentry.Entry{
			LSN: 3, CatalogVersion: 2, Mutations: []logentry.Mutation{logentry.TablePut{Key: progKey, Value: doneProg}},
		})
		requireTX2(t, "AddColumn skipped missing row", vs)

		// Valid default value passes.
		_, goodVal, err := ctWO.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(5), types.Int64Value(42)})
		if err != nil {
			t.Fatal(err)
		}
		_, vs = runJobCheck(t, m, shardmap.GlobalID, 3, logentry.Entry{
			LSN: 3, CatalogVersion: 2, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: rk1, Value: goodVal},
				logentry.TablePut{Key: progKey, Value: doneProg},
			},
		})
		if len(vs) != 0 {
			t.Fatalf("valid AddColumn DEFAULT chunk violations = %v", vs)
		}
		_ = rv1

		// Register + Abort with PendingSetColumnTenantType checks ch.Types!
		const typeID ids.ObjectID = 77
		nt := &catalog.NominalType{ID: typeID, Base: types.Of(types.String), IsTenant: true}
		mTT, _, _ := seedBaseModel(t, &catalog.Table{
			ID: tblID, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
			Columns: []catalog.Column{
				{ID: 1, Name: "id", Type: types.Of(types.Int64)},
				{ID: 2, Name: "tn", Type: types.Of(types.String)},
			},
			PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
		})
		ntCh, _ := mTT.Decode(logentry.Entry{LSN: 2, CatalogVersion: 2, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(typeID), Value: mustEncodeDesc(t, nt)},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "tt"), Value: mustEncodeName(t, catalog.KindType, typeID)},
		}})
		_ = mTT.ApplyOnShard(opt.Some(shardmap.MetaID), 2, ntCh, nil)
		baseTT := mTT.tables[tblID]
		woTT, err := catalog.BeginOnlineDDL(baseTT, jid, catalog.StartSetColumnTenantType{
			Column: 2, TenantTypeID: ids.TenantTypeID(typeID), Schema: "public", Name: "tt",
		})
		if err != nil {
			t.Fatal(err)
		}
		// Register missing ch.Types update must fail TX-2!
		_, vs = runJobCheck(t, mTT, shardmap.MetaID, 3, logentry.Entry{
			LSN: 3, CatalogVersion: 3, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: mustEncodeDesc(t, woTT)},
				logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, makeJobRec(jid, tblID, jobfmt.StatusRunning{}, 0, 0))},
			},
		})
		requireTX2(t, "Register SetColumnTenantType missing ch.Types", vs)

		// Register with exact ch.Types update passes!
		ntWithUser := nt.Clone()
		ntWithUser.AddUser(catalog.TypeUser{UserKind: catalog.KindTable, Table: tblID, Column: 2, TableName: "public.t"})
		regTT := logentry.Entry{
			LSN: 3, CatalogVersion: 3, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: mustEncodeDesc(t, woTT)},
				logentry.TablePut{Key: catalog.DescriptorKey(typeID), Value: mustEncodeDesc(t, ntWithUser)},
				logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, makeJobRec(jid, tblID, jobfmt.StatusRunning{}, 0, 0))},
			},
		}
		_, vs = runJobCheck(t, mTT, shardmap.MetaID, 3, regTT)
		if len(vs) != 0 {
			t.Fatalf("valid Register SetColumnTenantType violations = %v", vs)
		}
		regTTCh, _ := mTT.Decode(regTT)
		_ = mTT.ApplyOnShard(opt.Some(shardmap.MetaID), 3, regTTCh, nil)

		// KILL missing ch.Types removal must fail TX-2!
		abortedTT, _, _ := catalog.AbortOnlineDDL(woTT, jid, nil)
		recKill := makeJobRec(jid, tblID, jobfmt.StatusKilled{FinishedAt: 500}, 1, 0)
		_, vs = runJobCheck(t, mTT, shardmap.MetaID, 4, logentry.Entry{
			LSN: 4, CatalogVersion: 4, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: mustEncodeDesc(t, abortedTT)},
				logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recKill)},
			},
		})
		requireTX2(t, "KILL SetColumnTenantType missing ch.Types", vs)

		// KILL with exact ch.Types removal passes!
		_, vs = runJobCheck(t, mTT, shardmap.MetaID, 4, logentry.Entry{
			LSN: 4, CatalogVersion: 4, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: mustEncodeDesc(t, abortedTT)},
				logentry.TablePut{Key: catalog.DescriptorKey(typeID), Value: mustEncodeDesc(t, nt)},
				logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recKill)},
			},
		})
		if len(vs) != 0 {
			t.Fatalf("valid KILL SetColumnTenantType violations = %v", vs)
		}
	})
}

func TestDispatchDataShardCommitDisjointClasses(t *testing.T) {
	const (
		tblID ids.ObjectID     = 50
		tt    ids.TenantTypeID = 100
	)
	tn := keyspace.ForTenant(tt, "t1")
	tenantShard := shardmap.DataShardID(1)
	tenantColType := types.NominalOf(
		types.NominalTarget{ID: ids.ObjectID(tt), Schema: catalog.PublicName, Name: "ws_id", IsTenant: true},
		types.Of(types.String),
	)
	tbl := &catalog.Table{
		ID: tblID, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		TenantColumn: 1, TenantType: tt,
		Columns: []catalog.Column{
			{ID: 1, Name: "tid", Type: tenantColType},
			{ID: 2, Name: "id", Type: types.Of(types.Int64)},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{2}},
	}
	m := NewModel(sqlmodel.DefaultTenantLayout())
	seedCh, err := m.Decode(logentry.Entry{
		LSN: 1, CatalogVersion: 1,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: mustEncodeDesc(t, tbl)},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "items"), Value: mustEncodeName(t, catalog.KindTable, tblID)},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.ApplyOnShard(opt.Some(tenantShard), 1, seedCh, nil); err != nil {
		t.Fatal(err)
	}

	mustKey := func(k []byte, err error) []byte {
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000501")
	makeDMLRec := func(scope jobfmt.DMLScope, st jobfmt.JobStatus) []byte {
		b, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
			ID:            jid,
			Statement:     "",
			Status:        st,
			ProcessedRows: 0,
			StartedAt:     100,
			StopSeq:       0,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec:          jobfmt.DMLJobSpec{Scope: scope, Statement: jobfmt.DMLUpdate{}, TargetNamespaceID: opt.None[ids.ObjectID](), TargetTableID: tblID, FrozenNow: 100},
		})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	tnScope := jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false}
	cursorVal, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{StopSeq: 0, ProcessedRows: 0, PrimaryKey: []byte{1}})
	if err != nil {
		t.Fatal(err)
	}
	payloadVal, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{RawSQL: "START JOB UPDATE items SET id = id", Params: nil, ReferencedTableIDs: nil})
	if err != nil {
		t.Fatal(err)
	}
	stmtVal, err := jobfmt.EncodeJobStatement(jobfmt.JobStatement{Statement: "START JOB UPDATE items SET id = id"})
	if err != nil {
		t.Fatal(err)
	}
	rowKey, rowVal, err := (codec.Table{Def: tbl}).EncodeRow([]types.Value{types.StringValue("t1"), types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	tenantSpan, err := tablekey.TableRowSpan(tblID, tn.Scope())
	if err != nil {
		t.Fatal(err)
	}
	truncateSpan := tablekey.TableRowGroupSpan(tblID)
	fenceKey, err := keyspace.TenantFenceKey(tn)
	if err != nil {
		t.Fatal(err)
	}
	activeKey := mustKey(keyspace.ActiveDmlJobKey(tn, jid))
	termKey := mustKey(keyspace.TenantJobKey(tn, jid))
	cursorKey := mustKey(keyspace.JobRowCursorKey(tn, jid))
	payloadKey := mustKey(keyspace.JobPayloadKey(tn, jid))
	stmtKey := mustKey(keyspace.JobStatementKey(tn, jid))
	progKey := keyspace.JobProgressKey(tt, tn.Bucket(), jid)
	progVal := mustEncodeProg(t, jobfmt.JobProgress{JobID: jid, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorAfterRow{TenantID: opt.Some("t1"), PrimaryKey: []byte{1}}})
	idemKey := append(mustKey(keyspace.IdempotencyKeyPrefix(tn)), "k1"...)

	allClasses := []DataShardCommitClass{
		CommitClassCatalogSync{},
		CommitClassPreStartFixup{},
		CommitClassFenceOrPurge{},
		CommitClassTableTTLChunk{},
		CommitClassBackgroundJobChunk{},
		CommitClassDMLJobControlOrRegister{},
		CommitClassProgressCleanup{},
		CommitClassRetentionGC{},
		CommitClassForegroundSQL{},
	}

	mustSpan := func(sp keyspace.Span, err error) keyspace.Span {
		if err != nil {
			t.Fatal(err)
		}
		return sp
	}
	tenantSpans := []struct {
		name string
		span keyspace.Span
	}{
		{"TableRow", tenantSpan},
		{"IndexEntry", mustSpan(tablekey.IndexEntrySpan(tblID, 1, tn.Scope()))},
		{"UniqueEntry", mustSpan(tablekey.UniqueEntrySpan(tblID, 1, tn.Scope()))},
		{"AutoIncrement", mustSpan(tablekey.AutoIncrementSpan(tblID, 2, tn.Scope()))},
		{"IdempotencyKey", mustSpan(keyspace.IdempotencyKeySpan(tn.Scope()))},
		{"ColumnarWatermark", mustSpan(tablekey.ColumnarWatermarkSpan(tblID, tn.Scope()))},
		{"RowIdCounter", mustSpan(tablekey.RowIdCounterSpan(tblID, tn.Scope()))},
		{"TenantStats", mustSpan(keyspace.TenantStatsSpan(tn.Scope()))},
		{"TenantJob", mustSpan(keyspace.TenantJobSpan(tn.Scope()))},
		{"ActiveDmlJob", mustSpan(keyspace.ActiveDmlJobSpan(tn.Scope()))},
		{"JobData", mustSpan(keyspace.JobDataSpan(tn.Scope()))},
	}

	cases := []struct {
		name      string
		shard     ids.ShardID
		prevCat   logentry.LSN
		fixup     bool
		ttlOrigin bool
		catVer    logentry.LSN
		muts      []logentry.Mutation
		want      DataShardCommitClass
	}{
		{
			name: "catalog_sync_beats_pre_start_fixup", shard: tenantShard, prevCat: 1, catVer: 2, fixup: true,
			muts: []logentry.Mutation{logentry.TablePut{Key: activeKey, Value: makeDMLRec(tnScope, jobfmt.StatusPaused{})}},
			want: CommitClassCatalogSync{},
		},
		{
			name: "catalog_sync_beats_fence_or_purge", shard: tenantShard, prevCat: 1, catVer: 2,
			muts: []logentry.Mutation{logentry.TablePut{Key: fenceKey, Value: []byte{1}}},
			want: CommitClassCatalogSync{},
		},
		{
			name: "catalog_sync_beats_table_ttl_chunk", shard: tenantShard, prevCat: 1, catVer: 2, ttlOrigin: true,
			muts: []logentry.Mutation{logentry.TableDelete{Key: rowKey}},
			want: CommitClassCatalogSync{},
		},
		{
			name: "catalog_sync_beats_active_dml_delete", shard: tenantShard, prevCat: 1, catVer: 2,
			muts: []logentry.Mutation{
				logentry.TableDelete{Key: activeKey},
				logentry.TablePut{Key: termKey, Value: makeDMLRec(tnScope, jobfmt.StatusKilled{FinishedAt: 200})},
			},
			want: CommitClassCatalogSync{},
		},
		{
			name: "pre_start_fixup", shard: tenantShard, prevCat: 1, catVer: 1, fixup: true,
			muts: []logentry.Mutation{logentry.TablePut{Key: activeKey, Value: makeDMLRec(tnScope, jobfmt.StatusPaused{})}},
			want: CommitClassPreStartFixup{},
		},
		{
			name: "pre_start_fixup_beats_fence_or_purge", shard: tenantShard, prevCat: 1, catVer: 1, fixup: true,
			muts: []logentry.Mutation{logentry.TablePut{Key: fenceKey, Value: []byte{1}}},
			want: CommitClassPreStartFixup{},
		},
		{
			name: "fence_put_beats_active_dml_update", shard: tenantShard, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{
				logentry.TablePut{Key: fenceKey, Value: []byte{1}},
				logentry.TablePut{Key: activeKey, Value: makeDMLRec(tnScope, jobfmt.StatusPaused{})},
			},
			want: CommitClassFenceOrPurge{},
		},
		{
			name: "fence_or_purge_beats_table_ttl_chunk", shard: tenantShard, prevCat: 1, catVer: 1, ttlOrigin: true,
			muts: []logentry.Mutation{logentry.TablePut{Key: fenceKey, Value: []byte{1}}},
			want: CommitClassFenceOrPurge{},
		},
		{
			name: "table_ttl_chunk_with_delete_and_stream_append", shard: tenantShard, prevCat: 1, catVer: 1, ttlOrigin: true,
			muts: []logentry.Mutation{
				logentry.TableDelete{Key: rowKey},
				logentry.StreamAppend{Stream: 7, Events: [][]byte{[]byte("hook")}},
			},
			want: CommitClassTableTTLChunk{},
		},
		{
			name: "bg_dml_chunk_cursor_only_zero_rows", shard: tenantShard, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{logentry.TablePut{Key: cursorKey, Value: cursorVal}},
			want: CommitClassBackgroundJobChunk{},
		},
		{
			name: "bg_ddl_chunk_progress_put", shard: tenantShard, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{logentry.TablePut{Key: progKey, Value: progVal}},
			want: CommitClassBackgroundJobChunk{},
		},
		{
			name: "bg_dml_terminal_succeeded_with_final_row", shard: tenantShard, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{
				logentry.TablePut{Key: termKey, Value: makeDMLRec(tnScope, jobfmt.StatusSucceeded{FinishedAt: 300})},
				logentry.TableDelete{Key: activeKey},
				logentry.TablePut{Key: rowKey, Value: rowVal},
			},
			want: CommitClassBackgroundJobChunk{},
		},
		{
			name: "bg_dml_terminal_succeeded_zero_match", shard: tenantShard, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{
				logentry.TablePut{Key: termKey, Value: makeDMLRec(tnScope, jobfmt.StatusSucceeded{FinishedAt: 300})},
				logentry.TableDelete{Key: activeKey},
			},
			want: CommitClassBackgroundJobChunk{},
		},
		{
			name: "bg_global_dml_terminal_succeeded_with_final_row", shard: shardmap.GlobalID, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{
				logentry.TablePut{Key: keyspace.JobKey(jid), Value: makeDMLRec(jobfmt.DMLGlobal{LeaseEpoch: 1}, jobfmt.StatusSucceeded{FinishedAt: 300})},
				logentry.TablePut{Key: rowKey, Value: rowVal},
			},
			want: CommitClassBackgroundJobChunk{},
		},
		{
			name: "bg_global_dml_terminal_succeeded_zero_match", shard: shardmap.GlobalID, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{
				logentry.TablePut{Key: keyspace.JobKey(jid), Value: makeDMLRec(jobfmt.DMLGlobal{LeaseEpoch: 1}, jobfmt.StatusSucceeded{FinishedAt: 300})},
			},
			want: CommitClassBackgroundJobChunk{},
		},
		{
			name: "dml_register_0x2a_0x2b_0x05_no_row_mut", shard: tenantShard, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{
				logentry.TablePut{Key: activeKey, Value: makeDMLRec(tnScope, jobfmt.StatusRunning{})},
				logentry.TablePut{Key: payloadKey, Value: payloadVal},
				logentry.TablePut{Key: stmtKey, Value: stmtVal},
				logentry.TablePut{Key: idemKey, Value: []byte{1}},
			},
			want: CommitClassDMLJobControlOrRegister{},
		},
		{
			name: "dml_kill_0x2a_delete_0x28_put_0x2b_delete", shard: tenantShard, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{
				logentry.TableDelete{Key: activeKey},
				logentry.TableDelete{Key: cursorKey},
				logentry.TablePut{Key: termKey, Value: makeDMLRec(tnScope, jobfmt.StatusKilled{FinishedAt: 300})},
			},
			want: CommitClassDMLJobControlOrRegister{},
		},
		{
			name: "dml_global_register_0x06_no_row_mut", shard: shardmap.GlobalID, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{
				logentry.TablePut{Key: keyspace.JobKey(jid), Value: makeDMLRec(jobfmt.DMLGlobal{LeaseEpoch: 1}, jobfmt.StatusRunning{})},
			},
			want: CommitClassDMLJobControlOrRegister{},
		},
		{
			name: "progress_cleanup_0x27_delete_only", shard: tenantShard, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{logentry.TableDelete{Key: progKey}},
			want: CommitClassProgressCleanup{},
		},
		{
			name: "progress_cleanup_beats_retention_gc", shard: tenantShard, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{
				logentry.TableDelete{Key: progKey},
				logentry.TableDelete{Key: termKey},
			},
			want: CommitClassProgressCleanup{},
		},
		{
			name: "retention_gc_0x28_delete_only", shard: tenantShard, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{
				logentry.TableDelete{Key: termKey},
				logentry.TableDelete{Key: stmtKey},
			},
			want: CommitClassRetentionGC{},
		},
		{
			name: "retention_gc_global_0x06_delete_only", shard: shardmap.GlobalID, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{logentry.TableDelete{Key: keyspace.JobKey(jid)}},
			want: CommitClassRetentionGC{},
		},
		{
			name: "foreground_sql_row_put", shard: tenantShard, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{logentry.TablePut{Key: rowKey, Value: rowVal}},
			want: CommitClassForegroundSQL{},
		},
		{
			name: "foreground_sql_truncate_table_is_not_purge", shard: tenantShard, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{logentry.TableDeleteRange{Lower: truncateSpan.Start, Upper: truncateSpan.End}},
			want: CommitClassForegroundSQL{},
		},
	}
	for _, ts := range tenantSpans {
		cases = append(cases, struct {
			name      string
			shard     ids.ShardID
			prevCat   logentry.LSN
			fixup     bool
			ttlOrigin bool
			catVer    logentry.LSN
			muts      []logentry.Mutation
			want      DataShardCommitClass
		}{
			name: "purge_tenant_range_" + ts.name, shard: tenantShard, prevCat: 1, catVer: 1,
			muts: []logentry.Mutation{logentry.TableDeleteRange{Lower: ts.span.Start, Upper: ts.span.End}},
			want: CommitClassFenceOrPurge{},
		})
	}

	seen := map[DataShardCommitClass]bool{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := logentry.Entry{LSN: 2, CatalogVersion: tc.catVer, TTLOrigin: tc.ttlOrigin, Mutations: tc.muts}
			ch, err := m.Decode(e)
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			got, err := DispatchDataShardCommit(DataShardCommitInput{
				Model:              m,
				Shard:              tc.shard,
				PrevCatalogVersion: tc.prevCat,
				IsPreStartFixup:    tc.fixup,
				Entry:              e,
				Changes:            ch,
			})
			if err != nil {
				t.Fatalf("DispatchDataShardCommit: %v", err)
			}
			if got != tc.want {
				t.Fatalf("class = %s, want %s", got, tc.want)
			}
			matched := 0
			label := MatchDataShardCommitClass(got, DataShardCommitCases[string]{
				CatalogSync:             func() string { matched++; return "CatalogSync" },
				PreStartFixup:           func() string { matched++; return "PreStartFixup" },
				FenceOrPurge:            func() string { matched++; return "FenceOrPurge" },
				TableTTLChunk:           func() string { matched++; return "TableTTLChunk" },
				BackgroundJobChunk:      func() string { matched++; return "BackgroundJobChunk" },
				DMLJobControlOrRegister: func() string { matched++; return "DMLJobControlOrRegister" },
				ProgressCleanup:         func() string { matched++; return "ProgressCleanup" },
				RetentionGC:             func() string { matched++; return "RetentionGC" },
				ForegroundSQL:           func() string { matched++; return "ForegroundSQL" },
			})
			if matched != 1 || label != got.String() {
				t.Fatalf("Match produced (%d, %q), want (1, %q)", matched, label, got.String())
			}
			seen[got] = true
		})
	}
	for _, cls := range allClasses {
		if !seen[cls] {
			t.Errorf("class %s was not exercised", cls)
		}
	}

	unknownSpan := mustSpan(tablekey.TableRowSpan(77, tn.Scope()))
	unknownIdxSpan := mustSpan(tablekey.IndexEntrySpan(77, 1, tn.Scope()))
	badJobDataKey := append(mustKey(keyspace.JobDataPrefix(tn)), 0x99)
	leaseKey := keyspace.TableJobLeaseKey(tblID, tenantShard)
	leaseVal, err := keyspace.EncodeTableJobLeaseEpoch(ids.LeaseEpoch(1))
	if err != nil {
		t.Fatal(err)
	}
	mustDecode := func(muts ...logentry.Mutation) *EntryChanges {
		c, derr := m.Decode(logentry.Entry{LSN: 2, Mutations: muts})
		if derr != nil {
			t.Fatal(derr)
		}
		return c
	}
	errCases := []struct {
		name    string
		model   *Model
		shard   ids.ShardID
		ch      *EntryChanges
		wantErr string
	}{
		{"meta_shard", m, shardmap.MetaID, NewEntryChanges(), "Meta shard"},
		{"nil_model", nil, tenantShard, NewEntryChanges(), "model is nil"},
		{"nil_changes", m, tenantShard, nil, "changes are nil"},
		{"corrupt_tenant_job_value", m, tenantShard, func() *EntryChanges {
			c := NewEntryChanges()
			c.TenantJobs = []logentry.Mutation{logentry.TablePut{Key: termKey, Value: []byte("corrupt")}}
			return c
		}(), "invalid tenant_job record"},
		{"malformed_job_data_key", m, tenantShard, func() *EntryChanges {
			c := NewEntryChanges()
			c.JobData = []logentry.Mutation{
				logentry.TablePut{Key: cursorKey, Value: cursorVal},
				logentry.TablePut{Key: badJobDataKey, Value: nil},
			}
			return c
		}(), "invalid job_data put key"},
		{"active_job_put_with_stream_and_no_cursor", m, tenantShard, func() *EntryChanges {
			c := NewEntryChanges()
			c.ActiveDMLJobs = []logentry.Mutation{logentry.TablePut{Key: activeKey, Value: makeDMLRec(tnScope, jobfmt.StatusRunning{})}}
			c.Events = []logentry.Mutation{logentry.StreamAppend{Stream: 7, Events: [][]byte{[]byte("x")}}}
			return c
		}(), "matching no job class"},
		{"active_job_put_with_row_and_no_cursor", m, tenantShard, func() *EntryChanges {
			c := NewEntryChanges()
			c.ActiveDMLJobs = []logentry.Mutation{logentry.TablePut{Key: activeKey, Value: makeDMLRec(tnScope, jobfmt.StatusRunning{})}}
			c.Puts[string(rowKey)] = rowVal
			return c
		}(), "matching no job class"},
		{"non_global_job_key_0x06_fails_closed", m, tenantShard, func() *EntryChanges {
			c := NewEntryChanges()
			c.Jobs = []logentry.Mutation{logentry.TablePut{Key: keyspace.JobKey(jid), Value: makeDMLRec(jobfmt.DMLGlobal{LeaseEpoch: 1}, jobfmt.StatusRunning{})}}
			return c
		}(), "matching no job class"},
		{"job_lease_put_0x29_fails_closed", m, tenantShard, mustDecode(logentry.TablePut{Key: leaseKey, Value: leaseVal}), "matching no job class"},
		{"job_lease_delete_0x29_fails_closed", m, tenantShard, mustDecode(logentry.TableDelete{Key: leaseKey}), "matching no job class"},
		{"job_data_delete_with_row_fails_closed", m, tenantShard, func() *EntryChanges {
			c := NewEntryChanges()
			c.JobData = []logentry.Mutation{logentry.TableDelete{Key: stmtKey}}
			c.Puts[string(rowKey)] = rowVal
			return c
		}(), "matching no job class"},
		{"unknown_table_row_range", m, tenantShard, func() *EntryChanges {
			c := NewEntryChanges()
			c.Ranges = []logentry.TableDeleteRange{{Lower: unknownSpan.Start, Upper: unknownSpan.End}}
			return c
		}(), "unknown table 77"},
		{"unknown_table_index_range", m, tenantShard, func() *EntryChanges {
			c := NewEntryChanges()
			c.Ranges = []logentry.TableDeleteRange{{Lower: unknownIdxSpan.Start, Upper: unknownIdxSpan.End}}
			return c
		}(), "unknown table 77"},
	}
	for _, tc := range errCases {
		t.Run("err_"+tc.name, func(t *testing.T) {
			got, err := DispatchDataShardCommit(DataShardCommitInput{
				Model: tc.model, Shard: tc.shard, PrevCatalogVersion: 0, IsPreStartFixup: false,
				Entry: logentry.Entry{LSN: 2}, Changes: tc.ch,
			})
			if err == nil {
				t.Fatalf("expected error containing %q, got class %s", tc.wantErr, got)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestCheckRowWritesRejectsForegroundJobKeys(t *testing.T) {
	const (
		tblID ids.ObjectID     = 60
		tt    ids.TenantTypeID = 100
	)
	jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000a01")
	tn := keyspace.ForTenant(tt, "t1")
	tj, err := keyspace.TenantJobKey(tn, jid)
	if err != nil {
		t.Fatal(err)
	}
	ak, err := keyspace.ActiveDmlJobKey(tn, jid)
	if err != nil {
		t.Fatal(err)
	}
	recVal, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            jid,
		Statement:     "",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     1,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     tblID,
			FrozenNow:         1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	newModel := func(t *testing.T) *Model {
		t.Helper()
		tbl := &catalog.Table{
			ID: tblID, Shared: true, KeyVersion: catalog.KeyVersion1, MaxColumnID: 1, MaxConstraintID: 1,
			Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}},
			PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
		}
		m := NewModel(sqlmodel.DefaultTenantLayout())
		seed, err := m.Decode(logentry.Entry{
			LSN: 1, CatalogVersion: 1,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: mustEncodeDesc(t, tbl)},
				logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "t"), Value: mustEncodeName(t, catalog.KindTable, tblID)},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(1, seed, nil); err != nil {
			t.Fatal(err)
		}
		return m
	}

	total := 0
	for _, tc := range []struct {
		name string
		mut  logentry.Mutation
		want string
	}{
		{"put_0x28", logentry.TablePut{Key: tj, Value: recVal}, "tenant_job"},
		{"put_0x2a", logentry.TablePut{Key: ak, Value: recVal}, "active_dml_job"},
		{"del_0x28", logentry.TableDelete{Key: tj}, "tenant_job"},
		{"del_0x2a", logentry.TableDelete{Key: ak}, "active_dml_job"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newModel(t)
			ch, err := m.Decode(logentry.Entry{LSN: 2, Mutations: []logentry.Mutation{tc.mut}})
			if err != nil {
				t.Fatal(err)
			}
			b := NewBatchRun(BatchRunConfig{
				Model:        m,
				Changes:      ch,
				EventHist:    nil,
				Tenant:       "",
				SharedTables: nil,
				IDs:          nil,
				Numbers:      nil,
				Recorded:     nil,
				MissingName:  nil,
				EmitFails:    nil,
				EmitResult:   nil,
				DLQFails:     nil,
			})
			p, perr := syntax.Parse("DELETE FROM t WHERE id = 1")
			if perr != nil {
				t.Fatal(perr)
			}
			if _, err := b.Run(p.Statement, nil); err != nil {
				t.Fatal(err)
			}
			var got []string
			CheckRowWrites(b, ch, func(inv, f string, a ...any) {
				if inv != "TX-2" {
					t.Errorf("invariant = %s, want TX-2", inv)
				}
				got = append(got, f)
			})
			if len(got) != 1 || !strings.Contains(got[0], tc.want) {
				t.Fatalf("violations = %v, want 1 TX-2 mentioning %q", got, tc.want)
			}
			total += len(got)
		})
	}
	if total != 4 {
		t.Fatalf("total TX-2 violations = %d, want 4", total)
	}
}

func TestPurgeDropsModelRowCursor(t *testing.T) {
	m, _, _ := seedBaseModel(t, chunkBase())
	jid, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000260")
	if err != nil {
		t.Fatal(err)
	}
	kt := keyspace.ForTenant(7, "a")
	ck, err := keyspace.JobRowCursorKey(kt, jid)
	if err != nil {
		t.Fatal(err)
	}
	cv, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{StopSeq: 0, ProcessedRows: 1, PrimaryKey: []byte{1}})
	if err != nil {
		t.Fatal(err)
	}
	sp, err := keyspace.JobDataSpan(kt.Scope())
	if err != nil {
		t.Fatal(err)
	}
	const sh1 = ids.ShardID("shard_1")
	const sh2 = ids.ShardID("shard_2")
	apply := func(lsn logentry.LSN, sh ids.ShardID, mut logentry.Mutation) {
		t.Helper()
		ch, derr := m.Decode(logentry.Entry{LSN: lsn, CatalogVersion: 2, LeaderTime: ids.StampOf(chunkLeaderTime), Mutations: []logentry.Mutation{mut}})
		if derr != nil {
			t.Fatal(derr)
		}
		if aerr := m.ApplyOnShard(opt.Some(sh), lsn, ch, nil); aerr != nil {
			t.Fatal(aerr)
		}
	}
	apply(2, sh1, logentry.TablePut{Key: ck, Value: cv})
	if len(m.jobRowCursors) != 1 {
		t.Fatalf("after TablePut: got %d row cursors, want 1", len(m.jobRowCursors))
	}
	// A delete range on another shard must not remove shard_1's cursor.
	apply(3, sh2, logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End})
	if len(m.jobRowCursors) != 1 {
		t.Fatalf("after other-shard TableDeleteRange: got %d row cursors, want 1", len(m.jobRowCursors))
	}
	apply(4, sh1, logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End})
	if len(m.jobRowCursors) != 0 {
		t.Fatalf("after purge TableDeleteRange: got %d row cursors, want 0", len(m.jobRowCursors))
	}
}

func TestPendingAddOnDeleteLifecycleCommits(t *testing.T) {
	const (
		tableID  ids.ObjectID = 10
		queueID  ids.ObjectID = 20
		streamID ids.ObjectID = 21
	)
	for _, tc := range []struct {
		name     string
		isStream bool
		targetID ids.ObjectID
	}{
		{"queue", false, queueID},
		{"stream", true, streamID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl := &catalog.Table{
				ID:              tableID,
				KeyVersion:      catalog.KeyVersion1,
				MaxColumnID:     2,
				MaxConstraintID: 1,
				Columns: []catalog.Column{
					{ID: 1, Name: "id", Type: types.Of(types.Int64)},
					{ID: 2, Name: "body", Type: types.Of(types.String)},
				},
				PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
			}
			var tgtDesc catalog.Descriptor
			var tgtName string
			var tgtKind catalog.ObjectKind
			var hookTarget catalog.EmitTarget
			if tc.isStream {
				tgtDesc = &catalog.Stream{
					ID:     tc.targetID,
					OnFull: catalog.OnFullReject,
					Schema: catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{MaxColumnID: 1, Columns: []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}}}},
				}
				tgtName = "s"
				tgtKind = catalog.KindStream
				hookTarget = catalog.StreamTarget{ID: tc.targetID}
			} else {
				tgtDesc = &catalog.Queue{
					ID: tc.targetID,
					DeliveryPolicy: catalog.DeliveryPolicy{
						MaxInflight:   opt.Some[uint64](1),
						AckWait:       catalog.ConsumerAckWaitMinMicros,
						MaxDeliver:    1,
						MaxDefer:      1,
						RetryDelayMin: catalog.ConsumerRetryDelayMinMicros,
						RetryDelayMax: catalog.ConsumerRetryDelayMinMicros,
					},
					Schema: catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{MaxColumnID: 1, Columns: []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}}}},
				}
				tgtName = "q"
				tgtKind = catalog.KindQueue
				hookTarget = catalog.QueueTarget{ID: tc.targetID}
			}
			seed := func(t *testing.T) (*Model, []byte) {
				t.Helper()
				m := NewModel(sqlmodel.DefaultTenantLayout())
				ct := codec.Table{Def: tbl}
				rk, rv, err := ct.EncodeRow([]types.Value{types.Int64Value(1), types.StringValue("ok")})
				if err != nil {
					t.Fatal(err)
				}
				e := logentry.Entry{
					LSN: 1, CatalogVersion: 1, LeaderTime: ids.StampOf(time.Unix(1, 0).UTC()),
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, tbl)},
						logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "t"), Value: mustEncodeName(t, catalog.KindTable, tableID)},
						logentry.TablePut{Key: catalog.DescriptorKey(tc.targetID), Value: mustEncodeDesc(t, tgtDesc)},
						logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, tgtName), Value: mustEncodeName(t, tgtKind, tc.targetID)},
						logentry.TablePut{Key: rk, Value: rv},
					},
				}
				ch, err := m.Decode(e)
				if err != nil {
					t.Fatal(err)
				}
				if err := m.ApplyOnShard(opt.Some(shardmap.GlobalID), 1, ch, nil); err != nil {
					t.Fatal(err)
				}
				return m, rk
			}

			jid, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000401")
			if err != nil {
				t.Fatal(err)
			}
			woTbl, err := catalog.BeginOnlineDDL(tbl, jid, catalog.StartAddOnDelete{
				Hook: catalog.OnDeleteEmit{
					Name:                "h",
					Target:              hookTarget,
					TargetColumnIDs:     []catalog.ColumnID{1},
					Values:              []catalog.Expression{{SQL: "id"}},
					ReferencedColumnIDs: []catalog.ColumnID{1},
					Stage:               catalog.StageWriteOnly,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			woPeer, _, err := catalog.AddIncomingDeleteHook(tgtDesc, catalog.IncomingDeleteHook{Table: tableID, Hook: 1, Stage: catalog.StageWriteOnly})
			if err != nil {
				t.Fatal(err)
			}
			recRun := makeJobRec(jid, tableID, jobfmt.StatusRunning{}, 0, 0)
			regEntry := logentry.Entry{
				LSN: 2, CatalogVersion: 2, LeaderTime: ids.StampOf(time.Unix(2, 0).UTC()),
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, woTbl)},
					logentry.TablePut{Key: catalog.DescriptorKey(tc.targetID), Value: mustEncodeDesc(t, woPeer)},
					logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recRun)},
				},
			}

			// 1. Register passes with 0 violations.
			m, row1Key := seed(t)
			jc, vs := runJobCheck(t, m, shardmap.MetaID, 2, regEntry)
			if _, ok := jc.(JobRegisterCommit); !ok || len(vs) != 0 {
				t.Fatalf("Register PendingAddOnDelete = (%T, %v), want clean JobRegisterCommit", jc, vs)
			}

			// 2. Register rejects MaxDeleteHookID delta != 1.
			badMaxTbl := woTbl.Clone()
			badMaxTbl.MaxDeleteHookID = 2
			badMaxEntry := regEntry
			badMaxEntry.Mutations = []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, badMaxTbl)},
				logentry.TablePut{Key: catalog.DescriptorKey(tc.targetID), Value: mustEncodeDesc(t, woPeer)},
				logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recRun)},
			}
			_, badMaxVs := runJobCheck(t, m, shardmap.MetaID, 2, badMaxEntry)
			requireTX2(t, "Register with MaxDeleteHookID=2", badMaxVs)

			// 3. Register rejects missing target peer descriptor.
			missingPeerEntry := regEntry
			missingPeerEntry.Mutations = []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, woTbl)},
				logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recRun)},
			}
			_, missVs := runJobCheck(t, m, shardmap.MetaID, 2, missingPeerEntry)
			requireTX2(t, "Register missing target peer", missVs)

			// 4. Register rejects target peer descriptor modified beyond adding the hook.
			var badPeer catalog.Descriptor
			if tc.isStream {
				bs := woPeer.(*catalog.Stream).Clone()
				bs.OnFull = catalog.OnFullDropOldest
				badPeer = bs
			} else {
				bq := woPeer.(*catalog.Queue).Clone()
				bq.MaxDeliver = 99
				badPeer = bq
			}
			badPeerEntry := regEntry
			badPeerEntry.Mutations = []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, woTbl)},
				logentry.TablePut{Key: catalog.DescriptorKey(tc.targetID), Value: mustEncodeDesc(t, badPeer)},
				logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recRun)},
			}
			_, badPeerVs := runJobCheck(t, m, shardmap.MetaID, 2, badPeerEntry)
			requireTX2(t, "Register modified target peer", badPeerVs)

			// Apply Register commit before testing BackfillChunk, Finalize, and Abort.
			regCh, err := m.Decode(regEntry)
			if err != nil {
				t.Fatal(err)
			}
			if err := m.ApplyOnShard(opt.Some(shardmap.MetaID), 2, regCh, nil); err != nil {
				t.Fatal(err)
			}

			// 5. BackfillChunk (validation-only progress commit) passes cleanly.
			_, _, pk1, err := tablekey.DecodeTableRowPrefix(row1Key, 0)
			if err != nil {
				t.Fatal(err)
			}
			prog := mustEncodeProg(t, jobfmt.JobProgress{
				JobID:         jid,
				StopSeq:       0,
				ProcessedRows: 1,
				Cursor:        jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: pk1},
			})
			chunkEntry := logentry.Entry{
				LSN: 3, CatalogVersion: 2, LeaderTime: ids.StampOf(time.Unix(3, 0).UTC()),
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: keyspace.JobProgressKey(0, 0, jid), Value: prog},
				},
			}
			jc, vs = runJobCheck(t, m, shardmap.GlobalID, 3, chunkEntry)
			if _, ok := jc.(JobBackfillChunkCommit); !ok || len(vs) != 0 {
				t.Fatalf("BackfillChunk PendingAddOnDelete = (%T, %v), want clean JobBackfillChunkCommit", jc, vs)
			}

			// 6. Finalize passes cleanly.
			finTbl, finPeers, err := catalog.FinalizeOnlineDDL(woTbl, jid, []catalog.Descriptor{woPeer})
			if err != nil {
				t.Fatal(err)
			}
			recSucc := makeJobRec(jid, tableID, jobfmt.StatusSucceeded{FinishedAt: 4}, 0, 1)
			finEntry := logentry.Entry{
				LSN: 4, CatalogVersion: 3, LeaderTime: ids.StampOf(time.Unix(4, 0).UTC()),
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, finTbl)},
					logentry.TablePut{Key: catalog.DescriptorKey(tc.targetID), Value: mustEncodeDesc(t, finPeers[0])},
					logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recSucc)},
				},
			}
			jc, vs = runJobCheck(t, m, shardmap.MetaID, 4, finEntry)
			if _, ok := jc.(JobFinalizeCommit); !ok || len(vs) != 0 {
				t.Fatalf("Finalize PendingAddOnDelete = (%T, %v), want clean JobFinalizeCommit", jc, vs)
			}

			// 7. Abort (KILL JOB) passes cleanly on a model holding Register state.
			abortTbl, abortPeers, err := catalog.AbortOnlineDDL(woTbl, jid, []catalog.Descriptor{woPeer})
			if err != nil {
				t.Fatal(err)
			}
			recKill := makeJobRec(jid, tableID, jobfmt.StatusKilled{FinishedAt: 4}, 1, 0)
			abortEntry := logentry.Entry{
				LSN: 4, CatalogVersion: 3, LeaderTime: ids.StampOf(time.Unix(4, 0).UTC()),
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: mustEncodeDesc(t, abortTbl)},
					logentry.TablePut{Key: catalog.DescriptorKey(tc.targetID), Value: mustEncodeDesc(t, abortPeers[0])},
					logentry.TablePut{Key: keyspace.JobKey(jid), Value: mustEncodeJob(t, recKill)},
				},
			}
			jc, vs = runJobCheck(t, m, shardmap.MetaID, 4, abortEntry)
			if _, ok := jc.(JobControlCommit); !ok || len(vs) != 0 {
				t.Fatalf("Abort PendingAddOnDelete = (%T, %v), want clean JobControlCommit", jc, vs)
			}
		})
	}
}
