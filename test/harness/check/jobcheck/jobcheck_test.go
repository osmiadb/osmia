package jobcheck

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
)

func makeBaseTable(id ids.ObjectID) *catalog.Table {
	return &catalog.Table{
		ID:              id,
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
}

func makeDescPut(t *testing.T, tbl *catalog.Table) logentry.TablePut {
	t.Helper()
	raw, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: catalog.DescriptorKey(tbl.ID), Value: raw}
}

func makeJobPut(t *testing.T, jid ids.JobID, tableID ids.ObjectID, status jobfmt.JobStatus, stopSeq uint64) logentry.TablePut {
	t.Helper()
	raw, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            jid,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (k)",
		Status:        status,
		ProcessedRows: 0,
		StartedAt:     100,
		StopSeq:       stopSeq,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: tableID, CatalogVersion: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: keyspace.JobKey(jid), Value: raw}
}

func makeChunkPut(t *testing.T, jid ids.JobID, stopSeq, processed uint64, done bool) logentry.TablePut {
	t.Helper()
	var cur jobfmt.ProgressCursor = jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: []byte{1}}
	if done {
		cur = jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1}
	}
	raw, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         jid,
		StopSeq:       stopSeq,
		ProcessedRows: processed,
		Cursor:        cur,
	})
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: keyspace.JobProgressKey(0, 0, jid), Value: raw}
}

func TestJobCheckStoppedIntervalResumeAndTerminalFence(t *testing.T) {
	jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000301")
	tbl := makeBaseTable(10)
	delOnly, err := catalog.BeginOnlineDDL(tbl, jid, catalog.StartAddIndex{Column: 2, KeyVersion: catalog.NewEntryKeyVersion})
	if err != nil {
		t.Fatal(err)
	}
	wo, err := catalog.PromoteToWriteOnly(delOnly, jid)
	if err != nil {
		t.Fatal(err)
	}
	paused, err := catalog.SetPendingDDLPaused(wo, jid, true)
	if err != nil {
		t.Fatal(err)
	}
	resumed, err := catalog.SetPendingDDLPaused(paused, jid, false)
	if err != nil {
		t.Fatal(err)
	}
	finalized, _, err := catalog.FinalizeOnlineDDL(resumed, jid, nil)
	if err != nil {
		t.Fatal(err)
	}
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: shardmap.GlobalID}}}

	cleanFrames := []RawFrame{
		{ShardID: shardmap.MetaID, LSN: 1, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, wo), makeJobPut(t, jid, 10, jobfmt.StatusRunning{}, 0)}}},
		{ShardID: shardmap.MetaID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 2, Mutations: []logentry.Mutation{makeDescPut(t, paused), makeJobPut(t, jid, 10, jobfmt.StatusPaused{}, 1)}}},
		{ShardID: shardmap.MetaID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 3, Mutations: []logentry.Mutation{makeDescPut(t, resumed), makeJobPut(t, jid, 10, jobfmt.StatusRunning{}, 2)}}},
		{ShardID: shardmap.MetaID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 4, Mutations: []logentry.Mutation{makeDescPut(t, finalized), makeJobPut(t, jid, 10, jobfmt.StatusSucceeded{FinishedAt: 500}, 2)}}},
		// Shard timeline: chunk 1 (stopSeq 0) -> pause sync (stopSeq 1) -> resume sync (stopSeq 2) -> chunk 2 done (stopSeq 2) -> finalize sync.
		{ShardID: shardmap.GlobalID, LSN: 10, IsSync: true, Entry: logentry.Entry{LSN: 10, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, wo)}}},
		{ShardID: shardmap.GlobalID, LSN: 11, Entry: logentry.Entry{LSN: 11, CatalogVersion: 1, Mutations: []logentry.Mutation{makeChunkPut(t, jid, 0, 1, false)}}},
		{ShardID: shardmap.GlobalID, LSN: 12, IsSync: true, Entry: logentry.Entry{LSN: 12, CatalogVersion: 2, Mutations: []logentry.Mutation{makeDescPut(t, paused)}}},
		{ShardID: shardmap.GlobalID, LSN: 13, IsSync: true, Entry: logentry.Entry{LSN: 13, CatalogVersion: 3, Mutations: []logentry.Mutation{makeDescPut(t, resumed)}}},
		{ShardID: shardmap.GlobalID, LSN: 14, Entry: logentry.Entry{LSN: 14, CatalogVersion: 3, Mutations: []logentry.Mutation{makeChunkPut(t, jid, 2, 2, true)}}},
		{ShardID: shardmap.GlobalID, LSN: 15, IsSync: true, Entry: logentry.Entry{LSN: 15, CatalogVersion: 4, Mutations: []logentry.Mutation{makeDescPut(t, finalized)}}},
	}
	acks := []StopBarrierAck{{ShardID: shardmap.GlobalID, JobID: jid, StopSeq: 1, CatalogVersion: 2, LocalBarrierLSN: 12, Terminal: false}}

	fClean := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: cleanFrames, StopAcks: acks, Findings: fClean}); err != nil {
		t.Fatalf("clean Check: %v", err)
	}
	if len(fClean.Violations()) != 0 {
		t.Fatalf("clean Check violations = %+v, want none", fClean.Violations())
	}

	// Inject chunk inside stopped interval [12, 13) -> must report JB-3.
	badPaused := append(append([]RawFrame(nil), cleanFrames[:7]...),
		RawFrame{ShardID: shardmap.GlobalID, LSN: 12, Entry: logentry.Entry{LSN: 12, CatalogVersion: 2, Mutations: []logentry.Mutation{makeChunkPut(t, jid, 1, 2, false)}}},
	)
	badPaused = append(badPaused, cleanFrames[7:]...)
	fPaused := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: badPaused, StopAcks: acks, Findings: fPaused}); err != nil {
		t.Fatal(err)
	}
	if len(fPaused.Violations()) == 0 || fPaused.Violations()[0].Invariant != "JB-3" {
		t.Fatalf("paused-interval violations = %+v, want JB-3", fPaused.Violations())
	}

	// Inject chunk after terminal finalize sync at LSN 15 -> must report JB-3 permanently terminal.
	badTerm := append(append([]RawFrame(nil), cleanFrames...),
		RawFrame{ShardID: shardmap.GlobalID, LSN: 16, Entry: logentry.Entry{LSN: 16, CatalogVersion: 4, Mutations: []logentry.Mutation{makeChunkPut(t, jid, 2, 3, false)}}},
	)
	fTerm := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: badTerm, StopAcks: acks, Findings: fTerm}); err != nil {
		t.Fatal(err)
	}
	if len(fTerm.Violations()) == 0 || fTerm.Violations()[0].Invariant != "JB-3" || !strings.Contains(fTerm.Violations()[0].Message, "terminal") {
		t.Fatalf("terminal-fence violations = %+v, want JB-3 terminal", fTerm.Violations())
	}

	// Premature StagePublic without CursorBucketDone -> must report OP-1.
	premature := []RawFrame{
		cleanFrames[0],
		cleanFrames[3],
		cleanFrames[4],
		cleanFrames[5], // non-final CursorAfterRow only
	}
	fPre := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: premature, Findings: fPre}); err != nil {
		t.Fatal(err)
	}
	if len(fPre.Violations()) == 0 || fPre.Violations()[0].Invariant != "OP-1" {
		t.Fatalf("premature-finalize violations = %+v, want OP-1", fPre.Violations())
	}
}
