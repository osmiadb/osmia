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

func makeJobRec(jid ids.JobID, tableID ids.ObjectID, status jobfmt.JobStatus, stopSeq uint64) jobfmt.JobRecord {
	return jobfmt.JobRecord{
		ID:            jid,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (k)",
		Status:        status,
		ProcessedRows: 0,
		StartedAt:     100,
		StopSeq:       stopSeq,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: tableID, CatalogVersion: 1},
	}
}

func makeJobPut(t *testing.T, jid ids.JobID, tableID ids.ObjectID, status jobfmt.JobStatus, stopSeq uint64) logentry.TablePut {
	t.Helper()
	raw, err := jobfmt.EncodeJobRecord(makeJobRec(jid, tableID, status, stopSeq))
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

	// Inject chunk inside stopped interval [12, 13) -> JB-3.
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

	// F9.1: Post-resume stale stop_seq < iv.nextStopSeq -> JB-3.
	staleSeqFrames := append([]RawFrame(nil), cleanFrames...)
	staleSeqFrames[8] = RawFrame{ShardID: shardmap.GlobalID, LSN: 14, Entry: logentry.Entry{LSN: 14, CatalogVersion: 3, Mutations: []logentry.Mutation{makeChunkPut(t, jid, 1, 2, true)}}}
	fStale := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: staleSeqFrames, Findings: fStale}); err != nil {
		t.Fatal(err)
	}
	if len(fStale.Violations()) == 0 || !strings.Contains(fStale.Violations()[0].Message, "stale stop_seq") {
		t.Fatalf("stale stop_seq violations = %+v, want JB-3 stale stop_seq", fStale.Violations())
	}

	// F9.2: Explicit StopBarrierAck checks (non-terminal without valid resume, and terminal ack).
	fAckNonTerm := checkcore.NewFindings(nil, nil)
	noResumeFrames := []RawFrame{
		cleanFrames[4], cleanFrames[5],
		{ShardID: shardmap.GlobalID, LSN: 14, Entry: logentry.Entry{LSN: 14, CatalogVersion: 1, Mutations: []logentry.Mutation{makeChunkPut(t, jid, 0, 2, false)}}},
	}
	if err := Check(Input{
		ShardMap:  sm,
		RawFrames: noResumeFrames,
		StopAcks:  []StopBarrierAck{{ShardID: shardmap.GlobalID, JobID: jid, StopSeq: 1, CatalogVersion: 2, LocalBarrierLSN: 12, Terminal: false}},
		Findings:  fAckNonTerm,
	}); err != nil {
		t.Fatal(err)
	}
	if len(fAckNonTerm.Violations()) == 0 || !strings.Contains(fAckNonTerm.Violations()[0].Message, "without valid RESUME") {
		t.Fatalf("non-terminal ack violations = %+v, want JB-3 without valid RESUME", fAckNonTerm.Violations())
	}

	fAckTerm := checkcore.NewFindings(nil, nil)
	if err := Check(Input{
		ShardMap:  sm,
		RawFrames: noResumeFrames,
		StopAcks:  []StopBarrierAck{{ShardID: shardmap.GlobalID, JobID: jid, StopSeq: 1, CatalogVersion: 2, LocalBarrierLSN: 12, Terminal: true}},
		Findings:  fAckTerm,
	}); err != nil {
		t.Fatal(err)
	}
	if len(fAckTerm.Violations()) == 0 || !strings.Contains(fAckTerm.Violations()[0].Message, "terminal job") {
		t.Fatalf("terminal ack violations = %+v, want JB-3 terminal job", fAckTerm.Violations())
	}

	// Inject chunk after terminal finalize sync at LSN 15 -> JB-3 permanently terminal.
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

	// Premature StagePublic without CursorBucketDone -> OP-1.
	premature := []RawFrame{cleanFrames[0], cleanFrames[3], cleanFrames[4], cleanFrames[5]}
	fPre := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: premature, Findings: fPre}); err != nil {
		t.Fatal(err)
	}
	if len(fPre.Violations()) == 0 || fPre.Violations()[0].Invariant != "OP-1" {
		t.Fatalf("premature-finalize violations = %+v, want OP-1", fPre.Violations())
	}
}

func TestJobCheckDropCascadeDroppedSpansAndCoalescedPauseResume(t *testing.T) {
	jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000310")
	tbl := makeBaseTable(11)
	delOnly, _ := catalog.BeginOnlineDDL(tbl, jid, catalog.StartAddIndex{Column: 2, KeyVersion: catalog.NewEntryKeyVersion})
	wo, _ := catalog.PromoteToWriteOnly(delOnly, jid)
	p1, _ := catalog.SetPendingDDLPaused(wo, jid, true)
	r1, _ := catalog.SetPendingDDLPaused(p1, jid, false)
	p2, _ := catalog.SetPendingDDLPaused(r1, jid, true)
	r2, _ := catalog.SetPendingDDLPaused(p2, jid, false)
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: shardmap.GlobalID}}}

	// F7: DROP TABLE CASCADE (TableDelete on keys.Descriptor) terminates pending jobs.
	dropFrames := []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 10, IsSync: true, Entry: logentry.Entry{LSN: 10, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, wo)}}},
		{ShardID: shardmap.GlobalID, LSN: 11, IsSync: true, Entry: logentry.Entry{LSN: 11, CatalogVersion: 2, Mutations: []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(tbl.ID)}}}},
		{ShardID: shardmap.GlobalID, LSN: 12, Entry: logentry.Entry{LSN: 12, CatalogVersion: 2, Mutations: []logentry.Mutation{makeChunkPut(t, jid, 0, 1, false)}}},
	}
	fDrop := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: dropFrames, Findings: fDrop}); err != nil {
		t.Fatal(err)
	}
	if len(fDrop.Violations()) == 0 || fDrop.Violations()[0].Invariant != "JB-3" || !strings.Contains(fDrop.Violations()[0].Message, "terminal") {
		t.Fatalf("DROP CASCADE violations = %+v, want JB-3 terminal", fDrop.Violations())
	}

	// F8: Coalesced PAUSE(1) -> PAUSE(3) -> RESUME(4) closes BOTH open intervals cleanly.
	coalesced := []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 10, IsSync: true, Entry: logentry.Entry{LSN: 10, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, wo)}}},
		{ShardID: shardmap.GlobalID, LSN: 11, IsSync: true, Entry: logentry.Entry{LSN: 11, CatalogVersion: 2, Mutations: []logentry.Mutation{makeDescPut(t, p1)}}},
		{ShardID: shardmap.GlobalID, LSN: 12, IsSync: true, Entry: logentry.Entry{LSN: 12, CatalogVersion: 4, Mutations: []logentry.Mutation{makeDescPut(t, p2)}}},
		{ShardID: shardmap.GlobalID, LSN: 13, IsSync: true, Entry: logentry.Entry{LSN: 13, CatalogVersion: 5, Mutations: []logentry.Mutation{makeDescPut(t, r2)}}},
		{ShardID: shardmap.GlobalID, LSN: 14, Entry: logentry.Entry{LSN: 14, CatalogVersion: 5, Mutations: []logentry.Mutation{makeChunkPut(t, jid, 4, 2, true)}}},
	}
	fCoal := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: coalesced, Findings: fCoal}); err != nil {
		t.Fatal(err)
	}
	if len(fCoal.Violations()) != 0 {
		t.Fatalf("coalesced PAUSE->RESUME->PAUSE->RESUME violations = %+v, want none", fCoal.Violations())
	}

	// A chunk after the resume whose catalog version is before that of the
	// stop -> JB-3.
	staleCat := append(append([]RawFrame(nil), coalesced[:4]...),
		RawFrame{ShardID: shardmap.GlobalID, LSN: 14, Entry: logentry.Entry{LSN: 14, CatalogVersion: 1, Mutations: []logentry.Mutation{makeChunkPut(t, jid, 4, 2, true)}}},
	)
	fCat := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: staleCat, Findings: fCat}); err != nil {
		t.Fatal(err)
	}
	if len(fCat.Violations()) == 0 || !strings.Contains(fCat.Violations()[0].Message, "stale catalog version") {
		t.Fatalf("stale catalog version violations = %+v, want JB-3 stale catalog version", fCat.Violations())
	}

	// F5: Chunk writing into a previously DroppedSpan on the same shard -> JB-3!
	dropSpan := keyspace.Span{Start: []byte{0x02, 0x00}, End: []byte{0x02, 0xff}}
	spanFrames := []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 10, IsSync: true, DroppedSpans: []keyspace.Span{dropSpan}, Entry: logentry.Entry{LSN: 10, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, wo)}}},
		{ShardID: shardmap.GlobalID, LSN: 11, Entry: logentry.Entry{LSN: 11, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: []byte{0x02, 0x10}, Value: []byte{1}},
			makeChunkPut(t, jid, 0, 1, false),
		}}},
	}
	fSpan := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: spanFrames, Findings: fSpan}); err != nil {
		t.Fatal(err)
	}
	if len(fSpan.Violations()) == 0 || !strings.Contains(fSpan.Violations()[0].Message, "dropped span") {
		t.Fatalf("dropped span violations = %+v, want JB-3 dropped span", fSpan.Violations())
	}

	// F5: Undecodable descriptor in RawFrame returns error instead of swallowing.
	fErr := checkcore.NewFindings(nil, nil)
	if err := Check(Input{
		ShardMap: sm,
		RawFrames: []RawFrame{{
			ShardID: shardmap.GlobalID, LSN: 1, IsSync: true,
			Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(tbl.ID), Value: []byte("not-a-proto")},
			}},
		}},
		Findings: fErr,
	}); err == nil {
		t.Fatal("Check swallowed undecodable descriptor error")
	}
}

func TestPendingExceptionsOfGuards(t *testing.T) {
	jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000320")
	base := makeBaseTable(12)
	delOnly, _ := catalog.BeginOnlineDDL(base, jid, catalog.StartAddIndex{Column: 2, KeyVersion: catalog.NewEntryKeyVersion})
	wo, _ := catalog.PromoteToWriteOnly(delOnly, jid)

	// F9.3: Missing 0x06 job record -> TX-5.
	_, vs := PendingExceptionsOf(wo, map[ids.JobID]jobfmt.JobRecord{}, true)
	if len(vs) == 0 || !strings.Contains(vs[0].Message, "no job record") {
		t.Fatalf("missing job record violations = %+v, want TX-5", vs)
	}

	// F9.4: Non-active 0x06 job state -> TX-5.
	_, vs = PendingExceptionsOf(wo, map[ids.JobID]jobfmt.JobRecord{
		jid: makeJobRec(jid, base.ID, jobfmt.StatusSucceeded{FinishedAt: 10}, 0),
	}, true)
	if len(vs) == 0 || !strings.Contains(vs[0].Message, "non-active job") {
		t.Fatalf("non-active job violations = %+v, want TX-5", vs)
	}

	// F9.5: PendingDDLHeader vs 0x06 StopSeq/Paused mismatch -> TX-5.
	_, vs = PendingExceptionsOf(wo, map[ids.JobID]jobfmt.JobRecord{
		jid: makeJobRec(jid, base.ID, jobfmt.StatusPaused{}, 1),
	}, true)
	if len(vs) == 0 || !strings.Contains(vs[0].Message, "disagrees with job record") {
		t.Fatalf("header mismatch violations = %+v, want TX-5", vs)
	}

	// F9.6: Non-public schema element lacking PendingDDL for all 5 kinds -> TX-5.
	cases := []struct {
		name string
		edit func(*catalog.Table)
		want string
	}{
		{"index", func(tbl *catalog.Table) {
			tbl.Indexes = append(tbl.Indexes, catalog.Index{ID: 1, Column: 2, Stage: catalog.StageWriteOnly})
		}, "non-public index"},
		{"unique", func(tbl *catalog.Table) {
			tbl.Uniques = append(tbl.Uniques, catalog.Unique{ID: 2, Name: "u", Columns: []catalog.ColumnID{2}, Stage: catalog.StageWriteOnly})
		}, "non-public unique"},
		{"check", func(tbl *catalog.Table) {
			tbl.Checks = append(tbl.Checks, catalog.Check{ID: 2, Name: "ck", Condition: catalog.Expression{SQL: "k >= 0"}, Stage: catalog.StageWriteOnly})
		}, "non-public CHECK"},
		{"link", func(tbl *catalog.Table) {
			tbl.Links = append(tbl.Links, catalog.Link{ID: 1, Name: "lnk", Columns: []catalog.ColumnID{2}, TargetTable: 12, Enforced: true, Stage: catalog.StageWriteOnly})
		}, "non-public link"},
		{"column", func(tbl *catalog.Table) {
			tbl.Columns = append(tbl.Columns, catalog.Column{ID: 3, Name: "c3", Type: types.Of(types.Int64), Stage: catalog.StageWriteOnly})
		}, "non-public column"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tbl := base.Clone()
			tc.edit(tbl)
			_, vs := PendingExceptionsOf(tbl, map[ids.JobID]jobfmt.JobRecord{}, false)
			if len(vs) == 0 || !strings.Contains(vs[0].Message, tc.want) {
				t.Fatalf("%s violations = %+v, want %q", tc.name, vs, tc.want)
			}
		})
	}
}
