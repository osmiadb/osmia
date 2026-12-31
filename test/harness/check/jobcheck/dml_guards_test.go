package jobcheck

import (
	"bytes"
	"crypto/sha256"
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
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func encodeJobProgressPut(t *testing.T, tt ids.TenantTypeID, bucket uint16, jid ids.JobID, stopSeq, processed uint64, cur jobfmt.ProgressCursor) logentry.TablePut {
	t.Helper()
	b, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         jid,
		StopSeq:       stopSeq,
		ProcessedRows: processed,
		Cursor:        cur,
	})
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: keyspace.JobProgressKey(tt, bucket, jid), Value: b}
}

func sameBucketTenants(t *testing.T, tt ids.TenantTypeID, wantCount int) (uint16, []string) {
	t.Helper()
	byBucket := map[uint16][]string{}
	for i := range 20000 {
		id := formatTenantID(i)
		b := keyspace.ForTenant(tt, id).Bucket()
		byBucket[b] = append(byBucket[b], id)
		if len(byBucket[b]) >= wantCount {
			return b, byBucket[b][:wantCount]
		}
	}
	t.Fatalf("could not find %d tenants in the same bucket", wantCount)
	return 0, nil
}

func formatTenantID(i int) string {
	const alpha = "abcdefghijklmnopqrstuvwxyz"
	return string([]byte{alpha[(i/676)%26], alpha[(i/26)%26], alpha[i%26]})
}

func encodeAutoIncPut(t *testing.T, tbl *catalog.Table, colID catalog.ColumnID, kt keyspace.Tenant, highest uint64) logentry.TablePut {
	t.Helper()
	k, err := tablekey.AutoIncrementKey(tbl.ID, colID, kt)
	if err != nil {
		t.Fatal(err)
	}
	v, err := proto.Marshal(&internalv1.AutoIncrementCounter{HighestNumber: highest})
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: k, Value: v}
}

func makeCrossDMLSpec(tblID ids.ObjectID) jobfmt.DMLJobSpec {
	return jobfmt.DMLJobSpec{
		Scope:             jobfmt.DMLCrossTenant{},
		Statement:         jobfmt.DMLUpdate{},
		TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)),
		TargetTableID:     tblID,
		FrozenNow:         100,
	}
}

func makeReservedTable(base *catalog.Table, jid ids.JobID, paused bool, stopSeq uint64) *catalog.Table {
	c := base.Clone()
	c.DMLReservation = opt.Some(catalog.DMLSlotReservation{JobID: jid, Paused: paused, StopSeq: stopSeq})
	return c
}

func TestDMLCheckCrossTenantShardLocalBarriers(t *testing.T) {
	tt := ids.TenantTypeID(sqlmodel.TenantType)
	bucket, tns := sameBucketTenants(t, tt, 1)
	tn := tns[0]
	sid := ids.ShardID("shard_1")
	tbl := makeDMLTenantTable(100, tt)
	jid := dmlTestJobID(0x21)
	spec := makeCrossDMLSpec(tbl.ID)
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: bucket, End: bucket + 1, ShardID: sid}}}

	k1, v1, _ := encodeRowKV(t, tbl, []types.Value{types.StringValue(tn), types.Int64Value(1), types.Int64Value(10), types.BytesValue("a")})
	_, v1New, _ := encodeRowKV(t, tbl, []types.Value{types.StringValue(tn), types.Int64Value(1), types.Int64Value(11), types.BytesValue("a")})
	metaPayloadKey := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(keyspace.NoTenant(), jid) })
	metaJobKey := keyspace.JobKey(jid)
	tblRes0 := makeReservedTable(tbl, jid, false, 0)
	tblPaused1 := makeReservedTable(tbl, jid, true, 1)
	tblRes2 := makeReservedTable(tbl, jid, false, 2)

	// Case 1: Meta SUCCEEDED at LSN 3 while Tenant Shard chunks commit at LSN 19-21 -> 0 false JB-3.
	framesHighShard := []RawFrame{
		{ShardID: shardmap.MetaID, LSN: 1, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
			makeDescPut(t, tblRes0),
			logentry.TablePut{Key: metaJobKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: metaPayloadKey, Value: mustEncodePayload(t, "UPDATE td SET n = n + 1")},
		}}},
		{ShardID: shardmap.MetaID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 2, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: metaJobKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusRunning{}, 0, 1)},
		}}},
		{ShardID: shardmap.MetaID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 3, Mutations: []logentry.Mutation{
			makeDescPut(t, tbl),
			logentry.TablePut{Key: metaJobKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusSucceeded{FinishedAt: 500}, 0, 1)},
		}}},
		{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tblRes0), encodeNamePut(t, "td", tbl.ID)}}},
		{ShardID: sid, LSN: 18, Entry: logentry.Entry{LSN: 18, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: k1, Value: v1}}}},
		{ShardID: sid, LSN: 19, Entry: logentry.Entry{LSN: 19, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k1, Value: v1New},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterTenant{TenantID: tn}),
		}}},
		{ShardID: sid, LSN: 20, Entry: logentry.Entry{LSN: 20, CatalogVersion: 1, Mutations: []logentry.Mutation{
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorBucketDone{ThroughBucket: bucket}),
		}}},
		{ShardID: sid, LSN: 21, IsSync: true, Entry: logentry.Entry{LSN: 21, CatalogVersion: 3, Mutations: []logentry.Mutation{makeDescPut(t, tbl)}}},
	}
	fHigh := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: framesHighShard, Findings: fHigh}); err != nil {
		t.Fatal(err)
	}
	if vs := fHigh.Violations(); len(vs) != 0 {
		t.Fatalf("high shard LSN cross-tenant job violations = %+v, want none", vs)
	}

	// Case 2: Meta KILL at LSN 50, synced clearing DMLReservation at Shard LSN 5, stale chunk at Shard LSN 6 -> JB-3.
	framesKill := []RawFrame{
		{ShardID: shardmap.MetaID, LSN: 1, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
			makeDescPut(t, tblRes0),
			logentry.TablePut{Key: metaJobKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: metaPayloadKey, Value: mustEncodePayload(t, "UPDATE td SET n = n + 1")},
		}}},
		{ShardID: shardmap.MetaID, LSN: 50, Entry: logentry.Entry{LSN: 50, CatalogVersion: 2, Mutations: []logentry.Mutation{
			makeDescPut(t, tbl),
			logentry.TablePut{Key: metaJobKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusKilled{FinishedAt: 600}, 1, 0)},
		}}},
		{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tblRes0), encodeNamePut(t, "td", tbl.ID)}}},
		{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: k1, Value: v1}}}},
		{ShardID: sid, LSN: 5, IsSync: true, Entry: logentry.Entry{LSN: 5, CatalogVersion: 2, Mutations: []logentry.Mutation{makeDescPut(t, tbl)}}},
		{ShardID: sid, LSN: 6, Entry: logentry.Entry{LSN: 6, CatalogVersion: 2, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k1, Value: v1New},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterTenant{TenantID: tn}),
		}}},
	}
	fKill := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: framesKill, Findings: fKill}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fKill.Violations(), "JB-3", "RESERVATION CLEARED") {
		t.Fatalf("post-KILL shard-LSN violations = %+v, want JB-3 RESERVATION CLEARED", fKill.Violations())
	}

	// Case 3: PAUSE at Shard LSN 4, chunk inside [4, 6) -> JB-3; RESUME at Shard LSN 6 (stopSeq 2), chunk at 7 (stopSeq 2) -> clean; chunk at 7 (stopSeq 1) -> JB-3.
	framesPauseBase := []RawFrame{
		framesKill[0],
		framesKill[2],
		framesKill[3],
		{ShardID: sid, LSN: 4, IsSync: true, Entry: logentry.Entry{LSN: 4, CatalogVersion: 2, Mutations: []logentry.Mutation{makeDescPut(t, tblPaused1)}}},
		{ShardID: sid, LSN: 6, IsSync: true, Entry: logentry.Entry{LSN: 6, CatalogVersion: 3, Mutations: []logentry.Mutation{makeDescPut(t, tblRes2)}}},
	}
	fInPaused := checkcore.NewFindings(nil, nil)
	inPaused := append(append([]RawFrame(nil), framesPauseBase...), RawFrame{
		ShardID: sid, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 2, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k1, Value: v1New},
			encodeJobProgressPut(t, tt, bucket, jid, 1, 1, jobfmt.CursorAfterTenant{TenantID: tn}),
		}},
	})
	if err := Check(Input{ShardMap: sm, RawFrames: inPaused, Findings: fInPaused}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fInPaused.Violations(), "JB-3", "after PAUSE barrier") {
		t.Fatalf("paused interval violations = %+v, want JB-3 after PAUSE barrier", fInPaused.Violations())
	}
	// Also test the bounded [barrierLSN, resumeLSN) branch and post-resume stale stopSeq directly.
	fBounded := checkcore.NewFindings(nil, nil)
	dtBounded := newDMLTracker(sqlmodel.DefaultTenantLayout(), sm, nil, fBounded)
	dtBounded.checkDMLChunkBarriers(sid, 5, jid, 1, []dmlStopBarrier{{lsn: 4, stopSeq: 1, reason: "PAUSE"}}, []dmlResumeRecord{{lsn: 6, stopSeq: 2}}, false)
	dtBounded.checkDMLChunkBarriers(sid, 7, jid, 1, []dmlStopBarrier{{lsn: 4, stopSeq: 1, reason: "PAUSE"}}, []dmlResumeRecord{{lsn: 6, stopSeq: 2}}, false)
	if !hasInvariant(fBounded.Violations(), "JB-3", "stopped PAUSE interval") || !hasInvariant(fBounded.Violations(), "JB-3", "stale stop_seq") {
		t.Fatalf("bounded barrier violations = %+v, want stopped PAUSE interval and stale stop_seq", fBounded.Violations())
	}

	fAfterResume := checkcore.NewFindings(nil, nil)
	afterResume := append(append([]RawFrame(nil), framesPauseBase...), RawFrame{
		ShardID: sid, LSN: 7, Entry: logentry.Entry{LSN: 7, CatalogVersion: 3, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k1, Value: v1New},
			encodeJobProgressPut(t, tt, bucket, jid, 2, 1, jobfmt.CursorAfterTenant{TenantID: tn}),
		}},
	})
	ack := []StopBarrierAck{{ShardID: sid, JobID: jid, StopSeq: 1, LocalBarrierLSN: 4, Terminal: false}}
	if err := Check(Input{ShardMap: sm, RawFrames: afterResume, StopAcks: ack, Findings: fAfterResume}); err != nil {
		t.Fatal(err)
	}
	if vs := fAfterResume.Violations(); len(vs) != 0 {
		t.Fatalf("valid cross-tenant RESUME violations = %+v, want none", vs)
	}

	// Cross-tenant StopBarrierAck requires strictly greater StopSeq after RESUME.
	fEqualAck := checkcore.NewFindings(nil, nil)
	equalAck := []StopBarrierAck{{ShardID: sid, JobID: jid, StopSeq: 2, LocalBarrierLSN: 4, Terminal: false}}
	if err := Check(Input{ShardMap: sm, RawFrames: afterResume, StopAcks: equalAck, Findings: fEqualAck}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fEqualAck.Violations(), "JB-3", "stop barrier ack") {
		t.Fatalf("cross-tenant equal ack StopSeq violations = %+v, want JB-3 stop barrier ack", fEqualAck.Violations())
	}

	// Cross-tenant DROP TABLE sync clears reservation -> terminal JB-3.
	fDrop := checkcore.NewFindings(nil, nil)
	dropFrames := []RawFrame{
		framesKill[0],
		framesKill[2],
		framesKill[3],
		{ShardID: sid, LSN: 4, IsSync: true, Entry: logentry.Entry{LSN: 4, CatalogVersion: 2, Mutations: []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(tbl.ID)}}}},
		{ShardID: sid, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 2, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k1, Value: v1New},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterTenant{TenantID: tn}),
		}}},
	}
	if err := Check(Input{ShardMap: sm, RawFrames: dropFrames, Findings: fDrop}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fDrop.Violations(), "JB-3", "DROP TABLE") {
		t.Fatalf("cross-tenant DROP TABLE violations = %+v, want JB-3 DROP TABLE", fDrop.Violations())
	}
}

func TestDMLCheckSinglePartitionPauseFailedResumeAckAndLifecycle(t *testing.T) {
	tbl := makeDMLGlobalTable(110)
	k1, v1, pk1 := encodeRowKV(t, tbl, []types.Value{types.Int64Value(1), types.Int64Value(10), types.Null(), types.BytesValue("a")})
	k2, v2, pk2 := encodeRowKV(t, tbl, []types.Value{types.Int64Value(2), types.Int64Value(20), types.Null(), types.BytesValue("b")})
	_, v1New, _ := encodeRowKV(t, tbl, []types.Value{types.Int64Value(1), types.Int64Value(11), types.Null(), types.BytesValue("a")})
	_, v2New, _ := encodeRowKV(t, tbl, []types.Value{types.Int64Value(2), types.Int64Value(21), types.Null(), types.BytesValue("b")})
	jid := dmlTestJobID(0x22)
	spec := jobfmt.DMLJobSpec{Scope: jobfmt.DMLGlobal{LeaseEpoch: 1}, Statement: jobfmt.DMLUpdate{}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: tbl.ID, FrozenNow: 100}
	noTn := keyspace.NoTenant()
	activeKey := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, jid) })
	payloadKey := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, jid) })
	cursorKey := mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(noTn, jid) })
	termKey := keyspace.JobKey(jid)
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: shardmap.GlobalID}}}

	base := []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tbl), encodeNamePut(t, "d", tbl.ID)}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k1, Value: v1},
			logentry.TablePut{Key: k2, Value: v2},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: payloadKey, Value: mustEncodePayload(t, "UPDATE d SET n = n + 1")},
		}}},
	}

	// Chunk while PAUSED with matching stopSeq=1 -> JB-3.
	pausedFrames := append(append([]RawFrame(nil), base...),
		RawFrame{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusPaused{}, 1, 0)},
		}}},
		RawFrame{ShardID: shardmap.GlobalID, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k1, Value: v1New},
			logentry.TablePut{Key: cursorKey, Value: mustEncodeCursor(t, 1, 1, pk1)},
		}}},
	)
	fPaused := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: pausedFrames, Findings: fPaused}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fPaused.Violations(), "JB-3", "while active 0x2a is PAUSED") || !hasInvariant(fPaused.Violations(), "JB-3", "PAUSE barrier") {
		t.Fatalf("paused chunk violations = %+v, want JB-3 PAUSED and PAUSE barrier", fPaused.Violations())
	}

	// Chunk while FAILED with matching stopSeq=1 -> JB-3.
	failedFrames := append(append([]RawFrame(nil), base...),
		RawFrame{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusFailed{FinishedAt: opt.None[ids.EpochMicros](), Failure: jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "bad"}, FailedTenant: opt.None[jobfmt.JobTenantRef]()}, 1, 0)},
		}}},
		RawFrame{ShardID: shardmap.GlobalID, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k1, Value: v1New},
			logentry.TablePut{Key: cursorKey, Value: mustEncodeCursor(t, 1, 1, pk1)},
		}}},
	)
	fFailed := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: failedFrames, Findings: fFailed}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fFailed.Violations(), "JB-3", "while active 0x2a is FAILED") || !hasInvariant(fFailed.Violations(), "JB-3", "FAILED barrier") {
		t.Fatalf("failed chunk violations = %+v, want JB-3 FAILED and FAILED barrier", fFailed.Violations())
	}

	// Valid single-partition PAUSE -> StopBarrierAck(1) -> RESUME(stopSeq stays 1) -> chunk(1) -> SUCCEEDED(1).
	for _, tc := range []struct {
		name   string
		status jobfmt.JobStatus
	}{
		{"pause_resume", jobfmt.StatusPaused{}},
		{"failed_resume", jobfmt.StatusFailed{FinishedAt: opt.None[ids.EpochMicros](), Failure: jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "retry"}, FailedTenant: opt.None[jobfmt.JobTenantRef]()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frames := append(append([]RawFrame(nil), base...),
				RawFrame{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
					logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, spec, tc.status, 1, 0)},
				}}},
				RawFrame{ShardID: shardmap.GlobalID, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{
					logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusRunning{}, 1, 0)},
				}}},
				RawFrame{ShardID: shardmap.GlobalID, LSN: 6, Entry: logentry.Entry{LSN: 6, CatalogVersion: 1, Mutations: []logentry.Mutation{
					logentry.TablePut{Key: k1, Value: v1New},
					logentry.TablePut{Key: cursorKey, Value: mustEncodeCursor(t, 1, 1, pk1)},
				}}},
				RawFrame{ShardID: shardmap.GlobalID, LSN: 7, Entry: logentry.Entry{LSN: 7, CatalogVersion: 1, Mutations: []logentry.Mutation{
					logentry.TablePut{Key: k2, Value: v2New},
					logentry.TableDelete{Key: activeKey},
					logentry.TableDelete{Key: payloadKey},
					logentry.TableDelete{Key: cursorKey},
					logentry.TablePut{Key: termKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusSucceeded{FinishedAt: 200}, 1, 2)},
				}}},
			)
			ack := []StopBarrierAck{{ShardID: shardmap.GlobalID, JobID: jid, StopSeq: 1, LocalBarrierLSN: 4, Terminal: false}}
			f := checkcore.NewFindings(nil, nil)
			if err := Check(Input{ShardMap: sm, RawFrames: frames, StopAcks: ack, Findings: f}); err != nil {
				t.Fatal(err)
			}
			if vs := f.Violations(); len(vs) != 0 {
				t.Fatalf("%s violations = %+v, want none", tc.name, vs)
			}
		})
	}

	// StopSeq regression PAUSED(5) -> RUNNING(0) -> JB-3; invalid transition PAUSED -> SUCCEEDED -> JB-3.
	t.Run("lifecycle_transitions_and_terminal_cleanup", func(t *testing.T) {
		regressed := append(append([]RawFrame(nil), base...),
			RawFrame{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusPaused{}, 5, 0)},
			}}},
			RawFrame{ShardID: shardmap.GlobalID, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusRunning{}, 0, 0)},
			}}},
		)
		fReg := checkcore.NewFindings(nil, nil)
		if err := Check(Input{ShardMap: sm, RawFrames: regressed, Findings: fReg}); err != nil {
			t.Fatal(err)
		}
		if !hasInvariant(fReg.Violations(), "JB-3", "StopSeq regressed") {
			t.Fatalf("StopSeq regression violations = %+v, want JB-3 StopSeq regressed", fReg.Violations())
		}

		badCleanup := append(append([]RawFrame(nil), base...),
			RawFrame{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: k1, Value: v1New},
				logentry.TablePut{Key: cursorKey, Value: mustEncodeCursor(t, 0, 1, pk1)},
			}}},
			RawFrame{ShardID: shardmap.GlobalID, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: k2, Value: v2New},
				logentry.TablePut{Key: termKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusSucceeded{FinishedAt: 200}, 0, 2)},
			}}},
		)
		fClean := checkcore.NewFindings(nil, nil)
		if err := Check(Input{ShardMap: sm, RawFrames: badCleanup, Findings: fClean}); err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"active_dml_job (0x2a)", "job_data payload (0x2b/0x01)", "job_data cursor (0x2b/0x02)"} {
			if !hasInvariant(fClean.Violations(), "JB-3", want) {
				t.Errorf("missing cleanup violation %q in %+v", want, fClean.Violations())
			}
		}

		// Chunk after KILL (even with higher stop_seq) and chunk without live 0x2a.
		afterKill := append(append([]RawFrame(nil), base...),
			RawFrame{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: activeKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusKilled{FinishedAt: 150}, 1, 0)},
			}}},
			RawFrame{ShardID: shardmap.GlobalID, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: k1, Value: v1New},
				logentry.TablePut{Key: cursorKey, Value: mustEncodeCursor(t, 2, 1, pk1)},
			}}},
		)
		fKill := checkcore.NewFindings(nil, nil)
		if err := Check(Input{ShardMap: sm, RawFrames: afterKill, Findings: fKill}); err != nil {
			t.Fatal(err)
		}
		if !hasInvariant(fKill.Violations(), "JB-3", "terminal KILL barrier") {
			t.Fatalf("after-KILL violations = %+v, want JB-3 terminal KILL barrier", fKill.Violations())
		}

		noActive := append(append([]RawFrame(nil), base[:2]...), RawFrame{
			ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: cursorKey, Value: mustEncodeCursor(t, 0, 0, pk2)},
			}},
		})
		fNoAct := checkcore.NewFindings(nil, nil)
		if err := Check(Input{ShardMap: sm, RawFrames: noActive, Findings: fNoAct}); err != nil {
			t.Fatal(err)
		}
		if !hasInvariant(fNoAct.Violations(), "JB-3", "no live 0x2a") {
			t.Fatalf("no active 0x2a violations = %+v, want JB-3 no live 0x2a", fNoAct.Violations())
		}

		// Stop_seq mismatch on non-terminal and terminal chunks.
		badSeq := append(append([]RawFrame(nil), base...),
			RawFrame{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: k1, Value: v1New},
				logentry.TablePut{Key: cursorKey, Value: mustEncodeCursor(t, 9, 1, pk1)},
			}}},
			RawFrame{ShardID: shardmap.GlobalID, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: k2, Value: v2New},
				logentry.TableDelete{Key: activeKey},
				logentry.TableDelete{Key: payloadKey},
				logentry.TableDelete{Key: cursorKey},
				logentry.TablePut{Key: termKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusSucceeded{FinishedAt: 200}, 7, 2)},
			}}},
		)
		fSeq := checkcore.NewFindings(nil, nil)
		if err := Check(Input{ShardMap: sm, RawFrames: badSeq, Findings: fSeq}); err != nil {
			t.Fatal(err)
		}
		if !hasInvariant(fSeq.Violations(), "JB-3", "wrote stop_seq 9") || !hasInvariant(fSeq.Violations(), "JB-3", "terminal DML chunk for job") {
			t.Fatalf("stop_seq mismatch violations = %+v", fSeq.Violations())
		}
	})
}

func TestDMLCheckCrossTenantGapsPurgeAndMultipleTenants(t *testing.T) {
	tt := ids.TenantTypeID(sqlmodel.TenantType)
	bucket, tns := sameBucketTenants(t, tt, 3)
	// Sort tns by encoded key order inside the bucket.
	tbl := makeDMLTenantTable(120, tt)
	if bytes.Compare(mustRowSpanStart(t, tbl.ID, tt, tns[0]), mustRowSpanStart(t, tbl.ID, tt, tns[1])) > 0 {
		tns[0], tns[1] = tns[1], tns[0]
	}
	if bytes.Compare(mustRowSpanStart(t, tbl.ID, tt, tns[1]), mustRowSpanStart(t, tbl.ID, tt, tns[2])) > 0 {
		tns[1], tns[2] = tns[2], tns[1]
	}
	if bytes.Compare(mustRowSpanStart(t, tbl.ID, tt, tns[0]), mustRowSpanStart(t, tbl.ID, tt, tns[1])) > 0 {
		tns[0], tns[1] = tns[1], tns[0]
	}
	tA, tB, tC := tns[0], tns[1], tns[2]
	ktA := keyspace.ForTenant(tt, tA)
	sid := ids.ShardID("shard_1")
	jid := dmlTestJobID(0x23)
	spec := makeCrossDMLSpec(tbl.ID)
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: bucket, End: bucket + 1, ShardID: sid}}}
	tblRes := makeReservedTable(tbl, jid, false, 0)
	metaJobKey := keyspace.JobKey(jid)
	metaPayloadKey := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(keyspace.NoTenant(), jid) })
	curKeyA := mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(ktA, jid) })

	kA1, vA1, pkA1 := encodeRowKV(t, tbl, []types.Value{types.StringValue(tA), types.Int64Value(1), types.Int64Value(1), types.BytesValue("a")})
	_, vA1New, _ := encodeRowKV(t, tbl, []types.Value{types.StringValue(tA), types.Int64Value(1), types.Int64Value(2), types.BytesValue("a")})
	kA2, vA2, _ := encodeRowKV(t, tbl, []types.Value{types.StringValue(tA), types.Int64Value(2), types.Int64Value(1), types.BytesValue("a")})
	kB1, vB1, _ := encodeRowKV(t, tbl, []types.Value{types.StringValue(tB), types.Int64Value(1), types.Int64Value(1), types.BytesValue("b")})
	kC1, vC1, _ := encodeRowKV(t, tbl, []types.Value{types.StringValue(tC), types.Int64Value(1), types.Int64Value(1), types.BytesValue("c")})
	_, vC1New, _ := encodeRowKV(t, tbl, []types.Value{types.StringValue(tC), types.Int64Value(1), types.Int64Value(2), types.BytesValue("c")})

	meta := []RawFrame{
		{ShardID: shardmap.MetaID, LSN: 1, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
			makeDescPut(t, tblRes),
			logentry.TablePut{Key: metaJobKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: metaPayloadKey, Value: mustEncodePayload(t, "UPDATE td SET n = n + 1")},
		}}},
		{ShardID: shardmap.MetaID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 2, Mutations: []logentry.Mutation{
			makeDescPut(t, tbl),
			logentry.TablePut{Key: metaJobKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusSucceeded{FinishedAt: 500}, 0, 2)},
		}}},
	}

	// Skipped middle tenant tB -> JB-2.
	skipB := append(append([]RawFrame(nil), meta...),
		RawFrame{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tblRes), encodeNamePut(t, "td", tbl.ID)}}},
		RawFrame{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1},
			logentry.TablePut{Key: kB1, Value: vB1},
			logentry.TablePut{Key: kC1, Value: vC1},
		}}},
		RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
		}}},
		RawFrame{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kC1, Value: vC1New},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 2, jobfmt.CursorAfterTenant{TenantID: tC}),
		}}},
		RawFrame{ShardID: sid, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{
			encodeJobProgressPut(t, tt, bucket, jid, 0, 2, jobfmt.CursorBucketDone{ThroughBucket: bucket}),
		}}},
	)
	fSkip := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: skipB, Findings: fSkip}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fSkip.Violations(), "JB-2", "skipped source rows between tenant") {
		t.Fatalf("skipped tenant violations = %+v, want JB-2 skipped source rows", fSkip.Violations())
	}

	// Abandoned live CursorAfterRow(tA) jumping to tC -> JB-2.
	abandoned := append(append([]RawFrame(nil), meta...),
		RawFrame{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tblRes), encodeNamePut(t, "td", tbl.ID)}}},
		RawFrame{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1},
			logentry.TablePut{Key: kA2, Value: vA2},
			logentry.TablePut{Key: kC1, Value: vC1},
		}}},
		RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			logentry.TablePut{Key: curKeyA, Value: mustEncodeCursor(t, 0, 1, pkA1)},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterRow{TenantID: opt.Some(tA), PrimaryKey: nil}),
		}}},
		RawFrame{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kC1, Value: vC1New},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 2, jobfmt.CursorAfterTenant{TenantID: tC}),
		}}},
	)
	fAbandon := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: abandoned, Findings: fAbandon}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fAbandon.Violations(), "JB-2", "abandoned live tenant") {
		t.Fatalf("abandoned tenant violations = %+v, want JB-2 abandoned live tenant", fAbandon.Violations())
	}

	// Purged mid-job tenant tA skip -> 0 overlap / 0 violations.
	purged := append(append([]RawFrame(nil), meta...),
		RawFrame{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tblRes), encodeNamePut(t, "td", tbl.ID)}}},
		RawFrame{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1},
			logentry.TablePut{Key: kA2, Value: vA2},
		}}},
		RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			logentry.TablePut{Key: curKeyA, Value: mustEncodeCursor(t, 0, 1, pkA1)},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterRow{TenantID: opt.Some(tA), PrimaryKey: nil}),
		}}},
		RawFrame{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TableDelete{Key: kA1},
			logentry.TableDelete{Key: kA2},
			logentry.TableDelete{Key: curKeyA},
		}}},
		RawFrame{ShardID: sid, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
		}}},
		RawFrame{ShardID: sid, LSN: 6, Entry: logentry.Entry{LSN: 6, CatalogVersion: 1, Mutations: []logentry.Mutation{
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorBucketDone{ThroughBucket: bucket}),
		}}},
	)
	fPurged := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: purged, Findings: fPurged}); err != nil {
		t.Fatal(err)
	}
	if vs := fPurged.Violations(); len(vs) != 0 {
		t.Fatalf("purged mid-job violations = %+v, want none", vs)
	}

	// Multiple tenants mutated in one cross-tenant chunk -> JB-4.
	multiTn := append(append([]RawFrame(nil), meta...),
		RawFrame{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tblRes), encodeNamePut(t, "td", tbl.ID)}}},
		RawFrame{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1},
			logentry.TablePut{Key: kB1, Value: vB1},
		}}},
		RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			logentry.TablePut{Key: kB1, Value: vB1},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
		}}},
	)
	fMulti := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: multiTn, Findings: fMulti}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fMulti.Violations(), "JB-4", "TN-1") {
		t.Fatalf("multi-tenant chunk violations = %+v, want JB-4 TN-1", fMulti.Violations())
	}
	// Also verify the unscoped multiple-tenants guard when wantTenant is None.
	fMultiUnscoped := checkcore.NewFindings(nil, nil)
	dtMulti := newDMLTracker(sqlmodel.DefaultTenantLayout(), sm, nil, fMultiUnscoped)
	stMulti := newDMLShardState(sid)
	stMulti.tables[tbl.ID] = tbl
	dtMulti.checkChunkTenantIsolation(stMulti, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, Mutations: []logentry.Mutation{
		logentry.TablePut{Key: kA1, Value: vA1New},
		logentry.TablePut{Key: kB1, Value: vB1},
	}}}, jid, opt.None[keyspace.Tenant]())
	if !hasInvariant(fMultiUnscoped.Violations(), "JB-4", "multiple tenants") {
		t.Fatalf("unscoped multi-tenant chunk violations = %+v, want JB-4 multiple tenants", fMultiUnscoped.Violations())
	}

	// Missing bucket on SUCCEEDED -> JB-1.
	fIncomp := checkcore.NewFindings(nil, nil)
	incompFrames := append(append([]RawFrame(nil), meta...),
		RawFrame{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tblRes), encodeNamePut(t, "td", tbl.ID)}}},
	)
	if err := Check(Input{ShardMap: sm, RawFrames: incompFrames, Findings: fIncomp}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fIncomp.Violations(), "JB-1", "no progress on shard") {
		t.Fatalf("incomplete cross-tenant violations = %+v, want JB-1", fIncomp.Violations())
	}
}

func mustRowSpanStart(t *testing.T, tblID ids.ObjectID, tt ids.TenantTypeID, tn string) []byte {
	t.Helper()
	sp, err := tablekey.TableRowSpan(tblID, keyspace.ForTenant(tt, tn).Scope())
	if err != nil {
		t.Fatal(err)
	}
	return sp.Start
}

func TestDMLCheckKeyAllowlistUUIDv7AutoIncAndDecodeErrors(t *testing.T) {
	src := makeDMLGlobalTable(130)
	dstUUID := &catalog.Table{
		ID: 131, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}, {ID: 2, Name: "u", Type: types.Of(types.UUID)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	dstAuto := &catalog.Table{
		ID: 132, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64), AutoIncrement: true}, {ID: 2, Name: "n", Type: types.Of(types.Int64)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	sk1, sv1, _ := encodeRowKV(t, src, []types.Value{types.Int64Value(1), types.Int64Value(10), types.Null(), types.BytesValue("a")})
	noTn := keyspace.NoTenant()
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: shardmap.GlobalID}}}

	// 1. Key allowlist: stray descriptor 999 mutation inside chunk -> JB-2.
	jidAllow := dmlTestJobID(0x24)
	specUpd := jobfmt.DMLJobSpec{Scope: jobfmt.DMLGlobal{LeaseEpoch: 1}, Statement: jobfmt.DMLUpdate{}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: src.ID, FrozenNow: 100}
	ak, pk, ck := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, jidAllow) }), mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, jidAllow) }), mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(noTn, jidAllow) })
	_, sv1New, spk1 := encodeRowKV(t, src, []types.Value{types.Int64Value(1), types.Int64Value(11), types.Null(), types.BytesValue("a")})
	strayFrames := []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, src), encodeNamePut(t, "s", src.ID)}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: sk1, Value: sv1}}}},
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: ak, Value: encodeDMLJobRec(t, jidAllow, specUpd, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: pk, Value: mustEncodePayload(t, "UPDATE s SET n = n + 1")},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: sk1, Value: sv1New},
			makeDescPut(t, makeDMLGlobalTable(999)),
			logentry.TablePut{Key: ck, Value: mustEncodeCursor(t, 0, 1, spk1)},
		}}},
	}
	fAllow := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: strayFrames, Findings: fAllow}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fAllow.Violations(), "JB-2", "wrote unexpected key") {
		t.Fatalf("stray descriptor allowlist violations = %+v, want JB-2 wrote unexpected key", fAllow.Violations())
	}

	// 2. uuidv7() valid v7 passes, v4 fails JB-2.
	jidUUID := dmlTestJobID(0x25)
	specUUID := jobfmt.DMLJobSpec{Scope: jobfmt.DMLGlobal{LeaseEpoch: 1}, Statement: jobfmt.DMLInsertSelect{Source: src.ID, SourceNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), HasConflictUpdate: false}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: dstUUID.ID, FrozenNow: 100}
	uGoodRaw, err := uuidvalue.Parse("019512ef-0000-7000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	uBadRaw, err := uuidvalue.Parse("019512ef-0000-4000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	uGood := types.UUIDValue(uGoodRaw)
	uBad := types.UUIDValue(uBadRaw)
	runUUID := func(uv types.Value) *checkcore.Findings {
		uk, uvRaw, _ := encodeRowKV(t, dstUUID, []types.Value{types.Int64Value(1), uv})
		uAK := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, jidUUID) })
		uPK := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, jidUUID) })
		frames := []RawFrame{
			{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
				makeDescPut(t, src), encodeNamePut(t, "s", src.ID),
				makeDescPut(t, dstUUID), encodeNamePut(t, "du", dstUUID.ID),
			}}},
			{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: sk1, Value: sv1}}}},
			{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: uAK, Value: encodeDMLJobRec(t, jidUUID, specUUID, jobfmt.StatusRunning{}, 0, 0)},
				logentry.TablePut{Key: uPK, Value: mustEncodePayload(t, "INSERT INTO du (id, u) SELECT id, uuidv7() FROM s")},
			}}},
			{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: uk, Value: uvRaw},
				logentry.TableDelete{Key: uAK},
				logentry.TableDelete{Key: uPK},
				logentry.TablePut{Key: keyspace.JobKey(jidUUID), Value: encodeDMLJobRec(t, jidUUID, specUUID, jobfmt.StatusSucceeded{FinishedAt: 200}, 0, 1)},
			}}},
		}
		f := checkcore.NewFindings(nil, nil)
		if err := Check(Input{ShardMap: sm, RawFrames: frames, Findings: f}); err != nil {
			t.Fatal(err)
		}
		return f
	}
	if vs := runUUID(uGood).Violations(); len(vs) != 0 {
		t.Fatalf("valid uuidv7 violations = %+v, want none", vs)
	}
	if vs := runUUID(uBad).Violations(); !hasInvariant(vs, "JB-2", "value mismatch") {
		t.Fatalf("invalid uuidv4 violations = %+v, want JB-2 value mismatch", vs)
	}

	// 3. AUTO_INCREMENT counter valid, missing, and regressed.
	jidAuto := dmlTestJobID(0x26)
	specAuto := jobfmt.DMLJobSpec{Scope: jobfmt.DMLGlobal{LeaseEpoch: 1}, Statement: jobfmt.DMLInsertSelect{Source: src.ID, SourceNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), HasConflictUpdate: false}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: dstAuto.ID, FrozenNow: 100}
	runAuto := func(prevHighest uint64, nextPut opt.Val[uint64], rowIDVal int64) *checkcore.Findings {
		ak2, avRaw, _ := encodeRowKV(t, dstAuto, []types.Value{types.Int64Value(rowIDVal), types.Int64Value(10)})
		aAK := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, jidAuto) })
		aPK := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, jidAuto) })
		muts2 := []logentry.Mutation{logentry.TablePut{Key: sk1, Value: sv1}}
		if prevHighest > 0 {
			muts2 = append(muts2, encodeAutoIncPut(t, dstAuto, 1, noTn, prevHighest))
		}
		muts4 := []logentry.Mutation{
			logentry.TablePut{Key: ak2, Value: avRaw},
			logentry.TableDelete{Key: aAK},
			logentry.TableDelete{Key: aPK},
			logentry.TablePut{Key: keyspace.JobKey(jidAuto), Value: encodeDMLJobRec(t, jidAuto, specAuto, jobfmt.StatusSucceeded{FinishedAt: 200}, 0, 1)},
		}
		if nv, ok := nextPut.Get(); ok {
			muts4 = append(muts4, encodeAutoIncPut(t, dstAuto, 1, noTn, nv))
		}
		frames := []RawFrame{
			{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
				makeDescPut(t, src), encodeNamePut(t, "s", src.ID),
				makeDescPut(t, dstAuto), encodeNamePut(t, "da", dstAuto.ID),
			}}},
			{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: muts2}},
			{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: aAK, Value: encodeDMLJobRec(t, jidAuto, specAuto, jobfmt.StatusRunning{}, 0, 0)},
				logentry.TablePut{Key: aPK, Value: mustEncodePayload(t, "INSERT INTO da (n) SELECT n FROM s")},
			}}},
			{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: muts4}},
		}
		f := checkcore.NewFindings(nil, nil)
		if err := Check(Input{ShardMap: sm, RawFrames: frames, Findings: f}); err != nil {
			t.Fatal(err)
		}
		return f
	}
	if vs := runAuto(0, opt.Some(uint64(1)), 1).Violations(); len(vs) != 0 {
		t.Fatalf("valid auto_increment violations = %+v, want none", vs)
	}
	if vs := runAuto(0, opt.None[uint64](), 1).Violations(); !hasInvariant(vs, "JB-2", "does not cover assigned max") {
		t.Fatalf("missing auto_increment counter violations = %+v, want JB-2", vs)
	}
	if vs := runAuto(5, opt.Some(uint64(3)), 6).Violations(); !hasInvariant(vs, "JB-2", "regressed") {
		t.Fatalf("regressed auto_increment counter violations = %+v, want JB-2 regressed", vs)
	}

	// 4. Corrupt 0x2a and corrupt 0x28 return decode errors.
	corruptFrames := []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, src)}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: ak, Value: []byte{0xff, 0x00, 0x01}},
		}}},
	}
	if err := Check(Input{ShardMap: sm, RawFrames: corruptFrames, Findings: checkcore.NewFindings(nil, nil)}); err == nil {
		t.Fatal("corrupt 0x2a succeeded, want decode error")
	}
	corruptTerm := []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, src)}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: keyspace.JobKey(jidAllow), Value: []byte{0xff, 0x00}},
		}}},
	}
	if err := Check(Input{ShardMap: sm, RawFrames: corruptTerm, Findings: checkcore.NewFindings(nil, nil)}); err == nil {
		t.Fatal("corrupt 0x06 job record succeeded, want decode error")
	}
}

func TestDMLCheckSingleShardSharedRefStageDeleteOnlyAndUnfenceForce(t *testing.T) {
	tt := ids.TenantTypeID(sqlmodel.TenantType)
	tn := keyspace.ForTenant(tt, "t1")
	noTn := keyspace.NoTenant()

	// 1. Single-shard GlobalID: single-tenant DML job referencing SHARED table.
	sh := &catalog.Table{
		ID: 140, Shared: true, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}, {ID: 2, Name: "flag", Type: types.Of(types.Int64)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	td := makeDMLTenantTable(141, tt)
	shK, shV, _ := encodeRowKV(t, sh, []types.Value{types.Int64Value(1), types.Int64Value(1)})
	tK, tV, _ := encodeRowKV(t, td, []types.Value{types.StringValue("t1"), types.Int64Value(1), types.Int64Value(10), types.BytesValue("x")})
	_, tVNew, _ := encodeRowKV(t, td, []types.Value{types.StringValue("t1"), types.Int64Value(1), types.Int64Value(11), types.BytesValue("x")})
	jidShared := dmlTestJobID(0x27)
	specShared := jobfmt.DMLJobSpec{
		Scope:             jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false},
		Statement:         jobfmt.DMLUpdate{},
		TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)),
		TargetTableID:     td.ID,
		FrozenNow:         100,
	}
	sAK := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn, jidShared) })
	sPK := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn, jidShared) })
	sTK := mustKey(t, func() ([]byte, error) { return keyspace.TenantJobKey(tn, jidShared) })
	payloadShared, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{
		RawSQL:             "UPDATE td SET n = n + 1 WHERE EXISTS (SELECT 1 FROM sh WHERE sh.id = td.id AND sh.flag = 1)",
		Params:             nil,
		ReferencedTableIDs: []ids.ObjectID{sh.ID},
	})
	if err != nil {
		t.Fatal(err)
	}
	smGlobal := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: shardmap.GlobalID}}}
	sharedFrames := []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
			makeDescPut(t, sh), encodeNamePut(t, "sh", sh.ID),
			makeDescPut(t, td), encodeNamePut(t, "td", td.ID),
		}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: shK, Value: shV},
			logentry.TablePut{Key: tK, Value: tV},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: sAK, Value: encodeDMLJobRec(t, jidShared, specShared, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: sPK, Value: payloadShared},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: tK, Value: tVNew},
			logentry.TableDelete{Key: sAK},
			logentry.TableDelete{Key: sPK},
			logentry.TablePut{Key: sTK, Value: encodeDMLJobRec(t, jidShared, specShared, jobfmt.StatusSucceeded{FinishedAt: 200}, 0, 1)},
		}}},
	}
	fSh := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: smGlobal, RawFrames: sharedFrames, Findings: fSh}); err != nil {
		t.Fatal(err)
	}
	if vs := fSh.Violations(); len(vs) != 0 {
		t.Fatalf("single-shard SHARED ref violations = %+v, want none", vs)
	}

	// 2. StageDeleteOnly index clears old bits/reverse on DELETE/UPDATE; StageDeleteOnly unique skips new entry.
	idxTbl := &catalog.Table{
		ID: 142, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxIndexID: 1, MaxConstraintID: 2,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}, {ID: 2, Name: "k", Type: types.Of(types.Int64)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
		Indexes:    []catalog.Index{{ID: 1, Column: 2, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StageDeleteOnly}},
		Uniques:    []catalog.Unique{{ID: 2, Name: "uq_k", Columns: []catalog.ColumnID{2}, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StageDeleteOnly}},
	}
	ik1, _, _ := encodeRowKV(t, idxTbl, []types.Value{types.Int64Value(1), types.Int64Value(7)})
	specIdx, err := codec.BitmapIndexByID(idxTbl, 1)
	if err != nil {
		t.Fatal(err)
	}
	encOld, err := specIdx.Encode([]types.Value{types.Int64Value(1), types.Int64Value(7)})
	if err != nil {
		t.Fatal(err)
	}
	fwdKey, err := tablekey.BitmapForwardKeyEncoded(idxTbl.ID, 1, noTn, encOld.FwdVals[0], tablekey.BitmapChunkID(1))
	if err != nil {
		t.Fatal(err)
	}
	revKey, err := tablekey.BitmapReverseKey(idxTbl.ID, 1, noTn, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctIdx := codec.Table{TableRef: catalog.TableRef{Def: idxTbl}}
	oldUks, err := ctIdx.UniqueKeys([]types.Value{types.Int64Value(1), types.Int64Value(7)})
	if err != nil {
		t.Fatal(err)
	}
	bmChunk, err := bitmap.ApplyChunk(nil, []uint16{tablekey.BitmapChunkOffset(1)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	preKV := map[string][]byte{
		string(ik1):       []byte("row"),
		string(fwdKey):    bmChunk,
		string(revKey):    encOld.RevVal,
		string(oldUks[0]): nil,
	}
	deltas, err := computeExpectedAuxDeltas(preKV, idxTbl, []auxRowDelta{{
		rawKey:  string(ik1),
		oldVals: mustHistoryVals(t, idxTbl, []types.Value{types.Int64Value(1), types.Int64Value(7)}),
		newVals: mustHistoryVals(t, idxTbl, []types.Value{types.Int64Value(1), types.Int64Value(9)}),
		rowID:   1,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if v, exists := deltas[string(revKey)]; !exists || v.IsSome() {
		t.Fatalf("StageDeleteOnly UPDATE reverse key delta = (%v, %t), want delete", v, exists)
	}
	if v, exists := deltas[string(oldUks[0])]; !exists || v.IsSome() {
		t.Fatalf("StageDeleteOnly UPDATE old unique key delta = (%v, %t), want delete", v, exists)
	}
	newUks, err := ctIdx.UniqueKeys([]types.Value{types.Int64Value(1), types.Int64Value(9)})
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := deltas[string(newUks[0])]; exists {
		t.Fatalf("StageDeleteOnly UPDATE unexpectedly added new unique entry %x", newUks[0])
	}

	// 3. UNFENCE FORCE + RESUME updates live Registration so later FENCE/UNFENCE causes 0 false JB-3.
	jidFence := dmlTestJobID(0x28)
	sumA := sha256.Sum256([]byte("tok-a"))
	sumB := sha256.Sum256([]byte("tok-b"))
	specBound := specShared
	specBound.Scope = jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: sumA}, LeaseEpoch: 1, CredentialTenantBound: false}
	fAK := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn, jidFence) })
	fPK := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn, jidFence) })
	fCK := mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(tn, jidFence) })
	fenceKey := mustKey(t, func() ([]byte, error) { return keyspace.TenantFenceKey(tn) })
	tK2, tV2, pk1 := encodeRowKV(t, td, []types.Value{types.StringValue("t1"), types.Int64Value(1), types.Int64Value(1), types.BytesValue("x")})
	tK3, tV3, pk2 := encodeRowKV(t, td, []types.Value{types.StringValue("t1"), types.Int64Value(2), types.Int64Value(1), types.BytesValue("x")})
	_, tV2N, _ := encodeRowKV(t, td, []types.Value{types.StringValue("t1"), types.Int64Value(1), types.Int64Value(2), types.BytesValue("x")})
	_, tV3N, _ := encodeRowKV(t, td, []types.Value{types.StringValue("t1"), types.Int64Value(2), types.Int64Value(2), types.BytesValue("x")})
	sid := ids.ShardID("shard_1")
	smT := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: sid}}}
	unfenceFrames := []RawFrame{
		{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, td), encodeNamePut(t, "td", td.ID)}}},
		{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: tK2, Value: tV2},
			logentry.TablePut{Key: tK3, Value: tV3},
			logentry.TablePut{Key: fenceKey, Value: keyspace.EncodeTenantFence(keyspace.TenantFence{TokenDigest: sumA})},
			logentry.TablePut{Key: fAK, Value: encodeDMLJobRec(t, jidFence, specBound, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: fPK, Value: mustEncodePayload(t, "UPDATE td SET n = n + 1")},
		}}},
		// UNFENCE FORCE deletes 0x1e and transitions 0x2a to PAUSED Unbound stop_seq=1.
		{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TableDelete{Key: fenceKey},
			logentry.TablePut{Key: fAK, Value: encodeDMLJobRec(t, jidFence, specShared, jobfmt.StatusPaused{}, 1, 0)},
		}}},
		// RESUME sets RUNNING Unbound stop_seq=1.
		{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: fAK, Value: encodeDMLJobRec(t, jidFence, specShared, jobfmt.StatusRunning{}, 1, 0)},
		}}},
		{ShardID: sid, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: tK2, Value: tV2N},
			logentry.TablePut{Key: fCK, Value: mustEncodeCursor(t, 1, 1, pk1)},
		}}},
		// Unrelated later FENCE + UNFENCE must not hit stale BoundTenant registration.
		{ShardID: sid, LSN: 6, Entry: logentry.Entry{LSN: 6, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: fenceKey, Value: keyspace.EncodeTenantFence(keyspace.TenantFence{TokenDigest: sumB})},
		}}},
		{ShardID: sid, LSN: 7, Entry: logentry.Entry{LSN: 7, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TableDelete{Key: fenceKey},
		}}},
		{ShardID: sid, LSN: 8, Entry: logentry.Entry{LSN: 8, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: tK3, Value: tV3N},
			logentry.TablePut{Key: fCK, Value: mustEncodeCursor(t, 1, 2, pk2)},
		}}},
	}
	fUnf := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: smT, RawFrames: unfenceFrames, Findings: fUnf}); err != nil {
		t.Fatal(err)
	}
	if vs := fUnf.Violations(); len(vs) != 0 {
		t.Fatalf("UNFENCE FORCE + RESUME violations = %+v, want none", vs)
	}

	// BoundTenant job hit by FENCE token rotation or bare UNFENCE without updating 0x2a -> JB-3 barriers.
	fenceBarrierFrames := []RawFrame{
		unfenceFrames[0], unfenceFrames[1],
		{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: fenceKey, Value: keyspace.EncodeTenantFence(keyspace.TenantFence{TokenDigest: sumB})},
		}}},
		{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: tK2, Value: tV2N},
			logentry.TablePut{Key: fCK, Value: mustEncodeCursor(t, 0, 1, pk1)},
		}}},
	}
	fFB := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: smT, RawFrames: fenceBarrierFrames, Findings: fFB}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fFB.Violations(), "JB-3", "FENCE barrier") {
		t.Fatalf("FENCE barrier violations = %+v, want JB-3 FENCE barrier", fFB.Violations())
	}

	unfenceBarrierFrames := []RawFrame{
		unfenceFrames[0], unfenceFrames[1],
		{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TableDelete{Key: fenceKey},
		}}},
		{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: tK2, Value: tV2N},
			logentry.TablePut{Key: fCK, Value: mustEncodeCursor(t, 0, 1, pk1)},
		}}},
	}
	fUB := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: smT, RawFrames: unfenceBarrierFrames, Findings: fUB}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fUB.Violations(), "JB-3", "UNFENCE barrier") {
		t.Fatalf("UNFENCE barrier violations = %+v, want JB-3 UNFENCE barrier", fUB.Violations())
	}

	// 4. Global SHARED versioned delta lookup respects RefLSN.
	shK1, shV1, _ := encodeRowKV(t, sh, []types.Value{types.Int64Value(1), types.Int64Value(1)})
	_, shV2, _ := encodeRowKV(t, sh, []types.Value{types.Int64Value(1), types.Int64Value(0)})
	refFrames := []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, sh), encodeNamePut(t, "sh", sh.ID)}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: shK1, Value: shV1}}}},
		{ShardID: shardmap.GlobalID, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: shK1, Value: shV2}}}},
		{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
			makeDescPut(t, sh), encodeNamePut(t, "sh", sh.ID),
			makeDescPut(t, td), encodeNamePut(t, "td", td.ID),
		}}},
		{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: tK, Value: tV},
			logentry.TablePut{Key: sAK, Value: encodeDMLJobRec(t, jidShared, specShared, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: sPK, Value: payloadShared},
		}}},
		{ShardID: sid, LSN: 3, RefLSN: opt.Some(logentry.LSN(3)), Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: tK, Value: tVNew},
			logentry.TableDelete{Key: sAK},
			logentry.TableDelete{Key: sPK},
			logentry.TablePut{Key: sTK, Value: encodeDMLJobRec(t, jidShared, specShared, jobfmt.StatusSucceeded{FinishedAt: 200}, 0, 1)},
		}}},
	}
	fRef := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: smT, RawFrames: refFrames, Findings: fRef}); err != nil {
		t.Fatal(err)
	}
	if vs := fRef.Violations(); len(vs) != 0 {
		t.Fatalf("Global SHARED RefLSN versioned delta violations = %+v, want none", vs)
	}
}

func mustHistoryVals(t *testing.T, tbl *catalog.Table, vals []types.Value) []sqlmodel.Value {
	t.Helper()
	out := make([]sqlmodel.Value, len(vals))
	for i, v := range vals {
		hv, err := sqlmodel.ValueOf(v, tbl.Columns[i].Type)
		if err != nil {
			t.Fatal(err)
		}
		out[i] = hv
	}
	return out
}

func TestDMLCheckIntervalRowsAuxKeysAndStreamEmits(t *testing.T) {
	// JB-1 checkIntervalCover cases: empty, gap, overlap, short end.
	fGap := checkcore.NewFindings(nil, nil)
	dt := newDMLTracker(sqlmodel.DefaultTenantLayout(), shardmap.Map{}, nil, fGap)
	jid := dmlTestJobID(0x29)
	dt.checkIntervalCover(shardmap.GlobalID, jid, []byte{0}, []byte{10}, nil)
	dt.checkIntervalCover(shardmap.GlobalID, jid, []byte{0}, []byte{10}, []keyInterval{{start: []byte{0}, end: []byte{3}}, {start: []byte{5}, end: []byte{10}}})
	dt.checkIntervalCover(shardmap.GlobalID, jid, []byte{0}, []byte{10}, []keyInterval{{start: []byte{0}, end: []byte{6}}, {start: []byte{5}, end: []byte{10}}})
	dt.checkIntervalCover(shardmap.GlobalID, jid, []byte{0}, []byte{10}, []keyInterval{{start: []byte{0}, end: []byte{8}}})
	for _, want := range []string{"no committed chunk interval", "uncovered gap", "overlapping chunk interval", "before covering scope end"} {
		if !hasInvariant(fGap.Violations(), "JB-1", want) {
			t.Errorf("missing JB-1 violation %q in %+v", want, fGap.Violations())
		}
	}

	// JB-2 rows, index/unique/row_id_map, and ON DELETE EMIT INTO stream emits.
	stream := &catalog.Stream{
		ID:     151,
		OnFull: catalog.OnFullReject,
		Schema: catalog.EventSchema{
			ColumnSchema: catalog.ColumnSchema{
				MaxColumnID: 1,
				Columns:     []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}},
			},
		},
	}
	tbl := &catalog.Table{
		ID: 150, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxIndexID: 1, MaxConstraintID: 2, MaxDeleteHookID: 1,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}, {ID: 2, Name: "v", Type: types.Of(types.Int64)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
		Indexes:    []catalog.Index{{ID: 1, Column: 2, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StagePublic}},
		Uniques:    []catalog.Unique{{ID: 2, Name: "uq_v", Columns: []catalog.ColumnID{2}, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StagePublic}},
		OnDeleteEmits: []catalog.OnDeleteEmit{{
			ID:                  1,
			Name:                "hk_del",
			Stage:               catalog.StagePublic,
			Target:              catalog.StreamTarget{ID: stream.ID},
			TargetColumnIDs:     []catalog.ColumnID{1},
			Values:              []catalog.Expression{{SQL: "id"}},
			ReferencedColumnIDs: []catalog.ColumnID{1},
		}},
	}
	noTn := keyspace.NoTenant()
	ct := codec.Table{TableRef: catalog.TableRef{Def: tbl}}
	r1, err := codec.Encode(ct, []types.Value{types.Int64Value(1), types.Int64Value(10)})
	if err != nil {
		t.Fatal(err)
	}
	rid := ids.RowID(1)
	r1Val := codec.PrependRowID(r1.Value(), rid)
	idxSpec, err := codec.BitmapIndexByID(tbl, 1)
	if err != nil {
		t.Fatal(err)
	}
	encV, err := idxSpec.Encode([]types.Value{types.Int64Value(1), types.Int64Value(10)})
	if err != nil {
		t.Fatal(err)
	}
	fwdKey, err := tablekey.BitmapForwardKeyEncoded(tbl.ID, 1, noTn, encV.FwdVals[0], tablekey.BitmapChunkID(rid))
	if err != nil {
		t.Fatal(err)
	}
	revKey, err := tablekey.BitmapReverseKey(tbl.ID, 1, noTn, rid)
	if err != nil {
		t.Fatal(err)
	}
	mapKey, err := tablekey.RowIdMapKey(tbl.ID, noTn, rid)
	if err != nil {
		t.Fatal(err)
	}
	uks, err := ct.UniqueKeys([]types.Value{types.Int64Value(1), types.Int64Value(10)})
	if err != nil {
		t.Fatal(err)
	}
	_, pk1, err := codec.RowKeyTenantAndPK(tbl, &r1)
	if err != nil {
		t.Fatal(err)
	}
	streamRaw, err := catalog.EncodeDescriptor(stream)
	if err != nil {
		t.Fatal(err)
	}
	streamNameVal, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindStream, ID: stream.ID})
	if err != nil {
		t.Fatal(err)
	}
	evPayload, err := codec.EncodeEventColumns(stream.Schema.Columns, []types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	goodEv, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Payload: logentry.NewEventBytes(evPayload)})
	if err != nil {
		t.Fatal(err)
	}
	badEvPayload, err := codec.EncodeEventColumns(stream.Schema.Columns, []types.Value{types.Int64Value(99)})
	if err != nil {
		t.Fatal(err)
	}
	badEv, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Payload: logentry.NewEventBytes(badEvPayload)})
	if err != nil {
		t.Fatal(err)
	}
	jidDel := dmlTestJobID(0x2a)
	specDel := jobfmt.DMLJobSpec{Scope: jobfmt.DMLGlobal{LeaseEpoch: 1}, Statement: jobfmt.DMLDelete{}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: tbl.ID, FrozenNow: 100}
	dAK := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, jidDel) })
	dPK := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, jidDel) })
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: shardmap.GlobalID}}}

	bmDelChunk, err := bitmap.ApplyChunk(nil, []uint16{tablekey.BitmapChunkOffset(rid)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	runDel := func(muts []logentry.Mutation) *checkcore.Findings {
		frames := []RawFrame{
			{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
				makeDescPut(t, tbl), encodeNamePut(t, "del_t", tbl.ID),
				logentry.TablePut{Key: catalog.DescriptorKey(stream.ID), Value: streamRaw},
				logentry.TablePut{Key: keyspace.NameKey(catalog.PublicID, "ev_d"), Value: streamNameVal},
			}}},
			{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: r1.Key(), Value: r1Val},
				logentry.TablePut{Key: fwdKey, Value: bmDelChunk},
				logentry.TablePut{Key: revKey, Value: encV.RevVal},
				logentry.TablePut{Key: mapKey, Value: pk1},
				logentry.TablePut{Key: uks[0], Value: nil},
			}}},
			{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: dAK, Value: encodeDMLJobRec(t, jidDel, specDel, jobfmt.StatusRunning{}, 0, 0)},
				logentry.TablePut{Key: dPK, Value: mustEncodePayload(t, "DELETE FROM del_t WHERE id = 1")},
			}}},
			{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: append(muts,
				logentry.TableDelete{Key: dAK},
				logentry.TableDelete{Key: dPK},
				logentry.TablePut{Key: keyspace.JobKey(jidDel), Value: encodeDMLJobRec(t, jidDel, specDel, jobfmt.StatusSucceeded{FinishedAt: 200}, 0, 1)},
			)}},
		}
		f := checkcore.NewFindings(nil, nil)
		if err := Check(Input{ShardMap: sm, RawFrames: frames, Findings: f}); err != nil {
			t.Fatal(err)
		}
		return f
	}
	fullDel := []logentry.Mutation{
		logentry.TableDelete{Key: r1.Key()},
		logentry.TableDelete{Key: fwdKey},
		logentry.TableDelete{Key: revKey},
		logentry.TableDelete{Key: mapKey},
		logentry.TableDelete{Key: uks[0]},
		logentry.StreamAppend{Stream: logentry.StreamID(stream.ID), Events: [][]byte{goodEv}},
	}
	if vs := runDel(fullDel).Violations(); len(vs) != 0 {
		t.Fatalf("clean DELETE with index/unique/row_id_map/stream violations = %+v, want none", vs)
	}
	if vs := runDel([]logentry.Mutation{
		logentry.TableDelete{Key: fwdKey},
		logentry.TableDelete{Key: revKey},
		logentry.TableDelete{Key: mapKey},
		logentry.TableDelete{Key: uks[0]},
		logentry.StreamAppend{Stream: logentry.StreamID(stream.ID), Events: [][]byte{goodEv}},
	}).Violations(); !hasInvariant(vs, "JB-2", "omitted DELETE") {
		t.Fatalf("omitted DELETE violations = %+v, want JB-2 omitted DELETE", vs)
	}
	if vs := runDel([]logentry.Mutation{
		logentry.TableDelete{Key: r1.Key()},
		logentry.TableDelete{Key: fwdKey},
		logentry.TableDelete{Key: revKey},
		logentry.TableDelete{Key: mapKey},
	}).Violations(); !hasInvariant(vs, "JB-2", "omitted auxiliary key") || !hasInvariant(vs, "JB-2", "emitted 0 StreamAppend events") {
		t.Fatalf("omitted aux + stream violations = %+v", vs)
	}
	if vs := runDel([]logentry.Mutation{
		logentry.TableDelete{Key: r1.Key()},
		logentry.TableDelete{Key: fwdKey},
		logentry.TableDelete{Key: revKey},
		logentry.TableDelete{Key: mapKey},
		logentry.TableDelete{Key: uks[0]},
		logentry.StreamAppend{Stream: logentry.StreamID(stream.ID), Events: [][]byte{badEv}},
	}).Violations(); !hasInvariant(vs, "JB-2", "StreamAppend[0] mismatch") {
		t.Fatalf("wrong stream payload violations = %+v, want JB-2 StreamAppend mismatch", vs)
	}
	extraUks, err := ct.UniqueKeys([]types.Value{types.Int64Value(1), types.Int64Value(99)})
	if err != nil {
		t.Fatal(err)
	}
	if vs := runDel(append(append([]logentry.Mutation(nil), fullDel...), logentry.TablePut{Key: extraUks[0], Value: nil})).Violations(); !hasInvariant(vs, "JB-2", "mutated unexpected auxiliary key") {
		t.Fatalf("extra aux key violations = %+v, want JB-2 mutated unexpected auxiliary key", vs)
	}

	// Row ID change on UPDATE -> JB-2.
	r1Upd, err := codec.Encode(ct, []types.Value{types.Int64Value(1), types.Int64Value(11)})
	if err != nil {
		t.Fatal(err)
	}
	r1UpdBadRID := codec.PrependRowID(r1Upd.Value(), ids.RowID(99))
	jidUpd := dmlTestJobID(0x2b)
	specUpdRID := jobfmt.DMLJobSpec{Scope: jobfmt.DMLGlobal{LeaseEpoch: 1}, Statement: jobfmt.DMLUpdate{}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: tbl.ID, FrozenNow: 100}
	uAK := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, jidUpd) })
	uPK := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, jidUpd) })
	updRIDFrames := []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
			makeDescPut(t, tbl), encodeNamePut(t, "del_t", tbl.ID),
			logentry.TablePut{Key: catalog.DescriptorKey(stream.ID), Value: streamRaw},
			logentry.TablePut{Key: keyspace.NameKey(catalog.PublicID, "ev_d"), Value: streamNameVal},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: r1.Key(), Value: r1Val},
			logentry.TablePut{Key: fwdKey, Value: bmDelChunk},
			logentry.TablePut{Key: revKey, Value: encV.RevVal},
			logentry.TablePut{Key: mapKey, Value: pk1},
			logentry.TablePut{Key: uks[0], Value: nil},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: uAK, Value: encodeDMLJobRec(t, jidUpd, specUpdRID, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: uPK, Value: mustEncodePayload(t, "UPDATE del_t SET v = 11 WHERE id = 1")},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: r1.Key(), Value: r1UpdBadRID},
			logentry.TableDelete{Key: uAK},
			logentry.TableDelete{Key: uPK},
			logentry.TablePut{Key: keyspace.JobKey(jidUpd), Value: encodeDMLJobRec(t, jidUpd, specUpdRID, jobfmt.StatusSucceeded{FinishedAt: 200}, 0, 1)},
		}}},
	}
	fRID := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, RawFrames: updRIDFrames, Findings: fRID}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fRID.Violations(), "JB-2", "changed row_id") {
		t.Fatalf("changed row_id violations = %+v, want JB-2 changed row_id", fRID.Violations())
	}
}

func TestDMLCheckFailedUnbindTransitionCrossReservationAndAllowlist(t *testing.T) {
	tt := ids.TenantTypeID(sqlmodel.TenantType)
	bucket, tns := sameBucketTenants(t, tt, 2)
	tA, tB := tns[0], tns[1]
	ktA := keyspace.ForTenant(tt, tA)
	ktB := keyspace.ForTenant(tt, tB)
	sid := ids.ShardID("shard_1")
	tbl := makeDMLTenantTable(160, tt)
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: bucket, End: bucket + 1, ShardID: sid}}}

	// FAILED -> FAILED with unchanged StopSeq (clearing fence binding) is allowed; changed StopSeq fails JB-3.
	sum := sha256.Sum256([]byte("tok-f"))
	jidFail := dmlTestJobID(0x31)
	specUnbound := jobfmt.DMLJobSpec{
		Scope:             jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: tA, TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false},
		Statement:         jobfmt.DMLUpdate{},
		TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)),
		TargetTableID:     tbl.ID,
		FrozenNow:         100,
	}
	specBound := specUnbound
	specBound.Scope = jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: tA, TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: sum}, LeaseEpoch: 1, CredentialTenantBound: false}
	failedStatus := jobfmt.StatusFailed{FinishedAt: opt.None[ids.EpochMicros](), Failure: jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "div0"}, FailedTenant: opt.None[jobfmt.JobTenantRef]()}
	fAK := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(ktA, jidFail) })
	fG1OK := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, Findings: fG1OK, RawFrames: []RawFrame{
		{ShardID: sid, LSN: 1, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: fAK, Value: encodeDMLJobRec(t, jidFail, specBound, failedStatus, 1, 0)},
		}}},
		{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: fAK, Value: encodeDMLJobRec(t, jidFail, specUnbound, failedStatus, 1, 0)},
		}}},
	}}); err != nil {
		t.Fatal(err)
	}
	if vs := fG1OK.Violations(); len(vs) != 0 {
		t.Fatalf("FAILED -> FAILED unchanged StopSeq violations = %+v, want none", vs)
	}
	fG1Bad := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, Findings: fG1Bad, RawFrames: []RawFrame{
		{ShardID: sid, LSN: 1, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: fAK, Value: encodeDMLJobRec(t, jidFail, specBound, failedStatus, 1, 0)},
		}}},
		{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: fAK, Value: encodeDMLJobRec(t, jidFail, specUnbound, failedStatus, 2, 0)},
		}}},
	}}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fG1Bad.Violations(), "JB-3", "invalid state transition FAILED -> FAILED") {
		t.Fatalf("FAILED -> FAILED changed StopSeq violations = %+v, want JB-3 invalid state transition", fG1Bad.Violations())
	}

	// Coalesced unpaused StopSeq jump (0 -> 2) and shard with no reservation.
	jidCross := dmlTestJobID(0x32)
	jidOther := dmlTestJobID(0x33)
	specCross := makeCrossDMLSpec(tbl.ID)
	metaJobKey := keyspace.JobKey(jidCross)
	metaPayloadKey := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(keyspace.NoTenant(), jidCross) })
	kA1, vA1, pkA1 := encodeRowKV(t, tbl, []types.Value{types.StringValue(tA), types.Int64Value(1), types.Int64Value(10), types.BytesValue("a")})
	_, vA1New, _ := encodeRowKV(t, tbl, []types.Value{types.StringValue(tA), types.Int64Value(1), types.Int64Value(11), types.BytesValue("a")})
	tblRes0 := makeReservedTable(tbl, jidCross, false, 0)
	tblRes2 := makeReservedTable(tbl, jidCross, false, 2)
	metaFrames := []RawFrame{
		{ShardID: shardmap.MetaID, LSN: 1, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
			makeDescPut(t, tblRes0),
			logentry.TablePut{Key: metaJobKey, Value: encodeDMLJobRec(t, jidCross, specCross, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: metaPayloadKey, Value: mustEncodePayload(t, "UPDATE td SET n = n + 1")},
		}}},
	}

	fJump := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, Findings: fJump, RawFrames: append(append([]RawFrame(nil), metaFrames...),
		RawFrame{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tblRes0), encodeNamePut(t, "td", tbl.ID)}}},
		RawFrame{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: kA1, Value: vA1}}}},
		RawFrame{ShardID: sid, LSN: 3, IsSync: true, Entry: logentry.Entry{LSN: 3, CatalogVersion: 2, Mutations: []logentry.Mutation{makeDescPut(t, tblRes2)}}},
		RawFrame{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 2, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			encodeJobProgressPut(t, tt, bucket, jidCross, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
		}}},
	)}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fJump.Violations(), "JB-3", "without matching active reservation") {
		t.Fatalf("coalesced StopSeq jump violations = %+v, want JB-3 without matching active reservation", fJump.Violations())
	}

	fNoRes := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, Findings: fNoRes, RawFrames: append(append([]RawFrame(nil), metaFrames...),
		RawFrame{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tbl), encodeNamePut(t, "td", tbl.ID)}}},
		RawFrame{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: kA1, Value: vA1}}}},
		RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			encodeJobProgressPut(t, tt, bucket, jidCross, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
		}}},
	)}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fNoRes.Violations(), "JB-3", "without matching active reservation") {
		t.Fatalf("no-reservation shard violations = %+v, want JB-3 without matching active reservation", fNoRes.Violations())
	}

	// Cross-tenant allowlist rejects foreign tenant/job 0x2b(0x02) and second 0x27;
	// CursorAfterTenant rejects leaked prior 0x2b(0x02).
	curA := mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(ktA, jidCross) })
	curB := mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(ktB, jidCross) })
	curOtherJob := mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(ktA, jidOther) })
	otherBucket := (bucket + 1) % keyspace.BucketCount
	baseCross := append(append([]RawFrame(nil), metaFrames...),
		RawFrame{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tblRes0), encodeNamePut(t, "td", tbl.ID)}}},
		RawFrame{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: kA1, Value: vA1}}}},
	)

	fForeignCur := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, Findings: fForeignCur, RawFrames: append(append([]RawFrame(nil), baseCross...),
		RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			logentry.TablePut{Key: curB, Value: mustEncodeCursor(t, 0, 1, pkA1)},
			logentry.TablePut{Key: curOtherJob, Value: mustEncodeCursor(t, 0, 1, pkA1)},
			encodeJobProgressPut(t, tt, bucket, jidCross, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
		}}},
	)}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fForeignCur.Violations(), "JB-2", "wrote unexpected key") {
		t.Fatalf("foreign 0x2b(0x02) violations = %+v, want JB-2 wrote unexpected key", fForeignCur.Violations())
	}

	fSecondProg := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, Findings: fSecondProg, RawFrames: append(append([]RawFrame(nil), baseCross...),
		RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			encodeJobProgressPut(t, tt, bucket, jidCross, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
			encodeJobProgressPut(t, tt, otherBucket, jidCross, 0, 1, jobfmt.CursorBucketDone{ThroughBucket: otherBucket}),
		}}},
	)}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fSecondProg.Violations(), "JB-2", "wrote unexpected key") {
		t.Fatalf("second 0x27 put (other bucket) violations = %+v, want JB-2 wrote unexpected key", fSecondProg.Violations())
	}

	fDupProg := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, Findings: fDupProg, RawFrames: append(append([]RawFrame(nil), baseCross...),
		RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			encodeJobProgressPut(t, tt, bucket, jidCross, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
			encodeJobProgressPut(t, tt, bucket, jidCross, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
		}}},
	)}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fDupProg.Violations(), "JB-2", "wrote unexpected key") {
		t.Fatalf("duplicate 0x27 put violations = %+v, want JB-2 wrote unexpected key", fDupProg.Violations())
	}

	fLeakedCur := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, Findings: fLeakedCur, RawFrames: append(append([]RawFrame(nil), baseCross...),
		RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: curA, Value: mustEncodeCursor(t, 0, 0, []byte{0})},
			encodeJobProgressPut(t, tt, bucket, jidCross, 0, 0, jobfmt.CursorAfterRow{TenantID: opt.Some(tA), PrimaryKey: nil}),
		}}},
		RawFrame{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			encodeJobProgressPut(t, tt, bucket, jidCross, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
		}}},
	)}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fLeakedCur.Violations(), "JB-3", "without deleting prior job_data cursor") {
		t.Fatalf("leaked 0x2b(0x02) on CursorAfterTenant violations = %+v, want JB-3 without deleting prior job_data cursor", fLeakedCur.Violations())
	}

	fOwnCurPutAtTenant := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, Findings: fOwnCurPutAtTenant, RawFrames: append(append([]RawFrame(nil), baseCross...),
		RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			logentry.TablePut{Key: curA, Value: mustEncodeCursor(t, 0, 1, pkA1)},
			encodeJobProgressPut(t, tt, bucket, jidCross, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
		}}},
	)}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fOwnCurPutAtTenant.Violations(), "JB-2", "wrote unexpected key") {
		t.Fatalf("CursorAfterTenant own 0x2b(0x02) put violations = %+v, want JB-2 wrote unexpected key", fOwnCurPutAtTenant.Violations())
	}

	for _, foreignKey := range [][]byte{curB, curOtherJob} {
		fForeignDel := checkcore.NewFindings(nil, nil)
		if err := Check(Input{ShardMap: sm, Findings: fForeignDel, RawFrames: append(append([]RawFrame(nil), baseCross...),
			RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: kA1, Value: vA1New},
				logentry.TableDelete{Key: foreignKey},
				encodeJobProgressPut(t, tt, bucket, jidCross, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
			}}},
		)}); err != nil {
			t.Fatal(err)
		}
		if !hasInvariant(fForeignDel.Violations(), "JB-2", "deleted unexpected key") {
			t.Fatalf("foreign 0x2b(0x02) %x delete violations = %+v, want JB-2 deleted unexpected key", foreignKey, fForeignDel.Violations())
		}
	}

	fOtherRes := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, Findings: fOtherRes, RawFrames: append(append([]RawFrame(nil), metaFrames...),
		RawFrame{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, makeReservedTable(tbl, jidOther, false, 0)), encodeNamePut(t, "td", tbl.ID)}}},
		RawFrame{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: kA1, Value: vA1}}}},
		RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			encodeJobProgressPut(t, tt, bucket, jidCross, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
		}}},
	)}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fOtherRes.Violations(), "JB-3", "without matching active reservation") {
		t.Fatalf("other job reservation violations = %+v, want JB-3 without matching active reservation", fOtherRes.Violations())
	}
}

func TestDMLCheckCrossTenantAllGuards(t *testing.T) {
	tt := ids.TenantTypeID(sqlmodel.TenantType)
	bucket, tns := sameBucketTenants(t, tt, 3)
	// Ensure bucket > 0 for invalid CursorBucketDone (through < bucket) test.
	if bucket == 0 {
		for i := range 20000 {
			cand := formatTenantID(i)
			if b := keyspace.ForTenant(tt, cand).Bucket(); b > 0 {
				bucket = b
				break
			}
		}
		var found []string
		for i := range 20000 {
			cand := formatTenantID(i)
			if keyspace.ForTenant(tt, cand).Bucket() == bucket {
				found = append(found, cand)
				if len(found) == 3 {
					tns = found
					break
				}
			}
		}
	}
	tbl := makeDMLTenantTable(170, tt)
	slicesSortTenantsByKey := func(list []string) {
		for i := range len(list) {
			for j := i + 1; j < len(list); j++ {
				if bytes.Compare(mustRowSpanStart(t, tbl.ID, tt, list[i]), mustRowSpanStart(t, tbl.ID, tt, list[j])) > 0 {
					list[i], list[j] = list[j], list[i]
				}
			}
		}
	}
	slicesSortTenantsByKey(tns)
	tA, tB, tC := tns[0], tns[1], tns[2]
	// Find a tenant in an earlier bucket than bucket.
	var prevBucketTn string
	for i := range 20000 {
		cand := formatTenantID(i)
		if keyspace.ForTenant(tt, cand).Bucket() < bucket {
			prevBucketTn = cand
			break
		}
	}
	ktA := keyspace.ForTenant(tt, tA)
	ktB := keyspace.ForTenant(tt, tB)
	sid := ids.ShardID("shard_1")
	jid := dmlTestJobID(0x41)
	spec := makeCrossDMLSpec(tbl.ID)
	nextBucket := min(bucket+1, keyspace.BucketCount-1)
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: bucket, End: nextBucket + 1, ShardID: sid}}}
	tblRes := makeReservedTable(tbl, jid, false, 0)
	metaJobKey := keyspace.JobKey(jid)
	metaPayloadKey := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(keyspace.NoTenant(), jid) })
	curA := mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(ktA, jid) })
	curB := mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(ktB, jid) })
	fenceA := mustKey(t, func() ([]byte, error) { return keyspace.TenantFenceKey(ktA) })
	fenceVal := keyspace.EncodeTenantFence(keyspace.TenantFence{TokenDigest: sha256.Sum256([]byte("f"))})

	kA1, vA1, pkA1 := encodeRowKV(t, tbl, []types.Value{types.StringValue(tA), types.Int64Value(1), types.Int64Value(1), types.BytesValue("a")})
	_, vA1New, _ := encodeRowKV(t, tbl, []types.Value{types.StringValue(tA), types.Int64Value(1), types.Int64Value(2), types.BytesValue("a")})
	kA2, vA2, pkA2 := encodeRowKV(t, tbl, []types.Value{types.StringValue(tA), types.Int64Value(2), types.Int64Value(1), types.BytesValue("a")})
	kB1, vB1, pkB1 := encodeRowKV(t, tbl, []types.Value{types.StringValue(tB), types.Int64Value(1), types.Int64Value(1), types.BytesValue("b")})
	_, vB1New, _ := encodeRowKV(t, tbl, []types.Value{types.StringValue(tB), types.Int64Value(1), types.Int64Value(2), types.BytesValue("b")})
	kC1, vC1, _ := encodeRowKV(t, tbl, []types.Value{types.StringValue(tC), types.Int64Value(1), types.Int64Value(1), types.BytesValue("c")})
	_, vC1New, _ := encodeRowKV(t, tbl, []types.Value{types.StringValue(tC), types.Int64Value(1), types.Int64Value(2), types.BytesValue("c")})

	meta := func(withPayload, succeeded bool) []RawFrame {
		muts := []logentry.Mutation{
			makeDescPut(t, tblRes),
			logentry.TablePut{Key: metaJobKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusRunning{}, 0, 0)},
		}
		if withPayload {
			muts = append(muts, logentry.TablePut{Key: metaPayloadKey, Value: mustEncodePayload(t, "UPDATE td SET n = n + 1")})
		}
		out := []RawFrame{{ShardID: shardmap.MetaID, LSN: 1, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: muts}}}
		if succeeded {
			out = append(out, RawFrame{ShardID: shardmap.MetaID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 2, Mutations: []logentry.Mutation{
				makeDescPut(t, tbl),
				logentry.TablePut{Key: metaJobKey, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusSucceeded{FinishedAt: 500}, 0, 2)},
			}}})
		}
		return out
	}
	baseShard := func(rows ...logentry.Mutation) []RawFrame {
		return []RawFrame{
			{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, tblRes), encodeNamePut(t, "td", tbl.ID)}}},
			{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: rows}},
		}
	}
	runCheck := func(t *testing.T, frames []RawFrame, wantInv, wantSub string) {
		t.Helper()
		f := checkcore.NewFindings(nil, nil)
		if err := Check(Input{ShardMap: sm, RawFrames: frames, Findings: f}); err != nil {
			t.Fatal(err)
		}
		if !hasInvariant(f.Violations(), wantInv, wantSub) {
			t.Fatalf("violations = %+v, want %s containing %q", f.Violations(), wantInv, wantSub)
		}
	}

	t.Run("precedes_bucket_span_start", func(t *testing.T) {
		frames := append(meta(true, false), baseShard()...)
		frames = append(frames, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			encodeJobProgressPut(t, tt, bucket, jid, 0, 0, jobfmt.CursorAfterTenant{TenantID: prevBucketTn}),
		}}})
		runCheck(t, frames, "JB-2", "precedes bucket")
	})

	t.Run("skipped_before_first_tenant", func(t *testing.T) {
		frames := append(meta(true, false), baseShard(logentry.TablePut{Key: kA1, Value: vA1}, logentry.TablePut{Key: kB1, Value: vB1})...)
		frames = append(frames, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kB1, Value: vB1New},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterTenant{TenantID: tB}),
		}}})
		runCheck(t, frames, "JB-2", "skipped source rows before tenant")
	})

	t.Run("after_tenant_non_advancing", func(t *testing.T) {
		frames := append(meta(true, false), baseShard(logentry.TablePut{Key: kA1, Value: vA1}, logentry.TablePut{Key: kB1, Value: vB1})...)
		frames = append(frames,
			RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: kB1, Value: vB1New},
				encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterTenant{TenantID: tB}),
			}}},
			RawFrame{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: kA1, Value: vA1New},
				encodeJobProgressPut(t, tt, bucket, jid, 0, 2, jobfmt.CursorAfterTenant{TenantID: tA}),
			}}},
		)
		runCheck(t, frames, "JB-2", "did not advance tenant cursor strictly")
	})

	t.Run("after_row_non_advancing_and_gap", func(t *testing.T) {
		framesBack := append(meta(true, false), baseShard(logentry.TablePut{Key: kB1, Value: vB1}, logentry.TablePut{Key: kA1, Value: vA1})...)
		framesBack = append(framesBack,
			RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: kB1, Value: vB1New},
				logentry.TablePut{Key: curB, Value: mustEncodeCursor(t, 0, 1, pkB1)},
				encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterRow{TenantID: opt.Some(tB), PrimaryKey: nil}),
			}}},
			RawFrame{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: kA1, Value: vA1New},
				encodeJobProgressPut(t, tt, bucket, jid, 0, 2, jobfmt.CursorAfterTenant{TenantID: tA}),
			}}},
		)
		runCheck(t, framesBack, "JB-2", "did not advance tenant cursor strictly")

		framesGap := append(meta(true, false), baseShard(logentry.TablePut{Key: kA1, Value: vA1}, logentry.TablePut{Key: kB1, Value: vB1}, logentry.TablePut{Key: kC1, Value: vC1})...)
		framesGap = append(framesGap,
			RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: kA1, Value: vA1New},
				logentry.TablePut{Key: curA, Value: mustEncodeCursor(t, 0, 1, pkA1)},
				encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterRow{TenantID: opt.Some(tA), PrimaryKey: nil}),
			}}},
			RawFrame{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: kC1, Value: vC1New},
				encodeJobProgressPut(t, tt, bucket, jid, 0, 2, jobfmt.CursorAfterTenant{TenantID: tC}),
			}}},
		)
		runCheck(t, framesGap, "JB-2", "skipped source rows between tenant")
	})

	t.Run("tenant_after_bucket_done_and_bucket_done_errors", func(t *testing.T) {
		framesAfter := append(meta(true, false), baseShard()...)
		framesAfter = append(framesAfter,
			RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
				encodeJobProgressPut(t, tt, bucket, jid, 0, 0, jobfmt.CursorBucketDone{ThroughBucket: bucket}),
			}}},
			RawFrame{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
				encodeJobProgressPut(t, tt, bucket, jid, 0, 0, jobfmt.CursorAfterTenant{TenantID: tA}),
			}}},
		)
		runCheck(t, framesAfter, "JB-2", "after CursorBucketDone")

		framesInvalidDone := append(meta(true, false), baseShard()...)
		framesInvalidDone = append(framesInvalidDone, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			encodeJobProgressPut(t, tt, bucket, jid, 0, 0, jobfmt.CursorBucketDone{ThroughBucket: bucket - 1}),
		}}})
		runCheck(t, framesInvalidDone, "JB-1", "invalid CursorBucketDone")

		framesNoAdvDone := append(meta(true, false), baseShard()...)
		framesNoAdvDone = append(framesNoAdvDone,
			RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
				encodeJobProgressPut(t, tt, bucket, jid, 0, 0, jobfmt.CursorBucketDone{ThroughBucket: bucket}),
			}}},
			RawFrame{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
				encodeJobProgressPut(t, tt, bucket, jid, 0, 0, jobfmt.CursorBucketDone{ThroughBucket: bucket}),
			}}},
		)
		runCheck(t, framesNoAdvDone, "JB-2", "did not advance CursorBucketDone")

		framesAbandonDone := append(meta(true, false), baseShard(logentry.TablePut{Key: kA1, Value: vA1}, logentry.TablePut{Key: kA2, Value: vA2})...)
		framesAbandonDone = append(framesAbandonDone,
			RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: kA1, Value: vA1New},
				logentry.TablePut{Key: curA, Value: mustEncodeCursor(t, 0, 1, pkA1)},
				encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterRow{TenantID: opt.Some(tA), PrimaryKey: nil}),
			}}},
			RawFrame{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
				encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorBucketDone{ThroughBucket: bucket}),
			}}},
		)
		runCheck(t, framesAbandonDone, "JB-2", "at CursorBucketDone")

		framesRowsAtDone := append(meta(true, false), baseShard(logentry.TablePut{Key: kA1, Value: vA1})...)
		framesRowsAtDone = append(framesRowsAtDone, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			encodeJobProgressPut(t, tt, bucket, jid, 0, 0, jobfmt.CursorBucketDone{ThroughBucket: bucket}),
		}}})
		runCheck(t, framesRowsAtDone, "JB-2", "while source rows exist")
	})

	t.Run("fences_missing_payload_replay_and_cursor_errors", func(t *testing.T) {
		framesFenceAT := append(meta(true, false), baseShard(logentry.TablePut{Key: kA1, Value: vA1}, logentry.TablePut{Key: fenceA, Value: fenceVal})...)
		framesFenceAT = append(framesFenceAT, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
		}}})
		runCheck(t, framesFenceAT, "JB-4", "TN-4")

		framesNoPayAT := append(meta(false, false), baseShard(logentry.TablePut{Key: kA1, Value: vA1})...)
		framesNoPayAT = append(framesNoPayAT, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			encodeJobProgressPut(t, tt, bucket, jid, 0, 0, jobfmt.CursorAfterTenant{TenantID: tA}),
		}}})
		runCheck(t, framesNoPayAT, "JB-2", "missing Meta 0x2b(0x01) payload")

		framesReplayAT := append(meta(true, false), baseShard(logentry.TablePut{Key: kA1, Value: vA1})...)
		framesReplayAT = append(framesReplayAT, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			encodeJobProgressPut(t, tt, bucket, jid, 0, 0, jobfmt.CursorAfterTenant{TenantID: tA}),
		}}})
		runCheck(t, framesReplayAT, "JB-2", "omitted PUT")

		framesNoTenantAR := append(meta(true, false), baseShard()...)
		framesNoTenantAR = append(framesNoTenantAR, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			encodeJobProgressPut(t, tt, bucket, jid, 0, 0, jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: []byte{1}}),
		}}})
		runCheck(t, framesNoTenantAR, "JB-2", "without tenant_id")

		framesBleedAR := append(meta(true, false), baseShard(logentry.TablePut{Key: kA1, Value: vA1}, logentry.TablePut{Key: kB1, Value: vB1})...)
		framesBleedAR = append(framesBleedAR, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			logentry.TablePut{Key: kB1, Value: vB1New},
			logentry.TablePut{Key: curA, Value: mustEncodeCursor(t, 0, 1, pkA1)},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterRow{TenantID: opt.Some(tA), PrimaryKey: nil}),
		}}})
		runCheck(t, framesBleedAR, "JB-4", "TN-1")

		framesFenceAR := append(meta(true, false), baseShard(logentry.TablePut{Key: kA1, Value: vA1}, logentry.TablePut{Key: fenceA, Value: fenceVal})...)
		framesFenceAR = append(framesFenceAR, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			logentry.TablePut{Key: curA, Value: mustEncodeCursor(t, 0, 1, pkA1)},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterRow{TenantID: opt.Some(tA), PrimaryKey: nil}),
		}}})
		runCheck(t, framesFenceAR, "JB-4", "TN-4")

		framesNoCurAR := append(meta(true, false), baseShard()...)
		framesNoCurAR = append(framesNoCurAR, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			encodeJobProgressPut(t, tt, bucket, jid, 0, 0, jobfmt.CursorAfterRow{TenantID: opt.Some(tA), PrimaryKey: nil}),
		}}})
		runCheck(t, framesNoCurAR, "JB-2", "without 0x2b(0x02) put")

		framesStallAR := append(meta(true, false), baseShard(logentry.TablePut{Key: kA1, Value: vA1}, logentry.TablePut{Key: kA2, Value: vA2})...)
		framesStallAR = append(framesStallAR,
			RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: kA1, Value: vA1New},
				logentry.TablePut{Key: curA, Value: mustEncodeCursor(t, 0, 1, pkA2)},
				encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterRow{TenantID: opt.Some(tA), PrimaryKey: nil}),
			}}},
			RawFrame{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: curA, Value: mustEncodeCursor(t, 0, 1, pkA1)},
				encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterRow{TenantID: opt.Some(tA), PrimaryKey: nil}),
			}}},
		)
		runCheck(t, framesStallAR, "JB-2", "did not advance cursor strictly")

		framesNoPayAR := append(meta(false, false), baseShard(logentry.TablePut{Key: kA1, Value: vA1})...)
		framesNoPayAR = append(framesNoPayAR, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: curA, Value: mustEncodeCursor(t, 0, 1, pkA1)},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterRow{TenantID: opt.Some(tA), PrimaryKey: nil}),
		}}})
		runCheck(t, framesNoPayAR, "JB-2", "missing Meta 0x2b(0x01) payload")

		framesReplayAR := append(meta(true, false), baseShard(logentry.TablePut{Key: kA1, Value: vA1})...)
		framesReplayAR = append(framesReplayAR, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: curA, Value: mustEncodeCursor(t, 0, 1, pkA1)},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterRow{TenantID: opt.Some(tA), PrimaryKey: nil}),
		}}})
		runCheck(t, framesReplayAR, "JB-2", "omitted PUT")

		framesNotStarted := append(meta(true, false), baseShard()...)
		framesNotStarted = append(framesNotStarted, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			encodeJobProgressPut(t, tt, bucket, jid, 0, 0, jobfmt.CursorNotStarted{}),
		}}})
		runCheck(t, framesNotStarted, "JB-2", "committed CursorNotStarted")
	})

	t.Run("incomplete_bucket_and_overlapping_intervals", func(t *testing.T) {
		framesIncomp := append(meta(true, true), baseShard()...)
		framesIncomp = append(framesIncomp, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			encodeJobProgressPut(t, tt, bucket, jid, 0, 0, jobfmt.CursorBucketDone{ThroughBucket: bucket}),
		}}})
		if nextBucket > bucket {
			runCheck(t, framesIncomp, "JB-1", "completed virtual bucket")
		}

		framesOverlap := append(meta(true, true), baseShard(logentry.TablePut{Key: kA1, Value: vA1})...)
		framesOverlap = append(framesOverlap,
			RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: kA1, Value: vA1New},
				encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
			}}},
			RawFrame{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
				encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorAfterTenant{TenantID: tA}),
			}}},
			RawFrame{ShardID: sid, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{
				encodeJobProgressPut(t, tt, bucket, jid, 0, 1, jobfmt.CursorBucketDone{ThroughBucket: bucket}),
			}}},
		)
		runCheck(t, framesOverlap, "JB-1", "overlapping intervals")
	})

	t.Run("assert_no_data_or_stream_mutations_on_empty_bucket", func(t *testing.T) {
		stream := &catalog.Stream{ID: 171, OnFull: catalog.OnFullReject, Schema: catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{MaxColumnID: 1, Columns: []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}}}}}
		stRaw, err := catalog.EncodeDescriptor(stream)
		if err != nil {
			t.Fatal(err)
		}
		frames := append(meta(true, false), baseShard()...)
		frames[1].Entry.Mutations = append(frames[1].Entry.Mutations, logentry.TablePut{Key: catalog.DescriptorKey(stream.ID), Value: stRaw})
		frames = append(frames, RawFrame{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: kA1, Value: vA1New},
			logentry.TableDelete{Key: kB1},
			logentry.StreamAppend{Stream: logentry.StreamID(stream.ID), Events: [][]byte{{}}},
			encodeJobProgressPut(t, tt, bucket, jid, 0, 0, jobfmt.CursorBucketDone{ThroughBucket: bucket}),
		}}})
		f := checkcore.NewFindings(nil, nil)
		if err := Check(Input{ShardMap: sm, RawFrames: frames, Findings: f}); err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"unexpectedly wrote key", "unexpectedly deleted key", "unexpectedly appended to stream"} {
			if !hasInvariant(f.Violations(), "JB-2", want) {
				t.Errorf("missing %q in %+v", want, f.Violations())
			}
		}
	})
}

func TestDMLCheckSingleLifecycleStreamAndGlobalGuards(t *testing.T) {
	noTn := keyspace.NoTenant()
	tt := ids.TenantTypeID(sqlmodel.TenantType)
	tn := keyspace.ForTenant(tt, "t1")
	smGlobal := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: shardmap.GlobalID}}}
	sid := ids.ShardID("shard_1")
	smT := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: sid}}}

	src := makeDMLGlobalTable(180)
	dst := makeDMLGlobalTable(181)
	k1, v1, pk1 := encodeRowKV(t, src, []types.Value{types.Int64Value(1), types.Int64Value(10), types.Null(), types.BytesValue("a")})
	k2, v2, _ := encodeRowKV(t, src, []types.Value{types.Int64Value(2), types.Int64Value(20), types.Null(), types.BytesValue("b")})
	_, v1New, _ := encodeRowKV(t, src, []types.Value{types.Int64Value(1), types.Int64Value(11), types.Null(), types.BytesValue("a")})
	_, v2New, _ := encodeRowKV(t, src, []types.Value{types.Int64Value(2), types.Int64Value(21), types.Null(), types.BytesValue("b")})
	specG := jobfmt.DMLJobSpec{Scope: jobfmt.DMLGlobal{LeaseEpoch: 1}, Statement: jobfmt.DMLUpdate{}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: src.ID, FrozenNow: 100}
	specIns := jobfmt.DMLJobSpec{Scope: jobfmt.DMLGlobal{LeaseEpoch: 1}, Statement: jobfmt.DMLInsertSelect{Source: src.ID, SourceNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), HasConflictUpdate: false}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: dst.ID, FrozenNow: 100}

	// Meta invalid transition (SUCCEEDED -> RUNNING).
	jidMeta := dmlTestJobID(0x42)
	fMeta := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: smGlobal, Findings: fMeta, RawFrames: []RawFrame{
		{ShardID: shardmap.MetaID, LSN: 1, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: keyspace.JobKey(jidMeta), Value: encodeDMLJobRec(t, jidMeta, specG, jobfmt.StatusSucceeded{FinishedAt: 10}, 0, 1)},
		}}},
		{ShardID: shardmap.MetaID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 2, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: keyspace.JobKey(jidMeta), Value: encodeDMLJobRec(t, jidMeta, specG, jobfmt.StatusRunning{}, 1, 1)},
		}}},
	}}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fMeta.Violations(), "JB-3", "invalid state transition SUCCEEDED -> RUNNING") {
		t.Fatalf("meta invalid transition violations = %+v", fMeta.Violations())
	}

	// Data-shard terminal job put invalid transition (PAUSED -> SUCCEEDED), missing payload, unexpected delete, DeleteRange, terminal ack, missing descriptor, undecodable row, extra row PUT/DELETE, aux mismatch, and checkCompleteness gap.
	jidS := dmlTestJobID(0x43)
	sAK := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, jidS) })
	sPK := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, jidS) })
	sCK := mustKey(t, func() ([]byte, error) { return keyspace.JobRowCursorKey(noTn, jidS) })
	baseG := []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, src), encodeNamePut(t, "s", src.ID), makeDescPut(t, dst), encodeNamePut(t, "d", dst.ID)}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: k1, Value: v1}, logentry.TablePut{Key: k2, Value: v2}}}},
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: sAK, Value: encodeDMLJobRec(t, jidS, specG, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: sPK, Value: mustEncodePayload(t, "UPDATE s SET n = n + 1")},
		}}},
	}

	// Invalid transition on JobKey (PAUSED -> SUCCEEDED).
	fTermTrans := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: smGlobal, Findings: fTermTrans, RawFrames: append(append([]RawFrame(nil), baseG...),
		RawFrame{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: sAK, Value: encodeDMLJobRec(t, jidS, specG, jobfmt.StatusPaused{}, 1, 0)},
		}}},
		RawFrame{ShardID: shardmap.GlobalID, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: keyspace.JobKey(jidS), Value: encodeDMLJobRec(t, jidS, specG, jobfmt.StatusSucceeded{FinishedAt: 20}, 1, 0)},
			logentry.TableDelete{Key: sAK},
			logentry.TableDelete{Key: sPK},
		}}},
	)}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fTermTrans.Violations(), "JB-3", "invalid state transition PAUSED -> SUCCEEDED") {
		t.Fatalf("terminal transition violations = %+v", fTermTrans.Violations())
	}

	// Unexpected delete & DeleteRange in non-terminal chunk + extra row PUT & DELETE + undecodable row.
	fMut := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: smGlobal, Findings: fMut, RawFrames: append(append([]RawFrame(nil), baseG...),
		RawFrame{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k1, Value: []byte{0xff, 0x01}},
			logentry.TablePut{Key: k2, Value: v2New},
			logentry.TableDelete{Key: k2},
			logentry.TableDelete{Key: sPK},
			logentry.TableDeleteRange{Lower: []byte{0x99}, Upper: []byte{0x9a}},
			logentry.TablePut{Key: sCK, Value: mustEncodeCursor(t, 0, 1, pk1)},
		}}},
	)}); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"deleted unexpected key", "unexpectedly executed DeleteRange", "undecodable table_row", "wrote unexpected table_row", "deleted unexpected table_row"} {
		if !hasInvariant(fMut.Violations(), "JB-2", want) {
			t.Errorf("missing %q in %+v", want, fMut.Violations())
		}
	}

	// Missing pre-commit payload.
	fNoPay := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: smGlobal, Findings: fNoPay, RawFrames: []RawFrame{
		baseG[0], baseG[1],
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: sAK, Value: encodeDMLJobRec(t, jidS, specG, jobfmt.StatusRunning{}, 0, 0)},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: sCK, Value: mustEncodeCursor(t, 0, 0, pk1)},
		}}},
	}}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fNoPay.Violations(), "JB-2", "no pre-commit 0x2b(0x01) payload") {
		t.Fatalf("missing payload violations = %+v", fNoPay.Violations())
	}

	// DROP TABLE on source table of INSERT ... SELECT fires terminal DROP TABLE barrier.
	fDropSrc := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: smGlobal, Findings: fDropSrc, RawFrames: []RawFrame{
		baseG[0], baseG[1],
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: sAK, Value: encodeDMLJobRec(t, jidS, specIns, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: sPK, Value: mustEncodePayload(t, "INSERT INTO d (id, n, ts, big) SELECT id, n, ts, big FROM s")},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 4, IsSync: true, Entry: logentry.Entry{LSN: 4, CatalogVersion: 2, Mutations: []logentry.Mutation{
			logentry.TableDelete{Key: catalog.DescriptorKey(src.ID)},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 5, Entry: logentry.Entry{LSN: 5, CatalogVersion: 2, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: sCK, Value: mustEncodeCursor(t, 0, 0, pk1)},
		}}},
	}}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fDropSrc.Violations(), "JB-3", "DROP TABLE") {
		t.Fatalf("drop source table barrier violations = %+v", fDropSrc.Violations())
	}

	// Terminal StopBarrierAck rejects later chunk even with no 0x2a transition.
	fAck := checkcore.NewFindings(nil, nil)
	if err := Check(Input{
		ShardMap: smGlobal,
		Findings: fAck,
		StopAcks: []StopBarrierAck{{ShardID: shardmap.GlobalID, JobID: jidS, StopSeq: 0, LocalBarrierLSN: 3, Terminal: true}},
		RawFrames: append(append([]RawFrame(nil), baseG...),
			RawFrame{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: k1, Value: v1New},
				logentry.TablePut{Key: sCK, Value: mustEncodeCursor(t, 0, 1, pk1)},
			}}},
		),
	}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fAck.Violations(), "JB-3", "terminal job") {
		t.Fatalf("terminal ack violations = %+v", fAck.Violations())
	}

	// Missing descriptor on chunk replay.
	fNoDesc := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: smGlobal, Findings: fNoDesc, RawFrames: []RawFrame{
		baseG[2],
		{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: sCK, Value: mustEncodeCursor(t, 0, 0, pk1)},
		}}},
	}}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fNoDesc.Violations(), "JB-2", "references missing descriptor") {
		t.Fatalf("missing descriptor violations = %+v", fNoDesc.Violations())
	}

	// SUCCEEDED interval gap wired through checkCompleteness -> checkIntervalCover.
	fGap := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: smGlobal, Findings: fGap, RawFrames: []RawFrame{
		baseG[0], baseG[1],
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: sAK, Value: encodeDMLJobRec(t, jidS, specG, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: sPK, Value: mustEncodePayload(t, "UPDATE s SET n = n + 1")},
			logentry.TablePut{Key: sCK, Value: mustEncodeCursor(t, 0, 0, pk1)},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: k2, Value: v2New},
			logentry.TableDelete{Key: sAK},
			logentry.TableDelete{Key: sPK},
			logentry.TableDelete{Key: sCK},
			logentry.TablePut{Key: keyspace.JobKey(jidS), Value: encodeDMLJobRec(t, jidS, specG, jobfmt.StatusSucceeded{FinishedAt: 30}, 0, 1)},
		}}},
	}}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fGap.Violations(), "JB-1", "uncovered gap") {
		t.Fatalf("checkCompleteness gap violations = %+v, want JB-1 uncovered gap", fGap.Violations())
	}

	// Stream event decode failures and wrong tenant.
	stream := &catalog.Stream{ID: 182, OnFull: catalog.OnFullReject, Schema: catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{MaxColumnID: 1, Columns: []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}}}}}
	stRaw, err := catalog.EncodeDescriptor(stream)
	if err != nil {
		t.Fatal(err)
	}
	stName, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindStream, ID: stream.ID})
	if err != nil {
		t.Fatal(err)
	}
	td := makeDMLTenantTable(183, tt)
	td.MaxDeleteHookID = 1
	td.OnDeleteEmits = []catalog.OnDeleteEmit{{ID: 1, Name: "hk", Stage: catalog.StagePublic, Target: catalog.StreamTarget{ID: stream.ID}, TargetColumnIDs: []catalog.ColumnID{1}, Values: []catalog.Expression{{SQL: "id"}}, ReferencedColumnIDs: []catalog.ColumnID{2}}}
	tK, tV, _ := encodeRowKV(t, td, []types.Value{types.StringValue("t1"), types.Int64Value(1), types.Int64Value(1), types.BytesValue("a")})
	specTD := jobfmt.DMLJobSpec{Scope: jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false}, Statement: jobfmt.DMLDelete{}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: td.ID, FrozenNow: 100}
	tAK := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn, jidS) })
	tPK := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn, jidS) })
	tTK := mustKey(t, func() ([]byte, error) { return keyspace.TenantJobKey(tn, jidS) })
	wrongTnEv, err := logentry.EncodeStreamEvent(logentry.StreamEvent{HasTenant: true, TenantTypeID: tt, Tenant: "other", Payload: logentry.NewEventBytes([]byte{0xff, 0x01})})
	if err != nil {
		t.Fatal(err)
	}
	fEv := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: smT, Findings: fEv, RawFrames: []RawFrame{
		{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
			makeDescPut(t, td), encodeNamePut(t, "td", td.ID),
			logentry.TablePut{Key: catalog.DescriptorKey(stream.ID), Value: stRaw},
			logentry.TablePut{Key: keyspace.NameKey(catalog.PublicID, "ev"), Value: stName},
		}}},
		{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: tK, Value: tV}}}},
		{ShardID: sid, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: tAK, Value: encodeDMLJobRec(t, jidS, specTD, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: tPK, Value: mustEncodePayload(t, "DELETE FROM td WHERE id = 1")},
		}}},
		{ShardID: sid, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TableDelete{Key: tK},
			logentry.StreamAppend{Stream: logentry.StreamID(stream.ID), Events: [][]byte{{0xff, 0x00}, wrongTnEv}},
			logentry.TableDelete{Key: tAK},
			logentry.TableDelete{Key: tPK},
			logentry.TablePut{Key: tTK, Value: encodeDMLJobRec(t, jidS, specTD, jobfmt.StatusSucceeded{FinishedAt: 20}, 0, 1)},
		}}},
	}}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ inv, sub string }{
		{"JB-2", "undecodable stream event"},
		{"JB-4", "wrong tenant"},
		{"JB-2", "failed to decode"},
	} {
		if !hasInvariant(fEv.Violations(), tc.inv, tc.sub) {
			t.Errorf("missing %s %q in %+v", tc.inv, tc.sub, fEv.Violations())
		}
	}

	// Global SHARED row TableDelete and TableDeleteRange history respected at RefLSN.
	sh := &catalog.Table{
		ID: 184, Shared: true, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}, {ID: 2, Name: "flag", Type: types.Of(types.Int64)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	shK, shV, _ := encodeRowKV(t, sh, []types.Value{types.Int64Value(1), types.Int64Value(1)})
	shSpan, err := tablekey.TableRowSpan(sh.ID, noTn.Scope())
	if err != nil {
		t.Fatal(err)
	}
	tdNoHook := makeDMLTenantTable(185, tt)
	tnK, tnV, _ := encodeRowKV(t, tdNoHook, []types.Value{types.StringValue("t1"), types.Int64Value(1), types.Int64Value(10), types.BytesValue("a")})
	_, tnVNew, _ := encodeRowKV(t, tdNoHook, []types.Value{types.StringValue("t1"), types.Int64Value(1), types.Int64Value(11), types.BytesValue("a")})
	jidSh := dmlTestJobID(0x44)
	specSh := jobfmt.DMLJobSpec{Scope: jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tt, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false}, Statement: jobfmt.DMLUpdate{}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: tdNoHook.ID, FrozenNow: 100}
	shAK := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn, jidSh) })
	shPK := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(tn, jidSh) })
	shTK := mustKey(t, func() ([]byte, error) { return keyspace.TenantJobKey(tn, jidSh) })
	shPayload, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{RawSQL: "UPDATE tdn SET n = n + 1 WHERE EXISTS (SELECT 1 FROM sh WHERE sh.id = tdn.id AND sh.flag = 1)", Params: nil, ReferencedTableIDs: []ids.ObjectID{sh.ID}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		delMut logentry.Mutation
	}{
		{"global_row_delete", logentry.TableDelete{Key: shK}},
		{"global_row_delete_range", logentry.TableDeleteRange{Lower: shSpan.Start, Upper: shSpan.End}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fDel := checkcore.NewFindings(nil, nil)
			if err := Check(Input{ShardMap: smT, Findings: fDel, RawFrames: []RawFrame{
				{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, sh), encodeNamePut(t, "sh", sh.ID)}}},
				{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: shK, Value: shV}}}},
				{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{tc.delMut}}},
				{ShardID: sid, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, sh), encodeNamePut(t, "sh", sh.ID), makeDescPut(t, tdNoHook), encodeNamePut(t, "tdn", tdNoHook.ID)}}},
				{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
					logentry.TablePut{Key: tnK, Value: tnV},
					logentry.TablePut{Key: shAK, Value: encodeDMLJobRec(t, jidSh, specSh, jobfmt.StatusRunning{}, 0, 0)},
					logentry.TablePut{Key: shPK, Value: shPayload},
				}}},
				{ShardID: sid, LSN: 3, RefLSN: opt.Some(logentry.LSN(3)), Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
					logentry.TablePut{Key: tnK, Value: tnVNew},
					logentry.TableDelete{Key: shAK},
					logentry.TableDelete{Key: shPK},
					logentry.TablePut{Key: shTK, Value: encodeDMLJobRec(t, jidSh, specSh, jobfmt.StatusSucceeded{FinishedAt: 20}, 0, 0)},
				}}},
			}}); err != nil {
				t.Fatal(err)
			}
			// Because sh row was deleted at Global LSN 3, writing tnVNew must be flagged as JB-2 unexpected table_row.
			if !hasInvariant(fDel.Violations(), "JB-2", "unexpected table_row") {
				t.Fatalf("%s violations = %+v, want JB-2 unexpected table_row", tc.name, fDel.Violations())
			}
		})
	}
}

func TestDMLCheckReplayAuxAutoIncDefaultVolatileAndUnused(t *testing.T) {
	noTn := keyspace.NoTenant()
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: shardmap.GlobalID}}}

	// 1. Auxiliary key value mismatch (row_id_map has wrong bytes).
	tblAux := &catalog.Table{
		ID: 190, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}, {ID: 2, Name: "n", Type: types.Of(types.Int64)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	srcAux := &catalog.Table{
		ID: 191, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}, {ID: 2, Name: "n", Type: types.Of(types.Int64)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	ctAux := codec.Table{TableRef: catalog.TableRef{Def: tblAux}}
	rDst, err := codec.Encode(ctAux, []types.Value{types.Int64Value(1), types.Int64Value(10)})
	if err != nil {
		t.Fatal(err)
	}
	rDstVal := codec.PrependRowID(rDst.Value(), ids.RowID(1))
	mapKey, err := tablekey.RowIdMapKey(tblAux.ID, noTn, ids.RowID(1))
	if err != nil {
		t.Fatal(err)
	}
	sk, sv, _ := encodeRowKV(t, srcAux, []types.Value{types.Int64Value(1), types.Int64Value(10)})
	jidAux := dmlTestJobID(0x45)
	specAux := jobfmt.DMLJobSpec{Scope: jobfmt.DMLGlobal{LeaseEpoch: 1}, Statement: jobfmt.DMLInsertSelect{Source: srcAux.ID, SourceNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), HasConflictUpdate: false}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: tblAux.ID, FrozenNow: 100}
	aAK := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, jidAux) })
	aPK := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, jidAux) })
	fAux := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, Findings: fAux, RawFrames: []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, srcAux), encodeNamePut(t, "sa", srcAux.ID), makeDescPut(t, tblAux), encodeNamePut(t, "da", tblAux.ID)}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: sk, Value: sv}}}},
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: aAK, Value: encodeDMLJobRec(t, jidAux, specAux, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: aPK, Value: mustEncodePayload(t, "INSERT INTO da (id, n) SELECT id, n FROM sa")},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: rDst.Key(), Value: rDstVal},
			logentry.TablePut{Key: mapKey, Value: []byte{0xde, 0xad}},
			logentry.TableDelete{Key: aAK},
			logentry.TableDelete{Key: aPK},
			logentry.TablePut{Key: keyspace.JobKey(jidAux), Value: encodeDMLJobRec(t, jidAux, specAux, jobfmt.StatusSucceeded{FinishedAt: 20}, 0, 1)},
		}}},
	}}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fAux.Violations(), "JB-2", "mismatch") {
		t.Fatalf("aux value mismatch violations = %+v", fAux.Violations())
	}

	// 2. AUTO_INCREMENT assigned <= prior highest (counter stays at 5, assigned id=3).
	dstAuto := &catalog.Table{
		ID: 192, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64), AutoIncrement: true}, {ID: 2, Name: "n", Type: types.Of(types.Int64)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	badAK, badAV, _ := encodeRowKV(t, dstAuto, []types.Value{types.Int64Value(3), types.Int64Value(10)})
	jidAuto := dmlTestJobID(0x46)
	specAuto := jobfmt.DMLJobSpec{Scope: jobfmt.DMLGlobal{LeaseEpoch: 1}, Statement: jobfmt.DMLInsertSelect{Source: srcAux.ID, SourceNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), HasConflictUpdate: false}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: dstAuto.ID, FrozenNow: 100}
	auAK := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, jidAuto) })
	auPK := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, jidAuto) })
	fAuto := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, Findings: fAuto, RawFrames: []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, srcAux), encodeNamePut(t, "sa", srcAux.ID), makeDescPut(t, dstAuto), encodeNamePut(t, "au", dstAuto.ID)}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: sk, Value: sv}, encodeAutoIncPut(t, dstAuto, 1, noTn, 5)}}},
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: auAK, Value: encodeDMLJobRec(t, jidAuto, specAuto, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: auPK, Value: mustEncodePayload(t, "INSERT INTO au (n) SELECT n FROM sa")},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: badAK, Value: badAV},
			encodeAutoIncPut(t, dstAuto, 1, noTn, 5),
			logentry.TableDelete{Key: auAK},
			logentry.TableDelete{Key: auPK},
			logentry.TablePut{Key: keyspace.JobKey(jidAuto), Value: encodeDMLJobRec(t, jidAuto, specAuto, jobfmt.StatusSucceeded{FinishedAt: 20}, 0, 1)},
		}}},
	}}); err != nil {
		t.Fatal(err)
	}
	if !hasInvariant(fAuto.Violations(), "JB-2", "<= prior highest") {
		t.Fatalf("auto_increment <= prev violations = %+v", fAuto.Violations())
	}

	// 3. DefaultVolatile: DEFAULT NOW() committed value earlier than FrozenNow is accepted.
	frozen := mustParseTime(t, "2026-07-01T12:00:05Z")
	earlier := mustParseTime(t, "2026-07-01T12:00:04Z")
	dstDef := &catalog.Table{
		ID: 193, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}, {ID: 2, Name: "ts", Type: types.Of(types.Timestamp), Default: &catalog.Expression{SQL: "NOW()"}}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	defK, defV, _ := encodeRowKV(t, dstDef, []types.Value{types.Int64Value(1), types.TimestampValue(mustTSFromTime(t, earlier))})
	jidDef := dmlTestJobID(0x47)
	specDef := jobfmt.DMLJobSpec{Scope: jobfmt.DMLGlobal{LeaseEpoch: 1}, Statement: jobfmt.DMLInsertSelect{Source: srcAux.ID, SourceNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), HasConflictUpdate: false}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: dstDef.ID, FrozenNow: ids.EpochMicrosOf(frozen)}
	dAK := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, jidDef) })
	dPK := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, jidDef) })
	fDef := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, Findings: fDef, RawFrames: []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, srcAux), encodeNamePut(t, "sa", srcAux.ID), makeDescPut(t, dstDef), encodeNamePut(t, "df", dstDef.ID)}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: sk, Value: sv}}}},
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: dAK, Value: encodeDMLJobRec(t, jidDef, specDef, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: dPK, Value: mustEncodePayload(t, "INSERT INTO df (id) SELECT id FROM sa")},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: defK, Value: defV},
			logentry.TableDelete{Key: dAK},
			logentry.TableDelete{Key: dPK},
			logentry.TablePut{Key: keyspace.JobKey(jidDef), Value: encodeDMLJobRec(t, jidDef, specDef, jobfmt.StatusSucceeded{FinishedAt: 20}, 0, 1)},
		}}},
	}}); err != nil {
		t.Fatal(err)
	}
	if vs := fDef.Violations(); len(vs) != 0 {
		t.Fatalf("DefaultVolatile NOW() violations = %+v, want none", vs)
	}

	// 4. Unused: AUTO_INCREMENT + UNIQUE ON CONFLICT DO NOTHING recycles unused number.
	dstUn := &catalog.Table{
		ID: 194, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 2,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64), AutoIncrement: true}, {ID: 2, Name: "n", Type: types.Of(types.Int64)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
		Uniques:    []catalog.Unique{{ID: 2, Name: "uq_n", Columns: []catalog.ColumnID{2}, KeyVersion: catalog.NewEntryKeyVersion, Stage: catalog.StagePublic}},
	}
	ctUn := codec.Table{TableRef: catalog.TableRef{Def: dstUn}}
	sk1, sv1, _ := encodeRowKV(t, srcAux, []types.Value{types.Int64Value(1), types.Int64Value(100)})
	sk2, sv2, _ := encodeRowKV(t, srcAux, []types.Value{types.Int64Value(2), types.Int64Value(200)})
	sk3, sv3, _ := encodeRowKV(t, srcAux, []types.Value{types.Int64Value(3), types.Int64Value(300)})
	exK, exV, _ := encodeRowKV(t, dstUn, []types.Value{types.Int64Value(1), types.Int64Value(200)})
	exU, err := ctUn.UniqueKeys([]types.Value{types.Int64Value(1), types.Int64Value(200)})
	if err != nil {
		t.Fatal(err)
	}
	n1K, n1V, _ := encodeRowKV(t, dstUn, []types.Value{types.Int64Value(2), types.Int64Value(100)})
	n1U, err := ctUn.UniqueKeys([]types.Value{types.Int64Value(2), types.Int64Value(100)})
	if err != nil {
		t.Fatal(err)
	}
	n3K, n3V, _ := encodeRowKV(t, dstUn, []types.Value{types.Int64Value(3), types.Int64Value(300)})
	n3U, err := ctUn.UniqueKeys([]types.Value{types.Int64Value(3), types.Int64Value(300)})
	if err != nil {
		t.Fatal(err)
	}
	jidUn := dmlTestJobID(0x48)
	specUn := jobfmt.DMLJobSpec{Scope: jobfmt.DMLGlobal{LeaseEpoch: 1}, Statement: jobfmt.DMLInsertSelect{Source: srcAux.ID, SourceNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), HasConflictUpdate: false}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: dstUn.ID, FrozenNow: 100}
	uAK := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, jidUn) })
	uPK := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, jidUn) })
	fUn := checkcore.NewFindings(nil, nil)
	if err := Check(Input{ShardMap: sm, Findings: fUn, RawFrames: []RawFrame{
		{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{makeDescPut(t, srcAux), encodeNamePut(t, "sa", srcAux.ID), makeDescPut(t, dstUn), encodeNamePut(t, "du", dstUn.ID)}}},
		{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: sk1, Value: sv1},
			logentry.TablePut{Key: sk2, Value: sv2},
			logentry.TablePut{Key: sk3, Value: sv3},
			logentry.TablePut{Key: exK, Value: exV},
			logentry.TablePut{Key: exU[0], Value: nil},
			encodeAutoIncPut(t, dstUn, 1, noTn, 1),
		}}},
		{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: uAK, Value: encodeDMLJobRec(t, jidUn, specUn, jobfmt.StatusRunning{}, 0, 0)},
			logentry.TablePut{Key: uPK, Value: mustEncodePayload(t, "INSERT INTO du (n) SELECT n FROM sa ON CONFLICT (n) DO NOTHING")},
		}}},
		{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: []logentry.Mutation{
			logentry.TablePut{Key: n1K, Value: n1V},
			logentry.TablePut{Key: n1U[0], Value: nil},
			logentry.TablePut{Key: n3K, Value: n3V},
			logentry.TablePut{Key: n3U[0], Value: nil},
			encodeAutoIncPut(t, dstUn, 1, noTn, 3),
			logentry.TableDelete{Key: uAK},
			logentry.TableDelete{Key: uPK},
			logentry.TablePut{Key: keyspace.JobKey(jidUn), Value: encodeDMLJobRec(t, jidUn, specUn, jobfmt.StatusSucceeded{FinishedAt: 20}, 0, 2)},
		}}},
	}}); err != nil {
		t.Fatal(err)
	}
	if vs := fUn.Violations(); len(vs) != 0 {
		t.Fatalf("Unused AUTO_INCREMENT ON CONFLICT violations = %+v, want none", vs)
	}
}

func mustParseTime(t *testing.T, s string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatal(err)
	}
	return ts
}

func mustTSFromTime(t *testing.T, ts time.Time) timeval.Timestamp {
	t.Helper()
	v, err := timeval.TimestampFromUnix(ts.Unix(), int32(ts.Nanosecond()))
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestDMLCheckUUIDv7SentinelGuards(t *testing.T) {
	noTn := keyspace.NoTenant()
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: shardmap.GlobalID}}}
	src := &catalog.Table{
		ID: 198, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}, {ID: 2, Name: "u", Type: types.Of(types.UUID)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	dst := &catalog.Table{
		ID: 199, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}, {ID: 2, Name: "u", Type: types.Of(types.UUID)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	dstPK := &catalog.Table{
		ID: 200, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns:    []catalog.Column{{ID: 1, Name: "u", Type: types.Of(types.UUID)}, {ID: 2, Name: "id", Type: types.Of(types.Int64)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	parseUUID := func(s string) types.Value {
		t.Helper()
		u, err := uuidvalue.Parse(s)
		if err != nil {
			t.Fatal(err)
		}
		return types.UUIDValue(u)
	}
	uPre := parseUUID("019512ef-0000-7000-8000-0000000000aa")
	u1 := parseUUID("019512ef-0000-7000-8000-000000000001")
	u2 := parseUUID("019512ef-0000-7000-8000-000000000002")
	uV4 := parseUUID("019512ef-0000-4000-8000-000000000003")

	sk1, sv1, _ := encodeRowKV(t, src, []types.Value{types.Int64Value(1), uPre})
	sk2, sv2, _ := encodeRowKV(t, src, []types.Value{types.Int64Value(2), uPre})

	// runWithPre seeds targetRows into the target table before the job starts.
	runWithPre := func(target *catalog.Table, sqlText string, targetRows []logentry.Mutation, muts ...logentry.Mutation) *checkcore.Findings {
		jid := dmlTestJobID(0x4a)
		spec := jobfmt.DMLJobSpec{Scope: jobfmt.DMLGlobal{LeaseEpoch: 1}, Statement: jobfmt.DMLInsertSelect{Source: src.ID, SourceNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), HasConflictUpdate: false}, TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)), TargetTableID: target.ID, FrozenNow: 100}
		ak := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, jid) })
		pk := mustKey(t, func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, jid) })
		frames := []RawFrame{
			{ShardID: shardmap.GlobalID, LSN: 1, IsSync: true, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
				makeDescPut(t, src), encodeNamePut(t, "us", src.ID),
				makeDescPut(t, target), encodeNamePut(t, "ut", target.ID),
			}}},
			{ShardID: shardmap.GlobalID, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: append([]logentry.Mutation{
				logentry.TablePut{Key: sk1, Value: sv1},
				logentry.TablePut{Key: sk2, Value: sv2},
			}, targetRows...)}},
			{ShardID: shardmap.GlobalID, LSN: 3, Entry: logentry.Entry{LSN: 3, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: ak, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusRunning{}, 0, 0)},
				logentry.TablePut{Key: pk, Value: mustEncodePayload(t, sqlText)},
			}}},
			{ShardID: shardmap.GlobalID, LSN: 4, Entry: logentry.Entry{LSN: 4, CatalogVersion: 1, Mutations: append(muts,
				logentry.TableDelete{Key: ak},
				logentry.TableDelete{Key: pk},
				logentry.TablePut{Key: keyspace.JobKey(jid), Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusSucceeded{FinishedAt: 20}, 0, 2)},
			)}},
		}
		f := checkcore.NewFindings(nil, nil)
		if err := Check(Input{ShardMap: sm, RawFrames: frames, Findings: f}); err != nil {
			t.Fatal(err)
		}
		return f
	}
	run := func(target *catalog.Table, sqlText string, muts ...logentry.Mutation) *checkcore.Findings {
		return runWithPre(target, sqlText, nil, muts...)
	}

	d1k, d1v, _ := encodeRowKV(t, dst, []types.Value{types.Int64Value(1), u1})
	d2k, d2v, _ := encodeRowKV(t, dst, []types.Value{types.Int64Value(2), u2})
	_, d2DupV, _ := encodeRowKV(t, dst, []types.Value{types.Int64Value(2), u1})
	_, d2PreV, _ := encodeRowKV(t, dst, []types.Value{types.Int64Value(2), uPre})

	if vs := run(dst, "INSERT INTO ut (id, u) SELECT id, uuidv7() FROM us", logentry.TablePut{Key: d1k, Value: d1v}, logentry.TablePut{Key: d2k, Value: d2v}).Violations(); len(vs) != 0 {
		t.Fatalf("clean uuidv7 violations = %+v, want none", vs)
	}
	if vs := run(dst, "INSERT INTO ut (id, u) SELECT id, uuidv7() FROM us", logentry.TablePut{Key: d1k, Value: d1v}, logentry.TablePut{Key: d2k, Value: d2DupV}).Violations(); !hasInvariant(vs, "JB-2", "value mismatch") {
		t.Fatalf("duplicate uuidv7 violations = %+v, want JB-2 value mismatch", vs)
	}
	if vs := run(dst, "INSERT INTO ut (id, u) SELECT id, uuidv7() FROM us", logentry.TablePut{Key: d1k, Value: d1v}, logentry.TablePut{Key: d2k, Value: d2PreV}).Violations(); !hasInvariant(vs, "JB-2", "value mismatch") {
		t.Fatalf("reused pre-image uuid violations = %+v, want JB-2 value mismatch", vs)
	}
	uTarget := parseUUID("019512ef-0000-7000-8000-0000000000bb")
	oldK, oldV, _ := encodeRowKV(t, dst, []types.Value{types.Int64Value(99), uTarget})
	_, d2TargetV, _ := encodeRowKV(t, dst, []types.Value{types.Int64Value(2), uTarget})
	if vs := runWithPre(dst, "INSERT INTO ut (id, u) SELECT id, uuidv7() FROM us", []logentry.Mutation{logentry.TablePut{Key: oldK, Value: oldV}},
		logentry.TablePut{Key: d1k, Value: d1v}, logentry.TablePut{Key: d2k, Value: d2TargetV}).Violations(); !hasInvariant(vs, "JB-2", "value mismatch") {
		t.Fatalf("reused target pre-image uuid violations = %+v, want JB-2 value mismatch", vs)
	}

	p1k, p1v, _ := encodeRowKV(t, dstPK, []types.Value{u1, types.Int64Value(1)})
	p2k, p2v, _ := encodeRowKV(t, dstPK, []types.Value{u2, types.Int64Value(2)})
	p2BadK, p2BadV, _ := encodeRowKV(t, dstPK, []types.Value{uV4, types.Int64Value(2)})
	if vs := run(dstPK, "INSERT INTO ut (u, id) SELECT uuidv7(), id FROM us", logentry.TablePut{Key: p1k, Value: p1v}, logentry.TablePut{Key: p2k, Value: p2v}).Violations(); len(vs) != 0 {
		t.Fatalf("UUID PK uuidv7 violations = %+v, want none", vs)
	}
	// The committed UUID order is the reverse of the source row order.
	r1k, r1v, _ := encodeRowKV(t, dstPK, []types.Value{u2, types.Int64Value(1)})
	r2k, r2v, _ := encodeRowKV(t, dstPK, []types.Value{u1, types.Int64Value(2)})
	if vs := run(dstPK, "INSERT INTO ut (u, id) SELECT uuidv7(), id FROM us", logentry.TablePut{Key: r1k, Value: r1v}, logentry.TablePut{Key: r2k, Value: r2v}).Violations(); len(vs) != 0 {
		t.Fatalf("reversed UUID PK uuidv7 violations = %+v, want none", vs)
	}
	if vs := run(dstPK, "INSERT INTO ut (u, id) SELECT uuidv7(), id FROM us", logentry.TablePut{Key: p1k, Value: p1v}, logentry.TablePut{Key: p2BadK, Value: p2BadV}).Violations(); !hasInvariant(vs, "JB-2", "omitted PUT") {
		t.Fatalf("UUID PK v4 violations = %+v, want JB-2 omitted PUT", vs)
	}
}

func TestDMLCheckRejectsContiguousFailedToPaused(t *testing.T) {
	const (
		tt = ids.TenantTypeID(1)
		tn = "tenant-0"
	)
	kt := keyspace.ForTenant(tt, tn)
	sid := shardmap.DataShardID(1)
	sm := shardmap.Map{Ranges: []shardmap.BucketRange{{Start: 0, End: keyspace.BucketCount, ShardID: sid}}}
	failedStatus := jobfmt.StatusFailed{
		FinishedAt:   opt.None[ids.EpochMicros](),
		Failure:      jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "div0"},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}

	t.Run("data_shard_single_tenant", func(t *testing.T) {
		jid := dmlTestJobID(0x91)
		spec := jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLSingleTenant{
				Tenant:                jobfmt.JobTenantRef{TypeID: tt, ID: tn, TypeName: opt.None[string]()},
				Registration:          jobfmt.DMLRegistrationUnbound{},
				LeaseEpoch:            1,
				CredentialTenantBound: false,
			},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)),
			TargetTableID:     10,
			FrozenNow:         100,
		}
		ak := mustKey(t, func() ([]byte, error) { return keyspace.ActiveDmlJobKey(kt, jid) })
		f := checkcore.NewFindings(nil, nil)
		if err := Check(Input{ShardMap: sm, Findings: f, RawFrames: []RawFrame{
			{ShardID: sid, LSN: 1, Entry: logentry.Entry{LSN: 1, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: ak, Value: encodeDMLJobRec(t, jid, spec, failedStatus, 1, 0)},
			}}},
			{ShardID: sid, LSN: 2, Entry: logentry.Entry{LSN: 2, CatalogVersion: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: ak, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusPaused{}, 2, 0)},
			}}},
		}}); err != nil {
			t.Fatal(err)
		}
		if !hasInvariant(f.Violations(), "JB-3", "invalid state transition FAILED -> PAUSED") {
			t.Fatalf("single-tenant FAILED -> PAUSED violations = %+v, want JB-3 invalid state transition", f.Violations())
		}
	})

	t.Run("meta_shard_cross_tenant", func(t *testing.T) {
		jid := dmlTestJobID(0x92)
		spec := makeCrossDMLSpec(10)
		jk := keyspace.JobKey(jid)
		f := checkcore.NewFindings(nil, nil)
		if err := Check(Input{ShardMap: sm, Findings: f, RawFrames: []RawFrame{
			{ShardID: shardmap.MetaID, LSN: 1, Entry: logentry.Entry{LSN: 1, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: jk, Value: encodeDMLJobRec(t, jid, spec, failedStatus, 1, 0)},
			}}},
			{ShardID: shardmap.MetaID, LSN: 2, Entry: logentry.Entry{LSN: 2, Mutations: []logentry.Mutation{
				logentry.TablePut{Key: jk, Value: encodeDMLJobRec(t, jid, spec, jobfmt.StatusPaused{}, 2, 0)},
			}}},
		}}); err != nil {
			t.Fatal(err)
		}
		if !hasInvariant(f.Violations(), "JB-3", "invalid state transition FAILED -> PAUSED") {
			t.Fatalf("cross-tenant FAILED -> PAUSED violations = %+v, want JB-3 invalid state transition", f.Violations())
		}
	})
}
