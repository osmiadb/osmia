package queryprocessor

import (
	"slices"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
)

func makeRetentionJobRec(id ids.JobID, status jobfmt.JobStatus, spec jobfmt.JobSpec) jobfmt.JobRecord {
	return jobfmt.JobRecord{
		ID:            id,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (k)",
		Status:        status,
		ProcessedRows: 0,
		StartedAt:     1000,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          spec,
	}
}

func testRetentionJobID(t *testing.T, b byte) ids.JobID {
	t.Helper()
	var raw [ids.JobIDSize]byte
	raw[15] = b
	id, err := ids.JobIDFromBytes(raw[:])
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestDeleteShardJobsDuringDiskFullAndTerminalRecheck(t *testing.T) {
	var full atomic.Bool
	l, _ := startWithDiskFull(t, &full, true)
	coord := NewJobCoordinator(l)
	ddlSpec := jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: 3}

	jDone := testRetentionJobID(t, 1)
	jRun := testRetentionJobID(t, 2)
	jPause := testRetentionJobID(t, 3)

	putDirectJob(t, l, makeRetentionJobRec(jDone, jobfmt.StatusSucceeded{FinishedAt: 2000}, ddlSpec))
	putDirectJob(t, l, makeRetentionJobRec(jRun, jobfmt.StatusRunning{}, ddlSpec))
	putDirectJob(t, l, makeRetentionJobRec(jPause, jobfmt.StatusPaused{}, ddlSpec))

	// Enter DISK_FULL on both processor and real Adjudicator.
	full.Store(true)

	// Pass terminal + non-terminal IDs directly to DeleteShardJobs: the
	// internal deletion must succeed during DISK_FULL and skip non-terminal jobs.
	deleted, bgOff, err := coord.DeleteShardJobs(t.Context(), shardmap.MetaID, []ids.JobID{jDone, jRun, jPause})
	if err != nil || bgOff || deleted != 1 {
		t.Fatalf("DeleteShardJobs during DISK_FULL = (deleted=%d, bgOff=%t, err=%v), want (1, false, nil)", deleted, bgOff, err)
	}

	snap, err := coord.ReadShardJobSnapshot(t.Context(), shardmap.MetaID)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Counts.Succeeded != 0 || snap.Counts.Running != 1 || snap.Counts.Paused != 1 {
		t.Fatalf("post-delete counts = %+v, want Succeeded=0 Running=1 Paused=1", snap.Counts)
	}
}

func TestDeleteShardJobsWhenBackgroundPaused(t *testing.T) {
	var full atomic.Bool
	l, hookAdj := startWithDiskFull(t, &full, true)
	coord := NewJobCoordinator(l)
	ddlSpec := jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: 3}

	jDone := testRetentionJobID(t, 10)
	putDirectJob(t, l, makeRetentionJobRec(jDone, jobfmt.StatusSucceeded{FinishedAt: 2000}, ddlSpec))

	if _, err := l.Control(t.Context(), "PAUSE BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
		t.Fatal(err)
	}

	var commits atomic.Int32
	hookAdj.beforeCommit = func() { commits.Add(1) }

	deleted, bgOff, err := coord.DeleteShardJobs(t.Context(), shardmap.MetaID, []ids.JobID{jDone})
	if err != nil || !bgOff || deleted != 0 {
		t.Fatalf("DeleteShardJobs while paused = (deleted=%d, bgOff=%t, err=%v), want (0, true, nil)", deleted, bgOff, err)
	}
	if got := commits.Load(); got != 0 {
		t.Fatalf("DeleteShardJobs committed %d times while BackgroundPaused, want 0", got)
	}
	snap, err := coord.ReadShardJobSnapshot(t.Context(), shardmap.MetaID)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Counts.Succeeded != 1 {
		t.Fatalf("post-paused counts = %+v, want Succeeded=1", snap.Counts)
	}
}

func TestReadShardJobSnapshotKeyPlusValueBytesAndChunking(t *testing.T) {
	var full atomic.Bool
	l, _ := startWithDiskFull(t, &full, true)
	coord := NewJobCoordinator(l)
	ddlSpec := jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: 3}

	var wantTotal uint64
	var wantIDs []ids.JobID
	for i := byte(1); i <= 5; i++ {
		jid := testRetentionJobID(t, i)
		rec := makeRetentionJobRec(jid, jobfmt.StatusSucceeded{FinishedAt: ids.EpochMicros(1000 + int64(i))}, ddlSpec)
		putDirectJob(t, l, rec)
		val, err := jobfmt.EncodeJobRecord(rec)
		if err != nil {
			t.Fatal(err)
		}
		wantTotal += uint64(len(keyspace.JobKey(jid)) + len(val))
		wantIDs = append(wantIDs, jid)
	}
	// Verify RecordBytes and per-record Finished.Bytes include key + value length.
	snap, err := coord.ReadShardJobSnapshot(t.Context(), shardmap.MetaID)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Counts.RecordBytes != wantTotal {
		t.Fatalf("RecordBytes = %d, want key+value total %d", snap.Counts.RecordBytes, wantTotal)
	}
	var finSum uint64
	for _, f := range snap.Finished {
		finSum += uint64(f.Bytes)
	}
	if finSum != wantTotal {
		t.Fatalf("Finished bytes sum = %d, want key+value total %d", finSum, wantTotal)
	}

	// Verify ReadShardJobSnapshotChunk bounds each call and rejects non-positive limit.
	if _, err := coord.ReadShardJobSnapshotChunk(t.Context(), shardmap.MetaID, opt.None[ids.JobID](), 0); err == nil {
		t.Fatal("ReadShardJobSnapshotChunk with limit=0 succeeded, want error")
	}
	var (
		cursor    = opt.None[ids.JobID]()
		gotSizes  []int
		gotIDs    []ids.JobID
		gotTotal  uint64
		gotCounts uint64
	)
	for {
		chunk, cerr := coord.ReadShardJobSnapshotChunk(t.Context(), shardmap.MetaID, cursor, 2)
		if cerr != nil {
			t.Fatal(cerr)
		}
		gotSizes = append(gotSizes, len(chunk.Finished))
		gotTotal += chunk.Counts.RecordBytes
		gotCounts += chunk.Counts.Succeeded
		for _, f := range chunk.Finished {
			gotIDs = append(gotIDs, f.ID)
		}
		next, more := chunk.Next.Get()
		if !more {
			break
		}
		cursor = opt.Some(next)
	}
	if !slices.Equal(gotSizes, []int{2, 2, 1}) {
		t.Fatalf("chunk sizes = %v, want [2 2 1]", gotSizes)
	}
	if gotCounts != 5 || gotTotal != wantTotal || !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("chunked scan = (counts=%d bytes=%d ids=%v), want (5, %d, %v)", gotCounts, gotTotal, gotIDs, wantTotal, wantIDs)
	}

}

func TestDeleteShardJobsWhenBackgroundPausedBeforeCommit(t *testing.T) {
	var full atomic.Bool
	l, hookAdj := startWithDiskFull(t, &full, true)
	coord := NewJobCoordinator(l)
	ddlSpec := jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: 3}

	jDone := testRetentionJobID(t, 11)
	putDirectJob(t, l, makeRetentionJobRec(jDone, jobfmt.StatusSucceeded{FinishedAt: 2000}, ddlSpec))

	// PAUSE BACKGROUND commits after the deletion passed every check and
	// before the deletion commits.
	var paused atomic.Bool
	hookAdj.beforeCommit = func() {
		if !paused.CompareAndSwap(false, true) {
			return
		}
		if _, err := l.Control(t.Context(), "PAUSE BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Error(err)
		}
	}

	deleted, bgOff, err := coord.DeleteShardJobs(t.Context(), shardmap.MetaID, []ids.JobID{jDone})
	if err != nil || !bgOff || deleted != 0 {
		t.Fatalf("DeleteShardJobs = (deleted=%d, bgOff=%t, err=%v), want (0, true, nil)", deleted, bgOff, err)
	}
	if !paused.Load() {
		t.Fatal("DeleteShardJobs never reached commit")
	}
	snap, err := coord.ReadShardJobSnapshot(t.Context(), shardmap.MetaID)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Counts.Succeeded != 1 {
		t.Fatalf("post-pause counts = %+v, want Succeeded=1", snap.Counts)
	}
}
