package queryprocessor

import (
	"slices"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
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

func makeRetentionDMLRec(id ids.JobID, status jobfmt.JobStatus, scope jobfmt.DMLScope) jobfmt.JobRecord {
	return jobfmt.JobRecord{
		ID:            id,
		Statement:     "",
		Status:        status,
		ProcessedRows: 3,
		StartedAt:     1000,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope:             scope,
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.Some(ids.ObjectID(1)),
			TargetTableID:     2,
			FrozenNow:         1000,
		},
	}
}

func putDirectKV(t *testing.T, l *Processor, key, val []byte) {
	t.Helper()
	s, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	if err := tx.Put(key, val); err != nil {
		t.Fatal(err)
	}
	if _, err := l.commitCatalog(t.Context(), tx, l.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{}); err != nil {
		t.Fatalf("putDirectKV(%x): %v", key, err)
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
	refs := []FinishedJobRef{
		{ID: jDone, Tenant: keyspace.NoTenant()},
		{ID: jRun, Tenant: keyspace.NoTenant()},
		{ID: jPause, Tenant: keyspace.NoTenant()},
	}
	deleted, bgOff, err := coord.DeleteShardJobs(t.Context(), shardmap.MetaID, refs)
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

	deleted, bgOff, err := coord.DeleteShardJobs(t.Context(), shardmap.MetaID, []FinishedJobRef{{ID: jDone, Tenant: keyspace.NoTenant()}})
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
	if _, err := coord.ReadShardJobSnapshotChunk(t.Context(), shardmap.MetaID, opt.None[JobScanCursor](), 0); err == nil {
		t.Fatal("ReadShardJobSnapshotChunk with limit=0 succeeded, want error")
	}
	var (
		cursor    = opt.None[JobScanCursor]()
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

func TestReadAndDeleteShardJobsAcross0x06_0x2a_0x28_0x2b(t *testing.T) {
	var full atomic.Bool
	l, _ := startWithDiskFull(t, &full, true)
	coord := NewJobCoordinator(l)
	kt := keyspace.ForTenant(7, "acme")
	noTn := keyspace.NoTenant()

	jCrossTerm := testRetentionJobID(t, 0x21)
	jGlobalTerm := testRetentionJobID(t, 0x22)
	jTenantTerm := testRetentionJobID(t, 0x23)
	jTenantActive := testRetentionJobID(t, 0x24)
	jGlobalFailed := testRetentionJobID(t, 0x25)

	encStmt := func(text string) []byte {
		t.Helper()
		b, err := jobfmt.EncodeJobStatement(jobfmt.JobStatement{Statement: text})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	encRec := func(rec jobfmt.JobRecord) []byte {
		t.Helper()
		b, err := jobfmt.EncodeJobRecord(rec)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	mustKey := func(k []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return k
	}

	var wantAllBytes uint64
	putCounted := func(k, v []byte) {
		t.Helper()
		putDirectKV(t, l, k, v)
		wantAllBytes += uint64(len(k) + len(v))
	}

	// Terminal cross-tenant DML on 0x06 + 0x2b(NoTenant, 0x03).
	crossKey := keyspace.JobKey(jCrossTerm)
	crossVal := encRec(makeRetentionDMLRec(jCrossTerm, jobfmt.StatusSucceeded{FinishedAt: 1001}, jobfmt.DMLCrossTenant{}))
	crossStmtKey := mustKey(keyspace.JobStatementKey(noTn, jCrossTerm))
	crossStmtVal := encStmt("START JOB CROSS TENANT UPDATE t SET x = $x")
	putCounted(crossKey, crossVal)
	putCounted(crossStmtKey, crossStmtVal)

	// Terminal global DML on 0x06 + 0x2b(NoTenant, 0x03).
	globalKey := keyspace.JobKey(jGlobalTerm)
	globalVal := encRec(makeRetentionDMLRec(jGlobalTerm, jobfmt.StatusKilled{FinishedAt: 1002}, jobfmt.DMLGlobal{LeaseEpoch: 1}))
	globalStmtKey := mustKey(keyspace.JobStatementKey(noTn, jGlobalTerm))
	globalStmtVal := encStmt("START JOB DELETE FROM g WHERE id = $id")
	putCounted(globalKey, globalVal)
	putCounted(globalStmtKey, globalStmtVal)

	// Terminal single-tenant DML on 0x28 + 0x2b(kt, 0x03).
	tenantTermKey := mustKey(keyspace.TenantJobKey(kt, jTenantTerm))
	tenantTermVal := encRec(makeRetentionDMLRec(jTenantTerm, jobfmt.StatusSucceeded{FinishedAt: 1003}, jobfmt.DMLSingleTenant{
		Tenant:                jobfmt.JobTenantRef{TypeID: 7, ID: "acme", TypeName: opt.None[string]()},
		Registration:          jobfmt.DMLRegistrationUnbound{},
		LeaseEpoch:            1,
		CredentialTenantBound: false,
	}))
	tenantStmtKey := mustKey(keyspace.JobStatementKey(kt, jTenantTerm))
	tenantStmtVal := encStmt("START JOB UPDATE t SET note = $n")
	putCounted(tenantTermKey, tenantTermVal)
	putCounted(tenantStmtKey, tenantStmtVal)

	// Active single-tenant DML on 0x2a + 0x2b(kt, 0x01/0x02/0x03) — never evicted.
	tenantActKey := mustKey(keyspace.ActiveDmlJobKey(kt, jTenantActive))
	tenantActVal := encRec(makeRetentionDMLRec(jTenantActive, jobfmt.StatusRunning{}, jobfmt.DMLSingleTenant{
		Tenant:                jobfmt.JobTenantRef{TypeID: 7, ID: "acme", TypeName: opt.None[string]()},
		Registration:          jobfmt.DMLRegistrationUnbound{},
		LeaseEpoch:            1,
		CredentialTenantBound: false,
	}))
	tenantPayKey := mustKey(keyspace.JobPayloadKey(kt, jTenantActive))
	tenantPayVal := []byte("payload-bytes")
	tenantCurKey := mustKey(keyspace.JobRowCursorKey(kt, jTenantActive))
	tenantCurVal := []byte("cursor-bytes")
	tenantActStmtKey := mustKey(keyspace.JobStatementKey(kt, jTenantActive))
	tenantActStmtVal := encStmt("START JOB UPDATE t SET active = $a")
	putCounted(tenantActKey, tenantActVal)
	putCounted(tenantPayKey, tenantPayVal)
	putCounted(tenantCurKey, tenantCurVal)
	putCounted(tenantActStmtKey, tenantActStmtVal)

	// FAILED global DML on 0x2a — unfinished, never evicted.
	globalFailKey := mustKey(keyspace.ActiveDmlJobKey(noTn, jGlobalFailed))
	globalFailVal := encRec(makeRetentionDMLRec(jGlobalFailed, jobfmt.StatusFailed{
		FinishedAt:   opt.None[ids.EpochMicros](),
		Failure:      jobfmt.JobFailure{Reason: reasons.Error{}, Message: "failed"},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}, jobfmt.DMLGlobal{LeaseEpoch: 1}))
	putCounted(globalFailKey, globalFailVal)

	// Full snapshot counts each state once and sums 0x06 + 0x2a + 0x28 + 0x2b with zero double-counting.
	snap, err := coord.ReadShardJobSnapshot(t.Context(), shardmap.MetaID)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Counts.Running != 1 || snap.Counts.Failed != 1 || snap.Counts.Succeeded != 2 || snap.Counts.Killed != 1 || snap.Counts.Paused != 0 {
		t.Fatalf("counts = %+v, want R=1 P=0 S=2 F=1 K=1", snap.Counts)
	}
	if snap.Counts.RecordBytes != wantAllBytes {
		t.Fatalf("RecordBytes = %d, want exact 0x06+0x2a+0x28+0x2b total %d", snap.Counts.RecordBytes, wantAllBytes)
	}
	if len(snap.Finished) != 3 {
		t.Fatalf("Finished len = %d, want 3 (%+v)", len(snap.Finished), snap.Finished)
	}
	wantFinBytes := map[ids.JobID]int64{
		jCrossTerm:  int64(len(crossKey) + len(crossVal) + len(crossStmtKey) + len(crossStmtVal)),
		jGlobalTerm: int64(len(globalKey) + len(globalVal) + len(globalStmtKey) + len(globalStmtVal)),
		jTenantTerm: int64(len(tenantTermKey) + len(tenantTermVal) + len(tenantStmtKey) + len(tenantStmtVal)),
	}
	for _, f := range snap.Finished {
		if f.Bytes != wantFinBytes[f.ID] {
			t.Fatalf("Finished[%s].Bytes = %d, want record+0x2b(0x03) %d", f.ID, f.Bytes, wantFinBytes[f.ID])
		}
	}

	// Chunked scan with limit=2 across all 4 phases agrees identically with full snapshot.
	var (
		cur      opt.Val[JobScanCursor]
		chunkSum JobShardCounts
		finCount int
		chunks   int
	)
	for {
		ch, cerr := coord.ReadShardJobSnapshotChunk(t.Context(), shardmap.MetaID, cur, 2)
		if cerr != nil {
			t.Fatal(cerr)
		}
		chunks++
		chunkSum.Running += ch.Counts.Running
		chunkSum.Paused += ch.Counts.Paused
		chunkSum.Succeeded += ch.Counts.Succeeded
		chunkSum.Failed += ch.Counts.Failed
		chunkSum.Killed += ch.Counts.Killed
		chunkSum.RecordBytes += ch.Counts.RecordBytes
		finCount += len(ch.Finished)
		next, more := ch.Next.Get()
		if !more {
			break
		}
		cur = opt.Some(next)
	}
	if chunks != 6 || finCount != 3 || chunkSum.RecordBytes != wantAllBytes || chunkSum.Running != 1 || chunkSum.Failed != 1 || chunkSum.Succeeded != 2 || chunkSum.Killed != 1 {
		t.Fatalf("chunked scan = (chunks=%d fin=%d sum=%+v), want chunks=6 fin=3 bytes=%d", chunks, finCount, chunkSum, wantAllBytes)
	}

	// Evicting all 3 terminal jobs under DISK_FULL deletes both 0x06/0x28 AND 0x2b(0x03) atomically,
	// while leaving active 0x2a and its 0x2b untouched.
	full.Store(true)
	deleted, bgOff, err := coord.DeleteShardJobs(t.Context(), shardmap.MetaID, []FinishedJobRef{
		{ID: jCrossTerm, Tenant: noTn},
		{ID: jGlobalTerm, Tenant: noTn},
		{ID: jTenantTerm, Tenant: kt},
		{ID: jTenantActive, Tenant: kt},
		{ID: jGlobalFailed, Tenant: noTn},
	})
	if err != nil || bgOff || deleted != 3 {
		t.Fatalf("DeleteShardJobs = (%d, %t, %v), want (3, false, nil)", deleted, bgOff, err)
	}
	for name, k := range map[string][]byte{
		"cross 0x06":  crossKey,
		"cross 0x2b":  crossStmtKey,
		"global 0x06": globalKey,
		"global 0x2b": globalStmtKey,
		"tenant 0x28": tenantTermKey,
		"tenant 0x2b": tenantStmtKey,
	} {
		if _, found := readKV(t, l, k); found {
			t.Fatalf("%s remained after DeleteShardJobs", name)
		}
	}
	for name, k := range map[string][]byte{
		"active 0x2a":     tenantActKey,
		"active payload":  tenantPayKey,
		"active cursor":   tenantCurKey,
		"active 0x2b(03)": tenantActStmtKey,
		"failed 0x2a":     globalFailKey,
	} {
		if _, found := readKV(t, l, k); !found {
			t.Fatalf("%s was unexpectedly deleted by DeleteShardJobs", name)
		}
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

	deleted, bgOff, err := coord.DeleteShardJobs(t.Context(), shardmap.MetaID, []FinishedJobRef{{ID: jDone, Tenant: keyspace.NoTenant()}})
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
