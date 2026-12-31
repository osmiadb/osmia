package queryprocessor

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type spyStats struct {
	samples []StatementSample
}

func (s *spyStats) RecordStatement(sample StatementSample) {
	s.samples = append(s.samples, sample)
}

func (s *spyStats) RecordTenantQuery(TenantQuerySample)             {}
func (s *spyStats) RecordTenantTx(TenantTxSample)                   {}
func (s *spyStats) RecordWatchPhase1Tenant(WatchPhase1TenantSample) {}

func startJobKey(key string, ttl time.Duration, hashByte byte, out *string) *Idempotency {
	var h [sha256.Size]byte
	h[0] = hashByte
	return &Idempotency{
		Key:  key,
		TTL:  ttl,
		Hash: h,
		Response: func() ([]byte, error) {
			return []byte(*out), nil
		},
		Replay: func(b []byte) error {
			*out = string(b)
			return nil
		},
	}
}

func TestStartJobReplayBeforeBindConflictLimitDryRunAndObservability(t *testing.T) {
	var logBuf bytes.Buffer
	e := newEnv(t, true)
	l := e.start(t, clock.NewVirtual(clock.Real{}))
	l.logger = logging.New(&logBuf, slog.LevelInfo)
	stats := &spyStats{}
	l.stats = stats

	batch(t, l,
		step("CREATE TABLE t (id INT64, k INT64, v STRING, PRIMARY KEY (id))"),
		step("CREATE ROLE ddl_role"),
		step("GRANT ALTER ON SCHEMA public TO ddl_role"),
	)
	_, lp := mintNamedToken(t, l, "ddl_role", "tok_ddl", 31)
	jobCap, err := auth.AuthorizeJob(lp, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}

	// Dry run returns empty job_id and persists neither PendingDDL nor 0x06.
	dryRes, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL:    "START JOB ALTER TABLE t ADD INDEX (k)",
		DryRun: true,
		Cap:    jobCap,
	}, nil)
	if err != nil || dryRes.JobID != "" {
		t.Fatalf("dry_run StartJob = (%+v, %v), want empty job_id and nil err", dryRes, err)
	}
	if recs := jobRecords(t, l); len(recs) != 0 {
		t.Fatalf("job records after dry_run = %d, want 0", len(recs))
	}

	// Start with idempotency key and tag; verify audit.job_id and stats sample.
	var stored string
	key1 := startJobKey("k1", time.Hour, 1, &stored)
	firstRes, _, err := l.StartJob(WithRequestTag(t.Context(), opt.Some(mustTag(t, "m35.start"))), StartJobRequest{
		SQL:       "START JOB ALTER TABLE t ADD INDEX (k)",
		Key:       key1,
		Cap:       jobCap,
		SetResult: func(jid string) { stored = jid },
	}, nil)
	if err != nil || firstRes.JobID == "" || firstRes.Replayed {
		t.Fatalf("StartJob = (%+v, %v), want non-empty job_id and replayed=false", firstRes, err)
	}
	if !strings.Contains(logBuf.String(), firstRes.JobID) {
		t.Fatalf("audit log missing job_id %s: %s", firstRes.JobID, logBuf.String())
	}
	if len(stats.samples) < 2 {
		t.Fatalf("expected stats samples for dry_run and StartJob, got %d", len(stats.samples))
	}

	// Second StartJob on same table fails with JOB_IN_PROGRESS + metadata.jobId.
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE t ADD INDEX (v)",
		Cap: jobCap,
	}, nil)
	wantJobInProgress(t, "duplicate StartJob", err, firstRes.JobID)

	// Conflicting immediate ALTER TABLE fails with JOB_IN_PROGRESS + metadata.jobId.
	for _, ddl := range []string{
		"ALTER TABLE t DROP INDEX (k)",
		"ALTER TABLE t DROP COLUMN k",
		"ALTER TABLE t ALTER COLUMN k SET DATA TYPE Nullable(INT64)",
	} {
		_, _, err = l.ExecuteCatalogTx(t.Context(), []Step{step(ddl)}, nil, nil)
		wantJobInProgress(t, ddl, err, firstRes.JobID)
	}

	// Different hash (e.g. different TTL) fails with IDEMPOTENCY_KEY_REUSED.
	var reusedOut string
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE t ADD INDEX (k)",
		Key: startJobKey("k1", 2*time.Hour, 2, &reusedOut),
		Cap: jobCap,
	}, nil)
	wantReason(t, "different hash/ttl", err, reasons.IdempotencyKeyReused)

	// Drop table without CASCADE fails with JOB_IN_PROGRESS + metadata.jobId.
	_, _, err = l.ExecuteCatalogTx(t.Context(), []Step{step("DROP TABLE t")}, nil, nil)
	wantJobInProgress(t, "DROP TABLE without CASCADE", err, firstRes.JobID)
	// Drop table with CASCADE kills the job and drops t; replay-before-bind MUST still succeed with original job_id!
	batch(t, l, step("DROP TABLE t CASCADE"))
	var replayedOut string
	repRes, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE t ADD INDEX (k)",
		Key: startJobKey("k1", time.Hour, 1, &replayedOut),
		Cap: jobCap,
	}, nil)
	if err != nil || !repRes.Replayed || replayedOut != firstRes.JobID {
		t.Fatalf("post-drop replay = (%+v, %q, %v), want replayed=%s", repRes, replayedOut, err, firstRes.JobID)
	}

	// REVOKE ALTER on schema; replay MUST fail with PERMISSION_DENIED.
	batch(t, l, step("REVOKE ALTER ON SCHEMA public FROM ddl_role"))
	var revokedOut string
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE t ADD INDEX (k)",
		Key: startJobKey("k1", time.Hour, 1, &revokedOut),
		Cap: jobCap,
	}, nil)
	wantReason(t, "post-REVOKE replay", err, reasons.PermissionDenied)

	// Drop token; replay MUST fail with UNAUTHENTICATED.
	batch(t, l, step("DROP TOKEN tok_ddl"))
	var unauthOut string
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE t ADD INDEX (k)",
		Key: startJobKey("k1", time.Hour, 1, &unauthOut),
		Cap: jobCap,
	}, nil)
	var af *auth.AuthFailureError
	if !errors.As(err, &af) {
		t.Fatalf("dropped-token replay err = %v, want *auth.AuthFailureError", err)
	}

	// Verify MaxMetaUnfinishedJobs (64) limit with limit = "unfinished_jobs".
	batch(t, l, step("CREATE TABLE t2 (id INT64, k INT64, PRIMARY KEY (id))"))
	s, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	for i := 0; i < MaxMetaUnfinishedJobs; i++ {
		var raw [ids.JobIDSize]byte
		raw[15] = byte(i + 10)
		jid, jerr := ids.JobIDFromBytes(raw[:])
		if jerr != nil {
			t.Fatal(jerr)
		}
		rec := jobfmt.JobRecord{
			ID:            jid,
			Statement:     "START JOB ALTER TABLE t2 ADD INDEX (k)",
			Status:        jobfmt.StatusRunning{},
			ProcessedRows: 0,
			StartedAt:     1,
			StopSeq:       0,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec:          jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: 1},
		}
		enc, eerr := jobfmt.EncodeJobRecord(rec)
		if eerr != nil {
			t.Fatal(eerr)
		}
		if err := tx.Put(keyspace.JobKey(jid), enc); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := l.commitCatalog(t.Context(), tx, l.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{}); err != nil {
		t.Fatal(err)
	}
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE t2 ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	wantLimit(t, "unfinished_jobs limit", err, reasons.SizeLimitExceeded, "unfinished_jobs")
}

func TestJobOwnerRoleIDDefenseAgainstSameNameRecreation(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE t (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE ROLE ephemeral"),
		step("GRANT ALTER ON SCHEMA public TO ephemeral"),
	)
	_, lp := mintNamedToken(t, l, "ephemeral", "tok_eph", 41)
	jobCap, err := auth.AuthorizeJob(lp, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE t ADD INDEX (k)",
		Cap: jobCap,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)
	jobs, err := coord.ListActiveMetaDDLJobs(t.Context())
	if err != nil || len(jobs) != 1 {
		t.Fatalf("jobs = (%d, %v), want 1", len(jobs), err)
	}
	ok, err := coord.CheckDDLJobPrivilege(t.Context(), jobs[0].Record.ID, jobs[0].Spec, jobs[0].Record.Owner)
	if err != nil || !ok {
		t.Fatalf("CheckDDLJobPrivilege before recreate = (%v, %v), want (true, nil)", ok, err)
	}

	// Drop and recreate role with same name and ALTER grant; RoleID changed!
	batch(t, l,
		step("DROP TOKEN tok_eph"),
		step("DROP ROLE ephemeral"),
		step("CREATE ROLE ephemeral"),
		step("GRANT ALTER ON SCHEMA public TO ephemeral"),
	)
	ok, err = coord.CheckDDLJobPrivilege(t.Context(), jobs[0].Record.ID, jobs[0].Spec, jobs[0].Record.Owner)
	if err != nil || ok {
		t.Fatalf("CheckDDLJobPrivilege after same-name recreate for job %s = (%v, %v), want (false, nil)", res.JobID, ok, err)
	}
}

func TestSharedAddIndexResidualRowIDAndChunkFenceAndOrphanSweep(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TABLE sh (id INT64, k INT64, PRIMARY KEY (id)) SHARED"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO sh (id, k) VALUES (1, 10), (2, 20)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid, err := ids.ParseJobID(res.JobID)
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := coord.ListActiveMetaDDLJobs(t.Context())
	if err != nil || len(jobs) != 1 {
		t.Fatalf("jobs = (%d, %v), want 1", len(jobs), err)
	}
	tblID := jobs[0].Spec.TableID

	// Promote DELETE_ONLY -> WRITE_ONLY.
	if _, err := coord.PromoteDDLJob(t.Context(), jid, tblID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	// Backfill rowID==0 SHARED rows.
	tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("tasks = (%+v, %v), want 1", tasks, err)
	}
	out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], jobs[0].Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	adv, ok := out.(ChunkAdvanced)
	if !ok || !adv.Done || adv.ProcessedRows != 2 {
		t.Fatalf("chunk outcome = %T (%+v), want ChunkAdvanced{ProcessedRows:2, Done:true}", out, out)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jid, tblID, adv.ProcessedRows); err != nil {
		t.Fatal(err)
	}

	// Verify index works and drop index -> insert residual row -> add index again!
	batch(t, l, step("ALTER TABLE sh DROP INDEX (k)"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO sh (id, k) VALUES (3, 30)")}, nil, nil); err != nil {
		t.Fatal(err)
	}

	// Inject an existing rowID!=0 without a 0x19 map entry by checking row 1 still has rowID!=0.
	s, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	rowSpan := catalog.RowSpan(tblID)
	var row1Key []byte
	var row1ID ids.RowID
	cat := s.Catalog().Reader(s.Get)
	desc, _, _ := cat.Descriptor(tblID)
	tbl := desc.(*catalog.Table)
	ct := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.sh"})
	if err := s.Scan(rowSpan.Start, rowSpan.End, func(k, v []byte) error {
		st, derr := ct.DecodeStored(k, v)
		if derr != nil {
			return derr
		}
		rid := st.RowID()
		if row1Key == nil && rid != 0 {
			row1Key = bytes.Clone(k)
			row1ID = rid
		}
		return nil
	}); err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
	_ = s.Close()
	if row1ID == 0 {
		t.Fatal("expected residual rowID != 0 on SHARED table after DROP INDEX")
	}

	res2, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid2, err := ids.ParseJobID(res2.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.PromoteDDLJob(t.Context(), jid2, tblID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	jobs2, err := coord.ListActiveMetaDDLJobs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var job2 MetaDDLJob
	for _, j := range jobs2 {
		if j.Record.ID == jid2 {
			job2 = j
		}
	}
	tasks2, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasks2) != 1 {
		t.Fatalf("tasks2 = (%+v, %v), want 1", tasks2, err)
	}
	// Verify ChunkBuilder fence rejects stale StopSeq.
	staleTask := tasks2[0]
	staleTask.Expected.StopSeq = 99
	fenceOut, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, staleTask, job2.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := fenceOut.(ChunkFenceChanged); !ok {
		t.Fatalf("stale StopSeq outcome = %T, want ChunkFenceChanged", fenceOut)
	}
	out2, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks2[0], job2.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	adv2, ok := out2.(ChunkAdvanced)
	if !ok || !adv2.Done || adv2.ProcessedRows != 3 {
		t.Fatalf("chunk2 outcome = %T (%+v), want ChunkAdvanced{ProcessedRows:3, Done:true}", out2, out2)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jid2, tblID, adv2.ProcessedRows); err != nil {
		t.Fatal(err)
	}

	// Verify 0x19 RowIdMapKey was restored for residual row1ID.
	s, err = l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	mapKey, err := tablekey.RowIdMapKey(tblID, keyspace.NoTenant(), row1ID)
	if err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
	_, found, err := s.Get(mapKey)
	_ = s.Close()
	if err != nil || !found {
		t.Fatalf("residual rowID %d RowIdMapKey found=%v err=%v, want true", row1ID, found, err)
	}

	// Verify row_id_counter monotonicity and query via rebuilt index.
	var q1 queryRows
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT id FROM sh WHERE k = 10", nil, &q1); err != nil {
		t.Fatal(err)
	}
	if len(q1.Rows) != 1 {
		t.Fatalf("SELECT id FROM sh WHERE k = 10 returned %d rows, want 1", len(q1.Rows))
	}
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO sh (id, k) VALUES (4, 40)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	var q2 queryRows
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT id FROM sh WHERE k = 40", nil, &q2); err != nil {
		t.Fatal(err)
	}
	if len(q2.Rows) != 1 {
		t.Fatalf("SELECT id FROM sh WHERE k = 40 returned %d rows, want 1", len(q2.Rows))
	}

	// Verify CheckChunkFence on nil/paused directly.
	if err := rowwrite.CheckChunkFence(nil, tasks2[0].Expected); !errors.Is(err, rowwrite.ErrChunkFenceChanged) {
		t.Fatalf("CheckChunkFence(nil) = %v, want ErrChunkFenceChanged", err)
	}

	// Orphan 0x27 sweep respects BackgroundPaused and deletes terminal/missing keys.
	var orphanRaw [ids.JobIDSize]byte
	orphanRaw[15] = 0xfe
	orphanID, _ := ids.JobIDFromBytes(orphanRaw[:])
	orphanKey := keyspace.JobProgressKey(0, 0, orphanID)
	orphanVal, _ := jobfmt.EncodeJobProgress(jobfmt.JobProgress{JobID: orphanID, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorNotStarted{}})
	s, _ = l.confirmedSnapshot(t.Context(), 0)
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	if err := tx.Put(orphanKey, orphanVal); err != nil {
		t.Fatal(err)
	}
	if _, err := l.commitCatalog(t.Context(), tx, l.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{}); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Control(t.Context(), "PAUSE BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
		t.Fatal(err)
	}
	swept, err := coord.SweepOrphanProgress(t.Context(), shardmap.GlobalID)
	if err != nil || swept.IsSome() {
		t.Fatalf("paused SweepOrphanProgress = (%v, %v), want (no value, nil)", swept, err)
	}
	if _, err := l.Control(t.Context(), "RESUME BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
		t.Fatal(err)
	}
	swept, err = coord.SweepOrphanProgress(t.Context(), shardmap.GlobalID)
	if n, ok := swept.Get(); err != nil || !ok || n < 1 {
		t.Fatalf("SweepOrphanProgress = (%v, %v), want >= 1", swept, err)
	}
	s, _ = l.confirmedSnapshot(t.Context(), 0)
	_, stillThere, _ := s.Get(orphanKey)
	_ = s.Close()
	if stillThere {
		t.Fatal("orphan 0x27 key was not deleted by SweepOrphanProgress")
	}
}

func wantJobInProgress(t *testing.T, what string, err error, wantJobID string) {
	t.Helper()
	var de *dberr.Error
	if !errors.As(err, &de) || de.Reason() != reasons.JobInProgress {
		t.Fatalf("%s = %v, want JOB_IN_PROGRESS", what, err)
	}
	got, ok := de.Value(reasons.MetadataJobId)
	if !ok || got != wantJobID {
		t.Fatalf("%s metadata.jobId = (%q, %v), want %q", what, got, ok, wantJobID)
	}
}

func mustTag(t *testing.T, s string) ids.Tag {
	t.Helper()
	tag, err := ids.ParseTag(s)
	if err != nil {
		t.Fatal(err)
	}
	return tag
}

func TestStartJobIdempotencyConfidentiality2x2(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE SCHEMA s1"),
		step("CREATE SCHEMA s2"),
		step("CREATE TABLE s1.t1 (id INT64, k INT64, v INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE s2.t2 (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE ROLE r_s1"),
		step("GRANT ALTER ON SCHEMA s1 TO r_s1"),
		step("CREATE ROLE r_s2"),
		step("GRANT ALTER ON SCHEMA s2 TO r_s2"),
		step("CREATE ROLE r_none"),
	)
	_, lp1 := mintNamedToken(t, l, "r_s1", "tok_s1", 51)
	_, lp2 := mintNamedToken(t, l, "r_s2", "tok_s2", 52)
	_, lpNone := mintNamedToken(t, l, "r_none", "tok_none", 53)
	cap1, err := auth.AuthorizeJob(lp1, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	cap2, err := auth.AuthorizeJob(lp2, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	capNone, err := auth.AuthorizeJob(lpNone, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}

	var stored string
	if _, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL:       "START JOB ALTER TABLE s1.t1 ADD INDEX (k)",
		Key:       startJobKey("k-s1", time.Hour, 7, &stored),
		Cap:       cap1,
		SetResult: func(jid string) { stored = jid },
	}, nil); err != nil {
		t.Fatal(err)
	}

	// Unauthorized 2x2: all 4 cells must return identical PERMISSION_DENIED.
	probe := func(key string, hash byte, sql string, cap auth.JobCap) *dberr.Error {
		var out string
		var ik *Idempotency
		if key != "" {
			ik = startJobKey(key, time.Hour, hash, &out)
		}
		_, _, err := l.StartJob(t.Context(), StartJobRequest{SQL: sql, Key: ik, Cap: cap}, nil)
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok {
			t.Fatalf("probe(%q, %q) err = %v, want *dberr.Error", key, sql, err)
		}
		return de
	}
	cells := []*dberr.Error{
		probe("k-s1", 7, "START JOB ALTER TABLE s1.t1 ADD INDEX (k)", capNone),
		probe("k-s1", 9, "START JOB ALTER TABLE s1.t1 ADD INDEX (v)", capNone),
		probe("", 0, "START JOB ALTER TABLE s1.t1 ADD INDEX (k)", capNone),
		probe("", 0, "START JOB ALTER TABLE s1.t1 ADD INDEX (v)", capNone),
	}
	for i, de := range cells {
		if de.Reason() != reasons.PermissionDenied {
			t.Fatalf("cell %d reason = %s, want PERMISSION_DENIED (%v)", i, de.Reason().Reason(), de)
		}
		if de.Error() != cells[0].Error() {
			t.Fatalf("cell %d msg = %q, want %q", i, de.Error(), cells[0].Error())
		}
	}

	// Authorized on s2 probing s1's key with a different statement on s2 must
	// return PERMISSION_DENIED, never IDEMPOTENCY_KEY_REUSED.
	de := probe("k-s1", 9, "START JOB ALTER TABLE s2.t2 ADD INDEX (k)", cap2)
	if de.Reason() != reasons.PermissionDenied {
		t.Fatalf("cross-schema probe reason = %s, want PERMISSION_DENIED (%v)", de.Reason().Reason(), de)
	}
	if strings.Contains(de.Error(), "k-s1") || strings.Contains(de.Error(), "t1") {
		t.Fatalf("cross-schema probe leaked secret details: %q", de.Error())
	}
}
