package queryprocessor

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/joblease"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

type hookBarrierRouter struct {
	ShardRouter
	hookJob ids.JobID
	hook    func()
	done    bool
}

func (r *hookBarrierRouter) AwaitJobStopBarrier(ctx context.Context, target StopBarrierTarget, lsn logentry.LSN) error {
	if so, ok := target.(StopOneJob); ok && so.JobID == r.hookJob && !r.done && r.hook != nil {
		r.done = true
		r.hook()
	}
	return r.ShardRouter.AwaitJobStopBarrier(ctx, target, lsn)
}

type recordingCatchUpRouter struct {
	ShardRouter
	calls []struct {
		minVer logentry.LSN
		shards []ids.ShardID
	}
}

func (r *recordingCatchUpRouter) CatchUpCatalog(ctx context.Context, minVer logentry.LSN, shardIDs ...ids.ShardID) error {
	r.calls = append(r.calls, struct {
		minVer logentry.LSN
		shards []ids.ShardID
	}{minVer: minVer, shards: slices.Clone(shardIDs)})
	return r.ShardRouter.CatchUpCatalog(ctx, minVer, shardIDs...)
}

func readJobRecordTest(t *testing.T, l *Processor, j ids.JobID) jobfmt.JobRecord {
	t.Helper()
	v, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	raw, found, err := v.Get(keyspace.JobKey(j))
	if err != nil || !found {
		t.Fatalf("job record %s missing: found=%v err=%v", j, found, err)
	}
	rec, err := jobfmt.DecodeJobRecord(raw)
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

func setupCrossR1Tables(t *testing.T, clk clock.Clock, tables ...string) *Processor {
	t.Helper()
	l := newEnv(t, true).start(t, clk)
	batch(t, l, step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE SCHEMA sc"))
	tn1, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	for _, tb := range tables {
		batch(t, l, step("CREATE TABLE "+tb+" (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
		if _, err := l.ExecuteTx(t.Context(), tn1, []Step{step("INSERT INTO " + tb + " (id, v) VALUES (1, 1), (2, 1), (3, 1)")}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	return l
}

func startCrossUpdate(t *testing.T, l *Processor, tb string) ids.JobID {
	t.Helper()
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT UPDATE " + tb + " SET v = v + 1",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return parseJobIDTest(t, res.JobID)
}

func commitKVOnAdj(t *testing.T, p *Processor, adj Adjudicator, puts ...logentry.TablePut) {
	t.Helper()
	s, err := p.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	tx := p.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	for _, put := range puts {
		if err := tx.Put(put.Key, put.Value); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := p.commitCatalog(t.Context(), tx, adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{}); err != nil {
		t.Fatal(err)
	}
}

func findTenantWithBucketPred(tt ids.TenantTypeID, pred func(uint16) bool) (string, uint16) {
	for i := range 20000 {
		cand := fmt.Sprintf("tn_%05d", i)
		b := keyspace.BucketOf(tt, cand)
		if pred(b) {
			return cand, b
		}
	}
	return "", 0
}

func TestCrossTenantDMLKillResumeBetweenFoldAndFinalize(t *testing.T) {
	for _, tc := range []struct {
		name    string
		rePause bool
	}{
		{name: "resume_running", rePause: false},
		{name: "resume_then_repause", rePause: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
			j := startCrossUpdate(t, l, "a")
			coord := NewJobCoordinator(l)
			folded, err := pauseAndFoldCrossTenantDML(coord, t.Context(), j)
			if err != nil {
				t.Fatal(err)
			}
			if !folded.found || folded.processed != 0 || folded.stopSeq != 1 {
				t.Fatalf("initial fold = %+v, want found=true processed=0 stopSeq=1", folded)
			}
			if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("RESUME JOB '%s'", j), nil, internalcap.MintLoopbackJob()); err != nil {
				t.Fatal(err)
			}
			n := runCrossJobToCompletion(t, coord, shardmap.GlobalID, j, 1)
			if n != 3 {
				t.Fatalf("processed after resume = %d, want 3", n)
			}
			if tc.rePause {
				if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("PAUSE JOB '%s'", j), nil, internalcap.MintLoopbackJob()); err != nil {
					t.Fatal(err)
				}
			}
			parsed, err := parse(fmt.Sprintf("KILL JOB '%s'", j), statements.RpcControlJob, tenant.Key{}, nil, false)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := finalizeKillCrossTenantDML(t.Context(), l, parsed, tenant.Key{}, internalcap.MintLoopbackJob(), j, nil, true, folded); err != nil {
				t.Fatalf("finalizeKillCrossTenantDML: %v", err)
			}
			rec := readJobRecordTest(t, l, j)
			if rec.State() != jobfmt.JobStateKilled || rec.ProcessedRows != 3 {
				t.Fatalf("after finalize: state=%s processed_rows=%d, want KILLED processed_rows=3", rec.State(), rec.ProcessedRows)
			}
		})
	}
}

func TestCrossTenantDMLDropResumeBetweenFoldAndCommit(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "sc.a", "sc.b")
	ja := startCrossUpdate(t, l, "sc.a")
	jb := startCrossUpdate(t, l, "sc.b")
	coord := NewJobCoordinator(l)
	var processed uint64
	hr := &hookBarrierRouter{
		ShardRouter: l.router,
		hookJob:     jb,
		hook: func() {
			if readJobRecordTest(t, l, ja).State() != jobfmt.JobStatePaused {
				return
			}
			if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("RESUME JOB '%s'", ja), nil, internalcap.MintLoopbackJob()); err != nil {
				t.Fatal(err)
			}
			processed = runCrossJobToCompletion(t, coord, shardmap.GlobalID, ja, 1)
		},
	}
	l.router = hr
	batch(t, l, step("DROP SCHEMA sc CASCADE"))
	recA := readJobRecordTest(t, l, ja)
	if processed != 3 || recA.State() != jobfmt.JobStateKilled || recA.ProcessedRows != 3 {
		t.Fatalf("ja after DROP SCHEMA CASCADE: ran=%d state=%s processed=%d, want 3 KILLED 3", processed, recA.State(), recA.ProcessedRows)
	}
	recB := readJobRecordTest(t, l, jb)
	if recB.State() != jobfmt.JobStateKilled || recB.ProcessedRows != 0 {
		t.Fatalf("jb after DROP SCHEMA CASCADE: state=%s processed=%d, want KILLED 0", recB.State(), recB.ProcessedRows)
	}
}

func TestCrossTenantDMLDryRunDropCascade(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
	j := startCrossUpdate(t, l, "a")
	_, _, err := l.ExecuteBatch(t.Context(), Batch{
		DryRun: true,
		Steps:  []Step{step("DROP TABLE a CASCADE")},
		Auth:   CatalogBatch(internalcap.MintLoopbackCatalogTx()),
	})
	if err != nil {
		t.Fatalf("dry run DROP TABLE CASCADE = %v, want nil", err)
	}
	// Also check killJobsOnDrop does not enqueue a stop in dry-run mode.
	br := &batchRun{dryRun: true, auth: CatalogBatch(internalcap.MintLoopbackCatalogTx())}
	s, serr := l.snapshot(t.Context(), 0, false)
	if serr != nil {
		t.Fatal(serr)
	}
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	var privs []idempotency.PrivilegeEntry
	kerr := killJobsOnDrop(t.Context(), l.auth, tx, br, []ids.JobID{j}, statements.DropTable, &privs)
	_ = tx.Close()
	if kerr != nil || len(br.pendingStopCrossJobs) != 0 {
		t.Fatalf("dry-run killJobsOnDrop = (err=%v, pending=%v), want (nil, empty)", kerr, br.pendingStopCrossJobs)
	}
	rec := readJobRecordTest(t, l, j)
	if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 0 {
		t.Fatalf("dry run changed job: state=%s stop_seq=%d, want RUNNING 0", rec.State(), rec.StopSeq)
	}
}

func TestCrossTenantDMLFailedDropDoesNotPauseJob(t *testing.T) {
	t.Run("missing_table_in_later_step", func(t *testing.T) {
		l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
		j := startCrossUpdate(t, l, "a")
		_, _, err := l.ExecuteBatch(t.Context(), Batch{
			Steps: []Step{step("DROP TABLE a CASCADE"), step("DROP TABLE nope")},
			Auth:  CatalogBatch(internalcap.MintLoopbackCatalogTx()),
		})
		wantReason(t, "failed DROP batch", err, reasons.ObjectNotFound)
		rec := readJobRecordTest(t, l, j)
		if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 0 {
			t.Fatalf("failed DROP moved job to state=%s stop_seq=%d, want RUNNING 0", rec.State(), rec.StopSeq)
		}
	})

	t.Run("non_admin_denied_on_later_migration_job", func(t *testing.T) {
		l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a", "b")
		batch(t, l,
			step("CREATE ROLE r_drop"),
			step("GRANT DROP ON SCHEMA public TO r_drop"),
			step("GRANT SELECT, UPDATE, DELETE, JOB ON TABLE a TO r_drop"),
			step("GRANT SELECT, UPDATE, DELETE, JOB ON TABLE b TO r_drop"),
		)
		ja := startCrossUpdate(t, l, "a")
		jb := startCrossUpdate(t, l, "b")
		// Mark jb as migration-owned so dropping b requires admin.
		recB := readJobRecordTest(t, l, jb)
		recB.Owner.Origin = jobfmt.OriginMigration{Version: 1}
		encB, err := jobfmt.EncodeJobRecord(recB)
		if err != nil {
			t.Fatal(err)
		}
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.JobKey(jb), Value: encB})
		_, lp := mintNamedToken(t, l, "r_drop", "t_drop", 41)
		dropCap, err := auth.AuthorizeCatalogTx(lp)
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = l.ExecuteBatch(t.Context(), Batch{
			Steps: []Step{step("DROP TABLE a CASCADE"), step("DROP TABLE b CASCADE")},
			Auth:  CatalogBatch(dropCap),
		})
		wantReason(t, "non-admin DROP migration job", err, reasons.PermissionDenied)
		recA := readJobRecordTest(t, l, ja)
		if recA.State() != jobfmt.JobStateRunning || recA.StopSeq != 0 {
			t.Fatalf("denied DROP batch moved ja to state=%s stop_seq=%d, want RUNNING 0", recA.State(), recA.StopSeq)
		}
	})

	t.Run("post_pause_reject_resumes_only_batch_paused", func(t *testing.T) {
		l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a", "b")
		ja := startCrossUpdate(t, l, "a")
		jb := startCrossUpdate(t, l, "b")
		// Pre-pause jb before the batch runs.
		if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("PAUSE JOB '%s'", jb), nil, internalcap.MintLoopbackJob()); err != nil {
			t.Fatal(err)
		}
		jbSeq := readJobRecordTest(t, l, jb).StopSeq
		coord := NewJobCoordinator(l)
		fa, err := pauseAndFoldCrossTenantDML(coord, t.Context(), ja)
		if err != nil {
			t.Fatal(err)
		}
		fb, err := pauseAndFoldCrossTenantDML(coord, t.Context(), jb)
		if err != nil {
			t.Fatal(err)
		}
		if !fa.pausedByBatch || fb.pausedByBatch {
			t.Fatalf("pausedByBatch = (ja=%v, jb=%v), want (true, false)", fa.pausedByBatch, fb.pausedByBatch)
		}
		stopped := []stoppedCrossJob{
			{jobID: ja, processed: fa.processed, stopSeq: fa.stopSeq, pausedByBatch: fa.pausedByBatch},
			{jobID: jb, processed: fb.processed, stopSeq: fb.stopSeq, pausedByBatch: fb.pausedByBatch},
		}
		if err := resumePausedCrossJobsOnBatchFail(l, coord, t.Context(), stopped, dberr.New(reasons.PermissionDenied, "denied")); err != nil {
			t.Fatal(err)
		}
		if got := readJobRecordTest(t, l, ja).State(); got != jobfmt.JobStateRunning {
			t.Fatalf("ja state = %s, want RUNNING", got)
		}
		recB := readJobRecordTest(t, l, jb)
		if recB.State() != jobfmt.JobStatePaused || recB.StopSeq != jbSeq {
			t.Fatalf("pre-paused jb changed to state=%s stop_seq=%d, want PAUSED %d", recB.State(), recB.StopSeq, jbSeq)
		}
	})
}

func TestLegacyDDLCursorAtBucketZero(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TABLE a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
	tt := ids.TenantTypeID(tkStringID(t, l))
	tid, targetBucket := findTenantWithBucketPred(tt, func(b uint16) bool { return b > 0 && b >= 512 })
	if tid == "" {
		t.Fatal("no tenant found in bucket >= 512")
	}
	tn, err := tkString(l, tid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{step("INSERT INTO a (id, v) VALUES (1, 1), (2, 1), (3, 1)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE a ADD INDEX (v)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	j := parseJobIDTest(t, res.JobID)
	job := mustSingleDDLJob(t, coord, j)
	if _, perr := coord.PromoteDDLJob(t.Context(), j, job.Spec.TableID, catalog.StageDeleteOnly); perr != nil {
		t.Fatal(perr)
	}
	tbl := mustTable(t, l, "a")
	rk, _, err := (codec.Table{Def: tbl}).EncodeRow([]types.Value{types.StringValue(tid), types.Int64Value(2), types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	_, _, pk2, err := tablekey.DecodeTableRowPrefix(rk, tt)
	if err != nil {
		t.Fatal(err)
	}
	val, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         j,
		StopSeq:       0,
		ProcessedRows: 2,
		Cursor:        jobfmt.CursorAfterRow{TenantID: opt.Some(tid), PrimaryKey: pk2},
	})
	if err != nil {
		t.Fatal(err)
	}
	legacyKey := keyspace.JobProgressKey(tt, 0, j)
	commitDirectKV(t, l, logentry.TablePut{Key: legacyKey, Value: val})

	// Multi-shard slice that does not own bucket 0 must still detect the legacy record.
	var upperOwned []uint16
	for b := uint16(512); b < keyspace.BucketCount; b++ {
		upperOwned = append(upperOwned, b)
	}
	vCheck, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	w, werr := nextBucketWork(shardmap.GlobalID, vCheck.Scan, upperOwned, tbl.ID, tt, j, true)
	_ = vCheck.Close()
	if werr != nil {
		t.Fatal(werr)
	}
	rw, ok := w.(bucketWorkResumeTenant)
	if !ok || rw.bucket != targetBucket || !bytes.Equal(rw.legacyMoveFromKey, legacyKey) || rw.legacyDoneThrough != targetBucket-1 {
		t.Fatalf("upper-shard nextBucketWork = %#v, want resume bucket=%d moving from bucket 0", w, targetBucket)
	}

	hdr, _ := tbl.PendingHeader(j)
	task := PendingDDLTask{TableID: tbl.ID, JobID: j, TenantTypeID: tt, Target: BackfillIndexTarget{IndexID: tbl.MaxIndexID}, Expected: hdr}
	for range 50 {
		out, cerr := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, task, job.Record.Owner, 100, false)
		if cerr != nil {
			t.Fatal(cerr)
		}
		if adv, ok := out.(ChunkAdvanced); !ok || adv.Done {
			break
		}
	}
	p, _, err := coord.ReadShardProgress(t.Context(), shardmap.GlobalID, tt, j)
	if err != nil {
		t.Fatal(err)
	}
	if p.ProcessedRows != 3 {
		t.Fatalf("ADD INDEX over 3 rows resumed from legacy bucket-0 cursor reports processed_rows=%d, want 3", p.ProcessedRows)
	}
	v, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	raw0, found0, err := v.Get(legacyKey)
	if err != nil || !found0 {
		t.Fatalf("bucket 0 entry missing: found=%v err=%v", found0, err)
	}
	p0, err := jobfmt.DecodeJobProgress(raw0)
	if err != nil {
		t.Fatal(err)
	}
	done0, ok := p0.Cursor.(jobfmt.CursorBucketDone)
	if !ok || done0.ThroughBucket != targetBucket-1 || p0.ProcessedRows != 0 {
		t.Fatalf("migrated bucket-0 progress = %+v, want CursorBucketDone{%d} processed=0", p0, targetBucket-1)
	}
}

func TestCrossTenantDMLKillPausesFirstFoldsAndLogsStateChange(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
	var logBuf bytes.Buffer
	l.logger = logging.New(&logBuf, slog.LevelInfo)
	j := startCrossUpdate(t, l, "a")
	coord := NewJobCoordinator(l)
	for range 50 {
		tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil {
			t.Fatal(err)
		}
		out, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1, CrossTenantChunkHooks{})
		if err != nil {
			t.Fatal(err)
		}
		adv, ok := out.(DMLChunkAdvanced)
		if !ok {
			t.Fatalf("chunk outcome = %#v, want DMLChunkAdvanced", out)
		}
		if adv.ProcessedRows == 2 {
			break
		}
	}
	recRouter := &recordingBarrierRouter{ShardRouter: l.router}
	l.router = recRouter
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("KILL JOB '%s'", j), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	var seqs []uint64
	for _, call := range recRouter.take() {
		if so, ok := call.target.(StopOneJob); ok && so.JobID == j {
			seqs = append(seqs, so.StopSeq)
		}
	}
	if len(seqs) < 2 || seqs[0] == math.MaxUint64 || seqs[len(seqs)-1] != math.MaxUint64 {
		t.Fatalf("KILL barrier StopSeqs = %v, want [<MaxUint64, ..., MaxUint64]", seqs)
	}
	rec := readJobRecordTest(t, l, j)
	if rec.State() != jobfmt.JobStateKilled || rec.ProcessedRows != 2 {
		t.Fatalf("after KILL: state=%s processed_rows=%d, want KILLED processed_rows=2", rec.State(), rec.ProcessedRows)
	}
	logs := logBuf.String()
	if !strings.Contains(logs, `"event":"job_state_changed"`) || !strings.Contains(logs, `"state":"PAUSED"`) {
		t.Fatalf("expected job_state_changed PAUSED log on pause before KILL, got:\n%s", logs)
	}
}

func TestCrossTenantDMLFrozenNowReservationAndFinalizeGuard(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE t (tn tk_string, id INT64, ts TIMESTAMP, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	tn1, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.ExecuteTx(t.Context(), tn1, []Step{
		step("INSERT INTO t (id, ts, v) VALUES (1, TIMESTAMP '2020-01-01T00:00:00Z', 1), (2, TIMESTAMP '2020-01-01T00:00:00Z', 1)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT UPDATE t SET ts = NOW(), v = 2",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	j := parseJobIDTest(t, res.JobID)
	dmlSpec := readJobRecordTest(t, l, j).Spec.(jobfmt.DMLJobSpec)
	wantTS, ok := timeval.TimestampFromMicros(int64(dmlSpec.FrozenNow))
	if !ok {
		t.Fatalf("invalid FrozenNow %d", dmlSpec.FrozenNow)
	}

	// Advance clock by 2 hours before executing chunks; NOW() must remain FrozenNow.
	if _, err := clk.Advance(2 * time.Hour); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)
	for range 50 {
		tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil {
			t.Fatal(err)
		}
		out, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1, CrossTenantChunkHooks{})
		if err != nil {
			t.Fatal(err)
		}
		adv, ok := out.(DMLChunkAdvanced)
		if !ok {
			t.Fatalf("chunk = %#v, want DMLChunkAdvanced", out)
		}
		if adv.ProcessedRows >= 1 {
			break
		}
	}
	rows := &queryRows{}
	if err := l.Query(t.Context(), tn1, "SELECT ts FROM t WHERE id = 1", nil, rows); err != nil {
		t.Fatal(err)
	}
	if len(rows.Rows) != 1 || rows.Rows[0][0].AsTimestamp() != wantTS {
		t.Fatalf("stored ts = %v, want frozen %v", rows.Rows, wantTS)
	}

	// PAUSE must mark Table.DMLReservation.Paused=true and Finalize must refuse PAUSED.
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("PAUSE JOB '%s'", j), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	recP := readJobRecordTest(t, l, j)
	slotP, hasP := mustTable(t, l, "t").DMLReservation.Get()
	if !hasP || !slotP.Paused || slotP.StopSeq != recP.StopSeq {
		t.Fatalf("reservation after PAUSE = (%+v, %v), want Paused=true StopSeq=%d", slotP, hasP, recP.StopSeq)
	}
	finPaused, err := coord.FinalizeCrossTenantDMLJob(t.Context(), j, dmlSpec.TargetTableID, 1)
	if err != nil || !finPaused.Paused || finPaused.Done {
		t.Fatalf("Finalize while PAUSED = (%+v, %v), want Paused=true Done=false", finPaused, err)
	}
	if readJobRecordTest(t, l, j).State() != jobfmt.JobStatePaused {
		t.Fatal("Finalize transitioned PAUSED job")
	}

	// RESUME, fence t1, run chunk -> FAILED must mark Table.DMLReservation.Paused=true.
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("RESUME JOB '%s'", j), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	tok := testFenceToken(t, 5)
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		Tenant: tn1,
		Fence:  tok,
		Steps:  []Step{step("FENCE TENANT")},
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatal(err)
	}
	tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1, CrossTenantChunkHooks{}); err != nil || out != (DMLChunkFailed{Reason: reasons.TenantFenced}) {
		t.Fatalf("fenced chunk = (%#v, %v), want DMLChunkFailed{TENANT_FENCED}", out, err)
	}
	recF := readJobRecordTest(t, l, j)
	slotF, hasF := mustTable(t, l, "t").DMLReservation.Get()
	if !hasF || !slotF.Paused || slotF.StopSeq != recF.StopSeq {
		t.Fatalf("reservation after FAILED = (%+v, %v), want Paused=true StopSeq=%d", slotF, hasF, recF.StopSeq)
	}
}

func TestCrossTenantDMLChunkGuardsStatsCleanupAndErrors(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
	spy := &spyStatsRecorder{}
	l.stats = spy
	batch(t, l,
		step("CREATE TABLE ref (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE ROLE r_ct"),
		step("GRANT SELECT, UPDATE, JOB ON TABLE a TO r_ct"),
		step("GRANT SELECT ON TABLE ref TO r_ct"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_ct"),
	)
	tn1, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	tt := ids.TenantTypeID(tkStringID(t, l))
	if _, err := l.ExecuteTx(t.Context(), tn1, []Step{step("INSERT INTO ref (id) VALUES (1), (2), (3)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)
	tblA := mustTable(t, l, "a")

	// 1. Subquery SELECT revoke fails PERMISSION_DENIED with FailedTenant=None.
	ctCap := makeTokenJobCap(t, l, "r_ct", "t_ct", 51, tenant.Key{})
	res1, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT UPDATE a SET v = 10 WHERE id IN (SELECT id FROM ref)",
		Cap: ctCap,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	j1 := parseJobIDTest(t, res1.JobID)
	batch(t, l, step("REVOKE SELECT ON TABLE ref FROM r_ct"))
	tasks, _ := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
	if out, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 10, CrossTenantChunkHooks{}); err != nil || out != (DMLChunkFailed{Reason: reasons.PermissionDenied}) {
		t.Fatalf("after REVOKE subquery SELECT = (%#v, %v), want PERMISSION_DENIED", out, err)
	}
	if readJobRecordTest(t, l, j1).Status.(jobfmt.StatusFailed).FailedTenant.IsSome() {
		t.Fatal("subquery privilege failure must leave FailedTenant None")
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("KILL JOB '%s'", j1), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}

	// 2. Stats committed, 0x2b(0x02) deleted on tenant end, 0x2b(0x01) deleted on finalize.
	j2 := startCrossUpdate(t, l, "a")
	spy.mu.Lock()
	spy.tenantTxs = nil
	spy.mu.Unlock()
	for range 50 {
		tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil {
			t.Fatal(err)
		}
		out, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1, CrossTenantChunkHooks{})
		if err != nil {
			t.Fatal(err)
		}
		adv, ok := out.(DMLChunkAdvanced)
		if !ok {
			t.Fatalf("chunk = %#v, want Advanced", out)
		}
		if adv.ProcessedRows >= 1 {
			break
		}
	}
	spy.mu.Lock()
	txStats := slices.Clone(spy.tenantTxs)
	spy.mu.Unlock()
	if len(txStats) == 0 || !slices.ContainsFunc(txStats, func(e TenantTxSample) bool {
		return e.Outcome == TenantTxCommitted && e.ScanBytes > 0 && e.WriteBytes > 0
	}) {
		t.Fatalf("tenant_stats after row chunk = %+v, want at least 1 committed entry with non-zero scan/write bytes", txStats)
	}
	curKey, _ := keyspace.JobRowCursorKey(keyspace.ForTenant(tt, "t1"), j2)
	v1, _ := l.storage.View()
	_, hasCur1, _ := v1.Get(curKey)
	_ = v1.Close()
	if !hasCur1 {
		t.Fatal("expected 0x2b row cursor after non-terminal chunk")
	}
	total := runCrossJobToCompletion(t, coord, shardmap.GlobalID, j2, 10)
	v2, _ := l.storage.View()
	_, hasCur2, _ := v2.Get(curKey)
	_ = v2.Close()
	if hasCur2 {
		t.Fatal("0x2b row cursor was not deleted when tenant finished")
	}
	if _, err := coord.FinalizeCrossTenantDMLJob(t.Context(), j2, tblA.ID, total); err != nil {
		t.Fatal(err)
	}
	payloadKey, _ := keyspace.JobPayloadKey(keyspace.NoTenant(), j2)
	v3, _ := l.storage.View()
	_, hasPayload, _ := v3.Get(payloadKey)
	_ = v3.Close()
	if hasPayload {
		t.Fatal("0x2b payload was not deleted by FinalizeCrossTenantDMLJob")
	}

	// 3. row_chunk_reservation: pausing inside AttachTenant returns DMLChunkStopped.
	j3 := startCrossUpdate(t, l, "a")
	attached := false
	var outStop DMLChunkOutcome
	for range 50 {
		tasks, terr := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
		if terr != nil {
			t.Fatal(terr)
		}
		outStop, err = coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1, CrossTenantChunkHooks{
			AttachTenant: func(keyspace.Tenant) {
				if attached {
					return
				}
				attached = true
				if _, perr := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("PAUSE JOB '%s'", j3), nil, internalcap.MintLoopbackJob()); perr != nil {
					t.Fatal(perr)
				}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if attached {
			break
		}
	}
	if !attached || outStop != (DMLChunkStopped{}) {
		t.Fatalf("pause inside AttachTenant = (attached=%v, %#v), want (true, DMLChunkStopped)", attached, outStop)
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("RESUME JOB '%s'", j3), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}

	// 4. diskfull head check stops chunk as DISK_FULL with FailedTenant=None.
	origDF := l.diskFull
	l.diskFull = func() bool { return true }
	tasks, _ = coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
	outDF, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1, CrossTenantChunkHooks{})
	l.diskFull = origDF
	if err != nil || outDF != (DMLChunkFailed{Reason: reasons.DiskFull}) {
		t.Fatalf("diskfull chunk = (%#v, %v), want DMLChunkFailed{DISK_FULL}", outDF, err)
	}
	if readJobRecordTest(t, l, j3).Status.(jobfmt.StatusFailed).FailedTenant.IsSome() {
		t.Fatal("DISK_FULL must leave FailedTenant None")
	}

	// 5. classifyCrossDMLChunkErr: TX_TOO_LARGE, statement_memory, and DISK_FULL FailedTenant=None.
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("RESUME JOB '%s'", j3), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	rec3 := readJobRecordTest(t, l, j3)
	task3 := CrossTenantDMLTask{TableID: tblA.ID, JobID: j3, TenantTypeID: tt, StopSeq: rec3.StopSeq}
	ftRef := opt.Some(jobfmt.JobTenantRef{TypeID: tt, ID: "t1", TypeName: opt.Some("public.tk_string")})
	if out, err := classifyCrossDMLChunkErr(t.Context(), coord, task3, ftRef, dberr.New(reasons.TxTooLarge, "too large"), 4, nil); err != nil || out != (DMLChunkTooLarge{}) {
		t.Fatalf("TxTooLarge maxRows=4 = (%#v, %v), want DMLChunkTooLarge", out, err)
	}
	if out, err := classifyCrossDMLChunkErr(t.Context(), coord, task3, ftRef, dberr.New(reasons.SizeLimitExceeded, "mem", dberr.Field(reasons.MetadataLimit, "statement_memory")), 4, nil); err != nil || out != (DMLChunkTooLarge{}) {
		t.Fatalf("statement_memory maxRows=4 = (%#v, %v), want DMLChunkTooLarge", out, err)
	}
	if out, err := classifyCrossDMLChunkErr(t.Context(), coord, task3, ftRef, diskfull.Err(dberr.Sprintf("disk full")), 4, nil); err != nil || out != (DMLChunkFailed{Reason: reasons.DiskFull}) {
		t.Fatalf("classified DISK_FULL = (%#v, %v), want DMLChunkFailed{DISK_FULL}", out, err)
	}
	if readJobRecordTest(t, l, j3).Status.(jobfmt.StatusFailed).FailedTenant.IsSome() {
		t.Fatal("classified DISK_FULL must clear FailedTenant")
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("KILL JOB '%s'", j3), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}

	// 6. chunk_hook_gate: adding an ON DELETE EMIT INTO hook on the descriptor fails UNIMPLEMENTED.
	batch(t, l,
		step("CREATE QUEUE q_hook (tn tk_string, id INT64) TENANT KEY (tn)"),
		step("CREATE TABLE h_src (tn tk_string, id INT64, v INT64, PRIMARY KEY (id), ON DELETE EMIT INTO q_hook (id) VALUES (id)) TENANT KEY (tn)"),
	)
	j4 := startCrossUpdate(t, l, "a")
	savedA := mustTable(t, l, "a")
	hSrc := mustTable(t, l, "h_src")
	hookTbl := savedA.Clone()
	hookTbl.OnDeleteEmits = slices.Clone(hSrc.OnDeleteEmits)
	hookTbl.MaxDeleteHookID = hSrc.MaxDeleteHookID
	hookBytes, err := catalog.EncodeDescriptor(hookTbl)
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(hookTbl.ID), Value: hookBytes})
	tasks, _ = coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
	if out, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1, CrossTenantChunkHooks{}); err != nil {
		t.Fatalf("chunk with OnDeleteEmits unexpected error: (%#v, %v)", out, err)
	} else if _, isFailed := out.(DMLChunkFailed); isFailed {
		t.Fatalf("chunk with OnDeleteEmits failed unexpectedly: %#v", out)
	}
	// Restore clean descriptor before killing and testing target_id_check.
	cleanBytes, err := catalog.EncodeDescriptor(savedA)
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(tblA.ID), Value: cleanBytes})
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("KILL JOB '%s'", j4), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}

	// 7. target_id_check: renaming target table and recreating a new table with the same name fails OBJECT_NOT_FOUND.
	j5 := startCrossUpdate(t, l, "a")
	batch(t, l,
		step("ALTER TABLE a RENAME TO a_old"),
		step("CREATE TABLE a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	tasks, _ = coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
	if out, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1, CrossTenantChunkHooks{}); err != nil || out != (DMLChunkFailed{Reason: reasons.ObjectNotFound}) {
		t.Fatalf("after target rename+recreate = (%#v, %v), want OBJECT_NOT_FOUND", out, err)
	}
	if readJobRecordTest(t, l, j5).Status.(jobfmt.StatusFailed).FailedTenant.IsSome() {
		t.Fatal("target identity mismatch must leave FailedTenant None")
	}
}

func TestCrossTenantDMLGapAndEmptySpanConflict(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TABLE a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
	tt := ids.TenantTypeID(tkStringID(t, l))
	// Find two tenants in the same bucket b > 0 ordered tLo < tHi.
	var bTarget uint16
	var tLo, tHi string
	byB := map[uint16][]string{}
	for i := range 20000 {
		cand := fmt.Sprintf("g_%05d", i)
		b := keyspace.BucketOf(tt, cand)
		if b == 0 {
			continue
		}
		byB[b] = append(byB[b], cand)
		if len(byB[b]) == 2 {
			bTarget = b
			s := byB[b]
			slices.Sort(s)
			tLo, tHi = s[0], s[1]
			break
		}
	}
	if tLo == "" || tHi == "" {
		t.Fatal("could not find two tenants sharing a non-zero bucket")
	}
	tEmpty, _ := findTenantWithBucketPred(tt, func(b uint16) bool { return b < bTarget })
	if tEmpty == "" {
		t.Fatal("could not find tenant in bucket < bTarget")
	}
	tnHi, _ := tkString(l, tHi)
	if _, err := l.ExecuteTx(t.Context(), tnHi, []Step{step("INSERT INTO a (id, v) VALUES (1, 1)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	tbl := mustTable(t, l, "a")
	ct := codec.Table{Def: tbl}
	emptyRK, emptyRV, err := ct.EncodeRow([]types.Value{types.StringValue(tEmpty), types.Int64Value(1), types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	gapRK, gapRV, err := ct.EncodeRow([]types.Value{types.StringValue(tLo), types.Int64Value(1), types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	j := startCrossUpdate(t, l, "a")
	coord := NewJobCoordinator(l)
	origAdj := l.adj.(*testAdjudicator)

	// 1. Concurrent insert into the empty bucket span [0, bTarget-1] must conflict.
	injectedEmpty := false
	hookAdj := &commitHookAdjudicator{
		testAdjudicator: origAdj,
		beforeCommit: func() {
			if !injectedEmpty {
				injectedEmpty = true
				commitKVOnAdj(t, l, origAdj, logentry.TablePut{Key: emptyRK, Value: emptyRV})
			}
		},
	}
	l.adj = hookAdj
	tasks, _ := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
	outEmpty, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1, CrossTenantChunkHooks{})
	l.adj = origAdj
	if err != nil {
		t.Fatal(err)
	}
	if _, isConf := outEmpty.(DMLChunkConflict); !isConf || !injectedEmpty {
		t.Fatalf("empty span race = (%#v, injected=%v), want DMLChunkConflict", outEmpty, injectedEmpty)
	}

	// Mark buckets strictly before bTarget done so the next chunk starts tHi and reads the gap [bucketStart, tHi).
	if bTarget > 0 {
		doneVal, eerr := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
			JobID:         j,
			StopSeq:       0,
			ProcessedRows: 0,
			Cursor:        jobfmt.CursorBucketDone{ThroughBucket: bTarget - 1},
		})
		if eerr != nil {
			t.Fatal(eerr)
		}
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.JobProgressKey(tt, 0, j), Value: doneVal})
	}
	injectedGap := false
	hookAdj = &commitHookAdjudicator{
		testAdjudicator: origAdj,
		beforeCommit: func() {
			if !injectedGap {
				injectedGap = true
				commitKVOnAdj(t, l, origAdj, logentry.TablePut{Key: gapRK, Value: gapRV})
			}
		},
	}
	l.adj = hookAdj
	tasks, _ = coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
	outGap, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1, CrossTenantChunkHooks{})
	l.adj = origAdj
	if err != nil {
		t.Fatal(err)
	}
	if _, isConf := outGap.(DMLChunkConflict); !isConf || !injectedGap {
		t.Fatalf("gap race = (%#v, injected=%v), want DMLChunkConflict", outGap, injectedGap)
	}
}

func TestCrossTenantDMLMultiShardBucketsResumeCatchupAndFailSumErr(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE ms_ct (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	metaProc := e.query
	d0 := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	d1 := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	s0 := e.router.dataShards[0]
	s1 := e.router.dataShards[1]
	catchRouter := &recordingCatchUpRouter{
		ShardRouter: &twoJobRouter{
			ShardRouter: e.router,
			meta:        procShard{Shard: e.router.meta, proc: metaProc},
			global:      procShard{Shard: e.router.global, proc: metaProc},
			data: []Shard{
				procShard{Shard: s0, proc: d0},
				procShard{Shard: s1, proc: d1},
			},
		},
	}
	d0.leases = joblease.NewTracker(s0.ID(), false, metaLeaseClient{router: catchRouter}, openLeaseView(d0), nil)
	d1.leases = joblease.NewTracker(s1.ID(), false, metaLeaseClient{router: catchRouter}, openLeaseView(d1), nil)
	metaProc.router = catchRouter
	defer func() { metaProc.router = e.router }()

	tt := ids.TenantTypeID(tkStringID(t, metaProc))
	sm, err := shardMapOf(metaProc)
	if err != nil {
		t.Fatal(err)
	}
	owned0 := ownedBuckets(true, sm, s0.ID(), tt)
	owned1 := ownedBuckets(true, sm, s1.ID(), tt)
	if len(owned0) == 0 || len(owned1) == 0 || len(owned0) >= keyspace.BucketCount || len(owned1) >= keyspace.BucketCount {
		t.Fatalf("unexpected multi-shard bucket split: len0=%d len1=%d", len(owned0), len(owned1))
	}
	if len(owned0) == 1 {
		t.Fatal("expected shard 0 to own more than 1 bucket")
	}
	firstB, lastB := owned0[0], owned0[len(owned0)-1]
	if isShardFinishedAfter(nil, owned0, firstB, firstB) {
		t.Fatalf("shard with buckets [%d..%d] must not be done after only bucket %d", firstB, lastB, firstB)
	}
	if !isShardFinishedAfter(nil, owned0, firstB, lastB) {
		t.Fatalf("shard with buckets [%d..%d] must be done after finishing through %d", firstB, lastB, lastB)
	}
	entriesExceptFirst := []bucketProgressEntry{{
		bucket: firstB + 1,
		prog:   jobfmt.JobProgress{JobID: ids.JobID{}, StopSeq: 0, ProcessedRows: 1, Cursor: jobfmt.CursorBucketDone{ThroughBucket: lastB}},
	}}
	if _, allDone, _, _ := summarizeShardProgress(owned0, entriesExceptFirst); allDone {
		t.Fatalf("summarizeShardProgress reported allDone=true while first owned bucket %d is incomplete", firstB)
	}
	entriesExceptLast := []bucketProgressEntry{{
		bucket: firstB,
		prog:   jobfmt.JobProgress{JobID: ids.JobID{}, StopSeq: 0, ProcessedRows: 1, Cursor: jobfmt.CursorBucketDone{ThroughBucket: lastB - 1}},
	}}
	if _, allDone, _, _ := summarizeShardProgress(owned0, entriesExceptLast); allDone {
		t.Fatalf("summarizeShardProgress reported allDone=true while last owned bucket %d is incomplete", lastB)
	}
	entriesAll := []bucketProgressEntry{{
		bucket: firstB,
		prog:   jobfmt.JobProgress{JobID: ids.JobID{}, StopSeq: 0, ProcessedRows: 1, Cursor: jobfmt.CursorBucketDone{ThroughBucket: lastB}},
	}}
	if _, allDone, _, _ := summarizeShardProgress(owned0, entriesAll); !allDone {
		t.Fatalf("summarizeShardProgress reported allDone=false after finishing through %d", lastB)
	}

	// RESUME must wait for CatchUpCatalog on all data shards.
	j := startCrossUpdate(t, metaProc, "ms_ct")
	if _, err := metaProc.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("PAUSE JOB '%s'", j), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	catchRouter.calls = nil
	if _, err := metaProc.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("RESUME JOB '%s'", j), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	if len(catchRouter.calls) == 0 {
		t.Fatal("RESUME cross-tenant DML job did not call CatchUpCatalog on data shards")
	}
	lastCall := catchRouter.calls[len(catchRouter.calls)-1]
	if !slices.Contains(lastCall.shards, s0.ID()) || !slices.Contains(lastCall.shards, s1.ID()) {
		t.Fatalf("RESUME CatchUpCatalog shards = %v, want both %s and %s", lastCall.shards, s0.ID(), s1.ID())
	}

	// L2: failCrossTenantDMLJobOnce must return sumCrossTenantProgress error instead of dropping it,
	// and failCrossTenantDMLJob must leave the job RUNNING (returning DMLChunkNotLeader).
	noLeaderRouter := &twoJobRouter{
		ShardRouter: e.router,
		meta:        procShard{Shard: e.router.meta, proc: metaProc},
		global:      procShard{Shard: e.router.global, proc: metaProc},
		data:        []Shard{procShard{Shard: s0, proc: d0}, procShard{Shard: s1, proc: nil}},
	}
	metaProc.router = noLeaderRouter
	rec := readJobRecordTest(t, metaProc, j)
	if _, _, _, err := failCrossTenantDMLJobOnce(NewJobCoordinator(metaProc), t.Context(), j, rec.StopSeq, reasons.InvalidValue, "boom", opt.None[jobfmt.JobTenantRef](), 0); err == nil {
		t.Fatal("failCrossTenantDMLJobOnce swallowed sumCrossTenantProgress error, want LeaderUnavailable")
	} else {
		wantReason(t, "failCrossTenantDMLJobOnce missing shard leader", err, reasons.LeaderUnavailable)
	}
	if out, err := NewJobCoordinator(metaProc).failCrossTenantDMLJob(t.Context(), j, rec.StopSeq, reasons.InvalidValue, "boom", opt.None[jobfmt.JobTenantRef]()); err != nil || out != (DMLChunkNotLeader{}) {
		t.Fatalf("failCrossTenantDMLJob with missing shard leader = (%#v, %v), want (DMLChunkNotLeader{}, nil)", out, err)
	}
	if got := readJobRecordTest(t, metaProc, j).State(); got != jobfmt.JobStateRunning {
		t.Fatalf("job state after failed progress sum = %s, want RUNNING", got)
	}
}
