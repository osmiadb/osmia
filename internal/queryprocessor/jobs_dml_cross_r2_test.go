package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/joblease"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// r2Router runs hook at the first stop barrier of hookJob and returns its error.
type r2Router struct {
	ShardRouter
	hookJob ids.JobID
	hook    func() error
	done    bool
}

func (r *r2Router) AwaitJobStopBarrier(ctx context.Context, target StopBarrierTarget, lsn logentry.LSN) error {
	if so, ok := target.(StopOneJob); ok && so.JobID == r.hookJob && !r.done {
		r.done = true
		if err := r.hook(); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return r.ShardRouter.AwaitJobStopBarrier(ctx, target, lsn)
}

func r2Ctl(t *testing.T, l *Processor, op string, j ids.JobID) {
	t.Helper()
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("%s JOB '%s'", op, j), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
}

func r2Drop(ctx context.Context, l *Processor, sqls ...string) error {
	steps := make([]Step, len(sqls))
	for i, s := range sqls {
		steps[i] = step(s)
	}
	_, _, err := l.ExecuteBatch(ctx, Batch{Steps: steps, Auth: CatalogBatch(internalcap.MintLoopbackCatalogTx())})
	return err
}

type multiError interface {
	error
	Unwrap() []error
}

func hasDBReason(err error, want reasons.Error) bool {
	if err == nil {
		return false
	}
	if de, ok := errors.AsType[*dberr.Error](err); ok && de.Reason() == want {
		return true
	}
	if multi, ok := errors.AsType[multiError](err); ok {
		for _, sub := range multi.Unwrap() {
			if hasDBReason(sub, want) {
				return true
			}
		}
		return false
	}
	return false
}

// The client goes away while DROP waits for the stop barrier.
func TestR2DropCancelledInBarrier(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
	j := startCrossUpdate(t, l, "a")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error { cancel(); return nil }}
	err := r2Drop(ctx, l, "DROP TABLE a CASCADE")
	rec := readJobRecordTest(t, l, j)
	if !errors.Is(err, context.Canceled) || rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 2 {
		t.Fatalf("cancelled DROP: err=%v state=%s stop_seq=%d, want context.Canceled, RUNNING, 2", err, rec.State(), rec.StopSeq)
	}
}

// The stop barrier fails after the pause commits.
func TestR2DropBarrierError(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
	j := startCrossUpdate(t, l, "a")
	l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error { return errors.New("barrier failed") }}
	err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE")
	rec := readJobRecordTest(t, l, j)
	if err == nil || rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 2 {
		t.Fatalf("failed DROP: err=%v state=%s stop_seq=%d, want error, RUNNING, 2", err, rec.State(), rec.StopSeq)
	}
}

// A data shard LEADER_UNAVAILABLE during barrier or progress sum still resumes
// the paused job on Meta, whereas a Meta pause LEADER_UNAVAILABLE leaves an
// earlier paused job untouched.
func TestR2DropDataShardLeaderUnavailableResumes(t *testing.T) {
	t.Run("barrier_leader_unavailable", func(t *testing.T) {
		l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
		j := startCrossUpdate(t, l, "a")
		l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error {
			return dberr.New(reasons.LeaderUnavailable, "data shard down")
		}}
		err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE")
		wantReason(t, "barrier LEADER_UNAVAILABLE", err, reasons.LeaderUnavailable)
		rec := readJobRecordTest(t, l, j)
		if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 2 {
			t.Fatalf("job after data shard barrier LEADER_UNAVAILABLE: state=%s stop_seq=%d, want RUNNING, 2", rec.State(), rec.StopSeq)
		}
	})

	t.Run("progress_sum_leader_unavailable", func(t *testing.T) {
		e := newMultiEnv(t)
		e.ddl(
			step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			step("CREATE TABLE ms_sum (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		metaProc := e.query
		d0 := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		s0 := e.router.dataShards[0]
		s1 := e.router.dataShards[1]
		metaProc.router = &twoJobRouter{
			ShardRouter: e.router,
			meta:        procShard{Shard: e.router.meta, proc: metaProc},
			global:      procShard{Shard: e.router.global, proc: metaProc},
			data: []Shard{
				procShard{Shard: s0, proc: d0},
				procShard{Shard: s1, proc: nil},
			},
		}
		defer func() { metaProc.router = e.router }()
		d0.leases = joblease.NewTracker(s0.ID(), false, metaLeaseClient{router: metaProc.router}, openLeaseView(d0), nil)

		j := startCrossUpdate(t, metaProc, "ms_sum")
		err := r2Drop(t.Context(), metaProc, "DROP TABLE ms_sum CASCADE")
		wantReason(t, "sum progress LEADER_UNAVAILABLE", err, reasons.LeaderUnavailable)
		rec := readJobRecordTest(t, metaProc, j)
		if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 2 {
			t.Fatalf("job after data shard sum LEADER_UNAVAILABLE: state=%s stop_seq=%d, want RUNNING, 2", rec.State(), rec.StopSeq)
		}
	})

	t.Run("meta_pause_leader_unavailable_keeps_earlier_paused", func(t *testing.T) {
		l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "sc.a", "sc.b")
		ja, jb := startCrossUpdate(t, l, "sc.a"), startCrossUpdate(t, l, "sc.b")
		origAdj := l.adj
		var failedOnce atomic.Bool
		var commitsAfter atomic.Int64
		l.router = &r2Router{ShardRouter: l.router, hookJob: ja, hook: func() error {
			l.adj = &dmlCaptureAdjudicator{
				Adjudicator: origAdj,
				commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
					if failedOnce.CompareAndSwap(false, true) {
						return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "meta lost leadership")
					}
					commitsAfter.Add(1)
					return origAdj.Commit(ctx, req)
				},
			}
			return nil
		}}
		defer func() { l.adj = origAdj }()
		err := r2Drop(t.Context(), l, "DROP SCHEMA sc CASCADE")
		wantReason(t, "meta pause LEADER_UNAVAILABLE", err, reasons.LeaderUnavailable)
		recA := readJobRecordTest(t, l, ja)
		recB := readJobRecordTest(t, l, jb)
		if recA.State() != jobfmt.JobStatePaused || recA.StopSeq != 1 {
			t.Fatalf("ja state=%s stop_seq=%d, want PAUSED, 1", recA.State(), recA.StopSeq)
		}
		if recB.State() != jobfmt.JobStateRunning || recB.StopSeq != 0 {
			t.Fatalf("jb state=%s stop_seq=%d, want RUNNING, 0", recB.State(), recB.StopSeq)
		}
		if got := commitsAfter.Load(); got != 0 {
			t.Fatalf("unexpected Meta commits after Meta LEADER_UNAVAILABLE: %d", got)
		}
	})
}

// The user resumes and pauses ja while the batch stops jb, so the batch folds
// ja again. The batch then fails and must leave the user's pause intact.
func TestR2FailedDropOverridesUserPause(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "sc.a", "sc.b", "x")
	ja, jb := startCrossUpdate(t, l, "sc.a"), startCrossUpdate(t, l, "sc.b")
	var userSeq uint64
	base := l.router
	second := &r2Router{ShardRouter: base, hookJob: ja, hook: func() error { return r2Drop(t.Context(), l, "DROP TABLE x") }}
	l.router = &r2Router{ShardRouter: base, hookJob: jb, hook: func() error {
		if got := readJobRecordTest(t, l, ja).State(); got != jobfmt.JobStatePaused {
			t.Fatalf("ja is %s at the barrier of jb", got)
		}
		r2Ctl(t, l, "RESUME", ja)
		r2Ctl(t, l, "PAUSE", ja)
		userSeq = readJobRecordTest(t, l, ja).StopSeq
		l.router = second
		return nil
	}}
	err := r2Drop(t.Context(), l, "DROP SCHEMA sc CASCADE", "DROP TABLE x")
	rec := readJobRecordTest(t, l, ja)
	if err == nil || !second.done {
		t.Fatal("the batch committed, or did not fold ja again")
	}
	if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != userSeq {
		t.Fatalf("failed DROP moved ja to %s stop_seq=%d, want PAUSED stop_seq=%d", rec.State(), rec.StopSeq, userSeq)
	}
}

// The table of the job gets a new name while DROP stops the job, and another
// table takes the old name. The DROP succeeds and kills no job, so the
// unrelated job must be resumed.
func TestR2SuccessfulDropLeavesOtherJobPaused(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
	j := startCrossUpdate(t, l, "a")
	l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error {
		return r2Drop(t.Context(), l, "ALTER TABLE a RENAME TO a_old", "CREATE TABLE a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)")
	}}
	err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE")
	rec := readJobRecordTest(t, l, j)
	if err != nil || rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 2 {
		t.Fatalf("DROP of another table: err=%v state=%s stop_seq=%d, want nil, RUNNING, 2", err, rec.State(), rec.StopSeq)
	}
}

// The final commit is rejected after the stop. runBatch must resume the job.
func TestR2FinalCommitRejectedResumes(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a", "x")
	j := startCrossUpdate(t, l, "a")
	l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error { return r2Drop(t.Context(), l, "DROP TABLE x") }}
	err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE", "DROP TABLE x")
	rec := readJobRecordTest(t, l, j)
	if err == nil || rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 2 {
		t.Fatalf("rejected DROP: err=%v state=%s stop_seq=%d, want error, RUNNING, 2", err, rec.State(), rec.StopSeq)
	}
}

// Guards in resumePausedCrossJobsOnBatchFail: skip resume on Meta
// LEADER_UNAVAILABLE, full disk, or CommitResultUnknown.
func TestR2GuardNoResumeOnMetaLeaderLostDiskFullOrUnknown(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reason reasons.Error
	}{
		{name: "meta_leader_unavailable", reason: reasons.LeaderUnavailable},
		{name: "commit_result_unknown", reason: reasons.CommitResultUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
			j := startCrossUpdate(t, l, "a")
			origAdj := l.adj
			var failedOnce atomic.Bool
			var commitsAfter atomic.Int64
			l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error {
				l.adj = &dmlCaptureAdjudicator{
					Adjudicator: origAdj,
					commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
						if failedOnce.CompareAndSwap(false, true) {
							return commitrequest.Answer{}, dberr.New(tc.reason, "simulated meta failure")
						}
						commitsAfter.Add(1)
						return origAdj.Commit(ctx, req)
					},
				}
				return nil
			}}
			defer func() { l.adj = origAdj }()
			err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE")
			wantReason(t, tc.name, err, tc.reason)
			rec := readJobRecordTest(t, l, j)
			if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 1 || commitsAfter.Load() != 0 {
				t.Fatalf("%s: state=%s stop_seq=%d commitsAfter=%d, want PAUSED, 1, 0", tc.name, rec.State(), rec.StopSeq, commitsAfter.Load())
			}
		})
	}

	t.Run("disk_full", func(t *testing.T) {
		l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a", "x")
		j := startCrossUpdate(t, l, "a")
		origAdj := l.adj
		origDiskFull := l.diskFull
		var commitsAfter atomic.Int64
		l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error {
			if err := r2Drop(t.Context(), l, "DROP TABLE x"); err != nil {
				return err
			}
			l.diskFull = func() bool { return true }
			l.adj = &dmlCaptureAdjudicator{
				Adjudicator: origAdj,
				commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
					commitsAfter.Add(1)
					return origAdj.Commit(ctx, req)
				},
			}
			return nil
		}}
		defer func() {
			l.adj = origAdj
			l.diskFull = origDiskFull
		}()
		err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE", "DROP TABLE x")
		wantReason(t, "disk_full rejected DROP", err, reasons.ObjectNotFound)
		if hasDBReason(err, reasons.DiskFull) {
			t.Fatalf("unexpected DISK_FULL from resume attempt: %v", err)
		}
		rec := readJobRecordTest(t, l, j)
		if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 1 || commitsAfter.Load() != 0 {
			t.Fatalf("disk_full: state=%s stop_seq=%d commitsAfter=%d, want PAUSED, 1, 0", rec.State(), rec.StopSeq, commitsAfter.Load())
		}
	})
}

// Guard: StopSeq check in resumeCrossTenantDMLIfAtStopSeqOnce.
func TestR2GuardResumeChecksStopSeq(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
	j := startCrossUpdate(t, l, "a")
	r2Ctl(t, l, "PAUSE", j)
	staleSeq := readJobRecordTest(t, l, j).StopSeq
	r2Ctl(t, l, "RESUME", j)
	r2Ctl(t, l, "PAUSE", j)
	curSeq := readJobRecordTest(t, l, j).StopSeq
	if curSeq == staleSeq {
		t.Fatalf("expected StopSeq to advance after RESUME+PAUSE, still %d", curSeq)
	}
	if err := resumeCrossTenantDMLIfAtStopSeq(NewJobCoordinator(l), t.Context(), j, staleSeq); err != nil {
		t.Fatal(err)
	}
	rec := readJobRecordTest(t, l, j)
	if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != curSeq {
		t.Fatalf("stale resume changed job to state=%s stop_seq=%d, want PAUSED, %d", rec.State(), rec.StopSeq, curSeq)
	}
}

// Guard: resumeCrossTenantDMLIfAtStopSeq waits for CatchUpCatalog on all data
// shards in multi-shard mode.
func TestR2GuardResumeCatchesUpAllDataShards(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE ms_res (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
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

	j := startCrossUpdate(t, metaProc, "ms_res")
	r2Ctl(t, metaProc, "PAUSE", j)
	stopSeq := readJobRecordTest(t, metaProc, j).StopSeq
	catchRouter.calls = nil
	if err := resumeCrossTenantDMLIfAtStopSeq(NewJobCoordinator(metaProc), t.Context(), j, stopSeq); err != nil {
		t.Fatal(err)
	}
	rec := readJobRecordTest(t, metaProc, j)
	if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != stopSeq+1 {
		t.Fatalf("resumed job state=%s stop_seq=%d, want RUNNING, %d", rec.State(), rec.StopSeq, stopSeq+1)
	}
	if len(catchRouter.calls) == 0 {
		t.Fatal("resumeCrossTenantDMLIfAtStopSeq did not call CatchUpCatalog on data shards")
	}
	last := catchRouter.calls[len(catchRouter.calls)-1]
	if !slices.Contains(last.shards, s0.ID()) || !slices.Contains(last.shards, s1.ID()) {
		t.Fatalf("CatchUpCatalog shards = %v, want both %s and %s", last.shards, s0.ID(), s1.ID())
	}
}

// Guard: StopSeq match in killJobsOnDrop. RESUME, three rows, and PAUSE land
// between the fold and the DROP.
func TestR2GuardDropStopSeqRepause(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "sc.a", "sc.b")
	ja, jb := startCrossUpdate(t, l, "sc.a"), startCrossUpdate(t, l, "sc.b")
	var n uint64
	l.router = &r2Router{ShardRouter: l.router, hookJob: jb, hook: func() error {
		r2Ctl(t, l, "RESUME", ja)
		n = runCrossJobToCompletion(t, NewJobCoordinator(l), shardmap.GlobalID, ja, 1)
		r2Ctl(t, l, "PAUSE", ja)
		return nil
	}}
	if err := r2Drop(t.Context(), l, "DROP SCHEMA sc CASCADE"); err != nil {
		t.Fatal(err)
	}
	if rec := readJobRecordTest(t, l, ja); n != 3 || rec.State() != jobfmt.JobStateKilled || rec.ProcessedRows != 3 {
		t.Fatalf("ran=%d state=%s processed_rows=%d, want 3, KILLED, 3", n, rec.State(), rec.ProcessedRows)
	}
}

// Two tenants of one bucket, lo before hi.
func r2Pair(t *testing.T, tt ids.TenantTypeID) (string, string) {
	t.Helper()
	by := map[uint16]string{}
	for i := range 20000 {
		c := "g_" + string([]byte{byte('a' + i/676%26), byte('a' + i/26%26), byte('a' + i%26)})
		b := keyspace.BucketOf(tt, c)
		if o, ok := by[b]; ok && b > 0 && o != c {
			return min(o, c), max(o, c)
		}
		by[b] = c
	}
	t.Fatalf("no colliding non-zero bucket pair found for tenant type %d", tt)
	return "", ""
}

func r2Gap(t *testing.T) (l *Processor, tt ids.TenantTypeID, b uint16, put logentry.TablePut) {
	t.Helper()
	l = setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TABLE a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
	tt = ids.TenantTypeID(tkStringID(t, l))
	lo, hi := r2Pair(t, tt)
	tn, err := tkString(l, hi)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{step("INSERT INTO a (id, v) VALUES (1, 1)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	k, v, err := (codec.Table{Def: mustTable(t, l, "a")}).EncodeRow([]types.Value{types.StringValue(lo), types.Int64Value(1), types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	return l, tt, keyspace.BucketOf(tt, lo), logentry.TablePut{Key: k, Value: v}
}

func r2Done(t *testing.T, tt ids.TenantTypeID, j ids.JobID, b uint16) logentry.TablePut {
	t.Helper()
	v, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{JobID: j, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorBucketDone{ThroughBucket: b - 1}})
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TablePut{Key: keyspace.JobProgressKey(tt, 0, j), Value: v}
}

// Guard: row found in the gap of a cross-tenant row chunk. The row commits
// after the snapshot that chose the tenant and before the snapshot of the chunk.
func TestR2GuardGapFound(t *testing.T) {
	l, tt, b, put := r2Gap(t)
	j := startCrossUpdate(t, l, "a")
	commitDirectKV(t, l, r2Done(t, tt, j, b))
	coord := NewJobCoordinator(l)
	hit := false
	tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
	if err != nil {
		t.Fatal(err)
	}
	out, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1, CrossTenantChunkHooks{AttachTenant: func(keyspace.Tenant) {
		hit = true
		commitDirectKV(t, l, put)
	}})
	if err != nil || !hit {
		t.Fatal(err, hit)
	}
	if _, ok := out.(DMLChunkConflict); !ok {
		t.Fatalf("a row in the gap before the chunk snapshot gives %#v, want DMLChunkConflict", out)
	}
}

// Guards of the DDL chunk: OCC reads of the empty span and the gap span.
func TestR2GuardDDLSpans(t *testing.T) {
	for _, gap := range []bool{false, true} {
		t.Run(fmt.Sprintf("gap=%t", gap), func(t *testing.T) {
			l, tt, b, put := r2Gap(t)
			coord := NewJobCoordinator(l)
			res, _, err := l.StartJob(t.Context(), StartJobRequest{SQL: "START JOB ALTER TABLE a ADD INDEX (v)", Cap: internalcap.MintLoopbackJob()}, nil)
			if err != nil {
				t.Fatal(err)
			}
			j := parseJobIDTest(t, res.JobID)
			job := mustSingleDDLJob(t, coord, j)
			if _, perr := coord.PromoteDDLJob(t.Context(), j, job.Spec.TableID, catalog.StageDeleteOnly); perr != nil {
				t.Fatal(perr)
			}
			if gap {
				commitDirectKV(t, l, r2Done(t, tt, j, b))
			} else {
				// A row of a tenant in an earlier bucket falls in the empty span.
				tid, _ := findTenantWithBucketPred(tt, func(x uint16) bool { return x < b })
				k, v, eerr := (codec.Table{Def: mustTable(t, l, "a")}).EncodeRow([]types.Value{types.StringValue(tid), types.Int64Value(1), types.Int64Value(1)})
				if eerr != nil {
					t.Fatal(eerr)
				}
				put = logentry.TablePut{Key: k, Value: v}
			}
			tbl := mustTable(t, l, "a")
			hdr, _ := tbl.PendingHeader(j)
			orig := l.adj.(*testAdjudicator)
			hit := false
			l.adj = &commitHookAdjudicator{testAdjudicator: orig, beforeCommit: func() {
				if !hit {
					hit = true
					commitKVOnAdj(t, l, orig, put)
				}
			}}
			out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, PendingDDLTask{TableID: tbl.ID, JobID: j, TenantTypeID: tt, Target: BackfillIndexTarget{IndexID: tbl.MaxIndexID}, Expected: hdr}, job.Record.Owner, 100, false)
			l.adj = orig
			if err != nil || !hit {
				t.Fatal(err, hit)
			}
			if _, ok := out.(ChunkConflict); !ok {
				t.Fatalf("gap=%v: DDL chunk = %#v, want ChunkConflict", gap, out)
			}
		})
	}
}

// Guard: pending stop in runAloneBatch. Three commits of DROP conflict, the
// third with a RESUME, so the run alone encounters a RUNNING job.
func TestR2GuardAloneStop(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
	j := startCrossUpdate(t, l, "a")
	orig := l.adj.(*testAdjudicator)
	tbl := mustTable(t, l, "a")
	var n uint64
	drops, busy := 0, false
	l.adj = &commitHookAdjudicator{testAdjudicator: orig, beforeCommit: func() {
		if busy || readJobRecordTest(t, l, j).State() != jobfmt.JobStatePaused || drops >= 3 {
			return
		}
		busy = true
		defer func() { busy = false }()
		drops++
		if drops < 3 {
			enc, err := catalog.EncodeDescriptor(mustTable(t, l, "a"))
			if err != nil {
				t.Fatal(err)
			}
			commitKVOnAdj(t, l, orig, logentry.TablePut{Key: keyspace.DescriptorKey(tbl.ID), Value: enc})
			return
		}
		r2Ctl(t, l, "RESUME", j)
		n = runCrossJobToCompletion(t, NewJobCoordinator(l), shardmap.GlobalID, j, 1)
	}}
	err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE")
	rec := readJobRecordTest(t, l, j)
	if err != nil || drops != 3 || n != 3 || rec.State() != jobfmt.JobStateKilled || rec.ProcessedRows != 3 {
		t.Fatalf("err=%v conflicts=%d ran=%d state=%s processed_rows=%d, want nil, 3, 3, KILLED, 3", err, drops, n, rec.State(), rec.ProcessedRows)
	}
}
