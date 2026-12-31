package queryprocessor

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"log/slog"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/joblease"
)

type countingBarrierRouter struct {
	ShardRouter
	calls atomic.Int64
}

func (r *countingBarrierRouter) AwaitJobStopBarrier(ctx context.Context, target StopBarrierTarget, lsn logentry.LSN) error {
	r.calls.Add(1)
	return r.ShardRouter.AwaitJobStopBarrier(ctx, target, lsn)
}

type postDropBarrierRouter struct {
	ShardRouter
	hook func()
	done bool
}

func (r *postDropBarrierRouter) AwaitJobStopBarrier(ctx context.Context, target StopBarrierTarget, lsn logentry.LSN) error {
	if so, ok := target.(StopOneJob); ok {
		if so.StopSeq == math.MaxUint64 {
			return dberr.New(reasons.LeaderUnavailable, "data shard down")
		}
		if !r.done {
			r.done = true
			if r.hook != nil {
				r.hook()
			}
		}
	}
	return r.ShardRouter.AwaitJobStopBarrier(ctx, target, lsn)
}

type viewHookStorage struct {
	Storage
	onView func()
}

func (s *viewHookStorage) View() (View, error) {
	if s.onView != nil {
		s.onView()
	}
	return s.Storage.View()
}

type hookJournal struct {
	Journal
	readLSNFn func(context.Context) (logentry.LSN, error)
}

func (j *hookJournal) ReadLSN(ctx context.Context) (logentry.LSN, error) {
	if j.readLSNFn != nil {
		return j.readLSNFn(ctx)
	}
	return j.Journal.ReadLSN(ctx)
}

type aloneHookAdjudicator struct {
	Adjudicator
	aloneFn func(context.Context) (Alone, error)
}

func (a *aloneHookAdjudicator) Alone(ctx context.Context) (Alone, error) {
	if a.aloneFn != nil {
		return a.aloneFn(ctx)
	}
	return a.Adjudicator.Alone(ctx)
}

func wantReservation(t *testing.T, l *Processor, table string, wantJob ids.JobID, wantSeq uint64, wantPaused bool) {
	t.Helper()
	got, has := mustTable(t, l, table).DMLReservation.Get()
	if !has || got.JobID != wantJob || got.StopSeq != wantSeq || got.Paused != wantPaused {
		t.Fatalf("%s DMLReservation = (%+v, %v), want ({JobID:%s StopSeq:%d Paused:%v}, true)",
			table, got, has, wantJob, wantSeq, wantPaused)
	}
}

func TestR3SuccessfulDropResumeFails(t *testing.T) {
	t.Run("atomic_commit_succeeds_without_second_commit", func(t *testing.T) {
		metrics := newRecordedMetrics()
		l := startWith(t, metrics)
		batch(t, l,
			step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			step("CREATE TABLE a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		tn1, err := tkString(l, "t1")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := l.ExecuteTx(t.Context(), tn1, []Step{step("INSERT INTO a (id, v) VALUES (1, 1)")}, nil, nil); err != nil {
			t.Fatal(err)
		}
		j := startCrossUpdate(t, l, "a")
		var logBuf bytes.Buffer
		l.logger = logging.New(&logBuf, slog.LevelInfo)
		orig := l.adj
		var commits atomic.Int64
		var commitsBefore int
		var recordsBefore int64
		l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error {
			if err := r2Drop(t.Context(), l,
				"ALTER TABLE a RENAME TO a_old",
				"CREATE TABLE a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			); err != nil {
				return err
			}
			metrics.mu.Lock()
			commitsBefore = metrics.commits[kindBatch]
			recordsBefore = metrics.records
			metrics.mu.Unlock()
			l.adj = &dmlCaptureAdjudicator{
				Adjudicator: orig,
				commitFn: func(c context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
					if commits.Add(1) > 1 {
						return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "leader lost")
					}
					return orig.Commit(c, req)
				},
			}
			return nil
		}}
		defer func() { l.adj = orig }()

		var replayed string
		key := &Idempotency{
			Key:      "drop-a-atomic",
			TTL:      time.Minute,
			Hash:     [32]byte{1},
			Response: func() ([]byte, error) { return []byte("ok"), nil },
			Replay:   func(b []byte) error { replayed = string(b); return nil },
		}
		_, _, dropErr := l.ExecuteBatch(t.Context(), Batch{
			Steps: []Step{step("DROP TABLE a CASCADE")},
			Key:   key,
			Auth:  CatalogBatch(internalcap.MintLoopbackCatalogTx()),
		})
		l.adj = orig
		if dropErr != nil {
			t.Fatalf("DROP TABLE a CASCADE returned %v, want nil", dropErr)
		}
		if got := commits.Load(); got != 1 {
			t.Fatalf("commits after rename = %d, want 1", got)
		}
		metrics.mu.Lock()
		commitsAfter := metrics.commits[kindBatch]
		recordsAfter := metrics.records
		metrics.mu.Unlock()
		if commitsAfter != commitsBefore+1 {
			t.Fatalf("TxCommitted(batch) = %d, want %d", commitsAfter, commitsBefore+1)
		}
		if recordsAfter != recordsBefore+1 {
			t.Fatalf("idempotency records = %d, want %d", recordsAfter, recordsBefore+1)
		}
		_, _, replayErr := l.ExecuteBatch(t.Context(), Batch{
			Steps: []Step{step("DROP TABLE a CASCADE")},
			Key:   key,
			Auth:  CatalogBatch(internalcap.MintLoopbackCatalogTx()),
		})
		if replayErr != nil || replayed != "ok" {
			t.Fatalf("idempotency replay = (err=%v, resp=%q), want (nil, %q)", replayErr, replayed, "ok")
		}
		_, selErr := l.ExecuteTx(t.Context(), tn1, []Step{step("SELECT * FROM a")}, nil, nil)
		wantReason(t, "SELECT dropped table a", selErr, reasons.ObjectNotFound)
		rec := readJobRecordTest(t, l, j)
		if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 2 {
			t.Fatalf("job state=%s stop_seq=%d, want RUNNING, 2", rec.State(), rec.StopSeq)
		}
		wantReservation(t, l, "a_old", j, 2, false)
		logs := logBuf.String()
		if !strings.Contains(logs, `"event":"job_state_changed"`) || !strings.Contains(logs, `"state":"RUNNING"`) {
			t.Fatalf("expected job_state_changed RUNNING event, got:\n%s", logs)
		}
	})

	t.Run("first_commit_fails_atomic_rollback", func(t *testing.T) {
		l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
		j := startCrossUpdate(t, l, "a")
		orig := l.adj
		var commitsAfter atomic.Int64
		var failedOnce atomic.Bool
		l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error {
			if err := r2Drop(t.Context(), l,
				"ALTER TABLE a RENAME TO a_old",
				"CREATE TABLE a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			); err != nil {
				return err
			}
			l.adj = &dmlCaptureAdjudicator{
				Adjudicator: orig,
				commitFn: func(c context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
					if failedOnce.CompareAndSwap(false, true) {
						return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "leader lost")
					}
					commitsAfter.Add(1)
					return orig.Commit(c, req)
				},
			}
			return nil
		}}
		defer func() { l.adj = orig }()

		dropErr := r2Drop(t.Context(), l, "DROP TABLE a CASCADE")
		l.adj = orig
		wantReason(t, "failed DROP", dropErr, reasons.LeaderUnavailable)
		if _, isMeta := errors.AsType[*metaCommitError](dropErr); isMeta {
			t.Fatalf("metaCommitError leaked to caller: %T", dropErr)
		}
		if got := commitsAfter.Load(); got != 0 {
			t.Fatalf("commitsAfter = %d, want 0", got)
		}
		tn1, err := tkString(l, "t1")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := l.ExecuteTx(t.Context(), tn1, []Step{step("SELECT * FROM a")}, nil, nil); err != nil {
			t.Fatalf("table a disappeared after failed commit: %v", err)
		}
		rec := readJobRecordTest(t, l, j)
		if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 1 {
			t.Fatalf("job state=%s stop_seq=%d, want PAUSED, 1", rec.State(), rec.StopSeq)
		}
		wantReservation(t, l, "a_old", j, 1, true)
	})
}

func TestR3DropFailsWhenResumeWriteFails(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
	j := startCrossUpdate(t, l, "a")
	var newTblID ids.ObjectID
	l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error {
		if err := r2Drop(t.Context(), l,
			"ALTER TABLE a RENAME TO a_old",
			"CREATE TABLE a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		); err != nil {
			return err
		}
		newTblID = mustTable(t, l, "a").ID
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.JobKey(j), Value: []byte{0xff}})
		return nil
	}}

	err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE")
	if _, ok := errors.AsType[*UnreadableJobStateError](err); !ok || !strings.Contains(err.Error(), j.String()) {
		t.Fatalf("DROP TABLE a CASCADE = %T (%v), want *UnreadableJobStateError naming %s", err, err, j)
	}
	if got := mustTable(t, l, "a").ID; got != newTblID {
		t.Fatalf("table a ID = %v, want %v", got, newTblID)
	}
}

func TestR3DropIfExistsAlreadyDroppedResumesAtomically(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
	j := startCrossUpdate(t, l, "a")
	orig := l.adj
	var commits atomic.Int64
	l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error {
		if err := r2Drop(t.Context(), l, "ALTER TABLE a RENAME TO a_old"); err != nil {
			return err
		}
		l.adj = &dmlCaptureAdjudicator{
			Adjudicator: orig,
			commitFn: func(c context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
				if commits.Add(1) > 1 {
					return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "leader lost")
				}
				return orig.Commit(c, req)
			},
		}
		return nil
	}}
	defer func() { l.adj = orig }()

	err := r2Drop(t.Context(), l, "DROP TABLE IF EXISTS a CASCADE")
	l.adj = orig
	if err != nil {
		t.Fatalf("DROP TABLE IF EXISTS a CASCADE = %v, want nil", err)
	}
	if got := commits.Load(); got != 1 {
		t.Fatalf("commits = %d, want 1", got)
	}
	rec := readJobRecordTest(t, l, j)
	if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 2 {
		t.Fatalf("job state=%s stop_seq=%d, want RUNNING, 2", rec.State(), rec.StopSeq)
	}
	wantReservation(t, l, "a_old", j, 2, false)
}

func TestR3DropAloneBatchResumesUnkilledAtomically(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
	j := startCrossUpdate(t, l, "a")
	orig := l.adj.(*testAdjudicator)
	var oldTblID ids.ObjectID
	var renamed, busy bool
	var conflicts int
	l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error {
		oldTblID = mustTable(t, l, "a").ID
		if err := r2Drop(t.Context(), l,
			"ALTER TABLE a RENAME TO a_old",
			"CREATE TABLE a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		); err != nil {
			return err
		}
		renamed = true
		return nil
	}}
	l.adj = &commitHookAdjudicator{testAdjudicator: orig, beforeCommit: func() {
		if !renamed || busy || conflicts >= 3 || readJobRecordTest(t, l, j).State() != jobfmt.JobStatePaused {
			return
		}
		busy = true
		defer func() { busy = false }()
		conflicts++
		enc, err := catalog.EncodeDescriptor(mustTable(t, l, "a_old"))
		if err != nil {
			t.Fatal(err)
		}
		commitKVOnAdj(t, l, orig, logentry.TablePut{Key: keyspace.DescriptorKey(oldTblID), Value: enc})
	}}
	defer func() { l.adj = orig }()

	err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE")
	if err != nil || conflicts != 3 {
		t.Fatalf("err=%v conflicts=%d, want nil, 3", err, conflicts)
	}
	rec := readJobRecordTest(t, l, j)
	if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 2 {
		t.Fatalf("job state=%s stop_seq=%d, want RUNNING, 2", rec.State(), rec.StopSeq)
	}
	wantReservation(t, l, "a_old", j, 2, false)
}

func TestR3DropAlonePostCommitDataShardError(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a", "b")
	ja, jb := startCrossUpdate(t, l, "a"), startCrossUpdate(t, l, "b")
	origAdj := l.adj.(*testAdjudicator)
	origStorage := l.storage
	var oldTblID ids.ObjectID
	var renamed, busy bool
	var conflicts int
	var dropCommitted atomic.Bool
	var viewsAfter atomic.Int64
	l.storage = &viewHookStorage{
		Storage: origStorage,
		onView: func() {
			if dropCommitted.Load() {
				viewsAfter.Add(1)
			}
		},
	}
	baseRouter := l.router
	l.router = &postDropCommitObserver{
		ShardRouter: &postDropBarrierRouter{
			ShardRouter: baseRouter,
			hook: func() {
				oldTblID = mustTable(t, l, "a").ID
				if err := r2Drop(t.Context(), l,
					"ALTER TABLE a RENAME TO a_old",
					"CREATE TABLE a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
				); err != nil {
					t.Fatal(err)
				}
				renamed = true
			},
		},
		onPostBarrier: func() {
			dropCommitted.Store(true)
		},
	}
	l.adj = &commitHookAdjudicator{testAdjudicator: origAdj, beforeCommit: func() {
		if !renamed || busy || conflicts >= 3 || readJobRecordTest(t, l, jb).State() != jobfmt.JobStatePaused {
			return
		}
		busy = true
		defer func() { busy = false }()
		conflicts++
		enc, err := catalog.EncodeDescriptor(mustTable(t, l, "a_old"))
		if err != nil {
			t.Fatal(err)
		}
		commitKVOnAdj(t, l, origAdj, logentry.TablePut{Key: keyspace.DescriptorKey(oldTblID), Value: enc})
	}}
	defer func() {
		l.adj = origAdj
		l.router = baseRouter
		l.storage = origStorage
	}()

	err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE", "DROP TABLE b CASCADE")
	dropCommitted.Store(false)
	wantReason(t, "alone post-commit data shard error", err, reasons.LeaderUnavailable)
	if conflicts != 3 {
		t.Fatalf("conflicts=%d, want 3", conflicts)
	}
	if ra, rb := readJobRecordTest(t, l, ja), readJobRecordTest(t, l, jb); ra.State() != jobfmt.JobStateRunning || ra.StopSeq != 2 || rb.State() != jobfmt.JobStateKilled {
		t.Fatalf("ja=%s/%d jb=%s/%d, want RUNNING/2 KILLED", ra.State(), ra.StopSeq, rb.State(), rb.StopSeq)
	}
	if got := viewsAfter.Load(); got != 0 {
		t.Fatalf("unexpected Meta views after committed alone DROP: %d", got)
	}
}

func TestR3AtomicResumeSkipsUserPausedAndChangedStopSeq(t *testing.T) {
	t.Run("user_pre_paused", func(t *testing.T) {
		l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
		j := startCrossUpdate(t, l, "a")
		r2Ctl(t, l, "PAUSE", j)
		userSeq := readJobRecordTest(t, l, j).StopSeq
		l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error {
			return r2Drop(t.Context(), l,
				"ALTER TABLE a RENAME TO a_old",
				"CREATE TABLE a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			)
		}}
		if err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE"); err != nil {
			t.Fatalf("DROP TABLE a CASCADE = %v, want nil", err)
		}
		rec := readJobRecordTest(t, l, j)
		if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != userSeq {
			t.Fatalf("user-paused job moved to state=%s stop_seq=%d, want PAUSED, %d", rec.State(), rec.StopSeq, userSeq)
		}
		wantReservation(t, l, "a_old", j, userSeq, true)
	})

	t.Run("stop_seq_changed_before_commit", func(t *testing.T) {
		l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
		j := startCrossUpdate(t, l, "a")
		var logBuf bytes.Buffer
		l.logger = logging.New(&logBuf, slog.LevelInfo)
		var userSeq uint64
		l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error {
			if err := r2Drop(t.Context(), l,
				"ALTER TABLE a RENAME TO a_old",
				"CREATE TABLE a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			); err != nil {
				return err
			}
			r2Ctl(t, l, "RESUME", j)
			r2Ctl(t, l, "PAUSE", j)
			userSeq = readJobRecordTest(t, l, j).StopSeq
			logBuf.Reset()
			return nil
		}}
		if err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE"); err != nil {
			t.Fatalf("DROP TABLE a CASCADE = %v, want nil", err)
		}
		rec := readJobRecordTest(t, l, j)
		if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != userSeq {
			t.Fatalf("re-paused job moved to state=%s stop_seq=%d, want PAUSED, %d", rec.State(), rec.StopSeq, userSeq)
		}
		wantReservation(t, l, "a_old", j, userSeq, true)
		if strings.Contains(logBuf.String(), `"state":"RUNNING"`) {
			t.Fatalf("unexpected RUNNING job_state_changed event:\n%s", logBuf.String())
		}
	})

	t.Run("killed_at_same_max_stop_seq", func(t *testing.T) {
		l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
		j := startCrossUpdate(t, l, "a")
		rec0 := readJobRecordTest(t, l, j)
		rec0.StopSeq = math.MaxUint64
		enc0, err := jobfmt.EncodeJobRecord(rec0)
		if err != nil {
			t.Fatal(err)
		}
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.JobKey(j), Value: enc0})
		l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error {
			if err := r2Drop(t.Context(), l,
				"ALTER TABLE a RENAME TO a_old",
				"CREATE TABLE a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			); err != nil {
				return err
			}
			r2Ctl(t, l, "KILL", j)
			return nil
		}}
		if err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE"); err != nil {
			t.Fatalf("DROP TABLE a CASCADE = %v, want nil", err)
		}
		rec := readJobRecordTest(t, l, j)
		if rec.State() != jobfmt.JobStateKilled || rec.StopSeq != math.MaxUint64 {
			t.Fatalf("killed job at MaxUint64 moved to state=%s stop_seq=%d, want KILLED, %d",
				rec.State(), rec.StopSeq, uint64(math.MaxUint64))
		}
	})
}

func TestR3PostCommitDataShardError(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a", "b")
	ja, jb := startCrossUpdate(t, l, "a"), startCrossUpdate(t, l, "b")
	origAdj := l.adj
	origStorage := l.storage
	var commitsAfter, viewsAfter atomic.Int64
	var dropCommitted atomic.Bool
	l.storage = &viewHookStorage{
		Storage: origStorage,
		onView: func() {
			if dropCommitted.Load() {
				viewsAfter.Add(1)
			}
		},
	}
	base := l.router
	l.router = &postDropBarrierRouter{
		ShardRouter: base,
		hook: func() {
			if err := r2Drop(t.Context(), l,
				"ALTER TABLE a RENAME TO a_old",
				"CREATE TABLE a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			); err != nil {
				t.Fatal(err)
			}
			l.adj = &dmlCaptureAdjudicator{
				Adjudicator: origAdj,
				commitFn: func(c context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
					if dropCommitted.Load() {
						commitsAfter.Add(1)
					}
					return origAdj.Commit(c, req)
				},
			}
		},
	}
	l.router = &postDropCommitObserver{
		ShardRouter: l.router,
		onPostBarrier: func() {
			dropCommitted.Store(true)
		},
	}
	defer func() {
		l.router = base
		l.adj = origAdj
		l.storage = origStorage
	}()

	err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE", "DROP TABLE b CASCADE")
	dropCommitted.Store(false)
	wantReason(t, "post-commit data shard error", err, reasons.LeaderUnavailable)
	ra, rb := readJobRecordTest(t, l, ja), readJobRecordTest(t, l, jb)
	if rb.State() != jobfmt.JobStateKilled {
		t.Fatalf("jb state=%s stop_seq=%d, want KILLED", rb.State(), rb.StopSeq)
	}
	if ra.State() != jobfmt.JobStateRunning || ra.StopSeq != 2 {
		t.Fatalf("ja state=%s stop_seq=%d, want RUNNING, 2", ra.State(), ra.StopSeq)
	}
	wantReservation(t, l, "a_old", ja, 2, false)
	if got := commitsAfter.Load(); got != 0 {
		t.Fatalf("unexpected Meta commits after committed DROP: %d", got)
	}
	if got := viewsAfter.Load(); got != 0 {
		t.Fatalf("unexpected Meta views after committed DROP: %d", got)
	}
}

type postDropCommitObserver struct {
	ShardRouter
	onPostBarrier func()
}

func (r *postDropCommitObserver) AwaitJobStopBarrier(ctx context.Context, target StopBarrierTarget, lsn logentry.LSN) error {
	if so, ok := target.(StopOneJob); ok && so.StopSeq == math.MaxUint64 && r.onPostBarrier != nil {
		r.onPostBarrier()
	}
	return r.ShardRouter.AwaitJobStopBarrier(ctx, target, lsn)
}

type errLeaseClient struct {
	joblease.MetaClient
	err error
}

func (c errLeaseClient) ReadBound(context.Context) (ids.LeaseEpoch, error) {
	return 0, c.err
}

func TestR3DataShardFailureDuringBatchResumesOnMeta(t *testing.T) {
	t.Run("lease_reconcile_leader_unavailable", func(t *testing.T) {
		e := newMultiEnv(t)
		e.ddl(
			step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			step("CREATE TABLE ms_lease_a (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
			step("CREATE TABLE ms_lease_b (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		metaProc := e.query
		d0 := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		d1 := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		s0 := e.router.dataShards[0]
		s1 := e.router.dataShards[1]
		metaProc.router = &twoJobRouter{
			ShardRouter: e.router,
			meta:        procShard{Shard: e.router.meta, proc: metaProc},
			global:      procShard{Shard: e.router.global, proc: metaProc},
			data: []Shard{
				procShard{Shard: s0, proc: d0},
				procShard{Shard: s1, proc: d1},
			},
		}
		defer func() { metaProc.router = e.router }()
		d0.leases = joblease.NewTracker(s0.ID(), false, metaLeaseClient{router: metaProc.router}, openLeaseView(d0), nil)
		d1.leases = joblease.NewTracker(s1.ID(), false, errLeaseClient{
			MetaClient: metaLeaseClient{router: metaProc.router},
			err:        dberr.New(reasons.LeaderUnavailable, "data shard down during lease reconcile"),
		}, openLeaseView(d1), nil)

		ja := startCrossUpdate(t, metaProc, "ms_lease_a")
		tblB := mustTable(t, metaProc, "ms_lease_b")
		baseRouter := metaProc.router
		metaProc.router = &r2Router{
			ShardRouter: baseRouter,
			hookJob:     ja,
			hook: func() error {
				var epoch [8]byte
				binary.BigEndian.PutUint64(epoch[:], 1)
				commitDirectKV(t, metaProc, logentry.TablePut{
					Key:   keyspace.TableJobLeaseKey(tblB.ID, s1.ID()),
					Value: epoch[:],
				})
				return nil
			},
		}
		err := r2Drop(t.Context(), metaProc, "DROP TABLE ms_lease_a CASCADE", "DROP TABLE ms_lease_b")
		wantReason(t, "lease reconcile LEADER_UNAVAILABLE", err, reasons.LeaderUnavailable)
		if _, isMeta := errors.AsType[*metaCommitError](err); isMeta {
			t.Fatalf("metaCommitError leaked to caller: %T", err)
		}
		recA := readJobRecordTest(t, metaProc, ja)
		if recA.State() != jobfmt.JobStateRunning || recA.StopSeq != 2 {
			t.Fatalf("ja after data shard lease reconcile LEADER_UNAVAILABLE: state=%s stop_seq=%d, want RUNNING, 2", recA.State(), recA.StopSeq)
		}
		_ = mustTable(t, metaProc, "ms_lease_a")
	})

	t.Run("meta_answer_unknown_skips_resume", func(t *testing.T) {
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
						return commitrequest.Answer{Kind: commitrequest.Unknown}, nil
					}
					commitsAfter.Add(1)
					return origAdj.Commit(ctx, req)
				},
			}
			return nil
		}}
		defer func() { l.adj = origAdj }()

		err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE")
		wantReason(t, "meta unknown answer", err, reasons.CommitResultUnknown)
		if _, isMeta := errors.AsType[*metaCommitError](err); isMeta {
			t.Fatalf("metaCommitError leaked to caller: %T", err)
		}
		rec := readJobRecordTest(t, l, j)
		if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 1 || commitsAfter.Load() != 0 {
			t.Fatalf("state=%s stop_seq=%d commitsAfter=%d, want PAUSED, 1, 0", rec.State(), rec.StopSeq, commitsAfter.Load())
		}
	})

	t.Run("run_alone_leader_unavailable_skips_resume", func(t *testing.T) {
		l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
		j := startCrossUpdate(t, l, "a")
		orig := l.adj.(*testAdjudicator)
		tbl := mustTable(t, l, "a")
		var conflicts int
		var busy bool
		var commitsAfter atomic.Int64
		hook := &commitHookAdjudicator{testAdjudicator: orig, beforeCommit: func() {
			if busy || readJobRecordTest(t, l, j).State() != jobfmt.JobStatePaused || conflicts >= 3 {
				return
			}
			busy = true
			defer func() { busy = false }()
			enc, err := catalog.EncodeDescriptor(mustTable(t, l, "a"))
			if err != nil {
				t.Fatal(err)
			}
			commitKVOnAdj(t, l, orig, logentry.TablePut{Key: keyspace.DescriptorKey(tbl.ID), Value: enc})
			conflicts++
		}}
		l.adj = &aloneHookAdjudicator{
			Adjudicator: hook,
			aloneFn: func(context.Context) (Alone, error) {
				l.adj = &dmlCaptureAdjudicator{
					Adjudicator: orig,
					commitFn: func(c context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
						commitsAfter.Add(1)
						return orig.Commit(c, req)
					},
				}
				return nil, dberr.New(reasons.LeaderUnavailable, "meta lost leadership before alone")
			},
		}
		defer func() { l.adj = orig }()

		err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE")
		wantReason(t, "runAlone LEADER_UNAVAILABLE", err, reasons.LeaderUnavailable)
		if _, isMeta := errors.AsType[*metaCommitError](err); isMeta {
			t.Fatalf("metaCommitError leaked to caller: %T", err)
		}
		rec := readJobRecordTest(t, l, j)
		if conflicts != 3 || rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 1 || commitsAfter.Load() != 0 {
			t.Fatalf("conflicts=%d state=%s stop_seq=%d commitsAfter=%d, want 3, PAUSED, 1, 0",
				conflicts, rec.State(), rec.StopSeq, commitsAfter.Load())
		}
	})

	t.Run("run_alone_readlsn_leader_unavailable_skips_resume", func(t *testing.T) {
		l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
		j := startCrossUpdate(t, l, "a")
		orig := l.adj.(*testAdjudicator)
		origJournal := l.journal
		tbl := mustTable(t, l, "a")
		var conflicts int
		var busy bool
		var failedOnce atomic.Bool
		var commitsAfter atomic.Int64
		l.journal = &hookJournal{
			Journal: origJournal,
			readLSNFn: func(ctx context.Context) (logentry.LSN, error) {
				if conflicts == 3 && failedOnce.CompareAndSwap(false, true) {
					l.adj = &dmlCaptureAdjudicator{
						Adjudicator: orig,
						commitFn: func(c context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
							commitsAfter.Add(1)
							return orig.Commit(c, req)
						},
					}
					return 0, dberr.New(reasons.LeaderUnavailable, "meta readLSN lost leader")
				}
				return origJournal.ReadLSN(ctx)
			},
		}
		l.adj = &commitHookAdjudicator{testAdjudicator: orig, beforeCommit: func() {
			if busy || readJobRecordTest(t, l, j).State() != jobfmt.JobStatePaused || conflicts >= 3 {
				return
			}
			busy = true
			defer func() { busy = false }()
			enc, err := catalog.EncodeDescriptor(mustTable(t, l, "a"))
			if err != nil {
				t.Fatal(err)
			}
			commitKVOnAdj(t, l, orig, logentry.TablePut{Key: keyspace.DescriptorKey(tbl.ID), Value: enc})
			conflicts++
		}}
		defer func() {
			l.adj = orig
			l.journal = origJournal
		}()

		err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE")
		wantReason(t, "runAlone readLSN LEADER_UNAVAILABLE", err, reasons.LeaderUnavailable)
		if _, isMeta := errors.AsType[*metaCommitError](err); isMeta {
			t.Fatalf("metaCommitError leaked to caller: %T", err)
		}
		rec := readJobRecordTest(t, l, j)
		if conflicts != 3 || rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 1 || commitsAfter.Load() != 0 {
			t.Fatalf("conflicts=%d state=%s stop_seq=%d commitsAfter=%d, want 3, PAUSED, 1, 0",
				conflicts, rec.State(), rec.StopSeq, commitsAfter.Load())
		}
	})

	t.Run("meta_pause_unwraps_error", func(t *testing.T) {
		l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
		_ = startCrossUpdate(t, l, "a")
		origAdj := l.adj
		l.adj = &dmlCaptureAdjudicator{
			Adjudicator: origAdj,
			commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "meta pause lost leadership")
			},
		}
		defer func() { l.adj = origAdj }()

		err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE")
		wantReason(t, "meta pause LEADER_UNAVAILABLE", err, reasons.LeaderUnavailable)
		if _, isMeta := errors.AsType[*metaCommitError](err); isMeta {
			t.Fatalf("metaCommitError leaked to caller: %T", err)
		}
	})

	t.Run("build_again_readlsn_leader_unavailable_skips_resume", func(t *testing.T) {
		l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
		j := startCrossUpdate(t, l, "a")
		origAdj := l.adj
		origJournal := l.journal
		var sentBuildAgain, failedReadOnce atomic.Bool
		var commitsAfter atomic.Int64
		l.router = &r2Router{ShardRouter: l.router, hookJob: j, hook: func() error {
			l.journal = &hookJournal{
				Journal: origJournal,
				readLSNFn: func(ctx context.Context) (logentry.LSN, error) {
					if sentBuildAgain.Load() && failedReadOnce.CompareAndSwap(false, true) {
						return 0, dberr.New(reasons.LeaderUnavailable, "meta readLSN lost leader in buildAgain")
					}
					return origJournal.ReadLSN(ctx)
				},
			}
			l.adj = &dmlCaptureAdjudicator{
				Adjudicator: origAdj,
				commitFn: func(c context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
					if sentBuildAgain.CompareAndSwap(false, true) {
						return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: logentry.LSN(req.BaseCatalogVersion)}, nil
					}
					commitsAfter.Add(1)
					return origAdj.Commit(c, req)
				},
			}
			return nil
		}}
		defer func() {
			l.adj = origAdj
			l.journal = origJournal
		}()

		err := r2Drop(t.Context(), l, "DROP TABLE a CASCADE")
		wantReason(t, "buildAgain readLSN LEADER_UNAVAILABLE", err, reasons.LeaderUnavailable)
		if _, isMeta := errors.AsType[*metaCommitError](err); isMeta {
			t.Fatalf("metaCommitError leaked to caller: %T", err)
		}
		rec := readJobRecordTest(t, l, j)
		if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != 1 || commitsAfter.Load() != 0 {
			t.Fatalf("state=%s stop_seq=%d commitsAfter=%d, want PAUSED, 1, 0", rec.State(), rec.StopSeq, commitsAfter.Load())
		}
	})
}

func TestR3CancelAfterPauseCommit(t *testing.T) {
	for _, tc := range []struct {
		name         string
		cancelBefore bool
	}{
		{name: "cancel_after_orig_commit", cancelBefore: false},
		{name: "cancel_before_orig_commit", cancelBefore: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
			j := startCrossUpdate(t, l, "a")
			br := &countingBarrierRouter{ShardRouter: l.router}
			l.router = br
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			orig := l.adj
			var n atomic.Int64
			var seenCtxErr error
			l.adj = &dmlCaptureAdjudicator{
				Adjudicator: orig,
				commitFn: func(c context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
					cur := n.Add(1)
					if cur == 1 && tc.cancelBefore {
						cancel()
						seenCtxErr = c.Err()
					}
					ans, err := orig.Commit(c, req)
					if cur == 1 && !tc.cancelBefore {
						cancel()
					}
					return ans, err
				},
			}
			err := r2Drop(ctx, l, "DROP TABLE a CASCADE")
			l.adj = orig
			if tc.cancelBefore && seenCtxErr != nil {
				t.Fatalf("pause commit saw cancelled ctx: %v", seenCtxErr)
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err=%v, want context.Canceled", err)
			}
			if got := br.calls.Load(); got != 0 {
				t.Fatalf("AwaitJobStopBarrier called %d times after cancel, want 0", got)
			}
			rec := readJobRecordTest(t, l, j)
			if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != 2 {
				t.Fatalf("job after cancel = (state=%s stop_seq=%d), want (RUNNING, 2)", rec.State(), rec.StopSeq)
			}
			wantReservation(t, l, "a", j, 2, false)
		})
	}
}
