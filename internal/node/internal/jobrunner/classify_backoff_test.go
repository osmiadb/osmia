package jobrunner

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func TestClassifyAllReasonsExhaustive(t *testing.T) {
	want := map[reasons.Error]reasonClass{
		reasons.LeaderUnavailable:     classLeader,
		reasons.DiskFull:              classDiskFull,
		reasons.TxConflict:            classRetry,
		reasons.IssuerKeysUnavailable: classRetry,
		reasons.CommitResultUnknown:   classRetry,
		reasons.QueryKilled:           classRetry,
		reasons.JobInProgress:         classRetry,
		reasons.InvalidState:          classRetry,
		reasons.TenantNotDrained:      classRetry,
		reasons.TenantFenced:          classRetry,
		reasons.ObjectNotFound:        classRetry,
		reasons.BufferFull:            classRetry,
		reasons.TenantQuotaExceeded:   classRetry,
		reasons.SnapshotExpired:       classRetry,
		reasons.ServerBusy:            classRetry,
		reasons.DeadlineExceeded:      classRetry,
		reasons.Cancelled:             classRetry,
		reasons.CheckViolation:        classJob,
		reasons.NotNullViolation:      classJob,
		reasons.ReferenceViolation:    classJob,
		reasons.DependentsExist:       classJob,
		reasons.UniqueViolation:       classJob,
		reasons.NamedEventExists:      classJob,
		reasons.ObjectAlreadyExists:   classJob,
		reasons.InvalidValue:          classJob,
		reasons.ValueOutOfRange:       classJob,
		reasons.DivisionByZero:        classJob,
		reasons.TxTooLarge:            classJob,
		reasons.SizeLimitExceeded:     classJob,
		reasons.PermissionDenied:      classJob,
		reasons.AssertionFailed:       classDefect,
		reasons.ReceiptInvalid:        classDefect,
		reasons.WatermarkInvalid:      classDefect,
		reasons.IdempotencyKeyReused:  classDefect,
		reasons.SqlSyntax:             classDefect,
		reasons.TypeMismatch:          classDefect,
		reasons.TenantMismatch:        classDefect,
		reasons.InvalidRequest:        classDefect,
		reasons.Unauthenticated:       classDefect,
		reasons.Unimplemented:         classDefect,
		reasons.Internal:              classDefect,
	}
	all := reasons.All()
	if len(all) != 41 {
		t.Fatalf("reasons.All() len = %d, want 41", len(all))
	}
	if len(want) != len(all) {
		t.Fatalf("want map len = %d, reasons.All() len = %d", len(want), len(all))
	}
	for _, r := range all {
		wc, ok := want[r]
		if !ok {
			t.Fatalf("missing expected class for reason %s", r.Reason())
		}
		if got := errReasonClasses.Get(r); got != wc {
			t.Errorf("reason %s class = %d, want %d", r.Reason(), got, wc)
		}
		de := dberr.New(r, "msg")
		clAllow := classifyError(de, true)
		clDeny := classifyError(de, false)
		switch wc {
		case classLeader:
			if clAllow.sev != sevLeader || clDeny.sev != sevLeader {
				t.Errorf("%s severities = (%d, %d), want sevLeader", r.Reason(), clAllow.sev, clDeny.sev)
			}
		case classDiskFull:
			if clAllow.sev != sevDiskFull || clDeny.sev != sevDiskFull {
				t.Errorf("%s severities = (%d, %d), want sevDiskFull", r.Reason(), clAllow.sev, clDeny.sev)
			}
		case classRetry:
			if clAllow.sev != sevRetry || clDeny.sev != sevRetry {
				t.Errorf("%s severities = (%d, %d), want sevRetry", r.Reason(), clAllow.sev, clDeny.sev)
			}
		case classJob:
			if clAllow.sev != sevJob || clDeny.sev != sevRetry {
				t.Errorf("%s severities = (%d, %d), want (sevJob, sevRetry)", r.Reason(), clAllow.sev, clDeny.sev)
			}
		case classDefect:
			if clAllow.sev != sevDefect || clDeny.sev != sevDefect {
				t.Errorf("%s severities = (%d, %d), want sevDefect", r.Reason(), clAllow.sev, clDeny.sev)
			}
		}
	}
	// Zero reasons.Error{} must fail closed to classDefect / sevDefect.
	if got := errReasonClasses.Get(reasons.Error{}); got != classDefect {
		t.Fatalf("zero reasons.Error{} class = %d, want classDefect", got)
	}
	if got := classifyError(dberr.New(reasons.Error{}, "zero"), true); got.sev != sevDefect {
		t.Fatalf("zero *dberr.Error severity = %d, want sevDefect", got.sev)
	}
}

func TestClassifyMixedJoinPairsAndDefinedReasonCause(t *testing.T) {
	writeFailed := diskerr.WriteFailed(errors.New("eio"))
	stalled := &vfs.StallError{Op: "fsync", Path: "wal"}
	retryErr := dberr.New(reasons.TxConflict, "conflict")
	defectErr := dberr.New(reasons.AssertionFailed, "invariant broken")
	untypedErr := errors.New("unexpected raw value secret")
	leaderErr := dberr.New(reasons.LeaderUnavailable, "lost")
	jobErr := dberr.New(reasons.CheckViolation, "check failed")
	diskFullErr := dberr.New(reasons.DiskFull, "disk full")

	cases := []struct {
		name         string
		a, b         error
		allowJobFail bool
		wantSev      errSeverity
		wantWinner   error
	}{
		{name: "shutdown_vs_write_failed", a: context.Canceled, b: writeFailed, allowJobFail: true, wantSev: sevFatal, wantWinner: writeFailed},
		{name: "leader_vs_stalled", a: leaderErr, b: stalled, allowJobFail: true, wantSev: sevFatal, wantWinner: stalled},
		{name: "retry_vs_defect", a: retryErr, b: defectErr, allowJobFail: true, wantSev: sevDefect, wantWinner: defectErr},
		{name: "retry_vs_untyped", a: retryErr, b: untypedErr, allowJobFail: true, wantSev: sevDefect, wantWinner: untypedErr},
		{name: "leader_vs_job_allow", a: leaderErr, b: jobErr, allowJobFail: true, wantSev: sevJob, wantWinner: jobErr},
		{name: "diskfull_vs_job_disallow", a: diskFullErr, b: jobErr, allowJobFail: false, wantSev: sevDiskFull, wantWinner: diskFullErr},
	}
	for _, tc := range cases {
		for _, order := range []struct {
			label string
			err   error
		}{
			{"ab", errors.Join(tc.a, tc.b)},
			{"ba", errors.Join(tc.b, tc.a)},
			{"wrapped_ab", fmt.Errorf("outer: %w", errors.Join(fmt.Errorf("a: %w", tc.a), fmt.Errorf("b: %w", tc.b)))},
			{"wrapped_ba", fmt.Errorf("outer: %w", errors.Join(fmt.Errorf("b: %w", tc.b), fmt.Errorf("a: %w", tc.a)))},
		} {
			t.Run(tc.name+"/"+order.label, func(t *testing.T) {
				cl := classifyError(order.err, tc.allowJobFail)
				if cl.sev != tc.wantSev {
					t.Fatalf("sev = %d, want %d", cl.sev, tc.wantSev)
				}
				if !errors.Is(cl.err, tc.wantWinner) {
					t.Fatalf("winningErr = %v, want %v", cl.err, tc.wantWinner)
				}
				if tc.name == "retry_vs_defect" {
					if detail := halt.Detail(cl.err); !strings.Contains(detail, "invariant broken") || strings.Contains(detail, "conflict") {
						t.Fatalf("halt.Detail(winningErr) = %q, want defect detail without retry", detail)
					}
				}
			})
		}
	}

	// A *dberr.Error with a defined Reason() keeps its class despite an untyped internal cause.
	wrappedRetry := fmt.Errorf("outer: %w", dberr.New(reasons.TxConflict, "conflict").With())
	_ = wrappedRetry
	// Verify via errors.Join inside a plain wrapper and via dberr.Internal wrapping fatal.
	if cl := classifyError(dberr.Internal(writeFailed), true); cl.sev != sevFatal {
		t.Fatalf("dberr.Internal(writeFailed) sev = %d, want sevFatal", cl.sev)
	}
	if cl := classifyError(dberr.Internal(untypedErr), true); cl.sev != sevDefect || cl.dbErr == nil {
		t.Fatalf("dberr.Internal(untyped) = %+v, want sevDefect preserving dbErr", cl)
	}
	// attachJobID attaches JobID to untyped defect errors without leaking raw text.
	jid := testJobID(0xab)
	attached := attachJobID(classifyError(untypedErr, false), opt.Some(jid))
	rec := halt.Record(attached)
	if rec.Event() != "bug_detected" {
		t.Fatalf("event = %q, want bug_detected", rec.Event())
	}
	detail := halt.Detail(attached)
	if !strings.Contains(detail, jid.String()) || strings.Contains(detail, "secret") {
		t.Fatalf("detail = %q, want job ID %s without raw text", detail, jid.String())
	}
}

func TestAllStepsPropagateDefectAndNonRecursiveFailDDLJob(t *testing.T) {
	jid := testJobID(0x11)
	defect := dberr.New(reasons.AssertionFailed, "boom defect")
	retry := dberr.New(reasons.TxConflict, "conflict")
	mixedDefect := errors.Join(retry, defect)
	untyped := errors.New("raw sensitive payload")

	t.Run("metaStep_mixed_join_logs_defect", func(t *testing.T) {
		f := newFakeHarness()
		f.jobs = []queryprocessor.MetaDDLJob{makeMetaJob(jid, false, catalog.StageDeleteOnly, false, 10)}
		r, cfg := f.runner(t, clock.NewVirtual(clock.Real{}))
		cfg.PromoteDDLJob = func(context.Context, ids.JobID, ids.ObjectID, catalog.SchemaStage) (queryprocessor.StageTransitionResult, error) {
			return queryprocessor.StageTransitionResult{}, mixedDefect
		}
		bind(r, cfg)
		next, err := r.metaStep(t.Context())
		if next != (background.Idle()) || err == nil {
			t.Fatalf("metaStep = (%+v, %v), want (Idle, defect)", next, err)
		}
		if rec := halt.Record(err); rec.Event() != "bug_detected" {
			t.Fatalf("event = %q, want bug_detected", rec.Event())
		}
		if detail := halt.Detail(err); !strings.Contains(detail, "boom defect") || strings.Contains(detail, "conflict") {
			t.Fatalf("halt.Detail = %q, want defect branch only", detail)
		}
	})

	t.Run("metaStep_untyped_at_job_site_logs_job_id", func(t *testing.T) {
		f := newFakeHarness()
		f.jobs = []queryprocessor.MetaDDLJob{makeMetaJob(jid, false, catalog.StageDeleteOnly, false, 10)}
		r, cfg := f.runner(t, clock.NewVirtual(clock.Real{}))
		cfg.PromoteDDLJob = func(context.Context, ids.JobID, ids.ObjectID, catalog.SchemaStage) (queryprocessor.StageTransitionResult, error) {
			return queryprocessor.StageTransitionResult{}, untyped
		}
		bind(r, cfg)
		_, err := r.metaStep(t.Context())
		if err == nil {
			t.Fatal("expected defect stop error")
		}
		if detail := halt.Detail(err); !strings.Contains(detail, jid.String()) || strings.Contains(detail, "sensitive") {
			t.Fatalf("halt.Detail = %q, want job ID %s without raw text", detail, jid.String())
		}
	})

	t.Run("metaDMLStep_defect_propagates_out_of_metaStep", func(t *testing.T) {
		f := newFakeHarness()
		r, cfg := f.runner(t, clock.NewVirtual(clock.Real{}))
		cfg.ListActiveMetaDMLJobs = func(context.Context) ([]queryprocessor.MetaDMLJob, error) {
			return nil, mixedDefect
		}
		cfg.FinalizeCrossTenantDMLJob = func(context.Context, ids.JobID, ids.ObjectID, uint64) (queryprocessor.StageTransitionResult, error) {
			return queryprocessor.StageTransitionResult{}, nil
		}
		bind(r, cfg)
		next, err := r.metaStep(t.Context())
		if next != (background.Idle()) || !errors.Is(err, defect) {
			t.Fatalf("metaStep(metaDMLStep defect) = (%+v, %v), want (Idle, defect)", next, err)
		}
	})

	t.Run("shardStep_defect_propagates", func(t *testing.T) {
		f := newFakeHarness()
		f.jobs = []queryprocessor.MetaDDLJob{makeMetaJob(jid, false, catalog.StageWriteOnly, false, 10)}
		f.tasks[shardmap.GlobalID] = []queryprocessor.PendingDDLTask{pendingTask(2, jid)}
		f.chunkErr = map[ids.JobID]error{jid: untyped}
		r, cfg := f.runner(t, clock.NewVirtual(clock.Real{}))
		bind(r, cfg)
		next, err := r.shardStep(t.Context(), r.byID[shardmap.GlobalID])
		if next != (background.Idle()) || err == nil {
			t.Fatalf("shardStep = (%+v, %v), want (Idle, err)", next, err)
		}
		if detail := halt.Detail(err); !strings.Contains(detail, jid.String()) || strings.Contains(detail, "sensitive") {
			t.Fatalf("halt.Detail = %q, want job ID %s without raw text", detail, jid.String())
		}
	})

	t.Run("shardStep_dml_untyped_logs_job_id", func(t *testing.T) {
		f := newFakeHarness()
		r, cfg := f.runner(t, clock.NewVirtual(clock.Real{}))
		cfg.ListShardActiveDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
			if sid != shardmap.GlobalID {
				return nil, nil
			}
			return []queryprocessor.ActiveDMLTask{{TableID: 10, JobID: jid, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0}}, nil
		}
		cfg.ExecuteDMLChunk = func(context.Context, ids.ShardID, queryprocessor.ActiveDMLTask, int) (queryprocessor.DMLChunkOutcome, error) {
			return nil, untyped
		}
		bind(r, cfg)
		next, err := r.shardStep(t.Context(), r.byID[shardmap.GlobalID])
		if next != (background.Idle()) || err == nil {
			t.Fatalf("shardStep(DML) = (%+v, %v), want (Idle, err)", next, err)
		}
		if detail := halt.Detail(err); !strings.Contains(detail, jid.String()) || strings.Contains(detail, "sensitive") {
			t.Fatalf("halt.Detail = %q, want job ID %s without raw text", detail, jid.String())
		}
	})

	t.Run("shardStep_cross_dml_untyped_logs_job_id", func(t *testing.T) {
		f := newFakeHarness()
		r, cfg := f.runner(t, clock.NewVirtual(clock.Real{}))
		cfg.ListShardCrossTenantDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.CrossTenantDMLTask, error) {
			if sid != shardmap.GlobalID {
				return nil, nil
			}
			return []queryprocessor.CrossTenantDMLTask{{TableID: 20, JobID: jid, TenantTypeID: 0, StopSeq: 0}}, nil
		}
		cfg.ExecuteCrossTenantDMLChunk = func(context.Context, ids.ShardID, queryprocessor.CrossTenantDMLTask, int, queryprocessor.CrossTenantChunkHooks) (queryprocessor.DMLChunkOutcome, error) {
			return nil, untyped
		}
		bind(r, cfg)
		next, err := r.shardStep(t.Context(), r.byID[shardmap.GlobalID])
		if next != (background.Idle()) || err == nil {
			t.Fatalf("shardStep(CrossDML) = (%+v, %v), want (Idle, err)", next, err)
		}
		if detail := halt.Detail(err); !strings.Contains(detail, jid.String()) || strings.Contains(detail, "sensitive") {
			t.Fatalf("halt.Detail = %q, want job ID %s without raw text", detail, jid.String())
		}
	})

	t.Run("retentionStep_defect_propagates", func(t *testing.T) {
		f := newFakeHarness()
		r, cfg := f.runner(t, clock.NewVirtual(clock.Real{}))
		cfg.ReadShardJobSnapshotChunk = func(context.Context, ids.ShardID, opt.Val[queryprocessor.JobScanCursor], int) (queryprocessor.JobShardSnapshotChunk, error) {
			return queryprocessor.JobShardSnapshotChunk{}, mixedDefect
		}
		bind(r, cfg)
		next, err := r.retentionStep(t.Context(), r.metaRetention)
		if next != (background.Idle()) || !errors.Is(err, defect) {
			t.Fatalf("retentionStep = (%+v, %v), want (Idle, defect)", next, err)
		}
	})

	t.Run("FailDDLJob_job_reason_does_not_recurse", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			f := newFakeHarness()
			f.jobs = []queryprocessor.MetaDDLJob{makeMetaJob(jid, false, catalog.StageDeleteOnly, false, 10)}
			r, cfg := f.runner(t, v)
			var failCalls int
			cfg.PromoteDDLJob = func(context.Context, ids.JobID, ids.ObjectID, catalog.SchemaStage) (queryprocessor.StageTransitionResult, error) {
				return queryprocessor.StageTransitionResult{}, dberr.New(reasons.CheckViolation, "violated")
			}
			cfg.FailDDLJob = func(context.Context, ids.JobID, ids.ObjectID, reasons.Error, string) (queryprocessor.StageTransitionResult, error) {
				failCalls++
				return queryprocessor.StageTransitionResult{}, dberr.New(reasons.InvalidValue, "fail returned job error")
			}
			bind(r, cfg)
			next, err := r.metaStep(t.Context())
			if err != nil || failCalls != 1 || next != (background.Until(retryInterval)) {
				t.Fatalf("metaStep = (%+v, %v) failCalls=%d, want (Until(%v), nil, failCalls=1)", next, err, failCalls, retryInterval)
			}
		})
	})
}

func TestIndependentBackoffScopesAndSettlementKey(t *testing.T) {
	t.Run("settlementBackoff_record_block_and_reset", func(t *testing.T) {
		b := newBackoffState()
		gen := b.gen
		delay, ok := b.recordExp(gen, settlementBackoff{}, 0)
		if !ok || delay != retryInterval {
			t.Fatalf("recordExp(settlementBackoff) = (%v, %t), want (%v, true)", delay, ok, retryInterval)
		}
		if b.due(settlementBackoff{}, retryInterval/2) {
			t.Fatal("settlementBackoff reported due before deadline")
		}
		if at, found := b.earliestAfter(0); !found || at != retryInterval {
			t.Fatalf("earliestAfter(0) = (%v, %t), want (%v, true)", at, found, retryInterval)
		}
		b.resetTerm()
		if !b.due(settlementBackoff{}, 0) {
			t.Fatal("settlementBackoff remained blocked after resetTerm")
		}
	})

	t.Run("pauseBackoff_gates_everything", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			f := newFakeHarness()
			r, cfg := f.runner(t, v)
			var pauseCalls, listCalls int
			cfg.IsBackgroundPaused = func(context.Context) (bool, error) {
				pauseCalls++
				return false, dberr.New(reasons.ServerBusy, "busy")
			}
			cfg.ListActiveMetaDDLJobs = func(context.Context) ([]queryprocessor.MetaDDLJob, error) {
				listCalls++
				return nil, nil
			}
			bind(r, cfg)
			if _, err := r.metaStep(t.Context()); err != nil {
				t.Fatal(err)
			}
			// Early retry must not call pause or list.
			if _, err := r.metaStep(t.Context()); err != nil {
				t.Fatal(err)
			}
			if pauseCalls != 1 || listCalls != 0 {
				t.Fatalf("calls = (pause=%d, list=%d), want (1, 0)", pauseCalls, listCalls)
			}
		})
	})

	t.Run("failed_ListActiveMetaDDLJobs_allows_metaDMLStep", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			f := newFakeHarness()
			r, cfg := f.runner(t, v)
			var dmlListed int
			cfg.ListActiveMetaDDLJobs = func(context.Context) ([]queryprocessor.MetaDDLJob, error) {
				return nil, dberr.New(reasons.ServerBusy, "ddl list down")
			}
			cfg.ListActiveMetaDMLJobs = func(context.Context) ([]queryprocessor.MetaDMLJob, error) {
				dmlListed++
				return nil, nil
			}
			cfg.FinalizeCrossTenantDMLJob = func(context.Context, ids.JobID, ids.ObjectID, uint64) (queryprocessor.StageTransitionResult, error) {
				return queryprocessor.StageTransitionResult{}, nil
			}
			bind(r, cfg)
			if _, err := r.metaStep(t.Context()); err != nil {
				t.Fatal(err)
			}
			if dmlListed != 1 {
				t.Fatalf("metaDMLStep list calls = %d, want 1", dmlListed)
			}
		})
	})

	t.Run("failed_ListShardPendingDDL_allows_DML_and_preserves_backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			f := newFakeHarness()
			jDDL, jDML := testJobID(1), testJobID(2)
			r, cfg := f.runner(t, v)
			w := r.byID["shard_1"]
			r.shardRecordFixed(w, w.backoff.gen, jobBackoff{kind: listShardPendingDDL, ID: jDDL}, time.Second)
			var dmlRan int
			cfg.ListShardPendingDDL = func(context.Context, ids.ShardID) ([]queryprocessor.PendingDDLTask, error) {
				return nil, dberr.New(reasons.ServerBusy, "ddl list down")
			}
			cfg.ListShardActiveDMLJobs = func(context.Context, ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
				return []queryprocessor.ActiveDMLTask{{TableID: 10, JobID: jDML, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0}}, nil
			}
			cfg.ExecuteDMLChunk = func(context.Context, ids.ShardID, queryprocessor.ActiveDMLTask, int) (queryprocessor.DMLChunkOutcome, error) {
				dmlRan++
				return queryprocessor.DMLChunkAdvanced{Done: true}, nil
			}
			bind(r, cfg)
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if dmlRan != 1 {
				t.Fatalf("dmlRan = %d, want 1", dmlRan)
			}
			if w.backoff.due(jobBackoff{kind: listShardPendingDDL, ID: jDDL}, 0) {
				t.Fatal("failed ListShardPendingDDL prematurely pruned DDL jobBackoff")
			}
			// Under IsDiskFull, DDL list is skipped and jobBackoff stays preserved.
			f.mu.Lock()
			f.diskFull = true
			f.mu.Unlock()
			cfg.ListShardPendingDDL = func(context.Context, ids.ShardID) ([]queryprocessor.PendingDDLTask, error) {
				t.Fatal("ListShardPendingDDL must not run under IsDiskFull")
				return nil, nil
			}
			bind(r, cfg)
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if w.backoff.due(jobBackoff{kind: listShardPendingDDL, ID: jDDL}, 0) {
				t.Fatal("IsDiskFull DDL skip prematurely pruned DDL jobBackoff")
			}
		})
	})

	t.Run("partial_ReadShardProgress_plus_UpdateJobProgress_keeps_jobBackoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			f := newFakeHarness()
			jid := testJobID(3)
			f.jobs = []queryprocessor.MetaDDLJob{makeMetaJob(jid, true, catalog.StageWriteOnly, false, 10)}
			r, cfg := f.runner(t, v)
			var updates int
			cfg.ReadShardProgress = func(_ context.Context, sid ids.ShardID, _ ids.TenantTypeID, _ ids.JobID) (jobfmt.JobProgress, bool, error) {
				if sid == "shard_1" {
					return jobfmt.JobProgress{}, false, dberr.New(reasons.ServerBusy, "shard_1 down")
				}
				return jobfmt.JobProgress{JobID: jid, StopSeq: 0, ProcessedRows: 5, Cursor: jobfmt.CursorNotStarted{}}, true, nil
			}
			cfg.UpdateJobProgress = func(context.Context, ids.JobID, uint64) error {
				updates++
				return nil
			}
			bind(r, cfg)
			next, err := r.metaStep(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if updates != 1 {
				t.Fatalf("updates = %d, want 1", updates)
			}
			if next != background.Until(retryInterval) {
				t.Fatalf("next = %+v, want Until(%v)", next, retryInterval)
			}
			if r.metaDue(jobBackoff{kind: listMetaDDL, ID: jid}, 0) {
				t.Fatal("successful UpdateJobProgress cleared jobBackoff despite failed ReadShardProgress")
			}
		})
	})

	t.Run("failed_post_finalize_SyncAllTo_retries_via_pendingCatSyncVer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			f := newFakeHarness()
			jid := testJobID(4)
			f.jobs = []queryprocessor.MetaDDLJob{makeMetaJob(jid, false, catalog.StageWriteOnly, false, 10)}
			f.progress[shardmap.GlobalID] = map[ids.JobID]jobfmt.JobProgress{
				jid: {JobID: jid, StopSeq: 1, ProcessedRows: 1, Cursor: jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1}},
			}
			const finVer = logentry.LSN(44)
			f.finalizeCatalogLSN = finVer
			r, cfg := f.runner(t, v)
			var syncAttempts []logentry.LSN
			failSync := true
			f.syncFn = func(ver logentry.LSN) error {
				syncAttempts = append(syncAttempts, ver)
				if ver == finVer && failSync {
					return dberr.New(reasons.LeaderUnavailable, "data shard down")
				}
				return nil
			}
			bind(r, cfg)
			next, err := r.metaStep(t.Context())
			if err != nil || next != background.Until(retryInterval) {
				t.Fatalf("step 1 = (%+v, %v), want Until(%v)", next, err, retryInterval)
			}
			// Terminal job is now gone from ListActiveMetaDDLJobs, yet pendingCatSyncVer stays finVer.
			f.mu.Lock()
			f.jobs = nil
			f.mu.Unlock()
			if _, err := r.metaStep(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got := len(syncAttempts); got != 2 {
				t.Fatalf("syncAttempts before deadline = %v, want 2 ([10 44])", syncAttempts)
			}
			failSync = false
			if _, err := v.Advance(retryInterval); err != nil {
				t.Fatal(err)
			}
			if _, err := r.metaStep(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(syncAttempts, []logentry.LSN{10, finVer, finVer}) {
				t.Fatalf("syncAttempts = %v, want [10 %d %d]", syncAttempts, finVer, finVer)
			}
			if r.metaBackoff.pendingCatSyncVer != 0 {
				t.Fatalf("pendingCatSyncVer = %d, want 0 after sync succeeded", r.metaBackoff.pendingCatSyncVer)
			}
		})
	})
}

func TestResetTermBackoffGenFenceAndPreservesPendingCatSyncVer(t *testing.T) {
	t.Run("meta_and_data_reset_drop_stale_in_flight_backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			f := newFakeHarness()
			r, cfg := f.runner(t, v)
			// Pre-populate shard_2 backoff to verify Data-only reset leaves it untouched.
			r.shardRecordFixed(r.byID["shard_2"], r.byID["shard_2"].backoff.gen, sweepBackoff{}, time.Second)

			entered := make(chan struct{})
			release := make(chan struct{})
			cfg.ListActiveMetaDDLJobs = func(context.Context) ([]queryprocessor.MetaDDLJob, error) {
				close(entered)
				<-release
				return nil, dberr.New(reasons.ServerBusy, "stale meta error")
			}
			bind(r, cfg)

			resCh := make(chan background.Next, 1)
			go func() {
				next, err := r.metaStep(t.Context())
				if err != nil {
					t.Errorf("metaStep err = %v", err)
				}
				resCh <- next
			}()
			<-entered
			// ResetTerm(MetaID) resets Meta and every Data Shard worker.
			r.ResetTerm(shardmap.MetaID)
			close(release)
			if got := <-resCh; got != background.Now() {
				t.Fatalf("stale Meta step returned %+v, want Now()", got)
			}
			if !r.metaDue(listBackoff{kind: listMetaDDL}, 0) {
				t.Fatal("stale Meta error installed backoff after ResetTerm(MetaID)")
			}
			if !r.byID["shard_2"].backoff.due(sweepBackoff{}, 0) {
				t.Fatal("ResetTerm(MetaID) did not clear shard_2 backoff")
			}

			// Data-only reset drops stale shard_1 error without clearing shard_2.
			r.shardRecordFixed(r.byID["shard_2"], r.byID["shard_2"].backoff.gen, sweepBackoff{}, time.Second)
			sEntered := make(chan struct{})
			sRelease := make(chan struct{})
			cfg.ListShardPendingDDL = func(context.Context, ids.ShardID) ([]queryprocessor.PendingDDLTask, error) {
				close(sEntered)
				<-sRelease
				return nil, dberr.New(reasons.ServerBusy, "stale shard error")
			}
			bind(r, cfg)
			sResCh := make(chan background.Next, 1)
			go func() {
				next, err := r.shardStep(t.Context(), r.byID["shard_1"])
				if err != nil {
					t.Errorf("shardStep err = %v", err)
				}
				sResCh <- next
			}()
			<-sEntered
			r.ResetTerm("shard_1")
			close(sRelease)
			if got := <-sResCh; got != background.Now() {
				t.Fatalf("stale shard_1 step returned %+v, want Now()", got)
			}
			if !r.byID["shard_1"].backoff.due(listBackoff{kind: listShardPendingDDL}, 0) {
				t.Fatal("stale shard_1 error installed backoff after ResetTerm(shard_1)")
			}
			if r.byID["shard_2"].backoff.due(sweepBackoff{}, 0) {
				t.Fatal("ResetTerm(shard_1) cleared shard_2 backoff")
			}
		})
	})

	t.Run("reset_preserves_pendingCatSyncVer_on_meta_and_data", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			f := newFakeHarness()
			r, cfg := f.runner(t, v)
			const syncVer = logentry.LSN(77)
			var synced []logentry.LSN
			f.syncFn = func(ver logentry.LSN) error {
				synced = append(synced, ver)
				return nil
			}
			bind(r, cfg)

			r.metaMu.Lock()
			r.metaBackoff.raiseCatSync(syncVer)
			r.metaMu.Unlock()
			r.metaRecordExp(t.Context(), &cfg, r.metaGen(), catSyncBackoff{}, "SyncAllTo", opt.None[ids.JobID](), dberr.New(reasons.ServerBusy, "down"))
			r.ResetTerm(shardmap.MetaID)
			if _, err := r.metaStep(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(synced, []logentry.LSN{syncVer}) {
				t.Fatalf("Meta synced after ResetTerm = %v, want [%d]", synced, syncVer)
			}

			synced = nil
			w := r.byID["shard_1"]
			w.mu.Lock()
			w.backoff.raiseCatSync(syncVer)
			w.mu.Unlock()
			r.shardRecordExp(t.Context(), &cfg, w, w.backoff.gen, catSyncBackoff{}, "SyncAllTo", opt.None[ids.JobID](), dberr.New(reasons.ServerBusy, "down"), false)
			r.ResetTerm("shard_1")
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(synced, []logentry.LSN{syncVer}) {
				t.Fatalf("shard_1 synced after ResetTerm = %v, want [%d]", synced, syncVer)
			}
		})
	})

	t.Run("nil_runner_ResetTerm_is_noop", func(t *testing.T) {
		var r *Runner
		r.ResetTerm(shardmap.MetaID)
		r.ResetTerm("shard_1")
	})
}

func TestPersistentNilErrorFairnessAllKinds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		f := newFakeHarness()
		jDDLBad, jDDLGood := testJobID(0x11), testJobID(0x12)
		jDMLBad, jDMLGood := testJobID(0x21), testJobID(0x22)
		jXBad, jXGood := testJobID(0x31), testJobID(0x32)
		f.jobs = []queryprocessor.MetaDDLJob{
			makeMetaJob(jDDLBad, false, catalog.StageWriteOnly, false, 10),
			makeMetaJob(jDDLGood, false, catalog.StageWriteOnly, false, 10),
		}
		f.tasks[shardmap.GlobalID] = []queryprocessor.PendingDDLTask{pendingTask(2, jDDLBad), pendingTask(3, jDDLGood)}

		r, cfg := f.runner(t, v)
		var (
			mu       sync.Mutex
			ddlCalls = map[ids.JobID]int{}
			dmlCalls = map[ids.JobID]int{}
			xCalls   = map[ids.JobID]int{}
			dmlDone  bool
			xDone    bool
		)
		f.chunkFn = func(_ ids.ShardID, task queryprocessor.PendingDDLTask, maxRows int, _ bool) queryprocessor.ChunkOutcome {
			mu.Lock()
			ddlCalls[task.JobID]++
			mu.Unlock()
			if task.JobID == jDDLBad {
				return queryprocessor.ChunkConflict{}
			}
			f.mu.Lock()
			f.tasks[shardmap.GlobalID] = []queryprocessor.PendingDDLTask{pendingTask(2, jDDLBad)}
			f.mu.Unlock()
			return queryprocessor.ChunkAdvanced{Done: true}
		}
		cfg.ListShardActiveDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
			if sid != shardmap.GlobalID {
				return nil, nil
			}
			out := []queryprocessor.ActiveDMLTask{{TableID: 10, JobID: jDMLBad, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0}}
			mu.Lock()
			if !dmlDone {
				out = append(out, queryprocessor.ActiveDMLTask{TableID: 11, JobID: jDMLGood, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0})
			}
			mu.Unlock()
			return out, nil
		}
		cfg.ExecuteDMLChunk = func(_ context.Context, _ ids.ShardID, task queryprocessor.ActiveDMLTask, _ int) (queryprocessor.DMLChunkOutcome, error) {
			mu.Lock()
			dmlCalls[task.JobID]++
			if task.JobID == jDMLGood {
				dmlDone = true
				mu.Unlock()
				return queryprocessor.DMLChunkAdvanced{Done: true}, nil
			}
			mu.Unlock()
			return queryprocessor.DMLChunkNotLeader{}, nil
		}
		cfg.ListShardCrossTenantDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.CrossTenantDMLTask, error) {
			if sid != shardmap.GlobalID {
				return nil, nil
			}
			out := []queryprocessor.CrossTenantDMLTask{{TableID: 20, JobID: jXBad, TenantTypeID: 0, StopSeq: 0}}
			mu.Lock()
			if !xDone {
				out = append(out, queryprocessor.CrossTenantDMLTask{TableID: 21, JobID: jXGood, TenantTypeID: 0, StopSeq: 0})
			}
			mu.Unlock()
			return out, nil
		}
		cfg.ExecuteCrossTenantDMLChunk = func(_ context.Context, _ ids.ShardID, task queryprocessor.CrossTenantDMLTask, _ int, _ queryprocessor.CrossTenantChunkHooks) (queryprocessor.DMLChunkOutcome, error) {
			mu.Lock()
			xCalls[task.JobID]++
			if task.JobID == jXGood {
				xDone = true
				mu.Unlock()
				return queryprocessor.DMLChunkAdvanced{Done: true}, nil
			}
			mu.Unlock()
			return queryprocessor.DMLChunkConflict{}, nil
		}
		r.Start(cfg)
		// Storm WakeShard while running for 2s; bad jobs must never starve good siblings.
		for range 20 {
			r.WakeShard(shardmap.GlobalID, false)
			backgroundtest.RunFor(t, r.executor, v, 50*time.Millisecond)
		}
		mu.Lock()
		defer mu.Unlock()
		if ddlCalls[jDDLGood] != 1 || dmlCalls[jDMLGood] != 1 || xCalls[jXGood] != 1 {
			t.Fatalf("good sibling completions = (ddl=%d dml=%d x=%d), want (1, 1, 1)", ddlCalls[jDDLGood], dmlCalls[jDMLGood], xCalls[jXGood])
		}
		// Wake storm must not skip backoff deadlines: jDMLBad starts at 100ms, 200ms, 400ms, 800ms -> at most 4 calls in 1s.
		if dmlCalls[jDMLBad] > 5 {
			t.Fatalf("jDMLBad called %d times in 1s under wake storm (backoff skipped)", dmlCalls[jDMLBad])
		}
	})

	t.Run("same_kind_conflict_escalation_and_diskfull_fairness", func(t *testing.T) {
		checkEscalation := func(t *testing.T, name string, diskFull bool, setup func(f *fakeHarness, r *Runner, cfg *Config, bad, good ids.JobID, record func(ids.JobID, int))) {
			t.Helper()
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					v := clock.NewVirtual(clock.Real{})
					f := newFakeHarness()
					f.diskFull = diskFull
					bad, good := testJobID(0x51), testJobID(0x52)
					var mu sync.Mutex
					var badSizes []int
					var badTS []time.Duration
					var goodRuns int
					r, cfg := f.runner(t, v)
					setup(f, r, &cfg, bad, good, func(id ids.JobID, maxRows int) {
						mu.Lock()
						defer mu.Unlock()
						if id == bad {
							badSizes = append(badSizes, maxRows)
							badTS = append(badTS, r.executor.Elapsed())
						} else {
							goodRuns++
						}
					})
					bind(r, cfg)
					w := r.byID[shardmap.GlobalID]
					// Run enough virtual time to halve maxRows to 1, exhaust aloneConflictThreshold,
					// and trigger exponential backoff (100ms, 200ms) while good sibling finishes immediately.
					for range 40 {
						if _, err := r.shardStep(t.Context(), w); err != nil {
							t.Fatal(err)
						}
						if _, err := v.Advance(conflictBackoffInterval); err != nil {
							t.Fatal(err)
						}
					}
					mu.Lock()
					defer mu.Unlock()
					if goodRuns != 1 {
						t.Fatalf("good sibling ran %d times, want 1", goodRuns)
					}
					if len(badSizes) == 0 || badSizes[len(badSizes)-1] != 1 {
						t.Fatalf("bad maxRows did not shrink to 1: %v", badSizes)
					}
					var maxGap time.Duration
					for i := 1; i < len(badTS); i++ {
						if gap := badTS[i] - badTS[i-1]; gap > maxGap {
							maxGap = gap
						}
					}
					if maxGap < retryInterval {
						t.Fatalf("conflict escalation did not enter exponential backoff: maxGap=%v < %v (ts=%v)", maxGap, retryInterval, badTS)
					}
				})
			})
		}

		checkEscalation(t, "ddl_conflict_escalation", false, func(f *fakeHarness, _ *Runner, cfg *Config, bad, good ids.JobID, record func(ids.JobID, int)) {
			f.jobs = []queryprocessor.MetaDDLJob{
				makeMetaJob(bad, false, catalog.StageWriteOnly, false, 10),
				makeMetaJob(good, false, catalog.StageWriteOnly, false, 10),
			}
			f.tasks[shardmap.GlobalID] = []queryprocessor.PendingDDLTask{pendingTask(2, bad), pendingTask(3, good)}
			cfg.ExecuteDDLChunk = func(_ context.Context, _ ids.ShardID, task queryprocessor.PendingDDLTask, _ jobfmt.JobOwner, maxRows int, _ bool) (queryprocessor.ChunkOutcome, error) {
				record(task.JobID, maxRows)
				if task.JobID == bad {
					return queryprocessor.ChunkConflict{}, nil
				}
				f.mu.Lock()
				f.tasks[shardmap.GlobalID] = []queryprocessor.PendingDDLTask{pendingTask(2, bad)}
				f.mu.Unlock()
				return queryprocessor.ChunkAdvanced{Done: true}, nil
			}
		})

		checkEscalation(t, "single_dml_conflict_escalation_diskfull", true, func(_ *fakeHarness, _ *Runner, cfg *Config, bad, good ids.JobID, record func(ids.JobID, int)) {
			goodDone := false
			cfg.ListShardActiveDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
				if sid != shardmap.GlobalID {
					return nil, nil
				}
				out := []queryprocessor.ActiveDMLTask{{TableID: 10, JobID: bad, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0}}
				if !goodDone {
					out = append(out, queryprocessor.ActiveDMLTask{TableID: 11, JobID: good, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0})
				}
				return out, nil
			}
			cfg.ExecuteDMLChunk = func(_ context.Context, _ ids.ShardID, task queryprocessor.ActiveDMLTask, maxRows int) (queryprocessor.DMLChunkOutcome, error) {
				record(task.JobID, maxRows)
				if task.JobID == bad {
					return queryprocessor.DMLChunkConflict{}, nil
				}
				goodDone = true
				return queryprocessor.DMLChunkAdvanced{Done: true}, nil
			}
		})

		checkEscalation(t, "cross_dml_conflict_escalation_diskfull", true, func(_ *fakeHarness, _ *Runner, cfg *Config, bad, good ids.JobID, record func(ids.JobID, int)) {
			goodDone := false
			cfg.ListShardCrossTenantDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.CrossTenantDMLTask, error) {
				if sid != shardmap.GlobalID {
					return nil, nil
				}
				out := []queryprocessor.CrossTenantDMLTask{{TableID: 20, JobID: bad, TenantTypeID: 0, StopSeq: 0}}
				if !goodDone {
					out = append(out, queryprocessor.CrossTenantDMLTask{TableID: 21, JobID: good, TenantTypeID: 0, StopSeq: 0})
				}
				return out, nil
			}
			cfg.ExecuteCrossTenantDMLChunk = func(_ context.Context, _ ids.ShardID, task queryprocessor.CrossTenantDMLTask, maxRows int, _ queryprocessor.CrossTenantChunkHooks) (queryprocessor.DMLChunkOutcome, error) {
				record(task.JobID, maxRows)
				if task.JobID == bad {
					return queryprocessor.DMLChunkConflict{}, nil
				}
				goodDone = true
				return queryprocessor.DMLChunkAdvanced{Done: true}, nil
			}
		})
	})

	t.Run("individual_FailDDLJob_Paused_does_not_block_sibling", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			f := newFakeHarness()
			j1, j2 := testJobID(0x41), testJobID(0x42)
			f.jobs = []queryprocessor.MetaDDLJob{
				makeMetaJob(j1, false, catalog.StageWriteOnly, false, 10),
				makeMetaJob(j2, false, catalog.StageWriteOnly, false, 10),
			}
			f.tasks[shardmap.GlobalID] = []queryprocessor.PendingDDLTask{pendingTask(2, j1), pendingTask(3, j2)}
			var j2Ran bool
			r, cfg := f.runner(t, v)
			f.chunkFn = func(_ ids.ShardID, task queryprocessor.PendingDDLTask, _ int, _ bool) queryprocessor.ChunkOutcome {
				if task.JobID == j1 {
					return queryprocessor.ChunkFailed{Reason: reasons.InvalidValue, Message: "bad"}
				}
				j2Ran = true
				return queryprocessor.ChunkAdvanced{Done: true}
			}
			cfg.FailDDLJob = func(context.Context, ids.JobID, ids.ObjectID, reasons.Error, string) (queryprocessor.StageTransitionResult, error) {
				return queryprocessor.StageTransitionResult{Paused: true}, nil
			}
			bind(r, cfg)
			w := r.byID[shardmap.GlobalID]
			next, err := r.shardStep(t.Context(), w)
			if err != nil || next != background.Now() {
				t.Fatalf("step 1 = (%+v, %v), want Now() so sibling j2 runs", next, err)
			}
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if !j2Ran {
				t.Fatal("individual res.Paused on j1 blocked sibling j2")
			}
		})
	})
}

func TestChunkErrorWithoutStopBarrierVsStopBarrierAllKinds(t *testing.T) {
	type kindSpec struct {
		name  string
		setup func(f *fakeHarness, cfg *Config, w *shardWorker, jid ids.JobID, run func(ctx context.Context) error)
	}
	kinds := []kindSpec{
		{
			name: "ddl",
			setup: func(f *fakeHarness, cfg *Config, _ *shardWorker, jid ids.JobID, run func(ctx context.Context) error) {
				f.jobs = []queryprocessor.MetaDDLJob{makeMetaJob(jid, false, catalog.StageWriteOnly, false, 10)}
				f.tasks[shardmap.GlobalID] = []queryprocessor.PendingDDLTask{pendingTask(2, jid)}
				cfg.ExecuteDDLChunk = func(ctx context.Context, _ ids.ShardID, _ queryprocessor.PendingDDLTask, _ jobfmt.JobOwner, _ int, _ bool) (queryprocessor.ChunkOutcome, error) {
					return nil, run(ctx)
				}
			},
		},
		{
			name: "single_dml",
			setup: func(_ *fakeHarness, cfg *Config, _ *shardWorker, jid ids.JobID, run func(ctx context.Context) error) {
				tn := keyspace.ForTenant(1, "t1")
				cfg.ListShardActiveDMLJobs = func(context.Context, ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
					return []queryprocessor.ActiveDMLTask{{TableID: 10, JobID: jid, Tenant: opt.Some(tn), StopSeq: 0}}, nil
				}
				cfg.ExecuteDMLChunk = func(ctx context.Context, _ ids.ShardID, _ queryprocessor.ActiveDMLTask, _ int) (queryprocessor.DMLChunkOutcome, error) {
					return nil, run(ctx)
				}
			},
		},
		{
			name: "cross_dml",
			setup: func(_ *fakeHarness, cfg *Config, _ *shardWorker, jid ids.JobID, run func(ctx context.Context) error) {
				cfg.ListShardCrossTenantDMLJobs = func(context.Context, ids.ShardID) ([]queryprocessor.CrossTenantDMLTask, error) {
					return []queryprocessor.CrossTenantDMLTask{{TableID: 20, JobID: jid, TenantTypeID: 1, StopSeq: 0}}, nil
				}
				cfg.ExecuteCrossTenantDMLChunk = func(ctx context.Context, _ ids.ShardID, _ queryprocessor.CrossTenantDMLTask, _ int, _ queryprocessor.CrossTenantChunkHooks) (queryprocessor.DMLChunkOutcome, error) {
					return nil, run(ctx)
				}
			},
		},
	}

	for _, k := range kinds {
		t.Run(k.name+"/bare_remote_canceled_backs_off", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				v := clock.NewVirtual(clock.Real{})
				f := newFakeHarness()
				r, cfg := f.runner(t, v)
				w := r.byID[shardmap.GlobalID]
				jid := testJobID(0x71)
				k.setup(f, &cfg, w, jid, func(context.Context) error { return context.Canceled })
				bind(r, cfg)
				next, err := r.shardStep(t.Context(), w)
				if err != nil || next != background.Until(retryInterval) {
					t.Fatalf("bare remote context.Canceled = (%+v, %v), want Until(%v)", next, err, retryInterval)
				}
			})
		})

		for _, barrier := range []struct {
			name   string
			target queryprocessor.StopBarrierTarget
		}{
			{"cancelJob", queryprocessor.StopOneJob{JobID: testJobID(0x72), StopSeq: 2}},
			{"cancelTenant", queryprocessor.StopTenantJobs{Tenant: keyspace.ForTenant(1, "t1")}},
			{"cancelAll", queryprocessor.StopAllJobs{}},
		} {
			if k.name != "single_dml" && barrier.name == "cancelTenant" {
				continue
			}
			t.Run(k.name+"/"+barrier.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					v := clock.NewVirtual(clock.Real{})
					f := newFakeHarness()
					r, cfg := f.runner(t, v)
					w := r.byID[shardmap.GlobalID]
					jid := testJobID(0x72)
					entered := make(chan struct{})
					k.setup(f, &cfg, w, jid, func(ctx context.Context) error {
						close(entered)
						<-ctx.Done()
						return ctx.Err()
					})
					bind(r, cfg)
					resCh := make(chan background.Next, 1)
					go func() {
						next, err := r.shardStep(t.Context(), w)
						if err != nil {
							t.Errorf("shardStep err = %v", err)
						}
						resCh <- next
					}()
					<-entered
					if err := r.AwaitStopBarrier(t.Context(), barrier.target, 0); err != nil {
						t.Fatal(err)
					}
					if got := <-resCh; got != background.Now() {
						t.Fatalf("barrier-stopped chunk returned %+v, want Now()", got)
					}
				})
			})
		}
	}

	t.Run("cross_dml_error_after_BeforeBarrier_doneChunk_backs_off", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			f := newFakeHarness()
			r, cfg := f.runner(t, v)
			w := r.byID[shardmap.GlobalID]
			jid := testJobID(0x73)
			cfg.ListShardCrossTenantDMLJobs = func(context.Context, ids.ShardID) ([]queryprocessor.CrossTenantDMLTask, error) {
				return []queryprocessor.CrossTenantDMLTask{{TableID: 20, JobID: jid, TenantTypeID: 1, StopSeq: 0}}, nil
			}
			cfg.ExecuteCrossTenantDMLChunk = func(_ context.Context, _ ids.ShardID, _ queryprocessor.CrossTenantDMLTask, _ int, hooks queryprocessor.CrossTenantChunkHooks) (queryprocessor.DMLChunkOutcome, error) {
				_ = hooks.BeforeBarrier()
				return nil, context.Canceled
			}
			bind(r, cfg)
			next, err := r.shardStep(t.Context(), w)
			if err != nil || next != background.Until(retryInterval) {
				t.Fatalf("error after BeforeBarrier = (%+v, %v), want Until(%v)", next, err, retryInterval)
			}
		})
	})
}

func TestWorkMeterFlatBackoffAcross4Vs40Jobs(t *testing.T) {
	sizes := workmeter.Sizes{Small: 4, Large: 40}

	for _, mode := range []string{"cold", "warmed"} {
		t.Run("single_failing_job_among_healthy_3_kinds/"+mode, func(t *testing.T) {
			var listVisits [2]uint64
			idx := 0
			workmeter.Check(t, "failing_job_calls_"+mode, sizes, workmeter.Flat{Slack: 1}, func(n int) uint64 {
				var failCount uint64
				synctest.Test(t, func(t *testing.T) {
					v := clock.NewVirtual(clock.Real{})
					f := newFakeHarness()
					r, cfg := f.runner(t, v)
					const sh = ids.ShardID("shard_1")
					badID := testJobID(0xff)
					var mu sync.Mutex
					var failTS []time.Duration
					var visits uint64
					var activeDDL []queryprocessor.PendingDDLTask
					var activeDML []queryprocessor.ActiveDMLTask
					var activeCross []queryprocessor.CrossTenantDMLTask
					healthyDone := map[ids.JobID]bool{}
					populateHealthy := func() {
						for i := range n {
							jid := testJobID(byte(i + 1))
							switch i % 3 {
							case 0:
								f.jobs = append(f.jobs, makeMetaJob(jid, true, catalog.StageWriteOnly, false, 10))
								activeDDL = append(activeDDL, pendingTask(ids.ObjectID(100+i), jid))
							case 1:
								activeDML = append(activeDML, queryprocessor.ActiveDMLTask{TableID: ids.ObjectID(200 + i), JobID: jid, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0})
							default:
								activeCross = append(activeCross, queryprocessor.CrossTenantDMLTask{TableID: ids.ObjectID(300 + i), JobID: jid, TenantTypeID: 0, StopSeq: 0})
							}
						}
					}
					f.jobs = append(f.jobs, makeMetaJob(badID, true, catalog.StageWriteOnly, false, 10))
					activeDDL = append(activeDDL, pendingTask(999, badID))
					if mode == "cold" {
						populateHealthy()
					}
					f.tasks[sh] = slices.Clone(activeDDL)

					cfg.ListShardActiveDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.ActiveDMLTask, error) {
						if sid != sh {
							return nil, nil
						}
						mu.Lock()
						visits += uint64(len(activeDML))
						out := slices.Clone(activeDML)
						mu.Unlock()
						return out, nil
					}
					cfg.ListShardCrossTenantDMLJobs = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.CrossTenantDMLTask, error) {
						if sid != sh {
							return nil, nil
						}
						mu.Lock()
						visits += uint64(len(activeCross))
						out := slices.Clone(activeCross)
						mu.Unlock()
						return out, nil
					}
					cfg.ListShardPendingDDL = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.PendingDDLTask, error) {
						if sid != sh {
							return nil, nil
						}
						mu.Lock()
						visits += uint64(len(activeDDL))
						out := slices.Clone(activeDDL)
						mu.Unlock()
						return out, nil
					}
					cfg.ExecuteDDLChunk = func(_ context.Context, _ ids.ShardID, task queryprocessor.PendingDDLTask, _ jobfmt.JobOwner, _ int, _ bool) (queryprocessor.ChunkOutcome, error) {
						if task.JobID == badID {
							mu.Lock()
							failTS = append(failTS, r.executor.Elapsed())
							mu.Unlock()
							return nil, dberr.New(reasons.ServerBusy, "busy")
						}
						mu.Lock()
						healthyDone[task.JobID] = true
						activeDDL = slices.DeleteFunc(activeDDL, func(t queryprocessor.PendingDDLTask) bool { return t.JobID == task.JobID })
						mu.Unlock()
						return queryprocessor.ChunkAdvanced{Done: true}, nil
					}
					cfg.ExecuteDMLChunk = func(_ context.Context, _ ids.ShardID, task queryprocessor.ActiveDMLTask, _ int) (queryprocessor.DMLChunkOutcome, error) {
						mu.Lock()
						healthyDone[task.JobID] = true
						activeDML = slices.DeleteFunc(activeDML, func(t queryprocessor.ActiveDMLTask) bool { return t.JobID == task.JobID })
						mu.Unlock()
						return queryprocessor.DMLChunkAdvanced{Done: true}, nil
					}
					cfg.ExecuteCrossTenantDMLChunk = func(_ context.Context, _ ids.ShardID, task queryprocessor.CrossTenantDMLTask, _ int, _ queryprocessor.CrossTenantChunkHooks) (queryprocessor.DMLChunkOutcome, error) {
						mu.Lock()
						healthyDone[task.JobID] = true
						activeCross = slices.DeleteFunc(activeCross, func(t queryprocessor.CrossTenantDMLTask) bool { return t.JobID == task.JobID })
						mu.Unlock()
						return queryprocessor.DMLChunkAdvanced{Done: true}, nil
					}

					r.Start(cfg)
					if mode == "warmed" {
						// Warm the failing job's backoff before introducing n healthy siblings.
						backgroundtest.RunFor(t, r.executor, v, 50*time.Millisecond)
						mu.Lock()
						f.mu.Lock()
						populateHealthy()
						f.mu.Unlock()
						mu.Unlock()
						r.WakeShard(sh, false)
					}
					for range 10 {
						r.WakeShard(sh, false)
						backgroundtest.RunFor(t, r.executor, v, 50*time.Millisecond)
					}
					mu.Lock()
					if gotDone := len(healthyDone); gotDone != n {
						t.Errorf("completed healthy jobs = %d, want %d", gotDone, n)
					}
					// Verify zero early retries on exponential schedule before ResetTerm.
					delay := retryInterval
					for i := 1; i < len(failTS); i++ {
						if gap := failTS[i] - failTS[i-1]; gap < delay {
							t.Errorf("failing job retried early at i=%d: gap=%v < delay=%v", i, gap, delay)
						}
						delay = min(delay*2, backoffMax)
					}
					mu.Unlock()

					// Churn all jobs away (including badID) and confirm ResetTerm + prune drop cardinality to 0.
					r.ResetTerm(sh)
					mu.Lock()
					activeDDL = nil
					activeDML = nil
					activeCross = nil
					mu.Unlock()
					r.WakeShard(sh, false)
					r.executor.RunUntilQuiet()

					w := r.byID[sh]
					w.mu.Lock()
					leftover := w.backoff.jobEntries()
					w.mu.Unlock()
					if leftover != 0 {
						t.Errorf("leftover jobBackoff entries after churn = %d, want 0", leftover)
					}
					mu.Lock()
					failCount = uint64(len(failTS))
					listVisits[idx] = visits
					mu.Unlock()
					if failCount == 0 {
						t.Errorf("failing job never ran")
					}
				})
				idx++
				return failCount
			})
			if listVisits[1] <= listVisits[0] {
				t.Fatalf("expected proportional unfiltered list visits to grow with n: %v", listVisits)
			}
		})
	}

	t.Run("shared_failing_SyncAllTo_across_4_vs_40_jobs", func(t *testing.T) {
		workmeter.Check(t, "failing_sync_calls", sizes, workmeter.Flat{Slack: 1}, func(n int) uint64 {
			var syncCount uint64
			synctest.Test(t, func(t *testing.T) {
				v := clock.NewVirtual(clock.Real{})
				f := newFakeHarness()
				var ts []time.Duration
				var mu sync.Mutex
				for i := range n {
					jid := testJobID(byte(i + 1))
					f.jobs = append(f.jobs, makeMetaJob(jid, false, catalog.StageDeleteOnly, false, logentry.LSN(10+i)))
				}
				r, cfg := f.runner(t, v)
				f.syncFn = func(logentry.LSN) error {
					mu.Lock()
					ts = append(ts, r.executor.Elapsed())
					mu.Unlock()
					return dberr.New(reasons.LeaderUnavailable, "sync down")
				}
				r.Start(cfg)
				for range 10 {
					r.WakeMeta()
					backgroundtest.RunFor(t, r.executor, v, 100*time.Millisecond)
				}
				mu.Lock()
				defer mu.Unlock()
				syncCount = uint64(len(ts))
				if syncCount == 0 {
					t.Errorf("SyncAllTo never ran")
				}
				// Verify zero early retries on exponential schedule.
				delay := retryInterval
				for i := 1; i < len(ts); i++ {
					if gap := ts[i] - ts[i-1]; gap < delay {
						t.Errorf("SyncAllTo retried early at i=%d: gap=%v < delay=%v", i, gap, delay)
					}
					delay = min(delay*2, backoffMax)
				}
			})
			return syncCount
		})
	})
}
