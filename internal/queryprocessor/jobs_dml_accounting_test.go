package queryprocessor

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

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
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func newDMLAccountingEnv(t *testing.T) (*Processor, tenant.Key, func() []TenantTxSample) {
	t.Helper()
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	spy := &spyStatsRecorder{}
	l.stats = spy
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE ft (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	tn, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{step("INSERT INTO ft (id, v) VALUES (1, 10), (2, 20), (3, 30)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	take := func() []TenantTxSample {
		spy.mu.Lock()
		defer spy.mu.Unlock()
		out := slices.Clone(spy.tenantTxs)
		spy.tenantTxs = nil
		return out
	}
	take()
	return l, tn, take
}

func startSingleUpdate(t *testing.T, l *Processor, tn tenant.Key, sql string) ids.JobID {
	t.Helper()
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		Tenant: tn,
		SQL:    sql,
		Cap:    internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return parseJobIDTest(t, res.JobID)
}

func runOneCrossChunk(t *testing.T, l *Processor, maxRows int, hooks CrossTenantChunkHooks) (DMLChunkOutcome, error) {
	t.Helper()
	coord := NewJobCoordinator(l)
	for range 32 {
		tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil {
			t.Fatalf("ListShardCrossTenantDMLJobs: %v", err)
		}
		if len(tasks) != 1 {
			t.Fatalf("ListShardCrossTenantDMLJobs = %d tasks, want 1", len(tasks))
		}
		attached := false
		origAttach := hooks.AttachTenant
		h := hooks
		h.AttachTenant = func(kt keyspace.Tenant) {
			attached = true
			if origAttach != nil {
				origAttach(kt)
			}
		}
		out, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], maxRows, h)
		if attached || err != nil {
			return out, err
		}
		if _, isAdv := out.(DMLChunkAdvanced); !isAdv {
			return out, nil
		}
	}
	t.Fatal("AttachTenant never fired")
	return nil, nil
}

func startCrossSQL(t *testing.T, l *Processor, sql string) ids.JobID {
	t.Helper()
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: sql,
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return parseJobIDTest(t, res.JobID)
}

func TestDMLChunkErrorClassifierTable(t *testing.T) {
	memErr := dberr.New(reasons.SizeLimitExceeded, "mem", dberr.Field(reasons.MetadataLimit, "statement_memory"))
	otherSizeErr := dberr.New(reasons.SizeLimitExceeded, "row", dberr.Field(reasons.MetadataLimit, "row_bytes"))
	cases := []struct {
		name         string
		err          error
		maxRows      int
		wantClass    classifiedDMLErr
		wantOutcome  opt.Val[TenantTxOutcome]
		wantConflict bool
		wantErrBack  bool
	}{
		{name: "canceled", err: context.Canceled, maxRows: 4, wantClass: dmlErrInterrupted{}, wantOutcome: opt.None[TenantTxOutcome](), wantErrBack: true},
		{name: "deadline_exceeded", err: context.DeadlineExceeded, maxRows: 4, wantClass: dmlErrInterrupted{}, wantOutcome: opt.None[TenantTxOutcome](), wantErrBack: true},
		{name: "leader_lost", err: dberr.New(reasons.LeaderUnavailable, "lost"), maxRows: 4, wantClass: dmlErrNotLeader{}, wantOutcome: opt.Some(TenantTxRetry)},
		{name: "counter_deleted", err: commitrequest.CounterDeleted{}, maxRows: 4, wantClass: dmlErrRetryConflict{}, wantOutcome: opt.Some(TenantTxRetry), wantConflict: true},
		{name: "conflict_error", err: conflictError{last: 42}, maxRows: 4, wantClass: dmlErrRetryConflict{lastLSN: 42}, wantOutcome: opt.Some(TenantTxRetry), wantConflict: true},
		{name: "definition_changed", err: txn.DefinitionChanged{}, maxRows: 4, wantClass: dmlErrRetryConflict{}, wantOutcome: opt.Some(TenantTxRetry), wantConflict: true},
		{name: "tx_conflict", err: dberr.New(reasons.TxConflict, "conflict"), maxRows: 4, wantClass: dmlErrRetryConflict{}, wantOutcome: opt.Some(TenantTxRetry), wantConflict: true},
		{name: "snapshot_expired", err: dberr.New(reasons.SnapshotExpired, "expired"), maxRows: 4, wantClass: dmlErrRetryNoConflict{}, wantOutcome: opt.Some(TenantTxRetry)},
		{name: "buffer_full", err: dberr.New(reasons.BufferFull, "full"), maxRows: 4, wantClass: dmlErrRetryNoConflict{}, wantOutcome: opt.Some(TenantTxRetry)},
		{name: "quota_exceeded", err: dberr.New(reasons.TenantQuotaExceeded, "quota"), maxRows: 4, wantClass: dmlErrRetryNoConflict{}, wantOutcome: opt.Some(TenantTxRetry)},
		{name: "server_busy", err: dberr.New(reasons.ServerBusy, "busy"), maxRows: 4, wantClass: dmlErrRetryNoConflict{}, wantOutcome: opt.Some(TenantTxRetry)},
		{name: "commit_unknown", err: dberr.New(reasons.CommitResultUnknown, "unknown"), maxRows: 4, wantClass: dmlErrRetryNoConflict{}, wantOutcome: opt.Some(TenantTxRetry)},
		{name: "tx_too_large_split", err: dberr.New(reasons.TxTooLarge, "big"), maxRows: 4, wantClass: dmlErrTooLarge{}, wantOutcome: opt.Some(TenantTxRetry)},
		{name: "tx_too_large_single", err: dberr.New(reasons.TxTooLarge, "big"), maxRows: 1, wantClass: dmlErrPermanent{reason: reasons.TxTooLarge, message: dberr.New(reasons.TxTooLarge, "big").Error()}, wantOutcome: opt.Some(TenantTxAborted)},
		{name: "statement_memory_split", err: memErr, maxRows: 4, wantClass: dmlErrTooLarge{}, wantOutcome: opt.Some(TenantTxRetry)},
		{name: "statement_memory_single", err: memErr, maxRows: 1, wantClass: dmlErrPermanent{reason: reasons.SizeLimitExceeded, message: memErr.Error()}, wantOutcome: opt.Some(TenantTxAborted)},
		{name: "other_size_limit", err: otherSizeErr, maxRows: 4, wantClass: dmlErrPermanent{reason: reasons.SizeLimitExceeded, message: otherSizeErr.Error()}, wantOutcome: opt.Some(TenantTxAborted)},
		{name: "permanent_division_by_zero", err: dberr.New(reasons.DivisionByZero, "div0"), maxRows: 4, wantClass: dmlErrPermanent{reason: reasons.DivisionByZero, message: dberr.New(reasons.DivisionByZero, "div0").Error()}, wantOutcome: opt.Some(TenantTxAborted)},
		{name: "permanent_disk_full", err: diskfull.Err(dberr.Sprintf("full")), maxRows: 4, wantClass: dmlErrPermanent{reason: reasons.DiskFull, message: diskfull.Err(dberr.Sprintf("full")).Error()}, wantOutcome: opt.Some(TenantTxAborted)},
		{name: "unclassified", err: errors.New("io"), maxRows: 4, wantClass: dmlErrUnclassified{}, wantOutcome: opt.Some(TenantTxRetry), wantErrBack: true},
	}

	l, tn, _ := newDMLAccountingEnv(t)
	tblID := tableIDOf(t, l, "ft")
	tt := tn.TypeID()
	coord := NewJobCoordinator(l)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyDMLError(tc.err, tc.maxRows)
			if got != tc.wantClass {
				t.Fatalf("classifyDMLError(%v, %d) = %#v, want %#v", tc.err, tc.maxRows, got, tc.wantClass)
			}
			gotOut, gotConflict := dmlChunkStatsOutcome(got)
			if gotOut != tc.wantOutcome || gotConflict != tc.wantConflict {
				t.Fatalf("dmlChunkStatsOutcome(%#v) = (%v, %t), want (%v, %t)", got, gotOut, gotConflict, tc.wantOutcome, tc.wantConflict)
			}

			// Single-partition outcome mapping.
			if _, isPerm := tc.wantClass.(dmlErrPermanent); !isPerm {
				outS, errS := classifyDMLChunkErr(t.Context(), coord, l, shardmap.GlobalID, ActiveDMLTask{TableID: tblID, JobID: ids.JobID{}, Tenant: opt.None[keyspace.Tenant](), StopSeq: 0}, tc.err, tc.maxRows)
				if tc.wantErrBack {
					if !errors.Is(errS, tc.err) || outS != nil {
						t.Fatalf("classifyDMLChunkErr = (%#v, %v), want (nil, %v)", outS, errS, tc.err)
					}
				} else if errS != nil {
					t.Fatalf("classifyDMLChunkErr unexpected err: %v", errS)
				}
				outC, errC := classifyCrossDMLChunkErr(t.Context(), coord, CrossTenantDMLTask{TableID: tblID, JobID: ids.JobID{}, TenantTypeID: tt, StopSeq: 0}, opt.None[jobfmt.JobTenantRef](), tc.err, tc.maxRows, nil)
				if tc.wantErrBack {
					if !errors.Is(errC, tc.err) || outC != nil {
						t.Fatalf("classifyCrossDMLChunkErr = (%#v, %v), want (nil, %v)", outC, errC, tc.err)
					}
				} else if errC != nil {
					t.Fatalf("classifyCrossDMLChunkErr unexpected err: %v", errC)
				}
			} else {
				fl, ftn, _ := newDMLAccountingEnv(t)
				ftblID := tableIDOf(t, fl, "ft")
				fcoord := NewJobCoordinator(fl)
				jS := startSingleUpdate(t, fl, ftn, "START JOB UPDATE ft SET v = v + 1")
				outS, errS := classifyDMLChunkErr(t.Context(), fcoord, fl, shardmap.GlobalID, ActiveDMLTask{TableID: ftblID, JobID: jS, Tenant: opt.Some(keyspaceTenantOf(ftn)), StopSeq: 0}, tc.err, tc.maxRows)
				if errS != nil {
					t.Fatalf("classifyDMLChunkErr permanent err: %v", errS)
				}
				if _, ok := outS.(DMLChunkFailed); !ok {
					t.Fatalf("classifyDMLChunkErr permanent = %#v, want DMLChunkFailed", outS)
				}
				fl2, _, _ := newDMLAccountingEnv(t)
				ftblID2 := tableIDOf(t, fl2, "ft")
				fcoord2 := NewJobCoordinator(fl2)
				jC := startCrossUpdate(t, fl2, "ft")
				outC, errC := classifyCrossDMLChunkErr(t.Context(), fcoord2, CrossTenantDMLTask{TableID: ftblID2, JobID: jC, TenantTypeID: tt, StopSeq: 0}, opt.None[jobfmt.JobTenantRef](), tc.err, tc.maxRows, nil)
				if errC != nil {
					t.Fatalf("classifyCrossDMLChunkErr permanent err: %v", errC)
				}
				if _, ok := outC.(DMLChunkFailed); !ok {
					t.Fatalf("classifyCrossDMLChunkErr permanent = %#v, want DMLChunkFailed", outC)
				}
			}
		})
	}
}

func TestDMLChunkPreExecFailuresAndStops(t *testing.T) {
	t.Run("single_rename_swap", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		startSingleUpdate(t, l, tn, "START JOB UPDATE ft SET v = v + 1")
		batch(t, l,
			step("ALTER TABLE ft RENAME TO ft_old"),
			step("CREATE TABLE ft (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		take()
		out := listAndRunOneDMLChunk(t, l, 10)
		if out != (DMLChunkFailed{Reason: reasons.ObjectNotFound}) {
			t.Fatalf("out = %#v, want OBJECT_NOT_FOUND", out)
		}
		assertSingleAbort(t, take())
	})
	t.Run("single_slot_table_missing", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		jid := startSingleUpdate(t, l, tn, "START JOB UPDATE ft SET v = v + 1")
		activeKey, err := keyspace.ActiveDmlJobKey(keyspaceTenantOf(tn), jid)
		if err != nil {
			t.Fatal(err)
		}
		raw, ok := readKV(t, l, activeKey)
		if !ok {
			t.Fatal("missing active job record")
		}
		rec, err := jobfmt.DecodeJobRecord(raw)
		if err != nil {
			t.Fatal(err)
		}
		dmlSpec := rec.Spec.(jobfmt.DMLJobSpec)
		dmlSpec.TargetTableID = 999999
		rec.Spec = dmlSpec
		enc, err := jobfmt.EncodeJobRecord(rec)
		if err != nil {
			t.Fatal(err)
		}
		commitDirectKV(t, l, logentry.TablePut{Key: activeKey, Value: enc})
		take()
		out := listAndRunOneDMLChunk(t, l, 10)
		if out != (DMLChunkFailed{Reason: reasons.ObjectNotFound}) {
			t.Fatalf("out = %#v, want OBJECT_NOT_FOUND", out)
		}
		assertSingleAbort(t, take())
	})
	t.Run("single_source_slot_table_missing", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		batch(t, l, step("CREATE TABLE dst (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
		jid := startSingleUpdate(t, l, tn, "START JOB INSERT INTO dst (id, v) SELECT id, v FROM ft")
		activeKey, err := keyspace.ActiveDmlJobKey(keyspaceTenantOf(tn), jid)
		if err != nil {
			t.Fatal(err)
		}
		raw, ok := readKV(t, l, activeKey)
		if !ok {
			t.Fatal("missing active job record")
		}
		rec, err := jobfmt.DecodeJobRecord(raw)
		if err != nil {
			t.Fatal(err)
		}
		dmlSpec := rec.Spec.(jobfmt.DMLJobSpec)
		stmt := dmlSpec.Statement.(jobfmt.DMLInsertSelect)
		stmt.Source = 999999
		dmlSpec.Statement = stmt
		rec.Spec = dmlSpec
		enc, err := jobfmt.EncodeJobRecord(rec)
		if err != nil {
			t.Fatal(err)
		}
		commitDirectKV(t, l, logentry.TablePut{Key: activeKey, Value: enc})
		take()
		out := listAndRunOneDMLChunk(t, l, 10)
		if out != (DMLChunkFailed{Reason: reasons.ObjectNotFound}) {
			t.Fatalf("out = %#v, want OBJECT_NOT_FOUND", out)
		}
		assertSingleAbort(t, take())
	})
	t.Run("single_source_identity_mismatch", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		batch(t, l, step("CREATE TABLE dst (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
		startSingleUpdate(t, l, tn, "START JOB INSERT INTO dst (id, v) SELECT id, v FROM ft")
		batch(t, l,
			step("ALTER TABLE ft RENAME TO ft_old"),
			step("CREATE TABLE ft (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		take()
		out := listAndRunOneDMLChunk(t, l, 10)
		if out != (DMLChunkFailed{Reason: reasons.ObjectNotFound}) {
			t.Fatalf("out = %#v, want OBJECT_NOT_FOUND", out)
		}
		assertSingleAbort(t, take())
	})
	t.Run("single_ref_identity_mismatch", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		batch(t, l, step("CREATE TABLE ref_tbl (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
		startSingleUpdate(t, l, tn, "START JOB UPDATE ft SET v = v + 1 WHERE EXISTS (SELECT 1 FROM ref_tbl WHERE ref_tbl.id = ft.id)")
		batch(t, l,
			step("ALTER TABLE ref_tbl RENAME TO ref_old"),
			step("CREATE TABLE ref_tbl (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		take()
		out := listAndRunOneDMLChunk(t, l, 10)
		if out != (DMLChunkFailed{Reason: reasons.ObjectNotFound}) {
			t.Fatalf("out = %#v, want OBJECT_NOT_FOUND", out)
		}
		assertSingleAbort(t, take())
	})
	t.Run("single_bind_failure", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		startSingleUpdate(t, l, tn, "START JOB UPDATE ft SET v = v + 1")
		batch(t, l, step("ALTER TABLE ft RENAME COLUMN v TO w"))
		take()
		out := listAndRunOneDMLChunk(t, l, 10)
		if _, ok := out.(DMLChunkFailed); !ok {
			t.Fatalf("out = %#v, want DMLChunkFailed", out)
		}
		assertSingleAbort(t, take())
	})
	t.Run("single_param_bind_failure", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			Tenant: tn,
			SQL:    "START JOB UPDATE ft SET v = $p",
			Cap:    internalcap.MintLoopbackJob(),
		}, ParamMap{"p": {State: ParamValue, Value: types.Int64Value(42)}})
		if err != nil {
			t.Fatal(err)
		}
		jid := parseJobIDTest(t, res.JobID)
		ktn := keyspaceTenantOf(tn)
		pKey, err := keyspace.JobPayloadKey(ktn, jid)
		if err != nil {
			t.Fatal(err)
		}
		raw, ok := readKV(t, l, pKey)
		if !ok {
			t.Fatal("missing payload")
		}
		pl, err := jobfmt.DecodeDMLExecPayload(raw)
		if err != nil {
			t.Fatal(err)
		}
		pl.Params = nil
		enc, err := jobfmt.EncodeDMLExecPayload(pl)
		if err != nil {
			t.Fatal(err)
		}
		commitDirectKV(t, l, logentry.TablePut{Key: pKey, Value: enc})
		take()
		out := listAndRunOneDMLChunk(t, l, 10)
		if _, ok := out.(DMLChunkFailed); !ok {
			t.Fatalf("out = %#v, want DMLChunkFailed", out)
		}
		assertSingleAbort(t, take())
	})
	t.Run("single_fence_at_build", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		startSingleUpdate(t, l, tn, "START JOB UPDATE ft SET v = v + 1")
		if _, _, err := l.ExecuteBatch(t.Context(), Batch{Tenant: tn, Fence: testFenceToken(t, 7), Steps: []Step{step("FENCE TENANT")}, Auth: DataBatch(internalcap.MintLoopbackDataTx())}); err != nil {
			t.Fatal(err)
		}
		take()
		out := listAndRunOneDMLChunk(t, l, 10)
		if out != (DMLChunkFailed{Reason: reasons.TenantFenced}) {
			t.Fatalf("out = %#v, want TENANT_FENCED", out)
		}
		assertSingleAbort(t, take())
	})
	t.Run("single_fence_at_commit", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		startSingleUpdate(t, l, tn, "START JOB UPDATE ft SET v = v + 1")
		orig := l.adj
		once := true
		l.adj = &dmlCaptureAdjudicator{Adjudicator: orig, commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if once {
				once = false
				return commitrequest.Answer{}, &commitrequest.FenceRejected{Fenced: true}
			}
			return orig.Commit(ctx, req)
		}}
		take()
		out := listAndRunOneDMLChunk(t, l, 10)
		if out != (DMLChunkFailed{Reason: reasons.TenantFenced}) {
			t.Fatalf("out = %#v, want TENANT_FENCED", out)
		}
		assertSingleAbort(t, take())
	})
	t.Run("single_exec_failure", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		startSingleUpdate(t, l, tn, "START JOB UPDATE ft SET v = v / 0")
		take()
		out := listAndRunOneDMLChunk(t, l, 10)
		if out != (DMLChunkFailed{Reason: reasons.DivisionByZero}) {
			t.Fatalf("out = %#v, want DIVISION_BY_ZERO", out)
		}
		assertSingleAbort(t, take())
	})
	t.Run("single_stopped_silent", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		jStop := startSingleUpdate(t, l, tn, "START JOB UPDATE ft SET v = v + 1")
		if _, err := l.ControlJob(t.Context(), tn, fencetoken.Digest{}, "PAUSE JOB '"+jStop.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
			t.Fatal(err)
		}
		coord := NewJobCoordinator(l)
		take()
		outStop, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, ActiveDMLTask{
			TableID: tableIDOf(t, l, "ft"),
			JobID:   jStop,
			Tenant:  opt.Some(keyspaceTenantOf(tn)),
			StopSeq: 0,
		}, 10)
		if err != nil || outStop != (DMLChunkStopped{}) {
			t.Fatalf("paused chunk = (%#v, %v), want DMLChunkStopped", outStop, err)
		}
		if s := take(); len(s) != 0 {
			t.Fatalf("stopped chunk emitted stats: %+v", s)
		}
	})
	t.Run("single_revoked_priv_silent", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		batch(t, l,
			step("CREATE ROLE r_rev"),
			step("GRANT SELECT, UPDATE, JOB ON TABLE ft TO r_rev"),
			step("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_rev"),
		)
		capRev := makeTokenJobCap(t, l, "r_rev", "t_rev", 21, tn)
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			Tenant: tn,
			SQL:    "START JOB UPDATE ft SET v = v + 1",
			Cap:    capRev,
		}, nil); err != nil {
			t.Fatal(err)
		}
		batch(t, l, step("REVOKE UPDATE ON TABLE ft FROM r_rev"))
		take()
		outPriv := listAndRunOneDMLChunk(t, l, 10)
		if outPriv != (DMLChunkFailed{Reason: reasons.PermissionDenied}) {
			t.Fatalf("revoked priv chunk = %#v, want PERMISSION_DENIED", outPriv)
		}
		if s := take(); len(s) != 0 {
			t.Fatalf("revoked privilege rejection emitted stats: %+v", s)
		}
	})
	t.Run("cross_rename_swap", func(t *testing.T) {
		l, _, take := newDMLAccountingEnv(t)
		startCrossUpdate(t, l, "ft")
		take()
		out, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{
			AttachTenant: func(keyspace.Tenant) {
				batch(t, l,
					step("ALTER TABLE ft RENAME TO ft_old"),
					step("CREATE TABLE ft (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
				)
			},
		})
		if err != nil || out != (DMLChunkFailed{Reason: reasons.ObjectNotFound}) {
			t.Fatalf("cross rename-swap = (%#v, %v), want OBJECT_NOT_FOUND", out, err)
		}
		assertSingleAbort(t, take())
	})
	t.Run("cross_slot_table_missing", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		jid := startCrossUpdate(t, l, "ft")
		coord := NewJobCoordinator(l)
		tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardCrossTenantDMLJobs = (%+v, %v)", tasks, err)
		}
		rec, payload, dmlSpec, active, err := loadActiveCrossTenantMeta(coord, jid, tasks[0].StopSeq)
		if err != nil || !active {
			t.Fatalf("loadActiveCrossTenantMeta = (active=%v, %v)", active, err)
		}
		_ = rec
		missingSpec := dmlSpec
		missingSpec.TargetTableID = 999999
		discSnap, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		discLSN := discSnap.LSN()
		_ = discSnap.Close()
		progKey := keyspace.JobProgressKey(tasks[0].TenantTypeID, 0, jid)
		take()
		out, err := executeCrossTenantRowChunk(coord, t.Context(), l, shardmap.GlobalID, tasks[0], missingSpec, payload, nil, 10, CrossTenantChunkHooks{}, keyspaceTenantOf(tn), progKey, 0, opt.None[[]byte](), false, nil, nil, discLSN)
		if err != nil || out != (DMLChunkFailed{Reason: reasons.ObjectNotFound}) {
			t.Fatalf("cross missing slot table = (%#v, %v), want OBJECT_NOT_FOUND", out, err)
		}
		assertSingleAbort(t, take())
	})
	t.Run("cross_source_identity_mismatch", func(t *testing.T) {
		l, _, take := newDMLAccountingEnv(t)
		batch(t, l, step("CREATE TABLE dst (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
		startCrossSQL(t, l, "START JOB CROSS TENANT INSERT INTO dst (id, v) SELECT id, v FROM ft")
		take()
		out, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{
			AttachTenant: func(keyspace.Tenant) {
				batch(t, l,
					step("ALTER TABLE ft RENAME TO ft_old"),
					step("CREATE TABLE ft (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
				)
			},
		})
		if err != nil || out != (DMLChunkFailed{Reason: reasons.ObjectNotFound}) {
			t.Fatalf("cross source identity mismatch = (%#v, %v), want OBJECT_NOT_FOUND", out, err)
		}
		assertSingleAbort(t, take())
	})
	t.Run("cross_ref_identity_mismatch", func(t *testing.T) {
		l, _, take := newDMLAccountingEnv(t)
		batch(t, l, step("CREATE TABLE ref_tbl (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
		startCrossSQL(t, l, "START JOB CROSS TENANT UPDATE ft SET v = v + 1 WHERE EXISTS (SELECT 1 FROM ref_tbl WHERE ref_tbl.id = ft.id)")
		take()
		out, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{
			AttachTenant: func(keyspace.Tenant) {
				batch(t, l,
					step("ALTER TABLE ref_tbl RENAME TO ref_old"),
					step("CREATE TABLE ref_tbl (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
				)
			},
		})
		if err != nil || out != (DMLChunkFailed{Reason: reasons.ObjectNotFound}) {
			t.Fatalf("cross ref identity mismatch = (%#v, %v), want OBJECT_NOT_FOUND", out, err)
		}
		assertSingleAbort(t, take())
	})
	t.Run("cross_param_bind_failure", func(t *testing.T) {
		l, _, take := newDMLAccountingEnv(t)
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB CROSS TENANT UPDATE ft SET v = $p",
			Cap: internalcap.MintLoopbackJob(),
		}, ParamMap{"p": {State: ParamValue, Value: types.Int64Value(42)}})
		if err != nil {
			t.Fatal(err)
		}
		jid := parseJobIDTest(t, res.JobID)
		pKey, err := keyspace.JobPayloadKey(keyspace.NoTenant(), jid)
		if err != nil {
			t.Fatal(err)
		}
		raw, ok := readKV(t, l, pKey)
		if !ok {
			t.Fatal("missing payload")
		}
		pl, err := jobfmt.DecodeDMLExecPayload(raw)
		if err != nil {
			t.Fatal(err)
		}
		pl.Params = nil
		enc, err := jobfmt.EncodeDMLExecPayload(pl)
		if err != nil {
			t.Fatal(err)
		}
		commitDirectKV(t, l, logentry.TablePut{Key: pKey, Value: enc})
		take()
		out, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := out.(DMLChunkFailed); !ok {
			t.Fatalf("cross param bind failure = %#v, want DMLChunkFailed", out)
		}
		assertSingleAbort(t, take())
	})
	t.Run("cross_bind_failure", func(t *testing.T) {
		l, _, take := newDMLAccountingEnv(t)
		startCrossUpdate(t, l, "ft")
		take()
		out, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{
			AttachTenant: func(keyspace.Tenant) {
				batch(t, l, step("ALTER TABLE ft RENAME COLUMN v TO w"))
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := out.(DMLChunkFailed); !ok {
			t.Fatalf("cross bind failure = %#v, want DMLChunkFailed", out)
		}
		assertSingleAbort(t, take())
	})
	t.Run("cross_fence_at_build", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		startCrossUpdate(t, l, "ft")
		take()
		out, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{
			AttachTenant: func(keyspace.Tenant) {
				if _, _, ferr := l.ExecuteBatch(t.Context(), Batch{Tenant: tn, Fence: testFenceToken(t, 9), Steps: []Step{step("FENCE TENANT")}, Auth: DataBatch(internalcap.MintLoopbackDataTx())}); ferr != nil {
					t.Fatal(ferr)
				}
				// Discard the FENCE TENANT batch's own committed sample.
				take()
			},
		})
		if err != nil || out != (DMLChunkFailed{Reason: reasons.TenantFenced}) {
			t.Fatalf("cross fence-at-build = (%#v, %v), want TENANT_FENCED", out, err)
		}
		assertSingleAbort(t, take())
	})
	t.Run("cross_fence_at_commit", func(t *testing.T) {
		l, _, take := newDMLAccountingEnv(t)
		startCrossUpdate(t, l, "ft")
		orig := l.adj
		once := true
		l.adj = &dmlCaptureAdjudicator{Adjudicator: orig, commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if once && req.FencePrecondition != nil {
				once = false
				return commitrequest.Answer{}, &commitrequest.FenceRejected{Fenced: true}
			}
			return orig.Commit(ctx, req)
		}}
		take()
		out, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{})
		if err != nil || out != (DMLChunkFailed{Reason: reasons.TenantFenced}) {
			t.Fatalf("cross fence-at-commit = (%#v, %v), want TENANT_FENCED", out, err)
		}
		assertSingleAbort(t, take())
	})
	t.Run("cross_exec_failure", func(t *testing.T) {
		l, _, take := newDMLAccountingEnv(t)
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB CROSS TENANT UPDATE ft SET v = v / 0",
			Cap: internalcap.MintLoopbackJob(),
		}, nil); err != nil {
			t.Fatal(err)
		}
		take()
		out, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{})
		if err != nil || out != (DMLChunkFailed{Reason: reasons.DivisionByZero}) {
			t.Fatalf("cross exec failure = (%#v, %v), want DIVISION_BY_ZERO", out, err)
		}
		assertSingleAbort(t, take())
	})
}

// Each failure path records the execution time of the chunk exactly once. The
// clock moves by one millisecond at each read, and the chunk reads it once
// when it starts and once when it adds its step.
func TestDMLChunkFailureExecutionTime(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sql   string
		cross bool
		// breakSQL changes the schema after registration, so that the chunk
		// fails before it executes.
		breakSQL string
		want     reasons.Error
	}{
		{name: "single_pre_exec", sql: "START JOB UPDATE ft SET v = v + 1", breakSQL: "ALTER TABLE ft RENAME COLUMN v TO w"},
		{name: "single_post_exec", sql: "START JOB UPDATE ft SET v = v / 0", want: reasons.DivisionByZero},
		{name: "cross_pre_exec", sql: "START JOB CROSS TENANT UPDATE ft SET v = v + 1", cross: true, breakSQL: "ALTER TABLE ft RENAME COLUMN v TO w"},
		{name: "cross_post_exec", sql: "START JOB CROSS TENANT UPDATE ft SET v = v / 0", cross: true, want: reasons.DivisionByZero},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, tn, take := newDMLAccountingEnv(t)
			if tc.cross {
				startCrossSQL(t, l, tc.sql)
			} else {
				startSingleUpdate(t, l, tn, tc.sql)
			}
			breakSchema := func() {
				if tc.breakSQL != "" {
					batch(t, l, step(tc.breakSQL))
				}
				take()
				l.wall = &steppingClock{now: time.Unix(1_700_000_000, 0)}
			}
			var out DMLChunkOutcome
			if tc.cross {
				var err error
				out, err = runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{
					AttachTenant: func(keyspace.Tenant) { breakSchema() },
				})
				if err != nil {
					t.Fatal(err)
				}
			} else {
				breakSchema()
				out = listAndRunOneDMLChunk(t, l, 10)
			}
			failed, ok := out.(DMLChunkFailed)
			if !ok || (tc.breakSQL == "" && failed.Reason != tc.want) {
				t.Fatalf("out = %#v, want DMLChunkFailed %v", out, tc.want)
			}
			samples := take()
			assertSingleAbort(t, samples)
			if got := samples[0].ExecutionTimeUs; got != 1000 {
				t.Fatalf("ExecutionTimeUs = %d, want 1000", got)
			}
		})
	}
}

// steppingClock moves forward by one millisecond on each WallNow and MonoNow read.
type steppingClock struct {
	mu      sync.Mutex
	now     time.Time
	elapsed time.Duration
}

func (c *steppingClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(time.Millisecond)
	return clock.WallOf(c.now)
}

func (c *steppingClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.elapsed += time.Millisecond
	return clock.MonoFromElapsed(c.elapsed)
}

func TestDMLChunkCommitOutcomesAndUnclassifiedRetries(t *testing.T) {
	for _, kind := range []struct {
		name         string
		answer       commitrequest.Answer
		wantConflict uint64
	}{
		{name: "aborted", answer: commitrequest.Answer{Kind: commitrequest.Aborted, LSN: 11}, wantConflict: 1},
		{name: "build_again", answer: commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: 12}, wantConflict: 1},
		{name: "unknown", answer: commitrequest.Answer{Kind: commitrequest.Unknown, LSN: 13}, wantConflict: 0},
	} {
		t.Run("single_"+kind.name, func(t *testing.T) {
			l, tn, take := newDMLAccountingEnv(t)
			startSingleUpdate(t, l, tn, "START JOB UPDATE ft SET v = v + 1")
			orig := l.adj
			l.adj = &dmlCaptureAdjudicator{Adjudicator: orig, commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return kind.answer, nil
			}}
			take()
			out := listAndRunOneDMLChunk(t, l, 10)
			if _, ok := out.(DMLChunkConflict); !ok {
				t.Fatalf("out = %#v, want DMLChunkConflict", out)
			}
			samples := take()
			if len(samples) != 1 || samples[0].Outcome != TenantTxRetry || samples[0].ConflictCount != kind.wantConflict {
				t.Fatalf("samples = %+v, want 1 TenantTxRetry with conflict=%d", samples, kind.wantConflict)
			}
		})
		t.Run("cross_"+kind.name, func(t *testing.T) {
			l, _, take := newDMLAccountingEnv(t)
			startCrossUpdate(t, l, "ft")
			orig := l.adj
			l.adj = &dmlCaptureAdjudicator{Adjudicator: orig, commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
				if req.FencePrecondition != nil {
					return kind.answer, nil
				}
				return orig.Commit(ctx, req)
			}}
			take()
			out, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{})
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := out.(DMLChunkConflict); !ok {
				t.Fatalf("out = %#v, want DMLChunkConflict", out)
			}
			samples := take()
			if len(samples) != 1 || samples[0].Outcome != TenantTxRetry || samples[0].ConflictCount != kind.wantConflict {
				t.Fatalf("samples = %+v, want 1 TenantTxRetry with conflict=%d", samples, kind.wantConflict)
			}
		})
	}

	for _, r := range []struct {
		name         string
		err          error
		want         TenantTxOutcome
		wantConflict uint64
	}{
		{name: "permanent", err: dberr.New(reasons.CheckViolation, "x"), want: TenantTxAborted, wantConflict: 0},
		{name: "conflict", err: dberr.New(reasons.TxConflict, "x"), want: TenantTxRetry, wantConflict: 1},
	} {
		for _, cross := range []bool{false, true} {
			mode := "single"
			if cross {
				mode = "cross"
			}
			t.Run(mode+"_commit_err_"+r.name, func(t *testing.T) {
				l, tn, take := newDMLAccountingEnv(t)
				if cross {
					startCrossSQL(t, l, "START JOB CROSS TENANT UPDATE ft SET v = v + 1")
				} else {
					startSingleUpdate(t, l, tn, "START JOB UPDATE ft SET v = v + 1")
				}
				orig := l.adj
				l.adj = &dmlCaptureAdjudicator{Adjudicator: orig, commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
					if req.FencePrecondition != nil {
						l.adj = orig
						return commitrequest.Answer{}, r.err
					}
					return orig.Commit(ctx, req)
				}}
				take()
				if cross {
					if _, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{}); err != nil {
						t.Fatal(err)
					}
				} else {
					listAndRunOneDMLChunk(t, l, 10)
				}
				samples := take()
				if len(samples) != 1 || samples[0].Outcome != r.want || samples[0].ConflictCount != r.wantConflict {
					t.Fatalf("samples = %+v, want 1 %v with conflict=%d", samples, r.want, r.wantConflict)
				}
			})
		}
	}

	t.Run("single_unclassified_retries_record_zero_aborts", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		startSingleUpdate(t, l, tn, "START JOB UPDATE ft SET v = v + 1")
		orig := l.adj
		fails := 0
		l.adj = &dmlCaptureAdjudicator{Adjudicator: orig, commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if req.FencePrecondition != nil && fails < 3 {
				fails++
				return commitrequest.Answer{}, errors.New("io")
			}
			return orig.Commit(ctx, req)
		}}
		take()
		coord := NewJobCoordinator(l)
		tasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("tasks = (%+v, %v)", tasks, err)
		}
		for i := range 3 {
			if _, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 10); err == nil {
				t.Fatalf("attempt %d succeeded, want unclassified error", i+1)
			}
		}
		out, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 10)
		if err != nil {
			t.Fatalf("final attempt err: %v", err)
		}
		if adv, ok := out.(DMLChunkAdvanced); !ok || !adv.Done {
			t.Fatalf("final attempt out = %#v, want Done=true", out)
		}
		assertOnlyRetriesAndOneCommit(t, take())
	})

	t.Run("cross_unclassified_retries_record_zero_aborts", func(t *testing.T) {
		l, _, take := newDMLAccountingEnv(t)
		startCrossUpdate(t, l, "ft")
		orig := l.adj
		fails := 0
		l.adj = &dmlCaptureAdjudicator{Adjudicator: orig, commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if req.FencePrecondition != nil && fails < 3 {
				fails++
				return commitrequest.Answer{}, errors.New("io")
			}
			return orig.Commit(ctx, req)
		}}
		take()
		for i := range 3 {
			if _, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{}); err == nil {
				t.Fatalf("attempt %d succeeded, want unclassified error", i+1)
			}
		}
		out, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{})
		if err != nil {
			t.Fatalf("final attempt err: %v", err)
		}
		if _, ok := out.(DMLChunkAdvanced); !ok {
			t.Fatalf("final attempt out = %#v, want DMLChunkAdvanced", out)
		}
		assertOnlyRetriesAndOneCommit(t, take())
	})
}

func TestDMLChunkPurgeOriginAndProgressOnly(t *testing.T) {
	t.Run("single_in_flight_purge_uses_pre_purge_origin", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		jid := startSingleUpdate(t, l, tn, "START JOB UPDATE ft SET v = v + 1")
		orig := l.adj
		var (
			purged   bool
			purgeLSN logentry.LSN
		)
		l.adj = &dmlCaptureAdjudicator{Adjudicator: orig, commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if !purged {
				purged = true
				l.adj = orig
				// Capture purge LSN via ExecuteTx using the unwrapped adjudicator.
				if _, err := l.ExecuteTx(ctx, tn, []Step{step("PURGE TENANT FORCE")}, nil, nil); err != nil {
					t.Errorf("PURGE TENANT FORCE: %v", err)
				}
				sn, serr := l.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, 0)
				if serr != nil {
					t.Errorf("TenantSnapshot: %v", serr)
				} else {
					purgeLSN = sn.LSN()
					_ = sn.Close()
				}
			}
			return orig.Commit(ctx, req)
		}}
		take()
		out := listAndRunOneDMLChunk(t, l, 10)
		if _, ok := out.(DMLChunkConflict); !ok {
			t.Fatalf("in-flight purged single chunk = %#v, want DMLChunkConflict", out)
		}
		if !purged || purgeLSN == 0 {
			t.Fatalf("purge did not run (purged=%v purgeLSN=%d)", purged, purgeLSN)
		}
		for _, s := range take() {
			if s.Origin.LSN >= purgeLSN {
				t.Fatalf("single-tenant sample origin LSN=%d >= purgeLSN=%d (would revive purged tenant)", s.Origin.LSN, purgeLSN)
			}
			if s.Outcome == TenantTxCommitted {
				t.Fatalf("single-tenant sample committed after purge: %+v", s)
			}
		}
		// Subsequent attempt sees 0x2a removed and stops silently.
		coord := NewJobCoordinator(l)
		outAfter, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, ActiveDMLTask{
			TableID: tableIDOf(t, l, "ft"),
			JobID:   jid,
			Tenant:  opt.Some(keyspaceTenantOf(tn)),
			StopSeq: 0,
		}, 10)
		if err != nil || outAfter != (DMLChunkStopped{}) {
			t.Fatalf("post-purge single chunk = (%#v, %v), want DMLChunkStopped", outAfter, err)
		}
		if s := take(); len(s) != 0 {
			t.Fatalf("post-purge stopped chunk emitted stats: %+v", s)
		}
	})

	t.Run("cross_purge_between_snaps_is_progress_only", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		startCrossUpdate(t, l, "ft")
		take()
		out, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{
			AttachTenant: func(keyspace.Tenant) {
				if _, perr := l.ExecuteTx(t.Context(), tn, []Step{step("PURGE TENANT FORCE")}, nil, nil); perr != nil {
					t.Fatal(perr)
				}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := out.(DMLChunkAdvanced); !ok {
			t.Fatalf("out = %#v, want DMLChunkAdvanced", out)
		}
		if s := take(); len(s) != 0 {
			t.Fatalf("0-row/0-scan-byte post-purge advance emitted stats: %+v", s)
		}
	})

	t.Run("cross_zero_match_tenant_counts_commit", func(t *testing.T) {
		l, _, take := newDMLAccountingEnv(t)
		startCrossSQL(t, l, "START JOB CROSS TENANT UPDATE ft SET v = v + 1 WHERE v = 999")
		take()
		out, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := out.(DMLChunkAdvanced); !ok {
			t.Fatalf("out = %#v, want DMLChunkAdvanced", out)
		}
		samples := take()
		if len(samples) != 1 || samples[0].Outcome != TenantTxCommitted || samples[0].ScanBytes == 0 {
			t.Fatalf("samples = %+v, want 1 TenantTxCommitted with ScanBytes > 0", samples)
		}
	})

	t.Run("cross_resuming_empty_tail_counts_commit", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		startCrossSQL(t, l, "START JOB CROSS TENANT UPDATE ft SET v = v + 1")
		take()
		out1, err := runOneCrossChunk(t, l, 1, CrossTenantChunkHooks{})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := out1.(DMLChunkAdvanced); !ok {
			t.Fatalf("chunk 1 out = %#v, want DMLChunkAdvanced", out1)
		}
		if _, err := l.ExecuteTx(t.Context(), tn, []Step{step("DELETE FROM ft WHERE id > 1")}, nil, nil); err != nil {
			t.Fatal(err)
		}
		take()
		out2, err := runOneCrossChunk(t, l, 1, CrossTenantChunkHooks{})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := out2.(DMLChunkAdvanced); !ok {
			t.Fatalf("chunk 2 out = %#v, want DMLChunkAdvanced", out2)
		}
		samples := take()
		if len(samples) != 1 || samples[0].Outcome != TenantTxCommitted || samples[0].ScanBytes != 0 {
			t.Fatalf("resuming empty tail samples = %+v, want 1 TenantTxCommitted with ScanBytes == 0", samples)
		}
	})

	t.Run("cross_purge_then_reinsert_keeps_discovery_origin", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		startCrossUpdate(t, l, "ft")
		var (
			discLSN  logentry.LSN
			purgeLSN logentry.LSN
		)
		take()
		out, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{
			AttachTenant: func(keyspace.Tenant) {
				ds, serr := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
				if serr != nil {
					t.Fatal(serr)
				}
				discLSN = ds.LSN()
				_ = ds.Close()
				if _, perr := l.ExecuteTx(t.Context(), tn, []Step{step("PURGE TENANT FORCE")}, nil, nil); perr != nil {
					t.Fatal(perr)
				}
				ps, serr := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
				if serr != nil {
					t.Fatal(serr)
				}
				purgeLSN = ps.LSN()
				_ = ps.Close()
				// Re-insert a row so progressOnly is false and only discoveryLSN guards non-revival.
				if _, ierr := l.ExecuteTx(t.Context(), tn, []Step{step("INSERT INTO ft (id, v) VALUES (99, 1)")}, nil, nil); ierr != nil {
					t.Fatal(ierr)
				}
				// Discard the re-insert transaction's own sample.
				take()
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := out.(DMLChunkAdvanced); !ok {
			t.Fatalf("out = %#v, want DMLChunkAdvanced", out)
		}
		samples := take()
		if len(samples) != 1 {
			t.Fatalf("samples = %+v, want 1 sample anchored at discoveryLSN=%d", samples, discLSN)
		}
		if samples[0].Origin.LSN != discLSN || samples[0].Origin.LSN >= purgeLSN {
			t.Fatalf("sample origin LSN=%d, want discoveryLSN=%d < purgeLSN=%d", samples[0].Origin.LSN, discLSN, purgeLSN)
		}
	})
}

func assertSingleAbort(t *testing.T, samples []TenantTxSample) {
	t.Helper()
	if len(samples) != 1 || samples[0].Outcome != TenantTxAborted {
		t.Fatalf("samples = %+v, want 1 TenantTxAborted", samples)
	}
}

func assertOnlyRetriesAndOneCommit(t *testing.T, samples []TenantTxSample) {
	t.Helper()
	var retries, commits, aborts, conflicts uint64
	for _, s := range samples {
		conflicts += s.ConflictCount
		switch s.Outcome {
		case TenantTxCommitted:
			commits++
		case TenantTxAborted:
			aborts++
		case TenantTxRetry:
			retries++
		}
	}
	if retries != 3 || aborts != 0 || conflicts != 0 || commits != 1 {
		t.Fatalf("samples = %+v -> retries=%d commits=%d aborts=%d conflicts=%d, want retry=3 commit=1 abort=0 conflict=0", samples, retries, commits, aborts, conflicts)
	}
}

func TestCrossTenantDMLStatsNarrowedNonMatchingAndVanished(t *testing.T) {
	t.Run("non_matching_tenant_with_rows_recorded", func(t *testing.T) {
		l, tnAlpha, take := newDMLAccountingEnv(t)
		tnBeta, err := tkString(l, "t2")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := l.ExecuteTx(t.Context(), tnAlpha, []Step{step("INSERT INTO ft (id, v) VALUES (7, 70)")}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := l.ExecuteTx(t.Context(), tnBeta, []Step{step("INSERT INTO ft (id, v) VALUES (1, 10), (2, 20), (3, 30)")}, nil, nil); err != nil {
			t.Fatal(err)
		}
		take()

		jid := startCrossSQL(t, l, "START JOB CROSS TENANT UPDATE ft SET v = v + 1 WHERE id = 7")
		coord := NewJobCoordinator(l)
		total := runCrossJobToCompletion(t, coord, shardmap.GlobalID, jid, 10)
		if total != 1 {
			t.Fatalf("processed rows = %d, want 1", total)
		}
		alphaID, _ := tnAlpha.Get()
		betaID, _ := tnBeta.Get()
		seen := map[string]int{}
		for _, s := range take() {
			if s.Outcome == TenantTxCommitted {
				id, _ := s.Tenant.ID()
				seen[id]++
			}
		}
		if seen[alphaID] != 1 || seen[betaID] != 1 {
			t.Fatalf("committed tenant_stats samples = %+v, want 1 for %s and 1 for %s", seen, alphaID, betaID)
		}
	})

	t.Run("vanished_tenant_clears_stats", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		_ = startCrossSQL(t, l, "START JOB CROSS TENANT UPDATE ft SET v = v + 1 WHERE id = 1")
		purged := false
		out, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{
			AttachTenant: func(keyspace.Tenant) {
				if purged {
					return
				}
				purged = true
				if _, perr := l.ExecuteTx(t.Context(), tn, []Step{step("PURGE TENANT FORCE")}, nil, nil); perr != nil {
					t.Fatal(perr)
				}
				take()
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := out.(DMLChunkAdvanced); !ok {
			t.Fatalf("out = %#v, want DMLChunkAdvanced", out)
		}
		if samples := take(); len(samples) != 0 {
			t.Fatalf("vanished tenant samples = %+v, want none", samples)
		}
	})

	t.Run("vanished_tenant_with_shared_scalar_subquery_clears_stats", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		batch(t, l, step("CREATE TABLE shared_ref (id INT64, PRIMARY KEY (id)) SHARED"))
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO shared_ref (id) VALUES (1)")}, nil, nil); err != nil {
			t.Fatal(err)
		}
		take()
		_ = startCrossSQL(t, l, "START JOB CROSS TENANT UPDATE ft SET v = v + 1 WHERE id = (SELECT max(id) FROM shared_ref)")
		purged := false
		out, err := runOneCrossChunk(t, l, 10, CrossTenantChunkHooks{
			AttachTenant: func(keyspace.Tenant) {
				if purged {
					return
				}
				purged = true
				if _, perr := l.ExecuteTx(t.Context(), tn, []Step{step("PURGE TENANT FORCE")}, nil, nil); perr != nil {
					t.Fatal(perr)
				}
				take()
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := out.(DMLChunkAdvanced); !ok {
			t.Fatalf("out = %#v, want DMLChunkAdvanced", out)
		}
		if samples := take(); len(samples) != 0 {
			t.Fatalf("vanished tenant (shared scalar subquery) samples = %+v, want none", samples)
		}
	})

	t.Run("delete_all_rows_records_stats", func(t *testing.T) {
		l, tn, take := newDMLAccountingEnv(t)
		jid := startCrossSQL(t, l, "START JOB CROSS TENANT DELETE FROM ft")
		coord := NewJobCoordinator(l)
		total := runCrossJobToCompletion(t, coord, shardmap.GlobalID, jid, 10)
		if total != 3 {
			t.Fatalf("processed rows = %d, want 3", total)
		}
		tnID, _ := tn.Get()
		seen := map[string]int{}
		for _, s := range take() {
			if s.Outcome == TenantTxCommitted {
				id, _ := s.Tenant.ID()
				seen[id]++
			}
		}
		if seen[tnID] != 1 {
			t.Fatalf("delete-all committed tenant_stats samples = %+v, want 1 for %s", seen, tnID)
		}
	})
}
