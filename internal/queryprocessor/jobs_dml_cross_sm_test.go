package queryprocessor

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func readRawJobBytesTest(t *testing.T, l *Processor, j ids.JobID) ([]byte, logentry.LSN) {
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
	return bytes.Clone(raw), v.CatalogVersion()
}

func setTableReservationDirect(t *testing.T, l *Processor, tableID ids.ObjectID, res opt.Val[catalog.DMLSlotReservation]) {
	t.Helper()
	v, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	raw, found, gerr := v.Get(keyspace.DescriptorKey(tableID))
	if cerr := v.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if gerr != nil || !found {
		t.Fatalf("descriptor %d missing: found=%v err=%v", tableID, found, gerr)
	}
	desc, err := catalog.DecodeDescriptor(tableID, raw)
	if err != nil {
		t.Fatal(err)
	}
	tbl := desc.(*catalog.Table).Clone()
	tbl.DMLReservation = res
	encoded, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(tableID), Value: encoded})
}

func TestStopCrossTenantDMLFailedRepairsReservationWithoutBumpingRecord(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
	j := startCrossUpdate(t, l, "a")
	tbl := mustTable(t, l, "a")

	rec := readJobRecordTest(t, l, j)
	rec.StopSeq = 3
	rec.Status = jobfmt.StatusFailed{
		FinishedAt:   opt.None[ids.EpochMicros](),
		Failure:      jobfmt.JobFailure{Reason: reasons.UniqueViolation, Message: "boom"},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}
	enc, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, l, logentry.TablePut{Key: keyspace.JobKey(j), Value: enc})
	setTableReservationDirect(t, l, tbl.ID, opt.Some(catalog.DMLSlotReservation{
		JobID:   j,
		StopSeq: 2,
		Paused:  false,
	}))

	rawBefore, catBefore := readRawJobBytesTest(t, l, j)
	var logBuf bytes.Buffer
	l.logger = logging.New(&logBuf, slog.LevelInfo)
	recRouter := &recordingBarrierRouter{ShardRouter: l.router}
	l.router = recRouter
	defer func() { l.router = recRouter.ShardRouter }()

	var writeCalls int
	l.onClientWrite = func() error {
		writeCalls++
		return nil
	}
	defer func() { l.onClientWrite = nil }()

	coord := NewJobCoordinator(l)
	folded, err := pauseAndFoldCrossTenantDML(coord, t.Context(), j)
	if err != nil {
		t.Fatalf("pauseAndFoldCrossTenantDML = %v, want nil", err)
	}
	if !folded.found || folded.stopSeq != 3 || folded.pausedByBatch {
		t.Fatalf("folded = %+v, want found=true stopSeq=3 pausedByBatch=false", folded)
	}
	if writeCalls != 1 {
		t.Fatalf("onClientWrite calls = %d, want 1", writeCalls)
	}
	rawAfter, catAfter := readRawJobBytesTest(t, l, j)
	if !bytes.Equal(rawBefore, rawAfter) {
		t.Fatalf("0x06 record bytes changed during FAILED reservation repair")
	}
	if catAfter <= catBefore {
		t.Fatalf("catalog version did not advance on reservation repair: before=%d after=%d", catBefore, catAfter)
	}
	resAfter, hasRes := mustTable(t, l, "a").DMLReservation.Get()
	if !hasRes || resAfter.JobID != j || !resAfter.Paused || resAfter.StopSeq != 3 {
		t.Fatalf("repaired reservation = (%+v, %v), want {JobID:%s Paused:true StopSeq:3}", resAfter, hasRes, j)
	}
	if logs := logBuf.String(); logs != "" {
		t.Fatalf("expected no job event log during FAILED reservation repair, got:\n%s", logs)
	}
	calls := recRouter.take()
	if len(calls) != 1 {
		t.Fatalf("barrier calls = %+v, want 1 call", calls)
	}
	so, ok := calls[0].target.(StopOneJob)
	if !ok || so.JobID != j || so.StopSeq != 3 || calls[0].commitLSN != catAfter {
		t.Fatalf("barrier call = %+v, want StopOneJob{%s, 3} at catalog version %d", calls[0], j, catAfter)
	}
}

func TestStopCrossTenantDMLAllPausedFastPathAndLowerSeqRepair(t *testing.T) {
	t.Run("all_paused_fast_path_uses_record_stop_seq", func(t *testing.T) {
		for _, state := range []jobfmt.JobState{jobfmt.JobStatePaused, jobfmt.JobStateFailed} {
			t.Run(state.String(), func(t *testing.T) {
				l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
				j := startCrossUpdate(t, l, "a")
				tbl := mustTable(t, l, "a")
				rec := readJobRecordTest(t, l, j)
				rec.StopSeq = 4
				if state == jobfmt.JobStatePaused {
					rec.Status = jobfmt.StatusPaused{}
				} else {
					rec.Status = jobfmt.StatusFailed{
						FinishedAt:   opt.None[ids.EpochMicros](),
						Failure:      jobfmt.JobFailure{Reason: reasons.UniqueViolation, Message: "boom"},
						FailedTenant: opt.None[jobfmt.JobTenantRef](),
					}
				}
				enc, err := jobfmt.EncodeJobRecord(rec)
				if err != nil {
					t.Fatal(err)
				}
				commitDirectKV(t, l, logentry.TablePut{Key: keyspace.JobKey(j), Value: enc})
				setTableReservationDirect(t, l, tbl.ID, opt.Some(catalog.DMLSlotReservation{
					JobID:   j,
					StopSeq: 4,
					Paused:  true,
				}))

				rawBefore, catBefore := readRawJobBytesTest(t, l, j)
				recRouter := &recordingBarrierRouter{ShardRouter: l.router}
				l.router = recRouter
				defer func() { l.router = recRouter.ShardRouter }()
				var writeCalls int
				l.onClientWrite = func() error {
					writeCalls++
					return nil
				}
				defer func() { l.onClientWrite = nil }()

				folded, err := pauseAndFoldCrossTenantDML(NewJobCoordinator(l), t.Context(), j)
				if err != nil {
					t.Fatalf("pauseAndFoldCrossTenantDML = %v, want nil", err)
				}
				if !folded.found || folded.stopSeq != 4 || folded.pausedByBatch {
					t.Fatalf("folded = %+v, want found=true stopSeq=4 pausedByBatch=false", folded)
				}
				if writeCalls != 0 {
					t.Fatalf("fast path invoked onClientWrite %d times, want 0", writeCalls)
				}
				rawAfter, catAfter := readRawJobBytesTest(t, l, j)
				if !bytes.Equal(rawBefore, rawAfter) || catAfter != catBefore {
					t.Fatalf("fast path modified state: catBefore=%d catAfter=%d", catBefore, catAfter)
				}
				calls := recRouter.take()
				if len(calls) != 1 {
					t.Fatalf("barrier calls = %+v, want 1 call", calls)
				}
				if so, ok := calls[0].target.(StopOneJob); !ok || so.JobID != j || so.StopSeq != 4 || calls[0].commitLSN != catBefore {
					t.Fatalf("barrier call = %+v, want StopOneJob{%s, 4} at LSN %d", calls[0], j, catBefore)
				}
			})
		}
	})

	t.Run("paused_lower_reservation_stop_seq_repairs_and_kills", func(t *testing.T) {
		l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
		j := startCrossUpdate(t, l, "a")
		tbl := mustTable(t, l, "a")
		rec := readJobRecordTest(t, l, j)
		rec.StopSeq = 5
		rec.Status = jobfmt.StatusPaused{}
		enc, err := jobfmt.EncodeJobRecord(rec)
		if err != nil {
			t.Fatal(err)
		}
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.JobKey(j), Value: enc})
		setTableReservationDirect(t, l, tbl.ID, opt.Some(catalog.DMLSlotReservation{
			JobID:   j,
			StopSeq: 3,
			Paused:  true,
		}))

		var logBuf bytes.Buffer
		l.logger = logging.New(&logBuf, slog.LevelInfo)
		recRouter := &recordingBarrierRouter{ShardRouter: l.router}
		l.router = recRouter
		defer func() { l.router = recRouter.ShardRouter }()

		folded, err := pauseAndFoldCrossTenantDML(NewJobCoordinator(l), t.Context(), j)
		if err != nil {
			t.Fatalf("pauseAndFoldCrossTenantDML with lower paused reservation StopSeq = %v, want nil", err)
		}
		if !folded.found || folded.stopSeq != 6 || folded.pausedByBatch {
			t.Fatalf("folded = %+v, want found=true stopSeq=6 pausedByBatch=false", folded)
		}
		repairedRes, hasRepairedRes := mustTable(t, l, "a").DMLReservation.Get()
		if !hasRepairedRes || !repairedRes.Paused || repairedRes.StopSeq != 6 {
			t.Fatalf("repaired reservation = (%+v, %v), want {Paused:true StopSeq:6}", repairedRes, hasRepairedRes)
		}
		repairedRec := readJobRecordTest(t, l, j)
		if repairedRec.State() != jobfmt.JobStatePaused || repairedRec.StopSeq != 6 {
			t.Fatalf("repaired record = (state=%s stopSeq=%d), want (PAUSED, 6)", repairedRec.State(), repairedRec.StopSeq)
		}
		repairCalls := recRouter.take()
		if len(repairCalls) != 1 {
			t.Fatalf("repair barrier calls = %+v, want 1 call at StopSeq 6", repairCalls)
		}
		if so, ok := repairCalls[0].target.(StopOneJob); !ok || so.JobID != j || so.StopSeq != 6 {
			t.Fatalf("repair barrier = %+v, want StopOneJob{%s, 6}", repairCalls[0], j)
		}

		res, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("KILL JOB '%s'", j), nil, internalcap.MintLoopbackJob())
		if err != nil {
			t.Fatalf("KILL JOB after lower paused reservation StopSeq repair = %v, want nil", err)
		}
		if res.State != jobfmt.JobStateKilled.String() || !res.Changed {
			t.Fatalf("KILL JOB result = %+v, want KILLED changed=true", res)
		}
		if _, hasRes := mustTable(t, l, "a").DMLReservation.Get(); hasRes {
			t.Fatal("reservation still present after KILL JOB")
		}
		after := readJobRecordTest(t, l, j)
		if after.State() != jobfmt.JobStateKilled || after.StopSeq != 7 {
			t.Fatalf("killed record = (state=%s stopSeq=%d), want (KILLED, 7)", after.State(), after.StopSeq)
		}
		calls := recRouter.take()
		if len(calls) != 2 {
			t.Fatalf("KILL JOB barrier calls = %+v, want 2 (fast-path at 6, kill at MaxUint64)", calls)
		}
		if so, ok := calls[0].target.(StopOneJob); !ok || so.JobID != j || so.StopSeq != 6 {
			t.Fatalf("first KILL JOB barrier = %+v, want StopOneJob{%s, 6}", calls[0], j)
		}
	})
}

func TestStopCrossTenantDMLRejectsReservationStopSeqAboveRecord(t *testing.T) {
	for _, tc := range []struct {
		name   string
		paused bool
		status jobfmt.JobStatus
	}{
		{name: "running", paused: false, status: jobfmt.StatusRunning{}},
		{name: "paused", paused: true, status: jobfmt.StatusPaused{}},
		{
			name:   "failed",
			paused: true,
			status: jobfmt.StatusFailed{
				FinishedAt:   opt.None[ids.EpochMicros](),
				Failure:      jobfmt.JobFailure{Reason: reasons.UniqueViolation, Message: "boom"},
				FailedTenant: opt.None[jobfmt.JobTenantRef](),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
			j := startCrossUpdate(t, l, "a")
			tbl := mustTable(t, l, "a")
			rec := readJobRecordTest(t, l, j)
			rec.StopSeq = 3
			rec.Status = tc.status
			enc, err := jobfmt.EncodeJobRecord(rec)
			if err != nil {
				t.Fatal(err)
			}
			commitDirectKV(t, l, logentry.TablePut{Key: keyspace.JobKey(j), Value: enc})
			setTableReservationDirect(t, l, tbl.ID, opt.Some(catalog.DMLSlotReservation{
				JobID:   j,
				StopSeq: 4,
				Paused:  tc.paused,
			}))
			rawBefore, catBefore := readRawJobBytesTest(t, l, j)
			var logBuf bytes.Buffer
			l.logger = logging.New(&logBuf, slog.LevelInfo)

			_, err = pauseAndFoldCrossTenantDML(NewJobCoordinator(l), t.Context(), j)
			de, ok := errors.AsType[*dberr.Error](err)
			if !ok || de.Reason() != reasons.Internal {
				t.Fatalf("pauseAndFoldCrossTenantDML err = %v, want INTERNAL", err)
			}
			rawAfter, catAfter := readRawJobBytesTest(t, l, j)
			if !bytes.Equal(rawBefore, rawAfter) || catAfter != catBefore {
				t.Fatalf("rejected mixed StopSeq modified state: catBefore=%d catAfter=%d", catBefore, catAfter)
			}
			resAfter, hasRes := mustTable(t, l, "a").DMLReservation.Get()
			if !hasRes || resAfter.StopSeq != 4 || resAfter.Paused != tc.paused {
				t.Fatalf("reservation changed on INTERNAL reject: (%+v, %v)", resAfter, hasRes)
			}
			if logBuf.Len() != 0 {
				t.Fatalf("unexpected log emitted on INTERNAL reject:\n%s", logBuf.String())
			}
		})
	}
}

func TestStopCrossTenantDMLSkipsMissingAndForeignReservations(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "src", "dst")
	srcTbl := mustTable(t, l, "src")
	dstTbl := mustTable(t, l, "dst")
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT INSERT INTO dst (id, v) SELECT id, v FROM src",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	j := parseJobIDTest(t, res.JobID)
	rec := readJobRecordTest(t, l, j)
	rec.StopSeq = 2
	rec.Status = jobfmt.StatusFailed{
		FinishedAt:   opt.None[ids.EpochMicros](),
		Failure:      jobfmt.JobFailure{Reason: reasons.UniqueViolation, Message: "boom"},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}
	enc, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, l, logentry.TablePut{Key: keyspace.JobKey(j), Value: enc})
	foreignID := parseJobIDTest(t, "01900000-0000-7000-8000-000000000099")
	foreignRes := catalog.DMLSlotReservation{JobID: foreignID, StopSeq: 9, Paused: false}
	setTableReservationDirect(t, l, srcTbl.ID, opt.Some(foreignRes))
	setTableReservationDirect(t, l, dstTbl.ID, opt.Some(catalog.DMLSlotReservation{JobID: j, StopSeq: 2, Paused: false}))

	rawBefore, _ := readRawJobBytesTest(t, l, j)
	folded, err := pauseAndFoldCrossTenantDML(NewJobCoordinator(l), t.Context(), j)
	if err != nil {
		t.Fatalf("pauseAndFoldCrossTenantDML with foreign slot = %v, want nil", err)
	}
	if !folded.found || folded.stopSeq != 2 {
		t.Fatalf("folded = %+v, want found=true stopSeq=2", folded)
	}
	rawAfter, _ := readRawJobBytesTest(t, l, j)
	if !bytes.Equal(rawBefore, rawAfter) {
		t.Fatal("0x06 bytes changed on FAILED repair with foreign slot")
	}
	gotSrc, hasSrc := mustTable(t, l, "src").DMLReservation.Get()
	if !hasSrc || gotSrc != foreignRes {
		t.Fatalf("foreign reservation modified: (%+v, %v), want %+v", gotSrc, hasSrc, foreignRes)
	}
	gotDst, hasDst := mustTable(t, l, "dst").DMLReservation.Get()
	if !hasDst || gotDst.JobID != j || !gotDst.Paused || gotDst.StopSeq != 2 {
		t.Fatalf("dst reservation = (%+v, %v), want paused stopSeq=2", gotDst, hasDst)
	}

	// Now drop src cleanly and reset dst to unpaused; repair and KILL must skip the missing slot.
	setTableReservationDirect(t, l, srcTbl.ID, opt.None[catalog.DMLSlotReservation]())
	batch(t, l, step("DROP TABLE src"))
	setTableReservationDirect(t, l, dstTbl.ID, opt.Some(catalog.DMLSlotReservation{JobID: j, StopSeq: 2, Paused: false}))
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("KILL JOB '%s'", j), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatalf("KILL JOB with missing slot table = %v, want nil", err)
	}
	if _, hasDst := mustTable(t, l, "dst").DMLReservation.Get(); hasDst {
		t.Fatal("dst reservation remained after KILL JOB")
	}
	if after := readJobRecordTest(t, l, j); after.State() != jobfmt.JobStateKilled {
		t.Fatalf("job state = %s, want KILLED", after.State())
	}
}

func TestResumeCrossTenantDMLInTxNeverResumesFailedJob(t *testing.T) {
	l := setupCrossR1Tables(t, clock.NewVirtual(clock.Real{}), "a")
	j := startCrossUpdate(t, l, "a")
	tbl := mustTable(t, l, "a")
	rec := readJobRecordTest(t, l, j)
	rec.StopSeq = 3
	rec.Status = jobfmt.StatusFailed{
		FinishedAt:   opt.None[ids.EpochMicros](),
		Failure:      jobfmt.JobFailure{Reason: reasons.UniqueViolation, Message: "boom"},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}
	enc, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, l, logentry.TablePut{Key: keyspace.JobKey(j), Value: enc})
	setTableReservationDirect(t, l, tbl.ID, opt.Some(catalog.DMLSlotReservation{
		JobID:   j,
		StopSeq: 3,
		Paused:  true,
	}))

	coord := NewJobCoordinator(l)
	if err := resumeCrossTenantDMLIfAtStopSeq(coord, t.Context(), j, 3); err != nil {
		t.Fatalf("resumeCrossTenantDMLIfAtStopSeq = %v, want nil", err)
	}
	if got := readJobRecordTest(t, l, j); got.State() != jobfmt.JobStateFailed || got.StopSeq != 3 {
		t.Fatalf("FAILED job changed after resumeCrossTenantDMLIfAtStopSeq: state=%s stopSeq=%d", got.State(), got.StopSeq)
	}

	s, err := l.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	evs, err := prepareBatchCommitEvents(tx, &batchRun{
		stoppedCrossJobs: []stoppedCrossJob{{jobID: j, stopSeq: 3, pausedByBatch: true}},
	})
	_ = tx.Close()
	if err != nil || len(evs) != 0 {
		t.Fatalf("prepareBatchCommitEvents on FAILED job = (evs=%v, err=%v), want (empty, nil)", evs, err)
	}
	gotRes, hasRes := mustTable(t, l, "a").DMLReservation.Get()
	if !hasRes || !gotRes.Paused || gotRes.StopSeq != 3 {
		t.Fatalf("FAILED reservation changed: (%+v, %v), want Paused=true StopSeq=3", gotRes, hasRes)
	}
}
