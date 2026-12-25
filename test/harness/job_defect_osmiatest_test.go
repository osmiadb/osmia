//go:build osmiatest

package harness

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check/jobcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// 1. DefectJobPromotesPublicBeforeBackfill -> OP-1 (and TX-5 CheckState).
func TestRunFaultsJobPromotesPublicBeforeBackfill(t *testing.T) {
	checkDefect(t, testport.DefectJobPromotesPublicBeforeBackfill, ofInvariant("OP-1"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runJobScenario(ctx, root, s, defects, func(ctx context.Context, e *jobEnv) error {
			if err := e.execCatalog(ctx, "CREATE TABLE jb_pub (id INT64, v INT64, PRIMARY KEY (id))"); err != nil {
				return err
			}
			if err := e.insertIntRows(ctx, "jb_pub", 1100); err != nil {
				return err
			}
			if err := setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, true); err != nil {
				return err
			}
			defer func() { _ = setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, false) }()

			spec, _ := workload.PlanJobStart(nil, workload.JobOpAddIndex, workload.JobLoadConfig{
				Table:       "jb_pub",
				IndexColumn: "v",
			}, history.JobProtocolGRPC, false)
			jid, err := e.startJob(ctx, spec)
			if err != nil {
				return err
			}
			if len(defects) > 0 {
				// Defective server must finalize to SUCCEEDED while chunk 1 is still held.
				if err := e.waitJobState(ctx, jid, "SUCCEEDED"); err != nil {
					return err
				}
				return setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, false)
			}
			if err := waitFaultStalled(e.ctl, testport.Disk, testport.BackfillChunkHold); err != nil {
				return err
			}
			if err := setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, false); err != nil {
				return err
			}
			return e.waitJobState(ctx, jid, "SUCCEEDED")
		})
	})
}

// 2. DefectJobBackfillConflictsWithReads -> OP-1 (interactive TX_CONFLICT).
func TestRunFaultsJobBackfillConflictsWithReads(t *testing.T) {
	checkDefect(t, testport.DefectJobBackfillConflictsWithReads, ofInvariant("OP-1"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runJobScenario(ctx, root, s, defects, func(ctx context.Context, e *jobEnv) error {
			if err := e.execCatalog(ctx,
				"CREATE TABLE jb_sh (id INT64, v INT64, PRIMARY KEY (id)) SHARED",
				"CREATE TABLE jb_other (id INT64, v INT64, PRIMARY KEY (id))",
			); err != nil {
				return err
			}
			if err := e.insertIntRows(ctx, "jb_sh", 1100); err != nil {
				return err
			}
			if err := e.execTxSQL(ctx, "INSERT INTO jb_other (id, v) VALUES (1, 1)"); err != nil {
				return err
			}
			if err := setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, true); err != nil {
				return err
			}
			defer func() { _ = setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, false) }()

			opID, err := e.opRec.request(0, history.Request{
				EntryPoint: history.EntryGRPC,
				Tag:        opt.Some("m35.op1.interactive_read"),
				Body:       history.TransactionRequest{},
			})
			if err != nil {
				return err
			}
			st, err := e.client.db.Transaction(ctx)
			if err != nil {
				e.opRec.answer(opID, 0, endOfM33Err(err))
				return err
			}
			defer func() { _ = st.Close() }()
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}); err != nil {
				e.opRec.answer(opID, 0, endOfM33Err(err))
				return err
			}
			if msg, rerr := st.Receive(); rerr != nil || msg.GetBegun() == nil {
				e.opRec.answer(opID, 0, endOfM33Err(rerr))
				return fmt.Errorf("BeginTx: msg=%v err=%w", msg, rerr)
			}
			var stepResults []history.StepResult
			readStep := history.Step{SQL: "SELECT v FROM jb_sh WHERE id = 1"}
			if err := e.opRec.step(opID, 0, readStep); err != nil {
				return err
			}
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{
				Execute: &osmiav1.SqlStep{Sql: readStep.SQL},
			}}); err != nil {
				e.opRec.answer(opID, 0, endOfM33Err(err))
				return err
			}
			msg, rerr := st.Receive()
			if rerr != nil || msg.GetStep() == nil {
				e.opRec.answer(opID, 0, endOfM33Err(rerr))
				return fmt.Errorf("interactive SELECT jb_sh: msg=%v err=%w", msg, rerr)
			}
			sr, serr := stepResultOf(msg.GetStep())
			if serr != nil {
				return serr
			}
			stepResults = append(stepResults, sr)

			spec, _ := workload.PlanJobStart(nil, workload.JobOpAddIndex, workload.JobLoadConfig{
				Table:       "jb_sh",
				IndexColumn: "v",
			}, history.JobProtocolGRPC, false)
			jid, err := e.startJob(ctx, spec)
			if err != nil {
				return err
			}
			if err := waitFaultStalled(e.ctl, testport.Disk, testport.BackfillChunkHold); err != nil {
				return err
			}

			mkStep := workload.MarkerStep(e.nextMarker())
			mkProto, err := protoStep(mkStep)
			if err != nil {
				return err
			}
			if err := e.opRec.step(opID, 0, mkStep); err != nil {
				return err
			}
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{
				Execute: mkProto,
			}}); err != nil {
				e.opRec.answer(opID, 0, endOfM33Err(err))
				return err
			}
			msg, rerr = st.Receive()
			if rerr != nil || msg.GetStep() == nil {
				e.opRec.answer(opID, 0, endOfM33Err(rerr))
				return fmt.Errorf("interactive marker step: msg=%v err=%w", msg, rerr)
			}
			sr, serr = stepResultOf(msg.GetStep())
			if serr != nil {
				return serr
			}
			stepResults = append(stepResults, sr)
			updStep := history.Step{SQL: "UPDATE jb_other SET v = 2 WHERE id = 1"}
			if err := e.opRec.step(opID, 0, updStep); err != nil {
				return err
			}
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{
				Execute: &osmiav1.SqlStep{Sql: updStep.SQL},
			}}); err != nil {
				e.opRec.answer(opID, 0, endOfM33Err(err))
				return err
			}
			msg, rerr = st.Receive()
			if rerr != nil || msg.GetStep() == nil {
				e.opRec.answer(opID, 0, endOfM33Err(rerr))
				return fmt.Errorf("interactive UPDATE jb_other: msg=%v err=%w", msg, rerr)
			}
			sr, serr = stepResultOf(msg.GetStep())
			if serr != nil {
				return serr
			}
			stepResults = append(stepResults, sr)
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}}}); err != nil {
				e.opRec.answer(opID, 0, endOfM33Err(err))
				return err
			}
			_, cerr := st.Receive()
			if cerr != nil {
				end := endOfM33Err(cerr)
				end.Finish = opt.Some(history.FinishCommit)
				end.Response = opt.Some(history.Response{Results: stepResults})
				e.opRec.answer(opID, 0, end)
			} else {
				e.opRec.answer(opID, 0, history.EndRequestEvent{
					Outcome:  history.OK,
					Finish:   opt.Some(history.FinishCommit),
					Response: opt.Some(history.Response{Results: stepResults}),
				})
			}
			isConflict, reason := interactiveCommitConflict(cerr)
			if cerr != nil && !isConflict {
				return fmt.Errorf("interactive commit failed with unexpected error: %w", cerr)
			}
			e.interactive = append(e.interactive, jobcheck.InteractiveReadOutcome{
				Tag:            "m35.op1.interactive_read",
				JobID:          jid,
				FailedConflict: isConflict,
				Reason:         reason,
			})

			if err := setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, false); err != nil {
				return err
			}
			return e.waitJobState(ctx, jid, "SUCCEEDED")
		})
	})
}

// 3. DefectJobChunkIgnoresStopFence -> JB-3.
func TestRunFaultsJobChunkIgnoresStopFence(t *testing.T) {
	checkDefect(t, testport.DefectJobChunkIgnoresStopFence, ofInvariant("JB-3"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runJobScenario(ctx, root, s, defects, func(ctx context.Context, e *jobEnv) error {
			if err := e.execCatalog(ctx, "CREATE TABLE jb_fence (id INT64, v INT64, PRIMARY KEY (id))"); err != nil {
				return err
			}
			if err := e.insertIntRows(ctx, "jb_fence", 2200); err != nil {
				return err
			}
			if err := setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, true); err != nil {
				return err
			}
			defer func() { _ = setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, false) }()

			spec, _ := workload.PlanJobStart(nil, workload.JobOpAddIndex, workload.JobLoadConfig{
				Table:       "jb_fence",
				IndexColumn: "v",
			}, history.JobProtocolGRPC, false)
			jid, err := e.startJob(ctx, spec)
			if err != nil {
				return err
			}
			if err := waitFaultStalled(e.ctl, testport.Disk, testport.BackfillChunkHold); err != nil {
				return err
			}
			if err := e.controlBackground(ctx, "PAUSE"); err != nil {
				return err
			}
			if err := setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, false); err != nil {
				return err
			}
			if _, err := e.controlJob(ctx, history.JobControlPause, jid); err != nil {
				return err
			}
			if len(defects) > 0 {
				if err := setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, true); err != nil {
					return err
				}
			}
			if err := e.controlBackground(ctx, "RESUME"); err != nil {
				return err
			}
			if len(defects) > 0 {
				// Defective worker ignores stop fence and executes chunk 2 while job is PAUSED.
				if err := waitFaultStalled(e.ctl, testport.Disk, testport.BackfillChunkHold); err != nil {
					return err
				}
				return setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, false)
			}
			// Clean run: job stays PAUSED, then valid RESUME generation finishes it.
			<-clock.NewTimer(clock.Real{}, 300*time.Millisecond).C()
			st, err := e.jobState(ctx, jid)
			if err != nil {
				return err
			}
			if st != "PAUSED" {
				return fmt.Errorf("clean job %s changed state to %q while PAUSED", jid, st)
			}
			if _, err := e.controlJob(ctx, history.JobControlResume, jid); err != nil {
				return err
			}
			return e.waitJobState(ctx, jid, "SUCCEEDED")
		})
	})
}

// 4. DefectJobRunsWhileBackgroundPaused -> OP-4.
func TestRunFaultsJobRunsWhileBackgroundPaused(t *testing.T) {
	checkDefect(t, testport.DefectJobRunsWhileBackgroundPaused, ofInvariant("OP-4"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runJobScenario(ctx, root, s, defects, func(ctx context.Context, e *jobEnv) error {
			if err := e.execCatalog(ctx, "CREATE TABLE jb_bg (id INT64, v INT64, PRIMARY KEY (id))"); err != nil {
				return err
			}
			if err := e.insertIntRows(ctx, "jb_bg", 2200); err != nil {
				return err
			}
			if err := setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, true); err != nil {
				return err
			}
			defer func() { _ = setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, false) }()

			spec, _ := workload.PlanJobStart(nil, workload.JobOpAddIndex, workload.JobLoadConfig{
				Table:       "jb_bg",
				IndexColumn: "v",
			}, history.JobProtocolGRPC, false)
			jid, err := e.startJob(ctx, spec)
			if err != nil {
				return err
			}
			if err := waitFaultStalled(e.ctl, testport.Disk, testport.BackfillChunkHold); err != nil {
				return err
			}
			if err := e.controlBackground(ctx, "PAUSE"); err != nil {
				return err
			}
			if err := setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, false); err != nil {
				return err
			}
			if len(defects) > 0 {
				// Defective server ignores BackgroundPaused and runs chunks 2+3 to SUCCEEDED
				// while background_paused remains true.
				if err := e.waitJobState(ctx, jid, "SUCCEEDED"); err != nil {
					return err
				}
				return e.controlBackground(ctx, "RESUME")
			}
			// Clean run: RUNNING job stays RUNNING without flipping to PAUSED during PAUSE BACKGROUND.
			<-clock.NewTimer(clock.Real{}, 300*time.Millisecond).C()
			st, err := e.jobState(ctx, jid)
			if err != nil {
				return err
			}
			if st != "RUNNING" {
				return fmt.Errorf("clean RUNNING job %s became %q under PAUSE BACKGROUND", jid, st)
			}
			if err := e.controlBackground(ctx, "RESUME"); err != nil {
				return err
			}
			if err := e.waitJobState(ctx, jid, "SUCCEEDED"); err != nil {
				return errors.Join(err, e.controlBackground(ctx, "RESUME"))
			}
			return nil
		})
	})
}
