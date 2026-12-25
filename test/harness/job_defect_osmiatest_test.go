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

// 5. Concurrent ordinary client DML during held backfill chunks across all 7
// online ALTER TABLE forms must produce 0 false positives (F3).
func TestJobConcurrentDMLDuringHeldBackfill(t *testing.T) {
	if !testport.Enabled {
		t.Skip("requires -tags osmiatest")
	}
	NeedProcesses(t)
	cases := []struct {
		name      string
		setupSQL  []string
		seed      func(ctx context.Context, e *jobEnv) error
		jobSQL    string
		heldDML   []string
		postDML   []string
		pauseHalf bool
	}{
		{
			name:     "shared_add_index",
			setupSQL: []string{"CREATE TABLE jb_c_sh (id INT64, v INT64, PRIMARY KEY (id)) SHARED"},
			seed:     func(ctx context.Context, e *jobEnv) error { return e.insertIntRows(ctx, "jb_c_sh", 1100) },
			jobSQL:   "START JOB ALTER TABLE jb_c_sh ADD INDEX (v)",
			heldDML: []string{
				"INSERT INTO jb_c_sh (id, v) VALUES (5000, 500)",
				"UPDATE jb_c_sh SET v = 999 WHERE id = 1099",
				"INSERT INTO jb_c_sh (id, v) VALUES (1098, 777) ON CONFLICT (id) DO UPDATE SET v = 777",
				"DELETE FROM jb_c_sh WHERE id = 1097",
			},
			postDML: []string{"INSERT INTO jb_c_sh (id, v) VALUES (5001, 501)"},
		},
		{
			name:     "add_column_auto_increment",
			setupSQL: []string{"CREATE TABLE jb_c_ai (id INT64, v INT64, PRIMARY KEY (id))"},
			seed:     func(ctx context.Context, e *jobEnv) error { return e.insertIntRows(ctx, "jb_c_ai", 1100) },
			jobSQL:   "START JOB ALTER TABLE jb_c_ai ADD COLUMN n INT64 AUTO_INCREMENT",
			heldDML: []string{
				"INSERT INTO jb_c_ai (id, v) VALUES (5000, 500)",
				"UPDATE jb_c_ai SET v = 999 WHERE id = 1099",
				"INSERT INTO jb_c_ai (id, v) VALUES (1098, 777) ON CONFLICT (id) DO UPDATE SET v = 777",
				"DELETE FROM jb_c_ai WHERE id = 1097",
			},
			postDML:   []string{"INSERT INTO jb_c_ai (id, v) VALUES (5001, 501)"},
			pauseHalf: true,
		},
		{
			name:     "add_column_default_uuidv7",
			setupSQL: []string{"CREATE TABLE jb_c_uuid (id INT64, v INT64, PRIMARY KEY (id))"},
			seed:     func(ctx context.Context, e *jobEnv) error { return e.insertIntRows(ctx, "jb_c_uuid", 1100) },
			jobSQL:   "START JOB ALTER TABLE jb_c_uuid ADD COLUMN u UUID DEFAULT uuidv7()",
			heldDML: []string{
				"INSERT INTO jb_c_uuid (id, v) VALUES (5000, 500)",
				"UPDATE jb_c_uuid SET v = 999 WHERE id = 1099",
				"INSERT INTO jb_c_uuid (id, v) VALUES (1098, 777) ON CONFLICT (id) DO UPDATE SET v = 777",
				"DELETE FROM jb_c_uuid WHERE id = 1097",
			},
			postDML: []string{"INSERT INTO jb_c_uuid (id, v) VALUES (5001, 501)"},
		},
		{
			name:     "add_column_generated",
			setupSQL: []string{"CREATE TABLE jb_c_gen (id INT64, v INT64, PRIMARY KEY (id))"},
			seed:     func(ctx context.Context, e *jobEnv) error { return e.insertIntRows(ctx, "jb_c_gen", 1100) },
			jobSQL:   "START JOB ALTER TABLE jb_c_gen ADD COLUMN g INT64 AS (v * 2) STORED",
			heldDML: []string{
				"INSERT INTO jb_c_gen (id, v) VALUES (5000, 500)",
				"UPDATE jb_c_gen SET v = 999 WHERE id = 1099",
				"INSERT INTO jb_c_gen (id, v) VALUES (1098, 777) ON CONFLICT (id) DO UPDATE SET v = 777",
				"DELETE FROM jb_c_gen WHERE id = 1097",
			},
			postDML: []string{"INSERT INTO jb_c_gen (id, v) VALUES (5001, 501)"},
		},
		{
			name: "add_link_enforced",
			setupSQL: []string{
				"CREATE TABLE jb_c_parent (id INT64, PRIMARY KEY (id))",
				"CREATE TABLE jb_c_child (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid))",
			},
			seed: func(ctx context.Context, e *jobEnv) error {
				if err := e.execTxSQL(ctx, "INSERT INTO jb_c_parent (id) VALUES (1), (2)"); err != nil {
					return err
				}
				const batch = 250
				for start := 1; start <= 1100; start += batch {
					end := min(1100, start+batch-1)
					sqls := "INSERT INTO jb_c_child (id, pid) VALUES "
					for i := start; i <= end; i++ {
						if i > start {
							sqls += ", "
						}
						sqls += fmt.Sprintf("(%d, 1)", i)
					}
					if err := e.execTxSQL(ctx, sqls); err != nil {
						return err
					}
				}
				return nil
			},
			jobSQL: "START JOB ALTER TABLE jb_c_child ADD LINK pref (pid) TO jb_c_parent ENFORCED",
			heldDML: []string{
				"INSERT INTO jb_c_child (id, pid) VALUES (5000, 2)",
				"UPDATE jb_c_child SET pid = 2 WHERE id = 1099",
				"INSERT INTO jb_c_child (id, pid) VALUES (1098, 2) ON CONFLICT (id) DO UPDATE SET pid = 2",
				"DELETE FROM jb_c_child WHERE id = 1097",
			},
			postDML: []string{"INSERT INTO jb_c_child (id, pid) VALUES (5001, 1)"},
		},
		{
			name: "set_data_type_tenant_type",
			setupSQL: []string{
				"CREATE TENANT TYPE jb_c_tn AS STRING",
				"CREATE TABLE jb_c_tt (id INT64, tn STRING, v INT64, PRIMARY KEY (id))",
			},
			seed: func(ctx context.Context, e *jobEnv) error {
				const batch = 250
				for start := 1; start <= 1100; start += batch {
					end := min(1100, start+batch-1)
					sqls := "INSERT INTO jb_c_tt (id, tn, v) VALUES "
					for i := start; i <= end; i++ {
						if i > start {
							sqls += ", "
						}
						sqls += fmt.Sprintf("(%d, 't1', %d)", i, i)
					}
					if err := e.execTxSQL(ctx, sqls); err != nil {
						return err
					}
				}
				return nil
			},
			jobSQL: "START JOB ALTER TABLE jb_c_tt ALTER COLUMN tn SET DATA TYPE jb_c_tn",
			heldDML: []string{
				"INSERT INTO jb_c_tt (id, tn, v) VALUES (5000, 't2', 500)",
				"UPDATE jb_c_tt SET v = 999 WHERE id = 1099",
				"INSERT INTO jb_c_tt (id, tn, v) VALUES (1098, 't1', 777) ON CONFLICT (id) DO UPDATE SET v = 777",
				"DELETE FROM jb_c_tt WHERE id = 1097",
			},
			postDML: []string{"INSERT INTO jb_c_tt (id, tn, v) VALUES (5001, 't1', 501)"},
		},
		{
			name:     "rebuild_constraint",
			setupSQL: []string{"CREATE TABLE jb_c_rb (id INT64, v INT64, PRIMARY KEY (id), CONSTRAINT uq_rb UNIQUE (v))"},
			seed:     func(ctx context.Context, e *jobEnv) error { return e.insertIntRows(ctx, "jb_c_rb", 1100) },
			jobSQL:   "START JOB ALTER TABLE jb_c_rb REBUILD CONSTRAINT uq_rb",
			heldDML: []string{
				"INSERT INTO jb_c_rb (id, v) VALUES (5000, 50000)",
				"UPDATE jb_c_rb SET v = 99999 WHERE id = 1099",
				"INSERT INTO jb_c_rb (id, v) VALUES (1098, 77777) ON CONFLICT (id) DO UPDATE SET v = 77777",
				"DELETE FROM jb_c_rb WHERE id = 1097",
			},
			postDML: []string{"INSERT INTO jb_c_rb (id, v) VALUES (5001, 50001)"},
		},
	}

	root := t.TempDir()
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, _, err := runJobScenario(t.Context(), root, Seed(100+i), nil, func(ctx context.Context, e *jobEnv) error {
				if err := e.execCatalog(ctx, tc.setupSQL...); err != nil {
					return err
				}
				if err := tc.seed(ctx, e); err != nil {
					return err
				}
				if err := setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, true); err != nil {
					return err
				}
				defer func() { _ = setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, false) }()

				jid, err := e.startJob(ctx, workload.JobStepSpec{
					Kind:           workload.JobOpAddIndex,
					Protocol:       history.JobProtocolGRPC,
					Tag:            "m35.f3." + tc.name,
					SQL:            tc.jobSQL,
					IdempotencyKey: opt.Some("m35-f3-" + tc.name),
					IdempotencyTTL: opt.Some(int64(300)),
				})
				if err != nil {
					return err
				}
				if err := waitFaultStalled(e.ctl, testport.Disk, testport.BackfillChunkHold); err != nil {
					return err
				}
				for _, sqlText := range tc.heldDML {
					if err := e.execTxSQL(ctx, sqlText); err != nil {
						return fmt.Errorf("held DML %q: %w", sqlText, err)
					}
				}
				if tc.pauseHalf {
					// F4: verify paused halfway ADD COLUMN passes CheckStateWithProgress cleanly.
					if err := e.controlBackground(ctx, "PAUSE"); err != nil {
						return err
					}
					if err := setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, false); err != nil {
						return err
					}
					if _, err := e.controlJob(ctx, history.JobControlPause, jid); err != nil {
						return err
					}
					if err := e.controlBackground(ctx, "RESUME"); err != nil {
						return err
					}
					return nil
				}
				if err := setFault(e.ctl, testport.Disk, testport.BackfillChunkHold, false); err != nil {
					return err
				}
				if err := e.waitJobState(ctx, jid, "SUCCEEDED"); err != nil {
					return err
				}
				for _, sqlText := range tc.postDML {
					if err := e.execTxSQL(ctx, sqlText); err != nil {
						return fmt.Errorf("post DML %q: %w", sqlText, err)
					}
				}
				return nil
			})
			if err != nil {
				t.Fatalf("%s runJobScenario: %v", tc.name, err)
			}
			if len(res.Violations) != 0 {
				t.Fatalf("%s produced false positive violations (kept=%s): %+v", tc.name, res.Kept, res.Violations)
			}
		})
	}
}
