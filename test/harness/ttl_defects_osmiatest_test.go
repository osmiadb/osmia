//go:build osmiatest

package harness

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const (
	ttlPollTries = 400
	ttlPollStep  = 10 * time.Millisecond
	ttlWaitQuiet = 15 * ttlPollStep
)

func waitTTLRowState(ctx context.Context, client *serverClient, rec *recorder, worker int, tenant, fenceToken, sql string, wantRows int, maxTries int) (int, error) {
	var last int
	for i := range maxTries {
		op := workload.QueryStepOp(tenant, history.Step{SQL: sql})
		op.FenceToken = fenceToken
		end, _, err := client.sendOpEnd(ctx, 0, worker, op, "", rec)
		if err != nil {
			return last, err
		}
		if end.Outcome != history.OK {
			reason, _ := end.Reason.Get()
			errMsg, _ := end.Error.Get()
			return last, fmt.Errorf("query %q failed: outcome=%s reason=%s error=%s", sql, end.Outcome, reason, errMsg)
		}
		res, ok := end.Response.Get()
		if !ok || len(res.Results) != 1 {
			return last, fmt.Errorf("query %q returned unexpected response %+v", sql, end.Response)
		}
		last = len(res.Results[0].Rows)
		if last == wantRows {
			return last, nil
		}
		if i+1 < maxTries {
			<-clock.NewTimer(clock.Real{}, ttlPollStep).C()
		}
	}
	return last, nil
}

func TestRunFaultsTableTTLExpireBeforeDeadline(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	future := t0.Add(48 * time.Hour).Format(time.RFC3339)
	checkDefect(t, testport.DefectTableTTLExpireBeforeDeadline, ofViolation("JB-5", "TableTTLChunk"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runServerFault(ctx, root, serverRun{
			seed:       s,
			defects:    defects,
			lives:      []serverLife{{load: true, bootClock: clockAt{at: t0}, control: true}},
			includeTTL: true,
			script: func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
				rowSpec := workload.PlanTTLOp(workload.TTLOpRowDelete, "", 101, future, "")
				colSpec := workload.PlanTTLOp(workload.TTLOpColumnUpdate, "", 102, "", future)
				rowOp := workload.ExecuteTxOp("", p.Marked([]history.Step{{SQL: rowSpec.SQL, Params: rowSpec.Params}})...)
				rowOp.MinLatestCatalog = true
				colOp := workload.ExecuteTxOp("", p.Marked([]history.Step{{SQL: colSpec.SQL, Params: colSpec.Params}})...)
				colOp.MinLatestCatalog = true
				return []workload.TxOp{rowOp, colOp}
			},
			drive: func(ctx context.Context, srv scriptServer) error {
				client, err := newServerClient(srv.addr, history.EntryGRPC, srv.auth)
				if err != nil {
					return err
				}
				defer client.close()
				sql := "SELECT id FROM " + workload.TTLRowTable + " WHERE id = 101"
				if len(defects) > 0 {
					got, err := waitTTLRowState(ctx, client, srv.rec, srv.worker, "", "", sql, 0, ttlPollTries)
					if err != nil {
						return err
					}
					if got != 0 {
						return fmt.Errorf("with %s, row 101 survived (rows=%d)", testport.DefectTableTTLExpireBeforeDeadline, got)
					}
					return nil
				}
				<-clock.NewTimer(clock.Real{}, ttlWaitQuiet).C()
				got, err := waitTTLRowState(ctx, client, srv.rec, srv.worker, "", "", sql, 1, 1)
				if err != nil {
					return err
				}
				if got != 1 {
					return fmt.Errorf("without defect, future row 101 expired early (rows=%d)", got)
				}
				return nil
			},
		})
	})
}

func TestRunFaultsTableTTLSkipFenceCheck(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	past := t0.Add(-time.Hour).Format(time.RFC3339)
	checkDefect(t, testport.DefectTableTTLSkipFenceCheck, ofViolation("TN-4", "TableTTLChunk"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		var nextMark int64
		return runServerFault(ctx, root, serverRun{
			seed:       s,
			defects:    defects,
			lives:      []serverLife{{load: true, bootClock: clockAt{at: t0}, control: true}},
			includeTTL: true,
			script: func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
				nextMark = p.Markers + 1
				return nil
			},
			drive: func(ctx context.Context, srv scriptServer) error {
				client, err := newServerClient(srv.addr, history.EntryGRPC, srv.auth)
				if err != nil {
					return err
				}
				defer client.close()
				tok, err := newFenceToken(rand.New(rand.NewPCG(uint64(s)+11, uint64(s)+29)))
				if err != nil {
					return err
				}
				tn := workload.TTLFencedTenant
				fenceOp := workload.ExecuteTxOp(tn, history.Step{SQL: "FENCE TENANT"}, workload.MarkerStepIn(tn, nextMark))
				fenceOp.FenceToken = tok
				fenceOp.MinLatestCatalog = true
				nextMark++
				if end, _, err := client.sendOpEnd(ctx, 0, srv.worker, fenceOp, "", srv.rec); err != nil {
					return err
				} else if end.Outcome != history.OK {
					reason, _ := end.Reason.Get()
					msg, _ := end.Error.Get()
					return fmt.Errorf("FENCE TENANT failed: outcome=%s reason=%s error=%s", end.Outcome, reason, msg)
				}
				insSpec := workload.PlanTTLOp(workload.TTLOpFenceInsert, tn, 201, past, past)
				insOp := workload.ExecuteTxOp(tn, history.Step{SQL: insSpec.SQL, Params: insSpec.Params}, workload.MarkerStepIn(tn, nextMark))
				insOp.FenceToken = tok
				insOp.MinLatestCatalog = true
				nextMark++
				if end, _, err := client.sendOpEnd(ctx, 0, srv.worker, insOp, "", srv.rec); err != nil {
					return err
				} else if end.Outcome != history.OK {
					reason, _ := end.Reason.Get()
					msg, _ := end.Error.Get()
					return fmt.Errorf("fenced TTL insert failed: outcome=%s reason=%s error=%s", end.Outcome, reason, msg)
				}
				sql := "SELECT id FROM " + workload.TTLTenantTable + " WHERE id = 201"
				if len(defects) > 0 {
					got, err := waitTTLRowState(ctx, client, srv.rec, srv.worker, tn, tok, sql, 0, ttlPollTries)
					if err != nil {
						return err
					}
					if got != 0 {
						return fmt.Errorf("with %s, fenced tenant row 201 survived (rows=%d)", testport.DefectTableTTLSkipFenceCheck, got)
					}
					return nil
				}
				<-clock.NewTimer(clock.Real{}, ttlWaitQuiet).C()
				got, err := waitTTLRowState(ctx, client, srv.rec, srv.worker, tn, tok, sql, 1, 1)
				if err != nil {
					return err
				}
				if got != 1 {
					return fmt.Errorf("without defect, fenced tenant row 201 expired (rows=%d)", got)
				}
				return nil
			},
		})
	})
}

func TestRunFaultsTableTTLIgnoreBackgroundPaused(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	past := t0.Add(-time.Hour).Format(time.RFC3339)
	checkDefect(t, testport.DefectTableTTLIgnoreBackgroundPaused, ofViolation("OP-4", "TableTTLChunk"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		var nextMark int64
		return runServerFault(ctx, root, serverRun{
			seed:       s,
			defects:    defects,
			lives:      []serverLife{{load: true, bootClock: clockAt{at: t0}, control: true}},
			includeTTL: true,
			script: func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
				nextMark = p.Markers + 1
				return nil
			},
			drive: func(ctx context.Context, srv scriptServer) error {
				client, err := newServerClient(srv.addr, history.EntryGRPC, srv.auth)
				if err != nil {
					return err
				}
				defer client.close()
				steps := workload.TTLQuiesceSteps(301, past)
				pauseSpec, rowSpec, resumeSpec := steps[0], steps[1], steps[2]
				ctrl, err := sendControlSQL(ctx, client.db, srv.rec, srv.worker, 0, pauseSpec.Action, workload.KindBackground, "", pauseSpec.SQL)
				if err != nil {
					return err
				}
				if ctrl.Outcome != history.OK || !ctrl.Changed {
					return fmt.Errorf("PAUSE BACKGROUND failed: outcome=%s changed=%t reason=%s error=%s", ctrl.Outcome, ctrl.Changed, ctrl.Reason, ctrl.Error)
				}
				insOp := workload.ExecuteTxOp("", history.Step{SQL: rowSpec.SQL, Params: rowSpec.Params}, workload.MarkerStep(nextMark))
				insOp.MinLatestCatalog = true
				nextMark++
				if end, _, err := client.sendOpEnd(ctx, 0, srv.worker, insOp, "", srv.rec); err != nil {
					return err
				} else if end.Outcome != history.OK {
					reason, _ := end.Reason.Get()
					msg, _ := end.Error.Get()
					return fmt.Errorf("paused TTL insert failed: outcome=%s reason=%s error=%s", end.Outcome, reason, msg)
				}
				sql := "SELECT id FROM " + workload.TTLRowTable + " WHERE id = 301"
				if len(defects) > 0 {
					got, err := waitTTLRowState(ctx, client, srv.rec, srv.worker, "", "", sql, 0, ttlPollTries)
					if err != nil {
						return err
					}
					if got != 0 {
						return fmt.Errorf("with %s, paused row 301 survived (rows=%d)", testport.DefectTableTTLIgnoreBackgroundPaused, got)
					}
					return nil
				}
				<-clock.NewTimer(clock.Real{}, ttlWaitQuiet).C()
				got, err := waitTTLRowState(ctx, client, srv.rec, srv.worker, "", "", sql, 1, 1)
				if err != nil {
					return err
				}
				if got != 1 {
					return fmt.Errorf("without defect, paused row 301 expired during PAUSE BACKGROUND (rows=%d)", got)
				}
				rctrl, err := sendControlSQL(ctx, client.db, srv.rec, srv.worker, 0, resumeSpec.Action, workload.KindBackground, "", resumeSpec.SQL)
				if err != nil {
					return err
				}
				if rctrl.Outcome != history.OK || !rctrl.Changed {
					return fmt.Errorf("RESUME BACKGROUND failed: outcome=%s changed=%t reason=%s error=%s", rctrl.Outcome, rctrl.Changed, rctrl.Reason, rctrl.Error)
				}
				gotAfter, err := waitTTLRowState(ctx, client, srv.rec, srv.worker, "", "", sql, 0, ttlPollTries)
				if err != nil {
					return err
				}
				if gotAfter != 0 {
					return fmt.Errorf("without defect, row 301 did not expire after RESUME BACKGROUND (rows=%d)", gotAfter)
				}
				return nil
			},
		})
	})
}
