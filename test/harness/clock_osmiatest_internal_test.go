//go:build osmiatest

package harness

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// TestServerClockPatternsAllPass runs each of the four server clock fault
// patterns across 5 seeds (covering kills and both ahead and behind offsets on
// kill_wrong_clock) and verifies that every clockcheck rule passes with zero
// violations.
func TestServerClockPatternsAllPass(t *testing.T) {
	NeedProcesses(t)
	names := [clockPatternCount]string{
		clockPatternAheadAndBack:   "ahead_and_back",
		clockPatternBackAndForward: "back_and_forward",
		clockPatternSleep:          "sleep",
		clockPatternKillWrongClock: "kill_wrong_clock",
	}
	seeds := []Seed{17, 23, 29, 31, 37}
	for pattern := range clockPatternCount {
		t.Run(names[pattern], func(t *testing.T) {
			plans := make([][]serverLife, len(seeds))
			var sawAhead, sawBehind bool
			for i, seed := range seeds {
				lives := planServerClockPattern(seed, pattern)
				plans[i] = lives
				if pattern == clockPatternKillWrongClock {
					if off, ok := lives[1].bootClock.(clockAtOffset); ok {
						if off.offset > 0 {
							sawAhead = true
						} else if off.offset < 0 {
							sawBehind = true
						}
					}
				}
			}
			if pattern == clockPatternKillWrongClock && (!sawAhead || !sawBehind) {
				t.Fatalf("kill_wrong_clock seeds %v did not cover both ahead (%t) and behind (%t) offsets", seeds, sawAhead, sawBehind)
			}
			for i, seed := range seeds {
				lives := plans[i]
				t.Run(fmt.Sprintf("seed_%s", seed), func(t *testing.T) {
					t.Parallel()
					res := runServerFaultLives(t, serverRun{
						seed:       seed,
						lives:      lives,
						includeTTL: true,
					})
					wantServerRecovered(t, res)
				})
			}
		})
	}
}

// TestDeletionIgnoresDDefectPattern1 runs pattern 1 (ahead by days for some
// minutes, and back) with the deletion_ignores_d defect enabled and disabled.
// With deletion_ignores_d on, clockcheck must report an early deletion before
// the D-bounded deadline; with it off, the same run reports no violation.
func TestDeletionIgnoresDDefectPattern1(t *testing.T) {
	NeedProcesses(t)
	run := func(defects []string) *Result {
		t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
		future := t0.Add(24 * time.Hour).Format(time.RFC3339)
		script := func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
			rowSpec := workload.PlanTTLOp(workload.TTLOpRowDelete, "", 101, future, "")
			rowOp := workload.ExecuteTxOp("", p.Marked([]history.Step{{SQL: rowSpec.SQL, Params: rowSpec.Params}})...)
			rowOp.MinLatestCatalog = true
			return []workload.TxOp{rowOp}
		}
		drive := func(ctx context.Context, srv scriptServer) error {
			// Advance wall clock by 3 days while M stands, then advance both
			// W and M by 2 minutes so the TTL worker wakes while D is still at
			// most +50m (< 24h), then return W back by 3 days.
			if _, err := srv.setClock(t0.Add(72 * time.Hour)); err != nil {
				return fmt.Errorf("jump clock ahead: %w", err)
			}
			if _, err := srv.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: (2 * time.Minute).String()}); err != nil {
				return fmt.Errorf("advance clock 2m: %w", err)
			}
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
					return fmt.Errorf("with %s, row 101 survived (rows=%d)", testport.DeletionIgnoresD, got)
				}
			} else {
				<-clock.NewTimer(clock.Real{}, ttlWaitQuiet).C()
				got, err := waitTTLRowState(ctx, client, srv.rec, srv.worker, "", "", sql, 1, 1)
				if err != nil {
					return err
				}
				if got != 1 {
					return fmt.Errorf("without defect, row 101 expired early (rows=%d)", got)
				}
			}
			if _, err := srv.setClock(t0.Add(2 * time.Minute)); err != nil {
				return fmt.Errorf("jump clock back: %w", err)
			}
			return nil
		}
		lives := []serverLife{
			{load: true, bootClock: clockAt{at: t0}, control: true, clockPattern: true},
			{bootClock: clockAt{at: t0.Add(2 * time.Minute)}, control: true, clockPattern: true},
		}
		res, _, err := runServerFault(Context(t), t.TempDir(), serverRun{
			seed:       19,
			lives:      lives,
			defects:    defects,
			includeTTL: true,
			script:     script,
			drive:      drive,
		})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}

	resOff := run(nil)
	if len(resOff.Violations) != 0 {
		t.Fatalf("with deletion_ignores_d off, violations = %v, want none", resOff.Violations)
	}

	resOn := run([]string{testport.DeletionIgnoresD})
	if !slices.ContainsFunc(resOn.Violations, func(v history.Violation) bool {
		return v.Invariant == "JB-5" && strings.Contains(v.Message, "table TTL")
	}) {
		t.Fatalf("with deletion_ignores_d on, violations = %v, want JB-5 early table TTL deletion", resOn.Violations)
	}
}

// TestDeletionIgnoresDDefectPattern4 kills life 0 after persisting
// <data-dir>/uptime at t0 and restarts life 1 pinned at t0+5d. Because the
// uptime file survives SIGKILL, D remains anchored near t0 and deletion_ignores_d
// must be caught as JB-5.
func TestDeletionIgnoresDDefectPattern4(t *testing.T) {
	NeedProcesses(t)
	run := func(defects []string) *Result {
		t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
		future := t0.Add(24 * time.Hour).Format(time.RFC3339)
		script := func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
			rowSpec := workload.PlanTTLOp(workload.TTLOpRowDelete, "", 101, future, "")
			rowOp := workload.ExecuteTxOp("", p.Marked([]history.Step{{SQL: rowSpec.SQL, Params: rowSpec.Params}})...)
			rowOp.MinLatestCatalog = true
			return []workload.TxOp{rowOp}
		}
		drive := func(_ context.Context, srv scriptServer) error {
			return srv.kill()
		}
		restart := func(ctx context.Context, srv scriptServer, life int) error {
			if life != 1 {
				return nil
			}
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
					return fmt.Errorf("with %s, row 101 survived after killed restart at +5d (rows=%d)", testport.DeletionIgnoresD, got)
				}
				return nil
			}
			<-clock.NewTimer(clock.Real{}, ttlWaitQuiet).C()
			got, err := waitTTLRowState(ctx, client, srv.rec, srv.worker, "", "", sql, 1, 1)
			if err != nil {
				return err
			}
			if got != 1 {
				return fmt.Errorf("without defect, row 101 expired early after killed restart at +5d (rows=%d)", got)
			}
			return nil
		}
		lives := []serverLife{
			{load: true, bootClock: clockAt{at: t0}, control: true, clockPattern: true},
			{bootClock: clockAt{at: t0.Add(5 * 24 * time.Hour)}, control: true, clockPattern: true},
		}
		res, _, err := runServerFault(Context(t), t.TempDir(), serverRun{
			seed:       23,
			lives:      lives,
			defects:    defects,
			includeTTL: true,
			script:     script,
			drive:      drive,
			restart:    restart,
		})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}

	resOff := run(nil)
	if len(resOff.Violations) != 0 {
		t.Fatalf("pattern 4 with deletion_ignores_d off, violations = %v, want none", resOff.Violations)
	}

	resOn := run([]string{testport.DeletionIgnoresD})
	if !slices.ContainsFunc(resOn.Violations, func(v history.Violation) bool {
		return v.Invariant == "JB-5" && strings.Contains(v.Message, "table TTL")
	}) {
		t.Fatalf("pattern 4 with deletion_ignores_d on, violations = %v, want JB-5 early table TTL deletion", resOn.Violations)
	}
}
