package inflight

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type ctxValKey struct{}

func mustQueryID(t *testing.T, s string) ids.QueryID {
	t.Helper()
	id, err := ids.ParseQueryID(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustShape(t *testing.T, sql string) syntax.Shape {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("Parse(%q): %v", sql, perr)
	}
	return syntax.StatementShapeOf(parsed)
}

func TestRegisterWithIDAndCloseOwnership(t *testing.T) {
	reg := New()
	id := mustQueryID(t, "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091")
	t0 := time.Unix(100, 0).UTC()
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Scope: authz.UnboundScope(),
		Roles: []authz.RoleName{authz.RoleAdmin()},
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, _, err := reg.RegisterWithID(t.Context(), ids.QueryID{}, Entry{Kind: KindQuery, Principal: p, StartedAt: t0}); err == nil {
		t.Fatal("RegisterWithID accepted zero QueryID")
	}
	if _, _, err := reg.RegisterWithID(t.Context(), id, Entry{Kind: 0, Principal: p, StartedAt: t0}); err == nil {
		t.Fatal("RegisterWithID accepted invalid Kind 0")
	}

	tn, err := tenant.Parse(900, "acme", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	ctx, h, err := reg.RegisterWithID(t.Context(), id, Entry{
		Kind:      KindWatch,
		Principal: p,
		Tenant:    opt.Some(TenantInfo{Key: tn, Type: dberr.IdentOf(id)}),
		StartedAt: t0,
	})
	if err != nil {
		t.Fatalf("RegisterWithID: %v", err)
	}
	if reg.Len() != 1 {
		t.Fatalf("Len after RegisterWithID = %d, want 1", reg.Len())
	}
	if snaps := reg.List(); len(snaps) != 1 || snaps[0].Tenant != opt.Some(TenantInfo{Key: tn, Type: dberr.IdentOf(id)}) {
		t.Fatalf("snapshot Tenant = %+v, want %+v", snaps, opt.Some(TenantInfo{Key: tn, Type: dberr.IdentOf(id)}))
	}
	if got, ok := LookupHandle(ctx); !ok || got != h {
		t.Fatalf("LookupHandle = (%v, %t), want (%v, true)", got, ok, h)
	}
	if _, _, err := reg.RegisterWithID(t.Context(), id, Entry{Kind: KindQuery, Principal: p, StartedAt: t0}); err == nil {
		t.Fatal("RegisterWithID accepted duplicate active QueryID")
	}

	// Finish closes the handle state and hides it from List, while Close
	// exclusively removes the entry from byID.
	h.Finish(FinishOK)
	if snaps := reg.List(); len(snaps) != 0 {
		t.Fatalf("List after Finish = %+v, want empty", snaps)
	}
	if reg.Len() != 1 {
		t.Fatalf("Len after Finish = %d, want 1 before Close", reg.Len())
	}
	if _, _, err := reg.RegisterWithID(t.Context(), id, Entry{Kind: KindQuery, Principal: p, StartedAt: t0}); err == nil {
		t.Fatal("Finish removed id from byID before Close")
	}
	if won, err := reg.Kill(t.Context(), id, nil); err != nil || won {
		t.Fatalf("Kill after Finish = (%t, %v), want (false, nil)", won, err)
	}

	h.Close()
	if reg.Len() != 0 {
		t.Fatalf("Len after Close = %d, want 0", reg.Len())
	}
	// Calling Close twice is a safe no-op.
	h.Close()
	_, h2, err := reg.RegisterWithID(t.Context(), id, Entry{Kind: KindQuery, Principal: p, StartedAt: t0})
	if err != nil {
		t.Fatalf("RegisterWithID after Close failed: %v", err)
	}
	h2.Close()
	if reg.Len() != 0 {
		t.Fatalf("Len after second Close = %d, want 0", reg.Len())
	}
}

func TestListSortsByStartedAtThenIDAndIdleRetainsStatement(t *testing.T) {
	reg := New()
	idA := mustQueryID(t, "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8001")
	idB := mustQueryID(t, "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8002")
	idC := mustQueryID(t, "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8003")
	t1 := time.Unix(10, 1000).UTC()
	t2 := time.Unix(10, 2000).UTC()
	shape := mustShape(t, "SELECT 1")

	_, hC, err := reg.RegisterWithID(t.Context(), idC, Entry{Kind: KindQuery, StartedAt: t2})
	if err != nil {
		t.Fatal(err)
	}
	defer hC.Close()
	_, hB, err := reg.RegisterWithID(t.Context(), idB, Entry{Kind: KindInteractiveTx, StartedAt: t1})
	if err != nil {
		t.Fatal(err)
	}
	defer hB.Close()
	_, hA, err := reg.RegisterWithID(t.Context(), idA, Entry{Kind: KindBatchTx, StartedAt: t1})
	if err != nil {
		t.Fatal(err)
	}
	defer hA.Close()

	hB.SetStatement(shape.Statement, true)
	hB.SetState(ExecIdle)

	snaps := reg.List()
	gotIDs := []ids.QueryID{snaps[0].ID, snaps[1].ID, snaps[2].ID}
	wantIDs := []ids.QueryID{idA, idB, idC}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("List order = %v, want %v", gotIDs, wantIDs)
	}
	if snaps[1].State != ExecIdle {
		t.Fatalf("state = %v, want IDLE", snaps[1].State)
	}
	if s, ok := snaps[1].Statement.Get(); !ok || s.String() != "SELECT ?" || !snaps[1].StatementTruncated {
		t.Fatalf("IDLE statement = (%q, %t, truncated=%t), want (SELECT ?, true, true)", s.String(), ok, snaps[1].StatementTruncated)
	}
	if snaps[0].Statement.IsSome() || snaps[0].StatementTruncated {
		t.Fatalf("unset statement = (%v, %t), want (None, false)", snaps[0].Statement, snaps[0].StatementTruncated)
	}
}

func TestHandleSetWaitingReportsWaitingState(t *testing.T) {
	reg := New()
	_, h, err := reg.Register(t.Context(), Entry{Kind: KindQuery, StartedAt: time.Unix(1, 0)})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	if ExecWaiting.String() != "WAITING" {
		t.Fatalf("ExecWaiting.String() = %q, want WAITING", ExecWaiting.String())
	}
	waiting := false
	h.SetWaiting(func() bool { return waiting })

	snaps := reg.List()
	if len(snaps) != 1 || snaps[0].State != ExecRunning {
		t.Fatalf("state while not waiting = %+v, want RUNNING", snaps)
	}
	waiting = true
	snaps = reg.List()
	if len(snaps) != 1 || snaps[0].State != ExecWaiting {
		t.Fatalf("state while waiting = %+v, want WAITING", snaps)
	}
	h.SetState(ExecIdle)
	snaps = reg.List()
	if len(snaps) != 1 || snaps[0].State != ExecIdle {
		t.Fatalf("IDLE overridden by waiting predicate: %+v", snaps)
	}
}

func TestSetStateIgnoresExecWaiting(t *testing.T) {
	reg := New()
	_, h, err := reg.Register(t.Context(), Entry{Kind: KindInteractiveTx, StartedAt: time.Unix(1, 0)})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	h.SetState(ExecWaiting)
	if snaps := reg.List(); len(snaps) != 1 || snaps[0].State != ExecRunning {
		t.Fatalf("SetState(ExecWaiting) from RUNNING = %+v, want RUNNING", snaps)
	}
	h.SetState(ExecIdle)
	h.SetState(ExecWaiting)
	if snaps := reg.List(); len(snaps) != 1 || snaps[0].State != ExecIdle {
		t.Fatalf("SetState(ExecWaiting) from IDLE = %+v, want IDLE", snaps)
	}
	h.SetState(ExecState(0))
	if snaps := reg.List(); len(snaps) != 1 || snaps[0].State != ExecIdle {
		t.Fatalf("SetState(0) from IDLE = %+v, want IDLE", snaps)
	}
}

func TestCommitStateMachineRetryAndKillOutcomes(t *testing.T) {
	t.Run("retryable abort without kill returns to Running", func(t *testing.T) {
		reg := New()
		parent := context.WithValue(t.Context(), ctxValKey{}, "trace")
		_, h, err := reg.Register(parent, Entry{Kind: KindBatchTx, StartedAt: time.Unix(1, 0)})
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()

		sendCtx, err := h.EnterCommit()
		if err != nil {
			t.Fatalf("EnterCommit 1: %v", err)
		}
		if sendCtx.Value(ctxValKey{}) != "trace" {
			t.Fatalf("sendCtx lost context value")
		}
		if err := h.LeaveCommit(OutcomeRetryableAbort); err != nil {
			t.Fatalf("LeaveCommit(OutcomeRetryableAbort) without kill = %v, want nil", err)
		}
		if h.KillErr() != nil {
			t.Fatalf("KillErr after non-killed retryable abort = %v, want nil", h.KillErr())
		}
		if _, err := h.EnterCommit(); err != nil {
			t.Fatalf("EnterCommit 2 after retry = %v, want nil", err)
		}
		if err := h.LeaveCommit(OutcomeCommitted); err != nil {
			t.Fatalf("LeaveCommit(OutcomeCommitted) = %v, want nil", err)
		}
		if won, err := reg.Kill(t.Context(), h.ID(), nil); err != nil || won {
			t.Fatalf("Kill after OutcomeCommitted = (%t, %v), want (false, nil)", won, err)
		}
	})

	type killResult struct {
		won bool
		err error
	}
	for _, tc := range []struct {
		name      string
		outcome   Outcome
		wantKill  bool
		wantLeave reasons.Error
	}{
		{"committed wins over kill", OutcomeCommitted, false, reasons.Error{}},
		{"retryable abort lets kill win", OutcomeRetryableAbort, true, reasons.QueryKilled},
		{"unknown beats kill", OutcomeUnknown, false, reasons.Error{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reg := New()
				killCtx, h, err := reg.Register(t.Context(), Entry{Kind: KindBatchTx, StartedAt: time.Unix(1, 0)})
				if err != nil {
					t.Fatal(err)
				}
				defer h.Close()

				sendCtx, err := h.EnterCommit()
				if err != nil {
					t.Fatalf("EnterCommit: %v", err)
				}
				killDone := make(chan killResult, 1)
				kill2Done := make(chan killResult, 1)
				go func() {
					won, err := reg.Kill(t.Context(), h.ID(), nil)
					killDone <- killResult{won: won, err: err}
				}()
				synctest.Wait()
				go func() {
					won, err := reg.Kill(t.Context(), h.ID(), nil)
					kill2Done <- killResult{won: won, err: err}
				}()
				synctest.Wait()

				if sendCtx.Err() != nil {
					t.Fatalf("sendCtx was canceled by Kill: %v", sendCtx.Err())
				}
				if !IsKilled(context.Cause(killCtx)) {
					t.Fatalf("killCtx cause = %v, want QUERY_KILLED", context.Cause(killCtx))
				}
				if len(killDone) != 0 || len(kill2Done) != 0 {
					t.Fatal("Kill returned before LeaveCommit")
				}

				leaveErr := h.LeaveCommit(tc.outcome)
				if tc.wantLeave == (reasons.Error{}) {
					if leaveErr != nil {
						t.Fatalf("LeaveCommit = %v, want nil", leaveErr)
					}
				} else if e, ok := errors.AsType[*dberr.Error](leaveErr); !ok || e.Reason() != tc.wantLeave {
					t.Fatalf("LeaveCommit = %v, want %v", leaveErr, tc.wantLeave)
				}
				got1, got2 := <-killDone, <-kill2Done
				if got1.err != nil || got1.won != tc.wantKill {
					t.Fatalf("primary Kill = %+v, want {won:%t err:nil}", got1, tc.wantKill)
				}
				if got2.err != nil || got2.won {
					t.Fatalf("secondary concurrent Kill = %+v, want {won:false err:nil}", got2)
				}
			})
		})
	}

	t.Run("EnterCommit after Kill refuses submission", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			reg := New()
			_, h, err := reg.Register(t.Context(), Entry{Kind: KindBatchTx, StartedAt: time.Unix(1, 0)})
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()

			killDone := make(chan killResult, 1)
			go func() {
				won, err := reg.Kill(t.Context(), h.ID(), nil)
				killDone <- killResult{won: won, err: err}
			}()
			synctest.Wait()

			if _, err := h.EnterCommit(); !IsKilled(err) {
				t.Fatalf("EnterCommit after Kill = %v, want QUERY_KILLED", err)
			}
			h.Finish(FinishKilled)
			if got := <-killDone; got.err != nil || !got.won {
				t.Fatalf("Kill after Finish(FinishKilled) = %+v, want {won:true err:nil}", got)
			}
		})
	})

	t.Run("read-only query FinishOK beats Kill and FinishKilled lets Kill win", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			finish   FinishOutcome
			wantKill bool
		}{
			{"FinishOK", FinishOK, false},
			{"FinishKilled", FinishKilled, true},
			{"FinishFailed", FinishFailed, false},
		} {
			synctest.Test(t, func(t *testing.T) {
				reg := New()
				_, h, err := reg.Register(t.Context(), Entry{Kind: KindQuery, StartedAt: time.Unix(1, 0)})
				if err != nil {
					t.Fatal(err)
				}
				defer h.Close()
				killDone := make(chan killResult, 1)
				go func() {
					won, err := reg.Kill(t.Context(), h.ID(), nil)
					killDone <- killResult{won: won, err: err}
				}()
				synctest.Wait()
				h.Finish(tc.finish)
				if got := <-killDone; got.err != nil || got.won != tc.wantKill {
					t.Fatalf("Kill with %s = %+v, want {won:%t err:nil}", tc.name, got, tc.wantKill)
				}
			})
		}
	})

	t.Run("Close during Killing and CommitKilling unblocks Kill with false", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			reg := New()
			_, h, err := reg.Register(t.Context(), Entry{Kind: KindBatchTx, StartedAt: time.Unix(1, 0)})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := h.EnterCommit(); err != nil {
				t.Fatal(err)
			}
			killDone := make(chan killResult, 1)
			go func() {
				won, err := reg.Kill(t.Context(), h.ID(), nil)
				killDone <- killResult{won: won, err: err}
			}()
			synctest.Wait()
			h.Close()
			if got := <-killDone; got.err != nil || got.won {
				t.Fatalf("Close during CommitKilling = %+v, want {won:false err:nil}", got)
			}
		})
	})

	t.Run("Kill returns caller ctx.Err while delivered signal proceeds", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			outcome   Outcome
			wantLeave reasons.Error
		}{
			{"committed completes cleanly", OutcomeCommitted, reasons.Error{}},
			{"retryable abort still fails with QUERY_KILLED", OutcomeRetryableAbort, reasons.QueryKilled},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					reg := New()
					_, h, err := reg.Register(t.Context(), Entry{Kind: KindBatchTx, StartedAt: time.Unix(1, 0)})
					if err != nil {
						t.Fatal(err)
					}
					defer h.Close()
					if _, err := h.EnterCommit(); err != nil {
						t.Fatal(err)
					}
					callerCtx, cancelCaller := context.WithCancel(t.Context())
					killDone := make(chan killResult, 1)
					go func() {
						won, err := reg.Kill(callerCtx, h.ID(), nil)
						killDone <- killResult{won: won, err: err}
					}()
					synctest.Wait()
					if h.KillErr() == nil {
						t.Fatal("kill signal was not delivered before caller canceled")
					}
					cancelCaller()
					synctest.Wait()
					got := <-killDone
					if got.won || !errors.Is(got.err, context.Canceled) {
						t.Fatalf("Kill after caller cancel = %+v, want {won:false err:context.Canceled}", got)
					}
					leaveErr := h.LeaveCommit(tc.outcome)
					if tc.wantLeave == (reasons.Error{}) {
						if leaveErr != nil {
							t.Fatalf("LeaveCommit = %v, want nil", leaveErr)
						}
					} else if e, ok := errors.AsType[*dberr.Error](leaveErr); !ok || e.Reason() != tc.wantLeave {
						t.Fatalf("LeaveCommit = %v, want %v", leaveErr, tc.wantLeave)
					}
				})
			})
		}

		reg := New()
		_, h, err := reg.Register(t.Context(), Entry{Kind: KindQuery, StartedAt: time.Unix(1, 0)})
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		if won, err := reg.Kill(canceledCtx, h.ID(), nil); won || !errors.Is(err, context.Canceled) {
			t.Fatalf("Kill with already-canceled ctx = (%t, %v), want (false, context.Canceled)", won, err)
		}
		if h.KillErr() != nil {
			t.Fatalf("already-canceled Kill marked handle killed: %v", h.KillErr())
		}
	})

	t.Run("MapErr follows handle state machine instead of context cause", func(t *testing.T) {
		parent, parentCancel := context.WithCancelCause(t.Context())
		reg := New()
		_, h, err := reg.Register(parent, Entry{Kind: KindQuery, StartedAt: time.Unix(1, 0)})
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		parentCancel(dberr.New(reasons.Unauthenticated, "evicted"))
		if got := h.MapErr(context.Canceled); !errors.Is(got, context.Canceled) || IsKilled(got) {
			t.Fatalf("parent cancel MapErr = %v, want context.Canceled", got)
		}

		// Raw cancel with KillError without state transition must not rewrite.
		regRaw := New()
		_, hRaw, err := regRaw.Register(t.Context(), Entry{Kind: KindQuery, StartedAt: time.Unix(1, 0)})
		if err != nil {
			t.Fatal(err)
		}
		defer hRaw.Close()
		hRaw.cancel(KillError())
		if got := hRaw.MapErr(context.Canceled); !errors.Is(got, context.Canceled) || IsKilled(got) {
			t.Fatalf("raw cancel without stateKilling MapErr = %v, want context.Canceled", got)
		}

		// stateKilling and stateClosed&&killWon map context.Canceled to QUERY_KILLED.
		synctest.Test(t, func(t *testing.T) {
			reg2 := New()
			_, h2, err := reg2.Register(t.Context(), Entry{Kind: KindQuery, StartedAt: time.Unix(1, 0)})
			if err != nil {
				t.Fatal(err)
			}
			defer h2.Close()
			killDone := make(chan killResult, 1)
			go func() {
				won, err := reg2.Kill(t.Context(), h2.ID(), nil)
				killDone <- killResult{won: won, err: err}
			}()
			synctest.Wait()
			if got := h2.MapErr(context.Canceled); !IsKilled(got) {
				t.Fatalf("stateKilling MapErr = %v, want QUERY_KILLED", got)
			}
			boom := errors.New("other")
			if got := h2.MapErr(boom); !errors.Is(got, boom) {
				t.Fatalf("unrelated error MapErr = %v, want boom", got)
			}
			h2.Finish(FinishKilled)
			<-killDone
			if got := h2.MapErr(context.Canceled); !IsKilled(got) {
				t.Fatalf("stateClosed+killWon MapErr = %v, want QUERY_KILLED", got)
			}
		})

		// stateCommitKilling and stateClosed&&!killWon (Committed/Unknown)
		// must NEVER rewrite context.Canceled even though killCtx has KillError.
		for _, tc := range []struct {
			name    string
			outcome Outcome
		}{
			{"OutcomeCommitted", OutcomeCommitted},
			{"OutcomeUnknown", OutcomeUnknown},
		} {
			synctest.Test(t, func(t *testing.T) {
				reg3 := New()
				_, h3, err := reg3.Register(t.Context(), Entry{Kind: KindBatchTx, StartedAt: time.Unix(1, 0)})
				if err != nil {
					t.Fatal(err)
				}
				defer h3.Close()
				if _, err := h3.EnterCommit(); err != nil {
					t.Fatal(err)
				}
				killDone := make(chan killResult, 1)
				go func() {
					won, err := reg3.Kill(t.Context(), h3.ID(), nil)
					killDone <- killResult{won: won, err: err}
				}()
				synctest.Wait()
				if got := h3.MapErr(context.Canceled); !errors.Is(got, context.Canceled) || IsKilled(got) {
					t.Fatalf("stateCommitKilling MapErr = %v, want context.Canceled", got)
				}
				if err := h3.LeaveCommit(tc.outcome); err != nil {
					t.Fatalf("LeaveCommit(%s): %v", tc.name, err)
				}
				if got := <-killDone; got.err != nil || got.won {
					t.Fatalf("Kill(%s) = %+v, want {won:false err:nil}", tc.name, got)
				}
				if got := h3.MapErr(context.Canceled); !errors.Is(got, context.Canceled) || IsKilled(got) {
					t.Fatalf("%s MapErr = %v, want context.Canceled", tc.name, got)
				}
			})
		}

		// OutcomeRetryableAbort during stateCommitKilling sets killWon=true -> QUERY_KILLED.
		synctest.Test(t, func(t *testing.T) {
			reg4 := New()
			_, h4, err := reg4.Register(t.Context(), Entry{Kind: KindBatchTx, StartedAt: time.Unix(1, 0)})
			if err != nil {
				t.Fatal(err)
			}
			defer h4.Close()
			if _, err := h4.EnterCommit(); err != nil {
				t.Fatal(err)
			}
			killDone := make(chan killResult, 1)
			go func() {
				won, err := reg4.Kill(t.Context(), h4.ID(), nil)
				killDone <- killResult{won: won, err: err}
			}()
			synctest.Wait()
			if err := h4.LeaveCommit(OutcomeRetryableAbort); !IsKilled(err) {
				t.Fatalf("LeaveCommit(OutcomeRetryableAbort) = %v, want QUERY_KILLED", err)
			}
			<-killDone
			if got := h4.MapErr(context.Canceled); !IsKilled(got) {
				t.Fatalf("OutcomeRetryableAbort MapErr = %v, want QUERY_KILLED", got)
			}
		})
	})

	t.Run("invalid transitions return INTERNAL", func(t *testing.T) {
		reg := New()
		_, h, err := reg.Register(t.Context(), Entry{Kind: KindBatchTx, StartedAt: time.Unix(1, 0)})
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		if err := h.LeaveCommit(OutcomeCommitted); err == nil {
			t.Fatal("LeaveCommit while Running succeeded")
		}
		if _, err := h.EnterCommit(); err != nil {
			t.Fatal(err)
		}
		if _, err := h.EnterCommit(); err == nil {
			t.Fatal("nested EnterCommit succeeded")
		}
		if err := h.LeaveCommit(0); err == nil {
			t.Fatal("LeaveCommit with invalid outcome 0 succeeded")
		}
		if _, err := h.EnterCommit(); err == nil {
			t.Fatal("EnterCommit after closed succeeded")
		}
	})

	t.Run("parent cancel still cancels EnterCommit send context", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			parent, parentCancel := context.WithCancelCause(t.Context())
			defer parentCancel(nil)
			reg := New()
			_, h, err := reg.Register(parent, Entry{Kind: KindBatchTx, StartedAt: time.Unix(1, 0)})
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()

			sendCtx, err := h.EnterCommit()
			if err != nil {
				t.Fatalf("EnterCommit: %v", err)
			}
			cause := errors.New("client disconnected")
			parentCancel(cause)
			synctest.Wait()
			if !errors.Is(context.Cause(sendCtx), cause) {
				t.Fatalf("sendCtx cause = %v, want %v", context.Cause(sendCtx), cause)
			}
			if err := h.LeaveCommit(OutcomeUnknown); err != nil {
				t.Fatalf("LeaveCommit: %v", err)
			}
		})
	})

	t.Run("already canceled parent yields canceled EnterCommit send context", func(t *testing.T) {
		parent, parentCancel := context.WithCancelCause(t.Context())
		cause := errors.New("already gone")
		parentCancel(cause)
		reg := New()
		_, h, err := reg.Register(parent, Entry{Kind: KindBatchTx, StartedAt: time.Unix(1, 0)})
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		sendCtx, err := h.EnterCommit()
		if err != nil {
			t.Fatalf("EnterCommit: %v", err)
		}
		if !errors.Is(context.Cause(sendCtx), cause) {
			t.Fatalf("sendCtx cause = %v, want %v", context.Cause(sendCtx), cause)
		}
		if err := h.LeaveCommit(OutcomeUnknown); err != nil {
			t.Fatalf("LeaveCommit: %v", err)
		}
	})
}

func TestKillOnWinAndWaitChPreference(t *testing.T) {
	type killResult struct {
		won bool
		err error
	}

	t.Run("immediate kill invokes primary onWin once before returning and ignores secondary", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			reg := New()
			_, h, err := reg.Register(t.Context(), Entry{Kind: KindQuery, StartedAt: time.Unix(1, 0)})
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()

			var primaryWins, secondaryWins atomic.Int32
			killDone := make(chan killResult, 1)
			kill2Done := make(chan killResult, 1)
			go func() {
				won, err := reg.Kill(t.Context(), h.ID(), func() {
					if h.KillErr() == nil || !IsKilled(h.MapErr(context.Canceled)) || len(reg.List()) != 0 {
						panic("onWin saw unsettled handle state")
					}
					primaryWins.Add(1)
				})
				killDone <- killResult{won: won, err: err}
			}()
			synctest.Wait()
			go func() {
				won, err := reg.Kill(t.Context(), h.ID(), func() { secondaryWins.Add(1) })
				kill2Done <- killResult{won: won, err: err}
			}()
			synctest.Wait()

			h.Finish(FinishKilled)
			got1, got2 := <-killDone, <-kill2Done
			if got1.err != nil || !got1.won {
				t.Fatalf("primary Kill = %+v, want {won:true err:nil}", got1)
			}
			if got2.err != nil || got2.won {
				t.Fatalf("secondary Kill = %+v, want {won:false err:nil}", got2)
			}
			if primaryWins.Load() != 1 || secondaryWins.Load() != 0 {
				t.Fatalf("onWin counts = (%d, %d), want (1, 0)", primaryWins.Load(), secondaryWins.Load())
			}
		})
	})

	t.Run("immediate kill does not return while onWin is running", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			reg := New()
			_, h, err := reg.Register(t.Context(), Entry{Kind: KindQuery, StartedAt: time.Unix(1, 0)})
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()

			release := make(chan struct{})
			killDone := make(chan killResult, 1)
			go func() {
				won, err := reg.Kill(t.Context(), h.ID(), func() { <-release })
				killDone <- killResult{won: won, err: err}
			}()
			synctest.Wait()
			go h.Finish(FinishKilled)
			synctest.Wait()

			returnedEarly := len(killDone) != 0
			close(release)
			got := <-killDone
			if returnedEarly {
				t.Fatal("Kill returned while onWin was still running")
			}
			if got.err != nil || !got.won {
				t.Fatalf("Kill = %+v, want {won:true err:nil}", got)
			}
		})
	})

	t.Run("commit kill does not return while onWin is running", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			reg := New()
			_, h, err := reg.Register(t.Context(), Entry{Kind: KindBatchTx, StartedAt: time.Unix(1, 0)})
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			if _, err := h.EnterCommit(); err != nil {
				t.Fatal(err)
			}

			release := make(chan struct{})
			killDone := make(chan killResult, 1)
			go func() {
				won, err := reg.Kill(t.Context(), h.ID(), func() { <-release })
				killDone <- killResult{won: won, err: err}
			}()
			synctest.Wait()
			leaveDone := make(chan error, 1)
			go func() { leaveDone <- h.LeaveCommit(OutcomeRetryableAbort) }()
			synctest.Wait()

			returnedEarly := len(killDone) != 0
			close(release)
			got := <-killDone
			if leaveErr := <-leaveDone; !IsKilled(leaveErr) {
				t.Fatalf("LeaveCommit = %v, want QUERY_KILLED", leaveErr)
			}
			if returnedEarly {
				t.Fatal("Kill returned while onWin was still running")
			}
			if got.err != nil || !got.won {
				t.Fatalf("Kill = %+v, want {won:true err:nil}", got)
			}
		})
	})

	t.Run("non-killed finishes discard onWin", func(t *testing.T) {
		for _, finish := range []FinishOutcome{FinishOK, FinishFailed} {
			synctest.Test(t, func(t *testing.T) {
				reg := New()
				_, h, err := reg.Register(t.Context(), Entry{Kind: KindQuery, StartedAt: time.Unix(1, 0)})
				if err != nil {
					t.Fatal(err)
				}
				defer h.Close()

				var wins atomic.Int32
				killDone := make(chan killResult, 1)
				go func() {
					won, err := reg.Kill(t.Context(), h.ID(), func() { wins.Add(1) })
					killDone <- killResult{won: won, err: err}
				}()
				synctest.Wait()
				h.Finish(finish)
				got := <-killDone
				if got.err != nil || got.won || wins.Load() != 0 {
					t.Fatalf("finish %d: Kill=%+v wins=%d, want (false, nil, 0)", finish, got, wins.Load())
				}
			})
		}
	})

	for _, tc := range []struct {
		name     string
		outcome  Outcome
		wantWins int32
	}{
		{"committing aborted after caller cancel fires onWin once", OutcomeRetryableAbort, 1},
		{"committing committed after caller cancel discards onWin", OutcomeCommitted, 0},
		{"committing unknown after caller cancel discards onWin", OutcomeUnknown, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reg := New()
				_, h, err := reg.Register(t.Context(), Entry{Kind: KindBatchTx, StartedAt: time.Unix(1, 0)})
				if err != nil {
					t.Fatal(err)
				}
				defer h.Close()
				if _, err := h.EnterCommit(); err != nil {
					t.Fatal(err)
				}

				var primaryWins, secondaryWins atomic.Int32
				callerCtx, cancelCaller := context.WithCancel(t.Context())
				killDone := make(chan killResult, 1)
				kill2Done := make(chan killResult, 1)
				go func() {
					won, err := reg.Kill(callerCtx, h.ID(), func() {
						if h.KillErr() == nil || !IsKilled(h.MapErr(context.Canceled)) || len(reg.List()) != 0 {
							panic("onWin saw unsettled handle state")
						}
						primaryWins.Add(1)
					})
					killDone <- killResult{won: won, err: err}
				}()
				synctest.Wait()
				go func() {
					won, err := reg.Kill(t.Context(), h.ID(), func() { secondaryWins.Add(1) })
					kill2Done <- killResult{won: won, err: err}
				}()
				synctest.Wait()

				cancelCaller()
				synctest.Wait()
				got1 := <-killDone
				if got1.won || !errors.Is(got1.err, context.Canceled) {
					t.Fatalf("canceled Kill = %+v, want {won:false err:context.Canceled}", got1)
				}
				if primaryWins.Load() != 0 {
					t.Fatalf("onWin fired before LeaveCommit")
				}

				leaveErr := h.LeaveCommit(tc.outcome)
				if tc.wantWins == 1 && !IsKilled(leaveErr) {
					t.Fatalf("LeaveCommit = %v, want QUERY_KILLED", leaveErr)
				}
				if tc.wantWins == 0 && leaveErr != nil {
					t.Fatalf("LeaveCommit = %v, want nil", leaveErr)
				}
				got2 := <-kill2Done
				if got2.err != nil || got2.won {
					t.Fatalf("secondary Kill = %+v, want {won:false err:nil}", got2)
				}
				if primaryWins.Load() != tc.wantWins || secondaryWins.Load() != 0 {
					t.Fatalf("onWin counts = (%d, %d), want (%d, 0)", primaryWins.Load(), secondaryWins.Load(), tc.wantWins)
				}
			})
		})
	}

	t.Run("waitCh wins deterministically when waitCh and ctx.Done are both ready", func(t *testing.T) {
		for range 100 {
			reg := New()
			_, h, err := reg.Register(t.Context(), Entry{Kind: KindQuery, StartedAt: time.Unix(1, 0)})
			if err != nil {
				t.Fatal(err)
			}
			callerCtx, cancelCaller := context.WithCancel(t.Context())
			origCancel := h.cancel
			h.cancel = func(cause error) {
				origCancel(cause)
				h.Finish(FinishKilled)
				cancelCaller()
			}
			var wins int
			won, err := reg.Kill(callerCtx, h.ID(), func() { wins++ })
			h.Close()
			if err != nil || !won || wins != 1 {
				t.Fatalf("Kill with both waitCh and ctx.Done ready = (%t, %v, wins=%d), want (true, nil, 1)", won, err, wins)
			}
		}
	})
}
