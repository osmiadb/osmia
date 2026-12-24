package inflight

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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

	ctx, h, err := reg.RegisterWithID(t.Context(), id, Entry{
		Kind:      KindWatch,
		Principal: p,
		StartedAt: t0,
	})
	if err != nil {
		t.Fatalf("RegisterWithID: %v", err)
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
	if _, _, err := reg.RegisterWithID(t.Context(), id, Entry{Kind: KindQuery, Principal: p, StartedAt: t0}); err == nil {
		t.Fatal("Finish removed id from byID before Close")
	}
	if reg.Kill(id) {
		t.Fatal("Kill after Finish returned true, want false")
	}

	h.Close()
	// Calling Close twice is a safe no-op.
	h.Close()
	_, h2, err := reg.RegisterWithID(t.Context(), id, Entry{Kind: KindQuery, Principal: p, StartedAt: t0})
	if err != nil {
		t.Fatalf("RegisterWithID after Close failed: %v", err)
	}
	h2.Close()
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
	_, hA, err := reg.RegisterWithID(t.Context(), idA, Entry{Kind: KindBatchTx, StartedAt: t1, Tenant: tenant.Key{}})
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
		if reg.Kill(h.ID()) {
			t.Fatal("Kill after OutcomeCommitted returned true")
		}
	})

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
				killDone := make(chan bool, 1)
				kill2Done := make(chan bool, 1)
				go func() { killDone <- reg.Kill(h.ID()) }()
				synctest.Wait()
				go func() { kill2Done <- reg.Kill(h.ID()) }()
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
				if got1 != tc.wantKill {
					t.Fatalf("primary Kill = %t, want %t", got1, tc.wantKill)
				}
				if got2 {
					t.Fatal("secondary concurrent Kill returned true, want false")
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

			killDone := make(chan bool, 1)
			go func() { killDone <- reg.Kill(h.ID()) }()
			synctest.Wait()

			if _, err := h.EnterCommit(); !IsKilled(err) {
				t.Fatalf("EnterCommit after Kill = %v, want QUERY_KILLED", err)
			}
			h.Finish(FinishKilled)
			if !<-killDone {
				t.Fatal("Kill returned false after Finish(FinishKilled)")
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
				killDone := make(chan bool, 1)
				go func() { killDone <- reg.Kill(h.ID()) }()
				synctest.Wait()
				h.Finish(tc.finish)
				if got := <-killDone; got != tc.wantKill {
					t.Fatalf("Kill with %s = %t, want %t", tc.name, got, tc.wantKill)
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
			killDone := make(chan bool, 1)
			go func() { killDone <- reg.Kill(h.ID()) }()
			synctest.Wait()
			h.Close()
			if <-killDone {
				t.Fatal("Close during CommitKilling returned true to Kill")
			}
		})
	})

	t.Run("MapErr preserves QUERY_KILLED and ignores unrelated cancellation", func(t *testing.T) {
		parent, parentCancel := context.WithCancelCause(t.Context())
		reg := New()
		_, h, err := reg.Register(parent, Entry{Kind: KindQuery, StartedAt: time.Unix(1, 0)})
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		parentCancel(errors.New("client gone"))
		if got := h.MapErr(context.Canceled); !errors.Is(got, context.Canceled) {
			t.Fatalf("parent cancel MapErr = %v, want context.Canceled", got)
		}

		reg2 := New()
		_, h2, err := reg2.Register(t.Context(), Entry{Kind: KindQuery, StartedAt: time.Unix(1, 0)})
		if err != nil {
			t.Fatal(err)
		}
		defer h2.Close()
		h2.cancel(KillError())
		if got := h2.MapErr(context.Canceled); !IsKilled(got) {
			t.Fatalf("killed MapErr = %v, want QUERY_KILLED", got)
		}
		boom := errors.New("other")
		if got := h2.MapErr(boom); !errors.Is(got, boom) {
			t.Fatalf("unrelated error MapErr = %v, want boom", got)
		}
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
