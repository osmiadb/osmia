package queryprocessor

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type failingGetSnapshot struct {
	txn.Snapshot
	err error
}

func (f failingGetSnapshot) Get([]byte) ([]byte, bool, error) {
	return nil, false, f.err
}

func (f failingGetSnapshot) Close() error { return nil }

func assertOutcomeKind(t *testing.T, name string, got commitrequest.CommitOutcome, wantKind string, wantLSN opt.Val[logentry.LSN]) {
	t.Helper()
	type res struct {
		kind string
		lsn  opt.Val[logentry.LSN]
	}
	actual := commitrequest.MatchOutcome(got, commitrequest.OutcomeCases[res]{
		Committed: func() res { return res{kind: "committed", lsn: opt.None[logentry.LSN]()} },
		Unknown:   func(lsn opt.Val[logentry.LSN]) res { return res{kind: "unknown", lsn: lsn} },
		Aborted:   func() res { return res{kind: "aborted", lsn: opt.None[logentry.LSN]()} },
	})
	if actual.kind != wantKind || actual.lsn != wantLSN {
		t.Fatalf("%s: outcome = (%s, %v), want (%s, %v)", name, actual.kind, actual.lsn, wantKind, wantLSN)
	}
}

func newWriteTx(t *testing.T, p *Processor, key []byte) *txn.Tx {
	t.Helper()
	s, err := p.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	tx := p.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	if err := tx.Put(key, []byte("val")); err != nil {
		t.Fatal(err)
	}
	return tx
}

func TestCommitWithOutcomeExitTable(t *testing.T) {
	makeKey := func(suffix byte) []byte {
		var raw [16]byte
		raw[0] = 0x01
		raw[1] = 0x95
		raw[15] = suffix
		jid, err := ids.JobIDFromBytes(raw[:])
		if err != nil {
			t.Fatal(err)
		}
		return keyspace.JobKey(jid)
	}

	t.Run("dead_tx_aborted", func(t *testing.T) {
		p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		s, err := p.confirmedSnapshot(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		tx := p.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
		if err := tx.Put(makeKey(1), []byte("val")); err != nil {
			t.Fatal(err)
		}
		_, out, err := p.commitWithOutcome(t.Context(), tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled for dead tx", err)
		}
		assertOutcomeKind(t, "dead_tx", out, "aborted", opt.None[logentry.LSN]())
	})

	t.Run("wrote_nothing_aborted", func(t *testing.T) {
		p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		s, err := p.confirmedSnapshot(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := p.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		_, out, err := p.commitWithOutcome(t.Context(), tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertOutcomeKind(t, "wrote_nothing", out, "aborted", opt.None[logentry.LSN]())
	})

	t.Run("tx_request_error_aborted", func(t *testing.T) {
		p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		s, err := p.confirmedSnapshot(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		wantErr := errors.New("precondition get failed")
		tx := txn.New(failingGetSnapshot{Snapshot: s, err: wantErr}, p.txLeader(nil), newRequest(t.Context(), tenant.Key{}))
		if err := tx.Put(makeKey(2), []byte("val")); err != nil {
			t.Fatal(err)
		}
		tx.Require(txn.ObjectExists(999, 999, catalog.KindTable, dberr.IdentOf(catalog.KindTable)))
		_, out, err := p.commitWithOutcome(t.Context(), tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
		if !errors.Is(err, wantErr) {
			t.Fatalf("err = %v, want %v", err, wantErr)
		}
		assertOutcomeKind(t, "tx_request_error", out, "aborted", opt.None[logentry.LSN]())
	})

	t.Run("shared_delta_error_aborted", func(t *testing.T) {
		p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		s, err := p.confirmedSnapshot(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		wantErr := errors.New("shared delta descriptor read failed")
		tx := txn.New(failingGetSnapshot{Snapshot: s, err: wantErr}, p.txLeader(nil), newRequest(t.Context(), tenant.Key{}))
		rowKey, err := tablekey.TableRowKey(42, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(rowKey, []byte("val")); err != nil {
			t.Fatal(err)
		}
		_, out, err := p.commitWithOutcome(t.Context(), tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
		if !errors.Is(err, wantErr) {
			t.Fatalf("err = %v, want %v", err, wantErr)
		}
		assertOutcomeKind(t, "shared_delta_error", out, "aborted", opt.None[logentry.LSN]())
	})

	t.Run("pause_event_decode_error_aborted", func(t *testing.T) {
		p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		var raw [16]byte
		raw[0] = 0x01
		raw[1] = 0x95
		raw[15] = 0x03
		jid, err := ids.JobIDFromBytes(raw[:])
		if err != nil {
			t.Fatal(err)
		}
		ak, err := keyspace.ActiveDmlJobKey(keyspace.NoTenant(), jid)
		if err != nil {
			t.Fatal(err)
		}
		s, err := p.confirmedSnapshot(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := p.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		if _, err := tx.BeginStatement(0); err != nil {
			t.Fatal(err)
		}
		tx.RequireFence(fencetoken.DigestFromSum([32]byte{1}), func() (keyspace.FenceCaller, error) { return keyspace.FenceCaller{}, nil })
		if err := tx.FenceTenant(commitrequest.FenceReplace, [16]byte{1}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ak, []byte("val")); err != nil {
			t.Fatal(err)
		}
		_, out, err := p.commitWithOutcome(t.Context(), tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
		if err == nil {
			t.Fatal("expected error for corrupt active_dml_job value")
		}
		assertOutcomeKind(t, "pause_event_error", out, "aborted", opt.None[logentry.LSN]())
	})

	t.Run("verify_commit_auth_error_aborted", func(t *testing.T) {
		p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		tx := newWriteTx(t, p, makeKey(4))
		ca := &commitAuth{
			principal:  authz.Principal{},
			isCatalog:  true,
			privileges: nil,
		}
		_, out, err := p.commitWithOutcome(t.Context(), tx, p.adj.Commit, commitrequest.DiskFullRejectClient, ca, commitEffects{})
		if err == nil {
			t.Fatal("expected verifyCommitAuth error")
		}
		assertOutcomeKind(t, "verify_commit_auth_error", out, "aborted", opt.None[logentry.LSN]())
	})

	t.Run("enter_commit_error_aborted", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
			tx := newWriteTx(t, p, makeKey(5))
			kctx, h, err := p.inFlight.Register(t.Context(), inflight.Entry{
				Kind:      inflight.KindQuery,
				Principal: internalcap.LoopbackPrincipal(),
				StartedAt: p.now(),
			})
			if err != nil {
				t.Fatal(err)
			}
			killW := testworkers.Start(1, func(int) error {
				_, kerr := p.inFlight.Kill(t.Context(), h.ID(), nil)
				return kerr
			})
			for h.KillErr() == nil {
				synctest.Wait()
			}
			_, out, err := p.commitWithOutcome(kctx, tx, p.adj.Commit, commitrequest.DiskFullRejectClient, nil, commitEffects{})
			h.Close()
			if kerr := killW.Wait(); kerr != nil {
				t.Fatal(kerr)
			}
			if err == nil {
				t.Fatal("expected EnterCommit error after kill")
			}
			assertOutcomeKind(t, "enter_commit_error", out, "aborted", opt.None[logentry.LSN]())
		})
	})

	t.Run("client_write_hook_error_aborted", func(t *testing.T) {
		p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		wantErr := dberr.New(reasons.DiskFull, "write blocked")
		p.onClientWrite = func() error { return wantErr }
		defer func() { p.onClientWrite = nil }()
		tx := newWriteTx(t, p, makeKey(6))
		ca := &commitAuth{principal: internalcap.LoopbackPrincipal()}
		_, out, err := p.commitWithOutcome(t.Context(), tx, p.adj.Commit, commitrequest.DiskFullRejectClient, ca, commitEffects{})
		if !errors.Is(err, wantErr) {
			t.Fatalf("err = %v, want %v", err, wantErr)
		}
		assertOutcomeKind(t, "client_write_hook", out, "aborted", opt.None[logentry.LSN]())
	})

	t.Run("send_returns_context_canceled_aborted", func(t *testing.T) {
		p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		tx := newWriteTx(t, p, makeKey(7))
		_, out, err := p.commitWithOutcome(t.Context(), tx, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{}, context.Canceled
		}, commitrequest.DiskFullRejectClient, nil, commitEffects{})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		assertOutcomeKind(t, "send_ctx_canceled", out, "aborted", opt.None[logentry.LSN]())
	})

	t.Run("send_err_leave_commit_killed_aborted", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
			tx := newWriteTx(t, p, makeKey(18))
			kctx, h, err := p.inFlight.Register(t.Context(), inflight.Entry{
				Kind:      inflight.KindQuery,
				Principal: internalcap.LoopbackPrincipal(),
				StartedAt: p.now(),
			})
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			entered := make(chan struct{})
			release := make(chan struct{})
			var (
				out  commitrequest.CommitOutcome
				cerr error
			)
			w := testworkers.Start(2, func(i int) error {
				if i == 0 {
					_, out, cerr = p.commitWithOutcome(kctx, tx, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
						close(entered)
						<-release
						return commitrequest.Answer{}, errors.New("send failed")
					}, commitrequest.DiskFullRejectClient, nil, commitEffects{})
					return nil
				}
				<-entered
				killW := testworkers.Start(1, func(int) error {
					_, kerr := p.inFlight.Kill(t.Context(), h.ID(), nil)
					return kerr
				})
				for h.KillErr() == nil {
					synctest.Wait()
				}
				close(release)
				return killW.Wait()
			})
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			wantReason(t, "send_err_leave_commit_killed", cerr, reasons.QueryKilled)
			assertOutcomeKind(t, "send_err_leave_commit_killed", out, "aborted", opt.None[logentry.LSN]())
		})
	})

	t.Run("build_again_leave_commit_killed_aborted", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
			tx := newWriteTx(t, p, makeKey(19))
			kctx, h, err := p.inFlight.Register(t.Context(), inflight.Entry{
				Kind:      inflight.KindQuery,
				Principal: internalcap.LoopbackPrincipal(),
				StartedAt: p.now(),
			})
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			entered := make(chan struct{})
			release := make(chan struct{})
			var (
				out  commitrequest.CommitOutcome
				cerr error
			)
			w := testworkers.Start(2, func(i int) error {
				if i == 0 {
					_, out, cerr = p.commitWithOutcome(kctx, tx, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
						close(entered)
						<-release
						return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: 0}, nil
					}, commitrequest.DiskFullRejectClient, nil, commitEffects{})
					return nil
				}
				<-entered
				killW := testworkers.Start(1, func(int) error {
					_, kerr := p.inFlight.Kill(t.Context(), h.ID(), nil)
					return kerr
				})
				for h.KillErr() == nil {
					synctest.Wait()
				}
				close(release)
				return killW.Wait()
			})
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			wantReason(t, "build_again_leave_commit_killed", cerr, reasons.QueryKilled)
			assertOutcomeKind(t, "build_again_leave_commit_killed", out, "aborted", opt.None[logentry.LSN]())
		})
	})

	t.Run("answer_aborted_and_kill_leave_commit_aborted", func(t *testing.T) {
		p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		tx := newWriteTx(t, p, makeKey(8))
		_, out, err := p.commitWithOutcome(t.Context(), tx, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{Kind: commitrequest.Aborted, LSN: 10, Reason: commitrequest.Conflict}, nil
		}, commitrequest.DiskFullRejectClient, nil, commitEffects{})
		if _, ok := errors.AsType[conflictError](err); !ok {
			t.Fatalf("err = %v, want conflictError", err)
		}
		assertOutcomeKind(t, "answer_aborted", out, "aborted", opt.None[logentry.LSN]())

		synctest.Test(t, func(t *testing.T) {
			tx2 := newWriteTx(t, p, makeKey(9))
			kctx, h, err := p.inFlight.Register(t.Context(), inflight.Entry{
				Kind:      inflight.KindQuery,
				Principal: internalcap.LoopbackPrincipal(),
				StartedAt: p.now(),
			})
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			entered := make(chan struct{})
			release := make(chan struct{})
			var (
				out  commitrequest.CommitOutcome
				cerr error
			)
			w := testworkers.Start(2, func(i int) error {
				if i == 0 {
					_, out, cerr = p.commitWithOutcome(kctx, tx2, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
						close(entered)
						<-release
						return commitrequest.Answer{Kind: commitrequest.Aborted, LSN: 10, Reason: commitrequest.Conflict}, nil
					}, commitrequest.DiskFullRejectClient, nil, commitEffects{})
					return nil
				}
				<-entered
				killW := testworkers.Start(1, func(int) error {
					_, kerr := p.inFlight.Kill(t.Context(), h.ID(), nil)
					return kerr
				})
				for h.KillErr() == nil {
					synctest.Wait()
				}
				close(release)
				return killW.Wait()
			})
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			if cerr == nil {
				t.Fatal("expected QUERY_KILLED on LeaveCommit after Aborted")
			}
			assertOutcomeKind(t, "aborted_leave_commit_killed", out, "aborted", opt.None[logentry.LSN]())
		})
	})

	t.Run("build_again_rebuild_fails_aborted", func(t *testing.T) {
		p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		tx := newWriteTx(t, p, makeKey(10))
		ctx, cancel := context.WithCancel(t.Context())
		_, out, err := p.commitWithOutcome(ctx, tx, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			cancel()
			return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: 1}, nil
		}, commitrequest.DiskFullRejectClient, nil, commitEffects{})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		assertOutcomeKind(t, "build_again_rebuild_fails", out, "aborted", opt.None[logentry.LSN]())
	})

	t.Run("build_again_then_presend_abort_aborted", func(t *testing.T) {
		p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		tx := newWriteTx(t, p, makeKey(11))
		hookErr := dberr.New(reasons.DiskFull, "post-rebuild hook failed")
		calls := 0
		p.onClientWrite = func() error {
			if calls > 0 {
				return hookErr
			}
			return nil
		}
		defer func() { p.onClientWrite = nil }()
		ca := &commitAuth{principal: internalcap.LoopbackPrincipal()}
		_, out, err := p.commitWithOutcome(t.Context(), tx, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			calls++
			return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: 0}, nil
		}, commitrequest.DiskFullRejectClient, ca, commitEffects{})
		if !errors.Is(err, hookErr) {
			t.Fatalf("err = %v, want %v", err, hookErr)
		}
		assertOutcomeKind(t, "build_again_presend_abort", out, "aborted", opt.None[logentry.LSN]())
	})

	t.Run("build_again_then_unknown", func(t *testing.T) {
		p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		tx := newWriteTx(t, p, makeKey(12))
		calls := 0
		tk := logentry.NewTicket(1, 55)
		_, out, err := p.commitWithOutcome(t.Context(), tx, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			calls++
			if calls == 1 {
				return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: 0}, nil
			}
			return commitrequest.Answer{Kind: commitrequest.Unknown, LSN: 55, Ticket: tk, Err: context.Canceled}, nil
		}, commitrequest.DiskFullRejectClient, nil, commitEffects{})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		assertOutcomeKind(t, "build_again_then_unknown", out, "unknown", opt.Some(logentry.LSN(55)))
	})

	t.Run("precondition_failure_committed_readonly_is_aborted", func(t *testing.T) {
		p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		tx := newWriteTx(t, p, makeKey(13))
		tx.Require(txn.ObjectExists(999, 999, catalog.KindTable, dberr.IdentOf(catalog.KindTable)))
		_, out, err := p.commitWithOutcome(t.Context(), tx, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{Kind: commitrequest.Committed, LSN: 1}, nil
		}, commitrequest.DiskFullRejectClient, nil, commitEffects{})
		wantReason(t, "precondition failure", err, reasons.ObjectNotFound)
		assertOutcomeKind(t, "precondition_failure_committed", out, "aborted", opt.None[logentry.LSN]())
	})

	t.Run("answer_unknown_with_context_canceled", func(t *testing.T) {
		p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		tx := newWriteTx(t, p, makeKey(14))
		tk := logentry.NewTicket(2, 77)
		_, out, err := p.commitWithOutcome(t.Context(), tx, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{Kind: commitrequest.Unknown, LSN: 77, Ticket: tk, Err: context.Canceled}, nil
		}, commitrequest.DiskFullRejectClient, nil, commitEffects{})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		assertOutcomeKind(t, "answer_unknown_ctx_canceled", out, "unknown", opt.Some(logentry.LSN(77)))
	})

	t.Run("committed_apply_wait_canceled_stays_committed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
			tx := newWriteTx(t, p, makeKey(15))
			ctx, cancel := context.WithCancel(t.Context())
			origStorage := p.storage
			waitGate := &neverReadyWaitStorage{Storage: origStorage}
			p.storage = waitGate
			defer func() { p.storage = origStorage }()

			_, out, err := p.commitWithOutcome(ctx, tx, func(sctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
				ans, serr := p.adj.Commit(sctx, req)
				if serr == nil && ans.Kind == commitrequest.Committed {
					waitGate.armed.Store(true)
					cancel()
				}
				return ans, serr
			}, commitrequest.DiskFullRejectClient, nil, commitEffects{})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err = %v, want context.Canceled", err)
			}
			assertOutcomeKind(t, "committed_apply_wait_canceled", out, "committed", opt.None[logentry.LSN]())
		})
	})

	t.Run("committed_after_commit_fails_stays_committed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
			batch(t, p, step("CREATE TENANT TYPE tk_f AS STRING"))
			typeID := ids.TenantTypeID(tableIDOf(t, p, "tk_f"))
			tn, err := tenant.Parse(typeID, "t1", "the tenant ID")
			if err != nil {
				t.Fatal(err)
			}
			s, err := p.confirmedSnapshot(t.Context(), 0)
			if err != nil {
				t.Fatal(err)
			}
			tx := p.newTxWithShared(s, nil, newRequest(t.Context(), tn))
			if _, err := tx.BeginStatement(0); err != nil {
				t.Fatal(err)
			}
			tx.RequireFence(fencetoken.DigestFromSum([32]byte{1}), func() (keyspace.FenceCaller, error) { return keyspace.FenceCaller{}, nil })
			if err := tx.FenceTenant(commitrequest.FencePlain, [16]byte{}); err != nil {
				t.Fatal(err)
			}
			if err := tx.Put(makeKey(16), []byte("val")); err != nil {
				t.Fatal(err)
			}
			origRouter := p.router
			barrierErr := errors.New("stop barrier failed")
			p.router = &barrierRecordingRouter{ShardRouter: origRouter, err: barrierErr}
			defer func() { p.router = origRouter }()

			_, out, err := p.commitWithOutcome(t.Context(), tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
			if !errors.Is(err, barrierErr) {
				t.Fatalf("err = %v, want %v", err, barrierErr)
			}
			assertOutcomeKind(t, "committed_after_commit_fails", out, "committed", opt.None[logentry.LSN]())
		})
	})

	t.Run("committed_success", func(t *testing.T) {
		p := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		tx := newWriteTx(t, p, makeKey(17))
		_, out, err := p.commitWithOutcome(t.Context(), tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
		if err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		assertOutcomeKind(t, "committed_success", out, "committed", opt.None[logentry.LSN]())
	})
}
