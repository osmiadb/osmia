//go:build osmiatest

package node

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func emitGlobalOutboxEvents(t *testing.T, e *outboxDropEnv, total int) {
	t.Helper()
	const per = 700
	values := make([]string, per)
	for i := range values {
		values[i] = "(1)"
	}
	for rem := total; rem > 0; {
		batch := min(rem, per)
		e.emit(t, "", "EMIT ASYNC INTO g (n) VALUES "+strings.Join(values[:batch], ", "))
		rem -= batch
	}
}

func TestCanceledDropOutboxMultiBatchPartialUnknownAudit(t *testing.T) {
	const totalEvents = commitrequest.MaxOutboxDiscardEvents + 104 // 4200 > 4096

	t.Run("AppliedInTermMergesIntoOneLine", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var auditBuf lockedBuffer
			gateFS := newWALSyncGateFS()
			h, _, codes := testHalter()
			n, err := Open(withExecutor(t, Options{
				FS:     gateFS,
				Dir:    "/data",
				Clock:  clock.NewVirtual(clock.Real{}),
				Stop:   h.Stop,
				Logger: logging.New(&auditBuf, slog.LevelError),
			}))
			if err != nil {
				t.Fatalf("open node: %v", err)
			}
			t.Cleanup(func() {
				if err := n.Close(context.Background(), true); err != nil {
					t.Errorf("close node: %v", err)
				}
				if len(*codes) != 0 {
					t.Errorf("unexpected exit codes: %v", *codes)
				}
			})
			if _, err := n.Lead(t.Context()); err != nil {
				t.Fatalf("lead: %v", err)
			}
			e := newOutboxDropEnv(t, n)
			emitGlobalOutboxEvents(t, e, totalEvents)
			if got := outboxPendingCount(t, n.global); got != totalEvents {
				t.Fatalf("global outbox has %d events, want %d", got, totalEvents)
			}

			var requests atomic.Int32
			var beforeBatch2 atomic.Uint64
			var hit <-chan struct{}
			var release func()
			var armOnce sync.Once
			e.onDrop(t, func(sh *shardUnit) {
				if sh == n.global && requests.Add(1) == 2 {
					armOnce.Do(func() {
						// Finish the upkeep that batch 1 woke, so that the gate
						// holds the WAL sync of batch 2 and not one of upkeep.
						n.o.Executor.RunUntilQuiet()
						beforeBatch2.Store(uint64(n.global.machine.AppliedLSN()))
						hit, release = gateFS.arm()
					})
				}
			})
			defer func() {
				if release != nil {
					release()
				}
			}()

			ctx1, cancel1 := context.WithCancel(t.Context())
			defer cancel1()
			w1 := testworkers.Start(1, func(int) error {
				_, err := e.lead.Control(ctx1, "DROP OUTBOX FROM GLOBAL", nil, internalcap.MintLoopbackControl())
				return err
			})
			synctest.Wait()
			if hit == nil {
				t.Fatal("DROP OUTBOX hook did not fire for batch 2")
			}
			<-hit
			cancel1()
			err = w1.Wait()
			if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.CommitResultUnknown {
				t.Fatalf("DROP OUTBOX err = %v, want COMMIT_RESULT_UNKNOWN", err)
			}
			e.n.hooks.beforeOutboxDrop.Store(nil)
			// Must emit zero audit lines for global while batch 2 is still unsettled.
			if got := countAuditLines(t, auditBuf.String(), func(rec map[string]any) bool {
				return rec["statement"] == "DROP OUTBOX FROM GLOBAL"
			}); got != 0 {
				t.Fatalf("got %d DROP OUTBOX audit lines before batch 2 settled:\n%s", got, auditBuf.String())
			}

			release()
			waitTestShardApplied(t, n.global, logentry.LSN(beforeBatch2.Load())+1)
			synctest.Wait()

			totalLines := countAuditLines(t, auditBuf.String(), func(rec map[string]any) bool {
				return rec["statement"] == "DROP OUTBOX FROM GLOBAL" && rec["shard_id"] == string(n.global.id)
			})
			mergedLines := countAuditLines(t, auditBuf.String(), func(rec map[string]any) bool {
				cnt, _ := rec["count"].(float64)
				return rec["statement"] == "DROP OUTBOX FROM GLOBAL" &&
					rec["shard_id"] == string(n.global.id) &&
					cnt == totalEvents
			})
			if totalLines != 1 || mergedLines != 1 {
				t.Fatalf("got total=%d merged(count=%d)=%d DROP OUTBOX audit lines, want 1 and 1; log:\n%s", totalLines, totalEvents, mergedLines, auditBuf.String())
			}
		})
	})

	t.Run("TermEndEmitsConfirmedCountOnly", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var auditBuf lockedBuffer
			gateFS := newWALSyncGateFS()
			h, _, codes := testHalter()
			n, err := Open(withExecutor(t, Options{
				FS:     gateFS,
				Dir:    "/data",
				Clock:  clock.NewVirtual(clock.Real{}),
				Stop:   h.Stop,
				Logger: logging.New(&auditBuf, slog.LevelError),
			}))
			if err != nil {
				t.Fatalf("open node: %v", err)
			}
			t.Cleanup(func() {
				if err := n.Close(context.Background(), true); err != nil {
					t.Errorf("close node: %v", err)
				}
				if len(*codes) != 0 {
					t.Errorf("unexpected exit codes: %v", *codes)
				}
			})
			if _, err := n.Lead(t.Context()); err != nil {
				t.Fatalf("lead: %v", err)
			}
			e := newOutboxDropEnv(t, n)
			emitGlobalOutboxEvents(t, e, totalEvents)
			if got := outboxPendingCount(t, n.global); got != totalEvents {
				t.Fatalf("global outbox has %d events, want %d", got, totalEvents)
			}

			var requests atomic.Int32
			var beforeBatch2 atomic.Uint64
			var hit <-chan struct{}
			var release func()
			var armOnce sync.Once
			e.onDrop(t, func(sh *shardUnit) {
				if sh == n.global && requests.Add(1) == 2 {
					armOnce.Do(func() {
						// Finish the upkeep that batch 1 woke, so that the gate
						// holds the WAL sync of batch 2 and not one of upkeep.
						n.o.Executor.RunUntilQuiet()
						beforeBatch2.Store(uint64(n.global.machine.AppliedLSN()))
						hit, release = gateFS.arm()
					})
				}
			})
			defer func() {
				if release != nil {
					release()
				}
			}()

			ctx1, cancel1 := context.WithCancel(t.Context())
			defer cancel1()
			w1 := testworkers.Start(1, func(int) error {
				_, err := e.lead.Control(ctx1, "DROP OUTBOX FROM GLOBAL", nil, internalcap.MintLoopbackControl())
				return err
			})
			synctest.Wait()
			if hit == nil {
				t.Fatal("DROP OUTBOX hook did not fire for batch 2")
			}
			<-hit
			cancel1()
			err = w1.Wait()
			if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.CommitResultUnknown {
				t.Fatalf("DROP OUTBOX err = %v, want COMMIT_RESULT_UNKNOWN", err)
			}
			e.n.hooks.beforeOutboxDrop.Store(nil)
			// Must emit zero audit lines for global while batch 2 is still unsettled.
			if got := countAuditLines(t, auditBuf.String(), func(rec map[string]any) bool {
				return rec["statement"] == "DROP OUTBOX FROM GLOBAL"
			}); got != 0 {
				t.Fatalf("got %d DROP OUTBOX audit lines before batch 2 settled:\n%s", got, auditBuf.String())
			}
			// End term before batch 2 sync releases / applies.
			n.endTerm(n.global)
			synctest.Wait()

			// Discard must emit the confirmed batch 1 count at term end,
			// before batch 2 releases or applies.
			assertDropOutboxAudit := func(when string) {
				t.Helper()
				totalLines := countAuditLines(t, auditBuf.String(), func(rec map[string]any) bool {
					return rec["statement"] == "DROP OUTBOX FROM GLOBAL" && rec["shard_id"] == string(n.global.id)
				})
				confirmedLines := countAuditLines(t, auditBuf.String(), func(rec map[string]any) bool {
					cnt, _ := rec["count"].(float64)
					return rec["statement"] == "DROP OUTBOX FROM GLOBAL" &&
						rec["shard_id"] == string(n.global.id) &&
						cnt == commitrequest.MaxOutboxDiscardEvents
				})
				if totalLines != 1 || confirmedLines != 1 {
					t.Fatalf("%s: got total=%d confirmed(count=%d)=%d DROP OUTBOX audit lines, want 1 and 1; log:\n%s", when, totalLines, commitrequest.MaxOutboxDiscardEvents, confirmedLines, auditBuf.String())
				}
			}
			assertDropOutboxAudit("after endTerm before release")

			// Release WAL sync so Close can finish cleanly; the discarded
			// entry must not trigger a second audit line.
			release()
			waitTestShardApplied(t, n.global, logentry.LSN(beforeBatch2.Load())+1)
			synctest.Wait()
			assertDropOutboxAudit("after release")
		})
	})

	t.Run("CloseEmitsConfirmedCountOnly", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			checkpoint bool
		}{
			{name: "without_checkpoint", checkpoint: false},
			{name: "with_checkpoint", checkpoint: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var auditBuf lockedBuffer
					gateFS := newWALSyncGateFS()
					h, _, codes := testHalter()
					n, err := Open(withExecutor(t, Options{
						FS:     gateFS,
						Dir:    "/data",
						Clock:  clock.NewVirtual(clock.Real{}),
						Stop:   h.Stop,
						Logger: logging.New(&auditBuf, slog.LevelError),
					}))
					if err != nil {
						t.Fatalf("open node: %v", err)
					}
					closed := false
					var release func()
					var wClose *testworkers.Calls
					t.Cleanup(func() {
						if release != nil {
							release()
						}
						if wClose != nil && !closed {
							if err := wClose.Wait(); err != nil {
								t.Errorf("close node: %v", err)
							}
							closed = true
						}
						if !closed {
							if err := n.Close(context.Background(), true); err != nil {
								t.Errorf("close node: %v", err)
							}
						}
						if len(*codes) != 0 {
							t.Errorf("unexpected exit codes: %v", *codes)
						}
					})
					if _, err := n.Lead(t.Context()); err != nil {
						t.Fatalf("lead: %v", err)
					}
					e := newOutboxDropEnv(t, n)
					emitGlobalOutboxEvents(t, e, totalEvents)
					if got := outboxPendingCount(t, n.global); got != totalEvents {
						t.Fatalf("global outbox has %d events, want %d", got, totalEvents)
					}

					var requests atomic.Int32
					var hit <-chan struct{}
					var armOnce sync.Once
					e.onDrop(t, func(sh *shardUnit) {
						if sh == n.global && requests.Add(1) == 2 {
							armOnce.Do(func() {
								// Finish the upkeep that batch 1 woke, so that the gate
								// holds the WAL sync of batch 2 and not one of upkeep.
								n.o.Executor.RunUntilQuiet()
								hit, release = gateFS.arm()
							})
						}
					})

					ctx1, cancel1 := context.WithCancel(t.Context())
					defer cancel1()
					w1 := testworkers.Start(1, func(int) error {
						_, err := e.lead.Control(ctx1, "DROP OUTBOX FROM GLOBAL", nil, internalcap.MintLoopbackControl())
						return err
					})
					synctest.Wait()
					if hit == nil {
						t.Fatal("DROP OUTBOX hook did not fire for batch 2")
					}
					<-hit
					cancel1()
					err = w1.Wait()
					if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.CommitResultUnknown {
						t.Fatalf("DROP OUTBOX err = %v, want COMMIT_RESULT_UNKNOWN", err)
					}
					e.n.hooks.beforeOutboxDrop.Store(nil)
					// Must emit zero audit lines for global while batch 2 is still unsettled.
					if got := countAuditLines(t, auditBuf.String(), func(rec map[string]any) bool {
						return rec["statement"] == "DROP OUTBOX FROM GLOBAL"
					}); got != 0 {
						t.Fatalf("got %d DROP OUTBOX audit lines before batch 2 settled:\n%s", got, auditBuf.String())
					}

					stopped := n.global.state.Load().adj.Stopped()
					wClose = testworkers.Start(1, func(int) error {
						return n.Close(context.Background(), tc.checkpoint)
					})
					synctest.Wait()

					assertDropOutboxAudit := func(when string) {
						t.Helper()
						totalLines := countAuditLines(t, auditBuf.String(), func(rec map[string]any) bool {
							return rec["statement"] == "DROP OUTBOX FROM GLOBAL" && rec["shard_id"] == string(n.global.id)
						})
						confirmedLines := countAuditLines(t, auditBuf.String(), func(rec map[string]any) bool {
							cnt, _ := rec["count"].(float64)
							return rec["statement"] == "DROP OUTBOX FROM GLOBAL" &&
								rec["shard_id"] == string(n.global.id) &&
								cnt == commitrequest.MaxOutboxDiscardEvents
						})
						if totalLines != 1 || confirmedLines != 1 {
							t.Fatalf("%s: got total=%d confirmed(count=%d)=%d DROP OUTBOX audit lines, want 1 and 1; log:\n%s", when, totalLines, commitrequest.MaxOutboxDiscardEvents, confirmedLines, auditBuf.String())
						}
					}
					if !tc.checkpoint {
						assertDropOutboxAudit("during Close before release")
						if n.global.state.Load() != nil {
							t.Fatal("n.global.state is still set during Close teardown")
						}
					}

					release()
					release = nil
					if err := wClose.Wait(); err != nil {
						t.Fatalf("close node: %v", err)
					}
					closed = true
					assertDropOutboxAudit("after Close")
					if n.global.state.Load() != nil {
						t.Fatal("n.global.state is still set after Close")
					}
					var lateCalls int
					var lateApplied bool
					n.global.pendingAudits.Add(n.global.machine.AppliedLSN()+999, stopped, func(applied bool) {
						lateCalls++
						lateApplied = applied
					})
					if lateCalls != 1 || lateApplied {
						t.Fatalf("pendingAudits.Add after Close invoked callback %d times with applied=%v, want 1 time with applied=false", lateCalls, lateApplied)
					}
				})
			})
		}
	})
}
