package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/joblease"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func TestMapLeaseErrPerBranch(t *testing.T) {
	jid := parseJobIDTest(t, "01950000-0000-7000-8000-000000000044")
	closeErr := errors.New("tx close failed")
	corruptErr := &joblease.CorruptRecordError{JobID: opt.Some(jid), Err: errors.New("bad bytes")}

	for _, tc := range []struct {
		name  string
		err   error
		check func(t *testing.T, paused bool, out error)
	}{
		{
			name: "reset_then_stalled",
			err:  errors.Join(joblease.ErrTrackerReset, vfs.ErrStalled),
			check: func(t *testing.T, paused bool, out error) {
				if paused || !errors.Is(out, vfs.ErrStalled) {
					t.Fatalf("got (paused=%t, %v), want (false, ErrStalled + LeaderUnavailable)", paused, out)
				}
				de, ok := errors.AsType[*dberr.Error](out)
				if !ok || de.Reason() != reasons.LeaderUnavailable {
					t.Fatalf("reset branch missing LeaderUnavailable: %v", out)
				}
			},
		},
		{
			name: "stalled_then_reset_nested",
			err:  fmt.Errorf("outer: %w", errors.Join(fmt.Errorf("io: %w", vfs.ErrStalled), fmt.Errorf("rst: %w", joblease.ErrTrackerReset))),
			check: func(t *testing.T, paused bool, out error) {
				if paused || !errors.Is(out, vfs.ErrStalled) {
					t.Fatalf("got (paused=%t, %v), want ErrStalled preserved", paused, out)
				}
				de, ok := errors.AsType[*dberr.Error](out)
				if !ok || de.Reason() != reasons.LeaderUnavailable {
					t.Fatalf("nested reset branch missing LeaderUnavailable: %v", out)
				}
			},
		},
		{
			name: "write_failed_then_reset",
			err:  errors.Join(diskerr.ErrWriteFailed, joblease.ErrTrackerReset),
			check: func(t *testing.T, paused bool, out error) {
				if paused || !errors.Is(out, diskerr.ErrWriteFailed) {
					t.Fatalf("got (paused=%t, %v), want ErrWriteFailed preserved", paused, out)
				}
				de, ok := errors.AsType[*dberr.Error](out)
				if !ok || de.Reason() != reasons.LeaderUnavailable {
					t.Fatalf("reset branch missing LeaderUnavailable: %v", out)
				}
			},
		},
		{
			name: "reset_then_write_failed",
			err:  errors.Join(joblease.ErrTrackerReset, diskerr.ErrWriteFailed),
			check: func(t *testing.T, paused bool, out error) {
				if paused || !errors.Is(out, diskerr.ErrWriteFailed) {
					t.Fatalf("got (paused=%t, %v), want ErrWriteFailed preserved", paused, out)
				}
				de, ok := errors.AsType[*dberr.Error](out)
				if !ok || de.Reason() != reasons.LeaderUnavailable {
					t.Fatalf("reset branch missing LeaderUnavailable: %v", out)
				}
			},
		},
		{
			name: "paused_and_tx_close_error",
			err:  errors.Join(joblease.ErrBackgroundPaused, closeErr),
			check: func(t *testing.T, paused bool, out error) {
				if !paused || !errors.Is(out, closeErr) || errors.Is(out, joblease.ErrBackgroundPaused) {
					t.Fatalf("got (paused=%t, %v), want (true, closeErr without ErrBackgroundPaused)", paused, out)
				}
			},
		},
		{
			name: "tx_close_error_then_paused_nested",
			err:  fmt.Errorf("sync: %w", errors.Join(closeErr, fmt.Errorf("bg: %w", joblease.ErrBackgroundPaused))),
			check: func(t *testing.T, paused bool, out error) {
				if !paused || !errors.Is(out, closeErr) {
					t.Fatalf("got (paused=%t, %v), want (true, closeErr)", paused, out)
				}
			},
		},
		{
			name: "corrupt_record_joined_with_deadline",
			err:  errors.Join(corruptErr, context.DeadlineExceeded),
			check: func(t *testing.T, paused bool, out error) {
				ue, ok := errors.AsType[*UnreadableJobStateError](out)
				if paused || !ok || !strings.Contains(ue.Error(), jid.String()) || !strings.Contains(ue.Error(), "shard_1") || !errors.Is(out, context.DeadlineExceeded) {
					t.Fatalf("got (paused=%t, %T %v), want *UnreadableJobStateError naming %s and shard_1 plus DeadlineExceeded", paused, out, out, jid)
				}
			},
		},
		{
			name: "diskerr_defect_wrapping_reset_preserved",
			err:  diskerr.Defect(joblease.ErrTrackerReset),
			check: func(t *testing.T, paused bool, out error) {
				de, ok := errors.AsType[*diskerr.Error](out)
				if paused || !ok || !de.Is(diskerr.ErrDefect) || !errors.Is(out, joblease.ErrTrackerReset) {
					t.Fatalf("got (paused=%t, %T %v), want *diskerr.Error(ErrDefect) wrapping ErrTrackerReset", paused, out, out)
				}
			},
		},
		{
			name: "diskerr_defect_wrapping_paused_preserved",
			err:  diskerr.Defect(joblease.ErrBackgroundPaused),
			check: func(t *testing.T, paused bool, out error) {
				de, ok := errors.AsType[*diskerr.Error](out)
				if paused || !ok || !de.Is(diskerr.ErrDefect) || !errors.Is(out, joblease.ErrBackgroundPaused) {
					t.Fatalf("got (paused=%t, %T %v), want (false, *diskerr.Error(ErrDefect) wrapping ErrBackgroundPaused)", paused, out, out)
				}
			},
		},
		{
			name: "vfs_stall_error_preserved",
			err:  &vfs.StallError{Op: "fsync", Path: "wal"},
			check: func(t *testing.T, paused bool, out error) {
				if _, ok := errors.AsType[*vfs.StallError](out); paused || !ok || !errors.Is(out, vfs.ErrStalled) {
					t.Fatalf("got (paused=%t, %T %v), want *vfs.StallError preserved", paused, out, out)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paused, out, _ := mapLeaseErrForShard("shard_1", tc.err, true)
			tc.check(t, paused, out)
		})
	}

	// Foreground mapLeaseErr must never strip ErrBackgroundPaused.
	if got := mapLeaseErr("shard_1", joblease.ErrBackgroundPaused); !errors.Is(got, joblease.ErrBackgroundPaused) {
		t.Fatalf("foreground mapLeaseErr stripped ErrBackgroundPaused: %v", got)
	}
}

func TestSyncLeasePauseOCCRaceTimeoutAndCorruptDecode(t *testing.T) {
	t.Run("pause_occ_race_blocks_background_allows_foreground", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			e := newMultiEnv(t)
			e.ddl(step("CREATE TABLE op4_t (id INT64, PRIMARY KEY (id))"))
			metaProc := e.query
			shardID := e.router.dataShards[0].ID()
			tblID := tableIDOf(t, metaProc, "op4_t")

			tenantProc := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
			var wakes atomic.Int32
			wired := &twoJobRouter{
				ShardRouter: e.router,
				meta:        procShard{Shard: e.router.meta, proc: metaProc},
				global:      procShard{Shard: e.router.global, proc: metaProc},
				data:        []Shard{procShard{Shard: e.router.dataShards[0], proc: tenantProc}},
			}
			tenantProc.leases = joblease.NewTracker(shardID, false, metaLeaseClient{router: wired}, openLeaseView(tenantProc), func() { wakes.Add(1) })
			metaProc.router = wired
			defer func() { metaProc.router = e.router }()

			coord := NewJobCoordinator(metaProc)
			if _, err := coord.AcquireTableJobLease(t.Context(), tblID, shardID); err != nil {
				t.Fatal(err)
			}

			// Wrap Meta's Adjudicator.Commit so the first SyncBackground commit
			// pauses after tx.Get(ControlStateKey) while PAUSE BACKGROUND commits.
			origAdj := metaProc.adj
			entered := make(chan struct{})
			proceed := make(chan struct{})
			var pauseOnce atomic.Bool
			var bgCommits atomic.Int32
			metaProc.adj = &interceptCommitAdj{
				Adjudicator: origAdj,
				commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
					hasCtrlRead := slicesContainsKey(req.Reads, keyspace.ControlStateKey())
					hasLeaseDel := slicesContainsMutKey(req.Mutations, keyspace.TableJobLeaseKey(tblID, shardID))
					if hasCtrlRead && hasLeaseDel && pauseOnce.CompareAndSwap(false, true) {
						close(entered)
						<-proceed
						bgCommits.Add(1)
					}
					return origAdj.Commit(ctx, req)
				},
			}
			defer func() { metaProc.adj = origAdj }()

			settleWorker := testworkers.Start(1, func(int) error {
				owed, paused, err := coord.SettleShardTableJobLeases(t.Context(), shardID)
				if err != nil || !paused || !owed {
					return fmt.Errorf("Settle during PAUSE race = (owed=%t, paused=%t, err=%w), want (true, true, nil)", owed, paused, err)
				}
				return nil
			})
			<-entered

			// Commit PAUSE BACKGROUND directly on Meta while SyncBackground is mid-transaction.
			pauseVal, err := catalog.EncodeControlState(catalog.ControlState{
				BackgroundPaused:         true,
				BackgroundPausedAtMicros: opt.Some(ids.EpochMicros(100)),
			})
			if err != nil {
				t.Fatal(err)
			}
			commitDirectKV(t, metaProc, logentry.TablePut{Key: keyspace.ControlStateKey(), Value: pauseVal})
			close(proceed)
			if err := settleWorker.Wait(); err != nil {
				t.Fatal(err)
			}
			if got := readStoredLease(t, metaProc, tblID, shardID); got == 0 {
				t.Fatal("background Settle committed 0x29 delete while BackgroundPaused was true")
			}

			// Foreground Reconcile still works while BackgroundPaused is true.
			if _, err := coord.ReconcileShardTableJobLeases(t.Context(), shardID); err != nil {
				t.Fatalf("foreground Reconcile while paused: %v", err)
			}
			if got := readStoredLease(t, metaProc, tblID, shardID); got != 0 {
				t.Fatalf("foreground Reconcile did not remove orphan lease while paused: %d", got)
			}

			// Re-acquire orphan lease, confirm background Settle still skips while paused,
			// then RESUME BACKGROUND and confirm immediate cleanup.
			if _, err := coord.AcquireTableJobLease(t.Context(), tblID, shardID); err != nil {
				t.Fatal(err)
			}
			tenantProc.leases.NoteUnsettled()
			owed, paused, err := coord.SettleShardTableJobLeases(t.Context(), shardID)
			if err != nil || !paused || !owed {
				t.Fatalf("Settle while paused = (%t, %t, %v), want (true, true, nil)", owed, paused, err)
			}
			resumeVal, err := catalog.EncodeControlState(catalog.ControlState{BackgroundPaused: false})
			if err != nil {
				t.Fatal(err)
			}
			commitDirectKV(t, metaProc, logentry.TablePut{Key: keyspace.ControlStateKey(), Value: resumeVal})
			owed, paused, err = coord.SettleShardTableJobLeases(t.Context(), shardID)
			if err != nil || paused || owed {
				t.Fatalf("Settle after resume = (%t, %t, %v), want (false, false, nil)", owed, paused, err)
			}
			if got := readStoredLease(t, metaProc, tblID, shardID); got != 0 {
				t.Fatalf("orphan lease survived Settle after resume: %d", got)
			}
		})
	})

	t.Run("hanging_sync_returns_on_2s_deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			e := newMultiEnv(t)
			metaProc := e.query
			shardID := e.router.dataShards[0].ID()
			tenantProc := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
			meta := &hangingLeaseMeta{}
			tenantProc.leases = joblease.NewTracker(shardID, false, meta, openLeaseView(tenantProc), nil)
			wired := &twoJobRouter{
				ShardRouter: e.router,
				meta:        procShard{Shard: e.router.meta, proc: metaProc},
				global:      procShard{Shard: e.router.global, proc: metaProc},
				data:        []Shard{procShard{Shard: e.router.dataShards[0], proc: tenantProc}},
			}
			metaProc.router = wired
			defer func() { metaProc.router = e.router }()

			coord := NewJobCoordinator(metaProc)
			clk := clock.NewVirtual(clock.Real{})
			start := clk.MonoNow()
			owed, paused, err := coord.SettleShardTableJobLeases(t.Context(), shardID)
			elapsed := clk.MonoNow().Sub(start)
			if !errors.Is(err, context.DeadlineExceeded) || !owed || paused {
				t.Fatalf("hanging Settle = (owed=%t, paused=%t, err=%v), want (true, false, DeadlineExceeded)", owed, paused, err)
			}
			if elapsed != purgeLeaseSyncTimeout {
				t.Fatalf("hanging Settle elapsed %v, want %v", elapsed, purgeLeaseSyncTimeout)
			}
		})
	})

	t.Run("corrupt_0x29_key_and_epoch_and_conflict_ctx_err", func(t *testing.T) {
		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, l, step("CREATE TABLE cl_t (id INT64, PRIMARY KEY (id))"))
		tblID := tableIDOf(t, l, "cl_t")
		coord := NewJobCoordinator(l)

		// Corrupt epoch value -> *UnreadableJobStateError naming tableID and shardID.
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblID, "shard_9"), Value: []byte{0x01}})
		_, err := coord.SyncShardTableJobLeases(t.Context(), "shard_9", 100, nil, nil, joblease.SyncBackground)
		ue, ok := errors.AsType[*UnreadableJobStateError](err)
		if !ok || !strings.Contains(ue.Error(), formatUint64(uint64(tblID))) || !strings.Contains(ue.Error(), "shard_9") {
			t.Fatalf("corrupt 0x29 epoch err = %T (%v), want *UnreadableJobStateError naming %d and shard_9", err, err, uint64(tblID))
		}

		// Corrupt key -> *UnreadableJobStateError naming meta and shardID.
		commitDirectKV(t, l, logentry.TablePut{Key: append(keyspace.TableJobLeaseKey(tblID, "shard_9"), 0xff), Value: []byte{0x01}})
		_, err = coord.SyncShardTableJobLeases(t.Context(), "shard_9", 100, nil, nil, joblease.SyncBackground)
		ue, ok = errors.AsType[*UnreadableJobStateError](err)
		if !ok || !strings.Contains(ue.Error(), "meta") || !strings.Contains(ue.Error(), "shard_9") {
			t.Fatalf("corrupt 0x29 key err = %T (%v), want *UnreadableJobStateError naming meta and shard_9", err, err)
		}

		// Cancelled ctx during 0x29 tx.Scan stops before decoding the second (corrupt) key.
		l3 := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, l3, step("CREATE TABLE cl3 (id INT64, PRIMARY KEY (id))"))
		tbl3 := tableIDOf(t, l3, "cl3")
		commitDirectKV(t, l3,
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tbl3, "shard_7"), Value: []byte{0, 0, 0, 0, 0, 0, 0, 1}},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tbl3+1, "shard_7"), Value: []byte{0xff}},
		)
		origStorage := l3.storage
		ctxScan, cancelScan := context.WithCancel(t.Context())
		l3.storage = &cancelOnFirstLeaseScanStorage{Storage: origStorage, cancel: cancelScan}
		_, err = NewJobCoordinator(l3).SyncShardTableJobLeases(ctxScan, "shard_7", 100, nil, nil, joblease.SyncBackground)
		l3.storage = origStorage
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("0x29 scan canceled per key err = %T (%v), want context.Canceled", err, err)
		}

		// Cancelled ctx during conflictError retry returns ctx.Err() (not conflictError).
		l2 := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, l2, step("CREATE TABLE cl2 (id INT64, PRIMARY KEY (id))"))
		tbl2 := tableIDOf(t, l2, "cl2")
		coord2 := NewJobCoordinator(l2)
		if _, err := coord2.AcquireTableJobLease(t.Context(), tbl2, "shard_8"); err != nil {
			t.Fatal(err)
		}
		ctx2, cancel2 := context.WithCancel(t.Context())
		origAdj2 := l2.adj
		l2.adj = &interceptCommitAdj{
			Adjudicator: origAdj2,
			commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				cancel2()
				return commitrequest.Answer{Kind: commitrequest.Aborted, LSN: 1}, nil
			},
		}
		defer func() { l2.adj = origAdj2 }()
		_, err = coord2.SyncShardTableJobLeases(ctx2, "shard_8", 100, nil, nil, joblease.SyncForeground)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("conflictError with canceled ctx = %T (%v), want context.Canceled", err, err)
		}
	})
}

func TestCompletionEffectsUnknownAppliedExpiredAndPurgeOverlap(t *testing.T) {
	t.Run("terminal_dml_chunk_unknown_and_expired_applied", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		var logBuf bytes.Buffer
		l := newEnv(t, true).start(t, clk)
		l.logger = logging.New(&logBuf, slog.LevelInfo)
		meta := attachRecordingLeaseTracker(l)
		batch(t, l, step("CREATE TABLE dml_ef (id INT64, v INT64, PRIMARY KEY (id))"))
		tblID := tableIDOf(t, l, "dml_ef")

		// Unknown with non-zero ticket: deferred Flush(applied=true) emits SUCCEEDED and marks dirty.
		res1, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB UPDATE dml_ef SET v = 1",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		origAdj := l.adj
		tk1 := logentry.NewTicket(1, 500)
		l.adj = &interceptCommitAdj{
			Adjudicator: origAdj,
			commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{Kind: commitrequest.Unknown, LSN: 500, Ticket: tk1}, nil
			},
			stoppedForFn: func(logentry.Term) <-chan struct{} { return make(chan struct{}) },
		}
		logBuf.Reset()
		if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
			t.Fatalf("pre-Unknown Settle = (%t, %v), want (false, nil)", owed, serr)
		}
		out := listAndRunOneDMLChunk(t, l, 10)
		l.adj = origAdj
		if _, ok := out.(DMLChunkConflict); !ok {
			t.Fatalf("Unknown terminal chunk = %#v, want DMLChunkConflict", out)
		}
		if countEventLines(logBuf.String(), "job_state_changed") != 0 {
			t.Fatalf("SUCCEEDED emitted before Flush: %s", logBuf.String())
		}
		meta.mu.Lock()
		syncBeforeFlush := meta.syncCalls
		meta.mu.Unlock()
		if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
			t.Fatalf("Settle before Flush = (%t, %v), want (false, nil)", owed, serr)
		}
		meta.mu.Lock()
		if meta.syncCalls != syncBeforeFlush {
			meta.mu.Unlock()
			t.Fatalf("Settle ran Sync before pendingAudits.Flush")
		}
		meta.mu.Unlock()
		l.pendingAudits.Flush(tk1.LSN())
		if got := countEventLines(logBuf.String(), "job_state_changed"); got != 1 || !strings.Contains(logBuf.String(), res1.JobID) || !strings.Contains(logBuf.String(), `"state":"SUCCEEDED"`) {
			t.Fatalf("after Flush: count=%d log=%s", got, logBuf.String())
		}
		meta.mu.Lock()
		relCount := len(meta.released)
		syncBeforeSettle := meta.syncCalls
		meta.mu.Unlock()
		if relCount != 0 {
			t.Fatalf("pendingAudits.Flush performed Meta Release RPC: %d", relCount)
		}
		if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
			t.Fatalf("Settle after Unknown terminal DML = (%t, %v), want (false, nil)", owed, serr)
		}
		meta.mu.Lock()
		if meta.syncCalls != syncBeforeSettle+1 {
			meta.mu.Unlock()
			t.Fatalf("NoteJobLeft on Flush did not mark Tracker dirty (syncCalls %d -> %d)", syncBeforeSettle, meta.syncCalls)
		}
		meta.mu.Unlock()
		// Clean up the mocked Unknown job so the next sub-check sees 0x2a empty.
		if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+res1.JobID+"'", nil, internalcap.MintLoopbackJob()); err != nil {
			t.Fatal(err)
		}

		// Committed with expired ctx during p.applied: still emits SUCCEEDED and calls NoteJobLeft.
		res2, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB UPDATE dml_ef SET v = 2",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		ctxExp, cancelExp := context.WithCancel(t.Context())
		origStorage := l.storage
		waitGate := &neverReadyWaitStorage{Storage: origStorage}
		l.storage = waitGate
		l.adj = &interceptCommitAdj{
			Adjudicator: origAdj,
			commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
				ans, cerr := origAdj.Commit(ctx, req)
				waitGate.armed.Store(true)
				cancelExp()
				return ans, cerr
			},
		}
		logBuf.Reset()
		tasks, err := NewJobCoordinator(l).ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			l.adj = origAdj
			l.storage = origStorage
			t.Fatalf("ListShardActiveDMLJobs = (%+v, %v)", tasks, err)
		}
		_, err = NewJobCoordinator(l).ExecuteDMLChunk(ctxExp, shardmap.GlobalID, tasks[0], 10)
		l.adj = origAdj
		l.storage = origStorage
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ExecuteDMLChunk with expired p.applied err = %v, want context.Canceled", err)
		}
		if got := countEventLines(logBuf.String(), "job_state_changed"); got != 1 || !strings.Contains(logBuf.String(), res2.JobID) || !strings.Contains(logBuf.String(), `"state":"SUCCEEDED"`) {
			t.Fatalf("SUCCEEDED lost on expired p.applied: count=%d log=%s", got, logBuf.String())
		}
		if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
			t.Fatalf("Settle after expired p.applied = (%t, %v), want (false, nil)", owed, serr)
		}
		meta.mu.Lock()
		_, stillActive := meta.lastActive[tblID]
		meta.mu.Unlock()
		if stillActive {
			t.Fatalf("table %d still active after expired p.applied NoteJobLeft + Settle", tblID)
		}
	})

	t.Run("kill_job_unknown_and_expired_applied", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		var logBuf bytes.Buffer
		l := newEnv(t, true).start(t, clk)
		l.logger = logging.New(&logBuf, slog.LevelInfo)
		meta := attachRecordingLeaseTracker(l)
		batch(t, l, step("CREATE TABLE kill_ef (id INT64, v INT64, PRIMARY KEY (id))"))
		tblID := tableIDOf(t, l, "kill_ef")
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB UPDATE kill_ef SET v = 1",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		origAdj := l.adj
		tk := logentry.NewTicket(1, 700)
		l.adj = &interceptCommitAdj{
			Adjudicator: origAdj,
			commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{Kind: commitrequest.Unknown, LSN: 700, Ticket: tk}, nil
			},
			stoppedForFn: func(logentry.Term) <-chan struct{} { return make(chan struct{}) },
		}
		if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
			t.Fatalf("pre-KILL Settle = (%t, %v), want (false, nil)", owed, serr)
		}
		logBuf.Reset()
		_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+res.JobID+"'", nil, internalcap.MintLoopbackJob())
		l.adj = origAdj
		wantReason(t, "KILL JOB Unknown", err, reasons.CommitResultUnknown)
		if countEventLines(logBuf.String(), "job_state_changed") != 0 {
			t.Fatalf("KILLED emitted before Flush: %s", logBuf.String())
		}
		meta.mu.Lock()
		syncBeforeFlush := meta.syncCalls
		meta.mu.Unlock()
		if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
			t.Fatalf("Settle before KILL Flush = (%t, %v), want (false, nil)", owed, serr)
		}
		meta.mu.Lock()
		if meta.syncCalls != syncBeforeFlush {
			meta.mu.Unlock()
			t.Fatal("Settle ran Sync before KILL Flush")
		}
		meta.mu.Unlock()
		l.pendingAudits.Flush(tk.LSN())
		if got := countEventLines(logBuf.String(), "job_state_changed"); got != 1 || !strings.Contains(logBuf.String(), `"state":"KILLED"`) {
			t.Fatalf("KILLED missing after Flush: count=%d log=%s", got, logBuf.String())
		}
		meta.mu.Lock()
		syncBeforeSettle := meta.syncCalls
		meta.mu.Unlock()
		if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
			t.Fatalf("Settle after KILL Unknown = (%t, %v), want (false, nil)", owed, serr)
		}
		meta.mu.Lock()
		if meta.syncCalls != syncBeforeSettle+1 {
			meta.mu.Unlock()
			t.Fatalf("KILL Unknown Flush did not mark Tracker dirty (syncCalls %d -> %d)", syncBeforeSettle, meta.syncCalls)
		}
		meta.mu.Unlock()
		if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+res.JobID+"'", nil, internalcap.MintLoopbackJob()); err != nil {
			t.Fatal(err)
		}
		// Expired ctx during p.applied on KILL JOB still emits KILLED and calls NoteJobLeft.
		res2, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB UPDATE kill_ef SET v = 2",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		ctxExp, cancelExp := context.WithCancel(t.Context())
		origStorage := l.storage
		waitGate := &neverReadyWaitStorage{Storage: origStorage}
		l.storage = waitGate
		l.adj = &interceptCommitAdj{
			Adjudicator: origAdj,
			commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
				ans, cerr := origAdj.Commit(ctx, req)
				waitGate.armed.Store(true)
				cancelExp()
				return ans, cerr
			},
		}
		logBuf.Reset()
		_, err = l.ControlJob(ctxExp, tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+res2.JobID+"'", nil, internalcap.MintLoopbackJob())
		l.adj = origAdj
		l.storage = origStorage
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("KILL JOB with expired p.applied err = %v, want context.Canceled", err)
		}
		if got := countEventLines(logBuf.String(), "job_state_changed"); got != 1 || !strings.Contains(logBuf.String(), res2.JobID) || !strings.Contains(logBuf.String(), `"state":"KILLED"`) {
			t.Fatalf("KILLED lost on expired p.applied: count=%d log=%s", got, logBuf.String())
		}
		if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
			t.Fatalf("Settle after KILL expired p.applied = (%t, %v), want (false, nil)", owed, serr)
		}
		meta.mu.Lock()
		_, stillActive := meta.lastActive[tblID]
		meta.mu.Unlock()
		if stillActive {
			t.Fatalf("table %d still active after KILL expired p.applied NoteJobLeft + Settle", tblID)
		}
	})

	t.Run("purge_without_audits_unknown_and_overlapped_eager_reconcile", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
			meta := attachRecordingLeaseTracker(l)
			if owed, err := l.leases.Settle(t.Context()); err != nil || owed {
				t.Fatalf("initial Settle = (%t, %v), want (false, nil)", owed, err)
			}

			// 1. Unknown PURGE with zero audits and zero jobEvents still registers NoteUnsettled on pendingAudits.
			s, err := l.confirmedSnapshot(t.Context(), 0)
			if err != nil {
				t.Fatal(err)
			}
			tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
			if err := tx.Put(keyspace.JobKey(parseJobIDTest(t, "01950000-0000-7000-8000-000000000055")), []byte("x")); err != nil {
				t.Fatal(err)
			}
			tx.PurgeStreams(tenant.Key{}, false)
			tk := logentry.NewTicket(1, 900)
			origAdj := l.adj
			l.adj = &interceptCommitAdj{
				Adjudicator:  origAdj,
				stoppedForFn: func(logentry.Term) <-chan struct{} { return make(chan struct{}) },
			}
			_, err = l.commitCatalog(t.Context(), tx, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{Kind: commitrequest.Unknown, LSN: 900, Ticket: tk}, nil
			}, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
			l.adj = origAdj
			if err == nil {
				t.Fatal("expected Unknown error")
			}
			// Before Flush, Settle stays clean.
			if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
				t.Fatalf("Settle before PURGE Flush = (%t, %v), want (false, nil)", owed, serr)
			}
			l.pendingAudits.Flush(tk.LSN())
			syncsBefore := meta.syncCalls
			if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
				t.Fatalf("Settle after PURGE Flush = (%t, %v), want (false, nil)", owed, serr)
			}
			if meta.syncCalls != syncsBefore+1 {
				t.Fatalf("PURGE Unknown Flush did not mark Tracker dirty (syncCalls %d -> %d)", syncsBefore, meta.syncCalls)
			}

			// 1b. Committed PURGE with expired ctx during p.applied still calls NoteUnsettled.
			sExp, err := l.confirmedSnapshot(t.Context(), 0)
			if err != nil {
				t.Fatal(err)
			}
			txExp := l.newTxWithShared(sExp, nil, newRequest(t.Context(), tenant.Key{}))
			if err := txExp.Put(keyspace.JobKey(parseJobIDTest(t, "01950000-0000-7000-8000-000000000056")), []byte("y")); err != nil {
				t.Fatal(err)
			}
			txExp.PurgeStreams(tenant.Key{}, false)
			ctxPurgeExp, cancelPurgeExp := context.WithCancel(t.Context())
			origStorage := l.storage
			waitGate := &neverReadyWaitStorage{Storage: origStorage}
			l.storage = waitGate
			_, err = l.commitCatalog(ctxPurgeExp, txExp, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				waitGate.armed.Store(true)
				cancelPurgeExp()
				return commitrequest.Answer{Kind: commitrequest.Committed, LSN: 901, Ticket: logentry.NewTicket(1, 901)}, nil
			}, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
			l.storage = origStorage
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("PURGE expired p.applied err = %v, want context.Canceled", err)
			}
			syncsBefore = meta.syncCalls
			if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
				t.Fatalf("Settle after PURGE expired p.applied = (%t, %v), want (false, nil)", owed, serr)
			}
			if meta.syncCalls != syncsBefore+1 {
				t.Fatalf("PURGE expired p.applied did not mark Tracker dirty (syncCalls %d -> %d)", syncsBefore, meta.syncCalls)
			}

			// 2. Successful eager Reconcile overlapped by an older Reconcile returning last,
			// with a surviving sibling table job and a purged pre-existing local slot.
			batch(t, l, step("CREATE TABLE sib_t (id INT64, v INT64, PRIMARY KEY (id))"))
			sibID := tableIDOf(t, l, "sib_t")
			sibRes, _, err := l.StartJob(t.Context(), StartJobRequest{
				SQL: "START JOB UPDATE sib_t SET v = 1",
				Cap: internalcap.MintLoopbackJob(),
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			_ = sibRes
			entered := make(chan struct{})
			release := make(chan struct{})
			var armHold atomic.Bool
			var holdOnce atomic.Bool
			var wakes atomic.Int32
			l.leases = joblease.NewTracker(shardmap.GlobalID, true, &hookMeta{
				recordingLeaseMeta: meta,
				onSync: func(context.Context) error {
					if armHold.Load() && holdOnce.CompareAndSwap(false, true) {
						close(entered)
						<-release
					}
					return nil
				},
			}, openLeaseView(l), func() { wakes.Add(1) })
			if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
				t.Fatalf("clean Settle = (%t, %v), want (false, nil)", owed, serr)
			}
			armHold.Store(true)
			older := testworkers.Start(1, func(int) error {
				_, rerr := l.leases.Reconcile(t.Context())
				return rerr
			})
			<-entered
			wakes.Store(0)
			// Simulate afterTenantCommit for a committed PURGE while older Reconcile is stuck in Sync.
			var purgeReq commitrequest.Request
			if err := afterTenantCommit(t.Context(), l, purgeReq, true); err != nil {
				close(release)
				_ = older.Wait()
				t.Fatalf("afterTenantCommit: %v", err)
			}
			close(release)
			if err := older.Wait(); err != nil {
				t.Fatalf("older Reconcile: %v", err)
			}
			if wakes.Load() == 0 {
				t.Fatal("overlapped PURGE eager Reconcile did not wake worker after older Reconcile exited")
			}
			if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
				t.Fatalf("final Settle = (%t, %v), want (false, nil)", owed, serr)
			}
			meta.mu.Lock()
			_, sibActive := meta.lastActive[sibID]
			meta.mu.Unlock()
			if !sibActive {
				t.Fatalf("surviving sibling table %d dropped during PURGE settlement", sibID)
			}
			if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+sibRes.JobID+"'", nil, internalcap.MintLoopbackJob()); err != nil {
				t.Fatal(err)
			}
			meta.mu.Lock()
			releasedSib := slicesContainsObj(meta.released, sibID)
			meta.mu.Unlock()
			if !releasedSib {
				t.Fatalf("sibling table %d was not released by KILL JOB", sibID)
			}
			if _, serr := l.leases.Reconcile(t.Context()); serr != nil {
				t.Fatalf("cleanup Reconcile: %v", serr)
			}
			meta.mu.Lock()
			_, sibAfterKill := meta.lastActive[sibID]
			meta.mu.Unlock()
			if sibAfterKill {
				t.Fatalf("sibling table %d remained active after kill + Reconcile", sibID)
			}

			// 3. Failed eager Reconcile in afterTenantCommit leaves tracker dirty so Settle cleans up.
			meta.mu.Lock()
			meta.syncErr = dberr.New(reasons.LeaderUnavailable, "meta down during purge")
			meta.mu.Unlock()
			if err := afterTenantCommit(t.Context(), l, purgeReq, true); err != nil {
				t.Fatalf("afterTenantCommit failed on purge eager Reconcile error: %v", err)
			}
			meta.mu.Lock()
			meta.syncErr = nil
			syncBeforeSettle := meta.syncCalls
			meta.mu.Unlock()
			if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
				t.Fatalf("Settle after failed eager Reconcile = (%t, %v), want (false, nil)", owed, serr)
			}
			meta.mu.Lock()
			if meta.syncCalls != syncBeforeSettle+1 {
				meta.mu.Unlock()
				t.Fatalf("failed eager Reconcile did not remain dirty (syncCalls %d -> %d)", syncBeforeSettle, meta.syncCalls)
			}
			meta.mu.Unlock()

			// 4. Unknown with applied=false (discarded term) does not mark Tracker dirty.
			sDisc, err := l.confirmedSnapshot(t.Context(), 0)
			if err != nil {
				t.Fatal(err)
			}
			txDisc := l.newTxWithShared(sDisc, nil, newRequest(t.Context(), tenant.Key{}))
			if err := txDisc.Put(keyspace.JobKey(parseJobIDTest(t, "01950000-0000-7000-8000-000000000057")), []byte("z")); err != nil {
				t.Fatal(err)
			}
			txDisc.PurgeStreams(tenant.Key{}, false)
			stopped := make(chan struct{})
			tkDisc := logentry.NewTicket(1, 902)
			l.adj = &interceptCommitAdj{
				Adjudicator:  origAdj,
				stoppedForFn: func(logentry.Term) <-chan struct{} { return stopped },
			}
			_, _ = l.commitCatalog(t.Context(), txDisc, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{Kind: commitrequest.Unknown, LSN: 902, Ticket: tkDisc}, nil
			}, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
			l.adj = origAdj
			close(stopped)
			l.pendingAudits.Flush(tkDisc.LSN())
			meta.mu.Lock()
			syncBeforeDisc := meta.syncCalls
			meta.mu.Unlock()
			if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
				t.Fatalf("Settle after discarded PURGE = (%t, %v), want (false, nil)", owed, serr)
			}
			meta.mu.Lock()
			if meta.syncCalls != syncBeforeDisc {
				meta.mu.Unlock()
				t.Fatalf("discarded PURGE Unknown ran Sync")
			}
			meta.mu.Unlock()

			// 5. Inline pendingAudits.Add (already applied >= lsn) calls NoteUnsettled synchronously.
			sIn, err := l.confirmedSnapshot(t.Context(), 0)
			if err != nil {
				t.Fatal(err)
			}
			txIn := l.newTxWithShared(sIn, nil, newRequest(t.Context(), tenant.Key{}))
			if err := txIn.Put(keyspace.JobKey(parseJobIDTest(t, "01950000-0000-7000-8000-000000000058")), []byte("w")); err != nil {
				t.Fatal(err)
			}
			txIn.PurgeStreams(tenant.Key{}, false)
			l.adj = &interceptCommitAdj{
				Adjudicator:  origAdj,
				stoppedForFn: func(logentry.Term) <-chan struct{} { return make(chan struct{}) },
			}
			// tk.LSN()=900 is already <= applied (902 flushed above), so Add fires inline.
			_, _ = l.commitCatalog(t.Context(), txIn, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{Kind: commitrequest.Unknown, LSN: 900, Ticket: tk}, nil
			}, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
			l.adj = origAdj
			meta.mu.Lock()
			syncBeforeIn := meta.syncCalls
			meta.mu.Unlock()
			if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
				t.Fatalf("Settle after inline PURGE Unknown = (%t, %v), want (false, nil)", owed, serr)
			}
			meta.mu.Lock()
			if meta.syncCalls != syncBeforeIn+1 {
				meta.mu.Unlock()
				t.Fatalf("inline PURGE Unknown did not mark dirty (syncCalls %d -> %d)", syncBeforeIn, meta.syncCalls)
			}
			meta.mu.Unlock()
		})
	})
}

type interceptCommitAdj struct {
	Adjudicator
	commitFn     func(context.Context, commitrequest.Request) (commitrequest.Answer, error)
	stoppedForFn func(logentry.Term) <-chan struct{}
}

func (a *interceptCommitAdj) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if a.commitFn != nil {
		return a.commitFn(ctx, req)
	}
	return a.Adjudicator.Commit(ctx, req)
}

func (a *interceptCommitAdj) StoppedFor(term logentry.Term) <-chan struct{} {
	if a.stoppedForFn != nil {
		return a.stoppedForFn(term)
	}
	return a.Adjudicator.StoppedFor(term)
}

type hangingLeaseMeta struct{}

func (hangingLeaseMeta) Acquire(context.Context, ids.ObjectID, ids.ShardID) (ids.LeaseEpoch, error) {
	return 1, nil
}
func (hangingLeaseMeta) Release(context.Context, ids.ObjectID, ids.ShardID, ids.LeaseEpoch) error {
	return nil
}
func (hangingLeaseMeta) ReadBound(context.Context) (ids.LeaseEpoch, error) { return 1, nil }
func (hangingLeaseMeta) Sync(ctx context.Context, _ ids.ShardID, _ ids.LeaseEpoch, _ map[ids.ObjectID]ids.LeaseEpoch, _ []ids.ObjectID, _ joblease.SyncMode) error {
	<-ctx.Done()
	return ctx.Err()
}

type hookMeta struct {
	*recordingLeaseMeta
	onSync func(context.Context) error
}

func (h *hookMeta) Sync(ctx context.Context, sid ids.ShardID, bound ids.LeaseEpoch, active map[ids.ObjectID]ids.LeaseEpoch, protected []ids.ObjectID, mode joblease.SyncMode) error {
	if h.onSync != nil {
		if err := h.onSync(ctx); err != nil {
			return err
		}
	}
	return h.recordingLeaseMeta.Sync(ctx, sid, bound, active, protected, mode)
}

func slicesContainsObj(idsList []ids.ObjectID, target ids.ObjectID) bool {
	for _, id := range idsList {
		if id == target {
			return true
		}
	}
	return false
}

func slicesContainsKey(ranges []commitrequest.Range, key []byte) bool {
	for _, r := range ranges {
		if bytes.Equal(r.Lower, key) {
			return true
		}
	}
	return false
}

func slicesContainsMutKey(muts []logentry.Mutation, key []byte) bool {
	for _, m := range muts {
		switch m := m.(type) {
		case logentry.TableDelete:
			if bytes.Equal(m.Key, key) {
				return true
			}
		case logentry.TablePut:
			if bytes.Equal(m.Key, key) {
				return true
			}
		}
	}
	return false
}

type cancelOnFirstLeaseScanStorage struct {
	Storage
	cancel func()
}

func (s *cancelOnFirstLeaseScanStorage) View() (View, error) {
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	return &cancelOnFirstLeaseScanView{View: v, cancel: s.cancel}, nil
}

type cancelOnFirstLeaseScanView struct {
	View
	cancel func()
}

func (v *cancelOnFirstLeaseScanView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	isLease := bytes.Equal(lower, keys.TableJobLease.Tag())
	return v.View.Scan(lower, upper, func(key, value []byte) error {
		if err := fn(key, value); err != nil {
			return err
		}
		if isLease {
			v.cancel()
		}
		return nil
	})
}

type neverReadyWaitStorage struct {
	Storage
	armed atomic.Bool
}

func (s *neverReadyWaitStorage) Wait(lsn logentry.LSN) <-chan struct{} {
	if s.armed.Load() {
		return make(chan struct{})
	}
	return s.Storage.Wait(lsn)
}

func TestNoteDropKillsLeftAndTerminalDMLUnknownDiscarded(t *testing.T) {
	t.Run("note_drop_kills_left_nil_safe_and_marks_dirty_without_meta_io", func(t *testing.T) {
		killed := []KilledJob{{JobID: parseJobIDTest(t, "01950000-0000-7000-8000-000000000071"), TableIDs: []ids.ObjectID{1, 2}}}
		// Nil processor is a safe no-op.
		NoteDropKillsLeft(nil, killed)

		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		meta := attachRecordingLeaseTracker(l)
		var wakes atomic.Int32
		l.leases = joblease.NewTracker(shardmap.GlobalID, true, meta, openLeaseView(l), func() { wakes.Add(1) })
		batch(t, l, step("CREATE TABLE ndk_t (id INT64, v INT64, PRIMARY KEY (id))"))
		tblID := tableIDOf(t, l, "ndk_t")
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB UPDATE ndk_t SET v = 1",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
			t.Fatalf("initial Settle = (%t, %v), want (false, nil)", owed, serr)
		}
		wakes.Store(0)
		meta.mu.Lock()
		relBefore := len(meta.released)
		syncBefore := meta.syncCalls
		meta.mu.Unlock()

		NoteDropKillsLeft(l, []KilledJob{{JobID: parseJobIDTest(t, res.JobID), TableIDs: []ids.ObjectID{tblID}}})
		meta.mu.Lock()
		relAfter := len(meta.released)
		syncAfterNote := meta.syncCalls
		meta.mu.Unlock()
		if relAfter != relBefore || syncAfterNote != syncBefore {
			t.Fatalf("NoteDropKillsLeft performed Meta I/O: released %d->%d syncs %d->%d", relBefore, relAfter, syncBefore, syncAfterNote)
		}
		if wakes.Load() == 0 {
			t.Fatal("NoteDropKillsLeft did not wake settlement worker")
		}
		if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
			t.Fatalf("post-NoteDropKillsLeft Settle = (%t, %v), want (false, nil)", owed, serr)
		}
		meta.mu.Lock()
		if meta.syncCalls != syncBefore+1 {
			meta.mu.Unlock()
			t.Fatalf("post-NoteDropKillsLeft Settle syncCalls %d -> %d, want +1", syncBefore, meta.syncCalls)
		}
		meta.mu.Unlock()
	})

	t.Run("terminal_dml_chunk_unknown_discarded_emits_nothing_and_stays_clean", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		var logBuf bytes.Buffer
		l := newEnv(t, true).start(t, clk)
		l.logger = logging.New(&logBuf, slog.LevelInfo)
		meta := attachRecordingLeaseTracker(l)
		var wakes atomic.Int32
		l.leases = joblease.NewTracker(shardmap.GlobalID, true, meta, openLeaseView(l), func() { wakes.Add(1) })
		batch(t, l, step("CREATE TABLE disc_dml (id INT64, v INT64, PRIMARY KEY (id))"))
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB UPDATE disc_dml SET v = 1",
			Cap: internalcap.MintLoopbackJob(),
		}, nil); err != nil {
			t.Fatal(err)
		}
		if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
			t.Fatalf("initial Settle = (%t, %v), want (false, nil)", owed, serr)
		}
		origAdj := l.adj
		stopped := make(chan struct{})
		tk := logentry.NewTicket(1, 550)
		l.adj = &interceptCommitAdj{
			Adjudicator: origAdj,
			commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{Kind: commitrequest.Unknown, LSN: 550, Ticket: tk}, nil
			},
			stoppedForFn: func(logentry.Term) <-chan struct{} { return stopped },
		}
		logBuf.Reset()
		wakes.Store(0)
		meta.mu.Lock()
		syncBefore := meta.syncCalls
		meta.mu.Unlock()

		out := listAndRunOneDMLChunk(t, l, 10)
		l.adj = origAdj
		if _, ok := out.(DMLChunkConflict); !ok {
			t.Fatalf("Unknown terminal chunk = %#v, want DMLChunkConflict", out)
		}
		close(stopped)
		l.pendingAudits.Flush(tk.LSN())
		if got := countEventLines(logBuf.String(), "job_state_changed"); got != 0 {
			t.Fatalf("discarded terminal DML emitted %d job_state_changed lines: %s", got, logBuf.String())
		}
		if wakes.Load() != 0 {
			t.Fatalf("discarded terminal DML woke settlement worker %d times", wakes.Load())
		}
		if owed, serr := l.leases.Settle(t.Context()); serr != nil || owed {
			t.Fatalf("Settle after discarded terminal DML = (%t, %v), want (false, nil)", owed, serr)
		}
		meta.mu.Lock()
		if meta.syncCalls != syncBefore {
			meta.mu.Unlock()
			t.Fatalf("discarded terminal DML triggered %d Meta.Sync calls", meta.syncCalls-syncBefore)
		}
		meta.mu.Unlock()
	})
}

type leaseScanStorage struct {
	Storage
	targetPrefix []byte
	scans        atomic.Int64
	scannedKeys  atomic.Int64
}

func (s *leaseScanStorage) View() (View, error) {
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	return &leaseScanView{View: v, owner: s}, nil
}

type leaseScanView struct {
	View
	owner *leaseScanStorage
}

func (v *leaseScanView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	match := bytes.Equal(lower, v.owner.targetPrefix)
	if match {
		v.owner.scans.Add(1)
	}
	return v.View.Scan(lower, upper, func(key, value []byte) error {
		if match {
			v.owner.scannedKeys.Add(1)
		}
		return fn(key, value)
	})
}

func TestRealTrackerWorkMeterFlatAcrossChunkCounts(t *testing.T) {
	sizes := workmeter.Sizes{Small: 4, Large: 40}
	type counts struct {
		midScans2a uint64
		midKeys2a  uint64
		midScans29 uint64
		midKeys29  uint64
	}
	measure := func(t *testing.T, chunks int) counts {
		t.Helper()
		e := newMultiEnv(t)
		e.ddl(step("CREATE TABLE wm_t (id INT64, v INT64, PRIMARY KEY (id))"))
		metaProc := e.query
		shardID := shardmap.GlobalID
		tenantProc := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, tenantProc, step("CREATE TABLE wm_t (id INT64, v INT64, PRIMARY KEY (id))"))
		var vals []string
		for i := 1; i <= chunks; i++ {
			vals = append(vals, fmt.Sprintf("(%d, 0)", i))
		}
		if _, err := tenantProc.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO wm_t (id, v) VALUES " + strings.Join(vals, ",")),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		wired := &twoJobRouter{
			ShardRouter: e.router,
			meta:        procShard{Shard: e.router.meta, proc: metaProc},
			global:      procShard{Shard: e.router.global, proc: tenantProc},
			data:        []Shard{procShard{Shard: e.router.dataShards[0], proc: tenantProc}},
		}
		metaProc.router = wired
		defer func() { metaProc.router = e.router }()
		scan2a := &leaseScanStorage{Storage: tenantProc.storage, targetPrefix: keys.ActiveDmlJob.Tag()}
		scan29 := &leaseScanStorage{Storage: metaProc.storage, targetPrefix: keys.TableJobLease.Tag()}
		tenantProc.storage = scan2a
		metaProc.storage = scan29
		tenantProc.leases = joblease.NewTracker(shardID, true, metaLeaseClient{router: wired}, openLeaseView(tenantProc), nil)
		coord := NewJobCoordinator(metaProc)

		// Separate term-start initialization from mid-run settlement.
		if owed, paused, err := coord.SettleShardTableJobLeases(t.Context(), shardID); err != nil || paused || owed {
			t.Fatalf("init Settle = (%t, %t, %v), want (false, false, nil)", owed, paused, err)
		}
		init2a := scan2a.scans.Load()
		init29 := scan29.scans.Load()
		if init2a != 1 || init29 != 1 {
			t.Fatalf("init scans = (0x2a:%d, 0x29:%d), want (1, 1)", init2a, init29)
		}
		scan2a.scans.Store(0)
		scan2a.scannedKeys.Store(0)
		scan29.scans.Store(0)
		scan29.scannedKeys.Store(0)

		tblID := tableIDOf(t, tenantProc, "wm_t")
		res, _, err := tenantProc.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB UPDATE wm_t SET v = 1",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jid := parseJobIDTest(t, res.JobID)
		tasks, err := NewJobCoordinator(tenantProc).ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardActiveDMLJobs = (%+v, %v)", tasks, err)
		}
		// Run chunks one row at a time, calling SettleShardTableJobLeases on
		// every chunk step just like jobrunner.shardStep does. Force one
		// mid-run NoteDropKillsLeft on an unrelated job ID so mid-run
		// settlement executes strictly > 0 times without dropping the live job.
		unrelated := parseJobIDTest(t, "01950000-0000-7000-8000-0000000000fe")
		for i := range chunks {
			if i == chunks/2 {
				NoteDropKillsLeft(tenantProc, []KilledJob{{JobID: unrelated, TableIDs: []ids.ObjectID{tblID}}})
			}
			if _, _, err := coord.SettleShardTableJobLeases(t.Context(), shardID); err != nil {
				t.Fatalf("mid Settle %d: %v", i, err)
			}
			out, err := NewJobCoordinator(tenantProc).ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1)
			if err != nil {
				t.Fatalf("chunk %d: %v", i, err)
			}
			if _, ok := out.(DMLChunkAdvanced); !ok {
				t.Fatalf("chunk %d outcome = %#v, want DMLChunkAdvanced", i, out)
			}
		}
		_ = jid
		if scan2a.scans.Load() == 0 || scan29.scans.Load() == 0 {
			t.Fatalf("expected positive mid-run settlement scans, got (0x2a:%d, 0x29:%d)", scan2a.scans.Load(), scan29.scans.Load())
		}
		return counts{
			midScans2a: uint64(scan2a.scans.Load()),
			midKeys2a:  uint64(scan2a.scannedKeys.Load()),
			midScans29: uint64(scan29.scans.Load()),
			midKeys29:  uint64(scan29.scannedKeys.Load()),
		}
	}
	var gotSmall, gotLarge counts
	workmeter.Check(t, "mid_run_0x2a_scans", sizes, workmeter.Flat{Slack: 0}, func(chunks int) uint64 {
		c := measure(t, chunks)
		if chunks == sizes.Small {
			gotSmall = c
		} else {
			gotLarge = c
		}
		return c.midScans2a
	})
	if gotSmall.midKeys2a == 0 || gotSmall.midKeys29 == 0 {
		t.Fatalf("expected positive mid-run scanned keys, got small=%+v", gotSmall)
	}
	if gotSmall.midKeys2a != gotLarge.midKeys2a || gotSmall.midScans29 != gotLarge.midScans29 || gotSmall.midKeys29 != gotLarge.midKeys29 {
		t.Fatalf("scanned counters scaled with chunks: small=%+v large=%+v", gotSmall, gotLarge)
	}
}

func TestJobLifecycleEventsOmitTraceID(t *testing.T) {
	const traceID = "0123456789abcdef0123456789abcdef"
	var buf bytes.Buffer
	logger := logging.New(&buf, slog.LevelInfo)
	id := parseJobIDTest(t, "01950000-0000-7000-8000-0000000000aa")

	emitJobStateChanged(logger, id, jobfmt.JobKindDML, jobfmt.JobStateRunning)
	emitJobFailed(logger, id, jobfmt.JobKindDML)
	proc := &Processor{logger: logger}
	EmitDropKillEvents(proc, []KilledJob{
		{
			JobID:    id,
			TableIDs: nil,
			Event:    jobfmt.EventStateChanged{ID: id, Kind: jobfmt.JobKindDML, State: jobfmt.JobStateKilled},
		},
		{
			JobID:    id,
			TableIDs: nil,
			Event:    jobfmt.EventFailed{ID: id, Kind: jobfmt.JobKindDML},
		},
	})

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("emitted %d log lines, want 4:\n%s", len(lines), buf.String())
	}
	for i, line := range lines {
		if strings.Contains(line, `"trace_id"`) {
			t.Fatalf("line %d leaked trace_id: %s", i, line)
		}
	}
	if !strings.Contains(lines[0], `"event":"job_state_changed"`) || !strings.Contains(lines[0], `"state":"RUNNING"`) {
		t.Fatalf("line 0 = %s, want job_state_changed RUNNING", lines[0])
	}
	if !strings.Contains(lines[1], `"event":"job_failed"`) {
		t.Fatalf("line 1 = %s, want job_failed", lines[1])
	}
	if !strings.Contains(lines[2], `"event":"job_state_changed"`) || !strings.Contains(lines[2], `"state":"KILLED"`) {
		t.Fatalf("line 2 = %s, want job_state_changed KILLED", lines[2])
	}
	if !strings.Contains(lines[3], `"event":"job_failed"`) {
		t.Fatalf("line 3 = %s, want job_failed", lines[3])
	}

	// Verify on a real request path: StartJob logs audit WITH trace_id while
	// job_state_changed RUNNING omits trace_id.
	buf.Reset()
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	l.logger = logger
	batch(t, l, step("CREATE TABLE tr_t (id INT64, v INT64, PRIMARY KEY (id))"))
	reqCtx := logging.WithTraceID(t.Context(), traceID)
	if _, _, err := l.StartJob(reqCtx, StartJobRequest{
		SQL: "START JOB UPDATE tr_t SET v = 1",
		Cap: internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatal(err)
	}
	var sawAuditWithTrace, sawJobStateChanged bool
	for line := range strings.SplitSeq(strings.TrimSpace(buf.String()), "\n") {
		if strings.Contains(line, `"event":"audit"`) && strings.Contains(line, "START JOB") {
			if !strings.Contains(line, `"trace_id":"`+traceID+`"`) {
				t.Fatalf("StartJob audit line missing trace_id: %s", line)
			}
			sawAuditWithTrace = true
		}
		if strings.Contains(line, `"event":"job_state_changed"`) {
			if strings.Contains(line, `"trace_id"`) {
				t.Fatalf("StartJob job_state_changed leaked trace_id: %s", line)
			}
			sawJobStateChanged = true
		}
		if strings.Contains(line, `"event":"job_failed"`) && strings.Contains(line, `"trace_id"`) {
			t.Fatalf("job_failed leaked trace_id: %s", line)
		}
	}
	if !sawAuditWithTrace || !sawJobStateChanged {
		t.Fatalf("sawAuditWithTrace=%t sawJobStateChanged=%t; logs:\n%s", sawAuditWithTrace, sawJobStateChanged, buf.String())
	}
}
