package backup

import (
	"context"
	"crypto/rand"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
)

func advanceCloseCut(h *fakeHost) CloseCutFunc {
	return func(context.Context) (cut ids.Stamp, date ids.EpochMicros, err error) {
		h.clk.Advance(time.Millisecond)
		now := h.clk.WallNow().Time().UTC()
		return ids.StampOf(now), ids.EpochMicrosOf(now), nil
	}
}

func TestTheLastSendAfterClose(t *testing.T) {
	ended, end := context.WithCancel(t.Context())
	end()

	for _, tc := range []struct {
		name     string
		ctx      context.Context
		unbooted bool
		before   func(t *testing.T, l life, rec *recordingStore)
		wantVal  string
		wantSent bool
		behind   int
		wantHalt opt.Val[HaltReason]
	}{
		{
			name:     "it sends all",
			ctx:      t.Context(),
			before:   func(*testing.T, life, *recordingStore) {},
			wantVal:  "last",
			wantSent: true,
		},
		{
			name: "a pass was in progress with an old cut",
			ctx:  t.Context(),
			before: func(t *testing.T, l life, _ *recordingStore) {
				l.host.put(t, tenant, "x", "stale")
				l.host.clk.Advance(time.Millisecond)
				l.pass(t)
				last, ok := l.led.Last().Get()
				if !ok || !last.Commit.Restorable {
					t.Fatalf("expected restorable commit before injecting old pass, got ok=%t restorable=%t", ok, last.Commit.Restorable)
				}
				oldCut := l.host.clk.WallNow().Time()
				l.host.clk.Advance(time.Millisecond)
				l.host.put(t, tenant, "x", "last")
				l.Shipper.pass = &walPass{
					cut:             ids.StampOf(oldCut),
					shards:          l.host.ShardIDs(),
					ends:            maps.Clone(l.ends),
					bytes:           maps.Clone(l.bytes),
					holes:           maps.Clone(l.holes),
					uploadedPostCut: map[ids.ShardID]int64{},
				}
			},
			wantVal:  "last",
			wantSent: true,
		},
		{
			name: "the destination does not answer",
			ctx:  t.Context(),
			before: func(_ *testing.T, _ life, rec *recordingStore) {
				rec.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error { return objstore.ErrUnreachable }
			},
			wantVal:  "last",
			wantSent: false,
			behind:   1,
		},
		{
			name:     "the destination never answered",
			ctx:      t.Context(),
			unbooted: true,
			before: func(t *testing.T, _ life, rec *recordingStore) {
				asked := 0
				rec.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error {
					if asked++; asked > 1 {
						t.Error("the last send asked again after the first failure")
					}
					return objstore.ErrUnreachable
				}
			},
			wantVal:  "last",
			wantSent: false,
			behind:   1,
		},
		{
			name:     "no time is left",
			ctx:      ended,
			before:   func(*testing.T, life, *recordingStore) {},
			wantVal:  "last",
			wantSent: false,
			behind:   1,
		},
		{
			name:     "a shard has no base",
			ctx:      t.Context(),
			unbooted: true,
			before:   func(*testing.T, life, *recordingStore) {},
			wantVal:  "last",
			wantSent: true,
		},
		{
			name:     "an empty shard has no base and clock advances during hold",
			ctx:      t.Context(),
			unbooted: true,
			before: func(t *testing.T, l life, _ *recordingStore) {
				if l.host.heldLSN[shardmap.GlobalID] != 0 {
					t.Fatalf("expected empty global shard, got LSN %d", l.host.heldLSN[shardmap.GlobalID])
				}
				var onHold func(ids.ShardID) (HeldCheckpoint, error)
				onHold = func(sh ids.ShardID) (HeldCheckpoint, error) {
					// Advance the clock during meta's hold (before global's
					// stepBase samples baseCut) so global's empty-shard base
					// gets CutTime strictly after round 0's cut.
					if sh == shardmap.MetaID {
						l.host.clk.Advance(time.Millisecond)
					}
					l.host.mu.Lock()
					l.host.onHold = nil
					l.host.mu.Unlock()
					held, err := l.host.HoldShardCheckpoint(t.Context(), sh)
					l.host.mu.Lock()
					l.host.onHold = onHold
					l.host.mu.Unlock()
					return held, err
				}
				l.host.onHold = onHold
			},
			wantVal:  "last",
			wantSent: true,
		},
		{
			name:     "a shard has no base and gives no checkpoint",
			ctx:      t.Context(),
			unbooted: true,
			before: func(_ *testing.T, l life, _ *recordingStore) {
				l.host.holdErr = errors.New("no checkpoint")
			},
			wantVal:  "last",
			wantSent: false,
			behind:   1,
		},
		{
			name:     "the time ends during a base",
			ctx:      t.Context(),
			unbooted: true,
			before: func(_ *testing.T, _ life, rec *recordingStore) {
				rec.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
					if k, ok := key.Get(); ok && op == objstore.OpPutExclusive && strings.Contains(k.String(), "/f/") {
						return context.DeadlineExceeded
					}
					return nil
				}
			},
			wantVal:  "last",
			wantSent: false,
			behind:   1,
		},
		{
			name: "another server sent",
			ctx:  t.Context(),
			before: func(t *testing.T, l life, rec *recordingStore) {
				other := l.host.dataDirCopy()
				other.put(t, tenant, "x", "other")
				startLife(t, rec.Store, other)
			},
			wantVal:  "last",
			wantSent: false,
			behind:   1,
			wantHalt: opt.Some(HaltHistoryConflict),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := objstore.NewMem()
			rec := newRecordingStore(mem)
			host := realHost(t)
			var l life
			if tc.unbooted {
				l = newLife(t, rec, host)
			} else {
				l = startLife(t, rec, host)
			}
			host.clk.Advance(time.Millisecond)
			host.put(t, tenant, "x", tc.wantVal)
			if tc.unbooted {
				host.checkpoint(t, tenant)
			}
			tc.before(t, l, rec)
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			rec.ops = nil
			if err := l.SendRest(tc.ctx, advanceCloseCut(host)); err != nil {
				t.Fatal(err)
			}
			if got := countEvent(l.logs.String(), "backup_behind_at_stop"); got != tc.behind {
				t.Errorf("backup_behind_at_stop was logged %d times, want %d:\n%s", got, tc.behind, l.logs)
			}
			if got := l.haltedWith(); got != tc.wantHalt {
				t.Errorf("haltReason = %v, want %v", got, tc.wantHalt)
			}
			for sh, held := range host.lastHeld {
				if held != nil && !held.closed {
					t.Errorf("held checkpoint for shard %q was not released", sh)
				}
			}
			if tc.wantSent {
				got, err := restoredAt(t, mem, host.clk.WallNow().Time())
				if err != nil {
					t.Fatalf("restoredAt: %v", err)
				}
				if got["x"] != tc.wantVal {
					t.Errorf("restored x = %q, want %q", got["x"], tc.wantVal)
				}
				if host.markedShipped[tenant] != host.heldLSN[tenant] {
					t.Errorf("markedShipped[tenant] = %d, want %d", host.markedShipped[tenant], host.heldLSN[tenant])
				}
			} else if got, err := restoredAt(t, mem, host.clk.WallNow().Time()); err == nil && got["x"] == tc.wantVal {
				t.Errorf("restored x = %q even though send was expected to fail", got["x"])
			}
		})
	}
}

func TestTheLastSendClosesAGap(t *testing.T) {
	for _, tc := range []struct {
		name           string
		commitGapFirst bool
	}{
		{name: "gap discovered at stop", commitGapFirst: false},
		{name: "gap already present before close", commitGapFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := objstore.NewMem()
			host := realHost(t)
			l := startLife(t, mem, host)
			host.clk.Advance(time.Millisecond)
			host.put(t, tenant, "x", "gap-dropped")
			host.clk.Advance(time.Millisecond)
			host.put(t, tenant, "x", "after-gap")
			host.reclaimedBelow[tenant] = host.heldLSN[tenant]
			if tc.commitGapFirst {
				l.pass(t)
				if len(l.holes) == 0 {
					t.Fatal("expected gap recorded before Close")
				}
			}
			host.checkpoint(t, tenant)
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			if err := l.SendRest(t.Context(), advanceCloseCut(host)); err != nil {
				t.Fatal(err)
			}
			if got := countEvent(l.logs.String(), "backup_behind_at_stop"); got != 0 {
				t.Fatalf("backup_behind_at_stop logged %d times, want 0:\n%s", got, l.logs)
			}
			got, err := restoredAt(t, mem, host.clk.WallNow().Time())
			if err != nil {
				t.Fatalf("restoredAt: %v", err)
			}
			if got["x"] != "after-gap" {
				t.Fatalf("restored x = %q, want %q", got["x"], "after-gap")
			}
		})
	}
}

func TestTheLastSendWhenAlreadyHalted(t *testing.T) {
	for _, tc := range []struct {
		name     string
		wantHalt HaltReason
		halt     func(t *testing.T, mem *objstore.Mem, host *fakeHost, l life)
	}{
		{
			name:     "HISTORY_CONFLICT",
			wantHalt: HaltHistoryConflict,
			halt: func(t *testing.T, mem *objstore.Mem, host *fakeHost, l life) {
				other := host.dataDirCopy()
				other.put(t, tenant, "x", "other")
				startLife(t, mem, other)
				host.clk.Advance(time.Millisecond)
				host.put(t, tenant, "x", "orig")
				l.nextWAL = clock.Mono{}
				driveUntilIdle(t, l.Shipper, 64)
			},
		},
		{
			name:     "DESTINATION_MISSING",
			wantHalt: HaltDestinationMissing,
			halt: func(t *testing.T, mem *objstore.Mem, host *fakeHost, l life) {
				if err := mem.Delete(t.Context(), backupfmt.FirstItemKey()); err != nil {
					t.Fatal(err)
				}
				host.clk.Advance(lookInterval + time.Second)
				l.nextLook = clock.Mono{}
				driveUntilIdle(t, l.Shipper, 64)
			},
		},
		{
			name:     "DESTINATION_IN_USE",
			wantHalt: HaltDestinationInUse,
			halt: func(t *testing.T, mem *objstore.Mem, host *fakeHost, l life) {
				otherID, err := ids.NewDatabaseID(rand.Reader)
				if err != nil {
					t.Fatal(err)
				}
				otherHist, err := ids.NewHistoryID(rand.Reader)
				if err != nil {
					t.Fatal(err)
				}
				otherDH, err := ids.NewDatabaseHistory(otherID, 1, otherHist)
				if err != nil {
					t.Fatal(err)
				}
				other := newFakeHost(otherDH, newFakeClock(historyT0), host.shards...)
				startLife(t, mem, other)
				// Replace record's destination unreachable boot state via Step.
				l.nextLook = clock.Mono{}
				driveUntilIdle(t, l.Shipper, 64)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := objstore.NewMem()
			rec := newRecordingStore(mem)
			host := realHost(t)
			var l life
			if tc.wantHalt == HaltDestinationInUse {
				// Fail initial boot check so the shipper starts unbooted, then
				// plant a foreign DB and let Step halt with DESTINATION_IN_USE.
				rec.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error {
					return objstore.ErrUnreachable
				}
				l = newLife(t, rec, host)
				if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
					t.Fatalf("VerifyDestinationAtBoot with unreachable dest: %v", err)
				}
				rec.onAction = nil
			} else {
				l = startLife(t, rec, host)
			}
			tc.halt(t, mem, host, l)
			if got := l.haltedWith(); got != opt.Some(tc.wantHalt) {
				t.Fatalf("haltReason before SendRest = %v, want %v (logs:\n%s)", got, tc.wantHalt, l.logs)
			}
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			rec.ops = nil
			closeCutCalled := false
			if err := l.SendRest(t.Context(), func(context.Context) (ids.Stamp, ids.EpochMicros, error) {
				closeCutCalled = true
				return 0, 0, errors.New("closeCut must not be called when halted")
			}); err != nil {
				t.Fatal(err)
			}
			if closeCutCalled {
				t.Error("closeCut was called for an already-halted backup")
			}
			if len(rec.ops) != 0 {
				t.Errorf("SendRest made %d destination requests for an already-halted backup: %v", len(rec.ops), rec.ops)
			}
			if got := countEvent(l.logs.String(), "backup_behind_at_stop"); got != 0 {
				t.Errorf("backup_behind_at_stop logged %d times for an already-halted backup, want 0:\n%s", got, l.logs)
			}
			if got := l.haltedWith(); got != opt.Some(tc.wantHalt) {
				t.Errorf("haltReason after SendRest = %v, want %v", got, tc.wantHalt)
			}
		})
	}
}

// The context that Config.LastSend gives bounds the requests of SendRest.
func TestTheLastSendEndsWithTheContextOfLastSend(t *testing.T) {
	rec := newRecordingStore(objstore.NewMem())
	host := realHost(t)
	l := newLifeWithConfig(t, rec, host, time.Hour, func(cfg *Config) {
		cfg.LastSend = func(ctx context.Context) (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(ctx)
			cancel()
			return ctx, cancel
		}
	})
	if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	host.put(t, tenant, "x", "last")
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	rec.ops = nil
	if err := l.SendRest(t.Context(), advanceCloseCut(host)); err != nil {
		t.Fatal(err)
	}
	if len(rec.ops) != 0 {
		t.Errorf("SendRest made requests after the context of LastSend ended: %v", rec.ops)
	}
	if got := countEvent(l.logs.String(), "backup_behind_at_stop"); got != 1 {
		t.Errorf("backup_behind_at_stop was logged %d times, want 1:\n%s", got, l.logs)
	}
}

func TestTheLastSendReturnsAFailedLocalWrite(t *testing.T) {
	host := realHost(t)
	l := startLife(t, objstore.NewMem(), host)
	host.put(t, tenant, "x", "last")
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	host.keepErr = diskerr.WriteFailed(errors.New("disk"))
	if err := l.SendRest(t.Context(), advanceCloseCut(host)); !errors.Is(err, diskerr.ErrWriteFailed) {
		t.Errorf("SendRest = %v, want the failed write", err)
	}
}

func TestTheLastSendLogsThePendingBytes(t *testing.T) {
	rec := newRecordingStore(objstore.NewMem())
	host := realHost(t)
	l := startLife(t, rec, host)
	host.put(t, tenant, "x", "last")
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	host.unshipped = 4321
	rec.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error { return objstore.ErrUnreachable }
	if err := l.SendRest(t.Context(), advanceCloseCut(host)); err != nil {
		t.Fatal(err)
	}
	if want := `"backup_pending_wal_bytes":4321`; !strings.Contains(l.logs.String(), want) {
		t.Errorf("the log does not have %s:\n%s", want, l.logs)
	}
}

// A base that waits at the destination does not cover a WAL gap above its
// checkpoint, so SendRest uploads a base above the gap.
func TestTheLastSendUploadsABaseAboveAGapAfterAWaitingBase(t *testing.T) {
	mem := objstore.NewMem()
	host := realHost(t)
	l := startLife(t, mem, host)
	host.clk.Advance(time.Millisecond)
	host.put(t, tenant, "x", "in-base")
	host.checkpoint(t, tenant)
	l.enqueueBase(tenant)
	for len(l.baseQueue) > 0 || l.base != nil {
		if _, err := l.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if len(l.uploaded) != 1 {
		t.Fatalf("uploaded = %d bases, want 1", len(l.uploaded))
	}
	host.put(t, tenant, "x", "dropped")
	host.put(t, tenant, "x", "last")
	host.reclaimedBelow[tenant] = host.heldLSN[tenant]
	host.checkpoint(t, tenant)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if err := l.SendRest(t.Context(), advanceCloseCut(host)); err != nil {
		t.Fatal(err)
	}
	if got := countEvent(l.logs.String(), "backup_behind_at_stop"); got != 0 {
		t.Errorf("backup_behind_at_stop was logged %d times, want 0:\n%s", got, l.logs)
	}
	got, err := restoredAt(t, mem, host.clk.WallNow().Time())
	if err != nil || got["x"] != "last" {
		t.Errorf("restored %v, %v, want x = last", got, err)
	}
}

// A newer history that the last send finds stops the server with exit code 3,
// and the data directory keeps the mark.
func TestTheLastSendFindsANewerHistory(t *testing.T) {
	for _, tc := range []struct {
		name     string
		unbooted bool
	}{
		{name: "at a look"},
		{name: "at the first contact", unbooted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := objstore.NewMem()
			host := realHost(t)
			l := startLife(t, mem, host)
			host.put(t, tenant, "x", "1")
			l.pass(t)
			cut, st, fl := cutAtHead(t, mem, host.clk.WallNow().Time())
			_, dest := currentDest(t, mem)
			newDH := makeDH(t, host.history.DatabaseID(), 2, 0x22)
			plantHistory(t, mem, dest, 2, newDH, opt.Some(cut), truncatedHost(t, host, newDH, host.clk.WallNow().Time()), 1, host.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)
			if tc.unbooted {
				l = newLife(t, mem, host)
			}
			host.put(t, tenant, "x", "last")
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}

			err := l.SendRest(t.Context(), advanceCloseCut(host))

			assertExit3ViaHalt(t, err, 1, 2)
			assertSupersededMark(t, host, host.history, 2)
			if got := countEvent(l.logs.String(), "backup_behind_at_stop"); got != 0 {
				t.Errorf("backup_behind_at_stop was logged %d times, want 0:\n%s", got, l.logs)
			}
			// The stop writes the line, so SendRest writes none.
			if got := countEvent(l.logs.String(), "backup_superseded"); got != 0 {
				t.Errorf("SendRest logged backup_superseded %d times, want 0:\n%s", got, l.logs)
			}
		})
	}
}

// A destination wiped between Close's pre-write log check and PutExclusive
// receives that single pre-halt log item, after which Close reports LostError
// and halts with DESTINATION_MISSING. Subsequent Step, Close, and SendRest
// calls write or delete nothing even with pending pass, GC, and base state.
func TestHaltedDestinationMissingFromCloseWritesNothingAfterward(t *testing.T) {
	mem := objstore.NewMem()
	rec := newRecordingStore(mem)
	host := realHost(t)
	l := newLife(t, rec, host)
	l.nextGC = l.now().mono.Add(24 * time.Hour)
	if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	l.pass(t)
	host.clk.Advance(time.Millisecond)
	host.put(t, tenant, "x", "before-wipe")
	l.pass(t)

	// Arm a wipe immediately before Close creates log/2, and also attach an
	// active base hold and queued base so halt handling must release the hold
	// and never resume base work afterwards.
	held, err := host.HoldShardCheckpoint(t.Context(), tenant)
	if err != nil {
		t.Fatal(err)
	}
	wiped := false
	var wipedKey backupfmt.ObjectKey
	rec.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
		k, ok := key.Get()
		if !wiped && op == objstore.OpPutExclusive && ok && strings.HasPrefix(k.String(), "log/00000000000000000002-") {
			wiped = true
			wipedKey = k
			objs, err := mem.List(t.Context(), "")
			if err != nil {
				return err
			}
			for _, o := range objs {
				if err := mem.Delete(t.Context(), o.Key); err != nil {
					return err
				}
			}
			l.base = &baseUploadState{
				shard:            tenant,
				cut:              baseCut{wall: host.clk.WallNow().Time().UTC(), mono: host.clk.MonoNow()},
				held:             held,
				lastProgressMono: host.clk.MonoNow(),
			}
			l.baseQueue = []ids.ShardID{tenant}
		}
		return nil
	}

	host.clk.Advance(time.Millisecond)
	host.put(t, tenant, "x", "unsent")
	l.nextGC = clock.Mono{}
	later := l.now().mono.Add(time.Hour)
	l.nextWAL = later
	l.nextLook = later

	for range 8 {
		if _, err := l.Step(t.Context()); err != nil {
			t.Fatalf("Step triggering Close LostError: %v", err)
		}
		if wiped {
			break
		}
	}
	if !wiped {
		t.Fatal("Close did not attempt to write log/2")
	}
	if got := l.haltedWith(); got != opt.Some(HaltDestinationMissing) {
		t.Fatalf("haltReason = %v, want HaltDestinationMissing", got)
	}
	if l.base != nil {
		t.Fatal("active base was not released on HaltDestinationMissing")
	}
	if fh := host.lastHeld[tenant]; fh == nil || !fh.closed {
		t.Fatalf("held checkpoint for shard %q was not closed on HaltDestinationMissing", tenant)
	}
	preHaltObjs, err := mem.List(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(preHaltObjs) != 1 || preHaltObjs[0].Key != wipedKey {
		t.Fatalf("pre-halt objects = %v, want exactly [%s] written before LostError was detected", preHaltObjs, wipedKey)
	}

	// Set a pending walPass and run Step first while nextLook is still in the
	// future (so a missing halted guard runs stepPass/stepBase/stepGC instead of
	// stepHalted), then advance past look, WAL, keepalive, and GC intervals and
	// run Step, Close, and SendRest.
	l.Shipper.pass = &walPass{
		cut:             ids.StampOf(host.clk.WallNow().Time().UTC()),
		shards:          host.ShardIDs(),
		ends:            maps.Clone(l.ends),
		bytes:           maps.Clone(l.bytes),
		holes:           maps.Clone(l.holes),
		uploadedPostCut: map[ids.ShardID]int64{},
	}
	var postOps []objstore.Op
	rec.onAction = func(op objstore.Op, _ opt.Val[backupfmt.ObjectKey]) error {
		postOps = append(postOps, op)
		return nil
	}
	rec.ops = nil
	l.nextLook = l.now().mono.Add(24 * time.Hour)
	for range 20 {
		if _, err := l.Step(t.Context()); err != nil {
			t.Fatalf("halted Step before lookInterval: %v", err)
		}
	}
	for range 3 {
		host.clk.Advance(2 * time.Hour)
		if _, err := l.Step(t.Context()); err != nil {
			t.Fatalf("halted Step: %v", err)
		}
	}
	for _, op := range postOps {
		switch op {
		case objstore.OpPut, objstore.OpPutExclusive, objstore.OpDelete,
			objstore.OpStartMultipart, objstore.OpUploadPart, objstore.OpCompleteUpload, objstore.OpAbortIncomplete:
			t.Errorf("unexpected mutating store op %q on halted Step (all ops: %v)", op, rec.ops)
		case objstore.OpOpen, objstore.OpClose, objstore.OpGet, objstore.OpGetRange,
			objstore.OpList, objstore.OpListParts, objstore.OpListIncomplete:
		}
	}
	rec.ops = nil
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if err := l.SendRest(t.Context(), func(context.Context) (ids.Stamp, ids.EpochMicros, error) {
		return 0, 0, errors.New("closeCut must not be called when halted")
	}); err != nil {
		t.Fatal(err)
	}
	if len(rec.ops) != 0 {
		t.Errorf("unexpected destination ops on halted SendRest: %v", rec.ops)
	}
	postHaltObjs, err := mem.List(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(postHaltObjs) != 1 || postHaltObjs[0].Key != preHaltObjs[0].Key {
		t.Fatalf("destination objects changed after HaltDestinationMissing: before=%v after=%v", preHaltObjs, postHaltObjs)
	}
	if got := countEvent(l.logs.String(), "backup_behind_at_stop"); got != 0 {
		t.Errorf("backup_behind_at_stop logged %d times, want 0:\n%s", got, l.logs)
	}
}
