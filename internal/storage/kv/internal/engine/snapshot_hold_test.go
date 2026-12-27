package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func openHoldTestEngine(t *testing.T, fsys vfs.FS, afterFlush func(uint64)) *Engine {
	t.Helper()
	e, err := Open(Options{
		FS:         fsys,
		Dir:        "kv",
		Fixed:      base.LoadFixed(0),
		Group:      func([]byte) int { return 0 },
		Clock:      clock.Real{},
		AfterFlush: afterFlush,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return e
}

func testSyncBlockFS() (*vfstest.HookFS, *atomic.Bool, *atomic.Pointer[error], chan struct{}, func()) {
	var hold atomic.Bool
	var syncErr atomic.Pointer[error]
	entered := make(chan struct{})
	release := make(chan struct{})
	enterOnce := sync.OnceFunc(func() { close(entered) })
	relOnce := sync.OnceFunc(func() { close(release) })
	fsys := &vfstest.HookFS{
		Base: vfs.NewMem(),
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.Create(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookFile{Base: f, OnSync: func(base vfs.File) error {
				if hold.Load() {
					enterOnce()
					<-release
				}
				if p := syncErr.Load(); p != nil {
					return *p
				}
				return base.Sync()
			}}, nil
		},
	}
	return fsys, &hold, &syncErr, entered, relOnce
}

func drainStep(e *Engine) error {
	for {
		ran, err := e.Step()
		if err != nil {
			return err
		}
		if !ran {
			return nil
		}
	}
}

func TestArmHoldAtFlushReturnsFlushBusyWhenFrozenOccupied(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys, hold, _, entered, rel := testSyncBlockFS()
		defer rel()
		e := openHoldTestEngine(t, fsys, nil)
		defer func() { _ = e.Close() }()

		if err := e.Write([]memtable.Op{memtable.Set([]byte("k1"), []byte("v1"))}, []byte("a1"), nil); err != nil {
			t.Fatal(err)
		}
		hold.Store(true)
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		stepDone := make(chan error, 1)
		stepW := testworkers.Start(1, func(int) error {
			stepDone <- drainStep(e)
			return nil
		})
		<-entered

		// Active memtable now holds batch 2 while frozen holds batch 1.
		if err := e.Write([]memtable.Op{memtable.Set([]byte("k2"), []byte("v2"))}, []byte("a2"), nil); err != nil {
			t.Fatal(err)
		}
		attempt, err := ArmHoldAtFlush(e)
		if err != nil {
			t.Fatalf("ArmHoldAtFlush: %v", err)
		}
		busy, ok := attempt.(FlushBusy)
		if !ok {
			t.Fatalf("ArmHoldAtFlush returned %T, want FlushBusy", attempt)
		}
		// Batch 3 must still write cleanly into active with only one frozen memtable.
		if err := e.Write([]memtable.Op{memtable.Set([]byte("k3"), []byte("v3"))}, []byte("a3"), nil); err != nil {
			t.Fatal(err)
		}
		e.versions.mu.Lock()
		frozenSeq := e.versions.frozen.m.Last()
		e.versions.mu.Unlock()
		if frozenSeq != 1 {
			t.Fatalf("frozen seq = %d, want 1", frozenSeq)
		}

		// Canceling ctx while waiting in FlushBusy returns promptly.
		ctx, cancel := context.WithCancel(t.Context())
		cancelDone := make(chan error, 1)
		cw := testworkers.Start(1, func(int) error {
			_, err := busy.Wait(ctx)
			cancelDone <- err
			return nil
		})
		synctest.Wait()
		cancel()
		synctest.Wait()
		if err := cw.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := <-cancelDone; !errors.Is(err, context.Canceled) {
			t.Fatalf("FlushBusy.Wait canceled err = %v, want context.Canceled", err)
		}

		// Waiting until batch 1 flushes allows retry to capture batch 3 while
		// holding the slot until release runs.
		waitDone := make(chan error, 1)
		var retryRel func()
		ww := testworkers.Start(1, func(int) error {
			rel, err := busy.Wait(t.Context())
			retryRel = rel
			waitDone <- err
			return nil
		})
		synctest.Wait()
		select {
		case err := <-waitDone:
			t.Fatalf("FlushBusy.Wait returned early: %v", err)
		default:
		}
		hold.Store(false)
		rel()
		if err := stepW.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := <-stepDone; err != nil {
			t.Fatal(err)
		}
		if err := ww.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := <-waitDone; err != nil {
			t.Fatalf("FlushBusy.Wait: %v", err)
		}
		if retryRel == nil {
			t.Fatal("FlushBusy.Wait returned nil release with nil error")
		}

		attempt2, err := ArmHoldAtFlush(e)
		retryRel()
		if err != nil {
			t.Fatalf("retry ArmHoldAtFlush: %v", err)
		}
		fh, ok := attempt2.(*FlushHold)
		if !ok {
			t.Fatalf("retry ArmHoldAtFlush returned %T, want *FlushHold", attempt2)
		}
		if err := drainStep(e); err != nil {
			t.Fatal(err)
		}
		cp, err := fh.Wait(t.Context())
		if err != nil {
			t.Fatalf("FlushHold.Wait: %v", err)
		}
		if app, ok := cp.Applied(); !ok || string(app) != "a3" {
			t.Fatalf("copy applied = (%q, %v), want (a3, true)", app, ok)
		}
		if err := cp.Release(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestArmHoldAtFlushWithEmptyActiveAndOccupiedFrozen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys, hold, _, entered, rel := testSyncBlockFS()
		defer rel()
		e := openHoldTestEngine(t, fsys, nil)
		defer func() { _ = e.Close() }()

		if err := e.Write([]memtable.Op{memtable.Set([]byte("k1"), []byte("v1"))}, []byte("a1"), nil); err != nil {
			t.Fatal(err)
		}
		hold.Store(true)
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		stepW := testworkers.Start(1, func(int) error { return drainStep(e) })
		<-entered

		attempt, err := ArmHoldAtFlush(e)
		if err != nil {
			t.Fatalf("ArmHoldAtFlush: %v", err)
		}
		fh, ok := attempt.(*FlushHold)
		if !ok {
			t.Fatalf("ArmHoldAtFlush returned %T, want *FlushHold", attempt)
		}
		hold.Store(false)
		rel()
		if err := stepW.Wait(); err != nil {
			t.Fatal(err)
		}
		cp, err := fh.Wait(t.Context())
		if err != nil {
			t.Fatalf("FlushHold.Wait: %v", err)
		}
		if app, ok := cp.Applied(); !ok || string(app) != "a1" {
			t.Fatalf("copy applied = (%q, %v), want (a1, true)", app, ok)
		}
		if err := cp.Release(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestFlushHoldWaitVsClose(t *testing.T) {
	t.Run("upfront_copy_after_close", func(t *testing.T) {
		e := openHoldTestEngine(t, vfs.NewMem(), nil)
		attempt, err := ArmHoldAtFlush(e)
		if err != nil {
			t.Fatal(err)
		}
		fh := attempt.(*FlushHold)
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		cp, err := fh.Wait(t.Context())
		if !errors.Is(err, ErrClosed) || cp != nil {
			t.Fatalf("Wait after Close = (%v, %v), want (nil, ErrClosed)", cp, err)
		}
	})

	t.Run("after_flush_fulfilled_before_close", func(t *testing.T) {
		afterEntered := make(chan struct{})
		afterRelease := make(chan struct{})
		afterEnterOnce := sync.OnceFunc(func() { close(afterEntered) })
		afterRelOnce := sync.OnceFunc(func() { close(afterRelease) })
		defer afterRelOnce()
		e := openHoldTestEngine(t, vfs.NewMem(), func(uint64) {
			afterEnterOnce()
			<-afterRelease
		})
		if err := e.Write([]memtable.Op{memtable.Set([]byte("k1"), []byte("v1"))}, []byte("a1"), nil); err != nil {
			t.Fatal(err)
		}
		attempt, err := ArmHoldAtFlush(e)
		if err != nil {
			t.Fatal(err)
		}
		fh := attempt.(*FlushHold)
		var (
			cp      *manifest.Copy
			waitErr error
		)
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				return drainStep(e)
			}
			<-afterEntered
			afterRelOnce()
			if err := e.Close(); err != nil {
				return err
			}
			cp, waitErr = fh.Wait(t.Context())
			return nil
		})
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(waitErr, ErrClosed) || cp != nil {
			t.Fatalf("Wait after Close = (%v, %v), want (nil, ErrClosed)", cp, waitErr)
		}
	})
}

func TestFlushHoldWaitOnFlushError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys, hold, syncErr, entered, rel := testSyncBlockFS()
		defer rel()
		e := openHoldTestEngine(t, fsys, nil)
		defer func() { _ = e.Close() }()

		if err := e.Write([]memtable.Op{memtable.Set([]byte("k1"), []byte("v1"))}, []byte("a1"), nil); err != nil {
			t.Fatal(err)
		}
		wantErr := errors.New("sync boom")
		hold.Store(true)
		attempt, err := ArmHoldAtFlush(e)
		if err != nil {
			t.Fatal(err)
		}
		fh := attempt.(*FlushHold)
		stepW := testworkers.Start(1, func(int) error {
			_ = drainStep(e)
			return nil
		})
		<-entered
		syncErr.Store(&wantErr)
		hold.Store(false)
		rel()
		cp, err := fh.Wait(t.Context())
		if err2 := stepW.Wait(); err2 != nil {
			t.Fatal(err2)
		}
		if !errors.Is(err, wantErr) || cp != nil {
			t.Fatalf("Wait on sync failure = (%v, %v), want (nil, %v)", cp, err, wantErr)
		}
	})
}

func TestFlushHoldWaitCancelRacesWithCompletion(t *testing.T) {
	for _, tc := range []struct {
		name     string
		after    bool
		byMethod bool
	}{
		{"cancel_ctx_while_blocked", false, false},
		{"cancel_ctx_after_fulfill", true, false},
		{"cancel_method_while_blocked", false, true},
		{"cancel_method_after_fulfill", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fsys, hold, _, syncEntered, syncRel := testSyncBlockFS()
				defer syncRel()
				afterEntered := make(chan struct{})
				afterRelease := make(chan struct{})
				afterEnterOnce := sync.OnceFunc(func() { close(afterEntered) })
				afterRelOnce := sync.OnceFunc(func() { close(afterRelease) })
				defer afterRelOnce()
				var afterFn func(uint64)
				if tc.after {
					afterFn = func(uint64) {
						afterEnterOnce()
						<-afterRelease
					}
				}
				e := openHoldTestEngine(t, fsys, afterFn)
				defer func() { _ = e.Close() }()

				if err := e.Write([]memtable.Op{memtable.Set([]byte("k1"), []byte("v1"))}, []byte("a1"), nil); err != nil {
					t.Fatal(err)
				}
				if !tc.after {
					hold.Store(true)
				}
				attempt, err := ArmHoldAtFlush(e)
				if err != nil {
					t.Fatal(err)
				}
				fh := attempt.(*FlushHold)
				stepW := testworkers.Start(1, func(int) error { return drainStep(e) })
				if tc.after {
					<-afterEntered
				} else {
					<-syncEntered
				}

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				waitDone := make(chan struct{})
				var (
					cp      *manifest.Copy
					waitErr error
				)
				ww := testworkers.Start(1, func(int) error {
					cp, waitErr = fh.Wait(ctx)
					close(waitDone)
					return nil
				})
				synctest.Wait()
				if tc.byMethod {
					if err := fh.Cancel(); err != nil {
						t.Fatalf("Cancel: %v", err)
					}
				} else {
					cancel()
				}
				synctest.Wait()
				select {
				case <-waitDone:
				default:
					t.Fatal("FlushHold.Wait did not return promptly on cancel")
				}
				if err := ww.Wait(); err != nil {
					t.Fatal(err)
				}
				wantErr := context.Canceled
				if tc.byMethod {
					wantErr = ErrHoldCanceled
				}
				if !errors.Is(waitErr, wantErr) || cp != nil {
					t.Fatalf("Wait = (%v, %v), want (nil, %v)", cp, waitErr, wantErr)
				}
				hold.Store(false)
				syncRel()
				afterRelOnce()
				if err := stepW.Wait(); err != nil {
					t.Fatal(err)
				}
				if err := e.Write([]memtable.Op{memtable.Set([]byte("k2"), []byte("v2"))}, []byte("a2"), nil); err != nil {
					t.Fatal(err)
				}
				if err := e.Freeze(); err != nil {
					t.Fatal(err)
				}
				if err := drainStep(e); err != nil {
					t.Fatal(err)
				}
				if got := e.dir.HeldBytes(); got != 0 {
					t.Fatalf("HeldBytes = %d after cancel and next flush, want 0", got)
				}
			})
		})
	}
}

func TestFlushHoldCancelPreFulfilledDuringAfterFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		afterEntered := make(chan struct{})
		afterRelease := make(chan struct{})
		afterEnterOnce := sync.OnceFunc(func() { close(afterEntered) })
		afterRelOnce := sync.OnceFunc(func() { close(afterRelease) })
		e := openHoldTestEngine(t, vfs.NewMem(), func(uint64) {
			afterEnterOnce()
			<-afterRelease
		})
		defer func() { _ = e.Close() }()
		defer afterRelOnce()

		if err := e.Write([]memtable.Op{memtable.Set([]byte("k1"), []byte("v1"))}, []byte("a1"), nil); err != nil {
			t.Fatal(err)
		}
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		stepW := testworkers.Start(1, func(int) error { return drainStep(e) })
		<-afterEntered

		// Active is empty, frozen is nil, and reported < seq while AfterFlush runs.
		attempt, err := ArmHoldAtFlush(e)
		if err != nil {
			t.Fatalf("ArmHoldAtFlush: %v", err)
		}
		fh, ok := attempt.(*FlushHold)
		if !ok {
			t.Fatalf("ArmHoldAtFlush returned %T, want *FlushHold", attempt)
		}
		waitDone := make(chan struct{})
		var (
			cp      *manifest.Copy
			waitErr error
		)
		ww := testworkers.Start(1, func(int) error {
			cp, waitErr = fh.Wait(t.Context())
			close(waitDone)
			return nil
		})
		synctest.Wait()
		select {
		case <-waitDone:
			t.Fatal("FlushHold.Wait returned before Cancel while AfterFlush was blocked")
		default:
		}
		if err := fh.Cancel(); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		synctest.Wait()
		select {
		case <-waitDone:
		default:
			t.Fatal("FlushHold.Wait did not return promptly on Cancel during AfterFlush")
		}
		if err := ww.Wait(); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(waitErr, ErrHoldCanceled) || cp != nil {
			t.Fatalf("Wait = (%v, %v), want (nil, ErrHoldCanceled)", cp, waitErr)
		}
		if got := e.dir.HeldBytes(); got != 0 {
			t.Fatalf("HeldBytes = %d after Cancel, want 0", got)
		}
		afterRelOnce()
		if err := stepW.Wait(); err != nil {
			t.Fatal(err)
		}
		if got := e.dir.HeldBytes(); got != 0 {
			t.Fatalf("HeldBytes = %d after AfterFlush finished, want 0", got)
		}
	})
}

func TestHoldSlotFreeDoesNotWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys, hold, _, entered, rel := testSyncBlockFS()
		defer rel()
		f := base.LoadFixed(0)
		f.MemtableSize = 16 << 10
		e, err := Open(Options{
			FS:    fsys,
			Dir:   "kv",
			Fixed: f,
			Group: func([]byte) int { return 0 },
			Clock: clock.Real{},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = e.Close() }()

		if canArm, err := HoldSlotFree(e); err != nil || !canArm {
			t.Fatalf("HoldSlotFree when idle = (%t, %v), want (true, nil)", canArm, err)
		}
		if err := e.Write([]memtable.Op{memtable.Set([]byte("k0"), []byte("v0"))}, []byte("a0"), nil); err != nil {
			t.Fatal(err)
		}
		hold.Store(true)
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		stepW := testworkers.Start(1, func(int) error { return drainStep(e) })
		<-entered

		if canArm, err := HoldSlotFree(e); err != nil || canArm {
			t.Fatalf("HoldSlotFree while flushing (active empty) = (%t, %v), want (false, nil)", canArm, err)
		}
		val := make([]byte, 1000)
		for i := 0; !e.versions.active.m.Full(); i++ {
			if err := e.Write([]memtable.Op{memtable.Set(fmt.Appendf(nil, "k%05d", i+1), val)}, fmt.Appendf(nil, "a%d", i+1), nil); err != nil {
				t.Fatal(err)
			}
		}
		// Must return (false, nil) immediately even when active memtable is full.
		if canArm, err := HoldSlotFree(e); err != nil || canArm {
			t.Fatalf("HoldSlotFree while flushing (active full) = (%t, %v), want (false, nil)", canArm, err)
		}
		hold.Store(false)
		rel()
		if err := stepW.Wait(); err != nil {
			t.Fatal(err)
		}
		if canArm, err := HoldSlotFree(e); err != nil || !canArm {
			t.Fatalf("HoldSlotFree after flush = (%t, %v), want (true, nil)", canArm, err)
		}
	})
}

func TestFlushBusyCancelRunsDeferredFreeze(t *testing.T) {
	t.Run("cancel_runs_deferred_freeze_and_flushes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fsys, hold, _, entered, syncRel := testSyncBlockFS()
			defer syncRel()
			var (
				afterHold atomic.Bool
				wakeCalls atomic.Int32
			)
			afterEntered := make(chan struct{})
			afterRelease := make(chan struct{})
			afterEnterOnce := sync.OnceFunc(func() { close(afterEntered) })
			afterRelOnce := sync.OnceFunc(func() { close(afterRelease) })
			defer afterRelOnce()

			e, err := Open(Options{
				FS:    fsys,
				Dir:   "kv",
				Fixed: base.LoadFixed(0),
				Group: func([]byte) int { return 0 },
				Clock: clock.Real{},
				Wake:  func() { wakeCalls.Add(1) },
				AfterFlush: func(uint64) {
					if afterHold.Load() {
						afterEnterOnce()
						<-afterRelease
					}
				},
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = e.Close() }()

			if err := e.Write([]memtable.Op{memtable.Set([]byte("k1"), []byte("v1"))}, []byte("a1"), nil); err != nil {
				t.Fatal(err)
			}
			hold.Store(true)
			if err := e.Freeze(); err != nil {
				t.Fatal(err)
			}
			stepW := testworkers.Start(1, func(int) error { return drainStep(e) })
			defer func() {
				hold.Store(false)
				syncRel()
				afterRelOnce()
				_ = stepW.Wait()
			}()
			<-entered

			if err := e.Write([]memtable.Op{memtable.Set([]byte("k2"), []byte("v2"))}, []byte("a2"), nil); err != nil {
				t.Fatal(err)
			}
			attempt, err := ArmHoldAtFlush(e)
			if err != nil {
				t.Fatalf("ArmHoldAtFlush: %v", err)
			}
			busy, ok := attempt.(FlushBusy)
			if !ok {
				t.Fatalf("ArmHoldAtFlush returned %T, want FlushBusy", attempt)
			}

			ctx1, cancel1 := context.WithCancel(t.Context())
			defer cancel1()
			ctx2, cancel2 := context.WithCancel(t.Context())
			defer cancel2()
			errCh1 := make(chan error, 1)
			errCh2 := make(chan error, 1)
			w1 := testworkers.Start(1, func(int) error {
				_, err := busy.Wait(ctx1)
				errCh1 <- err
				return nil
			})
			w2 := testworkers.Start(1, func(int) error {
				_, err := busy.Wait(ctx2)
				errCh2 <- err
				return nil
			})
			synctest.Wait()

			// Queue a Freeze while flush 1 occupies frozen and two waiters block.
			if err := e.Freeze(); err != nil {
				t.Fatal(err)
			}
			afterHold.Store(true)
			hold.Store(false)
			syncRel()
			<-afterEntered

			e.versions.mu.Lock()
			frozenBefore := e.versions.frozen
			wantedBefore := e.versions.freezeWanted
			busyBefore := e.versions.holds.busy
			e.versions.mu.Unlock()
			if frozenBefore != nil || !wantedBefore || busyBefore != 2 {
				t.Fatalf("after installFlush: frozen=%v freezeWanted=%t busy=%d, want (nil, true, 2)", frozenBefore, wantedBefore, busyBefore)
			}

			// Canceling only the first waiter keeps the freeze deferred.
			cancel1()
			synctest.Wait()
			if err := w1.Wait(); err != nil {
				t.Fatal(err)
			}
			if err := <-errCh1; !errors.Is(err, context.Canceled) {
				t.Fatalf("waiter 1 err = %v, want context.Canceled", err)
			}
			e.versions.mu.Lock()
			frozenMid := e.versions.frozen
			wantedMid := e.versions.freezeWanted
			busyMid := e.versions.holds.busy
			e.versions.mu.Unlock()
			if frozenMid != nil || !wantedMid || busyMid != 1 {
				t.Fatalf("after waiter 1 cancel: frozen=%v freezeWanted=%t busy=%d, want (nil, true, 1)", frozenMid, wantedMid, busyMid)
			}

			// Canceling the last waiter triggers the deferred freeze and notifies Wake.
			wakesBefore := wakeCalls.Load()
			cancel2()
			synctest.Wait()
			if err := w2.Wait(); err != nil {
				t.Fatal(err)
			}
			if err := <-errCh2; !errors.Is(err, context.Canceled) {
				t.Fatalf("waiter 2 err = %v, want context.Canceled", err)
			}
			e.versions.mu.Lock()
			var frozenSeq uint64
			if e.versions.frozen != nil {
				frozenSeq = e.versions.frozen.m.Last()
			}
			wantedAfter := e.versions.freezeWanted
			busyAfter := e.versions.holds.busy
			e.versions.mu.Unlock()
			if frozenSeq != 2 || wantedAfter || busyAfter != 0 {
				t.Fatalf("after waiter 2 cancel: frozenSeq=%d freezeWanted=%t busy=%d, want (2, false, 0)", frozenSeq, wantedAfter, busyAfter)
			}
			if wakeCalls.Load() <= wakesBefore {
				t.Fatalf("Wake calls did not increase after deferred freeze (before=%d after=%d)", wakesBefore, wakeCalls.Load())
			}

			afterRelOnce()
			if err := stepW.Wait(); err != nil {
				t.Fatal(err)
			}
			if _, durable := e.Batches(); durable != 2 {
				t.Fatalf("durable batch = %d, want 2 after deferred freeze flushed", durable)
			}
		})
	})

	t.Run("close_with_deferred_freeze_does_not_reinsert_mempool", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fsys, hold, _, entered, syncRel := testSyncBlockFS()
			defer syncRel()
			var afterHold atomic.Bool
			afterEntered := make(chan struct{})
			afterRelease := make(chan struct{})
			afterEnterOnce := sync.OnceFunc(func() { close(afterEntered) })
			afterRelOnce := sync.OnceFunc(func() { close(afterRelease) })
			defer afterRelOnce()

			e := openHoldTestEngine(t, fsys, func(uint64) {
				if afterHold.Load() {
					afterEnterOnce()
					<-afterRelease
				}
			})
			defer func() { _ = e.Close() }()

			if err := e.Write([]memtable.Op{memtable.Set([]byte("k1"), []byte("v1"))}, []byte("a1"), nil); err != nil {
				t.Fatal(err)
			}
			hold.Store(true)
			if err := e.Freeze(); err != nil {
				t.Fatal(err)
			}
			stepW := testworkers.Start(1, func(int) error {
				_ = drainStep(e)
				return nil
			})
			defer func() {
				hold.Store(false)
				syncRel()
				afterRelOnce()
				_ = stepW.Wait()
			}()
			<-entered

			if err := e.Write([]memtable.Op{memtable.Set([]byte("k2"), []byte("v2"))}, []byte("a2"), nil); err != nil {
				t.Fatal(err)
			}
			attempt, err := ArmHoldAtFlush(e)
			if err != nil {
				t.Fatalf("ArmHoldAtFlush: %v", err)
			}
			busy := attempt.(FlushBusy)
			errCh := make(chan error, 1)
			w := testworkers.Start(1, func(int) error {
				_, err := busy.Wait(t.Context())
				errCh <- err
				return nil
			})
			synctest.Wait()

			if err := e.Freeze(); err != nil {
				t.Fatal(err)
			}
			afterHold.Store(true)
			hold.Store(false)
			syncRel()
			<-afterEntered

			_ = e.versions.prepareClose()
			synctest.Wait()
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			if err := <-errCh; !errors.Is(err, ErrClosed) {
				t.Fatalf("waiter err = %v, want ErrClosed", err)
			}
			e.versions.mu.Lock()
			frozen := e.versions.frozen
			busyAfter := e.versions.holds.busy
			e.versions.mu.Unlock()
			if frozen != nil || busyAfter != 0 {
				t.Fatalf("after close exit: frozen=%v busy=%d, want (nil, 0)", frozen, busyAfter)
			}
			e.pool.mem.mu.Lock()
			used, entries := e.pool.mem.used, len(e.pool.mem.entries)
			e.pool.mem.mu.Unlock()
			if used != 0 || entries != 0 {
				t.Fatalf("memPool after close exit: used=%d entries=%d, want (0, 0)", used, entries)
			}
			afterRelOnce()
			if err := stepW.Wait(); err != nil {
				t.Fatal(err)
			}
		})
	})
}

func TestFlushBusyWaitHoldsSlotUntilRelease(t *testing.T) {
	runSetup := func(t *testing.T, wakeCalls *atomic.Int32) (*Engine, *atomic.Bool, func(), *testworkers.Calls, func(), string) {
		t.Helper()
		fsys, hold, _, entered, syncRel := testSyncBlockFS()
		f := base.LoadFixed(0)
		f.MemtableSize = 16 << 10
		e, err := Open(Options{
			FS:    fsys,
			Dir:   "kv",
			Fixed: f,
			Group: func([]byte) int { return 0 },
			Clock: clock.Real{},
			Wake:  func() { wakeCalls.Add(1) },
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if err := e.Write([]memtable.Op{memtable.Set([]byte("k0"), []byte("v0"))}, []byte("a0"), nil); err != nil {
			t.Fatal(err)
		}
		hold.Store(true)
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		stepW := testworkers.Start(1, func(int) error { return drainStep(e) })
		<-entered

		val := make([]byte, 1000)
		var lastApplied string
		for i := 1; !e.versions.active.m.Full(); i++ {
			lastApplied = fmt.Sprintf("a%d", i)
			if err := e.Write([]memtable.Op{memtable.Set(fmt.Appendf(nil, "k%05d", i), val)}, []byte(lastApplied), nil); err != nil {
				t.Fatal(err)
			}
		}
		attempt, err := ArmHoldAtFlush(e)
		if err != nil {
			t.Fatalf("ArmHoldAtFlush: %v", err)
		}
		busy, ok := attempt.(FlushBusy)
		if !ok {
			t.Fatalf("ArmHoldAtFlush returned %T, want FlushBusy", attempt)
		}
		var retryRel func()
		var waitErr error
		ww := testworkers.Start(1, func(int) error {
			retryRel, waitErr = busy.Wait(t.Context())
			return nil
		})
		synctest.Wait()

		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		hold.Store(false)
		syncRel()
		if err := stepW.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := ww.Wait(); err != nil {
			t.Fatal(err)
		}
		if waitErr != nil || retryRel == nil {
			t.Fatalf("FlushBusy.Wait = (releaseNonNil=%t, %v), want (true, nil)", retryRel != nil, waitErr)
		}
		e.versions.mu.Lock()
		frozen, wanted, busyCount := e.versions.frozen, e.versions.freezeWanted, e.versions.holds.busy
		e.versions.mu.Unlock()
		if frozen != nil || !wanted || busyCount != 1 {
			t.Fatalf("after FlushBusy.Wait return: frozen=%v freezeWanted=%t busy=%d, want (nil, true, 1)", frozen, wanted, busyCount)
		}
		return e, hold, syncRel, stepW, retryRel, lastApplied
	}

	t.Run("retry_arms_before_release", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var wakeCalls atomic.Int32
			e, hold, syncRel, _, retryRel, lastApplied := runSetup(t, &wakeCalls)
			defer func() {
				hold.Store(false)
				syncRel()
				retryRel()
				_ = e.Close()
			}()

			// Write and Freeze must keep deferred freeze off while retryRel is held.
			if err := e.Write([]memtable.Op{memtable.Set([]byte("k_busy"), []byte("v_busy"))}, []byte(lastApplied), nil); err != nil {
				t.Fatalf("Write while hold slot reserved: %v", err)
			}
			e.versions.mu.Lock()
			frozenAfterWrite := e.versions.frozen
			wantedAfterWrite := e.versions.freezeWanted
			fullAfterWrite := e.versions.active.full
			e.versions.mu.Unlock()
			if frozenAfterWrite != nil || !wantedAfterWrite || !fullAfterWrite {
				t.Fatalf("Write while FlushBusy hold slot was reserved: frozen=%v freezeWanted=%t active.full=%t, want (nil, true, true)", frozenAfterWrite, wantedAfterWrite, fullAfterWrite)
			}
			if err := e.Freeze(); err != nil {
				t.Fatal(err)
			}
			e.versions.mu.Lock()
			frozenAfterFreeze := e.versions.frozen
			e.versions.mu.Unlock()
			if frozenAfterFreeze != nil {
				t.Fatal("Freeze froze active memtable while FlushBusy hold slot was reserved")
			}

			attempt2, err := ArmHoldAtFlush(e)
			if err != nil {
				t.Fatalf("retry ArmHoldAtFlush: %v", err)
			}
			fh, ok := attempt2.(*FlushHold)
			if !ok {
				t.Fatalf("retry ArmHoldAtFlush returned %T, want *FlushHold", attempt2)
			}
			retryRel()
			if err := drainStep(e); err != nil {
				t.Fatal(err)
			}
			cp, err := fh.Wait(t.Context())
			if err != nil {
				t.Fatalf("FlushHold.Wait: %v", err)
			}
			if app, ok := cp.Applied(); !ok || string(app) != lastApplied {
				t.Fatalf("copy applied = (%q, %v), want (%q, true)", app, ok, lastApplied)
			}
			if err := cp.Release(); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("give_up_triggers_deferred_freeze_and_wake", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var wakeCalls atomic.Int32
			e, hold, syncRel, _, retryRel, _ := runSetup(t, &wakeCalls)
			defer func() {
				hold.Store(false)
				syncRel()
				_ = e.Close()
			}()

			wakesBefore := wakeCalls.Load()
			retryRel()
			e.versions.mu.Lock()
			frozen, wanted, busyCount := e.versions.frozen, e.versions.freezeWanted, e.versions.holds.busy
			e.versions.mu.Unlock()
			if frozen == nil || wanted || busyCount != 0 {
				t.Fatalf("after give-up release: frozen=%v freezeWanted=%t busy=%d, want (non-nil, false, 0)", frozen, wanted, busyCount)
			}
			if wakeCalls.Load() <= wakesBefore {
				t.Fatalf("Wake calls did not increase on give-up release (before=%d after=%d)", wakesBefore, wakeCalls.Load())
			}
			if err := drainStep(e); err != nil {
				t.Fatal(err)
			}
			written, durable := e.Batches()
			if durable != written {
				t.Fatalf("durable=%d written=%d after deferred freeze flushed", durable, written)
			}
		})
	})
}
