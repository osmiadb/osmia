//go:build osmiatest

package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

type pausedBacklogEnv struct {
	pool     *kv.Pool
	g        *gate.Gate
	s        *kv.EngineStore
	ex       *background.Executor
	clk      *clock.Virtual
	entered  chan struct{}
	release  func()
	renErr   *atomic.Pointer[error]
	brokenCh chan error
}

// stagePausedBacklog enables small thresholds (ValueFileSizeTarget = 64 KiB,
// backlog slack = 512 KiB, MemtableSize = 12 KiB, MemtableLimit = 128 KiB),
// writes enough large-value overwrites that the next level-0 merge pushes
// unreferenced bytes past referenced + 512 KiB, fills the pool with small
// inline writes (so RowFlush writes no value file), and pauses RowValueBacklog
// inside HookFS.OnRename on the rewritten ".value" file while pool.HasRoom(0)
// is false and writers wait behind the delayed flush.
func stagePausedBacklog(t *testing.T) *pausedBacklogEnv {
	t.Helper()
	useSmallThresholds(t)
	clk := clock.NewVirtual(clock.Real{})
	start := clk.Freeze().Now
	ex := backgroundtest.New(t, clk)
	pool := kv.NewPool(kv.PoolOptions{
		MemoryBudget: 128 << 20,
		Budget:       memlimit.NewBudget(128 << 20),
	})
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Errorf("Pool.Close: %v", err)
		}
	})
	g := gate.New(gate.Config{Memory: pool})
	t.Cleanup(g.Close)

	var (
		pauseRename atomic.Bool
		renErr      atomic.Pointer[error]
	)
	entered := make(chan struct{})
	releaseCh := make(chan struct{})
	enterOnce := sync.OnceFunc(func() { close(entered) })
	relOnce := sync.OnceFunc(func() { close(releaseCh) })
	t.Cleanup(relOnce)

	fsys := &vfstest.HookFS{
		Base: vfs.NewMem(),
		OnRename: func(base vfs.FS, oldname, newname string) error {
			if pauseRename.Load() && strings.HasSuffix(newname, ".value") {
				enterOnce()
				<-releaseCh
				if p := renErr.Load(); p != nil {
					return *p
				}
			}
			return base.Rename(oldname, newname)
		},
	}
	brokenCh := make(chan error, 1)
	tl := kv.LiveTimeline{
		ID:     kv.TimelineID{1},
		Now:    func() time.Duration { return max(0, clk.Now().Sub(start)) },
		WakeAt: func(rem time.Duration) time.Time { return clk.Now().Add(max(0, rem)) },
	}
	s, err := kv.Open(fsys, "s", kv.Options{
		Clock:        clk,
		Timeline:     tl,
		Group:        func([]byte) int { return 1 },
		MemoryBudget: 128 << 20,
		Pool:         pool,
		Executor:     ex,
		OnBroken: func(err error) {
			select {
			case brokenCh <- err:
			default:
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	// Round 0 writes a/0000 (kept live forever in vf1) plus a/0001..a/0063
	// (64 KiB total). Rounds 1..11 overwrite a/0001..a/0063 so that after the
	// merge triggered by the next flush, unref > ref + 512 KiB while vf1
	// remains partly live.
	const numKeys = 64
	const valSize = 1024
	for round := range 12 {
		var b kv.Batch
		payload := bytes.Repeat([]byte{byte('a' + round)}, valSize)
		startKey := 1
		if round == 0 {
			startKey = 0
		}
		for k := startKey; k < numKeys; k++ {
			b.Set(fmt.Appendf(nil, "a/%04d", k), payload)
		}
		if err := s.Write(&b); err != nil {
			t.Fatal(err)
		}
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	// Pause the next ".value" rename (from RowValueBacklog, since inline
	// writes below < 256 B LargeValueThreshold create no value file).
	pauseRename.Store(true)
	inline := bytes.Repeat([]byte("i"), 100)
	for i := 0; pool.HasRoom(0); i++ {
		var b kv.Batch
		b.Set(fmt.Appendf(nil, "inline/%05d", i), inline)
		if err := s.Write(&b); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			if err := s.Freeze(); err != nil {
				t.Fatal(err)
			}
		}
	}
	<-entered
	synctest.Wait()
	if pool.HasRoom(0) {
		t.Fatal("expected pool.HasRoom(0) == false while RowValueBacklog delays flush")
	}
	return &pausedBacklogEnv{
		pool:     pool,
		g:        g,
		s:        s,
		ex:       ex,
		clk:      clk,
		entered:  entered,
		release:  relOnce,
		renErr:   &renErr,
		brokenCh: brokenCh,
	}
}

func isClosedCh(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// maxWakeups is the most wake-ups of one writer of
// TestValueBacklogGateWakeups: one for the flush of each of the two memtables
// that hold the room of the Pool, the frozen one and the active one. With no
// unapplied byte, the gate opens after each flush, also when the Pool has no
// room after it, so the writer may wake and be refused once.
const maxWakeups = 2

// refusedAfterWakeups returns an error when the gate refused the writer id
// after it woke the writer maxWakeups times. The writer then ends, so that it
// does not wait on a channel that the test reads no more.
func refusedAfterWakeups(id int, wakeups int64) error {
	if wakeups >= maxWakeups {
		return fmt.Errorf("writer %d: the gate refused it after %d wake-ups, want at most %d", id, wakeups, maxWakeups)
	}
	return nil
}

// checkWakeups checks that the writer id woke at most maxWakeups times, and
// retried at most once more than it woke.
func checkWakeups(t *testing.T, id int, retries, wakeups int64) {
	t.Helper()
	if wakeups > maxWakeups || retries > wakeups+1 {
		t.Fatalf("writer %d: retries = %d, wakeups = %d, want wakeups <= %d and retries <= wakeups + 1", id, retries, wakeups, maxWakeups)
	}
}

// TestValueBacklogGateWakeups verifies that while writers wait at
// journal/gate.Gate behind a flush delayed by RowValueBacklog, every wake-up
// path wakes each writer promptly, at most maxWakeups times.
func TestValueBacklogGateWakeups(t *testing.T) {
	const writers = 2

	t.Run("backlog_clear_and_flush", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env := stagePausedBacklog(t)
			var retries, wakeups [writers]atomic.Int64
			ready := make(chan struct{}, writers)
			calls := testworkers.Start(writers, func(id int) error {
				for {
					full, rejected := env.g.Take(64).Get()
					if !rejected {
						env.g.Applied(64)
						return nil
					}
					if err := refusedAfterWakeups(id, wakeups[id].Load()); err != nil {
						return err
					}
					retries[id].Add(1)
					env.g.Press()
					ready <- struct{}{}
					<-full.Opened
					wakeups[id].Add(1)
				}
			})
			for range writers {
				<-ready
			}
			synctest.Wait()
			if env.pool.HasRoom(0) {
				t.Fatal("pool opened before RowValueBacklog finished")
			}
			env.release()
			if err := calls.Wait(); err != nil {
				t.Fatal(err)
			}
			for id := range writers {
				checkWakeups(t, id, retries[id].Load(), wakeups[id].Load())
			}
			if err := env.s.Close(); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("ctx_cancel", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env := stagePausedBacklog(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var retries, wakeups [writers]atomic.Int64
			var observedOpened atomic.Pointer[<-chan struct{}]
			ready := make(chan struct{}, writers)
			calls := testworkers.Start(writers, func(id int) error {
				for {
					if err := ctx.Err(); err != nil {
						return err
					}
					full, rejected := env.g.Take(64).Get()
					if !rejected {
						env.g.Applied(64)
						return nil
					}
					ch := full.Opened
					observedOpened.CompareAndSwap(nil, &ch)
					if err := refusedAfterWakeups(id, wakeups[id].Load()); err != nil {
						return err
					}
					retries[id].Add(1)
					env.g.Press()
					woke := make(chan struct{}, 2)
					stop := context.AfterFunc(ctx, func() {
						wakeups[id].Add(1)
						woke <- struct{}{}
					})
					var wg sync.WaitGroup
					wg.Go(func() {
						<-full.Opened
						woke <- struct{}{}
					})
					ready <- struct{}{}
					<-woke
					stop()
					// Wait for the opened waiter after the test releases pause (or closes gate).
					if err := ctx.Err(); err != nil {
						defer wg.Wait()
						return err
					}
					wg.Wait()
					wakeups[id].Add(1)
				}
			})
			for range writers {
				<-ready
			}
			synctest.Wait()
			cancel()
			synctest.Wait()
			if p := observedOpened.Load(); p == nil || isClosedCh(*p) {
				t.Fatal("expected full.Opened to remain open when ctx canceled while RowValueBacklog is paused")
			}
			// Release pause so the helper goroutine waiting on full.Opened exits cleanly.
			env.release()
			if err := calls.Wait(); !errors.Is(err, context.Canceled) {
				t.Fatalf("writer err = %v, want context.Canceled", err)
			}
			for id := range writers {
				checkWakeups(t, id, retries[id].Load(), wakeups[id].Load())
			}
			if err := env.s.Close(); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("store_close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env := stagePausedBacklog(t)
			var retries, wakeups [writers]atomic.Int64
			ready := make(chan struct{}, writers)
			calls := testworkers.Start(writers, func(id int) error {
				for {
					full, rejected := env.g.Take(64).Get()
					if !rejected {
						env.g.Applied(64)
						return nil
					}
					if err := refusedAfterWakeups(id, wakeups[id].Load()); err != nil {
						return err
					}
					retries[id].Add(1)
					env.g.Press()
					ready <- struct{}{}
					<-full.Opened
					wakeups[id].Add(1)
				}
			})
			for range writers {
				<-ready
			}
			synctest.Wait()
			closeCalls := testworkers.Start(1, func(int) error {
				return env.s.Close()
			})
			synctest.Wait()
			env.release()
			if err := closeCalls.Wait(); err != nil {
				t.Fatal(err)
			}
			if err := calls.Wait(); err != nil {
				t.Fatal(err)
			}
			if !env.pool.HasRoom(0) {
				t.Fatal("pool.HasRoom(0) remained false after store close")
			}
			for id := range writers {
				checkWakeups(t, id, retries[id].Load(), wakeups[id].Load())
			}
		})
	})

	t.Run("broken_engine_io_error", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env := stagePausedBacklog(t)
			var retries, wakeups [writers]atomic.Int64
			ready := make(chan struct{}, writers)
			calls := testworkers.Start(writers, func(id int) error {
				for {
					full, rejected := env.g.Take(64).Get()
					if !rejected {
						env.g.Applied(64)
						return nil
					}
					if err := refusedAfterWakeups(id, wakeups[id].Load()); err != nil {
						return err
					}
					retries[id].Add(1)
					env.g.Press()
					ready <- struct{}{}
					<-full.Opened
					wakeups[id].Add(1)
				}
			})
			for range writers {
				<-ready
			}
			synctest.Wait()
			wantErr := errors.New("injected value-file rename failure")
			env.renErr.Store(&wantErr)
			env.release()
			if err := calls.Wait(); err != nil {
				t.Fatal(err)
			}
			env.ex.RunUntilQuiet()
			if err := <-env.brokenCh; !errors.Is(err, wantErr) {
				t.Fatalf("OnBroken err = %v, want %v", err, wantErr)
			}
			if !env.pool.HasRoom(1 << 40) {
				t.Fatal("pool.HasRoom remained false after store broke")
			}
			for id := range writers {
				checkWakeups(t, id, retries[id].Load(), wakeups[id].Load())
			}
		})
	})
}
