package kv_test

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// Wake-up 5: a store of the Pool that breaks (injected flush I/O error) or
// closes calls OnFreed and makes HasRoom return true from the first break on
// so the memory gate opens immediately and never hangs.
func TestMemoryGateWakeOnStoreBreakAndClose(t *testing.T) {
	t.Run("break_on_flush_io_error", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := poolTestFixed()
			f.MemtableSize = 16 << 10
			limit := f.MemtableSize
			pool := kv.NewPoolWithMemtables(f, func() int64 { return limit })
			t.Cleanup(func() { _ = pool.Close() })
			g := gate.New(gate.Config{Memory: pool})
			t.Cleanup(g.Close)

			var holdSync atomic.Bool
			var syncErr atomic.Pointer[error]
			entered := make(chan struct{})
			release := make(chan struct{})
			enterOnce := sync.OnceFunc(func() { close(entered) })
			relOnce := sync.OnceFunc(func() { close(release) })
			defer relOnce()

			fsys := &vfstest.HookFS{
				Base: vfs.NewMem(),
				OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
					file, err := base.Create(name)
					if err != nil {
						return nil, err
					}
					return &vfstest.HookFile{Base: file, OnSync: func(base vfs.File) error {
						if holdSync.Load() {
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
			ex, clk := sharedExecutor(t)
			broken := make(chan error, 1)
			s, err := kv.OpenWith(fsys, "s", kv.Options{
				Clock:    clk,
				Group:    func([]byte) int { return 0 },
				Pool:     pool,
				Executor: ex,
				OnBroken: func(err error) {
					select {
					case broken <- err:
					default:
					}
				},
			}, &f)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()

			val := bytes.Repeat([]byte("x"), 2048)
			holdSync.Store(true)
			for i := 0; pool.HasRoom(0); i++ {
				var b kv.Batch
				b.Set(fmt.Appendf(nil, "k%04d", i), val)
				if err := s.Write(&b); err != nil {
					t.Fatal(err)
				}
			}
			if pool.MakeRoom(0) {
				t.Fatal("MakeRoom reported room while pool is full")
			}
			<-entered

			full, ok := g.Take(1).Get()
			if !ok {
				t.Fatal("Take unexpectedly succeeded while pool is full")
			}
			select {
			case <-full.Opened:
				t.Fatal("Opened closed while flush was blocked")
			default:
			}

			wantErr := errors.New("injected flush sync failure")
			syncErr.Store(&wantErr)
			holdSync.Store(false)
			relOnce()
			synctest.Wait()
			select {
			case <-full.Opened:
			default:
				t.Fatal("Opened did not close immediately when store broke")
			}
			if !pool.HasRoom(1 << 40) {
				t.Fatal("HasRoom returned false after store broke")
			}
			ex.RunUntilQuiet()
			if err := <-broken; !errors.Is(err, wantErr) {
				t.Fatalf("OnBroken err = %v, want %v", err, wantErr)
			}
		})
	})

	t.Run("store_close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := poolTestFixed()
			f.MemtableSize = 16 << 10
			pool := kv.NewPoolWithMemtables(f, func() int64 { return f.MemtableSize })
			t.Cleanup(func() { _ = pool.Close() })
			g := gate.New(gate.Config{Memory: pool})
			t.Cleanup(g.Close)

			ex, clk := sharedExecutor(t)
			s, err := kv.OpenWith(vfs.NewMem(), "s", kv.Options{
				Clock:    clk,
				Group:    func([]byte) int { return 0 },
				Pool:     pool,
				Executor: ex,
			}, &f)
			if err != nil {
				t.Fatal(err)
			}
			val := bytes.Repeat([]byte("y"), 2048)
			for i := 0; pool.HasRoom(0); i++ {
				var b kv.Batch
				b.Set(fmt.Appendf(nil, "k%04d", i), val)
				if err := s.Write(&b); err != nil {
					t.Fatal(err)
				}
			}
			full, ok := g.Take(1).Get()
			if !ok {
				t.Fatal("Take unexpectedly succeeded while pool is full")
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-full.Opened:
			default:
				t.Fatal("Opened did not close after store closed")
			}
			if !pool.HasRoom(0) {
				t.Fatal("HasRoom returned false after store closed")
			}
		})
	})
}

// TestReplayWithPoolBoundsMemory exercises gate.Replay against a real kv.Pool
// under both tagged and race builds using at most 32 MiB of entries.
func TestReplayWithPoolBoundsMemory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			limit    = int64(2 << 20)
			entryLen = 64 << 10
			entries  = 160 // 10 MiB total (<= 32 MiB)
		)
		f := poolTestFixed()
		f.MemtableSize = 1 << 20
		pool := kv.NewPoolWithMemtables(f, func() int64 { return limit })
		t.Cleanup(func() { _ = pool.Close() })
		ex, clk := sharedExecutor(t)
		s := openPooled(t, vfs.NewMem(), "s", pool, ex, clk, &f, nil)
		replay := gate.NewReplay(pool, logentry.LSN(entries))
		defer replay.Close()

		payload := bytes.Repeat([]byte("r"), entryLen)
		var peak int64
		for i := range entries {
			if err := replay.Wait(t.Context(), logentry.LSN(i+1), s.Broken); err != nil {
				t.Fatal(err)
			}
			var b kv.Batch
			b.Set(fmt.Appendf(nil, "k%05d", i), payload)
			if err := s.Write(&b); err != nil {
				t.Fatal(err)
			}
			peak = max(peak, pool.Stats().MemtableBytes)
		}
		// One batch can cross the limit before the next Wait freezes and flushes.
		maxAllowed := limit + int64(entryLen) + 64<<10
		if peak > maxAllowed {
			t.Fatalf("peak memtable bytes = %d, want <= %d", peak, maxAllowed)
		}
		// Verify MakeRoom + OnFreed also wake concurrent replay cleanly.
		var wErr error
		w := testworkers.Start(1, func(int) error {
			wErr = replay.Wait(t.Context(), logentry.LSN(entries), s.Broken)
			return nil
		})
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if wErr != nil {
			t.Fatal(wErr)
		}
	})
}
