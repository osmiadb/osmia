package node

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func TestOpenSavesUptimeAndClosePolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		mem := vfs.NewMem()
		tmpPath := filepath.Clean(filepath.Join("data", uptime.FileName+".tmp"))
		var watchTmp atomic.Bool
		var tmpCreates atomic.Int32
		fsys := &vfstest.HookFS{
			Base: mem,
			OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
				if watchTmp.Load() && filepath.Clean(name) == tmpPath {
					tmpCreates.Add(1)
				}
				return base.Create(name)
			},
		}
		h, _, _ := testHalter()
		n, err := Open(withExecutor(t, Options{FS: fsys, Dir: "data", Clock: clk, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}

		// Open persists <data-dir>/uptime right after startup.
		uptimePath := filepath.Join("data", uptime.FileName)
		if _, err := mem.Stat(uptimePath); err != nil {
			t.Fatalf("uptime file missing after Open: %v", err)
		}
		tr0, err := uptime.Open(mem, "data", clk, false)
		if err != nil {
			t.Fatalf("uptime file invalid after Open: %v", err)
		}
		if got := tr0.Now(); got != 0 {
			t.Fatalf("persisted uptime after Open = %s, want 0", got)
		}

		// Unclean Close(ctx, false) must not create uptime.tmp or persist uptime.
		if _, err := clk.Advance(30 * time.Second); err != nil {
			t.Fatal(err)
		}
		watchTmp.Store(true)
		if err := n.Close(t.Context(), false); err != nil {
			t.Fatalf("unclean close: %v", err)
		}
		watchTmp.Store(false)
		if got := tmpCreates.Load(); got != 0 {
			t.Fatalf("Close(ctx, false) created uptime.tmp %d times, want 0", got)
		}
		trAfterUnclean, err := uptime.Open(mem, "data", clk, false)
		if err != nil {
			t.Fatalf("read uptime after unclean close: %v", err)
		}
		if got := trAfterUnclean.Now(); got != 0 {
			t.Fatalf("persisted uptime after Close(ctx, false) = %s, want 0", got)
		}

		// Clean Close(ctx, true) persists uptime even below SaveInterval,
		// including time elapsed after the checkpoint's pre-flush save.
		var advanceOnCheckpoint atomic.Bool
		var advanced atomic.Bool
		fsys2 := &vfstest.HookFS{
			Base: mem,
			OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
				if advanceOnCheckpoint.Load() && filepath.Clean(name) == tmpPath && advanced.CompareAndSwap(false, true) {
					if _, err := clk.Advance(5 * time.Second); err != nil {
						return nil, err
					}
				}
				return base.Create(name)
			},
		}
		n2, err := Open(withExecutor(t, Options{FS: fsys2, Dir: "data", Clock: clk, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("reopen node: %v", err)
		}
		if _, err := clk.Advance(30 * time.Second); err != nil {
			t.Fatal(err)
		}
		advanceOnCheckpoint.Store(true)
		if err := n2.Close(t.Context(), true); err != nil {
			t.Fatalf("clean close: %v", err)
		}
		trAfterClean, err := uptime.Open(mem, "data", clk, false)
		if err != nil {
			t.Fatalf("read uptime after clean close: %v", err)
		}
		if got := trAfterClean.Now(); got != 35*time.Second {
			t.Fatalf("persisted uptime after Close(ctx, true) = %s, want 35s", got)
		}
	})
}

func TestPeriodicUptimeSaveWithoutCheckpointAndErrorStopsNode(t *testing.T) {
	t.Run("persists", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			mem := vfs.NewMem()
			var stopped atomic.Pointer[error]
			stop := func(_ context.Context, err error) error {
				stopped.CompareAndSwap(nil, &err)
				return err
			}
			n, err := Open(withExecutor(t, Options{FS: mem, Dir: "data", Clock: clk, Stop: stop}))
			if err != nil {
				t.Fatalf("open node: %v", err)
			}

			backgroundtest.RunFor(t, n.o.Executor, clk, uptime.SaveInterval+5*time.Second)
			if errp := stopped.Load(); errp != nil {
				t.Fatalf("unexpected stop: %v", *errp)
			}
			if n.global.saved != 0 {
				t.Fatalf("expected no shard checkpoint, global saved LSN = %d", n.global.saved)
			}

			// Verify persisted uptime before any Close.
			onDisk, err := uptime.Open(mem, "data", clk, false)
			if err != nil {
				t.Fatalf("read persisted uptime while node open: %v", err)
			}
			if got := onDisk.Now(); got < uptime.SaveInterval {
				t.Fatalf("persisted uptime before close = %s, want >= %s", got, uptime.SaveInterval)
			}

			// Close without saving uptime and verify reopen retains the periodic save.
			if err := n.Close(t.Context(), false); err != nil {
				t.Fatalf("unclean close: %v", err)
			}
			reopened, err := Open(withExecutor(t, Options{FS: mem, Dir: "data", Clock: clk, Stop: stop}))
			if err != nil {
				t.Fatalf("reopen node: %v", err)
			}
			if got := reopened.uptime.Now(); got < uptime.SaveInterval {
				t.Fatalf("reopened uptime = %s, want >= %s", got, uptime.SaveInterval)
			}
			if err := reopened.Close(t.Context(), false); err != nil {
				t.Fatalf("close reopened node: %v", err)
			}
		})
	})

	t.Run("error_stops", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			mem := vfs.NewMem()
			tmpPath := filepath.Clean(filepath.Join("data", uptime.FileName+".tmp"))
			var failTmp atomic.Bool
			fsys := &vfstest.HookFS{
				Base: mem,
				OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
					if failTmp.Load() && filepath.Clean(name) == tmpPath {
						return nil, syscall.ENOSPC
					}
					return base.Create(name)
				},
			}
			var stopped atomic.Pointer[error]
			stop := func(_ context.Context, err error) error {
				stopped.CompareAndSwap(nil, &err)
				return err
			}
			n, err := Open(withExecutor(t, Options{FS: fsys, Dir: "data", Clock: clk, Stop: stop}))
			if err != nil {
				t.Fatalf("open node: %v", err)
			}
			failTmp.Store(true)
			backgroundtest.RunFor(t, n.o.Executor, clk, uptime.SaveInterval+5*time.Second)
			errp := stopped.Load()
			if errp == nil || !errors.Is(*errp, diskerr.ErrWriteFailed) {
				t.Fatalf("stop error = %v, want wrapping diskerr.ErrWriteFailed", errp)
			}
			if err := n.Close(t.Context(), false); err != nil {
				t.Fatalf("unclean close: %v", err)
			}
		})
	})
}
