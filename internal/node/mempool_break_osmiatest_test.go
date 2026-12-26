//go:build osmiatest

package node

import (
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// Every break of a store of the Pool wakes the writers that wait at the gate
// for memtable room, whatever call or step breaks the store.
func TestEveryStoreBreakOpensTheGate(t *testing.T) {
	nop := func(_, _ []byte) error { return nil }
	type scene struct {
		s    *kv.EngineStore
		view kv.View
		copy *kv.DurableCopy
		hold *kv.FrozenHold
	}
	for _, row := range []struct {
		name string
		// hold arms a flush hold before the break.
		hold bool
		// breaks makes the call that reaches the failing disk.
		breaks func(t *testing.T, sc scene) error
	}{
		{name: "scan of a view", breaks: func(_ *testing.T, sc scene) error {
			return sc.view.Scan([]byte("a"), nil, nop)
		}},
		{name: "scan of a cursor", breaks: func(t *testing.T, sc scene) error {
			c, err := sc.view.Cursor()
			if err != nil {
				t.Fatal(err)
			}
			return errors.Join(c.Scan([]byte("a"), nil, nop), c.Close())
		}},
		{name: "release of a durable copy", breaks: func(_ *testing.T, sc scene) error {
			return sc.copy.Release()
		}},
		{name: "cancel of a flush hold", hold: true, breaks: func(_ *testing.T, sc scene) error {
			return sc.hold.Cancel()
		}},
		{name: "flush of the stage", breaks: func(_ *testing.T, sc scene) error {
			return sc.s.Freeze()
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var fail atomic.Bool
				var limit atomic.Int64
				limit.Store(1 << 40)
				pool := kv.NewPoolWithLimit(0, limit.Load)
				g := gate.New(gate.Config{Memory: pool})
				s, err := kv.OpenWithMemtableSize(failingDiskFS(&fail), "s", kv.Options{
					Clock: clock.Real{},
					Group: func([]byte) int { return 0 },
					Pool:  pool,
				}, 32<<10)
				if err != nil {
					t.Fatal(err)
				}
				put := func(i int) {
					var b kv.Batch
					for k := range 20 {
						b.Set(fmt.Appendf(nil, "k%03d", k), []byte(strings.Repeat(fmt.Sprint(i%10), 100)))
					}
					if err := s.Write(&b); err != nil {
						t.Fatal(err)
					}
				}
				flush := func() {
					if err := s.Flush(); err != nil {
						t.Fatal(err)
					}
				}
				sc := scene{s: s}
				put(0)
				flush()
				if sc.copy, err = s.HoldDurable(); err != nil {
					t.Fatal(err)
				}
				if row.hold {
					put(1)
					attempt, err := s.FreezeHold()
					if err != nil {
						t.Fatal(err)
					}
					sc.hold = attempt.(*kv.FrozenHold)
					synctest.Wait()
					if err := sc.copy.Release(); err != nil {
						t.Fatal(err)
					}
				}
				// The merges replace the files of the copy, the view, and
				// the hold.
				for i := range 40 {
					put(i)
					flush()
				}
				synctest.Wait()
				if sc.view, err = s.View(); err != nil {
					t.Fatal(err)
				}
				put(5) // the memtables hold bytes
				limit.Store(1)
				full, rejected := g.Take(1).Get()
				if !rejected {
					t.Fatal("the gate has room")
				}
				synctest.Wait()
				select {
				case <-full.Opened:
					t.Fatal("the gate opened before the break")
				default:
				}
				fail.Store(true)
				// The error of the call is the injected failure, or nil for
				// the freeze, whose flush fails.
				_ = row.breaks(t, sc)
				synctest.Wait()
				if s.Broken() == nil {
					t.Error("the call did not break the store")
				}
				select {
				case <-full.Opened:
				default:
					t.Error("the writer still waits after the store broke")
				}
				_ = sc.view.Close()
				_ = s.Close()
				if err := pool.Close(); err != nil {
					t.Error(err)
				}
				g.Close()
			})
		})
	}
}

// failingDiskFS returns a file system in memory that fails each read, sync,
// and removal while fail is true.
func failingDiskFS(fail *atomic.Bool) vfs.FS {
	injected := errors.New("injected disk failure")
	hook := func(f vfs.File, err error) (vfs.File, error) {
		if err != nil {
			return nil, err
		}
		return &vfstest.HookFile{Base: f,
			OnReadAt: func(b vfs.File, p []byte, off int64) (int, error) {
				if fail.Load() {
					return 0, injected
				}
				return b.ReadAt(p, off)
			},
			OnSync: func(b vfs.File) error {
				if fail.Load() {
					return injected
				}
				return b.Sync()
			},
		}, nil
	}
	return &vfstest.HookFS{Base: vfs.NewMem(),
		OnOpen:   func(b vfs.FS, name string) (vfs.File, error) { return hook(b.Open(name)) },
		OnCreate: func(b vfs.FS, name string) (vfs.File, error) { return hook(b.Create(name)) },
		OnRemove: func(b vfs.FS, name string) error {
			if fail.Load() {
				return injected
			}
			return b.Remove(name)
		},
	}
}
