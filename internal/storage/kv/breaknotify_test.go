package kv_test

import (
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// A break in a flush, which runs under the lock of the steps, calls OnFreed
// once, without that lock.
func TestOnFreedRunsWithoutTheLockOfTheStepsOnBreak(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var fail atomic.Bool
		fsys := &vfstest.HookFS{Base: vfs.NewMem(), OnCreate: func(b vfs.FS, name string) (vfs.File, error) {
			f, err := b.Create(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookFile{Base: f, OnSync: func(b vfs.File) error {
				if fail.Load() {
					return errors.New("injected sync failure")
				}
				return b.Sync()
			}}, nil
		}}
		f := poolTestFixed()
		pool := kv.NewPoolWith(f)
		s, err := kv.OpenWith(fsys, "s", kv.Options{Clock: clock.Real{}, Group: func([]byte) int { return 0 }, Pool: pool}, &f)
		if err != nil {
			t.Fatal(err)
		}
		var told atomic.Int64
		pool.OnFreed(func() {
			if s.Broken() == nil {
				return
			}
			told.Add(1)
			// A caller that holds the lock of the steps cannot return
			// from this call.
			if err := kv.RunStorageStep(s); err == nil {
				t.Error("a step ran on the broken store")
			}
		})
		var b kv.Batch
		b.Set([]byte("a"), []byte("1"))
		if err := s.Write(&b); err != nil {
			t.Fatal(err)
		}
		fail.Store(true)
		if err := s.Freeze(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if s.Broken() == nil {
			t.Fatal("the flush did not break the store")
		}
		if n := told.Load(); n != 1 {
			t.Errorf("OnFreed ran %d times for the break, want 1", n)
		}
		_ = s.Close()
		if err := pool.Close(); err != nil {
			t.Error(err)
		}
	})
}
