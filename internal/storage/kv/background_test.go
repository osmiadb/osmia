package kv_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// failingFS is a vfs.FS whose Create of a file, and Open of a data file,
// fail while the test turns them on.
type failingFS struct {
	vfstest.HookFS
	create, open atomic.Bool
}

func newFailingFS() *failingFS {
	f := &failingFS{}
	f.HookFS = vfstest.HookFS{
		Base: vfs.NewMem(),
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			if f.create.Load() {
				return nil, syscall.EIO
			}
			return base.Create(name)
		},
		OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
			if f.open.Load() && strings.HasSuffix(name, ".data") {
				return nil, syscall.EIO
			}
			return base.Open(name)
		},
	}
	return f
}

// brokenLog records the errors of the calls of OnBroken.
type brokenLog struct {
	mu   sync.Mutex
	errs []error
}

func (b *brokenLog) on(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.errs = append(b.errs, err)
}

func (b *brokenLog) all() []error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]error(nil), b.errs...)
}

// TestAFailedFlushOfTheStageReportsTheBreak makes the flush of the stage
// fail to create a file. The Flush that waits for it returns the error. The
// stage ends, and the task calls OnBroken with the error: at once in the
// free mode of the executor, at the next step that the test asks for in the
// stepped mode, and at Close at the latest. OnBroken runs once.
func TestAFailedFlushOfTheStageReportsTheBreak(t *testing.T) {
	fsys := newFailingFS()
	var broken brokenLog
	s, _, _ := openOwnedBroken(t, fsys, ownerFixed(), broken.on)
	writeKeys(t, s, 0, 10)
	fsys.create.Store(true)
	err := s.Flush()
	if !errors.Is(err, diskerr.ErrWriteFailed) || !errors.Is(err, syscall.EIO) {
		t.Fatalf("Flush = %v, want the failed write", err)
	}
	if cerr := s.Close(); !errors.Is(cerr, err) {
		t.Errorf("Close = %v, want the first error", cerr)
	}
	if errs := broken.all(); len(errs) != 1 || !errors.Is(errs[0], err) {
		t.Errorf("OnBroken got %v, want the first error once", errs)
	}
}

// TestCloseJoinsTheErrorOfItsOwnExecutor leaves a task on the executor that
// Open made for a store, so that its Close fails, after the store broke.
// Close returns both the error that broke the store and the error of the
// executor.
func TestCloseJoinsTheErrorOfItsOwnExecutor(t *testing.T) {
	fsys := newFailingFS()
	s, err := kv.Open(fsys, "kv", kv.Options{Clock: clock.Real{}, Group: keyspace.Group})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ex := s.Executor()
	left := ex.Register("left", background.Maintenance, func(context.Context) (background.Next, error) {
		return background.Next{}, nil
	}, func(err error) { t.Errorf("the step of the left task failed: %v", err) })
	writeKeys(t, s, 0, 10)
	fsys.create.Store(true)
	broke := s.Flush()
	if !errors.Is(broke, diskerr.ErrWriteFailed) {
		t.Fatalf("Flush = %v, want the failed write", broke)
	}
	cerr := s.Close()
	if !errors.Is(cerr, broke) || !strings.Contains(cerr.Error(), "close the background executor") {
		t.Errorf("Close = %v, want the error that broke the store and the error of the executor", cerr)
	}
	if err := left.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ex.Close(); err != nil {
		t.Fatal(err)
	}
}
