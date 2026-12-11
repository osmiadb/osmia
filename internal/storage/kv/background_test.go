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
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// failingFS is a vfs.FS whose Create of a file, and Open of a data file,
// fail while the test turns them on.
type failingFS struct {
	vfs.FS
	create, open atomic.Bool
}

func (f *failingFS) Create(name string) (vfs.File, error) {
	if f.create.Load() {
		return nil, syscall.EIO
	}
	return f.FS.Create(name)
}

func (f *failingFS) Open(name string) (vfs.File, error) {
	if f.open.Load() && strings.HasSuffix(name, ".data") {
		return nil, syscall.EIO
	}
	return f.FS.Open(name)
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

// openOnExecutor opens the store in the directory "kv" on fsys with the
// fixed values of ownerFixed, on a Virtual clock that stands, and on an
// executor of backgroundtest. It closes the store at the end of the test,
// unless the test closed it, and expects any error of that Close.
func openOnExecutor(t *testing.T, fsys vfs.FS, onBroken func(error)) (*kv.EngineStore, *background.Executor, *clock.Virtual) {
	t.Helper()
	v := clock.NewVirtual(clock.Real{})
	v.Freeze()
	ex := backgroundtest.New(t, v)
	f := ownerFixed()
	s, err := kv.OpenWith(fsys, "kv", kv.Options{OnBroken: onBroken, Clock: v, Group: keyspace.Group, Executor: ex}, &f)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, ex, v
}

// TestAFailedFlushOfTheStageReportsTheBreak makes the flush of the stage
// fail to create a file. The Flush that waits for it returns the error. The
// stage ends, and the task calls OnBroken with the error: at once in the
// free mode of the executor, at the next step that the test asks for in the
// stepped mode, and at Close at the latest. OnBroken runs once.
func TestAFailedFlushOfTheStageReportsTheBreak(t *testing.T) {
	fsys := &failingFS{FS: vfs.NewMem()}
	var broken brokenLog
	s, _, _ := openOnExecutor(t, fsys, broken.on)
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
	fsys := &failingFS{FS: vfs.NewMem()}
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
