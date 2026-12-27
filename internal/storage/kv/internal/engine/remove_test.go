package engine

import (
	"errors"
	"fmt"
	"path"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// removes is a vfs.FS that counts the removes of each name.
type removes struct {
	vfstest.HookFS
	mu sync.Mutex
	n  map[string]int
}

func newRemoves(fsys vfs.FS) *removes {
	r := &removes{n: map[string]int{}}
	r.HookFS = vfstest.HookFS{Base: fsys, OnRemove: r.remove}
	return r
}

func (r *removes) remove(fsys vfs.FS, name string) error {
	r.mu.Lock()
	r.n[path.Base(name)]++
	r.mu.Unlock()
	return fsys.Remove(name)
}

func (r *removes) count(name string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n[name]
}

// runState writes a run of several data files, and returns the keys and
// their values.
func runState(t *testing.T, e *Engine) map[string]string {
	t.Helper()
	want := map[string]string{}
	var ops []memtable.Op
	for i := range 60 {
		k, v := fmt.Sprintf("k%03d", i), fmt.Sprintf("value %d", i)
		ops = append(ops, set(k, v))
		want[k] = v
	}
	mustWrite(t, e, "", ops...)
	mustFlush(t, e)
	return want
}

// TestAFileLeavesTheDiskAtTheCloseOfTheLastSnapshotThatHoldsIt holds a run
// in two snapshots, and takes the run out of the state. The files stay on
// the disk, and the snapshots read them, until the second snapshot closes.
// Then the files leave the disk, the engine forgets their readers, and the
// cache of open files closes them. After each call, the directory holds only
// what something keeps (SE-5).
func TestAFileLeavesTheDiskAtTheCloseOfTheLastSnapshotThatHoldsIt(t *testing.T) {
	fsys := newRemoves(vfs.NewMem())
	e := mustOpen(t, options(fsys, testFixed(), nil))
	want := runState(t, e)
	files := dataFiles(t, fsys)
	if len(files) < 2 {
		t.Fatalf("the run has %d data files, want 2 or more", len(files))
	}
	s1, err := e.View()
	if err != nil {
		t.Fatal(err)
	}
	s2, err := e.View()
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, s1, want)
	if len(e.tables.m) == 0 || e.files.Count() == 0 {
		t.Fatal("the reads opened no data file")
	}
	dropRuns(t, e)
	check := func(open ...*Snapshot) {
		t.Helper()
		if err := e.checkFiles(open); err != nil {
			t.Fatal(err)
		}
	}
	check(s1, s2)
	mustContain(t, e, map[string]string{})
	mustContain(t, s2, want)
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}
	check(s2)
	if got := dataFiles(t, fsys); !slices.Equal(got, files) {
		t.Fatalf("after the close of one of two snapshots, the data files are %v, want %v", got, files)
	}
	mustContain(t, s2, want)
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	check()
	if got := dataFiles(t, fsys); len(got) != 0 {
		t.Fatalf("after the close of the last snapshot, the data files %v stay", got)
	}
	for _, n := range files {
		if fsys.count(n) != 1 {
			t.Errorf("the data file %s was removed %d times, want once", n, fsys.count(n))
		}
	}
	if len(e.tables.m) != 0 || e.files.Count() != 0 {
		t.Fatalf("after the files left the disk, the engine keeps %d readers and %d open files", len(e.tables.m), e.files.Count())
	}
}

// TestAStepRemovesTheFilesThatNoSnapshotHolds takes a run out of the state
// with no snapshot open. The files leave the disk before the step returns.
func TestAStepRemovesTheFilesThatNoSnapshotHolds(t *testing.T) {
	fsys := newRemoves(vfs.NewMem())
	e := mustOpen(t, options(fsys, testFixed(), nil))
	want := runState(t, e)
	mustContain(t, e, want)
	files := dataFiles(t, fsys)
	dropRuns(t, e)
	if got := dataFiles(t, fsys); len(got) != 0 {
		t.Fatalf("after the step, the data files %v stay", got)
	}
	if err := e.checkFiles(nil); err != nil {
		t.Fatal(err)
	}
	for _, n := range files {
		if fsys.count(n) != 1 {
			t.Errorf("the data file %s was removed %d times, want once", n, fsys.count(n))
		}
	}
}

// TestCloseAndTheCloseOfSnapshotsRemoveEachFileOnce closes the engine and
// the snapshots that hold the files of a run that left the state, all at
// the same time, in several rounds. Each file leaves the disk once, and the
// engine does not break.
func TestCloseAndTheCloseOfSnapshotsRemoveEachFileOnce(t *testing.T) {
	const snapshots = 4
	for round := range 20 {
		fsys := newRemoves(vfs.NewMem())
		b := &breaks{}
		e := mustOpen(t, options(fsys, testFixed(), b))
		runState(t, e)
		files := dataFiles(t, fsys)
		var open []*Snapshot
		for range snapshots {
			s, err := e.View()
			if err != nil {
				t.Fatal(err)
			}
			open = append(open, s)
		}
		dropRuns(t, e)
		err := testworkers.Start(snapshots+1, func(i int) error {
			if i == snapshots {
				return e.Close()
			}
			if err := open[i].Close(); err != nil && !errors.Is(err, ErrClosed) {
				return err
			}
			return nil
		}).Wait()
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if b.count() != 0 {
			t.Fatalf("round %d: the engine broke: %v", round, b.first)
		}
		for _, n := range files {
			if fsys.count(n) != 1 {
				t.Fatalf("round %d: the data file %s was removed %d times, want once", round, n, fsys.count(n))
			}
		}
		if got := dataFiles(t, fsys); len(got) != 0 {
			t.Fatalf("round %d: the data files %v stay", round, got)
		}
	}
}

// TestViewAndFreezeDoNotWaitOnRemoveWhileCloseWaits holds a VFS Remove during
// obsolete file deletion and checks that opening a KV snapshot view and
// freezing a memtable both complete immediately, while Close waits until
// Remove is released.
func TestViewAndFreezeDoNotWaitOnRemoveWhileCloseWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var target string
		var enteredOnce bool
		entered := make(chan struct{})
		release := make(chan struct{})
		var removed atomic.Int64
		hfs := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnRemove: func(baseFS vfs.FS, name string) error {
				baseName := path.Base(name)
				mu.Lock()
				match := target != "" && baseName == target && !enteredOnce
				if match {
					enteredOnce = true
				}
				mu.Unlock()
				if match {
					close(entered)
					<-release
					removed.Add(1)
				}
				return baseFS.Remove(name)
			},
		}
		e := mustOpen(t, options(hfs, testFixed(), nil))
		runState(t, e)
		files := dataFiles(t, hfs)
		if len(files) == 0 {
			t.Fatal("the run wrote no data files")
		}
		s, err := e.View()
		if err != nil {
			t.Fatal(err)
		}
		dropRuns(t, e)

		mu.Lock()
		target = files[0]
		mu.Unlock()

		snapDone := make(chan error, 1)
		go func() { snapDone <- s.Close() }()
		<-entered
		synctest.Wait()

		// Opening a snapshot view and freezing a memtable must not wait on Remove.
		v, err := e.View()
		if err != nil {
			t.Fatalf("View while Remove blocked: %v", err)
		}
		if err := e.Write([]memtable.Op{set("new", "value")}, nil, nil); err != nil {
			t.Fatalf("Write while Remove blocked: %v", err)
		}
		if err := e.Freeze(); err != nil {
			t.Fatalf("Freeze while Remove blocked: %v", err)
		}
		if e.versions.frozen == nil {
			t.Fatal("Freeze did not freeze the active memtable")
		}
		if err := v.Close(); err != nil {
			t.Fatalf("Close of new view while Remove blocked: %v", err)
		}

		// Engine.Close must wait until the in-flight Remove finishes.
		closeDone := make(chan error, 1)
		go func() { closeDone <- e.Close() }()
		synctest.Wait()
		select {
		case err := <-closeDone:
			t.Fatalf("Engine.Close returned (%v) while Remove was still blocked", err)
		default:
		}

		close(release)
		if err := <-snapDone; err != nil {
			t.Fatalf("Snapshot.Close: %v", err)
		}
		if err := <-closeDone; err != nil {
			t.Fatalf("Engine.Close: %v", err)
		}
		if got := removed.Load(); got != 1 {
			t.Fatalf("removed %s %d times, want once", files[0], got)
		}
		if got := dataFiles(t, hfs); len(got) != 1 {
			t.Fatalf("data files after Close = %v, want only the flushed file", got)
		}
	})
}
