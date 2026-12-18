package engine

import (
	"errors"
	"fmt"
	"path"
	"slices"
	"sync"
	"testing"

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
