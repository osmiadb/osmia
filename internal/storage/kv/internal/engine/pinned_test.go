package engine

import (
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// pinnedFixed returns the fixed values of the tests with the limit of the
// memory of the pinned memtables.
func pinnedFixed(limit int64) base.Fixed {
	f := testFixed()
	f.PinnedMemtableMemoryMax = limit
	return f
}

// tempFiles returns the names in the temporary area of fsys, or none when
// there is no temporary area.
func tempFiles(t testing.TB, fsys vfs.FS) []string {
	t.Helper()
	p := path.Join(dir, manifest.TempDir)
	if _, err := fsys.Stat(p); err != nil {
		return nil
	}
	names, err := fsys.List(p)
	if err != nil {
		t.Fatal(err)
	}
	return names
}

// roundOps returns the batch of the round r: it sets 20 of 40 keys to values
// that name the round, and deletes 4 of them. It applies the batch to want.
func roundOps(r int, want map[string]string) []memtable.Op {
	var ops []memtable.Op
	for i := range 20 {
		k := fmt.Sprintf("k%03d", (i*7+r*3)%40)
		if i%5 == 0 {
			ops = append(ops, del(k))
			delete(want, k)
			continue
		}
		v := fmt.Sprintf("round %d value %d", r, i)
		ops = append(ops, set(k, v))
		want[k] = v
	}
	return ops
}

// heldState is a snapshot and the state that it reads.
type heldState struct {
	s    *Snapshot
	want map[string]string
}

// mustCheck fails the test unless the pinned memtables are under the limit,
// the directory holds what the snapshots hold, and each snapshot reads its
// state.
func mustCheck(t *testing.T, e *Engine, held []heldState) {
	t.Helper()
	if err := CheckPinned(e); err != nil {
		t.Fatal(err)
	}
	var open []*Snapshot
	for _, h := range held {
		open = append(open, h.s)
		mustContain(t, h.s, h.want)
	}
	if err := e.checkFiles(open); err != nil {
		t.Fatal(err)
	}
}

// pinStates returns the number of the pinned memtables in memory and the
// number of the moved ones.
func pinStates(e *Engine) (inMem, inFile int) {
	e.versions.mu.Lock()
	defer e.versions.mu.Unlock()
	for _, h := range e.versions.pins.list {
		switch h.state {
		case inMemory:
			inMem++
		case moved:
			inFile++
		case unflushed, moving, dropped:
		}
	}
	return inMem, inFile
}

// TestSnapshotsHeldOverManyFlushesKeepThePinnedMemoryUnderTheLimit holds a
// snapshot of each round over all the later flushes. After each flush, the
// memory of the pinned memtables is not above the limit, the oldest moved to
// files, and each snapshot reads its state (SE-2). After the release of the
// snapshots, the temporary area is empty, and nothing is pinned (SE-5).
func TestSnapshotsHeldOverManyFlushesKeepThePinnedMemoryUnderTheLimit(t *testing.T) {
	mem := vfs.NewMem()
	e := mustOpen(t, options(mem, pinnedFixed(20<<10), nil))
	want := map[string]string{}
	var held []heldState
	maxInMem, maxInFile := 0, 0
	for r := range 30 {
		mustWrite(t, e, "", roundOps(r, want)...)
		held = append(held, heldState{s: mustView(t, e), want: maps.Clone(want)})
		mustFlush(t, e)
		mustCheck(t, e, held)
		inMem, inFile := pinStates(e)
		maxInMem, maxInFile = max(maxInMem, inMem), max(maxInFile, inFile)
		if memory, disk := e.PinnedBytes(); inFile > 0 && disk == 0 || inMem > 0 && memory == 0 {
			t.Fatalf("with %d pinned memtables in memory and %d in files, PinnedBytes = %d, %d", inMem, inFile, memory, disk)
		}
	}
	if maxInMem < 2 || maxInFile < 20 {
		t.Fatalf("at most %d pinned memtables were in memory and %d in files, want 2 and 20 or more", maxInMem, maxInFile)
	}
	for _, h := range held {
		if err := h.s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	mustCheck(t, e, nil)
	if memory, disk := e.PinnedBytes(); memory != 0 || disk != 0 || len(e.versions.pins.list) != 0 {
		t.Fatalf("after the release, PinnedBytes = %d, %d with %d pinned memtables, want none", memory, disk, len(e.versions.pins.list))
	}
	if names := tempFiles(t, mem); len(names) != 0 {
		t.Fatalf("after the release, the temporary area holds %q", names)
	}
}

// pinOne writes a batch of the round r, makes a snapshot, and flushes, so
// that the snapshot pins the flushed memtable.
func pinOne(t *testing.T, e *Engine, r int, want map[string]string) heldState {
	t.Helper()
	mustWrite(t, e, "", roundOps(r, want)...)
	h := heldState{s: mustView(t, e), want: maps.Clone(want)}
	mustFlush(t, e)
	return h
}

// TestTheOldestPinnedMemtableMovesFirst pins three memtables of the same
// size with a limit that holds two. The third flush moves the first one, and
// the other two stay in memory.
func TestTheOldestPinnedMemtableMovesFirst(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), pinnedFixed(1<<30), nil))
	want := map[string]string{}
	held := []heldState{pinOne(t, e, 0, want)}
	size := e.versions.pins.list[0].size
	e.fixed.PinnedMemtableMemoryMax = 2 * size
	held = append(held, pinOne(t, e, 1, want), pinOne(t, e, 2, want))
	mustCheck(t, e, held)
	var states []pinState
	for _, h := range e.versions.pins.list {
		if h.size != size {
			t.Fatalf("the pinned memtables use %d and %d bytes, want the same", h.size, size)
		}
		states = append(states, h.state)
	}
	if !slices.Equal(states, []pinState{moved, inMemory, inMemory}) {
		t.Fatalf("the pinned memtables, from the oldest, are in the states %v, want moved, in memory, in memory", states)
	}
	if memory, _ := e.PinnedBytes(); memory != 2*size {
		t.Fatalf("the pinned memory is %d, want %d", memory, 2*size)
	}
}

// TestAMovedMemtableLeavesTheDiskAtTheCloseOfItsLastSnapshot pins one
// memtable in two snapshots, with no memory for pinned memtables, so that it
// moves. Its file stays while one snapshot holds it, and leaves the disk
// once, at the Close of the second (SE-5).
func TestAMovedMemtableLeavesTheDiskAtTheCloseOfItsLastSnapshot(t *testing.T) {
	fsys := newRemoves(vfs.NewMem())
	e := mustOpen(t, options(fsys, pinnedFixed(0), nil))
	want := map[string]string{}
	mustWrite(t, e, "", roundOps(0, want)...)
	s1, s2 := mustView(t, e), mustView(t, e)
	mustFlush(t, e)
	files := tempFiles(t, fsys)
	if len(files) != 1 {
		t.Fatalf("the temporary area holds %q, want one file", files)
	}
	mustCheck(t, e, []heldState{{s1, want}, {s2, want}})
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}
	mustCheck(t, e, []heldState{{s2, want}})
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	mustCheck(t, e, nil)
	if n := fsys.count(files[0]); n != 1 {
		t.Fatalf("the file of the moved memtable was removed %d times, want once", n)
	}
	if memory, disk := e.PinnedBytes(); memory != 0 || disk != 0 {
		t.Fatalf("PinnedBytes = %d, %d, want 0, 0", memory, disk)
	}
}

// TestCloseRemovesTheFilesOfTheMovedMemtables closes the engine while
// snapshots hold moved memtables. Close removes their files, and the Close
// of a snapshot after it removes nothing.
func TestCloseRemovesTheFilesOfTheMovedMemtables(t *testing.T) {
	fsys := newRemoves(vfs.NewMem())
	e := mustOpen(t, options(fsys, pinnedFixed(0), nil))
	want := map[string]string{}
	var held []heldState
	for r := range 3 {
		held = append(held, pinOne(t, e, r, want))
	}
	files := tempFiles(t, fsys)
	if len(files) != 3 {
		t.Fatalf("the temporary area holds %q, want three files", files)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	for _, h := range held {
		if err := h.s.Close(); !errors.Is(err, ErrClosed) {
			t.Fatalf("the Close of a snapshot after Close = %v, want %v", err, ErrClosed)
		}
	}
	if names := tempFiles(t, fsys); len(names) != 0 {
		t.Fatalf("after Close, the temporary area holds %q", names)
	}
	for _, n := range files {
		if fsys.count(n) != 1 {
			t.Errorf("the file %s was removed %d times, want once", n, fsys.count(n))
		}
	}
}

// TestCloseAndTheCloseOfSnapshotsRemoveEachMovedFileOnce closes the engine
// and the snapshots that hold moved memtables, all at the same time, in
// several rounds. Each file leaves the disk once, and the engine does not
// break.
func TestCloseAndTheCloseOfSnapshotsRemoveEachMovedFileOnce(t *testing.T) {
	const snapshots = 4
	for round := range 20 {
		fsys := newRemoves(vfs.NewMem())
		b := &breaks{}
		e := mustOpen(t, options(fsys, pinnedFixed(0), b))
		want := map[string]string{}
		var open []*Snapshot
		for r := range snapshots {
			mustWrite(t, e, "", roundOps(r, want)...)
			s, err := e.View()
			if err != nil {
				t.Fatal(err)
			}
			open = append(open, s)
			mustFlush(t, e)
		}
		files := tempFiles(t, fsys)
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
		if len(files) != snapshots {
			t.Fatalf("round %d: the temporary area held %q, want %d files", round, files, snapshots)
		}
		for _, n := range files {
			if fsys.count(n) != 1 {
				t.Fatalf("round %d: the file %s was removed %d times, want once", round, n, fsys.count(n))
			}
		}
		if names := tempFiles(t, fsys); len(names) != 0 {
			t.Fatalf("round %d: the files %q stay", round, names)
		}
	}
}

// TestAWalkThatStartedOnTheMemoryEndsOnItWhileItsMemtableMoves walks a
// snapshot, and runs the flush and the move of its memtable from inside the
// walk, at its first key. The walk goes on over the memtable in memory, and
// gives every key. A later walk reads the file, and gives the same keys.
func TestAWalkThatStartedOnTheMemoryEndsOnItWhileItsMemtableMoves(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), pinnedFixed(0), nil))
	want := map[string]string{}
	mustWrite(t, e, "", roundOps(0, want)...)
	s := mustView(t, e)
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	stepped := false
	err := s.Scan(all, func(k, v []byte) error {
		if !stepped {
			stepped = true
			if n := mustSteps(t, e); n != 1 {
				return fmt.Errorf("the walk ran %d steps, want 1", n)
			}
			if _, inFile := pinStates(e); inFile != 1 {
				return errors.New("the step did not move the memtable of the walk")
			}
		}
		got[string(k)] = string(v)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(got, want) {
		t.Fatalf("the walk that the move met gave %v, want %v", got, want)
	}
	mustContain(t, s, want)
}

// TestPinnedBytesCountTheFilesThatOnlyHoldsKeep holds a snapshot, and takes
// the run of its state out of the state. The disk number of PinnedBytes is
// the size of the files of the run until the snapshot closes.
func TestPinnedBytesCountTheFilesThatOnlyHoldsKeep(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	runState(t, e)
	var size int64
	for _, f := range e.versions.state.Files() {
		size += int64(f.Size)
	}
	s := mustView(t, e)
	if memory, disk := e.PinnedBytes(); memory != 0 || disk != 0 {
		t.Fatalf("before the step, PinnedBytes = %d, %d, want 0, 0", memory, disk)
	}
	dropRuns(t, e)
	if memory, disk := e.PinnedBytes(); memory != 0 || disk != size || size == 0 {
		t.Fatalf("PinnedBytes = %d, %d, want 0 and the %d bytes of the run", memory, disk, size)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if memory, disk := e.PinnedBytes(); memory != 0 || disk != 0 {
		t.Fatalf("after the release, PinnedBytes = %d, %d, want 0, 0", memory, disk)
	}
}

// TestAReadOfAChangedByteOfAMovedMemtableBreaksTheEngine changes a byte in
// the middle of the file of a moved memtable, and walks the snapshot that
// holds it. The walk returns corrupted data and no wrong value (SE-6), and
// the owner hears of the break once.
func TestAReadOfAChangedByteOfAMovedMemtableBreaksTheEngine(t *testing.T) {
	mem := vfs.NewMem()
	b := &breaks{}
	e := mustOpen(t, options(mem, pinnedFixed(0), b))
	want := map[string]string{}
	for r := range 4 {
		mustWrite(t, e, "", roundOps(r, want)...)
	}
	s, err := e.View()
	if err != nil {
		t.Fatal(err)
	}
	mustFlush(t, e)
	files := tempFiles(t, mem)
	if len(files) != 1 {
		t.Fatalf("the temporary area holds %q, want one file", files)
	}
	f, err := mem.OpenReadWrite(path.Join(dir, manifest.TempDir, files[0]))
	if err != nil {
		t.Fatal(err)
	}
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	c := make([]byte, 1)
	if _, err := f.ReadAt(c, info.Size()/2); err != nil {
		t.Fatal(err)
	}
	c[0] ^= 0x10
	if _, err := f.WriteAt(c, info.Size()/2); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	err = s.Scan(all, func(k, v []byte) error {
		if want[string(k)] != string(v) {
			return fmt.Errorf("the walk gave the wrong value %q of %q", v, k)
		}
		return nil
	})
	if !errors.Is(err, diskerr.ErrDataCorrupted) || b.count() != 1 {
		t.Fatalf("the walk of a changed file = %v with %d breaks, want corrupted data and one break", err, b.count())
	}
	if !strings.Contains(err.Error(), files[0]) {
		t.Fatalf("the error %v does not name the file %s", err, files[0])
	}
	if cerr := s.Close(); !errors.Is(cerr, err) {
		t.Fatalf("the Close of the snapshot after the break = %v, want the first error", cerr)
	}
	if names := tempFiles(t, mem); len(names) != 1 {
		t.Fatalf("after the break, the temporary area holds %q, want the file that the break keeps (SE-10)", names)
	}
}
