package manifest

import (
	"errors"
	"io"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// TestAHoldKeepsTheFilesOfItsStateUntilTheLastRelease holds a state twice,
// and drops its files in later switches. The files stay until the last
// release, which removes them before it returns.
func TestAHoldKeepsTheFilesOfItsStateUntilTheLastRelease(t *testing.T) {
	mem := vfs.NewMem()
	d := mustOpen(t, mem)
	defer mustClose(t, d)
	e := newEngine(d, 10)
	e.mustStep(t, change{data: 2, values: 1})
	held := e.state
	h1, err := d.Hold(held)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := d.Hold(held)
	if err != nil {
		t.Fatal(err)
	}
	dropped := held.Files()
	var names []base.FileName
	for _, f := range dropped {
		names = append(names, f.Name)
	}
	e.mustStep(t, change{data: 1, drop: names[:1]})
	e.mustStep(t, change{drop: names[1:]})
	for _, f := range dropped {
		if _, err := mem.Stat(d.Path(f.Name)); err != nil {
			t.Errorf("the held file %s left the disk: %v", f.Name, err)
		}
	}
	if err := h1.Release(); err != nil {
		t.Fatal(err)
	}
	for _, f := range dropped {
		if _, err := mem.Stat(d.Path(f.Name)); err != nil {
			t.Errorf("the file %s that a second hold keeps left the disk: %v", f.Name, err)
		}
	}
	if err := h2.Release(); err != nil {
		t.Fatal(err)
	}
	if got := list(t, mem, "kv"); !slices.Equal(got, namesOf(e.state)) {
		t.Errorf("after the last release, the directory has %v, want %v", got, namesOf(e.state))
	}
	if err := h2.Release(); err != nil {
		t.Errorf("a second release = %v, want nil", err)
	}
}

func TestAHoldOfAStateThatNothingKeepsIsADefect(t *testing.T) {
	fsys, b := newDisk(vfs.NewMem())
	d, err := Open(fsys, "kv")
	if err != nil {
		t.Fatal(err)
	}
	e := newEngine(d, 11)
	old := e.state
	e.mustStep(t, change{data: 1})
	if _, err := d.Hold(old); err == nil || errors.Is(err, diskerr.ErrWriteFailed) || errors.Is(err, diskerr.ErrDataCorrupted) || b.count() != 1 {
		t.Fatalf("Hold of a released state = %v with %d breaks, want a defect", err, b.count())
	}
	if err := d.Close(); !errors.Is(err, fsys.Err()) {
		t.Errorf("Close after the break = %v, want the first error", err)
	}
}

// TestACopyHoldsTheDurableState checks the manifest and the files of a copy,
// and that its files stay until its release, across later switches.
func TestACopyHoldsTheDurableState(t *testing.T) {
	mem := vfs.NewMem()
	d := mustOpen(t, mem)
	defer mustClose(t, d)
	e := newEngine(d, 12)
	e.mustStep(t, change{data: 2, values: 1, applied: "copy"})
	c, err := d.HoldCopy()
	if err != nil {
		t.Fatal(err)
	}
	s, err := Decode(c.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	sameState(t, "the state of the copy", s, e.state)
	if !slices.Equal(c.Files, e.state.Files()) {
		t.Errorf("the copy has the files %v, want %v", c.Files, e.state.Files())
	}
	var names []base.FileName
	for _, f := range c.Files {
		names = append(names, f.Name)
	}
	e.mustStep(t, change{data: 1, drop: names})
	for _, f := range c.Files {
		info, err := mem.Stat(d.Path(f.Name))
		if err != nil || uint64(info.Size()) != f.Size {
			t.Errorf("the file %s of the copy is %v, %v, want %d bytes", f.Name, info, err, f.Size)
		}
	}
	if err := c.Release(); err != nil {
		t.Fatal(err)
	}
	if got := list(t, mem, "kv"); !slices.Equal(got, namesOf(e.state)) {
		t.Errorf("after the release, the directory has %v, want %v", got, namesOf(e.state))
	}
}

// TestBetweenTheDurableSwitchAndTheSwapBothStatesHold takes holds in the
// function of the swap: a copy holds the new durable state, and the state
// that the caller still has in memory can still be held.
func TestBetweenTheDurableSwitchAndTheSwapBothStatesHold(t *testing.T) {
	mem := vfs.NewMem()
	d := mustOpen(t, mem)
	defer mustClose(t, d)
	e := newEngine(d, 13)
	e.mustStep(t, change{data: 1})
	old := e.state
	next, news := mustNext(t, e, change{data: 1, drop: dataNames(old)})
	var h *Hold
	var c *Copy
	err := d.Switch(next, news, func() {
		var err error
		if c, err = d.HoldCopy(); err != nil {
			t.Error(err)
		}
		if h, err = d.Hold(e.state); err != nil {
			t.Error(err)
		}
		e.state = next
	})
	if err != nil || h == nil || c == nil {
		t.Fatal(err)
	}
	if s, err := Decode(c.Manifest); err != nil || s.Generation() != next.Generation() {
		t.Errorf("the copy in the swap has the generation %v, %v, want %d", s, err, next.Generation())
	}
	if _, err := mem.Stat(d.Path(dataNames(old)[0])); err != nil {
		t.Errorf("the hold in the swap did not keep the file of the old state: %v", err)
	}
	if err := errors.Join(h.Release(), c.Release()); err != nil {
		t.Fatal(err)
	}
	if got := list(t, mem, "kv"); !slices.Equal(got, namesOf(next)) {
		t.Errorf("after the releases, the directory has %v, want %v", got, namesOf(next))
	}
}

// TestCloseReleasesEachHold closes a Dir with holds that keep files that the
// state dropped. Close removes the files once, and a later release does
// nothing.
func TestCloseReleasesEachHold(t *testing.T) {
	ffs := newFaultFS(vfs.NewMem())
	d := mustOpen(t, ffs)
	e := newEngine(d, 14)
	e.mustStep(t, change{data: 2, values: 1})
	h, err := d.Hold(e.state)
	if err != nil {
		t.Fatal(err)
	}
	c, err := d.HoldCopy()
	if err != nil {
		t.Fatal(err)
	}
	dropped := dataNames(e.state)
	e.mustStep(t, change{drop: dropped})
	start := len(ffs.record())
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	want := []string{"remove " + d.Path(dropped[0]), "remove " + d.Path(dropped[1]), "unlock kv/" + LockName}
	if got := ffs.record()[start:]; !slices.Equal(got, want) {
		t.Errorf("Close made the operations %v, want %v", got, want)
	}
	if err := errors.Join(h.Release(), c.Release()); err != nil {
		t.Errorf("a release after Close = %v, want nil", err)
	}
	if len(ffs.record()) != start+len(want) {
		t.Errorf("a release after Close reached the disk: %v", ffs.record()[start+len(want):])
	}
	if _, err := d.Hold(e.state); !errors.Is(err, ErrClosed) {
		t.Errorf("Hold after Close = %v, want ErrClosed", err)
	}
	if _, err := d.HoldCopy(); !errors.Is(err, ErrClosed) {
		t.Errorf("HoldCopy after Close = %v, want ErrClosed", err)
	}
	if _, err := d.CreateTemp(); !errors.Is(err, ErrClosed) {
		t.Errorf("CreateTemp after Close = %v, want ErrClosed", err)
	}
	if _, err := d.TempPath(); !errors.Is(err, ErrClosed) {
		t.Errorf("TempPath after Close = %v, want ErrClosed", err)
	}
	if err := d.Switch(e.state, nil, func() {}); !errors.Is(err, ErrClosed) {
		t.Errorf("Switch after Close = %v, want ErrClosed", err)
	}
	if err := d.Close(); !errors.Is(err, ErrClosed) {
		t.Errorf("a second Close = %v, want ErrClosed", err)
	}
	mustClose(t, mustOpen(t, ffs))
}

// TestCloseAndReleasesAtOnceRemoveEachFileOnce runs the releases of many
// holds and Close at the same time, as Store.Close and View.Close can race.
// Each file that only the holds kept leaves the disk once, and nothing
// fails.
func TestCloseAndReleasesAtOnceRemoveEachFileOnce(t *testing.T) {
	for round := range 20 {
		ffs := newFaultFS(vfs.NewMem())
		d := mustOpen(t, ffs)
		e := newEngine(d, uint64(100+round))
		var holds []*Hold
		var dropped []base.FileName
		for range 4 {
			e.mustStep(t, change{data: 2})
			h, err := d.Hold(e.state)
			if err != nil {
				t.Fatal(err)
			}
			holds = append(holds, h, mustHold(t, d, e.state))
			names := dataNames(e.state)
			e.mustStep(t, change{drop: names})
			dropped = append(dropped, names...)
		}
		final := e.state
		start := len(ffs.record())
		w := testworkers.Start(len(holds)+1, func(i int) error {
			if i == len(holds) {
				return d.Close()
			}
			return holds[i].Release()
		})
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		removes := map[string]int{}
		for _, o := range ffs.record()[start:] {
			if p, ok := strings.CutPrefix(o, "remove "); ok {
				removes[p]++
			}
		}
		for _, n := range dropped {
			if removes[d.Path(n)] != 1 {
				t.Fatalf("round %d: the file %s left the disk %d times, want once", round, n, removes[d.Path(n)])
			}
		}
		if len(removes) != len(dropped) {
			t.Fatalf("round %d: the releases and Close removed %v, want only the %d dropped files", round, removes, len(dropped))
		}
		if got := list(t, ffs, "kv"); !slices.Equal(got, namesOf(final)) {
			t.Fatalf("round %d: the directory has %v, want %v", round, got, namesOf(final))
		}
	}
}

func mustHold(t *testing.T, d *Dir, s *State) *Hold {
	t.Helper()
	h, err := d.Hold(s)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// TestABrokenFSRemovesNothing breaks the FS while holds keep dropped files.
// Each later call returns the first error, and no remove reaches the disk.
func TestABrokenFSRemovesNothing(t *testing.T) {
	ffs := newFaultFS(vfs.NewMem())
	fsys, _ := newDisk(ffs)
	d, err := Open(fsys, "kv")
	if err != nil {
		t.Fatal(err)
	}
	e := newEngine(d, 15)
	e.mustStep(t, change{data: 2})
	h1, h2 := mustHold(t, d, e.state), mustHold(t, d, e.state)
	e.mustStep(t, change{drop: dataNames(e.state)})
	first := fsys.Fail(diskerr.Corrupted(errors.New("a bad checksum")))
	start := len(ffs.record())
	if err := h1.Release(); !errors.Is(err, first) {
		t.Errorf("a release that keeps the files = %v, want the first error", err)
	}
	if err := h2.Release(); !errors.Is(err, first) {
		t.Errorf("the last release = %v, want the first error", err)
	}
	if _, err := d.Hold(e.state); !errors.Is(err, first) {
		t.Errorf("Hold = %v, want the first error", err)
	}
	if _, err := d.HoldCopy(); !errors.Is(err, first) {
		t.Errorf("HoldCopy = %v, want the first error", err)
	}
	if _, _, err := e.next(change{data: 1}); !errors.Is(err, first) {
		t.Errorf("a new file = %v, want the first error", err)
	}
	if err := d.Switch(e.state, nil, func() {}); !errors.Is(err, first) {
		t.Errorf("Switch = %v, want the first error", err)
	}
	if err := d.Close(); !errors.Is(err, first) {
		t.Errorf("Close = %v, want the first error", err)
	}
	if got := ffs.record()[start:]; !slices.Equal(got, []string{"unlock kv/" + LockName}) {
		t.Errorf("after the break, the calls made %v, want only the release of the lock", got)
	}
}

// TestOnRemoveNamesEachFileOnceBeforeItLeavesTheDisk drops files in a
// switch, in a Release, and at Close, and checks that the function of
// SetOnRemove names each file once, while the file is still on the disk.
func TestOnRemoveNamesEachFileOnceBeforeItLeavesTheDisk(t *testing.T) {
	mem := vfs.NewMem()
	d := mustOpen(t, mem)
	var named []base.FileName
	d.SetOnRemove(func(n base.FileName) error {
		if _, err := mem.Stat(d.Path(n)); err != nil {
			t.Errorf("the file %s is not on the disk when the Dir names it: %v", n, err)
		}
		named = append(named, n)
		return nil
	})
	e := newEngine(d, 12)
	e.mustStep(t, change{data: 2, values: 1})
	first := e.state.Files()
	h, err := d.Hold(e.state)
	if err != nil {
		t.Fatal(err)
	}
	e.mustStep(t, change{data: 1, drop: []base.FileName{first[0].Name}})
	if len(named) != 0 {
		t.Fatalf("a switch that drops a held file named %v, want none", named)
	}
	if err := h.Release(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(named, []base.FileName{first[0].Name}) {
		t.Fatalf("the release named %v, want %v", named, first[0].Name)
	}
	named = nil
	e.mustStep(t, change{drop: []base.FileName{first[1].Name}})
	if !slices.Equal(named, []base.FileName{first[1].Name}) {
		t.Fatalf("the switch named %v, want %v", named, first[1].Name)
	}
	named = nil
	last := e.state
	h, err = d.Hold(last)
	if err != nil {
		t.Fatal(err)
	}
	e.mustStep(t, change{data: 1, drop: []base.FileName{first[2].Name}})
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(named, []base.FileName{first[2].Name}) {
		t.Fatalf("Close named %v, want %v, which only the hold kept", named, first[2].Name)
	}
	if err := h.Release(); err != nil {
		t.Fatalf("Release after Close = %v, want nil", err)
	}
}

// TestAnErrorOfOnRemoveKeepsTheFile breaks the FS in the function of
// SetOnRemove. The Dir does not remove the file, removes nothing after it,
// and returns the error.
func TestAnErrorOfOnRemoveKeepsTheFile(t *testing.T) {
	mem := vfs.NewMem()
	fsys, b := newDisk(mem)
	d, err := Open(fsys, "kv")
	if err != nil {
		t.Fatal(err)
	}
	e := newEngine(d, 13)
	e.mustStep(t, change{data: 2})
	files := e.state.Files()
	h, err := d.Hold(e.state)
	if err != nil {
		t.Fatal(err)
	}
	e.mustStep(t, change{drop: []base.FileName{files[0].Name, files[1].Name}})
	failure := diskerr.Corrupted(errors.New("the close of an open file failed"))
	calls := 0
	d.SetOnRemove(func(base.FileName) error {
		calls++
		return fsys.Fail(failure)
	})
	if err := h.Release(); !errors.Is(err, failure) || calls != 1 || b.count() != 1 {
		t.Fatalf("Release = %v after %d calls and %d breaks, want the failure after 1 call and 1 break", err, calls, b.count())
	}
	for _, f := range files {
		if _, err := mem.Stat(d.Path(f.Name)); err != nil {
			t.Errorf("the file %s left the disk after the failure: %v", f.Name, err)
		}
	}
	if err := d.Close(); !errors.Is(err, failure) {
		t.Errorf("Close after the break = %v, want the first error", err)
	}
}

// TestABreakBetweenTwoFilesNamesNoMoreFiles breaks the FS after the Dir
// removes the first of two files, as another operation can. The Dir does not
// name the second file to the function of SetOnRemove, and keeps it.
func TestABreakBetweenTwoFilesNamesNoMoreFiles(t *testing.T) {
	mem := vfs.NewMem()
	fsys, _ := newDisk(mem)
	d, err := Open(fsys, "kv")
	if err != nil {
		t.Fatal(err)
	}
	e := newEngine(d, 16)
	e.mustStep(t, change{data: 2})
	files := e.state.Files()
	h := mustHold(t, d, e.state)
	e.mustStep(t, change{drop: dataNames(e.state)})
	var named []base.FileName
	d.SetOnRemove(func(n base.FileName) error {
		named = append(named, n)
		return nil
	})
	failure := diskerr.Corrupted(errors.New("a bad checksum"))
	d.afterRemove = func() { _ = fsys.Fail(failure) }
	if err := h.Release(); !errors.Is(err, failure) {
		t.Errorf("Release = %v, want the failure", err)
	}
	if len(named) != 1 {
		t.Fatalf("the Dir named %v, want only the file that it removed before the break", named)
	}
	for _, f := range files {
		_, err := mem.Stat(d.Path(f.Name))
		if removed := errors.Is(err, fs.ErrNotExist); removed != (f.Name == named[0]) {
			t.Errorf("the file %s: Stat = %v, want only %s gone", f.Name, err, named[0])
		}
	}
	if err := d.Close(); !errors.Is(err, failure) {
		t.Errorf("Close after the break = %v, want the first error", err)
	}
}

// removeGate blocks a single VFS Remove matching target until release closes.
type removeGate struct {
	mu          sync.Mutex
	target      string
	entered     chan struct{}
	enteredOnce bool
	release     chan struct{}
	removes     map[string]int
}

func newRemoveGate(target string) *removeGate {
	return &removeGate{
		target:  target,
		entered: make(chan struct{}),
		release: make(chan struct{}),
		removes: map[string]int{},
	}
}

func (g *removeGate) hook(baseFS vfs.FS, name string) error {
	baseName := filepath.Base(name)
	g.mu.Lock()
	match := baseName == g.target && !g.enteredOnce
	if match {
		g.enteredOnce = true
	}
	g.mu.Unlock()
	if match {
		close(g.entered)
		<-g.release
	}
	g.mu.Lock()
	g.removes[baseName]++
	g.mu.Unlock()
	return baseFS.Remove(name)
}

func (g *removeGate) count(name string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.removes[name]
}

// TestRemoveRunsOutsideLockAndCloseWaits verifies that VFS Remove and
// SetOnRemove run without Dir.mu held, that Switch waits for an overlapping
// name still being removed, and that Close waits until every removal ends.
func TestRemoveRunsOutsideLockAndCloseWaits(t *testing.T) {
	t.Run("release", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			mem := vfs.NewMem()
			hfs := &vfstest.HookFS{Base: mem}
			d := mustOpen(t, hfs)
			e := newEngine(d, 201)
			e.mustStep(t, change{data: 1})
			dropped := dataNames(e.state)[0]
			h := mustHold(t, d, e.state)
			e.mustStep(t, change{drop: []base.FileName{dropped}})

			onRemoveChecked := false
			d.SetOnRemove(func(n base.FileName) error {
				if n != dropped {
					t.Errorf("onRemove named %s, want %s", n, dropped)
				}
				// Holding Dir.mu across onRemove would deadlock here.
				_ = d.HeldBytes()
				onRemoveChecked = true
				return nil
			})

			gate := newRemoveGate(dropped.String())
			hfs.OnRemove = gate.hook

			relDone := make(chan error, 1)
			go func() { relDone <- h.Release() }()
			<-gate.entered
			synctest.Wait()

			// Holds and copies must proceed while Remove is blocked.
			hCur := mustHold(t, d, d.Current())
			cp, err := d.HoldCopy()
			if err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(hCur.Release(), cp.Release()); err != nil {
				t.Fatal(err)
			}

			// Close must wait until the in-flight Remove completes.
			closeDone := make(chan error, 1)
			go func() { closeDone <- d.Close() }()
			synctest.Wait()
			select {
			case err := <-closeDone:
				t.Fatalf("Close returned (%v) while Remove was still blocked", err)
			default:
			}

			close(gate.release)
			if err := <-relDone; err != nil {
				t.Fatal(err)
			}
			if err := <-closeDone; err != nil {
				t.Fatal(err)
			}
			if !onRemoveChecked {
				t.Fatal("onRemove was not called")
			}
			if got := gate.count(dropped.String()); got != 1 {
				t.Fatalf("removed %s %d times, want once", dropped, got)
			}
			if len(d.removing) != 0 {
				t.Fatalf("removing still holds %v after Close", d.removing)
			}
		})
	})

	t.Run("switch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			mem := vfs.NewMem()
			hfs := &vfstest.HookFS{Base: mem}
			d := mustOpen(t, hfs)
			e := newEngine(d, 202)
			e.mustStep(t, change{data: 1})
			oldGen := e.state.Generation()
			dropped := dataNames(e.state)[0]
			gate := newRemoveGate(dropped.String())
			hfs.OnRemove = gate.hook

			swDone := make(chan error, 1)
			go func() { swDone <- e.step(change{drop: []base.FileName{dropped}}) }()
			<-gate.entered
			synctest.Wait()

			hCur := mustHold(t, d, d.Current())
			cp, err := d.HoldCopy()
			if err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(hCur.Release(), cp.Release()); err != nil {
				t.Fatal(err)
			}

			close(gate.release)
			if err := <-swDone; err != nil {
				t.Fatal(err)
			}
			if got := gate.count(Name(oldGen)); got != 1 {
				t.Fatalf("removed manifest %s %d times, want once", Name(oldGen), got)
			}
			if got := gate.count(dropped.String()); got != 1 {
				t.Fatalf("removed %s %d times, want once", dropped, got)
			}
			if len(d.removing) != 0 {
				t.Fatalf("removing still holds %v after Switch", d.removing)
			}
			mustClose(t, d)
		})
	})

	t.Run("switch waits for same name in removing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			mem := vfs.NewMem()
			hfs := &vfstest.HookFS{Base: mem}
			d := mustOpen(t, hfs)
			e := newEngine(d, 203)
			e.mustStep(t, change{data: 1})
			oldFile := e.state.Runs(0)[0].Files()[0]
			h := mustHold(t, d, e.state)
			e.mustStep(t, change{drop: []base.FileName{oldFile.Name}})

			// Prepare a new temp file whose content-addressed name matches oldFile.Name.
			payload := make([]byte, oldFile.Size)
			w, err := d.CreateTemp()
			if err != nil {
				t.Fatal(err)
			}
			if err := w.Write(payload); err != nil {
				t.Fatal(err)
			}
			if err := w.Sync(); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			run := mustRun(t, []base.Slice{{File: oldFile.Name, Range: base.Range{Lower: []byte("a"), Upper: base.NoUpper()}}}, oldFile)
			b := e.state.Edit()
			b.SetRuns(0, []*Run{run})
			next := mustBuild(t, b)
			news := []NewFile{{Temp: w.Name(), Name: oldFile.Name}}

			gate := newRemoveGate(oldFile.Name.String())
			hfs.OnRemove = gate.hook

			relDone := make(chan error, 1)
			go func() { relDone <- h.Release() }()
			<-gate.entered
			synctest.Wait()

			swDone := make(chan error, 1)
			go func() { swDone <- d.Switch(next, news, func() { e.state = next }) }()
			synctest.Wait()
			select {
			case err := <-swDone:
				t.Fatalf("Switch returned (%v) while %s was still being removed", err, oldFile.Name)
			default:
			}

			// Unrelated reads of Dir.mu must still proceed while Switch waits.
			cp, err := d.HoldCopy()
			if err != nil {
				t.Fatal(err)
			}
			if err := cp.Release(); err != nil {
				t.Fatal(err)
			}

			close(gate.release)
			if err := <-relDone; err != nil {
				t.Fatal(err)
			}
			if err := <-swDone; err != nil {
				t.Fatal(err)
			}
			if _, err := mem.Stat(d.Path(oldFile.Name)); err != nil {
				t.Fatalf("recreated file %s missing after Switch: %v", oldFile.Name, err)
			}
			if got := gate.count(oldFile.Name.String()); got != 1 {
				t.Fatalf("removed %s %d times, want once", oldFile.Name, got)
			}
			if len(d.removing) != 0 {
				t.Fatalf("removing still holds %v", d.removing)
			}
			mustClose(t, d)
		})
	})
}

// TestCloseAndReleaseConcurrentWithHeldRemove forces Close to overlap with a
// Release blocked inside VFS Remove, checking that each file is removed once
// and that the lock file is released only after every Remove returns.
func TestCloseAndReleaseConcurrentWithHeldRemove(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		var gate *removeGate
		var f0Removed atomic.Bool
		var unlockAfterRemove bool
		hfs := &vfstest.HookFS{
			Base: mem,
			OnRemove: func(baseFS vfs.FS, name string) error {
				if gate == nil {
					return baseFS.Remove(name)
				}
				err := gate.hook(baseFS, name)
				if filepath.Base(name) == gate.target {
					f0Removed.Store(true)
				}
				return err
			},
			OnLock: func(baseFS vfs.FS, name string) (io.Closer, error) {
				c, err := baseFS.Lock(name)
				if err != nil {
					return nil, err
				}
				return closeFunc(func() error {
					unlockAfterRemove = f0Removed.Load()
					return c.Close()
				}), nil
			},
		}
		d := mustOpen(t, hfs)
		e := newEngine(d, 204)
		e.mustStep(t, change{data: 1})
		f0 := dataNames(e.state)[0]
		h0 := mustHold(t, d, e.state)
		e.mustStep(t, change{data: 1, drop: []base.FileName{f0}})
		f1 := dataNames(e.state)[0]
		mustHold(t, d, e.state)
		e.mustStep(t, change{drop: []base.FileName{f1}})

		gate = newRemoveGate(f0.String())

		relDone := make(chan error, 1)
		go func() { relDone <- h0.Release() }()
		<-gate.entered
		synctest.Wait()

		closeDone := make(chan error, 1)
		go func() { closeDone <- d.Close() }()
		synctest.Wait()

		// Close removed f1 on its own while still waiting for f0's Remove.
		if got := gate.count(f1.String()); got != 1 {
			t.Fatalf("Close removed %s %d times before releasing %s, want once", f1, got, f0)
		}
		select {
		case err := <-closeDone:
			t.Fatalf("Close returned (%v) before %s finished removing", err, f0)
		default:
		}

		close(gate.release)
		if err := <-relDone; err != nil {
			t.Fatal(err)
		}
		if err := <-closeDone; err != nil {
			t.Fatal(err)
		}
		if !unlockAfterRemove {
			t.Fatal("lock file was released before Remove finished")
		}
		for _, n := range []base.FileName{f0, f1} {
			if got := gate.count(n.String()); got != 1 {
				t.Errorf("removed %s %d times, want once", n, got)
			}
		}
		if len(d.removing) != 0 {
			t.Fatalf("removing still holds %v after Close", d.removing)
		}
	})
}

type closeFunc func() error

func (f closeFunc) Close() error { return f() }

// TestRemoveErrorStopsFurtherRemovalsAndDrainsRemoving checks that errors from
// SetOnRemove, VFS Remove, or a concurrent FS break stop further removals and
// clear removing so Close never hangs.
func TestRemoveErrorStopsFurtherRemovalsAndDrainsRemoving(t *testing.T) {
	t.Run("onRemove error without breaking FS", func(t *testing.T) {
		mem := vfs.NewMem()
		d := mustOpen(t, mem)
		e := newEngine(d, 301)
		e.mustStep(t, change{data: 2})
		files := e.state.Files()
		h := mustHold(t, d, e.state)
		e.mustStep(t, change{drop: []base.FileName{files[0].Name, files[1].Name}})

		errStop := errors.New("onRemove stop")
		calls := 0
		d.SetOnRemove(func(base.FileName) error {
			calls++
			return errStop
		})
		if err := h.Release(); !errors.Is(err, errStop) || calls != 1 {
			t.Fatalf("Release = %v after %d calls, want errStop after 1 call", err, calls)
		}
		for _, f := range files {
			if _, err := mem.Stat(d.Path(f.Name)); err != nil {
				t.Errorf("file %s left disk after onRemove error: %v", f.Name, err)
			}
		}
		if len(d.removing) != 0 {
			t.Fatalf("removing still holds %v after onRemove error", d.removing)
		}
		mustClose(t, d)
	})

	t.Run("vfs remove error", func(t *testing.T) {
		mem := vfs.NewMem()
		hfs := &vfstest.HookFS{Base: mem}
		fsys, b := newDisk(hfs)
		d, err := Open(fsys, "kv")
		if err != nil {
			t.Fatal(err)
		}
		e := newEngine(d, 302)
		e.mustStep(t, change{data: 2})
		files := e.state.Files()
		h := mustHold(t, d, e.state)
		e.mustStep(t, change{drop: []base.FileName{files[0].Name, files[1].Name}})

		var named []base.FileName
		d.SetOnRemove(func(n base.FileName) error {
			named = append(named, n)
			return nil
		})
		hfs.OnRemove = func(baseFS vfs.FS, name string) error {
			if filepath.Base(name) == files[0].Name.String() {
				return syscall.EIO
			}
			return baseFS.Remove(name)
		}
		if err := h.Release(); !errors.Is(err, syscall.EIO) || !errors.Is(err, diskerr.ErrWriteFailed) || b.count() != 1 {
			t.Fatalf("Release = %v with %d breaks, want EIO/ErrWriteFailed and 1 break", err, b.count())
		}
		if !slices.Equal(named, []base.FileName{files[0].Name}) {
			t.Fatalf("onRemove named %v, want only %s", named, files[0].Name)
		}
		if _, err := mem.Stat(d.Path(files[1].Name)); err != nil {
			t.Fatalf("second file %s left disk after first remove failed: %v", files[1].Name, err)
		}
		if len(d.removing) != 0 {
			t.Fatalf("removing still holds %v after remove error", d.removing)
		}
		if err := d.Close(); !errors.Is(err, syscall.EIO) {
			t.Fatalf("Close = %v, want EIO", err)
		}
	})

	t.Run("switch manifest remove error", func(t *testing.T) {
		mem := vfs.NewMem()
		hfs := &vfstest.HookFS{Base: mem}
		fsys, b := newDisk(hfs)
		d, err := Open(fsys, "kv")
		if err != nil {
			t.Fatal(err)
		}
		e := newEngine(d, 303)
		e.mustStep(t, change{data: 1})
		oldGen := e.state.Generation()
		dropped := dataNames(e.state)[0]

		var named []base.FileName
		d.SetOnRemove(func(n base.FileName) error {
			named = append(named, n)
			return nil
		})
		hfs.OnRemove = func(baseFS vfs.FS, name string) error {
			if filepath.Base(name) == Name(oldGen) {
				return syscall.EIO
			}
			return baseFS.Remove(name)
		}
		if err := e.step(change{drop: []base.FileName{dropped}}); !errors.Is(err, syscall.EIO) || !errors.Is(err, diskerr.ErrWriteFailed) || b.count() != 1 {
			t.Fatalf("Switch = %v with %d breaks, want EIO/ErrWriteFailed and 1 break", err, b.count())
		}
		if len(named) != 0 {
			t.Fatalf("onRemove named %v after manifest remove failed, want none", named)
		}
		if _, err := mem.Stat(d.Path(dropped)); err != nil {
			t.Fatalf("dropped file %s left disk after manifest remove failed: %v", dropped, err)
		}
		if len(d.removing) != 0 {
			t.Fatalf("removing still holds %v after Switch error", d.removing)
		}
		if err := d.Close(); !errors.Is(err, syscall.EIO) {
			t.Fatalf("Close = %v, want EIO", err)
		}
	})

	t.Run("concurrent break during onRemove", func(t *testing.T) {
		mem := vfs.NewMem()
		fsys, b := newDisk(mem)
		d, err := Open(fsys, "kv")
		if err != nil {
			t.Fatal(err)
		}
		e := newEngine(d, 304)
		e.mustStep(t, change{data: 2})
		files := e.state.Files()
		h := mustHold(t, d, e.state)
		e.mustStep(t, change{drop: []base.FileName{files[0].Name, files[1].Name}})

		failure := diskerr.Corrupted(errors.New("broken during onRemove"))
		calls := 0
		d.SetOnRemove(func(base.FileName) error {
			calls++
			if got := fsys.Fail(failure); !errors.Is(got, failure) {
				t.Errorf("Fail = %v, want %v", got, failure)
			}
			return nil
		})
		if err := h.Release(); !errors.Is(err, failure) || calls != 1 || b.count() != 1 {
			t.Fatalf("Release = %v after %d calls and %d breaks, want failure after 1 call and 1 break", err, calls, b.count())
		}
		for _, f := range files {
			if _, err := mem.Stat(d.Path(f.Name)); err != nil {
				t.Errorf("file %s left disk after concurrent break: %v", f.Name, err)
			}
		}
		if len(d.removing) != 0 {
			t.Fatalf("removing still holds %v after concurrent break", d.removing)
		}
		if err := d.Close(); !errors.Is(err, failure) {
			t.Fatalf("Close = %v, want failure", err)
		}
	})
}
