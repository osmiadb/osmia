package disk

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// faultFS is a vfs.FS on vfs.Mem that fails the operation named in fail,
// and records each operation that reaches it.
type faultFS struct {
	vfstest.HookFS
	fail string // the operation that fails, such as "write"
	ops  []string
	// unsupported makes Statfs fail with errors.ErrUnsupported.
	unsupported bool
}

// errDisk is the error of a failed operation.
var errDisk = syscall.EIO

func newFaultFS() *faultFS {
	f := &faultFS{}
	f.HookFS = vfstest.HookFS{
		Base: vfs.NewMem(),
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			if err := f.op("create"); err != nil {
				return nil, err
			}
			return f.file(base.Create(name))
		},
		OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
			if err := f.op("open"); err != nil {
				return nil, err
			}
			return f.file(base.Open(name))
		},
		OnOpenDir: func(base vfs.FS, name string) (vfs.Dir, error) {
			if err := f.op("opendir"); err != nil {
				return nil, err
			}
			d, err := base.OpenDir(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookDir{Base: d, OnSync: func(base vfs.Dir) error {
				if err := f.op("syncdir"); err != nil {
					return err
				}
				return base.Sync()
			}}, nil
		},
		OnMkdir: func(base vfs.FS, name string) error {
			if err := f.op("mkdir"); err != nil {
				return err
			}
			return base.Mkdir(name)
		},
		OnRemove: func(base vfs.FS, name string) error {
			if err := f.op("remove"); err != nil {
				return err
			}
			return base.Remove(name)
		},
		OnRename: func(base vfs.FS, oldname, newname string) error {
			if err := f.op("rename"); err != nil {
				return err
			}
			return base.Rename(oldname, newname)
		},
		OnList: func(base vfs.FS, name string) ([]string, error) {
			if err := f.op("list"); err != nil {
				return nil, err
			}
			return base.List(name)
		},
		// Statfs reads the space of the disk, or fails with
		// errors.ErrUnsupported while unsupported is true.
		OnStatfs: func(base vfs.FS, name string) (vfs.DiskSpace, error) {
			if f.unsupported {
				return vfs.DiskSpace{}, errors.ErrUnsupported
			}
			if err := f.op("statfs"); err != nil {
				return vfs.DiskSpace{}, err
			}
			return base.Statfs(name)
		},
		OnStat: func(base vfs.FS, name string) (fs.FileInfo, error) {
			if err := f.op("stat"); err != nil {
				return nil, err
			}
			return base.Stat(name)
		},
	}
	return f
}

func (f *faultFS) op(name string) error {
	f.ops = append(f.ops, name)
	if f.fail == name {
		return errDisk
	}
	return nil
}

// file returns file, whose writes, syncs, reads, stats, and closes are
// operations of f, or err when it is not nil.
func (f *faultFS) file(file vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	return &vfstest.HookFile{
		Base: file,
		OnWrite: func(base vfs.File, p []byte) (int, error) {
			if err := f.op("write"); err != nil {
				return 0, err
			}
			return base.Write(p)
		},
		OnSync: func(base vfs.File) error {
			if err := f.op("sync"); err != nil {
				return err
			}
			return base.Sync()
		},
		OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
			if err := f.op("read"); err != nil {
				return 0, err
			}
			return base.ReadAt(p, off)
		},
		OnStat: func(base vfs.File) (fs.FileInfo, error) {
			if err := f.op("fstat"); err != nil {
				return nil, err
			}
			return base.Stat()
		},
		OnClose: func(base vfs.File) error {
			err := f.op("close")
			if cerr := base.Close(); err == nil {
				err = cerr
			}
			return err
		},
	}, nil
}

// broken records the calls of the function that a broken FS calls.
type broken struct{ errs []error }

func (b *broken) on(err error) { b.errs = append(b.errs, err) }

// newFS returns an FS on a faultFS with a file "f" of the bytes "abc" and a
// directory "d".
func newFS(t *testing.T) (*FS, *faultFS, *broken) {
	t.Helper()
	ffs := newFaultFS()
	b := &broken{}
	d := New(ffs, b.on)
	w, err := d.Create("f")
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Mkdir("d"); err != nil {
		t.Fatal(err)
	}
	ffs.ops = nil
	return d, ffs, b
}

func TestTheOperationsReachTheDisk(t *testing.T) {
	d, _, b := newFS(t)
	r, err := d.Open("f")
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 2)
	if err := r.ReadAt(buf, 1); err != nil || string(buf) != "bc" || r.Size() != 3 || r.Name() != "f" {
		t.Fatalf("ReadAt = %q, %v; Size = %d", buf, err, r.Size())
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Rename("f", "g"); err != nil {
		t.Fatal(err)
	}
	if err := d.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	names, err := d.List(".")
	if err != nil || !slices.Equal(names, []string{"d", "g"}) {
		t.Fatalf("List = %v, %v", names, err)
	}
	if info, err := d.Stat("g"); err != nil || info.Size() != 3 {
		t.Fatalf("Stat = %v, %v", info, err)
	}
	if err := d.Remove("g"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Stat("g"); !errors.Is(err, fs.ErrNotExist) || errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("Stat of a removed file = %v, want an error that it does not exist, with no mark", err)
	}
	if d.Err() != nil || len(b.errs) != 0 {
		t.Fatalf("the FS broke: %v", d.Err())
	}
}

// TestAvailReadsTheFreeSpace reads the free space of a disk in memory, and
// of a disk whose file system cannot read it. Neither is a failure.
func TestAvailReadsTheFreeSpace(t *testing.T) {
	d, ffs, b := newFS(t)
	avail, ok, err := d.Avail(".")
	if err != nil || !ok || avail == 0 {
		t.Fatalf("Avail = %d, %t, %v, want the free space of the disk in memory", avail, ok, err)
	}
	ffs.unsupported = true
	if avail, ok, err := d.Avail("."); err != nil || ok || avail != 0 {
		t.Fatalf("Avail on a file system that cannot read the space = %d, %t, %v, want 0, false, nil", avail, ok, err)
	}
	if d.Err() != nil || len(b.errs) != 0 {
		t.Fatalf("the FS broke: %v", d.Err())
	}
}

func TestAWriterCountsItsBytes(t *testing.T) {
	d, _, _ := newFS(t)
	w, err := d.Create("h")
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"ab", "", "cde"} {
		if err := w.Write([]byte(p)); err != nil {
			t.Fatal(err)
		}
	}
	if w.Size() != 5 || w.Name() != "h" {
		t.Errorf("the writer has %d bytes and the name %s, want 5 and h", w.Size(), w.Name())
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// failure is an operation of an FS that fails.
type failure struct {
	name string
	fail string // the operation of faultFS that fails
	mark error
	run  func(d *FS) error
}

var failures = []failure{
	{"create", "create", diskerr.ErrWriteFailed, func(d *FS) error { _, err := d.Create("h"); return err }},
	{"write", "write", diskerr.ErrWriteFailed, func(d *FS) error {
		w, err := d.Create("h")
		if err != nil {
			return err
		}
		return errors.Join(w.Write([]byte("x")), w.Close())
	}},
	{"sync", "sync", diskerr.ErrWriteFailed, func(d *FS) error {
		w, err := d.Create("h")
		if err != nil {
			return err
		}
		return errors.Join(w.Sync(), w.Close())
	}},
	{"close of a writer", "close", diskerr.ErrWriteFailed, func(d *FS) error {
		w, err := d.Create("h")
		if err != nil {
			return err
		}
		return w.Close()
	}},
	{"rename", "rename", diskerr.ErrWriteFailed, func(d *FS) error { return d.Rename("f", "g") }},
	{"remove", "remove", diskerr.ErrWriteFailed, func(d *FS) error { return d.Remove("f") }},
	{"make of a directory", "mkdir", diskerr.ErrWriteFailed, func(d *FS) error { return d.Mkdir("e") }},
	{"open of a directory to sync it", "opendir", diskerr.ErrWriteFailed, func(d *FS) error { return d.SyncDir(".") }},
	{"sync of a directory", "syncdir", diskerr.ErrWriteFailed, func(d *FS) error { return d.SyncDir(".") }},
	{"open", "open", diskerr.ErrDataCorrupted, func(d *FS) error { _, err := d.Open("f"); return err }},
	{"stat of an opened file", "fstat", diskerr.ErrDataCorrupted, func(d *FS) error { _, err := d.Open("f"); return err }},
	{"read", "read", diskerr.ErrDataCorrupted, func(d *FS) error {
		r, err := d.Open("f")
		if err != nil {
			return err
		}
		return errors.Join(r.ReadAt(make([]byte, 1), 0), r.Close())
	}},
	{"close of a reader", "close", diskerr.ErrDataCorrupted, func(d *FS) error {
		r, err := d.Open("f")
		if err != nil {
			return err
		}
		return r.Close()
	}},
	{"list", "list", diskerr.ErrDataCorrupted, func(d *FS) error { _, err := d.List("."); return err }},
	{"stat", "stat", diskerr.ErrDataCorrupted, func(d *FS) error { _, err := d.Stat("f"); return err }},
	{"read of the free space", "statfs", diskerr.ErrDataCorrupted, func(d *FS) error { _, _, err := d.Avail("."); return err }},
}

func TestEachFailureBreaksTheFSWithItsMark(t *testing.T) {
	for _, c := range failures {
		t.Run(c.name, func(t *testing.T) {
			d, ffs, b := newFS(t)
			ffs.fail = c.fail
			err := c.run(d)
			if !errors.Is(err, c.mark) || !errors.Is(err, errDisk) {
				t.Fatalf("the failed %s returned %v, want the mark %v and the cause", c.name, err, c.mark)
			}
			if !errors.Is(d.Err(), c.mark) {
				t.Errorf("Err = %v, want the first error", d.Err())
			}
			if len(b.errs) != 1 || !errors.Is(b.errs[0], d.Err()) {
				t.Errorf("the function of the break got %v, want the first error once", b.errs)
			}
		})
	}
}

func TestAShortReadIsCorruptedData(t *testing.T) {
	for _, off := range []int64{0, 2, 3, 10} {
		d, _, b := newFS(t)
		r, err := d.Open("f")
		if err != nil {
			t.Fatal(err)
		}
		err = r.ReadAt(make([]byte, 4), off)
		if !errors.Is(err, diskerr.ErrDataCorrupted) || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("a read of 4 bytes at %d of a file of 3 bytes returned %v, want corrupted data", off, err)
		}
		if len(b.errs) != 1 {
			t.Errorf("the short read at %d did not break the FS once: %v", off, b.errs)
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// writes are the operations that change the disk.
var writes = []struct {
	name string
	run  func(d *FS, w *Writer) error
}{
	{"create", func(d *FS, _ *Writer) error { _, err := d.Create("h"); return err }},
	{"write", func(_ *FS, w *Writer) error { return w.Write([]byte("x")) }},
	{"sync", func(_ *FS, w *Writer) error { return w.Sync() }},
	{"rename", func(d *FS, _ *Writer) error { return d.Rename("f", "g") }},
	{"remove", func(d *FS, _ *Writer) error { return d.Remove("f") }},
	{"make of a directory", func(d *FS, _ *Writer) error { return d.Mkdir("e") }},
	{"sync of a directory", func(d *FS, _ *Writer) error { return d.SyncDir(".") }},
}

func TestABrokenFSRefusesEveryWriteWithTheFirstError(t *testing.T) {
	for _, c := range failures {
		for _, wr := range writes {
			t.Run(c.name+"/"+wr.name, func(t *testing.T) {
				d, ffs, b := newFS(t)
				w, err := d.Create("w")
				if err != nil {
					t.Fatal(err)
				}
				ffs.fail = c.fail
				if err := c.run(d); err == nil {
					t.Fatalf("the failed %s returned no error", c.name)
				}
				first := d.Err()
				ffs.fail, ffs.ops = "", nil
				if err := wr.run(d, w); !errors.Is(err, first) {
					t.Errorf("the %s after the break returned %v, want the first error %v", wr.name, err, first)
				}
				if len(ffs.ops) != 0 {
					t.Errorf("the %s after the break reached the disk: %v", wr.name, ffs.ops)
				}
				if err := w.Close(); !errors.Is(err, first) {
					t.Errorf("the close of a writer after the break returned %v, want the first error", err)
				}
				if !slices.Equal(ffs.ops, []string{"close"}) {
					t.Errorf("the close of a writer after the break made %v, want only the close of the file", ffs.ops)
				}
				if len(b.errs) != 1 {
					t.Errorf("the function of the break ran %d times, want once", len(b.errs))
				}
			})
		}
	}
}

func TestABrokenFSStillReads(t *testing.T) {
	d, _, b := newFS(t)
	first := d.Fail(diskerr.Corrupted(errors.New("a bad checksum")))
	r, err := d.Open("f")
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 3)
	if err := r.ReadAt(buf, 0); err != nil || string(buf) != "abc" {
		t.Errorf("a read after the break = %q, %v", buf, err)
	}
	if err := r.ReadAt(buf, 1); !errors.Is(err, first) {
		t.Errorf("a failed read after the break returned %v, want the first error", err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if len(b.errs) != 1 {
		t.Errorf("the function of the break ran %d times, want once", len(b.errs))
	}
}

// TestFailPutsTheMarkAroundTheText checks that the mark of the error of a
// break holds the text around an inner mark, such as the name of the file,
// because the line of the stop holds only the text of the mark.
func TestFailPutsTheMarkAroundTheText(t *testing.T) {
	d, _, b := newFS(t)
	err := fmt.Errorf("read the block of the data file 000001.data: %w", diskerr.Corrupted(errors.New("a bad checksum")))
	got := d.Fail(err)
	if e, ok := errors.AsType[*diskerr.Error](got); !ok || e.Error() != err.Error() || !errors.Is(e, diskerr.ErrDataCorrupted) {
		t.Errorf("Fail returned %v, whose first mark has %v, want a mark of corrupted data with the text %q", got, e, err)
	}
	if len(b.errs) != 1 || !errors.Is(b.errs[0], got) {
		t.Errorf("the function of the break got %v, want the error that Fail returned", b.errs)
	}
}

func TestFailKeepsTheFirstError(t *testing.T) {
	d, _, b := newFS(t)
	e1, e2 := errors.New("first"), errors.New("second")
	if got := d.Fail(e1); !errors.Is(got, e1) {
		t.Errorf("the first Fail returned %v", got)
	}
	if got := d.Fail(e2); !errors.Is(got, e1) {
		t.Errorf("the second Fail returned %v, want the first error", got)
	}
	if !errors.Is(d.Err(), e1) || len(b.errs) != 1 || !errors.Is(b.errs[0], e1) {
		t.Errorf("Err = %v, and the function of the break got %v", d.Err(), b.errs)
	}
}

func TestTheFunctionOfTheBreakRunsWithNoLockOfTheFS(t *testing.T) {
	ffs := newFaultFS()
	var seen error
	var d *FS
	d = New(ffs, func(err error) {
		// Err takes the lock of the FS. It would wait forever if the FS
		// held it.
		seen = d.Err()
	})
	ffs.fail = "mkdir"
	err := d.Mkdir("d")
	if seen == nil || !errors.Is(seen, err) {
		t.Errorf("the function of the break saw %v, want the first error %v", seen, err)
	}
}

func TestAnFSWithNoFunctionOfTheBreakBreaks(t *testing.T) {
	ffs := newFaultFS()
	d := New(ffs, nil)
	ffs.fail = "mkdir"
	if err := d.Mkdir("d"); err == nil || !errors.Is(d.Err(), err) {
		t.Errorf("Mkdir = %v, Err = %v", err, d.Err())
	}
}

func TestAPanicInsideWriteDoesNotDeadlockFail(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		ffs := newFaultFS()
		ffs.OnMkdir = func(vfs.FS, string) error {
			panic("mkdir panic")
		}
		d := New(ffs, func(error) { calls++ })
		var panicked any
		func() {
			defer func() { panicked = recover() }()
			_ = d.Mkdir("boom")
		}()
		if panicked != "mkdir panic" {
			t.Fatalf("panic = %v, want %q", panicked, "mkdir panic")
		}
		errBoom := errors.New("after panic")
		got := d.Fail(errBoom)
		if !errors.Is(got, errBoom) || !errors.Is(got, diskerr.ErrDefect) {
			t.Fatalf("Fail = %v, want %v with ErrDefect", got, errBoom)
		}
		if calls != 1 {
			t.Fatalf("onBroken called %d times, want 1", calls)
		}
	})
}

// slowRemoveFS is a vfs.FS whose Remove waits for a second of the time of the
// bubble before it reaches the disk. It closes started when the wait starts,
// and keeps in seen the error of the FS d when the remove reaches the disk.
type slowRemoveFS struct {
	vfstest.HookFS
	d       *FS
	started chan struct{}
	seen    error
}

func newSlowRemoveFS(fsys vfs.FS) *slowRemoveFS {
	s := &slowRemoveFS{started: make(chan struct{})}
	s.HookFS = vfstest.HookFS{Base: fsys, OnRemove: func(base vfs.FS, name string) error {
		close(s.started)
		<-clock.NewTimer(clock.Real{}, time.Second).C()
		s.seen = s.d.Err()
		return base.Remove(name)
	}}
	return s
}

// TestARemoveThatRunsWhenTheFSBreaksReachesTheDiskFirst breaks the FS from
// the goroutine of the test while a remove of another goroutine runs, after
// it passed the check of the break. The remove reaches the disk before the
// break, and returns no error.
func TestARemoveThatRunsWhenTheFSBreaksReachesTheDiskFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		slow := newSlowRemoveFS(mem)
		b := &broken{}
		d := New(slow, b.on)
		slow.d = d
		w, err := d.Create("f")
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		removed := make(chan error, 1)
		go func() { removed <- d.Remove("f") }()
		<-slow.started
		first := d.Fail(diskerr.Corrupted(errors.New("a bad checksum")))
		if err := <-removed; err != nil {
			t.Fatalf("the remove that ran when the FS broke returned %v, want no error", err)
		}
		if slow.seen != nil {
			t.Fatalf("the remove reached the disk after the break, with the first error %v", slow.seen)
		}
		if _, err := mem.Stat("f"); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("the remove did not remove the file: Stat returned %v", err)
		}
		if err := d.Mkdir("e"); !errors.Is(err, first) {
			t.Fatalf("a Mkdir after the break returned %v, want the first error %v", err, first)
		}
		if len(b.errs) != 1 {
			t.Fatalf("the function of the break ran %d times, want once", len(b.errs))
		}
	})
}
