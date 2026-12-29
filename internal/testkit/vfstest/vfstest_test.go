package vfstest_test

import (
	"errors"
	"io"
	"io/fs"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// disks are the bases that the tests decorate: the disk of the operating
// system, and a disk in memory.
var disks = []struct {
	name string
	// open returns the disk, and a directory on it where the test works.
	open func(t *testing.T) (vfs.FS, string)
}{
	{"os", func(t *testing.T) (vfs.FS, string) { return vfs.OS{}, t.TempDir() }},
	{"mem", func(t *testing.T) (vfs.FS, string) {
		m := vfs.NewMem()
		must(t, vfs.MkdirAll(m, "/test"))
		return m, "/test"
	}},
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// passFS is a decorator of base without hooks, whose files and directories
// are decorators without hooks too.
func passFS(base vfs.FS) vfs.FS {
	file := func(f vfs.File, err error) (vfs.File, error) {
		if err != nil {
			return nil, err
		}
		return &vfstest.HookFile{Base: f}, nil
	}
	return &vfstest.HookFS{
		Base:            base,
		OnCreate:        func(base vfs.FS, name string) (vfs.File, error) { return file(base.Create(name)) },
		OnOpen:          func(base vfs.FS, name string) (vfs.File, error) { return file(base.Open(name)) },
		OnOpenReadWrite: func(base vfs.FS, name string) (vfs.File, error) { return file(base.OpenReadWrite(name)) },
		OnOpenDir: func(base vfs.FS, name string) (vfs.Dir, error) {
			d, err := base.OpenDir(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookDir{Base: d}, nil
		},
	}
}

// TestCallsWithoutHooksReachTheBase runs each call of a disk, a file, and a
// directory through decorators without hooks, and checks the result on the
// base.
func TestCallsWithoutHooksReachTheBase(t *testing.T) {
	for _, d := range disks {
		t.Run(d.name, func(t *testing.T) {
			base, dir := d.open(t)
			fsys := &vfstest.HookFS{Base: base}
			sub := filepath.Join(dir, "sub")
			a, b, c := filepath.Join(sub, "a"), filepath.Join(sub, "b"), filepath.Join(sub, "c")
			must(t, fsys.Mkdir(sub))

			f, err := fsys.Create(a)
			must(t, err)
			f = &vfstest.HookFile{Base: f}
			if _, err := f.Write([]byte("hello")); err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteAt([]byte("J"), 0); err != nil {
				t.Fatal(err)
			}
			must(t, f.Truncate(4))
			must(t, f.Sync())
			info, err := f.Stat()
			must(t, err)
			if info.Size() != 4 {
				t.Errorf("Stat of the file: size %d, want 4", info.Size())
			}
			must(t, f.Close())

			must(t, fsys.Link(a, b))
			must(t, fsys.Rename(b, c))
			names, err := fsys.List(sub)
			must(t, err)
			if !slices.Equal(names, []string{"a", "c"}) {
				t.Errorf("List: %q, want [a c]", names)
			}
			info, err = fsys.Stat(c)
			must(t, err)
			if info.Size() != 4 {
				t.Errorf("Stat of the disk: size %d, want 4", info.Size())
			}
			got, err := vfs.ReadFile(base, c)
			must(t, err)
			if string(got) != "Jell" {
				t.Errorf("the base holds %q, want %q", got, "Jell")
			}

			r, err := fsys.Open(a)
			must(t, err)
			r = &vfstest.HookFile{Base: r}
			p := make([]byte, 3)
			if n, err := r.Read(p); err != nil || string(p[:n]) != "Jel" {
				t.Errorf("Read: %q, %v, want %q", p[:n], err, "Jel")
			}
			if n, err := r.ReadAt(p[:2], 2); err != nil || string(p[:n]) != "ll" {
				t.Errorf("ReadAt: %q, %v, want %q", p[:n], err, "ll")
			}
			must(t, r.Close())

			w, err := fsys.OpenReadWrite(c)
			must(t, err)
			if _, err := w.WriteAt([]byte("Y"), 0); err != nil {
				t.Fatal(err)
			}
			must(t, w.Close())
			if got, err := vfs.ReadFile(base, a); err != nil || string(got) != "Yell" {
				t.Errorf("a after the write to its second name c: %q, %v, want %q", got, err, "Yell")
			}

			dh, err := fsys.OpenDir(sub)
			must(t, err)
			dh = &vfstest.HookDir{Base: dh}
			must(t, dh.Sync())
			must(t, dh.Close())

			l, err := fsys.Lock(filepath.Join(dir, "lock"))
			must(t, err)
			if _, err := base.Lock(filepath.Join(dir, "lock")); err == nil {
				t.Error("a second Lock on the base did not fail while the decorator held the lock")
			}
			must(t, l.Close())
			l, err = fsys.LockExisting(filepath.Join(dir, "lock"))
			must(t, err)
			if _, err := base.LockExisting(filepath.Join(dir, "lock")); err == nil {
				t.Error("a second LockExisting on the base did not fail while the decorator held the lock")
			}
			must(t, l.Close())
			l, err = fsys.LockCreate(filepath.Join(dir, "newlock"))
			must(t, err)
			if _, err := base.LockExisting(filepath.Join(dir, "newlock")); err == nil {
				t.Error("LockExisting on the base did not fail while the decorator held LockCreate")
			}
			must(t, l.Close())

			if _, err := fsys.Statfs(dir); err != nil {
				t.Errorf("Statfs: %v", err)
			}

			must(t, fsys.Remove(a))
			must(t, fsys.Remove(c))
			must(t, fsys.Remove(sub))
			if _, err := base.Stat(sub); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("Stat of the removed directory on the base: %v, want fs.ErrNotExist", err)
			}
		})
	}
}

var errHook = errors.New("the hook fails the call")

// TestHooksRunInPlaceOfTheBase sets each hook to one that records its call
// and fails it. Each call returns the error of its hook, the hook gets the
// base, and the base sees none of the calls.
func TestHooksRunInPlaceOfTheBase(t *testing.T) {
	mem := vfs.NewMem()
	must(t, vfs.MkdirAll(mem, "/d"))
	base, err := mem.Create("/d/f")
	must(t, err)
	baseDir, err := mem.OpenDir("/d")
	must(t, err)

	var calls []string
	call := func(name string, got, want any) error {
		if got != want {
			t.Errorf("the hook of %s got the base %v, want %v", name, got, want)
		}
		calls = append(calls, name)
		return errHook
	}
	fsys := &vfstest.HookFS{
		Base:            mem,
		OnCreate:        func(b vfs.FS, _ string) (vfs.File, error) { return nil, call("Create", b, vfs.FS(mem)) },
		OnOpen:          func(b vfs.FS, _ string) (vfs.File, error) { return nil, call("Open", b, vfs.FS(mem)) },
		OnOpenReadWrite: func(b vfs.FS, _ string) (vfs.File, error) { return nil, call("OpenReadWrite", b, vfs.FS(mem)) },
		OnOpenDir:       func(b vfs.FS, _ string) (vfs.Dir, error) { return nil, call("OpenDir", b, vfs.FS(mem)) },
		OnMkdir:         func(b vfs.FS, _ string) error { return call("Mkdir", b, vfs.FS(mem)) },
		OnRemove:        func(b vfs.FS, _ string) error { return call("Remove", b, vfs.FS(mem)) },
		OnRename:        func(b vfs.FS, _, _ string) error { return call("Rename", b, vfs.FS(mem)) },
		OnLink:          func(b vfs.FS, _, _ string) error { return call("Link", b, vfs.FS(mem)) },
		OnList:          func(b vfs.FS, _ string) ([]string, error) { return nil, call("List", b, vfs.FS(mem)) },
		OnStat:          func(b vfs.FS, _ string) (fs.FileInfo, error) { return nil, call("Stat", b, vfs.FS(mem)) },
		OnLock:          func(b vfs.FS, _ string) (io.Closer, error) { return nil, call("Lock", b, vfs.FS(mem)) },
		OnLockExisting:  func(b vfs.FS, _ string) (io.Closer, error) { return nil, call("LockExisting", b, vfs.FS(mem)) },
		OnLockCreate:    func(b vfs.FS, _ string) (io.Closer, error) { return nil, call("LockCreate", b, vfs.FS(mem)) },
		OnStatfs: func(b vfs.FS, _ string) (vfs.DiskSpace, error) {
			return vfs.DiskSpace{}, call("Statfs", b, vfs.FS(mem))
		},
	}
	file := &vfstest.HookFile{
		Base:       base,
		OnRead:     func(b vfs.File, _ []byte) (int, error) { return 0, call("File.Read", b, base) },
		OnReadAt:   func(b vfs.File, _ []byte, _ int64) (int, error) { return 0, call("File.ReadAt", b, base) },
		OnWrite:    func(b vfs.File, _ []byte) (int, error) { return 0, call("File.Write", b, base) },
		OnWriteAt:  func(b vfs.File, _ []byte, _ int64) (int, error) { return 0, call("File.WriteAt", b, base) },
		OnClose:    func(b vfs.File) error { return call("File.Close", b, base) },
		OnTruncate: func(b vfs.File, _ int64) error { return call("File.Truncate", b, base) },
		OnSync:     func(b vfs.File) error { return call("File.Sync", b, base) },
		OnStat:     func(b vfs.File) (fs.FileInfo, error) { return nil, call("File.Stat", b, base) },
	}
	dir := &vfstest.HookDir{
		Base:    baseDir,
		OnSync:  func(b vfs.Dir) error { return call("Dir.Sync", b, baseDir) },
		OnClose: func(b vfs.Dir) error { return call("Dir.Close", b, baseDir) },
	}

	p := []byte("x")
	results := []struct {
		name string
		err  error
	}{
		{"Create", second(fsys.Create("/d/g"))},
		{"Open", second(fsys.Open("/d/f"))},
		{"OpenReadWrite", second(fsys.OpenReadWrite("/d/f"))},
		{"OpenDir", second(fsys.OpenDir("/d"))},
		{"Mkdir", fsys.Mkdir("/d/e")},
		{"Remove", fsys.Remove("/d/f")},
		{"Rename", fsys.Rename("/d/f", "/d/g")},
		{"Link", fsys.Link("/d/f", "/d/g")},
		{"List", second(fsys.List("/d"))},
		{"Stat", second(fsys.Stat("/d/f"))},
		{"Lock", second(fsys.Lock("/d/l"))},
		{"LockExisting", second(fsys.LockExisting("/d/l"))},
		{"LockCreate", second(fsys.LockCreate("/d/l"))},
		{"Statfs", second(fsys.Statfs("/d"))},
		{"File.Read", second(file.Read(p))},
		{"File.ReadAt", second(file.ReadAt(p, 0))},
		{"File.Write", second(file.Write(p))},
		{"File.WriteAt", second(file.WriteAt(p, 0))},
		{"File.Close", file.Close()},
		{"File.Truncate", file.Truncate(9)},
		{"File.Sync", file.Sync()},
		{"File.Stat", second(file.Stat())},
		{"Dir.Sync", dir.Sync()},
		{"Dir.Close", dir.Close()},
	}
	var want []string
	for _, r := range results {
		want = append(want, r.name)
		if !errors.Is(r.err, errHook) {
			t.Errorf("%s: %v, want the error of its hook", r.name, r.err)
		}
	}
	if !slices.Equal(calls, want) {
		t.Errorf("the hooks ran for %q, want %q", calls, want)
	}

	names, err := mem.List("/d")
	must(t, err)
	if !slices.Equal(names, []string{"f"}) {
		t.Errorf("the base holds %q, want [f]", names)
	}
	info, err := base.Stat()
	must(t, err)
	if info.Size() != 0 {
		t.Errorf("the file of the base has %d bytes, want 0", info.Size())
	}
	must(t, base.Close())
	must(t, baseDir.Close())
}

func second[T any](_ T, err error) error { return err }

// TestClosedFilesFailWithErrClosed closes a file and a directory through
// decorators without hooks, on each disk. Each later call fails with
// fs.ErrClosed, as on the base.
func TestClosedFilesFailWithErrClosed(t *testing.T) {
	for _, d := range disks {
		t.Run(d.name, func(t *testing.T) {
			base, dir := d.open(t)
			fsys := passFS(base)
			f, err := fsys.Create(filepath.Join(dir, "f"))
			must(t, err)
			must(t, f.Close())
			p := []byte("x")
			for _, r := range []struct {
				name string
				err  error
			}{
				{"Read", second(f.Read(p))},
				{"ReadAt", second(f.ReadAt(p, 0))},
				{"Write", second(f.Write(p))},
				{"WriteAt", second(f.WriteAt(p, 0))},
				{"Truncate", f.Truncate(0)},
				{"Sync", f.Sync()},
				{"Close", f.Close()},
			} {
				if !errors.Is(r.err, fs.ErrClosed) {
					t.Errorf("%s of a closed file: %v, want fs.ErrClosed", r.name, r.err)
				}
			}
			dh, err := fsys.OpenDir(dir)
			must(t, err)
			must(t, dh.Close())
			if err := dh.Sync(); !errors.Is(err, fs.ErrClosed) {
				t.Errorf("Sync of a closed directory: %v, want fs.ErrClosed", err)
			}
			if err := dh.Close(); !errors.Is(err, fs.ErrClosed) {
				t.Errorf("Close of a closed directory: %v, want fs.ErrClosed", err)
			}
		})
	}
}
