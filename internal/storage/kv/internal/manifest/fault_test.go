package manifest

import (
	"io"
	"io/fs"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// errDisk is the error of an operation that a faultFS fails.
var errDisk = syscall.EIO

// faultFS is a vfs.FS that records each operation that reaches it, and
// fails the operation at the index failAt of that record.
type faultFS struct {
	vfstest.HookFS

	mu     sync.Mutex
	ops    []string // "kind path" of each operation, in order
	failAt int      // the index of the operation that fails, or -1
}

func newFaultFS(fsys vfs.FS) *faultFS {
	f := &faultFS{failAt: -1}
	f.HookFS = vfstest.HookFS{
		Base:      fsys,
		OnCreate:  f.create,
		OnOpen:    f.open,
		OnOpenDir: f.openDir,
		OnMkdir:   f.mkdir,
		OnRemove:  f.remove,
		OnRename:  f.rename,
		OnList:    f.list,
		OnStat:    f.stat,
		OnLock:    f.lock,
	}
	return f
}

// op records the operation of the kind on the path, and returns errDisk when
// it is the operation that fails.
func (f *faultFS) op(kind, path string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ops = append(f.ops, kind+" "+path)
	if len(f.ops)-1 == f.failAt {
		return errDisk
	}
	return nil
}

// record returns a copy of the operations that reached f.
func (f *faultFS) record() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.ops)
}

// changes are the kinds of the operations that change the disk.
var changes = []string{"create", "mkdir", "remove", "rename", "lock", "write", "sync", "syncdir"}

// changesIn returns the operations of ops that change the disk.
func changesIn(ops []string) []string {
	var out []string
	for _, o := range ops {
		kind, _, _ := strings.Cut(o, " ")
		if slices.Contains(changes, kind) {
			out = append(out, o)
		}
	}
	return out
}

func (f *faultFS) create(base vfs.FS, name string) (vfs.File, error) {
	if err := f.op("create", name); err != nil {
		return nil, err
	}
	file, err := base.Create(name)
	if err != nil {
		return nil, err
	}
	return f.file(file, name), nil
}

func (f *faultFS) open(base vfs.FS, name string) (vfs.File, error) {
	if err := f.op("open", name); err != nil {
		return nil, err
	}
	file, err := base.Open(name)
	if err != nil {
		return nil, err
	}
	return f.file(file, name), nil
}

func (f *faultFS) openDir(base vfs.FS, name string) (vfs.Dir, error) {
	d, err := base.OpenDir(name)
	if err != nil {
		return nil, err
	}
	return &vfstest.HookDir{Base: d, OnSync: func(base vfs.Dir) error {
		if err := f.op("syncdir", name); err != nil {
			return err
		}
		return base.Sync()
	}}, nil
}

func (f *faultFS) mkdir(base vfs.FS, name string) error {
	if err := f.op("mkdir", name); err != nil {
		return err
	}
	return base.Mkdir(name)
}

func (f *faultFS) remove(base vfs.FS, name string) error {
	if err := f.op("remove", name); err != nil {
		return err
	}
	return base.Remove(name)
}

func (f *faultFS) rename(base vfs.FS, oldname, newname string) error {
	if err := f.op("rename", oldname+" "+newname); err != nil {
		return err
	}
	return base.Rename(oldname, newname)
}

func (f *faultFS) list(base vfs.FS, name string) ([]string, error) {
	if err := f.op("list", name); err != nil {
		return nil, err
	}
	return base.List(name)
}

func (f *faultFS) stat(base vfs.FS, name string) (fs.FileInfo, error) {
	if err := f.op("stat", name); err != nil {
		return nil, err
	}
	return base.Stat(name)
}

func (f *faultFS) lock(base vfs.FS, name string) (io.Closer, error) {
	if err := f.op("lock", name); err != nil {
		return nil, err
	}
	c, err := base.Lock(name)
	if err != nil {
		return nil, err
	}
	return &faultLock{Closer: c, fs: f, path: name}, nil
}

// file returns file, whose writes, syncs, reads, stats, and closes are
// operations of f on path.
func (f *faultFS) file(file vfs.File, path string) vfs.File {
	return &vfstest.HookFile{
		Base: file,
		OnWrite: func(base vfs.File, p []byte) (int, error) {
			if err := f.op("write", path); err != nil {
				return 0, err
			}
			return base.Write(p)
		},
		OnSync: func(base vfs.File) error {
			if err := f.op("sync", path); err != nil {
				return err
			}
			return base.Sync()
		},
		OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
			if err := f.op("read", path); err != nil {
				return 0, err
			}
			return base.ReadAt(p, off)
		},
		OnStat: func(base vfs.File) (fs.FileInfo, error) {
			if err := f.op("fstat", path); err != nil {
				return nil, err
			}
			return base.Stat()
		},
		OnClose: func(base vfs.File) error {
			err := f.op("close", path)
			if cerr := base.Close(); err == nil {
				err = cerr
			}
			return err
		},
	}
}

type faultLock struct {
	io.Closer
	fs   *faultFS
	path string
}

func (l *faultLock) Close() error {
	err := l.fs.op("unlock", l.path)
	if cerr := l.Closer.Close(); err == nil {
		err = cerr
	}
	return err
}

// breaks counts the calls of the function of a break of an FS.
type breaks struct {
	mu   sync.Mutex
	errs []error
}

func (b *breaks) on(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.errs = append(b.errs, err)
}

func (b *breaks) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.errs)
}

// newDisk returns an FS on fsys, and the record of its breaks.
func newDisk(fsys vfs.FS) (*disk.FS, *breaks) {
	b := &breaks{}
	return disk.New(fsys, b.on), b
}

// mustOpen opens the directory "kv" on fsys.
func mustOpen(t testing.TB, fsys vfs.FS) *Dir {
	t.Helper()
	d, err := Open(disk.New(fsys, nil), "kv")
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// mustClose closes d.
func mustClose(t testing.TB, d *Dir) {
	t.Helper()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

// list returns the names in the directory at path on fsys.
func list(t testing.TB, fsys vfs.FS, path string) []string {
	t.Helper()
	names, err := fsys.List(path)
	if err != nil {
		t.Fatal(err)
	}
	return names
}

// put writes a file of data at path on fsys.
func put(t testing.TB, fsys vfs.FS, path string, data []byte) {
	t.Helper()
	f, err := fsys.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}
