package vfs

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
)

// Root is a confined handle to a single directory tree. Every operation
// confines names to the directory opened by OpenRoot and rejects paths that
// escape it (including ".." traversal and escaping symlinks on OS).
type Root interface {
	Open(name string) (File, error)
	Create(name string) (File, error)
	OpenReadWrite(name string) (File, error)
	MkdirAll(name string) error
	Rename(oldname, newname string) error
	Remove(name string) error
	Link(oldname, newname string) error
	Stat(name string) (fs.FileInfo, error)
	List(name string) ([]string, error)
	SyncDir(name string) error
	Statfs(name string) (DiskSpace, error)
	Close() error
}

// RootOpener opens a confined Root handle rooted at dir.
type RootOpener interface {
	OpenRoot(dir string) (Root, error)
}

// OpenRoot opens a confined Root handle rooted at dir on fsys.
func OpenRoot(fsys FS, dir string) (Root, error) {
	return fsys.OpenRoot(dir)
}

var errPathEscapes = errors.New("path escapes from parent")

func joinRootPath(base, name string) string {
	if filepath.IsAbs(name) {
		return name
	}
	return filepath.Join(base, name)
}

// OpenRoot opens a kernel-confined *os.Root at dir.
func (OS) OpenRoot(dir string) (Root, error) {
	r, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &osRoot{root: r}, nil
}

type osRoot struct {
	root *os.Root
}

func (r *osRoot) Open(name string) (File, error) {
	f, err := openKindRoot(r.root, name, false)
	if err != nil {
		return nil, err
	}
	return f, nil
}

func (r *osRoot) Create(name string) (File, error) {
	f, err := r.root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, fileMode)
	if err != nil {
		return nil, err
	}
	return f, nil
}

func (r *osRoot) OpenReadWrite(name string) (File, error) {
	f, err := r.root.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	return f, nil
}

func (r *osRoot) MkdirAll(name string) error {
	return r.root.MkdirAll(name, dirMode)
}

func (r *osRoot) Rename(oldname, newname string) error {
	return r.root.Rename(oldname, newname)
}

func (r *osRoot) Remove(name string) error {
	return r.root.Remove(name)
}

func (r *osRoot) Link(oldname, newname string) error {
	return r.root.Link(oldname, newname)
}

func (r *osRoot) Stat(name string) (fs.FileInfo, error) {
	return r.root.Stat(name)
}

func (r *osRoot) List(name string) (names []string, err error) {
	f, err := openKindRoot(r.root, name, true)
	if err != nil {
		return nil, err
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	entries, err := f.ReadDir(-1)
	if err != nil {
		return nil, err
	}
	names = make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name()
	}
	slices.Sort(names)
	return names, nil
}

func (r *osRoot) SyncDir(name string) (err error) {
	f, err := openKindRoot(r.root, name, true)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	return f.Sync()
}

func (r *osRoot) Statfs(name string) (s DiskSpace, err error) {
	f, err := r.root.Open(name)
	if err != nil {
		return DiskSpace{}, err
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	s, err = fstatfs(f)
	if err != nil {
		return DiskSpace{}, pathError("statfs", name, err)
	}
	return s, nil
}

func (r *osRoot) Close() error {
	return r.root.Close()
}

func openKindRoot(r *os.Root, name string, dir bool) (*os.File, error) {
	f, err := r.Open(name)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	switch {
	case err != nil:
	case dir && !info.IsDir():
		err = pathError("open", name, syscall.ENOTDIR)
	case !dir && info.IsDir():
		err = pathError("open", name, syscall.EISDIR)
	default:
		return f, nil
	}
	if cerr := f.Close(); cerr != nil {
		err = errors.Join(err, cerr)
	}
	return nil, err
}

// OpenRoot opens a Root confined to dir on m.
func (m *Mem) OpenRoot(dir string) (Root, error) {
	base := clean(dir)
	info, err := m.Stat(base)
	if err != nil {
		return nil, pathError("openroot", dir, err)
	}
	if !info.IsDir() {
		return nil, pathError("openroot", dir, syscall.ENOTDIR)
	}
	return &memRoot{m: m, base: base}, nil
}

type memRoot struct {
	m      *Mem
	base   string
	closed atomic.Bool
}

func (r *memRoot) resolve(op, name string) (string, error) {
	if r.closed.Load() {
		return "", pathError(op, name, fs.ErrClosed)
	}
	if name == "" {
		return "", pathError(op, name, syscall.EINVAL)
	}
	if filepath.IsAbs(name) {
		return "", pathError(op, name, errPathEscapes)
	}
	var parts []string
	for seg := range strings.SplitSeq(filepath.ToSlash(name), "/") {
		switch seg {
		case "", ".":
		case "..":
			if len(parts) == 0 {
				return "", pathError(op, name, errPathEscapes)
			}
			cur := filepath.Join(append([]string{r.base}, parts...)...)
			info, err := r.m.Stat(cur)
			if err != nil {
				return "", pathError(op, name, err)
			}
			if !info.IsDir() {
				return "", pathError(op, name, syscall.ENOTDIR)
			}
			parts = parts[:len(parts)-1]
		default:
			parts = append(parts, seg)
		}
	}
	if len(parts) == 0 {
		return r.base, nil
	}
	return filepath.Join(append([]string{r.base}, parts...)...), nil
}

func (r *memRoot) Open(name string) (File, error) {
	full, err := r.resolve("open", name)
	if err != nil {
		return nil, err
	}
	return r.m.Open(full)
}

func (r *memRoot) Create(name string) (File, error) {
	full, err := r.resolve("open", name)
	if err != nil {
		return nil, err
	}
	return r.m.Create(full)
}

func (r *memRoot) OpenReadWrite(name string) (File, error) {
	full, err := r.resolve("open", name)
	if err != nil {
		return nil, err
	}
	return r.m.OpenReadWrite(full)
}

func (r *memRoot) MkdirAll(name string) error {
	full, err := r.resolve("mkdir", name)
	if err != nil {
		return err
	}
	if full == r.base {
		info, serr := r.m.Stat(r.base)
		if serr != nil {
			return serr
		}
		if !info.IsDir() {
			return pathError("mkdir", name, syscall.ENOTDIR)
		}
		return nil
	}
	rel, err := filepath.Rel(r.base, full)
	if err != nil {
		return pathError("mkdir", name, errPathEscapes)
	}
	cur := r.base
	for seg := range strings.SplitSeq(filepath.ToSlash(rel), "/") {
		cur = filepath.Join(cur, seg)
		info, serr := r.m.Stat(cur)
		if serr == nil {
			if !info.IsDir() {
				return pathError("mkdir", name, syscall.ENOTDIR)
			}
			continue
		}
		if !errors.Is(serr, fs.ErrNotExist) {
			return serr
		}
		if merr := r.m.Mkdir(cur); merr != nil && !errors.Is(merr, fs.ErrExist) {
			return merr
		}
	}
	return nil
}

func (r *memRoot) Rename(oldname, newname string) error {
	oldFull, err := r.resolve("rename", oldname)
	if err != nil {
		return err
	}
	newFull, err := r.resolve("rename", newname)
	if err != nil {
		return err
	}
	return r.m.Rename(oldFull, newFull)
}

func (r *memRoot) Remove(name string) error {
	full, err := r.resolve("remove", name)
	if err != nil {
		return err
	}
	if full == r.base {
		return pathError("remove", name, syscall.EINVAL)
	}
	return r.m.Remove(full)
}

func (r *memRoot) Link(oldname, newname string) error {
	oldFull, err := r.resolve("link", oldname)
	if err != nil {
		return err
	}
	newFull, err := r.resolve("link", newname)
	if err != nil {
		return err
	}
	return r.m.Link(oldFull, newFull)
}

func (r *memRoot) Stat(name string) (fs.FileInfo, error) {
	full, err := r.resolve("stat", name)
	if err != nil {
		return nil, err
	}
	return r.m.Stat(full)
}

func (r *memRoot) List(name string) ([]string, error) {
	full, err := r.resolve("open", name)
	if err != nil {
		return nil, err
	}
	return r.m.List(full)
}

func (r *memRoot) SyncDir(name string) (err error) {
	full, err := r.resolve("sync", name)
	if err != nil {
		return err
	}
	d, err := r.m.OpenDir(full)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := d.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	return d.Sync()
}

func (r *memRoot) Statfs(name string) (DiskSpace, error) {
	full, err := r.resolve("statfs", name)
	if err != nil {
		return DiskSpace{}, err
	}
	return r.m.Statfs(full)
}

func (r *memRoot) Close() error {
	if !r.closed.CompareAndSwap(false, true) {
		return pathError("close", r.base, fs.ErrClosed)
	}
	return nil
}

// OpenRoot opens a Root on the wrapped FS and measures its writes and syncs
// using the cleaned path rooted at dir.
func (w *Watch) OpenRoot(dir string) (Root, error) {
	inner, err := w.fs.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &watchRoot{w: w, inner: inner, base: filepath.Clean(dir)}, nil
}

type watchRoot struct {
	w     *Watch
	inner Root
	base  string
}

func (r *watchRoot) Open(name string) (File, error) {
	f, err := r.inner.Open(name)
	if err != nil {
		return nil, err
	}
	return &watchFile{w: r.w, file: f, path: joinRootPath(r.base, name)}, nil
}

func (r *watchRoot) Create(name string) (File, error) {
	f, err := r.inner.Create(name)
	if err != nil {
		return nil, err
	}
	return &watchFile{w: r.w, file: f, path: joinRootPath(r.base, name)}, nil
}

func (r *watchRoot) OpenReadWrite(name string) (File, error) {
	f, err := r.inner.OpenReadWrite(name)
	if err != nil {
		return nil, err
	}
	return &watchFile{w: r.w, file: f, path: joinRootPath(r.base, name)}, nil
}

func (r *watchRoot) MkdirAll(name string) error { return r.inner.MkdirAll(name) }

func (r *watchRoot) Rename(oldname, newname string) error { return r.inner.Rename(oldname, newname) }

func (r *watchRoot) Remove(name string) error { return r.inner.Remove(name) }

func (r *watchRoot) Link(oldname, newname string) error { return r.inner.Link(oldname, newname) }

func (r *watchRoot) Stat(name string) (fs.FileInfo, error) { return r.inner.Stat(name) }

func (r *watchRoot) List(name string) ([]string, error) { return r.inner.List(name) }

func (r *watchRoot) SyncDir(name string) error {
	id := r.w.begin("sync", joinRootPath(r.base, name))
	defer r.w.end(id)
	return r.inner.SyncDir(name)
}

func (r *watchRoot) Statfs(name string) (DiskSpace, error) { return r.inner.Statfs(name) }

func (r *watchRoot) Close() error { return r.inner.Close() }
