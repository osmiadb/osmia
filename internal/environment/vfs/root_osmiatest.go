//go:build osmiatest

package vfs

import (
	"io/fs"
	"path/filepath"
)

// OpenRoot opens a Root on the wrapped FS and injects faults using the cleaned
// path rooted at dir.
func (f *Fault) OpenRoot(dir string) (Root, error) {
	inner, err := f.fs.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &faultRoot{f: f, inner: inner, base: filepath.Clean(dir)}, nil
}

type faultRoot struct {
	f     *Fault
	inner Root
	base  string
}

func (r *faultRoot) Open(name string) (File, error) {
	file, err := r.inner.Open(name)
	if err != nil {
		return nil, err
	}
	return &faultFile{f: r.f, file: file, path: joinRootPath(r.base, name)}, nil
}

func (r *faultRoot) Create(name string) (File, error) {
	full := joinRootPath(r.base, name)
	if err := r.f.fail(ClassWrite, "open", full); err != nil {
		return nil, err
	}
	file, err := r.inner.Create(name)
	if err != nil {
		return nil, err
	}
	return &faultFile{f: r.f, file: file, path: full}, nil
}

func (r *faultRoot) OpenReadWrite(name string) (File, error) {
	file, err := r.inner.OpenReadWrite(name)
	if err != nil {
		return nil, err
	}
	return &faultFile{f: r.f, file: file, path: joinRootPath(r.base, name)}, nil
}

func (r *faultRoot) MkdirAll(name string) error {
	if err := r.f.fail(ClassWrite, "mkdir", joinRootPath(r.base, name)); err != nil {
		return err
	}
	return r.inner.MkdirAll(name)
}

func (r *faultRoot) Rename(oldname, newname string) error {
	if err := r.f.failLink("rename", joinRootPath(r.base, oldname), joinRootPath(r.base, newname)); err != nil {
		return err
	}
	return r.inner.Rename(oldname, newname)
}

func (r *faultRoot) Remove(name string) error {
	if err := r.f.fail(ClassWrite, "remove", joinRootPath(r.base, name)); err != nil {
		return err
	}
	return r.inner.Remove(name)
}

func (r *faultRoot) Link(oldname, newname string) error {
	if err := r.f.failLink("link", joinRootPath(r.base, oldname), joinRootPath(r.base, newname)); err != nil {
		return err
	}
	return r.inner.Link(oldname, newname)
}

func (r *faultRoot) Stat(name string) (fs.FileInfo, error) { return r.inner.Stat(name) }

func (r *faultRoot) List(name string) ([]string, error) { return r.inner.List(name) }

func (r *faultRoot) SyncDir(name string) error {
	if err := r.f.fail(ClassSync, "sync", joinRootPath(r.base, name)); err != nil {
		return err
	}
	return r.inner.SyncDir(name)
}

func (r *faultRoot) Statfs(name string) (DiskSpace, error) { return r.inner.Statfs(name) }

func (r *faultRoot) Close() error { return r.inner.Close() }

// OpenRoot opens a Root on the wrapped FS and tracks capacity using the
// cleaned path rooted at dir.
func (s *SpaceFS) OpenRoot(dir string) (Root, error) {
	inner, err := s.fs.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &spaceRoot{s: s, inner: inner, base: filepath.Clean(dir)}, nil
}

type spaceRoot struct {
	s     *SpaceFS
	inner Root
	base  string
}

func (r *spaceRoot) Create(name string) (File, error) {
	file, err := r.inner.Create(name)
	if err != nil {
		return nil, err
	}
	return r.s.trackCreate(joinRootPath(r.base, name), file), nil
}

func (r *spaceRoot) Open(name string) (File, error) {
	file, err := r.inner.Open(name)
	if err != nil {
		return nil, err
	}
	return r.s.trackOpen(joinRootPath(r.base, name), file), nil
}

func (r *spaceRoot) OpenReadWrite(name string) (File, error) {
	file, err := r.inner.OpenReadWrite(name)
	if err != nil {
		return nil, err
	}
	return r.s.trackOpen(joinRootPath(r.base, name), file), nil
}

func (r *spaceRoot) MkdirAll(name string) error { return r.inner.MkdirAll(name) }

func (r *spaceRoot) Remove(name string) error {
	if err := r.inner.Remove(name); err != nil {
		return err
	}
	r.s.trackRemove(joinRootPath(r.base, name))
	return nil
}

func (r *spaceRoot) Rename(oldname, newname string) error {
	if err := r.inner.Rename(oldname, newname); err != nil {
		return err
	}
	r.s.trackRename(joinRootPath(r.base, oldname), joinRootPath(r.base, newname), func() (fs.FileInfo, error) {
		return r.inner.Stat(newname)
	})
	return nil
}

func (r *spaceRoot) Link(oldname, newname string) error {
	if err := r.inner.Link(oldname, newname); err != nil {
		return err
	}
	r.s.trackLink(joinRootPath(r.base, oldname), joinRootPath(r.base, newname), func() (fs.FileInfo, error) {
		return r.inner.Stat(newname)
	})
	return nil
}

func (r *spaceRoot) Stat(name string) (fs.FileInfo, error) { return r.inner.Stat(name) }

func (r *spaceRoot) List(name string) ([]string, error) { return r.inner.List(name) }

func (r *spaceRoot) SyncDir(name string) error { return r.inner.SyncDir(name) }

func (r *spaceRoot) Statfs(name string) (DiskSpace, error) {
	return r.s.statfsWith(joinRootPath(r.base, name), func() (DiskSpace, error) {
		return r.inner.Statfs(name)
	})
}

func (r *spaceRoot) Close() error { return r.inner.Close() }
