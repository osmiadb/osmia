// Package vfstest decorates a vfs.FS, its files, and its directories for
// tests.
//
// A HookFS, a HookFile, and a HookDir pass each call to their Base, except a
// call whose hook is set. That call runs the hook in place of the Base, and
// the hook gets the Base and the arguments of the call. So a hook decides
// whether the call reaches the Base, and what it returns: it can fail the
// call, change its result, or wait before or after it. A test sets only the
// hooks of the calls that it changes, and every other call reaches the Base
// unchanged.
//
// A decorator does not wrap the files and the directories that its Base
// opens. A hook of an open does that when the test needs it, and can pick
// the files by their names.
//
// A decorator keeps no state of its own. A test sets the Base and the hooks
// before the first call, and does not change them after it. The decorator is
// then safe for concurrent use when its Base and its hooks are. A test that
// changes the behavior of a hook during the test keeps that state in the
// hook, behind its own lock or atomic value.
//
// A call on a file or a directory that is closed reaches the Base like any
// other call, so it fails as the Base fails it: with fs.ErrClosed on vfs.Mem
// and on vfs.OS alike.
package vfstest

import (
	"io"
	"io/fs"

	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// HookFS is a vfs.FS that passes each call to Base, or to the hook of the
// call when that hook is set.
type HookFS struct {
	Base vfs.FS

	OnCreate        func(base vfs.FS, name string) (vfs.File, error)
	OnOpen          func(base vfs.FS, name string) (vfs.File, error)
	OnOpenReadWrite func(base vfs.FS, name string) (vfs.File, error)
	OnOpenDir       func(base vfs.FS, name string) (vfs.Dir, error)
	OnMkdir         func(base vfs.FS, name string) error
	OnRemove        func(base vfs.FS, name string) error
	OnRename        func(base vfs.FS, oldname, newname string) error
	OnLink          func(base vfs.FS, oldname, newname string) error
	OnList          func(base vfs.FS, name string) ([]string, error)
	OnStat          func(base vfs.FS, name string) (fs.FileInfo, error)
	OnLock          func(base vfs.FS, name string) (io.Closer, error)
	OnLockExisting  func(base vfs.FS, name string) (io.Closer, error)
	OnLockCreate    func(base vfs.FS, name string) (io.Closer, error)
	OnLockDir       func(base vfs.FS, name string) (io.Closer, error)
	OnStatfs        func(base vfs.FS, name string) (vfs.DiskSpace, error)
	OnOpenRoot      func(base vfs.FS, dir string) (vfs.Root, error)
}

var _ vfs.FS = (*HookFS)(nil)

func (h *HookFS) Create(name string) (vfs.File, error) {
	if h.OnCreate != nil {
		return h.OnCreate(h.Base, name)
	}
	return h.Base.Create(name)
}

func (h *HookFS) Open(name string) (vfs.File, error) {
	if h.OnOpen != nil {
		return h.OnOpen(h.Base, name)
	}
	return h.Base.Open(name)
}

func (h *HookFS) OpenReadWrite(name string) (vfs.File, error) {
	if h.OnOpenReadWrite != nil {
		return h.OnOpenReadWrite(h.Base, name)
	}
	return h.Base.OpenReadWrite(name)
}

func (h *HookFS) OpenDir(name string) (vfs.Dir, error) {
	if h.OnOpenDir != nil {
		return h.OnOpenDir(h.Base, name)
	}
	return h.Base.OpenDir(name)
}

func (h *HookFS) Mkdir(name string) error {
	if h.OnMkdir != nil {
		return h.OnMkdir(h.Base, name)
	}
	return h.Base.Mkdir(name)
}

func (h *HookFS) Remove(name string) error {
	if h.OnRemove != nil {
		return h.OnRemove(h.Base, name)
	}
	return h.Base.Remove(name)
}

func (h *HookFS) Rename(oldname, newname string) error {
	if h.OnRename != nil {
		return h.OnRename(h.Base, oldname, newname)
	}
	return h.Base.Rename(oldname, newname)
}

func (h *HookFS) Link(oldname, newname string) error {
	if h.OnLink != nil {
		return h.OnLink(h.Base, oldname, newname)
	}
	return h.Base.Link(oldname, newname)
}

func (h *HookFS) List(name string) ([]string, error) {
	if h.OnList != nil {
		return h.OnList(h.Base, name)
	}
	return h.Base.List(name)
}

func (h *HookFS) Stat(name string) (fs.FileInfo, error) {
	if h.OnStat != nil {
		return h.OnStat(h.Base, name)
	}
	return h.Base.Stat(name)
}

func (h *HookFS) Lock(name string) (io.Closer, error) {
	if h.OnLock != nil {
		return h.OnLock(h.Base, name)
	}
	return h.Base.Lock(name)
}

func (h *HookFS) LockExisting(name string) (io.Closer, error) {
	if h.OnLockExisting != nil {
		return h.OnLockExisting(h.Base, name)
	}
	return h.Base.LockExisting(name)
}

func (h *HookFS) LockCreate(name string) (io.Closer, error) {
	if h.OnLockCreate != nil {
		return h.OnLockCreate(h.Base, name)
	}
	return h.Base.LockCreate(name)
}

func (h *HookFS) LockDir(name string) (io.Closer, error) {
	if h.OnLockDir != nil {
		return h.OnLockDir(h.Base, name)
	}
	return h.Base.LockDir(name)
}

func (h *HookFS) Statfs(name string) (vfs.DiskSpace, error) {
	if h.OnStatfs != nil {
		return h.OnStatfs(h.Base, name)
	}
	return h.Base.Statfs(name)
}

func (h *HookFS) OpenRoot(dir string) (vfs.Root, error) {
	if h.OnOpenRoot != nil {
		return h.OnOpenRoot(h.Base, dir)
	}
	return h.Base.OpenRoot(dir)
}

// HookFile is a vfs.File that passes each call to Base, or to the hook of
// the call when that hook is set.
type HookFile struct {
	Base vfs.File

	OnRead     func(base vfs.File, p []byte) (int, error)
	OnReadAt   func(base vfs.File, p []byte, off int64) (int, error)
	OnWrite    func(base vfs.File, p []byte) (int, error)
	OnWriteAt  func(base vfs.File, p []byte, off int64) (int, error)
	OnClose    func(base vfs.File) error
	OnTruncate func(base vfs.File, size int64) error
	OnSync     func(base vfs.File) error
	OnStat     func(base vfs.File) (fs.FileInfo, error)
}

var _ vfs.File = (*HookFile)(nil)

func (h *HookFile) Read(p []byte) (int, error) {
	if h.OnRead != nil {
		return h.OnRead(h.Base, p)
	}
	return h.Base.Read(p)
}

func (h *HookFile) ReadAt(p []byte, off int64) (int, error) {
	if h.OnReadAt != nil {
		return h.OnReadAt(h.Base, p, off)
	}
	return h.Base.ReadAt(p, off)
}

func (h *HookFile) Write(p []byte) (int, error) {
	if h.OnWrite != nil {
		return h.OnWrite(h.Base, p)
	}
	return h.Base.Write(p)
}

func (h *HookFile) WriteAt(p []byte, off int64) (int, error) {
	if h.OnWriteAt != nil {
		return h.OnWriteAt(h.Base, p, off)
	}
	return h.Base.WriteAt(p, off)
}

func (h *HookFile) Close() error {
	if h.OnClose != nil {
		return h.OnClose(h.Base)
	}
	return h.Base.Close()
}

func (h *HookFile) Truncate(size int64) error {
	if h.OnTruncate != nil {
		return h.OnTruncate(h.Base, size)
	}
	return h.Base.Truncate(size)
}

func (h *HookFile) Sync() error {
	if h.OnSync != nil {
		return h.OnSync(h.Base)
	}
	return h.Base.Sync()
}

func (h *HookFile) Stat() (fs.FileInfo, error) {
	if h.OnStat != nil {
		return h.OnStat(h.Base)
	}
	return h.Base.Stat()
}

// HookDir is a vfs.Dir that passes each call to Base, or to the hook of the
// call when that hook is set.
type HookDir struct {
	Base vfs.Dir

	OnSync  func(base vfs.Dir) error
	OnClose func(base vfs.Dir) error
}

var _ vfs.Dir = (*HookDir)(nil)

func (h *HookDir) Sync() error {
	if h.OnSync != nil {
		return h.OnSync(h.Base)
	}
	return h.Base.Sync()
}

func (h *HookDir) Close() error {
	if h.OnClose != nil {
		return h.OnClose(h.Base)
	}
	return h.Base.Close()
}
