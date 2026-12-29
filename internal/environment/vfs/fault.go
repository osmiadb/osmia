//go:build osmiatest

package vfs

import (
	"io"
	"io/fs"
	"os"
)

// Class is a class of operations that Fault can make fail.
type Class string

const (
	// ClassRead is File.Read and File.ReadAt.
	ClassRead Class = "read"
	// ClassWrite is each operation that can change the disk: Create, Mkdir,
	// Remove, Rename, Link, Lock, File.Write, File.WriteAt, and File.Truncate.
	ClassWrite Class = "write"
	// ClassSync is File.Sync and Dir.Sync.
	ClassSync Class = "fsync"
)

// An Injector decides whether an operation fails. It returns nil to let the
// operation run, or the error that the operation returns instead. path is the
// path that the operation names. It is oldname for Rename and Link, and the
// path that opened the file or the directory for an operation on a File or a
// Dir.
type Injector func(class Class, path string) error

// Fault is an FS that makes the reads, the writes, and the syncs of another FS
// fail on demand. Before each such operation, it asks its Injector. When the
// Injector returns an error, the operation does not run, and returns that
// error. Fault passes the other operations to the other FS.
type Fault struct {
	fs     FS
	inject Injector
}

// NewFault returns a Fault that passes the operations to fsys, and asks
// inject before each read, write, and sync.
func NewFault(fsys FS, inject Injector) *Fault {
	return &Fault{fs: fsys, inject: inject}
}

// fail returns the error of the operation op of the class on the path, or nil
// when the operation can run.
func (f *Fault) fail(class Class, op, path string) error {
	if err := f.inject(class, path); err != nil {
		return pathError(op, path, err)
	}
	return nil
}

// failLink returns the error of the operation op of the class ClassWrite on
// two paths, or nil when the operation can run.
func (f *Fault) failLink(op, oldname, newname string) error {
	if err := f.inject(ClassWrite, oldname); err != nil {
		return &os.LinkError{Op: op, Old: oldname, New: newname, Err: err}
	}
	return nil
}

func (f *Fault) Create(name string) (File, error) {
	if err := f.fail(ClassWrite, "open", name); err != nil {
		return nil, err
	}
	file, err := f.fs.Create(name)
	if err != nil {
		return nil, err
	}
	return &faultFile{f: f, file: file, path: name}, nil
}

func (f *Fault) Open(name string) (File, error) {
	file, err := f.fs.Open(name)
	if err != nil {
		return nil, err
	}
	return &faultFile{f: f, file: file, path: name}, nil
}

func (f *Fault) OpenReadWrite(name string) (File, error) {
	file, err := f.fs.OpenReadWrite(name)
	if err != nil {
		return nil, err
	}
	return &faultFile{f: f, file: file, path: name}, nil
}

func (f *Fault) OpenDir(name string) (Dir, error) {
	d, err := f.fs.OpenDir(name)
	if err != nil {
		return nil, err
	}
	return &faultDir{f: f, dir: d, path: name}, nil
}

func (f *Fault) Mkdir(name string) error {
	if err := f.fail(ClassWrite, "mkdir", name); err != nil {
		return err
	}
	return f.fs.Mkdir(name)
}

func (f *Fault) Remove(name string) error {
	if err := f.fail(ClassWrite, "remove", name); err != nil {
		return err
	}
	return f.fs.Remove(name)
}

func (f *Fault) Rename(oldname, newname string) error {
	if err := f.failLink("rename", oldname, newname); err != nil {
		return err
	}
	return f.fs.Rename(oldname, newname)
}

func (f *Fault) Link(oldname, newname string) error {
	if err := f.failLink("link", oldname, newname); err != nil {
		return err
	}
	return f.fs.Link(oldname, newname)
}

func (f *Fault) List(name string) ([]string, error) { return f.fs.List(name) }

func (f *Fault) Stat(name string) (fs.FileInfo, error) { return f.fs.Stat(name) }

func (f *Fault) Lock(name string) (io.Closer, error) {
	if err := f.fail(ClassWrite, "lock", name); err != nil {
		return nil, err
	}
	return f.fs.Lock(name)
}

func (f *Fault) LockExisting(name string) (io.Closer, error) {
	if err := f.fail(ClassWrite, "lock", name); err != nil {
		return nil, err
	}
	return f.fs.LockExisting(name)
}

func (f *Fault) LockCreate(name string) (io.Closer, error) {
	if err := f.fail(ClassWrite, "lock", name); err != nil {
		return nil, err
	}
	return f.fs.LockCreate(name)
}

func (f *Fault) LockDir(name string) (io.Closer, error) {
	if err := f.fail(ClassWrite, "lockdir", name); err != nil {
		return nil, err
	}
	return f.fs.LockDir(name)
}

func (f *Fault) Statfs(name string) (DiskSpace, error) { return f.fs.Statfs(name) }

// faultFile is an open file of a Fault.
type faultFile struct {
	f    *Fault
	file File
	path string
}

func (f *faultFile) Read(p []byte) (int, error) {
	if err := f.f.fail(ClassRead, "read", f.path); err != nil {
		return 0, err
	}
	return f.file.Read(p)
}

func (f *faultFile) ReadAt(p []byte, off int64) (int, error) {
	if err := f.f.fail(ClassRead, "read", f.path); err != nil {
		return 0, err
	}
	return f.file.ReadAt(p, off)
}

func (f *faultFile) Write(p []byte) (int, error) {
	if err := f.f.fail(ClassWrite, "write", f.path); err != nil {
		return 0, err
	}
	return f.file.Write(p)
}

func (f *faultFile) WriteAt(p []byte, off int64) (int, error) {
	if err := f.f.fail(ClassWrite, "write", f.path); err != nil {
		return 0, err
	}
	return f.file.WriteAt(p, off)
}

func (f *faultFile) Truncate(size int64) error {
	if err := f.f.fail(ClassWrite, "truncate", f.path); err != nil {
		return err
	}
	return f.file.Truncate(size)
}

func (f *faultFile) Sync() error {
	if err := f.f.fail(ClassSync, "sync", f.path); err != nil {
		return err
	}
	return f.file.Sync()
}

func (f *faultFile) Stat() (fs.FileInfo, error) { return f.file.Stat() }

func (f *faultFile) Close() error { return f.file.Close() }

// faultDir is an open directory of a Fault.
type faultDir struct {
	f    *Fault
	dir  Dir
	path string
}

func (d *faultDir) Sync() error {
	if err := d.f.fail(ClassSync, "sync", d.path); err != nil {
		return err
	}
	return d.dir.Sync()
}

func (d *faultDir) Close() error { return d.dir.Close() }
