// Package vfs is the only way that the server reaches the disk. Code opens,
// writes, syncs, and renames files through an FS, so that a test can give it
// another disk.
//
// The package has these implementations of FS:
//
//   - OS, the disk of the operating system,
//   - Mem, a disk in memory, for a server that does not persist its data,
//   - Watch, which reports each write and each sync of another FS that does
//     not return within a fixed time,
//   - Fault, which makes reads, writes, and syncs of another FS fail on demand,
//   - Recording, a disk in memory that records each change and each sync, and
//     rebuilds the disk that a crash at any point between them leaves.
//
// Fault and Recording are only in the test-only build.
//
// A file or a directory is durable only after a sync. Sync on a File makes the
// data and the size of the file durable. It does not make the name of the file
// durable. Sync on a Dir makes the names in the directory durable: the files
// and directories that were made, removed, renamed, or linked in it.
package vfs

import (
	"errors"
	"io"
	"io/fs"
	"path/filepath"
	"syscall"
)

// FS is a disk. Each path names a file or a directory on the disk. OS starts
// a relative path at the working directory of the process, and Mem starts it
// at its root.
type FS interface {
	// Create makes a new empty file at name, and opens it for reading and
	// writing. It fails when a file or a directory exists at name.
	Create(name string) (File, error)
	// Open opens the file at name for reading. It fails when name is a
	// directory.
	Open(name string) (File, error)
	// OpenReadWrite opens the file at name for reading and writing. It does
	// not change the data of the file. It fails when no file exists at name.
	OpenReadWrite(name string) (File, error)
	// OpenDir opens the directory at name, so that the caller can sync it.
	OpenDir(name string) (Dir, error)
	// Mkdir makes a new empty directory at name. It fails when a file or a
	// directory exists at name.
	Mkdir(name string) error
	// Remove removes the file or the empty directory at name.
	Remove(name string) error
	// Rename moves the file or the directory at oldname to newname. When a
	// file exists at newname, Rename replaces it. It fails when a directory
	// exists at newname.
	Rename(oldname, newname string) error
	// Link makes newname a second name of the file at oldname. It fails when
	// a file or a directory exists at newname.
	Link(oldname, newname string) error
	// List returns the names in the directory at name, sorted.
	List(name string) ([]string, error)
	// Stat describes the file or the directory at name.
	Stat(name string) (fs.FileInfo, error)
	// Lock takes an exclusive lock on the file at name, and makes the file
	// when it does not exist. It fails when another Lock holds the file,
	// also when that Lock is in the same process. On return, the locked file
	// is the file currently at name (not an unlinked or replaced file), and
	// Close releases the lock. On unix, a symlink at name is refused.
	Lock(name string) (io.Closer, error)
	// LockExisting takes an exclusive lock on the existing file at name
	// without creating it. It returns fs.ErrNotExist when no file exists at
	// name, and follows the same exclusivity, path-identity, and symlink
	// rules as Lock.
	LockExisting(name string) (io.Closer, error)
	// LockCreate creates a new empty file at name and takes an exclusive lock
	// on it. It returns fs.ErrExist when a file, directory, or symlink already
	// exists at name (or replaces the created file, or writes to it, before
	// locking completes), and returns fs.ErrNotExist when the created file is
	// unlinked before locking completes. When the lock itself fails for a
	// reason other than another holder, it removes the file that it made, if
	// that file is still empty. It follows the same exclusivity, path-identity,
	// and symlink rules as Lock.
	LockCreate(name string) (io.Closer, error)
	// LockDir takes an exclusive lock on the existing directory at name. It
	// creates neither name nor any file inside it. It fails when name does not
	// exist, when name is not a directory, or when another LockDir holds the
	// directory, also when that LockDir is in the same process. It fails with
	// fs.ErrNotExist when the directory is removed or replaced before the lock
	// is taken. Close releases the lock.
	LockDir(name string) (io.Closer, error)
	// Statfs returns the space of the disk that holds name.
	Statfs(name string) (DiskSpace, error)
	RootOpener
}

// File is an open file. Read and Write start at the beginning of the file,
// and each moves on by the number of bytes it read or wrote. ReadAt and
// WriteAt do not move that position. A File is safe for use by many
// goroutines at the same time, but the position of Read and Write is shared.
type File interface {
	io.Reader
	io.ReaderAt
	io.Writer
	io.WriterAt
	io.Closer
	// Truncate changes the size of the file to size. When the file grows,
	// the new bytes are zero.
	Truncate(size int64) error
	// Sync makes the data and the size of the file durable.
	Sync() error
	// Stat describes the file.
	Stat() (fs.FileInfo, error)
}

// Dir is an open directory.
type Dir interface {
	// Sync makes the names in the directory durable.
	Sync() error
	io.Closer
}

// DiskBytes is a byte count for disk capacity and free space.
type DiskBytes uint64

// DiskSpace is the space of a disk, in bytes.
type DiskSpace struct {
	// Total is the size of the disk.
	Total uint64
	// Used is the space that files use.
	Used uint64
	// Avail is the free space that the process can use.
	Avail uint64
}

// MkdirAll makes the directory at name and each parent that does not exist.
// It does nothing when the directory exists. It fails when a file exists at
// name or at a parent.
func MkdirAll(fsys FS, name string) error {
	name = filepath.Clean(name)
	info, err := fsys.Stat(name)
	if err == nil {
		if !info.IsDir() {
			return pathError("mkdir", name, syscall.ENOTDIR)
		}
		return nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if parent := filepath.Dir(name); parent != name {
		if err := MkdirAll(fsys, parent); err != nil {
			return err
		}
	}
	if err := fsys.Mkdir(name); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return nil
}

// RemoveAll removes the file or the directory at name, and everything in the
// directory. It does nothing when nothing exists at name. It stops at the
// first error.
func RemoveAll(fsys FS, name string) error {
	info, err := fsys.Stat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.IsDir() {
		names, err := fsys.List(name)
		if err != nil {
			return err
		}
		for _, n := range names {
			if err := RemoveAll(fsys, filepath.Join(name, n)); err != nil {
				return err
			}
		}
	}
	return fsys.Remove(name)
}

// ReadFile returns the whole data of the file at name.
func ReadFile(fsys FS, name string) (data []byte, err error) {
	f, err := fsys.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	return io.ReadAll(f)
}

// pathError returns the error of the operation op on the path.
func pathError(op, path string, err error) error {
	return &fs.PathError{Op: op, Path: path, Err: err}
}
