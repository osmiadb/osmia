package vfs

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"syscall"
)

// The modes of new files and directories. Only the owner of the process can
// read and change the data.
const (
	fileMode fs.FileMode = 0o600
	dirMode  fs.FileMode = 0o700
)

// OS is the disk of the operating system. Its methods call the os package.
type OS struct{}

// Create makes a new empty file at name, and opens it for reading and
// writing.
func (OS) Create(name string) (File, error) {
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, fileMode)
	if err != nil {
		return nil, err
	}
	return f, nil
}

// Open opens the file at name for reading.
func (OS) Open(name string) (File, error) {
	f, err := openKind(name, false)
	if err != nil {
		return nil, err
	}
	return f, nil
}

// OpenReadWrite opens the file at name for reading and writing.
func (OS) OpenReadWrite(name string) (File, error) {
	f, err := os.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	return f, nil
}

// OpenDir opens the directory at name.
func (OS) OpenDir(name string) (Dir, error) {
	f, err := openKind(name, true)
	if err != nil {
		return nil, err
	}
	return f, nil
}

// openKind opens name for reading. It fails when name is a directory and dir
// is false, or when name is a file and dir is true.
func openKind(name string, dir bool) (*os.File, error) {
	f, err := os.Open(name)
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

// Mkdir makes a new empty directory at name.
func (OS) Mkdir(name string) error { return os.Mkdir(name, dirMode) }

// Remove removes the file or the empty directory at name.
func (OS) Remove(name string) error { return os.Remove(name) }

// Rename moves the file or the directory at oldname to newname.
func (OS) Rename(oldname, newname string) error { return os.Rename(oldname, newname) }

// Link makes newname a second name of the file at oldname.
func (OS) Link(oldname, newname string) error { return os.Link(oldname, newname) }

// List returns the names in the directory at name, sorted.
func (OS) List(name string) ([]string, error) {
	entries, err := os.ReadDir(name)
	if err != nil {
		return nil, err
	}
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name()
	}
	return names, nil
}

// Stat describes the file or the directory at name.
func (OS) Stat(name string) (fs.FileInfo, error) { return os.Stat(name) }

// Lock takes an exclusive lock on the file at name. The lock is flock(2) on
// the open file, so a second Lock on the same file fails, also in the same
// process.
func (OS) Lock(name string) (io.Closer, error) {
	return lockOS(name, os.O_CREATE, nil)
}

// LockExisting takes an exclusive lock on the existing file at name without
// creating it.
func (OS) LockExisting(name string) (io.Closer, error) {
	return lockOS(name, 0, nil)
}

// LockCreate creates a new empty file at name and takes an exclusive lock on
// it.
func (OS) LockCreate(name string) (io.Closer, error) {
	return lockOS(name, os.O_CREATE|os.O_EXCL, nil)
}

// fileLock owns an *os.File holding an exclusive flock(2) lock.
type fileLock struct{ f *os.File }

// Close releases the lock via closeLocked. A second call returns an error that
// matches os.ErrClosed. Concurrent calls are safe, because os.File counts the
// references to its descriptor.
func (l *fileLock) Close() error { return closeLocked(l.f) }

// closeLocked unlocks f's open file description before closing f. On Unix,
// CLONE_VFORK suspends only the calling thread of forkExec, so another
// thread's Close can run while a child still holds a duplicate O_CLOEXEC
// descriptor before execve; unlocking the open file description ensures the
// lock is released before Close returns.
func closeLocked(f *os.File) error {
	return errors.Join(unlockErr(f), f.Close())
}

func unlockErr(f *os.File) error {
	if err := unlockFlock(f); err != nil {
		return pathError("unlock", f.Name(), err)
	}
	return nil
}

// lockOS opens name with lockOpenFlags(extraFlags), acquires flock(2), and
// verifies via f.Stat and os.Lstat that the locked inode is still the entry
// at name. afterOpen, when non-nil, runs once between open and flock. With
// O_EXCL, the file must still be empty once it is locked, or the call returns
// fs.ErrExist: another caller can lock and write the file between the open and
// flock. A flock failure other than contention removes the file that the open
// made, when it is still empty.
func lockOS(name string, extraFlags int, afterOpen func(*os.File)) (io.Closer, error) {
	create := extraFlags&os.O_CREATE != 0
	excl := extraFlags&os.O_EXCL != 0
	for {
		f, err := os.OpenFile(name, lockOpenFlags(extraFlags), fileMode)
		if err != nil {
			return nil, err
		}
		// The identity of the open file, which the checks of the entry at
		// name compare with.
		fi, err := f.Stat()
		if err != nil {
			err = pathError("lock", name, err)
			if cerr := f.Close(); cerr != nil {
				err = errors.Join(err, cerr)
			}
			return nil, err
		}
		if afterOpen != nil {
			cb := afterOpen
			afterOpen = nil
			cb(f)
		}
		if err := flock(f); err != nil {
			// With contention, another holder has the file, so it stays.
			contended := errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN)
			err = pathError("lock", name, err)
			if excl && !contended {
				err = errors.Join(err, removeSame(name, fi))
			}
			if cerr := f.Close(); cerr != nil {
				err = errors.Join(err, cerr)
			}
			return nil, err
		}
		pi, perr := os.Lstat(name)
		same := perr == nil && os.SameFile(fi, pi)
		if same && (!excl || pi.Size() == 0) {
			return &fileLock{f: f}, nil
		}
		if cerr := closeLocked(f); cerr != nil {
			return nil, cerr
		}
		if perr != nil && !errors.Is(perr, fs.ErrNotExist) {
			return nil, pathError("lock", name, perr)
		}
		switch {
		case excl && errors.Is(perr, fs.ErrNotExist):
			return nil, pathError("lock", name, perr)
		case excl:
			return nil, pathError("lock", name, syscall.EEXIST)
		case !create && errors.Is(perr, fs.ErrNotExist):
			return nil, pathError("lock", name, perr)
		}
		// The file was unlinked or replaced between open and flock; retry.
	}
}

// removeSame removes the entry at name when it is still the file of fi and
// that file is empty. A file with data belongs to the caller that wrote it.
func removeSame(name string, fi fs.FileInfo) error {
	pi, err := os.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !os.SameFile(fi, pi) || pi.Size() != 0 {
		return nil
	}
	return os.Remove(name)
}

// LockDir takes an exclusive flock(2) lock on the existing directory at name.
// It creates neither name nor any file inside it.
func (OS) LockDir(name string) (io.Closer, error) {
	f, err := openKind(name, true)
	if err != nil {
		return nil, err
	}
	if err := lockOpenedDir(f, name); err != nil {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
		return nil, err
	}
	return &fileLock{f: f}, nil
}

// lockOpenedDir locks f, which was opened from name. The holder of a lock can
// remove the directory before it releases the lock, so the lock counts only
// when f is still the directory at name.
func lockOpenedDir(f *os.File, name string) error {
	if err := flock(f); err != nil {
		return pathError("lockdir", name, err)
	}
	if err := verifyLockedDir(f, name); err != nil {
		return errors.Join(err, unlockErr(f))
	}
	return nil
}

// verifyLockedDir reports whether f is still the directory at name.
func verifyLockedDir(f *os.File, name string) error {
	held, err := f.Stat()
	if err != nil {
		return err
	}
	now, err := os.Stat(name)
	if err != nil {
		return err
	}
	if !os.SameFile(held, now) {
		return pathError("lockdir", name, syscall.ENOENT)
	}
	return nil
}

// Statfs returns the space of the disk that holds name.
func (OS) Statfs(name string) (DiskSpace, error) {
	s, err := statfs(name)
	if err != nil {
		return DiskSpace{}, pathError("statfs", name, err)
	}
	return s, nil
}
