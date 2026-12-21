// Package disk is the only way by which the storage engine reaches the disk.
// FS wraps a vfs.FS. No other code of the storage engine calls the vfs.FS.
//
// FS marks each error of the disk. An operation that changes the disk (a
// create, a write, a sync, a rename, a remove, and the make of a directory)
// fails with the mark diskerr.ErrWriteFailed. An operation that reads the
// disk (an open, a read, a list, a stat, the read of the free space) fails
// with the mark diskerr.ErrDataCorrupted. A read that gets fewer bytes than
// it asked for is also corrupted data, because the storage engine reads only
// the bytes that it knows a file has.
//
// The first failure breaks the FS. Fail also breaks it, for a failure that
// the storage engine finds itself, such as a bad checksum. The FS keeps the
// first error. After the break, every operation that changes the disk
// returns that error, and does not reach the disk. Reads still run, and each
// failed read returns the first error.
//
// The break waits for each operation that changes the disk and runs at that
// moment, also when another goroutine breaks the FS. No such operation starts
// while the break waits. So an operation that changes the disk reaches it
// before the break, or not at all.
//
// The goroutine that breaks the FS calls the function that New took, once,
// with the first error, and with no lock of the FS held. So the owner of the
// storage engine learns of the break from the goroutine that found it, also
// when that goroutine only reads. The function must not wait for an
// operation of the FS.
//
// FS is safe for concurrent use. A Writer is for one goroutine at a time.
// Many goroutines may call ReadAt of one Reader at the same time, and Close
// it after they all return.
package disk

import (
	"errors"
	"fmt"
	"io"
	"io/fs"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/internal/iogate"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// FS is a vfs.FS that marks its errors, and that the first failure breaks.
type FS struct {
	fs   vfs.FS
	gate *iogate.Gate
}

// New returns an FS on fsys. onBroken is the function that the goroutine that
// breaks the FS calls, once, with the first error. It can be nil.
func New(fsys vfs.FS, onBroken func(err error)) *FS {
	return &FS{fs: fsys, gate: iogate.New(onBroken)}
}

// Err returns the first error, or nil when the FS is not broken.
func (d *FS) Err() error {
	return d.gate.Err()
}

// Fail breaks the FS with err, unless it is broken, and returns the first
// error. err must not be nil. The caller marks err with diskerr for a
// failure of the disk or of the data. Fail puts that mark outside err, so
// that the mark holds the text around it, such as the name of the file.
// Fail marks another err, a defect that the storage engine found, with
// diskerr.ErrDefect. Fail waits until each
// operation that changes the disk and runs has ended, so the caller must not
// run one.
func (d *FS) Fail(err error) error {
	if !errors.Is(err, diskerr.ErrWriteFailed) && !errors.Is(err, diskerr.ErrDataCorrupted) && !errors.Is(err, diskerr.ErrDefect) {
		err = diskerr.Defect(err)
	}
	return d.gate.Fail(diskerr.Outside(err))
}

// runWrite runs fn as an operation that changes the disk. If the FS is
// already broken, runWrite returns the first error without calling fn or
// what. End runs in callGated before writeFailed so Fail can drain in-flight
// operations without deadlocking.
func (d *FS) runWrite(fn func() error, what func() string) error {
	if err := d.gate.Begin(); err != nil {
		return err
	}
	err := d.callGated(fn)
	if err != nil {
		return d.writeFailed(what(), err)
	}
	return nil
}

func (d *FS) callGated(fn func() error) error {
	defer d.gate.End()
	return fn()
}

// writeFailed breaks the FS with the failure of an operation that changes
// the disk, and returns the first error.
func (d *FS) writeFailed(what string, err error) error {
	if testport.Defect(defectKeepsNoFailure) {
		return nil
	}
	return d.Fail(diskerr.WriteFailed(fmt.Errorf("%s: %w", what, err)))
}

// defectKeepsNoFailure is the defect switch of the test-only build that makes
// the FS take a failed operation that changes the disk as one that did not
// fail: it does not break, so the storage engine goes on writing (SE-10).
const defectKeepsNoFailure = "disk_keeps_no_failure"

// readFailed breaks the FS with the failure of an operation that reads the
// disk, and returns the first error.
func (d *FS) readFailed(what string, err error) error {
	return d.Fail(diskerr.Corrupted(fmt.Errorf("%s: %w", what, err)))
}

// Create makes a new file at name, and returns a Writer of it.
func (d *FS) Create(name string) (*Writer, error) {
	var f vfs.File
	err := d.runWrite(func() error {
		var cerr error
		f, cerr = d.fs.Create(name)
		return cerr
	}, func() string { return "create the file " + name })
	if err != nil {
		return nil, err
	}
	return &Writer{d: d, f: f, name: name}, nil
}

// Mkdir makes the directory at name.
func (d *FS) Mkdir(name string) error {
	return d.runWrite(func() error {
		return d.fs.Mkdir(name)
	}, func() string { return "make the directory " + name })
}

// Rename renames the file at oldname to newname.
func (d *FS) Rename(oldname, newname string) error {
	return d.runWrite(func() error {
		return d.fs.Rename(oldname, newname)
	}, func() string { return "rename the file " + oldname + " to " + newname })
}

// Remove removes the file or the empty directory at name.
func (d *FS) Remove(name string) error {
	return d.runWrite(func() error {
		return d.fs.Remove(name)
	}, func() string { return "remove " + name })
}

// SyncDir makes the names in the directory at name durable.
func (d *FS) SyncDir(name string) error {
	openFailed := false
	return d.runWrite(func() error {
		dir, err := d.fs.OpenDir(name)
		if err != nil {
			openFailed = true
			return err
		}
		serr := dir.Sync()
		if cerr := dir.Close(); serr == nil {
			serr = cerr
		}
		return serr
	}, func() string {
		if openFailed {
			return "open the directory " + name + " to sync it"
		}
		return "sync the directory " + name
	})
}

// Open opens the file at name to read it.
func (d *FS) Open(name string) (*Reader, error) {
	f, err := d.fs.Open(name)
	if err != nil {
		return nil, d.readFailed("open the file "+name, err)
	}
	info, err := f.Stat()
	if err != nil {
		err = errors.Join(err, f.Close())
		return nil, d.readFailed("stat the file "+name, err)
	}
	return &Reader{d: d, f: f, name: name, size: info.Size()}, nil
}

// List returns the names in the directory at name.
func (d *FS) List(name string) ([]string, error) {
	names, err := d.fs.List(name)
	if err != nil {
		return nil, d.readFailed("list the directory "+name, err)
	}
	return names, nil
}

// Stat returns the information of the file or the directory at name. An
// error that nothing is at name is not a failure: it does not break the FS,
// and it has no mark, so that the caller can ask whether a name exists.
func (d *FS) Stat(name string) (fs.FileInfo, error) {
	info, err := d.fs.Stat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	if err != nil {
		return nil, d.readFailed("stat "+name, err)
	}
	return info, nil
}

// Avail returns the free space that the process can use on the disk that
// holds name. ok is false when the vfs.FS cannot read the space of its disk:
// that is not a failure. Any other error of the read breaks the FS, as the
// failure of a read of the disk.
func (d *FS) Avail(name string) (avail uint64, ok bool, err error) {
	space, err := d.fs.Statfs(name)
	if errors.Is(err, errors.ErrUnsupported) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, d.readFailed("read the free space of the disk of "+name, err)
	}
	return space.Avail, true, nil
}

// Writer writes a new file from its start to its end.
type Writer struct {
	d    *FS
	f    vfs.File
	name string
	size int64
}

// Name returns the name of the file.
func (w *Writer) Name() string { return w.name }

// Size returns the number of bytes that Write wrote.
func (w *Writer) Size() int64 { return w.size }

// Write writes all of p at the end of the file.
func (w *Writer) Write(p []byte) error {
	var n int
	return w.d.runWrite(func() error {
		var werr error
		n, werr = w.f.Write(p)
		w.size += int64(n)
		if werr == nil && n < len(p) {
			return io.ErrShortWrite
		}
		return werr
	}, func() string {
		return fmt.Sprintf("write %d bytes at the offset %d of the file %s", len(p), w.size-int64(n), w.name)
	})
}

// Sync makes the bytes of the file durable.
func (w *Writer) Sync() error {
	return w.d.runWrite(w.f.Sync, func() string { return "sync the file " + w.name })
}

// Close closes the file. After the FS broke, Close still closes the file, so
// that the file does not stay open, and returns the first error.
func (w *Writer) Close() error {
	err := w.f.Close()
	if first := w.d.Err(); first != nil {
		return first
	}
	if err != nil {
		return w.d.writeFailed("close the file "+w.name, err)
	}
	return nil
}

// Reader reads a file at offsets.
type Reader struct {
	d    *FS
	f    vfs.File
	name string
	size int64
}

// Name returns the name of the file.
func (r *Reader) Name() string { return r.name }

// Size returns the size of the file when Open opened it.
func (r *Reader) Size() int64 { return r.size }

// ReadAt reads len(p) bytes from the offset off. Fewer bytes is a failure.
func (r *Reader) ReadAt(p []byte, off int64) error {
	n, err := r.f.ReadAt(p, off)
	if n == len(p) {
		return nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		err = fmt.Errorf("the file ends after %d bytes: %w", off+int64(n), io.ErrUnexpectedEOF)
	}
	return r.d.readFailed(fmt.Sprintf("read %d bytes at the offset %d of the file %s", len(p), off, r.name), err)
}

// Close closes the file.
func (r *Reader) Close() error {
	if err := r.f.Close(); err != nil {
		return r.d.readFailed("close the file "+r.name, err)
	}
	return nil
}
