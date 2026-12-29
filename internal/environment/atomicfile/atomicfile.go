// Package atomicfile writes files atomically using a sibling temporary file,
// File.Sync, File.Close, Rename, and Dir.Sync.
package atomicfile

import (
	"errors"
	"fmt"
	"io"
	"io/fs"

	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// RemoveTemp removes path+".tmp" if it exists and reports whether a file was
// removed.
func RemoveTemp(fsys vfs.FS, path string) (bool, error) {
	tmp := path + ".tmp"
	err := fsys.Remove(tmp)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("remove stale temp file %s: %w", tmp, err)
	}
	return true, nil
}

// WriteTemp removes any stale path+".tmp" file, creates path+".tmp" with
// owner-only permissions (0600 on OS filesystems), writes all bytes of data,
// syncs, and closes it. On error it attempts to remove path+".tmp" before
// returning the error. Error messages never include data.
func WriteTemp(fsys vfs.FS, path string, data []byte) error {
	if _, err := RemoveTemp(fsys, path); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := fsys.Create(tmp)
	if err != nil {
		return fmt.Errorf("create temp file %s: %w", tmp, err)
	}
	werr := writeAll(f, data)
	serr := f.Sync()
	cerr := f.Close()
	if err := errors.Join(werr, serr, cerr); err != nil {
		_ = fsys.Remove(tmp)
		return fmt.Errorf("write and sync temp file %s: %w", tmp, err)
	}
	return nil
}

// CommitTemp renames path+".tmp" to path and syncs dir. On rename failure it
// attempts to remove path+".tmp" before returning the error.
func CommitTemp(fsys vfs.FS, dir, path string) error {
	tmp := path + ".tmp"
	if err := fsys.Rename(tmp, path); err != nil {
		_ = fsys.Remove(tmp)
		return fmt.Errorf("rename temp file %s to %s: %w", tmp, path, err)
	}
	d, err := fsys.OpenDir(dir)
	if err != nil {
		return fmt.Errorf("open directory %s to sync %s: %w", dir, path, err)
	}
	serr := d.Sync()
	cerr := d.Close()
	if err := errors.Join(serr, cerr); err != nil {
		return fmt.Errorf("sync directory %s after writing %s: %w", dir, path, err)
	}
	return nil
}

// Write atomically replaces path inside dir with data using path+".tmp".
// It removes any stale temp file first, writes all bytes, syncs and closes
// the temp file, renames it to path, and syncs and closes dir. On write,
// sync, close, or rename failure it attempts to remove the temp file before
// returning the error. Error messages never include data.
func Write(fsys vfs.FS, dir, path string, data []byte) error {
	if err := WriteTemp(fsys, path, data); err != nil {
		return err
	}
	return CommitTemp(fsys, dir, path)
}

func writeAll(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}
