package backup

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"syscall"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/opt"
)

type fileRecord struct {
	fs  vfs.FS
	dir string
}

// NewFileRecord returns a Record backed by <dir>/backup-state on fsys.
func NewFileRecord(fsys vfs.FS, dir string) Record {
	return fileRecord{fs: fsys, dir: dir}
}

func (r fileRecord) Path() string { return filepath.Join(r.dir, RecordFile) }

func (r fileRecord) Load() (opt.Val[[]byte], error) {
	data, err := vfs.ReadFile(r.fs, r.Path())
	if errors.Is(err, fs.ErrNotExist) {
		return opt.None[[]byte](), nil
	}
	if err != nil {
		return opt.None[[]byte](), err
	}
	return opt.Some(data), nil
}

func (r fileRecord) Save(data []byte) error {
	path := filepath.Join(r.dir, RecordFile)
	if err := writeAtomicFile(r.fs, r.dir, path, data); err != nil {
		return diskerr.WriteFailed(fmt.Errorf("write backup record %s: %w", path, err))
	}
	return nil
}

func (r fileRecord) Remove() error {
	path := filepath.Join(r.dir, RecordFile)
	err := r.fs.Remove(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return diskerr.WriteFailed(fmt.Errorf("remove backup record %s: %w", path, err))
	}
	if err := syncDir(r.fs, r.dir); err != nil {
		return diskerr.WriteFailed(fmt.Errorf("sync directory %s after removing backup record %s: %w", r.dir, path, err))
	}
	return nil
}

func writeAtomicFile(fsys vfs.FS, dir, path string, data []byte) error {
	tmp := path + ".tmp"
	if err := fsys.Remove(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove stale temp file %s: %w", tmp, err)
	}
	f, err := fsys.Create(tmp)
	if err != nil {
		return fmt.Errorf("create temp file %s: %w", tmp, err)
	}
	werr := writeAllBytes(f, data)
	serr := f.Sync()
	cerr := f.Close()
	if err := errors.Join(werr, serr, cerr); err != nil {
		_ = fsys.Remove(tmp)
		return fmt.Errorf("write and sync temp file %s: %w", tmp, err)
	}
	if err := fsys.Rename(tmp, path); err != nil {
		_ = fsys.Remove(tmp)
		return fmt.Errorf("rename temp file %s to %s: %w", tmp, path, err)
	}
	if err := syncDir(fsys, dir); err != nil {
		return fmt.Errorf("sync directory %s after writing %s: %w", dir, path, err)
	}
	return nil
}

func writeAllBytes(w io.Writer, b []byte) error {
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

// makeDataDirTrack creates dir and any missing parents, syncing each parent
// (also when dir already exists), and returns the directories created in
// creation order.
func makeDataDirTrack(fsys vfs.FS, dir string) ([]string, error) {
	dir = filepath.Clean(dir)
	parent := filepath.Join(dir, "..")
	var created []string
	info, err := fsys.Stat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if parent != dir {
			pc, perr := makeDataDirTrack(fsys, parent)
			created = append(created, pc...)
			if perr != nil {
				return created, perr
			}
		}
		if err := fsys.Mkdir(dir); err != nil {
			if !errors.Is(err, fs.ErrExist) {
				return created, fmt.Errorf("make the data directory %s: %w", dir, err)
			}
		} else {
			created = append(created, dir)
		}
	case err != nil:
		return nil, fmt.Errorf("read the data directory %s: %w", dir, err)
	case !info.IsDir():
		return nil, fmt.Errorf("the data directory %s is not a directory", dir)
	}
	if parent == dir {
		return created, nil
	}
	if err := syncDir(fsys, parent); err != nil {
		return created, err
	}
	return created, nil
}

func removeEmptyCreatedDirs(fsys vfs.FS, created []string) error {
	var errs error
	for i := len(created) - 1; i >= 0; i-- {
		dir := created[i]
		if err := fsys.Remove(dir); err != nil {
			if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTEMPTY) || errors.Is(err, syscall.EEXIST) {
				return errs
			}
			errs = errors.Join(errs, err)
			return errs
		}
		parent := filepath.Join(filepath.Clean(dir), "..")
		if parent != filepath.Clean(dir) {
			errs = errors.Join(errs, syncDir(fsys, parent))
		}
	}
	return errs
}

// syncDir makes the entries of dir durable.
func syncDir(fsys vfs.FS, dir string) error {
	d, err := fsys.OpenDir(dir)
	if err != nil {
		return err
	}
	serr := d.Sync()
	cerr := d.Close()
	return errors.Join(serr, cerr)
}
