package backup

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"syscall"

	"github.com/osmiadb/osmia/internal/environment/atomicfile"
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
	path := r.Path()
	if err := atomicfile.Write(r.fs, r.dir, path, data); err != nil {
		return diskerr.WriteFailed(fmt.Errorf("write backup record %s: %w", path, err))
	}
	return nil
}

func (r fileRecord) Remove() error {
	path := r.Path()
	removedRec, err := removeFileIfExists(r.fs, path)
	if err != nil {
		return diskerr.WriteFailed(fmt.Errorf("remove backup record %s: %w", path, err))
	}
	removedTmp, err := atomicfile.RemoveTemp(r.fs, path)
	if err != nil {
		return diskerr.WriteFailed(fmt.Errorf("remove backup record temp file %s: %w", path, err))
	}
	if removedRec || removedTmp {
		if err := syncDir(r.fs, r.dir); err != nil {
			return diskerr.WriteFailed(fmt.Errorf("sync directory %s after removing backup record %s: %w", r.dir, path, err))
		}
	}
	return nil
}

func removeFileIfExists(fsys vfs.FS, path string) (bool, error) {
	err := fsys.Remove(path)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func removeStaleRecordTemp(fsys vfs.FS, dir string) error {
	path := filepath.Join(dir, RecordFile)
	removedTmp, err := atomicfile.RemoveTemp(fsys, path)
	if err != nil {
		return diskerr.WriteFailed(fmt.Errorf("remove stale backup record temp file %s: %w", path, err))
	}
	if removedTmp {
		if err := syncDir(fsys, dir); err != nil {
			return diskerr.WriteFailed(fmt.Errorf("sync directory %s after removing stale backup record temp file: %w", dir, err))
		}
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
			// Verify a concurrent creator made a directory rather than a file.
			existing, serr := fsys.Stat(dir)
			if serr != nil {
				return created, fmt.Errorf("read the data directory %s: %w", dir, serr)
			}
			if !existing.IsDir() {
				return created, fmt.Errorf("the data directory %s is not a directory", dir)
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
