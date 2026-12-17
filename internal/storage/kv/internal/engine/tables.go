package engine

import (
	"errors"
	"sync"

	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/valuefile"
)

// tables keeps a datafile.Reader for each data file that a read opened: its
// root, its filter, and its properties, and a valuefile.Reader for each
// value file that a read opened: its table of the ordinals. A datafile.Reader
// reads the blocks through the cache of blocks. Both read the file through
// the cache of open files, so a table keeps no file open. A table leaves
// when its file leaves the disk.
type tables struct {
	mu sync.Mutex
	m  map[base.FileName]*table
	v  map[base.FileName]*valueTable
}

// table is the Reader of one data file, which the first read opens once.
type table struct {
	once sync.Once
	r    *datafile.Reader
	err  error
}

// valueTable is the Reader of one value file, which the first read opens
// once.
type valueTable struct {
	once sync.Once
	r    *valuefile.Reader
	err  error
}

// reader returns the Reader of the data file f, and opens it on the first
// call. Readers that ask at the same time wait for one open. A failed open
// broke the engine, so the table keeps its error.
func (e *Engine) reader(f manifest.DataFile) (*datafile.Reader, error) {
	e.tables.mu.Lock()
	t := e.tables.m[f.Name]
	if t == nil {
		t = &table{}
		e.tables.m[f.Name] = t
	}
	e.tables.mu.Unlock()
	t.once.Do(func() {
		file := &openFile{files: e.files, name: f.Name, size: int64(f.Size)}
		t.r, t.err = datafile.Open(e.fs, file, e.storeID, f.Name, f.TailChecksum, e.blocks)
	})
	return t.r, t.err
}

// valueReader returns the Reader of the value file f, and opens it on the
// first call. Readers that ask at the same time wait for one open. A failed
// open broke the engine, so the table keeps its error.
func (e *Engine) valueReader(f manifest.ValueFile) (*valuefile.Reader, error) {
	e.tables.mu.Lock()
	t := e.tables.v[f.Name]
	if t == nil {
		t = &valueTable{}
		e.tables.v[f.Name] = t
	}
	e.tables.mu.Unlock()
	t.once.Do(func() {
		file := &openFile{files: e.files, name: f.Name, size: int64(f.Size)}
		t.r, t.err = valuefile.OpenFile(e.fs, file, f.Name.String(), f.TailChecksum)
	})
	return t.r, t.err
}

// forget drops the table of the name.
func (t *tables) forget(name base.FileName) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.m, name)
	delete(t.v, name)
}

// openFile is a datafile.File and a valuefile.File that opens the file through the cache of open
// files for each read, so that the file stays open only while a read uses
// it, or while the cache keeps it.
type openFile struct {
	files *filepool.Group[*disk.Reader]
	name  base.FileName
	size  int64
}

var (
	_ datafile.File  = (*openFile)(nil)
	_ valuefile.File = (*openFile)(nil)
)

// ReadAt reads len(p) bytes from the offset off.
func (f *openFile) ReadAt(p []byte, off int64) error {
	h, err := f.files.Open(f.name.String())
	if err != nil {
		return err
	}
	err = h.File().ReadAt(p, off)
	if rerr := h.Release(); rerr != nil && !errors.Is(err, rerr) {
		err = errors.Join(err, rerr)
	}
	return err
}

// Size returns the size of the file that the manifest records. The open
// checked it for each file of the manifest, and the switch for each new file.
func (f *openFile) Size() int64 { return f.size }
