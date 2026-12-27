package engine

import (
	"sync"

	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/cache"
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
//
// Lock order: mu is a leaf lock with respect to Engine locks and manifest
// Dir.mu; memlimit.Account.mu is acquired only beneath mu. tables never
// acquires any Engine lock, Dir.mu, or filepool lock while holding mu.
// manifest.Dir invokes Engine.leaving (which calls forget) without holding
// Dir.mu; datafile.Open and valuefile.OpenFile run inside once.Do after mu is
// released. Hits on reader and valueReader take only RLock.
type tables struct {
	fs      *disk.FS
	files   *filepool.Group[*disk.Reader]
	blocks  *cache.Cache
	storeID uint32
	acct    *memlimit.Account

	mu sync.RWMutex
	m  map[base.FileName]*table
	v  map[base.FileName]*valueTable

	// onMiss, when set, is called with no lock held after reader or
	// valueReader found no table under RLock, and before it takes the write
	// lock. Only tests set it.
	onMiss func()
}

func newTables(fs *disk.FS, files *filepool.Group[*disk.Reader], blocks *cache.Cache, storeID uint32, budget *memlimit.Budget) tables {
	return tables{
		fs:      fs,
		files:   files,
		blocks:  blocks,
		storeID: storeID,
		acct:    budget.Account(memlimit.TableReaders),
		m:       map[base.FileName]*table{},
		v:       map[base.FileName]*valueTable{},
	}
}

// table is the Reader of one data file, which the first read opens once.
type table struct {
	once      sync.Once
	r         *datafile.Reader
	err       error
	bytes     int64
	forgotten bool
}

// valueTable is the Reader of one value file, which the first read opens
// once.
type valueTable struct {
	once sync.Once
	r    *valuefile.Reader
	err  error
}

// reader returns the Reader of the data file f, and opens it on the first
// call. Hits take only RLock. Readers that miss at the same time coalesce onto
// one open. A failed open broke the engine, so the table keeps its error.
func (ts *tables) reader(f manifest.DataFile) (*datafile.Reader, error) {
	ts.mu.RLock()
	t := ts.m[f.Name]
	ts.mu.RUnlock()
	if t == nil {
		if ts.onMiss != nil {
			ts.onMiss()
		}
		ts.mu.Lock()
		t = ts.m[f.Name]
		if t == nil {
			t = &table{}
			ts.m[f.Name] = t
		}
		ts.mu.Unlock()
	}
	t.once.Do(func() {
		file := &openFile{files: ts.files, name: f.Name, size: int64(f.Size)}
		t.r, t.err = datafile.Open(ts.fs, file, ts.storeID, f.Name, f.TailChecksum, ts.blocks)
		if t.err == nil {
			n := t.r.MemoryBytes()
			ts.mu.Lock()
			if !t.forgotten {
				t.bytes = n
				ts.acct.Add(n)
			}
			ts.mu.Unlock()
		}
	})
	return t.r, t.err
}

// valueReader returns the Reader of the value file f, and opens it on the
// first call. Hits take only RLock. Readers that miss at the same time
// coalesce onto one open. A failed open broke the engine, so the table keeps
// its error.
func (ts *tables) valueReader(f manifest.ValueFile) (*valuefile.Reader, error) {
	ts.mu.RLock()
	t := ts.v[f.Name]
	ts.mu.RUnlock()
	if t == nil {
		if ts.onMiss != nil {
			ts.onMiss()
		}
		ts.mu.Lock()
		t = ts.v[f.Name]
		if t == nil {
			t = &valueTable{}
			ts.v[f.Name] = t
		}
		ts.mu.Unlock()
	}
	t.once.Do(func() {
		file := &openFile{files: ts.files, name: f.Name, size: int64(f.Size)}
		t.r, t.err = valuefile.OpenFile(ts.fs, file, f.Name.String(), f.TailChecksum)
	})
	return t.r, t.err
}

// forget drops the table of the name and releases its TableReaders bytes.
func (ts *tables) forget(name base.FileName) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if t, ok := ts.m[name]; ok {
		delete(ts.m, name)
		t.forgotten = true
		if t.bytes != 0 {
			ts.acct.Add(-t.bytes)
			t.bytes = 0
		}
	}
	delete(ts.v, name)
}

// close drops every cached reader and closes the TableReaders account.
func (ts *tables) close() {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	clear(ts.m)
	clear(ts.v)
	ts.acct.Close()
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
	err = base.JoinErr(err, h.Release())
	return err
}

// Size returns the size of the file that the manifest records. The open
// checked it for each file of the manifest, and the switch for each new file.
func (f *openFile) Size() int64 { return f.size }
