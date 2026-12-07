package cache

import (
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
)

// openFile is a file that Files opened or opens.
type openFile struct {
	owner *Files
	name  base.FileName
	// done is closed when the open ends. r and err are its result.
	done chan struct{}
	r    *disk.Reader
	err  error
	// refs is the number of readers that use the file, and of the readers
	// that wait for its open.
	refs int
	// evicted says that the file left the map: it closes on its last
	// Release.
	evicted bool
	// prev and next link the files in the pool LRU that no reader uses, from
	// the most recently used.
	prev, next *openFile
}

// FilePool bounds the total number of open files across attached stores in
// one LRU list. It is safe for concurrent use.
type FilePool struct {
	max int

	mu sync.Mutex
	// unused lists the open files across all stores that no reader uses, from
	// the most recently used (head) to the least recently used (tail).
	head, tail *openFile
	// open is the total number of open files across all attached stores.
	open   int
	stores []*Files
}

// NewFilePool returns a FilePool that keeps at most limit unused files open
// across all attached stores.
func NewFilePool(limit int) *FilePool {
	return &FilePool{
		max: max(limit, 0),
	}
}

// Attach creates a Files for the store id using fsys and dir, sharing the
// pool's open-file limit.
func (p *FilePool) Attach(store uint32, fsys *disk.FS, dir string) *Files {
	f := &Files{
		pool:  p,
		store: store,
		fs:    fsys,
		dir:   dir,
		files: map[base.FileName]*openFile{},
	}
	p.mu.Lock()
	p.stores = append(p.stores, f)
	p.mu.Unlock()
	return f
}

// Count returns the total number of open files across the pool. It is above
// the limit only while readers use more files than the limit.
func (p *FilePool) Count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.open
}

// Close closes the files across all attached stores that no reader uses, and
// evicts the others, so that they close on their last Release. It returns
// the first error of a close.
func (p *FilePool) Close() error {
	p.mu.Lock()
	var toClose []*openFile
	for of := p.head; of != nil; of = p.head {
		p.unlink(of)
		of.owner.forget(of)
		of.owner.open--
		p.open--
		toClose = append(toClose, of)
	}
	for _, f := range p.stores {
		for _, name := range slices.SortedFunc(maps.Keys(f.files), base.FileName.Compare) {
			f.forget(f.files[name])
		}
	}
	p.stores = nil
	p.mu.Unlock()
	var first error
	for _, of := range toClose {
		if err := of.r.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// trim takes the least recently used files out while more files are open
// across the pool than the limit, and returns them so the caller closes them
// after releasing p.mu.
func (p *FilePool) trim() []*openFile {
	var toClose []*openFile
	for p.open > p.max && p.tail != nil {
		of := p.tail
		p.unlink(of)
		of.owner.forget(of)
		of.owner.open--
		p.open--
		toClose = append(toClose, of)
	}
	return toClose
}

func (p *FilePool) pushHead(of *openFile) {
	of.prev, of.next = nil, p.head
	if p.head != nil {
		p.head.prev = of
	} else {
		p.tail = of
	}
	p.head = of
}

func (p *FilePool) unlink(of *openFile) {
	if of.prev != nil {
		of.prev.next = of.next
	} else {
		p.head = of.next
	}
	if of.next != nil {
		of.next.prev = of.prev
	} else {
		p.tail = of.prev
	}
	of.prev, of.next = nil, nil
}

// Files keeps files open for one store through its disk.FS, sharing a
// FilePool's limit on the number of open files. It is safe for concurrent use.
type Files struct {
	pool  *FilePool
	store uint32
	fs    *disk.FS
	dir   string

	// files and open are guarded by pool.mu.
	files map[base.FileName]*openFile
	open  int

	// onWait, when set, is called when a reader starts to wait for the open
	// of another reader. Only tests set it.
	onWait func(base.FileName)
}

// NewFiles returns a Files that opens the files of the directory dir of fsys,
// and keeps at most limit files open that no reader uses.
func NewFiles(fsys *disk.FS, dir string, limit int) *Files {
	return NewFilePool(limit).Attach(0, fsys, dir)
}

// Count returns the number of open files of this store. It is above the
// pool's limit only while readers use more files than the limit.
func (f *Files) Count() int {
	f.pool.mu.Lock()
	defer f.pool.mu.Unlock()
	return f.open
}

// File is an open file that Files.Open returned. The zero File holds no
// file.
type File struct {
	f  *Files
	of *openFile
}

// Reader returns the reader of the file. Many goroutines may call its ReadAt
// at the same time. The caller must not close it, and must not use it after
// Release.
func (h *File) Reader() *disk.Reader { return h.of.r }

// Release tells Files that the reader no longer reads the file, and makes h
// the zero File. When the file is then unused and more files are open across
// the pool than the limit, or the file was evicted, Release closes it, and
// returns the error of closing a file owned by this Files. Release of the zero
// File does nothing.
func (h *File) Release() error {
	f, of := h.f, h.of
	*h = File{}
	if f == nil {
		return nil
	}
	p := f.pool
	p.mu.Lock()
	if of.refs <= 0 {
		p.mu.Unlock()
		panic("cache: Release of a file that the File no longer holds")
	}
	of.refs--
	if of.refs > 0 {
		p.mu.Unlock()
		return nil
	}
	if of.evicted {
		f.open--
		p.open--
		p.mu.Unlock()
		return of.r.Close()
	}
	p.pushHead(of)
	toClose := p.trim()
	p.mu.Unlock()
	return closeEvicted(f, toClose)
}

// Open returns the open file of name. When the file is not open, Open opens
// it in the goroutine of the caller. When another reader opens the same file,
// Open waits for that open, and returns its file or its error. An error of
// the open is not kept: the next Open of the name opens the file again.
func (f *Files) Open(name base.FileName) (File, error) {
	p := f.pool
	p.mu.Lock()
	if of := f.files[name]; of != nil {
		if of.r != nil {
			if of.refs == 0 {
				p.unlink(of)
			}
			of.refs++
			p.mu.Unlock()
			return File{f: f, of: of}, nil
		}
		of.refs++
		onWait := f.onWait
		p.mu.Unlock()
		if onWait != nil {
			onWait(name)
		}
		<-of.done
		if of.err != nil {
			return File{}, of.err
		}
		return File{f: f, of: of}, nil
	}
	of := &openFile{owner: f, name: name, done: make(chan struct{}), refs: 1}
	f.files[name] = of
	p.mu.Unlock()

	returned := false
	defer func() {
		if returned {
			return
		}
		// The open panicked. The readers that wait get an error, and the
		// panic goes on in this goroutine.
		p.mu.Lock()
		f.forget(of)
		of.err = fmt.Errorf("cache: the open of the file %s panicked", name)
		p.mu.Unlock()
		close(of.done)
	}()
	r, err := f.fs.Open(filepath.Join(f.dir, name.String()))
	returned = true

	p.mu.Lock()
	if err != nil {
		f.forget(of)
		of.err = err
		p.mu.Unlock()
		close(of.done)
		return File{}, err
	}
	of.r = r
	f.open++
	p.open++
	toClose := p.trim()
	p.mu.Unlock()
	close(of.done)
	if cerr := closeEvicted(f, toClose); cerr != nil {
		// The failed close broke the disk.FS. A close in Release returns
		// its first error too.
		h := File{f: f, of: of}
		if rerr := h.Release(); rerr != nil {
			return File{}, rerr
		}
		return File{}, cerr
	}
	return File{f: f, of: of}, nil
}

// Evict closes the file of name, so that a later Open opens it again. When
// readers use the file, or wait for its open, it closes on the last Release.
// Evict returns the error of the close.
func (f *Files) Evict(name base.FileName) error {
	p := f.pool
	p.mu.Lock()
	of := f.files[name]
	if of == nil {
		p.mu.Unlock()
		return nil
	}
	f.forget(of)
	if of.refs > 0 {
		p.mu.Unlock()
		return nil
	}
	p.unlink(of)
	f.open--
	p.open--
	p.mu.Unlock()
	return of.r.Close()
}

// Close closes the files of this store that no reader uses, evicts the others
// so that they close on their last Release, and detaches this store from its
// FilePool. It returns the first error of a close.
func (f *Files) Close() error {
	p := f.pool
	p.mu.Lock()
	var toClose []*openFile
	for _, name := range slices.SortedFunc(maps.Keys(f.files), base.FileName.Compare) {
		of := f.files[name]
		f.forget(of)
		if of.refs == 0 && of.r != nil {
			p.unlink(of)
			f.open--
			p.open--
			toClose = append(toClose, of)
		}
	}
	if i := slices.Index(p.stores, f); i >= 0 {
		p.stores = slices.Delete(p.stores, i, i+1)
	}
	p.mu.Unlock()
	return closeEvicted(f, toClose)
}

// forget takes of out of the store's map, so that it closes on its last Release.
func (f *Files) forget(of *openFile) {
	if f.files[of.name] == of {
		delete(f.files, of.name)
	}
	of.evicted = true
}

// closeEvicted closes each evicted reader, and returns the first error for a
// file owned by caller. Errors from closing files owned by sibling stores
// break only those owning stores' disk.FS without failing caller's operation.
func closeEvicted(caller *Files, entries []*openFile) error {
	var first error
	for _, of := range entries {
		if err := of.r.Close(); err != nil && of.owner == caller && first == nil {
			first = err
		}
	}
	return first
}
