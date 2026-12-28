package vfs

import (
	"errors"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Mem is a disk in memory. Its data is lost when the process ends. Sync
// changes nothing, because nothing outlives the process. Mem has no limit of
// size.
//
// Mem has one tree of names, which starts at an empty root directory. A
// relative path starts at the root, the same as an absolute path. The zero
// value is not usable; NewMem makes a Mem.
type Mem struct {
	mu     sync.Mutex
	root   *node
	nextID uint64
	locked map[*node]bool
	// record, when it is not nil, gets each operation that changes the disk
	// or syncs it, in order. It runs with mu held.
	record func(Op)
}

// node is a file or a directory.
type node struct {
	id  uint64
	dir bool
	// entries holds the names in a directory.
	entries map[string]*node
	// data holds the data of a file.
	data []byte
	// shared reports that data shares its backing array copy-on-write with
	// another Mem.
	shared bool
}

// NewMem returns an empty disk in memory.
func NewMem() *Mem {
	m := &Mem{locked: map[*node]bool{}}
	m.root = m.newNode(true)
	return m
}

// newNode returns a new empty file or directory.
func (m *Mem) newNode(dir bool) *node {
	m.nextID++
	n := &node{id: m.nextID, dir: dir}
	if dir {
		n.entries = map[string]*node{}
	}
	return n
}

// emit passes op to record.
func (m *Mem) emit(op Op) {
	if m.record != nil {
		m.record(op)
	}
}

// clean returns the clean absolute path of name in the tree of m.
func clean(name string) string {
	return filepath.Clean(string(filepath.Separator) + name)
}

// walk returns the node at the clean absolute path p.
func (m *Mem) walk(p string) (*node, error) {
	n := m.root
	if p == string(filepath.Separator) {
		return n, nil
	}
	for part := range strings.SplitSeq(p[1:], string(filepath.Separator)) {
		if !n.dir {
			return nil, syscall.ENOTDIR
		}
		next, ok := n.entries[part]
		if !ok {
			return nil, syscall.ENOENT
		}
		n = next
	}
	return n, nil
}

// parent returns the directory that holds the name of the clean absolute path
// p, and that name.
func (m *Mem) parent(p string) (*node, string, error) {
	if p == string(filepath.Separator) {
		return nil, "", syscall.EINVAL
	}
	dir, err := m.walk(filepath.Dir(p))
	if err != nil {
		return nil, "", err
	}
	if !dir.dir {
		return nil, "", syscall.ENOTDIR
	}
	return dir, filepath.Base(p), nil
}

// Create makes a new empty file at name, and opens it for reading and
// writing.
func (m *Mem) Create(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := clean(name)
	n, err := m.create(p)
	if err != nil {
		return nil, pathError("open", name, err)
	}
	return &memFile{m: m, n: n, path: p, write: true}, nil
}

// create makes a new empty file at the clean absolute path p.
func (m *Mem) create(p string) (*node, error) {
	dir, base, err := m.parent(p)
	if err != nil {
		return nil, err
	}
	if _, ok := dir.entries[base]; ok {
		return nil, syscall.EEXIST
	}
	n := m.newNode(false)
	dir.entries[base] = n
	m.emit(Op{Kind: OpCreate, Path: p, node: n.id, dir: dir.id})
	return n, nil
}

// Open opens the file at name for reading.
func (m *Mem) Open(name string) (File, error) {
	return m.open(name, false)
}

// OpenReadWrite opens the file at name for reading and writing.
func (m *Mem) OpenReadWrite(name string) (File, error) {
	return m.open(name, true)
}

func (m *Mem) open(name string, write bool) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := clean(name)
	n, err := m.walk(p)
	if err == nil && n.dir {
		err = syscall.EISDIR
	}
	if err != nil {
		return nil, pathError("open", name, err)
	}
	return &memFile{m: m, n: n, path: p, write: write}, nil
}

// OpenDir opens the directory at name.
func (m *Mem) OpenDir(name string) (Dir, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := clean(name)
	n, err := m.walk(p)
	if err == nil && !n.dir {
		err = syscall.ENOTDIR
	}
	if err != nil {
		return nil, pathError("open", name, err)
	}
	return &memDir{m: m, n: n, path: p}, nil
}

// Mkdir makes a new empty directory at name.
func (m *Mem) Mkdir(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := clean(name)
	dir, base, err := m.parent(p)
	if err == nil {
		if _, ok := dir.entries[base]; ok {
			err = syscall.EEXIST
		}
	}
	if err != nil {
		return pathError("mkdir", name, err)
	}
	n := m.newNode(true)
	dir.entries[base] = n
	m.emit(Op{Kind: OpMkdir, Path: p, node: n.id, dir: dir.id})
	return nil
}

// Remove removes the file or the empty directory at name.
func (m *Mem) Remove(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := clean(name)
	dir, base, err := m.parent(p)
	var n *node
	if err == nil {
		var ok bool
		if n, ok = dir.entries[base]; !ok {
			err = syscall.ENOENT
		} else if n.dir && len(n.entries) > 0 {
			err = syscall.ENOTEMPTY
		}
	}
	if err != nil {
		return pathError("remove", name, err)
	}
	delete(dir.entries, base)
	m.emit(Op{Kind: OpRemove, Path: p, node: n.id, dir: dir.id})
	return nil
}

// Rename moves the file or the directory at oldname to newname.
func (m *Mem) Rename(oldname, newname string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.rename(clean(oldname), clean(newname)); err != nil {
		return &os.LinkError{Op: "rename", Old: oldname, New: newname, Err: err}
	}
	return nil
}

func (m *Mem) rename(op, np string) error {
	oldDir, oldBase, err := m.parent(op)
	if err != nil {
		return err
	}
	n, ok := oldDir.entries[oldBase]
	if !ok {
		return syscall.ENOENT
	}
	newDir, newBase, err := m.parent(np)
	if err != nil {
		return err
	}
	target, exists := newDir.entries[newBase]
	if exists && target == n {
		// The two names are the same file. Like rename(2), do nothing.
		return nil
	}
	switch {
	case exists && target.dir:
		// Like os.Rename, refuse to replace a directory.
		return syscall.EEXIST
	case n.dir && exists:
		return syscall.ENOTDIR
	case n.dir && strings.HasPrefix(np, op+string(filepath.Separator)):
		return syscall.EINVAL
	}
	delete(oldDir.entries, oldBase)
	newDir.entries[newBase] = n
	m.emit(Op{Kind: OpRename, Path: op, NewPath: np, node: n.id, dir: oldDir.id, newDir: newDir.id})
	return nil
}

// Link makes newname a second name of the file at oldname.
func (m *Mem) Link(oldname, newname string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.link(clean(oldname), clean(newname)); err != nil {
		return &os.LinkError{Op: "link", Old: oldname, New: newname, Err: err}
	}
	return nil
}

func (m *Mem) link(op, np string) error {
	n, err := m.walk(op)
	if err != nil {
		return err
	}
	if n.dir {
		return syscall.EPERM
	}
	dir, base, err := m.parent(np)
	if err != nil {
		return err
	}
	if _, ok := dir.entries[base]; ok {
		return syscall.EEXIST
	}
	dir.entries[base] = n
	m.emit(Op{Kind: OpLink, Path: op, NewPath: np, node: n.id, newDir: dir.id})
	return nil
}

// List returns the names in the directory at name, sorted.
func (m *Mem) List(name string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, err := m.walk(clean(name))
	if err == nil && !n.dir {
		err = syscall.ENOTDIR
	}
	if err != nil {
		return nil, pathError("open", name, err)
	}
	names := make([]string, 0, len(n.entries))
	for name := range n.entries {
		names = append(names, name)
	}
	slices.Sort(names)
	return names, nil
}

// Stat describes the file or the directory at name.
func (m *Mem) Stat(name string) (fs.FileInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := clean(name)
	n, err := m.walk(p)
	if err != nil {
		return nil, pathError("stat", name, err)
	}
	return n.info(p), nil
}

type lockMode uint8

const (
	lockOpenOrCreate lockMode = iota
	lockExisting
	lockCreate
)

// Lock takes an exclusive lock on the file at name.
func (m *Mem) Lock(name string) (io.Closer, error) {
	return m.lock(name, lockOpenOrCreate)
}

// LockExisting takes an exclusive lock on the existing file at name without
// creating it.
func (m *Mem) LockExisting(name string) (io.Closer, error) {
	return m.lock(name, lockExisting)
}

// LockCreate creates a new empty file at name and takes an exclusive lock on
// it.
func (m *Mem) LockCreate(name string) (io.Closer, error) {
	return m.lock(name, lockCreate)
}

func (m *Mem) lock(name string, mode lockMode) (io.Closer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := clean(name)
	var n *node
	var err error
	if mode == lockCreate {
		n, err = m.create(p)
	} else {
		n, err = m.walk(p)
		switch {
		case errors.Is(err, syscall.ENOENT) && mode == lockOpenOrCreate:
			n, err = m.create(p)
		case err != nil:
		case n.dir:
			err = syscall.EISDIR
		case m.locked[n]:
			err = syscall.EWOULDBLOCK
		}
	}
	if err != nil {
		return nil, pathError("lock", name, err)
	}
	m.locked[n] = true
	return &memLock{m: m, n: n, path: p}, nil
}

// LockDir takes an exclusive lock on the existing directory at name.
func (m *Mem) LockDir(name string) (io.Closer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := clean(name)
	n, err := m.walk(p)
	switch {
	case err != nil:
	case !n.dir:
		err = syscall.ENOTDIR
	case m.locked[n]:
		err = syscall.EWOULDBLOCK
	}
	if err != nil {
		return nil, pathError("lockdir", name, err)
	}
	m.locked[n] = true
	return &memLock{m: m, n: n, path: p}, nil
}

// Statfs returns the space of the disk. Total is the largest uint64, because
// Mem has no limit of size.
func (m *Mem) Statfs(name string) (DiskSpace, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.walk(clean(name)); err != nil {
		return DiskSpace{}, pathError("statfs", name, err)
	}
	var used uint64
	seen := map[*node]bool{}
	var visit func(n *node)
	visit = func(n *node) {
		if seen[n] {
			return
		}
		seen[n] = true
		used += uint64(len(n.data))
		for _, c := range n.entries {
			visit(c)
		}
	}
	visit(m.root)
	return DiskSpace{Total: math.MaxUint64, Used: used, Avail: math.MaxUint64 - used}, nil
}

// Clone returns a copy of m with the same files, directories, and node numbers.
// The copy has no open files, no locks, and records nothing. File contents are
// shared copy-on-write until a write or truncate mutates a file.
func (m *Mem) Clone() *Mem {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.clone()
}

// clone returns a copy of the tree of m, with the same node numbers. The copy
// has no locks and records nothing. The caller holds m.mu.
func (m *Mem) clone() *Mem {
	copies := map[*node]*node{}
	var cp func(n *node) *node
	cp = func(n *node) *node {
		if c, ok := copies[n]; ok {
			return c
		}
		c := &node{id: n.id, dir: n.dir}
		if !n.dir && len(n.data) > 0 {
			n.shared = true
			c.data = n.data
			c.shared = true
		}
		copies[n] = c
		if n.dir {
			c.entries = make(map[string]*node, len(n.entries))
			for name, child := range n.entries {
				c.entries[name] = cp(child)
			}
		}
		return c
	}
	return &Mem{root: cp(m.root), nextID: m.nextID, locked: map[*node]bool{}}
}

// unshare copies n.data before a mutation when another Mem shares its backing
// array.
func (n *node) unshare() {
	if n.shared {
		n.data = slices.Clone(n.data)
		n.shared = false
	}
}

// writeAt writes p to the file n at off. The file grows with zero bytes up to
// off when it is shorter.
func (n *node) writeAt(p []byte, off int64) {
	n.unshare()
	if end := off + int64(len(p)); end > int64(len(n.data)) {
		n.data = append(n.data, make([]byte, end-int64(len(n.data)))...)
	}
	copy(n.data[off:], p)
}

// truncate changes the size of the file n to size.
func (n *node) truncate(size int64) {
	n.unshare()
	if size <= int64(len(n.data)) {
		n.data = n.data[:size:size]
		return
	}
	n.data = append(n.data, make([]byte, size-int64(len(n.data)))...)
}

// info describes n, which is at the path p.
func (n *node) info(p string) fs.FileInfo {
	return memInfo{name: filepath.Base(p), size: int64(len(n.data)), dir: n.dir}
}

// memInfo describes a file or a directory of a Mem.
type memInfo struct {
	name string
	size int64
	dir  bool
}

func (i memInfo) Name() string { return i.name }
func (i memInfo) Size() int64  { return i.size }
func (i memInfo) IsDir() bool  { return i.dir }
func (i memInfo) Sys() any     { return nil }

// ModTime returns the zero time. Mem keeps no times.
func (i memInfo) ModTime() time.Time { return time.Time{} }

// Mode returns the mode that OS gives a new file or directory.
func (i memInfo) Mode() fs.FileMode {
	if i.dir {
		return fs.ModeDir | dirMode
	}
	return fileMode
}

// memFile is an open file of a Mem. m.mu guards pos and closed.
type memFile struct {
	m      *Mem
	n      *node
	path   string
	write  bool
	pos    int64
	closed bool
}

// check returns the error of the operation op on f, or nil when f is open,
// and is open for writing when write is true.
func (f *memFile) check(op string, write bool) error {
	if f.closed {
		return pathError(op, f.path, fs.ErrClosed)
	}
	if write && !f.write {
		return pathError(op, f.path, syscall.EBADF)
	}
	return nil
}

func (f *memFile) Read(p []byte) (int, error) {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if err := f.check("read", false); err != nil {
		return 0, err
	}
	if f.pos >= int64(len(f.n.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.n.data[f.pos:])
	f.pos += int64(n)
	return n, nil
}

func (f *memFile) ReadAt(p []byte, off int64) (int, error) {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if err := f.check("read", false); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, pathError("read", f.path, syscall.EINVAL)
	}
	if off >= int64(len(f.n.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.n.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *memFile) Write(p []byte) (int, error) {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if err := f.check("write", true); err != nil {
		return 0, err
	}
	f.writeAt(p, f.pos)
	f.pos += int64(len(p))
	return len(p), nil
}

func (f *memFile) WriteAt(p []byte, off int64) (int, error) {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if err := f.check("write", true); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, pathError("write", f.path, syscall.EINVAL)
	}
	f.writeAt(p, off)
	return len(p), nil
}

// writeAt writes p at off, and records the write. The caller holds m.mu.
func (f *memFile) writeAt(p []byte, off int64) {
	if len(p) == 0 {
		return
	}
	f.n.writeAt(p, off)
	f.m.emit(Op{Kind: OpWrite, Path: f.path, Offset: off, Data: slices.Clone(p), node: f.n.id})
}

func (f *memFile) Truncate(size int64) error {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if err := f.check("truncate", true); err != nil {
		return err
	}
	if size < 0 {
		return pathError("truncate", f.path, syscall.EINVAL)
	}
	f.n.truncate(size)
	f.m.emit(Op{Kind: OpTruncate, Path: f.path, Offset: size, node: f.n.id})
	return nil
}

func (f *memFile) Sync() error {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if err := f.check("sync", false); err != nil {
		return err
	}
	f.m.emit(Op{Kind: OpSync, Path: f.path, node: f.n.id})
	return nil
}

func (f *memFile) Stat() (fs.FileInfo, error) {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if err := f.check("stat", false); err != nil {
		return nil, err
	}
	return f.n.info(f.path), nil
}

func (f *memFile) Close() error {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if err := f.check("close", false); err != nil {
		return err
	}
	f.closed = true
	return nil
}

// memDir is an open directory of a Mem. m.mu guards closed.
type memDir struct {
	m      *Mem
	n      *node
	path   string
	closed bool
}

func (d *memDir) Sync() error {
	d.m.mu.Lock()
	defer d.m.mu.Unlock()
	if d.closed {
		return pathError("sync", d.path, fs.ErrClosed)
	}
	d.m.emit(Op{Kind: OpSyncDir, Path: d.path, node: d.n.id})
	return nil
}

func (d *memDir) Close() error {
	d.m.mu.Lock()
	defer d.m.mu.Unlock()
	if d.closed {
		return pathError("close", d.path, fs.ErrClosed)
	}
	d.closed = true
	return nil
}

// memLock is a lock on a file of a Mem. m.mu guards closed.
type memLock struct {
	m      *Mem
	n      *node
	path   string
	closed bool
}

func (l *memLock) Close() error {
	l.m.mu.Lock()
	defer l.m.mu.Unlock()
	if l.closed {
		return pathError("unlock", l.path, fs.ErrClosed)
	}
	l.closed = true
	delete(l.m.locked, l.n)
	return nil
}
