package statemachine

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"maps"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// A snapshot is the durable state of the three layers at one LSN, as a set
// of files: the files of the directory of each layer, with their paths under
// kv/, streams/, and columnar/.
//
// TakeSnapshot makes a checkpoint, so that the durable state is at the LSN
// that the Machine applied, and then holds the files of that state on the
// disk until Close. The Table / State layer holds the data files and the
// value files that its durable manifest names, and gives the bytes of the
// manifest, whose file the next flush replaces. The Stream layer holds the
// segment files of the events that are not deleted, and their sizes then:
// the Appends after the snapshot make the last segment of a stream longer,
// and a read of the snapshot stops at the size. The Columnar Store holds the
// .cpart files that the durable state names. TakeSnapshot reads each file
// once, to give its CRC-32C.
//
// InstallSnapshot copies the files of a snapshot to the directories
// .incoming.kv, .incoming.streams, and .incoming.columnar, next to the
// layers, in steps of snapshotChunk bytes, checks the size and the CRC-32C
// of each file, and syncs each file and each directory. It opens the copied
// layers once to check that they hold a whole state at the LSN of the
// snapshot, with each .cpart file that it names. Until then
// the Machine runs on, and a failure removes the copies. Then the install
// waits until every View is closed, closes the layers, and writes and syncs
// the file .installing: from that point a crash finishes the install. A
// build of the Columnar Store from a View before the install is stale. The
// install renames each layer to its retiring name, and each copy to the
// name of its layer. Each rename stays in the directory of the Machine, so
// a sync of that directory makes the old and the new name durable at once.
// It removes .installing, and then the old layers. Open finishes an
// install that .installing names in the same steps, and removes the copies
// and the old layers that an install left without .installing.

// snapshotChunk is the size of the steps in which a snapshot reads and
// writes its files.
const snapshotChunk = 64 << 10

// The names that an install of a snapshot makes in the directory of the
// Machine, besides the directories of the layers.
const (
	incomingPrefix = ".incoming."
	retiringPrefix = ".retiring."
	installingName = ".installing"
)

// layerDirs are the directories of the layers, in the order in which an
// install replaces them.
var layerDirs = []string{tablesDir, streamsDir, columnarDir}

// crcTable is the table of CRC-32C.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// SnapshotFile is a file of a snapshot.
type SnapshotFile struct {
	// Path is the path of the file, relative to the snapshot, with slashes.
	Path string
	// Size is the size of the file in bytes.
	Size int64
	// CRC32C is the CRC-32C (Castagnoli) checksum of the bytes of the file.
	CRC32C uint32
}

// SnapshotSource is a snapshot that InstallSnapshot reads: a Snapshot of
// another Machine, or a copy of one.
type SnapshotSource interface {
	// LSN returns the LSN of the last entry in the state.
	LSN() logentry.LSN
	// Files returns the files of the snapshot, in increasing order of their
	// paths.
	Files() []SnapshotFile
	// Open returns a reader of the bytes of the file at path.
	Open(path string) (*io.SectionReader, error)
}

// Snapshot is the durable state of a Machine at one LSN, as a set of files.
// It holds its files on the disk until Close. Its methods are safe for
// concurrent use.
type Snapshot struct {
	fsys   vfs.FS
	lsn    logentry.LSN
	files  []SnapshotFile
	tables *kv.DurableCopy
	hold   *stream.Hold
	cols   colpart.Snapshot
	views  *Views
	// sources holds where each file of files is.
	sources map[string]snapshotSource

	// mu guards closed and ended. A read of a file holds it for reading,
	// so that an install, which ends the snapshot, waits for the reads that
	// run, and the reads after it fail.
	mu sync.RWMutex
	// closed is true after Close, and ended after an install into the
	// Machine.
	closed, ended bool
	// disk opens the files on the disk that the reads of the snapshot
	// read, by their paths, in the pool of the open files of the Machine.
	// A file stays open for the next reads until the pool closes it for
	// another file. The end and the Close of the snapshot close disk.
	disk *filepool.Group[vfs.File]
	// closeFailed holds the first error of a close of a file of disk that
	// the pool made for another store. The end or the Close of the
	// snapshot returns it.
	closeFailed atomic.Pointer[error]
}

// snapshotSource is where the bytes of a file of a Snapshot are: data, the
// held segment file held, or else the file at path on the disk, of which
// the snapshot holds size bytes.
type snapshotSource struct {
	data []byte
	held *stream.HeldFile
	path string
	size int64
}

// ErrSnapshotClosed is in the chain of the error of Snapshot.Open, and of
// a read of a file of a Snapshot, after Close, and after an install of a
// snapshot into the Machine that took it.
var ErrSnapshotClosed = errors.New("the snapshot is closed")

// LSN returns the LSN of the last entry in the state of s.
func (s *Snapshot) LSN() logentry.LSN { return s.lsn }

// Files returns the files of s, in increasing order of their paths. The
// caller must not change them.
func (s *Snapshot) Files() []SnapshotFile { return s.files }

// Open returns a reader of the bytes of the file at path. The snapshot
// keeps the files that its reads open in the pool of the open files of the
// Machine, and closes them at its end or Close, so the reader needs no
// close.
func (s *Snapshot) Open(path string) (*io.SectionReader, error) {
	if err := s.usable(); err != nil {
		return nil, fmt.Errorf("open the file %s of the snapshot at LSN %d: %w", path, s.lsn, err)
	}
	src, ok := s.sources[path]
	if !ok {
		return nil, fmt.Errorf("open the file %s of the snapshot at LSN %d: %w", path, s.lsn, fs.ErrNotExist)
	}
	return io.NewSectionReader(snapshotReader{s: s, path: path, src: src}, 0, src.size), nil
}

// usable returns ErrSnapshotClosed after Close and after the end of s, and
// nil otherwise.
func (s *Snapshot) usable() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed || s.ended {
		return ErrSnapshotClosed
	}
	return nil
}

// snapshotReader reads the file path of s, whose bytes are at src. A ReadAt
// of a file on the disk takes it from the disk files of s, which opens it when
// it is not open, and gives it back after the read, so the reader needs no
// close.
type snapshotReader struct {
	s    *Snapshot
	path string
	src  snapshotSource
}

func (r snapshotReader) ReadAt(p []byte, off int64) (int, error) {
	s := r.s
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed || s.ended {
		return 0, fmt.Errorf("read the file %s of the snapshot at LSN %d: %w", r.path, s.lsn, ErrSnapshotClosed)
	}
	switch {
	case r.src.held != nil:
		return s.hold.ReadAt(*r.src.held, p, off)
	case r.src.path == "":
		return bytes.NewReader(r.src.data).ReadAt(p, off)
	}
	h, err := s.disk.Open(r.src.path)
	if err != nil {
		return 0, err
	}
	n, err := h.File().ReadAt(p, off)
	if err != nil && !errors.Is(err, io.EOF) {
		// The next read opens the file again. The file closes when the
		// reads that use it end.
		err = errors.Join(err, s.closeError(s.disk.Evict(r.src.path)))
	}
	if cerr := s.closeError(h.Release()); cerr != nil {
		if errors.Is(err, io.EOF) {
			err = nil
		}
		err = errors.Join(err, cerr)
	}
	return n, err
}

// attach makes the reads of s open its files on the disk in pool.
func (s *Snapshot) attach(pool *filepool.Pool) {
	s.disk = filepool.Attach(pool, s.fsys.Open, func(err error) {
		err = s.closeError(err)
		s.closeFailed.CompareAndSwap(nil, &err)
	})
}

// closeError returns err, the error of a close of a file of s, with the
// snapshot that it is of, or nil when err is nil.
func (s *Snapshot) closeError(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("close a file of the snapshot at LSN %d: %w", s.lsn, err)
}

// closeFiles closes the files of s, and returns the errors of their
// closes. The caller holds mu, so no read uses them.
func (s *Snapshot) closeFiles() error {
	err := s.closeError(s.disk.Close())
	if failed := s.closeFailed.Swap(nil); failed != nil {
		err = errors.Join(err, *failed)
	}
	return err
}

// end makes the reads of s fail, after the reads that run end, and closes
// its open files. An install into the Machine ends each snapshot of it
// before it changes the directories of the layers.
func (s *Snapshot) end() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ended = true
	return s.closeFiles()
}

// Close lets go of the files of s. Then the layers can remove them. A
// second Close does nothing.
func (s *Snapshot) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	err := s.closeFiles()
	s.mu.Unlock()
	err = errors.Join(err, s.tables.Release())
	s.cols.Close()
	return errors.Join(err, s.views.release(func() {
		s.views.forget(s)
		if s.hold != nil {
			s.hold.Release()
		}
	}))
}

// TakeSnapshot makes a checkpoint, as Checkpoint does, and returns a
// snapshot of the durable state at the LSN of the last entry that the
// Machine applied. The Machine applies later entries while the snapshot is
// open, and the snapshot keeps its files on the disk. The caller closes the
// snapshot. An install of a snapshot into m ends each snapshot of m: the
// reads of its files then fail.
//
// TakeSnapshot fails as Checkpoint does, and when it cannot read a file of
// the state.
func (m *Machine) TakeSnapshot() (*Snapshot, error) {
	if m.closed {
		return nil, fmt.Errorf("take a snapshot at LSN %d: %w", m.applied, ErrClosed)
	}
	// The owner installs no build between the checkpoint and the hold of
	// the files, so the durable state names the files that the Store holds.
	if err := m.Checkpoint(); err != nil {
		return nil, fmt.Errorf("take a snapshot at LSN %d: %w", m.applied, err)
	}
	tables, err := m.tables.HoldDurable()
	if err != nil {
		return nil, fmt.Errorf("take a snapshot at LSN %d: %w", m.applied, err)
	}
	cols, files := snapshotOf(m.col.store), m.col.files()
	s, err := m.takeSnapshot(tables, cols, files)
	if err != nil {
		return nil, fmt.Errorf("take a snapshot at LSN %d: %w", m.applied, err)
	}
	return s, nil
}

// files returns the name and the size of each live .cpart file.
func (c *colState) files() []SnapshotFile {
	var out []SnapshotFile
	for _, id := range slices.Sorted(maps.Keys(c.tables)) {
		t := c.tables[id]
		for _, h := range sortedHashes(t.parts) {
			out = append(out, SnapshotFile{Path: fmt.Sprintf("%x.cpart", h), Size: int64(t.parts[h].meta.GetSizeBytes())})
		}
	}
	return out
}

// takeSnapshot holds the files of the durable state, which is at the LSN
// that m applied, with the hold tables of the Table / State layer, the hold
// cols of the Columnar Store, and the .cpart files that the state names,
// and reads them to compute their checksums.
func (m *Machine) takeSnapshot(tables *kv.DurableCopy, cols colpart.Snapshot, files []SnapshotFile) (_ *Snapshot, err error) {
	r, err := decodeRecord(tables.Applied)
	if err == nil && r.lsn != m.applied {
		err = fmt.Errorf("the durable state of the table / state layer is at LSN %d after a checkpoint at LSN %d", r.lsn, m.applied)
	}
	if err != nil {
		cols.Close()
		return nil, errors.Join(err, tables.Release())
	}
	var hold *stream.Hold
	var held []stream.HeldFile
	if streams := m.streams.Load(); streams != nil {
		hold, held, err = streams.Hold(m.applied)
		if err != nil {
			cols.Close()
			return nil, errors.Join(err, tables.Release())
		}
	}
	s := &Snapshot{fsys: m.fsys, lsn: m.applied, tables: tables, hold: hold, cols: cols, views: m.views, sources: map[string]snapshotSource{}}
	s.attach(m.files)
	defer func() {
		if err != nil {
			err = errors.Join(err, s.Close())
		}
	}()
	add := func(p string, src snapshotSource) {
		s.sources[p] = src
		s.files = append(s.files, SnapshotFile{Path: p, Size: src.size})
	}
	add(path.Join(tablesDir, tables.ManifestName), snapshotSource{data: tables.Manifest, size: int64(len(tables.Manifest))})
	for _, f := range tables.Files {
		add(path.Join(tablesDir, f.Name), snapshotSource{path: filepath.Join(m.dir, tablesDir, f.Name), size: f.Size})
	}
	for i := range held {
		add(path.Join(streamsDir, held[i].Path), snapshotSource{held: &held[i], size: held[i].Size})
	}
	for _, f := range files {
		add(path.Join(columnarDir, f.Path), snapshotSource{path: filepath.Join(m.dir, columnarDir, f.Path), size: f.Size})
	}
	slices.SortFunc(s.files, func(a, b SnapshotFile) int { return strings.Compare(a.Path, b.Path) })
	commitStage(StageSnapshotHeld)
	buf := make([]byte, snapshotChunk)
	for i := range s.files {
		f := &s.files[i]
		h := crc32.New(crcTable)
		r, err := s.Open(f.Path)
		if err != nil {
			return nil, err
		}
		n, err := io.CopyBuffer(h, r, buf)
		if err == nil && n != f.Size {
			err = fmt.Errorf("the file has %d bytes, and the state names %d", n, f.Size)
		}
		if err != nil {
			// The file is a part of the durable state, which the layers
			// hold, so the layers do not hold what they made durable.
			err = fmt.Errorf("read the file %s of the snapshot: %w", f.Path, diskerr.Corrupted(err))
			// The close releases the hold of the files, which can remove
			// files, so it runs before the Machine stops and calls
			// OnBroken.
			err = errors.Join(err, s.Close())
			m.fail(err)
			m.onBroken(err)
			return nil, err
		}
		f.CRC32C = h.Sum32()
	}
	m.views.remember(s)
	return s, nil
}

// InstallSnapshot replaces the state of m with the state of src, whose LSN
// is after the LSN that m applied. After it returns nil, m is at the LSN of
// src, with the leader time and the catalog version of its state, and Views
// gives Views of it. The install waits until each View of the state before
// it is closed, and View waits until the install ends.
//
// InstallSnapshot fails, and leaves m as it was, when src is not a whole
// state after the LSN of m: a file has another size or another checksum
// than src names, a path is not a file of a layer, or the copied layers do
// not open at the LSN of src. It fails in the same way when it cannot write
// the copy. A failure after the install closed the layers of m stops m, as
// a failed write does. Open then finishes the install when it made the
// file .installing durable, and starts at the state before it otherwise.
func (m *Machine) InstallSnapshot(src SnapshotSource) error {
	return m.InstallSnapshotWith(src, nil)
}

// InstallSnapshotWith is InstallSnapshot, and calls beforePublish, when it
// is not nil, after m opened the installed state and before the Views give
// it: no View of the installed state opens, no channel of Wait up to its
// LSN closes, and Applied returns the LSN before the install, until
// beforePublish returns. beforePublish gets a View of the installed state,
// which it must not keep: the install closes the View after beforePublish
// returns. The owner of m rebuilds in it what it keeps from the applied
// entries, so that no reader of the installed state sees what it kept from
// before. When beforePublish fails, the install still ends, and
// InstallSnapshotWith returns its error.
func (m *Machine) InstallSnapshotWith(src SnapshotSource, beforePublish func(*View) error) error {
	if err := m.installSnapshot(src, beforePublish); err != nil {
		return fmt.Errorf("install the snapshot at LSN %d: %w", src.LSN(), err)
	}
	return nil
}

func (m *Machine) installSnapshot(src SnapshotSource, beforePublish func(*View) error) error {
	switch {
	case m.closed:
		return ErrClosed
	case m.failure() != nil:
		return m.stopped()
	case src.LSN() <= m.applied:
		return fmt.Errorf("the state machine applied up to LSN %d, and a snapshot must be after it", m.applied)
	}
	if err := m.stage(src); err != nil {
		return errors.Join(err, removeStaged(m.fsys, m.dir))
	}
	endErr := m.views.endSnapshots()
	m.views.drain()
	err := errors.Join(endErr, m.tables.Close())
	if streams := m.streams.Load(); streams != nil {
		err = errors.Join(err, streams.Close())
	}
	m.streams.Store(nil)
	if m.col.store != nil {
		err = errors.Join(err, m.col.store.Close())
	}
	if err == nil {
		err = m.swap()
	}
	if err != nil {
		m.fail(err)
		return err
	}
	tables, streams, r, err := m.openLayers(true)
	if err == nil && r.lsn != src.LSN() {
		err = fmt.Errorf("the installed table / state layer is at LSN %d, and the snapshot names LSN %d", r.lsn, src.LSN())
		err = errors.Join(err, tables.Close())
		if streams != nil {
			err = errors.Join(err, streams.Close(), m.col.store.Close())
		}
	}
	if err != nil {
		m.fail(err)
		return err
	}
	if defectOn(defectSnapshotKeepsStaleState) {
		r.leaderTime, r.catalog = m.leaderTime, m.catalog
	}
	m.tables, m.applied, m.leaderTime, m.catalog = tables, r.lsn, r.leaderTime, r.catalog
	m.streams.Store(streams)
	var hookErr error
	if beforePublish != nil {
		m.views.open(tables, streams, m.col.store, r.lsn)
		v, err := m.views.heldView(r.lsn)
		if err == nil {
			err = beforePublish(v)
			err = errors.Join(err, v.Close())
		}
		hookErr = err
	}
	m.views.start(tables, streams, m.col.store, r.lsn, r.leaderTime, r.catalog)
	return hookErr
}

// stage copies the files of src to the directories .incoming.kv and
// .incoming.streams, makes them durable, and checks that the copy opens at
// the LSN of src.
func (m *Machine) stage(src SnapshotSource) error {
	if err := removeStaged(m.fsys, m.dir); err != nil {
		return err
	}
	for _, layer := range m.layerDirs() {
		if err := makeDir(m.fsys, filepath.Join(m.dir, incomingPrefix+layer)); err != nil {
			return err
		}
	}
	files := src.Files()
	buf := make([]byte, snapshotChunk)
	// dir is the directory of the last file, which the stage syncs when
	// the next file is in another directory.
	dir := ""
	for i, f := range files {
		if i > 0 && f.Path <= files[i-1].Path {
			return fmt.Errorf("the file %s of the snapshot comes after the file %s, and the paths must increase", f.Path, files[i-1].Path)
		}
		layer, rest, err := splitSnapshotPath(f.Path)
		if err != nil {
			return err
		}
		if !slices.Contains(m.layerDirs(), layer) {
			return fmt.Errorf("the file %s of the snapshot is of the directory %s, and the state of a catalog has no such layer", f.Path, layer)
		}
		target := filepath.Join(m.dir, incomingPrefix+layer, filepath.FromSlash(rest))
		if d := filepath.Dir(target); d != dir {
			if dir != "" {
				if err := syncDir(m.fsys, dir); err != nil {
					return err
				}
			}
			if d != filepath.Join(m.dir, incomingPrefix+layer) {
				if err := m.fsys.Mkdir(d); err != nil {
					return diskerr.WriteFailed(fmt.Errorf("make the directory %s: %w", d, err))
				}
			}
			dir = d
		}
		if err := copySnapshotFile(m.fsys, src, f, target, buf); err != nil {
			return err
		}
	}
	if dir != "" {
		if err := syncDir(m.fsys, dir); err != nil {
			return err
		}
	}
	for _, layer := range m.layerDirs() {
		if err := syncDir(m.fsys, filepath.Join(m.dir, incomingPrefix+layer)); err != nil {
			return err
		}
	}
	return m.checkStaged(src.LSN())
}

// splitSnapshotPath returns the directory of the layer of the file at p, and
// the path of the file in it. A file of the Table / State layer is in its
// directory, and a file of the Stream layer is in the directory of its
// stream.
func splitSnapshotPath(p string) (layer, rest string, err error) {
	parts := strings.Split(p, "/")
	want := 0
	if len(parts) > 0 {
		switch parts[0] {
		case tablesDir, columnarDir:
			want = 2
		case streamsDir:
			want = 3
		}
	}
	if want == 0 || len(parts) != want || slices.ContainsFunc(parts, func(s string) bool { return s == "" || s == "." || s == ".." || strings.Contains(s, `\`) }) {
		return "", "", fmt.Errorf("the path %q of a file of the snapshot is not a file of the directory %s or %s, or of a stream of the directory %s", p, tablesDir, columnarDir, streamsDir)
	}
	return parts[0], strings.Join(parts[1:], "/"), nil
}

// copySnapshotFile copies the file f of src to target, checks its size and
// its checksum, and syncs it.
func copySnapshotFile(fsys vfs.FS, src SnapshotSource, f SnapshotFile, target string, buf []byte) (err error) {
	r, err := src.Open(f.Path)
	if err != nil {
		return fmt.Errorf("open the file %s of the snapshot: %w", f.Path, err)
	}
	w, err := fsys.Create(target)
	if err != nil {
		return diskerr.WriteFailed(fmt.Errorf("create the file %s: %w", target, err))
	}
	defer func() {
		if cerr := w.Close(); cerr != nil {
			err = errors.Join(err, diskerr.WriteFailed(fmt.Errorf("close the file %s: %w", target, cerr)))
		}
	}()
	h := crc32.New(crcTable)
	var off int64
	for {
		n, rerr := r.Read(buf)
		if int64(n) > f.Size-off {
			return fmt.Errorf("the file %s of the snapshot has more than the %d bytes that the snapshot names", f.Path, f.Size)
		}
		if n > 0 {
			if _, err := w.WriteAt(buf[:n], off); err != nil {
				return diskerr.WriteFailed(fmt.Errorf("write the file %s: %w", target, err))
			}
			h.Write(buf[:n])
			off += int64(n)
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return fmt.Errorf("read the file %s of the snapshot: %w", f.Path, rerr)
		}
	}
	switch {
	case off != f.Size:
		return fmt.Errorf("the file %s of the snapshot has %d bytes, and the snapshot names %d", f.Path, off, f.Size)
	case h.Sum32() != f.CRC32C:
		return fmt.Errorf("the file %s of the snapshot has the checksum %08x, and the snapshot names %08x", f.Path, h.Sum32(), f.CRC32C)
	}
	if err := w.Sync(); err != nil {
		return diskerr.WriteFailed(fmt.Errorf("sync the file %s: %w", target, err))
	}
	return nil
}

// checkStaged opens the copied layers, and checks that the root of the
// copy is at lsn and that the Stream layer holds the events that it names.
func (m *Machine) checkStaged(lsn logentry.LSN) error {
	o := m.tablesOpts
	o.BeforeFlush, o.AfterFlush, o.OnBroken = nil, nil, nil
	tables, err := kv.Open(m.fsys, filepath.Join(m.dir, incomingPrefix+tablesDir), o)
	if err != nil {
		return fmt.Errorf("open the copy of the table / state layer: %w", err)
	}
	r, err := readRoot(tables)
	var live []columnar.LivePart
	if err == nil {
		live, err = liveParts(tables)
	}
	if err = errors.Join(err, tables.Close()); err != nil {
		return fmt.Errorf("read the root of the copy of the table / state layer: %w", err)
	}
	if m.catalogOnly {
		if r.lsn != lsn {
			return fmt.Errorf("the copy of the table / state layer is at LSN %d, and the snapshot names LSN %d", r.lsn, lsn)
		}
		return nil
	}
	co := m.colOpts
	co.OnCorrupt, co.OnFatalIO = nil, nil
	cols, err := columnar.Open(m.fsys, filepath.Join(m.dir, incomingPrefix+columnarDir), live, co)
	if err != nil {
		return fmt.Errorf("open the copy of the columnar store: %w", err)
	}
	if err := cols.Close(); err != nil {
		return fmt.Errorf("close the copy of the columnar store: %w", err)
	}
	if r.lsn != lsn {
		return fmt.Errorf("the copy of the table / state layer is at LSN %d, and the snapshot names LSN %d", r.lsn, lsn)
	}
	dir := filepath.Join(m.dir, incomingPrefix+streamsDir)
	if err := stream.Cut(m.fsys, dir, r.streams, r.lsn); err != nil {
		return fmt.Errorf("cut the copy of the stream layer: %w", err)
	}
	so := m.streamsOpts
	so.OnBroken = nil
	so.Timeline = stream.InspectMode{}
	streams, err := stream.Open(m.fsys, dir, r.streams, so)
	if err != nil {
		return fmt.Errorf("open the copy of the stream layer: %w", err)
	}
	return streams.Close()
}

// swap makes the file .installing durable, and then finishes the install.
func (m *Machine) swap() error {
	for _, layer := range m.layerDirs() {
		staged, err := exists(m.fsys, filepath.Join(m.dir, incomingPrefix+layer))
		if err == nil && !staged {
			err = fmt.Errorf("the copy %s of the layer is missing before the install", filepath.Join(m.dir, incomingPrefix+layer))
		}
		if err != nil {
			return errors.Join(err, removeStaged(m.fsys, m.dir))
		}
	}
	marker := filepath.Join(m.dir, installingName)
	f, err := m.fsys.Create(marker)
	if err != nil {
		// The file does not exist, so a start begins at the state before
		// the install.
		return errors.Join(diskerr.WriteFailed(fmt.Errorf("create the file %s: %w", marker, err)), removeStaged(m.fsys, m.dir))
	}
	err = errors.Join(f.Sync(), f.Close())
	if err != nil {
		return diskerr.WriteFailed(fmt.Errorf("sync the file %s: %w", marker, err))
	}
	if err := syncDir(m.fsys, m.dir); err != nil {
		return err
	}
	return replaceLayers(m.fsys, m.dir, m.layerDirs(), true)
}

// layerDirs returns the directories of the layers of m.
func (m *Machine) layerDirs() []string { return layersOf(m.catalogOnly) }

// layersOf returns the directories of the layers of a Machine, of
// Options.CatalogOnly when catalogOnly is true.
func layersOf(catalogOnly bool) []string {
	if catalogOnly {
		return []string{tablesDir}
	}
	return layerDirs
}

// finishInstall finishes the install of a snapshot of the layers in dir
// when the file .installing names one, and then removes the copies and the
// old layers that an install left.
func finishInstall(fsys vfs.FS, dir string, layers []string) error {
	installing, err := exists(fsys, filepath.Join(dir, installingName))
	if err != nil {
		return err
	}
	if installing {
		return replaceLayers(fsys, dir, layers, false)
	}
	return removeStaged(fsys, dir)
}

// replaceLayers replaces each layer of layers with its copy, removes the
// file .installing, and then the old layers. live is true for an install
// that runs, which made a copy of each layer; a start after a crash finds a
// layer that an earlier run replaced already.
func replaceLayers(fsys vfs.FS, dir string, layers []string, live bool) error {
	for _, layer := range layers {
		if err := replaceLayer(fsys, dir, layer, live); err != nil {
			return err
		}
	}
	if err := syncDir(fsys, dir); err != nil {
		return err
	}
	if err := fsys.Remove(filepath.Join(dir, installingName)); err != nil {
		return diskerr.WriteFailed(fmt.Errorf("remove the file %s: %w", filepath.Join(dir, installingName), err))
	}
	if err := syncDir(fsys, dir); err != nil {
		return err
	}
	return removeStaged(fsys, dir)
}

// replaceLayer renames the layer to its retiring name, and its copy to the
// name of the layer. Unless running, a layer with no copy is one that an
// earlier run replaced.
func replaceLayer(fsys vfs.FS, dir, layer string, running bool) error {
	live, incoming, retiring := filepath.Join(dir, layer), filepath.Join(dir, incomingPrefix+layer), filepath.Join(dir, retiringPrefix+layer)
	staged, err := exists(fsys, incoming)
	if err != nil {
		return err
	}
	old, err := exists(fsys, live)
	if err != nil {
		return err
	}
	switch {
	case !staged && (running || !old):
		return diskerr.Corrupted(fmt.Errorf("the install of a snapshot in %s has no copy %s of the directory %s", dir, incoming, live))
	case !staged:
		return nil
	}
	if old {
		if err := vfs.RemoveAll(fsys, retiring); err != nil {
			return diskerr.WriteFailed(fmt.Errorf("remove the directory %s: %w", retiring, err))
		}
		if err := fsys.Rename(live, retiring); err != nil {
			return diskerr.WriteFailed(fmt.Errorf("rename the directory %s to %s: %w", live, retiring, err))
		}
	}
	if err := fsys.Rename(incoming, live); err != nil {
		return diskerr.WriteFailed(fmt.Errorf("rename the directory %s to %s: %w", incoming, live, err))
	}
	return nil
}

// removeStaged removes the copies and the old layers that an install left
// in dir, and syncs dir when it removed one.
func removeStaged(fsys vfs.FS, dir string) error {
	removed := false
	for _, prefix := range []string{incomingPrefix, retiringPrefix} {
		for _, layer := range layerDirs {
			p := filepath.Join(dir, prefix+layer)
			found, err := exists(fsys, p)
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			if err := vfs.RemoveAll(fsys, p); err != nil {
				return diskerr.WriteFailed(fmt.Errorf("remove the directory %s: %w", p, err))
			}
			removed = true
		}
	}
	if !removed {
		return nil
	}
	return syncDir(fsys, dir)
}

// exists reports whether a file or a directory has the name p.
func exists(fsys vfs.FS, p string) (bool, error) {
	_, err := fsys.Stat(p)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	}
	return false, err
}
