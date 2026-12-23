package statemachine

import (
	"bytes"
	"context"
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
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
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

	// mu guards state. A read of a file holds it for reading, so that an
	// install, which ends the snapshot, waits for the reads that run, and
	// the reads after it fail.
	mu sync.RWMutex
	// state is the sealed lifecycle state of the snapshot.
	state snapshotState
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

// snapshotState is the sealed lifecycle state of a Snapshot under Snapshot.mu.
type snapshotState interface {
	isSnapshotState()
}

type (
	snapshotOpen   struct{}
	snapshotEnded  struct{ cause error }
	snapshotClosed struct{}
)

func (snapshotOpen) isSnapshotState()   {}
func (snapshotEnded) isSnapshotState()  {}
func (snapshotClosed) isSnapshotState() {}

// stateErrLocked returns nil while s is open, the end cause after end, and
// ErrSnapshotClosed after Close. The caller holds s.mu.
func (s *Snapshot) stateErrLocked() error {
	switch st := s.state.(type) {
	case snapshotOpen:
		return nil
	case snapshotEnded:
		return st.cause
	case snapshotClosed:
		return ErrSnapshotClosed
	default:
		panic(fmt.Sprintf("snapshot at LSN %d has unexpected state %T", s.lsn, s.state))
	}
}

// usable returns ErrSnapshotClosed after Close, the end cause after the end
// of s, and nil otherwise.
func (s *Snapshot) usable() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stateErrLocked()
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
	if err := s.stateErrLocked(); err != nil {
		return 0, fmt.Errorf("read the file %s of the snapshot at LSN %d: %w", r.path, s.lsn, err)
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

// end makes the reads of s fail with err, after the reads that run end, and
// closes its open files. An install or Close of the Machine ends each
// snapshot of it before it changes or closes the directories of the layers.
func (s *Snapshot) end(err error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, open := s.state.(snapshotOpen); open {
		s.state = snapshotEnded{cause: err}
	}
	return s.closeFiles()
}

// Close lets go of the files of s. Then the layers can remove them. A
// second Close does nothing.
func (s *Snapshot) Close() error {
	s.mu.Lock()
	if _, closed := s.state.(snapshotClosed); closed {
		s.mu.Unlock()
		return nil
	}
	s.state = snapshotClosed{}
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

// HoldAttempt is the sealed result of Machine.BeginHold.
type HoldAttempt interface {
	isHoldAttempt()
}

// FlushBusy reports that the Table / State layer already has a frozen
// memtable flushing while the active memtable holds unflushed batches. The
// caller releases its apply lock, waits outside the apply lock, and retries
// BeginHold at the current LSN.
type FlushBusy struct {
	m *Machine
	b kv.FlushBusy
}

func (FlushBusy) isHoldAttempt() {}

// FlushBusyResult is the sealed result of FlushBusy.Wait.
type FlushBusyResult interface {
	isFlushBusyResult()
}

// HoldArmed reports that Apply armed a PendingHold for the waiting caller.
type HoldArmed struct {
	Hold *PendingHold
}

func (HoldArmed) isFlushBusyResult() {}

// HoldRetry reports that the in-flight flush completed without arming a hold
// for the caller, so the caller should retry BeginHold.
type HoldRetry struct{}

func (HoldRetry) isFlushBusyResult() {}

// Wait blocks outside caller locks until either the in-flight KV flush
// completes (returning HoldRetry so the caller retries BeginHold), Apply arms
// a PendingHold for this waiter once the freeze slot opens (returning
// HoldArmed), the Machine closes or installs a snapshot, or ctx is canceled.
func (b FlushBusy) Wait(ctx context.Context) (FlushBusyResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	hw := &holdWaiter{cancel: cancel, finished: make(chan struct{}), state: hwQueued{}}
	if err := b.m.views.addHoldWaiter(hw); err != nil {
		return nil, err
	}
	err := b.b.Wait(waitCtx)
	if errors.Is(err, kv.ErrClosed) {
		err = ErrClosed
	}
	return b.m.views.finishHoldWaiter(hw, ctx.Err(), err)
}

// serviceHoldWaiter lets a waiting FlushBusy caller claim the next KV freeze
// slot before Apply mutates the layers or calls ReserveWrite. It does not
// stall when the active memtable is not full while a frozen memtable awaits
// flush.
func (m *Machine) serviceHoldWaiter() error {
	for m.views.hasHoldWaiters() {
		canArm, err := m.tables.WaitForHoldSlot()
		if err != nil {
			return err
		}
		if !canArm {
			return nil
		}
		hw := m.views.claimHoldWaiter()
		if hw == nil {
			return nil
		}
		attempt, err := m.BeginHold()
		if err != nil {
			m.views.failHoldWaiter(hw, err)
			return err
		}
		switch a := attempt.(type) {
		case *PendingHold:
			return m.views.deliverHoldWaiter(hw, a)
		case FlushBusy:
			err := fmt.Errorf("begin a hold at LSN %d: flush busy after hold slot opened", m.applied)
			m.views.failHoldWaiter(hw, err)
			return err
		default:
			err := fmt.Errorf("begin a hold at LSN %d: unexpected hold attempt %T", m.applied, attempt)
			m.views.failHoldWaiter(hw, err)
			return err
		}
	}
	return nil
}

// PendingHold is an aligned three-layer checkpoint hold started by BeginHold
// before its KV flush completes. Wait blocks outside the apply lock until the
// captured LSN is durable and returns a HeldSnapshot.
type PendingHold struct {
	m        *Machine
	lsn      logentry.LSN
	colFiles []SnapshotFile
	held     []stream.HeldFile
	views    *Views

	mu       sync.Mutex
	kvHold   *kv.FrozenHold
	cols     colpart.Snapshot
	hold     *stream.Hold
	ended    bool
	promoted bool
	waited   bool
	endErr   error
}

func (*PendingHold) isHoldAttempt() {}

// HeldSnapshot holds the aligned durable state of all three layers at one LSN
// without pre-reading files for CRC-32C checksums. Files stay pinned on disk
// until Close, or until Materialize computes checksums and transfers ownership
// to a *Snapshot.
type HeldSnapshot struct {
	m          *Machine
	leaderTime time.Time
	catalog    logentry.LSN
	snap       *Snapshot

	matMu        sync.Mutex
	materialized bool
}

// LSN returns the LSN of the last entry in h.
func (h *HeldSnapshot) LSN() logentry.LSN { return h.snap.LSN() }

// LeaderTime returns the leader time of the entry at h.LSN().
func (h *HeldSnapshot) LeaderTime() time.Time { return h.leaderTime }

// CatalogVersion returns the catalog version of the state at h.LSN().
func (h *HeldSnapshot) CatalogVersion() logentry.LSN { return h.catalog }

// Files returns the files of h in increasing order of their paths.
// CRC32C values are 0 until Materialize runs.
func (h *HeldSnapshot) Files() []SnapshotFile { return h.snap.Files() }

// Open returns a size-bounded reader over the file at path.
func (h *HeldSnapshot) Open(path string) (*io.SectionReader, error) { return h.snap.Open(path) }

// Materialize computes the CRC-32C checksum of every file in h and transfers
// ownership of the hold to the returned *Snapshot. After Materialize returns,
// Close on h is a no-op and the caller closes the returned *Snapshot.
func (h *HeldSnapshot) Materialize() (*Snapshot, error) {
	h.matMu.Lock()
	if h.materialized {
		h.matMu.Unlock()
		return nil, fmt.Errorf("materialize the snapshot at LSN %d: %w", h.snap.lsn, ErrSnapshotClosed)
	}
	h.materialized = true
	s := h.snap
	h.matMu.Unlock()
	if err := h.m.computeSnapshotCRCs(s); err != nil {
		return nil, err
	}
	return s, nil
}

// Close releases the files held by h unless Materialize already transferred
// ownership. A second Close does nothing.
func (h *HeldSnapshot) Close() error {
	h.matMu.Lock()
	if h.materialized {
		h.matMu.Unlock()
		return nil
	}
	h.materialized = true
	s := h.snap
	h.matMu.Unlock()
	return s.Close()
}

// BeginHold captures the current LSN, KV freeze hold, columnar snapshot and
// file list, and stream hold in one call without reading snapshot files or
// waiting for KV flushes or stream compaction rewrites (it acquires only the
// stream store lock shared with Append and brief compaction install/remove
// updates). When the Table / State layer already has a frozen memtable
// flushing and the active memtable is non-empty, BeginHold returns FlushBusy
// without taking columnar or stream holds. The caller invokes
// PendingHold.Wait or FlushBusy.Wait outside the apply lock. An install of a
// snapshot or Close of m ends the pending hold cleanly.
func (m *Machine) BeginHold() (HoldAttempt, error) {
	if m.closed {
		return nil, fmt.Errorf("begin a hold at LSN %d: %w", m.applied, ErrClosed)
	}
	if m.failure() != nil {
		return nil, fmt.Errorf("begin a hold at LSN %d: %w", m.applied, m.stopped())
	}
	lsn := m.applied
	attempt, err := m.tables.FreezeHold()
	if err != nil {
		return nil, fmt.Errorf("begin a hold at LSN %d: %w", lsn, err)
	}
	var kvHold *kv.FrozenHold
	switch a := attempt.(type) {
	case *kv.FrozenHold:
		kvHold = a
	case kv.FlushBusy:
		return FlushBusy{m: m, b: a}, nil
	default:
		return nil, fmt.Errorf("begin a hold at LSN %d: unexpected hold attempt %T", lsn, attempt)
	}
	// Take the columnar hold and file list in the same apply-locked section as
	// FreezeHold so no columnar build can be installed between them.
	cols, colFiles := snapshotOf(m.col.store), m.col.files()
	var hold *stream.Hold
	var held []stream.HeldFile
	if streams := m.streams.Load(); streams != nil {
		hold, held, err = streams.Hold(lsn)
		if err != nil {
			cols.Close()
			return nil, fmt.Errorf("begin a hold at LSN %d: %w", lsn, errors.Join(err, kvHold.Cancel()))
		}
	}
	p := &PendingHold{
		m:        m,
		lsn:      lsn,
		colFiles: colFiles,
		held:     held,
		views:    m.views,
		kvHold:   kvHold,
		cols:     cols,
		hold:     hold,
	}
	m.views.rememberPending(p)
	return p, nil
}

type pendingResources struct {
	kvHold *kv.FrozenHold
	cols   colpart.Snapshot
	hold   *stream.Hold
}

func (r pendingResources) release() error {
	var cerr error
	if r.kvHold != nil {
		cerr = r.kvHold.Cancel()
	}
	if r.cols != nil {
		r.cols.Close()
	}
	if r.hold != nil {
		r.hold.Release()
	}
	return cerr
}

func (p *PendingHold) markEnded(err error) (pendingResources, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ended || p.promoted {
		return pendingResources{}, false
	}
	p.ended = true
	if p.endErr == nil {
		p.endErr = err
	}
	res := pendingResources{kvHold: p.kvHold, cols: p.cols, hold: p.hold}
	p.kvHold, p.cols, p.hold = nil, nil, nil
	return res, true
}

func (p *PendingHold) end(err error) error {
	res, ok := p.markEnded(err)
	if !ok {
		return nil
	}
	return res.release()
}

// Wait blocks outside the apply lock until the KV flush for the captured LSN
// is durable and returns the pinned HeldSnapshot. If an install, Close, or ctx
// cancellation ends the pending hold while it waits, Wait releases its holds
// and returns ErrSnapshotClosed, ErrClosed, or ctx.Err() without failing the
// Machine.
func (p *PendingHold) Wait(ctx context.Context) (*HeldSnapshot, error) {
	p.mu.Lock()
	if p.ended {
		err := p.endErr
		p.mu.Unlock()
		return nil, fmt.Errorf("wait for the hold at LSN %d: %w", p.lsn, err)
	}
	if p.waited {
		p.mu.Unlock()
		return nil, fmt.Errorf("wait for the hold at LSN %d: wait called twice", p.lsn)
	}
	p.waited = true
	kvHold := p.kvHold
	p.mu.Unlock()

	tables, err := kvHold.Wait(ctx)
	if err != nil {
		p.views.forgetPending(p)
		cerr := p.end(err)
		p.mu.Lock()
		endedErr := p.endErr
		p.mu.Unlock()
		if errors.Is(endedErr, ErrSnapshotClosed) || errors.Is(endedErr, ErrClosed) {
			return nil, fmt.Errorf("wait for the hold at LSN %d: %w", p.lsn, errors.Join(endedErr, cerr))
		}
		if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
			return nil, fmt.Errorf("wait for the hold at LSN %d: %w", p.lsn, errors.Join(err, cerr))
		}
		if errors.Is(err, kv.ErrClosed) {
			return nil, fmt.Errorf("wait for the hold at LSN %d: %w", p.lsn, errors.Join(ErrClosed, cerr))
		}
		p.m.fail(fmt.Errorf("make a checkpoint at LSN %d: %w", p.lsn, errors.Join(err, cerr)))
		return nil, fmt.Errorf("wait for the hold at LSN %d: %w", p.lsn, *p.m.failed.Load())
	}
	testport.Scene(sceneCheckpointWritten)

	p.mu.Lock()
	if p.ended {
		endErr := p.endErr
		p.mu.Unlock()
		return nil, fmt.Errorf("wait for the hold at LSN %d: %w", p.lsn, errors.Join(endErr, tables.Release()))
	}
	p.mu.Unlock()

	r, err := decodeRecord(tables.Applied)
	if err == nil && r.lsn != p.lsn {
		err = fmt.Errorf("the durable state of the table / state layer is at LSN %d after a checkpoint at LSN %d", r.lsn, p.lsn)
	}
	if err != nil {
		p.views.forgetPending(p)
		err = errors.Join(err, p.end(err), tables.Release())
		p.m.fail(fmt.Errorf("make a checkpoint at LSN %d: %w", p.lsn, err))
		return nil, fmt.Errorf("wait for the hold at LSN %d: %w", p.lsn, err)
	}

	s := &Snapshot{
		fsys:    p.m.fsys,
		lsn:     p.lsn,
		tables:  tables,
		views:   p.views,
		sources: map[string]snapshotSource{},
		state:   snapshotOpen{},
	}
	s.attach(p.m.files)
	add := func(rel string, src snapshotSource) {
		s.sources[rel] = src
		s.files = append(s.files, SnapshotFile{Path: rel, Size: src.size})
	}
	add(path.Join(tablesDir, tables.ManifestName), snapshotSource{data: tables.Manifest, size: int64(len(tables.Manifest))})
	for _, f := range tables.Files {
		add(path.Join(tablesDir, f.Name), snapshotSource{path: filepath.Join(p.m.dir, tablesDir, f.Name), size: f.Size})
	}
	for i := range p.held {
		add(path.Join(streamsDir, p.held[i].Path), snapshotSource{held: &p.held[i], size: p.held[i].Size})
	}
	for _, f := range p.colFiles {
		add(path.Join(columnarDir, f.Path), snapshotSource{path: filepath.Join(p.m.dir, columnarDir, f.Path), size: f.Size})
	}
	slices.SortFunc(s.files, func(a, b SnapshotFile) int { return strings.Compare(a.Path, b.Path) })

	if ok, perr := p.views.promotePending(p, s); !ok {
		cerr := p.end(perr)
		return nil, fmt.Errorf("wait for the hold at LSN %d: %w", p.lsn, errors.Join(perr, cerr, s.closeFiles(), tables.Release()))
	}
	commitStage(StageSnapshotHeld)
	return &HeldSnapshot{
		m:          p.m,
		leaderTime: r.leaderTime,
		catalog:    r.catalog,
		snap:       s,
	}, nil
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
	for {
		attempt, err := m.BeginHold()
		if err != nil {
			return nil, fmt.Errorf("take a snapshot at LSN %d: %w", m.applied, err)
		}
		var pending *PendingHold
		switch a := attempt.(type) {
		case *PendingHold:
			pending = a
		case FlushBusy:
			res, err := a.Wait(context.Background())
			if err != nil {
				return nil, fmt.Errorf("take a snapshot at LSN %d: %w", m.applied, err)
			}
			switch r := res.(type) {
			case HoldArmed:
				pending = r.Hold
			case HoldRetry:
				continue
			default:
				return nil, fmt.Errorf("take a snapshot at LSN %d: unexpected flush busy result %T", m.applied, res)
			}
		default:
			return nil, fmt.Errorf("take a snapshot at LSN %d: unexpected hold attempt %T", m.applied, attempt)
		}
		h, err := pending.Wait(context.Background())
		if err != nil {
			return nil, fmt.Errorf("take a snapshot at LSN %d: %w", pending.lsn, err)
		}
		s, err := h.Materialize()
		if err != nil {
			return nil, fmt.Errorf("take a snapshot at LSN %d: %w", pending.lsn, err)
		}
		return s, nil
	}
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

// computeSnapshotCRCs reads every file of s once to populate its CRC32C. If a
// concurrent install or Close ended s, it releases s without failing m.
func (m *Machine) computeSnapshotCRCs(s *Snapshot) error {
	buf := make([]byte, snapshotChunk)
	for i := range s.files {
		snapshotCRCFileHook()
		f := &s.files[i]
		h := crc32.New(crcTable)
		r, err := s.Open(f.Path)
		if err != nil {
			return errors.Join(err, s.Close())
		}
		n, err := io.CopyBuffer(h, r, buf)
		if err == nil && n != f.Size {
			err = fmt.Errorf("the file has %d bytes, and the state names %d", n, f.Size)
		}
		if err != nil {
			if errors.Is(err, ErrSnapshotClosed) || errors.Is(err, ErrClosed) {
				return errors.Join(err, s.Close())
			}
			// The file is a part of the durable state, which the layers
			// hold, so the layers do not hold what they made durable.
			err = fmt.Errorf("read the file %s of the snapshot: %w", f.Path, diskerr.Corrupted(err))
			// The close releases the hold of the files, which can remove
			// files, so it runs before the Machine stops and calls
			// OnBroken.
			err = errors.Join(err, s.Close())
			m.fail(err)
			m.onBroken(err)
			return err
		}
		f.CRC32C = h.Sum32()
	}
	return nil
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
	endErr := m.views.endSnapshots(ErrSnapshotClosed)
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
