package stream

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/storage/internal/iogate"
)

// storeLocks owns Store's metadata mutex and logical lock flags. Waiters
// block on waitCond so they are durably blocked inside testing/synctest
// bubbles without per-Store channel allocations.
//
// Lock order: reclaiming -> RewriteGate -> syncing -> mu.
// Every mu critical section runs via withMu (or lockFlag/unlockFlag), so a
// panic under mu always releases mu before any deferred unlockReclaiming or
// unlockSyncing runs.
type storeLocks struct {
	mu         sync.Mutex
	waitCond   sync.Cond
	reclaiming bool
	syncing    bool
}

func (l *storeLocks) init() {
	l.waitCond.L = &l.mu
}

func (l *storeLocks) withMu(fn func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	fn()
}

func (l *storeLocks) lockFlag(flag *bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for *flag {
		l.waitCond.Wait()
	}
	*flag = true
}

func (l *storeLocks) unlockFlag(flag *bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	*flag = false
	l.waitCond.Broadcast()
}

func (l *storeLocks) lockReclaiming()   { l.lockFlag(&l.reclaiming) }
func (l *storeLocks) unlockReclaiming() { l.unlockFlag(&l.reclaiming) }
func (l *storeLocks) lockSyncing()      { l.lockFlag(&l.syncing) }
func (l *storeLocks) unlockSyncing()    { l.unlockFlag(&l.syncing) }

// ioPermit proves that the caller registered an in-flight disk mutation with
// storeDisk.beginIO and has not called endIO yet.
type ioPermit struct{}

// storeDisk owns the Store's filesystem handle, root directory, I/O gate, open
// read-file pool group, and asynchronous pool-close error. It holds no
// reference to storeLocks, enforcing at compile time that disk I/O helpers
// never acquire or hold mu.
type storeDisk struct {
	fs   vfs.FS
	dir  string
	gate *iogate.Gate
	// files opens the segment files for reading, by their paths. The Store
	// evicts a file from it before it removes the file or moves its
	// directory.
	files *filepool.Group[vfs.File]
	// closeFailed holds the first error of a close of a segment file that
	// the Pool of files closed for another store. The next method breaks
	// the Store with it.
	closeFailed atomic.Pointer[error]
}

func (d *storeDisk) streamDir(id logentry.StreamID) string {
	return filepath.Join(d.dir, formatNumber(uint64(id)))
}

func (d *storeDisk) beginIO() (ioPermit, error) {
	if err := d.gate.Begin(); err != nil {
		return ioPermit{}, err
	}
	return ioPermit{}, nil
}

func (d *storeDisk) endIO(ioPermit) {
	d.gate.End()
}

func (d *storeDisk) syncDir(dir string) error {
	return syncDir(d.fs, dir)
}

// evictPaths evicts each file path in paths from the Store's file pool group.
func (d *storeDisk) evictPaths(paths []string) error {
	for _, path := range paths {
		if err := d.files.Evict(path); err != nil {
			return err
		}
	}
	return nil
}

// closeWriter closes one detached writer and wraps any error with its path and
// stream ID.
func (d *storeDisk) closeWriter(tw detachedWriter) error {
	if err := tw.w.Close(); err != nil {
		return fmt.Errorf("close segment %s of stream %d: %w", tw.path, tw.streamID, diskerr.WriteFailed(err))
	}
	return nil
}

// closeDetached closes every writer in writers and returns the joined errors.
func (d *storeDisk) closeDetached(writers []detachedWriter) error {
	var errs []error
	for _, tw := range writers {
		if err := d.closeWriter(tw); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// runSyncPlan executes the VFS sync calls captured in p: files first, then
// stream directories, then the store directory, so each name becomes durable
// only after what it names. The caller holds syncing and must not hold mu.
func (d *storeDisk) runSyncPlan(p syncPlan) error {
	for _, df := range p.files {
		if err := d.gate.Run(df.w.Sync); err != nil {
			return err
		}
	}
	for _, dd := range p.dirs {
		if err := d.gate.Run(func() error { return syncDir(d.fs, dd.dir) }); err != nil {
			return err
		}
	}
	if _, ok := p.rootGen.Get(); ok {
		if err := d.gate.Run(func() error { return syncDir(d.fs, d.dir) }); err != nil {
			return err
		}
	}
	return nil
}

// closeRemaining closes all still-unclosed writers owned by p so a failure
// partway through execRemove releases them and joins any close errors with the
// cause.
func (d *storeDisk) closeRemaining(p *removePlan, tailIdx, streamIdx, segIdx int) error {
	var errs []error
	if tailIdx < len(p.closeTails) {
		errs = append(errs, d.closeDetached(p.closeTails[tailIdx:]))
	}
	for i := streamIdx; i < len(p.dropStreams); i++ {
		errs = append(errs, d.closeDetached(p.dropStreams[i].writers))
	}
	for i := segIdx; i < len(p.dropSegs); i++ {
		if tw, ok := p.dropSegs[i].writer.Get(); ok {
			errs = append(errs, d.closeWriter(tw))
		}
	}
	return errors.Join(errs...)
}

// execRemove runs the file closes, evictions, and removals in p without
// holding mu. The caller holds syncing and must not hold mu.
func (d *storeDisk) execRemove(p *removePlan) error {
	for i, tw := range p.closeTails {
		if err := d.closeWriter(tw); err != nil {
			return errors.Join(err, d.closeRemaining(p, i+1, 0, 0))
		}
	}
	for i := range p.dropStreams {
		op := &p.dropStreams[i]
		for j, tw := range op.writers {
			if err := d.closeWriter(tw); err != nil {
				primary := fmt.Errorf("remove the dropped stream %d: %w", op.st.id, err)
				return errors.Join(primary, d.closeDetached(op.writers[j+1:]), d.closeRemaining(p, len(p.closeTails), i+1, 0))
			}
		}
		if !op.dirExists {
			continue
		}
		if err := d.evictPaths(op.paths); err != nil {
			primary := fmt.Errorf("remove the dropped stream %d: %w", op.st.id, diskerr.WriteFailed(err))
			return errors.Join(primary, d.closeRemaining(p, len(p.closeTails), i+1, 0))
		}
		if err := d.gate.Run(func() error { return vfs.RemoveAll(d.fs, op.dir) }); err != nil {
			primary := fmt.Errorf("remove the dropped stream %d: %w", op.st.id, diskerr.WriteFailed(err))
			return errors.Join(primary, d.closeRemaining(p, len(p.closeTails), i+1, 0))
		}
	}
	for i := range p.dropSegs {
		op := &p.dropSegs[i]
		if tw, ok := op.writer.Get(); ok {
			if err := d.closeWriter(tw); err != nil {
				primary := fmt.Errorf("remove the retired segment %s of stream %d: %w", op.filePath, op.st.id, err)
				return errors.Join(primary, d.closeRemaining(p, len(p.closeTails), len(p.dropStreams), i+1))
			}
		}
		for _, path := range op.paths {
			if err := d.files.Evict(path); err != nil {
				primary := fmt.Errorf("remove the retired segment %s of stream %d: %w", op.filePath, op.st.id, diskerr.WriteFailed(err))
				return errors.Join(primary, d.closeRemaining(p, len(p.closeTails), len(p.dropStreams), i+1))
			}
			if err := d.gate.Run(func() error { return d.fs.Remove(path) }); err != nil {
				primary := fmt.Errorf("remove the retired segment %s of stream %d: %w", op.filePath, op.st.id, diskerr.WriteFailed(err))
				return errors.Join(primary, d.closeRemaining(p, len(p.closeTails), len(p.dropStreams), i+1))
			}
		}
	}
	for i := range p.dropPrevs {
		op := &p.dropPrevs[i]
		if err := d.files.Evict(op.path); err != nil {
			return fmt.Errorf("remove the file %s before the compaction of a segment of stream %d: %w", op.path, op.st.id, diskerr.WriteFailed(err))
		}
		if err := d.gate.Run(func() error { return d.fs.Remove(op.path) }); err != nil {
			return fmt.Errorf("remove the file %s before the compaction of a segment of stream %d: %w", op.path, op.st.id, diskerr.WriteFailed(err))
		}
	}
	return nil
}

// droppedEntry is one entry in storeMeta.dropped: either a dropped stream
// still readable by snapshots before its dropLSN, or a dropped stream whose
// directory Reclaim is currently removing (invisible to locate, still blocking
// ID reuse in Append).
type droppedEntry interface {
	isDroppedEntry()
	droppedDir() string
	hasDir() bool
}

type retainedDrop struct {
	st *stream
}

func (retainedDrop) isDroppedEntry()      {}
func (d retainedDrop) droppedDir() string { return d.st.dir }
func (d retainedDrop) hasDir() bool       { return d.st.dirExists }

type removingDrop struct {
	dir       string
	dirExists bool
}

func (removingDrop) isDroppedEntry()      {}
func (d removingDrop) droppedDir() string { return d.dir }
func (d removingDrop) hasDir() bool       { return d.dirExists }

// storeMeta owns all in-memory stream metadata protected by storeLocks.mu
// (plus atomic maxSegmentBytes). It holds no reference to storeLocks or
// storeDisk.
type storeMeta struct {
	// streams holds the streams that have a position and that Delete did
	// not drop.
	streams map[logentry.StreamID]*stream
	// dropped holds the streams that Delete dropped and that Reclaim did
	// not finish removing yet, in the order of their drops.
	dropped []droppedEntry
	// rootGen advances whenever a stream directory is created or removed;
	// rootSynced is the highest generation made durable by a store-directory
	// Sync.
	rootGen    uint64
	rootSynced uint64
	// nextReclaim is the lowest LSN at which Reclaim can remove or compact
	// something, or noReclaim when there is nothing. So Reclaim returns at
	// once while it is not ready.
	nextReclaim logentry.LSN
	// holds tracks active Hold LSNs and per-file pin counts under mu.
	holds           holdTable
	maxSegmentBytes atomic.Int64
	// broken is the error that broke the Store, or nil. latch sets it once,
	// in the critical section that sees the failure, so that no operation
	// that locks mu afterwards succeeds while the gate still drains. Only
	// its value goes to the gate.
	broken opt.Val[breakage]
	// closing refuses new operations once Close starts its final sync pass,
	// without causing that internal sync pass to fail.
	closing  bool
	closed   bool
	reported bool
}

// syncPlan captures the dirty files, dirty stream directories, and root
// directory generation snapshotted under mu for one Sync pass.
type syncPlan struct {
	files   []dirtyFile
	dirs    []dirtyDir
	rootGen opt.Val[uint64]
}

func (p syncPlan) empty() bool {
	return len(p.files) == 0 && len(p.dirs) == 0 && !p.rootGen.IsSome()
}

type dirtyFile struct {
	seg  *segment
	w    vfs.File
	size int64
}

type dirtyDir struct {
	st  *stream
	dir string
	gen uint64
}

// detachedWriter holds a writable segment handle detached under mu so Close
// runs outside mu.
type detachedWriter struct {
	streamID logentry.StreamID
	path     string
	w        vfs.File
}

// removePlan holds the removals selected under mu to execute under syncing
// while mu is unlocked.
type removePlan struct {
	closeTails  []detachedWriter
	dropStreams []dropStreamOp
	dropSegs    []removeSegOp
	dropPrevs   []removePrevOp
}

func (p *removePlan) hasRemovals() bool {
	return len(p.dropStreams) > 0 || len(p.dropSegs) > 0 || len(p.dropPrevs) > 0
}

type dropStreamOp struct {
	st        *stream
	dir       string
	dirExists bool
	paths     []string
	writers   []detachedWriter
}

type removeSegOp struct {
	st       *stream
	seg      *segment
	filePath string
	paths    []string
	writer   opt.Val[detachedWriter]
}

type removePrevOp struct {
	st   *stream
	path string
}

// mayReclaim notes that Reclaim can remove or compact something at lsn.
func (m *storeMeta) mayReclaim(lsn logentry.LSN) { m.nextReclaim = min(m.nextReclaim, lsn) }

func (m *storeMeta) rootDirty() bool { return m.rootGen != m.rootSynced }

// breakage is the error that broke the Store. Only latch makes one, so a
// failure cannot drain the gate unless the metadata holds it.
type breakage struct{ err error }

// latch records err as the error that broke the Store unless it broke before,
// and returns the breakage. The mark of diskerr goes outside err so that it
// covers surrounding context such as file paths. The caller holds mu, and
// gives the breakage to Store.drain after it releases mu.
func (m *storeMeta) latch(err error) breakage {
	if b, ok := m.broken.Get(); ok {
		return b
	}
	b := breakage{err: diskerr.Outside(err)}
	m.broken = opt.Some(b)
	return b
}

// checkState returns ErrClosed (when closed, or when closing and allowClosing
// is false) or the error that broke the Store. When closeFailed is the first
// failure, checkState latches it and returns it as toFail, which the caller
// gives to Store.drain after releasing mu.
func (m *storeMeta) checkState(closeFailed *error, allowClosing bool) (toFail opt.Val[breakage], err error) {
	if m.closed || (!allowClosing && m.closing) {
		return toFail, ErrClosed
	}
	if b, ok := m.broken.Get(); ok {
		return toFail, b.err
	}
	if closeFailed != nil {
		toFail = opt.Some(m.latch(*closeFailed))
	}
	return toFail, nil
}

// drain breaks the gate with b and returns its error after the in-flight disk
// mutations end. It is the only caller of gate.Fail, so the gate and the
// metadata hold the same error. The caller holds neither mu nor an IO permit.
func (s *Store) drain(b breakage) error {
	drainStarts()
	return s.disk.gate.Fail(b.err)
}

// fail breaks the Store with err, a failure seen outside mu, unless it broke
// before, and returns the error that broke it. The caller holds neither mu
// nor an IO permit.
func (s *Store) fail(err error) error {
	var b breakage
	s.locks.withMu(func() { b = s.meta.latch(err) })
	return s.drain(b)
}

// failClose breaks the Store with cerr when non-nil and returns err combined
// with the error that broke the Store. The caller holds neither mu nor an IO
// permit.
func (s *Store) failClose(err, cerr error) error {
	if cerr == nil {
		return err
	}
	first := s.fail(cerr)
	switch {
	case err == nil:
		return first
	case errors.Is(err, first):
		return err
	}
	return errors.Join(err, first)
}

// hasDroppedDir reports whether m.dropped holds an entry (retained or being
// removed) whose directory exists at dir.
func (m *storeMeta) hasDroppedDir(dir string) bool {
	for _, d := range m.dropped {
		if d.hasDir() && d.droppedDir() == dir {
			return true
		}
	}
	return false
}

// droppedForRead returns the first retained dropped stream with id dropped
// after lsn, skipping entries that Reclaim is currently removing.
func (m *storeMeta) droppedForRead(id logentry.StreamID, lsn logentry.LSN) (*stream, bool) {
	for _, entry := range m.dropped {
		switch d := entry.(type) {
		case retainedDrop:
			if d.st.id == id && d.st.dropLSN > lsn {
				return d.st, true
			}
		case removingDrop:
		}
	}
	return nil, false
}

// newSyncPlan snapshots all dirty segment handles with their current sizes and
// all dirty directory generations. The caller holds syncing and mu.
func (m *storeMeta) newSyncPlan() syncPlan {
	var plan syncPlan
	for _, st := range m.all() {
		for _, seg := range st.segments {
			if seg.dirty {
				plan.files = append(plan.files, dirtyFile{
					seg:  seg,
					w:    seg.w,
					size: seg.file.size,
				})
			}
		}
		if st.dirDirty() {
			plan.dirs = append(plan.dirs, dirtyDir{
				st:  st,
				dir: st.dir,
				gen: st.dirGen,
			})
		}
	}
	if m.rootDirty() {
		plan.rootGen = opt.Some(m.rootGen)
	}
	return plan
}

// detachCleanWriters detaches clean writable handles of non-last or sealed
// segments so they close outside mu. The caller holds syncing and mu.
func (m *storeMeta) detachCleanWriters() []detachedWriter {
	var toClose []detachedWriter
	for _, st := range m.all() {
		for i, seg := range st.segments {
			if (i < len(st.segments)-1 || seg.sealed) && !seg.dirty && seg.w != nil {
				toClose = append(toClose, detachedWriter{
					streamID: st.id,
					path:     seg.file.path,
					w:        seg.w,
				})
				seg.w = nil
			}
		}
	}
	return toClose
}

// detachAllWriters detaches every open segment writer across all streams so
// Close can close them outside mu. The caller holds syncing and mu.
func (m *storeMeta) detachAllWriters() []detachedWriter {
	var toClose []detachedWriter
	for _, st := range m.all() {
		for _, seg := range st.segments {
			if seg.w != nil {
				toClose = append(toClose, detachedWriter{
					streamID: st.id,
					path:     seg.file.path,
					w:        seg.w,
				})
				seg.w = nil
			}
		}
	}
	return toClose
}

// finishSyncPlan marks snapshotted segments clean only when their written
// length did not change while mu was unlocked (holding syncing guarantees
// seg.file and seg.w cannot change), advances directory synced generations to
// the snapshotted values, and detaches clean writable handles of non-last or
// sealed segments. The caller holds syncing and mu.
func (m *storeMeta) finishSyncPlan(p syncPlan) []detachedWriter {
	for _, df := range p.files {
		if df.seg.file.size == df.size {
			df.seg.dirty = false
		}
	}
	for _, dd := range p.dirs {
		if dd.gen > dd.st.dirSynced {
			dd.st.dirSynced = dd.gen
		}
	}
	if gen, ok := p.rootGen.Get(); ok && gen > m.rootSynced {
		m.rootSynced = gen
	}
	return m.detachCleanWriters()
}

// syncStore syncs dirty segment files, dirty stream directories, and the store
// directory without holding mu during VFS calls or the drain of a break. When
// allowClosing is true, Close's internal final sync pass runs despite
// meta.closing being set. The caller holds syncing and must not hold mu.
func (s *Store) syncStore(allowClosing bool) error {
	var (
		plan     syncPlan
		toClose  []detachedWriter
		checkErr error
		toFail   opt.Val[breakage]
	)
	s.locks.withMu(func() {
		toFail, checkErr = s.meta.checkState(s.disk.closeFailed.Load(), allowClosing)
		if checkErr != nil || toFail.IsSome() {
			return
		}
		plan = s.meta.newSyncPlan()
		if plan.empty() {
			toClose = s.meta.detachCleanWriters()
		}
	})
	if checkErr != nil {
		return checkErr
	}
	if b, ok := toFail.Get(); ok {
		return s.drain(b)
	}
	if !plan.empty() {
		if err := s.disk.runSyncPlan(plan); err != nil {
			return s.fail(fmt.Errorf("sync the stream store in %s: %w", s.disk.dir, diskerr.WriteFailed(err)))
		}
		s.locks.withMu(func() {
			toFail, checkErr = s.meta.checkState(s.disk.closeFailed.Load(), allowClosing)
			if checkErr != nil || toFail.IsSome() {
				return
			}
			toClose = s.meta.finishSyncPlan(plan)
		})
		if checkErr != nil {
			return checkErr
		}
		if b, ok := toFail.Get(); ok {
			return s.drain(b)
		}
	}
	if err := s.disk.closeDetached(toClose); err != nil {
		return s.fail(fmt.Errorf("sync the stream store in %s: %w", s.disk.dir, err))
	}
	return nil
}

// streamPaths collects the paths of every segment file currently tracked by st.
// The caller holds mu.
func streamPaths(st *stream) []string {
	var paths []string
	for _, seg := range st.segments {
		for _, f := range []*segFile{seg.prev, seg.file} {
			if f != nil {
				paths = append(paths, f.path)
			}
		}
	}
	return paths
}

// Close syncs the Store, and closes its files, after any running Reclaim,
// Maintain, or Sync. New operations are refused with ErrClosed before the
// final sync starts. When the Store is broken, Close closes the files and
// returns the error that broke it.
func (s *Store) Close() (err error) {
	defer func() { s.reportIfBroken(err) }()
	s.locks.lockReclaiming()
	defer s.locks.unlockReclaiming()
	s.locks.lockSyncing()
	defer s.locks.unlockSyncing()
	var (
		alreadyClosed bool
		checkErr      error
		toFail        opt.Val[breakage]
	)
	s.locks.withMu(func() {
		if s.meta.closed {
			alreadyClosed = true
			return
		}
		// checkState checks for a close failure from another store before
		// closing begins; closing is set before the final sync so no Append
		// or Delete can slip in and be lost on crash.
		toFail, checkErr = s.meta.checkState(s.disk.closeFailed.Load(), true)
		s.meta.closing = true
	})
	if alreadyClosed {
		return ErrClosed
	}
	if b, ok := toFail.Get(); ok {
		err = s.drain(b)
	} else if checkErr != nil {
		err = checkErr
	} else {
		err = s.syncStore(true)
	}
	var toClose []detachedWriter
	s.locks.withMu(func() {
		s.meta.closed = true
		s.meta.closing = false
		toClose = s.meta.detachAllWriters()
	})
	if cerr := s.disk.files.Close(); cerr != nil {
		err = s.failClose(err, fmt.Errorf("close the segment files of the stream store in %s: %w", s.disk.dir, diskerr.Corrupted(cerr)))
	}
	// The Pool can close a file of the Store for another store after the
	// check inside syncStore finishes, such as while detached writers close.
	if cerr := s.disk.closeFailed.Load(); cerr != nil {
		err = s.failClose(err, *cerr)
	}
	if cerr := s.disk.closeDetached(toClose); cerr != nil {
		err = errors.Join(err, cerr)
	}
	return err
}
