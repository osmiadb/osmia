package stream

import (
	"errors"
	"fmt"
	"io/fs"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// syncPlan captures the dirty files, dirty stream directories, and root
// directory generation snapshotted under Store.mu for one Sync pass.
type syncPlan struct {
	files   []dirtyFile
	dirs    []dirtyDir
	rootGen opt.Val[uint64]
}

func (p syncPlan) empty() bool {
	return len(p.files) == 0 && len(p.dirs) == 0 && !p.rootGen.IsSome()
}

// lockReclaiming acquires the logical reclaiming lock. Waiters block on
// s.waitCond so they are durably blocked inside testing/synctest bubbles.
// The caller must not hold s.mu.
func (s *Store) lockReclaiming() {
	s.mu.Lock()
	for s.reclaiming {
		s.waitCond.Wait()
	}
	s.reclaiming = true
	s.mu.Unlock()
}

func (s *Store) unlockReclaiming() {
	s.mu.Lock()
	s.reclaiming = false
	s.waitCond.Broadcast()
	s.mu.Unlock()
}

// lockSyncing acquires the logical syncing lock. Waiters block on s.waitCond
// so they are durably blocked inside testing/synctest bubbles. The caller must
// not hold s.mu.
func (s *Store) lockSyncing() {
	s.mu.Lock()
	for s.syncing {
		s.waitCond.Wait()
	}
	s.syncing = true
	s.mu.Unlock()
}

func (s *Store) unlockSyncing() {
	s.mu.Lock()
	s.syncing = false
	s.waitCond.Broadcast()
	s.mu.Unlock()
}

type dirtyFile struct {
	seg  *segment
	file *segFile
	w    vfs.File
	size int64
}

type dirtyDir struct {
	st  *stream
	dir string
	gen uint64
}

// detachedWriter holds a writable segment handle detached under Store.mu so
// Close runs outside Store.mu.
type detachedWriter struct {
	streamID logentry.StreamID
	path     string
	w        vfs.File
}

// hasDroppedDirLocked reports whether s.dropped holds a stream whose directory
// currently exists at dir. The caller holds s.mu.
func hasDroppedDirLocked(s *Store, dir string) bool {
	for _, d := range s.dropped {
		if d.dir == dir && d.dirExists {
			return true
		}
	}
	return false
}

// streamDirMoved reports whether err is fs.ErrNotExist and st's directory no
// longer equals dir. The caller must not hold s.mu.
func streamDirMoved(s *Store, st *stream, dir string, err error) bool {
	if !errors.Is(err, fs.ErrNotExist) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return st.dir != dir
}

// newSyncPlanLocked snapshots all dirty segment handles with their current
// sizes and all dirty directory generations. The caller holds s.syncing and
// s.mu.
func newSyncPlanLocked(s *Store, all []*stream) syncPlan {
	var plan syncPlan
	for _, st := range all {
		for _, seg := range st.segments {
			if seg.dirty {
				plan.files = append(plan.files, dirtyFile{
					seg:  seg,
					file: seg.file,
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
	if s.rootDirty() {
		plan.rootGen = opt.Some(s.rootGen)
	}
	return plan
}

// run executes the VFS sync calls captured in p: files first, then stream
// directories, then the store directory, so each name becomes durable only
// after what it names. The caller holds s.syncing and must not hold s.mu.
func (p syncPlan) run(s *Store) error {
	for _, df := range p.files {
		if err := s.gate.Run(df.w.Sync); err != nil {
			return err
		}
	}
	for _, dd := range p.dirs {
		if err := s.gate.Run(func() error { return syncDir(s.fs, dd.dir) }); err != nil {
			return err
		}
	}
	if _, ok := p.rootGen.Get(); ok {
		if err := s.gate.Run(func() error { return syncDir(s.fs, s.dir) }); err != nil {
			return err
		}
	}
	return nil
}

// detachCleanWritersLocked detaches clean writable handles of non-last or
// sealed segments so they close outside s.mu. The caller holds s.syncing and
// s.mu.
func detachCleanWritersLocked(all []*stream) []detachedWriter {
	var toClose []detachedWriter
	for _, st := range all {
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

// finishLocked marks snapshotted segments clean only when their file, handle,
// and written length did not change while s.mu was unlocked, advances
// directory synced generations to the snapshotted values, and detaches clean
// writable handles of non-last or sealed segments to close outside s.mu. The
// caller holds s.syncing and s.mu.
func (p syncPlan) finishLocked(s *Store) []detachedWriter {
	for _, df := range p.files {
		if df.seg.file == df.file && df.seg.w == df.w && df.seg.file.size == df.size {
			df.seg.dirty = false
		}
	}
	for _, dd := range p.dirs {
		if dd.gen > dd.st.dirSynced {
			dd.st.dirSynced = dd.gen
		}
	}
	if gen, ok := p.rootGen.Get(); ok && gen > s.rootSynced {
		s.rootSynced = gen
	}
	return detachCleanWritersLocked(s.all())
}

// syncStore syncs dirty segment files, dirty stream directories, and the store
// directory without holding s.mu during VFS calls. The caller holds s.syncing
// and must not hold s.mu.
func syncStore(s *Store) error {
	s.mu.Lock()
	if err := s.check(); err != nil {
		s.mu.Unlock()
		return err
	}
	all := s.all()
	plan := newSyncPlanLocked(s, all)
	var toClose []detachedWriter
	if plan.empty() {
		toClose = detachCleanWritersLocked(all)
		s.mu.Unlock()
	} else {
		s.mu.Unlock()

		if err := plan.run(s); err != nil {
			return s.failLockedErr(fmt.Errorf("sync the stream store in %s: %w", s.dir, diskerr.WriteFailed(err)))
		}

		s.mu.Lock()
		if err := s.check(); err != nil {
			s.mu.Unlock()
			return err
		}
		toClose = plan.finishLocked(s)
		s.mu.Unlock()
	}

	var closeErr error
	for _, tw := range toClose {
		closeErr = errors.Join(closeErr, tw.w.Close())
	}
	if closeErr != nil {
		return s.failLockedErr(fmt.Errorf("sync the stream store in %s: %w", s.dir, diskerr.WriteFailed(closeErr)))
	}
	return nil
}

// closeTailWriters closes writable handles detached by sealDueTailsLocked,
// joining all close errors and breaking the Store if any failed. The caller
// holds s.syncing and must not hold s.mu.
func closeTailWriters(s *Store, writers []detachedWriter) error {
	var errs []error
	for _, tw := range writers {
		if err := tw.w.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close sealed tail segment %s of stream %d: %w", tw.path, tw.streamID, diskerr.WriteFailed(err)))
		}
	}
	if len(errs) > 0 {
		return s.failLockedErr(errors.Join(errs...))
	}
	return nil
}

// closeDetached closes every writer in writers and returns the joined errors.
func closeDetached(writers []detachedWriter) error {
	var errs []error
	for _, tw := range writers {
		if err := tw.w.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close segment %s: %w", tw.path, diskerr.WriteFailed(err)))
		}
	}
	return errors.Join(errs...)
}

// removePlan holds the removals selected under s.mu to execute under s.syncing
// while s.mu is unlocked.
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
	skipped   bool
}

type removeSegOp struct {
	st       *stream
	seg      *segment
	dir      string
	filePath string
	paths    []string
	writer   opt.Val[detachedWriter]
	skipped  bool
}

type removePrevOp struct {
	st      *stream
	seg     *segment
	dir     string
	path    string
	skipped bool
}

// closeRemaining closes all still-unclosed writers owned by p so a failure
// partway through exec releases them and joins any close errors with the cause.
func (p *removePlan) closeRemaining(tailIdx, streamIdx, segIdx int) error {
	var errs []error
	if tailIdx < len(p.closeTails) {
		errs = append(errs, closeDetached(p.closeTails[tailIdx:]))
	}
	for i := streamIdx; i < len(p.dropStreams); i++ {
		errs = append(errs, closeDetached(p.dropStreams[i].writers))
	}
	for i := segIdx; i < len(p.dropSegs); i++ {
		if tw, ok := p.dropSegs[i].writer.Get(); ok {
			if err := tw.w.Close(); err != nil {
				errs = append(errs, fmt.Errorf("close segment %s: %w", tw.path, diskerr.WriteFailed(err)))
			}
		}
	}
	return errors.Join(errs...)
}

// exec runs the file closes, evictions, and removals in p without holding
// s.mu. The caller holds s.syncing and must not hold s.mu.
func (p *removePlan) exec(s *Store) error {
	for i, tw := range p.closeTails {
		if err := tw.w.Close(); err != nil {
			primary := fmt.Errorf("close sealed tail segment %s of stream %d: %w", tw.path, tw.streamID, diskerr.WriteFailed(err))
			return s.failLockedErr(errors.Join(primary, p.closeRemaining(i+1, 0, 0)))
		}
	}
	for i := range p.dropStreams {
		op := &p.dropStreams[i]
		for j, tw := range op.writers {
			if err := tw.w.Close(); err != nil {
				primary := fmt.Errorf("remove the dropped stream %d: %w", op.st.id, diskerr.WriteFailed(err))
				return s.failLockedErr(errors.Join(primary, closeDetached(op.writers[j+1:]), p.closeRemaining(len(p.closeTails), i+1, 0)))
			}
		}
		if !op.dirExists {
			continue
		}
		if err := evictPaths(s, op.paths); err != nil {
			primary := fmt.Errorf("remove the dropped stream %d: %w", op.st.id, diskerr.WriteFailed(err))
			return s.failLockedErr(errors.Join(primary, p.closeRemaining(len(p.closeTails), i+1, 0)))
		}
		if err := s.gate.Run(func() error { return vfs.RemoveAll(s.fs, op.dir) }); err != nil {
			if streamDirMoved(s, op.st, op.dir, err) {
				op.skipped = true
				continue
			}
			primary := fmt.Errorf("remove the dropped stream %d: %w", op.st.id, diskerr.WriteFailed(err))
			return s.failLockedErr(errors.Join(primary, p.closeRemaining(len(p.closeTails), i+1, 0)))
		}
	}
	for i := range p.dropSegs {
		op := &p.dropSegs[i]
		if tw, ok := op.writer.Get(); ok {
			if err := tw.w.Close(); err != nil {
				primary := fmt.Errorf("remove the retired segment %s of stream %d: %w", op.filePath, op.st.id, diskerr.WriteFailed(err))
				return s.failLockedErr(errors.Join(primary, p.closeRemaining(len(p.closeTails), len(p.dropStreams), i+1)))
			}
		}
		for _, path := range op.paths {
			if err := s.files.Evict(path); err != nil {
				primary := fmt.Errorf("remove the retired segment %s of stream %d: %w", op.filePath, op.st.id, diskerr.WriteFailed(err))
				return s.failLockedErr(errors.Join(primary, p.closeRemaining(len(p.closeTails), len(p.dropStreams), i+1)))
			}
			if err := s.gate.Run(func() error { return s.fs.Remove(path) }); err != nil {
				if streamDirMoved(s, op.st, op.dir, err) {
					op.skipped = true
					break
				}
				primary := fmt.Errorf("remove the retired segment %s of stream %d: %w", op.filePath, op.st.id, diskerr.WriteFailed(err))
				return s.failLockedErr(errors.Join(primary, p.closeRemaining(len(p.closeTails), len(p.dropStreams), i+1)))
			}
		}
	}
	for i := range p.dropPrevs {
		op := &p.dropPrevs[i]
		if err := s.files.Evict(op.path); err != nil {
			return s.failLockedErr(fmt.Errorf("remove the file %s before the compaction of a segment of stream %d: %w", op.path, op.st.id, diskerr.WriteFailed(err)))
		}
		if err := s.gate.Run(func() error { return s.fs.Remove(op.path) }); err != nil {
			if streamDirMoved(s, op.st, op.dir, err) {
				op.skipped = true
				continue
			}
			return s.failLockedErr(fmt.Errorf("remove the file %s before the compaction of a segment of stream %d: %w", op.path, op.st.id, diskerr.WriteFailed(err)))
		}
	}
	return nil
}

// streamPaths collects the paths of every segment file currently tracked by st.
// The caller holds s.mu.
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

// evictPaths evicts each file path in paths from the Store's file pool group.
func evictPaths(s *Store, paths []string) error {
	for _, path := range paths {
		if err := s.files.Evict(path); err != nil {
			return err
		}
	}
	return nil
}

// Close syncs the Store, and closes its files, after any running Reclaim,
// Maintain, or Sync. After Close, every method that returns an error returns
// ErrClosed. When the Store is broken, Close closes the files, and returns the
// error that broke it.
func (s *Store) Close() (err error) {
	defer func() { s.reportIfBroken(err) }()
	s.lockReclaiming()
	defer s.unlockReclaiming()
	s.lockSyncing()
	defer s.unlockSyncing()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	// check breaks the Store with a close that failed for another store.
	err = s.check()
	s.mu.Unlock()
	if err == nil {
		err = syncStore(s)
	}
	s.mu.Lock()
	s.closed = true
	if cerr := s.files.Close(); cerr != nil {
		err = s.failCloseLocked(err, fmt.Errorf("close the segment files of the stream store in %s: %w", s.dir, diskerr.Corrupted(cerr)))
	}
	// The Pool can close a file of the Store for another store after the
	// check above, while the Store syncs.
	if cerr := s.closeFailed.Load(); cerr != nil {
		err = s.failCloseLocked(err, *cerr)
	}
	var toClose []detachedWriter
	for _, st := range s.all() {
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
	s.mu.Unlock()
	for _, tw := range toClose {
		if cerr := tw.w.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close segment %s: %w", tw.path, diskerr.WriteFailed(cerr)))
		}
	}
	return err
}
