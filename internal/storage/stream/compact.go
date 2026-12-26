package stream

import (
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Reclaim removes the file of each retired segment, the directory of each
// dropped stream, and the file of the generation before each compaction,
// whose LSN of retirement, drop, or compaction is durableLSN or before it,
// and before minOpenViewLSN. Then it compacts each compactable segment whose
// LSN is ready in the same way, and whose file a Sync made durable. durableLSN
// is the LSN of the durable root of the owner, and minOpenViewLSN the lowest
// LSN that a snapshot of the owner that is open can read, or a number after
// every LSN when no snapshot is open. The last segment of a stream that is
// not dropped stays as it is. Reclaim makes the removals and the new files
// durable.
//
// Reclaim holds mu to choose what it removes and compacts, to commit metadata
// changes, and to check that a stream directory has not moved. It runs file
// removals, directory syncs, and compaction open/create and rename/sync steps
// under syncing without mu, and copies and syncs the new compaction file
// without syncing or mu. One Reclaim or Maintain runs at a time.
func (s *Store) Reclaim(durableLSN, minOpenViewLSN logentry.LSN) (err error) {
	var reclaimed bool
	defer func() {
		s.reportIfBroken(err)
		if err == nil && reclaimed && s.live != nil && s.live.OnReclaim != nil {
			s.live.OnReclaim()
		}
	}()
	s.locks.lockReclaiming()
	defer s.locks.unlockReclaiming()
	_, reclaimed, err = s.reclaim(durableLSN, minOpenViewLSN)
	return err
}

// compaction is a segment that Reclaim compacts: the segment seg of the
// positions from first up to end of the stream st in the directory dir,
// whose file is file when Reclaim chose it, and the positions of the segment
// that were deleted then, the last deletion of which was at compacted. The
// compaction reads these copies, and not the segment, without the lock.
type compaction struct {
	st         *stream
	seg        *segment
	dir        string
	first, end logentry.StreamPos
	file       segFile
	deleted    *bitmap.RoaringBitmap
	compacted  logentry.LSN
	readyLSN   logentry.LSN
	compact50  bool
	erased     bool
}

// remove seals due tail segments, removes what is ready to go under syncing
// without mu, makes the removals durable, and returns the compactions that are
// ready.
func (s *Store) remove(ready func(logentry.LSN) bool, uptimeNow time.Duration) (jobs []compaction, sealed, removed bool, err error) {
	s.locks.lockSyncing()
	var stamps []SegStamp
	defer func() {
		s.locks.unlockSyncing()
		s.drainStamps(stamps)
	}()

	var (
		plan       removePlan
		checkErr   error
		toFail     error
		skipRem    bool
		noRemovals bool
	)
	s.locks.withMu(func() {
		checkErr, toFail = s.meta.checkState(s.disk.gate.Err(), s.disk.closeFailed.Load(), false)
		if checkErr != nil || toFail != nil {
			return
		}
		var closeTails []detachedWriter
		sealed, closeTails = s.meta.sealDueTails(s.live, uptimeNow)
		effectiveReady := s.meta.effectiveReady(ready)
		if !effectiveReady(s.meta.nextReclaim) {
			plan.closeTails = closeTails
			skipRem = true
			return
		}
		s.meta.nextReclaim = noReclaim
		plan = s.meta.fillRemovePlan(effectiveReady, closeTails)
		if !plan.hasRemovals() {
			jobs = s.meta.planCompactions(effectiveReady, uptimeNow)
			noRemovals = true
		}
	})
	if checkErr != nil {
		return nil, false, false, checkErr
	}
	if toFail != nil {
		return nil, false, false, s.disk.fail(toFail)
	}
	if skipRem {
		if err := s.disk.closeDetached(plan.closeTails); err != nil {
			return nil, sealed, false, s.disk.fail(err)
		}
		return nil, sealed, false, nil
	}
	if noRemovals {
		if err := s.disk.closeDetached(plan.closeTails); err != nil {
			return nil, sealed, false, s.disk.fail(err)
		}
		return jobs, sealed, false, nil
	}

	if err := s.disk.execRemove(&plan); err != nil {
		return nil, sealed, false, s.disk.fail(err)
	}

	s.locks.withMu(func() {
		checkErr, toFail = s.meta.checkState(s.disk.gate.Err(), s.disk.closeFailed.Load(), false)
		if checkErr != nil || toFail != nil {
			return
		}
		removed = s.meta.commitRemovePlan(&plan, &stamps)
		if removed {
			s.meta.refreshMaxSegmentBytes(s.segmentSize)
		}
		effectiveReady := s.meta.effectiveReady(ready)
		jobs = s.meta.planCompactions(effectiveReady, uptimeNow)
		s.stamps.enqueue(stamps)
	})
	if checkErr != nil {
		return nil, sealed, false, checkErr
	}
	if toFail != nil {
		return nil, sealed, false, s.disk.fail(toFail)
	}

	if removed {
		if err := s.syncStore(false); err != nil {
			return nil, sealed, false, err
		}
	}
	return jobs, sealed, removed, nil
}

func (m *storeMeta) effectiveReady(ready func(logentry.LSN) bool) func(logentry.LSN) bool {
	if held := m.holds.minLSN(); held != noReclaim {
		return func(lsn logentry.LSN) bool { return lsn < held && ready(lsn) }
	}
	return ready
}

// fillRemovePlan records ready dropped streams, retired segments, and
// previous-generation files to remove under syncing. Retired segments are
// removed from st.segments and seg.prev is cleared immediately under mu so
// concurrent reads cannot open unlinked files; dropped streams stay in
// m.dropped as removingDrop so locate skips them while Append still waits for
// RemoveAll. A failed removal breaks the Store, so nothing is rolled back.
func (m *storeMeta) fillRemovePlan(ready func(logentry.LSN) bool, closeTails []detachedWriter) removePlan {
	plan := removePlan{closeTails: closeTails}
	for idx, entry := range m.dropped {
		switch d := entry.(type) {
		case retainedDrop:
			st := d.st
			if !ready(st.dropLSN) || m.holds.hasStream(st) {
				m.mayReclaim(st.dropLSN)
				continue
			}
			op := dropStreamOp{
				st:        st,
				dir:       st.dir,
				dirExists: st.dirExists,
			}
			for _, seg := range st.segments {
				if seg.w != nil {
					op.writers = append(op.writers, detachedWriter{streamID: st.id, path: seg.file.path, w: seg.w})
					seg.w = nil
					seg.dirty = false
				}
			}
			if op.dirExists {
				op.paths = streamPaths(st)
			}
			plan.dropStreams = append(plan.dropStreams, op)
			m.dropped[idx] = removingDrop{dir: st.dir, dirExists: st.dirExists}
		case removingDrop:
		}
	}
	for _, id := range slices.Sorted(maps.Keys(m.streams)) {
		st := m.streams[id]
		kept := st.segments[:0]
		for i, seg := range st.segments {
			last := i == len(st.segments)-1
			canReclaim := !last || seg.sealed
			if canReclaim && seg.live == 0 {
				if !ready(seg.retired) || m.holds.hasSeg(seg) {
					m.mayReclaim(seg.retired)
				} else {
					op := removeSegOp{st: st, seg: seg, dir: st.dir, filePath: seg.file.path}
					if seg.w != nil {
						op.writer = opt.Some(detachedWriter{streamID: st.id, path: seg.file.path, w: seg.w})
						seg.w = nil
						seg.dirty = false
					}
					for _, f := range []*segFile{seg.prev, seg.file} {
						if f != nil {
							op.paths = append(op.paths, f.path)
						}
					}
					plan.dropSegs = append(plan.dropSegs, op)
					continue
				}
			}
			if seg.prev != nil {
				if !ready(seg.file.compacted) || m.holds.hasFile(seg.prev) {
					m.mayReclaim(seg.file.compacted)
				} else {
					plan.dropPrevs = append(plan.dropPrevs, removePrevOp{st: st, seg: seg, dir: st.dir, path: seg.prev.path})
					seg.prev = nil
				}
			}
			kept = append(kept, seg)
		}
		if len(kept) < len(st.segments) {
			clear(st.segments[len(kept):])
			st.segments = kept
		}
	}
	return plan
}

// commitRemovePlan deletes removingDrop entries from m.dropped, advances
// directory generations for completed removals, and records cleared erasure
// stamps. The caller holds syncing and mu.
func (m *storeMeta) commitRemovePlan(p *removePlan, stamps *[]SegStamp) bool {
	removed := false
	if len(p.dropStreams) > 0 {
		for _, op := range p.dropStreams {
			if op.dirExists {
				m.rootGen++
			}
			m.clearStreamStamps(op.st, stamps)
			removed = true
		}
		kept := m.dropped[:0]
		for _, entry := range m.dropped {
			switch entry.(type) {
			case retainedDrop:
				kept = append(kept, entry)
			case removingDrop:
			}
		}
		clear(m.dropped[len(kept):])
		m.dropped = kept
	}
	for _, op := range p.dropSegs {
		op.st.dirGen++
		m.clearSegmentStamps(op.st, op.seg, stamps)
		removed = true
	}
	for _, op := range p.dropPrevs {
		op.st.dirGen++
		removed = true
	}
	return removed
}

// planCompactions selects segments eligible for compaction or erasure rewrite
// and records nextReclaim for skipped ones. The caller holds mu.
func (m *storeMeta) planCompactions(ready func(logentry.LSN) bool, uptimeNow time.Duration) []compaction {
	var jobs []compaction
	for _, id := range slices.Sorted(maps.Keys(m.streams)) {
		st := m.streams[id]
		for i, seg := range st.segments {
			if seg.prev != nil {
				continue
			}
			last := i == len(st.segments)-1
			canReclaim := !last || seg.sealed
			if !canReclaim || seg.live == 0 || seg.live >= seg.file.records {
				if seg.deletedAt.IsSome() && seg.live < seg.file.records {
					m.mayReclaim(seg.eraseLSN)
				}
				continue
			}
			compact50 := seg.compactable()
			erased := seg.eraseDue(uptimeNow)
			if !compact50 && !erased {
				if seg.deletedAt.IsSome() {
					m.mayReclaim(seg.eraseLSN)
				}
				continue
			}
			readyLSN := seg.eraseLSN
			switch {
			case compact50 && erased:
				readyLSN = min(seg.compactLSN, seg.eraseLSN)
			case compact50:
				readyLSN = seg.compactLSN
			}
			if !ready(readyLSN) || seg.dirty {
				// A dirty file waits for the Sync before the next flush of
				// the owner, which calls Reclaim again.
				m.mayReclaim(readyLSN)
				continue
			}
			jobs = append(jobs, compaction{
				st: st, seg: seg, dir: st.dir, first: seg.first, end: seg.end, file: *seg.file,
				deleted: st.deleted.CloneRange(uint64(seg.first), uint64(seg.end)), compacted: seg.lastDelete,
				readyLSN: readyLSN, compact50: compact50, erased: erased,
			})
		}
	}
	return jobs
}

// compact writes the next generation of the file of job without its deleted
// records, and makes it the file of the segment. A name in the directory of
// a stream belongs to the stream that has the directory now: an Append to
// the ID of a dropped stream moves the directory of the dropped stream, and
// a new stream gets its name. So compact opens the file of job and creates
// the new file, with the suffix tmpSuffix, under syncing without mu, after
// checking under mu that job.st.dir is still job.dir. Then it releases syncing
// so Sync and moveDropped do not wait for the copy, copies the records, and
// syncs the new file. Then install acquires syncing, checks under mu that
// job.st.dir is still job.dir, renames the new file and syncs the directory
// without mu, and commits the new segFile under mu. When the directory moved,
// the compaction stops: the compaction of a dropped stream does not matter,
// and what it wrote stays in the moved directory, which Reclaim removes, or
// Cut removes or takes back.
func (s *Store) compact(job compaction) (skipped bool, err error) {
	if s.live != nil && s.live.Gate != nil {
		s.live.Gate.lock()
		defer s.live.Gate.unlock()
	}
	if err := s.checkRewriteRoom(job); err != nil {
		if errors.Is(err, errNoRoom) {
			return true, nil
		}
		return false, s.disk.fail(err)
	}
	next := &segFile{gen: job.file.gen + 1, compacted: job.compacted}
	r, w, err := s.openCompaction(job, next)
	if err != nil || w == nil {
		return false, err
	}
	err = s.copyLive(job, r.File(), w, next)
	if err != nil {
		err = s.disk.fail(fmt.Errorf("compact the segment %s of stream %d: %w", job.file.path, job.st.id, err))
	}
	if err == nil {
		err = diskerr.WriteFailed(s.disk.gate.Run(w.Sync))
	}
	if cerr := w.Close(); cerr != nil {
		err = errors.Join(err, diskerr.WriteFailed(cerr))
	}
	err = errors.Join(err, closeRead(&r))
	return false, s.install(job, next, err)
}

// openCompaction opens the file of job for reading and creates the file of
// next with the suffix tmpSuffix under syncing without holding mu during VFS
// calls. It returns no files when the directory of the stream is no longer
// job.dir. A failure breaks the Store.
func (s *Store) openCompaction(job compaction, next *segFile) (r filepool.Handle[vfs.File], w vfs.File, err error) {
	s.locks.lockSyncing()
	defer s.locks.unlockSyncing()
	var (
		checkErr error
		toFail   error
		moved    bool
	)
	s.locks.withMu(func() {
		checkErr, toFail = s.meta.checkState(s.disk.gate.Err(), s.disk.closeFailed.Load(), false)
		if checkErr != nil || toFail != nil {
			return
		}
		if job.st.dir != job.dir {
			moved = true
			return
		}
		next.path = filepath.Join(job.dir, segmentName(job.first, next.gen))
	})
	if checkErr != nil {
		return r, nil, checkErr
	}
	if toFail != nil {
		return r, nil, s.disk.fail(toFail)
	}
	if moved {
		return r, nil, nil
	}

	if r, err = s.disk.openRead(job.file.path); err != nil {
		return r, nil, s.disk.fail(fmt.Errorf("compact the segment %s of stream %d: %w", job.file.path, job.st.id, diskerr.Corrupted(err)))
	}
	tmp := next.path + tmpSuffix
	stepStarts(tmp, "compact")
	if err = s.disk.gate.Run(func() error {
		var cerr error
		w, cerr = s.disk.fs.Create(tmp)
		return cerr
	}); err != nil {
		cerr := closeRead(&r)
		return r, nil, s.disk.fail(fmt.Errorf("compact the segment %s of stream %d: %w", job.file.path, job.st.id, errors.Join(diskerr.WriteFailed(err), cerr)))
	}
	return r, w, nil
}

// copyLive writes to w the header of next, and the records of the file r of
// job whose positions are not deleted in job, in steps of readBufferSize
// bytes, and builds the sparse index of next.
func (s *Store) copyLive(job compaction, r, w vfs.File, next *segFile) error {
	buf := appendSegmentHeader(make([]byte, 0, readBufferSize), segmentHeader{end: job.end, compacted: job.compacted})
	next.size = 0
	flush := func() error {
		if err := s.disk.gate.Run(func() error {
			_, werr := w.WriteAt(buf, next.size)
			return werr
		}); err != nil {
			return diskerr.WriteFailed(err)
		}
		next.size += int64(len(buf))
		buf = buf[:0]
		return nil
	}
	err := read(job.first, job.end, &job.file, r, false, func(pos logentry.StreamPos, event []byte) error {
		if job.deleted.Contains(uint64(pos)) {
			return nil
		}
		size := recordSize(event)
		if len(buf) > 0 && int64(len(buf))+size > readBufferSize {
			if err := flush(); err != nil {
				return err
			}
		}
		next.addRecord(uint64(pos-job.first), next.size+int64(len(buf)))
		next.records++
		buf = appendRecord(buf, pos, event)
		return nil
	})
	if err != nil {
		return err
	}
	return flush()
}

// install renames next, the file that the compaction job wrote, to its name,
// makes the name durable, and makes next the file of its segment, which
// keeps the file before it for the reads before the compacted LSN. It runs the
// rename and directory sync under syncing without mu, and checks and commits
// segment metadata under mu. Because moveDropped also holds syncing, job.st.dir
// cannot move after the initial check. A failure of the compaction err, of the
// rename, or of the sync breaks the Store.
func (s *Store) install(job compaction, next *segFile, err error) error {
	var stamps []SegStamp
	s.locks.lockSyncing()
	defer func() {
		s.locks.unlockSyncing()
		s.drainStamps(stamps)
	}()

	var (
		checkErr error
		toFail   error
		moved    bool
	)
	s.locks.withMu(func() {
		checkErr, toFail = s.meta.checkState(s.disk.gate.Err(), s.disk.closeFailed.Load(), false)
		if checkErr != nil || toFail != nil {
			return
		}
		if err == nil && job.st.dir != job.dir {
			moved = true
		}
	})
	if checkErr != nil {
		return checkErr
	}
	if toFail != nil {
		return s.disk.fail(toFail)
	}
	if moved {
		return nil
	}

	if err == nil {
		err = diskerr.WriteFailed(s.disk.gate.Run(func() error { return s.disk.fs.Rename(next.path+tmpSuffix, next.path) }))
	}
	if err == nil {
		err = diskerr.WriteFailed(s.disk.gate.Run(func() error { return s.disk.syncDir(job.dir) }))
	}
	if err != nil {
		return s.disk.fail(fmt.Errorf("compact the segment %s of stream %d: %w", job.file.path, job.st.id, err))
	}

	s.locks.withMu(func() {
		checkErr, toFail = s.meta.checkState(s.disk.gate.Err(), s.disk.closeFailed.Load(), false)
		if checkErr != nil || toFail != nil {
			return
		}
		if job.compact50 {
			testport.Scene(sceneSegmentCompacted)
		}
		if job.erased {
			testport.Scene(sceneSegmentErased)
		}
		seg := job.seg
		seg.prev, seg.file = seg.file, next
		if seg.live == next.records && seg.deletedAt.IsSome() {
			seg.deletedAt = opt.None[time.Duration]()
			seg.eraseLSN = 0
			stamps = append(stamps, SegStamp{Stream: job.st.id, First: seg.first})
		}
		s.meta.refreshMaxSegmentBytes(s.segmentSize)
		s.meta.mayReclaim(next.compacted)
		if seg.compactable() {
			// Deletions during the compaction made the new file compactable.
			seg.compactLSN = seg.lastDelete
		}
		s.stamps.enqueue(stamps)
	})
	if checkErr != nil {
		return checkErr
	}
	if toFail != nil {
		return s.disk.fail(toFail)
	}
	return nil
}
