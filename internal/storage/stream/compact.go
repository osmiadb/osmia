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
// Reclaim holds the lock of the Store to choose what it does, to change the
// segments, and to open, create, and rename the files of a compaction; a
// compaction reads and writes the records without it. One Reclaim runs at a
// time.
func (s *Store) Reclaim(durableLSN, minOpenViewLSN logentry.LSN) (err error) {
	var reclaimed bool
	defer func() {
		s.reportIfBroken(err)
		if err == nil && reclaimed && s.live != nil && s.live.OnReclaim != nil {
			s.live.OnReclaim()
		}
	}()
	s.reclaiming.Lock()
	defer s.reclaiming.Unlock()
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

// remove seals due tail segments, removes what is ready to go, makes the
// removals durable, and returns the compactions that are ready.
func (s *Store) remove(ready func(logentry.LSN) bool, uptimeNow time.Duration) (jobs []compaction, sealed, removed bool, err error) {
	var stamps []SegStamp
	s.mu.Lock()
	if err := s.check(); err != nil {
		s.mu.Unlock()
		return nil, false, false, err
	}
	sealed, err = s.sealDueTailsLocked(uptimeNow)
	if err != nil {
		s.mu.Unlock()
		return nil, false, false, err
	}
	if held := s.holds.minLSN(); held != noReclaim {
		readyNow := ready
		ready = func(lsn logentry.LSN) bool { return lsn < held && readyNow(lsn) }
	}
	if !ready(s.nextReclaim) {
		s.mu.Unlock()
		return nil, sealed, false, nil
	}
	s.nextReclaim = noReclaim
	dropped := s.dropped[:0]
	for _, st := range s.dropped {
		if !ready(st.dropLSN) || s.holds.hasStream(st) {
			s.mayReclaim(st.dropLSN)
			dropped = append(dropped, st)
			continue
		}
		if err := s.removeStream(st); err != nil {
			s.mu.Unlock()
			return nil, sealed, false, s.failLockedErr(fmt.Errorf("remove the dropped stream %d: %w", st.id, diskerr.WriteFailed(err)))
		}
		s.clearStreamStampsLocked(st, &stamps)
		removed = true
	}
	clear(s.dropped[len(dropped):])
	s.dropped = dropped
	for _, id := range slices.Sorted(maps.Keys(s.streams)) {
		st := s.streams[id]
		kept := st.segments[:0]
		for i, seg := range st.segments {
			last := i == len(st.segments)-1
			canReclaim := !last || seg.sealed
			if canReclaim && seg.live == 0 {
				if !ready(seg.retired) || s.holds.hasSeg(seg) {
					s.mayReclaim(seg.retired)
				} else {
					if err := s.removeSegment(st, seg); err != nil {
						s.mu.Unlock()
						return nil, sealed, false, s.failLockedErr(fmt.Errorf("remove the retired segment %s of stream %d: %w", seg.file.path, id, diskerr.WriteFailed(err)))
					}
					s.clearSegmentStampsLocked(st, seg, &stamps)
					removed = true
					continue
				}
			}
			kept = append(kept, seg)
			if seg.prev != nil {
				if !ready(seg.file.compacted) || s.holds.hasFile(seg.prev) {
					s.mayReclaim(seg.file.compacted)
					continue
				}
				if err := s.evictRemove(seg.prev.path); err != nil {
					s.mu.Unlock()
					return nil, sealed, false, s.failLockedErr(fmt.Errorf("remove the file %s before the compaction of a segment of stream %d: %w", seg.prev.path, id, diskerr.WriteFailed(err)))
				}
				seg.prev = nil
				st.dirDirty, removed = true, true
			}
			if !canReclaim || seg.live == 0 || seg.live >= seg.file.records {
				if seg.deletedAt.IsSome() && seg.live < seg.file.records {
					s.mayReclaim(seg.eraseLSN)
				}
				continue
			}
			compact50 := seg.compactable()
			erased := seg.eraseDue(uptimeNow)
			if !compact50 && !erased {
				if seg.deletedAt.IsSome() {
					s.mayReclaim(seg.eraseLSN)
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
				s.mayReclaim(readyLSN)
				continue
			}
			jobs = append(jobs, compaction{
				st: st, seg: seg, dir: st.dir, first: seg.first, end: seg.end, file: *seg.file,
				deleted: st.deleted.CloneRange(uint64(seg.first), uint64(seg.end)), compacted: seg.lastDelete,
				readyLSN: readyLSN, compact50: compact50, erased: erased,
			})
		}
		clear(st.segments[len(kept):])
		st.segments = kept
	}
	if removed {
		s.refreshMaxSegmentBytesLocked()
		if err := s.sync(); err != nil {
			err = s.failLocked(fmt.Errorf("sync the stream store in %s: %w", s.dir, diskerr.WriteFailed(err)))
			s.mu.Unlock()
			return nil, sealed, false, err
		}
	}
	s.stamps.enqueue(stamps)
	s.mu.Unlock()
	s.drainStamps(stamps)
	return jobs, sealed, removed, nil
}

func (s *Store) failLockedErr(err error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.failLocked(err)
}

// removeSegment closes the files of seg, a segment of st, and removes them.
func (s *Store) removeSegment(st *stream, seg *segment) error {
	if seg.w != nil {
		if err := seg.w.Close(); err != nil {
			return err
		}
		seg.w = nil
	}
	for _, f := range []*segFile{seg.prev, seg.file} {
		if f == nil {
			continue
		}
		if err := s.evictRemove(f.path); err != nil {
			return err
		}
	}
	st.dirDirty = true
	return nil
}

// removeStream closes the files of st, and removes its directory.
func (s *Store) removeStream(st *stream) error {
	for _, seg := range st.segments {
		if seg.w != nil {
			if err := seg.w.Close(); err != nil {
				return err
			}
			seg.w = nil
		}
	}
	if !st.dirExists {
		return nil
	}
	if err := s.evictStream(st); err != nil {
		return err
	}
	if err := s.gate.Run(func() error { return vfs.RemoveAll(s.fs, st.dir) }); err != nil {
		return err
	}
	s.rootDirty = true
	return nil
}

// evictRemove evicts the segment file at path from the files of the Store,
// so that it closes when the reads that use it end, and removes it.
func (s *Store) evictRemove(path string) error {
	if err := s.files.Evict(path); err != nil {
		return err
	}
	return s.gate.Run(func() error { return s.fs.Remove(path) })
}

// evictStream evicts the segment files of st from the files of the Store,
// before its directory moves or goes.
func (s *Store) evictStream(st *stream) error {
	for _, seg := range st.segments {
		for _, f := range []*segFile{seg.prev, seg.file} {
			if f == nil {
				continue
			}
			if err := s.files.Evict(f.path); err != nil {
				return err
			}
		}
	}
	return nil
}

// compact writes the next generation of the file of job without its deleted
// records, and makes it the file of the segment. A name in the directory of
// a stream belongs to the stream that has the directory now: an Append to
// the ID of a dropped stream moves the directory of the dropped stream, and
// a new stream gets its name. So compact opens the file of job and creates
// the new file, with the suffix tmpSuffix, under the lock, and only while
// the directory of the stream is job.dir. Then it copies the records and
// syncs the new file through the open files, without the lock. Then install
// renames the new file to its name under the lock, again only while the
// directory is job.dir. When the directory moved, the compaction stops: the
// compaction of a dropped stream does not matter, and what it wrote stays in
// the moved directory, which Reclaim removes, or Cut removes or takes back.
func (s *Store) compact(job compaction) (skipped bool, err error) {
	if s.live != nil && s.live.Gate != nil {
		s.live.Gate.lock()
		defer s.live.Gate.unlock()
	}
	if err := s.checkRewriteRoom(job); err != nil {
		if errors.Is(err, errNoRoom) {
			return true, nil
		}
		return false, s.failLockedErr(err)
	}
	next := &segFile{gen: job.file.gen + 1, compacted: job.compacted}
	r, w, err := s.openCompaction(job, next)
	if err != nil || w == nil {
		return false, err
	}
	err = s.copyLive(job, r.File(), w, next)
	if err != nil {
		s.mu.Lock()
		err = s.failLocked(fmt.Errorf("compact the segment %s of stream %d: %w", job.file.path, job.st.id, err))
		s.mu.Unlock()
	}
	if err == nil {
		err = diskerr.WriteFailed(s.gate.Run(w.Sync))
	}
	if cerr := w.Close(); cerr != nil {
		err = errors.Join(err, diskerr.WriteFailed(cerr))
	}
	err = errors.Join(err, closeRead(&r))
	return false, s.install(job, next, err)
}

// openCompaction opens the file of job for reading and creates the file of
// next with the suffix tmpSuffix, under the lock. It returns no files when
// the directory of the stream is no longer job.dir. A failure breaks the
// Store.
func (s *Store) openCompaction(job compaction, next *segFile) (r filepool.Handle[vfs.File], w vfs.File, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(); err != nil {
		return r, nil, err
	}
	if job.st.dir != job.dir {
		return r, nil, nil
	}
	next.path = filepath.Join(job.dir, segmentName(job.first, next.gen))
	if r, err = s.files.Open(job.file.path); err != nil {
		return r, nil, s.failLocked(fmt.Errorf("compact the segment %s of stream %d: %w", job.file.path, job.st.id, diskerr.Corrupted(err)))
	}
	tmp := next.path + tmpSuffix
	stepStarts(tmp, "compact")
	if err = s.gate.Run(func() error {
		var cerr error
		w, cerr = s.fs.Create(tmp)
		return cerr
	}); err != nil {
		return r, nil, s.failLocked(fmt.Errorf("compact the segment %s of stream %d: %w", job.file.path, job.st.id, errors.Join(diskerr.WriteFailed(err), closeRead(&r))))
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
		if err := s.gate.Run(func() error {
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
// keeps the file before it for the reads before the compacted LSN. It does
// this under the lock, and only while the directory of the stream is
// job.dir. A failure of the compaction err, of the rename, or of the sync
// breaks the Store.
func (s *Store) install(job compaction, next *segFile, err error) error {
	var stamps []SegStamp
	s.mu.Lock()
	if cerr := s.check(); cerr != nil {
		s.mu.Unlock()
		return cerr
	}
	if err == nil && job.st.dir != job.dir {
		s.mu.Unlock()
		return nil
	}
	if err == nil {
		err = diskerr.WriteFailed(s.gate.Run(func() error { return s.fs.Rename(next.path+tmpSuffix, next.path) }))
	}
	if err == nil {
		err = diskerr.WriteFailed(s.gate.Run(func() error { return syncDir(s.fs, job.dir) }))
	}
	if err != nil {
		err = s.failLocked(fmt.Errorf("compact the segment %s of stream %d: %w", job.file.path, job.st.id, err))
		s.mu.Unlock()
		return err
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
	s.refreshMaxSegmentBytesLocked()
	s.mayReclaim(next.compacted)
	if seg.compactable() {
		// Deletions during the compaction made the new file compactable.
		seg.compactLSN = seg.lastDelete
	}
	s.stamps.enqueue(stamps)
	s.mu.Unlock()
	s.drainStamps(stamps)
	return nil
}
