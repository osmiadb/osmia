package stream

import (
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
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
	defer func() { s.reportIfBroken(err) }()
	s.reclaiming.Lock()
	defer s.reclaiming.Unlock()
	ready := func(lsn logentry.LSN) bool { return lsn <= durableLSN && lsn < minOpenViewLSN }
	jobs, err := s.remove(ready)
	if err != nil {
		return err
	}
	for _, job := range jobs {
		if err := s.compact(job); err != nil {
			return err
		}
	}
	return nil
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
}

// remove removes what is ready to go, makes the removals durable, and
// returns the compactions that are ready.
func (s *Store) remove(ready func(logentry.LSN) bool) ([]compaction, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(); err != nil {
		return nil, err
	}
	if held := s.minHold(); held != noReclaim {
		readyNow := ready
		ready = func(lsn logentry.LSN) bool { return lsn < held && readyNow(lsn) }
	}
	if !ready(s.nextReclaim) {
		return nil, nil
	}
	s.nextReclaim = noReclaim
	removed := false
	dropped := s.dropped[:0]
	for _, st := range s.dropped {
		if !ready(st.dropLSN) {
			s.mayReclaim(st.dropLSN)
			dropped = append(dropped, st)
			continue
		}
		if err := s.removeStream(st); err != nil {
			return nil, s.failLocked(fmt.Errorf("remove the dropped stream %d: %w", st.id, diskerr.WriteFailed(err)))
		}
		removed = true
	}
	clear(s.dropped[len(dropped):])
	s.dropped = dropped
	var jobs []compaction
	for _, id := range slices.Sorted(maps.Keys(s.streams)) {
		st := s.streams[id]
		kept := st.segments[:0]
		for i, seg := range st.segments {
			last := i == len(st.segments)-1
			if !last && seg.live == 0 {
				if !ready(seg.retired) {
					s.mayReclaim(seg.retired)
				} else {
					if err := s.removeSegment(st, seg); err != nil {
						return nil, s.failLocked(fmt.Errorf("remove the retired segment %s of stream %d: %w", seg.file.path, id, diskerr.WriteFailed(err)))
					}
					removed = true
					continue
				}
			}
			kept = append(kept, seg)
			if seg.prev != nil {
				if !ready(seg.file.compacted) {
					s.mayReclaim(seg.file.compacted)
					continue
				}
				if err := s.evictRemove(seg.prev.path); err != nil {
					return nil, s.failLocked(fmt.Errorf("remove the file %s before the compaction of a segment of stream %d: %w", seg.prev.path, id, diskerr.WriteFailed(err)))
				}
				seg.prev = nil
				st.dirDirty, removed = true, true
			}
			if last || !seg.compactable() {
				continue
			}
			if !ready(seg.compactLSN) || seg.dirty {
				// A dirty file waits for the Sync before the next flush of
				// the owner, which calls Reclaim again.
				s.mayReclaim(seg.compactLSN)
				continue
			}
			jobs = append(jobs, compaction{
				st: st, seg: seg, dir: st.dir, first: seg.first, end: seg.end, file: *seg.file,
				deleted: st.deleted.CloneRange(uint64(seg.first), uint64(seg.end)), compacted: seg.lastDelete,
			})
		}
		clear(st.segments[len(kept):])
		st.segments = kept
	}
	if removed {
		s.refreshMaxSegmentBytesLocked()
		if err := s.sync(); err != nil {
			return nil, s.failLocked(fmt.Errorf("sync the stream store in %s: %w", s.dir, diskerr.WriteFailed(err)))
		}
	}
	return jobs, nil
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
func (s *Store) compact(job compaction) error {
	next := &segFile{gen: job.file.gen + 1, compacted: job.compacted}
	r, w, err := s.openCompaction(job, next)
	if err != nil || w == nil {
		return err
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
	return s.install(job, next, err)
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
	s.mu.Lock()
	defer s.mu.Unlock()
	if cerr := s.check(); cerr != nil {
		return cerr
	}
	if err == nil && job.st.dir != job.dir {
		return nil
	}
	if err == nil {
		err = diskerr.WriteFailed(s.gate.Run(func() error { return s.fs.Rename(next.path+tmpSuffix, next.path) }))
	}
	if err == nil {
		err = diskerr.WriteFailed(s.gate.Run(func() error { return syncDir(s.fs, job.dir) }))
	}
	if err != nil {
		return s.failLocked(fmt.Errorf("compact the segment %s of stream %d: %w", job.file.path, job.st.id, err))
	}
	testport.Scene(sceneSegmentCompacted)
	seg := job.seg
	seg.prev, seg.file = seg.file, next
	s.refreshMaxSegmentBytesLocked()
	s.mayReclaim(next.compacted)
	if seg.compactable() {
		// Deletions during the compaction made the new file compactable.
		seg.compactLSN = seg.lastDelete
	}
	return nil
}
