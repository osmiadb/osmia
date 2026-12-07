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
// Reclaim holds the lock of the Store only to choose what it does and to
// change the segments; a compaction reads and writes without it. One Reclaim
// runs at a time.
func (s *Store) Reclaim(durableLSN, minOpenViewLSN logentry.LSN) error {
	s.reclaiming.Lock()
	defer s.reclaiming.Unlock()
	ready := func(lsn logentry.LSN) bool { return lsn <= durableLSN && lsn < minOpenViewLSN }
	jobs, err := s.remove(ready)
	if err != nil {
		return err
	}
	for _, job := range jobs {
		next, err := s.compact(job)
		if err := s.install(job, next, err); err != nil {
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
	first, end uint64
	file       segFile
	deleted    *bitmap.RoaringBitmap
	compacted  logentry.LSN
}

// remove removes what is ready to go, makes the removals durable, and
// returns the compactions that are ready, whose segments it marks.
func (s *Store) remove(ready func(logentry.LSN) bool) ([]compaction, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(); err != nil {
		return nil, err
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
			return nil, s.fail(fmt.Errorf("remove the dropped stream %d: %w", st.id, diskerr.WriteFailed(err)))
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
						return nil, s.fail(fmt.Errorf("remove the retired segment %s of stream %d: %w", seg.file.path, id, diskerr.WriteFailed(err)))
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
				if err := s.fs.Remove(seg.prev.path); err != nil {
					return nil, s.fail(fmt.Errorf("remove the file %s before the compaction of a segment of stream %d: %w", seg.prev.path, id, diskerr.WriteFailed(err)))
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
				deleted: st.deleted.CloneRange(seg.first, seg.end), compacted: seg.lastDelete,
			})
		}
		clear(st.segments[len(kept):])
		st.segments = kept
	}
	if removed {
		if err := s.sync(); err != nil {
			return nil, s.fail(fmt.Errorf("sync the stream store in %s: %w", s.dir, diskerr.WriteFailed(err)))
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
		if err := s.fs.Remove(f.path); err != nil {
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
	if err := vfs.RemoveAll(s.fs, st.dir); err != nil {
		return err
	}
	s.rootDirty = true
	return nil
}

// compact writes the next generation of the file of job without its deleted
// records: in a file with the suffix tmpSuffix, which it syncs, renames to
// its name, and makes durable with a sync of the directory. It runs without
// the lock of the Store.
func (s *Store) compact(job compaction) (*segFile, error) {
	next := &segFile{gen: job.file.gen + 1, compacted: job.compacted}
	next.path = filepath.Join(job.dir, segmentName(job.first, next.gen))
	tmp := next.path + tmpSuffix
	r, err := s.fs.Open(job.file.path)
	if err != nil {
		return nil, diskerr.Corrupted(err)
	}
	w, err := s.fs.Create(tmp)
	if err != nil {
		return nil, errors.Join(diskerr.WriteFailed(err), closeRead(r))
	}
	err = s.copyLive(job, r, w, next)
	if err == nil {
		err = diskerr.WriteFailed(w.Sync())
	}
	if cerr := w.Close(); err == nil {
		err = diskerr.WriteFailed(cerr)
	}
	if cerr := closeRead(r); err == nil {
		err = cerr
	}
	if err == nil {
		err = diskerr.WriteFailed(s.fs.Rename(tmp, next.path))
	}
	if err == nil {
		err = diskerr.WriteFailed(syncDir(s.fs, filepath.Dir(next.path)))
	}
	if err != nil {
		return nil, err
	}
	return next, nil
}

// copyLive writes to w the header of next, and the records of the file r of
// job whose positions are not deleted in job, in steps of readBufferSize
// bytes, and builds the sparse index of next.
func (s *Store) copyLive(job compaction, r, w vfs.File, next *segFile) error {
	buf := appendSegmentHeader(make([]byte, 0, readBufferSize), segmentHeader{end: job.end, compacted: job.compacted})
	next.size = 0
	flush := func() error {
		if _, err := w.WriteAt(buf, next.size); err != nil {
			return diskerr.WriteFailed(err)
		}
		next.size += int64(len(buf))
		buf = buf[:0]
		return nil
	}
	err := read(job.first, job.end, &job.file, r, false, func(pos uint64, event []byte) error {
		if job.deleted.Contains(pos) {
			return nil
		}
		size := recordSize(event)
		if len(buf) > 0 && int64(len(buf))+size > readBufferSize {
			if err := flush(); err != nil {
				return err
			}
		}
		next.addRecord(pos-job.first, next.size+int64(len(buf)))
		next.records++
		buf = appendRecord(buf, pos, event)
		return nil
	})
	if err != nil {
		return err
	}
	return flush()
}

// install makes next, the file that the compaction job wrote, the file of
// its segment, and keeps the file before it for the reads before its
// compacted LSN. A failed compaction err breaks the Store, unless an Append
// to the ID of the stream after its drop moved its directory during the
// compaction: the compaction of a dropped stream does not matter, and Reclaim
// and Cut remove what it wrote with the directory.
func (s *Store) install(job compaction, next *segFile, err error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cerr := s.check(); cerr != nil {
		return cerr
	}
	if job.st.dir != job.dir {
		return nil
	}
	if err != nil {
		return s.fail(fmt.Errorf("compact the segment %s of stream %d: %w", job.file.path, job.st.id, err))
	}
	testport.Scene(sceneSegmentCompacted)
	seg := job.seg
	seg.prev, seg.file = seg.file, next
	s.mayReclaim(next.compacted)
	if seg.compactable() {
		// Deletions during the compaction made the new file compactable.
		seg.compactLSN = seg.lastDelete
	}
	return nil
}
