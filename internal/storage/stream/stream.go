// Package stream is the Stream layer. It keeps the events of each stream in
// append-only segment files on an internal/environment/vfs FS.
//
// The data in the directory of a Store has this shape:
//
//	<dir>/<stream>/<first>.seg
//
// <stream> is the ID of a stream, and <first> is the position of the first
// event of the segment. Both are decimal numbers of 20 digits, so that the
// names sort in the order of the numbers. The positions of a stream start at
// 0, and each event gets the position after the one before it. The end of a
// stream is the position after its last event. A segment holds the events of
// the positions from its first one, one after another. Only the last segment
// of a stream gets new events, and a segment ends when the next event does
// not fit in its size.
//
// A segment is a list of records, one for each event:
//
//	length   8 bytes, big endian: the length of the event
//	checksum 4 bytes, big endian: the CRC-32C of length and the event
//	event    the bytes of the event
//
// # Reads by position
//
// The Store keeps, for each segment, a sparse index of its records: the
// index and the offset of the first record that starts at or after each
// 4 KiB of the segment. Open and Append build it, so it costs at most 8 bytes
// for each 4 KiB of a segment. ReadPosition finds the segment of a position
// by a binary search of the segments, then the nearest entry of the index
// before the record, and reads at most 4 KiB of records from there, without
// a lock of the Store held during the read.
//
// # Deletion and retirement
//
// Delete deletes positions of a stream, or drops the whole stream, at the
// LSN of the entry of the owner that deletes them. The bytes of a deleted
// event stay in their segment, because a snapshot of the owner at an
// earlier LSN can still read them. The Store keeps the deleted positions of
// each stream as runs (Positions), and the number of the positions of each
// segment that are not deleted. A segment whose positions are all deleted is
// retired at the LSN of the deletion that deleted its last position. The
// last segment of a stream is never retired, because it gets the next
// events.
//
// Reclaim removes the file of each retired segment, and the directory of
// each dropped stream, once two things hold: the durable root of the owner
// is at the LSN of the retirement or after it, so a start never needs the
// file again, and no snapshot of the owner reads the state before that LSN.
// Segments retire in any order, and Reclaim removes them in any order.
//
// A drop frees the ID of the stream at once: the stream then has no
// position, as a stream that never got an event, whether or not Reclaim
// removed its files yet, so the answers of the Store do not depend on when
// Reclaim ran. The owner never appends to the ID of a dropped stream again,
// but when it does, the Store moves the directory of the dropped stream that
// it still keeps to <stream>.<drop LSN>, so that the new stream and the
// dropped one share no file, and a read at an LSN before the drop still
// reads the dropped one. Cut removes such a directory when the root is at
// the drop or after it, and moves it back otherwise.
//
// # Durability and the root
//
// A write to a segment is durable only after Sync. The Store keeps no record
// of what is durable. The owner keeps, in the root of its durable state, the
// end and the deleted positions of each stream (StreamRoot). Before Open, it
// calls Cut with those roots, and Cut makes the files hold exactly what the
// roots name: it removes what a crash left after an end, and the segments
// that retired before the crash. A position that the root does not name as
// deleted must be in a segment.
//
// The errors of the disk have a mark: a write, a sync, or a removal that
// fails has diskerr.ErrWriteFailed, and a segment that the Store cannot read
// correctly has diskerr.ErrDataCorrupted. A read with an I/O error, a
// checksum that does not match, and a segment that does not hold whole
// events are corrupted data.
package stream

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// DefaultSegmentSize is the size at which a segment ends, when Options does
// not give one.
const DefaultSegmentSize = 64 << 20

// smallSegmentSize is the size at which a segment ends, when Options does
// not set it, with the small thresholds of the test-only build.
const smallSegmentSize = 1 << 10

// maxSegmentSize is the largest SegmentSize: the offset of each record that
// starts in a segment then fits in the 32 bits of an entry of the sparse
// index.
const maxSegmentSize = 1 << 31

// sceneSegmentStarted is the scene of a new segment of a stream that starts
// because the next event does not fit in the last segment.
const sceneSegmentStarted = "stream_segment_started"

// Options are the options of a Store.
type Options struct {
	// SegmentSize is the size in bytes at which a segment ends and the next
	// segment starts. An event is never split, so a segment that holds one
	// event can be larger. 0 means DefaultSegmentSize. It is at most 2 GiB.
	SegmentSize int64
}

// StreamRoot is what the root of the durable state of the owner names of
// one stream: its end, and its deleted positions, which are all before the
// end.
type StreamRoot struct {
	End     uint64
	Deleted Positions
}

// ErrClosed is the error of a Store after Close.
var ErrClosed = errors.New("the stream store is closed")

// ErrNotFound is in the chain of the error of ReadPosition for a position
// that the stream does not hold: a position at its end or after it, a
// deleted position whose segment Reclaim removed, or a position of a stream
// that the Store does not have.
var ErrNotFound = errors.New("the stream store does not hold the position")

// headerSize is the size of the length and the checksum of a record.
const headerSize = 12

// readBufferSize is the size of the buffer that reads a segment.
const readBufferSize = 64 << 10

// segmentSuffix ends the name of each segment file.
const segmentSuffix = ".seg"

// crcTable is the table of CRC-32C.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Store is the Stream layer in one directory. Its methods are safe for
// concurrent use: one method runs at a time, and a method waits for the one
// that runs, except the reads of ReadPosition, which run without the lock.
// So a Sync can run on another goroutine than the Appends.
//
// When a write, a sync, or a removal fails, the Store breaks, because the
// files can then hold a part of the change. Every later method returns the
// error that broke it.
type Store struct {
	fs          vfs.FS
	dir         string
	segmentSize int64

	// mu guards the fields below.
	mu sync.Mutex
	// streams holds the streams that have a position and that Delete did
	// not drop.
	streams map[uint64]*stream
	// dropped holds the streams that Delete dropped and that Reclaim did
	// not remove yet, in the order of their drops.
	dropped []*stream
	// rootDirty says that a stream directory was made or removed since the
	// last Sync.
	rootDirty bool
	// nextReclaim is the lowest LSN of retirement or drop of a segment or a
	// stream that Reclaim can remove, or noReclaim when there is none. So
	// Reclaim returns at once while it is not ready.
	nextReclaim logentry.LSN
	closed      bool
	broken      error
}

// noReclaim is the nextReclaim of a Store with nothing to remove.
const noReclaim = logentry.LSN(math.MaxUint64)

// mayReclaim notes that Reclaim can remove something at lsn.
func (s *Store) mayReclaim(lsn logentry.LSN) { s.nextReclaim = min(s.nextReclaim, lsn) }

// stream is one stream of a Store.
type stream struct {
	id  uint64
	dir string
	// end is the position after the last event.
	end uint64
	// deleted holds the deleted positions.
	deleted Positions
	// segments holds the segments in the order of their positions. A range
	// of positions between two segments has no segment, because Reclaim
	// removed its segments, and all of its positions are deleted.
	segments []*segment
	// dropLSN is the LSN at which Delete dropped the stream, when the
	// stream is in Store.dropped.
	dropLSN logentry.LSN
	// dirExists says that the directory of the stream exists.
	dirExists bool
	// dirDirty says that a segment was made or removed since the last Sync.
	dirDirty bool
}

// segment is one segment file of a stream.
type segment struct {
	path  string
	first uint64
	count uint64
	// size is the size of the file: the records of its count events.
	size int64
	// marks is the sparse index of the records.
	marks []mark
	// live is the number of its positions that are not deleted, and
	// retired the LSN at which live became 0.
	live    uint64
	retired logentry.LSN
	// file is open for writing, or nil. Only the last segment and the
	// segments that wait for Sync are open.
	file vfs.File
	// dirty says that the file changed since the last Sync.
	dirty bool
}

// markEvery is the distance in bytes between the entries of the sparse
// index of a segment.
const markEvery = 4 << 10

// mark is one entry of the sparse index of a segment: the record with the
// index index in the segment starts at offset, and no record between the
// mark before it and this one starts markEvery bytes or more after that
// mark.
type mark struct {
	index, offset uint32
}

// addRecord adds the record of the index index that starts at offset to the
// sparse index of seg.
func (seg *segment) addRecord(index uint64, offset int64) {
	if n := len(seg.marks); n > 0 && offset < int64(seg.marks[n-1].offset)+markEvery {
		return
	}
	seg.marks = append(seg.marks, mark{index: uint32(index), offset: uint32(offset)})
}

// holds reports whether pos is one of the positions of seg.
func (seg *segment) holds(pos uint64) bool { return pos >= seg.first && pos-seg.first < seg.count }

// lastSegment returns the last segment of st, or nil.
func (st *stream) lastSegment() *segment {
	if len(st.segments) == 0 {
		return nil
	}
	return st.segments[len(st.segments)-1]
}

// segmentOf returns the index of the segment of st that holds pos, or -1.
func (st *stream) segmentOf(pos uint64) int {
	i := sort.Search(len(st.segments), func(i int) bool { return st.segments[i].first > pos }) - 1
	if i < 0 || !st.segments[i].holds(pos) {
		return -1
	}
	return i
}

// Open opens the Store in the directory dir on fsys, and makes the directory
// when it does not exist. roots names the end and the deleted positions of
// each stream, as Cut cut the files back to them. Open reads every segment,
// and fails when a segment does not hold whole events with good checksums,
// when a directory is not a stream of roots, or when a position before the
// end of a stream that roots does not name as deleted is in no segment.
func Open(fsys vfs.FS, dir string, roots map[uint64]StreamRoot, opts Options) (*Store, error) {
	s := &Store{fs: fsys, dir: dir, segmentSize: opts.SegmentSize, streams: map[uint64]*stream{}, nextReclaim: noReclaim}
	if s.segmentSize <= 0 {
		s.segmentSize = testport.Threshold(DefaultSegmentSize, smallSegmentSize)
	}
	if s.segmentSize > maxSegmentSize {
		return nil, fmt.Errorf("open the stream store in %s: the segment size %d is more than %d", dir, s.segmentSize, int64(maxSegmentSize))
	}
	if err := makeDir(fsys, dir); err != nil {
		return nil, fmt.Errorf("open the stream store in %s: %w", dir, err)
	}
	names, err := fsys.List(dir)
	if err != nil {
		return nil, fmt.Errorf("open the stream store in %s: %w", dir, diskerr.Corrupted(err))
	}
	for _, name := range names {
		id, ok := parseNumber(name)
		if !ok {
			return nil, fmt.Errorf("open the stream store in %s: %w", dir, diskerr.Corrupted(fmt.Errorf("the name %q is not the ID of a stream", name)))
		}
		root, ok := roots[id]
		if !ok || root.End == 0 {
			return nil, fmt.Errorf("open the stream store in %s: %w", dir, diskerr.Corrupted(fmt.Errorf("the stream %d has a directory, and the root names no event of it", id)))
		}
		st, err := s.load(id, filepath.Join(dir, name), root)
		if err != nil {
			return nil, fmt.Errorf("open the stream store in %s: %w", dir, err)
		}
		s.streams[id] = st
		for i, seg := range st.segments {
			if seg.live == 0 && i < len(st.segments)-1 {
				s.mayReclaim(seg.retired)
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(roots)) {
		root := roots[id]
		if _, ok := s.streams[id]; ok || root.End == 0 {
			continue
		}
		if err := checkGap(id, root, 0, root.End); err != nil {
			return nil, fmt.Errorf("open the stream store in %s: %w", dir, err)
		}
		s.streams[id] = &stream{id: id, dir: filepath.Join(dir, formatNumber(id)), end: root.End, deleted: root.Deleted.Clone()}
	}
	return s, nil
}

// load reads the segments of the stream id in the directory path, whose
// root is root.
func (s *Store) load(id uint64, path string, root StreamRoot) (*stream, error) {
	st := &stream{id: id, dir: path, dirExists: true, end: root.End, deleted: root.Deleted.Clone()}
	names, err := s.fs.List(path)
	if err != nil {
		return nil, diskerr.Corrupted(err)
	}
	var next uint64
	for _, name := range names {
		first, ok := parseSegmentName(name)
		if !ok {
			return nil, diskerr.Corrupted(fmt.Errorf("stream %d has the file %q, which is not a segment", id, name))
		}
		if first < next {
			return nil, diskerr.Corrupted(fmt.Errorf("segment %s of stream %d starts at position %d, and the segment before it ends at position %d", name, id, first, next))
		}
		if err := checkGap(id, root, next, first); err != nil {
			return nil, err
		}
		seg := &segment{path: filepath.Join(path, name), first: first}
		info, err := s.fs.Stat(seg.path)
		if err != nil {
			return nil, diskerr.Corrupted(err)
		}
		seg.size = info.Size()
		if seg.count, err = s.read(seg, true, func(uint64, []byte) error { return nil }); err != nil {
			return nil, err
		}
		if seg.count > root.End-first || first >= root.End {
			return nil, diskerr.Corrupted(fmt.Errorf("segment %s of stream %d holds %d events from position %d, after the end %d of the stream", name, id, seg.count, first, root.End))
		}
		seg.live = seg.count - root.Deleted.CountIn(first, first+seg.count)
		st.segments = append(st.segments, seg)
		next = first + seg.count
	}
	if err := checkGap(id, root, next, root.End); err != nil {
		return nil, err
	}
	return st, nil
}

// checkGap fails, with ErrMissingData, when a position of the stream id
// from lo up to hi, which no segment holds, is not deleted in root.
func checkGap(id uint64, root StreamRoot, lo, hi uint64) error {
	if lo >= hi || root.Deleted.CountIn(lo, hi) == hi-lo {
		return nil
	}
	return diskerr.Corrupted(fmt.Errorf("stream %d: %w: no segment holds the positions from %d up to %d, and some of them are not deleted", id, ErrMissingData, lo, hi))
}

// Streams returns the IDs of the streams that have at least one position
// and that Delete did not drop, in increasing order.
func (s *Store) Streams() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []uint64
	for id, st := range s.streams {
		if st.end > 0 {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// Len returns the end of the stream id: the number of the events that it
// got, the deleted ones too. A stream that never got an event, and a stream
// that Delete dropped, have 0.
func (s *Store) Len(id uint64) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st, ok := s.streams[id]; ok {
		return st.end
	}
	return 0
}

// Root returns the end and a copy of the deleted positions of the stream id,
// as the root of the owner names them. ok is false for a stream with no
// position, and for a stream that Delete dropped.
func (s *Store) Root(id uint64) (root StreamRoot, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, found := s.streams[id]
	if !found || st.end == 0 {
		return StreamRoot{}, false
	}
	return StreamRoot{End: st.end, Deleted: st.deleted.Clone()}, true
}

// check returns the error that every method returns now, or nil.
func (s *Store) check() error {
	if s.closed {
		return ErrClosed
	}
	return s.broken
}

// fail breaks the store with err, and returns err.
func (s *Store) fail(err error) error {
	s.broken = err
	return err
}

// Append adds events to the end of the stream id. position is the end of
// the stream before the first of events: Append writes the events at that
// fixed position, and fails when the stream has another end. A stream that
// Delete dropped ends at 0.
func (s *Store) Append(id, position uint64, events [][]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(); err != nil {
		return err
	}
	st, ok := s.streams[id]
	if !ok {
		if position != 0 {
			return fmt.Errorf("append %d events to stream %d at position %d: the stream ends at position 0", len(events), id, position)
		}
		st = &stream{id: id, dir: filepath.Join(s.dir, formatNumber(id))}
		if err := s.moveDropped(st.dir); err != nil {
			return s.fail(fmt.Errorf("append %d events to stream %d at position %d: %w", len(events), id, position, diskerr.WriteFailed(err)))
		}
		s.streams[id] = st
	}
	if position != st.end {
		return fmt.Errorf("append %d events to stream %d at position %d: the stream ends at position %d", len(events), id, position, st.end)
	}
	if uint64(len(events)) > math.MaxUint64-st.end {
		return fmt.Errorf("append %d events to stream %d at position %d: the positions would pass the highest position", len(events), id, position)
	}
	for len(events) > 0 {
		seg, err := s.appendable(st, recordSize(events[0]))
		if err != nil {
			return s.fail(fmt.Errorf("append %d events to stream %d at position %d: %w", len(events), id, st.end, diskerr.WriteFailed(err)))
		}
		n, size := 0, seg.size
		for n < len(events) && (n == 0 || size+recordSize(events[n]) <= s.segmentSize) {
			size += recordSize(events[n])
			n++
		}
		buf := make([]byte, 0, size-seg.size)
		for _, ev := range events[:n] {
			buf = appendRecord(buf, ev)
		}
		if _, err := seg.file.WriteAt(buf, seg.size); err != nil {
			return s.fail(fmt.Errorf("append %d events to stream %d at position %d: %w", len(events), id, st.end, diskerr.WriteFailed(err)))
		}
		off := seg.size
		for i, ev := range events[:n] {
			seg.addRecord(seg.count+uint64(i), off)
			off += recordSize(ev)
		}
		seg.size = size
		seg.count += uint64(n)
		seg.live += uint64(n)
		seg.dirty = true
		st.end += uint64(n)
		events = events[n:]
	}
	return nil
}

// moveDropped moves the directory of the dropped stream that has the
// directory dir, when the Store keeps one, to the name of a dropped stream,
// and syncs the directory of the store, so that a new stream can have dir.
func (s *Store) moveDropped(dir string) error {
	for _, d := range s.dropped {
		if d.dir != dir || !d.dirExists {
			continue
		}
		moved := dir + "." + formatNumber(uint64(d.dropLSN))
		if err := s.fs.Rename(dir, moved); err != nil {
			return err
		}
		d.dir = moved
		for _, seg := range d.segments {
			seg.path = filepath.Join(moved, filepath.Base(seg.path))
		}
		return syncDir(s.fs, s.dir)
	}
	return nil
}

// appendable returns the segment of st that gets the next record, of next
// bytes, and opens it for writing. It starts a new segment when the last
// segment does not end at the end of st, or when the record does not fit in
// the last segment and that segment has an event.
func (s *Store) appendable(st *stream, next int64) (*segment, error) {
	if last := st.lastSegment(); last != nil && last.first+last.count == st.end {
		if last.count == 0 || last.size+next <= s.segmentSize {
			if last.file == nil {
				f, err := s.fs.OpenReadWrite(last.path)
				if err != nil {
					return nil, err
				}
				last.file = f
			}
			return last, nil
		}
		testport.Scene(sceneSegmentStarted)
		// A segment that waits for Sync stays open, so that Sync can sync
		// it.
		if !last.dirty && last.file != nil {
			if err := last.file.Close(); err != nil {
				return nil, err
			}
			last.file = nil
		}
	}
	// The last segment becomes one that can retire.
	if last := st.lastSegment(); last != nil && last.live == 0 {
		s.mayReclaim(last.retired)
	}
	if !st.dirExists {
		if err := s.fs.Mkdir(st.dir); err != nil {
			return nil, err
		}
		st.dirExists = true
		s.rootDirty = true
	}
	seg := &segment{path: filepath.Join(st.dir, formatNumber(st.end)+segmentSuffix), first: st.end}
	f, err := s.fs.Create(seg.path)
	if err != nil {
		return nil, err
	}
	seg.file = f
	st.segments = append(st.segments, seg)
	st.dirDirty = true
	return seg, nil
}

// Delete deletes the positions of ranges of the stream id at the LSN lsn of
// the entry of the owner that deletes them, and then drops the stream when
// drop is true. The ranges are in increasing order, each before the end of
// the stream. A position that is deleted already stays deleted. After a
// drop, the stream has no position. A drop of a stream with no position does
// nothing. Delete changes no file: Reclaim removes the files later. It fails,
// and changes nothing, when a range is not valid, or when it deletes
// positions of a stream with no position.
func (s *Store) Delete(id uint64, lsn logentry.LSN, drop bool, ranges []logentry.StreamPosRange) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(); err != nil {
		return err
	}
	st, ok := s.streams[id]
	if !ok {
		if drop && len(ranges) == 0 {
			return nil
		}
		return fmt.Errorf("delete %d ranges of the positions of stream %d: the stream has no position", len(ranges), id)
	}
	for j, r := range ranges {
		switch {
		case r.Start >= r.End:
			return fmt.Errorf("delete %d ranges of the positions of stream %d: range %d starts at %d, which is not before its end %d", len(ranges), id, j, r.Start, r.End)
		case j > 0 && r.Start < ranges[j-1].End:
			return fmt.Errorf("delete %d ranges of the positions of stream %d: range %d starts at %d, before the end %d of the range before it", len(ranges), id, j, r.Start, ranges[j-1].End)
		case r.End > st.end:
			return fmt.Errorf("delete %d ranges of the positions of stream %d: range %d ends at %d, after the end %d of the stream", len(ranges), id, j, r.End, st.end)
		}
	}
	for _, r := range ranges {
		for _, added := range st.deleted.add(r.Start, r.End) {
			if st.retire(added, lsn) {
				s.mayReclaim(lsn)
			}
		}
	}
	if drop {
		st.dropLSN = lsn
		delete(s.streams, id)
		s.dropped = append(s.dropped, st)
		s.mayReclaim(lsn)
	}
	return nil
}

// retire takes the newly deleted positions of r from the live counts of
// the segments of st, and marks each segment whose count becomes 0 as
// retired at lsn. It reports whether a segment other than the last one
// retired.
func (st *stream) retire(r posRun, lsn logentry.LSN) bool {
	retired := false
	i := sort.Search(len(st.segments), func(i int) bool { return st.segments[i].first+st.segments[i].count > r.start })
	for ; i < len(st.segments) && st.segments[i].first < r.end; i++ {
		seg := st.segments[i]
		n := min(r.end, seg.first+seg.count) - max(r.start, seg.first)
		seg.live -= n
		if seg.live == 0 {
			seg.retired = lsn
			retired = retired || i < len(st.segments)-1
		}
	}
	return retired
}

// Reclaim removes the file of each retired segment, and the directory of
// each dropped stream, whose LSN of retirement or drop is durableLSN or
// before it, and before minOpenViewLSN. durableLSN is the LSN of the durable
// root of the owner, and minOpenViewLSN the lowest LSN that a snapshot of
// the owner that is open can read, or a number after every LSN when no
// snapshot is open. The last segment of a stream that is not dropped stays.
// Reclaim then syncs the Store, so that the removals are durable.
func (s *Store) Reclaim(durableLSN, minOpenViewLSN logentry.LSN) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(); err != nil {
		return err
	}
	ready := func(lsn logentry.LSN) bool { return lsn <= durableLSN && lsn < minOpenViewLSN }
	if !ready(s.nextReclaim) {
		return nil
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
			return s.fail(fmt.Errorf("remove the dropped stream %d: %w", st.id, diskerr.WriteFailed(err)))
		}
		removed = true
	}
	clear(s.dropped[len(dropped):])
	s.dropped = dropped
	for _, id := range slices.Sorted(maps.Keys(s.streams)) {
		st := s.streams[id]
		kept := st.segments[:0]
		for i, seg := range st.segments {
			if i == len(st.segments)-1 || seg.live > 0 || !ready(seg.retired) {
				if i < len(st.segments)-1 && seg.live == 0 {
					s.mayReclaim(seg.retired)
				}
				kept = append(kept, seg)
				continue
			}
			if err := s.removeSegment(st, seg); err != nil {
				return s.fail(fmt.Errorf("remove the retired segment %s of stream %d: %w", seg.path, id, diskerr.WriteFailed(err)))
			}
			removed = true
		}
		clear(st.segments[len(kept):])
		st.segments = kept
	}
	if !removed {
		return nil
	}
	if err := s.sync(); err != nil {
		return s.fail(fmt.Errorf("sync the stream store in %s: %w", s.dir, diskerr.WriteFailed(err)))
	}
	return nil
}

// removeSegment closes the file of seg, a segment of st, and removes it.
func (s *Store) removeSegment(st *stream, seg *segment) error {
	if seg.file != nil {
		if err := seg.file.Close(); err != nil {
			return err
		}
		seg.file = nil
	}
	if err := s.fs.Remove(seg.path); err != nil {
		return err
	}
	st.dirDirty = true
	return nil
}

// removeStream closes the files of st, and removes its directory.
func (s *Store) removeStream(st *stream) error {
	for _, seg := range st.segments {
		if seg.file != nil {
			if err := seg.file.Close(); err != nil {
				return err
			}
			seg.file = nil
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

// Scan calls fn with the position and the bytes of each event of the stream
// id that is not deleted, in the order of the positions. fn must not keep
// event after it returns, and must not call the Store. Scan stops at the
// first error of fn, and returns it. Scan fails when a segment does not hold
// what the Store wrote to it. A dropped stream has no event.
func (s *Store) Scan(id uint64, fn func(pos uint64, event []byte) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(); err != nil {
		return err
	}
	st, ok := s.streams[id]
	if !ok {
		return nil
	}
	for _, seg := range st.segments {
		if seg.live == 0 {
			continue
		}
		count, err := s.read(seg, false, func(pos uint64, event []byte) error {
			if st.deleted.Contains(pos) {
				return nil
			}
			return fn(pos, event)
		})
		if err != nil {
			return err
		}
		if count != seg.count {
			return diskerr.Corrupted(fmt.Errorf("segment %s holds %d events, and the stream store wrote %d", seg.path, count, seg.count))
		}
	}
	return nil
}

// Sync makes every write before it durable: the events, the new segments and
// streams, and the removed ones.
func (s *Store) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(); err != nil {
		return err
	}
	if err := s.sync(); err != nil {
		return s.fail(fmt.Errorf("sync the stream store in %s: %w", s.dir, diskerr.WriteFailed(err)))
	}
	return nil
}

// sync syncs the files, then the directories of the streams, and then the
// directory of the store, so that each name is durable only after what it
// names.
func (s *Store) sync() error {
	all := s.all()
	for _, st := range all {
		for i, seg := range st.segments {
			if seg.dirty {
				if err := seg.file.Sync(); err != nil {
					return err
				}
				seg.dirty = false
			}
			if i < len(st.segments)-1 && seg.file != nil {
				if err := seg.file.Close(); err != nil {
					return err
				}
				seg.file = nil
			}
		}
	}
	for _, st := range all {
		if st.dirDirty {
			if err := syncDir(s.fs, st.dir); err != nil {
				return err
			}
			st.dirDirty = false
		}
	}
	if s.rootDirty {
		if err := syncDir(s.fs, s.dir); err != nil {
			return err
		}
		s.rootDirty = false
	}
	return nil
}

// all returns the streams of the Store, and then the dropped streams that it
// keeps, in a fixed order.
func (s *Store) all() []*stream {
	out := make([]*stream, 0, len(s.streams)+len(s.dropped))
	for _, id := range slices.Sorted(maps.Keys(s.streams)) {
		out = append(out, s.streams[id])
	}
	return append(out, s.dropped...)
}

// Close syncs the Store, and closes its files. After Close, every method
// that returns an error returns ErrClosed. When the Store is broken, Close
// closes the files, and returns the error that broke it.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	err := s.broken
	if err == nil {
		if serr := s.sync(); serr != nil {
			err = s.fail(fmt.Errorf("sync the stream store in %s: %w", s.dir, diskerr.WriteFailed(serr)))
		}
	}
	s.closed = true
	for _, st := range s.all() {
		for _, seg := range st.segments {
			if seg.file != nil {
				if cerr := seg.file.Close(); cerr != nil {
					err = errors.Join(err, fmt.Errorf("close segment %s: %w", seg.path, diskerr.WriteFailed(cerr)))
				}
				seg.file = nil
			}
		}
	}
	return err
}

// formatNumber returns the name of n: 20 decimal digits.
func formatNumber(n uint64) string { return fmt.Sprintf("%020d", n) }

// parseNumber returns the number that the name of 20 decimal digits names.
func parseNumber(name string) (uint64, bool) {
	if len(name) != 20 {
		return 0, false
	}
	n, err := strconv.ParseUint(name, 10, 64)
	return n, err == nil && formatNumber(n) == name
}

// parseSegmentName returns the first position of the segment that the file
// name names.
func parseSegmentName(name string) (uint64, bool) {
	digits, ok := strings.CutSuffix(name, segmentSuffix)
	if !ok {
		return 0, false
	}
	return parseNumber(digits)
}

// makeDir makes the directory dir and each parent that does not exist, and
// syncs the parent of each directory that it makes.
func makeDir(fsys vfs.FS, dir string) error {
	info, err := fsys.Stat(dir)
	if err == nil {
		if !info.IsDir() {
			return &fs.PathError{Op: "mkdir", Path: dir, Err: fs.ErrExist}
		}
		return nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return diskerr.Corrupted(err)
	}
	parent := filepath.Dir(dir)
	if parent != dir {
		if err := makeDir(fsys, parent); err != nil {
			return err
		}
	}
	if err := fsys.Mkdir(dir); err != nil {
		return diskerr.WriteFailed(err)
	}
	return diskerr.WriteFailed(syncDir(fsys, parent))
}

// syncDir makes the names in the directory dir durable.
func syncDir(fsys vfs.FS, dir string) (err error) {
	d, err := fsys.OpenDir(dir)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := d.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	return d.Sync()
}
