// Package stream is the Stream layer. It keeps the events of each stream in
// append-only segment files on an internal/environment/vfs FS.
//
// The data in the directory of a Store has this shape:
//
//	<dir>/<stream>/<first>-<gen>.seg
//
// <stream> is the ID of a stream, and <first> is the position of the first
// event of the segment. Both are decimal numbers of 20 digits, so that the
// names sort in the order of the numbers. <gen> is the generation of the
// file of the segment, a hexadecimal number of 8 digits: a compaction
// writes the next generation. The positions of a stream start at 0, and
// each event gets the position after the one before it. The end of a stream
// is the position after its last event. A segment holds the events of the
// positions from its first one up to its end. Only the last segment of a
// stream gets new events, and a segment ends when the next event does not
// fit in its size. The format of a segment file is in segment.go: a header,
// and then a record of each event, which starts with its position.
//
// # Reads by position
//
// The Store keeps, for each segment file, a sparse index of its records: the
// position and the offset of the first record that starts at or after each
// 4 KiB of the file. Open, Append, and a compaction build it, so it costs at
// most 8 bytes for each 4 KiB of a file. ReadPosition finds the segment of a
// position by a binary search of the segments, then the nearest entry of the
// index before the record by a binary search of the index, and reads at most
// 4 KiB of records from there, without a lock of the Store held during the
// read. A file of generation 0 holds every position of its segment, one
// after another, so the index of a record is its position less the first
// one.
//
// # Deletion, retirement, and compaction
//
// Delete deletes positions of a stream, or drops the whole stream, at the
// LSN of the entry of the owner that deletes them. The bytes of a deleted
// event stay in their segment, because a snapshot of the owner at an
// earlier LSN can still read them. The Store keeps the deleted positions of
// each stream in a bitmap.RoaringBitmap, whose size grows with the gaps
// between the deleted positions and not with their number, and the number
// of the positions of each segment that are not deleted, its live count.
// A segment whose positions are all deleted is retired at the LSN of the
// deletion that deleted its last position. A segment that is not the last
// one, with live events in fewer than half of its records, is compactable
// from the LSN of the deletion that made it so. An unsealed last segment is
// never retired or compacted because it gets the next events; in LiveTimeline
// mode, a range-deleted tail segment seals after TailRotateAge so it can
// retire or rewrite.
//
// Reclaim removes the file of each retired segment, and the directory of
// each dropped stream, once two things hold: the durable root of the owner
// is at the LSN of the retirement or after it, so a start never needs the
// file again, and no snapshot of the owner reads the state before that LSN.
// Segments retire in any order, and Reclaim removes them in any order.
//
// Reclaim also compacts each compactable segment whose LSN is ready in the
// same way: it writes the next generation of its file with the records that
// are not deleted, and names in its header the end of the segment and the
// LSN of the last deletion of a position of the segment, the compacted LSN.
// It opens, creates, and renames the files under syncing without holding mu,
// and reads, writes, and syncs the new file without holding either syncing or
// mu, so that Appends, reads, and Syncs go on. It checks under mu that the
// directory of the stream is still the one that it chose the segment in: an
// Append to the ID of a dropped stream moves the dropped stream's directory
// aside and gives the name to a new stream. It syncs the directory after the
// rename. The file of the generation before stays until the compacted LSN is
// ready: a snapshot before that LSN, and a start at a root before it, read
// the deleted events that the new file left out. A segment compacts again
// only after that file is gone, so a segment has at most two files. So the
// disk holds at most about twice the bytes of the live events of a stream,
// besides its last segment.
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
// # Concurrency and lock order
//
// A Store acquires its locks in this strict order:
//
//	reclaiming -> RewriteGate -> syncing -> mu -> (gate.mu, stampEmitter.qMu)
//
// stampEmitter.drainMu -> stampEmitter.qMu is never acquired under mu.
//
// reclaiming serializes Reclaim and Maintain calls and makes Close wait for
// any running compaction. RewriteGate serializes segment rewrites across Stores
// on a node. syncing serializes Sync, Close, the removal and directory-sync
// steps of Reclaim and Maintain, and the open/create and rename/sync steps of
// compaction; syncing is never held while a compaction copies records or waits
// for RewriteGate. mu guards in-memory metadata only and is never held across
// a disk Sync, Remove, RemoveAll, or Rename, with one exception: an Append to
// the ID of a dropped stream that the Store still keeps releases mu, acquires
// syncing and then mu, and re-checks before moveDropped renames the dropped
// stream's directory and syncs the store directory under both locks. A dropped
// stream stays in Store.dropped until RemoveAll of its directory ends, so no
// unlocked RemoveAll races moveDropped.
//
// Sync snapshots dirty segment handles with their written sizes and dirty
// directory generations under mu, runs the VFS syncs under syncing without mu,
// and re-locks mu to clear a segment's dirty flag only if its file, handle,
// and written size did not change in between, and to advance directory synced
// generations only to the snapshotted values.
//
// # Durability and the root
//
// A write to a segment is durable only after Sync. The Store keeps no record
// of what is durable. The owner keeps, in the root of its durable state, the
// end and the deleted positions of each stream (StreamRoot). Before Open, it
// calls Cut with those roots and their LSN, and Cut makes the files hold
// exactly what the roots name: it removes what a crash left after an end,
// the segments that retired before the crash, and the files that a
// compaction left behind, and it goes back to the generation before a
// compaction whose compacted LSN is after the root. A position that the root
// does not name as deleted must be in a segment file.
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
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/storage/internal/iogate"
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

// The scenes of the Stream layer: a new segment of a stream that starts
// because the next event does not fit in the last segment, and a segment
// that a compaction rewrote without its deleted events.
const (
	sceneSegmentStarted   = "stream_segment_started"
	sceneSegmentCompacted = "stream_segment_compacted"
)

// Options are the options of a Store.
type Options struct {
	// SegmentSize is the size in bytes at which a segment ends and the next
	// segment starts. An event is never split, so a segment that holds one
	// event can be larger. 0 means DefaultSegmentSize. It is at most 2 GiB.
	SegmentSize int64
	// OnBroken is called once, with no lock of the Store held, when the Store
	// breaks because a write, sync, removal, compaction, or read sees a disk
	// error or corrupted data. It must not call the Store.
	OnBroken func(err error)
	// Files is the pool of the open files that the Store shares with the
	// other stores of the node, for the reads of its segment files. A Store
	// without one makes a pool of open_files_max files of its own.
	Files *filepool.Pool
	// Timeline configures range-delete erasure uptime tracking, 12h tail
	// rotation, and 20h rewrite. Nil defaults to InspectMode.
	Timeline TimelineMode
}

// StreamRoot is what the root of the durable state of the owner names of
// one stream: its end, and its deleted positions, which are all before the
// end.
type StreamRoot struct {
	End     logentry.StreamPos
	Deleted bitmap.RoaringBitmap
}

// ErrClosed is the error of a Store after Close.
var ErrClosed = errors.New("the stream store is closed")

// ErrNotFound is in the chain of the error of ReadPosition for a position
// that the stream does not hold: a position at its end or after it, a
// deleted position whose segment Reclaim removed or compacted, or a position
// of a stream that the Store does not have.
var ErrNotFound = errors.New("the stream store does not hold the position")

// readBufferSize is the size of the buffer that reads a segment, and of the
// steps of the writes of a compaction.
const readBufferSize = 64 << 10

// crcTable is the table of CRC-32C.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Store is the Stream layer in one directory. Its methods are safe for
// concurrent use: mu guards in-memory metadata, syncing serializes Sync,
// Close, removals, and compaction create/rename steps without holding mu
// across disk Sync, Remove, RemoveAll, or Rename (except moveDropped when an
// Append reuses the ID of a dropped stream that the Store still keeps), and
// ReadPosition reads and compaction record copies run without either lock.
//
// When a write, a sync, a removal, a compaction, or a read fails with a disk
// error or corrupted data, the Store breaks and calls OnBroken once. Every
// later method returns the error that broke it.
type Store struct {
	fs          vfs.FS
	dir         string
	segmentSize int64
	onBroken    func(error)
	live        *LiveTimeline
	stamps      stampEmitter

	// files opens the segment files for reading, by their paths. The Store
	// evicts a file from it before it removes the file or moves its
	// directory.
	files *filepool.Group[vfs.File]
	// closeFailed holds the first error of a close of a segment file that
	// the Pool of files closed for another store. The next method breaks
	// the Store with it.
	closeFailed atomic.Pointer[error]

	// gate drains in-flight disk mutations before a break fires breakRuns and
	// prevents any disk-changing VFS call from reaching disk after a break.
	// Lock hierarchy: Store.mu -> gate.mu (never the reverse).
	gate *iogate.Gate

	// mu guards the fields below.
	mu sync.Mutex
	// waitCond wakes waiters of reclaiming and syncing, which are logical
	// locks backed by booleans under mu so waiters are durably blocked in
	// testing/synctest bubbles without per-Store channel allocations.
	// Lock order: reclaiming -> RewriteGate -> syncing -> mu.
	waitCond   sync.Cond
	reclaiming bool
	syncing    bool
	// streams holds the streams that have a position and that Delete did
	// not drop.
	streams map[logentry.StreamID]*stream
	// dropped holds the streams that Delete dropped and that Reclaim did
	// not finish removing yet, in the order of their drops.
	dropped []*stream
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
	closed          bool
	reported        bool
}

// noReclaim is the nextReclaim of a Store with nothing to remove.
const noReclaim = logentry.LSN(math.MaxUint64)

// mayReclaim notes that Reclaim can remove or compact something at lsn.
func (s *Store) mayReclaim(lsn logentry.LSN) { s.nextReclaim = min(s.nextReclaim, lsn) }

// stream is one stream of a Store.
type stream struct {
	id  logentry.StreamID
	dir string
	// end is the position after the last event.
	end logentry.StreamPos
	// deleted holds the deleted positions.
	deleted bitmap.RoaringBitmap
	// segments holds the segments in the order of their positions. A range
	// of positions between two segments has no segment, because Reclaim
	// removed its segments, and all of its positions are deleted.
	segments []*segment
	// dropLSN is the LSN at which Delete dropped the stream, when the
	// stream is in Store.dropped.
	dropLSN logentry.LSN
	// dirExists says that the directory of the stream exists.
	dirExists bool
	// dirGen advances whenever a segment is created or removed; dirSynced is
	// the highest generation made durable by a directory Sync.
	dirGen    uint64
	dirSynced uint64
}

func (st *stream) dirDirty() bool { return st.dirGen != st.dirSynced }
func (s *Store) rootDirty() bool  { return s.rootGen != s.rootSynced }

// segment is one segment of a stream: the positions from first up to end.
type segment struct {
	first, end logentry.StreamPos
	// file is the file of the latest generation, and prev the file of the
	// generation before, which a compaction keeps for the reads at LSNs
	// before file.compacted, or nil.
	file *segFile
	prev *segFile
	// live is the number of its positions that are not deleted, and
	// retired the LSN at which live became 0.
	live    uint64
	retired logentry.LSN
	// compactLSN is the LSN at which the segment became compactable, and
	// lastDelete the LSN of the last deletion of one of its positions since
	// the Store opened, or 0.
	compactLSN logentry.LSN
	lastDelete logentry.LSN
	// deletedAt is the cumulative uptime when an Erase deletion first made
	// live < file.records, and eraseLSN is the LSN of that deletion (or 0 when
	// loaded from Open).
	deletedAt opt.Val[time.Duration]
	eraseLSN  logentry.LSN
	// w is open for writing, or nil. Only the last segment and the segments
	// that wait for Sync are open.
	w vfs.File
	// dirty says that the file changed since the last Sync, and sealed marks
	// a tail segment closed to appends.
	dirty  bool
	sealed bool
}

// segFile is one file of a segment.
type segFile struct {
	path string
	gen  uint32
	// size is the size of the file: its header and its records.
	size int64
	// records is the number of its records.
	records uint64
	// marks is the sparse index of the records.
	marks []mark
	// compacted is the compacted LSN of the header, or 0 for generation 0.
	compacted logentry.LSN
}

// holds reports whether pos is one of the positions of seg.
func (seg *segment) holds(pos logentry.StreamPos) bool { return pos >= seg.first && pos < seg.end }

// compactable reports whether fewer than half of the records of the file of
// seg are live, and some are.
func (seg *segment) compactable() bool { return seg.live > 0 && seg.live*2 < seg.file.records }

// markEvery is the distance in bytes between the entries of the sparse
// index of a segment file.
const markEvery = 4 << 10

// mark is one entry of the sparse index of a segment file: the record of the
// position first + delta starts at offset, and no record between the mark
// before it and this one starts markEvery bytes or more after that mark.
type mark struct {
	delta, offset uint32
}

// addRecord adds the record of the position first + delta that starts at
// offset to the sparse index of f.
func (f *segFile) addRecord(delta uint64, offset int64) {
	if n := len(f.marks); n > 0 && offset < int64(f.marks[n-1].offset)+markEvery {
		return
	}
	f.marks = append(f.marks, mark{delta: uint32(delta), offset: uint32(offset)})
}

// lastSegment returns the last segment of st, or nil.
func (st *stream) lastSegment() *segment {
	if len(st.segments) == 0 {
		return nil
	}
	return st.segments[len(st.segments)-1]
}

// segmentOf returns the index of the segment of st that holds pos, or -1.
func (st *stream) segmentOf(pos logentry.StreamPos) int {
	i := sort.Search(len(st.segments), func(i int) bool { return st.segments[i].first > pos }) - 1
	if i < 0 || !st.segments[i].holds(pos) {
		return -1
	}
	return i
}

// Open opens the Store in the directory dir on fsys, and makes the directory
// when it does not exist. roots names the end and the deleted positions of
// each stream, as Cut cut the files back to them. Open reads every segment
// file, and fails when a file does not hold whole events with good
// checksums at the positions of its segment, when a directory is not a
// stream of roots, when a segment has two files or a file that a compaction
// left behind, or when a position before the end of a stream that roots
// does not name as deleted is in no segment file.
func Open(fsys vfs.FS, dir string, roots map[logentry.StreamID]StreamRoot, opts Options) (*Store, error) {
	live, err := timelineOf(opts.Timeline)
	if err != nil {
		return nil, fmt.Errorf("open the stream store in %s: %w", dir, err)
	}
	s := &Store{fs: fsys, dir: dir, segmentSize: opts.SegmentSize, onBroken: opts.OnBroken, live: live, gate: iogate.New(breakRuns), streams: map[logentry.StreamID]*stream{}, nextReclaim: noReclaim}
	s.waitCond.L = &s.mu
	if live != nil {
		s.stamps.emit = live.OnSegmentDeleted
	}
	if s.segmentSize <= 0 {
		s.segmentSize = testport.Threshold(DefaultSegmentSize, smallSegmentSize)
	}
	if s.segmentSize > maxSegmentSize {
		return nil, fmt.Errorf("open the stream store in %s: the segment size %d is more than %d", dir, s.segmentSize, int64(maxSegmentSize))
	}
	pool := opts.Files
	if pool == nil {
		pool = filepool.New(int(storagefixed.OpenFilesMax))
	}
	s.files = filepool.Attach(pool, fsys.Open, func(err error) {
		err = diskerr.Corrupted(fmt.Errorf("close a segment file of the stream store in %s: %w", dir, err))
		s.closeFailed.CompareAndSwap(nil, &err)
	})
	st, err := s.open(roots)
	if err != nil {
		// The mark of diskerr goes outside, so that it holds the name of
		// the file.
		return nil, diskerr.Outside(errors.Join(err, s.files.Close()))
	}
	return st, nil
}

// open reads the directory of s for Open.
func (s *Store) open(roots map[logentry.StreamID]StreamRoot) (*Store, error) {
	fsys, dir := s.fs, s.dir
	if err := makeDir(fsys, dir); err != nil {
		return nil, fmt.Errorf("open the stream store in %s: %w", dir, err)
	}
	names, err := fsys.List(dir)
	if err != nil {
		return nil, fmt.Errorf("open the stream store in %s: %w", dir, diskerr.Corrupted(err))
	}
	for _, name := range names {
		rawID, ok := parseNumber(name)
		if !ok {
			return nil, fmt.Errorf("open the stream store in %s: %w", dir, diskerr.Corrupted(fmt.Errorf("the name %q is not the ID of a stream", name)))
		}
		id := logentry.StreamID(rawID)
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
			switch {
			case i == len(st.segments)-1:
			case seg.live == 0:
				s.mayReclaim(seg.retired)
			case seg.compactable():
				s.mayReclaim(seg.compactLSN)
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(roots)) {
		root := roots[id]
		if _, ok := s.streams[id]; ok || root.End == 0 {
			continue
		}
		if err := checkGap(id, &root, 0, root.End); err != nil {
			return nil, fmt.Errorf("open the stream store in %s: %w", dir, err)
		}
		s.streams[id] = &stream{id: id, dir: filepath.Join(dir, formatNumber(uint64(id))), end: root.End, deleted: *root.Deleted.Clone()}
	}
	stamps := s.initErasureLocked()
	s.refreshMaxSegmentBytesLocked()
	s.stamps.enqueue(stamps)
	s.drainStamps(stamps)
	return s, nil
}

// load reads the segments of the stream id in the directory path, whose
// root is root. A compactable segment is compactable from LSN 0: its deleted
// positions are in the root.
func (s *Store) load(id logentry.StreamID, path string, root StreamRoot) (*stream, error) {
	st := &stream{id: id, dir: path, dirExists: true, end: root.End, deleted: *root.Deleted.Clone()}
	names, err := s.fs.List(path)
	if err != nil {
		return nil, diskerr.Corrupted(err)
	}
	type named struct {
		name  string
		first logentry.StreamPos
		gen   uint32
	}
	var files []named
	for _, name := range names {
		first, gen, ok := parseSegmentName(name)
		if !ok {
			return nil, diskerr.Corrupted(fmt.Errorf("stream %d has the file %q, which is not a segment", id, name))
		}
		if n := len(files); n > 0 && files[n-1].first == first {
			return nil, diskerr.Corrupted(fmt.Errorf("stream %d has two files of the segment at position %d", id, first))
		}
		files = append(files, named{name, first, gen})
	}
	var next logentry.StreamPos
	for i, f := range files {
		if f.first < next {
			return nil, diskerr.Corrupted(fmt.Errorf("segment %s of stream %d starts at position %d, and the segment before it ends at position %d", f.name, id, f.first, next))
		}
		if f.first >= root.End {
			return nil, diskerr.Corrupted(fmt.Errorf("segment %s of stream %d starts at position %d, at the end %d of the stream or after it", f.name, id, f.first, root.End))
		}
		if err := checkGap(id, &root, next, f.first); err != nil {
			return nil, err
		}
		limit := root.End
		if i+1 < len(files) {
			limit = files[i+1].first
		}
		seg, err := s.loadSegment(id, filepath.Join(path, f.name), f.first, f.gen, limit, &root)
		if err != nil {
			return nil, err
		}
		st.segments = append(st.segments, seg)
		next = seg.end
	}
	if err := checkGap(id, &root, next, root.End); err != nil {
		return nil, err
	}
	return st, nil
}

// loadSegment reads the file of the generation gen at path of the segment
// of the stream id whose first position is first, and which ends at limit or
// before it.
func (s *Store) loadSegment(id logentry.StreamID, path string, first logentry.StreamPos, gen uint32, limit logentry.StreamPos, root *StreamRoot) (*segment, error) {
	info, err := s.fs.Stat(path)
	if err != nil {
		return nil, diskerr.Corrupted(err)
	}
	file := &segFile{path: path, gen: gen, size: info.Size()}
	seg := &segment{first: first, end: limit, file: file}
	handle, err := s.files.Open(path)
	if err != nil {
		return nil, diskerr.Corrupted(err)
	}
	f := handle.File()
	h, err := readSegmentHeader(f, file.size, gen)
	if err == nil {
		file.compacted = h.compacted
		if herr := checkSegmentHeaderEnd(h, gen, first); herr != nil {
			err = diskerr.Corrupted(herr)
		} else if gen > 0 {
			seg.end = min(seg.end, h.end)
		}
	}
	var live uint64
	if err == nil {
		err = read(seg.first, seg.end, file, f, true, func(pos logentry.StreamPos, _ []byte) error {
			if !root.Deleted.Contains(uint64(pos)) {
				live++
			}
			return nil
		})
	}
	err = errors.Join(err, closeRead(&handle))
	if err != nil {
		return nil, fmt.Errorf("segment %s of stream %d: %w", path, id, err)
	}
	if gen == 0 {
		seg.end = first + logentry.StreamPos(file.records)
	}
	seg.live = live
	// The positions of the segment that its file left out are deleted.
	if want := uint64(seg.end-seg.first) - root.Deleted.CountRange(uint64(seg.first), uint64(seg.end)); want != live {
		return nil, diskerr.Corrupted(fmt.Errorf("segment %s of stream %d: %w: the file holds %d of the %d positions from %d up to %d that are not deleted", path, id, ErrMissingData, live, want, seg.first, seg.end))
	}
	return seg, nil
}

// checkGap fails, with ErrMissingData, when a position of the stream id
// from lo up to hi, which no segment file holds, is not deleted in root.
func checkGap(id logentry.StreamID, root *StreamRoot, lo, hi logentry.StreamPos) error {
	if lo >= hi || root.Deleted.CountRange(uint64(lo), uint64(hi)) == uint64(hi-lo) {
		return nil
	}
	return diskerr.Corrupted(fmt.Errorf("stream %d: %w: no segment holds the positions from %d up to %d, and some of them are not deleted", id, ErrMissingData, lo, hi))
}

// Streams returns the IDs of the streams that have at least one position
// and that Delete did not drop, in increasing order.
func (s *Store) Streams() []logentry.StreamID {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []logentry.StreamID
	for _, id := range slices.Sorted(maps.Keys(s.streams)) {
		if s.streams[id].end > 0 {
			ids = append(ids, id)
		}
	}
	return ids
}

// Len returns the end of the stream id: the number of the events that it
// got, the deleted ones too. A stream that never got an event, and a stream
// that Delete dropped, have 0.
func (s *Store) Len(id logentry.StreamID) logentry.StreamPos {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st, ok := s.streams[id]; ok {
		return st.end
	}
	return 0
}

// Root returns the end and a copy of the deleted positions of the stream id,
// as the root of the owner names them. ok is false for a stream with no
// position, and for a stream that Delete dropped. The copy costs one step
// for each entry of the bitmap of the deleted positions.
func (s *Store) Root(id logentry.StreamID) (root StreamRoot, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, found := s.streams[id]
	if !found || st.end == 0 {
		return StreamRoot{}, false
	}
	return StreamRoot{End: st.end, Deleted: *st.deleted.Clone()}, true
}

// check returns the error that every method returns now, or nil. It breaks
// the Store with the failed close that closeFailed holds. The caller holds
// mu.
func (s *Store) check() error {
	if s.closed {
		return ErrClosed
	}
	berr := s.gate.Err()
	if err := s.closeFailed.Load(); err != nil && berr == nil {
		return s.failLocked(*err)
	}
	return berr
}

// failLocked breaks the store with err, unless it broke before, and returns
// the error that broke it. The mark of diskerr in err goes outside it, so
// that the mark holds the text around it, such as the name of the file. The
// caller holds mu.
func (s *Store) failLocked(err error) error {
	return s.gate.Fail(diskerr.Outside(err))
}

// failCloseLocked breaks the Store with cerr, the error of a close of a
// segment file, when it is not nil, and returns err with the error that
// broke the Store. The caller holds mu.
func (s *Store) failCloseLocked(err, cerr error) error {
	if cerr == nil {
		return err
	}
	first := s.failLocked(cerr)
	switch {
	case err == nil:
		return first
	case errors.Is(err, first):
		return err
	}
	return errors.Join(err, first)
}

// reportIfBroken calls OnBroken with the error that broke the Store, once,
// when err is non-nil and the Store is broken. The caller holds no lock.
func (s *Store) reportIfBroken(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	berr := s.gate.Err()
	call := berr != nil && !s.reported && s.onBroken != nil
	if call {
		s.reported = true
	}
	s.mu.Unlock()
	if call {
		s.onBroken(berr)
	}
}

// Append adds events to the end of the stream id. position is the end of
// the stream before the first of events: Append writes the events at that
// fixed position, and fails when the stream has another end. A stream that
// Delete dropped ends at 0. Append fails, and changes nothing, for an event
// of more than 4 GiB.
func (s *Store) Append(id logentry.StreamID, position logentry.StreamPos, events [][]byte) (err error) {
	defer func() { s.reportIfBroken(err) }()
	s.mu.Lock()
	if err := s.check(); err != nil {
		s.mu.Unlock()
		return err
	}
	for i, ev := range events {
		if int64(len(ev)) > maxEventSize {
			s.mu.Unlock()
			return fmt.Errorf("append %d events to stream %d at position %d: event %d has %d bytes, more than the %d bytes of a record", len(events), id, position, i, len(ev), int64(maxEventSize))
		}
	}
	// Reusing the ID of a dropped stream still in s.dropped must serialize
	// moveDropped against any unlocked RemoveAll via syncing -> mu.
	if _, ok := s.streams[id]; !ok && position == 0 && hasDroppedDirLocked(s, filepath.Join(s.dir, formatNumber(uint64(id)))) {
		s.mu.Unlock()
		s.lockSyncing()
		defer s.unlockSyncing()
		s.mu.Lock()
		if err := s.check(); err != nil {
			s.mu.Unlock()
			return err
		}
	}
	defer s.mu.Unlock()
	st, ok := s.streams[id]
	if !ok {
		if position != 0 {
			return fmt.Errorf("append %d events to stream %d at position %d: the stream ends at position 0", len(events), id, position)
		}
		st = &stream{id: id, dir: filepath.Join(s.dir, formatNumber(uint64(id)))}
		if err := s.moveDropped(st.dir); err != nil {
			return s.failLocked(fmt.Errorf("append %d events to stream %d at position %d: %w", len(events), id, position, diskerr.WriteFailed(err)))
		}
		s.streams[id] = st
	}
	if position != st.end {
		return fmt.Errorf("append %d events to stream %d at position %d: the stream ends at position %d", len(events), id, position, st.end)
	}
	if uint64(len(events)) > math.MaxUint64-uint64(st.end) {
		return fmt.Errorf("append %d events to stream %d at position %d: the positions would pass the highest position", len(events), id, position)
	}
	for len(events) > 0 {
		seg, err := s.appendable(st, recordSize(events[0]))
		if err != nil {
			return s.failLocked(fmt.Errorf("append %d events to stream %d at position %d: %w", len(events), id, st.end, diskerr.WriteFailed(err)))
		}
		n, size := 0, seg.file.size
		for n < len(events) && (n == 0 || size+recordSize(events[n]) <= s.segmentSize) {
			size += recordSize(events[n])
			n++
		}
		buf := make([]byte, 0, size-seg.file.size)
		for i, ev := range events[:n] {
			buf = appendRecord(buf, st.end+logentry.StreamPos(i), ev)
		}
		if err := s.gate.Run(func() error {
			_, werr := seg.w.WriteAt(buf, seg.file.size)
			return werr
		}); err != nil {
			return s.failLocked(fmt.Errorf("append %d events to stream %d at position %d: %w", len(events), id, st.end, diskerr.WriteFailed(err)))
		}
		off := seg.file.size
		for i, ev := range events[:n] {
			seg.file.addRecord(seg.file.records+uint64(i), off)
			off += recordSize(ev)
		}
		seg.file.size = size
		if size > s.maxSegmentBytes.Load() {
			s.maxSegmentBytes.Store(size)
		}
		seg.file.records += uint64(n)
		seg.end += logentry.StreamPos(n)
		seg.live += uint64(n)
		seg.dirty = true
		st.end += logentry.StreamPos(n)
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
		// The files of the new stream take the paths of these files.
		if err := s.evictStream(d); err != nil {
			return err
		}
		if err := s.gate.Run(func() error { return s.fs.Rename(dir, moved) }); err != nil {
			return err
		}
		d.dir = moved
		for _, seg := range d.segments {
			for _, f := range []*segFile{seg.file, seg.prev} {
				if f != nil {
					f.path = filepath.Join(moved, filepath.Base(f.path))
				}
			}
		}
		return s.gate.Run(func() error { return syncDir(s.fs, s.dir) })
	}
	return nil
}

// appendable returns the segment of st that gets the next record, of next
// bytes, and opens it for writing. It starts a new segment when the last
// segment does not end at the end of st, when its file is a compaction, or
// when the record does not fit in the last segment and that segment has an
// event.
func (s *Store) appendable(st *stream, next int64) (*segment, error) {
	if last := st.lastSegment(); last != nil && last.end == st.end && !last.sealed && last.file.gen == 0 {
		if last.file.records == 0 || last.file.size+next <= s.segmentSize {
			if last.w == nil {
				f, err := s.fs.OpenReadWrite(last.file.path)
				if err != nil {
					return nil, err
				}
				last.w = f
			}
			return last, nil
		}
		testport.Scene(sceneSegmentStarted)
		// A segment that waits for Sync stays open, so that Sync can sync
		// it.
		if !last.dirty && last.w != nil {
			if err := last.w.Close(); err != nil {
				return nil, err
			}
			last.w = nil
		}
	}
	// The last segment becomes one that can retire or compact.
	if last := st.lastSegment(); last != nil {
		switch {
		case last.live == 0:
			s.mayReclaim(last.retired)
		case last.compactable():
			s.mayReclaim(last.compactLSN)
		}
	}
	if !st.dirExists {
		if err := s.gate.Run(func() error { return s.fs.Mkdir(st.dir) }); err != nil {
			return nil, err
		}
		st.dirExists = true
		s.rootGen++
	}
	seg := &segment{first: st.end, end: st.end, file: &segFile{path: filepath.Join(st.dir, segmentName(st.end, 0))}}
	var f vfs.File
	if err := s.gate.Run(func() error {
		var cerr error
		f, cerr = s.fs.Create(seg.file.path)
		return cerr
	}); err != nil {
		return nil, err
	}
	seg.w = f
	st.segments = append(st.segments, seg)
	st.dirGen++
	if err := s.gate.Run(func() error {
		_, werr := f.WriteAt(appendSegmentHeader(nil, segmentHeader{}), 0)
		return werr
	}); err != nil {
		return nil, err
	}
	seg.file.size = segmentHeaderSize
	if seg.file.size > s.maxSegmentBytes.Load() {
		s.maxSegmentBytes.Store(seg.file.size)
	}
	seg.dirty = true
	return seg, nil
}

// Delete deletes the positions of ranges of the stream id at the LSN lsn of
// the entry of the owner that deletes them, and then drops the stream when
// drop is true. The ranges are in increasing order, each before the end of
// the stream. A position that is deleted already stays deleted. When erase is
// true in LiveTimeline mode, each segment whose live count drops below its
// file's record count is stamped with the current uptime if unstamped. After a
// drop, the stream has no position. A drop of a stream with no position does
// nothing. Delete changes no file: Reclaim and Maintain remove and compact the
// files later. It fails, and changes nothing, when a range is not valid, or
// when it deletes positions of a stream with no position.
func (s *Store) Delete(id logentry.StreamID, lsn logentry.LSN, drop, erase bool, ranges []logentry.StreamPosRange) (err error) {
	defer func() { s.reportIfBroken(err) }()
	s.mu.Lock()
	if err := s.check(); err != nil {
		s.mu.Unlock()
		return err
	}
	st, ok := s.streams[id]
	if !ok {
		s.mu.Unlock()
		if drop && len(ranges) == 0 {
			return nil
		}
		return fmt.Errorf("delete %d ranges of the positions of stream %d: the stream has no position", len(ranges), id)
	}
	for j, r := range ranges {
		switch {
		case r.Start >= r.End:
			s.mu.Unlock()
			return fmt.Errorf("delete %d ranges of the positions of stream %d: range %d starts at %d, which is not before its end %d", len(ranges), id, j, r.Start, r.End)
		case j > 0 && r.Start < ranges[j-1].End:
			s.mu.Unlock()
			return fmt.Errorf("delete %d ranges of the positions of stream %d: range %d starts at %d, before the end %d of the range before it", len(ranges), id, j, r.Start, ranges[j-1].End)
		case r.End > st.end:
			s.mu.Unlock()
			return fmt.Errorf("delete %d ranges of the positions of stream %d: range %d ends at %d, after the end %d of the stream", len(ranges), id, j, r.End, st.end)
		}
	}
	var stamps []SegStamp
	for _, r := range ranges {
		s.deleteRange(st, r, lsn, erase, &stamps)
	}
	if drop {
		st.dropLSN = lsn
		delete(s.streams, id)
		s.dropped = append(s.dropped, st)
		s.mayReclaim(lsn)
	}
	s.stamps.enqueue(stamps)
	s.mu.Unlock()
	s.drainStamps(stamps)
	return nil
}

// deleteRange deletes the positions of r of st at lsn. It takes the newly
// deleted positions from the live counts of the segments of st, and marks
// each segment whose count becomes 0 as retired at lsn, and each segment
// that becomes compactable as compactable from lsn.
func (s *Store) deleteRange(st *stream, r logentry.StreamPosRange, lsn logentry.LSN, erase bool, stamps *[]SegStamp) {
	i := sort.Search(len(st.segments), func(i int) bool { return st.segments[i].end > r.Start })
	for ; i < len(st.segments) && st.segments[i].first < r.End; i++ {
		seg := st.segments[i]
		lo, hi := max(r.Start, seg.first), min(r.End, seg.end)
		n := uint64(hi-lo) - st.deleted.CountRange(uint64(lo), uint64(hi))
		if n == 0 {
			continue
		}
		was := seg.compactable()
		seg.live -= n
		seg.lastDelete = lsn
		stamped := false
		if erase && s.live != nil && !seg.deletedAt.IsSome() && seg.live < seg.file.records {
			now := s.live.Now()
			seg.deletedAt = opt.Some(now)
			seg.eraseLSN = lsn
			*stamps = append(*stamps, SegStamp{Stream: st.id, First: seg.first, DeletedAt: opt.Some(now)})
			testport.Scene(sceneSegmentStamped)
			stamped = true
		}
		last := i == len(st.segments)-1
		canReclaim := !last || seg.sealed
		switch {
		case seg.live == 0:
			seg.retired = lsn
			if canReclaim || stamped {
				s.mayReclaim(lsn)
			}
		case !was && seg.compactable():
			seg.compactLSN = lsn
			if canReclaim || stamped {
				s.mayReclaim(lsn)
			}
		case stamped:
			s.mayReclaim(lsn)
		}
	}
	st.deleted.AddRange(uint64(r.Start), uint64(r.End))
}

// Scan calls fn with the position and the bytes of each event of the stream
// id that is not deleted, in the order of the positions. fn must not keep
// event after it returns, and must not call the Store. Scan stops at the
// first error of fn, and returns it. Scan fails when a segment does not hold
// what the Store wrote to it. A dropped stream has no event.
func (s *Store) Scan(id logentry.StreamID, fn func(pos logentry.StreamPos, event []byte) error) (err error) {
	defer func() { s.reportIfBroken(err) }()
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
		h, err := s.files.Open(seg.file.path)
		if err != nil {
			return s.failLocked(diskerr.Corrupted(err))
		}
		fromFn := false
		err = read(seg.first, seg.end, seg.file, h.File(), false, func(pos logentry.StreamPos, event []byte) error {
			if st.deleted.Contains(uint64(pos)) {
				return nil
			}
			if e := fn(pos, event); e != nil {
				fromFn = true
				return e
			}
			return nil
		})
		cerr := closeRead(&h)
		if err != nil && !fromFn {
			err = s.failLocked(err)
		}
		if err = s.failCloseLocked(err, cerr); err != nil {
			return err
		}
	}
	return nil
}

// Sync makes every write before it durable: the events, the new segments and
// streams, and the removed ones.
func (s *Store) Sync() (err error) {
	defer func() { s.reportIfBroken(err) }()
	s.lockSyncing()
	defer s.unlockSyncing()
	return syncStore(s)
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
