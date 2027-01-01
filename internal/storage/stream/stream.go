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
//	reclaiming -> RewriteGate -> syncing -> gate(IO permit) -> mu -> stampEmitter.qMu
//
// stampEmitter.drainMu -> stampEmitter.qMu is never acquired under mu.
// gate.Err takes gate.mu briefly without waiting and never acquires mu.
//
// reclaiming serializes Reclaim and Maintain calls and makes Close wait for
// any running compaction. RewriteGate serializes segment rewrites across Stores
// on a node. syncing serializes Sync, Close, the removal and directory-sync
// steps of Reclaim and Maintain, and the open/create and rename/sync steps of
// compaction; syncing is never held while a compaction copies records or waits
// for RewriteGate. mu guards in-memory metadata only and is never held across
// gate.Begin, gate.Fail, or a disk Sync, Remove, RemoveAll, or Rename, with
// one exception: an Append to the ID of a dropped stream that the Store still
// keeps releases mu, acquires syncing, begins an IO permit, and re-acquires mu
// before moveDropped renames the dropped stream's directory and syncs the
// store directory. A dropped stream stays in dropped (first as retainedDrop,
// then as removingDrop during RemoveAll) until RemoveAll of its directory
// ends, so no unlocked RemoveAll races moveDropped.
//
// Sync snapshots dirty segment handles with their written sizes and dirty
// directory generations under mu, runs the VFS syncs under syncing without mu,
// and re-locks mu to clear a segment's dirty flag only if its written size did
// not change in between, and to advance directory synced generations only to
// the snapshotted values.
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
// concurrent use: locks owns mu and the logical reclaiming/syncing locks,
// disk owns VFS/pool/gate state with no access to mu, and meta owns in-memory
// metadata guarded by mu. ReadPosition reads and compaction record copies run
// without either lock. A failure is latched in meta under mu, and the gate
// drains for it outside mu.
//
// When a write, a sync, a removal, a compaction, or a read fails with a disk
// error or corrupted data, the Store breaks and calls OnBroken once. Every
// later method returns the error that broke it.
type Store struct {
	segmentSize int64
	onBroken    func(error)
	live        *LiveTimeline
	stamps      stampEmitter

	locks storeLocks
	disk  storeDisk
	meta  storeMeta
}

// noReclaim is the nextReclaim of a Store with nothing to remove.
const noReclaim = logentry.LSN(math.MaxUint64)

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
	// stream is in storeMeta.dropped.
	dropLSN logentry.LSN
	// dirExists says that the directory of the stream exists.
	dirExists bool
	// dirGen advances whenever a segment is created or removed; dirSynced is
	// the highest generation made durable by a directory Sync.
	dirGen    uint64
	dirSynced uint64
}

func (st *stream) dirDirty() bool { return st.dirGen != st.dirSynced }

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
	s := &Store{
		segmentSize: opts.SegmentSize,
		onBroken:    opts.OnBroken,
		live:        live,
		disk: storeDisk{
			fs:   fsys,
			dir:  dir,
			gate: iogate.New(breakRuns),
		},
		meta: storeMeta{
			streams:     map[logentry.StreamID]*stream{},
			nextReclaim: noReclaim,
		},
	}
	s.locks.init()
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
	s.disk.files = filepool.Attach(pool, fsys.Open, func(err error) {
		err = diskerr.Corrupted(fmt.Errorf("close a segment file of the stream store in %s: %w", dir, err))
		s.disk.closeFailed.CompareAndSwap(nil, &err)
	})
	st, err := s.open(roots)
	if err != nil {
		// The mark of diskerr goes outside, so that it holds the name of
		// the file.
		return nil, diskerr.Outside(errors.Join(err, s.disk.files.Close()))
	}
	return st, nil
}

// open reads the directory of s for Open.
func (s *Store) open(roots map[logentry.StreamID]StreamRoot) (*Store, error) {
	fsys, dir := s.disk.fs, s.disk.dir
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
		s.meta.streams[id] = st
		for i, seg := range st.segments {
			switch {
			case i == len(st.segments)-1:
			case seg.live == 0:
				s.meta.mayReclaim(seg.retired)
			case seg.compactable():
				s.meta.mayReclaim(seg.compactLSN)
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(roots)) {
		root := roots[id]
		if _, ok := s.meta.streams[id]; ok || root.End == 0 {
			continue
		}
		if err := checkGap(id, &root, 0, root.End); err != nil {
			return nil, fmt.Errorf("open the stream store in %s: %w", dir, err)
		}
		s.meta.streams[id] = &stream{id: id, dir: filepath.Join(dir, formatNumber(uint64(id))), end: root.End, deleted: *root.Deleted.Clone()}
	}
	stamps := s.meta.initErasure(s.live)
	s.meta.refreshMaxSegmentBytes(s.segmentSize)
	s.stamps.enqueue(stamps)
	s.drainStamps(stamps)
	return s, nil
}

// load reads the segments of the stream id in the directory path, whose
// root is root. A compactable segment is compactable from LSN 0: its deleted
// positions are in the root.
func (s *Store) load(id logentry.StreamID, path string, root StreamRoot) (*stream, error) {
	st := &stream{id: id, dir: path, dirExists: true, end: root.End, deleted: *root.Deleted.Clone()}
	names, err := s.disk.fs.List(path)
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
	info, err := s.disk.fs.Stat(path)
	if err != nil {
		return nil, diskerr.Corrupted(err)
	}
	file := &segFile{path: path, gen: gen, size: info.Size()}
	seg := &segment{first: first, end: limit, file: file}
	handle, err := s.disk.files.Open(path)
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
	var ids []logentry.StreamID
	s.locks.withMu(func() {
		for _, id := range slices.Sorted(maps.Keys(s.meta.streams)) {
			if s.meta.streams[id].end > 0 {
				ids = append(ids, id)
			}
		}
	})
	return ids
}

// Len returns the end of the stream id: the number of the events that it
// got, the deleted ones too. A stream that never got an event, and a stream
// that Delete dropped, have 0.
func (s *Store) Len(id logentry.StreamID) logentry.StreamPos {
	var end logentry.StreamPos
	s.locks.withMu(func() {
		if st, ok := s.meta.streams[id]; ok {
			end = st.end
		}
	})
	return end
}

// Root returns the end and a copy of the deleted positions of the stream id,
// as the root of the owner names them. ok is false for a stream with no
// position, and for a stream that Delete dropped. The copy costs one step
// for each entry of the bitmap of the deleted positions.
func (s *Store) Root(id logentry.StreamID) (root StreamRoot, ok bool) {
	s.locks.withMu(func() {
		st, found := s.meta.streams[id]
		if !found || st.end == 0 {
			return
		}
		root = StreamRoot{End: st.end, Deleted: *st.deleted.Clone()}
		ok = true
	})
	return root, ok
}

// reportIfBroken calls OnBroken with the error that broke the Store, once,
// when err is non-nil and the Store is broken. The caller holds no lock.
func (s *Store) reportIfBroken(err error) {
	if err == nil {
		return
	}
	berr := s.disk.gate.Err()
	call := false
	s.locks.withMu(func() {
		call = berr != nil && !s.meta.reported && s.onBroken != nil
		if call {
			s.meta.reported = true
		}
	})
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
	syncing := false
	defer func() {
		if syncing {
			s.locks.unlockSyncing()
		}
	}()
	for {
		var (
			needSyncing bool
			checkErr    error
			toFail      opt.Val[breakage]
		)
		s.locks.withMu(func() {
			toFail, checkErr = s.meta.checkState(s.disk.closeFailed.Load(), false)
			if checkErr != nil || toFail.IsSome() {
				return
			}
			var target appendTarget
			target, checkErr = s.meta.checkAppend(id, s.disk.streamDir(id), position, events, syncing)
			switch target.(type) {
			case appendAfterSync:
				needSyncing = true
			case appendNew, appendExisting:
			}
		})
		if checkErr != nil {
			return checkErr
		}
		if b, ok := toFail.Get(); ok {
			return s.drain(b)
		}
		if needSyncing {
			s.locks.lockSyncing()
			syncing = true
			continue
		}
		appendGapStarts()
		// Acquire the IO permit strictly outside mu so waiting on gate.Fail's
		// drain never holds mu (and Len/Root stay unblocked).
		permit, berr := s.disk.beginIO()
		if berr != nil {
			s.locks.withMu(func() {
				if s.meta.closed || s.meta.closing {
					checkErr = ErrClosed
				}
			})
			if checkErr != nil {
				return checkErr
			}
			return berr
		}
		var (
			ended        bool
			retrySyncing bool
			failErr      opt.Val[breakage]
		)
		func() {
			defer func() {
				if !ended {
					s.disk.endIO(permit)
				}
			}()
			s.locks.withMu(func() {
				toFail, checkErr = s.meta.checkState(s.disk.closeFailed.Load(), false)
				if checkErr != nil || toFail.IsSome() {
					return
				}
				target, terr := s.meta.checkAppend(id, s.disk.streamDir(id), position, events, syncing)
				if terr != nil {
					checkErr = terr
					return
				}
				var st *stream
				switch t := target.(type) {
				case appendAfterSync:
					retrySyncing = true
					return
				case appendExisting:
					st = t.st
				case appendNew:
					st = &stream{id: id, dir: s.disk.streamDir(id)}
					if merr := s.moveDropped(permit, st.dir); merr != nil {
						failErr = opt.Some(s.meta.latch(fmt.Errorf("append %d events to stream %d at position %d: %w", len(events), id, position, diskerr.WriteFailed(merr))))
						return
					}
					s.meta.streams[id] = st
				}
				rem := events
				for len(rem) > 0 {
					seg, aerr := s.appendable(permit, st, recordSize(rem[0]))
					if aerr != nil {
						failErr = opt.Some(s.meta.latch(fmt.Errorf("append %d events to stream %d at position %d: %w", len(rem), id, st.end, diskerr.WriteFailed(aerr))))
						return
					}
					n, size := 0, seg.file.size
					for n < len(rem) && (n == 0 || size+recordSize(rem[n]) <= s.segmentSize) {
						size += recordSize(rem[n])
						n++
					}
					buf := make([]byte, 0, size-seg.file.size)
					for i, ev := range rem[:n] {
						buf = appendRecord(buf, st.end+logentry.StreamPos(i), ev)
					}
					if _, werr := seg.w.WriteAt(buf, seg.file.size); werr != nil {
						failErr = opt.Some(s.meta.latch(fmt.Errorf("append %d events to stream %d at position %d: %w", len(rem), id, st.end, diskerr.WriteFailed(werr))))
						return
					}
					off := seg.file.size
					for i, ev := range rem[:n] {
						seg.file.addRecord(seg.file.records+uint64(i), off)
						off += recordSize(ev)
					}
					seg.file.size = size
					if size > s.meta.maxSegmentBytes.Load() {
						s.meta.maxSegmentBytes.Store(size)
					}
					seg.file.records += uint64(n)
					seg.end += logentry.StreamPos(n)
					seg.live += uint64(n)
					seg.dirty = true
					st.end += logentry.StreamPos(n)
					rem = rem[n:]
				}
			})
			ended = true
			s.disk.endIO(permit)
		}()
		if retrySyncing {
			s.locks.lockSyncing()
			syncing = true
			continue
		}
		if checkErr != nil {
			return checkErr
		}
		if b, ok := toFail.Get(); ok {
			return s.drain(b)
		}
		if b, ok := failErr.Get(); ok {
			return s.drain(b)
		}
		return nil
	}
}

// appendTarget is the stream that an Append which passed checkAppend writes
// to.
//
//sumtype:decl
type appendTarget interface{ isAppendTarget() }

// appendExisting is a stream that the Store has.
type appendExisting struct{ st *stream }

// appendNew is a stream that the Append makes.
type appendNew struct{}

// appendAfterSync is a stream that the Append can make only while it holds
// syncing: a dropped stream has the directory of its ID. Moving that directory
// must be serialized against an unlocked RemoveAll of it.
type appendAfterSync struct{}

func (appendExisting) isAppendTarget()  {}
func (appendNew) isAppendTarget()       {}
func (appendAfterSync) isAppendTarget() {}

// checkAppend checks an Append of events at position to the stream id, whose
// directory is dir, against the metadata of this critical section. syncing
// says that the caller holds syncing. The caller holds mu.
func (m *storeMeta) checkAppend(id logentry.StreamID, dir string, position logentry.StreamPos, events [][]byte, syncing bool) (appendTarget, error) {
	fail := func(format string, args ...any) (appendTarget, error) {
		return nil, fmt.Errorf("append %d events to stream %d at position %d: "+format, append([]any{len(events), id, position}, args...)...)
	}
	for i, ev := range events {
		if int64(len(ev)) > maxEventSize {
			return fail("event %d has %d bytes, more than the %d bytes of a record", i, len(ev), int64(maxEventSize))
		}
	}
	st, ok := m.streams[id]
	var end logentry.StreamPos
	if ok {
		end = st.end
	}
	if position != end {
		return fail("the stream ends at position %d", end)
	}
	if uint64(len(events)) > math.MaxUint64-uint64(end) {
		return fail("the positions would pass the highest position")
	}
	switch {
	case ok:
		return appendExisting{st: st}, nil
	case !syncing && m.hasDroppedDir(dir):
		return appendAfterSync{}, nil
	}
	return appendNew{}, nil
}

// moveDropped moves the directory of the dropped stream that has the
// directory dir, when the Store keeps one, to the name of a dropped stream,
// and syncs the directory of the store, so that a new stream can have dir.
// The caller holds syncing, an IO permit, and mu.
func (s *Store) moveDropped(_ ioPermit, dir string) error {
	for _, entry := range s.meta.dropped {
		switch d := entry.(type) {
		case retainedDrop:
			if d.st.dir != dir || !d.st.dirExists {
				continue
			}
			moved := dir + "." + formatNumber(uint64(d.st.dropLSN))
			// The files of the new stream take the paths of these files.
			if err := s.disk.evictPaths(streamPaths(d.st)); err != nil {
				return err
			}
			if err := s.disk.fs.Rename(dir, moved); err != nil {
				return err
			}
			d.st.dir = moved
			for _, seg := range d.st.segments {
				for _, f := range []*segFile{seg.file, seg.prev} {
					if f != nil {
						f.path = filepath.Join(moved, filepath.Base(f.path))
					}
				}
			}
			return s.disk.syncDir(s.disk.dir)
		case removingDrop:
		}
	}
	return nil
}

// appendable returns the segment of st that gets the next record, of next
// bytes, and opens it for writing. It starts a new segment when the last
// segment does not end at the end of st, when its file is a compaction, or
// when the record does not fit in the last segment and that segment has an
// event. The caller holds an IO permit and mu.
func (s *Store) appendable(_ ioPermit, st *stream, next int64) (*segment, error) {
	if last := st.lastSegment(); last != nil && last.end == st.end && !last.sealed && last.file.gen == 0 {
		if last.file.records == 0 || last.file.size+next <= s.segmentSize {
			if last.w == nil {
				f, err := s.disk.fs.OpenReadWrite(last.file.path)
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
			s.meta.mayReclaim(last.retired)
		case last.compactable():
			s.meta.mayReclaim(last.compactLSN)
		}
	}
	if !st.dirExists {
		if err := s.disk.fs.Mkdir(st.dir); err != nil {
			return nil, err
		}
		st.dirExists = true
		s.meta.rootGen++
	}
	seg := &segment{first: st.end, end: st.end, file: &segFile{path: filepath.Join(st.dir, segmentName(st.end, 0))}}
	f, err := s.disk.fs.Create(seg.file.path)
	if err != nil {
		return nil, err
	}
	seg.w = f
	st.segments = append(st.segments, seg)
	st.dirGen++
	if _, err := f.WriteAt(appendSegmentHeader(nil, segmentHeader{}), 0); err != nil {
		return nil, err
	}
	seg.file.size = segmentHeaderSize
	if seg.file.size > s.meta.maxSegmentBytes.Load() {
		s.meta.maxSegmentBytes.Store(seg.file.size)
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
	var (
		checkErr error
		toFail   opt.Val[breakage]
		stamps   []SegStamp
	)
	s.locks.withMu(func() {
		toFail, checkErr = s.meta.checkState(s.disk.closeFailed.Load(), false)
		if checkErr != nil || toFail.IsSome() {
			return
		}
		st, ok := s.meta.streams[id]
		if !ok {
			if drop && len(ranges) == 0 {
				return
			}
			checkErr = fmt.Errorf("delete %d ranges of the positions of stream %d: the stream has no position", len(ranges), id)
			return
		}
		for j, r := range ranges {
			switch {
			case r.Start >= r.End:
				checkErr = fmt.Errorf("delete %d ranges of the positions of stream %d: range %d starts at %d, which is not before its end %d", len(ranges), id, j, r.Start, r.End)
				return
			case j > 0 && r.Start < ranges[j-1].End:
				checkErr = fmt.Errorf("delete %d ranges of the positions of stream %d: range %d starts at %d, before the end %d of the range before it", len(ranges), id, j, r.Start, ranges[j-1].End)
				return
			case r.End > st.end:
				checkErr = fmt.Errorf("delete %d ranges of the positions of stream %d: range %d ends at %d, after the end %d of the stream", len(ranges), id, j, r.End, st.end)
				return
			}
		}
		for _, r := range ranges {
			s.deleteRange(st, r, lsn, erase, &stamps)
		}
		if drop {
			st.dropLSN = lsn
			delete(s.meta.streams, id)
			s.meta.dropped = append(s.meta.dropped, retainedDrop{st: st})
			s.meta.mayReclaim(lsn)
		}
		s.stamps.enqueue(stamps)
	})
	if checkErr != nil {
		return checkErr
	}
	if b, ok := toFail.Get(); ok {
		return s.drain(b)
	}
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
				s.meta.mayReclaim(lsn)
			}
		case !was && seg.compactable():
			seg.compactLSN = lsn
			if canReclaim || stamped {
				s.meta.mayReclaim(lsn)
			}
		case stamped:
			s.meta.mayReclaim(lsn)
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
	var (
		checkErr error
		toFail   opt.Val[breakage]
		readErr  error
		failErr  opt.Val[breakage]
	)
	s.locks.withMu(func() {
		toFail, checkErr = s.meta.checkState(s.disk.closeFailed.Load(), false)
		if checkErr != nil || toFail.IsSome() {
			return
		}
		st, ok := s.meta.streams[id]
		if !ok {
			return
		}
		for _, seg := range st.segments {
			if seg.live == 0 {
				continue
			}
			h, oerr := s.disk.files.Open(seg.file.path)
			if oerr != nil {
				failErr = opt.Some(s.meta.latch(diskerr.Corrupted(oerr)))
				return
			}
			fromFn := false
			rerr := read(seg.first, seg.end, seg.file, h.File(), false, func(pos logentry.StreamPos, event []byte) error {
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
			if rerr != nil {
				if fromFn {
					readErr = rerr
				} else {
					failErr = opt.Some(s.meta.latch(rerr))
				}
			}
			if cerr != nil {
				failErr = opt.Some(s.meta.latch(cerr))
			}
			if rerr != nil || cerr != nil {
				return
			}
		}
	})
	if checkErr != nil {
		return checkErr
	}
	if b, ok := toFail.Get(); ok {
		return s.drain(b)
	}
	b, ok := failErr.Get()
	switch {
	case !ok:
		return readErr
	case readErr == nil:
		return s.drain(b)
	}
	return errors.Join(readErr, s.drain(b))
}

// Sync makes every write before it durable: the events, the new segments and
// streams, and the removed ones.
func (s *Store) Sync() (err error) {
	defer func() { s.reportIfBroken(err) }()
	s.locks.lockSyncing()
	defer s.locks.unlockSyncing()
	return s.syncStore(false)
}

// all returns the streams of the Store, and then the retained dropped streams
// that it keeps, in a fixed order.
func (m *storeMeta) all() []*stream {
	out := make([]*stream, 0, len(m.streams)+len(m.dropped))
	for _, id := range slices.Sorted(maps.Keys(m.streams)) {
		out = append(out, m.streams[id])
	}
	for _, entry := range m.dropped {
		switch d := entry.(type) {
		case retainedDrop:
			out = append(out, d.st)
		case removingDrop:
		}
	}
	return out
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
