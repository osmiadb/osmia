package stream

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"sort"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const defectStreamReadSkipsChecksums = "stream_read_skips_checksums"

// ReadPosition returns the bytes of the event at the position pos of the
// stream id, as a snapshot of the owner at the LSN lsn reads it: of the
// dropped stream with that ID that the Store keeps when the snapshot is
// before its drop, and of the stream with that ID otherwise. It reads the
// event also when it is deleted, as long as the file that the snapshot reads
// holds it: the file of the generation before a compaction, for a snapshot
// before its compacted LSN, and the latest file otherwise. The owner reads
// through a snapshot that decides which positions it sees, and keeps the
// files of those positions with the LSN of the snapshot in Reclaim. It holds
// the lock of the Store only to find the record and to open its file, and
// not during the read. Reclaim evicts a file before it removes it, so the
// file closes when the reads that use it end.
//
// ReadPosition fails with ErrNotFound when the Store does not hold the
// position: it is at the end of the stream or after it, it is deleted and
// its segment was removed or compacted, or the stream does not exist. It
// fails with the mark of corrupted data when the record cannot be read, does
// not hold a whole event, or has a checksum that does not match, and when a
// position that is not deleted is in no segment.
func (s *Store) ReadPosition(id logentry.StreamID, lsn logentry.LSN, pos logentry.StreamPos) (_ []byte, err error) {
	defer func() { s.reportIfBroken(err) }()
	r, failErr, err := s.locate(id, lsn, pos)
	if b, ok := failErr.Get(); ok {
		return nil, s.drain(b)
	}
	if err != nil {
		if errors.Is(err, ErrNotFound) || errors.Is(err, ErrClosed) {
			return nil, fmt.Errorf("read the event at position %d of stream %d: %w", pos, id, err)
		}
		return nil, err
	}
	event, err := r.read()
	cerr := closeRead(&r.h)
	if err == nil && cerr == nil {
		return event, nil
	}
	if err != nil {
		err = fmt.Errorf("read the event at position %d of stream %d in segment %s: %w", pos, id, r.path, err)
		if !errors.Is(err, ErrNotFound) {
			err = s.fail(err)
		}
	}
	return nil, s.failClose(err, cerr)
}

// located is where ReadPosition reads a record: the open file h at path of
// size bytes, from the entry m of its sparse index, of the segment whose
// first position is first. dense says that the file holds every position of
// the segment.
type located struct {
	h     filepool.Handle[vfs.File]
	path  string
	size  int64
	m     mark
	first logentry.StreamPos
	pos   logentry.StreamPos
	dense bool
}

// locate finds the record of the position pos of the stream id, as a
// snapshot at lsn reads it, and opens its file. Any error that must break the
// Store is latched and returned as failErr, which ReadPosition gives to drain
// outside mu.
func (s *Store) locate(id logentry.StreamID, lsn logentry.LSN, pos logentry.StreamPos) (loc located, failErr opt.Val[breakage], err error) {
	s.locks.withMu(func() {
		failErr, err = s.meta.checkState(s.disk.closeFailed.Load(), false)
		if err != nil || failErr.IsSome() {
			return
		}
		st, ok := s.meta.streams[id]
		if d, found := s.meta.droppedForRead(id, lsn); found {
			st, ok = d, true
		}
		if !ok || pos >= st.end {
			err = ErrNotFound
			return
		}
		i := st.segmentOf(pos)
		if i < 0 {
			if st.deleted.Contains(uint64(pos)) {
				err = ErrNotFound
				return
			}
			failErr = opt.Some(s.meta.latch(fmt.Errorf("read the event at position %d of stream %d: %w", pos, id, diskerr.Corrupted(fmt.Errorf("no segment holds the position, and it is not deleted")))))
			return
		}
		seg := st.segments[i]
		file := seg.file
		if seg.prev != nil && lsn < file.compacted {
			file = seg.prev
		}
		delta := uint64(pos - seg.first)
		j := sort.Search(len(file.marks), func(j int) bool { return uint64(file.marks[j].delta) > delta }) - 1
		if j < 0 {
			// The first record of a compacted file is after pos.
			if st.deleted.Contains(uint64(pos)) {
				err = ErrNotFound
				return
			}
			failErr = opt.Some(s.meta.latch(fmt.Errorf("read the event at position %d of stream %d: %w", pos, id, diskerr.Corrupted(fmt.Errorf("the file %s of the segment does not hold the position, and it is not deleted", file.path)))))
			return
		}
		h, oerr := s.disk.files.Open(file.path)
		if oerr != nil {
			failErr = opt.Some(s.meta.latch(fmt.Errorf("read the event at position %d of stream %d: %w", pos, id, diskerr.Corrupted(oerr))))
			return
		}
		loc = located{h: h, path: file.path, size: file.size, m: file.marks[j], first: seg.first, pos: pos, dense: file.gen == 0}
	})
	return loc, failErr, err
}

// read reads the record of r. It fails with ErrNotFound when a file that is
// not dense does not hold the position.
func (r located) read() ([]byte, error) {
	// Every record from the mark up to the one of the position starts less
	// than markEvery bytes after the mark, so one read holds their headers.
	off := int64(r.m.offset)
	buf := make([]byte, min(markEvery+recordHeaderSize, r.size-off))
	if err := readAt(r.h.File(), buf, off); err != nil {
		return nil, err
	}
	want := r.first + logentry.StreamPos(r.m.delta)
	for at := 0; ; {
		start := off + int64(at)
		if start >= r.size || at >= markEvery {
			// The next record is in the range of the next entry of the
			// index, whose position is after pos.
			if r.dense {
				return nil, diskerr.Corrupted(fmt.Errorf("the record of position %d does not start within %d bytes of the entry of the sparse index at offset %d", r.pos, markEvery, off))
			}
			return nil, ErrNotFound
		}
		if len(buf)-at < recordHeaderSize {
			return nil, diskerr.Corrupted(fmt.Errorf("the segment has %d bytes after the record at offset %d, fewer than a record", len(buf)-at, start))
		}
		pos := logentry.StreamPos(binary.BigEndian.Uint64(buf[at:]))
		length := int64(binary.BigEndian.Uint32(buf[at+8:]))
		switch {
		case pos < want || (r.dense && pos != want):
			return nil, diskerr.Corrupted(fmt.Errorf("the record at offset %d has the position %d, and the position after the record before it is %d", start, pos, want))
		case length > r.size-start-recordOverhead:
			return nil, diskerr.Corrupted(fmt.Errorf("the record at offset %d has an event of %d bytes, which passes the end of the segment at %d", start, length, r.size))
		case pos > r.pos:
			if r.dense {
				return nil, diskerr.Corrupted(fmt.Errorf("the record at offset %d has the position %d, after the position %d", start, pos, r.pos))
			}
			return nil, ErrNotFound
		case pos < r.pos:
			at += int(recordOverhead + length)
			want = pos + 1
			continue
		}
		record := buf[at:]
		if int64(len(record)) < recordOverhead+length {
			record = make([]byte, recordOverhead+length)
			if err := readAt(r.h.File(), record, start); err != nil {
				return nil, err
			}
		}
		record = record[:recordOverhead+length]
		n := len(record)
		if !testport.Enabled || !testport.Defect(defectStreamReadSkipsChecksums) {
			if got, want := crc32.Checksum(record[:n-4], crcTable), binary.BigEndian.Uint32(record[n-4:]); got != want {
				return nil, diskerr.Corrupted(fmt.Errorf("the record at offset %d has the checksum %08x, and its bytes have the checksum %08x", start, want, got))
			}
		}
		return append([]byte(nil), record[recordHeaderSize:n-4]...), nil
	}
}

// readAt fills buf from the offset off of f. A short read is corrupted
// data.
func readAt(f vfs.File, buf []byte, off int64) error {
	n, err := f.ReadAt(buf, off)
	if n == len(buf) {
		return nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return diskerr.Corrupted(fmt.Errorf("read %d bytes at offset %d: %w", len(buf), off, err))
}

// read calls fn with the position and the bytes of each record of the file
// f of file, a file of the segment of the positions from first up to end,
// after its header. With index, it also counts the
// records of file and builds its sparse index; otherwise it checks that the
// file has the records that the Store counted. The positions of a file of
// generation 0 follow one another from first; those of a compaction
// increase, from first up to end. read
// fails when the file does not hold whole records at such positions, when a
// checksum does not match, or when a read fails. These errors have the mark
// of corrupted data. The errors of fn have no mark.
func read(first, end logentry.StreamPos, file *segFile, f vfs.File, index bool, fn func(pos logentry.StreamPos, event []byte) error) error {
	if index {
		file.marks, file.records = nil, 0
	}
	rr := newRecordReader(f, file.path, file.size)
	next := first
	var count uint64
	for {
		rec, ok, err := rr.next()
		switch {
		case err != nil:
			return err
		case !ok:
			if !index && count != file.records {
				return diskerr.Corrupted(fmt.Errorf("segment %s holds %d events, and the stream store wrote %d", file.path, count, file.records))
			}
			return nil
		case rec.pos < next || rec.pos >= end || (file.gen == 0 && rec.pos != next):
			return diskerr.Corrupted(fmt.Errorf("segment %s has a record of the position %d at offset %d, and the segment holds the positions from %d up to %d after the position %d", file.path, rec.pos, rec.off, first, end, next))
		case index && rec.off > math.MaxUint32:
			return diskerr.Corrupted(fmt.Errorf("segment %s has a record at offset %d, after the largest offset %d of a record of a segment", file.path, rec.off, uint64(math.MaxUint32)))
		}
		if index {
			file.addRecord(uint64(rec.pos-first), rec.off)
			file.records++
		}
		if err := fn(rec.pos, rec.event()); err != nil {
			return err
		}
		count++
		next = rec.pos + 1
	}
}

// closeRead releases h, which a read opened, and returns the error of a
// close of a segment file of the Store that the release made.
func closeRead(h *filepool.Handle[vfs.File]) error {
	if err := h.Release(); err != nil {
		return diskerr.Corrupted(err)
	}
	return nil
}

// closeFile closes f, which a read opened outside the files of a Store.
func closeFile(f vfs.File) error {
	if err := f.Close(); err != nil {
		return diskerr.Corrupted(err)
	}
	return nil
}
