package stream

import (
	"bufio"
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
)

// ReadPosition returns the bytes of the event at the position pos of the
// stream id, as a snapshot of the owner at the LSN lsn reads it: of the
// dropped stream with that ID that the Store keeps when the snapshot is
// before its drop, and of the stream with that ID otherwise. It reads the
// event also when it is deleted, as long as its segment is on the disk: the
// owner reads through a snapshot that decides which positions it sees, and
// keeps the segments of those positions with the LSN of the snapshot in
// Reclaim. It holds the lock of the Store only to find the record, and not
// during the read.
//
// ReadPosition fails with ErrNotFound when the Store does not hold the
// position: it is at the end of the stream or after it, it is deleted and
// its segment was removed, or the stream does not exist. It fails with the
// mark of corrupted data when the record cannot be read, does not hold a
// whole event, or has a checksum that does not match, and when a position
// that is not deleted is in no segment.
func (s *Store) ReadPosition(id uint64, lsn logentry.LSN, pos uint64) ([]byte, error) {
	r, err := s.locate(id, lsn, pos)
	if err != nil {
		return nil, fmt.Errorf("read the event at position %d of stream %d: %w", pos, id, err)
	}
	event, err := r.read(s.fs)
	if err != nil {
		return nil, fmt.Errorf("read the event at position %d of stream %d in segment %s: %w", pos, id, r.path, err)
	}
	return event, nil
}

// located is where ReadPosition reads a record: the segment at path of size
// bytes, from the entry m of its sparse index up to the record of the index
// index.
type located struct {
	path  string
	size  int64
	m     mark
	index uint64
}

// locate finds the record of the position pos of the stream id, as a
// snapshot at lsn reads it.
func (s *Store) locate(id uint64, lsn logentry.LSN, pos uint64) (located, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(); err != nil {
		return located{}, err
	}
	st, ok := s.streams[id]
	for _, d := range s.dropped {
		// The first drop after lsn is of the stream that the snapshot reads.
		if d.id == id && d.dropLSN > lsn {
			st, ok = d, true
			break
		}
	}
	if !ok || pos >= st.end {
		return located{}, ErrNotFound
	}
	i := st.segmentOf(pos)
	if i < 0 {
		if st.deleted.Contains(pos) {
			return located{}, ErrNotFound
		}
		return located{}, diskerr.Corrupted(fmt.Errorf("no segment holds the position, and it is not deleted"))
	}
	seg := st.segments[i]
	index := pos - seg.first
	j := sort.Search(len(seg.marks), func(j int) bool { return uint64(seg.marks[j].index) > index }) - 1
	return located{path: seg.path, size: seg.size, m: seg.marks[j], index: index}, nil
}

// read reads the record of r from the file system fsys.
func (r located) read(fsys vfs.FS) (_ []byte, err error) {
	f, err := fsys.Open(r.path)
	if err != nil {
		return nil, diskerr.Corrupted(err)
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, diskerr.Corrupted(cerr))
		}
	}()
	// Every record from the mark up to the one of index starts less than
	// markEvery bytes after the mark, so one read holds their headers.
	off := int64(r.m.offset)
	buf := make([]byte, min(markEvery+headerSize, r.size-off))
	if err := readAt(f, buf, off); err != nil {
		return nil, err
	}
	at := 0
	for index := uint64(r.m.index); ; index++ {
		if len(buf)-at < headerSize {
			return nil, diskerr.Corrupted(fmt.Errorf("the record of index %d at offset %d does not start within %d bytes of the entry of the sparse index at offset %d", r.index, off+int64(at), markEvery, off))
		}
		length := binary.BigEndian.Uint64(buf[at:])
		start := off + int64(at)
		if length > uint64(r.size-start-headerSize) {
			return nil, diskerr.Corrupted(fmt.Errorf("the record at offset %d has the length %d, which passes the end of the segment at %d", start, length, r.size))
		}
		if index < r.index {
			at += headerSize + int(length)
			continue
		}
		record := buf[at:]
		if uint64(len(record)) < headerSize+length {
			record = make([]byte, headerSize+length)
			if err := readAt(f, record, start); err != nil {
				return nil, err
			}
		}
		event := record[headerSize : headerSize+length]
		if got, want := checksum(record[:8], event), binary.BigEndian.Uint32(record[8:]); got != want {
			return nil, diskerr.Corrupted(fmt.Errorf("the event at offset %d has the checksum %08x, and its bytes have the checksum %08x", start, want, got))
		}
		return append([]byte(nil), event...), nil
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

// read calls fn with the position and the bytes of each event of seg, and
// returns the number of events. With index, it also builds the sparse index
// of seg. It fails when the size of seg is not whole records, when a
// checksum does not match, or when a read fails. These errors have the mark
// of corrupted data. The errors of fn have no mark.
func (s *Store) read(seg *segment, index bool, fn func(pos uint64, event []byte) error) (count uint64, err error) {
	f, err := s.fs.Open(seg.path)
	if err != nil {
		return 0, diskerr.Corrupted(err)
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, diskerr.Corrupted(cerr))
		}
	}()
	if index {
		seg.marks = nil
	}
	r := bufio.NewReaderSize(io.NewSectionReader(f, 0, seg.size), readBufferSize)
	var header [headerSize]byte
	for off := int64(0); off < seg.size; {
		rest := seg.size - off
		if rest < headerSize {
			return count, diskerr.Corrupted(fmt.Errorf("segment %s has %d bytes after its last whole event, at offset %d", seg.path, rest, off))
		}
		if index && off > math.MaxUint32 {
			return count, diskerr.Corrupted(fmt.Errorf("segment %s has a record at offset %d, after the largest offset %d of a record of a segment", seg.path, off, uint64(math.MaxUint32)))
		}
		if _, err := io.ReadFull(r, header[:]); err != nil {
			return count, diskerr.Corrupted(fmt.Errorf("read segment %s at offset %d: %w", seg.path, off, err))
		}
		length := binary.BigEndian.Uint64(header[:8])
		if length > uint64(rest-headerSize) {
			return count, diskerr.Corrupted(fmt.Errorf("segment %s has %d bytes after its last whole event, at offset %d", seg.path, rest, off))
		}
		event := make([]byte, length)
		if _, err := io.ReadFull(r, event); err != nil {
			return count, diskerr.Corrupted(fmt.Errorf("read segment %s at offset %d: %w", seg.path, off, err))
		}
		if got, want := checksum(header[:8], event), binary.BigEndian.Uint32(header[8:]); got != want {
			return count, diskerr.Corrupted(fmt.Errorf("the event at offset %d of segment %s has the checksum %08x, and its bytes have the checksum %08x", off, seg.path, want, got))
		}
		if index {
			seg.addRecord(count, off)
		}
		if err := fn(seg.first+count, event); err != nil {
			return count, err
		}
		count++
		off += headerSize + int64(length)
	}
	return count, nil
}

// wholeRecords reads the records of the file f of size bytes, up to n
// events, and returns the size of the records that it read and their
// number. It stops at the end of the file, and before a part of a record.
// It fails when a record before them has a checksum that does not match.
func wholeRecords(f vfs.File, size int64, n uint64) (int64, uint64, error) {
	r := bufio.NewReaderSize(io.NewSectionReader(f, 0, size), readBufferSize)
	var header [headerSize]byte
	off, count := int64(0), uint64(0)
	for count < n && size-off >= headerSize {
		if _, err := io.ReadFull(r, header[:]); err != nil {
			return 0, 0, diskerr.Corrupted(err)
		}
		length := binary.BigEndian.Uint64(header[:8])
		if length > uint64(size-off-headerSize) {
			break
		}
		event := make([]byte, length)
		if _, err := io.ReadFull(r, event); err != nil {
			return 0, 0, diskerr.Corrupted(err)
		}
		if got, want := checksum(header[:8], event), binary.BigEndian.Uint32(header[8:]); got != want {
			return 0, 0, diskerr.Corrupted(fmt.Errorf("the event at offset %d has the checksum %08x, and its bytes have the checksum %08x", off, want, got))
		}
		off += headerSize + int64(length)
		count++
	}
	return off, count, nil
}

// closeRead closes f, which a read opened.
func closeRead(f vfs.File) error {
	if err := f.Close(); err != nil {
		return diskerr.Corrupted(err)
	}
	return nil
}

// recordSize returns the size of the record of ev.
func recordSize(ev []byte) int64 { return headerSize + int64(len(ev)) }

// appendRecord appends the record of ev to buf.
func appendRecord(buf, ev []byte) []byte {
	start := len(buf)
	buf = binary.BigEndian.AppendUint64(buf, uint64(len(ev)))
	sum := checksum(buf[start:], ev)
	buf = binary.BigEndian.AppendUint32(buf, sum)
	return append(buf, ev...)
}

// checksum returns the CRC-32C of length and then event.
func checksum(length, event []byte) uint32 {
	return crc32.Update(crc32.Checksum(length, crcTable), crcTable, event)
}
