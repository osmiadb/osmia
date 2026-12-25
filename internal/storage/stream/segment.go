package stream

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// A segment file starts with a header of segmentHeaderSize bytes:
//
//	magic          8 bytes: "OSMIASEG"
//	version        4 bytes, big endian: segmentVersion
//	end            8 bytes, big endian: the position after the positions of
//	               a compacted segment, or 0 for generation 0
//	compacted LSN  8 bytes, big endian: the LSN of the last deletion that a
//	               compaction left out, or 0 for generation 0
//	checksum       4 bytes, big endian: the CRC-32C of the bytes before it
//
// Then come the records, one for each event, in the order of their
// positions:
//
//	position  8 bytes, big endian
//	length    4 bytes, big endian: the length of the event
//	event     the bytes of the event
//	checksum  4 bytes, big endian: the CRC-32C of the bytes before it in the
//	          record
const (
	segmentHeaderSize = 32
	segmentVersion    = 1
	// recordHeaderSize is the size of the position and the length of a
	// record, and recordOverhead the size of a record less its event.
	recordHeaderSize = 12
	recordOverhead   = recordHeaderSize + 4
)

var segmentMagic = [8]byte{'O', 'S', 'M', 'I', 'A', 'S', 'E', 'G'}

// segmentHeader is what the header of a segment file names.
type segmentHeader struct {
	end       logentry.StreamPos
	compacted logentry.LSN
}

// appendSegmentHeader appends the header h to b.
func appendSegmentHeader(b []byte, h segmentHeader) []byte {
	start := len(b)
	b = append(b, segmentMagic[:]...)
	b = binary.BigEndian.AppendUint32(b, segmentVersion)
	b = binary.BigEndian.AppendUint64(b, uint64(h.end))
	b = binary.BigEndian.AppendUint64(b, uint64(h.compacted))
	return binary.BigEndian.AppendUint32(b, crc32.Checksum(b[start:], crcTable))
}

// decodeSegmentHeader reads the header of a segment of the generation gen at
// the start of b, which has segmentHeaderSize bytes.
func decodeSegmentHeader(b []byte, gen uint32) (segmentHeader, error) {
	if len(b) != segmentHeaderSize {
		return segmentHeader{}, fmt.Errorf("the header of the segment has %d bytes, want %d", len(b), segmentHeaderSize)
	}
	switch {
	case !bytes.Equal(b[:8], segmentMagic[:]):
		return segmentHeader{}, errors.New("the file does not start with the magic bytes of a segment")
	case crc32.Checksum(b[:28], crcTable) != binary.BigEndian.Uint32(b[28:]):
		return segmentHeader{}, errors.New("the checksum of the header of the segment does not match")
	case binary.BigEndian.Uint32(b[8:]) != segmentVersion:
		return segmentHeader{}, fmt.Errorf("the segment has the format version %d, and this build reads only the format version %d", binary.BigEndian.Uint32(b[8:]), segmentVersion)
	}
	h := segmentHeader{end: logentry.StreamPos(binary.BigEndian.Uint64(b[12:])), compacted: logentry.LSN(binary.BigEndian.Uint64(b[20:]))}
	if gen == 0 && h != (segmentHeader{}) {
		return segmentHeader{}, fmt.Errorf("the header of a segment of generation 0 names the end %d and the compacted LSN %d, want 0 and 0", h.end, h.compacted)
	}
	return h, nil
}

// checkSegmentHeaderEnd fails when the header of a compacted segment names an
// end that is not after first.
func checkSegmentHeaderEnd(h segmentHeader, gen uint32, first logentry.StreamPos) error {
	if gen > 0 && h.end <= first {
		return fmt.Errorf("the header names the end %d, which is not after the first position %d", h.end, first)
	}
	return nil
}

// readSegmentHeader reads the header of the segment file f of the generation
// gen and of size bytes.
func readSegmentHeader(f vfs.File, size int64, gen uint32) (segmentHeader, error) {
	if size < segmentHeaderSize {
		return segmentHeader{}, diskerr.Corrupted(fmt.Errorf("the segment has %d bytes, fewer than the %d bytes of its header", size, segmentHeaderSize))
	}
	b := make([]byte, segmentHeaderSize)
	if err := readAt(f, b, 0); err != nil {
		return segmentHeader{}, err
	}
	h, err := decodeSegmentHeader(b, gen)
	if err != nil {
		return segmentHeader{}, diskerr.Corrupted(err)
	}
	return h, nil
}

// recordSize returns the size of the record of ev.
func recordSize(ev []byte) int64 { return recordOverhead + int64(len(ev)) }

// appendRecord appends the record of ev at the position pos to buf.
func appendRecord(buf []byte, pos logentry.StreamPos, ev []byte) []byte {
	start := len(buf)
	buf = binary.BigEndian.AppendUint64(buf, uint64(pos))
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(ev)))
	buf = append(buf, ev...)
	return binary.BigEndian.AppendUint32(buf, crc32.Checksum(buf[start:], crcTable))
}

// record is one record that a recordReader read. raw holds its bytes until
// the next read.
type record struct {
	off int64
	pos logentry.StreamPos
	raw []byte
}

// event returns the bytes of the event of r, clamped so appending cannot
// overwrite the trailing 4-byte record checksum.
func (r record) event() []byte {
	end := len(r.raw) - 4
	return r.raw[recordHeaderSize:end:end]
}

// errPartialRecord is in the chain of the error of a recordReader at a
// record that the file does not hold whole.
var errPartialRecord = errors.New("the segment ends in a part of a record")

// recordReader reads the records of a segment file one after another, with
// reads of readBufferSize bytes, from the end of its header.
type recordReader struct {
	r    *bufio.Reader
	path string
	off  int64
	size int64
	buf  []byte
}

func newRecordReader(f vfs.File, path string, size int64) *recordReader {
	body := max(size-segmentHeaderSize, 0)
	bufSize := int(min(max(body, 16), readBufferSize))
	return &recordReader{
		r:    bufio.NewReaderSize(io.NewSectionReader(f, segmentHeaderSize, body), bufSize),
		path: path, off: segmentHeaderSize, size: size,
	}
}

// next reads the next record. It returns false at the end of the file. It
// fails with the mark of corrupted data at a part of a record, with
// errPartialRecord in the chain, when a read fails, and when a checksum does
// not match.
func (rr *recordReader) next() (record, bool, error) {
	rest := rr.size - rr.off
	if rest == 0 {
		return record{}, false, nil
	}
	if rest < recordOverhead {
		return record{}, false, diskerr.Corrupted(fmt.Errorf("%w: %d bytes at offset %d of segment %s", errPartialRecord, rest, rr.off, rr.path))
	}
	if cap(rr.buf) < recordHeaderSize {
		rr.buf = make([]byte, recordHeaderSize, 256)
	}
	rr.buf = rr.buf[:recordHeaderSize]
	if _, err := io.ReadFull(rr.r, rr.buf); err != nil {
		return record{}, false, diskerr.Corrupted(fmt.Errorf("read segment %s at offset %d: %w", rr.path, rr.off, err))
	}
	length := int64(binary.BigEndian.Uint32(rr.buf[8:]))
	if length > rest-recordOverhead {
		return record{}, false, diskerr.Corrupted(fmt.Errorf("%w: a record of an event of %d bytes at offset %d of segment %s of %d bytes", errPartialRecord, length, rr.off, rr.path, rr.size))
	}
	n := int(recordOverhead + length)
	if cap(rr.buf) < n {
		grown := make([]byte, n)
		copy(grown, rr.buf[:recordHeaderSize])
		rr.buf = grown
	}
	rr.buf = rr.buf[:n]
	if _, err := io.ReadFull(rr.r, rr.buf[recordHeaderSize:]); err != nil {
		return record{}, false, diskerr.Corrupted(fmt.Errorf("read segment %s at offset %d: %w", rr.path, rr.off, err))
	}
	if got, want := crc32.Checksum(rr.buf[:n-4], crcTable), binary.BigEndian.Uint32(rr.buf[n-4:]); got != want {
		return record{}, false, diskerr.Corrupted(fmt.Errorf("the record at offset %d of segment %s has the checksum %08x, and its bytes have the checksum %08x", rr.off, rr.path, want, got))
	}
	rec := record{off: rr.off, pos: logentry.StreamPos(binary.BigEndian.Uint64(rr.buf)), raw: rr.buf}
	rr.off += int64(n)
	return rec, true, nil
}

// CheckSegment reads the size bytes of the segment file name from r, and
// fails unless the header, each record, and each checksum are whole, and the
// positions are those that the name and the header allow: from the first
// position that the name gives, one after another in generation 0, and in
// increasing order before the end of the segment after a compaction.
func CheckSegment(name string, size int64, r io.Reader) error {
	first, gen, ok := parseSegmentName(name)
	if !ok {
		return fmt.Errorf("%s is not the name of a segment", name)
	}
	if size < segmentHeaderSize {
		return fmt.Errorf("the segment %s has %d bytes, fewer than the %d bytes of its header", name, size, segmentHeaderSize)
	}
	head := make([]byte, segmentHeaderSize)
	if _, err := io.ReadFull(r, head); err != nil {
		return fmt.Errorf("read the header of the segment %s: %w", name, err)
	}
	h, err := decodeSegmentHeader(head, gen)
	if err != nil {
		return err
	}
	if err := checkSegmentHeaderEnd(h, gen, first); err != nil {
		return err
	}
	bufSize := int(min(max(size-segmentHeaderSize, 16), readBufferSize))
	rr := &recordReader{r: bufio.NewReaderSize(r, bufSize), path: name, off: segmentHeaderSize, size: size}
	for next := first; ; {
		rec, ok, err := rr.next()
		if err != nil || !ok {
			return err
		}
		if rec.pos == math.MaxUint64 {
			return fmt.Errorf("the record at offset %d of the segment %s has the position %d, which leaves no room for the end of the segment", rec.off, name, rec.pos)
		}
		if gen == 0 && rec.pos != next {
			return fmt.Errorf("the record at offset %d of the segment %s has the position %d, want %d", rec.off, name, rec.pos, next)
		}
		if gen > 0 && (rec.pos < next || rec.pos >= h.end) {
			return fmt.Errorf("the record at offset %d of the segment %s has the position %d, want one from %d up to %d", rec.off, name, rec.pos, next, h.end)
		}
		next = rec.pos + 1
	}
}

// segmentSuffix ends the name of each segment file, and tmpSuffix the name
// of a segment file that a compaction writes before it renames the file.
const (
	segmentSuffix = ".seg"
	tmpSuffix     = ".tmp"
)

// segmentName returns the name of the segment file of the generation gen of
// the segment whose first position is first: 20 decimal digits, a dash, and
// 8 hexadecimal digits, so that the names sort in the order of the positions
// and then of the generations.
func segmentName(first logentry.StreamPos, gen uint32) string {
	return fmt.Sprintf("%020d-%08x%s", first, gen, segmentSuffix)
}

// parseSegmentName returns the first position and the generation that the
// name of a segment file names.
func parseSegmentName(name string) (first logentry.StreamPos, gen uint32, ok bool) {
	base, ok := strings.CutSuffix(name, segmentSuffix)
	if !ok {
		return 0, 0, false
	}
	digits, hex, found := strings.Cut(base, "-")
	if !found || len(hex) != 8 {
		return 0, 0, false
	}
	rawFirst, ok := parseNumber(digits)
	first = logentry.StreamPos(rawFirst)
	g, err := strconv.ParseUint(hex, 16, 32)
	if !ok || err != nil || segmentName(first, uint32(g)) != name {
		return 0, 0, false
	}
	return first, uint32(g), true
}

// maxEventSize is the largest event that a record holds.
const maxEventSize = math.MaxUint32
