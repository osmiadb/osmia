package commitlog

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/version"
)

// The files of a CommitLog directory are:
//
//   - LOCK, which an open CommitLog locks,
//   - the segments, each named by a 20-digit monotonic sequence number,
//     such as 00000000000000000001.wal.
//
// The CommitLog writes a new segment to a name that ends in .tmp, syncs it,
// and then renames it. So a segment under its own name always has its whole
// header. Open removes the segments whose names end in .tmp.
//
// All numbers are little endian. Each segment header carries the shard table
// extension, and a checksum covers both the fixed header and the extension.
const (
	lockName      = "LOCK"
	segmentSuffix = ".wal"
	tmpSuffix     = ".tmp"
	seqDigits     = 20
)

// formatVersion is the format version that this build writes, and the only
// one that it reads.
var formatVersion = version.FormatVersion()

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// checksum returns the CRC32C of the parts, one after the other.
func checksum(parts ...[]byte) uint32 {
	var c uint32
	for _, p := range parts {
		c = crc32.Update(c, castagnoli, p)
	}
	return c
}

// segmentName returns the name of the segment with sequence number seq.
func segmentName(seq uint64) string {
	return fmt.Sprintf("%0*d%s", seqDigits, seq, segmentSuffix)
}

// parseSegmentName returns the sequence number in the name of a segment. It
// reports false when name is not the name of a segment.
func parseSegmentName(name string) (uint64, bool) {
	digits, ok := strings.CutSuffix(name, segmentSuffix)
	if !ok || len(digits) != seqDigits {
		return 0, false
	}
	n, err := strconv.ParseUint(digits, 10, 64)
	if err != nil || n == 0 {
		return 0, false
	}
	return n, true
}

// A segment starts with this header:
//
//	0   8 bytes  segmentMagic
//	8   uint64   format version
//	16  uint64   segment sequence number
//	24  uint32   size of the extension
//	28  uint32   CRC32C of bytes 0 to 28 and of the extension
//	32           the extension (shard table)
//
// The extension encodes the shard table:
//
//	0   uint32   shardCount
//	    for each shard, sorted by shard_num ascending:
//	      uint32  shard_num (> 0)
//	      uint32  len(shard_id) (> 0)
//	      []byte  shard_id
//	      uint64  committed_lsn
//	      uint64  checkpointed_lsn
const (
	segmentHeaderSize  = 32
	minShardRecordSize = 4 + 4 + 1 + 8 + 8
)

var segmentMagic = [8]byte{'O', 'S', 'M', 'I', 'A', 'C', 'L', 'G'}

// shardRecord is one entry in the shard table of a segment header.
type shardRecord struct {
	shardNum     uint32
	shardID      ids.ShardID
	committed    logentry.LSN
	checkpointed logentry.LSN
}

// encodeSegmentHeader returns the header of a segment with sequence number seq
// and the full shard table sorted by shardNum ascending.
func encodeSegmentHeader(seq uint64, shards []shardRecord) []byte {
	sorted := slices.Clone(shards)
	slices.SortFunc(sorted, func(a, b shardRecord) int {
		return cmp.Compare(a.shardNum, b.shardNum)
	})
	extSize := 4
	for _, s := range sorted {
		extSize += 4 + 4 + len(s.shardID) + 8 + 8
	}
	b := make([]byte, segmentHeaderSize+extSize)
	copy(b, segmentMagic[:])
	binary.LittleEndian.PutUint64(b[8:], formatVersion)
	binary.LittleEndian.PutUint64(b[16:], seq)
	binary.LittleEndian.PutUint32(b[24:], uint32(extSize))

	ext := b[segmentHeaderSize:]
	binary.LittleEndian.PutUint32(ext[0:], uint32(len(sorted)))
	off := 4
	for _, s := range sorted {
		binary.LittleEndian.PutUint32(ext[off:], s.shardNum)
		binary.LittleEndian.PutUint32(ext[off+4:], uint32(len(s.shardID)))
		copy(ext[off+8:], s.shardID)
		off += 8 + len(s.shardID)
		binary.LittleEndian.PutUint64(ext[off:], uint64(s.committed))
		binary.LittleEndian.PutUint64(ext[off+8:], uint64(s.checkpointed))
		off += 16
	}
	binary.LittleEndian.PutUint32(b[28:], checksum(b[:28], ext))
	return b
}

// errFormatVersion is the error of a file of another format version.
type errFormatVersion struct {
	file    string
	version uint64
}

func (e *errFormatVersion) Error() string {
	return fmt.Sprintf("%s has the format version %d, and this build reads only the format version %d", e.file, e.version, formatVersion)
}

// decodeSegmentHeader checks the header at the start of the data of a segment,
// and returns the offset after the header (with its shard table extension)
// and the decoded shard table.
func decodeSegmentHeader(data []byte, expectedSeq uint64) (int64, []shardRecord, error) {
	if len(data) < segmentHeaderSize {
		return 0, nil, fmt.Errorf("the segment has %d bytes, fewer than the %d bytes of its header", len(data), segmentHeaderSize)
	}
	if !bytes.Equal(data[:8], segmentMagic[:]) {
		return 0, nil, errors.New("the segment does not start with the magic bytes of a CommitLog segment")
	}
	extSize := int64(binary.LittleEndian.Uint32(data[24:]))
	if int64(len(data)) < segmentHeaderSize+extSize {
		return 0, nil, fmt.Errorf("the header of the segment has an extension of %d bytes, and the segment ends before it", extSize)
	}
	size := segmentHeaderSize + extSize
	if got := checksum(data[:28], data[segmentHeaderSize:size]); got != binary.LittleEndian.Uint32(data[28:]) {
		return 0, nil, errors.New("the checksum of the segment header does not match")
	}
	if v := binary.LittleEndian.Uint64(data[8:]); v != formatVersion {
		return 0, nil, &errFormatVersion{file: "the segment", version: v}
	}
	if got := binary.LittleEndian.Uint64(data[16:]); got != expectedSeq {
		return 0, nil, fmt.Errorf("the header of the segment says that its sequence number is %d, and its name says %d", got, expectedSeq)
	}
	ext := data[segmentHeaderSize:size]
	if len(ext) < 4 {
		return 0, nil, fmt.Errorf("the shard table extension has %d bytes, fewer than 4", len(ext))
	}
	count := binary.LittleEndian.Uint32(ext[0:])
	rem := ext[4:]
	// Bound pre-allocation by the minimum record size so damaged bytes cannot
	// allocate excessive memory.
	if uint64(count) > uint64(len(rem))/minShardRecordSize {
		return 0, nil, fmt.Errorf("the shard table lists %d shards, and its %d bytes hold at most %d", count, len(rem), len(rem)/minShardRecordSize)
	}
	records := make([]shardRecord, 0, count)
	seenIDs := make(map[ids.ShardID]struct{}, count)
	var prevNum uint32
	for i := range count {
		if len(rem) < 8 {
			return 0, nil, fmt.Errorf("the shard table ends in header of shard %d of %d", i+1, count)
		}
		num := binary.LittleEndian.Uint32(rem[0:])
		idLen := binary.LittleEndian.Uint32(rem[4:])
		rem = rem[8:]
		if num == 0 {
			return 0, nil, fmt.Errorf("shard record %d of %d has shard number 0", i+1, count)
		}
		if num <= prevNum {
			return 0, nil, fmt.Errorf("shard record %d of %d has shard number %d, not after %d", i+1, count, num, prevNum)
		}
		prevNum = num
		if idLen == 0 {
			return 0, nil, fmt.Errorf("shard record %d of %d has an empty shard ID", i+1, count)
		}
		if uint64(len(rem)) < uint64(idLen)+16 {
			return 0, nil, fmt.Errorf("shard record %d of %d needs %d bytes, and %d bytes remain", i+1, count, uint64(idLen)+16, len(rem))
		}
		id := ids.ShardID(rem[:idLen])
		if _, dup := seenIDs[id]; dup {
			return 0, nil, fmt.Errorf("shard record %d of %d repeats shard ID %q", i+1, count, id)
		}
		seenIDs[id] = struct{}{}
		rem = rem[idLen:]
		committed := logentry.LSN(binary.LittleEndian.Uint64(rem[0:]))
		checkpointed := logentry.LSN(binary.LittleEndian.Uint64(rem[8:]))
		rem = rem[16:]
		if checkpointed > committed {
			return 0, nil, fmt.Errorf("shard %q has checkpointed LSN %d after committed LSN %d", id, checkpointed, committed)
		}
		records = append(records, shardRecord{
			shardNum:     num,
			shardID:      id,
			committed:    committed,
			checkpointed: checkpointed,
		})
	}
	if len(rem) != 0 {
		return 0, nil, fmt.Errorf("the shard table has %d trailing bytes after %d records", len(rem), count)
	}
	return size, records, nil
}

// A frame holds the entries of one group across shards. The CommitLog writes
// it with one WriteAt:
//
//	0   uint32   size of the extension
//	4   uint32   size of the payload
//	8   uint32   number of entries
//	12  uint32   CRC32C of the extension and of the payload
//	16  uint32   CRC32C of the bytes 0 to 16
//	20           the extension, and then the payload
//
// Each entry in the payload is encoded as:
//
//	[shard_num uint32][shard_lsn uint64][len uint32][bytes]
const (
	frameHeaderSize = 20
	entryHeaderSize = 16
)

// frameHeader is the fixed part of the header of a frame.
type frameHeader struct {
	ext     uint32
	payload uint32
	count   uint32
	dataCRC uint32
}

// frameEntry is one decoded entry inside a group frame.
type frameEntry struct {
	shardNum uint32
	lsn      logentry.LSN
	data     []byte
}

// size returns the size of the whole frame.
func (h frameHeader) size() int64 {
	return frameHeaderSize + int64(h.ext) + int64(h.payload)
}

// decodeFrameHeader decodes the fixed part of the header at the start of b.
func decodeFrameHeader(b []byte) (frameHeader, error) {
	if len(b) < frameHeaderSize {
		return frameHeader{}, fmt.Errorf("%d bytes remain, fewer than the %d bytes of a frame header", len(b), frameHeaderSize)
	}
	if checksum(b[:16]) != binary.LittleEndian.Uint32(b[16:]) {
		return frameHeader{}, errors.New("the checksum of the frame header does not match")
	}
	h := frameHeader{
		ext:     binary.LittleEndian.Uint32(b[0:]),
		payload: binary.LittleEndian.Uint32(b[4:]),
		count:   binary.LittleEndian.Uint32(b[8:]),
		dataCRC: binary.LittleEndian.Uint32(b[12:]),
	}
	if h.count == 0 {
		return frameHeader{}, errors.New("the frame has no entry")
	}
	return h, nil
}

// FrameEntries returns the number of entries of the frame at the start of b.
// It reads only the fixed part of the header of the frame, and fails when
// that part is not whole or its checksum does not match.
func FrameEntries(b []byte) (count int, err error) {
	h, err := decodeFrameHeader(b)
	if err != nil {
		return 0, err
	}
	return int(h.count), nil
}

// FrameFirstLSN returns the shard LSN of the first entry and the number of
// entries of the frame at the start of b.
func FrameFirstLSN(b []byte) (first logentry.LSN, count int, err error) {
	h, err := decodeFrameHeader(b)
	if err != nil {
		return 0, 0, err
	}
	off := frameHeaderSize + int(h.ext)
	if len(b) < off+entryHeaderSize {
		return 0, 0, fmt.Errorf("%d bytes remain, fewer than the %d bytes up to the first entry header", len(b), off+entryHeaderSize)
	}
	lsn := logentry.LSN(binary.LittleEndian.Uint64(b[off+4:]))
	if lsn == 0 {
		return 0, 0, errors.New("the first entry of the frame has LSN 0")
	}
	return lsn, int(h.count), nil
}

// decodeFrame decodes the frame at the start of b, checks both checksums, and
// returns the header and the entries. The entries share the memory of b.
func decodeFrame(b []byte) (frameHeader, []frameEntry, error) {
	h, err := decodeFrameHeader(b)
	if err != nil {
		return frameHeader{}, nil, err
	}
	size := h.size()
	if int64(len(b)) < size {
		return frameHeader{}, nil, fmt.Errorf("the frame has %d bytes, and %d bytes remain", size, len(b))
	}
	body := b[frameHeaderSize:size]
	if checksum(body) != h.dataCRC {
		return frameHeader{}, nil, errors.New("the checksum of the frame payload does not match")
	}
	payload := body[h.ext:]
	// Bound pre-allocation by entryHeaderSize so a damaged count cannot
	// allocate excessive memory.
	if uint64(h.count) > uint64(len(payload))/entryHeaderSize {
		return frameHeader{}, nil, fmt.Errorf("the frame has %d entries, and its payload of %d bytes holds at most %d", h.count, len(payload), len(payload)/entryHeaderSize)
	}
	entries := make([]frameEntry, 0, h.count)
	for i := range h.count {
		if len(payload) < entryHeaderSize {
			return frameHeader{}, nil, fmt.Errorf("the payload ends in the header of entry %d of %d", i+1, h.count)
		}
		shardNum := binary.LittleEndian.Uint32(payload[0:])
		lsn := logentry.LSN(binary.LittleEndian.Uint64(payload[4:]))
		n := binary.LittleEndian.Uint32(payload[12:])
		payload = payload[entryHeaderSize:]
		if shardNum == 0 {
			return frameHeader{}, nil, fmt.Errorf("entry %d of %d has shard number 0", i+1, h.count)
		}
		if lsn == 0 {
			return frameHeader{}, nil, fmt.Errorf("entry %d of %d has LSN 0", i+1, h.count)
		}
		if uint64(len(payload)) < uint64(n) {
			return frameHeader{}, nil, fmt.Errorf("entry %d of %d has %d bytes, and %d bytes of the payload remain", i+1, h.count, n, len(payload))
		}
		entries = append(entries, frameEntry{
			shardNum: shardNum,
			lsn:      lsn,
			data:     payload[:n:n],
		})
		payload = payload[n:]
	}
	if len(payload) != 0 {
		return frameHeader{}, nil, fmt.Errorf("the payload has %d bytes after its %d entries", len(payload), h.count)
	}
	return h, entries, nil
}

// appendEntry appends an entry for shardNum at lsn to the payload of a frame.
func appendEntry(buf []byte, shardNum uint32, lsn logentry.LSN, data []byte) []byte {
	buf = binary.LittleEndian.AppendUint32(buf, shardNum)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(lsn))
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(data)))
	return append(buf, data...)
}

// sealFrame fills the header of the frame in buf. buf starts with
// frameHeaderSize bytes for the header, and the payload follows them.
func sealFrame(buf []byte, count int) {
	payload := buf[frameHeaderSize:]
	binary.LittleEndian.PutUint32(buf[0:], 0)
	binary.LittleEndian.PutUint32(buf[4:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(buf[8:], uint32(count))
	binary.LittleEndian.PutUint32(buf[12:], checksum(payload))
	binary.LittleEndian.PutUint32(buf[16:], checksum(buf[:16]))
}

// dropSecondShard rebuilds a sealed frame omitting every entry belonging to
// the second distinct shard present in the frame. Used only when the
// commitlog_drops_second_shard defect port is enabled.
func dropSecondShard(buf []byte) ([]byte, int) {
	_, entries, err := decodeFrame(buf)
	if err != nil {
		return buf, 0
	}
	var first, second uint32
	for _, e := range entries {
		if first == 0 {
			first = e.shardNum
		} else if e.shardNum != first {
			second = e.shardNum
			break
		}
	}
	if second == 0 {
		return buf, len(entries)
	}
	out := make([]byte, frameHeaderSize, len(buf))
	kept := 0
	for _, e := range entries {
		if e.shardNum == second {
			continue
		}
		out = appendEntry(out, e.shardNum, e.lsn, e.data)
		kept++
	}
	sealFrame(out, kept)
	return out, kept
}

// sectorSize is the unit that a disk writes whole. A file system can lose a
// sector that a crash stopped, and it then reads the sector as zeros.
const sectorSize = 512

// tornTail reports whether rest, from the frame at offset off that failed its
// checks to the end of the last segment, is the tail of a write that a crash
// stopped.
//
// The CommitLog writes a frame with one WriteAt, and writes the next frame
// only after the sync of this one. So only the last frame of the last segment
// can be written in part, and a frame that another write follows is
// corrupted. A crash can keep the first part of the write and lose the rest.
// The file system can then end the file early, or read the part that it lost
// as zeros.
func tornTail(rest []byte, off int64) bool {
	written := len(bytes.TrimRight(rest, "\x00"))
	if written < frameHeaderSize {
		return true
	}
	h, err := decodeFrameHeader(rest)
	if err != nil {
		return false
	}
	size := h.size()
	switch {
	case size > int64(len(rest)):
		return true
	case size < int64(len(rest)):
		return false
	}
	if checksum(rest[frameHeaderSize:size]) == h.dataCRC {
		return false
	}
	return hasLostSector(rest, off)
}

// hasFrames reports whether the segment holds at least one written frame.
func (s *segment) hasFrames() bool { return s.end > s.start }

// hasLostSector reports whether the frame at offset off has a sector that
// reads as zeros: a whole sector after the first, or the part of the last
// sector up to the end of the frame. The first sector holds the header, which
// was written.
func hasLostSector(frame []byte, off int64) bool {
	end := off + int64(len(frame))
	for s := (off/sectorSize + 1) * sectorSize; s < end; s += sectorSize {
		part := frame[s-off : min(s+sectorSize, end)-off]
		if len(bytes.TrimLeft(part, "\x00")) == 0 {
			return true
		}
	}
	return false
}
