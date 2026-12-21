// Package walformat defines the binary frame envelope codec (layout, sizes,
// CRC32C checksum, encoder, and decoder) shared between CommitLog and its
// logstate package so entries can be encoded under State.mu without caller
// callbacks.
package walformat

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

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

// ShardNum is the dense per-CommitLog numeric identifier stored in WAL frames
// and segment headers.
type ShardNum uint32

// Frame envelope sizes in bytes.
const (
	FrameHeaderSize = 20
	EntryHeaderSize = 16
)

// FrameHeader is the fixed part of the header of a frame.
type FrameHeader struct {
	Ext     uint32
	Payload uint32
	Count   uint32
	DataCRC uint32
}

// Size returns the size of the whole frame in bytes.
func (h FrameHeader) Size() int64 {
	return FrameHeaderSize + int64(h.Ext) + int64(h.Payload)
}

// ValidPayload reports whether frame contains the full frame body described by
// h and its CRC32C matches h.DataCRC.
func (h FrameHeader) ValidPayload(frame []byte) bool {
	size := h.Size()
	if int64(len(frame)) < size {
		return false
	}
	return Checksum(frame[FrameHeaderSize:size]) == h.DataCRC
}

// FrameEntry is one decoded entry inside a group frame.
type FrameEntry struct {
	ShardNum ShardNum
	LSN      logentry.LSN
	Data     []byte
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Checksum returns the CRC32C of parts concatenated in order.
func Checksum(parts ...[]byte) uint32 {
	var c uint32
	for _, p := range parts {
		c = crc32.Update(c, castagnoli, p)
	}
	return c
}

// AppendEntry appends one encoded entry record for shardNum at lsn to the
// payload of a frame buffer.
func AppendEntry(buf []byte, shardNum ShardNum, lsn logentry.LSN, data []byte) []byte {
	buf = binary.LittleEndian.AppendUint32(buf, uint32(shardNum))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(lsn))
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(data)))
	return append(buf, data...)
}

// SealFrame writes the frame header at the start of buf. buf must begin with
// FrameHeaderSize reserved bytes followed by the frame payload.
func SealFrame(buf []byte, count int) {
	payload := buf[FrameHeaderSize:]
	binary.LittleEndian.PutUint32(buf[0:], 0)
	binary.LittleEndian.PutUint32(buf[4:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(buf[8:], uint32(count))
	binary.LittleEndian.PutUint32(buf[12:], Checksum(payload))
	binary.LittleEndian.PutUint32(buf[16:], Checksum(buf[:16]))
}

// DecodeFrameHeader decodes the fixed part of the header at the start of b.
func DecodeFrameHeader(b []byte) (FrameHeader, error) {
	if len(b) < FrameHeaderSize {
		return FrameHeader{}, fmt.Errorf("%d bytes remain, fewer than the %d bytes of a frame header", len(b), FrameHeaderSize)
	}
	if Checksum(b[:16]) != binary.LittleEndian.Uint32(b[16:]) {
		return FrameHeader{}, errors.New("the checksum of the frame header does not match")
	}
	h := FrameHeader{
		Ext:     binary.LittleEndian.Uint32(b[0:]),
		Payload: binary.LittleEndian.Uint32(b[4:]),
		Count:   binary.LittleEndian.Uint32(b[8:]),
		DataCRC: binary.LittleEndian.Uint32(b[12:]),
	}
	if h.Count == 0 {
		return FrameHeader{}, errors.New("the frame has no entry")
	}
	return h, nil
}

// FrameFirstLSN returns the shard LSN of the first entry and the number of
// entries of the frame at the start of b.
func FrameFirstLSN(b []byte) (first logentry.LSN, count int, err error) {
	h, err := DecodeFrameHeader(b)
	if err != nil {
		return 0, 0, err
	}
	off := int64(FrameHeaderSize) + int64(h.Ext)
	if int64(len(b)) < off+EntryHeaderSize {
		return 0, 0, fmt.Errorf("%d bytes remain, fewer than the %d bytes up to the first entry header", len(b), off+EntryHeaderSize)
	}
	lsn := logentry.LSN(binary.LittleEndian.Uint64(b[off+4:]))
	if lsn == 0 {
		return 0, 0, errors.New("the first entry of the frame has LSN 0")
	}
	return lsn, int(h.Count), nil
}

// DecodeFrame decodes the frame at the start of b, checks both checksums, and
// returns the header and the entries. The entries share the memory of b.
func DecodeFrame(b []byte) (FrameHeader, []FrameEntry, error) {
	h, err := DecodeFrameHeader(b)
	if err != nil {
		return FrameHeader{}, nil, err
	}
	size := h.Size()
	if int64(len(b)) < size {
		return FrameHeader{}, nil, fmt.Errorf("the frame has %d bytes, and %d bytes remain", size, len(b))
	}
	if !h.ValidPayload(b) {
		return FrameHeader{}, nil, errors.New("the checksum of the frame payload does not match")
	}
	payload := b[FrameHeaderSize+int64(h.Ext) : size]
	// Bound pre-allocation by EntryHeaderSize so a damaged count cannot
	// allocate excessive memory.
	if uint64(h.Count) > uint64(len(payload))/EntryHeaderSize {
		return FrameHeader{}, nil, fmt.Errorf("the frame has %d entries, and its payload of %d bytes holds at most %d", h.Count, len(payload), len(payload)/EntryHeaderSize)
	}
	entries := make([]FrameEntry, 0, h.Count)
	for i := range h.Count {
		if len(payload) < EntryHeaderSize {
			return FrameHeader{}, nil, fmt.Errorf("the payload ends in the header of entry %d of %d", i+1, h.Count)
		}
		shardNum := ShardNum(binary.LittleEndian.Uint32(payload[0:]))
		lsn := logentry.LSN(binary.LittleEndian.Uint64(payload[4:]))
		n := binary.LittleEndian.Uint32(payload[12:])
		payload = payload[EntryHeaderSize:]
		if shardNum == 0 {
			return FrameHeader{}, nil, fmt.Errorf("entry %d of %d has shard number 0", i+1, h.Count)
		}
		if lsn == 0 {
			return FrameHeader{}, nil, fmt.Errorf("entry %d of %d has LSN 0", i+1, h.Count)
		}
		if uint64(len(payload)) < uint64(n) {
			return FrameHeader{}, nil, fmt.Errorf("entry %d of %d has %d bytes, and %d bytes of the payload remain", i+1, h.Count, n, len(payload))
		}
		entries = append(entries, FrameEntry{
			ShardNum: shardNum,
			LSN:      lsn,
			Data:     payload[:n:n],
		})
		payload = payload[n:]
	}
	if len(payload) != 0 {
		return FrameHeader{}, nil, fmt.Errorf("the payload has %d bytes after its %d entries", len(payload), h.Count)
	}
	return h, entries, nil
}
