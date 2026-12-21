// Package walformat defines the pure binary frame envelope encoding shared
// between CommitLog and its logstate package so entries can be encoded under
// State.mu without caller callbacks.
package walformat

import (
	"encoding/binary"
	"hash/crc32"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

// ShardNum is the dense per-CommitLog numeric identifier stored in WAL frames
// and segment headers.
type ShardNum uint32

// Frame envelope sizes in bytes.
const (
	FrameHeaderSize = 20
	EntryHeaderSize = 16
)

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
