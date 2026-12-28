package archive

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// DecodeWALFrames decodes and CRC-32C verifies every WAL frame in payload.
// This decoder is independent of internal/backup.
func DecodeWALFrames(payload []byte) ([]WALFrame, error) {
	var out []WALFrame
	off := 0
	for off < len(payload) {
		start := off
		if len(payload)-off < 4 {
			return nil, fmt.Errorf("truncated WAL frame at offset %d", start)
		}
		metaLen := uint64(binary.LittleEndian.Uint32(payload[off : off+4]))
		off += 4
		if uint64(len(payload)-off) < metaLen+4 {
			return nil, fmt.Errorf("truncated WAL metadata at offset %d", start)
		}
		metaEnd := off + int(metaLen)
		metaBytes := payload[off:metaEnd]
		off = metaEnd
		entryLen := uint64(binary.LittleEndian.Uint32(payload[off : off+4]))
		off += 4
		if uint64(len(payload)-off) < entryLen+4 {
			return nil, fmt.Errorf("truncated WAL entry at offset %d", start)
		}
		entryEnd := off + int(entryLen)
		entryBytes := payload[off:entryEnd]
		off = entryEnd
		wantCRC := binary.LittleEndian.Uint32(payload[off : off+4])
		if gotCRC := crc32.Checksum(payload[start:off], crc32cTable); gotCRC != wantCRC {
			return nil, fmt.Errorf("WAL frame CRC-32C mismatch at offset %d: got %08x, want %08x", start, gotCRC, wantCRC)
		}
		off += 4
		meta, err := backupfmt.DecodeWalEntryMeta(metaBytes)
		if err != nil {
			return nil, fmt.Errorf("decode WAL metadata at offset %d: %w", start, err)
		}
		out = append(out, WALFrame{
			Offset: start,
			Meta:   meta,
			Entry:  bytes.Clone(entryBytes),
		})
	}
	return out, nil
}
