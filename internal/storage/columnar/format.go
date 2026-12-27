package columnar

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
)

// A .cpart file holds the rows of one table, in increasing order of the
// tenant part of their keys and of their Row IDs. It is little endian:
//
//	header
//	  magic       8 bytes: "OSMCPAR1"
//	  version     4 bytes: formatVersion
//	  table       8 bytes: the table ID
//	  columns     4 bytes: the number of the user columns
//	  for each user column, in increasing order of the ID:
//	    ID        8 bytes
//	    kind      1 byte: its colpart.Kind
//	  checksum    4 bytes: the CRC-32C of the bytes of the header before it
//	chunks        for each Row Group, for each column in the order of the
//	              directory: the zstd frame of the raw bytes of the chunk,
//	              and the 4 bytes of the CRC-32C of the frame
//	directory
//	  for each Row Group:
//	    rows      4 bytes
//	    tenants   4 bytes: the number of the tenants of the Row Group
//	    for each tenant, in increasing order of the tenant part:
//	      length  2 bytes, then the tenant part
//	      start   4 bytes: the first row of the tenant in the Row Group
//	      count   4 bytes: the rows of the tenant
//	      min     8 bytes: the lowest Row ID of the tenant
//	      max     8 bytes: the highest Row ID of the tenant
//	    for each chunk: the Row IDs, the primary keys, the sizes in the KV
//	    Store, and then each user column in the order of the header:
//	      offset  8 bytes: the position of the chunk in the file
//	      size    4 bytes: the bytes of the frame and its checksum
//	      raw     4 bytes: the raw bytes of the chunk
//	    for each user column, in the order of the header, its ZoneMap:
//	      flags   1 byte: zoneMinMax when it has a Min and a Max
//	      nulls   4 bytes: the rows whose value is NULL
//	      over    4 bytes: the rows whose STRING value is oversized
//	      min     1 byte of length, then the bytes of Min
//	      max     1 byte of length, then the bytes of Max
//	  checksum    4 bytes: the CRC-32C of the directory before it
//	footer
//	  directory   8 bytes: the position of the directory
//	  length      8 bytes: the bytes of the directory with its checksum
//	  row groups  4 bytes: the number of the Row Groups
//	  magic       8 bytes: "OSMCPAR1"
//	  checksum    4 bytes: the CRC-32C of the bytes of the footer before it
//
// Each Row Group but the last has colpart.RowGroupRows rows. The chunks
// follow each other with no gap, from the end of the header to the
// directory. The bytes hold no time, no LSN, and nothing else that differs
// between two writes of the same rows, so the same rows give the same file.

const (
	formatVersion = 1
	// headerFixed is the bytes of a header before its columns.
	headerFixed = 8 + 4 + 8 + 4
	// headerColumn is the bytes of one column in a header.
	headerColumn = 9
	footerSize   = 32
	// FrameOverheadBytes is the fixed framing allowance added to a .cpart
	// file's size when reserving workspace for its rewrite. It covers the
	// largest possible header (columnsMax columns), the directory checksum,
	// and the footer with margin.
	FrameOverheadBytes = 64 << 10
	// columnsMax is the most user columns of a file.
	columnsMax = 1024
	// sysChunks is the number of the chunks of the system columns in each
	// Row Group.
	sysChunks = 3
	// chunkRefSize is the bytes of a chunk in the directory.
	chunkRefSize = 16
	// spanFixed is the bytes of a tenant in the directory, less its tenant
	// part.
	spanFixed = 2 + 4 + 4 + 8 + 8
	// zoneFixed is the bytes of a ZoneMap in the directory, less its Min
	// and Max.
	zoneFixed = 1 + 4 + 4 + 1 + 1
	// zoneMinMax is the flag of a ZoneMap that has a Min and a Max.
	zoneMinMax = 1
)

var magic = [8]byte{'O', 'S', 'M', 'C', 'P', 'A', 'R', '1'}

// crcTable is the table of CRC-32C.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// header is the header of a .cpart file.
type header struct {
	table ids.ObjectID
	cols  []colpart.Column
}

// headerSize returns the bytes of a header of n columns.
func headerSize(n int) int { return headerFixed + headerColumn*n + 4 }

// appendHeader appends the header h to b.
func appendHeader(b []byte, h *header) []byte {
	start := len(b)
	b = append(b, magic[:]...)
	b = binary.LittleEndian.AppendUint32(b, formatVersion)
	b = binary.LittleEndian.AppendUint64(b, uint64(h.table))
	b = binary.LittleEndian.AppendUint32(b, uint32(len(h.cols)))
	for _, c := range h.cols {
		b = binary.LittleEndian.AppendUint64(b, c.ID)
		b = append(b, byte(c.Kind))
	}
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b[start:], crcTable))
}

// readHeader reads the header at the start of b, and returns its size.
func readHeader(b []byte) (*header, int, error) {
	if len(b) < headerFixed+4 {
		return nil, 0, fmt.Errorf("the file has %d bytes, fewer than a header", len(b))
	}
	if !bytes.Equal(b[:8], magic[:]) {
		return nil, 0, errors.New("the file does not start with the magic bytes of a .cpart file")
	}
	n := binary.LittleEndian.Uint32(b[20:])
	if n > columnsMax {
		return nil, 0, fmt.Errorf("the header names %d columns, more than %d", n, columnsMax)
	}
	size := headerSize(int(n))
	if len(b) < size {
		return nil, 0, fmt.Errorf("the file has %d bytes, fewer than its header of %d bytes", len(b), size)
	}
	if crc32.Checksum(b[:size-4], crcTable) != binary.LittleEndian.Uint32(b[size-4:]) {
		return nil, 0, errors.New("the checksum of the header does not match")
	}
	if v := binary.LittleEndian.Uint32(b[8:]); v != formatVersion {
		return nil, 0, fmt.Errorf("the file has the format version %d, and this build reads only the format version %d", v, formatVersion)
	}
	h := &header{table: ids.ObjectID(binary.LittleEndian.Uint64(b[12:])), cols: make([]colpart.Column, n)}
	for i := range h.cols {
		at := headerFixed + headerColumn*i
		c := colpart.Column{ID: binary.LittleEndian.Uint64(b[at:]), Kind: colpart.Kind(b[at+8])}
		if c.Kind <= colpart.KindInvalid || c.Kind > colpart.KindString {
			return nil, 0, fmt.Errorf("the column %d has the kind %d, which is no kind", c.ID, c.Kind)
		}
		if c.ID >= sysColumnFirst {
			return nil, 0, fmt.Errorf("the column ID %d is a system column", c.ID)
		}
		if i > 0 && c.ID <= h.cols[i-1].ID {
			return nil, 0, fmt.Errorf("the column %d follows the column %d", c.ID, h.cols[i-1].ID)
		}
		h.cols[i] = c
	}
	return h, size, nil
}

// footer is the footer of a .cpart file.
type footer struct {
	dirOff, dirLen uint64
	rowGroups      uint32
}

// appendFooter appends the footer f to b.
func appendFooter(b []byte, f footer) []byte {
	start := len(b)
	b = binary.LittleEndian.AppendUint64(b, f.dirOff)
	b = binary.LittleEndian.AppendUint64(b, f.dirLen)
	b = binary.LittleEndian.AppendUint32(b, f.rowGroups)
	b = append(b, magic[:]...)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b[start:], crcTable))
}

// readFooter reads the footer b of a file of size bytes whose header has
// hsize bytes.
func readFooter(b []byte, size int64, hsize int) (footer, error) {
	if len(b) != footerSize {
		return footer{}, fmt.Errorf("the footer has %d bytes, want %d", len(b), footerSize)
	}
	if !bytes.Equal(b[20:28], magic[:]) {
		return footer{}, errors.New("the file does not end with the magic bytes of a .cpart file")
	}
	if crc32.Checksum(b[:28], crcTable) != binary.LittleEndian.Uint32(b[28:]) {
		return footer{}, errors.New("the checksum of the footer does not match")
	}
	f := footer{dirOff: binary.LittleEndian.Uint64(b), dirLen: binary.LittleEndian.Uint64(b[8:]), rowGroups: binary.LittleEndian.Uint32(b[16:])}
	end := uint64(size) - footerSize
	if size < int64(hsize)+footerSize || f.dirOff < uint64(hsize) || f.dirOff > end || f.dirLen != end-f.dirOff {
		return footer{}, fmt.Errorf("the footer names a directory of %d bytes at %d, which is not between the header and the footer of a file of %d bytes", f.dirLen, f.dirOff, size)
	}
	if f.rowGroups == 0 {
		return footer{}, errors.New("the footer names no Row Group")
	}
	return f, nil
}

// ChunkBytes returns where the chunks of the .cpart file data are: the
// position of their first byte, right after the header, and the position
// after their last byte, where the directory starts. It checks the header
// and the footer, and not the chunks.
func ChunkBytes(data []byte) (start, end int64, err error) {
	_, hsize, err := readHeader(data)
	if err != nil {
		return 0, 0, err
	}
	if len(data) < hsize+footerSize {
		return 0, 0, fmt.Errorf("the file has %d bytes, fewer than its header of %d bytes and a footer", len(data), hsize)
	}
	f, err := readFooter(data[len(data)-footerSize:], int64(len(data)), hsize)
	if err != nil {
		return 0, 0, err
	}
	return int64(hsize), int64(f.dirOff), nil
}

// chunkRef is a chunk in the directory.
type chunkRef struct {
	off  uint64
	size uint32
	raw  uint32
}

// rowGroupMeta is a Row Group in the directory.
type rowGroupMeta struct {
	rows  int
	spans []colpart.TenantSpan
	// chunks holds the chunks of the system columns, and then those of the
	// user columns, in the order of the header.
	chunks []chunkRef
	zones  []colpart.ZoneMap
}

// appendDirectory appends the directory of the Row Groups rgs to b.
func appendDirectory(b []byte, rgs []rowGroupMeta) []byte {
	start := len(b)
	for i := range rgs {
		b = appendRowGroup(b, &rgs[i])
	}
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b[start:], crcTable))
}

// appendRowGroup appends the directory entry of rg to b.
func appendRowGroup(b []byte, rg *rowGroupMeta) []byte {
	b = binary.LittleEndian.AppendUint32(b, uint32(rg.rows))
	b = binary.LittleEndian.AppendUint32(b, uint32(len(rg.spans)))
	for _, s := range rg.spans {
		b = binary.LittleEndian.AppendUint16(b, uint16(len(s.EncTenant)))
		b = append(b, s.EncTenant...)
		b = binary.LittleEndian.AppendUint32(b, s.StartRow)
		b = binary.LittleEndian.AppendUint32(b, s.RowCount)
		b = binary.LittleEndian.AppendUint64(b, uint64(s.MinRowID))
		b = binary.LittleEndian.AppendUint64(b, uint64(s.MaxRowID))
	}
	for _, c := range rg.chunks {
		b = binary.LittleEndian.AppendUint64(b, c.off)
		b = binary.LittleEndian.AppendUint32(b, c.size)
		b = binary.LittleEndian.AppendUint32(b, c.raw)
	}
	for _, z := range rg.zones {
		var flags byte
		bounds, ok := z.MinMax.Get()
		if ok {
			flags = zoneMinMax
		}
		b = append(b, flags)
		b = binary.LittleEndian.AppendUint32(b, z.NullCount)
		b = binary.LittleEndian.AppendUint32(b, z.OversizedCount)
		b = append(b, byte(len(bounds.Min)))
		b = append(b, bounds.Min...)
		b = append(b, byte(len(bounds.Max)))
		b = append(b, bounds.Max...)
	}
	return b
}

// rowGroupDirSize returns the bytes of the directory entry of rg.
func rowGroupDirSize(rg *rowGroupMeta) int {
	n := 8 + len(rg.chunks)*chunkRefSize
	for _, s := range rg.spans {
		n += spanFixed + len(s.EncTenant)
	}
	for _, z := range rg.zones {
		bounds, _ := z.MinMax.Get()
		n += zoneFixed + len(bounds.Min) + len(bounds.Max)
	}
	return n
}

// partMetaBytes estimates the in-memory metadata footprint of a decoded .cpart
// header and directory retained by a part.
func partMetaBytes(h *header, rgs []rowGroupMeta) int64 {
	if h == nil {
		return 0
	}
	const (
		headerColBytes   = 16
		rgStructBytes    = 80
		spanStructBytes  = 48
		chunkStructBytes = 16
		zoneStructBytes  = 64
	)
	n := int64(headerSize(len(h.cols))) + 4 + int64(len(h.cols))*headerColBytes
	for i := range rgs {
		rg := &rgs[i]
		n += int64(rowGroupDirSize(rg)) + rgStructBytes +
			int64(len(rg.spans))*spanStructBytes +
			int64(len(rg.chunks))*chunkStructBytes +
			int64(len(rg.zones))*zoneStructBytes
	}
	return n
}

// dirReader reads the parts of a directory, and fails at its end.
type dirReader struct {
	b   []byte
	err error
}

func (r *dirReader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if len(r.b) < n {
		r.err = errors.New("the directory ends early")
		return nil
	}
	out := r.b[:n:n]
	r.b = r.b[n:]
	return out
}

func (r *dirReader) u8() uint8 {
	if b := r.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (r *dirReader) u16() uint16 {
	if b := r.take(2); b != nil {
		return binary.LittleEndian.Uint16(b)
	}
	return 0
}

func (r *dirReader) u32() uint32 {
	if b := r.take(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

func (r *dirReader) u64() uint64 {
	if b := r.take(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}

// readDirectory reads the directory b, with its checksum, of a file with the
// header h of hsize bytes, the footer f. The bytes of the tenant parts and
// of the ZoneMaps point into b.
func readDirectory(b []byte, h *header, hsize int, f footer) ([]rowGroupMeta, error) {
	if len(b) < 4 || uint64(len(b)) != f.dirLen {
		return nil, fmt.Errorf("the directory has %d bytes, want %d", len(b), f.dirLen)
	}
	body := b[:len(b)-4]
	if crc32.Checksum(body, crcTable) != binary.LittleEndian.Uint32(b[len(b)-4:]) {
		return nil, errors.New("the checksum of the directory does not match")
	}
	// Each Row Group takes at least minRG bytes, so the count is bounded
	// by the bytes before the slice of the Row Groups is made.
	minRG := 8 + spanFixed + chunkRefSize*(sysChunks+len(h.cols)) + zoneFixed*len(h.cols)
	if uint64(f.rowGroups)*uint64(minRG) > uint64(len(body)) {
		return nil, fmt.Errorf("the directory of %d bytes cannot hold %d Row Groups", len(body), f.rowGroups)
	}
	rgs := make([]rowGroupMeta, f.rowGroups)
	r := dirReader{b: body}
	next := uint64(hsize)
	var prevTenant []byte
	var prevRowID ids.RowID
	for i := range rgs {
		rg := &rgs[i]
		rg.rows = int(r.u32())
		spans := r.u32()
		if r.err != nil {
			break
		}
		if rg.rows <= 0 || rg.rows > colpart.RowGroupRows || (i < len(rgs)-1 && rg.rows != colpart.RowGroupRows) {
			return nil, fmt.Errorf("the Row Group %d of %d has %d rows", i, len(rgs), rg.rows)
		}
		if spans == 0 || int(spans) > rg.rows || uint64(spans)*spanFixed > uint64(len(r.b)) {
			return nil, fmt.Errorf("the Row Group %d of %d rows has %d tenants", i, rg.rows, spans)
		}
		rg.spans = make([]colpart.TenantSpan, spans)
		row := uint32(0)
		for j := range rg.spans {
			s := &rg.spans[j]
			s.EncTenant = r.take(int(r.u16()))
			s.StartRow, s.RowCount = r.u32(), r.u32()
			s.MinRowID, s.MaxRowID = ids.RowID(r.u64()), ids.RowID(r.u64())
			if r.err != nil {
				break
			}
			if len(s.EncTenant) > maxKeyBytes {
				return nil, fmt.Errorf("a tenant of the Row Group %d has %d bytes, more than %d", i, len(s.EncTenant), maxKeyBytes)
			}
			if s.StartRow != row || s.RowCount == 0 || uint64(s.StartRow)+uint64(s.RowCount) > uint64(rg.rows) {
				return nil, fmt.Errorf("the tenant %d of the Row Group %d has the rows from %d, %d of them, and the row %d is next", j, i, s.StartRow, s.RowCount, row)
			}
			row += s.RowCount
			if s.MinRowID == 0 || s.MaxRowID < s.MinRowID || s.MaxRowID-s.MinRowID < ids.RowID(s.RowCount)-1 {
				return nil, fmt.Errorf("the tenant %d of the Row Group %d has %d rows and the Row IDs from %d to %d", j, i, s.RowCount, s.MinRowID, s.MaxRowID)
			}
			if i > 0 || j > 0 {
				c := bytes.Compare(prevTenant, s.EncTenant)
				if c > 0 || (c == 0 && (j > 0 || s.MinRowID <= prevRowID)) {
					return nil, fmt.Errorf("the tenant %d of the Row Group %d is not after the rows before it", j, i)
				}
			}
			prevTenant, prevRowID = s.EncTenant, s.MaxRowID
		}
		if r.err == nil && int(row) != rg.rows {
			return nil, fmt.Errorf("the tenants of the Row Group %d have %d rows, and it has %d", i, row, rg.rows)
		}
		rg.chunks = make([]chunkRef, sysChunks+len(h.cols))
		for j := range rg.chunks {
			c := &rg.chunks[j]
			c.off, c.size, c.raw = r.u64(), r.u32(), r.u32()
			if r.err != nil {
				break
			}
			if c.off != next || c.size <= 4 || uint64(c.size) > f.dirOff-next || c.raw > chunkRawMax {
				return nil, fmt.Errorf("the chunk %d of the Row Group %d has %d bytes at %d with %d raw bytes, and the next chunk is at %d", j, i, c.size, c.off, c.raw, next)
			}
			next += uint64(c.size)
		}
		rg.zones = make([]colpart.ZoneMap, len(h.cols))
		for j := range rg.zones {
			if err := readZone(&r, &rg.zones[j], h.cols[j].Kind, rg.rows); err != nil {
				return nil, fmt.Errorf("the ZoneMap of the column %d in the Row Group %d: %w", h.cols[j].ID, i, err)
			}
		}
		if r.err != nil {
			break
		}
	}
	if r.err != nil {
		return nil, r.err
	}
	if len(r.b) != 0 {
		return nil, fmt.Errorf("the directory has %d bytes after its last Row Group", len(r.b))
	}
	if next != f.dirOff {
		return nil, fmt.Errorf("the chunks end at %d, and the directory starts at %d", next, f.dirOff)
	}
	return rgs, nil
}

// Reserved column IDs name the system columns of a file in a cache. A user
// column has a lower ID.
const (
	sysColumnFirst = math.MaxUint64 - 2
	sysRowID       = sysColumnFirst
	sysPK          = sysColumnFirst + 1
	sysKVBytes     = sysColumnFirst + 2
)
