package columnar

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"hash/crc32"
	"math"

	"github.com/osmiadb/osmia/internal/storage/internal/binaryfuse"
)

// A .cpart file holds the rows of one table for one UTC day, sorted by the
// tenant ID, the time index value, and the sequence number. All numbers are
// little endian:
//
//	header      magic, version, flags, table ID, day, the ID of the column of
//	            TIME INDEX, the number of the columns, and for each column
//	            its ID, kind, scale, and flags; then the CRC-32C of the header
//	row groups  the column chunks of each row group, one after another
//	directory   the number of the row groups, and the metadata of each
//	footer      32 bytes: the offset and the length of the directory, its
//	            CRC-32C, the number of the rows, magic, and the CRC-32C of the
//	            first 28 bytes of the footer
//
// A row group has up to rowGroupRowsMax rows. Its chunks are in this order:
// the tenant IDs (when the table has a tenant column), the sequence numbers,
// the LSNs, and for each column the values that are not NULL (when there is
// one) and the validity bitmap (when there is a NULL), 1 bit for each row,
// set when the value is not NULL. A chunk is the zstd frame of its raw bytes,
// codec.go describes them, and the CRC-32C of the frame.
//
// The metadata of a row group gives the number of its rows, the range of
// its time index values, of its LSNs, and of its tenant IDs, the offset, the
// size, and the raw size of each chunk, and for each column the number of
// the values that are not NULL, its zone map, and for each indexed column a
// Binary Fuse Filter over the canonical payloads of its values. The zone map
// of an ordered column holds the lowest and the highest ZoneKey of its
// values, each cut to zoneKeyMax bytes. A cut lowest key is still a lower
// bound, and a cut highest key has a flag. A column of a kind without an
// order, a column with a FLOAT64 NaN, and a column with no value that is not
// NULL have no zone map.
//
// The writer gives each list of rows one file, and the reader accepts no
// other: each chunk starts where the one before it ends, each field has the
// shortest form, and each chunk is the one encoding of its values. So the
// name of a file, the SHA-256 hash of its bytes, names its rows.

const (
	// formatMagic starts the header and ends the footer.
	formatMagic = 0x5450434f // "OCPT"
	// formatVersion is the version of the format.
	formatVersion = 1
	// headerFixed is the size of the header before its columns, and
	// columnEntry the size of the entry of each column.
	headerFixed = 4 + 2 + 2 + 8 + 4 + 4 + 4
	columnEntry = 8
	// footerSize is the size of the footer.
	footerSize = 32
	// rowGroupRowsMax is the most rows of a row group.
	rowGroupRowsMax = 8192
	// chunkRawMax is the most raw bytes of a column chunk, and columnsMax the
	// most columns of a file.
	chunkRawMax = 64 << 20
	columnsMax  = 4096
	// zoneKeyMax is the most bytes of each key of a zone map.
	zoneKeyMax = 64
	// partSuffix ends the name of each part file, and tempSuffix the name of
	// a file that a writer has not finished.
	partSuffix = ".cpart"
	tempSuffix = ".tmp"
)

// The flags of a file, of a column, and of a zone map.
const (
	fileHasTenant  = 1
	columnIndexed  = 1
	zonePresent    = 1
	zoneMaxIsShort = 2
)

// crcTable is the table of CRC-32C.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// header is the header of a part file.
type header struct {
	table     uint64
	day       int32
	hasTenant bool
	timeIndex uint32
	cols      []Column
}

// appendHeader appends the encoding of h, with its CRC, to b.
func appendHeader(b []byte, h *header) []byte {
	start := len(b)
	b = binary.LittleEndian.AppendUint32(b, formatMagic)
	b = binary.LittleEndian.AppendUint16(b, formatVersion)
	var flags uint16
	if h.hasTenant {
		flags |= fileHasTenant
	}
	b = binary.LittleEndian.AppendUint16(b, flags)
	b = binary.LittleEndian.AppendUint64(b, h.table)
	b = binary.LittleEndian.AppendUint32(b, uint32(h.day))
	b = binary.LittleEndian.AppendUint32(b, h.timeIndex)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(h.cols)))
	for _, c := range h.cols {
		b = binary.LittleEndian.AppendUint32(b, c.ID)
		var cf byte
		if c.Indexed {
			cf |= columnIndexed
		}
		b = append(b, c.Kind, c.Scale, cf, 0)
	}
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b[start:], crcTable))
}

// headerSize returns the size of the header of a file with n columns.
func headerSize(n int) int { return headerFixed + n*columnEntry + 4 }

// readHeader reads the header at the start of b.
func readHeader(b []byte) (*header, int, error) {
	if len(b) < headerFixed+4 {
		return nil, 0, fmt.Errorf("the file has %d bytes, fewer than a header", len(b))
	}
	if binary.LittleEndian.Uint32(b) != formatMagic {
		return nil, 0, fmt.Errorf("the file does not start with the magic of a part")
	}
	if v := binary.LittleEndian.Uint16(b[4:]); v != formatVersion {
		return nil, 0, fmt.Errorf("the file has the format version %d, and this build reads %d", v, formatVersion)
	}
	flags := binary.LittleEndian.Uint16(b[6:])
	if flags&^fileHasTenant != 0 {
		return nil, 0, fmt.Errorf("the header has the flags %#x, which this build does not know", flags)
	}
	h := &header{
		hasTenant: flags&fileHasTenant != 0,
		table:     binary.LittleEndian.Uint64(b[8:]),
		day:       int32(binary.LittleEndian.Uint32(b[16:])),
		timeIndex: binary.LittleEndian.Uint32(b[20:]),
	}
	n := binary.LittleEndian.Uint32(b[24:])
	if n == 0 || n > columnsMax {
		return nil, 0, fmt.Errorf("the header has %d columns, outside 1 to %d", n, columnsMax)
	}
	size := headerSize(int(n))
	if len(b) < size {
		return nil, 0, fmt.Errorf("the header of %d columns has %d bytes, and it has %d", n, len(b), size)
	}
	if got, want := binary.LittleEndian.Uint32(b[size-4:]), crc32.Checksum(b[:size-4], crcTable); got != want {
		return nil, 0, fmt.Errorf("the header has the CRC-32C %#x, and its bytes have %#x", got, want)
	}
	h.cols = make([]Column, n)
	timeIndex := false
	for i := range h.cols {
		e := b[headerFixed+i*columnEntry:]
		c := Column{ID: binary.LittleEndian.Uint32(e), Kind: e[4], Scale: e[5], Indexed: e[6]&columnIndexed != 0}
		switch {
		case c.ID == 0 || (i > 0 && c.ID <= h.cols[i-1].ID):
			return nil, 0, fmt.Errorf("the column %d of the header has the ID %d, out of the increasing order of the IDs", i, c.ID)
		case c.Kind == 0 || e[6]&^columnIndexed != 0 || e[7] != 0:
			return nil, 0, fmt.Errorf("the column %d of the header has no valid kind or flags", c.ID)
		}
		timeIndex = timeIndex || (c.ID == h.timeIndex && c.Kind == kindTimestamp)
		h.cols[i] = c
	}
	if !timeIndex {
		return nil, 0, fmt.Errorf("the header has no TIMESTAMP column with the ID %d of TIME INDEX", h.timeIndex)
	}
	return h, size, nil
}

// chunkRef is where a chunk is in its file: its offset, its size with its
// CRC, and the size of its raw bytes. A chunk with size 0 does not exist.
type chunkRef struct {
	off  uint64
	size uint32
	raw  uint32
}

// rowGroup is the metadata of a row group.
type rowGroup struct {
	rows                 int
	timeMin, timeMax     int64
	lsnMin, lsnMax       uint64
	tenantMin, tenantMax []byte
	tenants, seqs, lsns  chunkRef
	cols                 []colMeta
}

// colMeta is the metadata of a column in a row group.
type colMeta struct {
	nonNull  int
	values   chunkRef
	validity chunkRef
	// zone is the zone map: present, the lowest key, and the highest key,
	// which is a prefix of the highest key when maxShort.
	zone     bool
	maxShort bool
	min, max []byte
	// filter is the encoding of the Binary Fuse Filter of an indexed
	// column, which readDirectory checks and a read decodes when it uses it.
	filter []byte
}

// appendRef appends the encoding of r to b.
func appendRef(b []byte, r chunkRef) []byte {
	b = binary.LittleEndian.AppendUint64(b, r.off)
	b = binary.LittleEndian.AppendUint32(b, r.size)
	return binary.LittleEndian.AppendUint32(b, r.raw)
}

// appendBytes appends the unsigned varint of the length of v, and v, to b.
func appendBytes(b, v []byte) []byte {
	return append(binary.AppendUvarint(b, uint64(len(v))), v...)
}

// appendDirectory appends the encoding of the directory of the row groups
// rgs of a file with the header h to b.
func appendDirectory(b []byte, h *header, rgs []rowGroup) []byte {
	b = binary.LittleEndian.AppendUint32(b, uint32(len(rgs)))
	for i := range rgs {
		g := &rgs[i]
		b = binary.LittleEndian.AppendUint32(b, uint32(g.rows))
		b = binary.LittleEndian.AppendUint64(b, uint64(g.timeMin))
		b = binary.LittleEndian.AppendUint64(b, uint64(g.timeMax))
		b = binary.LittleEndian.AppendUint64(b, g.lsnMin)
		b = binary.LittleEndian.AppendUint64(b, g.lsnMax)
		if h.hasTenant {
			b = appendBytes(b, g.tenantMin)
			b = appendBytes(b, g.tenantMax)
			b = appendRef(b, g.tenants)
		}
		b = appendRef(b, g.seqs)
		b = appendRef(b, g.lsns)
		for j := range g.cols {
			c := &g.cols[j]
			b = binary.LittleEndian.AppendUint32(b, uint32(c.nonNull))
			if c.nonNull > 0 {
				b = appendRef(b, c.values)
			}
			if c.nonNull < g.rows {
				b = appendRef(b, c.validity)
			}
			var zf byte
			if c.zone {
				zf |= zonePresent
			}
			if c.maxShort {
				zf |= zoneMaxIsShort
			}
			b = append(b, zf)
			if c.zone {
				b = appendBytes(b, c.min)
				b = appendBytes(b, c.max)
			}
			if h.cols[j].Indexed {
				b = appendBytes(b, c.filter)
			}
		}
	}
	return b
}

// minRowGroupBytes returns the fewest bytes of the metadata of a row group
// in the directory of a file with the header h: its rows, its ranges of
// times and LSNs, its tenant IDs, the refs of its tenant, sequence, and LSN
// chunks, and for each column the number of its values, one ref (a row
// group has a value or a NULL), the flags of its zone map, and the length
// of the filter of an indexed column. readDirectory checks the number of
// the row groups against it before it allocates them.
func minRowGroupBytes(h *header) uint64 {
	n := uint64(4 + 16 + 16 + 16 + 16)
	if h.hasTenant {
		n += 1 + 1 + 16
	}
	for _, c := range h.cols {
		n += 4 + 16 + 1
		if c.Indexed {
			n++
		}
	}
	return n
}

// dirReader reads the fields of a directory.
type dirReader struct {
	b   []byte
	err error
}

func (r *dirReader) fail(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf(format, args...)
	}
}

func (r *dirReader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n < 0 || n > len(r.b) {
		r.fail("the directory ends early")
		return nil
	}
	v := r.b[:n:n]
	r.b = r.b[n:]
	return v
}

func (r *dirReader) u32() uint32 {
	if v := r.take(4); v != nil {
		return binary.LittleEndian.Uint32(v)
	}
	return 0
}

func (r *dirReader) u64() uint64 {
	if v := r.take(8); v != nil {
		return binary.LittleEndian.Uint64(v)
	}
	return 0
}

func (r *dirReader) bytes(limit int) []byte {
	if r.err != nil {
		return nil
	}
	n, m := binary.Uvarint(r.b)
	if m <= 0 || m != uvarintLen(n) || n > uint64(limit) {
		r.fail("the directory has a length that is not valid")
		return nil
	}
	r.b = r.b[m:]
	return r.take(int(n))
}

func (r *dirReader) ref() chunkRef {
	return chunkRef{off: r.u64(), size: r.u32(), raw: r.u32()}
}

// readDirectory reads the directory b of a file with the header h, whose
// chunks start at the offset start and end at the offset end. It checks
// that the chunks follow one another from start to end, in the order of the
// format, and that the rows of the row groups sum to rows.
func readDirectory(b []byte, h *header, start, end, rows uint64) ([]rowGroup, error) {
	r := &dirReader{b: b}
	n := r.u32()
	if r.err == nil && (n == 0 || uint64(n) > rows) {
		return nil, fmt.Errorf("the directory has %d row groups for %d rows", n, rows)
	}
	at := start
	next := func(ref chunkRef, maxRaw uint32, what string) {
		switch {
		case r.err != nil:
		case ref.off != at:
			r.fail("the %s chunk starts at the offset %d, and the chunk before it ends at %d", what, ref.off, at)
		case ref.size <= 4 || uint64(ref.size) > end-at:
			r.fail("the %s chunk has %d bytes, outside its file", what, ref.size)
		case ref.raw > maxRaw:
			r.fail("the %s chunk has %d raw bytes, more than %d", what, ref.raw, maxRaw)
		default:
			at += uint64(ref.size)
		}
	}
	if r.err == nil && uint64(n)*minRowGroupBytes(h) > uint64(len(r.b)) {
		return nil, fmt.Errorf("the directory has %d bytes after the number of its %d row groups, fewer than the %d bytes that each takes at least", len(r.b), n, minRowGroupBytes(h))
	}
	var total uint64
	rgs := make([]rowGroup, 0, n)
	for range n {
		if r.err != nil {
			return nil, r.err
		}
		var g rowGroup
		g.rows = int(r.u32())
		if r.err == nil && (g.rows == 0 || g.rows > rowGroupRowsMax) {
			r.fail("a row group has %d rows, outside 1 to %d", g.rows, rowGroupRowsMax)
		}
		total += uint64(g.rows)
		g.timeMin, g.timeMax = int64(r.u64()), int64(r.u64())
		g.lsnMin, g.lsnMax = r.u64(), r.u64()
		if r.err == nil && (g.timeMin > g.timeMax || g.lsnMin > g.lsnMax) {
			r.fail("a row group has a lowest value above its highest value")
		}
		if h.hasTenant {
			g.tenantMin, g.tenantMax = r.bytes(chunkRawMax), r.bytes(chunkRawMax)
			if r.err == nil && bytes.Compare(g.tenantMin, g.tenantMax) > 0 {
				r.fail("a row group has a lowest tenant ID above its highest one")
			}
			g.tenants = r.ref()
			next(g.tenants, chunkRawMax, "tenant")
		}
		g.seqs = r.ref()
		next(g.seqs, 1+8*uint32(g.rows), "sequence")
		g.lsns = r.ref()
		next(g.lsns, 1+8*uint32(g.rows), "LSN")
		g.cols = make([]colMeta, len(h.cols))
		for j := range g.cols {
			if r.err != nil {
				return nil, r.err
			}
			c := &g.cols[j]
			c.nonNull = int(r.u32())
			if r.err == nil && c.nonNull > g.rows {
				r.fail("a column of a row group of %d rows has %d values", g.rows, c.nonNull)
			}
			if c.nonNull > 0 {
				c.values = r.ref()
				next(c.values, maxRawBytes(h.cols[j].Kind, c.nonNull), "value")
			}
			if c.nonNull < g.rows {
				c.validity = r.ref()
				next(c.validity, uint32(packedLen(g.rows, 1)), "validity")
			}
			zf := r.take(1)
			if zf != nil {
				if zf[0]&^(zonePresent|zoneMaxIsShort) != 0 || (zf[0]&zonePresent == 0 && zf[0] != 0) {
					r.fail("a zone map has the flags %#x, which are not valid", zf[0])
				}
				c.zone, c.maxShort = zf[0]&zonePresent != 0, zf[0]&zoneMaxIsShort != 0
			}
			if c.zone {
				c.min, c.max = r.bytes(zoneKeyMax), r.bytes(zoneKeyMax)
				if r.err == nil && (bytes.Compare(c.min, c.max) > 0 || c.nonNull == 0 || !ordered(h.cols[j].Kind) || (c.maxShort && len(c.max) != zoneKeyMax)) {
					r.fail("a zone map is not valid for its column")
				}
			}
			if h.cols[j].Indexed {
				c.filter = r.bytes(chunkRawMax)
				if r.err == nil {
					if _, err := binaryfuse.Decode(c.filter); err != nil {
						r.fail("the filter of a column is not valid: %v", err)
					}
				}
			}
		}
		if r.err != nil {
			return nil, r.err
		}
		rgs = append(rgs, g)
	}
	if r.err != nil {
		return nil, r.err
	}
	if len(r.b) != 0 {
		return nil, fmt.Errorf("the directory has %d bytes after its row groups", len(r.b))
	}
	if at != end {
		return nil, fmt.Errorf("the chunks end at the offset %d, and the directory starts at %d", at, end)
	}
	if total != rows {
		return nil, fmt.Errorf("the row groups have %d rows, and the footer gives %d", total, rows)
	}
	return rgs, nil
}

// footer is the footer of a file.
type footer struct {
	dirOff uint64
	dirLen uint32
	dirCRC uint32
	rows   uint64
}

// appendFooter appends the encoding of f to b.
func appendFooter(b []byte, f footer) []byte {
	start := len(b)
	b = binary.LittleEndian.AppendUint64(b, f.dirOff)
	b = binary.LittleEndian.AppendUint32(b, f.dirLen)
	b = binary.LittleEndian.AppendUint32(b, f.dirCRC)
	b = binary.LittleEndian.AppendUint64(b, f.rows)
	b = binary.LittleEndian.AppendUint32(b, formatMagic)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b[start:], crcTable))
}

// readFooter reads the footer b of a file of size bytes.
func readFooter(b []byte, size int64) (footer, error) {
	if len(b) != footerSize {
		return footer{}, fmt.Errorf("the footer has %d bytes, and it has %d", len(b), footerSize)
	}
	if got, want := binary.LittleEndian.Uint32(b[28:]), crc32.Checksum(b[:28], crcTable); got != want {
		return footer{}, fmt.Errorf("the footer has the CRC-32C %#x, and its bytes have %#x", got, want)
	}
	if binary.LittleEndian.Uint32(b[24:]) != formatMagic {
		return footer{}, fmt.Errorf("the footer does not end with the magic of a part")
	}
	f := footer{
		dirOff: binary.LittleEndian.Uint64(b),
		dirLen: binary.LittleEndian.Uint32(b[8:]),
		dirCRC: binary.LittleEndian.Uint32(b[12:]),
		rows:   binary.LittleEndian.Uint64(b[16:]),
	}
	if size < footerSize || f.dirOff > uint64(size)-footerSize || uint64(f.dirLen) != uint64(size)-footerSize-f.dirOff || f.rows == 0 {
		return footer{}, fmt.Errorf("the footer of a file of %d bytes gives a directory of %d bytes at the offset %d for %d rows, which does not fit the file", size, f.dirLen, f.dirOff, f.rows)
	}
	return f, nil
}

// maxRawBytes returns the largest raw byte length of a chunk holding n values
// of kind.
func maxRawBytes(kind uint8, n int) uint32 {
	switch kind {
	case kindInt64, kindTimestamp, kindDate, kindInterval, kindUint64, kindFloat64:
		return 1 + 8*uint32(n)
	case kindDecimal, kindUUID:
		return 16 * uint32(n)
	case kindBool:
		return uint32(packedLen(n, 1))
	}
	return chunkRawMax
}

// appendChunk appends the chunk of raw to b: its zstd frame and the CRC-32C
// of the frame. It returns the ref of the chunk, at the offset off of b[0].
func appendChunk(c *codecs, b []byte, off uint64, raw []byte) ([]byte, chunkRef) {
	start := len(b)
	b = c.compress(b, raw)
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b[start:], crcTable))
	return b, chunkRef{off: off + uint64(start), size: uint32(len(b) - start), raw: uint32(len(raw))}
}

// openChunk checks the CRC-32C of the chunk b, the bytes of ref, and returns
// its raw bytes.
func openChunk(c *codecs, b []byte, ref chunkRef) ([]byte, error) {
	if len(b) < 4 {
		return nil, fmt.Errorf("the chunk at the offset %d has %d bytes, fewer than a checksum", ref.off, len(b))
	}
	frame := b[:len(b)-4]
	if got, want := binary.LittleEndian.Uint32(b[len(b)-4:]), crc32.Checksum(frame, crcTable); got != want {
		return nil, fmt.Errorf("the chunk at the offset %d has the CRC-32C %#x, and its bytes have %#x", ref.off, got, want)
	}
	return c.decompress(frame, int(ref.raw))
}

// rowGroupData is the decoded content of a row group: the tenant ID, the
// sequence number, the LSN, and the time index value of each row, and the
// payload of each read column for each row, nil for NULL.
type rowGroupData struct {
	n       int
	tenants [][]byte
	seqs    []uint64
	lsns    []uint64
	times   []int64
	// cols holds the payloads of the column at the same index of the
	// header, or nil for a column that the read did not ask for.
	cols [][][]byte
}

// encodeRowGroup appends the chunks of the rows rows, sorted, to b, at the
// offset off of b[0], and returns their metadata. cols are the columns of
// the file.
func encodeRowGroup(cs *codecs, b []byte, off uint64, h *header, rows []Row) ([]byte, rowGroup, error) {
	g := rowGroup{rows: len(rows), timeMin: math.MaxInt64, timeMax: math.MinInt64, lsnMin: math.MaxUint64}
	seqs := make([]uint64, len(rows))
	lsns := make([]uint64, len(rows))
	tenants := make([][]byte, len(rows))
	payloads := make([][][]byte, len(h.cols))
	var fields [][]byte
	for i := range rows {
		r := &rows[i]
		seqs[i], lsns[i], tenants[i] = r.Seq, r.LSN, []byte(r.Tenant)
		g.timeMin, g.timeMax = min(g.timeMin, r.Time), max(g.timeMax, r.Time)
		g.lsnMin, g.lsnMax = min(g.lsnMin, r.LSN), max(g.lsnMax, r.LSN)
		var err error
		if fields, err = fieldsOf(h.cols, r.Value, fields); err != nil {
			return nil, rowGroup{}, err
		}
		for j, p := range fields {
			payloads[j] = append(payloads[j], p)
		}
	}
	var ref chunkRef
	if h.hasTenant {
		g.tenantMin, g.tenantMax = tenants[0], tenants[len(tenants)-1]
		b, g.tenants = appendChunk(cs, b, off, appendStrings(nil, tenants, true))
	}
	b, g.seqs = appendChunk(cs, b, off, appendInts(nil, seqs))
	b, g.lsns = appendChunk(cs, b, off, appendInts(nil, lsns))
	g.cols = make([]colMeta, len(h.cols))
	for j, col := range h.cols {
		c := &g.cols[j]
		var present []bool
		var values [][]byte
		for _, p := range payloads[j] {
			present = append(present, p != nil)
			if p != nil {
				values = append(values, p)
			}
		}
		c.nonNull = len(values)
		if c.nonNull > 0 {
			b, ref = appendChunk(cs, b, off, appendValues(nil, col.Kind, values))
			c.values = ref
		}
		if c.nonNull < len(rows) {
			b, ref = appendChunk(cs, b, off, appendBits(nil, present))
			c.validity = ref
		}
		c.zone, c.maxShort, c.min, c.max = zoneOf(col.Kind, values)
		if col.Indexed {
			keys := values
			if col.Kind == kindFloat64 {
				keys = make([][]byte, len(values))
				for i, p := range values {
					keys[i] = filterKey(col.Kind, p)
				}
			}
			f := binaryfuse.BuildKeys(keys)
			c.filter = binaryfuse.Append(nil, f)
		}
	}
	return b, g, nil
}

// zoneOf returns the zone map of the payloads values of the kind kind.
func zoneOf(kind uint8, values [][]byte) (zone, maxShort bool, lo, hi []byte) {
	if len(values) == 0 || !ordered(kind) {
		return false, false, nil, nil
	}
	for i, p := range values {
		k, ok := ZoneKey(kind, p)
		if !ok {
			return false, false, nil, nil
		}
		if i == 0 || bytes.Compare(k, lo) < 0 {
			lo = k
		}
		if i == 0 || bytes.Compare(k, hi) > 0 {
			hi = k
		}
	}
	if len(lo) > zoneKeyMax {
		lo = lo[:zoneKeyMax]
	}
	if len(hi) > zoneKeyMax {
		hi, maxShort = hi[:zoneKeyMax], true
	}
	return true, maxShort, bytes.Clone(lo), bytes.Clone(hi)
}

// decodeRowGroup decodes the keys of the rows of the row group g of a file
// with the header h: the tenant IDs, the sequence numbers, the LSNs, and the
// times, from the column of TIME INDEX, which it always decodes. It decodes
// the columns want too. read gives the bytes of a chunk.
func decodeRowGroup(h *header, g *rowGroup, want func(j int) bool, read func(chunkRef) ([]byte, error)) (*rowGroupData, error) {
	d := &rowGroupData{n: g.rows, cols: make([][][]byte, len(h.cols))}
	if h.hasTenant {
		raw, err := read(g.tenants)
		if err != nil {
			return nil, err
		}
		if d.tenants, err = readStrings(raw, g.rows, nil); err != nil {
			return nil, err
		}
		if !bytes.Equal(appendStrings(nil, d.tenants, true), raw) {
			return nil, fmt.Errorf("the tenant IDs of a row group are not in the one encoding of their values")
		}
	}
	var err error
	if d.seqs, err = readIntChunk(g.seqs, g.rows, read); err != nil {
		return nil, err
	}
	if d.lsns, err = readIntChunk(g.lsns, g.rows, read); err != nil {
		return nil, err
	}
	if err := decodeColumns(h, g, d, func(j int) bool { return want(j) || h.cols[j].ID == h.timeIndex }, read); err != nil {
		return nil, err
	}
	if d.times == nil {
		return nil, fmt.Errorf("the row group has no column of TIME INDEX")
	}
	return d, nil
}

// decodeColumns decodes the columns want of the row group g of a file with
// the header h into d, which decodeRowGroup gave, and skips a column that d
// holds already. read gives the bytes of a chunk.
func decodeColumns(h *header, g *rowGroup, d *rowGroupData, want func(j int) bool, read func(chunkRef) ([]byte, error)) error {
	for j, col := range h.cols {
		if !want(j) || d.cols[j] != nil {
			continue
		}
		c := &g.cols[j]
		present := make([]bool, g.rows)
		for i := range present {
			present[i] = true
		}
		if c.nonNull < g.rows {
			raw, err := read(c.validity)
			if err != nil {
				return err
			}
			if present, err = readBits(raw, g.rows); err != nil {
				return err
			}
			count := 0
			for _, p := range present {
				if p {
					count++
				}
			}
			if count != c.nonNull {
				return fmt.Errorf("the validity bitmap of a column has %d values, and the directory gives %d", count, c.nonNull)
			}
		}
		var values [][]byte
		if c.nonNull > 0 {
			raw, err := read(c.values)
			if err != nil {
				return err
			}
			if values, err = readValues(col.Kind, raw, c.nonNull); err != nil {
				return err
			}
		}
		out := make([][]byte, g.rows)
		k := 0
		for i, p := range present {
			if p {
				out[i] = values[k]
				k++
			}
		}
		d.cols[j] = out
		if col.ID == h.timeIndex {
			if c.nonNull != g.rows {
				return fmt.Errorf("the column of TIME INDEX has a NULL")
			}
			d.times = make([]int64, g.rows)
			for i, p := range out {
				d.times[i] = timeOf(p)
			}
		}
	}
	return nil
}

// readIntChunk reads the n integers of the chunk ref.
func readIntChunk(ref chunkRef, n int, read func(chunkRef) ([]byte, error)) ([]uint64, error) {
	raw, err := read(ref)
	if err != nil {
		return nil, err
	}
	vs, err := readInts(raw, n, nil)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(appendInts(nil, vs), raw) {
		return nil, fmt.Errorf("the integers of a row group are not in the one encoding of their values")
	}
	return vs, nil
}

// fileHash is the hash of the bytes of a file, which names it.
type fileHash = [sha256.Size]byte

// newHash returns the hash that names a file.
func newHash() hash.Hash { return sha256.New() }
