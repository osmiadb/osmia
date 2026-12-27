package columnar

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
)

// part is one .cpart file of a Store. Its fields do not change after the
// Store reads its directory, so a reader uses them without a lock. The Store
// guards the fields that its comment names.
type part struct {
	s    *Store
	hash [sha256.Size]byte
	name string
	size int64
	// h and rgs are nil until the Store read the header, the directory,
	// and the footer of the file. The Store reads the file through its
	// Group of open files, which keeps it open while a read uses it, or
	// while the Pool of the Group keeps it.
	h     *header
	rgs   []rowGroupMeta
	info  PartInfo
	table ids.ObjectID

	// Guarded by Store.mu. pins counts the unreleased fileSets and the rewrites
	// that hold the file, and builds the builds that returned it and that
	// Install or Discard did not end yet. A Discard drops only a pin of a
	// build, so that it never ends the pin of a reader. metaBytes is the
	// ColumnarPartMeta charge currently held for this part.
	pins      int
	builds    int
	live      bool
	metaBytes int64
}

// unused reports whether no table holds p and nothing pins it. The caller
// holds Store.mu.
func (p *part) unused() bool { return p.pins == 0 && p.builds == 0 && !p.live }

var _ colpart.PartView = (*part)(nil)

// openPart opens the file name through the Group of open files of s, and
// reads its header, its directory, and its footer. It fails with
// diskerr.ErrDataCorrupted when they are not whole or their checksums do not
// match.
func (s *Store) openPart(name string, hash [sha256.Size]byte) (*part, error) {
	p := &part{s: s, hash: hash, name: name}
	err := p.withFile(func(f vfs.File) error {
		st, err := f.Stat()
		if err != nil {
			return fmt.Errorf("stat the .cpart file %s: %w", name, err)
		}
		p.size = st.Size()
		if p.h, p.rgs, err = readMeta(f, p.size); err != nil {
			return fmt.Errorf("read the .cpart file %s: %w", name, err)
		}
		return nil
	})
	if err != nil {
		return nil, diskerr.Corrupted(err)
	}
	p.table = p.h.table
	p.info = infoOf(hash, p.size, p.rgs)
	return p, nil
}

// withFile calls fn with the open file of p, which the Group of open files
// of the Store opens when it is not open, and then releases the file. It
// returns the error of fn, of the open, or of a close of a file of the
// Store that the release made.
func (p *part) withFile(fn func(f vfs.File) error) error {
	h, err := p.s.files.Open(p.name)
	if err != nil {
		return fmt.Errorf("open the .cpart file %s: %w", p.name, err)
	}
	err = fn(h.File())
	if cerr := h.Release(); cerr != nil {
		err = errors.Join(err, fmt.Errorf("close a .cpart file: %w", cerr))
	}
	return err
}

// readMeta reads the header, the footer, and the directory of the file f of
// size bytes.
func readMeta(f io.ReaderAt, size int64) (*header, []rowGroupMeta, error) {
	if size < int64(headerSize(0)+footerSize) {
		return nil, nil, fmt.Errorf("the file has %d bytes, fewer than a header and a footer", size)
	}
	fixed := make([]byte, headerFixed)
	if err := readAt(f, fixed, 0); err != nil {
		return nil, nil, err
	}
	n := binary.LittleEndian.Uint32(fixed[20:])
	if n > columnsMax {
		return nil, nil, fmt.Errorf("the header names %d columns, more than %d", n, columnsMax)
	}
	hsize := headerSize(int(n))
	if int64(hsize)+footerSize > size {
		return nil, nil, fmt.Errorf("the file has %d bytes, fewer than its header of %d bytes and a footer", size, hsize)
	}
	hb := make([]byte, hsize)
	if err := readAt(f, hb, 0); err != nil {
		return nil, nil, err
	}
	h, _, err := readHeader(hb)
	if err != nil {
		return nil, nil, err
	}
	fb := make([]byte, footerSize)
	if err := readAt(f, fb, size-footerSize); err != nil {
		return nil, nil, err
	}
	ft, err := readFooter(fb, size, hsize)
	if err != nil {
		return nil, nil, err
	}
	db := make([]byte, ft.dirLen)
	if err := readAt(f, db, int64(ft.dirOff)); err != nil {
		return nil, nil, err
	}
	rgs, err := readDirectory(db, h, hsize, ft)
	if err != nil {
		return nil, nil, err
	}
	return h, rgs, nil
}

// readAt reads len(b) bytes at off of f.
func readAt(f io.ReaderAt, b []byte, off int64) error {
	n, err := f.ReadAt(b, off)
	if n == len(b) {
		return nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		return fmt.Errorf("the file ends at %d bytes, before %d bytes at %d", off+int64(n), len(b), off)
	}
	return err
}

// infoOf returns the PartInfo of a file.
func infoOf(hash [sha256.Size]byte, size int64, rgs []rowGroupMeta) PartInfo {
	info := PartInfo{Hash: hash, SizeBytes: uint64(size), RowGroups: uint32(len(rgs)), SingleTenant: true}
	first := rgs[0].spans[0]
	info.MinTenant, info.MinRowID = first.EncTenant, first.MinRowID
	for _, rg := range rgs {
		info.RowCount += uint64(rg.rows)
		for _, s := range rg.spans {
			info.SingleTenant = info.SingleTenant && bytes.Equal(s.EncTenant, first.EncTenant)
			info.MinRowID = min(info.MinRowID, s.MinRowID)
			info.MaxRowID = max(info.MaxRowID, s.MaxRowID)
			info.MaxTenant = s.EncTenant
		}
	}
	return info
}

// Hash returns the SHA-256 digest of the file.
func (p *part) Hash() [sha256.Size]byte { return p.hash }

// RowGroups returns the number of the Row Groups of the file.
func (p *part) RowGroups() int { return len(p.rgs) }

// Tenants returns the rows of each tenant in the Row Group rg.
func (p *part) Tenants(rg int) []colpart.TenantSpan { return p.rgs[rg].spans }

// ZoneMap returns the range of the values of the column colID in the Row
// Group rg.
func (p *part) ZoneMap(rg int, colID ids.ColumnID) (colpart.ZoneMap, bool) {
	i, ok := p.column(uint64(colID))
	if !ok {
		return colpart.ZoneMap{}, false
	}
	return p.rgs[rg].zones[i], true
}

// column returns the index of the user column id in the header.
func (p *part) column(id uint64) (int, bool) {
	return slices.BinarySearchFunc(p.h.cols, id, func(c colpart.Column, id uint64) int {
		switch {
		case c.ID < id:
			return -1
		case c.ID > id:
			return 1
		}
		return 0
	})
}

// RowGroup opens the Row Group rg for a read.
func (p *part) RowGroup(rg int) (colpart.RowGroupReader, error) {
	if rg < 0 || rg >= len(p.rgs) {
		return nil, fmt.Errorf("the .cpart file %s has %d Row Groups, and the Row Group %d does not exist", p.name, len(p.rgs), rg)
	}
	return &rowGroupReader{p: p, rg: rg}, nil
}

// rowGroupReader reads one Row Group of a part.
type rowGroupReader struct {
	p  *part
	rg int
}

// Rows returns the number of the rows of the Row Group.
func (r *rowGroupReader) Rows() int { return r.p.rgs[r.rg].rows }

// Read resets dst, and fills it with n rows from the row start: the system
// values sys of each, and the values of the columns cols. It reads no chunk
// of a system value that sys does not name, and no chunk of the Row IDs
// when the rows of each tenant of the batch have consecutive Row IDs, which
// their TenantSpan gives. It drops each Vec of dst that cols does not name. A
// column of cols that the file does not hold gets a Vec of KindInvalid. It
// reads each chunk through the ChunkCache of the Store. When a chunk does
// not have a matching checksum or is not whole, it calls the OnCorrupt
// function of the Store, and fails with dst reset.
func (r *rowGroupReader) Read(dst *colpart.ColBatch, start, n int, cols []ids.ColumnID, sys colpart.Sys) error {
	rows := r.Rows()
	if start < 0 || n < 0 || n > colpart.MaxBatchRows || start > rows-n {
		return fmt.Errorf("read %d rows from the row %d of a Row Group of %d rows: at most %d rows of the Row Group", n, start, rows, colpart.MaxBatchRows)
	}
	dst.Cols = slices.DeleteFunc(dst.Cols, func(v *colpart.Vec) bool { return !slices.Contains(cols, v.ID) })
	dst.Reset()
	if err := r.read(dst, start, n, cols, sys); err != nil {
		dst.Reset()
		return err
	}
	return nil
}

// read fills the reset dst for Read.
func (r *rowGroupReader) read(dst *colpart.ColBatch, start, n int, cols []ids.ColumnID, sys colpart.Sys) error {
	var (
		b   *block
		err error
	)
	if sys&colpart.SysRowIDs != 0 && !r.consecutiveRowIDs(dst, start, n) {
		if b, err = r.p.load(r.rg, sysRowID, true); err != nil {
			return err
		}
		dst.RowIDs = append(dst.RowIDs, b.rowIDs[start:start+n]...)
	}
	if sys&colpart.SysPKs != 0 {
		if b, err = r.p.load(r.rg, sysPK, true); err != nil {
			return err
		}
		for i := start; i < start+n; i++ {
			dst.PKs.Append(b.str(i))
		}
	}
	if sys&colpart.SysKVBytes != 0 {
		if b, err = r.p.load(r.rg, sysKVBytes, true); err != nil {
			return err
		}
		for _, v := range b.u64[start : start+n] {
			dst.KVBytes = append(dst.KVBytes, uint32(v))
		}
	}
	for _, id := range cols {
		ci, ok := r.p.column(uint64(id))
		if !ok {
			dst.Col(id, colpart.KindInvalid)
			continue
		}
		if b, err = r.p.load(r.rg, uint64(id), true); err != nil {
			return err
		}
		fillVec(dst.Col(id, r.p.h.cols[ci].Kind), b, start, n)
	}
	dst.Len = n
	dst.SelectAll()
	return nil
}

// consecutiveRowIDs fills dst with the Row IDs of the rows from start, n of
// them, from the TenantSpans of the Row Group, and reports whether it could:
// the rows of a span whose Row IDs from MinRowID to MaxRowID are as many as
// its rows have each Row ID of that range, in increasing order.
func (r *rowGroupReader) consecutiveRowIDs(dst *colpart.ColBatch, start, n int) bool {
	end := start + n
	for _, s := range r.p.rgs[r.rg].spans {
		lo, hi := int(s.StartRow), int(s.StartRow)+int(s.RowCount)
		if hi <= start || lo >= end {
			continue
		}
		if s.RowCount == 0 || s.MaxRowID-s.MinRowID != ids.RowID(s.RowCount-1) {
			dst.RowIDs = dst.RowIDs[:0]
			return false
		}
		for i := max(lo, start); i < min(hi, end); i++ {
			dst.RowIDs = append(dst.RowIDs, s.MinRowID+ids.RowID(i-lo))
		}
	}
	if len(dst.RowIDs) != n {
		dst.RowIDs = dst.RowIDs[:0]
		return false
	}
	return true
}

// fillVec appends the values of the rows from start, n of them, of b to v.
func fillVec(v *colpart.Vec, b *block, start, n int) {
	v.Scale = b.scale
	for i := range n {
		if b.nulls.has(start + i) {
			v.Nulls.Set(i)
		}
		if b.oversized.has(start + i) {
			v.Oversized.Set(i)
		}
	}
	end := start + n
	switch v.Kind {
	case colpart.KindBool:
		v.Bools = append(v.Bools, b.bools[start:end]...)
	case colpart.KindInt64:
		v.Int64s = append(v.Int64s, b.i64[start:end]...)
	case colpart.KindUint64:
		v.Uint64s = append(v.Uint64s, b.u64[start:end]...)
	case colpart.KindFloat64:
		v.Float64s = append(v.Float64s, b.f64[start:end]...)
	case colpart.KindDecimal:
		v.Decimals = append(v.Decimals, b.dec[start:end]...)
	case colpart.KindBytes16:
		v.Bytes16 = append(v.Bytes16, b.b16[start:end]...)
	case colpart.KindString:
		for i := start; i < end; i++ {
			v.Strings.Append(b.str(i))
		}
	case colpart.KindInvalid:
	}
}

// load returns the decoded chunk of the column col in the Row Group rg,
// from the cache when it has it. cache says to keep a chunk that it read in
// the cache.
func (p *part) load(rg int, col uint64, cache bool) (*block, error) {
	key := cacheKey{part: p.hash, rowGroup: uint32(rg), col: col}
	if b := p.s.cache.get(key); b != nil {
		return b, nil
	}
	b, err := p.decode(rg, col)
	if err != nil {
		return nil, p.s.corrupt(diskerr.Corrupted(fmt.Errorf("read the column %d of the Row Group %d of the .cpart file %s: %w", col, rg, p.name, err)))
	}
	if cache {
		p.s.cache.put(key, b)
	}
	return b, nil
}

// decode reads, checks, and decodes the chunk of the column col in the Row
// Group rg.
func (p *part) decode(rg int, col uint64) (*block, error) {
	meta := &p.rgs[rg]
	var ref chunkRef
	var c codec
	ci := -1
	switch col {
	case sysRowID:
		ref, c = meta.chunks[0], codecRowID
	case sysPK:
		ref, c = meta.chunks[1], codecPK
	case sysKVBytes:
		ref, c = meta.chunks[2], codecKVBytes
	default:
		i, ok := p.column(col)
		if !ok {
			return nil, fmt.Errorf("the file has no column %d", col)
		}
		ci = i
		ref, c = meta.chunks[sysChunks+i], codec(p.h.cols[i].Kind)
	}
	buf := make([]byte, ref.size)
	if err := p.withFile(func(f vfs.File) error { return readAt(f, buf, int64(ref.off)) }); err != nil {
		return nil, err
	}
	frame := buf[:len(buf)-4]
	if crc32.Checksum(frame, crcTable) != binary.LittleEndian.Uint32(buf[len(frame):]) {
		return nil, errors.New("the checksum of the chunk does not match")
	}
	raw, err := p.s.codecs.decompress(frame, int(ref.raw))
	if err != nil {
		return nil, err
	}
	b := &block{}
	if err := decodeBlock(raw, c, meta.rows, b); err != nil {
		return nil, err
	}
	if ci >= 0 {
		z := &meta.zones[ci]
		if b.nullCount != int(z.NullCount) || b.oversizedCount != int(z.OversizedCount) {
			return nil, fmt.Errorf("the chunk has %d NULL and %d oversized values, and its ZoneMap names %d and %d", b.nullCount, b.oversizedCount, z.NullCount, z.OversizedCount)
		}
	}
	if c == codecRowID {
		for _, s := range meta.spans {
			rowIDs := b.rowIDs[s.StartRow : s.StartRow+s.RowCount]
			if rowIDs[0] != s.MinRowID || rowIDs[len(rowIDs)-1] != s.MaxRowID {
				return nil, fmt.Errorf("the Row IDs of a tenant go from %d to %d, and the directory names %d to %d", rowIDs[0], rowIDs[len(rowIDs)-1], s.MinRowID, s.MaxRowID)
			}
			for j := 1; j < len(rowIDs); j++ {
				if rowIDs[j] <= rowIDs[j-1] {
					return nil, fmt.Errorf("the Row ID %d follows the Row ID %d in one tenant", rowIDs[j], rowIDs[j-1])
				}
			}
		}
	}
	return b, nil
}
