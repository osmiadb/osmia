package columnar

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"path/filepath"
	"slices"
	"strconv"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// DefaultTargetFileBytes is the bytes of a .cpart file after which a writer
// starts the next file at the next tenant. A tenant with more bytes than
// this in one file gets more files, split at a Row Group.
const DefaultTargetFileBytes = 16 << 20

// PartInfo describes a .cpart file that a builder wrote. Its fields are those
// of the manifest record of the file.
type PartInfo struct {
	Hash      [sha256.Size]byte
	SizeBytes uint64
	RowCount  uint64
	// MinTenant and MaxTenant are the tenant parts of the first and the
	// last row.
	MinTenant, MaxTenant []byte
	// SingleTenant is true when all the rows have one tenant part.
	SingleTenant bool
	// MinRowID and MaxRowID are the lowest and the highest Row ID of the
	// rows, of any tenant.
	MinRowID, MaxRowID ids.RowID
	RowGroups          uint32
}

// errWriterUse marks an error of the input of a builder: the build wrote
// nothing that it keeps.
var errWriterUse = errors.New("the input of a .cpart build is not valid")

// colBuilder holds the values of one column of the Row Group that a writer
// fills.
type colBuilder struct {
	col colpart.Column
	blk block
	// lo and hi are the bounds of the oversized STRING values.
	lo, hi []byte
}

// rowKey tracks the ordering key of the last row accepted by a writer.
type rowKey struct {
	encTenant []byte
	rowID     ids.RowID
}

// rowGroupBuilder holds per-Row-Group state and reusable scratch buffers.
// reset clears logical contents while retaining slice capacities across Row
// Groups.
type rowGroupBuilder struct {
	rows int
	// spanBytes is the bytes of the tenants of spans in the directory.
	spanBytes int64
	rowIDs    block
	pks       block
	kv        block
	cols      []colBuilder
	spans     []colpart.TenantSpan
	buf       []byte
	rawBuf    []byte
}

func newRowGroupBuilder(cols []colpart.Column) rowGroupBuilder {
	rg := rowGroupBuilder{cols: make([]colBuilder, len(cols))}
	for i, c := range cols {
		rg.cols[i] = colBuilder{col: c}
	}
	rg.reset()
	return rg
}

// reset clears the current Row Group while retaining backing slice capacities
// for spans, column blocks, and scratch buffers.
func (rg *rowGroupBuilder) reset() {
	rg.rows = 0
	rg.spans = rg.spans[:0]
	rg.spanBytes = 0
	rg.buf = rg.buf[:0]
	rg.rawBuf = rg.rawBuf[:0]
	resetBlock(&rg.rowIDs, codecRowID, 0)
	resetBlock(&rg.pks, codecPK, 0)
	resetBlock(&rg.kv, codecKVBytes, 0)
	for i := range rg.cols {
		c := &rg.cols[i]
		resetBlock(&c.blk, codec(c.col.Kind), c.col.Scale)
		c.lo, c.hi = nil, nil
	}
}

func (rg *rowGroupBuilder) estimatedBytes() int64 {
	return 8 + rg.spanBytes + int64(sysChunks+len(rg.cols))*chunkRefSize + int64(len(rg.cols))*zoneFixed
}

// writer writes rows into .cpart files of one table. It starts a new file at
// a tenant when the file has its target bytes, or at a Row Group when one
// tenant has the target bytes in the file. The bytes of a file count its
// directory and its footer, so that a file of many small tenants, whose
// directory names each tenant, ends near its target too.
type writer struct {
	// Writer-lifetime state.
	s      *Store
	h      header
	target int64
	last   opt.Val[rowKey]
	out    []PartInfo

	// File-lifetime state: the file that the writer fills, or nil.
	f   vfs.File
	tmp string
	sum hash.Hash
	off int64
	// dirBytes is the bytes of the directory entries of rgs.
	dirBytes int64
	rgs      []rowGroupMeta
	info     PartInfo
	// tenantAt is the size of the file before the first Row Group that
	// holds only rows of the tenant of the last row, or -1 while the Row
	// Group that the writer fills holds rows of other tenants.
	tenantAt int64

	// Per-Row-Group state and reusable scratch buffers.
	rg rowGroupBuilder
}

// newWriter returns a writer of the table tableID with the columns cols, in
// increasing order of their IDs.
func newWriter(s *Store, tableID ids.ObjectID, cols []colpart.Column) (*writer, error) {
	if len(cols) > columnsMax {
		return nil, fmt.Errorf("%w: %d columns, more than %d", errWriterUse, len(cols), columnsMax)
	}
	for i, c := range cols {
		if c.Kind <= colpart.KindInvalid || c.Kind > colpart.KindString || c.ID >= sysColumnFirst {
			return nil, fmt.Errorf("%w: the column %d has the kind %d", errWriterUse, c.ID, c.Kind)
		}
		if i > 0 && c.ID <= cols[i-1].ID {
			return nil, fmt.Errorf("%w: the column %d follows the column %d", errWriterUse, c.ID, cols[i-1].ID)
		}
	}
	return &writer{
		s:      s,
		h:      header{table: tableID, cols: slices.Clone(cols)},
		target: s.targetBytes,
		rg:     newRowGroupBuilder(cols),
	}, nil
}

func resetBlock(b *block, c codec, scale uint8) {
	*b = block{codec: c, scale: scale, bools: b.bools[:0], i64: b.i64[:0], u64: b.u64[:0], rowIDs: b.rowIDs[:0], f64: b.f64[:0], dec: b.dec[:0], b16: b.b16[:0], strs: b.strs[:0], strData: b.strData[:0]}
}

// appendStr adds the string v to b.
func appendStr(b *block, v []byte) {
	b.strs = append(b.strs, strRef{off: uint32(len(b.strData)), len: uint32(len(v))})
	b.strData = append(b.strData, v...)
}

// add adds r to the file. Rows come in increasing order of their tenant
// part and their Row ID.
func (w *writer) add(r *colpart.Row) error {
	if len(r.Values) != len(w.rg.cols) {
		return fmt.Errorf("%w: a row has %d values for %d columns", errWriterUse, len(r.Values), len(w.rg.cols))
	}
	if r.RowID == 0 || len(r.PK) > maxKeyBytes || len(r.EncTenant) > maxKeyBytes {
		return fmt.Errorf("%w: a row has the Row ID %d, a key of %d bytes, and a tenant part of %d bytes", errWriterUse, r.RowID, len(r.PK), len(r.EncTenant))
	}
	prev, hasPrev := w.last.Get()
	newTenant := !hasPrev || !bytes.Equal(prev.encTenant, r.EncTenant)
	if hasPrev {
		if c := bytes.Compare(prev.encTenant, r.EncTenant); c > 0 || (c == 0 && r.RowID <= prev.rowID) {
			return fmt.Errorf("%w: the row with the Row ID %d does not follow the row with the Row ID %d", errWriterUse, r.RowID, prev.rowID)
		}
	}
	if newTenant && w.f != nil && w.size() >= w.target {
		if err := w.flush(); err != nil {
			return err
		}
		if err := w.finish(); err != nil {
			return err
		}
	}
	if w.f == nil {
		if err := w.start(); err != nil {
			return err
		}
	}
	if newTenant {
		// The bytes of a tenant count from the first Row Group that holds
		// only its rows.
		w.tenantAt = w.size()
		if w.rg.rows > 0 {
			w.tenantAt = -1
		}
	}
	if err := w.rg.addRow(r, newTenant); err != nil {
		return err
	}
	w.last = opt.Some(rowKey{
		encTenant: append(prev.encTenant[:0], r.EncTenant...),
		rowID:     r.RowID,
	})
	if w.rg.rows == colpart.RowGroupRows {
		if err := w.flush(); err != nil {
			return err
		}
		if w.tenantAt < 0 {
			w.tenantAt = w.size()
		} else if w.size()-w.tenantAt >= w.target {
			return w.finish()
		}
	}
	return nil
}

// addRow adds r to the Row Group.
func (rg *rowGroupBuilder) addRow(r *colpart.Row, newTenant bool) error {
	if newTenant || len(rg.spans) == 0 {
		rg.spans = append(rg.spans, colpart.TenantSpan{EncTenant: bytes.Clone(r.EncTenant), StartRow: uint32(rg.rows), MinRowID: r.RowID})
		rg.spanBytes += int64(spanFixed + len(r.EncTenant))
	}
	s := &rg.spans[len(rg.spans)-1]
	s.RowCount++
	s.MaxRowID = r.RowID
	rg.rowIDs.rowIDs = append(rg.rowIDs.rowIDs, r.RowID)
	appendStr(&rg.pks, r.PK)
	rg.kv.u64 = append(rg.kv.u64, uint64(r.KVBytes))
	for i := range rg.cols {
		c := &rg.cols[i]
		v := &r.Values[i]
		b := &c.blk
		row := rg.rows
		if v.Null {
			b.nulls.set(row)
			b.nullCount++
		}
		switch c.col.Kind {
		case colpart.KindBool:
			b.bools = append(b.bools, v.Bool && !v.Null)
		case colpart.KindInt64:
			b.i64 = append(b.i64, nonNull(v.Int64, v.Null))
		case colpart.KindUint64:
			b.u64 = append(b.u64, nonNull(v.Uint64, v.Null))
		case colpart.KindFloat64:
			b.f64 = append(b.f64, nonNull(v.Float64, v.Null))
		case colpart.KindDecimal:
			b.dec = append(b.dec, nonNull(v.Decimal, v.Null))
		case colpart.KindBytes16:
			b.b16 = append(b.b16, nonNull(v.Bytes16, v.Null))
		case colpart.KindString:
			switch {
			case v.Null:
				appendStr(b, nil)
			case v.Oversized || len(v.String) > colpart.MaxStringBytes:
				b.oversized.set(row)
				b.oversizedCount++
				appendStr(b, nil)
				var hi []byte
				var ok bool
				if v.Oversized {
					hi, ok = colpart.StringPrefixUpperBound(v.String)
				} else {
					hi, ok = colpart.StringUpperBound(v.String)
				}
				if !ok {
					return fmt.Errorf("%w: a STRING value of the column %d has no upper bound", errWriterUse, c.col.ID)
				}
				lo := colpart.StringLowerBound(v.String)
				if c.lo == nil || bytes.Compare(lo, c.lo) < 0 {
					c.lo = lo
				}
				if c.hi == nil || bytes.Compare(hi, c.hi) > 0 {
					c.hi = hi
				}
			default:
				if _, ok := colpart.StringUpperBound(v.String); !ok {
					return fmt.Errorf("%w: a STRING value of the column %d has no upper bound", errWriterUse, c.col.ID)
				}
				appendStr(b, v.String)
			}
		case colpart.KindInvalid:
		}
	}
	rg.rows++
	return nil
}

func nonNull[T any](v T, null bool) T {
	if null {
		var zero T
		return zero
	}
	return v
}

// start creates the next file.
func (w *writer) start() error {
	w.tmp = filepath.Join(w.s.dir, "tmp-"+strconv.FormatUint(w.s.nextTmp(), 10)+tmpSuffix)
	f, err := w.s.fs.Create(w.tmp)
	if err != nil {
		return w.s.fatal(fmt.Errorf("create the .cpart file %s: %w", w.tmp, diskerr.WriteFailed(err)))
	}
	w.f, w.sum, w.off, w.dirBytes, w.rgs, w.tenantAt = f, sha256.New(), 0, 0, nil, 0
	w.info = PartInfo{}
	w.rg.buf = appendHeader(w.rg.buf[:0], &w.h)
	return w.write(w.rg.buf)
}

// write writes b at the end of the file.
func (w *writer) write(b []byte) error {
	if _, err := w.f.Write(b); err != nil {
		return w.s.fatal(fmt.Errorf("write the .cpart file %s: %w", w.tmp, diskerr.WriteFailed(err)))
	}
	w.sum.Write(b)
	w.off += int64(len(b))
	return nil
}

// encode compresses the blocks of rg into rg.buf and returns its metadata and
// the encoded bytes referencing rg.buf.
func (rg *rowGroupBuilder) encode(cs *codecs, fileOff int64) (rowGroupMeta, []byte, error) {
	meta := rowGroupMeta{rows: rg.rows, spans: slices.Clone(rg.spans)}
	buf := rg.buf[:0]
	blocks := make([]*block, 0, sysChunks+len(rg.cols))
	blocks = append(blocks, &rg.rowIDs, &rg.pks, &rg.kv)
	for i := range rg.cols {
		blocks = append(blocks, &rg.cols[i].blk)
	}
	for _, b := range blocks {
		b.rows = rg.rows
		raw, err := appendBlock(rg.rawBuf[:0], b)
		if err != nil {
			return rowGroupMeta{}, nil, err
		}
		rg.rawBuf = raw
		start := len(buf)
		buf = cs.compress(buf, raw)
		buf = binary.LittleEndian.AppendUint32(buf, crc32.Checksum(buf[start:], crcTable))
		meta.chunks = append(meta.chunks, chunkRef{off: uint64(fileOff) + uint64(start), size: uint32(len(buf) - start), raw: uint32(len(raw))})
	}
	for i := range rg.cols {
		meta.zones = append(meta.zones, zoneOf(&rg.cols[i]))
	}
	rg.buf = buf
	return meta, buf, nil
}

// flush writes the chunks of the Row Group, when it has a row.
func (w *writer) flush() error {
	if w.rg.rows == 0 {
		return nil
	}
	rg, buf, err := w.rg.encode(&w.s.codecs, w.off)
	if err != nil {
		return err
	}
	if err := w.write(buf); err != nil {
		return err
	}
	w.rgs = append(w.rgs, rg)
	w.dirBytes += int64(rowGroupDirSize(&rg))
	if len(w.rgs) == 1 {
		w.info.MinTenant = rg.spans[0].EncTenant
		w.info.MinRowID = rg.spans[0].MinRowID
		w.info.SingleTenant = true
	}
	for _, s := range rg.spans {
		if !bytes.Equal(s.EncTenant, w.info.MinTenant) {
			w.info.SingleTenant = false
		}
		w.info.MinRowID = min(w.info.MinRowID, s.MinRowID)
		w.info.MaxRowID = max(w.info.MaxRowID, s.MaxRowID)
		w.info.MaxTenant = s.EncTenant
	}
	w.info.RowCount += uint64(w.rg.rows)
	w.rg.reset()
	return nil
}

// size returns the bytes of the file when it ends now, less the chunks and
// the bounds of the ZoneMaps of the Row Group that the writer fills: the
// chunks that it wrote, the directory with the entry of that Row Group, and
// the footer.
func (w *writer) size() int64 {
	n := w.off + w.dirBytes + 4 + footerSize
	if w.rg.rows > 0 {
		n += w.rg.estimatedBytes()
	}
	return n
}

// finish writes the directory and the footer of the file, syncs it, and
// moves it to the name of its hash.
func (w *writer) finish() error {
	if w.f == nil {
		return nil
	}
	dirOff := w.off
	b := appendDirectory(w.rg.buf[:0], w.rgs)
	b = appendFooter(b, footer{dirOff: uint64(dirOff), dirLen: uint64(len(b)), rowGroups: uint32(len(w.rgs))})
	w.rg.buf = b
	if err := w.write(b); err != nil {
		return err
	}
	f := w.f
	w.f = nil
	if err := f.Sync(); err != nil {
		return w.s.fatal(fmt.Errorf("sync the .cpart file %s: %w", w.tmp, errors.Join(diskerr.WriteFailed(err), f.Close())))
	}
	if err := f.Close(); err != nil {
		return w.s.fatal(fmt.Errorf("close the .cpart file %s: %w", w.tmp, diskerr.WriteFailed(err)))
	}
	w.info.SizeBytes = uint64(w.off)
	w.info.RowGroups = uint32(len(w.rgs))
	copy(w.info.Hash[:], w.sum.Sum(nil))
	w.info.MinTenant = bytes.Clone(w.info.MinTenant)
	w.info.MaxTenant = bytes.Clone(w.info.MaxTenant)
	if err := w.s.commitFile(w.tmp, w.h.table, &w.info); err != nil {
		return err
	}
	w.out = append(w.out, w.info)
	return nil
}

// close ends the build: it writes the last Row Group and the last file.
func (w *writer) close() ([]PartInfo, error) {
	if err := w.flush(); err != nil {
		return nil, err
	}
	if err := w.finish(); err != nil {
		return nil, err
	}
	return w.out, nil
}

// abort drops the files of the build after an error of its input.
func (w *writer) abort() error {
	var errs []error
	if w.f != nil {
		f := w.f
		w.f = nil
		if err := f.Close(); err != nil {
			errs = append(errs, w.s.fatal(fmt.Errorf("close the .cpart file %s: %w", w.tmp, diskerr.WriteFailed(err))))
		} else if err := w.s.fs.Remove(w.tmp); err != nil {
			errs = append(errs, w.s.fatal(fmt.Errorf("remove the .cpart file %s: %w", w.tmp, diskerr.WriteFailed(err))))
		}
	}
	hashes := make([][sha256.Size]byte, len(w.out))
	for i, p := range w.out {
		hashes[i] = p.Hash
	}
	w.out = nil
	if err := w.s.Discard(hashes); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// fileName returns the name of the file of the hash h.
func fileName(h [sha256.Size]byte) string { return hex.EncodeToString(h[:]) + partSuffix }
