package columnar

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash"
	"hash/crc32"
	"math"
	"path/filepath"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// partWriter writes the rows of one part, sorted, into a new file. It ends a
// row group at the rows or the bytes of the limits, writes each row group
// when it ends, and hashes each byte that it writes, so that finish names
// the file by its hash without reading it again.
type partWriter struct {
	s    *Store
	h    header
	f    vfs.File
	tmp  string
	sum  hash.Hash
	off  uint64
	rgs  []rowGroup
	rows []Row
	// rgBytes is the bytes of rows.
	rgBytes int64
	info    PartInfo
}

// newPartWriter makes a new file for a part with the header h, for a step
// of the kind kind.
func (s *Store) newPartWriter(h header, kind int) (*partWriter, error) {
	tmp, err := s.newTemp()
	if err != nil {
		return nil, err
	}
	writerStarts(tmp, StepKindNames[kind])
	var f vfs.File
	if err := s.gate.run(func() error {
		var cerr error
		f, cerr = s.fs.Create(tmp)
		return cerr
	}); err != nil {
		return nil, s.fail(diskerr.WriteFailed(fmt.Errorf("make a part in %s: %w", s.dir, err)))
	}
	w := &partWriter{s: s, h: h, f: f, tmp: tmp, sum: newHash()}
	w.info = PartInfo{Table: h.table, Day: h.day, HasTenant: h.hasTenant,
		TimeMin: math.MaxInt64, TimeMax: math.MinInt64, LSNMin: math.MaxUint64}
	if err := w.write(appendHeader(nil, &h)); err != nil {
		w.abort()
		return nil, err
	}
	return w, nil
}

// write writes b at the end of the file.
func (w *partWriter) write(b []byte) error {
	if err := w.s.gate.run(func() error {
		_, werr := w.f.Write(b)
		return werr
	}); err != nil {
		return w.s.fail(diskerr.WriteFailed(fmt.Errorf("write a part in %s: %w", w.s.dir, err)))
	}
	w.sum.Write(b)
	w.off += uint64(len(b))
	return nil
}

// add adds r, which comes after each row before it in the order of a part.
func (w *partWriter) add(r Row) error {
	if len(w.rows) > 0 && compareRows(&w.rows[len(w.rows)-1], &r) >= 0 {
		return fmt.Errorf("a part gets the rows out of their order")
	}
	i := &w.info
	if i.Rows == 0 {
		i.TenantMin = r.Tenant
	}
	i.TenantMax = r.Tenant
	i.Rows++
	i.RowBytes += r.size()
	i.TimeMin, i.TimeMax = min(i.TimeMin, r.Time), max(i.TimeMax, r.Time)
	i.LSNMin, i.LSNMax = min(i.LSNMin, r.LSN), max(i.LSNMax, r.LSN)
	w.rows = append(w.rows, r)
	w.rgBytes += r.size()
	if len(w.rows) >= w.s.lim.rowGroupRows || w.rgBytes >= w.s.lim.rowGroupBytes {
		return w.endRowGroup()
	}
	return nil
}

// endRowGroup writes the row group of the rows that add took.
func (w *partWriter) endRowGroup() error {
	if len(w.rows) == 0 {
		return nil
	}
	b, g, err := encodeRowGroup(w.s.pool.codecs, nil, w.off, &w.h, w.rows)
	if err != nil {
		return err
	}
	if err := w.write(b); err != nil {
		return err
	}
	w.rgs = append(w.rgs, g)
	w.rows, w.rgBytes = w.rows[:0], 0
	return nil
}

// bytes returns the bytes of the rows that the part holds.
func (w *partWriter) bytes() int64 { return w.info.RowBytes }

// finish writes the directory and the footer, and installs the file under
// its name. With sync, it makes the file and its name durable; without, the
// file waits for Sync. The part has at least one row.
func (w *partWriter) finish(sync bool) (PartInfo, error) {
	if err := w.endRowGroup(); err != nil {
		w.abort()
		return PartInfo{}, err
	}
	dirOff := w.off
	dir := appendDirectory(nil, &w.h, w.rgs)
	foot := appendFooter(nil, footer{dirOff: dirOff, dirLen: uint32(len(dir)), dirCRC: crc32.Checksum(dir, crcTable), rows: w.info.Rows})
	if err := w.write(append(dir, foot...)); err != nil {
		w.abort()
		return PartInfo{}, err
	}
	w.sum.Write(nameNonce())
	copy(w.info.Hash[:], w.sum.Sum(nil))
	w.info.Size = int64(w.off)
	if sync {
		if err := w.s.gate.run(w.f.Sync); err != nil {
			err = w.s.fail(diskerr.WriteFailed(fmt.Errorf("sync a part in %s: %w", w.s.dir, err)))
			w.abort()
			return PartInfo{}, err
		}
	}
	if err := w.s.install(w, sync); err != nil {
		return PartInfo{}, err
	}
	return w.info, nil
}

// abort closes the file of w, and removes the temporary file when the Store
// is not broken.
func (w *partWriter) abort() {
	_ = w.f.Close()
	_ = w.s.gate.run(func() error { return w.s.fs.Remove(w.tmp) })
}

// install renames the file of w to its name, and reserves the name until
// the owner unreserves it, so that no removal of a pending file of the same
// name, which held the same bytes, removes it. With sync, it syncs the
// directory and closes the file. Without, the file and the directory wait
// for Sync. A file of the name that exists already holds the same bytes, so
// install keeps it.
func (s *Store) install(w *partWriter, sync bool) error {
	name := w.info.Name()
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		_ = w.f.Close()
		return err
	}
	s.reserved[name]++
	if _, pending := s.pending[name]; s.live[name] || pending {
		_ = w.f.Close()
		if err := s.gate.run(func() error { return s.fs.Remove(w.tmp) }); err != nil {
			return s.failLocked(diskerr.WriteFailed(fmt.Errorf("remove a part in %s that another file holds: %w", s.dir, err)))
		}
		return nil
	}
	if err := s.gate.run(func() error { return s.fs.Rename(w.tmp, filepath.Join(s.dir, name)) }); err != nil {
		_ = w.f.Close()
		return s.failLocked(diskerr.WriteFailed(fmt.Errorf("name the part %s: %w", name, err)))
	}
	if !sync {
		s.unsynced = append(s.unsynced, w.f)
		s.dirDirty = true
		return nil
	}
	if err := w.f.Close(); err != nil {
		return s.failLocked(diskerr.WriteFailed(fmt.Errorf("close the part %s: %w", name, err)))
	}
	if err := s.gate.run(func() error { return syncDir(s.fs, s.dir) }); err != nil {
		return s.failLocked(err)
	}
	return nil
}

// unreserveLocked ends the reservations of the names of parts that install
// made, and reports whether any reservation count reached zero. The caller
// holds mu.
func (s *Store) unreserveLocked(parts []PartInfo) bool {
	dropped := false
	for _, p := range parts {
		name := p.Name()
		s.reserved[name]--
		if s.reserved[name] <= 0 {
			delete(s.reserved, name)
			dropped = true
		}
	}
	return dropped
}

// unreserve ends the reservations of the names of parts that install made,
// and removes pending files whose last reservation just ended.
func (s *Store) unreserve(parts []PartInfo) {
	if len(parts) == 0 {
		return
	}
	s.mu.Lock()
	var err error
	if s.unreserveLocked(parts) && len(s.pending) > 0 {
		err = s.unlinkLocked()
	}
	s.mu.Unlock()
	if err != nil {
		s.report()
	}
}

// partMeta is the header and the directory of a part.
type partMeta struct {
	h   *header
	rgs []rowGroup
	// bytes is the memory that the metadata holds: the bytes of the
	// directory, which its tenant IDs, zone maps, and filters point into,
	// and its decoded fields.
	bytes int64
}

// The memory of the decoded fields of the metadata of a part, for the
// count of the cache: of the header and the other fixed fields, of each
// column of the header, of each row group, and of each column of a row
// group. Each is at least the size of its type in memory.
const (
	metaFixedBytes    = 256
	headerColumnBytes = 8
	rowGroupMetaBytes = 160
	colMetaBytes      = 128
)

// metaBytes returns the memory of the metadata of a part with the header h,
// the row groups rgs, and a directory of dirLen bytes.
func metaBytes(h *header, rgs []rowGroup, dirLen int) int64 {
	n := int64(metaFixedBytes+dirLen) + int64(cap(h.cols))*headerColumnBytes + int64(cap(rgs))*rowGroupMetaBytes
	for i := range rgs {
		n += int64(cap(rgs[i].cols)) * colMetaBytes
	}
	return n
}

// metaOf returns the header and the directory of the part p, from the cache
// of the Pool or from the file f.
func (s *Store) metaOf(p *PartInfo, f vfs.File) (*partMeta, error) {
	key := cacheKey{name: p.Name(), off: -1}
	if v := s.pool.cache.get(key); v != nil {
		return v.(*partMeta), nil
	}
	m, err := readMeta(f, p.Size)
	if err != nil {
		return nil, s.corrupted(p, err)
	}
	s.pool.cache.put(key, m, m.bytes)
	return m, nil
}

// readMeta reads the header and the directory of the file f of size bytes.
func readMeta(f vfs.File, size int64) (*partMeta, error) {
	if size < footerSize {
		return nil, fmt.Errorf("the file has %d bytes, fewer than a footer", size)
	}
	b := make([]byte, footerSize)
	if _, err := f.ReadAt(b, size-footerSize); err != nil {
		return nil, fmt.Errorf("read the footer: %w", err)
	}
	ft, err := readFooter(b, size)
	if err != nil {
		return nil, err
	}
	dir := make([]byte, ft.dirLen)
	if _, err := f.ReadAt(dir, int64(ft.dirOff)); err != nil {
		return nil, fmt.Errorf("read the directory: %w", err)
	}
	if got := crc32.Checksum(dir, crcTable); got != ft.dirCRC {
		return nil, fmt.Errorf("the directory has the CRC-32C %#x, and the footer gives %#x", got, ft.dirCRC)
	}
	head := make([]byte, headerFixed)
	if uint64(len(head)) > ft.dirOff {
		return nil, fmt.Errorf("the directory starts at the offset %d, before the end of a header", ft.dirOff)
	}
	if _, err := f.ReadAt(head, 0); err != nil {
		return nil, fmt.Errorf("read the header: %w", err)
	}
	if n := binary.LittleEndian.Uint32(head[24:]); n > 0 && n <= columnsMax && uint64(headerSize(int(n))) <= ft.dirOff {
		head = make([]byte, headerSize(int(n)))
		if _, err := f.ReadAt(head, 0); err != nil {
			return nil, fmt.Errorf("read the header: %w", err)
		}
	}
	h, hsize, err := readHeader(head)
	if err != nil {
		return nil, err
	}
	rgs, err := readDirectory(dir, h, uint64(hsize), ft.dirOff, ft.rows)
	if err != nil {
		return nil, err
	}
	return &partMeta{h: h, rgs: rgs, bytes: metaBytes(h, rgs, len(dir))}, nil
}

// readChunk returns the raw bytes of the chunk ref of the part p, from the
// cache of the Pool or from the file f.
func (s *Store) readChunk(p *PartInfo, f vfs.File, ref chunkRef) ([]byte, error) {
	key := cacheKey{name: p.Name(), off: int64(ref.off)}
	if v := s.pool.cache.get(key); v != nil {
		return v.([]byte), nil
	}
	b := make([]byte, ref.size)
	if _, err := f.ReadAt(b, int64(ref.off)); err != nil {
		return nil, s.corrupted(p, fmt.Errorf("read the chunk at the offset %d: %w", ref.off, err))
	}
	raw, err := openChunk(s.pool.codecs, b, ref)
	if err != nil {
		return nil, s.corrupted(p, err)
	}
	s.pool.cache.put(key, raw, int64(len(raw)))
	return raw, nil
}

// corrupted breaks the Store with err, a part that it could not read
// correctly, and calls OnBroken.
func (s *Store) corrupted(p *PartInfo, err error) error {
	err = s.fail(diskerr.Corrupted(fmt.Errorf("the part %s of the table %d in %s: %w", p.Name(), p.Table, s.dir, err)))
	s.report()
	return err
}

// openFile opens the file of the part p for reading.
func (s *Store) openFile(p *PartInfo) (vfs.File, error) {
	f, err := s.fs.Open(filepath.Join(s.dir, p.Name()))
	if err != nil {
		return nil, s.corrupted(p, fmt.Errorf("open: %w", err))
	}
	return f, nil
}

// rowsOf returns the rows of the row group data d of a part with the header
// h, as rowsAt gives them.
func rowsOf(h *header, d *rowGroupData, rs *reshape, want func(id uint32) bool) []Row {
	idx := make([]int, d.n)
	for i := range idx {
		idx[i] = i
	}
	return rowsAt(h, d, idx, rs, want)
}

// rowsAt returns the rows at the indexes idx of the row group data d of a
// part with the header h, with the reshape rs: the payloads of the columns
// of rs that want takes in their values. d holds the columns of the part
// that the reshape keeps and want takes, with nil for NULL. A column that
// the reshape adds holds its value in each row, also an empty one.
func rowsAt(h *header, d *rowGroupData, idx []int, rs *reshape, want func(id uint32) bool) []Row {
	rows := make([]Row, len(idx))
	for k, i := range idx {
		r := keyOf(h, d, i)
		var v []byte
		for n, c := range rs.cols {
			if !want(c.ID) {
				continue
			}
			j := rs.at[n]
			switch {
			case j < 0:
				v = appendField(v, c.ID, rs.origins[n])
			case d.cols[j][i] != nil:
				v = appendField(v, c.ID, d.cols[j][i])
			}
		}
		r.Value = v
		rows[k] = r
	}
	return rows
}

// keyOf returns the row at the index i of the row group data d of a file
// with the header h, with its keys and no value.
func keyOf(h *header, d *rowGroupData, i int) Row {
	r := Row{Seq: d.seqs[i], LSN: d.lsns[i], Time: d.times[i]}
	if h.hasTenant {
		r.Tenant = string(d.tenants[i])
	}
	return r
}

// DecodePartFile decodes all the rows of the part file b, and checks that
// writing them again gives the same bytes. It is the decoder of the
// format, for the fuzz test.
func DecodePartFile(b []byte) (rows int, err error) {
	f := &memFile{b: b}
	m, err := readMeta(f, int64(len(b)))
	if err != nil {
		return 0, err
	}
	c := newCodecs()
	read := func(ref chunkRef) ([]byte, error) {
		if ref.off+uint64(ref.size) > uint64(len(b)) {
			return nil, fmt.Errorf("a chunk is outside the file")
		}
		return openChunk(c, b[ref.off:ref.off+uint64(ref.size)], ref)
	}
	all := func(int) bool { return true }
	out := appendHeader(nil, m.h)
	var rgs []rowGroup
	for i := range m.rgs {
		d, err := decodeRowGroup(m.h, &m.rgs[i], all, read)
		if err != nil {
			return 0, err
		}
		rs := rowsOf(m.h, d, identityReshape(m.h), func(uint32) bool { return true })
		for j := 1; j < len(rs); j++ {
			if compareRows(&rs[j-1], &rs[j]) >= 0 {
				return 0, fmt.Errorf("the rows of a row group are not in the order of a part")
			}
		}
		var g rowGroup
		out, g, err = encodeRowGroup(c, out, 0, m.h, rs)
		if err != nil {
			return 0, err
		}
		rgs = append(rgs, g)
		rows += len(rs)
	}
	dir := appendDirectory(nil, m.h, rgs)
	out = append(out, dir...)
	out = appendFooter(out, footer{dirOff: uint64(len(out) - len(dir)), dirLen: uint32(len(dir)), dirCRC: crc32.Checksum(dir, crcTable), rows: uint64(rows)})
	if !bytes.Equal(out, b) {
		return 0, fmt.Errorf("the rows of the file are not in the one encoding of a part")
	}
	return rows, nil
}

// memFile is a file in memory, for DecodePartFile.
type memFile struct {
	vfs.File
	b []byte
}

func (f *memFile) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off > int64(len(f.b)) || int64(len(p)) > int64(len(f.b))-off {
		return 0, fmt.Errorf("read %d bytes at the offset %d of a file of %d bytes", len(p), off, len(f.b))
	}
	return copy(p, f.b[off:]), nil
}
