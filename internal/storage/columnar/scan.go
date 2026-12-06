package columnar

import (
	"bytes"
	"cmp"
	"container/heap"
	"fmt"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/storage/internal/binaryfuse"
)

// Snapshot reads the rows of the Columnar Store at one LSN: the parts that
// the keys of a view of the KV Store at that LSN name, with the tombstones
// of that view, and the rows of the MemParts of a version that the owner
// published with that view. The version pins the files that the view
// names, so they stay on the disk until Close. The methods of a Snapshot
// are safe for concurrent use, except Close.
type Snapshot struct {
	s   *Store
	v   *version
	kv  KVReader
	lsn uint64
}

// Snapshot returns a Snapshot of the view kv of the KV Store, whose applied
// record names lsn. The owner takes the view and calls Snapshot under the
// lock under which it publishes the versions, so that the current version
// holds what the view needs. The caller closes the Snapshot.
func (s *Store) Snapshot(kv KVReader, lsn uint64) (*Snapshot, error) {
	v, err := s.acquire()
	if err != nil {
		return nil, err
	}
	return &Snapshot{s: s, v: v, kv: kv, lsn: lsn}, nil
}

// Close releases the snapshot, so that the files that only it pinned can
// leave the disk.
func (sn *Snapshot) Close() {
	if sn.v != nil {
		sn.s.release(sn.v)
		sn.v = nil
	}
}

// BatchRows is the most rows of a batch of ScanBatches, and of a slice of
// rows that ScanOptions.Select gets.
const BatchRows = 2048

// ScanOptions narrow the rows of a scan. The zero ScanOptions reads every
// row and every column, in increasing order.
type ScanOptions struct {
	// Tenant, when HasTenant is true, is the one tenant ID whose rows the
	// scan reads.
	HasTenant bool
	Tenant    string
	// TimeMin and TimeMax, when Times is true, are the lowest and the
	// highest time index values of the rows, both in the range.
	Times            bool
	TimeMin, TimeMax int64
	// Columns are the IDs of the columns whose values the rows hold, or
	// nil for each column.
	Columns []uint32
	// Equal skips the row groups whose zone map or filter shows that no
	// row has one of the payloads of a column. It is a hint only: the scan
	// still returns other rows of the row groups that it reads, and the
	// caller checks its condition on each row.
	Equal []EqualFilter
	// Reverse reads the days, and the rows of each day, in decreasing
	// order.
	Reverse bool
	// Select, when it is not nil, chooses the rows before the scan decodes
	// their other columns. It gets the rows of each row group that the
	// scan reads, and of the MemPart of each day, that the other options
	// keep, in slices of at most BatchRows rows, in the order of their
	// source, with the fields of the columns of Filter alone in their
	// values. It returns the indexes of the rows to keep, in increasing
	// order. The scan decodes the other columns of a row group only when
	// Select keeps one of its rows, and the rows that it gives hold the
	// fields of the columns of Filter and of Columns. Select runs inside
	// the scan, so it must not read the snapshot.
	Filter []uint32
	Select func(rows []Row) ([]int, error)
}

// EqualFilter is the canonical payloads of the values of one column, for
// ScanOptions.Equal.
type EqualFilter struct {
	Column   uint32
	Payloads [][]byte
}

// timeRange returns the range of the time index values of o.
func (o *ScanOptions) timeRange() (lo, hi int64) {
	if !o.Times {
		return math.MinInt64, math.MaxInt64
	}
	return o.TimeMin, o.TimeMax
}

// Scan calls fn with each row of the table that the snapshot reads, in the
// order of the days, and in each day in the order of a part: the tenant ID,
// the time index value, and the sequence number. A row holds the fields of
// the columns of o. A failure to read a part breaks the Store, with
// diskerr.ErrDataCorrupted in the chain. Scan stops at the first error of
// fn, and returns it.
func (sn *Snapshot) Scan(table uint64, o ScanOptions, fn func(Row) error) error {
	return sn.ScanBatches(table, o, func(rows []Row) error {
		for _, r := range rows {
			if err := fn(r); err != nil {
				return err
			}
		}
		return nil
	})
}

// ScanBatches calls fn with the rows of the table that the snapshot reads,
// in the order of Scan, in batches of at most BatchRows rows. fn can keep
// the rows. ScanBatches stops at the first error of fn, and returns it.
//
// The scan reads the disk only for the rows that it gives next. It lists
// the parts of the days of the range of o, and takes the days one after
// another. In a day, it merges the rows of the parts and of the MemPart: a
// part opens when the merge reaches the first row that the part can hold,
// and a row group of a part is decoded when the merge reaches the first row
// that the row group can hold. A batch ends before each such read, and at
// the end of each day. So a caller that stops at a batch leaves the later
// row groups, parts, and days unread.
func (sn *Snapshot) ScanBatches(table uint64, o ScanOptions, fn func([]Row) error) error {
	lo, hi := o.timeRange()
	if lo > hi {
		return nil
	}
	tombs, err := sn.tombstones(table)
	if err != nil {
		return err
	}
	dayLo, dayHi := DayOf(lo), DayOf(hi)
	parts, err := sn.partsOfDays(table, dayLo, dayHi)
	if err != nil {
		return err
	}
	listed := map[fileHash]bool{}
	days := map[int32][]PartInfo{}
	for _, p := range parts {
		listed[p.Hash] = true
		if p.TimeMax < lo || p.TimeMin > hi {
			continue
		}
		if o.HasTenant && (!p.HasTenant || o.Tenant < p.TenantMin || o.Tenant > p.TenantMax) {
			continue
		}
		days[p.Day] = append(days[p.Day], p)
	}
	mem := map[int32][]Row{}
	for k, mv := range sn.v.mem {
		if k.table != table || k.day < dayLo || k.day > dayHi || (mv.flushed && listed[mv.into]) {
			continue
		}
		mem[k.day] = mv.part.rows
	}
	order := make([]int32, 0, len(days)+len(mem))
	for d := range days {
		order = append(order, d)
	}
	for d := range mem {
		if _, ok := days[d]; !ok {
			order = append(order, d)
		}
	}
	slices.Sort(order)
	if o.Reverse {
		slices.Reverse(order)
	}
	sc := &scanner{sn: sn, table: table, o: &o, lo: lo, hi: hi, tombs: tombs, fn: fn}
	sc.want, sc.filter = wantColumns(o.Columns, o.Filter), wantColumns(o.Filter, nil)
	for i, d := range order {
		if i > 0 {
			if err := sc.flush(); err != nil {
				return err
			}
		}
		if err := sc.scanDay(d, days[d], mem[d]); err != nil {
			return err
		}
	}
	return sc.flush()
}

// wantColumns returns the set of the columns ids and more, or nil for each
// column when ids is nil.
func wantColumns(ids, more []uint32) map[uint32]bool {
	if ids == nil {
		return nil
	}
	out := make(map[uint32]bool, len(ids)+len(more))
	for _, id := range ids {
		out[id] = true
	}
	for _, id := range more {
		out[id] = true
	}
	return out
}

// scanner is one run of ScanBatches.
type scanner struct {
	sn     *Snapshot
	table  uint64
	o      *ScanOptions
	lo, hi int64
	tombs  *tombSet
	// want holds the columns of the rows that the scan gives, and filter
	// the columns that Select reads; nil holds each column.
	want, filter map[uint32]bool
	fn           func([]Row) error
	// out is the batch that the scan fills.
	out []Row
}

// emit adds r to the batch, and passes the batch on when it is full.
func (sc *scanner) emit(r Row) error {
	sc.out = append(sc.out, r)
	if len(sc.out) == BatchRows {
		return sc.flush()
	}
	return nil
}

// flush passes the rows of the batch on, when it has any.
func (sc *scanner) flush() error {
	if len(sc.out) == 0 {
		return nil
	}
	b := sc.out
	sc.out = nil
	return sc.fn(b)
}

// keeps reports whether the scan reads the row r of the day day: a row in
// the range of the times and of the tenant of the options, which no
// tombstone deletes.
func (sc *scanner) keeps(day int32, r *Row) bool {
	if r.Time < sc.lo || r.Time > sc.hi || (sc.o.HasTenant && r.Tenant != sc.o.Tenant) {
		return false
	}
	return !sc.tombs.deletes(day, r)
}

// choose returns the indexes of the rows of rows, whose values hold the
// fields of the columns of Filter, that Select keeps. It calls Select with
// slices of at most BatchRows rows. It returns every index when the
// options have no Select.
func (sc *scanner) choose(rows []Row) ([]int, error) {
	var out []int
	for at := 0; at < len(rows); at += BatchRows {
		part := rows[at:min(at+BatchRows, len(rows))]
		if sc.o.Select == nil {
			for i := range part {
				out = append(out, at+i)
			}
			continue
		}
		idx, err := sc.o.Select(part)
		if err != nil {
			return nil, err
		}
		last := -1
		for _, i := range idx {
			if i <= last || i >= len(part) {
				return nil, fmt.Errorf("the selection of a scan of the table %d gives the index %d after %d, in a slice of %d rows", sc.table, i, last, len(part))
			}
			last = i
			out = append(out, at+i)
		}
	}
	return out, nil
}

// scanDay merges the rows of the parts of the day day and of the rows mem
// of its MemPart, in the order of a part, or in the reverse order.
func (sc *scanner) scanDay(day int32, parts []PartInfo, mem []Row) error {
	var srcs []rowSource
	defer func() {
		for _, s := range srcs {
			s.close()
		}
	}()
	for i := range parts {
		srcs = append(srcs, newPartSource(sc.sn, parts[i], sc.o, sc.want, sc.filter, sc.keeper(day), sc.choose))
	}
	if len(mem) > 0 {
		s, err := sc.memSource(day, mem)
		if err != nil {
			return err
		}
		srcs = append(srcs, s)
	}
	return mergeRows(srcs, sc.o.Reverse, sc.flush, sc.emit)
}

// keeper returns keeps for the rows of the day day.
func (sc *scanner) keeper(day int32) func(*Row) bool {
	return func(r *Row) bool { return sc.keeps(day, r) }
}

// memSource returns the source of the rows mem of the MemPart of the day
// day that the snapshot reads and the scan keeps, in the order of the scan.
func (sc *scanner) memSource(day int32, mem []Row) (rowSource, error) {
	k := dayKey{table: sc.table, day: day}
	var rows []Row
	for i := range mem {
		r := &mem[i]
		if sc.sn.v.visible(k, r, sc.sn.lsn) && sc.keeps(day, r) {
			rows = append(rows, *r)
		}
	}
	rows = sortedRows(rows)
	if sc.o.Select != nil {
		cands := make([]Row, len(rows))
		for i, r := range rows {
			r.Value = project(r.Value, sc.filter)
			cands[i] = r
		}
		idx, err := sc.choose(cands)
		if err != nil {
			return nil, err
		}
		kept := make([]Row, len(idx))
		for j, i := range idx {
			kept[j] = rows[i]
		}
		rows = kept
	}
	for i := range rows {
		rows[i].Value = project(rows[i].Value, sc.want)
	}
	if sc.o.Reverse {
		slices.Reverse(rows)
	}
	return &sliceSource{rows: rows}, nil
}

// project returns the fields of the columns of want of the canonical value
// v, or v for no want.
func project(v []byte, want map[uint32]bool) []byte {
	if want == nil {
		return v
	}
	var out []byte
	for rest := v; len(rest) > 0; {
		f, next, _, err := nextField(rest)
		if err != nil {
			return out
		}
		if want[f.column] {
			out = appendField(out, f.column, f.payload)
		}
		rest = next
	}
	return out
}

// rowSource gives rows in an order, one at a time. The rows that it holds
// in memory are ready. Before it reads the disk for more, its head is a
// bound: a key in the order of the merge that no later row of the source
// is before.
type rowSource interface {
	// head returns the next row, or the bound when ready is false. ok is
	// false at the end of the source.
	head() (r *Row, ready, ok bool)
	// next drops the head, which is ready.
	next()
	// fill reads the next part of the source, when its head is a bound.
	fill() error
	close()
}

// sliceSource gives the rows of a slice.
type sliceSource struct{ rows []Row }

func (s *sliceSource) head() (*Row, bool, bool) {
	if len(s.rows) == 0 {
		return nil, false, false
	}
	return &s.rows[0], true, true
}

func (s *sliceSource) next()       { s.rows = s.rows[1:] }
func (s *sliceSource) fill() error { return nil }
func (s *sliceSource) close()      {}

// partSource gives the rows of a part, row group by row group, and skips
// the row groups that the options rule out. It opens the file at its first
// fill.
type partSource struct {
	sn *Snapshot
	p  PartInfo
	o  *ScanOptions
	// want holds the columns of the rows that the source gives, and
	// filter the columns that choose reads; nil holds each column. keep
	// says which rows of a row group the scan reads, and choose which of
	// them Select keeps.
	want, filter map[uint32]bool
	keep         func(*Row) bool
	choose       func([]Row) ([]int, error)
	f            vfs.File
	m            *partMeta
	// at is the next row group in the order of the scan, rows the rows of
	// the row group that it read last, and bound the head before the next
	// fill.
	at    int
	rows  []Row
	bound Row
}

// newPartSource returns the source of the rows of the part p.
func newPartSource(sn *Snapshot, p PartInfo, o *ScanOptions, want, filter map[uint32]bool, keep func(*Row) bool, choose func([]Row) ([]int, error)) *partSource {
	s := &partSource{sn: sn, p: p, o: o, want: want, filter: filter, keep: keep, choose: choose}
	s.bound = s.boundOf(p.TenantMin, p.TenantMax, p.TimeMin, p.TimeMax)
	return s
}

// boundOf returns the bound of rows whose tenant IDs are from tmin up to
// tmax, and whose times are from lo up to hi, in the order of the scan.
func (s *partSource) boundOf(tmin, tmax string, lo, hi int64) Row {
	qlo, qhi := s.o.timeRange()
	if s.o.HasTenant {
		tmin, tmax = s.o.Tenant, s.o.Tenant
	}
	if s.o.Reverse {
		return Row{Tenant: tmax, Time: min(hi, qhi), Seq: math.MaxUint64}
	}
	return Row{Tenant: tmin, Time: max(lo, qlo)}
}

// group returns the index of the row group that is the i-th in the order of
// the scan.
func (s *partSource) group(i int) int {
	if s.o.Reverse {
		return len(s.m.rgs) - 1 - i
	}
	return i
}

func (s *partSource) head() (*Row, bool, bool) {
	switch {
	case len(s.rows) > 0:
		return &s.rows[0], true, true
	case s.m != nil && s.at == len(s.m.rgs):
		return nil, false, false
	}
	return &s.bound, false, true
}

func (s *partSource) next() { s.rows = s.rows[1:] }

// opened sets up a source whose file f and metadata m are open: it checks
// the header, and finds the first row group that the options do not rule
// out.
func (s *partSource) opened() error {
	if s.m.h.table != s.p.Table || s.m.h.day != s.p.Day || s.m.h.hasTenant != s.p.HasTenant {
		return s.sn.s.corrupted(&s.p, fmt.Errorf("the header names another table or day than the key of the part"))
	}
	s.seek()
	return nil
}

// seek moves at to the next row group that the options do not rule out,
// and sets the bound of its rows.
func (s *partSource) seek() {
	for ; s.at < len(s.m.rgs); s.at++ {
		g := &s.m.rgs[s.group(s.at)]
		if s.groupMayMatch(g) {
			s.bound = s.boundOf(string(g.tenantMin), string(g.tenantMax), g.timeMin, g.timeMax)
			return
		}
	}
}

// fill opens the file at the first fill, and reads the next row group that
// the options do not rule out after that.
func (s *partSource) fill() error {
	st := s.sn.s
	if s.m == nil {
		f, err := st.openFile(&s.p)
		if err != nil {
			return err
		}
		s.f = f
		if s.m, err = st.metaOf(&s.p, f); err != nil {
			return err
		}
		return s.opened()
	}
	if len(s.rows) > 0 || s.at == len(s.m.rgs) {
		return nil
	}
	g := &s.m.rgs[s.group(s.at)]
	s.at++
	defer s.seek()
	rows, err := s.decode(g)
	if err != nil {
		return st.corrupted(&s.p, err)
	}
	if s.o.Reverse {
		slices.Reverse(rows)
	}
	s.rows = rows
	return nil
}

// decode returns the rows of the row group g that the source gives, in the
// order of the part. With a Select, it decodes the columns that Select
// reads first, and the other columns only for a row group in which Select
// keeps a row.
func (s *partSource) decode(g *rowGroup) ([]Row, error) {
	h := s.m.h
	read := func(ref chunkRef) ([]byte, error) { return s.sn.s.readChunk(&s.p, s.f, ref) }
	wants := func(set map[uint32]bool) func(int) bool {
		return func(j int) bool { return set == nil || set[h.cols[j].ID] }
	}
	selecting := s.o.Select != nil
	first := wants(s.want)
	if selecting {
		first = wants(s.filter)
	}
	d, err := decodeRowGroup(h, g, first, read)
	if err != nil {
		return nil, err
	}
	var cands []int
	for i := range d.n {
		k := keyOf(h, d, i)
		if s.keep == nil || s.keep(&k) {
			cands = append(cands, i)
		}
	}
	if !selecting {
		return rowsAt(h, d, cands, first), nil
	}
	kept, err := s.choose(rowsAt(h, d, cands, first))
	if err != nil || len(kept) == 0 {
		return nil, err
	}
	if err := decodeColumns(h, g, d, wants(s.want), read); err != nil {
		return nil, err
	}
	idx := make([]int, len(kept))
	for j, i := range kept {
		idx[j] = cands[i]
	}
	return rowsAt(h, d, idx, wants(s.want)), nil
}

// groupMayMatch reports whether the row group g can hold a row that the
// options of the scan read.
func (s *partSource) groupMayMatch(g *rowGroup) bool {
	lo, hi := s.o.timeRange()
	if g.timeMax < lo || g.timeMin > hi {
		return false
	}
	if s.o.HasTenant && (bytes.Compare([]byte(s.o.Tenant), g.tenantMin) < 0 || bytes.Compare([]byte(s.o.Tenant), g.tenantMax) > 0) {
		return false
	}
	for _, eq := range s.o.Equal {
		j, ok := slices.BinarySearchFunc(s.m.h.cols, eq.Column, func(c Column, id uint32) int { return cmp.Compare(c.ID, id) })
		if !ok {
			continue
		}
		if !colMayHold(s.m.h.cols[j], &g.cols[j], eq.Payloads) {
			return false
		}
	}
	return true
}

// colMayHold reports whether the column c, whose metadata in a row group is
// m, can hold one of the payloads.
func colMayHold(c Column, m *colMeta, payloads [][]byte) bool {
	if m.nonNull == 0 {
		return false
	}
	for _, p := range payloads {
		if m.zone {
			k, ok := ZoneKey(c.Kind, p)
			if ok && (bytes.Compare(k, m.min) < 0 || aboveMax(k, m)) {
				continue
			}
		}
		if c.Indexed && !filterMayContain(m.filter, p) {
			continue
		}
		return true
	}
	return false
}

// filterMayContain reports whether the Binary Fuse Filter encoded in b,
// which readDirectory checked, can hold the payload p.
func filterMayContain(b, p []byte) bool {
	f, err := binaryfuse.Decode(b)
	return err != nil || f.MayContain(p)
}

// aboveMax reports whether the key k is above the highest key of the zone
// map m.
func aboveMax(k []byte, m *colMeta) bool {
	if !m.maxShort {
		return bytes.Compare(k, m.max) > 0
	}
	return bytes.Compare(k[:min(len(k), len(m.max))], m.max) > 0
}

func (s *partSource) close() {
	if s.f != nil {
		_ = s.f.Close()
		s.f = nil
	}
}

// mergeRows calls emit with the rows of srcs, in the order of a part, or in
// the reverse order. Each source gives its rows in that order. It calls
// before, when it is not nil, before each fill of a source.
func mergeRows(srcs []rowSource, reverse bool, before func() error, emit func(Row) error) error {
	h := &rowHeap{reverse: reverse}
	for _, s := range srcs {
		if _, _, ok := s.head(); ok {
			h.items = append(h.items, s)
		}
	}
	heap.Init(h)
	for h.Len() > 0 {
		s := h.items[0]
		r, ready, _ := s.head()
		if ready {
			row := *r
			s.next()
			if err := emit(row); err != nil {
				return err
			}
		} else {
			if before != nil {
				if err := before(); err != nil {
					return err
				}
			}
			if err := s.fill(); err != nil {
				return err
			}
		}
		if _, _, ok := s.head(); ok {
			heap.Fix(h, 0)
		} else {
			heap.Pop(h)
		}
	}
	return nil
}

// rowHeap is a heap of sources by their heads.
type rowHeap struct {
	items   []rowSource
	reverse bool
}

func (h *rowHeap) Len() int { return len(h.items) }
func (h *rowHeap) Less(i, j int) bool {
	a, _, _ := h.items[i].head()
	b, _, _ := h.items[j].head()
	c := compareRows(a, b)
	if h.reverse {
		return c > 0
	}
	return c < 0
}
func (h *rowHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *rowHeap) Push(x any)    { h.items = append(h.items, x.(rowSource)) }
func (h *rowHeap) Pop() any {
	n := len(h.items)
	it := h.items[n-1]
	h.items = h.items[:n-1]
	return it
}

// tombstones returns the tombstones of the table in the view of the
// snapshot.
func (sn *Snapshot) tombstones(table uint64) (*tombSet, error) {
	var out []Tombstone
	span := keyspace.ColumnarTombstoneGroupSpan(table)
	err := sn.kv.Scan(span.Start, span.End, func(key, value []byte) error {
		t, err := DecodeTombstone(key, value)
		if err != nil {
			return diskerr.Corrupted(err)
		}
		out = append(out, t)
		return nil
	})
	return newTombSet(out), err
}

// partsOfDays returns the parts of the table in the days from lo up to hi in
// the view of the snapshot.
func (sn *Snapshot) partsOfDays(table uint64, lo, hi int32) ([]PartInfo, error) {
	var out []PartInfo
	err := sn.kv.Scan(keyspace.ColumnarPartDaySpan(table, lo).Start, keyspace.ColumnarPartDaySpan(table, hi).End, func(key, value []byte) error {
		p, err := DecodePart(key, value)
		if err != nil {
			return diskerr.Corrupted(err)
		}
		out = append(out, p)
		return nil
	})
	return out, err
}

// parts returns the parts of the table in the view of the snapshot.
func (sn *Snapshot) parts(table uint64) ([]PartInfo, error) {
	var out []PartInfo
	span := keyspace.ColumnarPartGroupSpan(table)
	err := sn.kv.Scan(span.Start, span.End, func(key, value []byte) error {
		p, err := DecodePart(key, value)
		if err != nil {
			return diskerr.Corrupted(err)
		}
		out = append(out, p)
		return nil
	})
	return out, err
}

// Tables returns the IDs of the tables that have a part or a row of a
// MemPart in the snapshot, in increasing order.
func (sn *Snapshot) Tables() ([]uint64, error) {
	seen := map[uint64]bool{}
	err := sn.kv.Scan(keys.ColumnarPart.Tag(), keys.ColumnarPart.End(), func(key, _ []byte) error {
		id, _, err := keyspace.DecodeColumnarPartPrefix(key)
		if err != nil {
			return diskerr.Corrupted(err)
		}
		seen[id] = true
		return nil
	})
	if err != nil {
		return nil, err
	}
	for k, mv := range sn.v.mem {
		for i := range mv.part.rows {
			if sn.v.visible(k, &mv.part.rows[i], sn.lsn) {
				seen[k.table] = true
				break
			}
		}
	}
	out := make([]uint64, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	slices.Sort(out)
	return out, nil
}

// Partition is the rows of one table in one UTC day.
type Partition struct {
	Day int32
	// MaxTime is the highest time index value of the rows.
	MaxTime int64
	// Rows is the number of the rows, with the rows of the parts that a
	// deletion removed and a rewrite did not drop yet.
	Rows uint64
}

// Partitions returns the days of the table that have rows in the snapshot,
// in increasing order of their days.
func (sn *Snapshot) Partitions(table uint64) ([]Partition, error) {
	parts, err := sn.parts(table)
	if err != nil {
		return nil, err
	}
	listed := map[fileHash]bool{}
	by := map[int32]*Partition{}
	at := func(d int32) *Partition {
		p, ok := by[d]
		if !ok {
			p = &Partition{Day: d, MaxTime: math.MinInt64}
			by[d] = p
		}
		return p
	}
	for _, p := range parts {
		listed[p.Hash] = true
		x := at(p.Day)
		x.MaxTime = max(x.MaxTime, p.TimeMax)
		x.Rows += p.Rows
	}
	for k, mv := range sn.v.mem {
		if k.table != table || (mv.flushed && listed[mv.into]) {
			continue
		}
		for i := range mv.part.rows {
			if r := &mv.part.rows[i]; sn.v.visible(k, r, sn.lsn) {
				x := at(k.day)
				x.MaxTime = max(x.MaxTime, r.Time)
				x.Rows++
			}
		}
	}
	out := make([]Partition, 0, len(by))
	for _, p := range by {
		out = append(out, *p)
	}
	slices.SortFunc(out, func(a, b Partition) int { return cmp.Compare(a.Day, b.Day) })
	return out, nil
}

// LSN returns the LSN of the state that the snapshot reads.
func (sn *Snapshot) LSN() uint64 { return sn.lsn }

// DayOf returns the UTC day of the time index value micros.
func DayOf(micros int64) int32 { return logentry.PartitionDayOf(micros) }
