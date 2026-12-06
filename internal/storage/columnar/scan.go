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
	lo, hi := o.timeRange()
	if lo > hi {
		return nil
	}
	tombs, err := sn.tombstones(table)
	if err != nil {
		return err
	}
	parts, err := sn.parts(table)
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
		if k.table != table || (mv.flushed && listed[mv.into]) {
			continue
		}
		for i := range mv.part.rows {
			r := &mv.part.rows[i]
			if r.Time < lo || r.Time > hi || (o.HasTenant && r.Tenant != o.Tenant) || !sn.v.visible(k, r, sn.lsn) {
				continue
			}
			mem[k.day] = append(mem[k.day], *r)
		}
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
	want := wantColumns(o.Columns)
	for _, d := range order {
		if err := sn.scanDay(d, days[d], mem[d], tombs, &o, want, fn); err != nil {
			return err
		}
	}
	return nil
}

// wantColumns returns the set of the columns ids, or nil for each column.
func wantColumns(ids []uint32) map[uint32]bool {
	if ids == nil {
		return nil
	}
	out := make(map[uint32]bool, len(ids))
	for _, id := range ids {
		out[id] = true
	}
	return out
}

// scanDay merges the rows of the parts of one day and of its MemPart rows,
// in the order of a part, or in the reverse order.
func (sn *Snapshot) scanDay(day int32, parts []PartInfo, mem []Row, tombs *tombSet, o *ScanOptions, want map[uint32]bool, fn func(Row) error) error {
	var srcs []rowSource
	defer func() {
		for _, s := range srcs {
			s.close()
		}
	}()
	for i := range parts {
		srcs = append(srcs, &partSource{sn: sn, p: parts[i], o: o, want: want})
	}
	if len(mem) > 0 {
		rows := sortedRows(mem)
		if o.Reverse {
			slices.Reverse(rows)
		}
		for i := range rows {
			rows[i].Value = project(rows[i].Value, want)
		}
		srcs = append(srcs, &sliceSource{rows: rows})
	}
	lo, hi := o.timeRange()
	keep := func(r *Row) bool {
		if r.Time < lo || r.Time > hi || (o.HasTenant && r.Tenant != o.Tenant) {
			return false
		}
		return !tombs.deletes(day, r)
	}
	return mergeRows(srcs, o.Reverse, keep, fn)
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

// rowSource gives rows in an order, one at a time.
type rowSource interface {
	// next returns the next row, or false at the end.
	next() (Row, bool, error)
	close()
}

// sliceSource gives the rows of a slice.
type sliceSource struct{ rows []Row }

func (s *sliceSource) next() (Row, bool, error) {
	if len(s.rows) == 0 {
		return Row{}, false, nil
	}
	r := s.rows[0]
	s.rows = s.rows[1:]
	return r, true, nil
}

func (s *sliceSource) close() {}

// partSource gives the rows of a part, row group by row group, and skips
// the row groups that the options rule out.
type partSource struct {
	sn   *Snapshot
	p    PartInfo
	o    *ScanOptions
	want map[uint32]bool
	f    vfs.File
	m    *partMeta
	// at is the next row group, and rows the rows of the row group that it
	// read, in the order of the scan.
	at   int
	rows []Row
	done bool
}

func (s *partSource) next() (Row, bool, error) {
	for len(s.rows) == 0 {
		if s.done {
			return Row{}, false, nil
		}
		if err := s.fill(); err != nil {
			return Row{}, false, err
		}
	}
	r := s.rows[0]
	s.rows = s.rows[1:]
	return r, true, nil
}

// fill reads the next row group that the options do not rule out.
func (s *partSource) fill() error {
	st := s.sn.s
	if s.f == nil {
		f, err := st.openFile(&s.p)
		if err != nil {
			return err
		}
		s.f = f
		if s.m, err = st.metaOf(&s.p, f); err != nil {
			return err
		}
		if s.m.h.table != s.p.Table || s.m.h.day != s.p.Day || s.m.h.hasTenant != s.p.HasTenant {
			return st.corrupted(&s.p, fmt.Errorf("the header names another table or day than the key of the part"))
		}
	}
	for s.at < len(s.m.rgs) {
		i := s.at
		if s.o.Reverse {
			i = len(s.m.rgs) - 1 - s.at
		}
		s.at++
		g := &s.m.rgs[i]
		if !s.groupMayMatch(g) {
			continue
		}
		want := func(j int) bool { return s.want == nil || s.want[s.m.h.cols[j].ID] }
		d, err := decodeRowGroup(s.m.h, g, want, func(ref chunkRef) ([]byte, error) {
			return st.readChunk(&s.p, s.f, ref)
		})
		if err != nil {
			return st.corrupted(&s.p, err)
		}
		s.rows = rowsOf(s.m.h, d, want)
		if s.o.Reverse {
			slices.Reverse(s.rows)
		}
		return nil
	}
	s.done = true
	return nil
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

// mergeRows calls fn with the rows of srcs that keep accepts, in the order
// of a part, or in the reverse order. Each source gives its rows in that
// order.
func mergeRows(srcs []rowSource, reverse bool, keep func(*Row) bool, fn func(Row) error) error {
	h := &rowHeap{reverse: reverse}
	for _, s := range srcs {
		r, ok, err := s.next()
		if err != nil {
			return err
		}
		if ok {
			h.items = append(h.items, heapItem{r: r, src: s})
		}
	}
	heap.Init(h)
	for h.Len() > 0 {
		top := &h.items[0]
		r := top.r
		next, ok, err := top.src.next()
		if err != nil {
			return err
		}
		if ok {
			top.r = next
			heap.Fix(h, 0)
		} else {
			heap.Pop(h)
		}
		if keep(&r) {
			if err := fn(r); err != nil {
				return err
			}
		}
	}
	return nil
}

// rowHeap is a heap of the next rows of sources.
type rowHeap struct {
	items   []heapItem
	reverse bool
}

type heapItem struct {
	r   Row
	src rowSource
}

func (h *rowHeap) Len() int { return len(h.items) }
func (h *rowHeap) Less(i, j int) bool {
	c := compareRows(&h.items[i].r, &h.items[j].r)
	if h.reverse {
		return c > 0
	}
	return c < 0
}
func (h *rowHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *rowHeap) Push(x any)    { h.items = append(h.items, x.(heapItem)) }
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
