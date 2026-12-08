package columnar

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Append is a checked append of rows: a ColumnarAppend whose rows have
// their canonical values, their tenant IDs, their times, and their
// sequence numbers.
type Append struct {
	Key       dayKey
	HasTenant bool
	TimeIndex uint32
	Cols      []Column
	Rows      []Row
}

// CheckAppend checks the rows of a, the mutation i of n, and returns the
// append with the canonical value of each row, as CanonicalRow gives it. A
// row has at most RowValueMax bytes.
func CheckAppend(i, n int, a logentry.ColumnarAppend) (*Append, error) {
	if err := logentry.CheckColumnarAppend(i, n, a); err != nil {
		return nil, err
	}
	out := &Append{Key: dayKey{a.TableID, a.PartitionDay}, HasTenant: a.HasTenant, TimeIndex: a.TimeIndexColumnID}
	out.Cols = make([]Column, len(a.Columns))
	for j, c := range a.Columns {
		out.Cols[j] = Column{ID: c.ColumnID, Kind: c.Kind, Scale: c.Scale, Indexed: c.Indexed}
	}
	nullable := func(j int) bool { return a.Columns[j].Nullable }
	out.Rows = make([]Row, len(a.Rows))
	for j, v := range a.Rows {
		if len(v) > RowValueMax {
			return nil, fmt.Errorf("mutation %d of %d appends a row of %d bytes to the table %d, more than the %d bytes of a row", i, n, len(v), a.TableID, RowValueMax)
		}
		canon, err := CanonicalRow(out.Cols, nullable, a.TimeIndexColumnID, a.Timestamps[j], v)
		if err != nil {
			return nil, fmt.Errorf("mutation %d of %d appends row %d to the table %d: %w", i, n, j, a.TableID, err)
		}
		out.Rows[j] = Row{Tenant: a.Tenant, Time: a.Timestamps[j], Seq: a.FirstSeq + uint64(j), Value: canon}
	}
	return out, nil
}

// CheckAlter checks a, the mutation i of n: the rules of
// logentry.CheckColumnarAlterTable, and the value of the rows from before
// each column, which is the canonical payload of a value of the kind of the
// column, of at most RowValueMax bytes.
func CheckAlter(i, n int, a logentry.ColumnarAlterTable) error {
	if err := logentry.CheckColumnarAlterTable(i, n, a); err != nil {
		return err
	}
	for _, c := range a.Columns {
		if !c.HasOriginDefault {
			continue
		}
		if len(c.OriginDefault) > RowValueMax {
			return fmt.Errorf("mutation %d of %d gives the column %d of the Append-Only table %d a value of %d bytes in the rows from before it, more than the %d bytes of a row", i, n, c.ColumnID, a.TableID, len(c.OriginDefault), RowValueMax)
		}
		if err := checkPayload(c.Kind, c.OriginDefault); err != nil {
			return fmt.Errorf("mutation %d of %d gives the column %d of the Append-Only table %d a value in the rows from before it: %w", i, n, c.ColumnID, a.TableID, err)
		}
	}
	return nil
}

// CheckAppends reports why the appends apps of one entry cannot go into the
// MemParts of s: an append of a table with another tenant column, another
// column of TIME INDEX, or a column of another kind than the MemPart of its
// day or an append before it. Only the owner calls it.
func (s *Store) CheckAppends(apps []*Append) error {
	seen := maps.Clone(s.head.mem)
	if seen == nil {
		seen = map[dayKey]*memPart{}
	}
	for _, a := range apps {
		m, ok := seen[a.Key]
		if !ok {
			seen[a.Key] = &memPart{hasTenant: a.HasTenant, timeIndex: a.TimeIndex, cols: a.Cols}
			continue
		}
		if m.hasTenant != a.HasTenant || m.timeIndex != a.TimeIndex {
			return fmt.Errorf("an append to the table %d has another tenant column or TIME INDEX than the rows of the table before it", a.Key.table)
		}
		cols, ok := mergeColumns(m.cols, a.Cols)
		if !ok {
			return fmt.Errorf("an append to the table %d has a column of another type than the rows of the table before it", a.Key.table)
		}
		seen[a.Key] = &memPart{hasTenant: m.hasTenant, timeIndex: m.timeIndex, cols: cols}
	}
	return nil
}

// Txn is the change of the Columnar Store by one entry, or by a checkpoint.
// The owner applies the Columnar mutations of the entry to it in their
// order, calls Finish, adds the writes of Write to the batch of the entry,
// publishes the version before the write of the batch, writes it, and
// publishes the version after it. A Txn in replay changes only the
// MemParts: the KV Store already holds the entry.
type Txn struct {
	s      *Store
	lsn    uint64
	at     time.Time
	replay bool
	// pre holds the MemParts that a deletion or a flush of the Txn changed,
	// as the version before the write holds them: with the rows that the
	// deletion removes, which the marks hide from the snapshots at lsn.
	pre   map[dayKey]*memPart
	marks []mark
	// alters holds the changes of the columns of the Txn of each MemPart of
	// pre, which the version before the write applies to its rows for the
	// snapshots at the LSN of the Txn.
	alters map[dayKey][]memAlter
	// writes are the writes of the keys of the KV Store, in their order.
	writes []kvWrite
	// added are the parts of the flush, dropped the parts that the entry
	// removed, and flushed the part of each MemPart of the flush.
	added, dropped []PartInfo
	flushed        map[dayKey]fileHash
	memDelta       int64
	expired        int
	changed        bool
	partsChanged   bool
}

// kvWrite is a write of a key of the KV Store: a delete when value is nil.
type kvWrite struct {
	key, value []byte
}

// Begin starts the change by the entry at lsn with the leader time at, or
// by a checkpoint at the LSN lsn of the last entry. With replay, the Txn
// changes only the MemParts.
func (s *Store) Begin(lsn uint64, at time.Time, replay bool) *Txn {
	return &Txn{s: s, lsn: lsn, at: at, replay: replay, pre: map[dayKey]*memPart{}, alters: map[dayKey][]memAlter{}, flushed: map[dayKey]fileHash{}}
}

// keepPre keeps the MemPart k of head as the version before the write holds
// it, before the Txn changes it.
func (t *Txn) keepPre(k dayKey) {
	if _, ok := t.pre[k]; ok {
		return
	}
	if m, ok := t.s.head.mem[k]; ok {
		t.pre[k] = m.clone()
	}
}

// Append adds the rows of a, which CheckAppend and CheckAppends checked, to
// the MemPart of its day.
func (t *Txn) Append(a *Append) {
	h := &t.s.head
	m, ok := h.mem[a.Key]
	if !ok {
		m = &memPart{hasTenant: a.HasTenant, timeIndex: a.TimeIndex, cols: a.Cols}
		h.mem[a.Key] = m
	} else {
		m.cols, _ = mergeColumns(m.cols, a.Cols)
	}
	p := t.pre[a.Key]
	if p != nil {
		p.cols = m.cols
	}
	for _, r := range a.Rows {
		r.LSN = t.lsn
		m.rows = append(m.rows, r)
		m.bytes += r.size()
		h.memBytes += r.size()
		h.memRows++
		t.memDelta += r.size()
		if p != nil {
			p.rows = append(p.rows, r)
		}
	}
	t.changed = true
}

// Delete applies d: the rows of the table, or of one tenant of it, from the
// entries before the Txn leave the snapshots at its LSN and after it. A
// part that holds only such rows leaves at once. A part that also holds
// other rows keeps them: the Txn writes a tombstone of the tenant, which
// hides the rows until a rewrite of the part drops them. A deletion of the
// whole table also deletes the layout of the table: no part is left that
// lacks a column, and the appends after it carry the columns of the table.
// A snapshot before the deletion still reads the layout in its view of the
// KV Store, as it reads the parts.
func (t *Txn) Delete(d logentry.ColumnarDelete) {
	m := mark{lsn: t.lsn, table: d.TableID, kind: markTable}
	if d.HasTenant {
		m.kind, m.tenant = markTenant, d.Tenant
	}
	t.dropMem(m)
	if t.replay {
		return
	}
	h := &t.s.head
	for _, k := range t.s.daysOf(d.TableID) {
		kept := h.parts[k][:0:0]
		for _, p := range h.parts[k] {
			if !d.HasTenant || p.singleTenant(d.Tenant) {
				if d.HasTenant {
					testport.Scene(scenePurgeSingleTenantPart)
				}
				t.drop(p)
				continue
			}
			kept = append(kept, p)
		}
		t.setParts(k, kept)
	}
	if !d.HasTenant {
		for _, tb := range h.tombs[d.TableID] {
			t.deleteTomb(tb)
		}
		delete(h.tombs, d.TableID)
		if _, ok := h.layouts[d.TableID]; ok {
			t.writes = append(t.writes, kvWrite{key: keyspace.ColumnarTableKey(d.TableID)})
			delete(h.layouts, d.TableID)
		}
		return
	}
	need := false
	for _, k := range t.s.daysOf(d.TableID) {
		for _, p := range h.parts[k] {
			need = need || p.mayHold(d.Tenant, t.lsn)
		}
	}
	if need {
		tb := Tombstone{Table: d.TableID, HasTenant: true, Tenant: d.Tenant, LSN: t.lsn, At: t.at.UTC()}
		key, value := t.tombKV(tb)
		t.writes = append(t.writes, kvWrite{key: key, value: value})
		h.tombs[d.TableID] = append(h.tombs[d.TableID], tb)
		t.partsChanged = true
	}
	t.gcTombs(d.TableID)
}

// Expire applies x: the rows of each day of x up to its highest time index
// value, from the entries before the Txn, leave the snapshots at its LSN and
// after it. A part whose rows are all such rows leaves at once. A part that
// also holds a later row keeps it: the Txn writes a tombstone of the
// expiry, which hides the other rows until a rewrite of the part drops
// them.
func (t *Txn) Expire(x logentry.ExpireColumnarParts) {
	for _, p := range x.Partitions {
		t.dropMem(mark{lsn: t.lsn, kind: markExpire, table: x.TableID, day: p.PartitionDay, maxTime: p.MaxTimestamp})
	}
	if t.replay {
		return
	}
	h := &t.s.head
	tb := Tombstone{Table: x.TableID, LSN: t.lsn, At: t.at.UTC()}
	for _, xp := range x.Partitions {
		k := dayKey{x.TableID, xp.PartitionDay}
		kept := h.parts[k][:0:0]
		held := false
		for _, p := range h.parts[k] {
			if p.TimeMax <= xp.MaxTimestamp {
				t.drop(p)
				t.expired++
				continue
			}
			kept = append(kept, p)
			held = held || p.TimeMin <= xp.MaxTimestamp
		}
		t.setParts(k, kept)
		if held {
			tb.Days = append(tb.Days, ExpiredDay{Day: xp.PartitionDay, MaxTime: xp.MaxTimestamp})
		}
	}
	if len(tb.Days) > 0 {
		t.addTableTomb(tb)
	}
	t.gcTombs(x.TableID)
}

// addTableTomb adds tb, a tombstone with no tenant at the LSN of the Txn, to
// head, and writes it. An earlier expiry or drop of columns of the table in
// the same entry has the key of the same table, no tenant, and LSN: the
// tombstone takes the days and the columns of both.
func (t *Txn) addTableTomb(tb Tombstone) {
	h := &t.s.head
	i := slices.IndexFunc(h.tombs[tb.Table], func(o Tombstone) bool { return !o.HasTenant && o.LSN == t.lsn })
	if i >= 0 {
		o := h.tombs[tb.Table][i]
		tb.Days = mergeDays(o.Days, tb.Days)
		tb.Columns = slices.Compact(slices.Sorted(slices.Values(slices.Concat(o.Columns, tb.Columns))))
		h.tombs[tb.Table][i] = tb
	} else {
		h.tombs[tb.Table] = append(h.tombs[tb.Table], tb)
	}
	key, value := t.tombKV(tb)
	t.writes = append(t.writes, kvWrite{key: key, value: value})
	t.partsChanged = true
}

// Alter applies a, a change of the columns of a table, which
// logentry.CheckColumnarAlterTable accepted. The snapshots at the LSN of the
// Txn and after it read the rows of the table with the columns of a. The
// rows of the MemParts of the table lose the values of the dropped columns,
// take the value of the rows from before each column that they lack, and
// the MemParts take the columns of a, with their indexes. The Txn writes the
// layout of a, and, when a part of the table can hold a dropped column, a
// tombstone of the dropped columns, which hides their values until a
// rewrite of each such part drops them.
func (t *Txn) Alter(a logentry.ColumnarAlterTable) {
	h := &t.s.head
	l := layoutOf(a)
	gone := map[uint32]bool{}
	for _, id := range a.DroppedColumnIDs {
		gone[id] = true
	}
	for _, k := range slices.SortedFunc(maps.Keys(h.mem), dayKey.compare) {
		if k.table != a.TableID {
			continue
		}
		mp := h.mem[k]
		t.keepPre(k)
		var adds []field
		for _, c := range l.cols {
			if _, found := columnIndex(mp.cols, c.ID); c.hasOrigin && !found {
				adds = append(adds, field{column: c.ID, payload: c.origin})
			}
		}
		t.alters[k] = append(t.alters[k], memAlter{lsn: t.lsn, gone: gone, adds: adds})
		c := *mp
		c.cols = l.columns()
		c.rows = make([]Row, len(mp.rows))
		c.bytes = 0
		for i, r := range mp.rows {
			r.Value = alterValue(r.Value, gone, adds)
			c.rows[i] = r
			c.bytes += r.size()
		}
		h.memBytes += c.bytes - mp.bytes
		t.memDelta += c.bytes - mp.bytes
		h.mem[k] = &c
	}
	t.changed = true
	if t.replay {
		return
	}
	h.layouts[a.TableID] = l
	t.writes = append(t.writes, kvWrite{key: keyspace.ColumnarTableKey(a.TableID), value: l.encode()})
	if len(a.DroppedColumnIDs) > 0 && len(t.s.daysOf(a.TableID)) > 0 {
		t.addTableTomb(Tombstone{Table: a.TableID, LSN: t.lsn, At: t.at.UTC(), Columns: slices.Clone(a.DroppedColumnIDs)})
	}
}

// alterValue returns the canonical value v of a row without the fields of
// the columns of gone, and with the fields adds, which v does not have, in
// increasing order of their columns.
func alterValue(v []byte, gone map[uint32]bool, adds []field) []byte {
	out := make([]byte, 0, len(v))
	j := 0
	for rest := v; len(rest) > 0; {
		f, next, _, err := nextField(rest)
		if err != nil {
			panic(fmt.Sprintf("columnar: a checked row has a field that is not valid: %v", err))
		}
		rest = next
		for j < len(adds) && adds[j].column < f.column {
			out = appendField(out, adds[j].column, adds[j].payload)
			j++
		}
		if !gone[f.column] {
			out = appendField(out, f.column, f.payload)
		}
	}
	for ; j < len(adds); j++ {
		out = appendField(out, adds[j].column, adds[j].payload)
	}
	return out
}

// mergeDays returns the days of a and b, each sorted by its days, in one
// list sorted by its days. A day of both keeps the later highest time index
// value, so the expiry deletes the rows that either deletes.
func mergeDays(a, b []ExpiredDay) []ExpiredDay {
	out := slices.Concat(a, b)
	slices.SortStableFunc(out, func(x, y ExpiredDay) int { return cmp.Compare(x.Day, y.Day) })
	merged := out[:0]
	for _, d := range out {
		if n := len(merged); n > 0 && merged[n-1].Day == d.Day {
			merged[n-1].MaxTime = max(merged[n-1].MaxTime, d.MaxTime)
			continue
		}
		merged = append(merged, d)
	}
	return merged
}

// dropMem drops the rows of the MemParts that m deletes from head, and keeps
// m for the version before the write.
func (t *Txn) dropMem(m mark) {
	h := &t.s.head
	t.marks = append(t.marks, m)
	t.changed = true
	for _, k := range slices.SortedFunc(maps.Keys(h.mem), dayKey.compare) {
		mp := h.mem[k]
		if k.table != m.table || (m.kind == markExpire && k.day != m.day) {
			continue
		}
		t.keepPre(k)
		var kept []Row
		var bytes int64
		for i := range mp.rows {
			if r := &mp.rows[i]; !m.deletes(k, r) {
				kept = append(kept, *r)
				bytes += r.size()
			}
		}
		h.memBytes += bytes - mp.bytes
		h.memRows += len(kept) - len(mp.rows)
		t.memDelta += bytes - mp.bytes
		if len(kept) == 0 {
			delete(h.mem, k)
			continue
		}
		c := *mp
		c.rows, c.bytes = kept, bytes
		h.mem[k] = &c
	}
}

// daysOf returns the days of the parts of the table in head, in order.
func (s *Store) daysOf(table uint64) []dayKey {
	var out []dayKey
	for _, k := range slices.SortedFunc(maps.Keys(s.head.parts), dayKey.compare) {
		if k.table == table {
			out = append(out, k)
		}
	}
	return out
}

// setParts sets the parts of the day k of head.
func (t *Txn) setParts(k dayKey, parts []PartInfo) {
	if len(parts) == 0 {
		delete(t.s.head.parts, k)
		return
	}
	t.s.head.parts[k] = parts
}

// drop removes the part p: the Txn deletes its key, and the file leaves the
// disk when it can.
func (t *Txn) drop(p PartInfo) {
	t.writes = append(t.writes, kvWrite{key: p.Key()})
	t.dropped = append(t.dropped, p)
	t.changed, t.partsChanged = true, true
}

// deleteTomb deletes the key of tb.
func (t *Txn) deleteTomb(tb Tombstone) {
	key, _ := t.tombKV(tb)
	t.writes = append(t.writes, kvWrite{key: key})
	t.changed, t.partsChanged = true, true
}

// tombKV returns the key and the value of tb.
func (t *Txn) tombKV(tb Tombstone) ([]byte, []byte) {
	key, err := tb.key()
	if err != nil {
		panic(fmt.Sprintf("columnar: the key of a tombstone of a checked deletion: %v", err))
	}
	return key, tb.value()
}

// gcTombs deletes each tombstone of the table that no part of head can
// still hold rows of.
func (t *Txn) gcTombs(table uint64) {
	h := &t.s.head
	var kept []Tombstone
	for _, tb := range h.tombs[table] {
		if t.s.holdsTomb(tb) {
			kept = append(kept, tb)
			continue
		}
		t.deleteTomb(tb)
	}
	if len(kept) == 0 {
		delete(h.tombs, table)
		return
	}
	h.tombs[table] = kept
}

// holdsTomb reports whether a part of head can hold rows that tb deletes.
func (s *Store) holdsTomb(tb Tombstone) bool {
	for _, k := range s.daysOf(tb.Table) {
		for i := range s.head.parts[k] {
			if tb.heldBy(&s.head.parts[k][i]) {
				return true
			}
		}
	}
	return false
}

// Finish ends the mutations of the Txn. When force is true, or when the rows
// of the MemParts reach the bytes of a flush, it writes each MemPart into a
// part, in the order of the tables and the days, and empties the MemParts.
// The flush comes only at an entry that reaches the bytes, so it is a
// function of the entries, and a checkpoint flushes with force.
func (t *Txn) Finish(force bool) error {
	h := &t.s.head
	if h.memRows == 0 || (!force && h.memBytes < t.s.lim.flushBytes) {
		return nil
	}
	if t.replay {
		return diskerr.Corrupted(fmt.Errorf("the entry at LSN %d reaches the flush of the MemParts, and the durable state names no flush up to it", t.lsn))
	}
	for _, k := range slices.SortedFunc(maps.Keys(h.mem), dayKey.compare) {
		m := h.mem[k]
		w, err := t.s.newPartWriter(header{table: k.table, day: k.day, hasTenant: m.hasTenant, timeIndex: m.timeIndex, cols: m.cols}, stepFlush)
		if err != nil {
			return err
		}
		rows := sortedRows(m.rows)
		if defectOn(defectFlushDropsARow) && len(rows) > 1 {
			rows = rows[:len(rows)-1]
		}
		for _, r := range rows {
			if err := w.add(r); err != nil {
				w.abort()
				return err
			}
		}
		p, err := w.finish(false)
		if err != nil {
			return err
		}
		p.Horizon, p.Level = t.lsn, 0
		t.keepPre(k)
		t.flushed[k] = p.Hash
		t.added = append(t.added, p)
		t.writes = append(t.writes, kvWrite{key: p.Key(), value: p.encodeValue()})
		h.parts[k] = insertPart(h.parts[k], p)
		t.s.stepBytes[stepFlush].Add(uint64(p.Size))
	}
	t.memDelta -= h.memBytes
	h.mem, h.memBytes, h.memRows = map[dayKey]*memPart{}, 0, 0
	t.changed, t.partsChanged = true, true
	if !force {
		testport.Scene(sceneMemPartFlushed)
	}
	return nil
}

// Changed reports whether the Txn changed the Columnar Store, so that the
// owner publishes its versions.
func (t *Txn) Changed() bool { return t.changed }

// Empty reports whether the MemParts hold no row after the Txn.
func (t *Txn) Empty() bool { return t.s.head.memRows == 0 }

// Write adds the writes of the keys of the Txn to b.
func (t *Txn) Write(b KVWriter) {
	for _, w := range t.writes {
		if w.value == nil {
			b.Delete(w.key)
		} else {
			b.Set(w.key, w.value)
		}
	}
}

// PublishBefore publishes the version before the write of the batch of the
// Txn: the MemParts with the new rows, the rows that the deletions remove,
// the marks that hide those rows from the snapshots at the LSN of the Txn,
// the rows before a change of the columns, with the change that the
// snapshots at the LSN of the Txn apply to them, and the part of each
// MemPart of a flush. The owner holds the lock that
// orders the publications and the views of the KV Store.
func (t *Txn) PublishBefore() {
	mem := t.s.headMem()
	for _, k := range slices.SortedFunc(maps.Keys(t.pre), dayKey.compare) {
		mem[k] = memView{part: t.pre[k].clone(), alters: t.alters[k]}
	}
	for _, k := range slices.SortedFunc(maps.Keys(t.flushed), dayKey.compare) {
		v := mem[k]
		v.flushed, v.into = true, t.flushed[k]
		mem[k] = v
	}
	s := t.s
	s.mu.Lock()
	defer s.mu.Unlock()
	s.publishLocked(mem, t.marks)
	for _, p := range t.added {
		s.live[p.Name()] = true
	}
}

// PublishAfter publishes the version after the write of the batch of the
// Txn, which the KV Store numbers batch: the MemParts of head, without the
// rows that the deletions removed. The dropped parts leave the disk when
// the durable state of the KV Store holds the batch and no snapshot of an
// earlier version is open.
func (t *Txn) PublishAfter(batch uint64) {
	s := t.s
	mem := s.headMem()
	s.mu.Lock()
	v := s.publishLocked(mem, nil)
	for _, p := range t.dropped {
		delete(s.live, p.Name())
		s.addPendingLocked(p.Name(), v.id, batch)
	}
	unreserved := s.unreserveLocked(t.added)
	var err error
	if (len(t.dropped) > 0 || unreserved) && len(s.pending) > 0 {
		err = s.unlinkLocked()
	}
	s.mu.Unlock()
	if err != nil {
		s.report()
	}
	s.pool.add(t.memDelta)
	s.expired.Add(uint64(t.expired))
	if t.changed {
		s.refreshStats(t.partsChanged)
	}
}

// insertPart returns parts, in the order of the names, with p.
func insertPart(parts []PartInfo, p PartInfo) []PartInfo {
	i, _ := slices.BinarySearchFunc(parts, p.Name(), func(q PartInfo, name string) int { return strings.Compare(q.Name(), name) })
	return slices.Insert(parts, i, p)
}
