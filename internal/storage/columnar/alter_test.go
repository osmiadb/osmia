package columnar

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// alterOf returns the change of the columns of the table to the test
// columns without the columns drop, with the columns add after them, and
// with the indexes of indexed.
func alterOf(table uint64, drop []uint32, indexed map[uint32]bool, add ...logentry.ColumnarAlterColumn) logentry.ColumnarAlterTable {
	a := logentry.ColumnarAlterTable{TableID: table, DroppedColumnIDs: drop}
	for _, c := range testColumns {
		if slices.Contains(drop, c.ColumnID) {
			continue
		}
		a.Columns = append(a.Columns, logentry.ColumnarAlterColumn{ColumnID: c.ColumnID, Kind: c.Kind, Scale: c.Scale, Indexed: indexed[c.ColumnID]})
	}
	a.Columns = append(a.Columns, add...)
	return a
}

// int64Column returns the column id of the kind INT64, whose rows from
// before it hold v, or NULL when v is nil.
func int64Column(id uint32, v *int64) logentry.ColumnarAlterColumn {
	c := logentry.ColumnarAlterColumn{ColumnID: id, Kind: kindInt64}
	if v != nil {
		c.HasOriginDefault, c.OriginDefault = true, binary.AppendVarint(nil, *v)
	}
	return c
}

// withColumns returns a with the columns of the test table and the INT64
// column 8, and with the value v of the column 8 in each row, or NULL when v
// is nil.
func withColumns(a logentry.ColumnarAppend, v *int64) logentry.ColumnarAppend {
	a.Columns = append(slices.Clone(testColumns), logentry.ColumnarColumnSpec{ColumnID: 8, Kind: kindInt64, Nullable: true})
	for i := range a.Rows {
		if v != nil {
			a.Rows[i] = appendField(slices.Clone(a.Rows[i]), 8, binary.AppendVarint(nil, *v))
		}
	}
	return a
}

// column8 returns the value of the column 8 of each row: its INT64, or nil
// for NULL.
func column8(t *testing.T, rows []Row) []*int64 {
	t.Helper()
	var out []*int64
	for _, r := range rows {
		var v *int64
		for rest := r.Value; len(rest) > 0; {
			f, next, _, err := nextField(rest)
			if err != nil {
				t.Fatal(err)
			}
			if f.column == 8 {
				n, _ := binary.Varint(f.payload)
				v = &n
			}
			rest = next
		}
		out = append(out, v)
	}
	return out
}

// format8 returns the values of column8 as text.
func format8(vs []*int64) string {
	var parts []string
	for _, v := range vs {
		if v == nil {
			parts = append(parts, "NULL")
		} else {
			parts = append(parts, strconv.FormatInt(*v, 10))
		}
	}
	return strings.Join(parts, " ")
}

// metaOfPart returns the metadata of the live part p.
func (e *env) metaOfPart(p PartInfo) *partMeta {
	e.t.Helper()
	f, err := e.s.openFile(&p)
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	m, err := readMeta(f, p.Size)
	if err != nil {
		e.t.Fatal(err)
	}
	return m
}

// livePartsOf returns the parts of the table in head.
func (e *env) livePartsOf(table uint64) []PartInfo {
	var out []PartInfo
	for _, k := range e.s.daysOf(table) {
		out = append(out, e.s.head.parts[k]...)
	}
	return out
}

// A row from before ADD COLUMN holds the value of the rows from before the
// column, in a MemPart and in a part written before the column, and a NULL
// that an append writes after it stays NULL. A merge writes the value into
// its part, which then holds the column. A snapshot before the column reads
// the rows without it.
func TestARowFromBeforeAColumnHoldsItsValueAndANullStaysNull(t *testing.T) {
	e := newSmallEnv(t)
	defer func() { e.close() }()
	five, seven := int64(5), int64(7)
	e.mustApply(appendOf(1, "a", 1, testRow{time: micros(20000, 1), n: 1}, testRow{time: micros(20000, 2), n: 2}))
	e.checkpoint()
	e.mustApply(appendOf(1, "a", 3, testRow{time: micros(20000, 3), n: 3}))
	before := e.snapshot()
	defer before.Close()
	e.mustApply(alterOf(1, nil, map[uint32]bool{6: true}, int64Column(8, &five)))
	e.mustApply(withColumns(appendOf(1, "a", 4, testRow{time: micros(20000, 4), n: 4}), nil), withColumns(appendOf(1, "b", 1, testRow{time: micros(20000, 5)}), &seven))
	want := "5 5 5 NULL 7"
	check := func(what string) {
		t.Helper()
		sn := e.snapshot()
		defer sn.Close()
		if got := format8(column8(t, scanAll(t, sn, 1, ScanOptions{}))); got != want {
			t.Errorf("%s, the column 8 of the rows is %s, want %s", what, got, want)
		}
		if got := format8(column8(t, scanAll(t, before, 1, ScanOptions{}))); got != "NULL NULL NULL" {
			t.Errorf("%s, a snapshot before the column reads the column 8 as %s, want no value", what, got)
		}
	}
	check("in a part and a MemPart")
	e.checkpoint()
	check("after a flush")
	if n := e.steps(); n == 0 {
		t.Fatalf("no merge ran")
	}
	check("after a merge")
	parts := e.livePartsOf(1)
	if len(parts) != 1 {
		t.Fatalf("the table has %d parts after the merge, want 1", len(parts))
	}
	m := e.metaOfPart(parts[0])
	j, ok := columnIndex(m.h.cols, 8)
	if !ok {
		t.Fatalf("the merged part has the columns %v, without the column 8", m.h.cols)
	}
	nonNull := 0
	for _, g := range m.rgs {
		nonNull += g.cols[j].nonNull
	}
	if nonNull != 4 {
		t.Errorf("the merged part holds %d values of the column 8, want the 3 values of the rows from before it and 7", nonNull)
	}
	e.reopenSmall()
	check("after a restart")
}

// DROP COLUMN hides the values of the column from the snapshots after it at
// once, in the MemParts and in the parts, and writes a tombstone that the
// metrics of the deleted data count. The rewrites drop the values from the
// parts, and the tombstone leaves with the last of them, also after a
// restart before the rewrites. A snapshot before the drop reads the values
// all along.
func TestADropOfAColumnHidesItAtOnceAndTheRewritesEraseIt(t *testing.T) {
	e := newSmallEnv(t)
	defer func() { e.close() }()
	e.s.lim.mergeParts = 100
	for i := range 3 {
		e.mustApply(appendOf(1, "a", uint64(i)*2+1, testRow{time: micros(20000+int32(i), 1), n: 1, s: "dropped"}, testRow{time: micros(20000+int32(i), 2), n: 2, s: "dropped"}))
		e.checkpoint()
	}
	e.mustApply(appendOf(1, "a", 7, testRow{time: micros(20000, 3), n: 3, s: "dropped"}))
	before := e.snapshot()
	defer before.Close()
	e.mustApply(alterOf(1, []uint32{3}, map[uint32]bool{6: true}))
	holds := func(sn *Snapshot) int {
		n := 0
		for _, r := range scanAll(t, sn, 1, ScanOptions{}) {
			if bytes.Contains(r.Value, []byte("dropped")) {
				n++
			}
		}
		return n
	}
	sn := e.snapshot()
	if n := holds(sn); n != 0 {
		t.Errorf("a snapshot after the drop reads the column in %d rows", n)
	}
	sn.Close()
	if n := holds(before); n != 7 {
		t.Errorf("a snapshot before the drop reads the column in %d rows, want 7", n)
	}
	st := e.s.Stats()
	if st.DeletedDataParts != 3 || !st.DeletedDataOldest.Equal(e.at) {
		t.Errorf("the metrics show %d parts of deleted data from %v, want 3 from %v", st.DeletedDataParts, st.DeletedDataOldest, e.at)
	}
	e.checkpoint()
	e.reopenSmall()
	if n := e.steps(); n != 3 {
		t.Errorf("%d steps ran, want a rewrite of each of the 3 parts from before the drop", n)
	}
	for _, p := range e.livePartsOf(1) {
		if _, ok := columnIndex(e.metaOfPart(p).h.cols, 3); ok {
			t.Errorf("the part %s holds the dropped column after the rewrites", p.Name())
		}
	}
	if st := e.s.Stats(); st.DeletedDataParts != 0 || len(e.s.head.tombs[1]) != 0 {
		t.Errorf("after the rewrites, the metrics show %d parts of deleted data, and the table has the tombstones %v", st.DeletedDataParts, e.s.head.tombs[1])
	}
	sn = e.snapshot()
	if n := holds(sn); n != 0 {
		t.Errorf("a snapshot after the rewrites reads the column in %d rows", n)
	}
	if got := len(scanAll(t, sn, 1, ScanOptions{})); got != 7 {
		t.Errorf("a snapshot after the rewrites reads %d rows, want 7", got)
	}
	sn.Close()
}

// DROP INDEX makes the later flushes and merges write no filter of the
// column: a part from before the drop keeps its filter until a merge
// replaces it.
func TestADropOfAnIndexStopsTheFiltersOfTheLaterFlushesAndMerges(t *testing.T) {
	e := newSmallEnv(t)
	defer func() { e.close() }()
	e.mustApply(appendOf(1, "a", 1, testRow{time: micros(20000, 1), uuidID: 1}))
	e.checkpoint()
	e.mustApply(appendOf(1, "a", 2, testRow{time: micros(20000, 2), uuidID: 2}))
	e.mustApply(alterOf(1, nil, nil))
	indexed := func(p PartInfo) bool {
		m := e.metaOfPart(p)
		j, _ := columnIndex(m.h.cols, 6)
		return m.h.cols[j].Indexed
	}
	e.checkpoint()
	n := 0
	for _, p := range e.livePartsOf(1) {
		if indexed(p) {
			n++
		}
	}
	if len(e.livePartsOf(1)) != 2 || n != 1 {
		t.Errorf("of the %d parts before and after the drop, %d have the index, want one of 2", len(e.livePartsOf(1)), n)
	}
	e.reopenSmall()
	e.steps()
	for _, p := range e.livePartsOf(1) {
		if indexed(p) {
			t.Errorf("the merged part %s keeps the filter of the dropped index", p.Name())
		}
	}
}

// The layout of a table stays across a restart whose durable state holds
// the change of the columns, and leaves with a deletion of the whole table,
// in the same batch. A snapshot before the deletion still reads it in its
// view, and gives the rows from before a column the value of the rows from
// before it.
func TestTheLayoutStaysAcrossARestartAndLeavesWithTheTable(t *testing.T) {
	e := newSmallEnv(t)
	defer func() { e.close() }()
	five := int64(5)
	e.mustApply(appendOf(2, "", 1, testRow{time: micros(20000, 1)}))
	e.checkpoint()
	e.mustApply(alterOf(2, nil, nil, int64Column(8, &five)))
	e.checkpoint()
	e.reopenSmall()
	key := keyspace.ColumnarTableKey(2)
	if _, ok := e.kv.m[string(key)]; !ok || e.s.head.layouts[2] == nil {
		t.Fatalf("after a restart, the table has no layout")
	}
	between := e.snapshot()
	defer between.Close()
	if got := format8(column8(t, scanAll(t, between, 2, ScanOptions{}))); got != "5" {
		t.Errorf("after a restart, the column 8 is %s, want 5", got)
	}
	e.mustApply(logentry.ColumnarDelete{TableID: 2})
	if _, ok := e.kv.m[string(key)]; ok || e.s.head.layouts[2] != nil {
		t.Errorf("the deletion of the table leaves its layout")
	}
	e.checkpoint()
	if got := format8(column8(t, scanAll(t, between, 2, ScanOptions{}))); got != "5" {
		t.Errorf("a snapshot before the deletion reads the column 8 as %s after the deletion, want 5", got)
	}
	between.Close()
	e.reopenSmall()
	if e.s.head.layouts[2] != nil {
		t.Errorf("a restart after the deletion brings the layout back")
	}
}

// The value of a layout and of a tombstone of a drop keep their fields
// through their encodings, and a value that is not in the encoding stops
// the open of the Store as corrupted data.
func TestTheLayoutAndTheTombstoneOfADropKeepTheirFields(t *testing.T) {
	five := int64(5)
	a := alterOf(4, []uint32{3}, map[uint32]bool{6: true}, int64Column(8, &five), int64Column(9, nil), logentry.ColumnarAlterColumn{ColumnID: 10, Kind: kindString, HasOriginDefault: true, OriginDefault: []byte{}})
	l := layoutOf(a)
	table, got, err := decodeLayout(keyspace.ColumnarTableKey(4), l.encode())
	if err != nil || table != 4 || !slices.EqualFunc(got.cols, l.cols, func(x, y layoutColumn) bool {
		return x.Column == y.Column && x.hasOrigin == y.hasOrigin && bytes.Equal(x.origin, y.origin)
	}) {
		t.Errorf("decodeLayout(encode) = %d, %+v, %v, want %+v", table, got, err, l)
	}
	tb := Tombstone{Table: 4, LSN: 9, At: t0, Days: []ExpiredDay{{Day: 20000, MaxTime: micros(20000, 5)}}, Columns: []uint32{3, 5}}
	key, err := tb.key()
	if err != nil {
		t.Fatal(err)
	}
	back, err := DecodeTombstone(key, tb.value())
	if err != nil || !slices.Equal(back.Columns, tb.Columns) || !slices.Equal(back.Days, tb.Days) {
		t.Errorf("DecodeTombstone(value) = %+v, %v, want %+v", back, err, tb)
	}
	for _, bad := range [][]byte{
		{},
		{9},
		append(l.encode(), 0),
		append([]byte{layoutVersion, 1}, 1, 0, 0, 0, kindInt64, 0, 4),
		append([]byte{layoutVersion, 1}, 1, 0, 0, 0, kindInt64, 0, layoutOrigin, 2, 0x80, 0x00),
		append([]byte{layoutVersion, 2}, 2, 0, 0, 0, kindInt64, 0, 0, 1, 0, 0, 0, kindInt64, 0, 0),
	} {
		if _, _, err := decodeLayout(keyspace.ColumnarTableKey(4), bad); err == nil {
			t.Errorf("decodeLayout(% x) = no error, want one", bad)
		}
	}
	e := newSmallEnv(t)
	e.close()
	e.durable.m[string(keyspace.ColumnarTableKey(4))] = []byte{9}
	if _, err := Open(e.fs, "cols", e.durable, Options{Pool: e.pool}); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Errorf("Open with a layout that is not valid = %v, want corrupted data", err)
	}
}

// CheckAlter refuses a value of the rows from before a column that is not
// the canonical payload of its kind, or that is larger than a row.
func TestCheckAlterRefusesAValueThatNoRowHolds(t *testing.T) {
	for _, c := range []logentry.ColumnarAlterColumn{
		{ColumnID: 8, Kind: kindInt64, HasOriginDefault: true, OriginDefault: []byte{0x80, 0x00}},
		{ColumnID: 8, Kind: kindUUID, HasOriginDefault: true, OriginDefault: []byte{1}},
		{ColumnID: 8, Kind: kindString, HasOriginDefault: true, OriginDefault: make([]byte, RowValueMax+1)},
	} {
		if err := CheckAlter(0, 1, alterOf(1, nil, nil, c)); err == nil {
			t.Errorf("CheckAlter with the column %+v = no error, want one", c)
		}
	}
}
