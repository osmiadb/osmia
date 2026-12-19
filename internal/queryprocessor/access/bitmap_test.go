package access

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// bitmapMemTxn is an in-memory TableWriter that stores KV entries canonically,
// allocates monotonic per-(table, tenant) row IDs, and records exact point
// reads, range reads, and KV fetches for strict assertions.
type bitmapMemTxn struct {
	keys         map[string][]byte
	counters     map[string]uint64
	reads        []commitrequest.Range
	readSources  []catalog.ReadSource
	getCounts    map[string]int
	lookupCounts map[string]int
	puts         map[string]int
	bitmapOps    map[string]int
	// reverseRows counts the row IDs of the reverse bitmap reads.
	reverseRows uint64
	// sorted holds the keys of keys in their order. A write that adds or
	// removes a key keeps it so, and a length that differs from keys builds
	// it again.
	sorted []string
}

func (*bitmapMemTxn) Columnar() (txn.Columnar, bool) { return nil, false }

func newBitmapMemTxn() *bitmapMemTxn {
	return &bitmapMemTxn{
		keys:         map[string][]byte{},
		counters:     map[string]uint64{},
		getCounts:    map[string]int{},
		lookupCounts: map[string]int{},
		puts:         map[string]int{},
		bitmapOps:    map[string]int{},
	}
}

func (m *bitmapMemTxn) resetCounters() {
	m.reads = nil
	m.readSources = nil
	m.getCounts = map[string]int{}
	m.lookupCounts = map[string]int{}
	m.puts = map[string]int{}
	m.bitmapOps = map[string]int{}
	m.reverseRows = 0
}

func (m *bitmapMemTxn) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	m.reads = append(m.reads, commitrequest.Point(key))
	m.readSources = append(m.readSources, src)
	m.getCounts[string(key)]++
	v, ok := m.keys[string(key)]
	return bytes.Clone(v), ok, nil
}

func (m *bitmapMemTxn) Lookup(key []byte) ([]byte, bool, error) {
	m.lookupCounts[string(key)]++
	v, ok := m.keys[string(key)]
	return bytes.Clone(v), ok, nil
}

func (m *bitmapMemTxn) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	m.reads = append(m.reads, commitrequest.Range{Lower: bytes.Clone(lower), Upper: bytes.Clone(upper)})
	m.readSources = append(m.readSources, src)
	return m.LookupRange(lower, upper, fn)
}

func (m *bitmapMemTxn) ScanReverse(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	m.reads = append(m.reads, commitrequest.Range{Lower: bytes.Clone(lower), Upper: bytes.Clone(upper)})
	m.readSources = append(m.readSources, src)
	return m.LookupRangeReverse(lower, upper, fn)
}

// keyAdded and keyRemoved keep sorted in step with the key set of keys.
func (m *bitmapMemTxn) keyAdded(k string) {
	if i, found := slices.BinarySearch(m.sorted, k); !found && m.sorted != nil {
		m.sorted = slices.Insert(m.sorted, i, k)
	}
}

func (m *bitmapMemTxn) keyRemoved(k string) {
	if i, found := slices.BinarySearch(m.sorted, k); found {
		m.sorted = slices.Delete(m.sorted, i, i+1)
	}
}

// sortedKeys returns the keys of m in their order.
func (m *bitmapMemTxn) sortedKeys() []string {
	if m.sorted == nil || len(m.sorted) != len(m.keys) {
		m.sorted = slices.Sorted(maps.Keys(m.keys))
	}
	return m.sorted
}

func (m *bitmapMemTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	ks := m.sortedKeys()
	start, _ := slices.BinarySearch(ks, string(lower))
	for _, k := range slices.Clone(ks[start:]) {
		if upper != nil && k >= string(upper) {
			break
		}
		v, ok := m.keys[k]
		if !ok {
			continue
		}
		if err := fn([]byte(k), bytes.Clone(v)); err != nil {
			return err
		}
	}
	return nil
}

func (m *bitmapMemTxn) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	ks := slices.Clone(m.sortedKeys())
	for i := len(ks) - 1; i >= 0; i-- {
		k := ks[i]
		if k < string(lower) || (upper != nil && k >= string(upper)) {
			continue
		}
		if err := fn([]byte(k), bytes.Clone(m.keys[k])); err != nil {
			return err
		}
	}
	return nil
}

func (m *bitmapMemTxn) RecordReadRange(src catalog.ReadSource, lower, upper []byte) error {
	m.reads = append(m.reads, commitrequest.Range{Lower: bytes.Clone(lower), Upper: bytes.Clone(upper)})
	m.readSources = append(m.readSources, src)
	return nil
}

func (m *bitmapMemTxn) RecordReadKey(src catalog.ReadSource, key []byte) error {
	m.reads = append(m.reads, commitrequest.Point(key))
	m.readSources = append(m.readSources, src)
	return nil
}

func (m *bitmapMemTxn) Put(key, value []byte) error {
	if _, ok := m.keys[string(key)]; !ok {
		m.keyAdded(string(key))
	}
	m.keys[string(key)] = bytes.Clone(value)
	m.puts[string(key)]++
	return nil
}

func (m *bitmapMemTxn) Delete(key []byte) error {
	if _, ok := m.keys[string(key)]; ok {
		m.keyRemoved(string(key))
	}
	delete(m.keys, string(key))
	return nil
}

func (m *bitmapMemTxn) PutRow(key, value []byte, _ txn.Rows) error { return m.Put(key, value) }
func (m *bitmapMemTxn) DeleteRow(key []byte, _ txn.Rows) error     { return m.Delete(key) }

func (m *bitmapMemTxn) DeleteRange(lower []byte, upper opt.Val[[]byte]) error {
	m.sorted = nil
	hi, hasHi := upper.Get()
	for k := range m.keys {
		if k >= string(lower) && (!hasHi || k < string(hi)) {
			delete(m.keys, k)
		}
	}
	for k := range m.counters {
		if k >= string(lower) && (!hasHi || k < string(hi)) {
			delete(m.counters, k)
		}
	}
	return nil
}

func (m *bitmapMemTxn) Wrote(key []byte) bool                { return m.puts[string(key)] > 0 }
func (m *bitmapMemTxn) Require(txn.Precondition)             {}
func (m *bitmapMemTxn) Truncated(*catalog.Table, tenant.Key) {}
func (m *bitmapMemTxn) HasTruncated(catalog.ObjectID, tenant.Key) bool {
	return false
}

func (m *bitmapMemTxn) SetBitmapBit(chunkKey []byte, offset uint16) error {
	m.bitmapOps[string(chunkKey)]++
	merged, err := bitmap.ApplyChunk(m.keys[string(chunkKey)], []uint16{offset}, nil)
	if err != nil {
		return err
	}
	_, had := m.keys[string(chunkKey)]
	switch {
	case len(merged) == 0 && had:
		m.keyRemoved(string(chunkKey))
	case len(merged) > 0 && !had:
		m.keyAdded(string(chunkKey))
	}
	if len(merged) == 0 {
		delete(m.keys, string(chunkKey))
	} else {
		m.keys[string(chunkKey)] = merged
	}
	return nil
}

func (m *bitmapMemTxn) ClearBitmapBit(chunkKey []byte, offset uint16) error {
	m.bitmapOps[string(chunkKey)]++
	merged, err := bitmap.ApplyChunk(m.keys[string(chunkKey)], nil, []uint16{offset})
	if err != nil {
		return err
	}
	_, had := m.keys[string(chunkKey)]
	switch {
	case len(merged) == 0 && had:
		m.keyRemoved(string(chunkKey))
	case len(merged) > 0 && !had:
		m.keyAdded(string(chunkKey))
	}
	if len(merged) == 0 {
		delete(m.keys, string(chunkKey))
	} else {
		m.keys[string(chunkKey)] = merged
	}
	return nil
}

func (m *bitmapMemTxn) TakeRowID(tableID catalog.ObjectID, ten keyspace.Tenant) (uint64, error) {
	k, err := tablekey.RowIdCounterKey(tableID, ten)
	if err != nil {
		return 0, err
	}
	cur := m.counters[string(k)]
	if cur == math.MaxUint64 {
		return 0, dberr.New(reasons.ValueOutOfRange, "row ID counter exhausted")
	}
	cur++
	m.counters[string(k)] = cur
	if _, ok := m.keys[string(k)]; !ok {
		m.keyAdded(string(k))
	}
	m.keys[string(k)] = binary.AppendUvarint([]byte{0x08}, cur) // the field of the row_id_counter
	return cur, nil
}

func (m *bitmapMemTxn) readsOverlapKey(key []byte) bool {
	for _, r := range m.reads {
		if bytes.Compare(key, r.Lower) >= 0 && (r.Upper == nil || bytes.Compare(key, r.Upper) < 0) {
			return true
		}
	}
	return false
}

type namedSource string

func (s namedSource) ReadName() catalog.ReadName {
	return catalog.ReadName{Schema: "public", Object: "items", KeyType: catalog.KeyTypeIndex, KeyName: string(s)}
}

// bitmapItemsTable builds a single-column bitmap-indexed table:
// id (INT64 PK), status (Nullable(STRING) INDEX 1), score (Nullable(INT64) INDEX 2),
// tags (Nullable(Array(STRING)) INDEX 3), parent (Nullable(REF -> parents) REFKEY 4),
// note (Nullable(STRING), unindexed).
func bitmapItemsTable(t *testing.T, id catalog.ObjectID, tenanted bool) Table {
	t.Helper()
	var cols []catalog.Column
	var tenantCol catalog.ColumnID
	var tenantType ids.TenantTypeID
	var nextID catalog.ColumnID = 1
	if tenanted {
		tenantCol, tenantType = nextID, ids.TenantTypeID(typestest.TenantTypeID)
		cols = append(cols, catalog.Column{ID: nextID, Name: "tenant_id", Type: stringType})
		nextID++
	}
	idCol := nextID
	cols = append(cols, catalog.Column{ID: idCol, Name: "id", Type: int64Type})
	nextID++
	statusCol := nextID
	cols = append(cols, catalog.Column{ID: statusCol, Name: "status", Type: nullString})
	nextID++
	scoreCol := nextID
	cols = append(cols, catalog.Column{ID: scoreCol, Name: "score", Type: nullInt64})
	nextID++
	tagsCol := nextID
	arrType, err := types.ArrayOf(stringType)
	if err != nil {
		t.Fatal(err)
	}
	cols = append(cols, catalog.Column{ID: tagsCol, Name: "tags", Type: arrType})
	nextID++
	parentCol := nextID
	cols = append(cols, catalog.Column{ID: parentCol, Name: "parent", Type: typestest.Nullable(int64Type)})
	nextID++
	noteCol := nextID
	cols = append(cols, catalog.Column{ID: noteCol, Name: "note", Type: nullString})

	def := &catalog.Table{
		ID: id,
		ColumnSchema: catalog.ColumnSchema{
			TenantColumn: tenantCol,
			TenantType:   tenantType,
			Columns:      cols,
			Links: []catalog.Link{
				{ID: 1, Name: "parent_link", Columns: []catalog.ColumnID{parentCol}, TargetTable: 100, TargetSchema: "public", TargetName: "parents"},
			},
			MaxColumnID: noteCol,
			MaxLinkID:   1,
		},
		PrimaryKey: catalog.PrimaryKey{Name: "items_pkey", Columns: []catalog.ColumnID{idCol}},
		Indexes: []catalog.Index{
			{ID: 1, Column: statusCol, KeyVersion: catalog.KeyVersion1},
			{ID: 2, Column: scoreCol, KeyVersion: catalog.KeyVersion1},
			{ID: 3, Column: tagsCol, KeyVersion: catalog.KeyVersion1},
			{ID: 4, Column: parentCol, KeyVersion: catalog.KeyVersion1},
		},
		MaxIndexID: 4,
		KeyVersion: 1,
	}
	tbl := Table{TableRef: catalog.TableRef{Def: def, Name: "public.items"}}
	if tenanted {
		tbl.Tenant = tenantID(t, "t1")
	}
	return Prepare(tbl.TableRef)
}

func makeItemValues(tenanted bool, tn string, id int64, status types.Value, score types.Value, tags types.Value, parent types.Value, note types.Value) []types.Value {
	var vals []types.Value
	if tenanted {
		vals = append(vals, types.StringValue(tn))
	}
	return append(vals, types.Int64Value(id), status, score, tags, parent, note)
}

func strArray(elems ...string) types.Value {
	vs := make([]types.Value, len(elems))
	for i, s := range elems {
		vs[i] = types.StringValue(s)
	}
	return types.ArrayValue(vs)
}

// A SHARED table without bitmap indexes writes only table_row: no
// row_id_counter, no row_id_map, and no tag 0x00 prefix in table_row.
func TestAnUnindexedSharedTableWritesNoRowIDKey(t *testing.T) {
	tbl := accounts(t, 20)
	tbl.Def.Shared = true
	if catalog.HasRowIDs(tbl.Def) {
		t.Fatal("an unindexed SHARED table has row IDs")
	}
	m := newBitmapMemTxn()
	row := encoded(t, tbl, []types.Value{
		types.Int64Value(1),
		types.StringValue("alice"),
		types.Int64Value(100),
		types.BoolValue(true),
		types.Null(),
	})
	if err := Apply(m, statement(t), &tbl, "VALUES", Change{New: row}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(m.keys) != 1 {
		t.Fatalf("unindexed SHARED table wrote %d keys, want 1 (table_row only)", len(m.keys))
	}
	if len(m.counters) != 0 {
		t.Fatalf("unindexed SHARED table allocated %d row ID counters, want 0", len(m.counters))
	}
	if val := m.keys[string(row.key)]; !bytes.Equal(val, row.value) {
		t.Fatalf("unindexed SHARED table_row = %x, want the row without a row ID %x", val, row.value)
	}
}

// rowIDState returns the row ID of each row of tbl in m, by its key, and
// fails the test unless the row_id_map of tbl in m maps each of those row
// IDs, and no other, to the primary key of its row.
func rowIDState(t *testing.T, m *bitmapMemTxn, tbl Table) map[string]uint64 {
	t.Helper()
	idList := map[string]uint64{}
	want := map[string]string{}
	rows := tablekey.TableRowGroupSpan(tbl.Def.ID)
	idMap := tablekey.RowIdMapGroupSpan(tbl.Def.ID)
	got := map[string]string{}
	for k, v := range m.keys {
		switch {
		case rows.Contains([]byte(k)):
			_, id, err := tbl.DecodeRowWithID([]byte(k), v)
			if err != nil {
				t.Fatal(err)
			}
			if id == 0 {
				t.Fatalf("the row %x has no row ID", k)
			}
			idList[k] = id
			_, kt, pk, err := tablekey.DecodeTableRowPrefix([]byte(k), ids.TenantTypeID(tbl.Def.TenantTypeID()))
			if err != nil {
				t.Fatal(err)
			}
			mapKey, err := tablekey.RowIdMapKey(tbl.Def.ID, kt, ids.RowID(id))
			if err != nil {
				t.Fatal(err)
			}
			want[string(mapKey)] = string(pk)
		case idMap.Contains([]byte(k)):
			got[k] = string(v)
		}
	}
	if !maps.Equal(got, want) {
		t.Fatalf("the row_id_map is %x, want the row ID of each row to its primary key %x", got, want)
	}
	return idList
}

// Every table that is not SHARED gives each row a row ID, with no bitmap
// index: INSERT takes the next row ID of the table and the tenant, an
// UPDATE keeps it and writes no row_id_map entry, a DELETE removes the
// row_id_map entry, and a row inserted again takes a new row ID. TRUNCATE
// TABLE keeps the row_id_counter, so no row ID is used twice, and PURGE
// TENANT removes it.
func TestAnUnindexedTableGivesEachRowARowID(t *testing.T) {
	global := accounts(t, 20)
	tenantKey := tenanted(t, 21, types.String, false)
	tenantKey.Tenant = tenantID(t, "a")
	for _, c := range []struct {
		name string
		tbl  Table
		row  func(id int64, note string) []types.Value
	}{
		{"GLOBAL", global, func(id int64, note string) []types.Value {
			return []types.Value{types.Int64Value(id), types.StringValue("o"), types.Int64Value(0), types.BoolValue(true), types.StringValue(note)}
		}},
		{"TENANT KEY", tenantKey, func(id int64, note string) []types.Value {
			return []types.Value{types.StringValue("a"), types.Int64Value(id), types.StringValue(note)}
		}},
	} {
		tbl := c.tbl
		if catalog.HasBitmapIndexes(tbl.Def) || !catalog.HasRowIDs(tbl.Def) {
			t.Fatalf("%s: the table has bitmap indexes or no row IDs", c.name)
		}
		m := newBitmapMemTxn()
		apply := func(what string, changes ...Change) {
			t.Helper()
			if err := Apply(m, statement(t), &tbl, what, changes...); err != nil {
				t.Fatalf("%s: %s: %v", c.name, what, err)
			}
		}
		idOf := func(id int64) uint64 {
			t.Helper()
			return rowIDState(t, m, tbl)[string(encoded(t, tbl, c.row(id, "")).key)]
		}
		wantIDs := func(when string, want map[int64]uint64) {
			t.Helper()
			idList := rowIDState(t, m, tbl)
			if len(idList) != len(want) {
				t.Errorf("%s: %s: the table has %d rows, want %d", c.name, when, len(idList), len(want))
			}
			for id, rowID := range want {
				if got := idOf(id); got != rowID {
					t.Errorf("%s: %s: the row %d has the row ID %d, want %d", c.name, when, id, got, rowID)
				}
			}
		}
		apply("INSERT", Change{New: encoded(t, tbl, c.row(1, "a"))}, Change{New: encoded(t, tbl, c.row(2, "b")), N: 1})
		wantIDs("after INSERT", map[int64]uint64{1: 1, 2: 2})

		m.resetCounters()
		apply("UPDATE", Change{Old: storedRow(t, m, tbl, c.row(1, "a")), New: encoded(t, tbl, c.row(1, "c"))})
		wantIDs("after UPDATE", map[int64]uint64{1: 1, 2: 2})
		mapSpan := tablekey.RowIdMapGroupSpan(tbl.Def.ID)
		for k := range m.puts {
			if mapSpan.Contains([]byte(k)) {
				t.Errorf("%s: an UPDATE that keeps the primary key writes the row_id_map entry %x", c.name, k)
			}
		}

		apply("DELETE", Change{Old: storedRow(t, m, tbl, c.row(2, "b"))})
		wantIDs("after DELETE", map[int64]uint64{1: 1})
		apply("INSERT", Change{New: encoded(t, tbl, c.row(2, "d"))})
		wantIDs("after INSERT again", map[int64]uint64{1: 1, 2: 3})

		if err := TruncateTable(m, tbl); err != nil {
			t.Fatalf("%s: TRUNCATE TABLE: %v", c.name, err)
		}
		wantIDs("after TRUNCATE TABLE", nil)
		apply("INSERT", Change{New: encoded(t, tbl, c.row(1, "e"))})
		wantIDs("after TRUNCATE TABLE and INSERT", map[int64]uint64{1: 4})

		if !tbl.Def.HasTenant() {
			continue
		}
		spans, err := PurgeTenantSpans([]*catalog.Table{tbl.Def}, tbl.Tenant)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range spans {
			if err := m.DeleteRange(s.Start, opt.Some(s.End)); err != nil {
				t.Fatal(err)
			}
		}
		wantIDs("after PURGE TENANT", nil)
		if len(m.counters) != 0 {
			t.Errorf("%s: PURGE TENANT keeps the row_id_counter", c.name)
		}
		apply("INSERT", Change{New: encoded(t, tbl, c.row(1, "f"))})
		wantIDs("after PURGE TENANT and INSERT", map[int64]uint64{1: 1})
	}
}

// An INSERT into a table without bitmap indexes, after its row_id_counter
// gave math.MaxUint64, fails with VALUE_OUT_OF_RANGE.
func TestAnInsertAfterTheLastRowIDFails(t *testing.T) {
	tbl := accounts(t, 20)
	snap := &accessTestSnap{values: map[string][]byte{}, lsn: 1, taken: time.Unix(0, 0)}
	key, err := tablekey.RowIdCounterKey(tbl.Def.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	lead := &accessTestLeader{counters: map[string]uint64{string(key): math.MaxUint64 - 1}}
	tx := txn.New(snap, lead, account.NewRequest(t.Context(), tenant.Key{}, account.User))
	defer func() { _ = tx.Close() }()
	row := func(id int64) *Row {
		return encoded(t, tbl, []types.Value{types.Int64Value(id), types.StringValue("o"), types.Int64Value(0), types.BoolValue(true), types.Null()})
	}
	s0, err := tx.BeginStatement(0)
	if err != nil {
		t.Fatal(err)
	}
	if err := Apply(tx, s0, &tbl, "VALUES", Change{New: row(1)}); err != nil {
		t.Fatalf("INSERT with the last row ID: %v", err)
	}
	s1, err := tx.BeginStatement(1)
	if err != nil {
		t.Fatal(err)
	}
	err = Apply(tx, s1, &tbl, "VALUES", Change{New: row(2)})
	wantReason(t, "INSERT after the last row ID", err, reasons.ValueOutOfRange)
}

// TestBitmapRowIDPrefixAnd32MiBLimit verifies [0x00, uvarint(row_id)] prefixing
// after the 32 MiB rowMaxBytes check, DecodeRow projection, DecodeRowWithID,
// and rejection of invalid tag 0 prefixes.
func TestBitmapRowIDPrefixAnd32MiBLimit(t *testing.T) {
	tbl := bitmapItemsTable(t, 21, false)
	m := newBitmapMemTxn()

	// Build a row whose user-column encoding is at the exact 32 MiB limit:
	// Encode succeeds, and Apply still prepends [0x00, uvarint(row_id)]
	// after the user-column limit check.
	baseRow := encoded(t, tbl, makeItemValues(false, "", 1, types.StringValue("open"), types.Int64Value(10), strArray("a"), types.Null(), types.StringValue("")))
	emptyNoteLen := len(baseRow.value)
	// Account for uvarint header growth when note grows from 0 to ~32 MiB (header grows from 1 byte to 4 bytes).
	padLen := rowMaxBytes - emptyNoteLen - 3
	maxRow := encoded(t, tbl, makeItemValues(false, "", 1, types.StringValue("open"), types.Int64Value(10), strArray("a"), types.Null(), types.StringValue(strings.Repeat("x", padLen))))
	if len(maxRow.value) != rowMaxBytes {
		t.Fatalf("maxRow user value = %d bytes, want %d", len(maxRow.value), rowMaxBytes)
	}
	if err := Apply(m, statement(t), &tbl, "VALUES", Change{New: maxRow}); err != nil {
		t.Fatalf("Apply at exact 32 MiB user row: %v", err)
	}
	stored := m.keys[string(maxRow.key)]
	if len(stored) != rowMaxBytes+2 || stored[0] != 0x00 || stored[1] != 1 {
		t.Fatalf("stored value len=%d prefix=%x, want len=%d prefix=0001", len(stored), stored[:min(4, len(stored))], rowMaxBytes+2)
	}
	vals, rid, err := tbl.DecodeRowWithID(maxRow.key, stored)
	if err != nil || rid != 1 || len(vals[5].AsString()) != padLen {
		t.Fatalf("DecodeRowWithID = rid=%d noteLen=%d err=%v", rid, len(vals[5].AsString()), err)
	}
	projVals, err := tbl.DecodeRow(maxRow.key, stored)
	if err != nil || !types.Equal(projVals[1], types.StringValue("open")) {
		t.Fatalf("DecodeRow = %v, %v", projVals, err)
	}

	small := encoded(t, tbl, makeItemValues(false, "", 2, types.StringValue("closed"), types.Int64Value(20), strArray(), types.Null(), types.StringValue("hi")))

	// Invalid tag-0 prefixes are rejected.
	for name, bad := range map[string][]byte{
		"zero row_id":         append([]byte{0x00, 0x00}, small.value...),
		"non-shortest row_id": append([]byte{0x00, 0x81, 0x00}, small.value...),
		"truncated row_id":    []byte{0x00, 0x80},
	} {
		if _, _, err := tbl.DecodeRowWithID(small.key, bad); err == nil {
			t.Errorf("DecodeRowWithID accepted %s", name)
		}
	}
}

// TestBitmapWriteLifecycleUpdatePKMoveArrayDiffAndLimits tests INSERT, UPDATE
// (unchanged index untouched, PK move, Array(T) element diff, ARRAY[],
// entry_kept_on_update defect), DELETE (no row_id reuse), 4 KiB key limit,
// incoming REF link check, and TRUNCATE (row_id non-reuse).
func TestBitmapWriteLifecycleUpdatePKMoveArrayDiffAndLimits(t *testing.T) {
	tbl := bitmapItemsTable(t, 22, true)
	m := newBitmapMemTxn()
	kt := keyspace.ForTenant(typestest.TenantTypeID, "t1")

	// 1. INSERT with duplicate array elements and ARRAY[] row.
	r1 := encoded(t, tbl, makeItemValues(true, "t1", 10, types.StringValue("open"), types.Int64Value(100), strArray("b", "a", "b"), types.Int64Value(500), types.StringValue("n1")))
	r2 := encoded(t, tbl, makeItemValues(true, "t1", 20, types.Null(), types.Null(), strArray(), types.Null(), types.Null()))
	if err := Apply(m, statement(t), &tbl, "VALUES", Change{New: r1, N: 0}, Change{New: r2, N: 1}); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if r1.RowID() != 1 || r2.RowID() != 2 {
		t.Fatalf("row IDs = (%d, %d), want (1, 2)", r1.RowID(), r2.RowID())
	}

	// Verify ARRAY[] wrote 0x01 with count 0 and NO 0x00 bit.
	rev2Key, _ := tablekey.BitmapReverseKey(22, 3, kt, ids.RowID(r2.RowID()))
	rev2Val, ok := m.keys[string(rev2Key)]
	if !ok {
		t.Fatal("ARRAY[] missing 0x01 reverse entry")
	}
	elems2, err := tablekey.DecodeBitmapReverseArrayEncoded(rev2Val)
	if err != nil || len(elems2) != 0 {
		t.Fatalf("ARRAY[] 0x01 decoded = %v, %v, want empty", elems2, err)
	}
	tagsFwdSpan, _ := tablekey.BitmapForwardSpan(22, 3, kt)
	_ = m.LookupRange(tagsFwdSpan.Start, tagsFwdSpan.End, func(_, val []byte) error {
		ch, err := bitmap.DecodeChunk(val)
		if err != nil {
			t.Fatal(err)
		}
		if ch.Contains(tablekey.BitmapChunkOffset(ids.RowID(r2.RowID()))) {
			t.Fatal("ARRAY[] row unexpectedly set a 0x00 bit")
		}
		return nil
	})

	// 2. UPDATE changing only unindexed 'note' and 'tags' (adding "c", removing "a", keeping "b"):
	// status (1), score (2), parent (4), and row_id_map must NOT be written at all!
	m.resetCounters()
	r1Upd := encoded(t, tbl, makeItemValues(true, "t1", 10, types.StringValue("open"), types.Int64Value(100), strArray("b", "c"), types.Int64Value(500), types.StringValue("n1-updated")))
	if err := Apply(m, statement(t), &tbl, "UPDATE", Change{Old: r1, New: r1Upd, N: 0}); err != nil {
		t.Fatalf("UPDATE same PK: %v", err)
	}
	if r1Upd.RowID() != r1.RowID() {
		t.Fatalf("UPDATE changed rowID from %d to %d", r1.RowID(), r1Upd.RowID())
	}
	map1Key, _ := tablekey.RowIdMapKey(22, kt, ids.RowID(r1.RowID()))
	if m.puts[string(map1Key)] != 0 {
		t.Fatal("same-PK UPDATE unexpectedly rewrote row_id_map")
	}
	for _, untouchedIdx := range []uint64{1, 2, 4} {
		sp, _ := tablekey.IndexEntrySpan(22, ids.IndexID(untouchedIdx), kt.Scope())
		for k := range m.puts {
			if sp.Contains([]byte(k)) {
				t.Fatalf("UPDATE unexpectedly wrote untouched index %d key %x", untouchedIdx, k)
			}
		}
		for k := range m.bitmapOps {
			if sp.Contains([]byte(k)) {
				t.Fatalf("UPDATE unexpectedly edited untouched index %d bitmap %x", untouchedIdx, k)
			}
		}
	}
	// Check "b" (unchanged array element) had 0 bitmapOps while "a" and "c" had 1 each!
	fwdA, _ := tablekey.BitmapForwardKey(22, 3, kt, tablekey.BitmapOf(tablekey.String("a")), 0)
	fwdB, _ := tablekey.BitmapForwardKey(22, 3, kt, tablekey.BitmapOf(tablekey.String("b")), 0)
	fwdC, _ := tablekey.BitmapForwardKey(22, 3, kt, tablekey.BitmapOf(tablekey.String("c")), 0)
	if m.bitmapOps[string(fwdA)] != 1 || m.bitmapOps[string(fwdB)] != 0 || m.bitmapOps[string(fwdC)] != 1 {
		t.Fatalf("array diff bitmapOps (a,b,c) = (%d,%d,%d), want (1,0,1)", m.bitmapOps[string(fwdA)], m.bitmapOps[string(fwdB)], m.bitmapOps[string(fwdC)])
	}

	// 3. UPDATE changing primary key preserves rowID and rewrites row_id_map.
	m.resetCounters()
	r1Moved := encoded(t, tbl, makeItemValues(true, "t1", 11, types.StringValue("open"), types.Int64Value(100), strArray("b", "c"), types.Int64Value(500), types.StringValue("n1-updated")))
	if err := Apply(m, statement(t), &tbl, "UPDATE", Change{Old: r1Upd, New: r1Moved, N: 0}); err != nil {
		t.Fatalf("UPDATE PK move: %v", err)
	}
	if r1Moved.RowID() != r1.RowID() {
		t.Fatalf("PK-moving UPDATE changed rowID from %d to %d", r1.RowID(), r1Moved.RowID())
	}
	if m.puts[string(map1Key)] != 1 {
		t.Fatalf("PK-moving UPDATE puts on row_id_map = %d, want 1", m.puts[string(map1Key)])
	}
	_, _, wantPK, _ := tablekey.DecodeTableRowPrefix(r1Moved.key, typestest.TenantTypeID)
	if !bytes.Equal(m.keys[string(map1Key)], wantPK) {
		t.Fatalf("row_id_map = %x, want %x", m.keys[string(map1Key)], wantPK)
	}

	// 4. Incoming LINK check rejects parent delete while r1Moved points to parent 500.
	parentTbl := Table{TableRef: catalog.TableRef{
		Def: &catalog.Table{
			ID: 100,
			ColumnSchema: catalog.ColumnSchema{
				TenantColumn: 1,
				TenantType:   typestest.TenantTypeID,
				Columns: []catalog.Column{
					{ID: 1, Name: "tenant_id", Type: stringType},
					{ID: 2, Name: "id", Type: int64Type},
				},
				MaxColumnID: 2,
			},
			PrimaryKey: catalog.PrimaryKey{Name: "parents_pkey", Columns: []catalog.ColumnID{2}},
			KeyVersion: 1,
		},
		Name: "public.parents",
		Links: &catalog.Links{
			TableIncoming: []catalog.TableIncoming{{Def: tbl.Def, Name: tbl.Name, Link: tbl.Def.Links[0], Columns: []int{5}}},
		},
	}, Tenant: tenantID(t, "t1")}
	pRow := encoded(t, parentTbl, []types.Value{types.StringValue("t1"), types.Int64Value(500)})
	if err := Apply(m, statement(t), &parentTbl, "VALUES", Change{New: pRow}); err != nil {
		t.Fatal(err)
	}
	err = Apply(m, statement(t), &parentTbl, "DELETE", Change{Old: pRow})
	wantReason(t, "parent DELETE with the LINK index bitmap", err, reasons.DependentsExist)

	// 5. DELETE removes table_row, row_id_map, 0x01, clears 0x00, and allows parent delete.
	if err := Apply(m, statement(t), &tbl, "DELETE", Change{Old: r1Moved}); err != nil {
		t.Fatalf("DELETE: %v", err)
	}
	if _, exists := m.keys[string(map1Key)]; exists {
		t.Fatal("DELETE left row_id_map behind")
	}
	rev1Status, _ := tablekey.BitmapReverseKey(22, 1, kt, ids.RowID(r1Moved.RowID()))
	if _, exists := m.keys[string(rev1Status)]; exists {
		t.Fatal("DELETE left 0x01 reverse entry behind")
	}
	if err := Apply(m, statement(t), &parentTbl, "DELETE", Change{Old: pRow}); err != nil {
		t.Fatalf("parent DELETE after child DELETE failed: %v", err)
	}

	// 6. TRUNCATE deletes row_id_map and preserves row_id_counter so next INSERT never reuses 1 or 2.
	if err := TruncateTenant(m, tbl, tenantID(t, "t1")); err != nil {
		t.Fatalf("TruncateTenant: %v", err)
	}
	r3 := encoded(t, tbl, makeItemValues(true, "t1", 30, types.StringValue("new"), types.Int64Value(1), strArray("z"), types.Null(), types.Null()))
	if err := Apply(m, statement(t), &tbl, "VALUES", Change{New: r3}); err != nil {
		t.Fatalf("post-TRUNCATE INSERT: %v", err)
	}
	if r3.RowID() != 3 {
		t.Fatalf("post-TRUNCATE rowID = %d, want 3 (must not reuse 1 or 2)", r3.RowID())
	}

	// 7. 4 KiB index entry key limit (INVALID_VALUE) on exact boundary (4096 ok, 4097 fails),
	// counted with the chunk of the largest row ID whatever the row ID of the row.
	probeFwd, _ := tablekey.BitmapForwardKey(22, 1, kt, tablekey.BitmapOf(tablekey.String("")), lastBitmapChunk)
	maxStrLen := KeyMaxBytes - len(probeFwd)
	rFit := encoded(t, tbl, makeItemValues(true, "t1", 40, types.StringValue(strings.Repeat("a", maxStrLen)), types.Int64Value(1), strArray(), types.Null(), types.Null()))
	if err := Apply(m, statement(t), &tbl, "VALUES", Change{New: rFit}); err != nil {
		t.Fatalf("4 KiB exact index key failed: %v", err)
	}
	rOver := encoded(t, tbl, makeItemValues(true, "t1", 41, types.StringValue(strings.Repeat("a", maxStrLen+1)), types.Int64Value(1), strArray(), types.Null(), types.Null()))
	err = Apply(m, statement(t), &tbl, "VALUES", Change{New: rOver})
	wantReason(t, "4 KiB + 1 index key", err, reasons.InvalidValue)

	// 8. entry_kept_on_update defect leaves stale 0x00 bit when enabled (osmiatest build).
	if testport.Enabled {
		testport.SetDefect(defectEntryKeptOnUpdate, true)
		defer testport.SetDefect(defectEntryKeptOnUpdate, false)
		r3Upd := encoded(t, tbl, makeItemValues(true, "t1", 30, types.StringValue("changed"), types.Int64Value(1), strArray("z"), types.Null(), types.Null()))
		if err := Apply(m, statement(t), &tbl, "UPDATE", Change{Old: r3, New: r3Upd}); err != nil {
			t.Fatal(err)
		}
		staleKey, _ := tablekey.BitmapForwardKey(22, 1, kt, tablekey.BitmapOf(tablekey.String("new")), tablekey.BitmapChunkID(ids.RowID(r3.RowID())))
		if _, ok := m.keys[string(staleKey)]; !ok {
			t.Fatal("entry_kept_on_update defect did not preserve stale 0x00 bitmap chunk")
		}
	}
}

// TestBitmap3VLAlgebraReferenceModel compares EvalBitmap against an exact
// full-table 3-valued SQL oracle across scalar, NULL, and Array(T) rows
// (including ARRAY[] and NULL arrays), testing =, IN, <, <=, >, >=, BETWEEN,
// IS NULL, IS NOT NULL, has, has_any, has_all, AND, OR, NOT, nested NOT,
// complementary 0x00 OCC reads, and 64 MiB statement_memory enforcement.
func TestBitmap3VLAlgebraReferenceModel(t *testing.T) {
	tbl := bitmapItemsTable(t, 23, false)
	m := newBitmapMemTxn()

	type modelRow struct {
		id     int64
		rowID  uint64
		status types.Value
		score  types.Value
		tags   types.Value
	}
	statuses := []types.Value{types.Null(), types.StringValue("open"), types.StringValue("closed"), types.StringValue("pending")}
	scores := []types.Value{types.Null(), types.Int64Value(-10), types.Int64Value(0), types.Int64Value(10), types.Int64Value(20)}
	tagSets := []types.Value{
		strArray(),
		strArray("x"),
		strArray("y"),
		strArray("x", "y"),
		strArray("y", "z"),
		strArray("x", "y", "z"),
	}

	var allRows []modelRow
	var id int64 = 1
	for _, st := range statuses {
		for _, sc := range scores {
			for _, tg := range tagSets {
				r := encoded(t, tbl, makeItemValues(false, "", id, st, sc, tg, types.Null(), types.Null()))
				if err := Apply(m, statement(t), &tbl, "VALUES", Change{New: r}); err != nil {
					t.Fatal(err)
				}
				allRows = append(allRows, modelRow{id: id, rowID: r.RowID(), status: st, score: sc, tags: tg})
				id++
			}
		}
	}

	// Reference 3-valued evaluator over modelRow.
	type truth int8
	const (
		trFalse truth = iota
		trUnknown
		trTrue
	)
	notT := func(x truth) truth {
		switch x {
		case trTrue:
			return trFalse
		case trFalse:
			return trTrue
		case trUnknown:
			return trUnknown
		}
		return trUnknown
	}
	andT := func(a, b truth) truth {
		if a == trFalse || b == trFalse {
			return trFalse
		}
		if a == trTrue && b == trTrue {
			return trTrue
		}
		return trUnknown
	}
	orT := func(a, b truth) truth {
		if a == trTrue || b == trTrue {
			return trTrue
		}
		if a == trFalse && b == trFalse {
			return trFalse
		}
		return trUnknown
	}
	var evalOracle func(e *BitmapExpr, r modelRow) truth
	evalOracle = func(e *BitmapExpr, r modelRow) truth {
		colVal := func(idx uint32) types.Value {
			switch idx {
			case 1:
				return r.status
			case 2:
				return r.score
			case 3:
				return r.tags
			default:
				panic("unexpected index")
			}
		}
		switch e.Kind {
		case scanplan.BitmapAllRows:
			return trTrue
		case scanplan.BitmapNot:
			return notT(evalOracle(e.Children[0], r))
		case scanplan.BitmapAnd:
			acc := evalOracle(e.Children[0], r)
			for _, c := range e.Children[1:] {
				acc = andT(acc, evalOracle(c, r))
			}
			return acc
		case scanplan.BitmapOr:
			acc := evalOracle(e.Children[0], r)
			for _, c := range e.Children[1:] {
				acc = orT(acc, evalOracle(c, r))
			}
			return acc
		case scanplan.BitmapEq:
			v := colVal(e.IndexID)
			if v.IsNull() || e.Value.IsNull() {
				return trUnknown
			}
			if types.Equal(v, e.Value) {
				return trTrue
			}
			return trFalse
		case scanplan.BitmapIsTrue:
			if evalOracle(e.Children[0], r) == trTrue {
				return trTrue
			}
			return trFalse
		case scanplan.BitmapIn:
			v := colVal(e.IndexID)
			if e.NullUnknown && len(e.Values) == 0 && v.IsNull() {
				return trUnknown
			}
			acc := trFalse
			for _, w := range e.Values {
				if v.IsNull() || w.IsNull() {
					acc = orT(acc, trUnknown)
				} else if types.Equal(v, w) {
					acc = trTrue
				}
			}
			return acc
		case scanplan.BitmapRange:
			v := colVal(e.IndexID)
			acc := trTrue
			for _, b := range e.Lower {
				if v.IsNull() || b.Value.IsNull() {
					acc = andT(acc, trUnknown)
					continue
				}
				c := types.Compare(v, b.Value)
				if c > 0 || (b.Inclusive && c == 0) {
					acc = andT(acc, trTrue)
				} else {
					acc = andT(acc, trFalse)
				}
			}
			for _, b := range e.Upper {
				if v.IsNull() || b.Value.IsNull() {
					acc = andT(acc, trUnknown)
					continue
				}
				c := types.Compare(v, b.Value)
				if c < 0 || (b.Inclusive && c == 0) {
					acc = andT(acc, trTrue)
				} else {
					acc = andT(acc, trFalse)
				}
			}
			return acc
		case scanplan.BitmapIsNull:
			if colVal(e.IndexID).IsNull() {
				return trTrue
			}
			return trFalse
		case scanplan.BitmapIsNotNull:
			if colVal(e.IndexID).IsNull() {
				return trFalse
			}
			return trTrue
		case scanplan.BitmapHas:
			arr := colVal(e.IndexID)
			if arr.IsNull() || e.Value.IsNull() {
				return trUnknown
			}
			for _, elem := range arr.Elems() {
				if types.Equal(elem, e.Value) {
					return trTrue
				}
			}
			return trFalse
		case scanplan.BitmapHasAny:
			arr := colVal(e.IndexID)
			if arr.IsNull() || e.NullOperand {
				return trUnknown
			}
			for _, want := range e.Values {
				for _, elem := range arr.Elems() {
					if types.Equal(elem, want) {
						return trTrue
					}
				}
			}
			return trFalse
		case scanplan.BitmapHasAll:
			arr := colVal(e.IndexID)
			if arr.IsNull() || e.NullOperand {
				return trUnknown
			}
			for _, want := range e.Values {
				found := false
				for _, elem := range arr.Elems() {
					if types.Equal(elem, want) {
						found = true
						break
					}
				}
				if !found {
					return trFalse
				}
			}
			return trTrue
		case scanplan.BitmapPK, scanplan.BitmapUnique, scanplan.BitmapLink,
			scanplan.BitmapInQuery, scanplan.BitmapNotDistinct, scanplan.BitmapInArray, scanplan.BitmapTupleInQuery, scanplan.BitmapSemiJoin:
			panic("unexpected kind in single-column bitmap oracle")
		default:
			panic("unknown kind")
		}
	}

	s1, s2, s3 := namedSource("status"), namedSource("score"), namedSource("tags")
	exprs := map[string]*BitmapExpr{
		"eq":                 {Kind: scanplan.BitmapEq, IndexID: 1, Source: s1, Value: types.StringValue("open")},
		"eq_null":            {Kind: scanplan.BitmapEq, IndexID: 1, Source: s1, Value: types.Null()},
		"not_eq":             {Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapEq, IndexID: 1, Source: s1, Value: types.StringValue("open")}}},
		"double_not_eq":      {Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapEq, IndexID: 1, Source: s1, Value: types.StringValue("open")}}}}},
		"in":                 {Kind: scanplan.BitmapIn, IndexID: 1, Source: s1, Values: []types.Value{types.StringValue("open"), types.StringValue("pending")}},
		"not_in":             {Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapIn, IndexID: 1, Source: s1, Values: []types.Value{types.StringValue("open"), types.StringValue("pending")}}}},
		"in_with_null":       {Kind: scanplan.BitmapIn, IndexID: 1, Source: s1, Values: []types.Value{types.StringValue("open"), types.Null()}},
		"not_in_with_null":   {Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapIn, IndexID: 1, Source: s1, Values: []types.Value{types.StringValue("open"), types.Null()}}}},
		"in_empty":           {Kind: scanplan.BitmapIn, IndexID: 1, Source: s1, Values: nil},
		"in_array_empty":     {Kind: scanplan.BitmapIn, IndexID: 1, Source: s1, Values: nil, NullUnknown: true},
		"not_in_array_empty": {Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapIn, IndexID: 1, Source: s1, Values: nil, NullUnknown: true}}},
		"in_array_null":      {Kind: scanplan.BitmapIn, IndexID: 1, Source: s1, Values: []types.Value{types.Null()}, NullUnknown: true},
		"not_in_array_null":  {Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapIn, IndexID: 1, Source: s1, Values: []types.Value{types.Null()}, NullUnknown: true}}},
		"is_true_eq":         {Kind: scanplan.BitmapIsTrue, Source: s1, Children: []*BitmapExpr{{Kind: scanplan.BitmapEq, IndexID: 1, Source: s1, Value: types.StringValue("open")}}},
		"not_is_true_eq":     {Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapIsTrue, Source: s1, Children: []*BitmapExpr{{Kind: scanplan.BitmapEq, IndexID: 1, Source: s1, Value: types.StringValue("open")}}}}},
		"not_is_true_range":  {Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapIsTrue, Source: s2, Children: []*BitmapExpr{{Kind: scanplan.BitmapRange, IndexID: 2, Source: s2, Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(0), Inclusive: true}}}}}}},
		"not_in_empty":       {Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapIn, IndexID: 1, Source: s1, Values: nil}}},
		"range_lt":           {Kind: scanplan.BitmapRange, IndexID: 2, Source: s2, Upper: []scanplan.Bound[types.Value]{{Value: types.Int64Value(10), Inclusive: false}}},
		"range_between":      {Kind: scanplan.BitmapRange, IndexID: 2, Source: s2, Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(0), Inclusive: true}}, Upper: []scanplan.Bound[types.Value]{{Value: types.Int64Value(10), Inclusive: true}}},
		"not_range":          {Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapRange, IndexID: 2, Source: s2, Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(0), Inclusive: false}}, Upper: []scanplan.Bound[types.Value]{{Value: types.Int64Value(20), Inclusive: false}}}}},
		"range_impossible":   {Kind: scanplan.BitmapRange, IndexID: 2, Source: s2, Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(20), Inclusive: true}}, Upper: []scanplan.Bound[types.Value]{{Value: types.Int64Value(0), Inclusive: true}}},
		"not_range_imp":      {Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapRange, IndexID: 2, Source: s2, Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(20), Inclusive: true}}, Upper: []scanplan.Bound[types.Value]{{Value: types.Int64Value(0), Inclusive: true}}}}},
		"is_null":            {Kind: scanplan.BitmapIsNull, IndexID: 1, Source: s1},
		"is_not_null_scalar": {Kind: scanplan.BitmapIsNotNull, IndexID: 1, Source: s1},
		"is_not_null_array":  {Kind: scanplan.BitmapIsNotNull, IndexID: 3, Source: s3}, // must include ARRAY[]!
		"has":                {Kind: scanplan.BitmapHas, IndexID: 3, Source: s3, Value: types.StringValue("x")},
		"not_has":            {Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapHas, IndexID: 3, Source: s3, Value: types.StringValue("x")}}},
		"has_any":            {Kind: scanplan.BitmapHasAny, IndexID: 3, Source: s3, Values: []types.Value{types.StringValue("x"), types.StringValue("z")}},
		"has_any_empty":      {Kind: scanplan.BitmapHasAny, IndexID: 3, Source: s3, Values: nil},
		"not_has_any_empty":  {Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapHasAny, IndexID: 3, Source: s3, Values: nil}}},
		"has_all":            {Kind: scanplan.BitmapHasAll, IndexID: 3, Source: s3, Values: []types.Value{types.StringValue("x"), types.StringValue("y")}},
		"not_has_all":        {Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapHasAll, IndexID: 3, Source: s3, Values: []types.Value{types.StringValue("x"), types.StringValue("y")}}}},
		"has_all_empty":      {Kind: scanplan.BitmapHasAll, IndexID: 3, Source: s3, Values: nil},
		"has_all_null":       {Kind: scanplan.BitmapHasAll, IndexID: 3, Source: s3, NullOperand: true},
		"and_or_not_3vl": {
			Kind: scanplan.BitmapNot,
			Children: []*BitmapExpr{{
				Kind: scanplan.BitmapAnd,
				Children: []*BitmapExpr{
					{Kind: scanplan.BitmapEq, IndexID: 1, Source: s1, Value: types.StringValue("open")},
					{Kind: scanplan.BitmapOr, Children: []*BitmapExpr{
						{Kind: scanplan.BitmapRange, IndexID: 2, Source: s2, Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(10), Inclusive: true}}},
						{Kind: scanplan.BitmapHas, IndexID: 3, Source: s3, Value: types.StringValue("z")},
					}},
				},
			}},
		},
	}

	for name, expr := range exprs {
		acct := statement(t)
		res, err := EvalBitmap(m, acct, tbl, expr)
		if err != nil {
			t.Fatalf("%s: EvalBitmap: %v", name, err)
		}
		var gotIDs, wantIDs []uint64
		res.Rows.ForEach(func(rid uint64) bool {
			gotIDs = append(gotIDs, rid)
			return true
		})
		for _, r := range allRows {
			if evalOracle(expr, r) == trTrue {
				wantIDs = append(wantIDs, r.rowID)
			}
		}
		if !slices.Equal(gotIDs, wantIDs) {
			t.Errorf("%s: got %d rows %v, want %d rows %v", name, len(gotIDs), gotIDs[:min(10, len(gotIDs))], len(wantIDs), wantIDs[:min(10, len(wantIDs))])
		}
		if acct.Memory() != res.Rows.ByteSize() {
			t.Errorf("%s: acct.Memory()=%d, want ByteSize()=%d", name, acct.Memory(), res.Rows.ByteSize())
		}
		res.Release()
		if acct.Memory() != 0 {
			t.Errorf("%s: acct.Memory() after Release = %d, want 0", name, acct.Memory())
		}
	}

	// Verify has_all(not_null_array, ARRAY[]) returns LiveRows directly without scanning NullRows.
	notNullArrTbl := Table{TableRef: catalog.TableRef{
		Def: &catalog.Table{
			ID: 24,
			ColumnSchema: catalog.ColumnSchema{
				Columns: []catalog.Column{
					{ID: 1, Name: "id", Type: int64Type},
					{ID: 2, Name: "tags", Type: func() types.Type {
						a, _ := types.ArrayOf(stringType)
						return a
					}()},
				},
				MaxColumnID: 2,
			},
			PrimaryKey: catalog.PrimaryKey{Name: "p", Columns: []catalog.ColumnID{1}},
			Indexes:    []catalog.Index{{ID: 1, Column: 2, KeyVersion: catalog.KeyVersion1}},
			MaxIndexID: 1,
			KeyVersion: 1,
		},
		Name: "public.nn_arr",
	}}
	for i := int64(1); i <= 5; i++ {
		r := encoded(t, notNullArrTbl, []types.Value{types.Int64Value(i), strArray()})
		if err := Apply(m, statement(t), &notNullArrTbl, "VALUES", Change{New: r}); err != nil {
			t.Fatal(err)
		}
	}
	resAll, err := EvalBitmap(m, statement(t), notNullArrTbl, &BitmapExpr{Kind: scanplan.BitmapHasAll, IndexID: 1, Source: s3, Values: nil})
	if err != nil || resAll.Rows.Cardinality() != 5 {
		t.Fatalf("has_all(not_null, ARRAY[]) = card %d, err %v, want 5, nil", resAll.Rows.Cardinality(), err)
	}
	resAll.Release()

	// The kinds that the executor lowers before the scan are not evaluated.
	for _, kind := range []scanplan.BitmapExprKind{scanplan.BitmapInQuery, scanplan.BitmapNotDistinct, scanplan.BitmapInArray} {
		if _, err := EvalBitmap(m, statement(t), tbl, &BitmapExpr{Kind: kind, IndexID: 1, Source: s1}); err == nil {
			t.Errorf("EvalBitmap of kind %d succeeded, want an error", kind)
		}
	}

	// Verify complementary 0x00 OCC reads under NOT (TX-3):
	// NOT (status = 'open') must record complementary 0x00 spans covering
	// 'closed' (< 'open') and 'pending' (> 'open'), plus NULL and row_id_map.
	m.resetCounters()
	notOpen := &BitmapExpr{Kind: scanplan.BitmapNot, Children: []*BitmapExpr{{Kind: scanplan.BitmapEq, IndexID: 1, Source: s1, Value: types.StringValue("open")}}}
	resNot, err := EvalBitmap(m, statement(t), tbl, notOpen)
	if err != nil {
		t.Fatal(err)
	}
	resNot.Release()
	for _, probeVal := range []tablekey.BitmapValue{
		tablekey.BitmapOf(tablekey.String("closed")),
		tablekey.BitmapOf(tablekey.String("open")),
		tablekey.BitmapOf(tablekey.String("pending")),
		tablekey.BitmapNull(),
	} {
		k, _ := tablekey.BitmapForwardKey(23, 1, keyspace.NoTenant(), probeVal, 0)
		if !m.readsOverlapKey(k) {
			t.Errorf("NOT (status = 'open') OCC reads do not cover %v chunk %x", probeVal, k)
		}
	}
	rmProbe, _ := tablekey.RowIdMapKey(23, keyspace.NoTenant(), 1)
	if !m.readsOverlapKey(rmProbe) {
		t.Error("NOT (status = 'open') OCC reads do not cover row_id_map")
	}

	// Verify 64 MiB statement_memory limit (SIZE_LIMIT_EXCEEDED, limit=statement_memory)
	// charged on RoaringBitmap containers.
	probeAcct := statement(t)
	probeRes, err := EvalBitmap(m, probeAcct, tbl, &BitmapExpr{Kind: scanplan.BitmapEq, IndexID: 1, Source: s1, Value: types.StringValue("open")})
	if err != nil {
		t.Fatal(err)
	}
	needBytes := probeRes.Rows.ByteSize()
	probeRes.Release()
	if needBytes <= 0 {
		t.Fatal("expected positive RoaringBitmap ByteSize")
	}

	for _, over := range []int64{0, 1} {
		acct := statement(t)
		if err := acct.Hold(int(account.MemoryMax - needBytes + over)); err != nil {
			t.Fatal(err)
		}
		res, err := EvalBitmap(m, acct, tbl, &BitmapExpr{Kind: scanplan.BitmapEq, IndexID: 1, Source: s1, Value: types.StringValue("open")})
		if over == 0 {
			if err != nil {
				t.Fatalf("EvalBitmap at exact MemoryMax failed: %v", err)
			}
			res.Release()
		} else {
			wantReason(t, "EvalBitmap 1 byte over MemoryMax", err, reasons.SizeLimitExceeded)
		}
	}
}

// TestBitmapReverseOrderBySortsBeforeFetchingRows verifies that CandidateTopK
// records the 0x01 reverse entries of the candidates under the ORDER BY index
// source, sorts candidate row IDs across ASC/DESC and NULLS FIRST/LAST before
// fetching table_rows, and stops fetching table_rows as soon as fn returns
// false.
func TestBitmapReverseOrderBySortsBeforeFetchingRows(t *testing.T) {
	tbl := bitmapItemsTable(t, 25, false)
	m := newBitmapMemTxn()

	rowsData := []struct {
		id     int64
		status string
		score  types.Value
	}{
		{1, "open", types.Int64Value(30)},
		{2, "open", types.Null()},
		{3, "open", types.Int64Value(10)},
		{4, "closed", types.Int64Value(5)},
		{5, "open", types.Int64Value(20)},
		{6, "open", types.Int64Value(10)},
	}
	rowKeys := map[int64][]byte{}
	for _, rd := range rowsData {
		r := encoded(t, tbl, makeItemValues(false, "", rd.id, types.StringValue(rd.status), rd.score, strArray(), types.Null(), types.Null()))
		if err := Apply(m, statement(t), &tbl, "VALUES", Change{New: r}); err != nil {
			t.Fatal(err)
		}
		rowKeys[rd.id] = r.key
	}

	whereOpen := &BitmapExpr{Kind: scanplan.BitmapEq, IndexID: 1, Source: namedSource("status"), Value: types.StringValue("open")}
	orderSrc := namedSource("score_order")
	rowSrc := namedSource("rows")

	for _, tc := range []struct {
		name       string
		desc       bool
		nullsFirst bool
		wantIDs    []int64
	}{
		{"ASC NULLS LAST", false, false, []int64{3, 6, 5, 1, 2}},
		{"ASC NULLS FIRST", false, true, []int64{2, 3, 6, 5, 1}},
		{"DESC NULLS FIRST", true, true, []int64{2, 1, 5, 3, 6}},
		{"DESC NULLS LAST", true, false, []int64{1, 5, 3, 6, 2}},
	} {
		m.resetCounters()
		var got []int64
		err := scanOrdered(m, statement(t), tbl, orderedScan{
			Where:     whereOpen,
			OrderBy:   []scanplan.OrderCol[catalog.ReadSource]{{Key: catalog.Key{Kind: catalog.IndexKeyKind, ID: 2}, Desc: tc.desc, NullsFirst: tc.nullsFirst, Source: orderSrc}},
			RowSource: rowSrc,
		}, func(row Row, _ int) (bool, error) {
			got = append(got, row.Values[0].AsInt64())
			return true, nil
		})
		if err != nil {
			t.Fatalf("%s: ScanBitmap: %v", tc.name, err)
		}
		if !slices.Equal(got, tc.wantIDs) {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.wantIDs)
		}
		// Verify 0x01 reverse reads were recorded under orderSrc.
		sawOrderSrc := false
		for _, src := range m.readSources {
			if src == orderSrc {
				sawOrderSrc = true
				break
			}
		}
		if !sawOrderSrc {
			t.Errorf("%s: 0x01 reads were not attributed to ORDER BY source", tc.name)
		}
	}

	// Early stop (LIMIT 2): must sort all 5 candidates by 0x01 and fetch ONLY 2 table_rows!
	m.resetCounters()
	var top2 []int64
	err := scanOrdered(m, statement(t), tbl, orderedScan{
		Where:     whereOpen,
		OrderBy:   []scanplan.OrderCol[catalog.ReadSource]{{Key: catalog.Key{Kind: catalog.IndexKeyKind, ID: 2}, Desc: true, NullsFirst: false, Source: orderSrc}},
		RowSource: rowSrc,
	}, func(row Row, _ int) (bool, error) {
		top2 = append(top2, row.Values[0].AsInt64())
		return len(top2) < 2, nil
	})
	if err != nil {
		t.Fatalf("LIMIT 2 ScanBitmap: %v", err)
	}
	if !slices.Equal(top2, []int64{1, 5}) {
		t.Fatalf("LIMIT 2 got %v, want [1, 5]", top2)
	}
	fetchedTableRows := 0
	for k, n := range m.lookupCounts {
		if kind, ok := keys.KindOf([]byte(k)); ok && kind == keys.TableRow {
			fetchedTableRows += n
		}
	}
	if fetchedTableRows != 2 {
		t.Fatalf("LIMIT 2 fetched %d table_rows, want 2 (must sort by 0x01 before fetching table_rows)", fetchedTableRows)
	}
}

// TestScanBitmapPageForwardBackwardTiesCutoffLookaheadOCC exhaustively tests
// key-order ScanBitmapPage:
//   - forward & backward pagination across all 4 (Desc, NullsFirst) combos,
//   - duplicate <col> values spanning multiple 4,096-bit chunks broken by PK,
//   - WHERE bitmap intersection,
//   - 1-entry PageLookahead without fetching table_row or counting lookahead bytes,
//   - scan-byte cutoff stopping cleanly and resuming without duplicates/gaps,
//   - page-scoped OCC read spans excluding values past the page.
func TestScanBitmapPageForwardBackwardTiesCutoffLookaheadOCC(t *testing.T) {
	tbl := bitmapItemsTable(t, 26, false)
	m := newBitmapMemTxn()

	// Insert rows spanning 2 chunks (row_id 1..40 and a row at row_id 4100 via
	// counter jump) with duplicate scores, NULLs, and two statuses ("open", "closed").
	type item struct {
		id     int64
		status string
		score  types.Value
	}
	rng := rand.New(rand.NewPCG(781, 42))
	scorePool := []types.Value{types.Null(), types.Int64Value(10), types.Int64Value(20), types.Int64Value(30)}
	var dataset []item
	// Insert 30 rows in chunk 0, then bump row_id_counter to 4096 so next 15 rows land in chunk 1!
	for i := int64(1); i <= 45; i++ {
		if i == 31 {
			ctrKey, _ := tablekey.RowIdCounterKey(26, keyspace.NoTenant())
			m.counters[string(ctrKey)] = 4096
		}
		pk := (i * 37) % 100 // scrambled PKs so row_id order != PK order!
		if pk == 0 {
			pk = 100 + i
		}
		// Ensure unique PK
		for slices.ContainsFunc(dataset, func(x item) bool { return x.id == pk }) {
			pk += 101
		}
		st := "open"
		if rng.IntN(3) == 0 {
			st = "closed"
		}
		sc := scorePool[rng.IntN(len(scorePool))]
		r := encoded(t, tbl, makeItemValues(false, "", pk, types.StringValue(st), sc, strArray(), types.Null(), types.StringValue("payload")))
		if err := Apply(m, statement(t), &tbl, "VALUES", Change{New: r}); err != nil {
			t.Fatal(err)
		}
		dataset = append(dataset, item{id: pk, status: st, score: sc})
	}

	sortDataset := func(items []item, desc, nullsFirst, pkDesc bool) []item {
		out := slices.Clone(items)
		slices.SortFunc(out, func(a, b item) int {
			if a.score.IsNull() || b.score.IsNull() {
				if a.score.IsNull() && b.score.IsNull() {
					c := cmp.Compare(a.id, b.id)
					if pkDesc {
						return -c
					}
					return c
				}
				if a.score.IsNull() {
					if nullsFirst {
						return -1
					}
					return 1
				}
				if nullsFirst {
					return 1
				}
				return -1
			}
			if c := cmp.Compare(a.score.AsInt64(), b.score.AsInt64()); c != 0 {
				if desc {
					return -c
				}
				return c
			}
			c := cmp.Compare(a.id, b.id)
			if pkDesc {
				return -c
			}
			return c
		})
		return out
	}

	whereOpen := &BitmapExpr{Kind: scanplan.BitmapEq, IndexID: 1, Source: namedSource("status"), Value: types.StringValue("open")}
	var openItems []item
	for _, x := range dataset {
		if x.status == "open" {
			openItems = append(openItems, x)
		}
	}

	for _, withWhere := range []bool{false, true} {
		base := dataset
		var where *BitmapExpr
		if withWhere {
			base = openItems
			where = whereOpen
		}
		for _, desc := range []bool{false, true} {
			for _, nullsFirst := range []bool{false, true} {
				pkDesc := desc
				want := sortDataset(base, desc, nullsFirst, pkDesc)
				wantIDs := make([]int64, len(want))
				for i, x := range want {
					wantIDs[i] = x.id
				}

				// 1. Walk forward page by page (pageSize = 4).
				const pageSize = 4
				var gotFwd []int64
				var boundary *BitmapPageBoundary
				for pageNum := 0; ; pageNum++ {
					var pageRows []Row
					res, err := ScanBitmapPage(m, statement(t), tbl, BitmapPageOptions{
						OrderIndexID: 2,
						Desc:         desc,
						NullsFirst:   nullsFirst,
						PKDesc:       pkDesc,
						Reverse:      false,
						Boundary:     boundary,
						Where:        where,
						OrderSource:  namedSource("score"),
						RowSource:    namedSource("rows"),
					}, func(row Row, _ int) (PageAction, error) {
						pageRows = append(pageRows, row)
						if len(pageRows) == pageSize {
							return PageLookahead, nil
						}
						return PageContinue, nil
					})
					if err != nil {
						t.Fatalf("where=%v desc=%v nf=%v fwd page %d: %v", withWhere, desc, nullsFirst, pageNum, err)
					}
					for _, r := range pageRows {
						gotFwd = append(gotFwd, r.Values[0].AsInt64())
					}
					if !res.HasMore {
						break
					}
					last := pageRows[len(pageRows)-1]
					boundary = &BitmapPageBoundary{
						OrderValue: last.Values[2],
						PKValues:   []types.Value{last.Values[0]},
						Inclusive:  false,
					}
				}
				if !slices.Equal(gotFwd, wantIDs) {
					t.Fatalf("where=%v desc=%v nf=%v forward pagination:\ngot  %v\nwant %v", withWhere, desc, nullsFirst, gotFwd, wantIDs)
				}

				// 2. Walk backward page by page starting from the end (Reverse: true).
				var gotRev []int64
				boundary = nil
				for pageNum := 0; ; pageNum++ {
					var pageRows []Row
					res, err := ScanBitmapPage(m, statement(t), tbl, BitmapPageOptions{
						OrderIndexID: 2,
						Desc:         desc,
						NullsFirst:   nullsFirst,
						PKDesc:       pkDesc,
						Reverse:      true,
						Boundary:     boundary,
						Where:        where,
						OrderSource:  namedSource("score"),
						RowSource:    namedSource("rows"),
					}, func(row Row, _ int) (PageAction, error) {
						pageRows = append(pageRows, row)
						if len(pageRows) == pageSize {
							return PageLookahead, nil
						}
						return PageContinue, nil
					})
					if err != nil {
						t.Fatalf("where=%v desc=%v nf=%v rev page %d: %v", withWhere, desc, nullsFirst, pageNum, err)
					}
					for _, r := range pageRows {
						gotRev = append(gotRev, r.Values[0].AsInt64())
					}
					if !res.HasMore {
						break
					}
					last := pageRows[len(pageRows)-1]
					boundary = &BitmapPageBoundary{
						OrderValue: last.Values[2],
						PKValues:   []types.Value{last.Values[0]},
						Inclusive:  false,
					}
				}
				slices.Reverse(gotRev)
				if !slices.Equal(gotRev, wantIDs) {
					t.Fatalf("where=%v desc=%v nf=%v backward pagination:\ngot  %v\nwant %v", withWhere, desc, nullsFirst, gotRev, wantIDs)
				}
			}
		}
	}

	// 3. Verify 1-entry PageLookahead does NOT fetch table_row for the lookahead entry
	//    and page-scoped OCC span excludes later values (score = 30, NULL).
	m.resetCounters()
	var firstTwo []Row
	resLA, err := ScanBitmapPage(m, statement(t), tbl, BitmapPageOptions{
		OrderIndexID: 2,
		Desc:         false,
		NullsFirst:   false,
		PKDesc:       false,
		OrderSource:  namedSource("score"),
		RowSource:    namedSource("rows"),
	}, func(row Row, _ int) (PageAction, error) {
		firstTwo = append(firstTwo, row)
		if len(firstTwo) == 2 {
			return PageLookahead, nil
		}
		return PageContinue, nil
	})
	if err != nil || !resLA.HasMore || resLA.CutOff {
		t.Fatalf("lookahead scan = HasMore:%v CutOff:%v err:%v", resLA.HasMore, resLA.CutOff, err)
	}
	tableRowLookups := 0
	for k, n := range m.lookupCounts {
		if kind, ok := keys.KindOf([]byte(k)); ok && kind == keys.TableRow {
			tableRowLookups += n
		}
	}
	if tableRowLookups != 2 {
		t.Fatalf("PageLookahead fetched %d table_rows for 2-row page, want 2 (must not fetch lookahead row)", tableRowLookups)
	}
	// Score 30 and NULL are strictly past score 10, so OCC reads must NOT overlap them.
	score30Chunk, _ := tablekey.BitmapForwardKey(26, 2, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(30)), 0)
	nullChunk, _ := tablekey.BitmapForwardKey(26, 2, keyspace.NoTenant(), tablekey.BitmapNull(), 0)
	score10Chunk, _ := tablekey.BitmapForwardKey(26, 2, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(10)), 0)
	if !m.readsOverlapKey(score10Chunk) {
		t.Fatal("page-scoped OCC reads do not cover walked score=10 chunk")
	}
	if m.readsOverlapKey(score30Chunk) {
		t.Fatal("page-scoped OCC reads leaked into untouched score=30 chunk")
	}
	if m.readsOverlapKey(nullChunk) {
		t.Fatal("page-scoped OCC reads leaked into untouched NULL chunk")
	}

	// 4. Verify scan-byte cutoff stops cleanly, processes at least 1 row even
	//    when ScanLimit is 1 byte, and resumes cleanly until completion.
	wantAll := sortDataset(openItems, false, false, false)
	wantAllIDs := make([]int64, len(wantAll))
	for i, x := range wantAll {
		wantAllIDs[i] = x.id
	}
	var gotCutoff []int64
	var boundary *BitmapPageBoundary
	cutoffs := 0
	for {
		var pageRows []Row
		res, err := ScanBitmapPage(m, statement(t), tbl, BitmapPageOptions{
			OrderIndexID: 2,
			Desc:         false,
			NullsFirst:   false,
			PKDesc:       false,
			Boundary:     boundary,
			Where:        whereOpen,
			OrderSource:  namedSource("score"),
			RowSource:    namedSource("rows"),
			ScanLimit:    150, // tiny limit forcing multiple cutoffs (first row always processed)
		}, func(row Row, _ int) (PageAction, error) {
			pageRows = append(pageRows, row)
			return PageContinue, nil
		})
		if err != nil {
			t.Fatalf("cutoff scan: %v", err)
		}
		for _, r := range pageRows {
			gotCutoff = append(gotCutoff, r.Values[0].AsInt64())
		}
		if res.CutOff {
			cutoffs++
		}
		if !res.HasMore {
			break
		}
		if res.LastScannedRow != nil {
			boundary = &BitmapPageBoundary{
				OrderValue: res.LastScannedRow[2],
				PKValues:   []types.Value{res.LastScannedRow[0]},
				Inclusive:  false,
			}
		} else {
			boundary = &BitmapPageBoundary{
				OrderValue:     res.LastScannedOrderValue,
				SkipOrderValue: true,
			}
		}
	}
	if cutoffs == 0 {
		t.Fatal("expected at least one scan-byte cutoff with ScanLimit=150")
	}
	if !slices.Equal(gotCutoff, wantAllIDs) {
		t.Fatalf("cutoff resume sequence:\ngot  %v\nwant %v", gotCutoff, wantAllIDs)
	}
}

// TestBitmapAccessWithRealTxnTx verifies end-to-end integration of access
// Apply + EvalBitmap + ScanBitmap + ScanBitmapPage over a real *txn.Tx
// (including uncommitted read-your-own-writes, TRUNCATE, and Recount()).
func TestBitmapAccessWithRealTxnTx(t *testing.T) {
	tbl := bitmapItemsTable(t, 27, false)
	snap := &accessTestSnap{values: map[string][]byte{}, lsn: 1, taken: time.Unix(0, 0)}
	lead := &accessTestLeader{counters: map[string]uint64{}}
	req := account.NewRequest(t.Context(), tenant.Key{}, account.User)
	tx := txn.New(snap, lead, req)
	defer func() { _ = tx.Close() }()
	acct, err := tx.BeginStatement(0)
	if err != nil {
		t.Fatal(err)
	}

	r1 := encoded(t, tbl, makeItemValues(false, "", 1, types.StringValue("a"), types.Int64Value(20), strArray("t1", "t2"), types.Null(), types.StringValue("one")))
	r2 := encoded(t, tbl, makeItemValues(false, "", 2, types.StringValue("b"), types.Int64Value(10), strArray("t2"), types.Null(), types.StringValue("two")))
	if err := Apply(tx, acct, &tbl, "VALUES", Change{New: r1, N: 0}, Change{New: r2, N: 1}); err != nil {
		t.Fatalf("Apply on real txn.Tx: %v", err)
	}
	if err := tx.Recount(); err != nil {
		t.Fatalf("Recount after INSERT: %v", err)
	}
	if saves := tx.Unsaved(); len(saves) != 0 {
		t.Fatalf("Unsaved() = %d after bitmap INSERT, want 0", len(saves))
	}

	// Read our own uncommitted bitmap writes via ScanBitmap with 0x01 ORDER BY!
	var got []int64
	err = scanOrdered(tx, acct, tbl, orderedScan{
		Where:     &BitmapExpr{Kind: scanplan.BitmapHas, IndexID: 3, Source: namedSource("tags"), Value: types.StringValue("t2")},
		OrderBy:   []scanplan.OrderCol[catalog.ReadSource]{{Key: catalog.Key{Kind: catalog.IndexKeyKind, ID: 2}, Desc: false, NullsFirst: false, Source: namedSource("score")}},
		RowSource: namedSource("rows"),
	}, func(row Row, _ int) (bool, error) {
		got = append(got, row.Values[0].AsInt64())
		return true, nil
	})
	if err != nil {
		t.Fatalf("ScanBitmap on real txn.Tx: %v", err)
	}
	if !slices.Equal(got, []int64{2, 1}) {
		t.Fatalf("uncommitted ScanBitmap got %v, want [2, 1]", got)
	}

	// CommitRequest() contains sorted BitmapEdits and RowIdCounter mark.
	creq, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request() = %v, %v", failure, err)
	}
	if len(creq.BitmapEdits) == 0 {
		t.Fatal("Request().BitmapEdits is empty")
	}
	if err := tx.Recount(); err != nil {
		t.Fatalf("Recount at end: %v", err)
	}
}

type accessTestSnap struct {
	values map[string][]byte
	lsn    logentry.LSN
	taken  time.Time
}

func (*accessTestSnap) Columnar() (txn.ColumnarReader, bool) { return nil, false }

func (s *accessTestSnap) Get(key []byte) ([]byte, bool, error) {
	v, ok := s.values[string(key)]
	return bytes.Clone(v), ok, nil
}
func (s *accessTestSnap) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	for _, k := range slices.Sorted(maps.Keys(s.values)) {
		if k < string(lower) || (upper != nil && k >= string(upper)) {
			continue
		}
		if err := fn([]byte(k), bytes.Clone(s.values[k])); err != nil {
			return err
		}
	}
	return nil
}
func (s *accessTestSnap) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	ks := slices.Sorted(maps.Keys(s.values))
	for i := len(ks) - 1; i >= 0; i-- {
		k := ks[i]
		if k < string(lower) || (upper != nil && k >= string(upper)) {
			continue
		}
		if err := fn([]byte(k), bytes.Clone(s.values[k])); err != nil {
			return err
		}
	}
	return nil
}
func (s *accessTestSnap) LSN() logentry.LSN                   { return s.lsn }
func (s *accessTestSnap) Taken() time.Time                    { return s.taken }
func (s *accessTestSnap) Catalog() *catalog.Version           { return catalog.NewVersions().Take(0) }
func (s *accessTestSnap) Check() error                        { return nil }
func (s *accessTestSnap) Cursor() (cursor.RangeCursor, error) { return accessTestCursor{s}, nil }
func (s *accessTestSnap) StreamEvent(logentry.StreamID, uint64) ([]byte, error) {
	return nil, errors.New("the snapshot of the test holds no event")
}

func (s *accessTestSnap) Close() error { return nil }

type accessTestCursor struct{ s *accessTestSnap }

func (c accessTestCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.s.Scan(lower, upper, fn)
}
func (c accessTestCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.s.ScanReverse(lower, upper, fn)
}
func (c accessTestCursor) Close() error { return nil }

type accessTestLeader struct{ counters map[string]uint64 }

func (l *accessTestLeader) NewObjectID() (uint64, error) { return 1, nil }
func (l *accessTestLeader) TakeNumber(_ context.Context, m commitrequest.Mark, limit, _ uint64, _ logentry.LSN) (uint64, error) {
	cur := l.counters[string(m.Key)]
	if cur >= limit {
		return 0, nil
	}
	cur++
	l.counters[string(m.Key)] = cur
	return cur, nil
}
func (l *accessTestLeader) RaiseCounter(_ context.Context, m commitrequest.Mark, _, n uint64) error {
	if n > l.counters[string(m.Key)] {
		l.counters[string(m.Key)] = n
	}
	return nil
}

// Multi-hop pull-back through a 0-bitmap intermediate table whose link matches
// its PK prefix decodes intermediate PKs directly from table_row keys without
// querying row_id_map.
func TestMultiHopPullBackThroughZeroBitmapIntermediate(t *testing.T) {
	i64 := types.Of(types.Int64)
	str := types.Of(types.String)

	// projects(id PK, status, INDEX(status))
	projectsDef := catalog.NewTable(501)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "status", Type: str}} {
		if _, err := projectsDef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := projectsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	statusIdx, err := projectsDef.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}

	// milestones(project_id, milestone_no, PK(project_id, milestone_no)) -- 0 bitmap indexes!
	milestonesDef := catalog.NewTable(502)
	for _, c := range []catalog.Column{{Name: "project_id", Type: i64}, {Name: "milestone_no", Type: i64}} {
		if _, err := milestonesDef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := milestonesDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}

	// tasks(id PK, project_id, milestone_no, INDEX(project_id), INDEX(milestone_no))
	tasksDef := catalog.NewTable(503)
	for _, c := range []catalog.Column{
		{Name: "id", Type: i64},
		{Name: "project_id", Type: i64},
		{Name: "milestone_no", Type: i64},
	} {
		if _, err := tasksDef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tasksDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	projIdx, err := tasksDef.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	msIdx, err := tasksDef.AddIndex(3)
	if err != nil {
		t.Fatal(err)
	}

	projects := Table{TableRef: catalog.TableRef{Def: projectsDef}}
	milestones := Table{TableRef: catalog.TableRef{Def: milestonesDef}}
	tasks := Table{TableRef: catalog.TableRef{Def: tasksDef}}

	tx := newBitmapMemTxn()
	acct := statement(t)
	for _, r := range [][]types.Value{
		{types.Int64Value(10), types.StringValue("ACTIVE")},
		{types.Int64Value(20), types.StringValue("CLOSED")},
	} {
		if err := Apply(tx, acct, &projects, "VALUES", Change{New: encoded(t, projects, r)}); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range [][]types.Value{
		{types.Int64Value(10), types.Int64Value(1)},
		{types.Int64Value(10), types.Int64Value(2)},
		{types.Int64Value(20), types.Int64Value(1)},
	} {
		if err := Apply(tx, acct, &milestones, "VALUES", Change{New: encoded(t, milestones, r)}); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range [][]types.Value{
		{types.Int64Value(1), types.Int64Value(10), types.Int64Value(1)},
		{types.Int64Value(2), types.Int64Value(10), types.Int64Value(2)},
		{types.Int64Value(3), types.Int64Value(20), types.Int64Value(1)},
	} {
		if err := Apply(tx, acct, &tasks, "VALUES", Change{New: encoded(t, tasks, r)}); err != nil {
			t.Fatal(err)
		}
	}

	linkPred := BitmapLinkExpr{
		Hops: []scanplan.LinkHop[Table, catalog.ReadSource]{
			{
				Origin: tasks,
				Target: milestones,
				Cols: []scanplan.LinkCol[catalog.ReadSource]{
					{ColPos: 1, Key: catalog.Key{Kind: catalog.IndexKeyKind, ID: uint32(projIdx)}},
					{ColPos: 2, Key: catalog.Key{Kind: catalog.IndexKeyKind, ID: uint32(msIdx)}},
				},
			},
			{
				Link:     catalog.Link{Columns: []catalog.ColumnID{1}},
				Origin:   milestones,
				Target:   projects,
				PKPrefix: true,
				Cols:     []scanplan.LinkCol[catalog.ReadSource]{{ColPos: 0}},
			},
		},
		TargetExpr: &BitmapExpr{
			Kind:    scanplan.BitmapEq,
			IndexID: uint32(statusIdx),
			Value:   types.StringValue("ACTIVE"),
		},
	}

	// 1. Direct EvalBitmap (evalLink pull-back path).
	res, err := EvalBitmap(tx, acct, tasks, &BitmapExpr{Kind: scanplan.BitmapLink, Link: &linkPred})
	if err != nil {
		t.Fatalf("EvalBitmap: %v", err)
	}
	defer res.Release()
	if got := res.Rows.Cardinality(); got != 2 {
		t.Fatalf("EvalBitmap cardinality = %d, want 2", got)
	}

	// 2. ScanBitmap with adaptive LazyLinks (pullBackChainFromTarget path).
	var gotIDs []int64
	err = ScanBitmap(tx, acct, tasks, BitmapScanOptions{
		LazyLinks: []AdaptiveLinkPred{{Link: linkPred}},
	}, func(row Row, _ int) (bool, error) {
		gotIDs = append(gotIDs, row.Values[0].AsInt64())
		return true, nil
	})
	if err != nil {
		t.Fatalf("ScanBitmap: %v", err)
	}
	slices.Sort(gotIDs)
	if want := []int64{1, 2}; !slices.Equal(gotIDs, want) {
		t.Fatalf("ScanBitmap idList = %v, want %v", gotIDs, want)
	}
}

// Verifies exact per-page byte accounting without double-counting 0-bitmap
// table_row bytes, without charging lookahead probeBytes into ScannedBytes,
// and without looking up table_row on rejected lazyProbes rows when
// ScanLimit <= 0.
func TestScanPageByteAccountingAndNoLookupOnNoLimit(t *testing.T) {
	i64 := types.Of(types.Int64)
	str := types.Of(types.String)

	t.Run("ZeroBitmapCrossLinkNoDoubleCount", func(t *testing.T) {
		projectsDef := catalog.NewTable(511)
		for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "name", Type: str}} {
			if _, err := projectsDef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := projectsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		nameIdx, err := projectsDef.AddIndex(2)
		if err != nil {
			t.Fatal(err)
		}

		// 0-bitmap table with large payload rows (~1020 bytes each).
		milestonesDef := catalog.NewTable(512)
		for _, c := range []catalog.Column{
			{Name: "project_id", Type: i64},
			{Name: "milestone_no", Type: i64},
			{Name: "payload", Type: str},
		} {
			if _, err := milestonesDef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := milestonesDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
			t.Fatal(err)
		}

		projects := Table{TableRef: catalog.TableRef{Def: projectsDef}}
		milestones := Table{TableRef: catalog.TableRef{Def: milestonesDef}}
		tx := newBitmapMemTxn()
		acct := statement(t)

		if err := Apply(tx, acct, &projects, "VALUES", Change{New: encoded(t, projects, []types.Value{types.Int64Value(1), types.StringValue("Alpha")})}); err != nil {
			t.Fatal(err)
		}
		payload := strings.Repeat("x", 1000)
		for _, no := range []int64{1, 2} {
			if err := Apply(tx, acct, &milestones, "VALUES", Change{New: encoded(t, milestones, []types.Value{types.Int64Value(1), types.Int64Value(no), types.StringValue(payload)})}); err != nil {
				t.Fatal(err)
			}
		}

		opts := CrossLinkPageOptions{
			Hop: scanplan.LinkHop[Table, catalog.ReadSource]{
				Link:     catalog.Link{Columns: []catalog.ColumnID{1}},
				Origin:   milestones,
				Target:   projects,
				PKPrefix: true,
				Cols:     []scanplan.LinkCol[catalog.ReadSource]{{ColPos: 0}},
			},
			OrderIndexID: uint32(nameIdx),
			ScanLimit:    2600,
		}
		var emitted int
		res, err := ScanCrossLinkPage(tx, acct, milestones, opts, func(_ Row, _ types.Value, _ int) (PageAction, error) {
			emitted++
			return PageContinue, nil
		})
		if err != nil {
			t.Fatalf("ScanCrossLinkPage: %v", err)
		}
		// Two ~1020-byte rows must fit comfortably inside ScanLimit=2600 (~2100 B total, NOT ~4100 B).
		if emitted != 2 || res.CutOff {
			t.Fatalf("emitted=%d CutOff=%v ScannedBytes=%d, want emitted=2 CutOff=false (<2600 B)", emitted, res.CutOff, res.ScannedBytes)
		}
		if res.ScannedBytes >= 2600 {
			t.Fatalf("ScannedBytes=%d, expected < 2600 (no double-counting)", res.ScannedBytes)
		}
	})

	t.Run("LazyProbesLookaheadAndNoLimitSkipLookup", func(t *testing.T) {
		targetsDef := catalog.NewTable(513)
		for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "flag", Type: i64}} {
			if _, err := targetsDef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := targetsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		flagIdx, err := targetsDef.AddIndex(2)
		if err != nil {
			t.Fatal(err)
		}

		itemsDef := catalog.NewTable(514)
		for _, c := range []catalog.Column{
			{Name: "id", Type: i64},
			{Name: "target_id", Type: i64},
			{Name: "grp", Type: i64},
		} {
			if _, err := itemsDef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := itemsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		tidIdx, err := itemsDef.AddIndex(2)
		if err != nil {
			t.Fatal(err)
		}
		grpIdx, err := itemsDef.AddIndex(3)
		if err != nil {
			t.Fatal(err)
		}

		targets := Table{TableRef: catalog.TableRef{Def: targetsDef}}
		items := Table{TableRef: catalog.TableRef{Def: itemsDef}}
		tx := newBitmapMemTxn()
		acct := statement(t)

		// Seed 1030 matching targets (flag=1) so lazyProbes triggers (|B_target| > 1024),
		// plus 1 non-matching target (2000, flag=0).
		for i := int64(1); i <= 1030; i++ {
			if err := Apply(tx, acct, &targets, "VALUES", Change{New: encoded(t, targets, []types.Value{types.Int64Value(i), types.Int64Value(1)})}); err != nil {
				t.Fatal(err)
			}
		}
		if err := Apply(tx, acct, &targets, "VALUES", Change{New: encoded(t, targets, []types.Value{types.Int64Value(2000), types.Int64Value(0)})}); err != nil {
			t.Fatal(err)
		}
		// grp=1 has 3 rejected items (target 2000), 2 matched items (targets 1, 2),
		// and 2 more rejected items after them.
		for _, r := range [][]types.Value{
			{types.Int64Value(1), types.Int64Value(2000), types.Int64Value(1)},
			{types.Int64Value(2), types.Int64Value(2000), types.Int64Value(1)},
			{types.Int64Value(3), types.Int64Value(2000), types.Int64Value(1)},
			{types.Int64Value(4), types.Int64Value(1), types.Int64Value(1)},
			{types.Int64Value(5), types.Int64Value(2), types.Int64Value(1)},
			{types.Int64Value(6), types.Int64Value(2000), types.Int64Value(1)},
			{types.Int64Value(7), types.Int64Value(2000), types.Int64Value(1)},
		} {
			if err := Apply(tx, acct, &items, "VALUES", Change{New: encoded(t, items, r)}); err != nil {
				t.Fatal(err)
			}
		}

		lazy := []AdaptiveLinkPred{{
			Link: BitmapLinkExpr{
				Hops: []scanplan.LinkHop[Table, catalog.ReadSource]{{
					Origin: items,
					Target: targets,
					Cols:   []scanplan.LinkCol[catalog.ReadSource]{{ColPos: 1, Key: catalog.Key{Kind: catalog.IndexKeyKind, ID: uint32(tidIdx)}}},
				}},
				TargetExpr: &BitmapExpr{
					Kind:    scanplan.BitmapEq,
					IndexID: uint32(flagIdx),
					Value:   types.Int64Value(1),
				},
			},
		}}

		// Non-paginated (ScanLimit = PageScanNoLimit): rejected items must not trigger table_row lookups.
		tx.resetCounters()
		var gotIDs []int64
		_, err = ScanBitmapPage(tx, acct, items, BitmapPageOptions{
			OrderIndexID: uint32(grpIdx),
			LazyLinks:    lazy,
			ScanLimit:    PageScanNoLimit,
		}, func(row Row, _ int) (PageAction, error) {
			gotIDs = append(gotIDs, row.Values[0].AsInt64())
			return PageContinue, nil
		})
		if err != nil {
			t.Fatalf("ScanBitmapPage no-limit: %v", err)
		}
		if want := []int64{4, 5}; !slices.Equal(gotIDs, want) {
			t.Fatalf("gotIDs = %v, want %v", gotIDs, want)
		}
		tableRowLookups := 0
		for k, cnt := range tx.lookupCounts {
			if kind, ok := keys.KindOf([]byte(k)); ok && kind == keys.TableRow {
				tableRowLookups += cnt
			}
		}
		if tableRowLookups != 2 {
			t.Fatalf("table_row lookups = %d, want 2 (only matched items, not rejected items)", tableRowLookups)
		}

		// Paginated lookahead: probeBytes from the lookahead row must not be charged into ScannedBytes.
		res1, err := ScanBitmapPage(tx, acct, items, BitmapPageOptions{
			OrderIndexID: uint32(grpIdx),
			LazyLinks:    lazy,
			ScanLimit:    64 << 20,
		}, func(_ Row, _ int) (PageAction, error) {
			return PageLookahead, nil
		})
		if err != nil {
			t.Fatalf("ScanBitmapPage lookahead: %v", err)
		}
		resStop, err := ScanBitmapPage(tx, acct, items, BitmapPageOptions{
			OrderIndexID: uint32(grpIdx),
			LazyLinks:    lazy,
			ScanLimit:    64 << 20,
		}, func(_ Row, _ int) (PageAction, error) {
			return PageStop, nil
		})
		if err != nil {
			t.Fatalf("ScanBitmapPage stop: %v", err)
		}
		if !res1.HasMore {
			t.Fatalf("expected HasMore=true on lookahead")
		}
		if res1.ScannedBytes != resStop.ScannedBytes {
			t.Fatalf("lookahead ScannedBytes=%d != stop ScannedBytes=%d (lookahead probeBytes leaked into ScannedBytes)", res1.ScannedBytes, resStop.ScannedBytes)
		}

		// A lookahead after the last item that passes the probes finds no
		// more: the items after it fail the probes.
		var passed int
		resLast, err := ScanBitmapPage(tx, acct, items, BitmapPageOptions{
			OrderIndexID: uint32(grpIdx),
			LazyLinks:    lazy,
			ScanLimit:    64 << 20,
		}, func(_ Row, _ int) (PageAction, error) {
			if passed++; passed == 2 {
				return PageLookahead, nil
			}
			return PageContinue, nil
		})
		if err != nil {
			t.Fatalf("ScanBitmapPage lookahead after the last item: %v", err)
		}
		if resLast.HasMore {
			t.Fatalf("HasMore=true after the last item that passes the probes, want false")
		}
	})
}

func (m *bitmapMemTxn) RecordReadReverseBitmap(src catalog.ReadSource, _ ids.ObjectID, _ ids.IndexID, _ keyspace.Tenant, rows *bitmap.RoaringBitmap) error {
	m.readSources = append(m.readSources, src)
	m.reverseRows += rows.Cardinality()
	return nil
}

// rangeCursor is the ReadCursor of a test transaction: its reads are the
// LookupRange reads of the transaction.
type rangeCursor struct {
	tx interface {
		LookupRange(lower, upper []byte, fn func(key, value []byte) error) error
		LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error
	}
}

func (c rangeCursor) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.tx.LookupRange(lower, upper, fn)
}

func (c rangeCursor) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.tx.LookupRangeReverse(lower, upper, fn)
}

func (rangeCursor) Close() error { return nil }

func (m *bitmapMemTxn) Cursor() (txn.ReadCursor, error) { return rangeCursor{m}, nil }

func (*bitmapMemTxn) RemainingReadRecord() int64 { return account.ReadRecordMax }
