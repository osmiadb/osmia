package rowwrite

import (
	"bytes"
	"maps"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// bitmapItemsTable builds a single-column bitmap-indexed table:
// id (INT64 PK), status (Nullable(STRING) INDEX 1), score (Nullable(INT64) INDEX 2),
// tags (Nullable(Array(STRING)) INDEX 3), parent (Nullable(REF -> parents) REFKEY 4),
// note (Nullable(STRING), unindexed).
func bitmapItemsTable(t *testing.T, id catalog.ObjectID, tenanted bool) codec.Table {
	t.Helper()
	var cols []catalog.Column
	var tenantCol catalog.ColumnID
	var tenantType ids.TenantTypeID
	var nextID catalog.ColumnID = 1
	if tenanted {
		tenantCol, tenantType = nextID, typestest.TenantTypeID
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
	tbl := codec.Table{TableRef: catalog.TableRef{Def: def, Name: "public.items"}}
	if tenanted {
		tbl.Tenant = tenantID(t, "t1")
	}
	return codec.Prepare(tbl.TableRef)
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
	if err := Apply(m, statement(t), &tbl, "VALUES", Change{New: opt.Some(CheckedRow{row: *row, valid: true})}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(m.keys) != 1 {
		t.Fatalf("unindexed SHARED table wrote %d keys, want 1 (table_row only)", len(m.keys))
	}
	if len(m.counters) != 0 {
		t.Fatalf("unindexed SHARED table allocated %d row ID counters, want 0", len(m.counters))
	}
	if val := m.keys[string(row.Key())]; !bytes.Equal(val, row.Value()) {
		t.Fatalf("unindexed SHARED table_row = %x, want the row without a row ID %x", val, row.Value())
	}
}

// rowIDState returns the row ID of each row of tbl in m, by its key, and
// fails the test unless the row_id_map of tbl in m maps each of those row
// IDs, and no other, to the primary key of its row.
func rowIDState(t *testing.T, m *bitmapMemTxn, tbl codec.Table) map[string]uint64 {
	t.Helper()
	idList := map[string]uint64{}
	want := map[string]string{}
	rows := tablekey.TableRowGroupSpan(tbl.Def.ID)
	idMap := tablekey.RowIdMapGroupSpan(tbl.Def.ID)
	got := map[string]string{}
	for k, v := range m.keys {
		switch {
		case rows.Contains([]byte(k)):
			st, err := tbl.DecodeStored([]byte(k), v)
			if err != nil {
				t.Fatal(err)
			}
			id := st.RowID()
			if id == 0 {
				t.Fatalf("the row %x has no row ID", k)
			}
			idList[k] = uint64(id)
			_, kt, pk, err := tablekey.DecodeTableRowPrefix([]byte(k), tbl.Def.TenantTypeID())
			if err != nil {
				t.Fatal(err)
			}
			mapKey, err := tablekey.RowIdMapKey(tbl.Def.ID, kt, id)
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
		tbl  codec.Table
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
		if catalog.HasMaintenanceBitmapIndexes(tbl.Def) || !catalog.HasRowIDs(tbl.Def) {
			t.Fatalf("%s: the table has bitmap indexes or no row IDs", c.name)
		}
		m := newBitmapMemTxn()
		apply := func(what dberr.ConstMsg, changes ...Change) {
			t.Helper()
			if err := Apply(m, statement(t), &tbl, what, changes...); err != nil {
				t.Fatalf("%s: %s: %v", c.name, what, err)
			}
		}
		idOf := func(id int64) uint64 {
			t.Helper()
			return rowIDState(t, m, tbl)[string(encoded(t, tbl, c.row(id, "")).Key())]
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
		apply("INSERT", Change{New: checked(t, tbl, c.row(1, "a"))}, Change{New: checked(t, tbl, c.row(2, "b")), N: 1})
		wantIDs("after INSERT", map[int64]uint64{1: 1, 2: 2})

		m.resetCounters()
		apply("UPDATE", Change{Old: opt.Some(storedRow(t, m, tbl, c.row(1, "a"))), New: checked(t, tbl, c.row(1, "c"))})
		wantIDs("after UPDATE", map[int64]uint64{1: 1, 2: 2})
		mapSpan := tablekey.RowIdMapGroupSpan(tbl.Def.ID)
		for k := range m.puts {
			if mapSpan.Contains([]byte(k)) {
				t.Errorf("%s: an UPDATE that keeps the primary key writes the row_id_map entry %x", c.name, k)
			}
		}

		apply("DELETE", Change{Old: opt.Some(storedRow(t, m, tbl, c.row(2, "b")))})
		wantIDs("after DELETE", map[int64]uint64{1: 1})
		apply("INSERT", Change{New: checked(t, tbl, c.row(2, "d"))})
		wantIDs("after INSERT again", map[int64]uint64{1: 1, 2: 3})

		if err := TruncateTable(m, tbl); err != nil {
			t.Fatalf("%s: TRUNCATE TABLE: %v", c.name, err)
		}
		wantIDs("after TRUNCATE TABLE", nil)
		apply("INSERT", Change{New: checked(t, tbl, c.row(1, "e"))})
		wantIDs("after TRUNCATE TABLE and INSERT", map[int64]uint64{1: 4})

		if !tbl.Def.HasTenant() {
			continue
		}
		spans, err := purgeTenantSpans([]*catalog.Table{tbl.Def}, tbl.Tenant)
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
		apply("INSERT", Change{New: checked(t, tbl, c.row(1, "f"))})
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
	row := func(id int64) opt.Val[CheckedRow] {
		return checked(t, tbl, []types.Value{types.Int64Value(id), types.StringValue("o"), types.Int64Value(0), types.BoolValue(true), types.Null()})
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
// after the 32 MiB row-size check, DecodeRow projection, DecodeRowWithID,
// and rejection of invalid tag 0 prefixes.
func TestBitmapRowIDPrefixAnd32MiBLimit(t *testing.T) {
	const rowMaxBytes = 32 << 20
	tbl := bitmapItemsTable(t, 21, false)
	m := newBitmapMemTxn()

	// Build a row whose user-column encoding is at the exact 32 MiB limit:
	// Encode succeeds, and Apply still prepends [0x00, uvarint(row_id)]
	// after the user-column limit check.
	baseRow := encoded(t, tbl, makeItemValues(false, "", 1, types.StringValue("open"), types.Int64Value(10), strArray("a"), types.Null(), types.StringValue("")))
	emptyNoteLen := len(baseRow.Value())
	// Account for uvarint header growth when note grows from 0 to ~32 MiB (header grows from 1 byte to 4 bytes).
	padLen := rowMaxBytes - emptyNoteLen - 3
	maxRow := encoded(t, tbl, makeItemValues(false, "", 1, types.StringValue("open"), types.Int64Value(10), strArray("a"), types.Null(), types.StringValue(strings.Repeat("x", padLen))))
	if got := rowvalue.CountedValueSize(maxRow.Value()); got != rowMaxBytes {
		t.Fatalf("maxRow counted user value = %d bytes, want %d", got, rowMaxBytes)
	}
	if err := Apply(m, statement(t), &tbl, "VALUES", Change{New: opt.Some(CheckedRow{row: *maxRow, valid: true})}); err != nil {
		t.Fatalf("Apply at exact 32 MiB user row: %v", err)
	}
	stored := m.keys[string(maxRow.Key())]
	wantStoredLen := len(maxRow.Value()) + 2
	if len(stored) != wantStoredLen || stored[0] != 0x00 || stored[1] != 1 {
		t.Fatalf("stored value len=%d prefix=%x, want len=%d prefix=0001", len(stored), stored[:min(4, len(stored))], wantStoredLen)
	}
	stMax, err := tbl.DecodeStored(maxRow.Key(), stored)
	if err != nil {
		t.Fatalf("DecodeStored = %v", err)
	}
	kvMax, err := stMax.Row(tableWriterLookup{w: m}, codec.Every())
	if err != nil || kvMax.RowID() != 1 || len(kvMax.Values()[5].AsString()) != padLen {
		t.Fatalf("Row = rid=%d noteLen=%d err=%v", kvMax.RowID(), len(kvMax.Values()[5].AsString()), err)
	}
	kvProj, err := stMax.Row(nil, codec.NewNeed(len(tbl.Def.Columns)).Value(1).Build())
	if err != nil || !types.Equal(kvProj.Values()[1], types.StringValue("open")) {
		t.Fatalf("projected Row = %v, %v", kvProj.Values()[1], err)
	}

	small := encoded(t, tbl, makeItemValues(false, "", 2, types.StringValue("closed"), types.Int64Value(20), strArray(), types.Null(), types.StringValue("hi")))

	// Invalid tag-0 prefixes are rejected.
	for name, bad := range map[string][]byte{
		"zero row_id":         append([]byte{0x00, 0x00}, small.Value()...),
		"non-shortest row_id": append([]byte{0x00, 0x81, 0x00}, small.Value()...),
		"truncated row_id":    []byte{0x00, 0x80},
	} {
		if _, err := tbl.DecodeStored(small.Key(), bad); err == nil {
			t.Errorf("DecodeStored accepted %s", name)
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
	if err := Apply(m, statement(t), &tbl, "VALUES", Change{New: opt.Some(CheckedRow{row: *r1, valid: true}), N: 0}, Change{New: opt.Some(CheckedRow{row: *r2, valid: true}), N: 1}); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	kv1 := storedRow(t, m, tbl, r1.Values)
	kv2 := storedRow(t, m, tbl, r2.Values)
	if kv1.RowID() != 1 || kv2.RowID() != 2 {
		t.Fatalf("row IDs = (%d, %d), want (1, 2)", kv1.RowID(), kv2.RowID())
	}

	// Verify ARRAY[] wrote 0x01 with count 0 and NO 0x00 bit.
	rev2Key, _ := tablekey.BitmapReverseKey(22, 3, kt, kv2.RowID())
	rev2Val, ok := m.keys[string(rev2Key)]
	if !ok {
		t.Fatal("ARRAY[] missing 0x01 reverse entry")
	}
	elems2, err := tablekey.DecodeBitmapReverseArrayEncoded(rev2Val)
	if err != nil || len(elems2) != 0 {
		t.Fatalf("ARRAY[] 0x01 decoded = %v, %v, want empty", elems2, err)
	}
	tagsFwdSpan, _ := tablekey.BitmapForwardSpan(22, 3, kt)
	_ = m.Scan(nil, tagsFwdSpan.Start, tagsFwdSpan.End, func(_, val []byte) error {
		ch, err := bitmap.DecodeChunk(val)
		if err != nil {
			t.Fatal(err)
		}
		if ch.Contains(tablekey.BitmapChunkOffset(kv2.RowID())) {
			t.Fatal("ARRAY[] row unexpectedly set a 0x00 bit")
		}
		return nil
	})

	// 2. UPDATE changing only unindexed 'note' and 'tags' (adding "c", removing "a", keeping "b"):
	// status (1), score (2), parent (4), and row_id_map must NOT be written at all!
	m.resetCounters()
	r1Upd := encoded(t, tbl, makeItemValues(true, "t1", 10, types.StringValue("open"), types.Int64Value(100), strArray("b", "c"), types.Int64Value(500), types.StringValue("n1-updated")))
	if err := Apply(m, statement(t), &tbl, "UPDATE", Change{Old: opt.Some(kv1), New: opt.Some(CheckedRow{row: *r1Upd, valid: true}), N: 0}); err != nil {
		t.Fatalf("UPDATE same PK: %v", err)
	}
	kv1Upd := storedRow(t, m, tbl, r1Upd.Values)
	if kv1Upd.RowID() != kv1.RowID() {
		t.Fatalf("UPDATE changed rowID from %d to %d", kv1.RowID(), kv1Upd.RowID())
	}
	map1Key, _ := tablekey.RowIdMapKey(22, kt, kv1.RowID())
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
	if err := Apply(m, statement(t), &tbl, "UPDATE", Change{Old: opt.Some(kv1Upd), New: opt.Some(CheckedRow{row: *r1Moved, valid: true}), N: 0}); err != nil {
		t.Fatalf("UPDATE PK move: %v", err)
	}
	kv1Moved := storedRow(t, m, tbl, r1Moved.Values)
	if kv1Moved.RowID() != kv1.RowID() {
		t.Fatalf("PK-moving UPDATE changed rowID from %d to %d", kv1.RowID(), kv1Moved.RowID())
	}
	if m.puts[string(map1Key)] != 1 {
		t.Fatalf("PK-moving UPDATE puts on row_id_map = %d, want 1", m.puts[string(map1Key)])
	}
	_, _, wantPK, _ := tablekey.DecodeTableRowPrefix(r1Moved.Key(), typestest.TenantTypeID)
	if !bytes.Equal(m.keys[string(map1Key)], wantPK) {
		t.Fatalf("row_id_map = %x, want %x", m.keys[string(map1Key)], wantPK)
	}

	// 4. Incoming LINK check rejects parent delete while r1Moved points to parent 500.
	parentTbl := codec.Table{TableRef: catalog.TableRef{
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
	if err := Apply(m, statement(t), &parentTbl, "VALUES", Change{New: opt.Some(CheckedRow{row: *pRow, valid: true})}); err != nil {
		t.Fatal(err)
	}
	pKV := storedRow(t, m, parentTbl, pRow.Values)
	err = Apply(m, statement(t), &parentTbl, "DELETE", Change{Old: opt.Some(pKV)})
	wantReason(t, "parent DELETE with the LINK index bitmap", err, reasons.DependentsExist)

	// 5. DELETE removes table_row, row_id_map, 0x01, clears 0x00, and allows parent delete.
	if err := Apply(m, statement(t), &tbl, "DELETE", Change{Old: opt.Some(kv1Moved)}); err != nil {
		t.Fatalf("DELETE: %v", err)
	}
	if _, exists := m.keys[string(map1Key)]; exists {
		t.Fatal("DELETE left row_id_map behind")
	}
	rev1Status, _ := tablekey.BitmapReverseKey(22, 1, kt, kv1Moved.RowID())
	if _, exists := m.keys[string(rev1Status)]; exists {
		t.Fatal("DELETE left 0x01 reverse entry behind")
	}
	if err := Apply(m, statement(t), &parentTbl, "DELETE", Change{Old: opt.Some(pKV)}); err != nil {
		t.Fatalf("parent DELETE after child DELETE failed: %v", err)
	}

	// 6. TRUNCATE deletes row_id_map and preserves row_id_counter so next INSERT never reuses 1 or 2.
	if err := truncateTenant(m, tbl, tenantID(t, "t1")); err != nil {
		t.Fatalf("truncateTenant: %v", err)
	}
	r3 := encoded(t, tbl, makeItemValues(true, "t1", 30, types.StringValue("new"), types.Int64Value(1), strArray("z"), types.Null(), types.Null()))
	if err := Apply(m, statement(t), &tbl, "VALUES", Change{New: opt.Some(CheckedRow{row: *r3, valid: true})}); err != nil {
		t.Fatalf("post-TRUNCATE INSERT: %v", err)
	}
	kv3 := storedRow(t, m, tbl, r3.Values)
	if kv3.RowID() != 3 {
		t.Fatalf("post-TRUNCATE rowID = %d, want 3 (must not reuse 1 or 2)", kv3.RowID())
	}

	// 7. 4 KiB index entry key limit (INVALID_VALUE) on exact boundary (4096 ok, 4097 fails),
	// counted with the chunk of the largest row ID whatever the row ID of the row.
	probeFwd, _ := tablekey.BitmapForwardKey(22, 1, kt, tablekey.BitmapOf(tablekey.String("")), lastBitmapChunk)
	maxStrLen := codec.KeyMaxBytes - len(probeFwd)
	rFit := encoded(t, tbl, makeItemValues(true, "t1", 40, types.StringValue(strings.Repeat("a", maxStrLen)), types.Int64Value(1), strArray(), types.Null(), types.Null()))
	if err := Apply(m, statement(t), &tbl, "VALUES", Change{New: opt.Some(CheckedRow{row: *rFit, valid: true})}); err != nil {
		t.Fatalf("4 KiB exact index key failed: %v", err)
	}
	rOver := encoded(t, tbl, makeItemValues(true, "t1", 41, types.StringValue(strings.Repeat("a", maxStrLen+1)), types.Int64Value(1), strArray(), types.Null(), types.Null()))
	err = Apply(m, statement(t), &tbl, "VALUES", Change{New: opt.Some(CheckedRow{row: *rOver, valid: true})})
	wantReason(t, "4 KiB + 1 index key", err, reasons.InvalidValue)

	// 8. entry_kept_on_update defect leaves stale 0x00 bit when enabled (osmiatest build).
	if testport.Enabled {
		testport.SetDefect(defectEntryKeptOnUpdate, true)
		defer testport.SetDefect(defectEntryKeptOnUpdate, false)
		r3Upd := encoded(t, tbl, makeItemValues(true, "t1", 30, types.StringValue("changed"), types.Int64Value(1), strArray("z"), types.Null(), types.Null()))
		if err := Apply(m, statement(t), &tbl, "UPDATE", Change{Old: opt.Some(kv3), New: opt.Some(CheckedRow{row: *r3Upd, valid: true})}); err != nil {
			t.Fatal(err)
		}
		staleKey, _ := tablekey.BitmapForwardKey(22, 1, kt, tablekey.BitmapOf(tablekey.String("new")), tablekey.BitmapChunkID(kv3.RowID()))
		if _, ok := m.keys[string(staleKey)]; !ok {
			t.Fatal("entry_kept_on_update defect did not preserve stale 0x00 bitmap chunk")
		}
	}
}

func TestDeleteOnlyIndexUpdateAndDeleteMaintenance(t *testing.T) {
	tbl := bitmapItemsTable(t, 23, false)
	tbl.Def = tbl.Def.Clone()
	tbl.Def.Indexes[0].Stage = catalog.StageDeleteOnly // status column
	kt := keyspace.NoTenant()

	// Seed row 1 and row 2 directly with both status (DELETE_ONLY) and score (PUBLIC) entries.
	m := newBitmapMemTxn()
	seed := func(id int64, status string, score int64) *codec.Row {
		r := encoded(t, tbl, makeItemValues(false, "", id, types.StringValue(status), types.Int64Value(score), strArray(), types.Null(), types.Null())).WithRowID(ids.RowID(id))
		rid := r.RowID()
		m.keys[string(r.Key())] = codec.PrependRowID(r.Value(), rid)
		mapKey, err := tablekey.RowIdMapKey(tbl.Def.ID, kt, rid)
		if err != nil {
			t.Fatal(err)
		}
		_, pkBytes, err := codec.RowKeyTenantAndPK(tbl.Def, &r)
		if err != nil {
			t.Fatal(err)
		}
		m.keys[string(mapKey)] = pkBytes
		for _, ix := range tbl.Def.Indexes[:2] {
			spec, err := codec.BitmapIndexByID(tbl.Def, ix.ID)
			if err != nil {
				t.Fatal(err)
			}
			enc, err := spec.Encode(r.Values)
			if err != nil {
				t.Fatal(err)
			}
			for _, fv := range enc.FwdVals {
				fk, err := tablekey.BitmapForwardKeyEncoded(tbl.Def.ID, ix.ID, kt, fv, tablekey.BitmapChunkID(rid))
				if err != nil {
					t.Fatal(err)
				}
				if err := m.SetBitmapBit(fk, tablekey.BitmapChunkOffset(rid)); err != nil {
					t.Fatal(err)
				}
			}
			rk, err := tablekey.BitmapReverseKey(tbl.Def.ID, ix.ID, kt, rid)
			if err != nil {
				t.Fatal(err)
			}
			m.keys[string(rk)] = enc.RevVal
		}
		return &r
	}

	old1 := seed(1, "old1", 10)
	old2 := seed(2, "old2", 20)

	// UPDATE row 1: set status to an oversized (>4 KiB) value (must NOT fail sized
	// because DELETE_ONLY skips setBits and key-size checks), change score to 11.
	oversized := strings.Repeat("x", codec.KeyMaxBytes+100)
	new1 := encoded(t, tbl, makeItemValues(false, "", 1, types.StringValue(oversized), types.Int64Value(11), strArray(), types.Null(), types.Null()))
	if err := Apply(m, statement(t), &tbl, "UPDATE", Change{Old: opt.Some(kvOf(t, tbl, *old1)), New: opt.Some(CheckedRow{row: *new1, valid: true})}); err != nil {
		t.Fatalf("UPDATE with DELETE_ONLY index failed: %v", err)
	}
	old1Fwd, _ := tablekey.BitmapForwardKey(tbl.Def.ID, 1, kt, tablekey.BitmapOf(tablekey.String("old1")), tablekey.BitmapChunkID(1))
	new1Fwd, _ := tablekey.BitmapForwardKey(tbl.Def.ID, 1, kt, tablekey.BitmapOf(tablekey.String(oversized)), tablekey.BitmapChunkID(1))
	rev1, _ := tablekey.BitmapReverseKey(tbl.Def.ID, 1, kt, 1)
	if _, ok := m.keys[string(old1Fwd)]; ok {
		t.Fatalf("UPDATE did not clear DELETE_ONLY old forward bitmap %x", old1Fwd)
	}
	if _, ok := m.keys[string(new1Fwd)]; ok {
		t.Fatalf("UPDATE wrote DELETE_ONLY new forward bitmap %x", new1Fwd)
	}
	if _, ok := m.keys[string(rev1)]; ok {
		t.Fatalf("UPDATE left DELETE_ONLY reverse entry %x behind", rev1)
	}
	score11Fwd, _ := tablekey.BitmapForwardKey(tbl.Def.ID, 2, kt, tablekey.BitmapOf(tablekey.Int64(11)), tablekey.BitmapChunkID(1))
	if _, ok := m.keys[string(score11Fwd)]; !ok {
		t.Fatalf("UPDATE did not maintain PUBLIC index forward bitmap")
	}

	// DELETE row 2: DELETE_ONLY old bit cleared and reverse entry removed.
	if err := Apply(m, statement(t), &tbl, "DELETE", Change{Old: opt.Some(kvOf(t, tbl, *old2))}); err != nil {
		t.Fatalf("DELETE with DELETE_ONLY index failed: %v", err)
	}
	old2Fwd, _ := tablekey.BitmapForwardKey(tbl.Def.ID, 1, kt, tablekey.BitmapOf(tablekey.String("old2")), tablekey.BitmapChunkID(2))
	rev2, _ := tablekey.BitmapReverseKey(tbl.Def.ID, 1, kt, 2)
	if _, ok := m.keys[string(old2Fwd)]; ok {
		t.Fatalf("DELETE did not clear DELETE_ONLY old forward bitmap %x", old2Fwd)
	}
	if _, ok := m.keys[string(rev2)]; ok {
		t.Fatalf("DELETE left DELETE_ONLY reverse entry %x behind", rev2)
	}
}
