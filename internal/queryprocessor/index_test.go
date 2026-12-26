package queryprocessor

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// The indexed table of the tests: a tenant column, a column that allows NULL,
// and an Array column, with inline single-column bitmap indexes declared in
// CREATE TABLE.
var createDocsDDL = []Step{
	step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
	step("CREATE TABLE docs (id INT64, s Nullable(STRING), tags Array(STRING), tn tk_string, PRIMARY KEY (id), INDEX (s), INDEX (tags)) TENANT KEY (tn)"),
}

func seedDocs(t *testing.T, l *Processor) {
	t.Helper()
	for _, c := range []struct {
		tn, sql string
	}{
		{"t1", "INSERT INTO docs (id, s, tags) VALUES (1, 'a', ARRAY['x', 'y', 'x']), (3, 'b', ARRAY['z'])"},
		{"t2", "INSERT INTO docs (id, s, tags) VALUES (2, NULL, ARRAY[]), (4, 'a', ARRAY['y'])"},
	} {
		tn, err := tkString(l, c.tn)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := executeTx(l, t.Context(), tn, []Step{step(c.sql)}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
}

// checkTableBitmapState verifies that all RowIdMap and IndexEntry keys/values
// of table name in state match the exact single-column bitmap and unique
// entries derived from its live rows, and that the row_id_counter of each
// tenant is at least the highest row ID of its rows. A table without row IDs
// has no row ID in its rows, and no RowIdMap or row_id_counter key.
func checkTableBitmapState(t *testing.T, when string, state kv.Reader, name string) {
	t.Helper()
	def := definitionIn(t, state, name)
	tbl := codec.Table{TableRef: catalog.TableRef{Def: def, Name: "public." + name}}

	wantMap := map[string][]byte{}
	wantFwd := map[string][]uint16{}
	wantRev := map[string][]byte{}
	wantUnique := map[string]bool{}

	wantCounters := map[string]uint64{}
	rows := tablekey.TableRowGroupSpan(def.ID)
	rowCount := 0
	err := state.Scan(rows.Start, rows.End, func(key, value []byte) error {
		rowCount++
		st, err := tbl.DecodeStored(key, value)
		if err != nil {
			return err
		}
		kvRow, err := st.Row(nil, codec.Every())
		if err != nil {
			return err
		}
		values, rowID := kvRow.Values(), kvRow.RowID()
		ukeys, err := tbl.UniqueKeys(values)
		if err != nil {
			return err
		}
		for _, k := range ukeys {
			wantUnique[string(k)] = true
		}
		if catalog.HasRowIDs(def) {
			if rowID == 0 {
				t.Errorf("%s: row %x of %s has row_id 0", when, key, name)
				return nil
			}
			be, err := tbl.BitmapRowEntries(values, rowID)
			if err != nil {
				return err
			}
			if _, dup := wantMap[string(be.RowIDMapKey)]; dup {
				t.Errorf("%s: two rows of %s have the row ID map key %x", when, name, be.RowIDMapKey)
			}
			wantMap[string(be.RowIDMapKey)] = be.PKBytes
			_, kt, _, err := tablekey.DecodeTableRowPrefix(key, def.TenantTypeID())
			if err != nil {
				return err
			}
			ctr, err := tablekey.RowIdCounterKey(def.ID, kt)
			if err != nil {
				return err
			}
			wantCounters[string(ctr)] = max(wantCounters[string(ctr)], uint64(rowID))
			off := tablekey.BitmapChunkOffset(rowID)
			for _, fk := range be.ForwardKeys {
				wantFwd[string(fk)] = append(wantFwd[string(fk)], off)
			}
			for _, rv := range be.Reverse {
				wantRev[string(rv.Key)] = rv.Value
			}
		} else if rowID != 0 {
			t.Errorf("%s: row %x of %s, which has no row IDs, has the row ID %d", when, key, name, rowID)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if rowCount == 0 {
		t.Fatalf("%s: %s has no live rows", when, name)
	}
	ctrSpan := tablekey.RowIdCounterGroupSpan(def.ID)
	if err := state.Scan(ctrSpan.Start, ctrSpan.End, func(key, value []byte) error {
		if !catalog.HasRowIDs(def) {
			t.Errorf("%s: %s, which has no row IDs, has the row_id_counter key %x", when, name, key)
			return nil
		}
		highest, err := codec.DecodeRowIDCounter(value)
		if err != nil {
			return err
		}
		if want, ok := wantCounters[string(key)]; ok && highest < want {
			t.Errorf("%s: %s row_id_counter %x = %d, below the row ID %d of a row", when, name, key, highest, want)
		}
		delete(wantCounters, string(key))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(wantCounters) != 0 {
		t.Errorf("%s: %s has rows with row IDs and no row_id_counter keys %x", when, name, slices.Collect(maps.Keys(wantCounters)))
	}

	// Verify RowIdMap entries match live rows exactly.
	gotMap := map[string][]byte{}
	mapSpan := tablekey.RowIdMapGroupSpan(def.ID)
	if err := state.Scan(mapSpan.Start, mapSpan.End, func(key, value []byte) error {
		gotMap[string(key)] = bytes.Clone(value)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(gotMap) != len(wantMap) {
		t.Errorf("%s: %s RowIdMap has %d entries, want %d", when, name, len(gotMap), len(wantMap))
	}
	for k, wantVal := range wantMap {
		if gotVal, ok := gotMap[k]; !ok || !bytes.Equal(gotVal, wantVal) {
			t.Errorf("%s: %s RowIdMap[%x] = %x (ok=%t), want %x", when, name, k, gotVal, ok, wantVal)
		}
	}

	// Verify IndexEntry keys/values (forward 0x00 chunks, reverse 0x01 entries, unique entries).
	gotEntries := map[string][]byte{}
	idxSpan := tablekey.IndexEntryGroupSpan(def.ID)
	if err := state.Scan(idxSpan.Start, idxSpan.End, func(key, value []byte) error {
		gotEntries[string(key)] = bytes.Clone(value)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	wantTotal := len(wantFwd) + len(wantRev) + len(wantUnique)
	if len(gotEntries) != wantTotal {
		t.Errorf("%s: %s IndexEntry has %d keys, want %d (fwd=%d rev=%d unique=%d)", when, name, len(gotEntries), wantTotal, len(wantFwd), len(wantRev), len(wantUnique))
	}
	for k, offs := range wantFwd {
		slices.Sort(offs)
		val, ok := gotEntries[k]
		if !ok {
			t.Errorf("%s: %s missing forward bitmap key %x", when, name, k)
			continue
		}
		ch, err := bitmap.DecodeChunk(val)
		if err != nil {
			t.Errorf("%s: %s decode forward bitmap key %x: %v", when, name, k, err)
			continue
		}
		var gotOffs []uint16
		ch.ForEach(func(o uint16) bool {
			gotOffs = append(gotOffs, o)
			return true
		})
		if !slices.Equal(gotOffs, offs) {
			t.Errorf("%s: %s forward bitmap %x offsets = %v, want %v", when, name, k, gotOffs, offs)
		}
	}
	for k, wantVal := range wantRev {
		if gotVal, ok := gotEntries[k]; !ok || !bytes.Equal(gotVal, wantVal) {
			t.Errorf("%s: %s reverse entry %x = %x (ok=%t), want %x", when, name, k, gotVal, ok, wantVal)
		}
	}
	for k := range wantUnique {
		if gotVal, ok := gotEntries[k]; !ok || len(gotVal) != 0 {
			t.Errorf("%s: %s unique entry %x = %x (ok=%t), want empty value", when, name, k, gotVal, ok)
		}
	}
}

func checkDocEntries(t *testing.T, when string, state kv.Reader) {
	t.Helper()
	checkTableBitmapState(t, when, state, "docs")
}

// Inline single-column INDEX (<column>) definitions keep forward (0x00),
// reverse (0x01), and row_id_map entries in step with the table rows across
// INSERT, UPDATE, DELETE, and INSERT ... SELECT.
func TestTheIndexesOfATableFollowItsRows(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, createDocsDDL...)
	seedDocs(t, l)
	checkDocEntries(t, "after seeding docs", lastState(t, e))
	def := definitionIn(t, lastState(t, e), "docs")
	if want := []catalog.Index{
		{ID: 1, Column: 2, KeyVersion: catalog.KeyVersion1},
		{ID: 2, Column: 3, KeyVersion: catalog.KeyVersion1},
	}; !slices.Equal(def.Indexes, want) || def.MaxIndexID != 2 {
		t.Errorf("the definition has the indexes %+v and the highest index ID %d, want %+v and 2", def.Indexes, def.MaxIndexID, want)
	}
	for _, c := range []struct {
		tn, sql string
	}{
		{"t1", "UPDATE docs SET s = 'c' WHERE id = 1"},
		{"t2", "UPDATE docs SET tags = ARRAY['x', 'w'] WHERE id >= 2"},
		{"t1", "INSERT INTO docs (id, s, tags) SELECT id + 10, s, tags FROM docs WHERE id < 10"},
		{"t1", "DELETE FROM docs WHERE id < 10"},
		{"t2", "DELETE FROM docs WHERE id = 2"},
		{"t1", "INSERT INTO docs (id, s, tags) SELECT id + 100, s, tags FROM docs"},
	} {
		tn, err := tkString(l, c.tn)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := executeTx(l, t.Context(), tn, []Step{step(c.sql)}, nil, nil); err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		checkDocEntries(t, "after "+c.sql, lastState(t, e))
	}
}

// TRUNCATE TABLE in a transaction with a tenant ID and PURGE TENANT remove
// the index and row_id_map entries of their tenant, and DROP TABLE removes
// every index and row_id_map entry of the table.
func TestTheDeletesOfRowsRemoveTheirIndexEntries(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, createDocsDDL...)
	seedDocs(t, l)
	id := definitionIn(t, lastState(t, e), "docs").ID
	span := tablekey.IndexEntryGroupSpan(id)
	mapSpan := tablekey.RowIdMapGroupSpan(id)
	tenantOf := func(key string) string {
		_, _, kt, _, err := tablekey.DecodeIndexEntryPrefix([]byte(key), ids.TenantTypeID(tkStringID(t, l)))
		if err != nil {
			t.Fatal(err)
		}
		s, _ := kt.ID()
		return s
	}
	t1, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	t2, err := tkString(l, "t2")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executeTx(l, t.Context(), t1, []Step{step("TRUNCATE TABLE docs")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	left := keysIn(t, lastState(t, e), span.Start, span.End)
	if len(left) == 0 || slices.ContainsFunc(left, func(k string) bool { return tenantOf(k) == "t1" }) {
		t.Errorf("after TRUNCATE TABLE in the tenant t1, the index entries are %x, want the entries of t2 alone", left)
	}
	checkDocEntries(t, "after TRUNCATE TABLE in the tenant t1", lastState(t, e))
	if _, err := executeTx(l, t.Context(), t2, []Step{step("PURGE TENANT")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if left := keysIn(t, lastState(t, e), span.Start, span.End); len(left) != 0 {
		t.Errorf("after PURGE TENANT of the last tenant, the index entries are %x, want none", left)
	}
	if left := keysIn(t, lastState(t, e), mapSpan.Start, mapSpan.End); len(left) != 0 {
		t.Errorf("after PURGE TENANT of the last tenant, row_id_map entries are %x, want none", left)
	}
	seedDocs(t, l)
	if left := keysIn(t, lastState(t, e), span.Start, span.End); len(left) == 0 {
		t.Fatal("before TRUNCATE TABLE, the table has no index entry")
	}
	if _, err := executeTx(l, t.Context(), t1, []Step{step("TRUNCATE TABLE docs")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := executeTx(l, t.Context(), t2, []Step{step("TRUNCATE TABLE docs")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if left := keysIn(t, lastState(t, e), span.Start, span.End); len(left) != 0 {
		t.Errorf("after TRUNCATE TABLE of both tenants, the index entries are %x, want none", left)
	}
	seedDocs(t, l)
	if left := keysIn(t, lastState(t, e), span.Start, span.End); len(left) == 0 {
		t.Fatal("before DROP TABLE, the table has no index entry")
	}
	batch(t, l, step("DROP TABLE docs"))
	if left := keysIn(t, lastState(t, e), span.Start, span.End); len(left) != 0 {
		t.Errorf("after DROP TABLE, the index entries are %x, want none", left)
	}
	if left := keysIn(t, lastState(t, e), mapSpan.Start, mapSpan.End); len(left) != 0 {
		t.Errorf("after DROP TABLE, row_id_map entries are %x, want none", left)
	}
}

// The definitions with indexes and the bitmap index entries are a part of the
// state: a restart from the checkpoint and a replay of the entries from the
// empty state build the same state, with the same digest, and with the
// entries of the rows.
func TestTheIndexesSurviveACheckpointAndAReplay(t *testing.T) {
	fsys := vfs.NewMem()
	e := openLife(t, fsys, clock.Real{})
	l := e.start(t, &fixedClock{t0})
	batch(t, l, createDocsDDL...)
	seedDocs(t, l)
	t1, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	t2, err := tkString(l, "t2")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executeTx(l, t.Context(), t1, []Step{step("UPDATE docs SET tags = ARRAY['q'] WHERE id = 1")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := executeTx(l, t.Context(), t2, []Step{step("DELETE FROM docs WHERE id = 4")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	want, err := e.machine.Digest()
	if err != nil {
		t.Fatal(err)
	}
	entries := slices.Clone(e.log.entries)
	e.stop(t)

	restarted, _ := openMachine(t, fsys, clock.Real{})
	if got, err := restarted.Digest(); err != nil || got != want {
		t.Errorf("the digest of the state after a restart from the checkpoint = %v, %v; want %v", got, err, want)
	}
	tables, _ := restarted.Layers()
	checkDocEntries(t, "after a restart", tables)

	replayed, err := openStateMachine(vfs.NewMem(), stateDir, clock.Real{}, backgroundtest.New(t, clock.Real{}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := replayed.Close(); err != nil {
			t.Errorf("close the state machine: %v", err)
		}
	})
	for i, data := range entries {
		if err := replayed.Apply(logentry.LSN(i+1), data); err != nil {
			t.Fatalf("apply the entry at LSN %d: %v", i+1, err)
		}
	}
	if got, err := replayed.Digest(); err != nil || got != want {
		t.Errorf("the digest of the state after a replay from the empty state = %v, %v; want %v", got, err, want)
	}
}

// rowIDsOf returns the row ID of each row of the table name in state, by the
// value of its INT64 column id.
func rowIDsOf(t *testing.T, state kv.Reader, name string) map[int64]uint64 {
	t.Helper()
	def := definitionIn(t, state, name)
	tbl := codec.Table{TableRef: catalog.TableRef{Def: def, Name: "public." + name}}
	pos := slices.IndexFunc(def.Columns, func(c catalog.Column) bool { return c.Name == "id" })
	got := map[int64]uint64{}
	rows := tablekey.TableRowGroupSpan(def.ID)
	if err := state.Scan(rows.Start, rows.End, func(key, value []byte) error {
		st, err := tbl.DecodeStored(key, value)
		if err != nil {
			return err
		}
		kvRow, err := st.Row(nil, codec.Every())
		if err != nil {
			return err
		}
		values, rowID := kvRow.Values(), kvRow.RowID()
		got[values[pos].AsInt64()] = uint64(rowID)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return got
}

// A table without an index that is not SHARED, with TENANT KEY or GLOBAL,
// gives each row a row ID of its tenant: an UPDATE and an ON CONFLICT DO
// UPDATE keep it, a row inserted again after a DELETE takes the next one,
// and TRUNCATE TABLE keeps the counter, so no row ID is given twice. PURGE
// TENANT removes the counter of the tenant, whose next row takes the row ID
// 1. Each state has one row ID map entry for each row, and no other.
func TestATableWithoutAnIndexGivesEachRowARowID(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE notes (id INT64, body STRING, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE plain (id INT64, body STRING, PRIMARY KEY (id))"),
	)
	t1, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	t2, err := tkString(l, "t2")
	if err != nil {
		t.Fatal(err)
	}
	run := func(tn tenant.Key, table, sql string, want map[int64]uint64) {
		t.Helper()
		if _, err := executeTx(l, t.Context(), tn, []Step{step(sql)}, nil, nil); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		state := lastState(t, e)
		if got := rowIDsOf(t, state, table); !maps.Equal(got, want) {
			t.Errorf("after %s, the row IDs are %v, want %v", sql, got, want)
		}
		if len(want) > 0 {
			checkTableBitmapState(t, "after "+sql, state, table)
		}
	}
	for _, c := range []struct {
		table string
		tn    tenant.Key
	}{{"notes", t1}, {"plain", tenant.Key{}}} {
		def := definitionIn(t, lastState(t, e), c.table)
		if catalog.HasMaintenanceBitmapIndexes(def) || !catalog.HasRowIDs(def) {
			t.Fatalf("%s has bitmap indexes or no row IDs", c.table)
		}
		run(c.tn, c.table, fmt.Sprintf("INSERT INTO %s (id, body) VALUES (1, 'a'), (2, 'b')", c.table), map[int64]uint64{1: 1, 2: 2})
		run(c.tn, c.table, fmt.Sprintf("UPDATE %s SET body = 'c' WHERE id = 1", c.table), map[int64]uint64{1: 1, 2: 2})
		run(c.tn, c.table, fmt.Sprintf("INSERT INTO %s (id, body) VALUES (1, 'd') ON CONFLICT (id) DO UPDATE SET body = excluded.body", c.table), map[int64]uint64{1: 1, 2: 2})
		run(c.tn, c.table, fmt.Sprintf("DELETE FROM %s WHERE id = 2", c.table), map[int64]uint64{1: 1})
		run(c.tn, c.table, fmt.Sprintf("INSERT INTO %s (id, body) VALUES (2, 'e')", c.table), map[int64]uint64{1: 1, 2: 3})
		run(c.tn, c.table, fmt.Sprintf("TRUNCATE TABLE %s", c.table), map[int64]uint64{})
		run(c.tn, c.table, fmt.Sprintf("INSERT INTO %s (id, body) VALUES (1, 'f')", c.table), map[int64]uint64{1: 4})
	}
	run(t2, "notes", "INSERT INTO notes (id, body) VALUES (100, 'x')", map[int64]uint64{1: 4, 100: 1})
	run(t1, "notes", "PURGE TENANT", map[int64]uint64{100: 1})
	def := definitionIn(t, lastState(t, e), "notes")
	ctr, err := tablekey.RowIdCounterKey(def.ID, keyspace.ForTenant(def.TenantTypeID(), "t1"))
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := lastState(t, e).Get(ctr); err != nil || found {
		t.Errorf("after PURGE TENANT, the row_id_counter of the tenant: found %v, %v; want none", found, err)
	}
	run(t1, "notes", "INSERT INTO notes (id, body) VALUES (1, 'g')", map[int64]uint64{1: 1, 100: 1})
}

// A SHARED table without an index writes no row ID: no prefix of the value
// of a row, no row ID map entry, and no row_id_counter key.
func TestASharedTableWithoutAnIndexWritesNoRowID(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step("CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED"))
	batch(t, l, step("INSERT INTO plans (id, lim) VALUES (1, 10), (2, 20), (3, 30)"))
	batch(t, l, step("UPDATE plans SET lim = 11 WHERE id = 1"), step("DELETE FROM plans WHERE id = 2"))
	state := lastState(t, e)
	if got, want := rowIDsOf(t, state, "plans"), map[int64]uint64{1: 0, 3: 0}; !maps.Equal(got, want) {
		t.Errorf("the row IDs are %v, want %v", got, want)
	}
	checkTableBitmapState(t, "after the writes", state, "plans")
	id := definitionIn(t, state, "plans").ID
	for _, s := range []keyspace.Span{tablekey.RowIdMapGroupSpan(id), tablekey.RowIdCounterGroupSpan(id)} {
		if got := keysIn(t, state, s.Start, s.End); len(got) != 0 {
			t.Errorf("the SHARED table without an index has the row ID keys %x", got)
		}
	}
}

// Two transactions that insert rows with different primary keys into a
// table without an index, at the same time, both commit: the row ID counter
// is no read of a transaction.
func TestConcurrentInsertsIntoATableWithoutAnIndexBothCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, true)
		l := startLeader(t, e)
		batch(t, l,
			step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			step("CREATE TABLE notes (id INT64, body STRING, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		t1, err := tkString(l, "t1")
		if err != nil {
			t.Fatal(err)
		}
		first := openInteractiveIn(t, l, t1)
		second := openInteractiveIn(t, l, t1)
		first.execute(t, "INSERT INTO notes (id, body) VALUES (1, 'a')")
		second.execute(t, "INSERT INTO notes (id, body) VALUES (2, 'b')")
		if err := second.end(Commit); err != nil {
			t.Fatalf("the commit of the second transaction: %v", err)
		}
		if err := first.end(Commit); err != nil {
			t.Fatalf("the commit of the first transaction: %v", err)
		}
		state := lastState(t, e)
		if got, want := rowIDsOf(t, state, "notes"), map[int64]uint64{1: 1, 2: 2}; !maps.Equal(got, want) {
			t.Errorf("the row IDs are %v, want %v", got, want)
		}
		checkTableBitmapState(t, "after both commits", state, "notes")
	})
}

// DROP INDEX of the last index of a table that is not SHARED keeps the row
// IDs, the row ID map, and the row_id_counter, and the next row takes the
// next row ID. DROP INDEX of the last index of a SHARED table removes the
// row ID map and keeps the row_id_counter at the highest row ID that it gave,
// so no row ID is given twice.
func TestDropIndexKeepsTheRowIDsOfATableThatIsNotShared(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, createDocsDDL...)
	seedDocs(t, l)
	before := rowIDsOf(t, lastState(t, e), "docs")
	batch(t, l, step("ALTER TABLE docs DROP INDEX (s)"), step("ALTER TABLE docs DROP INDEX (tags)"))
	state := lastState(t, e)
	if def := definitionIn(t, state, "docs"); catalog.HasMaintenanceBitmapIndexes(def) {
		t.Fatalf("docs has the indexes %+v after DROP INDEX", def.Indexes)
	}
	if got := rowIDsOf(t, state, "docs"); !maps.Equal(got, before) {
		t.Errorf("after DROP INDEX, the row IDs are %v, want %v", got, before)
	}
	checkDocEntries(t, "after DROP INDEX", state)
	t1, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executeTx(l, t.Context(), t1, []Step{step("INSERT INTO docs (id, s, tags) VALUES (5, 'e', ARRAY[])")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if got := rowIDsOf(t, lastState(t, e), "docs")[5]; got != 3 {
		t.Errorf("the row inserted after DROP INDEX has the row ID %d, want 3", got)
	}
	checkDocEntries(t, "after DROP INDEX and INSERT", lastState(t, e))

	batch(t, l, step("CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id), INDEX (lim)) SHARED"))
	batch(t, l, step("INSERT INTO plans (id, lim) VALUES (1, 10), (2, 20)"))
	id := definitionIn(t, lastState(t, e), "plans").ID
	rowIDMap, counter := tablekey.RowIdMapGroupSpan(id), tablekey.RowIdCounterGroupSpan(id)
	for _, s := range []keyspace.Span{rowIDMap, counter} {
		if got := keysIn(t, lastState(t, e), s.Start, s.End); len(got) == 0 {
			t.Fatalf("the SHARED table with an index has no key in [%x, %x)", s.Start, s.End)
		}
	}
	highest := slices.Max(slices.Collect(maps.Values(rowIDsOf(t, lastState(t, e), "plans"))))
	batch(t, l, step("ALTER TABLE plans DROP INDEX (lim)"))
	if got := keysIn(t, lastState(t, e), rowIDMap.Start, rowIDMap.End); len(got) != 0 {
		t.Errorf("after DROP INDEX of the SHARED table, the row ID map keys are %x, want none", got)
	}
	// A row inserted without an index takes no row ID and leaves the counter.
	batch(t, l, step("INSERT INTO plans (id, lim) VALUES (3, 30)"))
	var counters []uint64
	if err := lastState(t, e).Scan(counter.Start, counter.End, func(_, value []byte) error {
		rowID, err := codec.DecodeRowIDCounter(value)
		counters = append(counters, uint64(rowID))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if want := []uint64{highest}; !slices.Equal(counters, want) {
		t.Errorf("after DROP INDEX of the SHARED table, the row_id_counter values are %v, want %v", counters, want)
	}
}
