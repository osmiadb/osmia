package queryprocessor

import (
	"bytes"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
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
		tn, err := tenant.ForBootstrap(c.tn)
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
// entries derived from its live rows.
func checkTableBitmapState(t *testing.T, when string, state kv.Reader, name string) {
	t.Helper()
	def := definitionIn(t, state, name)
	tbl := access.Table{TableRef: catalog.TableRef{Def: def, Name: "public." + name}}

	wantMap := map[string][]byte{}
	wantFwd := map[string][]uint16{}
	wantRev := map[string][]byte{}
	wantUnique := map[string]bool{}

	rows := keyspace.TableRowGroupSpan(uint64(def.ID))
	rowCount := 0
	err := state.Scan(rows.Start, rows.End, func(key, value []byte) error {
		rowCount++
		values, rowID, err := tbl.DecodeRowWithID(key, value)
		if err != nil {
			return err
		}
		ukeys, err := tbl.UniqueKeys(values)
		if err != nil {
			return err
		}
		for _, k := range ukeys {
			wantUnique[string(k)] = true
		}
		if catalog.HasBitmapIndexes(def) {
			if rowID == 0 {
				t.Errorf("%s: row %x of %s has row_id 0", when, key, name)
				return nil
			}
			be, err := tbl.BitmapRowEntries(values, rowID)
			if err != nil {
				return err
			}
			wantMap[string(be.RowIDMapKey)] = be.PKBytes
			off := keyspace.BitmapChunkOffset(rowID)
			for _, fk := range be.ForwardKeys {
				wantFwd[string(fk)] = append(wantFwd[string(fk)], off)
			}
			for _, rv := range be.Reverse {
				wantRev[string(rv.Key)] = rv.Value
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if rowCount == 0 {
		t.Fatalf("%s: %s has no live rows", when, name)
	}

	// Verify RowIdMap entries match live rows exactly.
	gotMap := map[string][]byte{}
	mapSpan := keyspace.RowIdMapGroupSpan(uint64(def.ID))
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
	idxSpan := keyspace.IndexEntryGroupSpan(uint64(def.ID))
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
		{ID: 1, Column: 2, KeyVersion: catalog.KeyVersion1, Explicit: true},
		{ID: 2, Column: 3, KeyVersion: catalog.KeyVersion1, Explicit: true},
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
		tn, err := tenant.ForBootstrap(c.tn)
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
	span := keyspace.IndexEntryGroupSpan(uint64(id))
	mapSpan := keyspace.RowIdMapGroupSpan(uint64(id))
	tenantOf := func(key string) string {
		_, _, kt, _, err := keyspace.DecodeIndexEntryPrefix([]byte(key), tenant.BootstrapTypeID)
		if err != nil {
			t.Fatal(err)
		}
		s, _ := kt.ID()
		return s
	}
	t1, err := tenant.ForBootstrap("t1")
	if err != nil {
		t.Fatal(err)
	}
	t2, err := tenant.ForBootstrap("t2")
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
	if _, err := executeTx(l, t.Context(), t2, []Step{step("PURGE TENANT 't2'")}, nil, nil); err != nil {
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
	t1, err := tenant.ForBootstrap("t1")
	if err != nil {
		t.Fatal(err)
	}
	t2, err := tenant.ForBootstrap("t2")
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
