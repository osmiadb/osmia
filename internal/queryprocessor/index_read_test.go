package queryprocessor

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The tables of the tests of the reads by single-column bitmap indexes: plain
// has no index, and idx has the same columns and rows with inline single-column
// indexes on s (Nullable), n, and tags (Array), plus unindexed u.
var createTwinsDDL, createTwinsDML = func() ([]Step, []Step) {
	const cols = "id INT64, s Nullable(STRING), n INT64, tags Array(STRING), u INT64, PRIMARY KEY (id)"
	const rows = " (id, s, n, tags, u) VALUES (1, 'a', 1, ARRAY['x'], 10), (2, 'b', 2, ARRAY['x', 'y'], 20), (3, NULL, 3, ARRAY[], 30), (4, 'a', 2, ARRAY['y', 'y'], 40), (5, 'c', 1, ARRAY['z', 'x', 'y'], 50), (6, NULL, 2, ARRAY['z'], 60)"
	return []Step{
		step("CREATE TABLE plain (" + cols + ")"),
		step("CREATE TABLE idx (" + cols + ", INDEX (s), INDEX (n), INDEX (tags))"),
	}, []Step{
		step("INSERT INTO plain" + rows),
		step("INSERT INTO idx" + rows),
	}
}()

// A read by single-column bitmap indexes returns the exact same rows as the
// same read of a table without indexes across equality, range, IS NULL, IN,
// Array has/has_any/has_all, AND/OR/NOT combinations, and unindexed OR
// residual fallback. EXPLAIN shows one INDEX row per index used, ordered by
// key_name (column name) byte order.
func TestAReadByAnIndexReturnsTheRowsOfAReadWithoutIt(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, createTwinsDDL...)
	batch(t, l, createTwinsDML...)
	for _, c := range []struct {
		where    string
		wantKeys []string // expected EXPLAIN key_name list when using INDEX; nil means PRIMARY KEY
	}{
		{"s = 'a'", []string{"s"}},
		{"s IS NULL", []string{"s"}},
		{"s IN ('a', 'c', NULL)", []string{"s"}},
		{"s = NULL", []string{"s"}},
		{"s > 'a'", []string{"s"}},
		{"s >= 'a' AND s < 'c'", []string{"s"}},
		{"'b' >= s", []string{"s"}},
		{"n = 2", []string{"n"}},
		{"n > 1", []string{"n"}},
		{"n <= 2", []string{"n"}},
		{"n BETWEEN 2 AND 3", []string{"n"}},
		{"n = 2 AND s IS NULL", []string{"n", "s"}},
		{"n = 2 AND s > 'a'", []string{"n", "s"}},
		{"n IN (1, 3) AND s >= 'b'", []string{"n", "s"}},
		{"s = 'a' OR n = 3", []string{"n", "s"}},
		{"NOT (s = 'a')", []string{"s"}},
		{"NOT (s = 'a' OR n = 1)", []string{"n", "s"}},
		{"NOT (s IN ('a', NULL))", []string{"s"}},
		{"NOT (n BETWEEN 2 AND 3)", []string{"n"}},
		{"has(tags, 'x')", []string{"tags"}},
		{"has(tags, 'w')", []string{"tags"}},
		{"has_any(tags, ARRAY['x', 'y'])", []string{"tags"}},
		{"has_any(ARRAY['z', 'y'], tags)", []string{"tags"}},
		{"has_any(tags, CAST(ARRAY[] AS Array(STRING)))", []string{"tags"}},
		{"has_all(tags, ARRAY['y', 'x'])", []string{"tags"}},
		{"has_all(tags, CAST(ARRAY[] AS Array(STRING)))", []string{"tags"}},
		{"has(tags, 'y') AND n >= 2", []string{"n", "tags"}},
		{"has_any(tags, ARRAY['x', 'z']) AND n = 1", []string{"n", "tags"}},
		{"NOT has(tags, 'x')", []string{"tags"}},
		// OR with an unindexed branch stays residual (PRIMARY KEY scan) and still matches plain.
		{"s = 'a' OR u = 30", nil},
		{"(s = 'a' OR u = 30) AND n >= 2", []string{"n"}},
		// NOT containing an unindexed AND branch stays residual (PRIMARY KEY scan).
		{"NOT (n = 2 AND u = 20)", nil},
	} {
		want := query(t, l, "SELECT id FROM plain WHERE "+c.where+" ORDER BY id")
		got := query(t, l, "SELECT id FROM idx WHERE "+c.where+" ORDER BY id")
		if !reflect.DeepEqual(got.Rows, want.Rows) {
			t.Errorf("the rows of idx WHERE %s = %v, want the rows of plain %v", c.where, got.Rows, want.Rows)
		}
		explained := query(t, l, "EXPLAIN SELECT id FROM idx WHERE "+c.where)
		if c.wantKeys == nil {
			if len(explained.Rows) != 1 || !types.Equal(explained.Rows[0][3], str("PRIMARY_KEY")) {
				t.Errorf("EXPLAIN of idx WHERE %s = %v, want PRIMARY_KEY", c.where, explained.Rows)
			}
			continue
		}
		var gotKeys []string
		for _, r := range explained.Rows {
			if !types.Equal(r[3], str("INDEX")) {
				t.Errorf("EXPLAIN of idx WHERE %s has key_type %v, want INDEX", c.where, r[3])
			}
			gotKeys = append(gotKeys, r[4].AsString())
		}
		if !slices.Equal(gotKeys, c.wantKeys) {
			t.Errorf("EXPLAIN keys of idx WHERE %s = %v, want %v", c.where, gotKeys, c.wantKeys)
		}
	}
}

// Runtime expression errors in a fixed bound guarded by a short-circuit AND
// branch fall back to (LiveRows, LiveRows) so per-row WHERE decides whether
// the error is reached.
func TestBitmapShortCircuitErrorPreservation(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, createTwinsDDL...)
	batch(t, l, createTwinsDML...)

	// Guarded by FALSE branch: must return 0 rows without raising division by zero.
	got := query(t, l, "SELECT id FROM idx WHERE n = 999 AND n = 1 / 0")
	if len(got.Rows) != 0 {
		t.Errorf("short-circuit guarded query returned %v, want 0 rows", got.Rows)
	}
	// Unguarded (TRUE branch matches rows): per-row WHERE evaluates 1 / 0 and fails.
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("SELECT id FROM idx WHERE n = 1 AND n = 1 / 0")}, nil, nil)
	var dbe *dberr.Error
	if !errors.As(err, &dbe) || dbe.Reason() != reasons.DivisionByZero {
		t.Errorf("unguarded 1 / 0 query = %v, want DIVISION_BY_ZERO", err)
	}
}

// A read by bitmap indexes with ORDER BY (Priority 2 0x01 pre-sort or Priority
// 3 0x00 scan) returns rows in the exact same order as the table without
// indexes, including NULLS FIRST/LAST and correlated subqueries.
func TestAReadByAnIndexInTheOrderOfOrderByReturnsTheRowsInThatOrder(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, createTwinsDDL...)
	batch(t, l, createTwinsDML...)
	for _, q := range []string{
		"SELECT id FROM %s WHERE n > 1 ORDER BY n DESC, s, id",
		"SELECT id FROM %s WHERE n = 2 ORDER BY s, id",
		"SELECT id FROM %s WHERE n = 2 ORDER BY s NULLS FIRST, id",
		"SELECT id FROM %s WHERE n = 2 ORDER BY s DESC, id",
		"SELECT id FROM %s WHERE n = 2 AND s > 'a' ORDER BY s",
		"SELECT id FROM %s WHERE s > 'a' ORDER BY s, id",
		"SELECT id FROM %s WHERE s IS NULL ORDER BY id",
		"SELECT id FROM %s WHERE s IS NULL ORDER BY s, id DESC",
		"SELECT id FROM %s ORDER BY s DESC NULLS LAST, id",
		"SELECT id FROM %s ORDER BY n ASC, id ASC",
		"SELECT t.id, ARRAY(SELECT r.id FROM %[1]s AS r WHERE r.n = t.n ORDER BY r.s, r.id) AS same FROM %[1]s AS t ORDER BY t.id",
	} {
		want := query(t, l, fmt.Sprintf(q, "plain"))
		got := query(t, l, fmt.Sprintf(q, "idx"))
		if len(want.Rows) == 0 || !reflect.DeepEqual(got.Rows, want.Rows) {
			t.Errorf("the rows of %s = %v, want the rows of plain %v", fmt.Sprintf(q, "idx"), got.Rows, want.Rows)
		}
	}
	// ORDER BY-only index emits range_columns = [] in EXPLAIN.
	ex := query(t, l, "EXPLAIN SELECT id FROM idx WHERE n = 2 ORDER BY s")
	if len(ex.Rows) != 2 ||
		ex.Rows[0][4].AsString() != "n" || ex.Rows[0][5].Len() != 1 ||
		ex.Rows[1][4].AsString() != "s" || ex.Rows[1][5].Len() != 0 {
		t.Errorf("EXPLAIN of WHERE n = 2 ORDER BY s = %v, want n([n]) and s([])", ex.Rows)
	}
}

// A read by a single-column bitmap index records the forward 0x00 value span
// of its condition, and then, for each row, the keys that give the columns
// that the statement reads: row_id_map for a column of the primary key, the
// 0x01 entry of an indexed column that the condition does not fix, and
// table_row for a column that no key holds, or for a row that a sort holds.
func TestAReadByAnIndexRecordsItsEntriesAndTheKeysOfTheColumnsThatItReads(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, createTwinsDDL...)
	batch(t, l, createTwinsDML...)
	tab := tableOf(t, l, "idx")
	entries, err := tablekey.BitmapForwardValueSpan(tab.ID, 1, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.String("b")))
	if err != nil {
		t.Fatal(err)
	}
	reverseN, err := tablekey.BitmapReverseKey(tab.ID, 2, keyspace.NoTenant(), 2)
	if err != nil {
		t.Fatal(err)
	}
	mapKey, err := tablekey.RowIdMapKey(tab.ID, keyspace.NoTenant(), 2)
	if err != nil {
		t.Fatal(err)
	}
	type read struct {
		kind keys.Kind
		key  []byte
	}
	span, rowMap, reverse, row := read{keys.IndexEntry, nil}, read{keys.RowIdMap, mapKey}, read{keys.IndexEntry, reverseN}, read{keys.TableRow, rowKey(t, tab, 2)}
	for _, c := range []struct {
		sql  string
		want []read
	}{
		{"SELECT count(*) FROM idx WHERE s = 'b'", []read{span}},
		{"SELECT s FROM idx WHERE s = 'b'", []read{span}},
		{"SELECT id FROM idx WHERE s = 'b'", []read{span, rowMap}},
		{"SELECT n, s FROM idx WHERE s = 'b'", []read{span, reverse}},
		{"SELECT u FROM idx WHERE s = 'b'", []read{span, rowMap, row}},
		{"SELECT id FROM idx WHERE s = 'b' ORDER BY id + 0 DESC", []read{span, rowMap, row}},
	} {
		tx := begin(t, l)
		runIn(t, tx, step(c.sql))
		got := tx.Reads()
		ok := len(got) == len(c.want)
		for i := 0; ok && i < len(got); i++ {
			w := c.want[i]
			switch {
			case got[i].Kind != w.kind || got[i].Object != tab.ID:
				ok = false
			case w.key == nil:
				ok = bytes.Equal(got[i].Lower, entries.Start) && bytes.Equal(got[i].Upper, entries.End)
			default:
				ok = bytes.Equal(got[i].Lower, w.key) && bytes.Equal(got[i].Upper, append(bytes.Clone(w.key), 0))
			}
		}
		if !ok {
			t.Errorf("the reads of %s = %+v, want %+v", c.sql, got, c.want)
		}
	}
}

// A transaction A that reads by a single-column bitmap index conflicts with a
// transaction B that committed after the snapshot of A when B wrote into the
// ranges that A read. Writes outside the read ranges do not conflict.
func TestAReadByAnIndexConflictsOnlyWithAWriteIntoItsRanges(t *testing.T) {
	const (
		byS    = "SELECT id FROM d WHERE s = 'a'"
		byTags = "SELECT id FROM d WHERE has(tags, 'x')"
	)
	for _, c := range []struct {
		name     string
		a, b     string
		conflict bool
	}{
		{"an insert of a row out of the range", byS, "INSERT INTO d (id, s, v, tags) VALUES (4, 'b', 0, ARRAY['x'])", false},
		{"an insert of a row in the range", byS, "INSERT INTO d (id, s, v, tags) VALUES (4, 'a', 0, ARRAY[])", true},
		{"a change of a row out of the range", byS, "UPDATE d SET v = 1 WHERE id = 2", false},
		{"a change of a row out of the range, read by the primary key", "SELECT id FROM d WHERE v = 0", "UPDATE d SET v = 1 WHERE id = 2", true},
		{"a change of a column of a row that the read did not read", byS, "UPDATE d SET v = 1 WHERE id = 1", false},
		{"a change of a column of a row that the read read", "SELECT v FROM d WHERE s = 'a'", "UPDATE d SET v = 1 WHERE id = 1", true},
		{"a change of an indexed column that the read read by its entry", "SELECT s FROM d WHERE s IN ('a', 'b')", "UPDATE d SET s = 'b' WHERE id = 1", true},
		{"a change of another column of a row that the read read by its entries", "SELECT s FROM d WHERE s IN ('a', 'b')", "UPDATE d SET v = 1 WHERE id = 1", false},
		{"a row that comes into the range", byS, "UPDATE d SET s = 'a' WHERE id = 2", true},
		{"a row that leaves the range", byS, "UPDATE d SET s = 'c' WHERE id = 1", true},
		{"a row that moves out of the range", byS, "UPDATE d SET s = 'c' WHERE id = 2", false},
		{"a change of the entries of another index", byS, "UPDATE d SET tags = ARRAY['x'] WHERE id = 2", false},
		{"a delete of a row out of the range", byS, "DELETE FROM d WHERE id = 2", false},
		{"IS NULL, and an insert of NULL", "SELECT id FROM d WHERE s IS NULL", "INSERT INTO d (id, s, v, tags) VALUES (4, NULL, 0, ARRAY[])", true},
		{"IS NULL, and an insert of a value", "SELECT id FROM d WHERE s IS NULL", "INSERT INTO d (id, s, v, tags) VALUES (4, 'z', 0, ARRAY[])", false},
		{"IN with NULL, and an insert of NULL", "SELECT id FROM d WHERE s IN ('q', NULL)", "INSERT INTO d (id, s, v, tags) VALUES (4, NULL, 0, ARRAY[])", false},
		{"a range, and an insert before it", "SELECT id FROM d WHERE s > 'a'", "INSERT INTO d (id, s, v, tags) VALUES (4, 'a', 0, ARRAY[])", false},
		{"a range, and an insert in it", "SELECT id FROM d WHERE s > 'a'", "INSERT INTO d (id, s, v, tags) VALUES (4, 'c', 0, ARRAY[])", true},
		{"a range, and an insert of NULL", "SELECT id FROM d WHERE s > 'a'", "INSERT INTO d (id, s, v, tags) VALUES (4, NULL, 0, ARRAY[])", false},
		{"has, and an insert without the element", byTags, "INSERT INTO d (id, s, v, tags) VALUES (4, 'a', 0, ARRAY['y'])", false},
		{"has, and an insert with the element", byTags, "INSERT INTO d (id, s, v, tags) VALUES (4, 'b', 0, ARRAY['y', 'x'])", true},
		{"has, and a row that gets the element", byTags, "UPDATE d SET tags = ARRAY['y', 'x'] WHERE id = 2", true},
		{"has, and a change of a row without the element", byTags, "UPDATE d SET v = 1 WHERE id = 2", false},
		{"an update by an index, and an insert out of its range", "UPDATE d SET v = 5 WHERE s = 'a'", "INSERT INTO d (id, s, v, tags) VALUES (4, 'b', 0, ARRAY[])", false},
		{"a delete by an index, and an insert in its range", "DELETE FROM d WHERE s = 'a'", "INSERT INTO d (id, s, v, tags) VALUES (4, 'a', 0, ARRAY[])", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := newEnv(t, true).start(t, &fixedClock{t0})
			batch(t, l,
				step("CREATE TABLE d (id INT64, s Nullable(STRING), v INT64, tags Array(STRING), PRIMARY KEY (id), INDEX (s), INDEX (tags))"),
				step("CREATE TABLE u (id INT64, PRIMARY KEY (id))"),
			)
			batch(t, l, step("INSERT INTO d (id, s, v, tags) VALUES (1, 'a', 0, ARRAY['x']), (2, 'b', 0, ARRAY['y']), (3, NULL, 0, ARRAY[])"))
			a := begin(t, l)
			steps := []Step{step(c.a)}
			if strings.HasPrefix(c.a, "SELECT") {
				// A writes, so that its commit checks its reads.
				steps = append(steps, step("INSERT INTO u (id) VALUES (1)"))
			}
			runIn(t, a, steps...)
			batch(t, l, step(c.b))
			err := commitTx(t.Context(), l, a, l.committer.Commit)
			switch {
			case c.conflict && !errors.Is(err, errConflict):
				t.Errorf("the commit of A (%s) after B (%s) = %v, want a conflict", c.a, c.b, err)
			case !c.conflict && err != nil:
				t.Errorf("the commit of A (%s) after B (%s) = %v, want nil", c.a, c.b, err)
			}
		})
	}
}

// A transaction with a tenant ID reads a table with a tenant column by an
// index, and reads the rows of its tenant alone. A query without a tenant ID
// reads the rows of every tenant, by the primary key unnarrowed.
func TestAReadByAnIndexOfATenantReadsTheRowsOfTheTenant(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE docs (id INT64, s STRING, tn tk_string, PRIMARY KEY (id), INDEX (s)) TENANT KEY (tn)"),
	)
	x, err := tkString(l, "x")
	if err != nil {
		t.Fatal(err)
	}
	y, err := tkString(l, "y")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executeTx(l, t.Context(), x, []Step{step("INSERT INTO docs (id, s) VALUES (1, 'a'), (3, 'b'), (4, 'a')")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := executeTx(l, t.Context(), y, []Step{step("INSERT INTO docs (id, s) VALUES (2, 'a')")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	const sql = "SELECT id FROM docs WHERE s = 'a' ORDER BY id"
	res, err := executeTx(l, t.Context(), x, []Step{step(sql), step("EXPLAIN " + sql)}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := [][]types.Value{row(i64(1)), row(i64(4))}; !reflect.DeepEqual(res[0].Rows, want) {
		t.Errorf("the rows of the tenant x with s = 'a' = %v, want %v", res[0].Rows, want)
	}
	if got := res[1].Rows; len(got) != 2 ||
		!types.Equal(got[0][3], str("PRIMARY_KEY")) || got[0][5].Len() != 0 ||
		!types.Equal(got[1][3], str("INDEX")) || !types.Equal(got[1][4], str("s")) {
		t.Errorf("EXPLAIN in the tenant x = %v, want PRIMARY_KEY () and INDEX s", got)
	}
	everyTenant := query(t, l, "CROSS TENANT "+sql)
	if want := [][]types.Value{row(i64(1)), row(i64(2)), row(i64(4))}; !reflect.DeepEqual(everyTenant.Rows, want) {
		t.Errorf("the rows of every tenant with s = 'a' = %v, want %v", everyTenant.Rows, want)
	}
	explainedAll := query(t, l, "EXPLAIN CROSS TENANT "+sql)
	if got := explainedAll.Rows; len(got) != 1 || !types.Equal(got[0][3], str("PRIMARY_KEY")) || got[0][5].Len() != 0 {
		t.Errorf("EXPLAIN without a tenant = %v, want a read of the whole table by the primary key", got)
	}
}

// A batch reads by an index over rows that it wrote and changed within the
// same transaction.
func TestABatchReadsByTheIndexThatItCreated(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l,
		step("CREATE TABLE d (id INT64, s STRING, PRIMARY KEY (id), INDEX (s))"),
	)
	res := batch(t, l,
		step("INSERT INTO d (id, s) VALUES (1, 'a'), (2, 'b')"),
		step("INSERT INTO d (id, s) VALUES (3, 'a')"),
		step("UPDATE d SET s = 'a' WHERE id = 2"),
		step("DELETE FROM d WHERE id = 1"),
		step("SELECT id FROM d WHERE s = 'a' ORDER BY id"),
		step("EXPLAIN SELECT id FROM d WHERE s = 'a'"))
	if want := [][]types.Value{row(i64(2)), row(i64(3))}; !reflect.DeepEqual(res[4].Rows, want) {
		t.Errorf("the rows with s = 'a' in the batch = %v, want %v", res[4].Rows, want)
	}
	if got := res[5].Rows; len(got) != 1 || !types.Equal(got[0][4], str("s")) {
		t.Errorf("EXPLAIN in the batch = %v, want a read by the index s", got)
	}
}
