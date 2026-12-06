package conformance

import (
	"encoding/binary"
	"fmt"
	"maps"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The tests in this file declare inline single-column INDEX (<column>)
// clauses in CREATE TABLE, verify validation and syntax rejections (including
// retired standalone CREATE / ALTER / DROP INDEX), and check entry key size,
// transaction write size, and the 64-index limit.

// The indexed table of the tests of this file.
const createIndexedDocs = "CREATE TABLE docs (id INT64, s Nullable(STRING), tags Array(STRING), PRIMARY KEY (id), INDEX (s), INDEX (tags))"

var indexedDocsColumns = []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "s", Type: "Nullable(STRING)"}, {Name: "tags", Type: "Array(STRING)"}}

// indexedDoc returns a row of the table docs. A nil s is NULL.
func indexedDoc(id int64, s *string, tags ...string) *osmiav1.Row {
	sv := nullValue()
	if s != nil {
		sv = stringValue(*s)
	}
	elems := make([]*osmiav1.Value, len(tags))
	for i, tag := range tags {
		elems[i] = stringValue(tag)
	}
	return values(int64Value(id), sv, arrayValue(elems...))
}

// strPtr returns a pointer to s.
func strPtr(s string) *string { return &s }

// Inline INDEX (<column>) declarations in CREATE TABLE succeed and keep index
// state across INSERT, UPDATE, DELETE, and server restart. Standalone CREATE /
// ALTER / DROP INDEX fail with SQL_SYNTAX.
func TestCreateTableInlineIndexesSurviveDMLAndRestart(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			res := cl.execDDL(t, sqlStep(createIndexedDocs))
			for i, r := range res {
				if r.GetCount() != 0 || r.GetRows() != nil {
					t.Errorf("the result of CREATE TABLE %d is %v, want count 0 and no rows", i, r)
				}
			}
			dml := cl.batch(t,
				sqlStep("INSERT INTO docs (id, s, tags) VALUES (1, 'a', ARRAY['x', 'y', 'x']), (2, NULL, ARRAY[])"),
				sqlStep("INSERT INTO docs (id, s, tags) VALUES (3, 'b', ARRAY['z'])"),
				sqlStep("SELECT * FROM docs"),
			)
			checkResult(t, "SELECT after CREATE TABLE", dml[2], indexedDocsColumns, []*osmiav1.Row{indexedDoc(1, strPtr("a"), "x", "y", "x"), indexedDoc(2, nil), indexedDoc(3, strPtr("b"), "z")}, false)
			cl.batch(t,
				sqlStep("UPDATE docs SET s = 'c', tags = ARRAY['w'] WHERE id = 1"),
				sqlStep("DELETE FROM docs WHERE id = 2"),
			)
			want := []*osmiav1.Row{indexedDoc(1, strPtr("c"), "w"), indexedDoc(3, strPtr("b"), "z")}
			cl.checkBoth(t, "SELECT * FROM docs", nil, indexedDocsColumns, want, false)
			for _, retired := range []string{
				"CREATE INDEX by_s ON docs (s)",
				"CREATE UNIQUE INDEX by_s ON docs (s)",
				"CREATE INDEX IF NOT EXISTS by_s ON docs (s)",
				"ALTER INDEX by_s RENAME TO by_s2",
				"DROP INDEX by_s",
				"DROP INDEX IF EXISTS by_s",
			} {
				if got := cl.executeTx(t, sqlBatch(retired)); got.code != connect.CodeInvalidArgument || got.reason != "SQL_SYNTAX" {
					t.Errorf("retired %q = %v, want SQL_SYNTAX", retired, got)
				}
			}
			if c.configuration == configSingleNode {
				s = s.restart(t)
				newClient(t, s, c.entryPoint).checkBoth(t, "SELECT * FROM docs", nil, indexedDocsColumns, want, false)
			}
		},
	})
}

// Inline INDEX (<column>) checks syntax and column rules: CONSTRAINT <name>
// INDEX, multi-column, and ASC/DESC fail with SQL_SYNTAX; missing columns fail
// with OBJECT_NOT_FOUND; non-indexable types, duplicates, single-column PK,
// and REF columns owning an automatic RefKey fail with INVALID_REQUEST; 2nd+
// column of a composite PK succeeds.
func TestCreateTableInlineIndexChecksItsDefinition(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE parent (id INT64, PRIMARY KEY (id))"))

			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			const prefix = "CREATE TABLE every (id INT64, j JSON, nj Nullable(JSON), st Struct(a INT64), m Map(STRING, INT64), sa Array(Struct(a INT64)), am Array(Map(STRING, INT64)), a1 Array(INT64), n Nullable(DECIMAL(12, 2)), p REF(parent), PRIMARY KEY (id), "
			for _, suffix := range []string{
				"CONSTRAINT c INDEX (n))",
				"INDEX (n, id))",
				"INDEX (n DESC))",
				"INDEX (n ASC))",
			} {
				if got := cl.executeTx(t, sqlBatch(prefix+suffix)); got.code != connect.CodeInvalidArgument || got.reason != "SQL_SYNTAX" {
					t.Errorf("syntax check %q = %v, want SQL_SYNTAX", suffix, got)
				}
			}
			for _, tc := range []struct {
				suffix string
				want   failure
			}{
				{"INDEX (j))", invalid},
				{"INDEX (nj))", invalid},
				{"INDEX (st))", invalid},
				{"INDEX (m))", invalid},
				{"INDEX (sa))", invalid},
				{"INDEX (am))", invalid},
				{"INDEX (n), INDEX (n))", invalid},
				{"INDEX (id))", invalid},
				{"INDEX (p))", invalid},
				{"INDEX (nope))", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "column", "objectName": "every.nope"}}},
			} {
				cl.execDDLFails(t, tc.want, sqlStep(prefix+tc.suffix))
			}
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM every"})
			checkFailure(t, "Query of a table that failed DDL", got, missingTable("every"))
			cl.execDDL(t, sqlStep(prefix+"INDEX (a1), INDEX (n))"))
			// 2nd and 3rd columns of a composite PRIMARY KEY accept inline INDEX (<column>).
			cl.execDDL(t, sqlStep("CREATE TABLE comp (k1 INT64, k2 INT64, k3 STRING, v INT64, PRIMARY KEY (k1, k2, k3), INDEX (k2), INDEX (k3))"))
			cl.batch(t, sqlStep("INSERT INTO comp (k1, k2, k3, v) VALUES (1, 20, 'a', 100), (2, 20, 'b', 200)"))
			cl.checkBoth(t, "EXPLAIN SELECT v FROM comp WHERE k2 = 20 AND k3 = 'a'", nil, explainColumns, []*osmiav1.Row{
				keyRead("comp", "INDEX", "k2", "k2"),
				keyRead("comp", "INDEX", "k3", "k3"),
			}, true)
			cl.checkBoth(t, "SELECT v FROM comp WHERE k2 = 20 AND k3 = 'a'", nil, cols("v", "INT64"), []*osmiav1.Row{values(int64Value(100))}, true)
			// Tenanted table also rejects inline INDEX on single-column PK.
			cl.execDDLFails(t, invalid, sqlStep("CREATE TABLE ten_bad (t STRING, id INT64, PRIMARY KEY (id), INDEX (id), TENANT KEY (t))"))
		},
	})
}

// entryString returns a value of column s of table tbl (which has one bitmap
// index on s) such that the forward (0x00) index key for row_id=1 has exactly
// size bytes.
func entryString(t *testing.T, tbl *catalog.Table, size int) string {
	t.Helper()
	for n := size; n > 0; n-- {
		v := strings.Repeat("k", n)
		be, err := access.Table{Def: tbl}.BitmapRowEntries([]types.Value{types.Int64Value(1), types.StringValue(v)}, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(be.ForwardKeys[0]) == size {
			return v
		}
		if len(be.ForwardKeys[0]) < size {
			break
		}
	}
	t.Fatalf("no value gives the entry of the table %d exactly %d bytes", tbl.ID, size)
	return ""
}

// A row whose bitmap index entry key has exactly 4 KiB is written by INSERT
// and by UPDATE. A key one byte larger fails with INVALID_VALUE from INSERT
// and from UPDATE. Failed batches write nothing.
func TestAnIndexEntryOverTheLimitOfAKeyFails(t *testing.T) {
	parallel(t)
	tbl := catalog.NewTable(catalog.PublicID + 1)
	for _, c := range []struct {
		name string
		kind types.Kind
	}{{"id", types.Int64}, {"s", types.String}} {
		if _, err := tbl.AddColumn(c.name, types.Of(c.kind)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	at := entryString(t, tbl, keyMaxBytes)
	over := entryString(t, tbl, keyMaxBytes+1)
	// Also compute the exact 4 KiB boundary for an Array(STRING) multi-valued
	// index element key on table #3 (ID = PublicID + 3).
	arrTbl := catalog.NewTable(catalog.PublicID + 3)
	if _, err := arrTbl.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	arrStr, err := types.ArrayOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := arrTbl.AddColumn("tags", arrStr); err != nil {
		t.Fatal(err)
	}
	if err := arrTbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := arrTbl.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	arrEntryString := func(size int) string {
		for n := size; n > 0; n-- {
			v := strings.Repeat("m", n)
			be, err := access.Table{Def: arrTbl}.BitmapRowEntries([]types.Value{types.Int64Value(1), types.ArrayValue([]types.Value{types.StringValue(v)})}, 1)
			if err != nil {
				t.Fatal(err)
			}
			if len(be.ForwardKeys[0]) == size {
				return v
			}
			if len(be.ForwardKeys[0]) < size {
				break
			}
		}
		t.Fatalf("no array element gives entry of table %d exactly %d bytes", arrTbl.ID, size)
		return ""
	}
	arrAt := arrEntryString(keyMaxBytes)
	arrOver := arrEntryString(keyMaxBytes + 1)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE strs (id INT64, s STRING, PRIMARY KEY (id), INDEX (s))"),
				sqlStep("CREATE TABLE late (id INT64, s STRING, PRIMARY KEY (id), INDEX (s))"),
				sqlStep("CREATE TABLE arrs (id INT64, tags Array(STRING), PRIMARY KEY (id), INDEX (tags))"),
			)
			cl.batch(t, sqlStep("INSERT INTO strs (id, s) VALUES (1, ?)", stringValue(at)))
			cl.batch(t, sqlStep("INSERT INTO strs (id, s) VALUES (2, 'b')"), sqlStep("UPDATE strs SET s = ? WHERE id = 2", stringValue(at[1:]+"c")))
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			cl.fails(t, invalid, sqlStep("INSERT INTO strs (id, s) VALUES (4, ?)", stringValue(over)))
			cl.fails(t, invalid, sqlStep("INSERT INTO strs (id, s) VALUES (3, 'z')"), sqlStep("UPDATE strs SET s = ? WHERE id = 1", stringValue(over)))
			cl.fails(t, invalid, sqlStep("INSERT INTO late (id, s) VALUES (1, ?)", stringValue(over)))
			if r := cl.batch(t, sqlStep("SELECT id FROM strs"))[0]; r.GetCount() != 2 {
				t.Errorf("SELECT after the failed batches has the count %d, want 2", r.GetCount())
			}
			if r := cl.batch(t, sqlStep("SELECT id FROM late"))[0]; r.GetCount() != 0 {
				t.Errorf("SELECT of late after failed INSERT has the count %d, want 0", r.GetCount())
			}
			// Array(STRING) multi-valued index key boundary: 4096 B accepted, 4097 B rejected.
			cl.batch(t, sqlStep("INSERT INTO arrs (id, tags) VALUES (1, ARRAY[?])", stringValue(arrAt)))
			cl.fails(t, invalid, sqlStep("INSERT INTO arrs (id, tags) VALUES (2, ARRAY[?])", stringValue(arrOver)))
			cl.fails(t, invalid, sqlStep("UPDATE arrs SET tags = ARRAY[?] WHERE id = 1", stringValue(arrOver)))
			cl.checkBoth(t, "SELECT id FROM arrs WHERE has(tags, ?)", []*osmiav1.Value{stringValue(arrAt)}, cols("id", "INT64"), []*osmiav1.Row{values(int64Value(1))}, true)
		},
	})
}

// wideIdxRow is a row of wide_idx with distinct primary key id and distinct
// indexed string s, plus optional non-NULL c0 to adjust byte count by 1.
type wideIdxRow struct {
	id   string
	s    string
	five bool
}

// wideIdxTable returns a catalog definition matching createWideIdx().
func wideIdxTable(t *testing.T) *catalog.Table {
	t.Helper()
	tab := catalog.NewTable(catalog.PublicID + 1)
	if _, err := tab.AddColumn("id", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if _, err := tab.AddColumn("s", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	for i := range wideNullColumns - 1 {
		if _, err := tab.AddColumn(fmt.Sprintf("c%d", i), nullInt); err != nil {
			t.Fatal(err)
		}
	}
	if err := tab.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tab.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	return tab
}

func createWideIdx() string {
	var b strings.Builder
	b.WriteString("CREATE TABLE wide_idx (id STRING, s STRING")
	for i := range wideNullColumns - 1 {
		fmt.Fprintf(&b, ", c%d Nullable(INT64)", i)
	}
	b.WriteString(", PRIMARY KEY (id), INDEX (s))")
	return b.String()
}

// indexedWideRowBytes returns the exact KV bytes written for one distinct-s row
// with the given rowID (TableRow with 8-byte row_id prefix + RowIdMap + 0x00
// 1-element chunk + 0x01 reverse entry).
func indexedWideRowBytes(t *testing.T, tab *catalog.Table, r wideIdxRow, rowID uint64) int {
	t.Helper()
	row := make([]types.Value, len(tab.Columns))
	row[0] = types.StringValue(r.id)
	row[1] = types.StringValue(r.s)
	for i := 2; i < len(row); i++ {
		row[i] = types.Null()
	}
	if r.five {
		row[2] = types.Int64Value(5)
	}
	tbl := access.Table{Def: tab}
	k, v, err := tbl.EncodeRow(row)
	if err != nil {
		t.Fatal(err)
	}
	be, err := tbl.BitmapRowEntries(row, rowID)
	if err != nil {
		t.Fatal(err)
	}
	// TableRow value has a [0x00, uvarint(rowID)] prefix when HasBitmapIndexes(tab),
	// and each touched 0x00 bitmap chunk key is accounted at its upper bound
	// bitmap.ChunkBitmapEncodedBytes.
	rowIDPrefixLen := 1 + len(binary.AppendUvarint(nil, rowID))
	return len(k) + len(v) + rowIDPrefixLen +
		len(be.RowIDMapKey) + len(be.PKBytes) +
		len(be.ForwardKeys[0]) + bitmap.ChunkBitmapEncodedBytes +
		len(be.Reverse[0].Key) + len(be.Reverse[0].Value)
}

func indexedWideRows(t *testing.T, tab *catalog.Table, prefix string, startRowID uint64, targetBytes int) []wideIdxRow {
	t.Helper()
	counterKey, err := keyspace.RowIdCounterKey(uint64(tab.ID), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	counterMark := txn.RowIDCounterMark(counterKey)
	counterBytes := len(counterKey) + len(counterMark.Prefix) + binary.MaxVarintLen64 + len(counterMark.Suffix)
	budget := targetBytes - counterBytes
	maxRow := indexedWideRowBytes(t, tab, wideIdxRow{id: prefix + "0000000", s: prefix + "0000000"}, startRowID+100000)
	var rows []wideIdxRow
	used := 0
	for i := 0; ; i++ {
		val := fmt.Sprintf("%s%07d", prefix, i)
		r := wideIdxRow{id: val, s: val}
		sz := indexedWideRowBytes(t, tab, r, startRowID+uint64(i))
		if budget-(used+sz) < 2*maxRow+500 {
			break
		}
		rows = append(rows, r)
		used += sz
	}
	count := len(rows)
	rest := budget - used
	// Each byte added to s adds 3 bytes (1 in TableRow + 1 in 0x00 key + 1 in 0x01 val).
	// A non-NULL c0 (value 5) adds 1 byte, covering all residues mod 3.
	for _, fives := range [][2]bool{{false, false}, {true, false}, {true, true}} {
		a := wideIdxRow{id: prefix + "y", s: prefix + "y", five: fives[0]}
		b := wideIdxRow{id: prefix + "x", s: prefix + "x" + strings.Repeat("z", 128), five: fives[1]}
		d := rest - indexedWideRowBytes(t, tab, a, startRowID+uint64(count)) - indexedWideRowBytes(t, tab, b, startRowID+uint64(count+1))
		if d < 0 || d%3 != 0 {
			continue
		}
		b.s += strings.Repeat("z", d/3)
		rows = append(rows, a, b)
		total := counterBytes
		for i, r := range rows {
			total += indexedWideRowBytes(t, tab, r, startRowID+uint64(i))
		}
		if total != targetBytes {
			t.Fatalf("the rows write %d bytes, want %d", total, targetBytes)
		}
		return rows
	}
	t.Fatalf("no two rows fill the %d bytes after %d rows", rest, count)
	return nil
}

func insertIndexedWide(rows []wideIdxRow) string {
	var sql strings.Builder
	sql.WriteString("INSERT INTO wide_idx (id, s, c0) VALUES ")
	for i, r := range rows {
		if i > 0 {
			sql.WriteString(", ")
		}
		c0 := "NULL"
		if r.five {
			c0 = "5"
		}
		fmt.Fprintf(&sql, "('%s', '%s', %s)", r.id, r.s, c0)
	}
	return sql.String()
}

// The writes of the bitmap index entries count in the limit of the writes of a
// transaction. A batch whose rows and bitmap index writes have exactly 64 MiB
// commits, and a batch with one byte more fails with TX_TOO_LARGE and
// limit=writes, while its rows alone are well under the limit.
func TestTheWritesOfIndexesCountInTheLimitOfATransaction(t *testing.T) {
	parallel(t)
	tab := wideIdxTable(t)
	runScenario(t, scenario{
		entryPoints:    []entryPoint{entryGRPC},
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the batch at the limit holds the rows of one statement, which an interactive transaction counts the same way"),
		large:          true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			if got := cl.executeTx(t, sqlBatch(createWideIdx())); got.code != 0 {
				t.Fatalf("CREATE TABLE wide_idx = %v, want its result", got)
			}
			var nextRowID uint64 = 1
			for over, prefix := range []string{"0", "1"} {
				rows := indexedWideRows(t, tab, prefix, nextRowID, maxTxWriteBytes+over)
				got, res := cl.executeTxResponse(t, sqlBatch(insertIndexedWide(rows)))
				if over == 0 {
					if got.code != 0 || res.GetResults()[0].GetCount() != uint64(len(rows)) {
						t.Fatalf("a batch whose writes have %d bytes with its index entries = %v, want the count %d", maxTxWriteBytes, got, len(rows))
					}
					nextRowID += uint64(len(rows))
					continue
				}
				if got.code != connect.CodeResourceExhausted || got.reason != "TX_TOO_LARGE" || !maps.Equal(got.metadata, map[string]string{"stepIndex": "0", "limit": "writes"}) {
					t.Fatalf("a batch whose writes have %d bytes with its index entries = %v, want RESOURCE_EXHAUSTED with TX_TOO_LARGE and limit=writes", maxTxWriteBytes+1, got)
				}
			}
		},
	})
}

// A table has at most 64 indexes, unique constraints, and non-leading REF
// automatic indexes together: 64 succeed and 65 fail with INVALID_VALUE across
// pure INDEX clauses and mixed INDEX + UNIQUE + REF declarations. A leading
// REF column in the PRIMARY KEY does not count toward the 64 limit.
func TestATableHasAtMost64Indexes(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE parent (id INT64, PRIMARY KEY (id))"))
			invalidVal := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}

			createMixed := func(name string, nIdx, nUniq, nRef int, leadingRef bool) string {
				var b strings.Builder
				fmt.Fprintf(&b, "CREATE TABLE %s (id INT64", name)
				if leadingRef {
					b.WriteString(", lead_p REF(parent)")
				}
				for i := range nIdx {
					fmt.Fprintf(&b, ", i%d Nullable(INT64)", i)
				}
				for i := range nUniq {
					fmt.Fprintf(&b, ", u%d Nullable(INT64)", i)
				}
				for i := range nRef {
					fmt.Fprintf(&b, ", r%d Nullable(REF(parent))", i)
				}
				if leadingRef {
					b.WriteString(", PRIMARY KEY (lead_p, id)")
				} else {
					b.WriteString(", PRIMARY KEY (id)")
				}
				for i := range nIdx {
					fmt.Fprintf(&b, ", INDEX (i%d)", i)
				}
				for i := range nUniq {
					fmt.Fprintf(&b, ", UNIQUE (u%d)", i)
				}
				b.WriteString(")")
				return b.String()
			}

			// Pure INDEX limit: 65 rejected, 64 accepted.
			cl.execDDLFails(t, invalidVal, sqlStep(createMixed("many_idx", 65, 0, 0, false)))
			cl.execDDL(t, sqlStep(createMixed("many_idx", 64, 0, 0, false)))
			cl.batch(t, sqlStep("INSERT INTO many_idx (id, i0) VALUES (1, 2)"))
			cl.checkBoth(t, "SELECT id, i0 FROM many_idx", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "i0", Type: "Nullable(INT64)"}}, []*osmiav1.Row{values(int64Value(1), int64Value(2))}, false)

			// Combined INDEX + UNIQUE + non-leading REF limit: 65 fails regardless
			// of which kind pushes over 64; 64 succeeds (even with an extra
			// leading REF in the primary key).
			cl.execDDLFails(t, invalidVal, sqlStep(createMixed("mixed_over_idx", 23, 21, 21, false)))
			cl.execDDLFails(t, invalidVal, sqlStep(createMixed("mixed_over_uniq", 22, 22, 21, false)))
			cl.execDDLFails(t, invalidVal, sqlStep(createMixed("mixed_over_ref", 22, 21, 22, false)))
			cl.execDDL(t, sqlStep(createMixed("mixed_ok", 22, 21, 21, true)))
			cl.batch(t, sqlStep("INSERT INTO parent (id) VALUES (1)"), sqlStep("INSERT INTO mixed_ok (lead_p, id, i0, u0, r0) VALUES (1, 10, 7, 8, 1)"))
			cl.checkBoth(t, "SELECT id, i0 FROM mixed_ok WHERE i0 = 7 AND r0 = 1", nil, cols("id", "INT64", "i0", "Nullable(INT64)"), []*osmiav1.Row{values(int64Value(10), int64Value(7))}, true)
		},
	})
}
