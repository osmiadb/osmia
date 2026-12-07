package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The tests in this file check the limits of the size of a row and of the
// working memory of a statement at their boundary values.

const (
	// rowMaxBytes is the limit of the size of a row, counted in the bytes
	// of the encoded value of the row.
	rowMaxBytes = 32 << 20
	// statementMemoryMaxBytes is the limit of the working memory of one
	// statement.
	statementMemoryMaxBytes = 64 << 20
)

// The table of the tests of this file: the first table of a new server,
// which gets the object ID after the namespace public.
const createBlobs = "CREATE TABLE blobs (id INT64, body STRING, PRIMARY KEY (id))"

// blobsTable returns the definition of the table blobs, as the server
// creates it.
func blobsTable(t *testing.T) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(catalog.PublicID + 1)
	id, err := tbl.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("body", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{id}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// blobBody returns a body of the letter letter for the row id of the table
// blobs, such that the row has size bytes: the bytes of its value, or with
// key true, the bytes of its key and its value.
func blobBody(t *testing.T, tbl *catalog.Table, id int64, letter string, size int, key bool) string {
	t.Helper()
	n := size
	for {
		body := strings.Repeat(letter, n)
		k, v, err := access.Table{Def: tbl}.EncodeRow([]types.Value{types.Int64Value(id), types.StringValue(body)})
		if err != nil {
			t.Fatal(err)
		}
		got := len(v)
		if key {
			got += len(k)
		}
		if got == size {
			return body
		}
		if got < size {
			t.Fatalf("no body gives the row %d exactly %d bytes", id, size)
		}
		n -= got - size
	}
}

// blobRowMemorySize returns the in-memory row size of a row of blobs.
func blobRowMemorySize(t *testing.T, tbl *catalog.Table, id int64, body string) int {
	t.Helper()
	vals := []types.Value{types.Int64Value(id), types.StringValue(body)}
	k, v, err := access.Table{Def: tbl}.EncodeRow(vals)
	if err != nil {
		t.Fatal(err)
	}
	return access.RowMemorySize(len(k)+len(v), vals)
}

// blobBodyForMemory returns a body of the letter letter for the row id of
// blobs such that its RowMemorySize is exactly size bytes.
func blobBodyForMemory(t *testing.T, tbl *catalog.Table, id int64, letter string, size int) string {
	t.Helper()
	n := size - 2*access.ValueSlotBytes
	if n < 0 {
		t.Fatalf("no body gives the row %d memory size %d", id, size)
	}
	body := strings.Repeat(letter, n)
	if got := blobRowMemorySize(t, tbl, id, body); got != size {
		t.Fatalf("row %d memory size = %d, want %d", id, got, size)
	}
	return body
}

// sortBlobRowSize returns the bytes that Sort holds for a row of blobs with
// one ORDER BY column from the row.
func sortBlobRowSize(rowMem int) int {
	return access.SortRowOverhead + rowMem + access.ValueSlotBytes
}

// A row whose value has exactly 32 MiB is written by INSERT and by UPDATE.
// A row with one byte more fails with SIZE_LIMIT_EXCEEDED and limit=row, and
// the failed batch writes nothing.
func TestARowOverTheSizeLimitFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		large:          true,
		run: func(t *testing.T, c combination) {
			at := blobBody(t, blobsTable(t), 1, "a", rowMaxBytes, false)
			over := at + "a"
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createBlobs))
			cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (1, ?)", stringValue(at)))
			cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (2, '')"), sqlStep("UPDATE blobs SET body = ? WHERE id = 2", stringValue(at)))

			want := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "row"}}
			cl.fails(t, want, sqlStep("INSERT INTO blobs (id, body) VALUES (3, ?)", stringValue(over)))
			cl.fails(t, want, sqlStep("DELETE FROM blobs WHERE id = 2"), sqlStep("UPDATE blobs SET body = ? WHERE id = 1", stringValue(over)))
			r := cl.batch(t, sqlStep("SELECT id FROM blobs"))[0]
			if r.GetCount() != 2 {
				t.Errorf("SELECT after the failed batches has the count %d, want 2", r.GetCount())
			}
		},
	})
}

// ORDER BY that is not the order of the primary key holds the rows to sort
// them. The rows, with the ids that ExecuteTx keeps for the result, take
// exactly 64 MiB, and sort. One row more fails with SIZE_LIMIT_EXCEEDED and
// limit=statement_memory, in a batch and in a Query. A statement that reads
// the rows in the order of the key, or holds fewer rows, still runs.
func TestASortOverTheWorkingMemoryLimitFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		large:          true,
		run: func(t *testing.T, c combination) {
			tbl := blobsTable(t)
			first := blobBody(t, tbl, 1, "a", rowMaxBytes, false)
			s1 := blobRowMemorySize(t, tbl, 1, first)
			secondMem := statementMemoryMaxBytes - sortBlobRowSize(s1) - (access.SortRowOverhead + access.ValueSlotBytes) - idsSize(1, 2)
			second := blobBodyForMemory(t, tbl, 2, "b", secondMem)
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createBlobs))
			cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (1, ?)", stringValue(first)))
			cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (2, ?)", stringValue(second)))

			const sorted = "SELECT id FROM blobs ORDER BY body"
			idColumn := []*osmiav1.Column{{Name: "id", Type: "INT64"}}
			cl.checkBoth(t, sorted, nil, idColumn, []*osmiav1.Row{values(int64Value(1)), values(int64Value(2))}, true)

			cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (3, 'c')"))
			want := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "statement_memory"}}
			cl.fails(t, want, sqlStep(sorted))
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sorted})
			checkFailure(t, "Query of "+sorted, got, want)
			three := []*osmiav1.Row{values(int64Value(1)), values(int64Value(2)), values(int64Value(3))}
			cl.checkBoth(t, "SELECT id FROM blobs ORDER BY id", nil, idColumn, three, true)
			cl.checkBoth(t, "SELECT id FROM blobs WHERE id >= 2 ORDER BY body DESC", nil, idColumn, []*osmiav1.Row{values(int64Value(3)), values(int64Value(2))}, true)
		},
	})
}

// A SELECT whose rows ExecuteTx returns, a DELETE, and an UPDATE hold their
// rows until they end, and the working memory of the statement counts them.
// Each statement runs with exactly 64 MiB of rows, and fails with one byte
// more with SIZE_LIMIT_EXCEEDED and limit=statement_memory. The failed batch
// writes nothing. ExecuteTx counts the values that it keeps for the result,
// the ids, over the rows that the SELECT holds to sort them; Query streams
// the result, and does not count it. The UPDATE counts the row before and
// the row after.
func TestTheRowsThatAStatementCollectsCountInTheWorkingMemory(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		large:          true,
		run: func(t *testing.T, c combination) {
			tbl := blobsTable(t)
			first := blobBody(t, tbl, 1, "a", rowMaxBytes, false)
			s1 := blobRowMemorySize(t, tbl, 1, first)
			// The rows 1 and 2 have 64 MiB together, and the rows 1 and 3 one
			// byte more: as a DELETE holds them, or, with second and third,
			// as ORDER BY holds them with their ids in the result of a SELECT.
			sortOverhead := access.SortRowOverhead + access.ValueSlotBytes
			second := blobBodyForMemory(t, tbl, 2, "b", statementMemoryMaxBytes-sortBlobRowSize(s1)-sortOverhead-idsSize(1, 2))
			third := blobBodyForMemory(t, tbl, 3, "c", statementMemoryMaxBytes-sortBlobRowSize(s1)-sortOverhead-idsSize(1, 3)+1)
			secondDeleted := blobBodyForMemory(t, tbl, 2, "d", statementMemoryMaxBytes-s1)
			thirdDeleted := blobBodyForMemory(t, tbl, 3, "e", statementMemoryMaxBytes-s1+1)
			// An UPDATE of the row 1 to the body at holds 64 MiB: the row
			// before and the row after. The body over makes the row after one
			// byte larger.
			at := blobBodyForMemory(t, tbl, 1, "u", statementMemoryMaxBytes-s1)
			over := blobBodyForMemory(t, tbl, 1, "v", statementMemoryMaxBytes-s1+1)
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createBlobs))
			cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (1, ?)", stringValue(first)))
			cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (2, ?)", stringValue(second)))
			cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (3, ?)", stringValue(third)))
			want := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "statement_memory"}}
			idColumn := []*osmiav1.Column{{Name: "id", Type: "INT64"}}

			const selectOver = "SELECT id FROM blobs WHERE id <> 2 ORDER BY body"
			cl.fails(t, want, sqlStep(selectOver))
			got, res := cl.query(t, &osmiav1.QueryRequest{Sql: selectOver})
			if got.code != 0 {
				t.Fatalf("Query of %s = %v, want the rows", selectOver, got)
			}
			checkRowSet(t, "Query of "+selectOver, res.GetColumns(), res.GetRows(), idColumn, []*osmiav1.Row{values(int64Value(1)), values(int64Value(3))}, true)
			const selectAt = "SELECT id FROM blobs WHERE id <> 3 ORDER BY body"
			r := cl.batch(t, sqlStep(selectAt))[0]
			checkResult(t, "ExecuteTx of "+selectAt, r, idColumn, []*osmiav1.Row{values(int64Value(1)), values(int64Value(2))}, true)

			cl.batch(t, sqlStep("DELETE FROM blobs WHERE id >= 2"))
			cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (2, ?)", stringValue(secondDeleted)))
			cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (3, ?)", stringValue(thirdDeleted)))
			cl.fails(t, want, sqlStep("DELETE FROM blobs WHERE id <> 2"))
			if r := cl.batch(t, sqlStep("DELETE FROM blobs WHERE id <> 3"))[0]; r.GetCount() != 2 {
				t.Errorf("DELETE of the rows 1 and 2 has the count %d, want 2", r.GetCount())
			}

			cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (1, ?)", stringValue(first)))
			cl.fails(t, want, sqlStep("UPDATE blobs SET body = ? WHERE id = 1", stringValue(over)))
			if r := cl.batch(t, sqlStep("UPDATE blobs SET body = ? WHERE id = 1", stringValue(at)))[0]; r.GetCount() != 1 {
				t.Errorf("UPDATE of the row 1 has the count %d, want 1", r.GetCount())
			}
			cl.checkBoth(t, "SELECT id FROM blobs WHERE body = ?", []*osmiav1.Value{stringValue(at)}, idColumn, []*osmiav1.Row{values(int64Value(1))}, true)
		},
	})
}

// idsSize returns the size of the values ids in the result of a statement,
// as the working memory of the statement counts them.
func idsSize(ids ...int64) int {
	n := 0
	for _, id := range ids {
		n += access.CollectedRowSize([]types.Value{types.Int64Value(id)})
	}
	return n
}

// Multi-index bitmap combination charges its RoaringBitmap working memory
// against the 64 MiB statement_memory limit. Holding near-64 MiB working
// memory in an outer ORDER BY sort within the same statement succeeds when
// the bitmap subquery matches no rows (0 bytes of bitmap containers), fails
// with SIZE_LIMIT_EXCEEDED (limit=statement_memory) when the multi-index
// bitmap combination allocates non-empty RoaringBitmaps, and succeeds once
// enough working memory headroom is freed. Marker values in indexed columns
// and parameters stay out of the error and logs (EL-1).
func TestBitmapCombinationOverWorkingMemoryLimitFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		large:          true,
		run: func(t *testing.T, c combination) {
			tbl := blobsTable(t)
			first := blobBody(t, tbl, 1, "a", rowMaxBytes, false)
			s1 := blobRowMemorySize(t, tbl, 1, first)
			// Leave 128 B below 64 MiB after the outer sort and two (INT64, BOOL)
			// result rows in ExecuteTx: enough when bitmaps are empty, but smaller
			// than the RoaringBitmaps built for 300 matching rows across two indexes.
			resultRows := 2 * access.CollectedRowSize([]types.Value{types.Int64Value(0), types.BoolValue(false)})
			sortOverhead := access.SortRowOverhead + access.ValueSlotBytes
			base := statementMemoryMaxBytes - sortBlobRowSize(s1) - sortOverhead - resultRows
			tight := blobBodyForMemory(t, tbl, 2, "b", base-128)
			roomy := blobBodyForMemory(t, tbl, 2, "b", base-8192)

			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createBlobs),
				sqlStep("CREATE TABLE bm (id INT64, a STRING, b STRING, PRIMARY KEY (id), INDEX (a), INDEX (b))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO blobs (id, body) VALUES (1, ?)", stringValue(first)),
				sqlStep("INSERT INTO blobs (id, body) VALUES (2, ?)", stringValue(tight)),
			)
			var vals strings.Builder
			vals.WriteString("INSERT INTO bm (id, a, b) VALUES ")
			// Interleave matching and non-matching rows so the RoaringBitmaps
			// cannot collapse into a single run container (300 non-contiguous
			// row IDs take >600 B per bitmap, >1200 B combined during AND).
			for i := 1; i <= 600; i++ {
				if i > 1 {
					vals.WriteString(", ")
				}
				if i%2 == 0 {
					fmt.Fprintf(&vals, "(%d, '%s', '%s')", i, markerSQLLiteral, markerParameter)
				} else {
					fmt.Fprintf(&vals, "(%d, 'other-a', 'other-b')", i)
				}
			}
			cl.batch(t, sqlStep(vals.String()))

			const (
				emptySQL = "SELECT b.id, EXISTS (SELECT 1 FROM bm AS x WHERE x.a = ? AND x.b = ?) AS ok FROM blobs AS b ORDER BY b.body"
				hitSQL   = "SELECT b.id, EXISTS (SELECT 1 FROM bm AS x WHERE x.a = ? AND x.b = ?) AS ok FROM blobs AS b ORDER BY b.body"
			)
			hitParams := []*osmiav1.Value{stringValue(markerSQLLiteral), stringValue(markerParameter)}
			emptyParams := []*osmiav1.Value{stringValue("no-match-a"), stringValue("no-match-b")}

			// Verify EXPLAIN plans the subquery as a multi-index bitmap combination on (a, b).
			cl.checkBoth(t, "EXPLAIN "+hitSQL, hitParams, explainColumns, []*osmiav1.Row{
				keyReadAs("x", "bm", "INDEX", "a", "a"),
				keyReadAs("x", "bm", "INDEX", "b", "b"),
				readAs("b", "blobs"),
			}, true)

			// 1. With 0 matching rows (empty bitmaps), tight headroom succeeds.
			resCols := cols("id", "INT64", "ok", "BOOL")
			cl.checkBoth(t, emptySQL, emptyParams, resCols, []*osmiav1.Row{
				values(int64Value(1), boolValue(false)),
				values(int64Value(2), boolValue(false)),
			}, true)

			// 2. With 100 matching rows across INDEX (a) AND INDEX (b), RoaringBitmap
			// combination crosses 64 MiB and fails with SIZE_LIMIT_EXCEEDED(statement_memory).
			want := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "statement_memory"}}
			cl.fails(t, want, sqlStep(hitSQL, hitParams...))
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: hitSQL, Params: hitParams})
			checkFailure(t, "Query of multi-index bitmap over statement_memory", got, want)

			// 3. Freeing 8 KiB headroom lets the exact same multi-index bitmap query succeed.
			cl.batch(t, sqlStep("UPDATE blobs SET body = ? WHERE id = 2", stringValue(roomy)))
			cl.checkBoth(t, hitSQL, hitParams, resCols, []*osmiav1.Row{
				values(int64Value(1), boolValue(true)),
				values(int64Value(2), boolValue(true)),
			}, true)
		},
	})
}
