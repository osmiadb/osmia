package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file check the limits of the size of a row and of the
// working memory of a statement at their boundary values.

// rowMaxBytes is the limit of the size of a row, counted in the bytes
// of the encoded value of the row.
const rowMaxBytes = 32 << 20

// The table of the tests of this file.
const (
	createBlobs            = "CREATE TABLE blobs (id INT64, body STRING, PRIMARY KEY (id))"
	createBlobsHistorySeed = "CREATE TABLE blobs_history_seed (id INT64, body STRING, PRIMARY KEY (id))"
)

// probeBlobRowValueOverhead measures the exact encoded value overhead (in bytes)
// for a row of blobs (id INT64, body STRING) whose body uses a 4-byte length
// prefix (same as a 32 MiB body), using only system.table_stats and /metrics.
// shared must match the SHARED clause of blobs. It creates blobs_history_seed
// and leaves its seeded rows in place without deleting or dropping them, so it
// must be called at most once per server.
func probeBlobRowValueOverhead(t *testing.T, s *osmiaServer, cl *client, shared bool) int {
	t.Helper()
	// Push shard_0's conflict history past meta's DDL entry using a separate
	// seed table whose rows are never deleted, avoiding overlapping pending
	// DELETE keys in osmia_tx_history_bytes while measuring one row's key delta.
	createSeed := createBlobsHistorySeed
	if shared {
		createSeed += " SHARED"
	}
	cl.execDDL(t, sqlStep(createSeed))
	var bulk strings.Builder
	bulk.WriteString("INSERT INTO blobs_history_seed (id, body) VALUES ")
	for i := range 256 {
		if i > 0 {
			bulk.WriteString(", ")
		}
		fmt.Fprintf(&bulk, "(%d, '')", 500000+i)
	}
	if _, err := cl.rawTx(t.Context(), sqlBatch(bulk.String())); err != nil {
		t.Fatalf("seed shard_0 history: %v", err)
	}
	const sampleLen = 2 << 20 // 2 MiB shares the 4-byte varint length prefix with 32 MiB.
	// Measure the row key length with an inline value (< 16 KiB) so
	// osmia_tx_history_bytes does not also count an external row_cell key.
	hBefore, _ := historyCounts(t, s)
	if _, err := cl.rawTx(t.Context(), sqlBatch("INSERT INTO blobs (id, body) VALUES (999999, '')")); err != nil {
		t.Fatalf("insert key probe row: %v", err)
	}
	hAfter, _ := historyCounts(t, s)
	if _, err := cl.rawTx(t.Context(), sqlBatch("DELETE FROM blobs WHERE id = 999999")); err != nil {
		t.Fatalf("delete key probe row: %v", err)
	}
	if _, err := cl.rawTx(t.Context(), sqlBatch(sqlRepeatInsert("blobs", "id", "body", 999999, 'p', sampleLen))); err != nil {
		t.Fatalf("insert probe row: %v", err)
	}
	total := tableSizeBytes(t, cl, "blobs")
	if _, err := cl.rawTx(t.Context(), sqlBatch("DELETE FROM blobs WHERE id = 999999")); err != nil {
		t.Fatalf("delete probe row: %v", err)
	}
	keyLen := int(hAfter - hBefore)
	if keyLen <= 0 {
		t.Fatalf("measured blob keyLen = %d, want > 0", keyLen)
	}
	valLen := total - keyLen
	return valLen - sampleLen
}

// A row whose value has exactly 32 MiB is written by INSERT and by UPDATE.
// A row with one byte more fails with SIZE_LIMIT_EXCEEDED and limit=row, and
// the failed batch writes nothing. The table is SHARED and has no index, so
// the size that probeBlobRowValueOverhead measures is the size of the key and
// the value of the row alone.
func TestARowOverTheSizeLimitFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createBlobs+" SHARED"))
			overhead := probeBlobRowValueOverhead(t, s, cl, true)
			at := strings.Repeat("a", rowMaxBytes-overhead)
			over := at + "a"
			cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (1, $p1)", stringValue(at)))
			cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (2, '')"), sqlStep("UPDATE blobs SET body = $p1 WHERE id = 2", stringValue(at)))

			want := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "row"}}
			cl.fails(t, want, sqlStep("INSERT INTO blobs (id, body) VALUES (3, $p1)", stringValue(over)))
			cl.fails(t, want, sqlStep("DELETE FROM blobs WHERE id = 2"), sqlStep("UPDATE blobs SET body = $p1 WHERE id = 1", stringValue(over)))
			r := cl.batch(t, sqlStep("SELECT id FROM blobs"))[0]
			if r.GetMatchedCount() != 2 {
				t.Errorf("SELECT after the failed batches has matched_count %d, want 2", r.GetMatchedCount())
			}
		},
	})
}

// ORDER BY that is not the order of the primary key holds the rows to sort
// them. Rows under 64 MiB sort, while exceeding 64 MiB fails with
// SIZE_LIMIT_EXCEEDED and limit=statement_memory, in a batch and in a Query. A
// statement that reads the rows in the order of the key, or holds fewer rows,
// still runs.
func TestASortOverTheWorkingMemoryLimitFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createBlobs))
			cl.batch(t,
				sqlStep(sqlRepeatInsert("blobs", "id", "body", 1, 'a', 31<<20)),
				sqlStep(sqlRepeatInsert("blobs", "id", "body", 2, 'b', 31<<20)),
			)

			const sorted = "SELECT id FROM blobs ORDER BY body"
			idColumn := []*osmiav1.Column{{Name: "id", Type: "INT64"}}
			cl.checkBoth(t, sorted, nil, idColumn, []*osmiav1.Row{values(int64Value(1)), values(int64Value(2))}, true)

			cl.batch(t, sqlStep(sqlRepeatInsert("blobs", "id", "body", 3, 'c', 3<<20)))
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
// Statements within 64 MiB run, and statements over 64 MiB fail with
// SIZE_LIMIT_EXCEEDED and limit=statement_memory. The failed batch writes
// nothing. ExecuteTx counts the values that it keeps for the result over the
// rows that the SELECT holds to sort them; Query streams the result, and does
// not count it. An UPDATE holds the row before and the row after when a
// stored value changes, and holds nothing without RETURNING (or only the row
// before with RETURNING) when no stored value changes.
func TestTheRowsThatAStatementCollectsCountInTheWorkingMemory(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createBlobs))
			cl.batch(t,
				sqlStep(sqlRepeatInsert("blobs", "id", "body", 1, 'a', 31<<20)),
				sqlStep(sqlRepeatInsert("blobs", "id", "body", 2, 'b', 31<<20)),
			)
			want := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "statement_memory"}}
			idColumn := []*osmiav1.Column{{Name: "id", Type: "INT64"}}

			// Sorting 2 x 31 MiB = 62 MiB fits in Query (streams result), while
			// ExecuteTx also collects the 2 x 31 MiB body result (124 MiB > 64 MiB).
			const selectBody = "SELECT body FROM blobs ORDER BY body"
			cl.fails(t, want, sqlStep(selectBody))
			got, res := cl.query(t, &osmiav1.QueryRequest{Sql: selectBody})
			if got.code != 0 || len(res.GetRows()) != 2 {
				t.Fatalf("Query of %s = %v rows=%d, want 2 rows", selectBody, got, len(res.GetRows()))
			}
			const selectID = "SELECT id FROM blobs ORDER BY body"
			r := cl.batch(t, sqlStep(selectID))[0]
			checkResult(t, "ExecuteTx of "+selectID, r, idColumn, []*osmiav1.Row{values(int64Value(1)), values(int64Value(2))}, true)

			// DELETE holds deleted rows: 3 rows (65 MiB) fail, 2 rows (62 MiB) succeed.
			cl.batch(t, sqlStep(sqlRepeatInsert("blobs", "id", "body", 3, 'c', 3<<20)))
			cl.fails(t, want, sqlStep("DELETE FROM blobs"))
			if r := cl.batch(t, sqlStep("DELETE FROM blobs WHERE id <> 3"))[0]; r.GetMatchedCount() != 2 {
				t.Errorf("DELETE of the rows 1 and 2 has matched_count %d, want 2", r.GetMatchedCount())
			}

			// UPDATE holds both old and new rows when a stored value changes
			// (32 MiB + 32 MiB > 64 MiB fails, while 32 MiB + 31 MiB < 64 MiB
			// succeeds). A no-op UPDATE holds neither row without RETURNING
			// and only the old row with RETURNING.
			cl.batch(t, sqlStep("DELETE FROM blobs"))
			overhead := probeBlobRowValueOverhead(t, s, cl, false)
			fullRow := strings.Repeat("a", rowMaxBytes-overhead)
			fullRowNext := strings.Repeat("b", rowMaxBytes-overhead)
			cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (1, $p1)", stringValue(fullRow)))
			if r := cl.batch(t, sqlStep("UPDATE blobs SET body = $p1 WHERE id = 1", stringValue(fullRow)))[0]; r.GetMatchedCount() != 1 || r.GetChangedCount() != 0 {
				t.Errorf("no-op UPDATE of the row 1 has counts (matched=%d changed=%d), want (1, 0)", r.GetMatchedCount(), r.GetChangedCount())
			}
			if r := cl.batch(t, sqlStep("UPDATE blobs SET body = $p1 WHERE id = 1 RETURNING id", stringValue(fullRow)))[0]; r.GetMatchedCount() != 1 || r.GetChangedCount() != 0 {
				t.Errorf("no-op UPDATE ... RETURNING id of the row 1 has counts (matched=%d changed=%d), want (1, 0)", r.GetMatchedCount(), r.GetChangedCount())
			}
			cl.fails(t, want, sqlStep("UPDATE blobs SET body = $p1 WHERE id = 1", stringValue(fullRowNext)))
			if r := cl.batch(t, sqlStep("UPDATE blobs SET body = $p1 WHERE id = 1", stringValue(strings.Repeat("u", 31<<20))))[0]; r.GetMatchedCount() != 1 || r.GetChangedCount() != 1 {
				t.Errorf("UPDATE of the row 1 has counts (matched=%d changed=%d), want (1, 1)", r.GetMatchedCount(), r.GetChangedCount())
			}
			cl.checkBoth(t, "SELECT id FROM blobs WHERE byte_length(body) = $p1", []*osmiav1.Value{int64Value(31 << 20)}, idColumn, []*osmiav1.Row{values(int64Value(1))}, true)
		},
	})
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createBlobs),
				sqlStep("CREATE TABLE bm (id INT64, a STRING, b STRING, PRIMARY KEY (id), INDEX (a), INDEX (b))"),
			)
			cl.batch(t,
				sqlStep(sqlRepeatInsert("blobs", "id", "body", 1, 'a', 31<<20)),
				sqlStep(sqlRepeatInsert("blobs", "id", "body", 2, 'b', 31<<20)),
				sqlStep("INSERT INTO blobs (id, body) VALUES (3, 'c')"),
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
				emptySQL = "SELECT b.id, EXISTS (SELECT 1 FROM bm AS x WHERE x.a = $p1 AND x.b = $p2) AS ok FROM blobs AS b ORDER BY b.body"
				hitSQL   = "SELECT b.id, EXISTS (SELECT 1 FROM bm AS x WHERE x.a = $p1 AND x.b = $p2) AS ok FROM blobs AS b ORDER BY b.body"
			)
			hitParams := []*osmiav1.Value{stringValue(markerSQLLiteral), stringValue(markerParameter)}
			emptyParams := []*osmiav1.Value{stringValue("no-match-a"), stringValue("no-match-b")}

			// Probe exact remaining headroom for row 3 under emptySQL so we leave
			// 128 B below 64 MiB for the tight case and 8 KiB for the roomy case.
			maxRow3 := probeMaxSize(t, "bitmap sort headroom", 1<<20, 3<<20, func(n int) bool {
				_, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
					sqlStep("UPDATE blobs SET body = (" + sqlRepeatQuery('c', n) + ") WHERE id = 3"),
					sqlStep(emptySQL, emptyParams...),
				}})
				return err == nil
			})
			cl.batch(t, sqlStep("UPDATE blobs SET body = ("+sqlRepeatQuery('c', maxRow3-128)+") WHERE id = 3"))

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
				values(int64Value(3), boolValue(false)),
			}, true)

			// 2. With 300 matching rows across INDEX (a) AND INDEX (b), RoaringBitmap
			// combination crosses 64 MiB and fails with SIZE_LIMIT_EXCEEDED(statement_memory).
			want := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "statement_memory"}}
			cl.fails(t, want, sqlStep(hitSQL, hitParams...))
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: hitSQL, Params: paramsOf(hitParams...)})
			checkFailure(t, "Query of multi-index bitmap over statement_memory", got, want)

			// 3. Freeing 8 KiB headroom lets the exact same multi-index bitmap query succeed.
			cl.batch(t, sqlStep("UPDATE blobs SET body = ("+sqlRepeatQuery('c', maxRow3-8192)+") WHERE id = 3"))
			cl.checkBoth(t, hitSQL, hitParams, resCols, []*osmiav1.Row{
				values(int64Value(1), boolValue(true)),
				values(int64Value(2), boolValue(true)),
				values(int64Value(3), boolValue(true)),
			}, true)
		},
	})
}
