package conformance

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

const (
	cellSplitBytes = 16 << 10
	cellBelowBytes = cellSplitBytes - 1
)

func makeMarkedBytes(prefix string, total int) []byte {
	out := make([]byte, total)
	copy(out, prefix)
	for i := len(prefix); i < total; i++ {
		out[i] = byte('a' + (i % 26))
	}
	return out
}

func makeMarkedString(prefix string, total int) string {
	return string(makeMarkedBytes(prefix, total))
}

func isProtoNull(v *osmiav1.Value) bool {
	if v == nil || v.GetKind() == nil {
		return true
	}
	_, ok := v.GetKind().(*osmiav1.Value_Null)
	return ok
}

func checkCellRow(t *testing.T, cl *client, sql string, wantNote int64, wantB []byte, wantS string, wantNull bool, params ...*osmiav1.Value) {
	t.Helper()
	r := cl.batch(t, sqlStep(sql, params...))[0]
	rows := r.GetRows().GetRows()
	if len(rows) != 1 {
		t.Fatalf("%s returned %d rows, want 1", sql, len(rows))
	}
	vals := rows[0].GetValues()
	if got := vals[0].GetInt64Value(); got != wantNote {
		t.Fatalf("%s note = %d, want %d", sql, got, wantNote)
	}
	if wantNull {
		if !isProtoNull(vals[1]) || !isProtoNull(vals[2]) {
			t.Fatalf("%s expected NULL payload columns, got b.null=%t s.null=%t", sql, isProtoNull(vals[1]), isProtoNull(vals[2]))
		}
		return
	}
	if isProtoNull(vals[1]) || !bytes.Equal(vals[1].GetBytesValue(), wantB) {
		t.Fatalf("%s b mismatch: null=%t len=%d want=%d", sql, isProtoNull(vals[1]), len(vals[1].GetBytesValue()), len(wantB))
	}
	if isProtoNull(vals[2]) || vals[2].GetStringValue() != wantS {
		t.Fatalf("%s s mismatch: null=%t len=%d want=%d", sql, isProtoNull(vals[2]), len(vals[2].GetStringValue()), len(wantS))
	}
}

func TestCellThresholdTransitions(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE cell_tr (id INT64, note INT64, b Nullable(BYTES), s Nullable(STRING), PRIMARY KEY (id))"))

			bBelow := makeMarkedBytes("bb-", cellBelowBytes)
			sBelow := makeMarkedString("sb-", cellBelowBytes)
			bAt := makeMarkedBytes("ba-", cellSplitBytes)
			sAt := makeMarkedString("sa-", cellSplitBytes)
			bBig := makeMarkedBytes("bg-", 20000)
			sBig := makeMarkedString("sg-", 20000)
			bShrink := makeMarkedBytes("bs-", cellBelowBytes)
			sShrink := makeMarkedString("ss-", cellBelowBytes)

			// INSERT below (16,383 B) and at (16,384 B) threshold.
			cl.batch(t,
				sqlStep("INSERT INTO cell_tr (id, note, b, s) VALUES (1, 1, $p1, $p2)", bytesValue(bBelow...), stringValue(sBelow)),
				sqlStep("INSERT INTO cell_tr (id, note, b, s) VALUES (2, 1, $p1, $p2)", bytesValue(bAt...), stringValue(sAt)),
			)
			const readSQL = "SELECT note, b, s FROM cell_tr WHERE id = $p1"
			checkCellRow(t, cl, readSQL, 1, bBelow, sBelow, false, int64Value(1))
			checkCellRow(t, cl, readSQL, 1, bAt, sAt, false, int64Value(2))

			// Grow 16,383 -> 16,384 -> 20,000, small-column UPDATE, shrink 20,000 -> 16,384 -> 16,383.
			cl.batch(t, sqlStep("UPDATE cell_tr SET b = $p1, s = $p2 WHERE id = 1", bytesValue(bAt...), stringValue(sAt)))
			checkCellRow(t, cl, readSQL, 1, bAt, sAt, false, int64Value(1))

			cl.batch(t, sqlStep("UPDATE cell_tr SET b = $p1, s = $p2 WHERE id = 1", bytesValue(bBig...), stringValue(sBig)))
			checkCellRow(t, cl, readSQL, 1, bBig, sBig, false, int64Value(1))

			cl.batch(t, sqlStep("UPDATE cell_tr SET note = 2 WHERE id = 1"))
			checkCellRow(t, cl, readSQL, 2, bBig, sBig, false, int64Value(1))

			cl.batch(t, sqlStep("UPDATE cell_tr SET b = $p1, s = $p2 WHERE id = 1", bytesValue(bAt...), stringValue(sAt)))
			checkCellRow(t, cl, readSQL, 2, bAt, sAt, false, int64Value(1))

			cl.batch(t, sqlStep("UPDATE cell_tr SET b = $p1, s = $p2 WHERE id = 1", bytesValue(bShrink...), stringValue(sShrink)))
			checkCellRow(t, cl, readSQL, 2, bShrink, sShrink, false, int64Value(1))

			// Transitions through NULL on both sides of the threshold.
			cl.batch(t, sqlStep("UPDATE cell_tr SET b = NULL, s = NULL WHERE id = 1"))
			checkCellRow(t, cl, readSQL, 2, nil, "", true, int64Value(1))

			cl.batch(t, sqlStep("UPDATE cell_tr SET b = $p1, s = $p2 WHERE id = 1", bytesValue(bAt...), stringValue(sAt)))
			checkCellRow(t, cl, readSQL, 2, bAt, sAt, false, int64Value(1))

			cl.batch(t, sqlStep("UPDATE cell_tr SET b = NULL, s = NULL WHERE id = 1"))
			checkCellRow(t, cl, readSQL, 2, nil, "", true, int64Value(1))

			// Untouched row 2 must remain identical.
			checkCellRow(t, cl, readSQL, 1, bAt, sAt, false, int64Value(2))
		},
	})
}

func TestCellMaxKey4096RowSurvivesRestart(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	s1 := startScaleServer(t, dir, false, scaleCapNone{})
	s1.cl.execDDL(t,
		sqlStep("CREATE TABLE maxk_probe (id STRING, PRIMARY KEY (id)) SHARED"),
		sqlStep("CREATE TABLE maxk (id STRING, note INT64, b BYTES, s STRING, PRIMARY KEY (id)) SHARED"),
		sqlStep("CREATE TABLE edge (id INT64, note INT64, b Nullable(BYTES), s Nullable(STRING), PRIMARY KEY (id))"),
	)
	sz := measureStringKeyTable(t, s1.s, s1.cl, "maxk_probe")
	pkLen := maxKeyBytes - sz.baseKey
	pk1 := "a" + strings.Repeat("x", pkLen-1)
	pk2 := "b" + strings.Repeat("y", pkLen-1)
	if key, _ := sz.rowBytes(pk1); key != maxKeyBytes {
		t.Fatalf("pk1 encoded key len = %d, want %d", key, maxKeyBytes)
	}
	b16 := makeMarkedBytes("mkb-", cellSplitBytes)
	s16 := makeMarkedString("mks-", cellSplitBytes)
	bBelow := makeMarkedBytes("eb-", cellBelowBytes)
	sBelow := makeMarkedString("es-", cellBelowBytes)

	// Confirm +1 B on the PK fails with INVALID_VALUE.
	s1.cl.fails(t,
		failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"},
		sqlStep("INSERT INTO maxk (id, note, b, s) VALUES ($p1, 1, $p2, $p3)", stringValue(pk1+"z"), bytesValue(b16...), stringValue(s16)),
	)

	// INSERT 4,096 B PK + 16 KiB cell, small UPDATE, then PK change (DELETE + INSERT).
	s1.cl.batch(t, sqlStep("INSERT INTO maxk (id, note, b, s) VALUES ($p1, 1, $p2, $p3)", stringValue(pk1), bytesValue(b16...), stringValue(s16)))
	s1.cl.batch(t, sqlStep("UPDATE maxk SET note = 2 WHERE id = $p1", stringValue(pk1)))
	const readSQL = "SELECT note, b, s FROM maxk WHERE id = $p1"
	checkCellRow(t, s1.cl, readSQL, 2, b16, s16, false, stringValue(pk1))

	s1.cl.batch(t,
		sqlStep("DELETE FROM maxk WHERE id = $p1", stringValue(pk1)),
		sqlStep("INSERT INTO maxk (id, note, b, s) VALUES ($p1, 3, $p2, $p3)", stringValue(pk2), bytesValue(b16...), stringValue(s16)),
	)
	s1.cl.batch(t,
		sqlStep("INSERT INTO edge (id, note, b, s) VALUES (1, 1, $p1, $p2)", bytesValue(bBelow...), stringValue(sBelow)),
		sqlStep("INSERT INTO edge (id, note, b, s) VALUES (2, 1, $p1, $p2)", bytesValue(b16...), stringValue(s16)),
	)
	s1.stopped(t)

	// Restart and verify both max-key cell row and 16,383 / 16,384 edge rows.
	s2 := startScaleServer(t, dir, false, scaleCapNone{})
	if r := s2.cl.batch(t, sqlStep(readSQL, stringValue(pk1)))[0]; len(r.GetRows().GetRows()) != 0 {
		t.Fatalf("old pk1 still present after restart")
	}
	checkCellRow(t, s2.cl, readSQL, 3, b16, s16, false, stringValue(pk2))
	checkCellRow(t, s2.cl, "SELECT note, b, s FROM edge WHERE id = $p1", 1, bBelow, sBelow, false, int64Value(1))
	checkCellRow(t, s2.cl, "SELECT note, b, s FROM edge WHERE id = $p1", 1, b16, s16, false, int64Value(2))

	s2.cl.batch(t, sqlStep("DELETE FROM maxk WHERE id = $p1", stringValue(pk2)))
	s2.stopped(t)

	s3 := startScaleServer(t, dir, false, scaleCapNone{})
	if r := s3.cl.batch(t, sqlStep("SELECT id FROM maxk"))[0]; len(r.GetRows().GetRows()) != 0 {
		t.Fatalf("deleted pk2 reappeared after restart")
	}
	s3.stopped(t)
}

func TestCellRowSizeLimit32MiB(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE cell32 (id INT64, body BYTES, PRIMARY KEY (id)) SHARED"))
			maxBody := probeMaxSize(t, "cell32 row limit", rowMaxBytes-64, rowMaxBytes, func(n int) bool {
				_, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
					sqlStep("INSERT INTO cell32 (id, body) VALUES (1, $p1)", bytesValue(make([]byte, n)...)),
					sqlStep("DELETE FROM cell32 WHERE id = 1"),
				}})
				return err == nil
			})
			at := make([]byte, maxBody)
			for i := range at {
				at[i] = byte('A' + i%26)
			}
			over := append(slices.Clone(at), 'Z')

			cl.batch(t, sqlStep("INSERT INTO cell32 (id, body) VALUES (1, $p1)", bytesValue(at...)))
			cl.batch(t, sqlStep("INSERT INTO cell32 (id, body) VALUES (2, $p1)", bytesValue()), sqlStep("UPDATE cell32 SET body = $p1 WHERE id = 2", bytesValue(at...)))

			want := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "row"}}
			cl.fails(t, want, sqlStep("INSERT INTO cell32 (id, body) VALUES (3, $p1)", bytesValue(over...)))
			cl.fails(t, want, sqlStep("DELETE FROM cell32 WHERE id = 2"), sqlStep("UPDATE cell32 SET body = $p1 WHERE id = 1", bytesValue(over...)))

			r := cl.batch(t, sqlStep("SELECT id, byte_length(body) FROM cell32 ORDER BY id"))[0]
			rows := r.GetRows().GetRows()
			if len(rows) != 2 {
				t.Fatalf("SELECT rows = %d, want 2", len(rows))
			}
			for i, row := range rows {
				if row.GetValues()[0].GetInt64Value() != int64(i+1) || row.GetValues()[1].GetInt64Value() != int64(len(at)) {
					t.Fatalf("row %d = %v, want id=%d len=%d", i, row.GetValues(), i+1, len(at))
				}
			}
		},
	})
}

func insertPairBatchSteps(table string, startID, count int, c1, c2 *osmiav1.Value, note int64) []*osmiav1.SqlStep {
	const batch = 200
	var steps []*osmiav1.SqlStep
	for off := 0; off < count; off += batch {
		end := min(off+batch, count)
		var b strings.Builder
		fmt.Fprintf(&b, "INSERT INTO %s (id, note, c1, c2) VALUES ", table)
		for i := off; i < end; i++ {
			if i > off {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "(%d, %d, $p1, $p2)", startID+i, note)
		}
		steps = append(steps, sqlStep(b.String(), c1, c2))
	}
	return steps
}

func insertLimBatchSteps(table string, startID, count int, c1, c2 *osmiav1.Value, note int64) []*osmiav1.SqlStep {
	const batch = 200
	var steps []*osmiav1.SqlStep
	for off := 0; off < count; off += batch {
		end := min(off+batch, count)
		var b strings.Builder
		fmt.Fprintf(&b, "INSERT INTO %s (id, note, tag, ord, c1, c2) VALUES ", table)
		for i := off; i < end; i++ {
			if i > off {
				b.WriteString(", ")
			}
			id := startID + i
			fmt.Fprintf(&b, "(%d, %d, %d, %d, $p1, $p2)", id, note, id, id)
		}
		steps = append(steps, sqlStep(b.String(), c1, c2))
	}
	return steps
}

func TestCellLimitParity64MiB(t *testing.T) {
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
				sqlStep("CREATE TABLE tx_inl (id INT64, note INT64, c1 BYTES, c2 BYTES, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TABLE tx_ext (id INT64, note INT64, c1 BYTES, c2 BYTES, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TABLE tx_1m (id INT64, note INT64, body BYTES, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TABLE lim_inl (id INT64, note INT64, tag INT64, ord INT64, c1 STRING, c2 STRING, PRIMARY KEY (id), INDEX (note), INDEX (ord))"),
				sqlStep("CREATE TABLE lim_ext (id INT64, note INT64, tag INT64, ord INT64, c1 STRING, c2 STRING, PRIMARY KEY (id), INDEX (note), INDEX (ord))"),
			)

			// 1. 64 MiB TX_TOO_LARGE (limit=writes) parity with writes deleting no cell.
			b12k := bytesValue(bytes.Repeat([]byte("a"), 12000)...)
			b24k := bytesValue(bytes.Repeat([]byte("a"), 24000)...)
			bEmpty := bytesValue()
			measureOne := func(table string, c1, c2 *osmiav1.Value) int {
				cl.batch(t, sqlStep(fmt.Sprintf("INSERT INTO %s (id, note, c1, c2) VALUES (1, 1, $p1, $p2)", table), c1, c2))
				n := tableSizeBytes(t, cl, table)
				cl.batch(t, sqlStep(fmt.Sprintf("DELETE FROM %s WHERE id = 1", table)))
				return n
			}
			rowInl := measureOne("tx_inl", b12k, b12k)
			rowExt := measureOne("tx_ext", b24k, bEmpty)
			if rowInl != rowExt {
				t.Fatalf("encoded row size mismatch: inline=%d external=%d", rowInl, rowExt)
			}

			// Measure overhead for inline 2-byte-varint filler rows (c1, c2 in [128, 16383])
			// and external 3-byte-varint filler rows (c1 in [16384, 2097150], c2 empty).
			inlFillOH := measureOne("tx_inl", bytesValue(bytes.Repeat([]byte("f"), 5000)...), bytesValue(bytes.Repeat([]byte("f"), 5000)...)) - 10000
			extFillOH := rowExt - 24000
			fullCount := (maxTxWriteBytes - 40000) / rowInl
			rem := maxTxWriteBytes - fullCount*rowInl

			// Build exact-limit and +1 B batches deleting no cell.
			wantWrites := failure{code: connect.CodeResourceExhausted, reason: "TX_TOO_LARGE", metadata: map[string]string{"limit": "writes"}}
			for _, tc := range []struct {
				table string
				c1    *osmiav1.Value
				c2    *osmiav1.Value
				fill  func(target int) []*osmiav1.SqlStep
			}{
				{
					table: "tx_inl",
					c1:    b12k,
					c2:    b12k,
					fill: func(target int) []*osmiav1.SqlStep {
						// Split target into 3 rows whose columns all stay in [128, 16383].
						var steps []*osmiav1.SqlStep
						part := target / 3
						for i := range 3 {
							want := part
							if i == 2 {
								want = target - 2*part
							}
							payload := want - inlFillOH
							h := payload / 2
							steps = append(steps, sqlStep("INSERT INTO tx_inl (id, note, c1, c2) VALUES ($p1, 1, $p2, $p3)",
								int64Value(int64(10000+i)),
								bytesValue(bytes.Repeat([]byte("x"), h)...),
								bytesValue(bytes.Repeat([]byte("y"), payload-h)...),
							))
						}
						return steps
					},
				},
				{
					table: "tx_ext",
					c1:    b24k,
					c2:    bEmpty,
					fill: func(target int) []*osmiav1.SqlStep {
						payload := target - extFillOH
						return []*osmiav1.SqlStep{
							sqlStep("INSERT INTO tx_ext (id, note, c1, c2) VALUES (10000, 1, $p1, $p2)",
								bytesValue(bytes.Repeat([]byte("x"), payload)...),
								bEmpty,
							),
						}
					},
				},
			} {
				overSteps := append(insertPairBatchSteps(tc.table, 1, fullCount, tc.c1, tc.c2, 1), tc.fill(rem+1)...)
				out, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: overSteps})
				if out.code != wantWrites.code || out.reason != wantWrites.reason || out.metadata["limit"] != "writes" {
					t.Fatalf("%s 64 MiB + 1 B insert = %+v, want TX_TOO_LARGE limit=writes", tc.table, out)
				}
				okSteps := append(insertPairBatchSteps(tc.table, 1, fullCount, tc.c1, tc.c2, 1), tc.fill(rem)...)
				cl.batch(t, okSteps...)
				if got := tableSizeBytes(t, cl, tc.table); got != maxTxWriteBytes {
					t.Fatalf("%s tableSizeBytes after exact 64 MiB batch = %d, want %d", tc.table, got, maxTxWriteBytes)
				}
			}

			// Small-column UPDATE across untouched 1 MiB rows still meets 64 MiB TX_TOO_LARGE.
			// Issue one single-row UPDATE step per row so per-statement memory stays ~2 MiB
			// while the transaction's cumulative write accounting crosses 64 MiB.
			oneMiB := bytesValue(bytes.Repeat([]byte("m"), 1<<20)...)
			cl.batch(t, sqlStep("INSERT INTO tx_1m (id, note, body) VALUES (1, 1, $p1)", oneMiB))
			row1M := tableSizeBytes(t, cl, "tx_1m")
			fit := maxTxWriteBytes / row1M
			for i := 2; i <= fit+1; i++ {
				cl.batch(t, sqlStep("INSERT INTO tx_1m (id, note, body) VALUES ($p1, 1, $p2)", int64Value(int64(i)), oneMiB))
			}
			updSteps := func(count int, note int64) []*osmiav1.SqlStep {
				steps := make([]*osmiav1.SqlStep, count)
				for i := range count {
					steps[i] = sqlStep("UPDATE tx_1m SET note = $p1 WHERE id = $p2", int64Value(note), int64Value(int64(i+1)))
				}
				return steps
			}
			updOK := cl.batch(t, updSteps(fit, 2)...)
			if len(updOK) != fit {
				t.Fatalf("small UPDATE across %d 1 MiB rows returned %d results, want %d", fit, len(updOK), fit)
			}
			for i, r := range updOK {
				if r.GetChangedCount() != 1 {
					t.Fatalf("small UPDATE step %d changed %d, want 1", i, r.GetChangedCount())
				}
			}
			outOver, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: updSteps(fit+1, 3)})
			if outOver.code != wantWrites.code || outOver.reason != wantWrites.reason || outOver.metadata["limit"] != "writes" {
				t.Fatalf("small UPDATE across %d 1 MiB rows = %+v, want TX_TOO_LARGE limit=writes", fit+1, outOver)
			}

			// 2. 64 MiB statement_memory and 64 MiB page scan parity across
			// < 16 KiB vs >= 16 KiB, both unsealed and sealed (.cpart).
			const (
				heavyRows = 2900
				tinyRows  = 8192 - heavyRows
			)
			s12a := stringValue(strings.Repeat("a", 12000))
			s12b := stringValue(strings.Repeat("b", 12000))
			s24 := stringValue(strings.Repeat("a", 24000))
			sEmpty := stringValue("")

			for _, st := range insertLimBatchSteps("lim_inl", 1, heavyRows, s12a, s12b, 1) {
				cl.batch(t, st)
			}
			for _, st := range insertLimBatchSteps("lim_ext", 1, heavyRows, s24, sEmpty, 1) {
				cl.batch(t, st)
			}
			if got := gauge(t, s, "osmia_columnar_parts"); got != 0 {
				t.Fatalf("expected unsealed tables before tiny padding, got osmia_columnar_parts=%v", got)
			}
			if inlSz, extSz := tableSizeBytes(t, cl, "lim_inl"), tableSizeBytes(t, cl, "lim_ext"); inlSz != extSz {
				t.Fatalf("lim table size mismatch: inline=%d external=%d", inlSz, extSz)
			}

			measureLimits := func(phase, table string) (maxSortK int, bitmapIDs, scanIDs []int64) {
				t.Helper()
				sortSQL := fmt.Sprintf("SELECT id FROM %s WHERE tag <= $p1 ORDER BY tag", table)
				maxSortK = probeMaxSize(t, phase+" "+table+" statement_memory", 2500, heavyRows, func(k int) bool {
					got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sortSQL, Params: paramsOf(int64Value(int64(k)))})
					return got.code == 0
				})
				wantMem := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "statement_memory"}}
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sortSQL, Params: paramsOf(int64Value(int64(maxSortK + 1)))})
				checkFailure(t, fmt.Sprintf("%s %s sort k=%d", phase, table, maxSortK+1), got, wantMem)

				pageCutoff := func(sql string) []int64 {
					t.Helper()
					out, resp := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 10000})
					if out.code != 0 || resp.GetNextPageToken() == "" {
						t.Fatalf("%s %q page scan cutoff failed: out=%+v next=%q", phase, sql, out, resp.GetNextPageToken())
					}
					return rowInt64s(resp.GetRows(), 0)
				}
				// The first query pages over a bitmap, the second in primary key order.
				bitmapIDs = pageCutoff(fmt.Sprintf("SELECT id FROM %s WHERE note = 1 ORDER BY note, ord, id", table))
				scanIDs = pageCutoff(fmt.Sprintf("SELECT id FROM %s ORDER BY id", table))
				return maxSortK, bitmapIDs, scanIDs
			}

			unsealedInlK, unsealedInlIDs, unsealedInlScanIDs := measureLimits("unsealed", "lim_inl")
			unsealedExtK, unsealedExtIDs, unsealedExtScanIDs := measureLimits("unsealed", "lim_ext")
			if unsealedInlK != unsealedExtK {
				t.Fatalf("unsealed statement_memory cutoff mismatch: inline=%d external=%d", unsealedInlK, unsealedExtK)
			}
			if !slices.Equal(unsealedInlIDs, unsealedExtIDs) {
				t.Fatalf("unsealed page scan cutoff mismatch: inline=%d rows external=%d rows", len(unsealedInlIDs), len(unsealedExtIDs))
			}
			if !slices.Equal(unsealedInlScanIDs, unsealedExtScanIDs) {
				t.Fatalf("unsealed primary key order page cutoff mismatch: inline=%d rows external=%d rows", len(unsealedInlScanIDs), len(unsealedExtScanIDs))
			}

			// Seal both tables into .cpart (8,192 live rows each).
			parts := gauge(t, s, "osmia_columnar_parts")
			for _, st := range insertLimBatchSteps("lim_inl", heavyRows+1, tinyRows, sEmpty, sEmpty, 2) {
				cl.batch(t, st)
			}
			parts = cpAwaitParts(t, s, parts)
			for _, st := range insertLimBatchSteps("lim_ext", heavyRows+1, tinyRows, sEmpty, sEmpty, 2) {
				cl.batch(t, st)
			}
			cpAwaitParts(t, s, parts)

			sealedInlK, sealedInlIDs, sealedInlScanIDs := measureLimits("sealed", "lim_inl")
			sealedExtK, sealedExtIDs, sealedExtScanIDs := measureLimits("sealed", "lim_ext")
			if sealedInlK != unsealedInlK || sealedExtK != unsealedExtK {
				t.Fatalf("sealed vs unsealed statement_memory mismatch: unsealed=(%d,%d) sealed=(%d,%d)", unsealedInlK, unsealedExtK, sealedInlK, sealedExtK)
			}
			if !slices.Equal(sealedInlIDs, unsealedInlIDs) || !slices.Equal(sealedExtIDs, unsealedExtIDs) {
				t.Fatalf("sealed vs unsealed page scan mismatch: unsealed=(%d,%d) sealed=(%d,%d)", len(unsealedInlIDs), len(unsealedExtIDs), len(sealedInlIDs), len(sealedExtIDs))
			}
			if !slices.Equal(sealedInlScanIDs, unsealedInlScanIDs) || !slices.Equal(sealedExtScanIDs, unsealedExtScanIDs) {
				t.Fatalf("sealed vs unsealed primary key order page mismatch: unsealed=(%d,%d) sealed=(%d,%d)", len(unsealedInlScanIDs), len(unsealedExtScanIDs), len(sealedInlScanIDs), len(sealedExtScanIDs))
			}
		},
	})
}

func TestCellDeleteCountsRowKeyAndCellKey(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE del_cell (id STRING, b Nullable(BYTES), PRIMARY KEY (id)) SHARED"))
			sz := measureStringKeyTable(t, s, cl, "del_cell")
			pk := "d" + strings.Repeat("k", maxKeyBytes-sz.baseKey-1)
			rowKeyLen, _ := sz.rowBytes(pk)
			if rowKeyLen != maxKeyBytes {
				t.Fatalf("pk row key len = %d, want %d", rowKeyLen, maxKeyBytes)
			}
			// Measure exact encoded overhead for filler rows with 4-byte varint length prefix (2 MiB sample).
			const sampleLen = 2 << 20
			sample := bytesValue(bytes.Repeat([]byte("p"), sampleLen)...)
			cl.batch(t, sqlStep("INSERT INTO del_cell (id, b) VALUES ('p1', $p1)", sample))
			padRowOH := tableSizeBytes(t, cl, "del_cell") - sampleLen
			cl.batch(t, sqlStep("DELETE FROM del_cell WHERE id = 'p1'"))

			// Insert the 4,096 B PK row holding a 16 KiB external cell (cell key = 4,096 + 4 = 4,100 B).
			const cellKeyBytes = maxKeyBytes + 4
			deleteCharge := int64(rowKeyLen + cellKeyBytes)
			cl.batch(t, sqlStep("INSERT INTO del_cell (id, b) VALUES ($p1, $p2)", stringValue(pk), bytesValue(makeMarkedBytes("del-", cellSplitBytes)...)))

			budget := maxTxWriteBytes - int(deleteCharge)
			const chunk = 20_000_000
			chunkVal := bytesValue(bytes.Repeat([]byte("c"), chunk)...)
			chunkRow := chunk + padRowOH
			rem := budget - 3*chunkRow
			remPayload := rem - padRowOH
			if remPayload <= sampleLen {
				t.Fatalf("remPayload = %d, want > %d for 4-byte varint parity", remPayload, sampleLen)
			}

			makeSteps := func(extra int) []*osmiav1.SqlStep {
				return []*osmiav1.SqlStep{
					sqlStep("DELETE FROM del_cell WHERE id = $p1", stringValue(pk)),
					sqlStep("INSERT INTO del_cell (id, b) VALUES ('p1', $p1)", chunkVal),
					sqlStep("INSERT INTO del_cell (id, b) VALUES ('p2', $p1)", chunkVal),
					sqlStep("INSERT INTO del_cell (id, b) VALUES ('p3', $p1)", chunkVal),
					sqlStep("INSERT INTO del_cell (id, b) VALUES ('p4', $p1)", bytesValue(bytes.Repeat([]byte("r"), remPayload+extra)...)),
				}
			}

			// +1 B must fail with TX_TOO_LARGE (limit=writes).
			want := failure{code: connect.CodeResourceExhausted, reason: "TX_TOO_LARGE", metadata: map[string]string{"limit": "writes"}}
			out, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: makeSteps(1)})
			if out.code != want.code || out.reason != want.reason || out.metadata["limit"] != "writes" {
				t.Fatalf("delete+fill at 64 MiB + 1 B = %+v, want TX_TOO_LARGE limit=writes", out)
			}
			// Exact 64 MiB must commit and remove pk.
			cl.batch(t, makeSteps(0)...)
			if r := cl.batch(t, sqlStep("SELECT id FROM del_cell WHERE id = $p1", stringValue(pk)))[0]; len(r.GetRows().GetRows()) != 0 {
				t.Fatalf("deleted pk still present after exact 64 MiB commit")
			}
		},
	})
}

func TestCellPhysicalErasureRange24h(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	rnd := rand.New(rand.NewPCG(2354, 1))
	s1 := startScaleServer(t, dir, false, scaleCapNone{})

	s1.cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE TABLE c_drop (id INT64, body BYTES, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE c_trunc (id INT64, body BYTES, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE c_tn (tn tk_string, id INT64, body BYTES, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	same := discoverSameShardTenants(t, s1, 3)
	truncTenant, purgeTenant, keepTenant := same[0], same[1], same[2]

	const cellLen = 20 << 10
	newCell := func(prefix string) (tag string, body []byte) {
		tag = prefix + "-" + randomLetters(rnd, 24)
		body = makeMarkedBytes(tag, cellLen)
		return tag, body
	}
	dropTag, dropBody := newCell("cdrop")
	truncTag, truncBody := newCell("ctrunc")
	ttruncTag, ttruncBody := newCell("cttrunc")
	purgeTag, purgeBody := newCell("cpurge")
	keepTag, keepBody := newCell("ckept")

	// Add two pad cells (5 MiB + 4 MiB = 9 MiB) per table group so
	// ValueSplitMin (8 MiB) places the 20 KiB external cells into real .value
	// files while keeping each RPC message below largeMessageBytes (8 MiB).
	const (
		splitPadA = 5 << 20
		splitPadB = 4 << 20
	)
	dropPadATag, _ := newCell("cdroppa")
	dropPadBTag, _ := newCell("cdroppb")
	truncPadATag, _ := newCell("ctruncpa")
	truncPadBTag, _ := newCell("ctruncpb")
	keepPadATag, _ := newCell("ckeptpa")
	keepPadBTag, _ := newCell("ckeptpb")

	s1.cl.batch(t, sqlStep("INSERT INTO c_drop (id, body) VALUES (1, $p1)", bytesValue(dropBody...)))
	s1.cl.batch(t, sqlStep("INSERT INTO c_drop (id, body) VALUES (2, $p1)", bytesValue(makeMarkedBytes(dropPadATag, splitPadA)...)))
	s1.cl.batch(t, sqlStep("INSERT INTO c_drop (id, body) VALUES (3, $p1)", bytesValue(makeMarkedBytes(dropPadBTag, splitPadB)...)))
	s1.cl.batch(t, sqlStep("INSERT INTO c_trunc (id, body) VALUES (1, $p1)", bytesValue(truncBody...)))
	s1.cl.batch(t, sqlStep("INSERT INTO c_trunc (id, body) VALUES (2, $p1)", bytesValue(makeMarkedBytes(truncPadATag, splitPadA)...)))
	s1.cl.batch(t, sqlStep("INSERT INTO c_trunc (id, body) VALUES (3, $p1)", bytesValue(makeMarkedBytes(truncPadBTag, splitPadB)...)))
	s1.cl.batchIn(t, truncTenant, sqlStep("INSERT INTO c_tn (id, body) VALUES (1, $p1)", bytesValue(ttruncBody...)))
	s1.cl.batchIn(t, purgeTenant, sqlStep("INSERT INTO c_tn (id, body) VALUES (1, $p1)", bytesValue(purgeBody...)))
	s1.cl.batchIn(t, keepTenant, sqlStep("INSERT INTO c_tn (id, body) VALUES (1, $p1)", bytesValue(keepBody...)))
	s1.cl.batchIn(t, keepTenant, sqlStep("INSERT INTO c_tn (id, body) VALUES (2, $p1)", bytesValue(makeMarkedBytes(keepPadATag, splitPadA)...)))
	s1.cl.batchIn(t, keepTenant, sqlStep("INSERT INTO c_tn (id, body) VALUES (3, $p1)", bytesValue(makeMarkedBytes(keepPadBTag, splitPadB)...)))
	s1.stopped(t)

	allTags := toByteSlices([]string{dropTag, dropPadATag, dropPadBTag, truncTag, truncPadATag, truncPadBTag, ttruncTag, purgeTag})
	keepTags := toByteSlices([]string{keepTag, keepPadATag, keepPadBTag})
	if got := scanStorageRoots(t, dir, false, allTags, ".value").foundMarkerCount(rootKV); got != len(allTags) {
		t.Fatalf("pre-erasure gone cell markers in .value = %d/%d", got, len(allTags))
	}
	if got := scanStorageRoots(t, dir, false, keepTags, ".value").foundMarkerCount(rootKV); got != len(keepTags) {
		t.Fatalf("pre-erasure kept cell marker in .value = %d/%d", got, len(keepTags))
	}

	s2 := startScaleServer(t, dir, false, scaleCapNone{})
	s2.cl.execDDL(t, sqlStep("DROP TABLE c_drop"))
	s2.cl.batch(t, sqlStep("TRUNCATE TABLE c_trunc"))
	s2.cl.batchIn(t, truncTenant, sqlStep("TRUNCATE TABLE c_tn"))
	s2.cl.batchIn(t, purgeTenant, sqlStep("PURGE TENANT FORCE"))
	deletedAt := s2.clk.now

	stepCap := deletedAt.Add(23*time.Hour + 55*time.Minute)
	hardCap := deletedAt.Add(23*time.Hour + 59*time.Minute)
	deadline := deletedAt.Add(24 * time.Hour)
	s2.clk.paceUntil(t, "external cell range erasure < 24h", 2*time.Hour, stepCap, hardCap, deadline,
		func() bool {
			return len(scanStorageRoots(t, dir, true, allTags).allHitFiles()) == 0
		},
		func() string {
			return fmt.Sprintf("hits=%v", scanStorageRoots(t, dir, true, allTags).allHitFiles())
		},
	)
	s2.stopped(t)

	post := scanStorageRoots(t, dir, false, allTags)
	if hits := post.allHitFiles(); len(hits) > 0 {
		t.Fatalf("erased cell markers remained in raw disk files after < 24h: %v", hits)
	}
	if got := scanStorageRoots(t, dir, false, keepTags, ".value").foundMarkerCount(rootKV); got != len(keepTags) {
		t.Fatalf("kept cell marker missing from .value after < 24h erasure: %d/%d", got, len(keepTags))
	}
	t.Logf("cell range erasure 24h ok: files=%d bytes=%d offset=%s", post.totalFiles, post.totalBytes, s2.clk.offset())
}

func TestCellPhysicalErasureOldVersion168h(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	rnd := rand.New(rand.NewPCG(2354, 2))

	one := startScaleServer(t, dir, false, scaleCapNone{})
	one.cl.execDDL(t, sqlStep("CREATE TABLE c_ver (id INT64, body BYTES, PRIMARY KEY (id))"))

	const cellLen = 20 << 10
	newCell := func(prefix string, size int) (tag string, body []byte) {
		tag = prefix + "-" + randomLetters(rnd, 24)
		body = makeMarkedBytes(tag, size)
		return tag, body
	}
	oldOverTag, oldOverBody := newCell("coverold", cellLen)
	oldShrinkTag, oldShrinkBody := newCell("cshrbold", cellLen)
	keptATag, keptABody := newCell("ckeptolda", 5<<20)
	keptBTag, keptBBody := newCell("ckeptoldb", 4<<20)
	one.cl.batch(t,
		sqlStep("INSERT INTO c_ver (id, body) VALUES (1, $p1)", bytesValue(oldOverBody...)),
		sqlStep("INSERT INTO c_ver (id, body) VALUES (2, $p1)", bytesValue(oldShrinkBody...)),
	)
	one.cl.batch(t, sqlStep("INSERT INTO c_ver (id, body) VALUES (3, $p1)", bytesValue(keptABody...)))
	one.cl.batch(t, sqlStep("INSERT INTO c_ver (id, body) VALUES (4, $p1)", bytesValue(keptBBody...)))
	one.stopped(t)

	two := startScaleServer(t, dir, false, scaleCapNone{})
	newOverTag, newOverBody := newCell("covernew", cellLen)
	newShrinkTag, newShrinkBody := newCell("cshrnew", 100)
	two.cl.batch(t,
		sqlStep("UPDATE c_ver SET body = $p1 WHERE id = 1", bytesValue(newOverBody...)),
		sqlStep("UPDATE c_ver SET body = $p1 WHERE id = 2", bytesValue(newShrinkBody...)),
	)
	updatedAt := two.clk.now
	two.stopped(t)

	oldGone := toByteSlices([]string{oldOverTag, oldShrinkTag})
	if got := scanStorageRoots(t, dir, false, oldGone, ".value").foundMarkerCount(rootKV); got != len(oldGone) {
		t.Fatalf("pre-rewrite old cell markers in .value = %d/%d", got, len(oldGone))
	}

	three := startScaleServer(t, dir, false, scaleCapNone{})
	stepCap := updatedAt.Add(167*time.Hour + 55*time.Minute)
	hardCap := updatedAt.Add(167*time.Hour + 59*time.Minute)
	deadline := updatedAt.Add(168 * time.Hour)
	three.clk.paceUntil(t, "external cell old-version erasure < 168h", 4*time.Hour, stepCap, hardCap, deadline,
		func() bool {
			return len(scanStorageRoots(t, dir, true, oldGone).allHitFiles()) == 0
		},
		func() string {
			return fmt.Sprintf("hits=%v", scanStorageRoots(t, dir, true, oldGone).allHitFiles())
		},
	)
	three.stopped(t)

	post := scanStorageRoots(t, dir, false, oldGone)
	if hits := post.allHitFiles(); len(hits) > 0 {
		t.Fatalf("overwritten/shrunk old cell markers remained after < 168h: %v", hits)
	}
	if got := scanStorageRoots(t, dir, false, toByteSlices([]string{keptATag, keptBTag}), ".value").foundMarkerCount(rootKV); got != 2 {
		t.Fatalf("kept cell markers in .value = %d/2", got)
	}
	if got := scanStorageRoots(t, dir, false, toByteSlices([]string{newOverTag})).foundMarkerCount(rootKV); got != 1 {
		t.Fatalf("overwritten current cell marker in kv/ = %d/1", got)
	}
	if got := scanStorageRoots(t, dir, false, toByteSlices([]string{newShrinkTag}), ".data").foundMarkerCount(rootKV); got != 1 {
		t.Fatalf("shrunk inline marker in .data = %d/1", got)
	}
	t.Logf("cell old-version erasure 168h ok: files=%d bytes=%d offset=%s", post.totalFiles, post.totalBytes, three.clk.offset())
}
