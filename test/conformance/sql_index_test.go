package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			res := cl.execDDL(t, sqlStep(createIndexedDocs))
			for i, r := range res {
				if r.GetMatchedCount() != 0 || r.GetChangedCount() != 0 || r.GetRows() != nil {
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
// with OBJECT_NOT_FOUND; non-indexable types, duplicates, and single-column PK
// fail with INVALID_REQUEST; 2nd+ column of a composite PK and LINK columns
// succeed.
func TestCreateTableInlineIndexChecksItsDefinition(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE parent (id INT64, PRIMARY KEY (id))"))

			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			const prefix = "CREATE TABLE every (id INT64, j JSON, nj Nullable(JSON), st Struct(a INT64), m Map(STRING, INT64), sa Array(Struct(a INT64)), am Array(Map(STRING, INT64)), a1 Array(INT64), n Nullable(DECIMAL(12, 2)), p INT64, PRIMARY KEY (id), LINK p_link (p) TO parent, "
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
				{"INDEX (nope))", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "COLUMN", "objectName": "public.every.nope"}}},
			} {
				cl.execDDLFails(t, tc.want, sqlStep(prefix+tc.suffix))
			}
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM every"})
			checkFailure(t, "Query of a table that failed DDL", got, missingTable("every"))
			cl.execDDL(t, sqlStep(prefix+"INDEX (a1), INDEX (n), INDEX (p))"))
			// 2nd and 3rd columns of a composite PRIMARY KEY accept inline INDEX (<column>).
			cl.execDDL(t, sqlStep("CREATE TABLE comp (k1 INT64, k2 INT64, k3 STRING, v INT64, PRIMARY KEY (k1, k2, k3), INDEX (k2), INDEX (k3))"))
			cl.batch(t, sqlStep("INSERT INTO comp (k1, k2, k3, v) VALUES (1, 20, 'a', 100), (2, 20, 'b', 200)"))
			cl.checkBoth(t, "EXPLAIN SELECT v FROM comp WHERE k2 = 20 AND k3 = 'a'", nil, explainColumns, []*osmiav1.Row{
				keyRead("comp", "INDEX", "k2", "k2"),
				keyRead("comp", "INDEX", "k3", "k3"),
			}, true)
			cl.checkBoth(t, "SELECT v FROM comp WHERE k2 = 20 AND k3 = 'a'", nil, cols("v", "INT64"), []*osmiav1.Row{values(int64Value(100))}, true)
			// Tenanted table also rejects inline INDEX on single-column PK.
			cl.execDDLFails(t, invalid, sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), sqlStep("CREATE TABLE ten_bad (t tk_string, id INT64, PRIMARY KEY (id), INDEX (id)) TENANT KEY (t)"))
		},
	})
}

// A row whose bitmap index entry key has exactly 4 KiB is written by INSERT
// and by UPDATE. A key one byte larger fails with INVALID_VALUE from INSERT
// and from UPDATE. Failed batches write nothing.
func TestAnIndexEntryOverTheLimitOfAKeyFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE strs (id INT64, s STRING, PRIMARY KEY (id), INDEX (s))"),
				sqlStep("CREATE TABLE late (id INT64, s STRING, PRIMARY KEY (id), INDEX (s))"),
				sqlStep("CREATE TABLE arrs (id INT64, tags Array(STRING), PRIMARY KEY (id), INDEX (tags))"),
			)
			atLen := probeMaxSize(t, "string index entry key", keyMaxBytes-128, keyMaxBytes, func(n int) bool {
				_, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
					sqlStep("INSERT INTO strs (id, s) VALUES (99, $p1)", stringValue(strings.Repeat("p", n))),
					sqlStep("DELETE FROM strs WHERE id = 99"),
				}})
				return err == nil
			})
			arrAtLen := probeMaxSize(t, "array index entry key", keyMaxBytes-128, keyMaxBytes, func(n int) bool {
				_, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
					sqlStep("INSERT INTO arrs (id, tags) VALUES (99, ARRAY[$p1])", stringValue(strings.Repeat("p", n))),
					sqlStep("DELETE FROM arrs WHERE id = 99"),
				}})
				return err == nil
			})
			at := strings.Repeat("k", atLen)
			over := at + "k"
			arrAt := strings.Repeat("m", arrAtLen)
			arrOver := arrAt + "m"

			cl.batch(t, sqlStep("INSERT INTO strs (id, s) VALUES (1, $p1)", stringValue(at)))
			cl.batch(t, sqlStep("INSERT INTO strs (id, s) VALUES (2, 'b')"), sqlStep("UPDATE strs SET s = $p1 WHERE id = 2", stringValue(at[1:]+"c")))
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			cl.fails(t, invalid, sqlStep("INSERT INTO strs (id, s) VALUES (4, $p1)", stringValue(over)))
			cl.fails(t, invalid, sqlStep("INSERT INTO strs (id, s) VALUES (3, 'z')"), sqlStep("UPDATE strs SET s = $p1 WHERE id = 1", stringValue(over)))
			cl.fails(t, invalid, sqlStep("INSERT INTO late (id, s) VALUES (1, $p1)", stringValue(over)))
			if r := cl.batch(t, sqlStep("SELECT id FROM strs"))[0]; r.GetMatchedCount() != 2 {
				t.Errorf("SELECT after the failed batches has matched_count %d, want 2", r.GetMatchedCount())
			}
			if r := cl.batch(t, sqlStep("SELECT id FROM late"))[0]; r.GetMatchedCount() != 0 {
				t.Errorf("SELECT of late after failed INSERT has matched_count %d, want 0", r.GetMatchedCount())
			}
			// Array(STRING) multi-valued index key boundary: 4096 B accepted, 4097 B rejected.
			cl.batch(t, sqlStep("INSERT INTO arrs (id, tags) VALUES (1, ARRAY[$p1])", stringValue(arrAt)))
			cl.fails(t, invalid, sqlStep("INSERT INTO arrs (id, tags) VALUES (2, ARRAY[$p1])", stringValue(arrOver)))
			cl.fails(t, invalid, sqlStep("UPDATE arrs SET tags = ARRAY[$p1] WHERE id = 1", stringValue(arrOver)))
			cl.checkBoth(t, "SELECT id FROM arrs WHERE has(tags, $p1)", []*osmiav1.Value{stringValue(arrAt)}, cols("id", "INT64"), []*osmiav1.Row{values(int64Value(1))}, true)
		},
	})
}

// The writes of the bitmap index entries count in the limit of the writes of a
// transaction. A batch whose rows alone are well under 64 MiB (verified by
// committing the identical rows into an unindexed table), but whose rows plus
// bitmap index writes exceed 64 MiB, fails with TX_TOO_LARGE and limit=writes.
func TestTheWritesOfIndexesCountInTheLimitOfATransaction(t *testing.T) {
	parallel(t)
	pad := strings.Repeat("v", 1900)
	buildBatch := func(table, prefix string, startID, count int) *osmiav1.ExecuteTxRequest {
		const rowsPerStep = 50
		req := &osmiav1.ExecuteTxRequest{}
		for off := 0; off < count; off += rowsPerStep {
			n := min(rowsPerStep, count-off)
			sql := fmt.Sprintf("INSERT INTO %s (id, s0, s1, s2, s3) VALUES ", table) + tuples(n, 5)
			params := make([]*osmiav1.Value, 0, n*5)
			for i := range n {
				idx := off + i
				v := fmt.Sprintf("%s%05d_%s", prefix, idx, pad)
				params = append(params,
					int64Value(int64(startID+idx)),
					stringValue(v+"0"), stringValue(v+"1"), stringValue(v+"2"), stringValue(v+"3"),
				)
			}
			req.Steps = append(req.Steps, sqlStep(sql, params...))
		}
		return req
	}
	runScenario(t, scenario{
		entry:  GRPCOnly("loading > 64 MiB of index writes does not depend on entry point"),
		config: AllConfigs(),
		send:   BatchOnly("the batch at the limit holds the rows of one statement, which an interactive transaction counts the same way"),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE plain_t (id INT64, s0 STRING, s1 STRING, s2 STRING, s3 STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE indexed_t (id INT64, s0 STRING, s1 STRING, s2 STRING, s3 STRING, PRIMARY KEY (id), INDEX (s0), INDEX (s1), INDEX (s2), INDEX (s3))"),
			)
			// 3,500 rows x 4 x ~1.9 KiB = ~26 MiB of raw row bytes (well below
			// 64 MiB), so plain_t commits cleanly, while indexed_t additionally
			// writes forward + reverse bitmap index entries for all 4 indexes
			// (> 64 MiB total) and fails with TX_TOO_LARGE(limit=writes).
			// 500 rows commit cleanly on indexed_t.
			const overCount = 3500
			const okCount = 500
			if got, _ := cl.executeTxResponse(t, buildBatch("plain_t", "p", 1, overCount)); got.code != 0 {
				t.Fatalf("INSERT %d rows into plain_t = %v, want success", overCount, got)
			}
			if got, _ := cl.executeTxResponse(t, buildBatch("indexed_t", "ok", 1, okCount)); got.code != 0 {
				t.Fatalf("INSERT %d rows into indexed_t = %v, want success", okCount, got)
			}
			got, _ := cl.executeTxResponse(t, buildBatch("indexed_t", "ov", okCount+1, overCount))
			if got.code != connect.CodeResourceExhausted || got.reason != "TX_TOO_LARGE" || got.metadata["limit"] != "writes" {
				t.Fatalf("INSERT %d rows into indexed_t = %v, want RESOURCE_EXHAUSTED with TX_TOO_LARGE and limit=writes", overCount, got)
			}
		},
	})
}

// A table has at most 64 indexes and unique constraints together: 64 succeed
// and 65 fail with INVALID_VALUE across pure INDEX clauses and mixed INDEX +
// UNIQUE declarations with the INDEX that each ENFORCED link needs. An
// ENFORCED link that leads the PRIMARY KEY needs no INDEX.
func TestATableHasAtMost64Indexes(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE parent (id INT64, PRIMARY KEY (id))"))
			invalidVal := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}

			createMixed := func(name string, nIdx, nUniq, nLink int, leadingLink bool) string {
				var b strings.Builder
				fmt.Fprintf(&b, "CREATE TABLE %s (id INT64", name)
				if leadingLink {
					b.WriteString(", lead_p INT64")
				}
				for i := range nIdx {
					fmt.Fprintf(&b, ", i%d Nullable(INT64)", i)
				}
				for i := range nUniq {
					fmt.Fprintf(&b, ", u%d Nullable(INT64)", i)
				}
				for i := range nLink {
					fmt.Fprintf(&b, ", r%d Nullable(INT64)", i)
				}
				if leadingLink {
					b.WriteString(", PRIMARY KEY (lead_p, id), LINK lead_lnk (lead_p) TO parent ENFORCED")
				} else {
					b.WriteString(", PRIMARY KEY (id)")
				}
				for i := range nIdx {
					fmt.Fprintf(&b, ", INDEX (i%d)", i)
				}
				for i := range nUniq {
					fmt.Fprintf(&b, ", UNIQUE (u%d)", i)
				}
				for i := range nLink {
					fmt.Fprintf(&b, ", LINK r%d_lnk (r%d) TO parent ENFORCED, INDEX (r%d)", i, i, i)
				}
				b.WriteString(")")
				return b.String()
			}

			// Pure INDEX limit: 65 rejected, 64 accepted.
			cl.execDDLFails(t, invalidVal, sqlStep(createMixed("many_idx", 65, 0, 0, false)))
			cl.execDDL(t, sqlStep(createMixed("many_idx", 64, 0, 0, false)))
			cl.batch(t, sqlStep("INSERT INTO many_idx (id, i0) VALUES (1, 2)"))
			cl.checkBoth(t, "SELECT id, i0 FROM many_idx", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "i0", Type: "Nullable(INT64)"}}, []*osmiav1.Row{values(int64Value(1), int64Value(2))}, false)

			// Combined INDEX + UNIQUE limit, with the INDEX that each ENFORCED
			// link that does not lead the primary key needs: 65 fails
			// regardless of which kind pushes over 64; 64 succeeds (even with
			// an extra ENFORCED link that leads the primary key and needs no
			// index).
			cl.execDDLFails(t, invalidVal, sqlStep(createMixed("mixed_over_idx", 23, 21, 21, false)))
			cl.execDDLFails(t, invalidVal, sqlStep(createMixed("mixed_over_uniq", 22, 22, 21, false)))
			cl.execDDLFails(t, invalidVal, sqlStep(createMixed("mixed_over_ref", 22, 21, 22, false)))
			cl.execDDL(t, sqlStep(createMixed("mixed_ok", 22, 21, 21, true)))
			cl.batch(t, sqlStep("INSERT INTO parent (id) VALUES (1)"), sqlStep("INSERT INTO mixed_ok (lead_p, id, i0, u0, r0) VALUES (1, 10, 7, 8, 1)"))
			cl.checkBoth(t, "SELECT id, i0 FROM mixed_ok WHERE i0 = 7 AND r0 = 1", nil, cols("id", "INT64", "i0", "Nullable(INT64)"), []*osmiav1.Row{values(int64Value(10), int64Value(7))}, true)
		},
	})
}
