package conformance

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// The tables of the tests of the columnar projection: cp_g without a tenant
// column, cp_t of the tenants, and cp_ref, a SHARED table, which has no
// columnar projection. Each holds the same rows, so a query reads the same
// rows from a table with a projection and from cp_ref.
const (
	cpRows    = 24000
	cpBatch   = 2000
	cpColumns = "id INT64, k INT64, v Nullable(INT64), f Nullable(FLOAT64), s Nullable(STRING), doc Nullable(JSON), b Nullable(BYTES), ts TIMESTAMP"
	createCpG = "CREATE TABLE cp_g (" + cpColumns + ", PRIMARY KEY (id), INDEX (k))"
	createCpT = "CREATE TABLE cp_t (tn tk_string, " + cpColumns + ", PRIMARY KEY (id), INDEX (k)) TENANT KEY (tn)"
	createCpR = "CREATE TABLE cp_ref (" + cpColumns + ", PRIMARY KEY (id), INDEX (k)) SHARED"
	insertCp  = "INSERT INTO %s (id, k, v, f, s, doc, b, ts) SELECT u.id, u.k, u.v, u.f, u.s, u.doc, u.b, u.ts FROM unnest($p1) " +
		"AS u(id INT64, k INT64, v Nullable(INT64), f Nullable(FLOAT64), s Nullable(STRING), doc Nullable(JSON), b Nullable(BYTES), ts TIMESTAMP)"
)

// cpRowValue returns the row id of the tables of the tests as the value of
// an element of the parameter of insertCp. Some STRING values are longer
// than the projection holds, and some JSON values are 16 KiB.
func cpRowValue(id int64) *osmiav1.Value {
	v := int64Value(id * 7919 % 10000)
	if id%17 == 0 {
		v = nullValue()
	}
	f := float64Value(float64(id*104729%100000) / 8)
	if id%23 == 0 {
		f = nullValue()
	}
	s := stringValue(fmt.Sprintf("s-%d", id%300))
	switch {
	case id%5 == 0:
		s = stringValue(strings.Repeat("L", 300) + fmt.Sprint(id%7))
	case id%11 == 0:
		s = nullValue()
	}
	doc := jsonValue(fmt.Sprintf(`{"n":%d}`, id%100))
	if id%1000 == 0 {
		doc = jsonValue(`"` + strings.Repeat("d", 16<<10) + `"`)
	}
	return structValue(int64Value(id), int64Value(id%13), v, f, s, doc, bytesValue(byte(id), byte(id>>8)), timestampValue(1_767_225_600+id*60, 0))
}

// cpInsert inserts the rows from first up to last into table, in batches,
// with the tenant tenant, or with none when it is "".
func cpInsert(t *testing.T, cl *client, tenant, table string, first, last int64) {
	t.Helper()
	for lo := first; lo <= last; lo += cpBatch {
		var vs []*osmiav1.Value
		for id := lo; id <= min(lo+cpBatch-1, last); id++ {
			vs = append(vs, cpRowValue(id))
		}
		step := sqlStep(fmt.Sprintf(insertCp, table), arrayValue(vs...))
		if tenant == "" {
			cl.batch(t, step)
		} else {
			cl.batchIn(t, tenant, step)
		}
	}
}

// cpQueries are the queries that the tests run on each table, with %[1]s
// for the name of the table. Each has an order that fixes its rows.
var cpQueries = []string{
	"SELECT k, count(*) AS c, sum(v) AS sv, avg(v) AS av, min(v) AS lo, max(v) AS hi, max(f) AS mf, count(s) AS cs, " +
		"count(*) FILTER (WHERE v > 5000) AS big, sum(v) FILTER (WHERE s IS NULL) AS sn, approx_count_distinct(v) AS d, " +
		"approx_percentile(f, 0.9) AS p FROM %[1]s GROUP BY k ORDER BY k",
	"SELECT count(*) AS c, sum(v) AS s, min(ts) AS lo FROM %[1]s WHERE v BETWEEN 1000 AND 2000 AND f > 100",
	"SELECT count(*) AS c, sum(v) AS s FROM %[1]s WHERE k = 5 AND v < 4000",
	"SELECT id, s, doc FROM %[1]s WHERE v > 9900 ORDER BY v DESC, id LIMIT 5",
	"SELECT id, s FROM %[1]s WHERE k = 3 AND v < 300 ORDER BY id",
	"SELECT date_trunc('day', ts, 'UTC') AS day, count(*) AS n, max(v) AS m FROM %[1]s WHERE v < 500 GROUP BY day " +
		"FILL FROM TIMESTAMP '2026-01-01T00:00:00Z' TO TIMESTAMP '2026-01-21T00:00:00Z' STEP '1 day' TIME ZONE 'UTC' ORDER BY day",
}

// cpSame fails the test when a query of cpQueries gives other rows on the
// table table, with the tenant tenant or none, than on cp_ref.
func cpSame(t *testing.T, cl *client, what, tenant, table string, queries []string) {
	t.Helper()
	for _, q := range queries {
		sameRows(t, what+": "+fmt.Sprintf(q, table), queryRows(t, cl, tenant, fmt.Sprintf(q, table)), queryRows(t, cl, "", fmt.Sprintf(q, "cp_ref")))
	}
}

// cpAwaitParts waits until the server has more .cpart files than n, and
// returns their number. It fails the test when the server seals nothing
// within processLimit.
func cpAwaitParts(t *testing.T, s *osmiaServer, n float64) float64 {
	t.Helper()
	var got float64
	if !procrunner.Until(processLimit, func() bool {
		got = gauge(t, s, "osmia_columnar_parts")
		return got > n
	}) {
		t.Fatalf("osmia_columnar_parts = %v after %s, want more than %v", got, processLimit, n)
	}
	return got
}

// cpBoth runs the statement sql with %[1]s for the name of the table on
// cp_g and on cp_ref, each in its own batch.
func cpBoth(t *testing.T, cl *client, sql string, params ...*osmiav1.Value) {
	t.Helper()
	for _, table := range []string{"cp_g", "cp_ref"} {
		cl.batch(t, sqlStep(fmt.Sprintf(sql, table), params...))
	}
}

// A table with a columnar projection gives the rows of a table without one
// that holds the same rows: after the seal of its rows, after UPDATE,
// INSERT ... ON CONFLICT DO UPDATE, DELETE and INSERT of the same keys, ADD
// COLUMN, DROP COLUMN, DROP INDEX, rows that the seal did not reach, and
// TRUNCATE TABLE, through Query over gRPC and HTTP, ExecuteTx, and a
// transaction that reads its own writes. A table of tenants gives the rows of each tenant, also CROSS
// TENANT, and gives no row of a tenant after PURGE TENANT.
func TestColumnarProjectionGivesTheRowsOfATableWithoutOne(t *testing.T) {
	parallel(t)
	for _, cf := range []configuration{configInMemory, configSingleNode} {
		t.Run(string(cf), func(t *testing.T) {
			s := startIn(t, cf)
			cl := newClient(t, s, entryGRPC)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createCpG), sqlStep(createCpT), sqlStep(createCpR))
			cpInsert(t, cl, "", "cp_ref", 1, cpRows)
			for _, q := range cpQueries {
				sameRows(t, "before the seal", queryRows(t, cl, "", fmt.Sprintf(q, "cp_ref")), queryRows(t, cl, "", fmt.Sprintf(q, "cp_ref")))
			}
			parts := gauge(t, s, "osmia_columnar_parts")
			if parts != 0 {
				t.Fatalf("osmia_columnar_parts = %v with a SHARED table of %d rows alone, want 0", parts, cpRows)
			}
			cpInsert(t, cl, "", "cp_g", 1, cpRows)
			parts = cpAwaitParts(t, s, parts)
			cpSame(t, cl, "after the seal", "", "cp_g", cpQueries)

			cpInsert(t, cl, "pa", "cp_t", 1, cpRows)
			cpInsert(t, cl, "pb", "cp_t", cpRows+1, cpRows+500)
			cpAwaitParts(t, s, parts)
			cpSame(t, cl, "a tenant after the seal", "pa", "cp_t", cpQueries)
			cross := "CROSS TENANT SELECT k, count(*) AS c, sum(v) AS sv, max(f) AS mf, approx_count_distinct(v) AS d FROM %s WHERE id <= 24000 GROUP BY k ORDER BY k"
			sameRows(t, "CROSS TENANT", queryRows(t, cl, "", fmt.Sprintf(cross, "cp_t")), queryRows(t, cl, "", strings.TrimPrefix(fmt.Sprintf(cross, "cp_ref"), "CROSS TENANT ")))

			long := stringValue(strings.Repeat("U", 400))
			cpBoth(t, cl, "UPDATE %[1]s SET s = $p1 WHERE id %% 97 = 0", long)
			cpBoth(t, cl, "UPDATE %[1]s SET s = 'short', v = 1 WHERE id %% 89 = 0")
			cpBoth(t, cl, "INSERT INTO %[1]s (id, k, v, f, s, doc, b, ts) VALUES (30, 4, 777, 1.5, 'c', NULL, NULL, TIMESTAMP '2026-01-03T00:00:00Z') "+
				"ON CONFLICT (id) DO UPDATE SET v = 778")
			cpBoth(t, cl, "DELETE FROM %[1]s WHERE id %% 101 = 0")
			cpBoth(t, cl, "INSERT INTO %[1]s (id, k, v, f, s, doc, b, ts) VALUES (101, 1, 9999, 2.5, 'again', NULL, NULL, TIMESTAMP '2026-01-04T00:00:00Z')")
			cpSame(t, cl, "after the writes", "", "cp_g", cpQueries)

			for _, ddl := range []string{"ALTER TABLE %[1]s ADD COLUMN extra INT64 DEFAULT 7", "ALTER TABLE %[1]s DROP COLUMN b", "ALTER TABLE %[1]s DROP INDEX (k)"} {
				for _, table := range []string{"cp_g", "cp_ref"} {
					cl.execDDL(t, sqlStep(fmt.Sprintf(ddl, table)))
				}
			}
			cpBoth(t, cl, "UPDATE %[1]s SET extra = 8 WHERE id %% 7 = 0")
			added := append([]string{"SELECT extra, count(*) AS c, sum(v) AS s FROM %[1]s GROUP BY extra ORDER BY extra"}, cpQueries...)
			cpSame(t, cl, "after ADD COLUMN, DROP COLUMN, and DROP INDEX", "", "cp_g", added)
			cpSame(t, newClient(t, s, entryHTTPJSON), "over HTTP", "", "cp_g", cpQueries)

			// The rows after the seal, which only the KV Store holds.
			for _, table := range []string{"cp_g", "cp_ref"} {
				cl.batch(t, sqlStep(fmt.Sprintf("INSERT INTO %s (id, k, v, f, s, doc, ts) VALUES ($p1, 2, 4242, 0.5, 'tail', NULL, TIMESTAMP '2026-01-05T00:00:00Z')", table), int64Value(cpRows+1)))
			}
			cpSame(t, cl, "with rows after the seal", "", "cp_g", cpQueries)

			// ExecuteTx, and a transaction that reads its writes.
			write := "UPDATE %s SET v = v + 1 WHERE k = 2"
			for _, q := range cpQueries[:3] {
				var batch, inTx [2][]*osmiav1.Row
				for i, table := range []string{"cp_g", "cp_ref"} {
					res := cl.batch(t, sqlStep(fmt.Sprintf(write, table)), sqlStep(fmt.Sprintf(q, table)))
					batch[i] = res[1].GetRows().GetRows()
					tx := cl.begin(t, &osmiav1.BeginTx{})
					tx.run(t, sqlStep(fmt.Sprintf(write, table)))
					inTx[i] = tx.run(t, sqlStep(fmt.Sprintf(q, table))).GetRows().GetRows()
					tx.commit(t)
				}
				sameRows(t, "ExecuteTx of "+q, batch[0], batch[1])
				sameRows(t, "a transaction of "+q, inTx[0], inTx[1])
			}

			cpBoth(t, cl, "TRUNCATE TABLE %[1]s")
			cpBoth(t, cl, "INSERT INTO %[1]s (id, k, v, f, s, doc, ts) VALUES (1, 1, 10, 1.0, 'x', NULL, TIMESTAMP '2026-01-02T00:00:00Z'), (2, 2, 20, NULL, NULL, NULL, TIMESTAMP '2026-01-02T00:00:00Z')")
			cpSame(t, cl, "after TRUNCATE TABLE", "", "cp_g", cpQueries)

			cl.batchIn(t, "pa", sqlStep("PURGE TENANT"))
			if rows := queryRows(t, cl, "pa", "SELECT count(*) AS c FROM cp_t"); len(rows) != 1 || rows[0].GetValues()[0].GetInt64Value() != 0 {
				t.Errorf("SELECT count(*) of a tenant after PURGE TENANT = %v, want 0", rows)
			}
			cpInsert(t, cl, "pa", "cp_t", 1, 50)
			if rows := queryRows(t, cl, "pa", "SELECT count(*) AS c, min(id) AS lo, max(id) AS hi FROM cp_t"); len(rows) != 1 ||
				rows[0].GetValues()[0].GetInt64Value() != 50 || rows[0].GetValues()[2].GetInt64Value() != 50 {
				t.Errorf("SELECT of a tenant after PURGE TENANT and an INSERT of 50 rows = %v", rows)
			}
			if rows := queryRows(t, cl, "pb", "SELECT count(*) AS c FROM cp_t"); len(rows) != 1 || rows[0].GetValues()[0].GetInt64Value() != 500 {
				t.Errorf("SELECT count(*) of the other tenant after PURGE TENANT = %v, want 500", rows)
			}
		})
	}
}

// A .cpart file whose bytes do not match their checksum stops the server
// with data_corrupted at a read of the file, and gives no result of the
// query.
func TestColumnarProjectionStopsWithDataCorruptedAtACorruptFile(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	s := startDiskServer(t, []string{"--data-dir", dir}, nil)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t, sqlStep(createCpG))
	cpInsert(t, cl, "", "cp_g", 1, 10000)
	cpAwaitParts(t, s, 0)
	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d at the stop, want 0", code)
	}
	names, err := filepath.Glob(filepath.Join(dir, "shards", "*", "columnar", "*.cpart"))
	if err != nil || len(names) == 0 {
		t.Fatalf("the data directory has the .cpart files %v: %v", names, err)
	}
	for _, name := range names {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		data[len(data)/2] ^= 0x01
		if err := os.WriteFile(name, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	restarted := startDiskServer(t, []string{"--data-dir", dir}, nil)
	rcl := newClient(t, restarted, entryGRPC)
	got, _ := rcl.query(t, &osmiav1.QueryRequest{Sql: "SELECT k, count(*) AS c, sum(v) AS s, max(f) AS m, count(s) AS n, max(ts) AS t FROM cp_g GROUP BY k"})
	if got.code == 0 {
		t.Errorf("a query of a corrupt .cpart file gives its rows, want no result")
	}
	wantStopLine(t, restarted.p, "data_corrupted")
}
