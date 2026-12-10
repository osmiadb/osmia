package conformance

import (
	"bytes"
	"errors"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file check that the bytes of the rows that PURGE
// TENANT, TRUNCATE TABLE, DROP TABLE, and the TTL of an Append-Only table
// delete leave the files of the data directory (CL-4). The server runs the
// test-only build with a data directory and the small thresholds, so that
// the rows reach .cpart files. Each test checks two forms that need no timer
// of the server:
//
//   - A server that keeps taking writes: after the deletion, the test writes
//     to another table until the server makes a checkpoint. Then the bytes
//     leave every .cpart file and every file of the KV Store. A file that a
//     step of the Columnar Store still reads, which started before the
//     deletion, leaves when that step ends, so the test waits for that.
//   - A stop: the test stops the server with SIGTERM. Then no file of the
//     data directory, the WAL included, holds the bytes, and a restart does
//     not bring them back.
//
// The checks on a server with no writes, which removes the bytes on the time
// of its clock alone, and the check of the limit of the time, are not in
// this file.
//
// Each row has a column of random bytes, which the compression of the files
// keeps as they are, so the bytes of a row show in a file that holds it. The
// test first finds the bytes of each row in a .cpart file, or in a file of
// the WAL for the rows that it appends last, so that the checks after the
// deletion can fail. Each row also has the marker value of
// a data value in a STRING column, which no error and no log line may show
// (EL-1).

// The rows of the tests: each has erasureBodyBytes random bytes, and a flush
// of the small thresholds takes erasureFlushRows rows.
const (
	erasureBodyBytes = 256
	erasureFlushRows = 24
)

// The waits of the tests: the most writes before a checkpoint, and the most
// real time for a step of the Columnar Store or a round of the TTL.
const (
	erasureCheckpointWrites = 10_000
	erasurePatience         = 90 * time.Second
)

// erasureServer is a server of the tests: the test-only build with a data
// directory and the small thresholds.
type erasureServer struct {
	s   *osmiaServer
	cl  *client
	ask func(string) map[string]any
	dir string
	r   *rand.Rand
	// work counts the rows that the writes to the table work added.
	work int64
}

// startErasureServer starts a server of the tests on a new data directory.
func startErasureServer(t *testing.T) *erasureServer {
	t.Helper()
	e := &erasureServer{dir: t.TempDir(), r: newGenerator(t).r}
	e.start(t)
	e.cl.execDDL(t, sqlStep("CREATE TABLE work (id INT64, body STRING, PRIMARY KEY (id))"))
	return e
}

// start starts the server on the data directory of e.
func (e *erasureServer) start(t *testing.T) {
	t.Helper()
	p, ask := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", e.dir})
	ask(`{"op":"threshold","on":true}`)
	ask(`{"op":"resume"}`)
	e.s = awaitServer(t, p)
	e.s.dataDir = e.dir
	e.cl = newClient(t, e.s, entryGRPC)
	e.ask = ask
}

// stop stops the server with SIGTERM.
func (e *erasureServer) stop(t *testing.T) {
	t.Helper()
	if code := e.s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
}

// erasureRows are rows that a test appends: the random bytes of each row.
type erasureRows [][]byte

// appendRows appends n rows to table, each at the time at, with the tenant
// ID tenant, and returns their bytes. The table has the columns at, body,
// and note, and a TENANT KEY when tenant is not "".
func (e *erasureServer) appendRows(t *testing.T, table, tenant string, at time.Time, n int) erasureRows {
	t.Helper()
	var rows []*osmiav1.Row
	var out erasureRows
	for range n {
		body := make([]byte, erasureBodyBytes)
		for i := range body {
			body[i] = byte(e.r.Uint32())
		}
		out = append(out, body)
		rows = append(rows, values(timestampValue(at.Unix(), 0), &osmiav1.Value{Kind: &osmiav1.Value_BytesValue{BytesValue: body}}, stringValue(markerPayload)))
	}
	got := e.cl.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: tenant, Appends: []*osmiav1.AppendBatch{appendBatch(table, []string{"at", "body", "note"}, rows...)}})
	if got.code != 0 {
		t.Fatalf("the append of %d rows to %s with the tenant %q = %v, want it to commit", n, table, tenant, got)
	}
	return out
}

// files returns the contents of the .cpart files, and of the other files of
// the data directory: with the WAL when wal is true. A file that the server
// removes while files reads the directory is not in them.
func (e *erasureServer) files(t *testing.T, wal bool) (cparts, others map[string][]byte) {
	t.Helper()
	cparts, others = map[string][]byte{}, map[string][]byte{}
	walDir := filepath.Join(e.dir, "wal")
	err := filepath.WalkDir(e.dir, func(path string, d fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path == walDir && !wal {
				return filepath.SkipDir
			}
			return nil
		}
		b, err := os.ReadFile(path)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if strings.HasSuffix(path, ".cpart") {
			cparts[path] = b
		} else {
			others[path] = b
		}
		return nil
	})
	if err != nil {
		t.Fatalf("read the data directory: %v", err)
	}
	return cparts, others
}

// filesHolding returns the paths in the data directory dir of the files of
// files that hold the bytes of a row of rows.
func filesHolding(dir string, files map[string][]byte, rows erasureRows) []string {
	var out []string
	for path, b := range files {
		for _, r := range rows {
			if bytes.Contains(b, r) {
				out = append(out, strings.TrimPrefix(path, dir+string(filepath.Separator)))
				break
			}
		}
	}
	return out
}

// checkStored fails the test unless a .cpart file holds the bytes of each
// row of rows.
func (e *erasureServer) checkStored(t *testing.T, what string, rows erasureRows) {
	t.Helper()
	cparts, _ := e.files(t, false)
	for i, r := range rows {
		if len(filesHolding(e.dir, cparts, erasureRows{r})) == 0 {
			t.Fatalf("no .cpart file of %d holds the bytes of the row %d of %s", len(cparts), i, what)
		}
	}
}

// recentRows is the number of the rows that appendRecent appends, which
// stay under the bytes of a flush and of a checkpoint.
const recentRows = 2

// appendRecent makes the server write a checkpoint, and then appends
// recentRows rows as appendRows does. The rows stay in the MemParts and in
// the WAL, and appendRecent fails the test unless a file of the WAL holds the
// bytes of each, so that a check of the WAL after a deletion can fail.
func (e *erasureServer) appendRecent(t *testing.T, table, tenant string, at time.Time) erasureRows {
	t.Helper()
	e.checkpointed(t)
	rows := e.appendRows(t, table, tenant, at, recentRows)
	_, others := e.files(t, true)
	for i, r := range rows {
		if len(filesHolding(e.dir, others, erasureRows{r})) == 0 {
			t.Fatalf("no file of the WAL holds the bytes of the row %d that %s just appended", i, table)
		}
	}
	return rows
}

// checkErased fails the test when a file of the data directory, the WAL
// included, holds the bytes of a row of gone. It also fails it unless a
// .cpart file holds the bytes of each row of kept.
func (e *erasureServer) checkErased(t *testing.T, what string, gone, kept erasureRows) {
	t.Helper()
	cparts, others := e.files(t, true)
	if left := append(filesHolding(e.dir, cparts, gone), filesHolding(e.dir, others, gone)...); len(left) > 0 {
		t.Errorf("%s, the files %v hold the bytes of the deleted rows", what, left)
	}
	e.checkStored(t, "the rows that stay "+what, kept)
}

// awaitErased waits until no .cpart file and no file of the KV Store holds
// the bytes of a row of gone. A file of a
// deleted row stays while a step of the Columnar Store that started before
// the deletion reads it, and leaves when the step ends.
func (e *erasureServer) awaitErased(t *testing.T, what string, gone, kept erasureRows) {
	t.Helper()
	deadline := osClock.Now().Add(erasurePatience)
	for {
		cparts, others := e.files(t, false)
		left := append(filesHolding(e.dir, cparts, gone), filesHolding(e.dir, others, gone)...)
		if len(left) == 0 {
			break
		}
		if osClock.Now().After(deadline) {
			t.Fatalf("%s, the files %v hold the bytes of the deleted rows after %s", what, left, erasurePatience)
		}
		pause(t, 20*time.Millisecond)
	}
	e.checkStored(t, "the rows that stay "+what, kept)
}

// checkpointed writes rows to the table work, one batch at a time, until the
// server made a checkpoint.
func (e *erasureServer) checkpointed(t *testing.T) {
	t.Helper()
	count := func() float64 {
		n, ok := e.ask(`{"op":"scene","name":"` + sceneCheckpointWritten + `"}`)["count"].(float64)
		if !ok {
			t.Fatalf("the scene request did not return a count")
		}
		return n
	}
	before := count()
	for range erasureCheckpointWrites {
		e.work++
		e.cl.batch(t, sqlStep("INSERT INTO work (id, body) VALUES (?, ?)", int64Value(e.work), stringValue(randomLetters(e.r, 64))))
		if count() > before {
			return
		}
	}
	t.Fatalf("the server made no checkpoint in %d writes", erasureCheckpointWrites)
}

// awaitGauge waits until the gauge name of the server is want.
func (e *erasureServer) awaitGauge(t *testing.T, name string, want float64) {
	t.Helper()
	deadline := osClock.Now().Add(erasurePatience)
	for {
		got := gauge(t, e.s, name)
		if got == want {
			return
		}
		if osClock.Now().After(deadline) {
			t.Fatalf("%s is %v after %s, want %v", name, got, erasurePatience, want)
		}
		pause(t, 20*time.Millisecond)
	}
}

// checkBothForms checks the two forms of the doc of this file: the files
// after a checkpoint of the running server, and every file after a stop and
// after a restart. A .cpart file that holds deleted rows with rows that stay
// is rewritten first, so the check waits for the rewrites.
func (e *erasureServer) checkBothForms(t *testing.T, what string, gone, kept erasureRows) {
	t.Helper()
	e.awaitGauge(t, "osmia_columnar_deleted_data_parts", 0)
	e.checkpointed(t)
	e.awaitErased(t, "after "+what+" and a checkpoint", gone, kept)
	e.stop(t)
	e.checkErased(t, "after "+what+" and a stop", gone, kept)
	e.start(t)
	e.checkErased(t, "after "+what+" and a restart", gone, kept)
}

// rewriteBytes returns the bytes that the rewrites of the Columnar Store
// wrote.
func (e *erasureServer) rewriteBytes(t *testing.T) float64 {
	t.Helper()
	for _, m := range endpointsScrape(t, e.s)["osmia_columnar_step_bytes_total"].GetMetric() {
		if endpointsLabels(m)["kind"] == "rewrite" {
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

// erasureDay is a day of the rows of the tests.
var erasureDay = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

// PURGE TENANT removes the bytes of the rows of the tenant from the files of
// the data directory. A .cpart file that holds the rows of the tenant alone
// leaves the disk with no rewrite, also after a batch that held a snapshot
// from before the purge ends. A .cpart file that holds the rows of the
// tenant and of another tenant is rewritten without the rows of the tenant,
// and the bytes of the other tenant stay.
func TestPurgeTenantErasesTheBytesOfTheTenantFromTheFiles(t *testing.T) {
	parallel(t)
	e := startErasureServer(t)
	tenants := probeSameShardTenants(t, e.s, e.cl, 3)
	e.cl.execDDL(t, sqlStep("CREATE APPEND ONLY TABLE logs (tenant_id STRING, at TIMESTAMP, body BYTES, note STRING, TENANT KEY (tenant_id), TIME INDEX (at))"))
	soloID, keptID, mixedID := tenants[0], tenants[1], tenants[2]
	solo := e.appendRows(t, "logs", soloID, erasureDay, erasureFlushRows)
	kept := e.appendRows(t, "logs", keptID, erasureDay.Add(24*time.Hour), erasureFlushRows/3)
	mixed := e.appendRows(t, "logs", mixedID, erasureDay.Add(24*time.Hour), erasureFlushRows)
	e.checkStored(t, "the tenant with .cpart files of its own", solo)
	e.checkStored(t, "the tenant that stays", kept)
	e.checkStored(t, "the tenant that shares a .cpart file", mixed)
	solo = append(solo, e.appendRecent(t, "logs", soloID, erasureDay)...)

	held, _ := heldBatch(t, e.cl, func(req string) { e.ask(req) }, inTenant(soloID, sqlStep("SELECT count(*) AS n FROM logs")), func() {
		e.cl.batchIn(t, soloID, sqlStep("PURGE TENANT '"+soloID+"'"))
	})
	if held.code != 0 {
		t.Fatalf("the batch that held its snapshot over PURGE TENANT = %v, want its results", held)
	}
	e.checkBothForms(t, "the purge of the tenant with .cpart files of its own", solo, append(kept, mixed...))
	if n := e.rewriteBytes(t); n != 0 {
		t.Errorf("the rewrites wrote %v bytes after the purge of a tenant with .cpart files of its own, want none", n)
	}
	mixed = append(mixed, e.appendRecent(t, "logs", mixedID, erasureDay)...)
	e.cl.batchIn(t, mixedID, sqlStep("PURGE TENANT '"+mixedID+"'"))
	e.awaitGauge(t, "osmia_columnar_deleted_data_parts", 0)
	if n := e.rewriteBytes(t); n == 0 {
		t.Errorf("the rewrites wrote no bytes after the purge of a tenant whose .cpart file holds another tenant")
	}
	e.checkBothForms(t, "the purge of the tenant that shares a .cpart file", mixed, kept)
	e.cl.checkQueryIn(t, "", "SELECT tenant_id, count(*) AS n FROM logs GROUP BY tenant_id", []*osmiav1.Column{{Name: "tenant_id", Type: "STRING"}, {Name: "n", Type: "INT64"}},
		[]*osmiav1.Row{values(stringValue(keptID), int64Value(int64(len(kept))))}, false)
}

// TRUNCATE TABLE and DROP TABLE remove the bytes of the rows of an
// Append-Only table from the files of the data directory. The rows that the
// table appends after TRUNCATE TABLE stay.
func TestTruncateAndDropEraseTheBytesOfAnAppendOnlyTable(t *testing.T) {
	parallel(t)
	e := startErasureServer(t)
	e.cl.execDDL(t,
		sqlStep("CREATE APPEND ONLY TABLE truncated (at TIMESTAMP, body BYTES, note STRING, TIME INDEX (at))"),
		sqlStep("CREATE APPEND ONLY TABLE dropped (at TIMESTAMP, body BYTES, note STRING, TIME INDEX (at))"))
	var truncated, dropped erasureRows
	for day := range 2 {
		at := erasureDay.Add(time.Duration(day) * 24 * time.Hour)
		truncated = append(truncated, e.appendRows(t, "truncated", "", at, erasureFlushRows)...)
		dropped = append(dropped, e.appendRows(t, "dropped", "", at, erasureFlushRows)...)
	}
	e.checkStored(t, "the table truncated", truncated)
	e.checkStored(t, "the table dropped", dropped)
	truncated = append(truncated, e.appendRecent(t, "truncated", "", erasureDay)...)
	e.cl.batch(t, sqlStep("TRUNCATE TABLE truncated"))
	after := e.appendRows(t, "truncated", "", erasureDay, erasureFlushRows)
	e.checkStored(t, "the rows after TRUNCATE TABLE", after)
	e.checkBothForms(t, "TRUNCATE TABLE", truncated, after)
	dropped = append(dropped, e.appendRecent(t, "dropped", "", erasureDay)...)
	e.cl.execDDL(t, sqlStep("DROP TABLE dropped"))
	e.checkBothForms(t, "DROP TABLE", dropped, after)
}

// The TTL of an Append-Only table removes the bytes of the rows of a day
// that passed it from the files of the data directory, and the bytes of a
// later day stay. The days of the rows are before and after the time of the
// test, and inside the TTL of the table when the test appends them and finds
// their bytes, so no round of the TTL removes them before. Then SET TTL
// makes the TTL shorter, so that the earlier day passed it, and a restart
// makes the leader run a round of the TTL.
func TestTheTTLErasesTheBytesOfTheDaysThatPassedIt(t *testing.T) {
	parallel(t)
	e := startErasureServer(t)
	e.cl.execDDL(t, sqlStep("CREATE APPEND ONLY TABLE metrics (at TIMESTAMP, body BYTES, note STRING, TIME INDEX (at)) TTL at + INTERVAL '36500 days'"))
	earlier := time.Date(2000, 1, 1, 12, 0, 0, 0, time.UTC)
	expired := e.appendRows(t, "metrics", "", earlier, erasureFlushRows)
	later := e.appendRows(t, "metrics", "", osClock.Now().Add(7*24*time.Hour), erasureFlushRows)
	e.checkStored(t, "the earlier day", expired)
	e.checkStored(t, "the later day", later)
	expired = append(expired, e.appendRecent(t, "metrics", "", earlier)...)
	e.cl.execDDL(t, sqlStep("ALTER TABLE metrics SET TTL at + INTERVAL '1 day'"))
	e.stop(t)
	e.start(t)
	deadline := osClock.Now().Add(erasurePatience)
	for {
		got, res := e.cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT count(*) AS n FROM metrics"})
		if got.code != 0 {
			t.Fatalf("SELECT count(*) FROM metrics = %v, want its rows", got)
		}
		n := res.GetRows()[0].GetValues()[0].GetInt64Value()
		if n == int64(len(later)) {
			break
		}
		if osClock.Now().After(deadline) {
			t.Fatalf("metrics has %d rows %s after a restart, want the %d rows of the later day", n, erasurePatience, len(later))
		}
		pause(t, 20*time.Millisecond)
	}
	e.checkBothForms(t, "the TTL", expired, later)
}
