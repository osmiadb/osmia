package conformance

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The server keeps the WAL in the directory wal of the data directory, and
// each shard's State Machine in shards/<shard_id>.
const (
	walDir    = "wal"
	shardsDir = "shards"
)

// sceneCheckpointWritten is the scene of a checkpoint that the State Machine
// made durable.
const sceneCheckpointWritten = "checkpoint_written"

// startSmallIn starts the test-only osmia binary for the configuration cf,
// with the small thresholds of the test-only build, as startIn starts the
// release binary. It returns the server, and a function that returns how
// many checkpoints the server made.
func startSmallIn(t *testing.T, cf configuration) (*osmiaServer, func() float64) {
	t.Helper()
	recordServerConfig(t, cf)
	args := []string{"--listen", listenAnyPort}
	dir := ""
	switch cf {
	case configInMemory:
		args = append(args, "--in-memory")
	case configSingleNode:
		dir = t.TempDir()
		args = append(args, "--data-dir", dir)
	case configHighAvailability:
		t.Fatalf("startSmallIn has no server for the configuration %q", cf)
	}
	p, ask := startAsked(t, args)
	ask(`{"op":"threshold","on":true}`)
	ask(`{"op":"resume"}`)
	s := awaitServer(t, p)
	s.dataDir = dir
	return s, func() float64 {
		t.Helper()
		n, ok := ask(`{"op":"scene","name":"` + sceneCheckpointWritten + `"}`)["count"].(float64)
		if !ok {
			t.Fatalf("the count of the scene %s is not a number", sceneCheckpointWritten)
		}
		return n
	}
}

// walSegments returns the sequence numbers of each segment of the WAL of the
// data directory dir, in ascending order. It fails the test when the WAL holds
// another file than its lock and its segments: the WAL keeps no copy of the
// state. A segment whose name ends in .tmp is one that the WAL was making when
// the process ended. It has no entry, and walSegments does not return it.
func walSegments(t *testing.T, dir string) []uint64 {
	t.Helper()
	names, err := os.ReadDir(filepath.Join(dir, walDir))
	if err != nil {
		t.Fatalf("list the WAL of the data directory: %v", err)
	}
	var seqs []uint64
	for _, e := range names {
		if e.Name() != "LOCK" && !strings.HasSuffix(e.Name(), ".wal") && !strings.HasSuffix(e.Name(), ".wal.tmp") {
			t.Errorf("the WAL holds the file %s, which is neither its lock nor a segment", e.Name())
		}
		if digits, ok := strings.CutSuffix(e.Name(), ".wal"); ok {
			n, err := strconv.ParseUint(digits, 10, 64)
			if err != nil {
				t.Fatalf("the WAL segment %s has no sequence number in its name: %v", e.Name(), err)
			}
			seqs = append(seqs, n)
		}
	}
	return seqs
}

// The number of the batches of the checkpoint tests that insert rows into
// the table notes, and the size of the body of each row. With the small
// thresholds of the test-only build, the batches write several times the
// amount of WAL after which the server makes a checkpoint, and the table and
// the catalog write less than that amount.
const (
	noteBatches   = 16
	noteBodyBytes = 1 << 10
)

// noteRows returns the rows that the batches of the checkpoint tests insert.
func noteRows() []*osmiav1.Row {
	rows := make([]*osmiav1.Row, noteBatches)
	for i := range rows {
		body := markerParameter + strings.Repeat("n", noteBodyBytes-len(markerParameter))
		rows[i] = &osmiav1.Row{Values: []*osmiav1.Value{int64Value(int64(i)), stringValue(body)}}
	}
	return rows
}

// checkNotes fails the test when a Query of the table notes does not return
// the rows of noteRows.
func checkNotes(t *testing.T, what string, cl *client) {
	t.Helper()
	got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id, body FROM notes"})
	if got.code != 0 {
		t.Fatalf("%s = %v, want the rows", what, got)
	}
	if g, w := rowSet(t, res.GetRows()), rowSet(t, noteRows()); !slices.Equal(g, w) {
		t.Errorf("%s returned %d rows that are not the %d rows that the batches inserted", what, len(g), len(w))
	}
}

// A server that serves batches makes a checkpoint of the State Machine after
// a set amount of WAL, and not before. With a data directory, the WAL then
// drops the segments whose entries are all in the checkpoint. A server that starts after SIGKILL starts from the checkpoint,
// because the WAL no longer has the first entries, and reads every committed
// row. With --in-memory, the Journal in memory drops the entries up to the
// checkpoint, and the server reads every committed row.
func TestTheServerMakesACheckpointAfterASetAmountOfWAL(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, checkpoints := startSmallIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createNotes))
			if n := checkpoints(); n != 0 {
				t.Errorf("the server made %v checkpoints before the set amount of WAL, want none", n)
			}
			var before []uint64
			if c.configuration == configSingleNode {
				before = walSegments(t, s.dataDir)
				if len(before) == 0 {
					t.Fatalf("no WAL segments after DDL")
				}
			}
			for _, row := range noteRows() {
				req := &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{{Sql: "INSERT INTO notes (id, body) VALUES (?, ?)", Params: row.GetValues()}}}
				if got := cl.executeTx(t, req); got.code != 0 {
					t.Fatalf("ExecuteTx of INSERT = %v, want a response", got)
				}
			}
			// The commit of a batch waits for the apply of its entry, and
			// the server applies no entry while it makes a checkpoint. So
			// each checkpoint before the apply of the last entry is done.
			if n := checkpoints(); n < 1 {
				t.Errorf("the server made %v checkpoints after %d batches of %d bytes, want at least 1", n, noteBatches, noteBodyBytes)
			}
			checkNotes(t, "a Query after the checkpoints", cl)
			if c.configuration != configSingleNode {
				return
			}

			// SIGKILL leaves no checkpoint at the stop. The server changes
			// the segments while it makes a checkpoint, and the checkpoint
			// after the last entry can still run. So the test reads the WAL
			// after the process ended.
			if err := s.p.proc.Kill(); err != nil {
				t.Fatalf("kill osmia: %v", err)
			}
			if code := s.p.wait(t); code != -1 {
				t.Fatalf("osmia exited with %d after SIGKILL, want -1", code)
			}
			after := walSegments(t, s.dataDir)
			if len(after) == 0 || after[0] <= before[0] {
				t.Errorf("the WAL segments are %v after SIGKILL (before: %v), want the segments up to a checkpoint dropped", after, before)
			}
			next := startDiskServer(t, []string{"--data-dir", s.dataDir}, nil)
			checkNotes(t, "a Query after the restart", newClient(t, next, c.entryPoint))
		},
	})
}

// The amounts of the entries that a node applies between two checkpoints:
// in the release build, and with the small thresholds of the test-only
// build.
const (
	checkpointAmount      = 64 << 20
	smallCheckpointAmount = 4 << 10
)

// gauge returns the value of the gauge name of s, which has one series with
// no label. It fails the test when /metrics has no such series.
func gauge(t *testing.T, s *osmiaServer, name string) float64 {
	t.Helper()
	ms := endpointsScrape(t, s)[name].GetMetric()
	if len(ms) != 1 || ms[0].GetGauge() == nil {
		t.Fatalf("/metrics has %d series of %s, want one gauge", len(ms), name)
	}
	return ms[0].GetGauge().GetValue()
}

// The rows that the test of the metric of the checkpoint inserts. Each row
// has a body of pendingBodyBytes, so each entry is a small part of the amount
// of the test-only build. The entries of the first pendingUnderRows rows stay
// under the amount. The entries of pendingRows rows reach the amount once,
// some rows before the last one, and do not reach it a second time.
const (
	pendingBodyBytes = 256
	pendingUnderRows = 4
	pendingRows      = 16
)

// osmia_checkpoint_pending_wal_bytes gives the entries that the server
// applied after its last checkpoint. While it stays under the amount, the
// server makes no checkpoint. The commit that takes it to the amount makes
// one checkpoint, and the metric is then under the amount again.
//
// The commit of a batch waits until the State Machine applied its entry. The
// server counts the entry, and makes a checkpoint, after that apply and
// before it passes the next entry. So after a commit, the metric and the
// checkpoints count each entry before the one of the commit, and may not
// count that one yet. The test therefore does not look for the commit that
// reaches the amount. It commits a fixed number of batches, so that each
// entry point makes the same calls, and reads the metric and the checkpoints
// where a count that is one entry late gives the same answer.
func TestTheMetricOfTheCheckpointShowsTheEntriesSinceTheLastCheckpoint(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, checkpoints := startSmallIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createNotes))
			const name = "osmia_checkpoint_pending_wal_bytes"
			body := strings.Repeat("n", pendingBodyBytes)
			first, prev := 0.0, 0.0
			for i := range pendingRows {
				req := &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("INSERT INTO notes (id, body) VALUES (?, ?)", int64Value(int64(i)), stringValue(body))}}
				if got := cl.executeTx(t, req); got.code != 0 {
					t.Fatalf("ExecuteTx of INSERT %d = %v, want a response", i, got)
				}
				if i >= pendingUnderRows {
					continue
				}
				// The metric is read before the count, so a checkpoint that
				// the count does not show did not lower the metric.
				pending := gauge(t, s, name)
				if n := checkpoints(); n != 0 || pending <= 0 || pending < prev || pending >= smallCheckpointAmount {
					t.Fatalf("after INSERT %d, %s = %v with %v checkpoints, want no checkpoint and a value from %v up to %d", i, name, pending, n, prev, smallCheckpointAmount)
				}
				if i == 0 {
					first = pending
				}
				prev = pending
			}
			if prev <= first {
				t.Fatalf("after %d commits, %s = %v, want more than %v, its value after the first commit", pendingUnderRows, name, prev, first)
			}
			pending := gauge(t, s, name)
			maxShards := len(allShardIDs(t, s))
			if n := checkpoints(); n < 1 || n > float64(maxShards) || pending >= smallCheckpointAmount {
				t.Fatalf("after %d commits of %d bytes, %s = %v with %v checkpoints, want one node checkpoint (1..%d shard flushes) at %d bytes and a value under it", pendingRows, pendingBodyBytes, name, pending, n, maxShards, smallCheckpointAmount)
			}
		},
	})
}

// In the release build, a batch whose writes are at their limit takes the
// entries after the last checkpoint over the amount by itself. After its
// commit and the commit of one more batch, the server made a checkpoint: the
// metric is under the amount, and the WAL no longer has the segment of the
// first entries.
func TestABatchAtTheLimitOfTheWritesMakesACheckpoint(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: DiskOnly("a server with --in-memory makes no checkpoint"),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createWide()))
			const name = "osmia_checkpoint_pending_wal_bytes"
			if pending := gauge(t, s, name); pending <= 0 || pending >= checkpointAmount {
				t.Fatalf("after CREATE TABLE, %s = %v, want a value under %d", name, pending, checkpointAmount)
			}
			before := walSegments(t, s.dataDir)
			if len(before) == 0 {
				t.Fatalf("before the batch, no WAL segments in %s", s.dataDir)
			}
			sz := measureStringKeyTable(t, s, cl, "wide")
			ids := idsOfSize(t, "a", maxTxWriteBytes, func(id string) int {
				_, all := sz.rowBytes(id)
				return all
			})
			if got := cl.executeTx(t, sqlBatch(insertWide(ids))); got.code != 0 {
				t.Fatalf("a batch whose writes have %d bytes = %v, want its result", maxTxWriteBytes, got)
			}
			// The server makes the checkpoint after the apply of the entry,
			// and before it passes the next one, so the commit of the next
			// batch waits for the checkpoint.
			if got := cl.executeTx(t, sqlBatch(insertWide([]string{"b"}))); got.code != 0 {
				t.Fatalf("a batch after the batch at the limit = %v, want its result", got)
			}
			if pending := gauge(t, s, name); pending >= checkpointAmount {
				t.Errorf("after the batch, %s = %v, want a value under %d", name, pending, checkpointAmount)
			}
			after := walSegments(t, s.dataDir)
			if len(after) == 0 || after[0] <= before[0] {
				t.Errorf("the WAL segments are %v after the batch (before: %v), want the segments up to the checkpoint dropped", after, before)
			}
		},
	})
}

// On SIGTERM, a disk server makes a checkpoint of its state across tables,
// Append-Only tables, and streams, leaving no extra snapshot files in
// shards/<id> and only LOCK and WAL segments in wal. Across two SIGTERM
// restart cycles, osmia_checkpoint_pending_wal_bytes is 0 right after restart
// and every committed row and event reads back identically.
func TestShutdownMakesACheckpoint(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	const pendingMetric = "osmia_checkpoint_pending_wal_bytes"

	checkDataDir := func() {
		t.Helper()
		_ = walSegments(t, dir)
		shards, err := os.ReadDir(filepath.Join(dir, shardsDir))
		if err != nil {
			t.Fatalf("list %s: %v", shardsDir, err)
		}
		if len(shards) == 0 {
			t.Fatalf("%s has no shard directories", shardsDir)
		}
		for _, sh := range shards {
			if !sh.IsDir() {
				t.Errorf("%s contains non-directory %s", shardsDir, sh.Name())
				continue
			}
			entries, err := os.ReadDir(filepath.Join(dir, shardsDir, sh.Name()))
			if err != nil {
				t.Fatalf("list shard %s: %v", sh.Name(), err)
			}
			for _, e := range entries {
				switch e.Name() {
				case "kv", "streams", "columnar":
				default:
					t.Errorf("shards/%s contains unexpected entry %s", sh.Name(), e.Name())
				}
			}
		}
	}

	notesCols := []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "body", Type: "STRING"}}
	aoCols := []*osmiav1.Column{{Name: "n", Type: "INT64"}}
	streamCols := []*osmiav1.Column{{Name: "type", Type: "STRING"}, {Name: "payload", Type: "BYTES"}}

	// Initial boot: create Table, Append-Only Table, and Stream and commit
	// writes below the periodic checkpoint threshold so pending WAL > 0.
	s := startDiskServer(t, []string{"--data-dir", dir}, nil)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t,
		sqlStep("CREATE TABLE notes (id INT64, body STRING, PRIMARY KEY (id))"),
		sqlStep("CREATE APPEND ONLY TABLE metrics (at TIMESTAMP, n INT64, TIME INDEX (at))"),
		sqlStep("CREATE STREAM jobs"),
	)
	cl.batch(t,
		sqlStep("INSERT INTO notes (id, body) VALUES (1, 'one'), (2, 'two')"),
		sqlStep("INSERT INTO metrics (at, n) VALUES (TIMESTAMP '2026-01-15T00:00:00Z', 10), (TIMESTAMP '2026-01-15T00:01:00Z', 20)"),
	)
	cl.emitIn(t, "", sqlStep("EMIT INTO jobs TYPE 'e1' PAYLOAD X'0102'"))
	if pending := gauge(t, s, pendingMetric); pending <= 0 {
		t.Fatalf("before first SIGTERM, %s = %v, want > 0", pendingMetric, pending)
	}
	stopDiskServer(t, s)
	checkDataDir()

	// Cycle 1 restart: pending WAL must be 0 immediately after restart and all
	// committed rows/events must read back identically.
	s = startDiskServer(t, []string{"--data-dir", dir}, nil)
	if pending := gauge(t, s, pendingMetric); pending != 0 {
		t.Errorf("after first SIGTERM restart, %s = %v, want 0", pendingMetric, pending)
	}
	cl = newClient(t, s, entryGRPC)
	cl.checkQueryIn(t, "", "SELECT id, body FROM notes ORDER BY id", notesCols,
		[]*osmiav1.Row{values(int64Value(1), stringValue("one")), values(int64Value(2), stringValue("two"))}, true)
	cl.checkQueryIn(t, "", "SELECT n FROM metrics ORDER BY n", aoCols,
		[]*osmiav1.Row{values(int64Value(10)), values(int64Value(20))}, true)
	cl.checkQueryIn(t, "", "SELECT type, payload FROM jobs ORDER BY seq", streamCols,
		[]*osmiav1.Row{values(stringValue("e1"), bytesValue(0x01, 0x02))}, true)

	// Commit a second round of writes across all three domains and SIGTERM again.
	cl.batch(t,
		sqlStep("INSERT INTO notes (id, body) VALUES (3, 'three')"),
		sqlStep("INSERT INTO metrics (at, n) VALUES (TIMESTAMP '2026-01-15T00:02:00Z', 30)"),
	)
	cl.emitIn(t, "", sqlStep("EMIT INTO jobs TYPE 'e2' PAYLOAD X'0304'"))
	if pending := gauge(t, s, pendingMetric); pending <= 0 {
		t.Fatalf("before second SIGTERM, %s = %v, want > 0", pendingMetric, pending)
	}
	stopDiskServer(t, s)
	checkDataDir()

	// Cycle 2 restart: pending WAL must be 0 again and all rows/events from
	// both cycles must read back identically.
	s = startDiskServer(t, []string{"--data-dir", dir}, nil)
	if pending := gauge(t, s, pendingMetric); pending != 0 {
		t.Errorf("after second SIGTERM restart, %s = %v, want 0", pendingMetric, pending)
	}
	cl = newClient(t, s, entryGRPC)
	cl.checkQueryIn(t, "", "SELECT id, body FROM notes ORDER BY id", notesCols,
		[]*osmiav1.Row{values(int64Value(1), stringValue("one")), values(int64Value(2), stringValue("two")), values(int64Value(3), stringValue("three"))}, true)
	cl.checkQueryIn(t, "", "SELECT n FROM metrics ORDER BY n", aoCols,
		[]*osmiav1.Row{values(int64Value(10)), values(int64Value(20)), values(int64Value(30))}, true)
	cl.checkQueryIn(t, "", "SELECT type, payload FROM jobs ORDER BY seq", streamCols,
		[]*osmiav1.Row{values(stringValue("e1"), bytesValue(0x01, 0x02)), values(stringValue("e2"), bytesValue(0x03, 0x04))}, true)
	stopDiskServer(t, s)
}
