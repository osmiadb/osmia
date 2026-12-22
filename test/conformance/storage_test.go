package conformance

import (
	"bytes"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file check the storage engine of the Table / State layer
// from outside the server: the bytes of a dropped table, and the metrics of
// the engine. The server runs the test-only build with a data directory and
// the small thresholds, so that the rows reach the files of the engine. A
// test moves the clock of the operating system, as the server reads it,
// through the control connection.

// The rows of the check of a dropped table: dropBatches batches, each of
// which inserts dropRowsPerBatch rows into each of two tables, each with a
// body of dropBodyBytes random letters. A body is under the threshold of a
// large value with the small thresholds, so it stays in the data files, as
// the bytes of its row.
const (
	dropBatches      = 24
	dropRowsPerBatch = 8
	dropBodyBytes    = 200
)

// rewriteUrgentAge is the age of the time of a range deletion at which the
// storage engine rewrites a file that holds deleted data before it merges.
// It is under the limit of the time for which deleted data stays in the data
// directory, which is 24 hours.
const rewriteUrgentAge = 20 * time.Hour

// oldVersionUrgentAge is the age of Verified at which the storage engine
// urgently rewrites a file to drop shadowed older versions within 168 hours.
const oldVersionUrgentAge = 160 * time.Hour

const (
	sceneKVOldVersionRewritten       = "kv_old_version_rewritten"
	defectKVRewriteKeepsShadowedItem = "kv_rewrite_keeps_shadowed_item"
)

// storageServer is a server of the checks of the storage engine, with its
// control connection.
type storageServer struct {
	s       *osmiaServer
	cl      *client
	control func(req string)
	ask     func(req string) map[string]any
}

// startStorageServer starts the test-only build on the data directory dir,
// with the small thresholds and the defect switches defects, and stops the
// clock of the operating system, as the server reads it, at clockStart.
func startStorageServer(t *testing.T, dir string, defects ...string) *storageServer {
	t.Helper()
	recordServerConfig(t, configSingleNode)
	p, ask := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	control := func(req string) { ask(req) }
	control(`{"op":"threshold","on":true}`)
	for _, d := range defects {
		control(`{"op":"defect","name":"` + d + `","on":true}`)
	}
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	return &storageServer{s: s, cl: newClient(t, s, entryGRPC), control: control, ask: ask}
}

func (r *storageServer) scene(t *testing.T, name string) float64 {
	t.Helper()
	n, ok := r.ask(`{"op":"scene","name":"` + name + `"}`)["count"].(float64)
	if !ok {
		t.Fatalf("the scene request for %s got no count", name)
	}
	return n
}

// advance moves the clock of the server forward by d.
func (r *storageServer) advance(d time.Duration) {
	r.control(`{"op":"clock","name":"` + faultOSClock + `","advance":"` + d.String() + `"}`)
}

// stopped stops the server with SIGTERM, and fails the test unless it exits
// with 0.
func (r *storageServer) stopped(t *testing.T) {
	t.Helper()
	if code := r.s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
}

// engineFiles returns the content of each file of the storage engine of the
// data directory dir, by its path.
func engineFiles(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	err := filepath.WalkDir(filepath.Join(dir, shardsDir), func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, rerr := filepath.Rel(filepath.Join(dir, shardsDir), path)
		if rerr != nil {
			return rerr
		}
		parts := strings.Split(rel, string(filepath.Separator))
		if len(parts) < 2 || parts[1] != "kv" {
			return nil
		}
		b, err := os.ReadFile(path)
		out[path] = b
		return err
	})
	if err != nil {
		t.Fatalf("read the files of the storage engine: %v", err)
	}
	return out
}

// space returns the bytes of the files.
func space(files map[string][]byte) int {
	n := 0
	for _, b := range files {
		n += len(b)
	}
	return n
}

// holding returns the paths of the files that hold one of bodies, in order.
func holding(files map[string][]byte, bodies []string) []string {
	var out []string
	for path, b := range files {
		for _, body := range bodies {
			if bytes.Contains(b, []byte(body)) {
				out = append(out, path)
				break
			}
		}
	}
	slices.Sort(out)
	return out
}

// dropCheck is the record of a check of a dropped table: what it measured,
// and the problems that it found.
type dropCheck struct {
	full, after int
	waiting     float64
	problems    []string
}

// checkDroppedTable inserts rows into the tables kept and gone of a new
// server, so that the data files hold rows of both, drops gone, and stops
// the server, which makes the drop durable. Then it starts the server again,
// moves its clock forward by rewriteUrgentAge, and waits until no file
// waits for the rewrite of deleted data. Then it stops the server, and
// reads every file of the storage engine. It returns
// the problems: a file that holds the bytes of a row of gone, no file that
// holds the bytes of a row of kept, and space that did not come back. The
// defect switches defects are on in the server of the drop.
func checkDroppedTable(t *testing.T, defects ...string) dropCheck {
	t.Helper()
	dir := t.TempDir()
	rnd := rand.New(rand.NewPCG(11, 0))
	one := startStorageServer(t, dir)
	one.cl.batch(t, sqlStep("CREATE TABLE kept (id INT64, body STRING, PRIMARY KEY (id))"), sqlStep("CREATE TABLE gone (id INT64, body STRING, PRIMARY KEY (id))"))
	var kept, gone []string
	for b := range dropBatches {
		var steps []*osmiav1.SqlStep
		for i := range dropRowsPerBatch {
			id := int64Value(int64(b*dropRowsPerBatch + i))
			k, g := randomLetters(rnd, dropBodyBytes), randomLetters(rnd, dropBodyBytes)
			kept, gone = append(kept, k), append(gone, g)
			steps = append(steps, sqlStep("INSERT INTO kept (id, body) VALUES ($p1, $p2)", id, stringValue(k)), sqlStep("INSERT INTO gone (id, body) VALUES ($p1, $p2)", id, stringValue(g)))
		}
		one.cl.batch(t, steps...)
	}
	one.stopped(t)
	var c dropCheck
	c.full = space(engineFiles(t, dir))

	two := startStorageServer(t, dir, defects...)
	two.cl.batch(t, sqlStep("DROP TABLE gone"))
	two.stopped(t)

	// The open counts the age of the time of the drop from the start, so
	// the clock moves after the start.
	three := startStorageServer(t, dir)
	c.waiting = gauge(t, three.s, "osmia_storage_deleted_data_files")
	three.advance(rewriteUrgentAge + time.Second)
	// The engine rewrites each file whose deleted data is past the urgent
	// age, one after another, with no wait between them. /metrics ends the
	// wait when the rewrites end; a server that keeps such a file fails the
	// test at the limit of the time of the tests.
	for gauge(t, three.s, "osmia_storage_deleted_data_files") != 0 {
	}
	three.stopped(t)

	files := engineFiles(t, dir)
	c.after = space(files)
	if paths := holding(files, gone); len(paths) > 0 {
		c.problems = append(c.problems, fmt.Sprintf("after the drop and %s, the files %v of the storage engine hold the bytes of rows of the dropped table", rewriteUrgentAge+time.Second, paths))
	}
	if paths := holding(files, kept); len(paths) == 0 {
		c.problems = append(c.problems, "no file of the storage engine holds the bytes of a row of the kept table, so the check of the bytes reads nothing")
	}
	if goneBytes := dropBatches * dropRowsPerBatch * dropBodyBytes; c.after > c.full-goneBytes/2 {
		c.problems = append(c.problems, fmt.Sprintf("after the drop and the rewrites, the files of the storage engine use %d bytes, and %d bytes with the %d bytes of the bodies of the dropped table: want at most %d", c.after, c.full, goneBytes, c.full-goneBytes/2))
	}
	return c
}

// TestScaleTheDataOfADroppedTableLeavesEveryFileWithinTheLimit drops a table
// whose rows share the data files with the rows of another table, on a
// server with no other write. The drop takes each file that holds only rows
// of the dropped table out of the state, and narrows the other files. Within
// the limit of the data directory, the storage engine rewrites them: the
// space of the rows comes back, and no file holds the bytes of a deleted row
// (SE-8).
func TestScaleTheDataOfADroppedTableLeavesEveryFileWithinTheLimit(t *testing.T) {
	parallel(t)
	c := checkDroppedTable(t)
	if c.waiting == 0 {
		t.Errorf("after the drop, no file of the storage engine waits for the rewrite of deleted data, so the check rewrites nothing")
	}
	for _, p := range c.problems {
		t.Error(p)
	}
	t.Logf("the files use %d bytes with the rows of both tables, %d bytes after the drop and the rewrites, and %v files waited for the rewrite", c.full, c.after, c.waiting)
}

// TestTheCheckOfTheDroppedTableFindsAFlushThatRecordsNoDeletionTime runs the
// check of the dropped table with a defect of the flush: it records no time
// of a range deletion on a data file that the deletion narrows. No file
// waits for a rewrite, the narrowed files keep the rows of the dropped
// table, and the check reports their bytes.
func TestTheCheckOfTheDroppedTableFindsAFlushThatRecordsNoDeletionTime(t *testing.T) {
	parallel(t)
	c := checkDroppedTable(t, "flush_records_no_deletion_time")
	if !slices.ContainsFunc(c.problems, func(p string) bool { return strings.Contains(p, "hold the bytes of rows of the dropped table") }) {
		t.Errorf("with the defect, the check of the dropped table found %q, want the bytes of rows of the dropped table", c.problems)
	}
}

// storageMetrics are the metrics of the storage engine, each with the values
// of its label kind, or nil for a metric with no label.
var storageMetrics = map[string][]string{
	"osmia_storage_write_buffer_bytes":              nil,
	"osmia_storage_write_stall_seconds_total":       nil,
	"osmia_storage_write_buffer_range_deletions":    nil,
	"osmia_storage_level0_runs":                     nil,
	"osmia_storage_merge_pending_bytes":             nil,
	"osmia_storage_extra_slices":                    nil,
	"osmia_storage_manifest_bytes":                  nil,
	"osmia_storage_step_bytes_total":                {"flush", "level0_merge", "push_down", "data_file_rewrite", "value_file_rewrite"},
	"osmia_storage_pinned_bytes":                    {"memory", "disk"},
	"osmia_storage_cache_bytes":                     nil,
	"osmia_storage_open_files":                      nil,
	"osmia_storage_deleted_data_oldest_age_seconds": nil,
	"osmia_storage_unverified_oldest_age_seconds":   nil,
	"osmia_storage_deleted_data_files":              nil,
	"osmia_storage_value_garbage_bytes":             nil,
	"osmia_storage_files":                           {"data", "value"},
}

// The metrics of the storage engine show its state. After the inserts of a
// server with the small thresholds, the engine has flushed and merged: the
// files, the bytes of the steps of a flush and of a merge, the manifest, and
// the cache of the blocks are not 0. After a drop of a table whose rows share
// the files with another table, files wait for the rewrite of deleted data,
// and the oldest of them is as old as the time since the drop on the clock
// of the server. Every other metric of the engine has its series.
func TestTheMetricsOfTheStorageEngineShowItsState(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	r := startStorageServer(t, dir)
	rnd := rand.New(rand.NewPCG(13, 0))
	r.cl.batch(t, sqlStep("CREATE TABLE kept (id INT64, body STRING, PRIMARY KEY (id))"), sqlStep("CREATE TABLE gone (id INT64, body STRING, PRIMARY KEY (id))"))
	for b := range dropBatches {
		var steps []*osmiav1.SqlStep
		for i := range dropRowsPerBatch {
			id := int64Value(int64(b*dropRowsPerBatch + i))
			steps = append(steps, sqlStep("INSERT INTO kept (id, body) VALUES ($p1, $p2)", id, stringValue(randomLetters(rnd, dropBodyBytes))), sqlStep("INSERT INTO gone (id, body) VALUES ($p1, $p2)", id, stringValue(randomLetters(rnd, dropBodyBytes))))
		}
		r.cl.batch(t, steps...)
	}
	families := endpointsScrape(t, r.s)
	value := func(name, kind string) float64 {
		for _, m := range families[name].GetMetric() {
			if endpointsLabels(m)["kind"] != kind {
				continue
			}
			if g := m.GetGauge(); g != nil {
				return g.GetValue()
			}
			return m.GetCounter().GetValue()
		}
		t.Errorf("/metrics has no series of %s with the kind %q", name, kind)
		return 0
	}
	for name, kinds := range storageMetrics {
		if len(kinds) == 0 {
			kinds = []string{""}
		}
		if got := len(families[name].GetMetric()); got != len(kinds) {
			t.Errorf("/metrics has %d series of %s, want %d", got, name, len(kinds))
		}
		for _, kind := range kinds {
			value(name, kind)
		}
	}
	for _, m := range []struct{ name, kind string }{
		{"osmia_storage_files", "data"},
		{"osmia_storage_step_bytes_total", "flush"},
		{"osmia_storage_step_bytes_total", "level0_merge"},
		{"osmia_storage_manifest_bytes", ""},
		{"osmia_storage_cache_bytes", ""},
	} {
		if v := value(m.name, m.kind); v <= 0 {
			t.Errorf("after the inserts, %s with the kind %q is %v, want more than 0", m.name, m.kind, v)
		}
	}
	r.stopped(t)

	// A merge rewrites the files that a drop narrows, and leaves no deleted
	// data. So the drop comes after the merges of level 0 end: with one run
	// of level 0 left, no merge starts. The drop writes no run of level 0 at
	// the stop, so no merge starts after it either. /metrics ends the wait
	// when the merges end; a server that keeps merging fails the test at the
	// limit of the time of the tests.
	two := startStorageServer(t, dir)
	for {
		families := endpointsScrape(t, two.s)
		if endpointsGauge(t, families, "osmia_storage_level0_runs") < 2 && endpointsGauge(t, families, "osmia_storage_merge_pending_bytes") == 0 {
			break
		}
	}
	two.cl.batch(t, sqlStep("DROP TABLE gone"))
	two.stopped(t)

	again := startStorageServer(t, dir)
	const age = 3 * time.Hour
	again.advance(age)
	families = endpointsScrape(t, again.s)
	if got := endpointsGauge(t, families, "osmia_storage_deleted_data_files"); got <= 0 {
		t.Errorf("after the drop, osmia_storage_deleted_data_files is %v, want more than 0", got)
	}
	if got := endpointsGauge(t, families, "osmia_storage_deleted_data_oldest_age_seconds"); got != age.Seconds() {
		t.Errorf("after the drop and %s on the clock of the server, osmia_storage_deleted_data_oldest_age_seconds is %v, want %v", age, got, age.Seconds())
	}
}

func checkOverwrittenVersions(t *testing.T, defects ...string) (oldFound, newFound []string, sceneDelta float64) {
	t.Helper()
	dir := t.TempDir()
	rnd := rand.New(rand.NewPCG(29, 0))
	one := startStorageServer(t, dir)
	one.cl.batch(t, sqlStep("CREATE TABLE items (id INT64, body STRING, PRIMARY KEY (id))"))
	var oldBodies, newBodies []string
	for b := range dropBatches {
		var steps []*osmiav1.SqlStep
		for i := range dropRowsPerBatch {
			id := int64Value(int64(b*dropRowsPerBatch + i))
			body := randomLetters(rnd, dropBodyBytes)
			oldBodies = append(oldBodies, body)
			steps = append(steps, sqlStep("INSERT INTO items (id, body) VALUES ($p1, $p2)", id, stringValue(body)))
		}
		one.cl.batch(t, steps...)
	}
	one.stopped(t)

	// Wait for merges to push old versions into the base level, then overwrite
	// a small batch so the new versions stay in a single L0 run without merging.
	two := startStorageServer(t, dir)
	for {
		families := endpointsScrape(t, two.s)
		if endpointsGauge(t, families, "osmia_storage_level0_runs") < 2 && endpointsGauge(t, families, "osmia_storage_merge_pending_bytes") == 0 {
			break
		}
	}
	var updates []*osmiav1.SqlStep
	for i := range 4 {
		nb := randomLetters(rnd, dropBodyBytes)
		newBodies = append(newBodies, nb)
		updates = append(updates, sqlStep("UPDATE items SET body = $p1 WHERE id = $p2", stringValue(nb), int64Value(int64(i))))
	}
	two.cl.batch(t, updates...)
	two.stopped(t)

	three := startStorageServer(t, dir, defects...)
	beforeScene := three.scene(t, sceneKVOldVersionRewritten)
	const probeAge = 3 * time.Hour
	three.advance(probeAge)
	if got := gauge(t, three.s, "osmia_storage_unverified_oldest_age_seconds"); got != probeAge.Seconds() {
		t.Errorf("after %s uptime, osmia_storage_unverified_oldest_age_seconds = %v, want %v", probeAge, got, probeAge.Seconds())
	}
	three.advance(oldVersionUrgentAge - probeAge + time.Minute)
	for gauge(t, three.s, "osmia_storage_unverified_oldest_age_seconds") >= oldVersionUrgentAge.Seconds() {
	}
	sceneDelta = three.scene(t, sceneKVOldVersionRewritten) - beforeScene
	three.stopped(t)

	files := engineFiles(t, dir)
	return holding(files, oldBodies[:4]), holding(files, newBodies), sceneDelta
}

func TestStorageKVOldVersionErasedWithin168h(t *testing.T) {
	parallel(t)
	oldFound, newFound, sceneDelta := checkOverwrittenVersions(t)
	if sceneDelta <= 0 {
		t.Errorf("scene %s delta = %v, want > 0", sceneKVOldVersionRewritten, sceneDelta)
	}
	if len(oldFound) > 0 {
		t.Errorf("after %s, overwritten bodies still appear in %v", oldVersionUrgentAge, oldFound)
	}
	if len(newFound) == 0 {
		t.Errorf("new bodies missing from KV files after rewrite")
	}
}

func TestStorageKVRewriteKeepsShadowedItemDefect(t *testing.T) {
	parallel(t)
	oldFound, _, _ := checkOverwrittenVersions(t, defectKVRewriteKeepsShadowedItem)
	if len(oldFound) == 0 {
		t.Errorf("with defect %s enabled, expected overwritten bodies to survive rewrite", defectKVRewriteKeepsShadowedItem)
	}
}
