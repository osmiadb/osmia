package conformance

import (
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"path/filepath"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file are scale checks of the space of the disk that the
// flush of a DROP TABLE frees. The server runs the test-only build with a
// data directory and the small thresholds, so that the rows that a test
// inserts reach the files of the Table / State layer before the drop. The
// Table / State layer flushes the deletion of a drop at once, and the flush
// takes each file that the dropped table holds whole out of the state. A
// test stops the server with SIGTERM after the last drop, and measures the
// files after the process ended. The stop flushes each deletion that the
// layer did not flush yet, so the files then show the space of the flushes.
// A file that holds rows of a dropped table and other data keeps the rows
// until its rewrite at a later time, which these checks do not wait for.

// The rows that each round of the checks inserts: reclaimBatches batches of
// reclaimRowsPerBatch rows, each with a body of reclaimBodyBytes random
// letters, which the compression of the files keeps at their size.
const (
	reclaimBatches      = 16
	reclaimRowsPerBatch = 32
	reclaimBodyBytes    = 1 << 10
)

// reclaimRoundBytes is the size of the bodies that one round inserts.
const reclaimRoundBytes = reclaimBatches * reclaimRowsPerBatch * reclaimBodyBytes

// reclaimServer is a server of the checks: the test-only build with a data
// directory and the small thresholds.
type reclaimServer struct {
	s   *osmiaServer
	cl  *client
	dir string
}

// startReclaimServer starts a server of the checks.
func startReclaimServer(t *testing.T) *reclaimServer {
	t.Helper()
	recordServerConfig(t, configSingleNode)
	dir := t.TempDir()
	p, control := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	control(`{"op":"threshold","on":true}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	return &reclaimServer{s: s, cl: newClient(t, s, entryGRPC), dir: dir}
}

// tableSpace returns the space that the files of the Table / State layer of
// the server use. The steps of a server that runs can remove a file while
// tableSpace walks the directory. Such a file uses no space, so tableSpace
// does not count it.
func (r *reclaimServer) tableSpace(t *testing.T) int64 {
	t.Helper()
	var n int64
	err := filepath.WalkDir(filepath.Join(r.dir, shardsDir), func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, rerr := filepath.Rel(filepath.Join(r.dir, shardsDir), path)
		if rerr != nil {
			return rerr
		}
		if len(rel) == 0 || filepath.Base(filepath.Dir(rel)) != "kv" {
			return nil
		}
		info, err := d.Info()
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		n += info.Size()
		return nil
	})
	if err != nil {
		t.Fatalf("measure the files of the table / state layer: %v", err)
	}
	return n
}

// fill creates the table name, and inserts the rows of one round with the
// random source rnd.
func (r *reclaimServer) fill(t *testing.T, name string, rnd *rand.Rand) {
	t.Helper()
	r.cl.batch(t, sqlStep("CREATE TABLE "+name+" (id INT64, body STRING, PRIMARY KEY (id))"))
	for b := range reclaimBatches {
		var steps []*osmiav1.SqlStep
		for i := range reclaimRowsPerBatch {
			steps = append(steps, sqlStep("INSERT INTO "+name+" (id, body) VALUES ($p1, $p2)", int64Value(int64(b*reclaimRowsPerBatch+i)), stringValue(randomLetters(rnd, reclaimBodyBytes))))
		}
		r.cl.batch(t, steps...)
	}
}

// drop drops the table name.
func (r *reclaimServer) drop(t *testing.T, name string) {
	t.Helper()
	r.cl.batch(t, sqlStep("DROP TABLE "+name))
}

// stopped stops the server with SIGTERM, and returns the space of the files
// of the Table / State layer after the process ended.
func (r *reclaimServer) stopped(t *testing.T) int64 {
	t.Helper()
	if code := r.s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
	return r.tableSpace(t)
}

// randomLetters returns n random letters of rnd.
func randomLetters(rnd *rand.Rand, n int) string {
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	b := make([]byte, n)
	for i := range b {
		b[i] = alphabet[rnd.IntN(len(alphabet))]
	}
	return string(b)
}

// reclaimRounds is the number of the rounds of the larger check.
const reclaimRounds = 10

// TestScaleTheSpaceOfADroppedTableComesBack inserts rows into a table, so
// that they reach the files of the Table / State layer, and drops the table.
// With no other write, the flush of the drop brings the space of the files
// back to about the space before the rows. A second server creates, fills,
// and drops a table reclaimRounds times, and its files use about the space
// of the first server: the space does not grow with the rounds. Each server
// stops before the test measures the space after its drops.
func TestScaleTheSpaceOfADroppedTableComesBack(t *testing.T) {
	parallel(t)
	one := startReclaimServer(t)
	empty := one.tableSpace(t)
	one.fill(t, "round0", rand.New(rand.NewPCG(7, 0)))
	full := one.tableSpace(t)
	if full < empty+reclaimRoundBytes/2 {
		t.Fatalf("after the inserts of %d bytes, the files use %d bytes, and %d bytes before: the rows did not reach the files", reclaimRoundBytes, full, empty)
	}
	one.drop(t, "round0")
	afterOne := one.stopped(t)
	if afterOne > empty+reclaimRoundBytes/8 {
		t.Errorf("after the drop, the files use %d bytes, %d bytes with the rows, and %d bytes before them: want at most %d", afterOne, full, empty, empty+reclaimRoundBytes/8)
	}

	many := startReclaimServer(t)
	for i := range reclaimRounds {
		name := fmt.Sprintf("round%d", i)
		many.fill(t, name, rand.New(rand.NewPCG(7, uint64(i))))
		many.drop(t, name)
	}
	afterMany := many.stopped(t)
	if afterMany > afterOne+reclaimRoundBytes/4 {
		t.Errorf("after %d rounds that insert %d bytes each and drop them, the files use %d bytes, and after 1 round %d bytes: want at most %d", reclaimRounds, reclaimRoundBytes, afterMany, afterOne, afterOne+reclaimRoundBytes/4)
	}
	t.Logf("the files use %d bytes at the start, %d bytes with the rows of a round, %d bytes after its drop, and %d bytes after %d rounds", empty, full, afterOne, afterMany, reclaimRounds)
}
