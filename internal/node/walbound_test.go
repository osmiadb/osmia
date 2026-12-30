//go:build osmiatest

package node

import (
	"bytes"
	"math/rand/v2"
	"path"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// walBound is the time from the apply of the entry that deletes data to the
// moment after which no file of the WAL holds the bytes of that data.
const walBound = time.Hour

// The rows of the tests of the bound: droppedRows rows of the table gone,
// each with a body of bodyBytes random letters, inserted by batches of
// rowsPerBatch rows.
const (
	droppedRows  = 24
	rowsPerBatch = 8
	bodyBytes    = 200
)

// boundDir is the data directory of the tests of the bound.
const boundDir = "data"

// openBound opens a node on fsys in boundDir, on a virtual clock that the
// test moves with backgroundtest.RunFor, and makes it lead. It returns the
// clock. The test closes the node with closeBound.
func openBound(t *testing.T, fsys vfs.FS) (*Node, *queryprocessor.Processor, *clock.Virtual, *[]int) {
	t.Helper()
	h, _, codes := testHalter()
	clk := clock.NewVirtual(clock.Real{})
	n, err := Open(withExecutor(t, Options{FS: fsys, Dir: boundDir, Clock: clk, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open the node: %v", err)
	}
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("lead: %v", err)
	}
	return n, lead, clk, codes
}

// closeBound closes the node n with no checkpoint, so that the WAL keeps what
// the node left in it, and fails the test when the node stopped its owner.
func closeBound(t *testing.T, n *Node, codes *[]int) {
	t.Helper()
	if err := n.Close(t.Context(), false); err != nil {
		t.Errorf("close the node: %v", err)
	}
	if len(*codes) != 0 {
		t.Errorf("the node stopped its owner with the exit codes %v", *codes)
	}
}

// runBatch runs the statements as one batch on lead.
func runBatch(t *testing.T, lead *queryprocessor.Processor, steps ...queryprocessor.Step) {
	t.Helper()
	if _, err := executeTx(lead, t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
		t.Fatalf("run the batch %v: %v", steps, err)
	}
}

// fillGone creates the tables kept and gone, and inserts droppedRows rows
// into each. It returns the bodies of the rows of gone.
func fillGone(t *testing.T, lead *queryprocessor.Processor) []string {
	t.Helper()
	runBatch(t, lead,
		queryprocessor.Step{SQL: "CREATE TABLE kept (id INT64, body STRING, PRIMARY KEY (id))"},
		queryprocessor.Step{SQL: "CREATE TABLE gone (id INT64, body STRING, PRIMARY KEY (id))"})
	rnd := rand.New(rand.NewPCG(492, 0))
	var bodies []string
	for b := range droppedRows / rowsPerBatch {
		var steps []queryprocessor.Step
		for i := range rowsPerBatch {
			id := types.Int64Value(int64(b*rowsPerBatch + i))
			kept, gone := letters(rnd, bodyBytes), letters(rnd, bodyBytes)
			bodies = append(bodies, gone)
			steps = append(steps,
				queryprocessor.Step{SQL: "INSERT INTO kept (id, body) VALUES ($p1, $p2)", Params: paramsOf(id, types.StringValue(kept))},
				queryprocessor.Step{SQL: "INSERT INTO gone (id, body) VALUES ($p1, $p2)", Params: paramsOf(id, types.StringValue(gone))})
		}
		runBatch(t, lead, steps...)
	}
	return bodies
}

// letters returns n random lowercase letters.
func letters(rnd *rand.Rand, n int) string {
	var b strings.Builder
	for range n {
		b.WriteByte(byte('a' + rnd.IntN(26)))
	}
	return b.String()
}

// walHolding returns the names of the files of the WAL of the data
// directory on fsys that hold one of bodies.
func walHolding(t *testing.T, fsys vfs.FS, bodies []string) []string {
	t.Helper()
	dir := path.Join(boundDir, WALDir)
	names, err := fsys.List(dir)
	if err != nil {
		t.Fatalf("list the WAL directory: %v", err)
	}
	var out []string
	for _, name := range names {
		data, err := vfs.ReadFile(fsys, path.Join(dir, name))
		if err != nil {
			t.Fatalf("read the WAL file %s: %v", name, err)
		}
		for _, body := range bodies {
			if bytes.Contains(data, []byte(body)) {
				out = append(out, name)
				break
			}
		}
	}
	return out
}

// A node drops a table and then gets no other entry, so the amount of
// entries after the last checkpoint stays far under the amount of a
// checkpoint. Once the bound of the WAL has passed since the apply of the
// drop, no file of the WAL holds the bytes of a row of the dropped table.
func TestNoFileOfTheWALHoldsTheRowsOfADroppedTableAfterTheBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		n, lead, clk, codes := openBound(t, fsys)
		bodies := fillGone(t, lead)
		// ExecuteTx returns after the apply of the drop.
		runBatch(t, lead, queryprocessor.Step{SQL: "DROP TABLE gone"})
		if got := walHolding(t, fsys, bodies); len(got) == 0 {
			t.Fatal("right after the drop, no file of the WAL holds the bytes of a row of the dropped table, so the check reads nothing")
		}
		backgroundtest.RunFor(t, n.o.Executor, clk, walBound)
		if got := walHolding(t, fsys, bodies); len(got) > 0 {
			t.Errorf("%s after the apply of the drop, the files %v of the WAL hold the bytes of rows of the dropped table", walBound, got)
		}
		if t.Failed() {
			t.Logf("the WAL holds the files %v", walNames(t, fsys))
		}
		closeBound(t, n, codes)
	})
}

// walNames returns the names of the files of the WAL of the data directory
// on fsys.
func walNames(t *testing.T, fsys vfs.FS) []string {
	t.Helper()
	names, err := fsys.List(path.Join(boundDir, WALDir))
	if err != nil {
		t.Fatalf("list the WAL directory: %v", err)
	}
	return names
}

// appendWaiting appends an entry of one put to the Journal of n, and waits
// for its commit. The caller holds the apply of the Global Shard, so the
// entry waits for its apply.
func appendWaiting(t *testing.T, n *Node, key string) logentry.LSN {
	t.Helper()
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: ids.StampOf(n.o.Clock.WallNow().Time()),
		Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte(key), Value: []byte("v")}},
	})
	if err != nil {
		t.Fatalf("encode the entry: %v", err)
	}
	ticket := journaltest.MustAppend(t, t.Context(), n.global.log, data)
	if err := n.global.log.WaitCommitted(t.Context(), ticket); err != nil {
		t.Fatalf("wait for the commit of LSN %d: %v", ticket.LSN(), err)
	}
	return ticket.LSN()
}

// checkpointWith makes a checkpoint of n, as at its time, while an entry
// that the Journal committed waits for its apply. A hook holds the apply of
// the Global Shard until the checkpoint returns, so Run applies the entry
// after the checkpoint. It returns the LSN of the entry.
func checkpointWith(t *testing.T, n *Node, key string) logentry.LSN {
	t.Helper()
	release := make(chan struct{})
	hold := func(s *shardUnit, _ logentry.LSN) {
		if s == n.global {
			<-release
		}
	}
	n.hooks.beforeApply.Store(&hold)
	defer func() {
		close(release)
		n.hooks.beforeApply.Store(nil)
	}()
	lsn := appendWaiting(t, n, key)
	if err := n.checkpointer.Checkpoint(); err != nil {
		t.Fatalf("make a checkpoint: %v", err)
	}
	if n.global.saved >= lsn {
		t.Fatalf("the checkpoint is at LSN %d, and holds the entry at LSN %d that waits for its apply", n.global.saved, lsn)
	}
	due, ok := n.checkpointer.Due().Get()
	if want := n.o.Executor.Elapsed() + checkpointTime; !ok || due != want {
		t.Errorf("after a checkpoint that leaves the committed entry at LSN %d, the next checkpoint is at (%v, %t), want %v: %s after this one", lsn, due, ok, want, checkpointTime)
	}
	return lsn
}

// A checkpoint can find an entry that the Journal committed, and that the
// State Machine did not apply yet, because a commit comes before its apply.
// The last segment of the WAL holds that entry, and the checkpoint does not.
// Here each checkpoint before the bound finds such an entry. Once the bound
// of the WAL has passed since the apply of the drop, no file of the WAL holds
// the bytes of a row of the dropped table all the same.
func TestTheWALKeepsItsBoundWhenEachCheckpointFindsAnEntryThatWaitsForItsApply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		n, lead, clk, codes := openBound(t, fsys)
		bodies := fillGone(t, lead)
		runBatch(t, lead, queryprocessor.Step{SQL: "DROP TABLE gone"})
		start := clk.WallNow().Time()
		// The State Machine applied the first entry after the open at the
		// start, so each checkpoint below comes before the time of the
		// next checkpoint.
		backgroundtest.RunFor(t, n.o.Executor, clk, checkpointTime-time.Minute)
		checkpointWith(t, n, "first")
		backgroundtest.RunFor(t, n.o.Executor, clk, checkpointTime-time.Minute)
		checkpointWith(t, n, "second")
		backgroundtest.RunFor(t, n.o.Executor, clk, walBound-clk.WallNow().Time().Sub(start))
		if got := walHolding(t, fsys, bodies); len(got) > 0 {
			t.Errorf("%s after the apply of the drop, the files %v of the WAL hold the bytes of rows of the dropped table", walBound, got)
		}
		if t.Failed() {
			t.Logf("the WAL holds the files %v", walNames(t, fsys))
		}
		closeBound(t, n, codes)
	})
}
