package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"path"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// The tests in this file drop a table, and look at the files of the Table /
// State layer: the bytes of the rows of the table stay in the files while a
// snapshot from before the drop reads them, and leave the files after it.

// stateDir is the directory of the State Machine on the disk of the tests.
const stateDir = "state"

// kvDir is the directory of the Table / State layer in stateDir.
const kvDir = stateDir + "/kv"

// life is one life of a server on a disk: a State Machine in stateDir, and
// a Journal in memory whose run passes it each committed entry.
type life struct {
	*env
	stopped bool
}

// openLife opens the State Machine in stateDir on fsys, with its Table /
// State layer on the clock c, and starts the run of a Journal in memory. The
// test stops the life with stop, or at its end.
func openLife(t *testing.T, fsys vfs.FS, c clock.Clock) *life {
	t.Helper()
	ex := backgroundtest.New(t, c)
	m, err := openStateMachine(fsys, stateDir, c, ex)
	if err != nil {
		t.Fatalf("open the state machine: %v", err)
	}
	e := &life{env: &env{log: &recordingLog{Log: mem.New()}, machine: m, ex: ex}}
	e.run = journaltest.Start(t.Context(), e.log, journaltest.WithoutSnapshots(m))
	t.Cleanup(func() { e.stop(t) })
	return e
}

// stop ends the run of the Journal, and closes the State Machine and the
// Journal, unless the life stopped before. The State Machine makes a
// checkpoint when it closes.
func (e *life) stop(t *testing.T) {
	t.Helper()
	if e.stopped {
		return
	}
	e.stopped = true
	if err := e.run.Stop(); !errors.Is(err, context.Canceled) {
		t.Errorf("the run of the log layer ended with %v, want the end of its context", err)
	}
	if err := e.machine.Close(); err != nil {
		t.Errorf("close the state machine: %v", err)
	}
	if err := e.log.Close(); err != nil {
		t.Errorf("close the log layer: %v", err)
	}
}

// The tables of the tests: the table t that the tests drop, and the table u
// that stays. Each batch inserts rowsPerBatch rows of t and keptPerDropped
// times as many rows of u, so that the rows of t are a small part of each
// file. The drop then takes no file whole out of the state, and the bytes of
// the rows leave the files only through a merge or the rewrite of a file at
// RewriteStartAge.
const (
	droppedBatches = 20
	rowsPerBatch   = 10
	keptPerDropped = 20
)

// letters returns n random letters of r. The compression of the files keeps
// them as they are, so a file that holds a value holds its bytes.
func letters(r *rand.Rand, n int) string {
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	b := make([]byte, n)
	for i := range b {
		b[i] = alphabet[r.IntN(len(alphabet))]
	}
	return string(b)
}

// fillT creates the tables t and u, and inserts their rows. Each name of t
// is 64 random letters. It flushes the Table / State layer, so that the rows
// are in its files, and returns the names of t.
func fillT(t *testing.T, e *life, l *Processor) [][]byte {
	t.Helper()
	batch(t, l, step(createT), step("CREATE TABLE u (id INT64, v STRING, PRIMARY KEY (id))"))
	r := rand.New(rand.NewPCG(3, 4))
	var names [][]byte
	for b := range droppedBatches {
		var steps []Step
		for i := range rowsPerBatch {
			name := letters(r, 64)
			names = append(names, []byte(name))
			steps = append(steps, step("INSERT INTO t (id, name, ok) VALUES ($p1, $p2, NULL)", i64(int64(b*rowsPerBatch+i)), str(name)))
		}
		for i := range rowsPerBatch * keptPerDropped {
			steps = append(steps, step("INSERT INTO u (id, v) VALUES ($p1, $p2)", i64(int64((b*rowsPerBatch*keptPerDropped)+i)), str(letters(r, 64))))
		}
		batch(t, l, steps...)
	}
	tables, _ := e.machine.Layers()
	if err := tables.Flush(); err != nil {
		t.Fatalf("flush the table / state layer: %v", err)
	}
	return names
}

// filesWithNames returns the names of the files of the Table / State layer on
// fsys that hold the bytes of one of the names.
func filesWithNames(t *testing.T, fsys vfs.FS, names [][]byte) []string {
	t.Helper()
	files, err := fsys.List(kvDir)
	if err != nil {
		t.Fatalf("list the files of the table / state layer: %v", err)
	}
	var out []string
	for _, file := range files {
		f, err := fsys.Open(path.Join(kvDir, file))
		if err != nil {
			t.Fatalf("open %s: %v", file, err)
		}
		data, err := io.ReadAll(f)
		err = errors.Join(err, f.Close())
		if err != nil {
			t.Fatalf("read %s: %v", file, err)
		}
		for _, name := range names {
			if bytes.Contains(data, name) {
				out = append(out, file)
				break
			}
		}
	}
	return out
}

// readState calls read with a view of the last committed state of e, and
// closes the view, so that it does not keep the files that the state no
// longer names.
func readState(t *testing.T, e *life, read func(state kv.Reader)) {
	t.Helper()
	v, err := e.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	read(v)
	if err := v.Close(); err != nil {
		t.Fatalf("close the view: %v", err)
	}
}

// openMachine opens the State Machine in stateDir on fsys, as a start of a
// server does before its Journal passes the entries after the checkpoint,
// with its Table / State layer on the clock c. It returns the Machine and the
// executor of its background work. The test closes it at its end.
func openMachine(t *testing.T, fsys vfs.FS, c clock.Clock) (*statemachine.Machine, *background.Executor) {
	t.Helper()
	ex := backgroundtest.New(t, c)
	m, err := openStateMachine(fsys, stateDir, c, ex)
	if err != nil {
		t.Fatalf("open the state machine: %v", err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Errorf("close the state machine: %v", err)
		}
	})
	return m, ex
}

// keysOfTable returns the keys of the table id in the ranges that its drop
// deletes, as state reads them.
func keysOfTable(t *testing.T, state kv.Reader, id catalog.ObjectID) []string {
	t.Helper()
	var out []string
	for _, s := range catalog.TableSpans(id) {
		out = append(out, keysIn(t, state, s.Start, s.End)...)
	}
	return out
}

// checkRowsRead checks that tx reads every row of t, with the names.
func checkRowsRead(t *testing.T, tx *txn.Tx, names [][]byte, when string) {
	t.Helper()
	res := runIn(t, tx, step("SELECT * FROM t ORDER BY id"))
	if len(res[0].Rows) != len(names) {
		t.Fatalf("%s, the snapshot from before the drop reads %d rows of t, want %d", when, len(res[0].Rows), len(names))
	}
	for i, r := range res[0].Rows {
		if got := r[1].AsString(); got != string(names[i]) {
			t.Errorf("%s, row %d of t has the name %q, want %q", when, i, got, names[i])
		}
	}
}

// TestTheFilesDropTheRowsOfADroppedTableAfterTheOlderSnapshots drops a table
// while a transaction from before the drop reads it. The rows of the table
// share their file with the rows of another table. The transaction still
// reads every row after the drop, and the files of the Table / State layer
// keep the rows, also an hour later. A checkpoint after the drop flushes
// the delete of the range of the table, as the node makes one within its
// time. When the transaction ends, no file holds the bytes of a row
// RewriteStartAge later with no other write, and
// the state has no key of the table, also after a restart. The Table / State
// layer runs on a virtual clock, and RunFor runs its steps through each
// time. The test runs in a bubble, for the steps that wait on the monotonic
// clock in the free mode of the executor.
func TestTheFilesDropTheRowsOfADroppedTableAfterTheOlderSnapshots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		v := clock.NewVirtual(clock.Real{})
		e := openLife(t, fsys, v)
		l := e.start(t, &fixedClock{t0})
		names := fillT(t, e, l)
		var id catalog.ObjectID
		readState(t, e, func(state kv.Reader) { id = definitionIn(t, state, "t").ID })
		a := begin(t, l)
		checkRowsRead(t, a, names, "before the drop")

		batch(t, l, step("DROP TABLE t"))
		checkRowsRead(t, a, names, "after the drop")
		// The node makes a checkpoint within its time after the drop, and
		// the checkpoint flushes the delete of the range of the table.
		if err := e.machine.Checkpoint(); err != nil {
			t.Fatalf("make a checkpoint: %v", err)
		}
		backgroundtest.RunFor(t, e.ex, v, time.Hour)
		if files := filesWithNames(t, fsys, names); len(files) == 0 {
			t.Errorf("an hour after the drop, while a snapshot from before it is open, no file holds the rows of t")
		}
		if err := a.Close(); err != nil {
			t.Fatalf("close the transaction: %v", err)
		}
		backgroundtest.RunFor(t, e.ex, v, storagefixed.RewriteStartAge)
		if files := filesWithNames(t, fsys, names); len(files) > 0 {
			t.Errorf("RewriteStartAge after the snapshot from before the drop closed, the files %v hold rows of t", files)
		}
		readState(t, e, func(state kv.Reader) {
			if keys := keysOfTable(t, state, id); len(keys) > 0 {
				t.Errorf("after the drop, the state has the keys %x of t", keys)
			}
		})
		e.stop(t)

		restarted, ex := openMachine(t, fsys, v)
		tables, _ := restarted.Layers()
		if keys := keysOfTable(t, tables, id); len(keys) > 0 {
			t.Errorf("after a restart, the state has the keys %x of t", keys)
		}
		ex.RunUntilQuiet()
		if files := filesWithNames(t, fsys, names); len(files) > 0 {
			t.Errorf("after a restart, the files %v hold rows of t", files)
		}
	})
}

// copyTree copies the directory dir of from, with each file and directory in
// it, to the same path of to.
func copyTree(t *testing.T, from, to vfs.FS, dir string) {
	t.Helper()
	if err := vfs.MkdirAll(to, dir); err != nil {
		t.Fatal(err)
	}
	names, err := from.List(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		p := path.Join(dir, name)
		info, err := from.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if info.IsDir() {
			copyTree(t, from, to, p)
			continue
		}
		f, err := from.Open(p)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(f)
		err = errors.Join(err, f.Close())
		if err != nil {
			t.Fatal(err)
		}
		g, err := to.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		_, err = g.Write(data)
		err = errors.Join(err, g.Close())
		if err != nil {
			t.Fatal(err)
		}
	}
}

// TestTheFilesDropTheRowsOfADroppedTableAfterARestart drops a table while a
// transaction from before the drop is open, and flushes the Table / State
// layer, so that its files hold the deletion and the rows. The process
// stops there: the test copies the files, as a process that stops at once
// leaves them. After a start on the copy, the state has no key of the
// table, and RewriteStartAge later with no write, no file holds the bytes of
// a row. The test runs in a bubble, so that synctest.Wait waits until no
// goroutine writes, and the copy is the disk at one moment. The Table / State
// layer runs on a virtual clock, and RunFor runs its steps through the time.
func TestTheFilesDropTheRowsOfADroppedTableAfterARestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		v := clock.NewVirtual(clock.Real{})
		e := openLife(t, fsys, v)
		l := e.start(t, &fixedClock{t0})
		names := fillT(t, e, l)
		var id catalog.ObjectID
		readState(t, e, func(state kv.Reader) { id = definitionIn(t, state, "t").ID })
		a := begin(t, l)
		batch(t, l, step("DROP TABLE t"))
		checkRowsRead(t, a, names, "after the drop")
		tables, _ := e.machine.Layers()
		if err := tables.Flush(); err != nil {
			t.Fatalf("flush the table / state layer: %v", err)
		}
		synctest.Wait()
		disk := vfs.NewMem()
		copyTree(t, fsys, disk, stateDir)
		if files := filesWithNames(t, disk, names); len(files) == 0 {
			t.Fatalf("when the process stops, no file holds the rows of t, so the test checks no rewrite after the start")
		}

		started, ex := openMachine(t, disk, v)
		tables, _ = started.Layers()
		backgroundtest.RunFor(t, ex, v, storagefixed.RewriteStartAge)
		if files := filesWithNames(t, disk, names); len(files) > 0 {
			t.Errorf("RewriteStartAge after the start, the files %v hold rows of t", files)
		}
		if keys := keysOfTable(t, tables, id); len(keys) > 0 {
			t.Errorf("after the start, the state has the keys %x of t", keys)
		}
	})
}

// sleep waits for d of the virtual time of the bubble of t.
func sleep(t *testing.T, d time.Duration) {
	ctx, cancel := context.WithTimeout(t.Context(), d)
	defer cancel()
	<-ctx.Done()
}

// The sizes of the scale check of the old versions: the rows of the table,
// the letters of each value, the writes in each second of the slower run,
// and how many times as many writes the faster run makes. The faster run
// writes more than the memory for writes of the Table / State layer holds,
// so the layer also flushes on its own.
const (
	scaleRows   = 100
	scaleValue  = 1024
	scaleRate   = 2
	scaleFactor = 10
)

// oldVersionsGrowth holds a snapshot of a table of scaleRows rows for the
// whole limit snapshots.HoldMax, while it updates rate rows in each second, one
// row in each batch. The leader runs on the clock of the bubble, so the
// leader time is the virtual time, and the snapshot reads its rows at its
// limit. It returns the space that the files of the
// Table / State layer use at the end, less the space that they used when it
// took the snapshot. It flushes the layer before each measure, so that the
// measure holds the writes that the layer keeps only in memory, and it runs
// the background work of the layer until it is quiet. It takes the snapshot
// after the first measure, so that the snapshot holds the data file of its
// rows: a snapshot of rows that are only in a memtable keeps them in
// memory, and a merge may then remove their file from the disk.
func oldVersionsGrowth(t *testing.T, rate int) uint64 {
	t.Helper()
	var growth uint64
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		e := openLife(t, fsys, clock.Real{})
		l := e.start(t, clock.Real{})
		r := rand.New(rand.NewPCG(5, 6))
		batch(t, l, step("CREATE TABLE u (id INT64, v STRING, PRIMARY KEY (id))"))
		for i := range scaleRows {
			batch(t, l, step("INSERT INTO u (id, v) VALUES ($p1, $p2)", i64(int64(i)), str(letters(r, scaleValue))))
		}
		measure := func() uint64 {
			tables, _ := e.machine.Layers()
			if err := tables.Flush(); err != nil {
				t.Fatalf("flush the table / state layer: %v", err)
			}
			e.ex.RunUntilQuiet()
			space, err := fsys.Statfs(kvDir)
			if err != nil {
				t.Fatal(err)
			}
			return space.Used
		}
		start := measure()
		held := begin(t, l)
		if res := runIn(t, held, step("SELECT * FROM u")); len(res[0].Rows) != scaleRows {
			t.Fatalf("the snapshot reads %d rows, want %d", len(res[0].Rows), scaleRows)
		}
		n := 0
		for range snapshots.HoldMax / time.Second {
			for range rate {
				batch(t, l, step("UPDATE u SET v = $p1 WHERE id = $p2", str(letters(r, scaleValue)), i64(int64(n%scaleRows))))
				n++
			}
			sleep(t, time.Second)
		}
		end := measure()
		if res := runIn(t, held, step("SELECT * FROM u")); len(res[0].Rows) != scaleRows {
			t.Fatalf("at the end, the snapshot reads %d rows, want %d", len(res[0].Rows), scaleRows)
		}
		if end > start {
			growth = end - start
		}
		t.Logf("%d updates in %s with a held snapshot: the files grew from %d to %d bytes", n, snapshots.HoldMax, start, end)
	})
	return growth
}

// TestScaleOldVersionsUnderAHeldSnapshot holds a snapshot for its whole limit
// while the writes go on, at a rate and at scaleFactor times that rate. The
// space of the old versions that the snapshot keeps grows at most
// scaleFactor times.
func TestScaleOldVersionsUnderAHeldSnapshot(t *testing.T) {
	slow := oldVersionsGrowth(t, scaleRate)
	fast := oldVersionsGrowth(t, scaleRate*scaleFactor)
	if slow == 0 {
		t.Fatalf("at %d writes a second, the files did not grow under the held snapshot, so the check measures no old version", scaleRate)
	}
	if fast > scaleFactor*slow {
		t.Errorf("at %d writes a second, the old versions under a held snapshot use %d bytes, and at %d writes a second %d bytes, more than %d times as many", scaleRate, slow, scaleRate*scaleFactor, fast, scaleFactor)
	}
}
