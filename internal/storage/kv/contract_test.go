package kv_test

// The contract tests of the space of a delete of a range.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/kvtest"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// flush flushes s, and fails the test on an error.
func flush(t *testing.T, s kv.Store) {
	t.Helper()
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

// used returns the space that the files on fsys use.
func used(t *testing.T, fsys *vfs.Mem) uint64 {
	t.Helper()
	space, err := fsys.Statfs("kv")
	if err != nil {
		t.Fatalf("Statfs: %v", err)
	}
	return space.Used
}

// sleep waits for d of the virtual time of the bubble of t.
func sleep(t *testing.T, d time.Duration) {
	ctx, cancel := context.WithTimeout(t.Context(), d)
	defer cancel()
	<-ctx.Done()
}

// The tables of the tests of the space of a delete of a range: files of the
// tables, each of batches of keys. tableKey returns the key number k of the
// batch number b of the file number f.
const tableFiles, tableBatches, tableKeys = 4, 20, 50

func tableKey(f, b, k int) []byte { return fmt.Appendf(nil, "f%02d b%03d k%03d", f, b, k) }

// openTimed returns the function that opens the Store with the fixed values
// of the build and the groups of the Table / State layer, as Open does, on
// an executor of backgroundtest whose steps the test runs, as
// openSteppedWith does.
func openTimed(t *testing.T) kvtest.Factory {
	return openSteppedWith(t, base.LoadFixed(0), keyspace.Group)
}

// openTimedStore opens a Store with f in the directory "kv" on fsys, as open
// does.
func openTimedStore(t *testing.T, f kvtest.Factory, fsys vfs.FS) kv.SteppedStore {
	t.Helper()
	return open(t, f, fsys).(kv.SteppedStore)
}

// fillTables writes the keys of the tables to s, and flushes after each file.
// It runs the background steps that need no time, and returns the space
// that the files use then.
func fillTables(t *testing.T, s kv.SteppedStore, fsys *vfs.Mem) uint64 {
	t.Helper()
	writeFiles(t, s, tableFiles, tableKey)
	s.Executor.RunUntilQuiet()
	return used(t, fsys)
}

// writeFiles writes the keys of files files to s, each with a random value,
// and flushes after each file. key gives the key number k of the batch number
// b of the file number f. The values are random, so that the compression of
// the tables keeps their size, and a file holds the bytes of each value as
// they are. tableValue gives the value of each key of the tables.
func writeFiles(t *testing.T, s kv.Store, files int, key func(f, b, k int) []byte) {
	t.Helper()
	for f := range files {
		for b := range tableBatches {
			var batch kv.Batch
			for k := range tableKeys {
				batch.Set(key(f, b, k), tableValue(key(f, b, k)))
			}
			write(t, s, &batch)
		}
		flush(t, s)
	}
}

// tableValue returns the random value of the key k.
func tableValue(k []byte) []byte {
	seed := uint64(0)
	for _, c := range k {
		seed = seed*131 + uint64(c)
	}
	r := rand.New(rand.NewPCG(seed, 2))
	value := make([]byte, 100)
	for i := range value {
		value[i] = byte(r.Uint32())
	}
	return value
}

// filesHolding returns the names of the files of the Store in the directory
// "kv" of fsys that hold the bytes of a value of one of the keys.
func filesHolding(t *testing.T, fsys vfs.FS, keys [][]byte) []string {
	t.Helper()
	names, err := fsys.List("kv")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	var out []string
	for _, name := range names {
		f, err := fsys.Open("kv/" + name)
		if err != nil {
			t.Fatalf("Open %s: %v", name, err)
		}
		data, err := io.ReadAll(f)
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		for _, k := range keys {
			if bytes.Contains(data, tableValue(k)) {
				out = append(out, name)
				break
			}
		}
	}
	return out
}

// deletedRange is a delete of a range of the keys of the tables.
type deletedRange struct {
	name         string
	lower, upper []byte
	// kept is the part of the keys that the range does not delete.
	kept float64
}

// deletedRanges are the deletes of the tests: one of all the keys, one that
// covers two files only in part, and one of a small part of one file. A
// range that holds a file whole frees its space at the flush of the
// deletion. Only the rewrite of a file frees the space of the part of the
// file that a range holds.
var deletedRanges = []deletedRange{
	{"all the keys", nil, nil, 0},
	{"the keys of two files and of parts of the files around them", tableKey(0, tableBatches/2, 0), tableKey(3, tableBatches/2, 0), 0.25},
	{"a small part of one file", tableKey(1, 8, 0), tableKey(1, 13, 0), 0.9375},
}

// keys returns the keys of the tables that r deletes.
func (r deletedRange) keys() [][]byte {
	var out [][]byte
	for f := range tableFiles {
		for b := range tableBatches {
			for k := range tableKeys {
				key := tableKey(f, b, k)
				if bytes.Compare(key, r.lower) >= 0 && (r.upper == nil || bytes.Compare(key, r.upper) < 0) {
					out = append(out, key)
				}
			}
		}
	}
	return out
}

// checkReclaimed checks that no file of the Store holds a value of a key
// that r deleted, and that the files use at most the space that remains
// after r, when the tables used full before it, and other keys use others.
func (r deletedRange) checkReclaimed(t *testing.T, fsys *vfs.Mem, full, others uint64, when string) {
	t.Helper()
	if names := filesHolding(t, fsys, r.keys()); len(names) > 0 {
		t.Errorf("%s, the files %v hold values of the deleted keys", when, names)
	}
	if got, limit := used(t, fsys), r.spaceAfter(full)+others; got > limit {
		t.Errorf("%s, the files use %d bytes, want at most %d: the tables used %d bytes before the deletion, and the other keys use %d", when, got, limit, full, others)
	}
}

// spaceAfter returns the most space that the files may use after the
// rewrites of the delete r ended, when they used full before it. The flush
// and the rewrites free most of the space of the deleted keys. The other
// space is the manifest and the parts of the data files that describe the
// tables: a tenth of the deleted part, and at least 4 KiB.
func (r deletedRange) spaceAfter(full uint64) uint64 {
	deleted := float64(full) * (1 - r.kept)
	return uint64(float64(full)*r.kept + max(deleted/10, 4096))
}

// del writes the delete of r to s, and freezes its memtable, as the owner
// does at its checkpoint.
func (r deletedRange) del(t *testing.T, s kv.SteppedStore) {
	t.Helper()
	var b kv.Batch
	b.DeleteRange(r.lower, r.upper)
	write(t, s, &b)
	if err := s.Freeze(); err != nil {
		t.Fatalf("Freeze: %v", err)
	}
}

// count returns the number of the keys that reader reads.
func count(t *testing.T, reader kv.Reader) int {
	t.Helper()
	n := 0
	if err := reader.Scan(nil, nil, func(_, _ []byte) error {
		n++
		return nil
	}); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	return n
}

// TestContractTheSpaceOfARangeDeletionComesBackAtTheFreeze fills several
// files of the tables, deletes a range of the keys, and calls Freeze, as the
// owner does at its checkpoint. The Store flushes the deletion then, with no
// other write and no other call. The flush takes each file that the range
// holds whole out of the state, so the space of the range of all the keys
// comes back with no time. The Store rewrites
// each file that the range holds in part at RewriteStartAge, so the test
// moves the clock past it for the other ranges, through the deadlines of the
// background work.
func TestContractTheSpaceOfARangeDeletionComesBackAtTheFreeze(t *testing.T) {
	for _, r := range deletedRanges {
		t.Run(r.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fsys := vfs.NewMem()
				s := openTimedStore(t, openTimed(t), fsys)
				full := fillTables(t, s, fsys)
				r.del(t, s)
				r.reclaimWait(t, s)
				r.checkReclaimed(t, fsys, full, 0, "after the Write of the deletion")
			})
		})
	}
}

// reclaimWait runs the background work of s until the space of r can come
// back, and the store does nothing more: until the executor is quiet, and
// through reclaim of the clock when r holds files in part.
func (r deletedRange) reclaimWait(t *testing.T, s kv.SteppedStore) {
	t.Helper()
	if r.kept > 0 {
		backgroundtest.RunFor(t, s.Executor, s.Clock, reclaim)
		return
	}
	s.Executor.RunUntilQuiet()
}

// TestContractAViewDelaysTheSpaceOfARangeDeletion takes a View before a
// delete of a range, and one after the flush of the deletion. The View
// before reads the keys of the range, so the files keep them while it is
// open, also an hour after RewriteStartAge. The View after reads no key of
// the range, and does not delay the space. When the View before closes, the
// space comes back with no other call. The time is virtual.
func TestContractAViewDelaysTheSpaceOfARangeDeletion(t *testing.T) {
	r := deletedRanges[0]
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		s := openTimedStore(t, openTimed(t), fsys)
		full := fillTables(t, s, fsys)
		before := view(t, s)
		r.del(t, s)
		s.Executor.RunUntilQuiet()
		after := view(t, s)
		backgroundtest.RunFor(t, s.Executor, s.Clock, time.Hour+reclaim)
		if names := filesHolding(t, fsys, r.keys()); len(names) == 0 {
			t.Errorf("an hour after the Write of the deletion, with a View from before it, no file holds the values of the deleted keys")
		}
		if got := used(t, fsys); got < full*9/10 {
			t.Errorf("an hour after the Write of the deletion, with a View from before it, the files use %d bytes, less than 90%% of the %d bytes before", got, full)
		}
		if got, want := count(t, before), tableFiles*tableBatches*tableKeys; got != want {
			t.Errorf("the View from before the deletion reads %d keys, want %d", got, want)
		}
		if got := count(t, after); got != 0 {
			t.Errorf("the View from after the deletion reads %d keys, want 0", got)
		}

		if err := after.Close(); err != nil {
			t.Fatalf("Close of the View from after the deletion: %v", err)
		}
		s.Executor.RunUntilQuiet()
		if names := filesHolding(t, fsys, r.keys()); len(names) == 0 {
			t.Errorf("after the Close of the View from after the deletion, no file holds the values of the deleted keys: the space did not wait for the View from before")
		}
		if err := before.Close(); err != nil {
			t.Fatalf("Close of the View from before the deletion: %v", err)
		}
		r.reclaimWait(t, s)
		r.checkReclaimed(t, fsys, full, 0, "after the Close of the View from before the deletion")
	})
}

// TestContractAViewFromBeforeTheFlushOfADeletionDelaysTheSpace writes keys,
// makes them durable, and deletes all of them. It takes a View after the
// Write of the deletion and before the flush of the deletion switches the
// state: BeforeFlush holds that flush until the test took the View. The
// View reads no key, and holds the files of the keys, which stay on the disk
// after the flush. When the View closes, they leave the disk.
func TestContractAViewFromBeforeTheFlushOfADeletionDelaysTheSpace(t *testing.T) {
	fsys := vfs.NewMem()
	var held atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	hold := func() error {
		if held.CompareAndSwap(true, false) {
			close(entered)
			<-release
		}
		return nil
	}
	st, err := openStepped(t, modelFixed())(fsys, "kv", kv.Options{BeforeFlush: hold})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	stepped := st.(kv.SteppedStore)
	t.Cleanup(func() {
		releaseOnce()
		if err := stepped.Close(); err != nil && !errors.Is(err, kv.ErrClosed) {
			t.Errorf("Close: %v", err)
		}
	})
	var keys [][]byte
	for b := range tableBatches {
		var batch kv.Batch
		for k := range tableKeys {
			key := tableKey(0, b, k)
			keys = append(keys, key)
			batch.Set(key, tableValue(key))
		}
		batch.SetApplied(fmt.Appendf(nil, "batch %d", b))
		write(t, stepped, &batch)
	}
	flush(t, stepped)
	if names := filesHolding(t, fsys, keys); len(names) == 0 {
		t.Fatal("after the Flush, no file holds the values of the keys")
	}
	held.Store(true)
	var del kv.Batch
	del.DeleteRange(nil, nil)
	del.SetApplied([]byte("deletion"))
	write(t, stepped, &del)
	if err := stepped.Freeze(); err != nil {
		t.Fatalf("Freeze: %v", err)
	}
	<-entered
	v := view(t, stepped)
	if got := count(t, v); got != 0 {
		t.Errorf("the View from after the Write of the deletion reads %d keys, want 0", got)
	}
	releaseOnce()
	stepped.Executor.RunUntilQuiet()
	if err := stepped.Broken(); err != nil {
		t.Fatalf("Broken: %v", err)
	}
	if durable, err := stepped.DurableApplied(); err != nil || string(durable) != "deletion" {
		t.Fatalf("after the step, DurableApplied = %q, %v, want the record of the deletion", durable, err)
	}
	if names := filesHolding(t, fsys, keys); len(names) == 0 {
		t.Errorf("after the flush of the deletion, with a View from before its switch, no file holds the values of the deleted keys")
	}
	if err := v.Close(); err != nil {
		t.Fatalf("Close of the View: %v", err)
	}
	if names := filesHolding(t, fsys, keys); len(names) > 0 {
		t.Errorf("after the Close of the View, the files %v hold values of the deleted keys", names)
	}
}

// TestContractTheSpaceOfARangeDeletionComesBackAfterAnOpen makes a delete of
// a range durable while a View from before it is open, and closes the
// Store, which closes the View. The durable state records the time of the
// deletion in each file that the range holds in part. The Store that opens
// again on the files frees the space of the range with no other call: the
// files that the range holds whole are not in the state, and the files that
// it holds in part get their rewrite.
func TestContractTheSpaceOfARangeDeletionComesBackAfterAnOpen(t *testing.T) {
	for _, r := range deletedRanges {
		t.Run(r.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fsys := vfs.NewMem()
				timed := openTimed(t)
				s := openTimedStore(t, timed, fsys)
				full := fillTables(t, s, fsys)
				view(t, s)
				r.del(t, s)
				flush(t, s)
				if err := s.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				again := openTimedStore(t, timed, fsys)
				r.reclaimWait(t, again)
				r.checkReclaimed(t, fsys, full, 0, "after the open")
			})
		})
	}
}

// TestADeleteOfAnEmptyRangeStartsNoFlush deletes a range whose lower bound
// is its upper bound. It deletes no key, so the Store does not freeze its
// memtable for it and starts no flush, and the Store keeps working.
func TestADeleteOfAnEmptyRangeStartsNoFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openTimedStore(t, openTimed(t), vfs.NewMem())
		var b kv.Batch
		b.Set([]byte("b"), []byte("1"))
		b.DeleteRange([]byte("b"), []byte("b"))
		write(t, s, &b)
		s.Executor.RunUntilQuiet()
		// StepBytes[0] is the bytes of the flushes, the first kind of
		// StepKindNames.
		st := stats(t, s.EngineStore)
		if st.StepBytes[0] != 0 || st.DeletedDataFiles != 0 {
			t.Errorf("after a delete of an empty range, the Store flushed %d bytes, and %d files wait for their rewrite, want none", st.StepBytes[0], st.DeletedDataFiles)
		}
		checkGet(t, s, "b", ptr("1"))
	})
}
