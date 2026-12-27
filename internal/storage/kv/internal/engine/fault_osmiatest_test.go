//go:build osmiatest

package engine

import (
	"errors"
	"fmt"
	"maps"
	"path"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// nth is a vfs.Injector that fails the n-th operation of one class, from 1,
// while it is on. It counts the operations of the class while it is on.
type nth struct {
	mu    sync.Mutex
	on    bool
	class vfs.Class
	n     int
	seen  int
	// failed is the path of the operation that failed, or "".
	failed string
}

func (f *nth) inject(class vfs.Class, p string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.on || class != f.class {
		return nil
	}
	f.seen++
	if f.seen == f.n {
		f.failed = p
		return syscall.EIO
	}
	return nil
}

func (f *nth) set(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.on = on
}

func (f *nth) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seen
}

// faultDisk is a recording of the changes of a disk in memory, and a fault
// over it.
type faultDisk struct {
	rec *vfs.Recording
	inj *nth
	fs  *vfs.Fault
}

func newFaultDisk(start *vfs.Mem, class vfs.Class, n int) *faultDisk {
	d := &faultDisk{rec: vfs.NewRecording(start), inj: &nth{class: class, n: n}}
	d.fs = vfs.NewFault(d.rec, d.inj.inject)
	return d
}

// flushState writes the state before the flush of the fault tests: a run of
// level 0, and a frozen memtable whose flush writes several data files, with
// sets, with delete marks that the run needs, and with a delete of a range
// that narrows the run. It returns the keys and the values before and after
// the flush.
func flushState(t *testing.T, e *Engine) (before, after map[string]string) {
	t.Helper()
	before = map[string]string{}
	var ops []memtable.Op
	for i := range 30 {
		k, v := fmt.Sprintf("k%03d", 2*i), fmt.Sprintf("old value %d", i)
		ops = append(ops, set(k, v))
		before[k] = v
	}
	mustWrite(t, e, "before", ops...)
	mustFlush(t, e)
	after = maps.Clone(before)
	ops = nil
	for i := range 40 {
		k := fmt.Sprintf("k%03d", i)
		if i%3 == 0 {
			ops = append(ops, del(k))
			delete(after, k)
			continue
		}
		v := fmt.Sprintf("new value %d", i)
		ops = append(ops, set(k, v))
		after[k] = v
	}
	ops = append(ops, memtable.DeleteRange(keyRange("k050", "k056")))
	for _, k := range []string{"k050", "k052", "k054"} {
		delete(after, k)
	}
	mustWrite(t, e, "after", ops...)
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	return before, after
}

// checkBroken checks the engine after the break whose error is first: each
// call returns the first error, the owner heard of the break once, and no
// operation reached the disk after the break, which was at the length
// atBreak of the recording.
func checkBroken(t *testing.T, e *Engine, d *faultDisk, b *breaks, first error, atBreak int) {
	t.Helper()
	_, snapErr := e.View()
	calls := map[string]error{
		"Write":  e.Write([]memtable.Op{set("x", "1")}, []byte("x"), nil),
		"Freeze": e.Freeze(),
		"Flush":  e.Flush(),
		"View":   snapErr,
	}
	_, calls["Step"] = e.Step()
	_, calls["Applied"] = e.Applied()
	_, calls["DurableApplied"] = e.DurableApplied()
	_, _, calls["Get"] = e.Get([]byte("k001"))
	calls["Scan"] = e.Scan(all, func([]byte, []byte) error { return nil })
	calls["ScanReverse"] = e.ScanReverse(all, func([]byte, []byte) error { return nil })
	calls["Close"] = e.Close()
	for name, err := range calls {
		if !errors.Is(err, first) {
			t.Errorf("%s after the break = %v, want the first error %v", name, err, first)
		}
	}
	if b.count() != 1 {
		t.Errorf("the owner heard of the break %d times, want once", b.count())
	}
	if ops := d.rec.Ops(); len(ops) != atBreak {
		t.Errorf("after the break, the disk got %d more operations, the first %v (SE-10)", len(ops)-atBreak, ops[atBreak])
	}
}

// TestAFailureAtEachPlaceOfAFlushBreaksTheEngine fails each write, and then
// each sync, of a flush, one at a time. The flush returns the error with the
// mark of a failed write, the engine breaks, the owner hears of it once, and
// no later operation reaches the disk (SE-10). The flush reads no file. An
// engine that opens on the disk afterwards holds the state before the flush
// or after it, whole.
func TestAFailureAtEachPlaceOfAFlushBreaksTheEngine(t *testing.T) {
	// The check of the value references after each step reads the data
	// files. The flush itself reads none, so the test turns the check off.
	noRefCheck = true
	t.Cleanup(func() { noRefCheck = false })
	for _, class := range []vfs.Class{vfs.ClassWrite, vfs.ClassSync, vfs.ClassRead} {
		// The run with no failure counts the operations of the class.
		d := newFaultDisk(vfs.NewMem(), class, 0)
		e := mustOpen(t, options(d.fs, testFixed(), nil))
		flushState(t, e)
		d.inj.set(true)
		mustSteps(t, e)
		places := d.inj.count()
		if class == vfs.ClassRead {
			if places != 0 {
				t.Fatalf("the flush read the disk %d times, want none", places)
			}
			continue
		}
		if places < 3 {
			t.Fatalf("the flush made %d operations of the class %s, want more", places, class)
		}
		t.Logf("the flush makes %d operations of the class %s", places, class)
		for n := 1; n <= places; n++ {
			t.Run(fmt.Sprintf("%s %d", class, n), func(t *testing.T) {
				d := newFaultDisk(vfs.NewMem(), class, n)
				b := &breaks{}
				atBreak := -1
				b.at = func() { atBreak = len(d.rec.Ops()) }
				e, err := Open(options(d.fs, testFixed(), b))
				if err != nil {
					t.Fatal(err)
				}
				before, after := flushState(t, e)
				d.inj.set(true)
				ran, err := e.Step()
				if !ran || !errors.Is(err, diskerr.ErrWriteFailed) || !errors.Is(err, syscall.EIO) {
					t.Fatalf("the step = %t, %v, want the failed %s with the mark of a failed write", ran, err, class)
				}
				if d.inj.failed == "" || atBreak < 0 {
					t.Fatal("no operation failed, or the owner did not hear of the break")
				}
				checkBroken(t, e, d, b, err, atBreak)

				// The disk keeps the state before the flush, or after it.
				d.inj.set(false)
				e2 := mustOpen(t, options(d.rec, testFixed(), nil))
				rec, err := e2.DurableApplied()
				if err != nil {
					t.Fatal(err)
				}
				want := before
				if string(rec) == "after" {
					want = after
				}
				if string(rec) != "before" && string(rec) != "after" {
					t.Fatalf("after the failure at %s, the engine opens with the applied record %q", d.inj.failed, rec)
				}
				mustContain(t, e2, want)
			})
		}
	}
}

// readState writes a state of several runs and data files, closes the
// engine, and returns the disk and the keys and their values.
func readState(t *testing.T) (*vfs.Mem, map[string]string) {
	t.Helper()
	mem := vfs.NewMem()
	e, err := Open(options(mem, testFixed(), nil))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{}
	for round := range 3 {
		var ops []memtable.Op
		for i := range 30 {
			k, v := fmt.Sprintf("k%03d", (i*7+round*11)%50), fmt.Sprintf("value %d.%d", round, i)
			ops = append(ops, set(k, v))
			want[k] = v
		}
		mustWrite(t, e, "", ops...)
		mustFlush(t, e)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	return mem, want
}

// TestAFailedReadBreaksTheEngine fails each read of the reads of every key,
// one at a time, on an engine whose caches are empty. The read returns the
// error with the mark of corrupted data, the engine breaks, the owner hears
// of it once, and no operation reaches the disk after it (SE-10).
func TestAFailedReadBreaksTheEngine(t *testing.T) {
	mem, want := readState(t)
	readAll := func(e *Engine) error {
		got, err := contents(e)
		if err == nil && !maps.Equal(got, want) {
			err = fmt.Errorf("the engine holds %v, want %v", got, want)
		}
		return err
	}
	d := newFaultDisk(mem, vfs.ClassRead, 0)
	e := mustOpen(t, options(d.fs, testFixed(), nil))
	d.inj.set(true)
	if err := readAll(e); err != nil {
		t.Fatal(err)
	}
	places := d.inj.count()
	if places < 10 {
		t.Fatalf("the reads read the disk %d times, want more", places)
	}
	for n := 1; n <= places; n++ {
		t.Run(fmt.Sprintf("read %d", n), func(t *testing.T) {
			d := newFaultDisk(mem, vfs.ClassRead, n)
			b := &breaks{}
			atBreak := -1
			b.at = func() { atBreak = len(d.rec.Ops()) }
			e, err := Open(options(d.fs, testFixed(), b))
			if err != nil {
				t.Fatal(err)
			}
			d.inj.set(true)
			err = readAll(e)
			if !errors.Is(err, diskerr.ErrDataCorrupted) || !errors.Is(err, syscall.EIO) || atBreak < 0 {
				t.Fatalf("the reads = %v, want the failed read with the mark of corrupted data, and the owner told", err)
			}
			checkBroken(t, e, d, b, e.fs.Err(), atBreak)
		})
	}
}

// corrupt changes one byte in the middle of each data file of mem.
func corrupt(t *testing.T, mem *vfs.Mem) {
	t.Helper()
	for _, n := range dataFiles(t, mem) {
		f, err := mem.OpenReadWrite(path.Join(dir, n))
		if err != nil {
			t.Fatal(err)
		}
		info, err := f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		b := make([]byte, 1)
		off := info.Size() / 2
		if _, err := f.ReadAt(b, off); err != nil {
			t.Fatal(err)
		}
		b[0] ^= 0x10
		if _, err := f.WriteAt(b, off); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// TestAReadOfChangedBytesOnTheGoroutineOfASnapshotBreaksTheEngine changes a
// byte of each data file, and walks a snapshot on another goroutine than the
// one that made it. The walk returns corrupted data, and no wrong value
// (SE-6). The goroutine of the walk tells the owner, once, before the walk
// returns. Each later call returns the first error.
func TestAReadOfChangedBytesOnTheGoroutineOfASnapshotBreaksTheEngine(t *testing.T) {
	mem, want := readState(t)
	corrupt(t, mem)
	b := &breaks{}
	e := mustOpen(t, options(mem, testFixed(), b))
	snap, err := e.View()
	if err != nil {
		t.Fatal(err)
	}
	calls := testworkers.Start(1, func(int) error {
		err := snap.Scan(all, func(k, v []byte) error {
			if want[string(k)] != string(v) {
				return fmt.Errorf("the walk gave the wrong value %q of %q", v, k)
			}
			return nil
		})
		if !errors.Is(err, diskerr.ErrDataCorrupted) {
			return fmt.Errorf("the walk of changed files returned %w, want corrupted data", err)
		}
		if n := b.count(); n != 1 {
			return fmt.Errorf("when the walk returned, the owner heard of the break %d times, want once", n)
		}
		return nil
	})
	if err := calls.Wait(); err != nil {
		t.Fatal(err)
	}
	first := e.fs.Err()
	if _, _, err := snap.Get([]byte("k001")); !errors.Is(err, first) {
		t.Fatalf("a get after the break = %v, want the first error", err)
	}
	if err := snap.Close(); !errors.Is(err, first) {
		t.Fatalf("the Close of the snapshot after the break = %v, want the first error", err)
	}
	if err := e.Close(); !errors.Is(err, first) || b.count() != 1 {
		t.Fatalf("Close after the break = %v with %d breaks, want the first error and one break", err, b.count())
	}
	if !strings.Contains(first.Error(), ".data") {
		t.Fatalf("the first error %v does not name the data file", first)
	}
}

// A Cursor that reads changed bytes returns corrupted data, and no wrong
// value. Each later read of the Cursor, and its Close, return the error of
// the source that failed.
func TestACursorThatReadsChangedBytesKeepsTheError(t *testing.T) {
	mem, want := readState(t)
	corrupt(t, mem)
	e := mustOpen(t, options(mem, testFixed(), &breaks{}))
	snap, err := e.View()
	if err != nil {
		t.Fatal(err)
	}
	c, err := snap.Cursor()
	if err != nil {
		t.Fatal(err)
	}
	err = c.Scan(all, func(k, v []byte) error {
		if want[string(k)] != string(v) {
			return fmt.Errorf("the cursor gave the wrong value %q of %q", v, k)
		}
		return nil
	})
	if !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("the read of changed files = %v, want corrupted data", err)
	}
	if again := c.Scan(cursorRange("k000", "k001"), func([]byte, []byte) error { return nil }); !errors.Is(again, diskerr.ErrDataCorrupted) {
		t.Errorf("a read after the failure = %v, want corrupted data", again)
	}
	if cerr := c.Close(); !errors.Is(cerr, diskerr.ErrDataCorrupted) {
		t.Errorf("the Close after the failure = %v, want corrupted data", cerr)
	}
	if serr := snap.Close(); !errors.Is(serr, e.fs.Err()) {
		t.Errorf("the Close of the snapshot after the break = %v, want the first error", serr)
	}
}

// TestAReverseReadOfChangedBytesBreaksTheEngine checks that ScanReverse and
// Cursor.ScanReverse return corrupted data with no wrong value and break the
// engine once when a data file has bit-rot (SE-6, SE-10).
func TestAReverseReadOfChangedBytesBreaksTheEngine(t *testing.T) {
	for _, useCursor := range []bool{false, true} {
		name := "snapshot"
		if useCursor {
			name = "cursor"
		}
		t.Run(name, func(t *testing.T) {
			mem, want := readState(t)
			corrupt(t, mem)
			b := &breaks{}
			e := mustOpen(t, options(mem, testFixed(), b))
			snap, err := e.View()
			if err != nil {
				t.Fatal(err)
			}
			var scanErr error
			if useCursor {
				c, err := snap.Cursor()
				if err != nil {
					t.Fatal(err)
				}
				scanErr = c.ScanReverse(all, func(k, v []byte) error {
					if want[string(k)] != string(v) {
						return fmt.Errorf("the reverse cursor gave the wrong value %q of %q", v, k)
					}
					return nil
				})
				if again := c.ScanReverse(cursorRange("k000", "k001"), func([]byte, []byte) error { return nil }); !errors.Is(again, diskerr.ErrDataCorrupted) {
					t.Errorf("a reverse read after the failure = %v, want corrupted data", again)
				}
				if cerr := c.Close(); !errors.Is(cerr, diskerr.ErrDataCorrupted) {
					t.Errorf("the Close after the failure = %v, want corrupted data", cerr)
				}
			} else {
				scanErr = snap.ScanReverse(all, func(k, v []byte) error {
					if want[string(k)] != string(v) {
						return fmt.Errorf("the reverse walk gave the wrong value %q of %q", v, k)
					}
					return nil
				})
			}
			if !errors.Is(scanErr, diskerr.ErrDataCorrupted) {
				t.Fatalf("ScanReverse of changed files = %v, want corrupted data", scanErr)
			}
			if n := b.count(); n != 1 {
				t.Fatalf("the owner heard of the break %d times, want once", n)
			}
			first := e.fs.Err()
			if err := snap.Close(); !errors.Is(err, first) {
				t.Fatalf("Close of the snapshot after the break = %v, want the first error", err)
			}
			if err := e.Close(); !errors.Is(err, first) || b.count() != 1 {
				t.Fatalf("Close after the break = %v with %d breaks, want the first error and one break", err, b.count())
			}
		})
	}
}

// TestCursorScanReverseDoesNotLoadSlicesOutsideBounds corrupts a slice outside
// the scanned range and verifies Cursor.ScanReverse reads only the target
// range without opening or loading blocks from slices below r.Lower or above
// r.Upper.
func TestCursorScanReverseDoesNotLoadSlicesOutsideBounds(t *testing.T) {
	setup := func(t *testing.T) (*vfs.Mem, []base.Slice) {
		t.Helper()
		mem := vfs.NewMem()
		e := mustOpen(t, options(mem, testFixed(), nil))
		var ops []memtable.Op
		for i := range 80 {
			ops = append(ops, set(fmt.Sprintf("k%03d", i), fmt.Sprintf("value-%03d-padding", i)))
		}
		mustWrite(t, e, "batch", ops...)
		mustFlush(t, e)
		runs := e.versions.state.Runs(0)
		if len(runs) != 1 || len(runs[0].Slices()) < 3 {
			t.Fatalf("expected 1 run with >= 3 slices, got %d runs", len(runs))
		}
		ss := append([]base.Slice(nil), runs[0].Slices()...)
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		return mem, ss
	}
	for _, corruptBelow := range []bool{true, false} {
		name := "fault adjacent slice above upper"
		if corruptBelow {
			name = "fault adjacent slice below lower"
		}
		t.Run(name, func(t *testing.T) {
			diskCopy, ss := setup(t)
			forbiddenFile, scanRange := ss[1].File, ss[0].Range
			if corruptBelow {
				forbiddenFile, scanRange = ss[len(ss)-2].File, ss[len(ss)-1].Range
			}
			forbiddenPath := path.Join(dir, forbiddenFile.String())
			faultFS := vfs.NewFault(diskCopy, func(class vfs.Class, p string) error {
				if p == forbiddenPath && class == vfs.ClassRead {
					return syscall.EIO
				}
				return nil
			})
			e := mustOpen(t, options(faultFS, testFixed(), nil))
			defer func() {
				if err := e.Close(); err != nil {
					t.Fatal(err)
				}
			}()
			snap := mustView(t, e)
			defer func() {
				if err := snap.Close(); err != nil {
					t.Fatal(err)
				}
			}()
			c, err := snap.Cursor()
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := c.Close(); err != nil {
					t.Fatal(err)
				}
			}()
			count := 0
			if err := c.ScanReverse(scanRange, func(_, _ []byte) error {
				count++
				return nil
			}); err != nil {
				t.Fatalf("Cursor.ScanReverse(%v) touched corrupted slice outside bounds: %v", scanRange, err)
			}
			if count == 0 {
				t.Fatalf("Cursor.ScanReverse(%v) returned 0 keys, want keys from the healthy slice", scanRange)
			}
		})
	}
}
