package datafile

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// opFS is a vfs.FS on vfs.Mem that records the writes and the syncs of
// files, and fails the operation named in fail after skip such operations.
type opFS struct {
	vfstest.HookFS
	ops  []string
	size []int // the size of each write, and -1 for each other operation
	fail string
	skip int
}

func newOpFS() *opFS {
	f := &opFS{}
	f.HookFS = vfstest.HookFS{
		Base: vfs.NewMem(),
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			if err := f.op("create", -1); err != nil {
				return nil, err
			}
			return f.file(base.Create(name))
		},
		OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
			return f.file(base.Open(name))
		},
	}
	return f
}

// errDisk is the error of a failed operation.
var errDisk = syscall.EIO

func (f *opFS) op(name string, size int) error {
	if f.fail == name {
		if f.skip == 0 {
			return errDisk
		}
		f.skip--
	}
	f.ops = append(f.ops, name)
	f.size = append(f.size, size)
	return nil
}

// file returns file, whose writes, syncs, closes, and reads are operations
// of f, or err when it is not nil.
func (f *opFS) file(file vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	return &vfstest.HookFile{
		Base: file,
		OnWrite: func(base vfs.File, p []byte) (int, error) {
			if err := f.op("write", len(p)); err != nil {
				return 0, err
			}
			return base.Write(p)
		},
		OnSync: func(base vfs.File) error {
			if err := f.op("sync", -1); err != nil {
				return err
			}
			return base.Sync()
		},
		OnClose: func(base vfs.File) error {
			if err := f.op("close", -1); err != nil {
				return err
			}
			return base.Close()
		},
		OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
			if err := f.op("read", len(p)); err != nil {
				return 0, err
			}
			return base.ReadAt(p, off)
		},
	}, nil
}

// writeOn writes items with opts on fsys, and returns the error of the first
// call that failed.
func writeOn(fsys vfs.FS, items []base.Item, opts Options) (Result, *disk.FS, error) {
	d := disk.New(fsys, nil)
	w, err := Create(d, tmpPath, opts)
	if err != nil {
		return Result{}, d, err
	}
	for _, it := range items {
		if err := w.Add(it); err != nil {
			return Result{}, d, errors.Join(err, w.Abort())
		}
	}
	res, err := w.Finish()
	return res, d, err
}

func TestTheWriterSyncsAtEachIntervalAndAtTheEnd(t *testing.T) {
	items := randomItems(rand.New(rand.NewPCG(6, 6)), 200)
	opts := testOptions()
	fsys := newOpFS()
	res, _, err := writeOn(fsys, items, opts)
	if err != nil {
		t.Fatal(err)
	}
	var unsynced, written, syncs int64
	for i, op := range fsys.ops {
		switch op {
		case "write":
			if unsynced >= opts.Fixed.SyncInterval {
				t.Fatalf("the operation %d writes with %d bytes not synced, at the interval of %d or more", i, unsynced, opts.Fixed.SyncInterval)
			}
			unsynced += int64(fsys.size[i])
			written += int64(fsys.size[i])
		case "sync":
			unsynced = 0
			syncs++
		}
	}
	if last := fsys.ops[len(fsys.ops)-2:]; last[0] != "sync" || last[1] != "close" {
		t.Fatalf("the last operations are %q, want a sync and a close", last)
	}
	if written != res.Size || syncs < 2 {
		t.Fatalf("the writer wrote %d bytes with %d syncs, want the %d bytes of the file, and a sync before the end", written, syncs, res.Size)
	}
}

func TestEachFailureOfTheDiskFailsTheWriterWithItsMark(t *testing.T) {
	items := randomItems(rand.New(rand.NewPCG(6, 6)), 100)
	for _, c := range []struct {
		op   string
		skip int
	}{
		{"create", 0},
		{"write", 0},
		{"write", 5},
		{"sync", 0},
		{"sync", 2},
		{"close", 0},
	} {
		t.Run(c.op, func(t *testing.T) {
			fsys := newOpFS()
			fsys.fail, fsys.skip = c.op, c.skip
			_, d, err := writeOn(fsys, items, testOptions())
			if !errors.Is(err, diskerr.ErrWriteFailed) || !errors.Is(err, errDisk) || d.Err() == nil {
				t.Fatalf("the write with a failed %s = %v, and the disk.FS has %v, want a failed write for both", c.op, err, d.Err())
			}
		})
	}
}

func TestTheWriterRefusesAWrongUse(t *testing.T) {
	a := base.Item{Key: []byte("a"), Kind: base.KindValue}
	b := base.Item{Key: []byte("b"), Kind: base.KindValue}
	for _, c := range []struct {
		name  string
		items []base.Item
		opts  func(*Options)
	}{
		{"another format version", []base.Item{a}, func(o *Options) { o.Version = 2 }},
		{"no group function", []base.Item{a}, func(o *Options) { o.Group = nil }},
		{"no item", nil, func(*Options) {}},
		{"an item before the one before it", []base.Item{b, a}, func(*Options) {}},
		{"the same key twice", []base.Item{a, a}, func(*Options) {}},
		{"a group longer than the key", []base.Item{a}, func(o *Options) { o.Group = func([]byte) int { return 2 } }},
		{"a negative group", []base.Item{a}, func(o *Options) { o.Group = func([]byte) int { return -1 } }},
		{"an item of no kind", []base.Item{{Key: []byte("a")}}, func(*Options) {}},
	} {
		t.Run(c.name, func(t *testing.T) {
			opts := testOptions()
			c.opts(&opts)
			fsys := newOpFS()
			_, d, err := writeOn(fsys, c.items, opts)
			if err == nil || errors.Is(err, diskerr.ErrWriteFailed) || d.Err() != nil {
				t.Fatalf("the write = %v, and the disk.FS has %v, want an error of the caller and a disk.FS that is not broken", err, d.Err())
			}
			if n := len(fsys.ops); n > 0 && fsys.ops[n-1] != "close" {
				t.Fatalf("the operations are %q, want the file closed", fsys.ops)
			}
		})
	}
}

func TestAWriterFailsEachCallAfterAFailureOrAfterFinish(t *testing.T) {
	d := disk.New(vfs.NewMem(), nil)
	w, err := Create(d, tmpPath, testOptions())
	if err != nil {
		t.Fatal(err)
	}
	b := base.Item{Key: []byte("b"), Kind: base.KindValue}
	if err := w.Add(b); err != nil {
		t.Fatal(err)
	}
	first := w.Add(b)
	if first == nil {
		t.Fatal("Add of the same key twice succeeded")
	}
	if err := w.Add(base.Item{Key: []byte("c"), Kind: base.KindValue}); !errors.Is(err, first) {
		t.Fatalf("Add after a failure = %v, want the first error %v", err, first)
	}
	if _, err := w.Finish(); !errors.Is(err, first) {
		t.Fatalf("Finish after a failure = %v, want the first error %v", err, first)
	}

	w, err = Create(d, "other.tmp", testOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Add(b); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	if err := w.Add(base.Item{Key: []byte("c"), Kind: base.KindValue}); !errors.Is(err, errFinished) {
		t.Fatalf("Add after Finish = %v, want %v", err, errFinished)
	}
	if _, err := w.Finish(); !errors.Is(err, errFinished) {
		t.Fatalf("Finish after Finish = %v, want %v", err, errFinished)
	}
	if err := w.Abort(); err != nil {
		t.Fatalf("Abort after Finish = %v, want nil", err)
	}
}

func TestAbortClosesTheFile(t *testing.T) {
	fsys := newOpFS()
	d := disk.New(fsys, nil)
	w, err := Create(d, tmpPath, testOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Add(base.Item{Key: []byte("a"), Kind: base.KindValue}); err != nil {
		t.Fatal(err)
	}
	if err := w.Abort(); err != nil {
		t.Fatal(err)
	}
	if err := w.Abort(); err != nil {
		t.Fatalf("a second Abort = %v, want nil", err)
	}
	if _, err := w.Finish(); !errors.Is(err, errFinished) {
		t.Fatalf("Finish after Abort = %v, want %v", err, errFinished)
	}
	if got := fsys.ops; len(got) != 2 || got[1] != "close" {
		t.Fatalf("the operations are %q, want a create and a close", got)
	}
}

func TestTheSizeOfAWriterCountsTheBlockThatItFills(t *testing.T) {
	d := disk.New(vfs.NewMem(), nil)
	w, err := Create(d, tmpPath, testOptions())
	if err != nil {
		t.Fatal(err)
	}
	if w.Size() != 0 {
		t.Fatalf("the size of a new writer is %d, want 0", w.Size())
	}
	if err := w.Add(base.Item{Key: []byte("a"), Kind: base.KindValue, Value: make([]byte, 50)}); err != nil {
		t.Fatal(err)
	}
	if w.Size() < 51 {
		t.Fatalf("the size after an item of 51 bytes is %d", w.Size())
	}
	res, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if w.Size() != res.Size {
		t.Fatalf("the size after Finish is %d, want the size of the file %d", w.Size(), res.Size)
	}
}

// count returns the number of the operations named op that fsys recorded.
func (f *opFS) count(op string) int {
	n := 0
	for _, o := range f.ops {
		if o == op {
			n++
		}
	}
	return n
}

// TestAFailureOfEachWriteAndEachSyncFailsTheWriter fails each write and each
// sync of a file in turn, so that a failure reaches each step of Add and of
// Finish.
func TestAFailureOfEachWriteAndEachSyncFailsTheWriter(t *testing.T) {
	items := randomItems(rand.New(rand.NewPCG(6, 6)), 100)
	all := newOpFS()
	if _, _, err := writeOn(all, items, testOptions()); err != nil {
		t.Fatal(err)
	}
	for _, op := range []string{"write", "sync"} {
		for skip := range all.count(op) {
			fsys := newOpFS()
			fsys.fail, fsys.skip = op, skip
			_, d, err := writeOn(fsys, items, testOptions())
			if !errors.Is(err, diskerr.ErrWriteFailed) || !errors.Is(err, errDisk) || d.Err() == nil {
				t.Fatalf("the write with the %s %d failed = %v, and the disk.FS has %v, want a failed write for both", op, skip, err, d.Err())
			}
			if fsys.ops[len(fsys.ops)-1] != "close" {
				t.Fatalf("the write with the %s %d failed did not close the file: %q", op, skip, fsys.ops)
			}
		}
	}
}

func TestAWrongUseAndAFailedCloseReportBothFailures(t *testing.T) {
	fsys := newOpFS()
	fsys.fail = "close"
	_, d, err := writeOn(fsys, nil, testOptions())
	if !errors.Is(err, diskerr.ErrWriteFailed) || !strings.Contains(err.Error(), "must have an item") || d.Err() == nil {
		t.Fatalf("Finish of no item with a failed close = %v, want both failures", err)
	}
}

func TestNewWriterWritesTheBytesOfCreate(t *testing.T) {
	items := randomItems(rand.New(rand.NewPCG(3, 3)), 50)
	want := write(t, items, testOptions())
	mem := vfs.NewMem()
	d := disk.New(mem, nil)
	f, err := d.Create(tmpPath)
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewWriter(f, testOptions())
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range items {
		if err := w.Add(it); err != nil {
			t.Fatal(err)
		}
	}
	res, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	got, err := vfs.ReadFile(mem, tmpPath)
	if err != nil {
		t.Fatal(err)
	}
	if res.Name != want.res.Name || !bytes.Equal(got, want.bytes) {
		t.Fatalf("NewWriter wrote the file %s of %d bytes, want the file %s of %d bytes that Create writes", res.Name, len(got), want.res.Name, len(want.bytes))
	}
}

func TestNewWriterClosesTheFileOnWrongOptions(t *testing.T) {
	fsys := newOpFS()
	d := disk.New(fsys, nil)
	f, err := d.Create(tmpPath)
	if err != nil {
		t.Fatal(err)
	}
	opts := testOptions()
	opts.Version = 2
	if _, err := NewWriter(f, opts); err == nil || d.Err() != nil {
		t.Fatalf("NewWriter with the format version 2 = %v, and the disk.FS has %v, want an error and a disk.FS that is not broken", err, d.Err())
	}
	if got := fsys.ops; len(got) != 2 || got[1] != "close" {
		t.Fatalf("the operations are %q, want a create and a close", got)
	}
}

// TestTheIndexOfLongKeysThatDifferEarlyIsSmall writes items whose keys have
// the most bytes of a key, 4 KiB, and differ in their first bytes, with the
// data blocks of the fixed values. Each data block holds one item. The
// separators are short, so the index adds a small part of the bytes of the
// keys, and the file holds about the bytes of its items. With the largest
// key of each block as its separator, each level of the index would have
// about the bytes of the level below, and the file would have about three
// times the bytes of its items.
func TestTheIndexOfLongKeysThatDifferEarlyIsSmall(t *testing.T) {
	const keys, keySize = 2000, 4 << 10
	opts := testOptions()
	opts.Fixed = base.LoadFixed(0)
	var items []base.Item
	itemBytes := 0
	for i := range keys {
		key := append(fmt.Appendf(nil, "%07d", i), bytes.Repeat([]byte{'y'}, keySize-7)...)
		items = append(items, base.Item{Key: key, Kind: base.KindValue, Value: []byte{}})
		itemBytes += len(key)
	}
	w := write(t, items, opts)
	if limit := itemBytes + itemBytes/20 + int(FileOverhead(opts.Fixed)); len(w.bytes) > limit {
		t.Fatalf("a data file of %d keys of %d bytes has %d bytes, want at most %d: the bytes of the keys and 5%% more, and the fixed amount of a file", keys, keySize, len(w.bytes), limit)
	}
}

func TestWriterLifecycleStateIsSeparateFromErr(t *testing.T) {
	item := base.Item{Key: []byte("a"), Kind: base.KindValue, Value: []byte("1")}

	d := disk.New(vfs.NewMem(), nil)
	finished, err := Create(d, "finished.tmp", testOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := finished.Add(item); err != nil {
		t.Fatal(err)
	}
	if _, err := finished.Finish(); err != nil {
		t.Fatal(err)
	}
	if finished.state != writerFinished || finished.err != nil {
		t.Fatalf("after clean Finish: state=%d err=%v, want writerFinished and nil", finished.state, finished.err)
	}
	if err := finished.Add(base.Item{Key: []byte("b"), Kind: base.KindValue}); !errors.Is(err, errFinished) || finished.err != nil {
		t.Fatalf("Add after Finish: err=%v w.err=%v, want errFinished and nil", err, finished.err)
	}
	if _, err := finished.Finish(); !errors.Is(err, errFinished) || finished.err != nil {
		t.Fatalf("second Finish: err=%v w.err=%v, want errFinished and nil", err, finished.err)
	}
	if err := finished.Abort(); err != nil || finished.state != writerFinished || finished.err != nil {
		t.Fatalf("Abort after Finish: err=%v state=%d w.err=%v, want nil, writerFinished, nil", err, finished.state, finished.err)
	}

	aborted, err := Create(d, "aborted.tmp", testOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := aborted.Abort(); err != nil {
		t.Fatal(err)
	}
	if aborted.state != writerAborted || aborted.err != nil {
		t.Fatalf("after clean Abort: state=%d err=%v, want writerAborted and nil", aborted.state, aborted.err)
	}
	if err := aborted.Add(item); !errors.Is(err, errFinished) || aborted.err != nil {
		t.Fatalf("Add after Abort: err=%v w.err=%v, want errFinished and nil", err, aborted.err)
	}
	if _, err := aborted.Finish(); !errors.Is(err, errFinished) || aborted.err != nil {
		t.Fatalf("Finish after Abort: err=%v w.err=%v, want errFinished and nil", err, aborted.err)
	}

	failed, err := Create(d, "failed.tmp", testOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := failed.Add(item); err != nil {
		t.Fatal(err)
	}
	first := failed.Add(item)
	if first == nil {
		t.Fatal("duplicate Add succeeded")
	}
	if failed.state != writerOpen || !errors.Is(failed.err, first) {
		t.Fatalf("after Add failure: state=%d err=%v, want writerOpen and %v", failed.state, failed.err, first)
	}
	if err := failed.Abort(); err != nil {
		t.Fatalf("Abort after Add failure = %v, want nil", err)
	}
	if failed.state != writerAborted || !errors.Is(failed.err, first) || errors.Is(failed.err, errFinished) {
		t.Fatalf("after Abort on failed writer: state=%d err=%v, want writerAborted and %v", failed.state, failed.err, first)
	}
	if _, err := failed.Finish(); !errors.Is(err, first) || errors.Is(err, errFinished) {
		t.Fatalf("Finish after Abort on failed writer = %v, want %v", err, first)
	}

	fsys := newOpFS()
	fsys.fail = "close"
	closeFail, err := Create(disk.New(fsys, nil), "closefail.tmp", testOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := closeFail.Add(item); err != nil {
		t.Fatal(err)
	}
	if _, err := closeFail.Finish(); !errors.Is(err, diskerr.ErrWriteFailed) || !errors.Is(err, errDisk) {
		t.Fatalf("Finish with failed close = %v, want write failed with %v", err, errDisk)
	}
	if closeFail.state != writerFinished || !errors.Is(closeFail.err, errDisk) {
		t.Fatalf("after Finish close failure: state=%d err=%v, want writerFinished and %v", closeFail.state, closeFail.err, errDisk)
	}
	if _, err := closeFail.Finish(); !errors.Is(err, errDisk) || errors.Is(err, errFinished) {
		t.Fatalf("second Finish after close failure = %v, want %v", err, errDisk)
	}
	if err := closeFail.Abort(); err != nil {
		t.Fatalf("Abort after Finish close failure = %v, want nil", err)
	}
}
