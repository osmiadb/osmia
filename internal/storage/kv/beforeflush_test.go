package kv_test

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

// orderFS is a vfs.FS that writes a line to its log at each rename to the
// name of a manifest: the switch of the durable state of the storage engine.
// A test writes its own lines to the same log, so that the log shows their
// order. It is safe for concurrent use.
type orderFS struct {
	vfs.FS
	mu  sync.Mutex
	log []string
	on  bool
}

func (o *orderFS) Rename(oldname, newname string) error {
	err := o.FS.Rename(oldname, newname)
	if err == nil && strings.HasSuffix(newname, ".manifest") {
		o.add("switch")
	}
	return err
}

// add writes line to the log, once start was called.
func (o *orderFS) add(line string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.on {
		o.log = append(o.log, line)
	}
}

// start starts the log.
func (o *orderFS) start() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.on = true
}

// lines returns the lines of the log.
func (o *orderFS) lines() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.log...)
}

// TestEachFlushCallsBeforeFlushBeforeItsManifest writes until the owner
// goroutine flushes full memtables by itself, writes a delete of a range,
// which the owner flushes at once, and then calls Flush and Close. Merges do
// not run, so each switch of the manifest is a flush. Each switch has a call
// of BeforeFlush after the switch before it. So the rule "make the data of
// the other stores durable before each flush" holds with an owner goroutine
// that flushes when a Write froze a memtable, and not only for Flush.
func TestEachFlushCallsBeforeFlushBeforeItsManifest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := &orderFS{FS: vfs.NewMem()}
		f := ownerFixed()
		f.MemtableSize = 16 << 10
		f.Level0MergeRuns, f.Level0RunsMax, f.BaseSize = 1<<20, 1<<20, 1<<40
		s, err := kv.OpenWith(fsys, "kv", kv.Options{
			Clock: clock.Real{}, Group: keyspace.Group,
			BeforeFlush: func() error { fsys.add("before"); return nil },
			AfterFlush:  func(rec []byte) error { fsys.add("after " + string(rec)); return nil },
		}, &f, false)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		fsys.start()
		i := 0
		for {
			durable, err := s.DurableApplied()
			if err != nil {
				t.Fatalf("DurableApplied: %v", err)
			}
			if durable != nil {
				break
			}
			writeKeys(t, s, i, 1)
			i++
			synctest.Wait()
		}
		if got := fsys.lines(); len(got) == 0 {
			t.Fatal("the owner goroutine made batches durable, and switched no manifest")
		}
		var b kv.Batch
		b.DeleteRange([]byte("key 00000"), []byte("key 00010"))
		b.SetApplied([]byte("delete"))
		write(t, s, &b)
		synctest.Wait()
		if durable, err := s.DurableApplied(); err != nil || !bytes.Equal(durable, []byte("delete")) {
			t.Fatalf("DurableApplied after the delete of a range = %q, %v, want the record of the delete, which the owner flushes at once", durable, err)
		}
		writeKeys(t, s, i, 1)
		if err := s.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		writeKeys(t, s, i+1, 1)
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		lines := fsys.lines()
		switches := 0
		before, after := false, true
		for n, line := range lines {
			switch {
			case line == "before":
				if !after {
					t.Fatalf("the call of BeforeFlush at line %d of %v has no call of AfterFlush after the switch before it", n+1, lines)
				}
				before = true
			case line == "switch":
				if !before {
					t.Fatalf("switch %d of the manifest, at line %d of %v, has no call of BeforeFlush after the switch before it", switches+1, n+1, lines)
				}
				before, after = false, false
				switches++
			case strings.HasPrefix(line, "after "):
				if after || before {
					t.Fatalf("the call of AfterFlush at line %d of %v does not follow a switch of the manifest", n+1, lines)
				}
				after = true
			}
		}
		if !after {
			t.Fatalf("the last switch of the manifest has no call of AfterFlush: %v", lines)
		}
		if !slices.Contains(lines, "after delete") {
			t.Fatalf("no call of AfterFlush got the applied record of the delete of a range, which a flush made durable: %v", lines)
		}
		// The memtables that the owner flushed by itself, the delete of a
		// range, Flush, and Close.
		if switches < 4 {
			t.Fatalf("the test switched the manifest %d times, want 4 or more: %v", switches, lines)
		}
	})
}

// TestAFailedAfterFlushBreaksTheStoreAfterTheSwitch makes AfterFlush fail
// with a failed write. The Store calls OnBroken with that error, and every
// later call returns it, but the flush that ran before it is durable: Flush
// returns nil, and the next open finds its batches.
func TestAFailedAfterFlushBreaksTheStoreAfterTheSwitch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		failed := diskerr.WriteFailed(errors.New("the removal of a file of the other store failed"))
		broken := make(chan error, 1)
		var got []byte
		s, err := kv.Open(fsys, "kv", kv.Options{
			Clock: clock.Real{}, Group: keyspace.Group,
			OnBroken:   func(err error) { broken <- err },
			AfterFlush: func(rec []byte) error { got = rec; return failed },
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		var b kv.Batch
		b.Set([]byte("key"), []byte("value"))
		b.SetApplied([]byte("record"))
		write(t, s, &b)
		if err := s.Flush(); err != nil {
			t.Fatalf("Flush = %v, want nil: its batches are durable", err)
		}
		if err := <-broken; !errors.Is(err, failed) {
			t.Fatalf("OnBroken got %v, want the error of AfterFlush", err)
		}
		if string(got) != "record" {
			t.Fatalf("AfterFlush got the record %q, want the record of the durable state", got)
		}
		if err := s.Write(&b); !errors.Is(err, failed) {
			t.Fatalf("Write after the break = %v, want the error of AfterFlush", err)
		}
		if err := s.Close(); !errors.Is(err, failed) {
			t.Fatalf("Close = %v, want the error of AfterFlush", err)
		}
		again, err := kv.Open(fsys, "kv", kv.Options{Clock: clock.Real{}, Group: keyspace.Group})
		if err != nil {
			t.Fatalf("Open again: %v", err)
		}
		defer func() {
			if err := again.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
		if rec, err := again.DurableApplied(); err != nil || string(rec) != "record" {
			t.Fatalf("DurableApplied after the open = %q, %v, want the record of the flush", rec, err)
		}
	})
}

// TestAFailedBeforeFlushBreaksTheStoreAndSwitchesNoManifest makes
// BeforeFlush fail with a failed write. Flush returns that error, the Store
// calls OnBroken with it, and the next open finds no batch durable.
func TestAFailedBeforeFlushBreaksTheStoreAndSwitchesNoManifest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		failed := diskerr.WriteFailed(errors.New("the sync of the other store failed"))
		broken := make(chan error, 1)
		s, err := kv.Open(fsys, "kv", kv.Options{
			Clock: clock.Real{}, Group: keyspace.Group,
			OnBroken:    func(err error) { broken <- err },
			BeforeFlush: func() error { return failed },
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		writeKeys(t, s, 0, 3)
		err = s.Flush()
		if !errors.Is(err, failed) || !errors.Is(err, diskerr.ErrWriteFailed) {
			t.Fatalf("Flush = %v, want the error of BeforeFlush", err)
		}
		if got := <-broken; !errors.Is(got, failed) {
			t.Fatalf("OnBroken got %v, want the error of BeforeFlush", got)
		}
		var b kv.Batch
		b.Set([]byte("after"), nil)
		if err := s.Write(&b); !errors.Is(err, failed) {
			t.Fatalf("Write after the break = %v, want the error of BeforeFlush", err)
		}
		if err := s.Close(); !errors.Is(err, failed) {
			t.Fatalf("Close = %v, want the error of BeforeFlush", err)
		}
		again, err := kv.Open(fsys, "kv", kv.Options{Clock: clock.Real{}, Group: keyspace.Group})
		if err != nil {
			t.Fatalf("Open again: %v", err)
		}
		defer func() {
			if err := again.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
		if rec, err := again.DurableApplied(); err != nil || rec != nil {
			t.Fatalf("DurableApplied after the open = %q, %v, want no record", rec, err)
		}
		if got := scan(t, again, nil, nil); len(got) != 0 {
			t.Fatalf("the store holds %s after the open, want nothing", fmt.Sprint(got))
		}
	})
}
