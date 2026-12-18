package kv_test

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// orderFS is a vfs.FS that writes a line to its log at each rename to the
// name of a manifest: the switch of the durable state of the storage engine.
// A test writes its own lines to the same log, so that the log shows their
// order. It is safe for concurrent use.
type orderFS struct {
	vfstest.HookFS
	mu  sync.Mutex
	log []string
	on  bool
}

func newOrderFS() *orderFS {
	o := &orderFS{}
	o.HookFS = vfstest.HookFS{Base: vfs.NewMem(), OnRename: func(base vfs.FS, oldname, newname string) error {
		err := base.Rename(oldname, newname)
		if err == nil && strings.HasSuffix(newname, ".manifest") {
			o.add("switch")
		}
		return err
	}}
	return o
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

// TestEachFlushCallsBeforeFlushBeforeItsManifest writes until the stage
// flushes full memtables by itself, writes a delete of a range and calls
// Freeze, which the stage flushes with no wait, and then calls Flush and
// Close. Merges do
// not run, so each switch of the manifest is a flush. Each switch has a call
// of BeforeFlush after the switch before it, and a call of AfterFlush after
// it. So the rule "make the data of the other stores durable before each
// flush, and drop it only after" holds with a stage that flushes when a
// Write froze a memtable, and not only for Flush.
func TestEachFlushCallsBeforeFlushBeforeItsManifest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := newOrderFS()
		f := ownerFixed()
		f.MemtableSize = 16 << 10
		f.Level0MergeRuns, f.Level0RunsMax, f.BaseSize = 1<<20, 1<<20, 1<<40
		ex := backgroundtest.New(t, clock.Real{})
		s, err := kv.OpenWith(fsys, "kv", kv.Options{
			Clock: clock.Real{}, Group: keyspace.Group, Executor: ex,
			BeforeFlush: func() error { fsys.add("before"); return nil },
			AfterFlush:  func(uint64) { fsys.add("after") },
		}, &f)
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
			ex.RunUntilQuiet()
		}
		if got := fsys.lines(); len(got) == 0 {
			t.Fatal("the stage made batches durable, and switched no manifest")
		}
		var b kv.Batch
		b.DeleteRange([]byte("key 00000"), []byte("key 00010"))
		b.SetApplied([]byte("delete"))
		write(t, s, &b)
		if err := s.Freeze(); err != nil {
			t.Fatalf("Freeze: %v", err)
		}
		ex.RunUntilQuiet()
		if durable, err := s.DurableApplied(); err != nil || !bytes.Equal(durable, []byte("delete")) {
			t.Fatalf("DurableApplied after the freeze of the delete of a range = %q, %v, want the record of the delete, which the stage flushes at once", durable, err)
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
			switch line {
			case "before":
				if !after {
					t.Fatalf("the call of BeforeFlush at line %d of %v has no call of AfterFlush after the switch before it", n+1, lines)
				}
				before = true
			case "switch":
				if !before {
					t.Fatalf("switch %d of the manifest, at line %d of %v, has no call of BeforeFlush after the switch before it", switches+1, n+1, lines)
				}
				before, after = false, false
				switches++
			case "after":
				if after || before {
					t.Fatalf("the call of AfterFlush at line %d of %v does not follow a switch of the manifest", n+1, lines)
				}
				after = true
			}
		}
		if !after {
			t.Fatalf("the last switch of the manifest has no call of AfterFlush: %v", lines)
		}
		// The memtables that the stage flushed by itself, the delete of a
		// range, Flush, and Close.
		if switches < 4 {
			t.Fatalf("the test switched the manifest %d times, want 4 or more: %v", switches, lines)
		}
	})
}

// TestAFailedBeforeFlushBreaksTheStoreAndSwitchesNoManifest makes
// BeforeFlush fail with a failed write. Flush returns that error, the task of
// the Store calls OnBroken with it, and the next open finds no batch
// durable.
func TestAFailedBeforeFlushBreaksTheStoreAndSwitchesNoManifest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		failed := diskerr.WriteFailed(errors.New("the sync of the other store failed"))
		var broken brokenLog
		ex := backgroundtest.New(t, clock.Real{})
		s, err := kv.Open(fsys, "kv", kv.Options{
			Clock: clock.Real{}, Group: keyspace.Group, Executor: ex,
			OnBroken:    broken.on,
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
		ex.RunUntilQuiet()
		if got := broken.all(); len(got) != 1 || !errors.Is(got[0], failed) {
			t.Fatalf("OnBroken got %v, want the error of BeforeFlush once", got)
		}
		var b kv.Batch
		b.Set([]byte("after"), nil)
		if err := s.Write(&b); !errors.Is(err, failed) {
			t.Fatalf("Write after the break = %v, want the error of BeforeFlush", err)
		}
		if err := s.Close(); !errors.Is(err, failed) {
			t.Fatalf("Close = %v, want the error of BeforeFlush", err)
		}
		again, err := kv.Open(fsys, "kv", kv.Options{Clock: clock.Real{}, Group: keyspace.Group, Executor: ex})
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

// TestFlushReturnsAfterTheCallOfAfterFlush holds the call of AfterFlush of
// the flush that a Flush waits for. Flush does not return while the call
// runs, and returns once it ends. So when Flush returns, the owner removed
// what only the durable state before the flush named.
func TestFlushReturnsAfterTheCallOfAfterFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var holding atomic.Bool
		ex := backgroundtest.New(t, clock.Real{})
		s, err := kv.Open(vfs.NewMem(), "kv", kv.Options{
			Clock: clock.Real{}, Group: keyspace.Group, Executor: ex,
			AfterFlush: func(uint64) {
				if holding.CompareAndSwap(true, false) {
					close(entered)
					<-release
				}
			},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		writeKeys(t, s, 0, 3)
		holding.Store(true)
		flushed := make(chan error, 1)
		go func() { flushed <- s.Flush() }()
		<-entered
		synctest.Wait()
		var early error
		returned := false
		select {
		case early = <-flushed:
			returned = true
		default:
		}
		close(release)
		if !returned {
			early = <-flushed
		}
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		if returned {
			t.Fatalf("Flush returned %v while the call of AfterFlush of its flush ran", early)
		}
		if early != nil {
			t.Fatalf("Flush: %v", early)
		}
	})
}
