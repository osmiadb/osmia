package engine_test

import (
	"bytes"
	"errors"
	"fmt"
	"path"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/engine"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
	"github.com/osmiadb/osmia/internal/storage/kv/kvtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// The model test gives the lists of kvtest to the engine through store, an
// adapter that makes the engine a kv.Store, a kvtest.BatchWriter, a
// kvtest.Stepper, and a kvtest.Advancer. The lists have deletes of ranges,
// and advances of the clock of the engine.

// modelFixed returns the fixed values of the model test of the flushes. The
// memtable is large, so that only the steps of the list and the deletes of
// ranges freeze it, and only the steps flush it: the runner knows each point
// at which batches become durable. A delete of a range freezes its memtable
// at once, so the memtables hold a few batches. The data files and the
// blocks are small, so that a flush writes several data files of several
// blocks, and a read goes through several slices. The caches are small, so
// that they drop blocks and close files. Level 0 takes runs with no merge,
// so that the runs of many flushes stay.
func modelFixed() base.Fixed {
	f := base.LoadFixed(0)
	f.MemtableSize = 1 << 30
	f.DataFileSizeTarget = 256
	f.DataBlockSizeTarget = 64
	f.BlockCacheSize = 4 << 10
	f.OpenFilesMax = 2
	f.Level0RunsMax = 1 << 30
	f.Level0MergeRuns = 1 << 30
	return f
}

// firstByte is the function of the groups of the model test.
func firstByte(key []byte) int { return min(len(key), 1) }

// modelOptions returns the options of a model test of the seed with n
// operations.
func modelOptions(seed uint64, n int) kvtest.Options {
	return kvtest.Options{Seed: seed, Ops: n, Exact: true}
}

// openStore returns the kvtest.Factory of the engine with the fixed values
// f. Each Store that the factory opens reads one TestClock of the factory,
// so the time goes on across the opens of a run. The Store checks the names
// of its directory after each call, also right after the open.
func openStore(f base.Fixed) kvtest.Factory {
	c := engine.NewTestClock()
	tl := engine.LiveTimeline{
		ID:     base.TimelineID{1},
		Now:    func() time.Duration { return max(0, c.Now().Sub(engine.Start)) },
		WakeAt: func(d time.Duration) time.Time { return c.Now().Add(max(0, d)) },
	}
	return func(fsys vfs.FS, dir string, o kv.Options) (kv.Store, error) {
		e, err := engine.Open(engine.Options{
			FS: fsys, Dir: dir, Fixed: f, Group: firstByte, Clock: c, Timeline: tl, OnBroken: o.OnBroken,
			BeforeFlush: o.BeforeFlush, AfterFlush: o.AfterFlush,
		})
		if err != nil {
			return nil, err
		}
		s := &store{e: e, clock: c}
		if err := s.check(nil); err != nil {
			return nil, errors.Join(err, e.Close())
		}
		return s, nil
	}
}

// store is the engine as a kv.Store.
type store struct {
	e     *engine.Engine
	clock *engine.TestClock
	// views are the snapshots that the Views of the Store hold open.
	views []*engine.Snapshot
}

var (
	_ kv.Store           = (*store)(nil)
	_ kvtest.BatchWriter = (*store)(nil)
	_ kvtest.Stepper     = (*store)(nil)
	_ kvtest.Advancer    = (*store)(nil)
)

// Advance moves the clock of the engine forward by d.
func (s *store) Advance(d time.Duration) error {
	s.clock.Advance(d)
	return nil
}

// check returns err, or else the error of the check of the names of the
// directory, or of the check of the memory of the pinned memtables.
func (s *store) check(err error) error {
	if err != nil {
		return err
	}
	if err := engine.CheckFiles(s.e, s.views); err != nil {
		return err
	}
	return engine.CheckPinned(s.e)
}

// bounds returns the range of the bounds of a kv.Reader.Scan.
func bounds(lower, upper []byte) base.Range {
	r := base.Range{Lower: lower, Upper: base.NoUpper()}
	if upper != nil {
		r.Upper = base.UpperAt(upper)
	}
	return r
}

func (s *store) Get(key []byte) ([]byte, bool, error) { return s.e.Get(key) }

func (s *store) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.check(s.e.Scan(bounds(lower, upper), fn))
}

func (s *store) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.check(s.e.ScanReverse(bounds(lower, upper), fn))
}

func (s *store) View() (kv.View, error) {
	snap, err := s.e.View()
	if err != nil {
		return nil, err
	}
	s.views = append(s.views, snap)
	return &view{s: s, snap: snap}, nil
}

// Write refuses a kv.Batch: the runner gives each batch to WriteBatch.
func (s *store) Write(*kv.Batch) error {
	return errors.New("the adapter of the engine takes batches through WriteBatch")
}

func (s *store) WriteBatch(writes []kvtest.Write, applied []byte) error {
	ops := make([]memtable.Op, 0, len(writes))
	for _, w := range writes {
		switch w.Kind {
		case kvtest.Set:
			ops = append(ops, memtable.Set(w.Key, w.Value))
		case kvtest.Delete:
			ops = append(ops, memtable.Delete(w.Key))
		case kvtest.DeleteRange:
			ops = append(ops, memtable.DeleteRange(bounds(w.Key, w.End)))
		default:
			return fmt.Errorf("the write %v has an unknown kind", w)
		}
	}
	return s.check(s.e.Write(ops, applied, nil))
}

func (s *store) Applied() ([]byte, error) { return s.e.Applied() }

func (s *store) Flush() error { return s.check(s.e.Flush()) }

func (s *store) Close() error {
	err := s.e.Close()
	s.views = nil
	return s.check(err)
}

// Step runs the steps of the engine until there is none, or until a step
// made more batches durable, and checks the directory after each. So each
// Step makes durable the batches of one flush at most: a freeze that waited
// runs at the end of the flush before it, and its flush is the next step.
// When there was no step, Step freezes the active memtable, so that the next
// step flushes it: the owner of the model test calls Freeze at the places of
// the list where it finds no step.
func (s *store) Step() error {
	before, err := s.e.DurableApplied()
	if err != nil {
		return err
	}
	for n := 0; ; n++ {
		ran, err := s.e.Step()
		if err := s.check(err); err != nil {
			return err
		}
		if !ran {
			if n == 0 {
				return s.check(s.e.Freeze())
			}
			return nil
		}
		after, err := s.e.DurableApplied()
		if err != nil {
			return err
		}
		if !bytes.Equal(before, after) {
			return nil
		}
	}
}

func (s *store) DurableApplied() ([]byte, error) { return s.e.DurableApplied() }

// view is a snapshot of the engine as a kv.View.
type view struct {
	s    *store
	snap *engine.Snapshot
}

func (v *view) Get(key []byte) ([]byte, bool, error) { return v.snap.Get(key) }

func (v *view) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.snap.Scan(bounds(lower, upper), fn)
}

func (v *view) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.snap.ScanReverse(bounds(lower, upper), fn)
}

func (v *view) Applied() ([]byte, error) { return v.snap.Applied() }

func (v *view) Cursor() (cursor.RangeCursor, error) {
	c, err := v.snap.Cursor()
	if err != nil {
		return nil, err
	}
	return modelCursor{c}, nil
}

// modelCursor is a Cursor of the engine as a cursor.RangeCursor.
type modelCursor struct{ c *engine.Cursor }

func (c modelCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.c.Scan(bounds(lower, upper), fn)
}

func (c modelCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.c.ScanReverse(bounds(lower, upper), fn)
}

func (c modelCursor) Close() error { return c.c.Close() }

func (v *view) Close() error {
	v.s.views = slices.DeleteFunc(v.s.views, func(s *engine.Snapshot) bool { return s == v.snap })
	return v.s.check(v.snap.Close())
}

// modelSeeds are the seeds of the lists of the model test without a stop,
// each of modelOps operations.
var modelSeeds = []uint64{1, 2, 3, 4, 5, 6}

const modelOps = 400

// written is a vfs.FS that counts the data files that the engine renames to
// their names.
type written struct {
	vfstest.HookFS
	mu sync.Mutex
	n  int
}

func newWritten(fsys vfs.FS) *written {
	w := &written{}
	w.HookFS = vfstest.HookFS{Base: fsys, OnRename: func(fsys vfs.FS, oldname, newname string) error {
		if f, ok := base.ParseFileName(path.Base(newname)); ok && f.Kind() == base.DataFile {
			w.mu.Lock()
			w.n++
			w.mu.Unlock()
		}
		return fsys.Rename(oldname, newname)
	}}
	return w
}

// TestTheEngineMatchesTheModel gives lists with steps, deletes of ranges,
// and advances of the clock at random places to the engine and to the model,
// and compares each read of the engine and of its snapshots (SE-2). After
// each call, the directory holds only the manifest, the files that it names,
// and the files of the open snapshots (SE-5).
func TestTheEngineMatchesTheModel(t *testing.T) {
	for _, seed := range modelSeeds {
		fsys := newWritten(vfs.NewMem())
		if err := kvtest.Run(openStore(modelFixed()), fsys, modelOptions(seed, modelOps)); err != nil {
			t.Fatal(err)
		}
		// The check is not vacuous: the flushes wrote data files with a
		// target that makes several files of one flush.
		if fsys.n < 20 {
			t.Fatalf("the run of the seed %d wrote %d data files, want 20 or more", seed, fsys.n)
		}
		t.Logf("the run of the seed %d wrote %d data files", seed, fsys.n)
	}
}
