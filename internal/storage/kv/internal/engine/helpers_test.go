package engine

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// dir is the directory of the engine in the tests.
const dir = "kv"

// testFixed returns the fixed values of the tests: small data files, blocks,
// and caches, a memtable that a test fills only when it means to, and a
// level 0 that takes runs with no merge, so that only the tests of the
// merges merge.
func testFixed() base.Fixed {
	f := base.LoadFixed(0)
	f.MemtableSize = 1 << 30
	f.DataFileSizeTarget = 512
	f.DataBlockSizeTarget = 96
	f.BlockCacheSize = 4 << 10
	f.OpenFilesMax = 2
	f.Level0RunsMax = noMerge
	f.Level0MergeRuns = noMerge
	return f
}

// noMerge is a number of runs of level 0 that no test reaches.
const noMerge = 1 << 30

func firstByte(key []byte) int { return min(len(key), 1) }

// breaks counts the calls of OnBroken.
type breaks struct {
	mu    sync.Mutex
	n     int
	first error
	// at, when it is not nil, is called at each call of OnBroken.
	at func()
}

func (b *breaks) on(err error) {
	b.mu.Lock()
	b.n++
	if b.first == nil {
		b.first = err
	}
	at := b.at
	b.mu.Unlock()
	if at != nil {
		at()
	}
}

func (b *breaks) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.n
}

// testTimeline returns a LiveTimeline bound to clk starting at Start.
func testTimeline(clk interface{ WallNow() clock.Wall }) LiveTimeline {
	return LiveTimeline{
		ID:  base.TimelineID{1},
		Now: func() time.Duration { return max(0, clk.WallNow().Time().Sub(Start)) },
	}
}

// options returns the options of an engine of the tests on fsys, with a new
// TestClock and a LiveTimeline anchored at Start.
func options(fsys vfs.FS, f base.Fixed, b *breaks) Options {
	clk := NewTestClock()
	o := Options{FS: fsys, Dir: dir, Fixed: f, Group: firstByte, Clock: clk, Timeline: testTimeline(clk)}
	if b != nil {
		o.OnBroken = b.on
	}
	return o
}

// mustOpen opens an engine on fsys, and closes it at the end of the test
// unless the test closed it.
func mustOpen(t testing.TB, o Options) *Engine {
	t.Helper()
	e, err := Open(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil && !errors.Is(err, ErrClosed) && e.fs.Err() == nil {
			t.Errorf("Close: %v", err)
		}
	})
	return e
}

// set and del are the operations of the tests.
func set(k, v string) memtable.Op { return memtable.Set([]byte(k), []byte(v)) }
func del(k string) memtable.Op    { return memtable.Delete([]byte(k)) }

// mustView makes a snapshot, and closes it at the end of the test.
func mustView(t testing.TB, e *Engine) *Snapshot {
	t.Helper()
	s, err := e.View()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil && !errors.Is(err, ErrClosed) {
			t.Errorf("the Close of a snapshot: %v", err)
		}
	})
	return s
}

// mustWrite writes a batch with the applied record rec, or with none when rec
// is "".
func mustWrite(t testing.TB, e *Engine, rec string, ops ...memtable.Op) {
	t.Helper()
	var applied []byte
	if rec != "" {
		applied = []byte(rec)
	}
	if err := e.Write(ops, applied, nil); err != nil {
		t.Fatal(err)
	}
}

// mustFlush freezes the active memtable, and runs the steps until there is
// none.
func mustFlush(t testing.TB, e *Engine) {
	t.Helper()
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	mustSteps(t, e)
}

// mustSteps runs the steps until there is none, and returns their number.
func mustSteps(t testing.TB, e *Engine) int {
	t.Helper()
	n := 0
	for {
		ran, err := e.Step()
		if err != nil {
			t.Fatal(err)
		}
		if !ran {
			return n
		}
		n++
	}
}

// reader reads keys, as the engine and a snapshot do.
type reader interface {
	Get(key []byte) ([]byte, bool, error)
	Scan(r base.Range, fn func(key, value []byte) error) error
}

// all is the range of every key.
var all = base.Range{Upper: base.NoUpper()}

// contents returns the keys of r and their values, by a walk. It checks that
// a get of each key gives the value of the walk.
func contents(r reader) (map[string]string, error) {
	got := map[string]string{}
	var keys []string
	if err := r.Scan(all, func(k, v []byte) error {
		got[string(k)] = string(v)
		keys = append(keys, string(k))
		return nil
	}); err != nil {
		return nil, err
	}
	if !slices.IsSorted(keys) {
		return nil, fmt.Errorf("the walk gave the keys %q, which are not in order", keys)
	}
	for _, k := range keys {
		v := got[k]
		value, found, err := r.Get([]byte(k))
		if err != nil {
			return nil, err
		}
		if !found || string(value) != v {
			return nil, fmt.Errorf("a get of %q gave %q, %t, and the walk gave %q", k, value, found, v)
		}
	}
	return got, nil
}

// checkContents returns an error unless r holds exactly want, and a get of
// each key of absent finds no value.
func checkContents(r reader, want map[string]string, absent ...string) error {
	got, err := contents(r)
	if err != nil {
		return err
	}
	if !maps.Equal(got, want) {
		return fmt.Errorf("the reader holds %v, want %v", got, want)
	}
	for _, k := range absent {
		if v, found, err := r.Get([]byte(k)); err != nil || found {
			return fmt.Errorf("a get of %q gave %q, %t, want no value: %w", k, v, found, err)
		}
	}
	return nil
}

// mustContain fails the test unless r holds exactly want.
func mustContain(t testing.TB, r reader, want map[string]string, absent ...string) {
	t.Helper()
	if err := checkContents(r, want, absent...); err != nil {
		t.Fatal(err)
	}
}

// testStep switches the engine to the state that change makes of the
// current state, as a step does. A test uses it to make a state that the
// flush does not make: a run that it wrote itself, or a level 0 that lost
// its runs.
func testStep(t testing.TB, e *Engine, files []manifest.NewFile, change func(b *manifest.Builder, cur *manifest.State)) {
	t.Helper()
	e.steps.lock()
	defer e.steps.unlock()
	cur := e.versions.current()
	b := cur.Edit()
	if live, ok := e.timeline.(LiveTimeline); ok {
		b.SetTimelineID(live.ID)
		b.SetNewestTime(cur.NewestTime())
	}
	change(b, cur)
	next, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	sum := summarizeState(next, &e.fixed)
	if err := e.dir.Switch(next, files, func() {
		e.versions.swapState(next, sum, stepWrite{})
	}); err != nil {
		t.Fatal(err)
	}
}

// addRun writes items into one data file, and adds it as the newest run of
// level 0.
func addRun(t testing.TB, e *Engine, items []base.Item) base.FileName {
	t.Helper()
	gen := e.versions.current().Generation() + 1
	file, err := e.dir.CreateTemp()
	if err != nil {
		t.Fatal(err)
	}
	w, err := datafile.NewWriter(file, datafile.Options{Version: datafile.FormatVersion1, Fixed: e.fixed, Group: e.group, Generation: gen})
	if err != nil {
		t.Fatal(err)
	}
	var kr keyRangeTracker
	for _, it := range items {
		if err := w.Add(it); err != nil {
			t.Fatal(err)
		}
		g, err := groupOf(e.group, it.Key)
		if err != nil {
			t.Fatal(err)
		}
		kr.add(it.Key[:g], it.Key)
	}
	res, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	df := manifest.DataFile{Name: res.Name, Size: uint64(res.Size), TailChecksum: res.TailChecksum, Items: res.Properties.Items, DeleteMarks: res.Properties.Deletes, ValueRefs: res.Properties.ValueRefs, RawBytes: res.Properties.RawBytes, KeyRanges: kr.finish()}
	if !isInspect(e.timeline) {
		df.Verified = opt.Some(e.versions.current().NewestTime())
	}
	run, err := manifest.NewRun(
		[]base.Slice{{File: res.Name, Range: base.RangeOf(res.Properties.Smallest, res.Properties.Largest)}},
		[]manifest.DataFile{df},
	)
	if err != nil {
		t.Fatal(err)
	}
	testStep(t, e, []manifest.NewFile{{Temp: file.Name(), Name: res.Name}}, func(b *manifest.Builder, cur *manifest.State) {
		b.SetRuns(0, append(slices.Clip(cur.Runs(0)), run))
	})
	return res.Name
}

// dropRuns takes every run of level 0 out of the state.
func dropRuns(t testing.TB, e *Engine) {
	t.Helper()
	testStep(t, e, nil, func(b *manifest.Builder, _ *manifest.State) { b.SetRuns(0, nil) })
}

// dataFiles returns the names of the data files in the directory of fsys.
func dataFiles(t testing.TB, fsys vfs.FS) []string {
	t.Helper()
	names, err := fsys.List(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, n := range names {
		if f, ok := base.ParseFileName(n); ok && f.Kind() == base.DataFile {
			out = append(out, n)
		}
	}
	return out
}

// items returns the items of the data file of the name, in order.
func items(t testing.TB, e *Engine, name base.FileName) []base.Item {
	t.Helper()
	f, ok := e.versions.current().DataFile(name)
	if !ok {
		t.Fatalf("the state has no data file %s", name)
	}
	r, err := e.tables.reader(f)
	if err != nil {
		t.Fatal(err)
	}
	it := r.Iter(all)
	var out []base.Item
	for ok := it.First(); ok; ok = it.Next() {
		item := it.Item()
		out = append(out, base.Item{Key: bytes.Clone(item.Key), Kind: item.Kind, Value: bytes.Clone(item.Value)})
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	return out
}

// nextStep returns the next step for the state s, when a frozen memtable
// waits for its flush or not, at the time now of the engine. When inspect is
// true, no rewrite or dense row matches.
func nextStep(s *manifest.State, frozen bool, now time.Time, inspect bool, f *base.Fixed) step {
	return nextStepWith(s, frozen, now, inspect, f, denseCandidatesOf(s, f), true)
}

// clockOf returns the TestClock of the engine.
func clockOf(e *Engine) *TestClock { return e.clock.(*TestClock) }
