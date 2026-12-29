package engine

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

// mergeFixed returns the fixed values of the tests of the merges: the fixed
// values of the tests, with merges of level 0, a base size of 1 KiB, a
// multiplier of 10, and a limit of the overlap of 4 KiB.
func mergeFixed() base.Fixed {
	f := testFixed()
	f.Level0RunsMax = 4
	f.Level0MergeRuns = 2
	f.BaseSize = 1 << 10
	f.LevelMultiplier = 10
	f.OverlapMax = 4 << 10
	return f
}

// val and mark are the items of the hand-made data files.
func val(k, v string) base.Item {
	return base.Item{Key: []byte(k), Kind: base.KindValue, Value: []byte(v)}
}
func mark(k string) base.Item { return base.Item{Key: []byte(k), Kind: base.KindDelete} }

// fileSpec is a hand-made data file: its items, and the ranges of its
// slices, or none for one slice of the range of its keys. A file with
// ranges has the time of a range deletion.
type fileSpec struct {
	items  []base.Item
	ranges []base.Range
}

// file returns the spec of a data file of the items.
func file(items ...base.Item) fileSpec { return fileSpec{items: items} }

// keyRange returns the range from lower up to upper.
func keyRange(lower, upper string) base.Range {
	return base.Range{Lower: []byte(lower), Upper: base.UpperAt([]byte(upper))}
}

// levelSpecs are the data files of a hand-made state: for level 0, its runs
// from the oldest, each a list of data files; for the levels 1 to 6, one run
// or none.
type levelSpecs [manifest.NumLevels][][]fileSpec

// names are the names of the data files of a hand-made state, in the shape
// of its levelSpecs.
type names [manifest.NumLevels][][]base.FileName

// layout writes the data files of specs, and switches the engine to a state
// that holds them, with the merge positions at the start of the levels. It
// keeps the rest of the state.
func layout(t testing.TB, e *Engine, specs levelSpecs) names {
	t.Helper()
	gen := e.versions.current().Generation() + 1
	var out names
	var news []manifest.NewFile
	var runs [manifest.NumLevels][]*manifest.Run
	number := uint32(0)
	for level, rs := range specs {
		out[level] = make([][]base.FileName, len(rs))
		for i, files := range rs {
			var ss []base.Slice
			var facts []manifest.DataFile
			for _, spec := range files {
				f, nf := writeTestFile(t, e, spec.items, gen, number, level == manifest.NumLevels-1)
				number++
				news = append(news, nf)
				out[level][i] = append(out[level][i], f.Name)
				ranges := spec.ranges
				if len(ranges) == 0 {
					ranges = []base.Range{base.RangeOf(spec.items[0].Key, spec.items[len(spec.items)-1].Key)}
				} else {
					f.RangeDeleted = time.Unix(1_000_000, 0)
				}
				if !isInspect(e.timeline) {
					f.Verified = opt.Some(e.versions.current().NewestTime())
				}
				for _, r := range ranges {
					ss = append(ss, base.Slice{File: f.Name, Range: r})
				}
				facts = append(facts, f)
			}
			slices.SortFunc(ss, func(a, b base.Slice) int { return bytes.Compare(a.Range.Lower, b.Range.Lower) })
			r, err := manifest.NewRun(ss, facts)
			if err != nil {
				t.Fatal(err)
			}
			runs[level] = append(runs[level], r)
		}
	}
	testStep(t, e, news, func(b *manifest.Builder, _ *manifest.State) {
		for level := range manifest.NumLevels {
			b.SetRuns(level, runs[level])
			b.SetMergePosition(level, manifest.Position{})
		}
	})
	return out
}

// writeTestFile writes the items into a new data file of the generation gen
// with the number, under a temporary name, and returns its facts and the new
// file of the switch.
func writeTestFile(t testing.TB, e *Engine, items []base.Item, gen uint64, number uint32, noFilter bool) (manifest.DataFile, manifest.NewFile) {
	t.Helper()
	file, err := e.dir.CreateTemp()
	if err != nil {
		t.Fatal(err)
	}
	w, err := datafile.NewWriter(file, datafile.Options{Version: datafile.FormatVersion1, Fixed: e.fixed, Group: e.group, NoFilter: noFilter, Generation: gen, Number: number})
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
	f := manifest.DataFile{Name: res.Name, Size: uint64(res.Size), TailChecksum: res.TailChecksum, Items: res.Properties.Items, DeleteMarks: res.Properties.Deletes, ValueRefs: res.Properties.ValueRefs, RawBytes: res.Properties.RawBytes, KeyRanges: kr.finish()}
	return f, manifest.NewFile{Temp: file.Name(), Name: res.Name}
}

// setPosition sets the merge position of the level to key.
func setPosition(t testing.TB, e *Engine, level int, key string) {
	t.Helper()
	testStep(t, e, nil, func(b *manifest.Builder, _ *manifest.State) {
		b.SetMergePosition(level, manifest.PositionAt([]byte(key)))
	})
}

// runStep runs the step st on the current state, as Step does after it
// chose st, and returns its error.
func runStep(e *Engine, st step) error {
	e.steps.lock()
	defer e.steps.unlock()
	cur := e.versions.current()
	if _, err := e.merge(cur, st); err != nil {
		return err
	}
	return e.checkRuns(true)
}

// pushDown returns the step of a push-down from the level.
func pushDown(level int) step { return step{kind: StepPushDown, row: RowPushDown, level: level} }

// mergeLevel0 is the step of the merge of level 0.
var mergeLevel0 = step{kind: StepMergeLevel0, row: RowMergeLevel0}

// current returns the current state of the engine.
func (e *Engine) current() *manifest.State { return e.versions.current() }

// runNames returns the names of the data files of the run of the level, in
// the order of their slices, with a name once.
func runNames(s *manifest.State, level int) []base.FileName {
	var out []base.FileName
	for _, r := range s.Runs(level) {
		for _, sl := range r.Slices() {
			if !slices.Contains(out, sl.File) {
				out = append(out, sl.File)
			}
		}
	}
	return out
}

// rangesOf returns the ranges of the slices of the run of the level, as
// text.
func rangesOf(s *manifest.State, level int) []string {
	var out []string
	for _, r := range s.Runs(level) {
		for _, sl := range r.Slices() {
			upper, _ := sl.Range.Upper.Key()
			out = append(out, fmt.Sprintf("[%q, %q)", sl.Range.Lower, upper))
		}
	}
	return out
}

// itemsOfLevel returns the items of the data files of the level, in the
// order of their keys, as text: "k=v" for a value and "k-" for a delete
// mark.
func itemsOfLevel(t testing.TB, e *Engine, level int) []string {
	t.Helper()
	var out []string
	for _, name := range runNames(e.current(), level) {
		for _, it := range items(t, e, name) {
			if it.Kind == base.KindDelete {
				out = append(out, string(it.Key)+"-")
				continue
			}
			out = append(out, string(it.Key)+"="+string(it.Value))
		}
	}
	return out
}
