package engine

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

// noTime is the time of the engine in the tests of states with no time of a
// range deletion: no rewrite is due at it.
var noTime time.Time

// nextFixed are the fixed values of the tests of the order of the steps: a
// base size of 100 bytes and a multiplier of 10, so that the targets are
// easy to read.
func nextFixed() base.Fixed {
	f := base.LoadFixed(0)
	f.BaseSize = 100
	f.LevelMultiplier = 10
	f.Level0RunsMax = 4
	f.Level0MergeRuns = 2
	return f
}

// shape is a hand-made state: the number of the runs of level 0, and the
// size of each level from 1 to 6, as one data file, or no run for 0.
type shape struct {
	runs  int
	sizes [manifest.NumLevels]uint64
}

// state returns the state of the shape. Its data files exist only in the
// manifest: the order of the steps reads no file.
func (sh shape) state(t *testing.T) *manifest.State {
	t.Helper()
	b := manifest.Empty().Edit()
	n := 0
	run := func(size uint64) *manifest.Run {
		n++
		name := base.FileNameOf(base.DataFile, fmt.Appendf(nil, "file %d", n))
		rg := base.RangeOf([]byte("a"), []byte("z"))
		r, err := manifest.NewRun(
			[]base.Slice{{File: name, Range: rg}},
			[]manifest.DataFile{{Name: name, Size: size, Items: 1, KeyRanges: []base.Range{rg}}},
		)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	var runs []*manifest.Run
	for range sh.runs {
		runs = append(runs, run(10))
	}
	b.SetRuns(0, runs)
	for level := 1; level < manifest.NumLevels; level++ {
		if sh.sizes[level] > 0 {
			b.SetRuns(level, []*manifest.Run{run(sh.sizes[level])})
		}
	}
	s, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// levels returns the sizes of the levels from 1 to 6 of a shape: sizes[0] is
// the size of level 1.
func levels(sizes ...uint64) [manifest.NumLevels]uint64 {
	var out [manifest.NumLevels]uint64
	copy(out[1:], sizes)
	return out
}

func TestTheOrderOfTheStepsChoosesTheFirstRowThatHolds(t *testing.T) {
	f := nextFixed()
	flush := step{kind: StepFlush, row: RowFlush}
	merge0 := step{kind: StepMergeLevel0, row: RowMergeLevel0}
	pushFrom := func(level int) step { return step{kind: StepPushDown, row: RowPushDown, level: level} }
	none := step{kind: StepNone}
	for _, c := range []struct {
		name   string
		sh     shape
		frozen bool
		want   step
	}{
		{"nothing to do", shape{}, false, none},
		{"RowFlush: a frozen memtable waits", shape{}, true, flush},
		{"RowFlush: level 0 has fewer runs than the most", shape{runs: 3}, true, flush},
		{"RowFlush before RowMergeLevel0", shape{runs: 2}, true, flush},
		{"RowFlush before RowPushDown", shape{sizes: levels(0, 0, 0, 0, 1, 0)}, true, flush},
		{"a full level 0 makes the flush wait for RowMergeLevel0", shape{runs: 4}, true, merge0},
		{"a full level 0 makes the flush wait for RowPushDown", shape{runs: 4, sizes: levels(0, 0, 0, 0, 1, 0)}, true, pushFrom(5)},
		{"RowMergeLevel0: two runs of level 0", shape{runs: 2}, false, merge0},
		{"one run of level 0 does not merge", shape{runs: 1}, false, none},
		{"RowPushDown: data above the base level", shape{sizes: levels(0, 0, 7, 0, 0, 50)}, false, pushFrom(3)},
		{"RowPushDown before RowMergeLevel0: data above the base level", shape{runs: 2, sizes: levels(0, 0, 7, 0, 0, 50)}, false, pushFrom(3)},
		{"RowPushDown before RowMergeLevel0: the base level over its target", shape{runs: 3, sizes: levels(0, 0, 0, 0, 11, 101)}, false, pushFrom(5)},
		{"RowPushDown takes the highest level", shape{sizes: levels(0, 5, 0, 7, 0, 50)}, false, pushFrom(4)},
		{"RowPushDown takes the highest level that is over its target", shape{sizes: levels(0, 0, 0, 1001, 1000, 100_000)}, false, pushFrom(4)},
		{"an empty level 6 makes level 6 the base", shape{sizes: levels(0, 0, 0, 0, 1, 0)}, false, pushFrom(5)},
		{"an empty level 6 and level 0 merge into level 6", shape{runs: 2}, false, merge0},
		{"a level 6 at the base size has no level above", shape{sizes: levels(0, 0, 0, 0, 1, 100)}, false, pushFrom(5)},
		{"a level 6 over the base size makes level 5 the base", shape{sizes: levels(0, 0, 0, 0, 10, 101)}, false, none},
		{"a level 5 over its target", shape{sizes: levels(0, 0, 0, 0, 11, 101)}, false, pushFrom(5)},
		{"a level 6 that shrank leaves data above the base", shape{sizes: levels(0, 0, 0, 40, 30, 50)}, false, pushFrom(5)},
		{"a level 6 that shrank, and the data of level 4", shape{sizes: levels(0, 0, 0, 40, 0, 50)}, false, pushFrom(4)},
		{"each level at its target", shape{sizes: levels(100, 1000, 10_000, 100_000, 1_000_000, 10_000_001)}, false, none},
		{"level 1 over its target", shape{sizes: levels(101, 1000, 10_000, 100_000, 1_000_000, 10_000_001)}, false, pushFrom(1)},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := c.sh.state(t)
			if got := nextStep(s, c.frozen, noTime, false, &f); got != c.want {
				t.Fatalf("the next step of %+v with a frozen memtable %t is %v of row %d from level %d, want %v of row %d from level %d",
					c.sh, c.frozen, got.kind, got.row, got.level, c.want.kind, c.want.row, c.want.level)
			}
		})
	}
}

func TestTheTargetsOfTheLevelsComeFromTheSizeOfLevel6(t *testing.T) {
	f := nextFixed()
	for _, c := range []struct {
		size uint64
		base int
		// want are the targets of the levels from 1 to 5.
		want [5]uint64
	}{
		{size: 0, base: 6},
		{size: 1, base: 6},
		{size: 100, base: 6},
		{size: 101, base: 5, want: [5]uint64{0, 0, 0, 0, 10}},
		{size: 1000, base: 5, want: [5]uint64{0, 0, 0, 0, 100}},
		{size: 1001, base: 4, want: [5]uint64{0, 0, 0, 10, 100}},
		{size: 1_000_000, base: 2, want: [5]uint64{0, 100, 1000, 10_000, 100_000}},
		{size: 1_000_001, base: 1, want: [5]uint64{10, 100, 1000, 10_000, 100_000}},
		{size: 10_000_001, base: 1, want: [5]uint64{100, 1000, 10_000, 100_000, 1_000_000}},
		// The number of the levels stops at 6.
		{size: 1 << 50, base: 1, want: [5]uint64{(1 << 50) / 100_000, (1 << 50) / 10_000, (1 << 50) / 1000, (1 << 50) / 100, (1 << 50) / 10}},
	} {
		t.Run(fmt.Sprint(c.size), func(t *testing.T) {
			var sizes [manifest.NumLevels]uint64
			sizes[manifest.NumLevels-1] = c.size
			got := targetsOf(shape{sizes: sizes}.state(t), &f)
			var want [manifest.NumLevels]uint64
			copy(want[1:], c.want[:])
			if got.base != c.base || got.size != want {
				t.Fatalf("the targets of a level 6 of %d bytes are %v with the base level %d, want %v with the base level %d", c.size, got.size, got.base, want, c.base)
			}
		})
	}
}

func TestTheSizeOfALevelCountsEachDataFileOnce(t *testing.T) {
	a, b := base.FileNameOf(base.DataFile, []byte("a")), base.FileNameOf(base.DataFile, []byte("b"))
	r, err := manifest.NewRun(
		[]base.Slice{
			{File: a, Range: base.Range{Lower: []byte("a"), Upper: base.UpperAt([]byte("b"))}},
			{File: b, Range: base.Range{Lower: []byte("b"), Upper: base.UpperAt([]byte("c"))}},
			{File: a, Range: base.Range{Lower: []byte("c"), Upper: base.UpperAt([]byte("d"))}},
		},
		[]manifest.DataFile{
			{Name: a, Size: 100, Items: 1, KeyRanges: []base.Range{keyRange("a", "b"), keyRange("c", "d")}},
			{Name: b, Size: 7, Items: 1, KeyRanges: []base.Range{keyRange("b", "c")}},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	bld := manifest.Empty().Edit()
	bld.SetRuns(3, []*manifest.Run{r})
	s, err := bld.Build()
	if err != nil {
		t.Fatal(err)
	}
	if got := levelSize(s, 3); got != 107 {
		t.Fatalf("the size of a level with a data file of two slices is %d, want 107", got)
	}
}

// rf is a hand-made data file of the tests of the rows of the rewrites: its
// name, which is also the start of its keys, the number of its slices, and
// its time of a range deletion, or the zero time. It is in level 6, which
// has no target, so that no push-down comes before a rewrite.
type rf struct {
	name   string
	slices int
	at     time.Time
}

// rewriteShape returns a state with runs runs of level 0, each of one data
// file of one slice, and the data files of files in level 6.
func rewriteShape(t *testing.T, runs int, files ...rf) *manifest.State {
	t.Helper()
	b := manifest.Empty().Edit()
	var l0 []*manifest.Run
	for i := range runs {
		name := base.FileNameOf(base.DataFile, fmt.Appendf(nil, "run %d", i))
		rg := base.RangeOf([]byte("a"), []byte("z"))
		r, err := manifest.NewRun(
			[]base.Slice{{File: name, Range: rg}},
			[]manifest.DataFile{{Name: name, Size: 10, Items: 1, KeyRanges: []base.Range{rg}}},
		)
		if err != nil {
			t.Fatal(err)
		}
		l0 = append(l0, r)
	}
	b.SetRuns(0, l0)
	var ss []base.Slice
	var facts []manifest.DataFile
	for _, f := range files {
		name := base.FileNameOf(base.DataFile, []byte(f.name))
		var krs []base.Range
		for i := range f.slices {
			lower := fmt.Sprintf("%s%d", f.name, i)
			rg := keyRange(lower, lower+"x")
			ss = append(ss, base.Slice{File: name, Range: rg})
			krs = append(krs, rg)
		}
		facts = append(facts, manifest.DataFile{Name: name, Size: 10, Items: 1, RangeDeleted: f.at, KeyRanges: coalesceKeyRanges(krs, manifest.MaxDataFileKeyRanges)})
	}
	if len(ss) > 0 {
		slices.SortFunc(ss, func(a, b base.Slice) int { return bytes.Compare(a.Range.Lower, b.Range.Lower) })
		r, err := manifest.NewRun(ss, facts)
		if err != nil {
			t.Fatal(err)
		}
		b.SetRuns(manifest.NumLevels-1, []*manifest.Run{r})
	}
	s, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestTheOrderOfTheStepsChoosesTheRewrites(t *testing.T) {
	f := nextFixed()
	f.DataFileSlicesMax = 2
	f.ExtraSlicesMax = 3
	now := Start.Add(100 * time.Hour)
	start, urgent := f.RewriteStartAge, f.RewriteUrgentAge
	rewrite := func(row Row, name string) step {
		return step{kind: StepRewrite, row: row, file: base.FileNameOf(base.DataFile, []byte(name))}
	}
	// smaller returns the one of the names whose data file has the smaller
	// name.
	smaller := func(a, b string) string {
		if nameBefore(base.FileNameOf(base.DataFile, []byte(b)), base.FileNameOf(base.DataFile, []byte(a))) {
			return b
		}
		return a
	}
	flush := step{kind: StepFlush, row: RowFlush}
	merge0 := step{kind: StepMergeLevel0, row: RowMergeLevel0}
	none := step{kind: StepNone}
	for _, c := range []struct {
		name   string
		runs   int
		files  []rf
		frozen bool
		want   step
	}{
		{"no rewrite just before RewriteStartAge", 0, []rf{{"a", 1, now.Add(-start + time.Nanosecond)}}, false, none},
		{"RowRewrite: a time RewriteStartAge old", 0, []rf{{"a", 1, now.Add(-start)}}, false, rewrite(RowRewrite, "a")},
		{"RowRewrite just before RewriteUrgentAge", 0, []rf{{"a", 1, now.Add(-urgent + time.Nanosecond)}}, false, rewrite(RowRewrite, "a")},
		{"RowUrgent: a time RewriteUrgentAge old", 0, []rf{{"a", 1, now.Add(-urgent)}}, false, rewrite(RowUrgent, "a")},
		{"RowRewrite takes the oldest time", 0, []rf{{"a", 1, now.Add(-13 * time.Hour)}, {"b", 1, now.Add(-14 * time.Hour)}}, false, rewrite(RowRewrite, "b")},
		{"RowUrgent takes the oldest time", 0, []rf{{"a", 1, now.Add(-30 * time.Hour)}, {"b", 1, now.Add(-21 * time.Hour)}}, false, rewrite(RowUrgent, "a")},
		{"of two times alike, the smaller name", 0, []rf{{"a", 1, now.Add(-13 * time.Hour)}, {"b", 1, now.Add(-13 * time.Hour)}}, false, rewrite(RowRewrite, smaller("a", "b"))},
		{"RowFlush before RowUrgent", 0, []rf{{"a", 1, now.Add(-urgent)}}, true, flush},
		{"a full level 0 makes the flush wait for RowUrgent", 4, []rf{{"a", 1, now.Add(-urgent)}}, true, rewrite(RowUrgent, "a")},
		{"RowUrgent before RowMergeLevel0", 2, []rf{{"a", 1, now.Add(-urgent)}}, false, rewrite(RowUrgent, "a")},
		{"RowMergeLevel0 before RowRewrite", 2, []rf{{"a", 1, now.Add(-start)}}, false, merge0},
		{"RowSlices: more extra slices than ExtraSlicesMax", 0, []rf{{"a", 3, time.Time{}}, {"b", 4, time.Time{}}}, false, rewrite(RowSlices, "b")},
		{"RowSlices before RowMergeLevel0", 2, []rf{{"a", 4, time.Time{}}, {"b", 2, time.Time{}}}, false, rewrite(RowSlices, "a")},
		{"RowSlices takes the smaller name of the most slices", 0, []rf{{"a", 3, time.Time{}}, {"b", 3, time.Time{}}, {"c", 1, time.Time{}}}, false, rewrite(RowSlices, smaller("a", "b"))},
		{"RowUrgent before RowSlices", 0, []rf{{"a", 1, now.Add(-urgent)}, {"b", 7, time.Time{}}}, false, rewrite(RowUrgent, "a")},
		{"ExtraSlicesMax extra slices are not more", 0, []rf{{"a", 2, time.Time{}}, {"b", 2, time.Time{}}, {"c", 2, time.Time{}}}, false, none},
		{"RowSlices counts the extra slices, not all the slices", 0, []rf{{"a", 1, time.Time{}}, {"b", 1, time.Time{}}, {"c", 1, time.Time{}}, {"d", 1, time.Time{}}, {"e", 1, time.Time{}}, {"f", 1, time.Time{}}, {"g", 1, time.Time{}}}, false, none},
		{"RowSlices counts the extra slices of each run", 2, []rf{{"a", 2, time.Time{}}, {"b", 2, time.Time{}}, {"c", 2, time.Time{}}, {"d", 2, time.Time{}}}, false, rewrite(RowSlices, smaller(smaller("a", "b"), smaller("c", "d")))},
		{"RowFileSlices: more slices than DataFileSlicesMax", 0, []rf{{"a", 3, time.Time{}}, {"b", 2, time.Time{}}}, false, rewrite(RowFileSlices, "a")},
		{"DataFileSlicesMax slices are not more", 0, []rf{{"a", 2, time.Time{}}}, false, none},
		{"RowMergeLevel0 before RowFileSlices", 2, []rf{{"a", 3, time.Time{}}}, false, merge0},
		{"RowFileSlices before RowRewrite", 0, []rf{{"a", 3, time.Time{}}, {"b", 1, now.Add(-start)}}, false, rewrite(RowFileSlices, "a")},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := rewriteShape(t, c.runs, c.files...)
			if got := nextStep(s, c.frozen, now, false, &f); got != c.want {
				t.Fatalf("the next step is %v of row %d of %s, want %v of row %d of %s", got.kind, got.row, got.file, c.want.kind, c.want.row, c.want.file)
			}
		})
	}
}

// rv is a hand-made value file of the tests of the rows of the value files:
// its ID, its bytes of values, its estimate of the referenced bytes, and
// its time of a range deletion, or the zero time.
type rv struct {
	id                base.ValueFileID
	bytes, referenced uint64
	at                time.Time
}

// withValueFiles returns the state s with the value files files, which
// exist only in the manifest.
func withValueFiles(t *testing.T, s *manifest.State, files ...rv) *manifest.State {
	t.Helper()
	b := s.Edit()
	var vfs []manifest.ValueFile
	next := base.ValueFileID(1)
	for _, f := range files {
		vfs = append(vfs, manifest.ValueFile{
			ID: f.id, Name: base.FileNameOf(base.ValueFile, fmt.Appendf(nil, "value %d", f.id)),
			Values: 1, ValueBytes: f.bytes, ReferencedBytes: f.referenced,
			Smallest: []byte("v"), Largest: []byte("v"), RangeDeleted: f.at,
		})
		next = max(next, f.id+1)
	}
	b.SetValueFiles(vfs)
	b.SetNextValueFileID(next)
	out, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestTheOrderOfTheStepsChoosesTheRewritesOfValueFiles(t *testing.T) {
	f := nextFixed()
	f.ValueSplitMin = 100
	now := Start.Add(100 * time.Hour)
	start, urgent := f.RewriteStartAge, f.RewriteUrgentAge
	value := func(row Row, id base.ValueFileID) step { return step{kind: StepRewriteValue, row: row, value: id} }
	data := func(row Row, name string) step {
		return step{kind: StepRewrite, row: row, file: base.FileNameOf(base.DataFile, []byte(name))}
	}
	full := uint64(400)
	none := step{kind: StepNone}
	for _, c := range []struct {
		name    string
		runs    int
		files   []rf
		values  []rv
		frozen  bool
		noMerge bool
		want    step
	}{
		{"no rewrite just before RewriteStartAge", 0, nil, []rv{{1, full, full, now.Add(-start + time.Nanosecond)}}, false, false, none},
		{"RowRewrite: a value file RewriteStartAge old", 0, nil, []rv{{1, full, full, now.Add(-start)}}, false, false, value(RowRewrite, 1)},
		{"RowUrgent: a value file RewriteUrgentAge old", 0, nil, []rv{{1, full, full, now.Add(-urgent)}}, false, false, value(RowUrgent, 1)},
		{"RowRewrite takes the oldest time of a value file", 0, nil, []rv{{1, full, full, now.Add(-13 * time.Hour)}, {2, full, full, now.Add(-14 * time.Hour)}}, false, false, value(RowRewrite, 2)},
		{"of two value files with one time, the smaller ID", 0, nil, []rv{{2, full, full, now.Add(-13 * time.Hour)}, {3, full, full, now.Add(-13 * time.Hour)}}, false, false, value(RowRewrite, 2)},
		{"of a data file and a value file with one time, the data file", 0, []rf{{"z", 1, now.Add(-13 * time.Hour)}}, []rv{{1, full, full, now.Add(-13 * time.Hour)}}, false, false, data(RowRewrite, "z")},
		{"an older value file before a data file", 0, []rf{{"a", 1, now.Add(-21 * time.Hour)}}, []rv{{1, full, full, now.Add(-30 * time.Hour)}}, false, false, value(RowUrgent, 1)},
		{"RowValue: an estimate under half of the bytes", 0, nil, []rv{{1, full, full/2 - 1, time.Time{}}}, false, false, value(RowValue, 1)},
		{"half of the bytes is not under it", 0, nil, []rv{{1, full, full / 2, time.Time{}}}, false, false, none},
		{"RowValue: an estimate under half of ValueSplitMin", 0, nil, []rv{{1, 60, 49, time.Time{}}}, false, false, value(RowValue, 1)},
		{"half of ValueSplitMin is not under it", 0, nil, []rv{{1, 60, 50, time.Time{}}}, false, false, none},
		{"RowValue takes the smallest ID", 0, nil, []rv{{1, full, full, time.Time{}}, {2, full, 10, time.Time{}}, {3, full, 0, time.Time{}}}, false, false, value(RowValue, 2)},
		{"RowValue with room in level 0", 3, nil, []rv{{1, full, 0, time.Time{}}}, false, true, value(RowValue, 1)},
		{"RowValue waits for room in level 0", 4, nil, []rv{{1, full, 0, time.Time{}}}, false, true, none},
		{"RowRewrite before RowValue", 0, nil, []rv{{1, full, 0, time.Time{}}, {2, full, full, now.Add(-start)}}, false, false, value(RowRewrite, 2)},
		{"RowMergeLevel0 before RowValue", 2, nil, []rv{{1, full, 0, time.Time{}}}, false, false, step{kind: StepMergeLevel0, row: RowMergeLevel0}},
		{"RowFlush before RowValue", 0, nil, []rv{{1, full, 0, time.Time{}}}, true, false, step{kind: StepFlush, row: RowFlush}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := f
			if c.noMerge {
				f.Level0MergeRuns = noMerge
			}
			s := withValueFiles(t, rewriteShape(t, c.runs, c.files...), c.values...)
			if got := nextStep(s, c.frozen, now, false, &f); got != c.want {
				t.Fatalf("the next step is %v of row %d of %s and %d, want %v of row %d of %s and %d", got.kind, got.row, got.file, got.value, c.want.kind, c.want.row, c.want.file, c.want.value)
			}
		})
	}
}
