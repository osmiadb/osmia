package engine

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// keyState returns a hand-made state whose places hold the keys: places[0]
// are the runs of level 0 from the oldest, and places[i], for i from 1, the
// keys of level i, with no run when there is none. Its data files exist only
// in the manifest.
func keyState(t *testing.T, places [manifest.NumLevels][][]string) *manifest.State {
	t.Helper()
	b := manifest.Empty().Edit()
	n := 0
	run := func(keys []string) *manifest.Run {
		var ss []base.Slice
		var files []manifest.DataFile
		for _, k := range keys {
			n++
			name := base.FileNameOf(base.DataFile, fmt.Appendf(nil, "file %d", n))
			rg := base.RangeOf([]byte(k), []byte(k))
			ss = append(ss, base.Slice{File: name, Range: rg})
			files = append(files, manifest.DataFile{Name: name, Size: 10, Items: 1, KeyRanges: []base.Range{rg}})
		}
		r, err := manifest.NewRun(ss, files)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	for level, runs := range places {
		var rs []*manifest.Run
		for _, keys := range runs {
			rs = append(rs, run(keys))
		}
		b.SetRuns(level, rs)
	}
	s, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestThePlacesOlderThanAnOutput checks the places that a delete mark of
// each kind of output looks at. For a run of level 0, the older places are
// the runs of level 0 before it and the levels 1 to 6; a mark there must
// stay while an older run holds its key, or a deleted key comes back. For a
// level, they are the levels after it.
func TestThePlacesOlderThanAnOutput(t *testing.T) {
	s := keyState(t, [manifest.NumLevels][][]string{
		0: {{"a"}, {"b"}, {"c"}},
		2: {{"d"}},
		4: {{"e"}},
	})
	for _, c := range []struct {
		at   place
		keys string // the keys that an older place holds
	}{
		{place{level: 0, run: 3}, "abcde"}, // the run of a flush, after the last run
		{place{level: 0, run: 2}, "abde"},
		{place{level: 0, run: 1}, "ade"},
		{place{level: 0, run: 0}, "de"},
		{place{level: 1}, "de"},
		{place{level: 2}, "e"},
		{place{level: 3}, "e"},
		{place{level: 4}, ""},
		{place{level: 6}, ""},
	} {
		var got strings.Builder
		for _, k := range "abcdef" {
			if olderHolds(s, c.at, []byte(string(k))) {
				got.WriteRune(k)
			}
		}
		if got.String() != c.keys {
			t.Errorf("the places older than %+v hold %q, want %q", c.at, got.String(), c.keys)
		}
	}
}

// TestAMergeOfLevel0KeepsADeleteMarkOnlyForALevelAfterTheBase merges level 0
// into level 5, the base level. A delete mark stays when level 6 holds its
// key, and goes when no place after level 5 holds it, also when it hid a
// value of an older run of level 0, which the merge drops.
func TestAMergeOfLevel0KeepsADeleteMarkOnlyForALevelAfterTheBase(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), mergeFixed(), nil))
	var bottom []base.Item
	want := map[string]string{}
	for i := range 100 {
		k, v := fmt.Sprintf("z%03d", i), strings.Repeat("v", 20)
		bottom = append(bottom, val(k, v))
		want[k] = v
	}
	bottom = append([]base.Item{val("k3", "6")}, bottom...)
	layout(t, e, levelSpecs{
		0: {{file(val("k1", "old"), val("k4", "v"))}, {file(mark("k1"), mark("k2"), mark("k3"))}},
		6: {{file(bottom...)}},
	})
	if base := targetsOf(e.current(), &e.fixed).base; base != 5 {
		t.Fatalf("the base level is %d, want 5", base)
	}
	if err := runStep(e, mergeLevel0); err != nil {
		t.Fatal(err)
	}
	if got := itemsOfLevel(t, e, 5); !slices.Equal(got, []string{"k3-", "k4=v"}) {
		t.Fatalf("the merge of level 0 wrote %q into level 5, want the mark of k3, which level 6 holds, and k4", got)
	}
	if len(e.current().Runs(0)) != 0 {
		t.Fatal("level 0 kept a run after its merge")
	}
	want["k4"] = "v"
	mustContain(t, e, want, "k1", "k2", "k3")
}

// TestAPushDownKeepsADeleteMarkOnlyForALevelAfterTheDestination pushes a
// data file down from level 3 into level 4. A delete mark stays when level 5
// holds its key, and goes when only the input of level 4 held it.
func TestAPushDownKeepsADeleteMarkOnlyForALevelAfterTheDestination(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), mergeFixed(), nil))
	layout(t, e, levelSpecs{
		3: {{file(mark("a"), mark("b"), val("c", "3"))}},
		4: {{file(val("a", "4"))}},
		5: {{file(val("b", "5"))}},
	})
	if err := runStep(e, pushDown(3)); err != nil {
		t.Fatal(err)
	}
	if got := itemsOfLevel(t, e, 4); !slices.Equal(got, []string{"b-", "c=3"}) {
		t.Fatalf("the push-down wrote %q into level 4, want the mark of b, which level 5 holds, and c", got)
	}
	s := e.current()
	if len(s.Runs(3)) != 0 {
		t.Fatal("level 3 kept its data file after the push-down")
	}
	if key, ok := s.MergePosition(3).Key(); !ok || string(key) != "c" {
		t.Fatalf("the merge position of level 3 is %q, %t, want the largest key c of the file that the push-down took", key, ok)
	}
	mustContain(t, e, map[string]string{"c": "3"}, "a", "b")
}

// checkWideFile pushes a data file of level 4 down into level 5, while level
// 6 holds about three times the limit of the overlap in its range. It
// returns an error unless the push-down rewrites the file into level 5 in
// parts that each overlap at most the limit of level 6, so that each later
// push-down into level 6 reads a bounded amount.
func checkWideFile(t *testing.T) error {
	f := mergeFixed()
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	var wide []base.Item
	var bottom [][]fileSpec
	want := map[string]string{}
	run := []fileSpec{}
	for i := range 40 {
		k := fmt.Sprintf("k%02d", i)
		wide = append(wide, val(k, "4"))
		want[k] = "4"
		run = append(run, file(val(k+"x", strings.Repeat("6", 200))))
		want[k+"x"] = strings.Repeat("6", 200)
	}
	bottom = append(bottom, run)
	names := layout(t, e, levelSpecs{4: {{file(wide...)}}, 6: bottom})
	s := e.current()
	if n := overlapBytes(runOf(s, 6), runOf(s, 4).Slices()); n < 3*uint64(f.OverlapMax) {
		return fmt.Errorf("the file of level 4 overlaps %d bytes of level 6, want three times the limit %d or more", n, f.OverlapMax)
	}
	if err := runStep(e, pushDown(4)); err != nil {
		return err
	}
	s = e.current()
	parts := runNames(s, 5)
	if slices.Contains(parts, names[4][0][0]) || len(parts) < 3 {
		return fmt.Errorf("the push-down left %d data files in level 5, and moved the wide file: %t", len(parts), slices.Contains(parts, names[4][0][0]))
	}
	for len(s.Runs(5)) > 0 {
		in := filesOf(runOf(s, 5), func(base.FileName) bool { return true })
		k := chosen(runOf(s, 5), in, s.MergePosition(5))
		if n := overlapBytes(runOf(s, 6), in[k].slices); n > uint64(f.OverlapMax) {
			return fmt.Errorf("a push-down from level 5 reads %d bytes of level 6, more than the limit %d", n, f.OverlapMax)
		}
		if err := runStep(e, pushDown(5)); err != nil {
			return err
		}
		s = e.current()
	}
	return checkContents(e, want)
}

// TestAFileThatWouldOverlapTooMuchOfTheLevelAfterTheDestinationIsRewritten
// is the regression test of a move of a data file that overlaps no input,
// but more than the limit of the overlap of the level after the
// destination. A move would leave a file whose push-down reads all that it
// overlaps.
func TestAFileThatWouldOverlapTooMuchOfTheLevelAfterTheDestinationIsRewritten(t *testing.T) {
	if err := checkWideFile(t); err != nil {
		t.Fatal(err)
	}
}

// checkGap pushes down a data file of level 3 whose two slices leave a hole,
// in which a data file of level 4 lies. It returns an error unless the
// push-down writes the keys before the hole and after it into two files, and
// keeps the file in the hole.
func checkGap(t *testing.T) error {
	e := mustOpen(t, options(vfs.NewMem(), mergeFixed(), nil))
	names := layout(t, e, levelSpecs{
		3: {{fileSpec{
			items:  []base.Item{val("a", "3"), val("b", "3"), val("c", "3"), val("x", "3"), val("y", "3"), val("z", "3")},
			ranges: []base.Range{keyRange("a", "c"), keyRange("y", "z\x00")},
		}}},
		4: {{file(val("m", "4"), val("n", "4"))}},
	})
	if err := runStep(e, pushDown(3)); err != nil {
		return err
	}
	s := e.current()
	want := []string{`["a", "b\x00")`, `["m", "n\x00")`, `["y", "z\x00")`}
	if got := rangesOf(s, 4); !slices.Equal(got, want) {
		return fmt.Errorf("level 4 has the slices %q, want %q", got, want)
	}
	if !slices.Contains(runNames(s, 4), names[4][0][0]) {
		return errors.New("the push-down rewrote the data file of level 4 that is not an input")
	}
	return checkContents(e, map[string]string{"a": "3", "b": "3", "m": "4", "n": "4", "y": "3", "z": "3"}, "c", "x")
}

// TestAnOutputEndsBeforeASliceOfTheDestinationThatIsNotAnInput is the
// regression test of a new file that spans a slice of the destination that is
// not an input. A range deletion can split a slice in two, and another data
// file can come into the hole.
func TestAnOutputEndsBeforeASliceOfTheDestinationThatIsNotAnInput(t *testing.T) {
	if err := checkGap(t); err != nil {
		t.Fatal(err)
	}
}

// checkMovedGap merges level 0 into level 6, where a data file of level 0
// that overlaps no other input moves, and the keys of the other inputs lie
// before it and after it. It returns an error unless the merge writes the
// keys before the moved file and after it into two files.
func checkMovedGap(t *testing.T) error {
	e := mustOpen(t, options(vfs.NewMem(), mergeFixed(), nil))
	names := layout(t, e, levelSpecs{
		0: {{file(val("m", "0"))}, {file(val("a", "1"))}, {file(val("z", "2"))}},
		6: {{file(val("a", "6")), file(val("z", "6"))}},
	})
	if err := runStep(e, mergeLevel0); err != nil {
		return err
	}
	s := e.current()
	want := []string{`["a", "a\x00")`, `["m", "m\x00")`, `["z", "z\x00")`}
	if got := rangesOf(s, 6); !slices.Equal(got, want) {
		return fmt.Errorf("level 6 has the slices %q, want %q", got, want)
	}
	if !slices.Contains(runNames(s, 6), names[0][0][0]) {
		return errors.New("the merge rewrote the data file of level 0 that overlaps no other input")
	}
	return checkContents(e, map[string]string{"a": "1", "m": "0", "z": "2"})
}

// TestAnOutputEndsBeforeAMovedFile merges inputs whose keys lie on both sides
// of a data file that the same merge moves into the destination. A new file
// across the moved file would overlap it in the run of the destination.
func TestAnOutputEndsBeforeAMovedFile(t *testing.T) {
	if err := checkMovedGap(t); err != nil {
		t.Fatal(err)
	}
}

// checkAboveTheBase runs the steps of a state whose level 3, above the base
// level 6, holds an old value of a key, while level 0 holds its new value.
// It returns an error unless the first step pushes level 3 down, and the
// steps end with the new value.
func checkAboveTheBase(t *testing.T) error {
	e := mustOpen(t, options(vfs.NewMem(), mergeFixed(), nil))
	layout(t, e, levelSpecs{
		0: {{file(val("a", "0"))}, {file(val("k", "new"))}},
		3: {{file(val("k", "old"))}},
		6: {{file(val("b", "6"))}},
	})
	var first error
	if st := nextStep(e.current(), false, noTime, false, &e.fixed); st.kind != StepPushDown || st.level != 3 {
		first = fmt.Errorf("the first step is the %v of %s, want the push-down from level 3", st.kind, st.row)
	}
	for {
		ran, err := e.Step()
		if err != nil {
			return errors.Join(first, err)
		}
		if !ran {
			break
		}
	}
	s := e.current()
	for level := range manifest.NumLevels - 1 {
		if len(s.Runs(level)) > 0 {
			return errors.Join(first, fmt.Errorf("after the steps, level %d holds data", level))
		}
	}
	return errors.Join(first, checkContents(e, map[string]string{"a": "0", "b": "6", "k": "new"}))
}

// TestAMergeOfLevel0WaitsWhileALevelAboveTheBaseHoldsData is the regression
// test of a merge of level 0 into the base level while a level above the
// base level holds data. The merge would write the newer data below the
// older data.
func TestAMergeOfLevel0WaitsWhileALevelAboveTheBaseHoldsData(t *testing.T) {
	if err := checkAboveTheBase(t); err != nil {
		t.Fatal(err)
	}
}

func TestAPushDownTakesTheFileAfterTheMergePosition(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), mergeFixed(), nil))
	names := layout(t, e, levelSpecs{
		3: {{file(val("a", "3"), val("b", "3")), file(val("c", "3"), val("d", "3")), file(val("e", "3"), val("f", "3"))}},
		4: {{file(val("a", "4"), val("c", "4"), val("e", "4"))}},
	})
	files := names[3][0]
	for _, c := range []struct {
		pos  string // "" is the start of the level
		want base.FileName
	}{
		{"", files[0]},
		{"a", files[0]},
		{"b", files[1]},
		{"c", files[1]},
		{"d", files[2]},
		{"e", files[2]},
		{"f", files[0]},
		{"zz", files[0]},
	} {
		if c.pos != "" {
			setPosition(t, e, 3, c.pos)
		}
		p := e.planPushDown(e.current(), 3, opt.None[base.FileName]())
		if len(p.taken) != 1 || !p.taken[c.want] {
			t.Errorf("at the position %q, the push-down took %v, want %s", c.pos, p.taken, c.want)
		}
	}
	setPosition(t, e, 3, "d")
	if err := runStep(e, pushDown(3)); err != nil {
		t.Fatal(err)
	}
	s := e.current()
	if key, _ := s.MergePosition(3).Key(); string(key) != "f" {
		t.Fatalf("after the push-down of the last file, the merge position is %q, want f", key)
	}
	if got := runNames(s, 3); !slices.Equal(got, files[:2]) {
		t.Fatalf("level 3 holds %v after the push-down, want %v", got, files[:2])
	}
	mustContain(t, e, map[string]string{"a": "3", "b": "3", "c": "3", "d": "3", "e": "3", "f": "3"})
}

func TestAPushDownMovesTheFilesThatFollowInOneStep(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), mergeFixed(), nil))
	names := layout(t, e, levelSpecs{
		2: {{file(val("a", "2")), file(val("b", "2")), file(val("c", "2")), file(val("d", "2")), file(val("e", "2"))}},
		3: {{file(val("d", "3"))}},
	})
	files := names[2][0]
	gen := e.current().Generation()
	if err := runStep(e, pushDown(2)); err != nil {
		t.Fatal(err)
	}
	s := e.current()
	if s.Generation() != gen+1 {
		t.Fatalf("the push-down wrote %d manifests, want 1", s.Generation()-gen)
	}
	if got, want := runNames(s, 3), []base.FileName{files[0], files[1], files[2], names[3][0][0]}; !slices.Equal(got, want) {
		t.Fatalf("level 3 holds %v, want the three moved files and the file of level 3 %v", got, want)
	}
	if got := runNames(s, 2); !slices.Equal(got, files[3:]) {
		t.Fatalf("level 2 holds %v, want the file that overlaps level 3 and the file after it %v", got, files[3:])
	}
	if key, _ := s.MergePosition(2).Key(); string(key) != "c" {
		t.Fatalf("the merge position is %q, want c, the largest key of the last moved file", key)
	}
	// The next push-down takes the file of d, which overlaps level 3, and
	// rewrites it with the file of level 3. Then the last file moves.
	if err := runStep(e, pushDown(2)); err != nil {
		t.Fatal(err)
	}
	if got := runNames(e.current(), 2); !slices.Equal(got, files[4:]) {
		t.Fatalf("level 2 holds %v after the second push-down, want %v", got, files[4:])
	}
	if err := runStep(e, pushDown(2)); err != nil {
		t.Fatal(err)
	}
	s = e.current()
	got := runNames(s, 3)
	if len(s.Runs(2)) != 0 || !slices.Contains(got, files[4]) || slices.Contains(got, files[3]) {
		t.Fatalf("after three push-downs, level 2 has %d runs, and level 3 holds %v", len(s.Runs(2)), got)
	}
	mustContain(t, e, map[string]string{"a": "2", "b": "2", "c": "2", "d": "2", "e": "2"})
}

func TestAMergeOfLevel0MovesTheFilesThatOverlapNoOtherInput(t *testing.T) {
	mem := vfs.NewMem()
	e := mustOpen(t, options(mem, mergeFixed(), nil))
	names := layout(t, e, levelSpecs{
		0: {{file(val("a", "0"), val("b", "0"))}, {file(val("x", "1"), val("y", "1"))}, {file(val("c", "2"), val("d", "2"))}},
		6: {{file(val("d", "6"))}},
	})
	before := dataFiles(t, mem)
	if err := runStep(e, mergeLevel0); err != nil {
		t.Fatal(err)
	}
	s := e.current()
	got := runNames(s, 6)
	if len(got) != 3 || got[0] != names[0][0][0] || got[2] != names[0][1][0] {
		t.Fatalf("level 6 holds %v, want the moved files of a and of x, and the file of the merge of c, d, and the file of level 6", got)
	}
	if slices.Contains(got, names[0][2][0]) || slices.Contains(got, names[6][0][0]) {
		t.Fatal("the merge moved a file that overlaps another input")
	}
	if after := dataFiles(t, mem); len(after) != len(before)-1 {
		t.Fatalf("the merge left %d data files of %d, want one file less: one new file for two inputs", len(after), len(before))
	}
	mustContain(t, e, map[string]string{"a": "0", "b": "0", "c": "2", "d": "2", "x": "1", "y": "1"})
}

// TestCloseRunsTheMergeThatAFlushWaitsFor fills level 0, freezes a memtable
// and writes into the active one. Close makes both durable: it runs the
// merge of level 0 that the flushes wait for.
func TestCloseRunsTheMergeThatAFlushWaitsFor(t *testing.T) {
	mem := vfs.NewMem()
	f := mergeFixed()
	f.Level0RunsMax = 2
	e := mustOpen(t, options(mem, f, nil))
	for _, k := range []string{"a", "b"} {
		mustWrite(t, e, k, set(k, "1"))
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		if ran, err := e.Step(); !ran || err != nil {
			t.Fatalf("the flush of %s = %t, %v", k, ran, err)
		}
	}
	mustWrite(t, e, "c", set("c", "1"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, e, "d", set("d", "1"))
	if st := nextStep(e.current(), true, noTime, false, &f); st.kind != StepMergeLevel0 {
		t.Fatalf("with a full level 0, the next step is the %v, want the merge of level 0", st.kind)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e = mustOpen(t, options(mem, f, nil))
	if rec, _ := e.DurableApplied(); string(rec) != "d" {
		t.Fatalf("after Close, the durable applied record is %q, want d", rec)
	}
	mustContain(t, e, map[string]string{"a": "1", "b": "1", "c": "1", "d": "1"})
}

// TestCloseBreaksTheEngineWhenNoStepFlushesAFrozenMemtable gives fixed
// values with which a full level 0 never merges. Close finds no step for the
// frozen memtable, and breaks the engine as a defect, with no wait.
func TestCloseBreaksTheEngineWhenNoStepFlushesAFrozenMemtable(t *testing.T) {
	f := mergeFixed()
	f.Level0RunsMax = 1
	f.Level0MergeRuns = 2
	b := &breaks{}
	e := mustOpen(t, options(vfs.NewMem(), f, b))
	mustWrite(t, e, "a", set("a", "1"))
	mustFlush(t, e)
	mustWrite(t, e, "b", set("b", "1"))
	err := e.Close()
	if err == nil || !strings.Contains(err.Error(), "no step") || b.count() != 1 {
		t.Fatalf("Close = %v, and the owner heard of %d breaks, want an error of a defect, and one break", err, b.count())
	}
}

// TestReadersOnSnapshotsSeeWholeBatchesWhileTheStepsMerge runs the readers of
// the concurrent test while the test goroutine writes the versions, and runs
// the steps until none is left every few versions: flushes, merges of level
// 0, and push-downs. Each snapshot reads the state of one version (SE-2),
// also while a step removes the files that only an older state named.
func TestReadersOnSnapshotsSeeWholeBatchesWhileTheStepsMerge(t *testing.T) {
	f := mergeFixed()
	f.BaseSize = 128
	f.LevelMultiplier = 2
	f.OverlapMax = 1 << 10
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	var kinds [StepMergeLevel0 + 1]int
	readWhileWriting(t, e, func() (bool, error) {
		for {
			cur, frozen, _, _ := e.versions.planSnapshot()
			st := nextStep(cur, frozen, noTime, false, &e.fixed)
			kinds[st.kind]++
			ran, err := e.Step()
			if err != nil || !ran {
				return ran, err
			}
		}
	})
	if kinds[StepMergeLevel0] < 5 || kinds[StepPushDown] < 5 {
		t.Fatalf("the steps ran %d merges of level 0 and %d push-downs, want 5 of each or more", kinds[StepMergeLevel0], kinds[StepPushDown])
	}
}

// TestAMergeCutsItsFilesAtTheTarget merges two runs of level 0 of many keys
// into level 6. Each new file but the last reached DataFileSizeTarget, and
// ends at the first item at which it reached it. A new file of level 6 has
// no filter, and a new file of level 5 has one.
func TestAMergeCutsItsFilesAtTheTarget(t *testing.T) {
	f := mergeFixed()
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	var a, b []base.Item
	want := map[string]string{}
	for i := range 100 {
		k := fmt.Sprintf("key%03d", 2*i)
		a = append(a, val(k, "a"))
		b = append(b, val(fmt.Sprintf("key%03d", 2*i+1), "b"))
		want[k] = "a"
		want[fmt.Sprintf("key%03d", 2*i+1)] = "b"
	}
	layout(t, e, levelSpecs{0: {{file(a...)}, {file(b...)}}})
	if err := runStep(e, mergeLevel0); err != nil {
		t.Fatal(err)
	}
	r := runOf(e.current(), 6)
	files := filesOf(r, func(base.FileName) bool { return true })
	if len(files) < 3 {
		t.Fatalf("the merge of about %d bytes wrote %d data files, want 3 or more with a target of %d", 200*16, len(files), f.DataFileSizeTarget)
	}
	for i, in := range files {
		last := i == len(files)-1
		if !last && int64(in.file.Size) < f.DataFileSizeTarget || int64(in.file.Size) > 2*f.DataFileSizeTarget {
			t.Errorf("the new file %d of %d has %d bytes, want from the target %d up to twice the target", i, len(files), in.file.Size, f.DataFileSizeTarget)
		}
		rd, err := e.tables.reader(in.file)
		if err != nil {
			t.Fatal(err)
		}
		if rd.HasFilter() {
			t.Errorf("the new file %d of level 6 has a filter", i)
		}
	}
	mustContain(t, e, want)

	// A push-down into level 5 writes files with a filter.
	e2 := mustOpen(t, options(vfs.NewMem(), f, nil))
	layout(t, e2, levelSpecs{4: {{file(val("a", "4"), val("b", "4"))}}, 5: {{file(val("a", "5"))}}})
	if err := runStep(e2, pushDown(4)); err != nil {
		t.Fatal(err)
	}
	for _, in := range filesOf(runOf(e2.current(), 5), func(base.FileName) bool { return true }) {
		rd, err := e2.tables.reader(in.file)
		if err != nil {
			t.Fatal(err)
		}
		if !rd.HasFilter() {
			t.Error("a new file of level 5 has no filter")
		}
	}
}

// readCountFS is a vfs.FS that counts the ReadAt calls on data files.
type readCountFS struct {
	vfstest.HookFS
	dataReads atomic.Int64
}

func newReadCountFS(base vfs.FS) *readCountFS {
	f := &readCountFS{}
	f.HookFS = vfstest.HookFS{Base: base, OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
		file, err := base.Open(name)
		if err != nil || !strings.HasSuffix(name, ".data") {
			return file, err
		}
		return &vfstest.HookFile{Base: file, OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
			f.dataReads.Add(1)
			return base.ReadAt(p, off)
		}}, nil
	}}
	return f
}

func compareAllReads(t *testing.T, filtered, unfiltered *Engine, pointKeys [][]byte, ranges []base.Range) {
	t.Helper()
	for _, k := range pointKeys {
		gv, gok, err := filtered.Get(k)
		if err != nil {
			t.Fatalf("filtered.Get(%q): %v", k, err)
		}
		wv, wok, err := unfiltered.Get(k)
		if err != nil {
			t.Fatalf("unfiltered.Get(%q): %v", k, err)
		}
		if gok != wok || !bytes.Equal(gv, wv) {
			t.Fatalf("Get(%q): filtered=(%q,%t), unfiltered=(%q,%t)", k, gv, gok, wv, wok)
		}
	}
	fsnap := mustView(t, filtered)
	usnap := mustView(t, unfiltered)
	fc, err := fsnap.Cursor()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := fc.Close(); err != nil {
			t.Error(err)
		}
	}()
	uc, err := usnap.Cursor()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := uc.Close(); err != nil {
			t.Error(err)
		}
	}()

	for _, r := range ranges {
		wantFwd := walked(t, usnap.Scan, r)
		wantRev := walked(t, usnap.ScanReverse, r)
		if got := walked(t, fsnap.Scan, r); !slices.Equal(got, wantFwd) {
			t.Fatalf("Scan(%v): filtered=%q, want=%q", r, got, wantFwd)
		}
		if got := walked(t, fsnap.ScanReverse, r); !slices.Equal(got, wantRev) {
			t.Fatalf("ScanReverse(%v): filtered=%q, want=%q", r, got, wantRev)
		}
		if got := walked(t, fc.Scan, r); !slices.Equal(got, wantFwd) {
			t.Fatalf("Cursor.Scan(%v): filtered=%q, want=%q", r, got, wantFwd)
		}
		if got := walked(t, fc.ScanReverse, r); !slices.Equal(got, wantRev) {
			t.Fatalf("Cursor.ScanReverse(%v): filtered=%q, want=%q", r, got, wantRev)
		}
	}
}

// TestFuseAndSuRFMatchesNoFilterAcrossReads compares Get, Scan, ScanReverse,
// and Cursor results between FuseAndSuRF files (level 0) and NoFilter files
// (level 6) across SQL-like index/REF/pagination shapes, empty ranges, >64 B
// shared-prefix 4 KiB keys, and tiny 0..100 key counts.
func TestFuseAndSuRFMatchesNoFilterAcrossReads(t *testing.T) {
	t.Run("structured ranges and long shared prefixes", func(t *testing.T) {
		var its []base.Item
		var pointKeys [][]byte
		// Unique-index prefixes, secondary-index ranges, and REF back-link prefixes.
		for i := range 40 {
			uk := fmt.Sprintf("u/t01/email%04d", 2*i)
			sk := fmt.Sprintf("idx/t01/age/%04d/pk%04d", 2*i, i)
			rk := fmt.Sprintf("ref/t01/dst%04d/src%04d", 2*i, i)
			its = append(its, val(uk, "u"), val(sk, "s"), val(rk, "r"))
			pointKeys = append(pointKeys,
				[]byte(uk), []byte(fmt.Sprintf("u/t01/email%04d", 2*i+1)),
				[]byte(sk), []byte(rk),
			)
		}
		// >64 B shared-prefix 4 KiB keys: two 64-byte prefixes sharing 63 bytes
		// force the trie to depth 64, and multiple keys under each 64-byte
		// prefix exercise deduplication and suffix clearing at depth 64.
		p63 := strings.Repeat("p", 63)
		p64 := p63 + "A"
		p64b := p63 + "B"
		for j := range 6 {
			k1 := p64 + string(rune('a'+j)) + strings.Repeat("x", 4096-65)
			k2 := p64b + string(rune('a'+j)) + strings.Repeat("x", 4096-65)
			its = append(its, val(k1, fmt.Sprintf("longA-%d", j)), val(k2, fmt.Sprintf("longB-%d", j)))
			pointKeys = append(pointKeys, []byte(k1), []byte(k2))
		}
		pointKeys = append(pointKeys,
			[]byte(p64+"m"+strings.Repeat("x", 4096-65)),
			[]byte{},
			[]byte{0xff},
		)
		slices.SortFunc(its, func(a, b base.Item) int { return bytes.Compare(a.Key, b.Key) })

		filtered := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
		unfiltered := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
		layout(t, filtered, levelSpecs{0: {{file(its...)}}})
		layout(t, unfiltered, levelSpecs{6: {{file(its...)}}})

		ranges := []base.Range{
			all,
			// Unique-index present & absent prefixes.
			keyRange("u/t01/email0010", "u/t01/email0010\x00"),
			keyRange("u/t01/email0011", "u/t01/email0011\x00"),
			// Secondary-index ranges (present, absent gap, pagination cursor).
			keyRange("idx/t01/age/0004/", "idx/t01/age/0012/"),
			keyRange("idx/t01/age/0005/", "idx/t01/age/00050"),
			{Lower: []byte("idx/t01/age/0020/"), Upper: base.NoUpper()},
			{Lower: nil, Upper: base.UpperAt([]byte("idx/t01/age/0004/"))},
			// REF back-link present & absent prefixes.
			keyRange("ref/t01/dst0008/", "ref/t01/dst00080"),
			keyRange("ref/t01/dst0009/", "ref/t01/dst00090"),
			// Empty ranges.
			keyRange("idx/t01/age/0004/", "idx/t01/age/0004/"),
			keyRange("z", "a"),
			keyRange("zzz", "zzzz"),
			// >64 B shared-prefix 4 KiB key ranges.
			keyRange(p64+"b", p64+"e"),
			keyRange(p64+"a", p64+"a\xff"),
			keyRange(p64+"z", p64+"zz"),
			{Lower: []byte(p64), Upper: base.UpperAt([]byte(p64 + "z"))},
		}
		compareAllReads(t, filtered, unfiltered, pointKeys, ranges)
	})

	t.Run("tiny key counts 0..100", func(t *testing.T) {
		for n := 0; n <= 100; n++ {
			filtered := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
			unfiltered := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
			var pointKeys [][]byte
			if n > 0 {
				var its []base.Item
				for i := range n {
					k := fmt.Sprintf("k%04d", 2*i)
					its = append(its, val(k, "v"))
					pointKeys = append(pointKeys, []byte(k), []byte(fmt.Sprintf("k%04d", 2*i+1)))
				}
				layout(t, filtered, levelSpecs{0: {{file(its...)}}})
				layout(t, unfiltered, levelSpecs{6: {{file(its...)}}})
			} else {
				pointKeys = [][]byte{[]byte("k0000")}
			}
			ranges := []base.Range{
				all,
				keyRange("k0000", "k0005"),
				keyRange("k0001", "k0002"),
				keyRange("k0050", "k0070"),
				{Lower: []byte("k0010"), Upper: base.NoUpper()},
				{Lower: nil, Upper: base.UpperAt([]byte("k0010"))},
			}
			compareAllReads(t, filtered, unfiltered, pointKeys, ranges)
		}
	})
}

// TestSuRFPrunesAbsentScansAndCursorsWithoutReadingBlocks verifies that SuRF
// prunes absent bounded ranges in Scan, ScanReverse, Cursor.Scan, and
// Cursor.ScanReverse without reading index/data blocks from disk, whereas a
// NoFilter file reads blocks on every range.
func TestSuRFPrunesAbsentScansAndCursorsWithoutReadingBlocks(t *testing.T) {
	var its []base.Item
	for i := range 200 {
		its = append(its, val(fmt.Sprintf("idx/t01/k%06d/row", 2*i), "v"))
	}
	makeEngine := func(level int) (*Engine, *readCountFS) {
		fsys := newReadCountFS(vfs.NewMem())
		f := testFixed()
		f.BlockCacheSize = 0
		e := mustOpen(t, options(fsys, f, nil))
		var specs levelSpecs
		specs[level] = [][]fileSpec{{file(its...)}}
		layout(t, e, specs)
		// Open the reader once (tail/root/filter/properties) before measuring
		// block reads during scans.
		for _, in := range filesOf(runOf(e.current(), level), func(base.FileName) bool { return true }) {
			rd, err := e.tables.reader(in.file)
			if err != nil {
				t.Fatal(err)
			}
			if (level == 0) != rd.HasFilter() {
				t.Fatalf("level %d HasFilter = %t, want %t", level, rd.HasFilter(), level == 0)
			}
		}
		return e, fsys
	}

	filtered, ffs := makeEngine(0)
	unfiltered, ufs := makeEngine(6)

	// Order absent ranges non-consecutively so Cursor cannot satisfy adjacent
	// unfiltered seeks from the same pinned data block.
	absent := make([]base.Range, 199)
	for i := range absent {
		idx := (i * 73) % 199
		absent[i] = keyRange(fmt.Sprintf("idx/t01/k%06d/", 2*idx+1), fmt.Sprintf("idx/t01/k%06d0", 2*idx+1))
	}

	measure := func(e *Engine, fsys *readCountFS, mode string) int64 {
		snap := mustView(t, e)
		c, err := snap.Cursor()
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := c.Close(); err != nil {
				t.Error(err)
			}
		}()
		// For Cursor modes, run one matching scan first so runIter holds an
		// open datafile.Iter on the slice before absent scans begin.
		switch mode {
		case "cursor-fwd":
			if got := walked(t, c.Scan, keyRange("idx/t01/k000000/", "idx/t01/k0000000")); len(got) != 1 {
				t.Fatalf("warm cursor-fwd = %q, want 1 item", got)
			}
		case "cursor-rev":
			if got := walked(t, c.ScanReverse, keyRange("idx/t01/k000000/", "idx/t01/k0000000")); len(got) != 1 {
				t.Fatalf("warm cursor-rev = %q, want 1 item", got)
			}
		}
		before := fsys.dataReads.Load()
		for _, r := range absent {
			var got []string
			switch mode {
			case "scan":
				got = walked(t, snap.Scan, r)
			case "scan-rev":
				got = walked(t, snap.ScanReverse, r)
			case "cursor-fwd":
				got = walked(t, c.Scan, r)
			case "cursor-rev":
				got = walked(t, c.ScanReverse, r)
			}
			if len(got) != 0 {
				t.Fatalf("%s on absent range %v returned %q", mode, r, got)
			}
		}
		return fsys.dataReads.Load() - before
	}

	for _, mode := range []string{"scan", "scan-rev", "cursor-fwd", "cursor-rev"} {
		fReads := measure(filtered, ffs, mode)
		uReads := measure(unfiltered, ufs, mode)
		if uReads < 199 {
			t.Fatalf("%s without filter read %d blocks for 199 absent ranges, want >= 199", mode, uReads)
		}
		if fReads > 10 {
			t.Fatalf("%s with SuRF read %d blocks for 199 absent ranges (unfiltered read %d), want <= 10", mode, fReads, uReads)
		}
	}
}

// TestIdenticalOperationsProduceIdenticalDataFileNames verifies SE-9: two
// engines executing the same writes and flushes produce identical .data file
// names (SHA-256 of bytes including Binary Fuse + SuRF filter blocks).
func TestIdenticalOperationsProduceIdenticalDataFileNames(t *testing.T) {
	run := func() []string {
		mem := vfs.NewMem()
		e := mustOpen(t, options(mem, testFixed(), nil))
		for batch := range 3 {
			for i := range 25 {
				k := fmt.Sprintf("b%d/k%03d", batch, i)
				mustWrite(t, e, fmt.Sprintf("r-%d-%d", batch, i), set(k, fmt.Sprintf("v-%d-%d", batch, i)))
			}
			mustFlush(t, e)
		}
		names := dataFiles(t, mem)
		slices.Sort(names)
		return names
	}
	a, b := run(), run()
	if len(a) == 0 || !slices.Equal(a, b) {
		t.Fatalf("identical sequences produced different data files: %v vs %v", a, b)
	}
}
