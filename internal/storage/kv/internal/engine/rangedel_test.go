package engine

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// delRange is the delete of the range from lower up to upper, or up to no
// upper bound when upper is "".
func delRange(lower, upper string) memtable.Op {
	r := base.Range{Lower: []byte(lower), Upper: base.NoUpper()}
	if upper != "" {
		r.Upper = base.UpperAt([]byte(upper))
	}
	return memtable.DeleteRange(r)
}

// fileOf returns the facts of the data file of the name in the current
// state of e.
func fileOf(t testing.TB, e *Engine, name base.FileName) manifest.DataFile {
	t.Helper()
	f, ok := e.current().DataFile(name)
	if !ok {
		t.Fatalf("the state has no data file %s", name)
	}
	return f
}

// onDisk reports whether the directory of the engine holds the file.
func onDisk(t testing.TB, fsys vfs.FS, name base.FileName) bool {
	t.Helper()
	_, err := fsys.Stat(path.Join(dir, name.String()))
	if errors.Is(err, fs.ErrNotExist) {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	return true
}

// TestADeleteOfARangeIsReadAtOnceAndWaitsForTheNextFreeze writes a delete
// of a range: a read sees it at once, and its memtable stays active, with
// the writes after it, until Freeze.
func TestADeleteOfARangeIsReadAtOnceAndWaitsForTheNextFreeze(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	mustWrite(t, e, "r1", set("a", "1"), set("b", "1"), set("c", "1"))
	mustWrite(t, e, "r2", delRange("d", "c"))
	mustWrite(t, e, "r3", delRange("b", "c"), set("x", "3"))
	mustWrite(t, e, "r4", set("y", "4"))
	if e.versions.frozen != nil || e.versions.active.m.Last() != 4 {
		t.Fatal("a batch with a delete of a range froze its memtable")
	}
	mustContain(t, e, map[string]string{"a": "1", "c": "1", "x": "3", "y": "4"}, "b")
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	mustSteps(t, e)
	mustContain(t, e, map[string]string{"a": "1", "c": "1", "x": "3", "y": "4"}, "b")
	if rec, _ := e.DurableApplied(); string(rec) != "r4" {
		t.Fatalf("the flush made the batches up to %q durable, want r4", rec)
	}
	// The flush wrote the writes after the delete of the range, and not the
	// write of b before it.
	if got, want := itemsOfLevel(t, e, 0), []string{"a=1", "c=1", "x=3", "y=4"}; !slices.Equal(got, want) {
		t.Fatalf("the flush wrote %v, want %v", got, want)
	}
}

// countingClock is a TestClock that counts the reads of its time.
type countingClock struct {
	*TestClock
	reads int
}

func (c *countingClock) WallNow() clock.Wall {
	c.reads++
	return c.TestClock.WallNow()
}

// TestTheEngineReadsTheClockOnlyAtTheOpenADeleteOfARangeAndAStep counts the
// reads of the clock: one at the open, one at each Write of a batch with a
// delete of a range that is not empty, and one at each choice of the next
// step, also when there is no step. Other calls do not read it.
func TestTheEngineReadsTheClockOnlyAtTheOpenADeleteOfARangeAndAStep(t *testing.T) {
	c := &countingClock{TestClock: NewTestClock()}
	o := options(vfs.NewMem(), testFixed(), nil)
	o.Clock = c
	o.Timeline = testTimeline(c)
	e := mustOpen(t, o)
	check := func(what string, want int) {
		t.Helper()
		if c.reads != want {
			t.Fatalf("after %s, the engine read the clock %d times, want %d", what, c.reads, want)
		}
	}
	check("the open", 1)
	mustWrite(t, e, "r1", set("a", "1"), del("b"))
	mustWrite(t, e, "r2", delRange("b", "a"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	mustView(t, e)
	mustContain(t, e, map[string]string{"a": "1"})
	// LiveTimeline reads the clock once for the first write of the memtable
	// (oldestWrite), and not for subsequent non-range-deletion writes.
	check("writes with no delete of a range, a freeze, and reads", 2)
	mustWrite(t, e, "r3", delRange("c", "d"))
	check("a write with a delete of a range", 3)
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if n := mustSteps(t, e); n != 2 {
		t.Fatalf("the engine ran %d steps, want the two flushes", n)
	}
	check("two steps and the choice of no step", 6)
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	check("a Close with nothing to flush", 6)
}

// TestAFreezeOfAMemtableWithADeleteOfARangeRunsAtTheEndOfTheFlushThatWaits
// freezes a memtable with a delete of a range while another memtable waits
// for its flush: the freeze runs in the change that ends that flush.
func TestAFreezeOfAMemtableWithADeleteOfARangeRunsAtTheEndOfTheFlushThatWaits(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	mustWrite(t, e, "", set("a", "1"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	waiting := e.versions.frozen
	mustWrite(t, e, "", delRange("a", "b"))
	second := e.versions.active
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if e.versions.frozen != waiting {
		t.Fatal("a memtable with a delete of a range froze while another memtable waited for its flush")
	}
	ran, err := e.Step()
	if err != nil || !ran {
		t.Fatalf("Step = %t, %v", ran, err)
	}
	if e.versions.frozen != second {
		t.Fatal("the memtable with a delete of a range did not freeze at the end of the flush that it waited for")
	}
	mustSteps(t, e)
	mustContain(t, e, map[string]string{}, "a")
}

// layoutTimes is a layout for the tests of the flush of range deletions. In
// level 0, F1 has the keys a to e, and F2 the keys m and n. In level 3, F3
// has the keys b to k and two slices, [b, d) and [f, k\0), with an old time.
// In level 4, F5 has the keys g to i. In level 6, F4 has the keys p to z.
func layoutTimes(t *testing.T, e *Engine) (f1, f2, f3, f5, f4 base.FileName) {
	t.Helper()
	keys := func(lower, upper byte) []base.Item {
		var out []base.Item
		for c := lower; c <= upper; c++ {
			out = append(out, val(string(c), "v"+string(c)))
		}
		return out
	}
	n := layout(t, e, levelSpecs{
		0: {{file(keys('a', 'e')...)}, {file(keys('m', 'n')...)}},
		3: {{fileSpec{items: keys('b', 'k'), ranges: []base.Range{keyRange("b", "d"), keyRange("f", "k\x00")}}}},
		4: {{file(keys('g', 'i')...)}},
		6: {{file(keys('p', 'z')...)}},
	})
	return n[0][0][0], n[0][1][0], n[3][0][0], n[4][0][0], n[6][0][0]
}

// TestTheFlushAppliesTheDeletedRangeToEachSlice flushes a memtable with two
// batches of range deletions, an hour apart: [c, d), and then [g, h) and
// [l, o). The flush removes the slice that the deleted range holds whole,
// narrows and splits the others, and records on each narrowed data file the
// time of the oldest range deletion that hit it, unless the file has an
// older time. A data file with no slice left leaves the disk when the step
// returns. The merge position that the deleted range holds goes back to the
// start of its level.
func TestTheFlushAppliesTheDeletedRangeToEachSlice(t *testing.T) {
	mem := vfs.NewMem()
	o := options(mem, mergeFixed(), nil)
	o.Timeline = LiveTimeline{
		ID:  base.TimelineID{1},
		Now: func() time.Duration { return max(0, o.Clock.WallNow().Time().Sub(Start)) },
	}
	e := mustOpen(t, o)
	f1, f2, f3, f5, f4 := layoutTimes(t, e)
	oldTime := fileOf(t, e, f3).RangeDeleted
	setPosition(t, e, 3, "c")
	setPosition(t, e, 6, "q")
	c := clockOf(e)

	// A frozen memtable waits, so that the two batches go into one
	// memtable. Advance past layout's oldTime (1970-01-12) so F3 keeps it.
	c.Set(Start.Add(30 * 24 * time.Hour))
	mustWrite(t, e, "", set("zz", "1"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	t0 := base.UptimeOrigin().Add(30 * 24 * time.Hour)
	mustWrite(t, e, "", delRange("c", "d"))
	c.Advance(time.Hour)
	mustWrite(t, e, "", delRange("g", "h"), delRange("l", "o"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if ran, err := e.Step(); err != nil || !ran {
			t.Fatalf("Step = %t, %v", ran, err)
		}
	}
	if e.versions.frozen != nil || e.versions.active.m.Last() != 0 {
		t.Fatal("the two flushes did not flush both memtables")
	}

	s := e.current()
	for _, w := range []struct {
		level int
		want  []string
	}{
		{0, []string{`["a", "c")`, `["d", "e\x00")`, `["zz", "zz\x00")`}},
		{3, []string{`["b", "c")`, `["f", "g")`, `["h", "k\x00")`}},
		{4, []string{`["h", "i\x00")`}},
		{6, []string{`["p", "z\x00")`}},
	} {
		if got := rangesOf(s, w.level); !slices.Equal(got, w.want) {
			t.Errorf("the slices of level %d are %v, want %v", w.level, got, w.want)
		}
	}
	if len(s.Runs(0)) != 2 {
		t.Errorf("level 0 has %d runs, want the run of F1 and the run of the first flush", len(s.Runs(0)))
	}
	for _, w := range []struct {
		name string
		file base.FileName
		want time.Time
	}{
		{"F1, which [c, d) hit", f1, t0},
		{"F3, which had an older time", f3, oldTime},
		{"F5, which [g, h) hit", f5, t0.Add(time.Hour)},
		{"F4, which no range hit", f4, time.Time{}},
	} {
		if got := fileOf(t, e, w.file).RangeDeleted; !got.Equal(w.want) {
			t.Errorf("the time of %s is %v, want %v", w.name, got, w.want)
		}
	}
	if _, ok := s.DataFile(f2); ok || onDisk(t, mem, f2) {
		t.Errorf("F2, whose slice [l, o) held whole, is in the state: %t, or on the disk", ok)
	}
	if _, ok := s.MergePosition(3).Key(); ok {
		t.Error("the merge position of level 3 at c, which [c, d) holds, did not go back to the start")
	}
	if k, ok := s.MergePosition(6).Key(); !ok || string(k) != "q" {
		t.Errorf("the merge position of level 6 at q is %q, %t, want q", k, ok)
	}
	want := map[string]string{"zz": "1"}
	for _, k := range "abdefhijkpqrstuvwxyz" {
		want[string(k)] = "v" + string(k)
	}
	mustContain(t, e, want, "c", "g", "l", "m", "n")
}

// TestADeleteMarkOfTheFlushNeedsASliceAfterTheRangeDeletions flushes a batch
// that deletes the range of every key and then deletes k, while level 6
// holds k. The flush removes the slice of level 6 first, so no slice holds k
// when it judges the delete mark, and it writes no data file.
func TestADeleteMarkOfTheFlushNeedsASliceAfterTheRangeDeletions(t *testing.T) {
	if err := marksAfterDeletions(t); err != nil {
		t.Fatal(err)
	}
}

// marksAfterDeletions runs the steps of the test of the delete marks of a
// flush with range deletions, and returns an error when the flush wrote a
// data file.
func marksAfterDeletions(t *testing.T) error {
	t.Helper()
	e := mustOpen(t, options(vfs.NewMem(), mergeFixed(), nil))
	layout(t, e, levelSpecs{6: {{file(val("k", "6"))}}})
	mustWrite(t, e, "", delRange("", ""), del("k"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if ran, err := e.Step(); err != nil || !ran {
		t.Fatalf("Step = %t, %v", ran, err)
	}
	s := e.current()
	for level := range manifest.NumLevels {
		if len(s.Runs(level)) != 0 {
			return fmt.Errorf("level %d has %d runs after the flush, want none", level, len(s.Runs(level)))
		}
	}
	return checkContents(e, map[string]string{}, "k")
}

// TestTheTimeOfARangeDeletionNeverGoesBack writes a delete of a range five
// hours after the start, flushes it, and opens the engine again with the
// clock back at the start. The time of the engine is the newest time of the
// manifest, so the next delete of a range takes that time, and not the time
// of the clock.
func TestTheTimeOfARangeDeletionNeverGoesBack(t *testing.T) {
	mem := vfs.NewMem()
	o := options(mem, testFixed(), nil)
	c := o.Clock.(*TestClock)
	e := mustOpen(t, o)
	mustWrite(t, e, "", set("a", "1"), set("b", "1"), set("c", "1"), set("d", "1"))
	mustFlush(t, e)
	c.Advance(5 * time.Hour)
	later := base.UptimeOrigin().Add(5 * time.Hour)
	mustWrite(t, e, "", delRange("b", "b\x00"))
	mustSteps(t, e)
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	c.Set(Start)
	e = mustOpen(t, o)
	if got := e.current().NewestTime(); !got.Equal(later) {
		t.Fatalf("the manifest has the newest time %v, want %v", got, later)
	}
	mustWrite(t, e, "", delRange("c", "c\x00"))
	mustSteps(t, e)
	name := runNames(e.current(), 0)[0]
	if got := fileOf(t, e, name).RangeDeleted; !got.Equal(later) {
		t.Fatalf("the data file has the time %v, want %v: the time of the engine went back with the clock", got, later)
	}
}

// TestAfterTheOpenAnOldTimeCountsFromTheOpen narrows a data file at the
// start, and opens the engine three days later. The time of the file counts
// as the time of the open minus RewriteStartAge, so the rewrite is due at
// once, and is not urgent until RewriteUrgentAge − RewriteStartAge later.
func TestAfterTheOpenAnOldTimeCountsFromTheOpen(t *testing.T) {
	mem := vfs.NewMem()
	f := testFixed()
	o := options(mem, f, nil)
	c := o.Clock.(*TestClock)
	e := mustOpen(t, o)
	mustWrite(t, e, "", set("a", "1"), set("b", "1"), set("c", "1"))
	mustFlush(t, e)
	mustWrite(t, e, "", delRange("b", "c"))
	mustSteps(t, e)
	name := runNames(e.current(), 0)[0]
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	// Opening on the same LiveTimeline preserves recorded uptime timestamps.
	// Opening on a foreign LiveTimeline unconditionally re-bases RangeDeleted,
	// Verified, and newest to localNow in a single manifest write.
	c.Advance(72 * time.Hour)
	o.Timeline = LiveTimeline{
		ID:  base.TimelineID{2},
		Now: func() time.Duration { return max(0, c.WallNow().Time().Sub(Start)) },
	}
	e = mustOpen(t, o)
	next := func() step { return nextStep(e.current(), false, e.tick(), false, &e.fixed) }
	if st := next(); st.kind != StepNone {
		t.Fatalf("after foreign re-base, the next step is %+v, want StepNone", st)
	}
	c.Advance(f.RewriteStartAge - time.Nanosecond)
	if st := next(); st.kind != StepNone {
		t.Fatalf("just before RewriteStartAge after re-base, the next step is %+v, want StepNone", st)
	}
	c.Advance(time.Nanosecond)
	if st := next(); st.kind != StepRewrite || st.row != RowRewrite || st.file != name {
		t.Fatalf("at RewriteStartAge after re-base, the next step is %+v, want RowRewrite of %s", st, name)
	}
	c.Advance(f.RewriteUrgentAge - f.RewriteStartAge - time.Nanosecond)
	if st := next(); st.row != RowRewrite {
		t.Fatalf("just before the urgent time, the next step is %+v, want the rewrite of RowRewrite", st)
	}
	c.Advance(time.Nanosecond)
	if st := next(); st.row != RowUrgent {
		t.Fatalf("at the urgent time, the next step is %+v, want the rewrite of RowUrgent", st)
	}
	mustSteps(t, e)
	mustContain(t, e, map[string]string{"a": "1", "c": "1"}, "b")
}

// runRewrite runs the rewrite of the data file of the name, as Step does
// after it chose it, and returns its error.
func runRewrite(e *Engine, name base.FileName) error {
	e.steps.lock()
	defer e.steps.unlock()
	if err := e.rewrite(e.current(), step{kind: StepRewrite, row: RowRewrite, file: name}); err != nil {
		return err
	}
	return e.checkRuns(true)
}

// TestARewriteWritesTheSlicesOfItsFileIntoTheirPlace rewrites a data file of
// level 3 with three slices, [a, c), [d, f), and [g, h\0), whose run also
// holds a data file in the hole [c, d). The new files hold only the items of
// the slices, end before the slice in the hole, and take the place of the
// file in its run, with no time. A delete mark stays when level 5 holds its
// key, and goes when no older place does. The file leaves the disk.
func TestARewriteWritesTheSlicesOfItsFileIntoItsPlace(t *testing.T) {
	mem := vfs.NewMem()
	e := mustOpen(t, options(mem, mergeFixed(), nil))
	n := layout(t, e, levelSpecs{
		3: {{
			fileSpec{
				items:  []base.Item{val("a", "3"), val("b", "3"), val("c", "deleted"), val("d", "3"), mark("e"), val("f", "deleted"), mark("g"), val("h", "3")},
				ranges: []base.Range{keyRange("a", "c"), keyRange("d", "f"), keyRange("g", "h\x00")},
			},
			file(val("c", "other"), val("cc", "other")),
		}},
		5: {{file(val("e", "5"))}},
	})
	name := n[3][0][0]
	if err := runRewrite(e, name); err != nil {
		t.Fatal(err)
	}
	s := e.current()
	if got, want := rangesOf(s, 3), []string{`["a", "b\x00")`, `["c", "cc\x00")`, `["d", "h\x00")`}; !slices.Equal(got, want) {
		t.Fatalf("the slices of level 3 are %v, want %v", got, want)
	}
	if got, want := itemsOfLevel(t, e, 3), []string{"a=3", "b=3", "c=other", "cc=other", "d=3", "e-", "h=3"}; !slices.Equal(got, want) {
		t.Fatalf("the items of level 3 are %v, want %v", got, want)
	}
	for _, f := range s.Runs(3)[0].Files() {
		if !f.RangeDeleted.IsZero() {
			t.Errorf("the data file %s of level 3 has the time %v after the rewrite", f.Name, f.RangeDeleted)
		}
	}
	if _, ok := s.DataFile(name); ok || onDisk(t, mem, name) {
		t.Errorf("the rewritten data file is in the state: %t, or on the disk", ok)
	}
	mustContain(t, e, map[string]string{"a": "3", "b": "3", "c": "other", "cc": "other", "d": "3", "h": "3"}, "e", "f", "g")
}

// TestARewriteOfARunOfLevelZeroKeepsTheDeleteMarkThatAnOlderRunNeeds is the
// named check of a mistake that a review of the design found. A key k is set
// and flushed, then deleted and flushed: two runs of level 0, and the newer
// one holds the delete mark of k. One batch deletes eight ranges in both
// files, none of them over k, so both files have nine slices, more than
// DataFileSlicesMax, and the rows of the order rewrite them. The older run
// holds k, so the rewrite of the newer run keeps the mark, and k stays
// deleted.
func TestARewriteOfARunOfLevelZeroKeepsTheDeleteMarkThatAnOlderRunNeeds(t *testing.T) {
	if err := rewriteLevelZero(t); err != nil {
		t.Fatal(err)
	}
}

// rewriteLevelZero runs the steps of the named check of the rewrite of a run
// of level 0, and returns an error when k comes back.
func rewriteLevelZero(t *testing.T) error {
	t.Helper()
	f := testFixed()
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	oldOps := []memtable.Op{set("a", "1"), set("k", "v"), set("z", "1")}
	newOps := []memtable.Op{del("k"), set("a", "2"), set("z", "2")}
	want := map[string]string{"a": "2", "z": "2"}
	for i := range f.DataFileSlicesMax + 1 {
		mk := fmt.Sprintf("m%d0", i)
		oldOps = append(oldOps, set(mk, "1"))
		newOps = append(newOps, set(mk, "2"))
		want[mk] = "2"
	}
	mustWrite(t, e, "", oldOps...)
	mustFlush(t, e)
	mustWrite(t, e, "", newOps...)
	mustFlush(t, e)
	if len(e.current().Runs(0)) != 2 {
		t.Fatalf("level 0 has %d runs, want 2", len(e.current().Runs(0)))
	}
	var holes []memtable.Op
	for i := range f.DataFileSlicesMax {
		holes = append(holes, delRange(fmt.Sprintf("m%d1", i), fmt.Sprintf("m%d9", i)))
	}
	mustWrite(t, e, "", holes...)
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	rewrites := 0
	for {
		cur, frozen, _, _ := e.versions.planSnapshot()
		st := nextStep(cur, frozen, e.tick(), false, &e.fixed)
		if st.kind == StepRewrite {
			if st.row != RowFileSlices {
				t.Fatalf("the rewrite was chosen by %s, want %s", st.row, RowFileSlices)
			}
			rewrites++
		}
		ran, err := e.Step()
		if err != nil {
			// The test-only build checks that a rewrite changes no read.
			return err
		}
		if !ran {
			break
		}
	}
	if rewrites != 2 {
		t.Fatalf("the steps rewrote %d data files, want both", rewrites)
	}
	v, found, err := e.Get([]byte("k"))
	if err != nil {
		return err
	}
	if found {
		return fmt.Errorf("after the rewrites, k has the value %q: the delete mark of the newer run is gone", v)
	}
	return checkContents(e, want, "k")
}

// TestASnapshotFromBeforeTheFlushOfADeleteOfARangeReadsTheRange opens a
// snapshot before a delete of a range and another one after it, and flushes
// the delete. The first snapshot reads the keys of the range, the second one
// does not, and both keep the data file that the range held whole on the
// disk until they close (SE-2). The file leaves the disk at the close of the
// last of them.
func TestASnapshotFromBeforeTheFlushOfADeleteOfARangeReadsTheRange(t *testing.T) {
	mem := vfs.NewMem()
	e := mustOpen(t, options(mem, testFixed(), nil))
	mustWrite(t, e, "", set("a", "1"), set("b", "1"))
	mustFlush(t, e)
	name := runNames(e.current(), 0)[0]
	before := mustView(t, e)
	mustWrite(t, e, "", delRange("a", "c"))
	after := mustView(t, e)
	mustFlush(t, e)
	if _, ok := e.current().DataFile(name); ok {
		t.Fatal("the data file that the range held whole is in the state after the flush")
	}
	mustContain(t, e, map[string]string{}, "a", "b")
	mustContain(t, before, map[string]string{"a": "1", "b": "1"})
	mustContain(t, after, map[string]string{}, "a", "b")
	if err := before.Close(); err != nil {
		t.Fatal(err)
	}
	if !onDisk(t, mem, name) {
		t.Fatal("the data file left the disk while a snapshot held it")
	}
	if err := after.Close(); err != nil {
		t.Fatal(err)
	}
	if onDisk(t, mem, name) {
		t.Fatal("the data file stayed on the disk after the close of the last snapshot that held it")
	}
}

// marker is in each key and each value of the deleted range of the test of
// SE-8: bytes that no other key, value, or part of a file holds by chance.
const marker = "\xa5\x5aMARKER\x5a\xa5"

// filesWith returns the paths of the files under the directory of the
// engine whose bytes hold marker, also in the temporary area.
func filesWith(t testing.TB, mem *vfs.Mem) []string {
	t.Helper()
	var out []string
	var walk func(p string)
	walk = func(p string) {
		names, err := mem.List(p)
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range names {
			full := path.Join(p, n)
			info, err := mem.Stat(full)
			if err != nil {
				t.Fatal(err)
			}
			if info.IsDir() {
				walk(full)
				continue
			}
			b, err := vfs.ReadFile(mem, full)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(b, []byte(marker)) {
				out = append(out, full)
			}
		}
	}
	walk(dir)
	return out
}

// TestNoFileHoldsTheBytesOfADeletedRangeAfterTheTime checks SE-8. Keys and
// values with marker bytes go into a data file with other keys, and into a
// data file of their own, and the merge position of a level is one of the
// keys. A delete of their range flushes: the file of their own leaves the
// disk when the step returns, and the other file is narrowed. With no other
// write, the clock advances: the file still holds the bytes just before
// RewriteStartAge, and after it, and up to the time that the specification
// allows, no file of the directory holds them.
func TestNoFileHoldsTheBytesOfADeletedRangeAfterTheTime(t *testing.T) {
	if err := deletedBytesLeave(t); err != nil {
		t.Fatal(err)
	}
}

// deletedBytesLeave runs the steps of the test of SE-8, and returns an error
// when a file holds the bytes of the deleted range after the time.
func deletedBytesLeave(t *testing.T) error {
	t.Helper()
	mem := vfs.NewMem()
	f := testFixed()
	f.DataFileSizeTarget = 64 << 10
	o := options(mem, f, nil)
	c := o.Clock.(*TestClock)
	e := mustOpen(t, o)
	key := func(i int) string { return fmt.Sprintf("m%s%02d", marker, i) }
	ops := []memtable.Op{set("a", "keep"), set("z", "keep")}
	for i := range 10 {
		ops = append(ops, set(key(i), "value "+marker))
	}
	mustWrite(t, e, "", ops...)
	mustFlush(t, e)
	ops = nil
	for i := range 10 {
		ops = append(ops, set(key(i), "newer value "+marker))
	}
	mustWrite(t, e, "", ops...)
	mustFlush(t, e)
	runs := e.current().Runs(0)
	if len(runs) != 2 || len(runs[0].Files()) != 1 || len(runs[1].Files()) != 1 {
		t.Fatal("the two flushes did not write one data file each")
	}
	whole := runs[1].Files()[0].Name
	setPosition(t, e, 3, key(3))
	if got := filesWith(t, mem); len(got) != 3 {
		t.Fatalf("the scan of the bytes found the marker in %q, want the two data files and the manifest", got)
	}

	// The delete waits in its memtable until the freeze. The flush stamps
	// the narrowed file with the time of the Write, so the rewrite comes
	// RewriteStartAge after the Write.
	start := c.WallNow().Time()
	mustWrite(t, e, "", delRange("m", "n"))
	c.Advance(30 * time.Minute)
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if ran, err := e.Step(); err != nil || !ran {
		t.Fatalf("Step = %t, %v", ran, err)
	}
	if onDisk(t, mem, whole) {
		t.Fatal("the data file that the range held whole stayed on the disk after the flush step")
	}
	if got := filesWith(t, mem); len(got) != 1 {
		return fmt.Errorf("after the flush, the files %q hold the marker, want only the narrowed data file", got)
	}
	c.Set(start.Add(f.RewriteStartAge - time.Nanosecond))
	if n := mustSteps(t, e); n != 0 || len(filesWith(t, mem)) != 1 {
		t.Fatalf("before RewriteStartAge, the engine ran %d steps, and the narrowed file is gone: %t", n, len(filesWith(t, mem)) == 0)
	}
	c.Set(start.Add(f.RewriteStartAge))
	if n := mustSteps(t, e); n != 1 {
		t.Fatalf("at RewriteStartAge, the engine ran %d steps, want the rewrite", n)
	}
	if got := filesWith(t, mem); len(got) > 0 {
		return fmt.Errorf("after the rewrite, the files %q hold the marker", got)
	}
	// The data directory keeps deleted data 24 hours at most.
	c.Set(start.Add(24 * time.Hour))
	mustSteps(t, e)
	if got := filesWith(t, mem); len(got) > 0 {
		return fmt.Errorf("24 hours after the delete of the range, the files %q hold the marker", got)
	}
	return checkContents(e, map[string]string{"a": "keep", "z": "keep"}, key(0))
}

func twoByteGroup(key []byte) int {
	return min(2, len(key))
}

func TestFlushDropsFileSpanningDisjointDeletedGroups(t *testing.T) {
	mem := vfs.NewMem()
	o := options(mem, testFixed(), nil)
	o.Group = twoByteGroup
	e := mustOpen(t, o)
	mustWrite(t, e, "",
		memtable.Set([]byte{0x01, 0x02, 'r'}, []byte("row")),
		memtable.Set([]byte{0x19, 0x02, 'm'}, []byte("map")),
		memtable.Set([]byte{0x2c, 0x02, 'c'}, []byte("cell")),
	)
	mustFlush(t, e)
	if len(e.current().Files()) != 1 {
		t.Fatalf("expected 1 flushed file, got %d", len(e.current().Files()))
	}
	name := e.current().Files()[0].Name
	mustWrite(t, e, "",
		memtable.DeleteRange(base.Range{Lower: []byte{0x01, 0x02}, Upper: base.UpperAt([]byte{0x01, 0x03})}),
		memtable.DeleteRange(base.Range{Lower: []byte{0x19, 0x02}, Upper: base.UpperAt([]byte{0x19, 0x03})}),
		memtable.DeleteRange(base.Range{Lower: []byte{0x2c, 0x02}, Upper: base.UpperAt([]byte{0x2c, 0x03})}),
	)
	mustFlush(t, e)
	if got := e.current().Files(); len(got) != 0 {
		t.Fatalf("after deleting all disjoint groups, state still holds %d files: %v", len(got), got)
	}
	if onDisk(t, mem, name) {
		t.Fatalf("data file %s stayed on disk after deleting all its groups", name)
	}
}

func TestFlushDropsEmptySlicesAndKeepsLiveKey(t *testing.T) {
	mem := vfs.NewMem()
	o := options(mem, testFixed(), nil)
	o.Group = twoByteGroup
	e := mustOpen(t, o)
	mustWrite(t, e, "",
		memtable.Set([]byte{0x01, 0x02, 'r'}, []byte("row")),
		memtable.Set([]byte{0x08, 0x01}, []byte("schema")),
		memtable.Set([]byte{0x15, 0x02, 'p'}, []byte("part")),
		memtable.Set([]byte{0x19, 0x02, 'm'}, []byte("map")),
		memtable.Set([]byte{0x2c, 0x02, 'c'}, []byte("cell")),
	)
	mustFlush(t, e)
	name := e.current().Files()[0].Name
	mustWrite(t, e, "",
		memtable.DeleteRange(base.Range{Lower: []byte{0x01, 0x02}, Upper: base.UpperAt([]byte{0x01, 0x03})}),
		memtable.DeleteRange(base.Range{Lower: []byte{0x15, 0x02}, Upper: base.UpperAt([]byte{0x15, 0x03})}),
		memtable.DeleteRange(base.Range{Lower: []byte{0x19, 0x02}, Upper: base.UpperAt([]byte{0x19, 0x03})}),
		memtable.DeleteRange(base.Range{Lower: []byte{0x2c, 0x02}, Upper: base.UpperAt([]byte{0x2c, 0x03})}),
	)
	mustFlush(t, e)
	runs := e.current().Runs(0)
	if len(runs) != 1 || len(runs[0].Slices()) != 1 {
		t.Fatalf("expected 1 run with 1 surviving slice, got %v", rangesOf(e.current(), 0))
	}
	df := fileOf(t, e, name)
	if df.RangeDeleted.IsZero() {
		t.Fatal("expected RangeDeleted to be stamped on narrowed file")
	}
	if len(df.KeyRanges) != 1 || !df.KeyRanges[0].Contains([]byte{0x08, 0x01}) {
		t.Fatalf("unexpected surviving KeyRanges: %+v", df.KeyRanges)
	}
	// Deleting the remaining live group removes the file immediately.
	mustWrite(t, e, "",
		memtable.DeleteRange(base.Range{Lower: []byte{0x08, 0x01}, Upper: base.UpperAt([]byte{0x08, 0x02})}),
	)
	mustFlush(t, e)
	if got := e.current().Files(); len(got) != 0 || onDisk(t, mem, name) {
		t.Fatalf("expected file %s removed after deleting last live group, files=%v", name, got)
	}
}

func TestFlushIgnoresRangeDeletionInEmptyGap(t *testing.T) {
	mem := vfs.NewMem()
	e := mustOpen(t, options(mem, testFixed(), nil))
	mustWrite(t, e, "", set("a", "1"), set("z", "2"))
	mustFlush(t, e)
	name := e.current().Files()[0].Name
	setFileHidden(t, e, 0, 0, name, opt.Some(uint64(123)))
	mustWrite(t, e, "", delRange("m", "n"))
	mustFlush(t, e)
	if got := rangesOf(e.current(), 0); !slices.Equal(got, []string{`["a", "z\x00")`}) {
		t.Fatalf("expected slice to stay unsplit across empty gap, got %v", got)
	}
	df := fileOf(t, e, name)
	if !df.RangeDeleted.IsZero() {
		t.Fatalf("expected RangeDeleted to stay zero, got %v", df.RangeDeleted)
	}
	if h, ok := df.Hidden.Get(); !ok || h != 123 {
		t.Fatalf("expected Hidden=123 preserved, got (%d, %t)", h, ok)
	}
}

func TestKeyRangesCoalesceAndBoundLongKeys(t *testing.T) {
	mem := vfs.NewMem()
	o := options(mem, testFixed(), nil)
	o.Group = twoByteGroup
	e := mustOpen(t, o)
	var ops []memtable.Op
	for i := range manifest.MaxDataFileKeyRanges + 20 {
		ops = append(ops, memtable.Set([]byte{0x01, byte(i + 1), 'x'}, []byte("v")))
	}
	longKey := append([]byte{0x2c, 0x02}, bytes.Repeat([]byte{'a'}, 200)...)
	allFF := append([]byte{0x2c, 0x03}, bytes.Repeat([]byte{0xff}, 200)...)
	ops = append(ops, memtable.Set(longKey, []byte("long")), memtable.Set(allFF, []byte("ff")))
	mustWrite(t, e, "", ops...)
	mustFlush(t, e)
	df := e.current().Runs(0)[0].Files()[0]
	if len(df.KeyRanges) == 0 || len(df.KeyRanges) > manifest.MaxDataFileKeyRanges {
		t.Fatalf("KeyRanges len = %d, want 1..%d", len(df.KeyRanges), manifest.MaxDataFileKeyRanges)
	}
	// Long delete bounds must narrow cleanly without violating MaxDataFileKeyRangeBound.
	longCut := append([]byte{0x2c, 0x02}, bytes.Repeat([]byte{'a'}, 180)...)
	mustWrite(t, e, "", memtable.DeleteRange(base.Range{Lower: longCut, Upper: base.UpperAt([]byte{0x2c, 0x03})}))
	mustFlush(t, e)
	if v, ok, err := e.Get(allFF); err != nil || !ok || string(v) != "ff" {
		t.Fatalf("Get(allFF) = (%q, %t, %v), want (\"ff\", true, nil)", v, ok, err)
	}
	if _, ok, err := e.Get(longKey); err != nil || ok {
		t.Fatalf("Get(longKey) = (%t, %v), want deleted", ok, err)
	}
	// Deleting all remaining groups removes the file cleanly.
	mustWrite(t, e, "",
		memtable.DeleteRange(base.Range{Lower: []byte{0x01, 0x00}, Upper: base.UpperAt([]byte{0x02, 0x00})}),
		memtable.DeleteRange(base.Range{Lower: []byte{0x2c, 0x02}, Upper: base.UpperAt([]byte{0x2c, 0x04})}),
	)
	mustFlush(t, e)
	if got := e.current().Files(); len(got) != 0 {
		t.Fatalf("expected all files removed after deleting coalesced and long-key groups, got %v", got)
	}
}

func TestFlushIgnoresRangeDeletionInCoalescedGapBetweenSlices(t *testing.T) {
	mem := vfs.NewMem()
	e := mustOpen(t, options(mem, testFixed(), nil))
	// Build a run where f1's KeyRanges coalesced across [b, y) while its active
	// slices only cover [a, b) and [y, z\0), and f2 holds [m, n) so the run
	// enters narrowRun's per-file loop. Deleting [m, n) must drop f2 without
	// marking f1.
	n := layout(t, e, levelSpecs{
		6: {{
			fileSpec{items: []base.Item{val("a", "1"), val("z", "2")}, ranges: []base.Range{keyRange("a", "b"), keyRange("y", "z\x00")}},
			file(val("m", "3")),
		}},
	})
	name := n[6][0][0]
	testStep(t, e, nil, func(b *manifest.Builder, cur *manifest.State) {
		r := cur.Runs(6)[0]
		files := slices.Clone(r.Files())
		for i := range files {
			if files[i].Name == name {
				files[i].RangeDeleted = time.Time{}
				files[i].KeyRanges = []base.Range{keyRange("a", "z\x00")}
			}
		}
		nr, err := manifest.NewRun(slices.Clone(r.Slices()), files)
		if err != nil {
			t.Fatal(err)
		}
		b.SetRuns(6, []*manifest.Run{nr})
	})
	mustWrite(t, e, "", delRange("m", "n"))
	mustFlush(t, e)
	if df := fileOf(t, e, name); !df.RangeDeleted.IsZero() {
		t.Fatalf("expected RangeDeleted to stay zero for deletion in gap between slices, got %v", df.RangeDeleted)
	}
}

func TestAllFFLongKeySurvivesAdjacentRangeDeletion(t *testing.T) {
	mem := vfs.NewMem()
	o := options(mem, testFixed(), nil)
	o.Group = twoByteGroup
	e := mustOpen(t, o)
	allFF := bytes.Repeat([]byte{0xff}, manifest.MaxDataFileKeyRangeBound+8)
	before := bytes.Repeat([]byte{0xff}, manifest.MaxDataFileKeyRangeBound+1)
	mustWrite(t, e, "",
		memtable.Set([]byte("a"), []byte("drop")),
		memtable.Set(allFF, []byte("keep")),
	)
	mustFlush(t, e)
	df := e.current().Runs(0)[0].Files()[0]
	last := df.KeyRanges[len(df.KeyRanges)-1]
	if !last.Upper.IsNone() {
		t.Fatalf("all-0xff key range upper = %v, want NoUpper", last.Upper)
	}
	mustWrite(t, e, "",
		memtable.DeleteRange(base.Range{Lower: []byte("a"), Upper: base.UpperAt(before)}),
	)
	mustFlush(t, e)
	if v, ok, err := e.Get(allFF); err != nil || !ok || string(v) != "keep" {
		t.Fatalf("Get(allFF) = (%q, %t, %v), want (\"keep\", true, nil)", v, ok, err)
	}
}

func TestKeyRangesCoalesceKeepsDistantTagsSeparate(t *testing.T) {
	mem := vfs.NewMem()
	f := testFixed()
	f.DataFileSizeTarget = 64 << 10
	o := options(mem, f, nil)
	o.Group = twoByteGroup
	e := mustOpen(t, o)
	ops := []memtable.Op{
		memtable.Set([]byte{0x01, 0x01, 'a'}, []byte("low")),
	}
	for i := range manifest.MaxDataFileKeyRanges + 3 {
		ops = append(ops, memtable.Set([]byte{0x2c, byte(i + 1), 'a'}, []byte("mid")))
	}
	ops = append(ops, memtable.Set([]byte{0x30, 0x01, 'a'}, []byte("high")))
	mustWrite(t, e, "", ops...)
	mustFlush(t, e)
	if files := e.current().Runs(0)[0].Files(); len(files) != 1 {
		t.Fatalf("expected 1 flushed data file, got %d", len(files))
	}
	df := e.current().Runs(0)[0].Files()[0]
	if len(df.KeyRanges) != manifest.MaxDataFileKeyRanges {
		t.Fatalf("KeyRanges len = %d, want %d", len(df.KeyRanges), manifest.MaxDataFileKeyRanges)
	}
	if df.KeyRanges[0].Upper.After([]byte{0x02}) {
		t.Fatalf("first key range merged across distant tag: %+v", df.KeyRanges[0])
	}
	if bytes.Compare(df.KeyRanges[1].Lower, []byte{0x2c}) < 0 {
		t.Fatalf("second key range started before 0x2c: %+v", df.KeyRanges[1])
	}
	last := df.KeyRanges[len(df.KeyRanges)-1]
	if bytes.Compare(last.Lower, []byte{0x30}) < 0 {
		t.Fatalf("last key range merged across distant tag: %+v", last)
	}
	prev := df.KeyRanges[len(df.KeyRanges)-2]
	if prev.Upper.After([]byte{0x30}) {
		t.Fatalf("penultimate key range reached into 0x30: %+v", prev)
	}
}

func TestFlushDoesNotSplitSliceAtEmptyGapAlongsideLiveHit(t *testing.T) {
	mem := vfs.NewMem()
	o := options(mem, testFixed(), nil)
	o.Group = twoByteGroup
	e := mustOpen(t, o)
	mustWrite(t, e, "",
		memtable.Set([]byte{0x01, 0x02, 'r'}, []byte("row")),
		memtable.Set([]byte{0x08, 0x01}, []byte("schema")),
		memtable.Set([]byte{0x18, 0x02, 'a'}, []byte("c1")),
		memtable.Set([]byte{0x18, 0x02, 'b'}, []byte("c2")),
		memtable.Set([]byte{0x19, 0x02, 'm'}, []byte("map")),
	)
	mustFlush(t, e)

	// Delete two empty gaps (0x05/0x02 between 0x01/0x02 and 0x08/0x01, and
	// 0x18/0x04 between 0x18/0x02 and 0x19/0x02) in the same memtable as a
	// live key deletion (0x18/0x02/'a'). Only the live hit may split the slice.
	mustWrite(t, e, "",
		memtable.DeleteRange(base.Range{Lower: []byte{0x05, 0x02}, Upper: base.UpperAt([]byte{0x05, 0x03})}),
		memtable.DeleteRange(base.Range{Lower: []byte{0x18, 0x02, 'a'}, Upper: base.UpperAt([]byte{0x18, 0x02, 'b'})}),
		memtable.DeleteRange(base.Range{Lower: []byte{0x18, 0x04}, Upper: base.UpperAt([]byte{0x18, 0x05})}),
	)
	mustFlush(t, e)

	ss := e.current().Runs(0)[0].Slices()
	if len(ss) != 2 {
		t.Fatalf("expected 2 slices (split only at live hit 0x18/0x02/'a'), got %d: %v", len(ss), rangesOf(e.current(), 0))
	}
	wantLower0 := []byte{0x01, 0x02, 'r'}
	wantUpper0 := []byte{0x18, 0x02, 'a'}
	wantLower1 := []byte{0x18, 0x02, 'b'}
	wantUpper1 := []byte{0x19, 0x02, 'm', 0x00}
	if u0, ok := ss[0].Range.Upper.Key(); !ok || !bytes.Equal(ss[0].Range.Lower, wantLower0) || !bytes.Equal(u0, wantUpper0) {
		t.Fatalf("slice[0] = [%x, %v), want [%x, %x)", ss[0].Range.Lower, ss[0].Range.Upper, wantLower0, wantUpper0)
	}
	if u1, ok := ss[1].Range.Upper.Key(); !ok || !bytes.Equal(ss[1].Range.Lower, wantLower1) || !bytes.Equal(u1, wantUpper1) {
		t.Fatalf("slice[1] = [%x, %v), want [%x, %x)", ss[1].Range.Lower, ss[1].Range.Upper, wantLower1, wantUpper1)
	}
	for _, tc := range []struct {
		key  []byte
		want string
	}{
		{[]byte{0x01, 0x02, 'r'}, "row"},
		{[]byte{0x08, 0x01}, "schema"},
		{[]byte{0x18, 0x02, 'b'}, "c2"},
		{[]byte{0x19, 0x02, 'm'}, "map"},
	} {
		if v, ok, err := e.Get(tc.key); err != nil || !ok || string(v) != tc.want {
			t.Fatalf("Get(%x) = (%q, %t, %v), want (%q, true, nil)", tc.key, v, ok, err, tc.want)
		}
	}
	if _, ok, err := e.Get([]byte{0x18, 0x02, 'a'}); err != nil || ok {
		t.Fatalf("Get(0x180261) = (%t, %v), want deleted", ok, err)
	}
}
