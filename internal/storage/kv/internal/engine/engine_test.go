package engine

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

func TestAWriteIsReadByTheLaterSnapshotsOnly(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	mustWrite(t, e, "r1", set("a", "1"), set("b", "2"))
	before := mustView(t, e)
	mustWrite(t, e, "r2", set("a", "3"), del("b"), set("c", ""))
	mustContain(t, before, map[string]string{"a": "1", "b": "2"}, "c")
	mustContain(t, e, map[string]string{"a": "3", "c": ""}, "b")
	if rec, err := before.Applied(); err != nil || string(rec) != "r1" {
		t.Fatalf("the snapshot has the applied record %q, %v, want r1", rec, err)
	}
	mustFlush(t, e)
	mustContain(t, before, map[string]string{"a": "1", "b": "2"}, "c")
	mustContain(t, e, map[string]string{"a": "3", "c": ""}, "b")
}

func TestAnEmptyValueIsAValue(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	mustWrite(t, e, "", set("a", ""))
	for _, flush := range []bool{false, true} {
		if flush {
			mustFlush(t, e)
		}
		v, found, err := e.Get([]byte("a"))
		if err != nil || !found || v == nil || len(v) != 0 {
			t.Fatalf("a get of a key with the empty value gave %q (nil: %t), %t, %v, want an empty value that is not nil", v, v == nil, found, err)
		}
	}
}

func TestAFullMemtableIsFrozenBeforeTheNextBatch(t *testing.T) {
	f := testFixed()
	f.MemtableSize = 8 << 10
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	n := 0
	for !e.versions.active.m.Full() {
		mustWrite(t, e, "", set(fmt.Sprintf("k%04d", n), "value"))
		n++
	}
	if e.versions.frozen != nil {
		t.Fatal("a memtable froze before it was full")
	}
	full := e.versions.active
	mustWrite(t, e, "", set("next", "v"))
	if e.versions.frozen != full || !full.m.Frozen() || e.versions.active.m.Last() != uint64(n+1) {
		t.Fatalf("after a Write on a full memtable, the frozen memtable is the full one: %t, and the active one has the batch %d, want %d", e.versions.frozen == full, e.versions.active.m.Last(), n+1)
	}
}

func TestFreezeWaitsForNothingAndFreezesAfterTheFlushThatWaits(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	if err := e.Freeze(); err != nil || e.versions.frozen != nil {
		t.Fatalf("Freeze of an empty memtable = %v, and froze it: %t", err, e.versions.frozen != nil)
	}
	mustWrite(t, e, "r1", set("a", "1"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	first := e.versions.frozen
	mustWrite(t, e, "r2", set("b", "2"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if e.versions.frozen != first || e.versions.active.m.Last() != 2 {
		t.Fatal("a Freeze while a memtable waits for its flush did not wait for that flush")
	}
	mustWrite(t, e, "r3", set("c", "3"))
	if ran, err := e.Step(); !ran || err != nil {
		t.Fatalf("Step = %t, %v", ran, err)
	}
	// The flush of the first memtable froze the active one in its switch.
	if e.versions.frozen == nil || e.versions.frozen.m.Last() != 3 || e.versions.active.m.Last() != 0 {
		t.Fatal("the end of the flush did not freeze the memtable for which a Freeze waited")
	}
	if rec, _ := e.DurableApplied(); string(rec) != "r1" {
		t.Fatalf("after the first flush, the durable applied record is %q, want r1", rec)
	}
	if n := mustSteps(t, e); n != 1 {
		t.Fatalf("%d more steps ran, want 1", n)
	}
	if rec, _ := e.DurableApplied(); string(rec) != "r3" {
		t.Fatalf("after the second flush, the durable applied record is %q, want r3", rec)
	}
}

func TestFlushReturnsAtOnceWhenEachBatchIsDurable(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, e, "r1", set("a", "1"))
	mustFlush(t, e)
	gen := e.versions.state.Generation()
	if err := e.Flush(); err != nil || e.versions.frozen != nil || e.versions.state.Generation() != gen {
		t.Fatalf("Flush with each batch durable = %v, froze a memtable: %t, and moved the generation from %d to %d", err, e.versions.frozen != nil, gen, e.versions.state.Generation())
	}
}

func TestAppliedCountsTheBatchesInTheMemtables(t *testing.T) {
	mem := vfs.NewMem()
	e := mustOpen(t, options(mem, testFixed(), nil))
	check := func(applied, durable string) {
		t.Helper()
		a, err := e.Applied()
		if err != nil {
			t.Fatal(err)
		}
		d, err := e.DurableApplied()
		if err != nil {
			t.Fatal(err)
		}
		if string(a) != applied || string(d) != durable || (applied == "") != (a == nil) || (durable == "") != (d == nil) {
			t.Fatalf("Applied = %q and DurableApplied = %q, want %q and %q", a, d, applied, durable)
		}
	}
	check("", "")
	mustWrite(t, e, "r1", set("a", "1"))
	mustWrite(t, e, "", set("b", "2"))
	check("r1", "")
	mustFlush(t, e)
	check("r1", "r1")
	// A memtable whose batches have no record keeps the record of the state
	// before it.
	mustWrite(t, e, "", set("c", "3"))
	mustFlush(t, e)
	check("r1", "r1")
	mustWrite(t, e, "r2")
	mustWrite(t, e, "", set("d", "4"))
	check("r2", "r1")
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e = mustOpen(t, options(mem, testFixed(), nil))
	check("r2", "r2")
	mustContain(t, e, map[string]string{"a": "1", "b": "2", "c": "3", "d": "4"})
}

func TestAMemtableWithNoKeyWritesOnlyTheManifest(t *testing.T) {
	mem := vfs.NewMem()
	e := mustOpen(t, options(mem, testFixed(), nil))
	mustWrite(t, e, "r1")
	gen := e.versions.state.Generation()
	mustFlush(t, e)
	if e.versions.state.Generation() != gen+1 || len(e.versions.state.Runs(0)) != 0 || len(dataFiles(t, mem)) != 0 {
		t.Fatalf("the flush of a memtable with no key moved the generation from %d to %d, and left %d runs and the data files %v, want one generation, no run, and no file", gen, e.versions.state.Generation(), len(e.versions.state.Runs(0)), dataFiles(t, mem))
	}
	if rec, _ := e.DurableApplied(); string(rec) != "r1" {
		t.Fatalf("the durable applied record is %q, want r1", rec)
	}
}

func TestADeleteMarkIsWrittenOnlyWhenAnOlderSliceHoldsItsKey(t *testing.T) {
	mem := vfs.NewMem()
	e := mustOpen(t, options(mem, testFixed(), nil))
	mustWrite(t, e, "", set("b", "1"), set("d", "2"))
	mustFlush(t, e)
	// The slice of the first run holds the keys from "b" up to "d\x00": it
	// holds "c", which has no value, and not "a" or "e".
	mustWrite(t, e, "", del("a"), del("c"), del("d"), del("e"))
	mustFlush(t, e)
	runs := e.versions.state.Runs(0)
	if len(runs) != 2 {
		t.Fatalf("level 0 has %d runs, want 2", len(runs))
	}
	got := items(t, e, runs[1].Files()[0].Name)
	var keys []string
	for _, it := range got {
		if it.Kind != base.KindDelete {
			t.Fatalf("the second run holds %v, want only delete marks", it)
		}
		keys = append(keys, string(it.Key))
	}
	if !slices.Equal(keys, []string{"c", "d"}) || runs[1].Files()[0].DeleteMarks != 2 {
		t.Fatalf("the second run holds the delete marks of %q, want those of c and d", keys)
	}
	// A memtable with only marks that nothing needs writes no data file.
	mustWrite(t, e, "", del("a"), del("z"))
	mustFlush(t, e)
	if len(e.versions.state.Runs(0)) != 2 || len(dataFiles(t, mem)) != 2 {
		t.Fatalf("the flush of marks that no slice needs left %d runs and %d data files, want 2 and 2", len(e.versions.state.Runs(0)), len(dataFiles(t, mem)))
	}
	mustContain(t, e, map[string]string{"b": "1"}, "a", "c", "d", "e", "z")
}

func TestTheFlushCutsTheDataFilesAtTheTarget(t *testing.T) {
	f := testFixed()
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	want := map[string]string{}
	var ops []memtable.Op
	for i := range 200 {
		k, v := fmt.Sprintf("key%04d", i), fmt.Sprintf("value of %d", i)
		ops = append(ops, set(k, v))
		want[k] = v
	}
	mustWrite(t, e, "", ops...)
	mustFlush(t, e)
	runs := e.versions.state.Runs(0)
	if len(runs) != 1 {
		t.Fatalf("one flush made %d runs, want 1", len(runs))
	}
	slices := runs[0].Slices()
	if len(slices) < 3 {
		t.Fatalf("the flush of about %d bytes made %d data files, want 3 or more with a target of %d", 200*20, len(slices), f.DataFileSizeTarget)
	}
	for i, s := range slices {
		file, _ := runs[0].File(s.File)
		got := items(t, e, s.File)
		if wantRange := base.RangeOf(got[0].Key, got[len(got)-1].Key); !bytes.Equal(s.Range.Lower, wantRange.Lower) || base.CompareUpper(s.Range.Upper, wantRange.Upper) != 0 {
			t.Errorf("the slice %d has the range %v, want the range %v of its keys", i, s.Range, wantRange)
		}
		last := i == len(slices)-1
		if !last && int64(file.Size) < f.DataFileSizeTarget {
			t.Errorf("the data file %d of %d bytes is smaller than the target %d, and is not the last", i, file.Size, f.DataFileSizeTarget)
		}
		// A file ends at the first item at which it reached the target, so
		// it is not much larger than the target: one item and the parts
		// after the data blocks.
		if int64(file.Size) > 2*f.DataFileSizeTarget {
			t.Errorf("the data file %d has %d bytes, more than twice the target %d", i, file.Size, f.DataFileSizeTarget)
		}
	}
	mustContain(t, e, want)
}

func TestTheFilesOfOneFlushAreANewRunOfLevelZero(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	want := map[string]string{}
	for round := range 4 {
		var ops []memtable.Op
		for i := range 40 {
			k, v := fmt.Sprintf("k%03d", (i*7+round*13)%60), fmt.Sprintf("v%d.%d", round, i)
			ops = append(ops, set(k, v))
			want[k] = v
		}
		mustWrite(t, e, "", ops...)
		mustFlush(t, e)
		if got := len(e.versions.state.Runs(0)); got != round+1 {
			t.Fatalf("after %d flushes, level 0 has %d runs", round+1, got)
		}
		for level := 1; level < manifest.NumLevels; level++ {
			if len(e.versions.state.Runs(level)) != 0 {
				t.Fatalf("a flush wrote into level %d", level)
			}
		}
		mustContain(t, e, want)
	}
}

func TestReadsFindTheNewestPlace(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	want := map[string]string{}
	write := func(ops ...memtable.Op) {
		mustWrite(t, e, "", ops...)
		for _, op := range ops {
			if op.Kind == memtable.OpSet {
				want[string(op.Key)] = string(op.Value)
			} else {
				delete(want, string(op.Key))
			}
		}
	}
	write(set("a", "run1"), set("b", "run1"), set("c", "run1"), set("d", "run1"))
	mustFlush(t, e)
	write(set("a", "run2"), del("b"), set("e", "run2"))
	mustFlush(t, e)
	write(set("b", "frozen"), del("c"), set("f", "frozen"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	write(set("a", "active"), del("f"), set("g", "active"))
	snap := mustView(t, e)
	if len(snap.mems) != 2 || len(snap.state.Runs(0)) != 2 {
		t.Fatalf("the snapshot holds %d memtables and %d runs, want 2 and 2", len(snap.mems), len(snap.state.Runs(0)))
	}
	mustContain(t, snap, want, "c", "f", "zz")
	// A walk of a part of the keys, and a walk of a range with no key.
	var got []string
	if err := snap.Scan(base.Range{Lower: []byte("b"), Upper: base.UpperAt([]byte("e"))}, func(k, v []byte) error {
		got = append(got, string(k)+"="+string(v))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"b=frozen", "d=run1"}) {
		t.Fatalf("the walk of [b, e) gave %q", got)
	}
	if err := snap.Scan(base.Range{Lower: []byte("x"), Upper: base.UpperAt([]byte("b"))}, func(k, _ []byte) error {
		return fmt.Errorf("the walk of an empty range gave %q", k)
	}); err != nil {
		t.Fatal(err)
	}
	stop := errors.New("stop")
	n := 0
	if err := snap.Scan(all, func([]byte, []byte) error { n++; return stop }); !errors.Is(err, stop) || n != 1 {
		t.Fatalf("a walk whose function failed = %v after %d calls, want the error after 1", err, n)
	}
}

func TestAWalkOfOneSourceReadsThatSource(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	want := map[string]string{}
	var ops []memtable.Op
	for i := range 100 {
		k := fmt.Sprintf("k%03d", i)
		ops = append(ops, set(k, k))
		want[k] = k
	}
	mustWrite(t, e, "", ops...)
	mustFlush(t, e)
	// Only the run has keys; the memtables are empty.
	mustContain(t, e, want)
	mustWrite(t, e, "", set("k050", "new"), del("k051"))
	want["k050"] = "new"
	delete(want, "k051")
	mustContain(t, e, want)
	// Only the memtable has keys in the range.
	mustWrite(t, e, "", set("z1", "new"))
	var got []string
	if err := e.Scan(base.Range{Lower: []byte("z"), Upper: base.NoUpper()}, func(k, _ []byte) error {
		got = append(got, string(k))
		return nil
	}); err != nil || !slices.Equal(got, []string{"z1"}) {
		t.Fatalf("the walk of [z, ...) gave %q, %v", got, err)
	}
}

func TestAfterCloseEachCallReturnsErrClosed(t *testing.T) {
	mem := vfs.NewMem()
	e := mustOpen(t, options(mem, testFixed(), nil))
	mustWrite(t, e, "r1", set("a", "1"))
	snap, err := e.View()
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	calls := map[string]error{
		"Write":          e.Write([]memtable.Op{set("b", "2")}, nil, nil),
		"Freeze":         e.Freeze(),
		"Flush":          e.Flush(),
		"Close":          e.Close(),
		"snapshot Close": snap.Close(),
	}
	_, calls["Step"] = e.Step()
	_, calls["View"] = e.View()
	_, calls["Applied"] = e.Applied()
	_, calls["DurableApplied"] = e.DurableApplied()
	_, _, calls["Get"] = e.Get([]byte("a"))
	calls["Scan"] = e.Scan(all, func([]byte, []byte) error { return nil })
	_, _, calls["snapshot Get"] = snap.Get([]byte("a"))
	calls["snapshot Scan"] = snap.Scan(all, func([]byte, []byte) error { return nil })
	_, calls["snapshot Applied"] = snap.Applied()
	for name, err := range calls {
		if !errors.Is(err, ErrClosed) {
			t.Errorf("%s after Close = %v, want %v", name, err, ErrClosed)
		}
	}
	// Close flushed the batch.
	e = mustOpen(t, options(mem, testFixed(), nil))
	mustContain(t, e, map[string]string{"a": "1"})
}

func TestCloseFlushesBothMemtables(t *testing.T) {
	mem := vfs.NewMem()
	e := mustOpen(t, options(mem, testFixed(), nil))
	mustWrite(t, e, "r1", set("a", "1"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, e, "r2", set("b", "2"))
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e = mustOpen(t, options(mem, testFixed(), nil))
	mustContain(t, e, map[string]string{"a": "1", "b": "2"})
	if rec, _ := e.DurableApplied(); string(rec) != "r2" {
		t.Fatalf("after the reopen, the applied record is %q, want r2", rec)
	}
	if len(e.versions.state.Runs(0)) != 2 {
		t.Fatalf("Close made %d runs, want one for each memtable", len(e.versions.state.Runs(0)))
	}
}

func TestASnapshotCloseIsOnce(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	snap, err := e.View()
	if err != nil {
		t.Fatal(err)
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if err := snap.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("a second Close = %v, want %v", err, ErrClosed)
	}
	if _, _, err := snap.Get([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after Close = %v, want %v", err, ErrClosed)
	}
}

func TestOpenNeedsAGroupFunction(t *testing.T) {
	o := options(vfs.NewMem(), testFixed(), nil)
	o.Group = nil
	if _, err := Open(o); err == nil {
		t.Fatal("Open with no group function passed")
	}
}

func freshStepBytesMax(e *Engine) int64 {
	e.versions.mu.Lock()
	cur := e.versions.state
	active, frozen := e.versions.active, e.versions.frozen
	e.versions.mu.Unlock()
	b := boundsOfState(cur, &e.fixed)
	want := max(b.level0, b.pushDown, b.rewrite)
	for _, m := range []*mem{active, frozen} {
		if m != nil {
			want = max(want, boundOf(&e.fixed, boundInput{raw: m.m.RawBytes(), items: m.m.Writes()}, 0))
		}
	}
	return want
}

func TestStepBytesMaxMatchesFreshRecomputation(t *testing.T) {
	f := testFixed()
	f.Level0MergeRuns = 4
	f.Level0RunsMax = 8
	e := mustOpen(t, options(vfs.NewMem(), f, nil))

	initial := e.StepBytesMax()
	if want := freshStepBytesMax(e); initial != want {
		t.Fatalf("initial StepBytesMax = %d, want %d", initial, want)
	}

	// Memtable growth updates StepBytesMax immediately via finishInsert.
	var ops []memtable.Op
	for i := range 60 {
		ops = append(ops, set(fmt.Sprintf("k%03d", i), "01234567890123456789"))
	}
	mustWrite(t, e, "", ops...)
	afterMemWrite := e.StepBytesMax()
	if want := freshStepBytesMax(e); afterMemWrite != want || afterMemWrite <= initial {
		t.Fatalf("after memtable write StepBytesMax = %d (initial %d), want %d", afterMemWrite, initial, want)
	}

	// Flush multiple overlapping L0 runs and step manually so a non-flush
	// merge (swapState) deduplicates keys and changes boundsOfState(state, fixed).
	nonFlushChanged := false
	for range 6 {
		mustWrite(t, e, "", ops...)
		if got, want := e.StepBytesMax(), freshStepBytesMax(e); got != want {
			t.Fatalf("after write StepBytesMax = %d, want %d", got, want)
		}
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		for {
			e.versions.mu.Lock()
			hadFrozen := e.versions.frozen != nil
			e.versions.mu.Unlock()
			before := e.StepBytesMax()
			ran, err := e.Step()
			if err != nil {
				t.Fatal(err)
			}
			if !ran {
				break
			}
			got, want := e.StepBytesMax(), freshStepBytesMax(e)
			if got != want {
				t.Fatalf("after Step (hadFrozen=%t) StepBytesMax = %d, want %d", hadFrozen, got, want)
			}
			if !hadFrozen && got != before {
				nonFlushChanged = true
			}
		}
	}
	if !nonFlushChanged {
		t.Fatal("expected at least one non-flush Step (swapState) to change StepBytesMax")
	}
}
