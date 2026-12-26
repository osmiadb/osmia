package engine

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

func denseProductFixed(target int64) base.Fixed {
	f := base.LoadFixed(0)
	f.MemtableSize = 1 << 30
	f.DataFileSizeTarget = target
	f.Level0RunsMax = 4
	f.Level0MergeRuns = 2
	return f
}

func setFileHidden(t *testing.T, e *Engine, level, runIdx int, name base.FileName, h opt.Val[uint64]) {
	t.Helper()
	testStep(t, e, nil, func(b *manifest.Builder, cur *manifest.State) {
		runs := slices.Clone(cur.Runs(level))
		r := runs[runIdx]
		fs := slices.Clone(r.Files())
		for i := range fs {
			if fs[i].Name == name {
				fs[i].Hidden = h
			}
		}
		nr, err := manifest.NewRun(slices.Clone(r.Slices()), fs)
		if err != nil {
			t.Fatal(err)
		}
		runs[runIdx] = nr
		b.SetRuns(level, runs)
	})
}

func TestAtLeastHalfAndCompareRatio(t *testing.T) {
	if atLeastHalf(0, 0) {
		t.Fatal("atLeastHalf(0, 0) = true, want false")
	}
	for _, tc := range []struct {
		a, b uint64
		want bool
	}{
		{0, 1, false},
		{49, 100, false},
		{50, 100, true},
		{50, 101, false},
		{51, 101, true},
		{1<<63 - 1, math.MaxUint64, false},
		{1 << 63, math.MaxUint64, true},
		{math.MaxUint64, math.MaxUint64, true},
	} {
		if got := atLeastHalf(tc.a, tc.b); got != tc.want {
			t.Errorf("atLeastHalf(%d, %d) = %t, want %t", tc.a, tc.b, got, tc.want)
		}
	}
	if compareRatio(1, 2, 2, 4) != 0 {
		t.Fatal("compareRatio(1/2, 2/4) != 0")
	}
	if compareRatio(math.MaxUint64-1, math.MaxUint64, math.MaxUint64-2, math.MaxUint64) <= 0 {
		t.Fatal("compareRatio failed near MaxUint64")
	}
}

func TestDenseFlushStallGuard(t *testing.T) {
	f := denseProductFixed(16 << 20)
	f.BaseSize = 64 << 20
	e := mustOpen(t, options(vfs.NewMem(), f, nil))

	// Put 60 dense files in level 5 hiding rows in level 6.
	var l5Specs, l6Specs []fileSpec
	for i := range 60 {
		k := fmt.Sprintf("k%03d", i)
		l5Specs = append(l5Specs, file(mark(k)))
		l6Specs = append(l6Specs, file(val(k, string(bytes.Repeat([]byte("v"), 4096)))))
	}
	// Make level 6 big enough that level 5 is the base level and under target
	// (60 small files in L5 vs target = L6 / 8).
	l6Specs = append(l6Specs, file(val("zz", "tail")))
	n := layout(t, e, levelSpecs{
		0: {{file(val("a0", "0"))}, {file(val("a1", "1"))}, {file(val("a2", "2"))}, {file(val("a3", "3"))}},
		5: {l5Specs},
		6: {l6Specs},
	})
	for _, name := range n[5][0] {
		setFileHidden(t, e, 5, 0, name, opt.Some(uint64(10<<20)))
	}
	// Verify without a frozen memtable, RowDensePushDown would be chosen first.
	if st := nextStep(e.current(), false, e.tick(), false, &e.fixed); st.row != RowDensePushDown {
		t.Fatalf("unfrozen nextStep = %s (%v), want RowDensePushDown", st.row, st.kind)
	}
	// Freeze a memtable while level 0 is at Level0RunsMax (4).
	mustWrite(t, e, "", set("frozen", "val"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	var mergeL0, densePush int
	for {
		r, err := e.StepIfRoom()
		if err != nil {
			t.Fatal(err)
		}
		if !r.Ran() {
			t.Fatal("flush did not run")
		}
		switch r.Row {
		case RowDensePushDown:
			densePush++
		case RowMergeLevel0:
			mergeL0++
		case RowFlush:
			if densePush != 0 {
				t.Fatalf("RowDensePushDown ran %d times before RowFlush, want 0", densePush)
			}
			if mergeL0 > 1 {
				t.Fatalf("RowMergeLevel0 ran %d times before RowFlush, want <= 1", mergeL0)
			}
			return
		case RowNone, RowUrgent, RowSlices, RowPushDown, RowDenseLevel0, RowFileSlices, RowRewrite, RowValue:
		}
	}
}

func TestDenseMultiHopBound(t *testing.T) {
	f := denseProductFixed(16 << 20)
	f.BaseSize = 64 << 20
	e := mustOpen(t, options(vfs.NewMem(), f, nil))

	// Put 100 delete marks in L4, disjoint live rows in L5 overlapping L4's
	// range, and hidden 32 KiB rows in L6 (~3.2 MiB total).
	const count = 100
	const valSize = 15 << 10
	var marks, l5Live, l6Dead []base.Item
	var deadKeys []string
	want := map[string]string{}
	payload := bytes.Repeat([]byte("d"), valSize)
	livePayload := bytes.Repeat([]byte("l"), 1024)
	for i := range count {
		dk := fmt.Sprintf("k%04d-a", i)
		lk := fmt.Sprintf("k%04d-b", i)
		marks = append(marks, mark(dk))
		l6Dead = append(l6Dead, base.Item{Key: []byte(dk), Kind: base.KindValue, Value: payload})
		deadKeys = append(deadKeys, dk)
		if i%4 == 0 {
			l5Live = append(l5Live, base.Item{Key: []byte(lk), Kind: base.KindValue, Value: livePayload})
			want[lk] = string(livePayload)
		}
	}
	l6Keep := "z-keep"
	l6Dead = append(l6Dead, val(l6Keep, "alive"))
	want[l6Keep] = "alive"

	n := layout(t, e, levelSpecs{
		4: {{file(marks...)}},
		5: {{file(l5Live...)}},
		6: {{file(l6Dead...)}},
	})
	l6File, _ := e.current().DataFile(n[6][0][0])
	hiddenBytes := l6File.Size
	// Keep merge positions untouched across dense push-downs.
	setPosition(t, e, 4, "k0000")
	setPosition(t, e, 5, "k0000")

	var totalWritten uint64
	var denseSteps int
	for {
		r, err := e.StepIfRoom()
		if err != nil {
			t.Fatal(err)
		}
		if !r.Ran() {
			break
		}
		totalWritten += r.Written
		if r.Row == RowDensePushDown {
			denseSteps++
		}
	}
	if denseSteps == 0 {
		t.Fatal("expected RowDensePushDown steps across L4 -> L5 -> L6")
	}
	// Extra writes across 2 crossed levels stay within ~2x hidden bytes per level.
	limit := 4 * hiddenBytes
	if totalWritten > limit {
		t.Fatalf("multi-hop totalWritten = %d, exceeds 2x/level bound %d (hidden=%d)", totalWritten, limit, hiddenBytes)
	}
	// Merge positions on levels 4 and 5 must not advance on RowDensePushDown.
	for _, lv := range []int{4, 5} {
		k, ok := e.current().MergePosition(lv).Key()
		if !ok || string(k) != "k0000" {
			t.Fatalf("level %d merge position moved to (%q, %t), want k0000", lv, k, ok)
		}
	}
	for _, dk := range deadKeys {
		for _, r := range e.current().Runs(6) {
			for _, df := range r.Files() {
				for _, it := range items(t, e, df.Name) {
					if string(it.Key) == dk {
						t.Fatalf("deleted key %s still present in level 6", dk)
					}
				}
			}
		}
	}
	mustContain(t, e, want, deadKeys...)
}

func TestDenseSkewedSizeSamplingAndScaling(t *testing.T) {
	t.Run("separate overlapped files across alignments", func(t *testing.T) {
		for _, offset := range []int{0, 500, 4990, 9980} {
			t.Run(fmt.Sprintf("offset_%d", offset), func(t *testing.T) {
				f := denseProductFixed(16 << 20)
				e := mustOpen(t, options(vfs.NewMem(), f, nil))
				const total = 10_000
				const bigCount = 20
				// Raise LargeValueThreshold so 60 KiB rows stay inline.
				f.LargeValueThreshold = 1 << 20
				e.fixed.LargeValueThreshold = 1 << 20
				const bigSize = 60 << 10
				bigPayload := bytes.Repeat([]byte("B"), bigSize)
				tinyPayload := bytes.Repeat([]byte("t"), 20)
				var marks []base.Item
				var before, bigItems, after []base.Item
				for i := range total {
					k := fmt.Sprintf("k%05d", i)
					marks = append(marks, mark(k))
					switch {
					case i < offset:
						before = append(before, base.Item{Key: []byte(k), Kind: base.KindValue, Value: tinyPayload})
					case i < offset+bigCount:
						bigItems = append(bigItems, base.Item{Key: []byte(k), Kind: base.KindValue, Value: bigPayload})
					default:
						after = append(after, base.Item{Key: []byte(k), Kind: base.KindValue, Value: tinyPayload})
					}
				}
				var l6Specs []fileSpec
				if len(before) > 0 {
					l6Specs = append(l6Specs, file(before...))
				}
				l6Specs = append(l6Specs, file(bigItems...))
				if len(after) > 0 {
					l6Specs = append(l6Specs, file(after...))
				}
				n := layout(t, e, levelSpecs{
					0: {{file(marks...)}},
					6: {l6Specs},
				})
				var trueHidden uint64
				for _, name := range n[6][0] {
					df, _ := e.current().DataFile(name)
					trueHidden += df.Size
				}
				l0Run := e.current().Runs(0)[0]
				in := filesOf(l0Run, func(base.FileName) bool { return true })[0]
				meter := &datafile.ReadMeter{}
				got, err := measureFileHidden(e, e.current(), place{level: 0, run: 0}, in, meter)
				if err != nil {
					t.Fatal(err)
				}
				if got*2 > trueHidden*3 || trueHidden*2 > got*3 {
					t.Fatalf("measured=%d, true=%d (outside 1.5x)", got, trueHidden)
				}
				r, err := e.StepIfRoom()
				if err != nil {
					t.Fatal(err)
				}
				if !r.Ran() || r.Row != RowDenseLevel0 {
					t.Fatalf("StepIfRoom = %+v, want RowDenseLevel0", r)
				}
				if len(e.current().Runs(6)) != 0 {
					t.Fatalf("level 6 still holds %d runs after dense merge", len(e.current().Runs(6)))
				}
			})
		}
	})

	t.Run("single overlapped file across alignments", func(t *testing.T) {
		for _, offset := range []int{0, 7, 13, 3333, 5001, 9980} {
			t.Run(fmt.Sprintf("offset_%d", offset), func(t *testing.T) {
				f := denseProductFixed(16 << 20)
				f.LargeValueThreshold = 1 << 20
				e := mustOpen(t, options(vfs.NewMem(), f, nil))
				const total = 10_000
				const bigCount = 20
				bigPayload := bytes.Repeat([]byte("B"), 60<<10)
				tinyPayload := bytes.Repeat([]byte("t"), 20)
				var marks, l6Items []base.Item
				for i := range total {
					k := fmt.Sprintf("k%05d", i)
					marks = append(marks, mark(k))
					v := tinyPayload
					if i >= offset && i < offset+bigCount {
						v = bigPayload
					}
					l6Items = append(l6Items, base.Item{Key: []byte(k), Kind: base.KindValue, Value: v})
				}
				n := layout(t, e, levelSpecs{
					0: {{file(marks...)}},
					6: {{file(l6Items...)}},
				})
				l6File, _ := e.current().DataFile(n[6][0][0])
				trueHidden := l6File.Size
				in := filesOf(e.current().Runs(0)[0], func(base.FileName) bool { return true })[0]
				meter := &datafile.ReadMeter{}
				got, err := measureFileHidden(e, e.current(), place{level: 0, run: 0}, in, meter)
				if err != nil {
					t.Fatal(err)
				}
				if got*2 > trueHidden*3 || trueHidden*2 > got*3 {
					t.Fatalf("offset %d: measured=%d, true=%d (outside 1.5x)", offset, got, trueHidden)
				}
				if r, err := e.StepIfRoom(); err != nil || !r.Ran() || r.Row != RowDenseLevel0 {
					t.Fatalf("offset %d: StepIfRoom = (%+v, %v), want RowDenseLevel0", offset, r, err)
				}
			})
		}
	})

	t.Run("prefix compressed Size over RawBytes scaling", func(t *testing.T) {
		f := denseProductFixed(16 << 20)
		e := mustOpen(t, options(vfs.NewMem(), f, nil))
		prefix := string(bytes.Repeat([]byte("shared/tenant/table/index/prefix/"), 6)) // 198 B
		valBytes := bytes.Repeat([]byte("v"), 20)
		const nRows = 1000
		var l6Items, marks20, marksAll []base.Item
		for i := range nRows {
			k := fmt.Sprintf("%s%04d", prefix, i)
			l6Items = append(l6Items, base.Item{Key: []byte(k), Kind: base.KindValue, Value: valBytes})
			marksAll = append(marksAll, mark(k))
			if i < 200 {
				marks20 = append(marks20, mark(k))
			}
		}
		n := layout(t, e, levelSpecs{
			0: {{file(marks20...)}},
			6: {{file(l6Items...)}},
		})
		l6File, _ := e.current().DataFile(n[6][0][0])
		if l6File.Size*2 >= l6File.RawBytes {
			t.Fatalf("expected prefix compression (Size=%d << RawBytes=%d)", l6File.Size, l6File.RawBytes)
		}
		in := filesOf(e.current().Runs(0)[0], func(base.FileName) bool { return true })[0]
		meter := &datafile.ReadMeter{}
		got, err := measureFileHidden(e, e.current(), place{level: 0, run: 0}, in, meter)
		if err != nil {
			t.Fatal(err)
		}
		// 20% deleted on disk must be well below half of l6File.Size, whereas
		// unscaled RawBytes (200 * 222 = 44 KB) would exceed l6File.Size/2.
		if atLeastHalf(got, l6File.Size) {
			t.Fatalf("scaled hidden=%d >= l6Size/2 (%d) for 20%% delete", got, l6File.Size)
		}
		// With 100% deleted, scaled hidden reaches l6File.Size and triggers dense merge.
		layout(t, e, levelSpecs{
			0: {{file(marksAll...)}},
			6: {{file(l6Items...)}},
		})
		inAll := filesOf(e.current().Runs(0)[0], func(base.FileName) bool { return true })[0]
		gotAll, err := measureFileHidden(e, e.current(), place{level: 0, run: 0}, inAll, &datafile.ReadMeter{})
		if err != nil {
			t.Fatal(err)
		}
		if !atLeastHalf(gotAll, l6File.Size) {
			t.Fatalf("scaled hidden=%d < l6Size/2 (%d) for 100%% delete", gotAll, l6File.Size)
		}
	})

	t.Run("8KB live plus 60B deleted measured once across reopen", func(t *testing.T) {
		mem := vfs.NewMem()
		f := denseProductFixed(16 << 20)
		o := options(mem, f, nil)
		e := mustOpen(t, o)
		livePayload := bytes.Repeat([]byte("L"), 8000)
		deadPayload := bytes.Repeat([]byte("x"), 60)
		var l6Items, marks []base.Item
		for i := range 50 {
			l6Items = append(l6Items, base.Item{Key: fmt.Appendf(nil, "a%03d", i), Kind: base.KindValue, Value: livePayload})
		}
		for i := range 60 {
			k := fmt.Sprintf("b%03d", i)
			l6Items = append(l6Items, base.Item{Key: []byte(k), Kind: base.KindValue, Value: deadPayload})
			marks = append(marks, mark(k))
		}
		n := layout(t, e, levelSpecs{
			0: {{file(marks...)}},
			6: {{file(l6Items...)}},
		})
		l0Name := n[0][0][0]
		genBefore := e.current().Generation()
		r, err := e.StepIfRoom()
		if err != nil {
			t.Fatal(err)
		}
		if !r.Ran() || r.Row != RowDenseLevel0 || r.Files != 0 || r.Written != 0 || r.Read == 0 {
			t.Fatalf("first step = %+v, want manifest-only RowDenseLevel0 measurement", r)
		}
		genAfter := e.current().Generation()
		if genAfter != genBefore+1 {
			t.Fatalf("generation = %d, want %d", genAfter, genBefore+1)
		}
		df, _ := e.current().DataFile(l0Name)
		if !df.Hidden.IsSome() {
			t.Fatal("Hidden was not stored after measurement")
		}
		if ran, err := e.Step(); err != nil || ran {
			t.Fatalf("second Step = (%t, %v), want (false, nil)", ran, err)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		e = mustOpen(t, o)
		if ran, err := e.Step(); err != nil || ran {
			t.Fatalf("Step after reopen = (%t, %v), want (false, nil)", ran, err)
		}
		if e.current().Generation() != genAfter {
			t.Fatalf("reopen ran extra manifest update: gen %d -> %d", genAfter, e.current().Generation())
		}
	})
}

func TestDenseStaleHiddenAfterRangeDeletion(t *testing.T) {
	t.Run("overlapped lower files removed", func(t *testing.T) {
		f := denseProductFixed(16 << 20)
		f.BaseSize = 1024
		e := mustOpen(t, options(vfs.NewMem(), f, nil))
		n := layout(t, e, levelSpecs{
			5: {{file(mark("k1"), mark("k2"))}},
			6: {{
				file(val("k1", string(bytes.Repeat([]byte("v"), 4000))), val("k2", string(bytes.Repeat([]byte("v"), 4000)))),
				file(val("zz", string(bytes.Repeat([]byte("z"), 16<<10)))),
			}},
		})
		l5Name := n[5][0][0]
		// Record Hidden below half of original read, then remove overlapped L6
		// file while keeping the unrelated L6 anchor so base level stays 5.
		setFileHidden(t, e, 5, 0, l5Name, opt.Some(uint64(2000)))
		l6Keep := n[6][0][1]
		testStep(t, e, nil, func(b *manifest.Builder, cur *manifest.State) {
			r := cur.Runs(6)[0]
			keepSlice := slices.DeleteFunc(slices.Clone(r.Slices()), func(sl base.Slice) bool { return sl.File != l6Keep })
			keepFile, _ := r.File(l6Keep)
			nr, err := manifest.NewRun(keepSlice, []manifest.DataFile{keepFile})
			if err != nil {
				t.Fatal(err)
			}
			b.SetRuns(6, []*manifest.Run{nr})
		})
		r, err := e.StepIfRoom()
		if err != nil {
			t.Fatal(err)
		}
		if !r.Ran() || r.Row != RowDensePushDown || r.Files != 0 || r.Written != 0 {
			t.Fatalf("StepIfRoom = %+v, want manifest-only RowDensePushDown (0 files written)", r)
		}
		df, _ := e.current().DataFile(l5Name)
		if h, ok := df.Hidden.Get(); !ok || h != 0 {
			t.Fatalf("Hidden after re-measure = (%d, %t), want (0, true)", h, ok)
		}
		if ran, err := e.Step(); err != nil || ran {
			t.Fatalf("second Step = (%t, %v), want (false, nil)", ran, err)
		}
	})

	t.Run("own slices cut clears Hidden", func(t *testing.T) {
		f := denseProductFixed(16 << 20)
		e := mustOpen(t, options(vfs.NewMem(), f, nil))
		n := layout(t, e, levelSpecs{
			4: {{file(mark("a"), mark("m"), mark("z"))}},
			6: {{file(val("a", "1"), val("z", "2"))}},
		})
		l4Name := n[4][0][0]
		setFileHidden(t, e, 4, 0, l4Name, opt.Some(uint64(10<<20)))
		mustWrite(t, e, "", memtable.DeleteRange(keyRange("l", "n")))
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		// Run only the flush step.
		r, err := e.StepIfRoom()
		if err != nil || !r.Ran() || r.Row != RowFlush {
			t.Fatalf("flush StepIfRoom = (%+v, %v), want RowFlush", r, err)
		}
		df, ok := e.current().DataFile(l4Name)
		if !ok {
			t.Fatal("L4 file disappeared unexpectedly")
		}
		if df.Hidden.IsSome() {
			t.Fatalf("expected narrowRun to clear Hidden, got %v", df.Hidden)
		}
	})
}

func TestDenseOrderingGiveWayAndUrgentPriority(t *testing.T) {
	t.Run("RowPushDown clears above base before RowDenseLevel0", func(t *testing.T) {
		f := denseProductFixed(16 << 20)
		f.BaseSize = 1024
		e := mustOpen(t, options(vfs.NewMem(), f, nil))
		layout(t, e, levelSpecs{
			0: {{file(mark("k"))}},
			4: {{file(val("k", "new"))}},
			5: {{file(val("k", "old"))}},
			6: {{file(val("z", string(bytes.Repeat([]byte("6"), 4096))))}},
		})
		// Base level is 5; L4 holds newer data above base level.
		if tg := targetsOf(e.current(), &e.fixed); tg.base != 5 {
			t.Fatalf("base level = %d, want 5", tg.base)
		}
		st := nextStep(e.current(), false, e.tick(), false, &e.fixed)
		if st.kind != StepPushDown || st.row != RowPushDown || st.level != 4 {
			t.Fatalf("nextStep = %+v, want RowPushDown from level 4", st)
		}
		mustSteps(t, e)
		// Test k=new in L4, base=5, dense L0 (unrelated mark d) with k=old in L5.
		e.fixed.BaseSize = 32 << 10
		layout(t, e, levelSpecs{
			0: {{file(mark("d"))}},
			4: {{file(val("k", "new"))}},
			5: {{file(val("d", string(bytes.Repeat([]byte("x"), 8192))), val("k", "old"))}},
			6: {{file(val("z", string(bytes.Repeat([]byte("6"), 128<<10))))}},
		})
		st = nextStep(e.current(), false, e.tick(), false, &e.fixed)
		if st.kind != StepPushDown || st.row != RowPushDown || st.level != 4 {
			t.Fatalf("nextStep = %+v, want RowPushDown from level 4", st)
		}
		mustSteps(t, e)
		mustContain(t, e, map[string]string{"k": "new", "z": string(bytes.Repeat([]byte("6"), 128<<10))}, "d")
	})

	t.Run("RowDensePushDown gives way to RowMergeLevel0 on NoRoom", func(t *testing.T) {
		f := denseProductFixed(16 << 20)
		f.BaseSize = 64 << 10
		fsys := newSpaceFS(1 << 40)
		e := mustOpen(t, options(fsys, f, nil))
		var bigL6 []base.Item
		var l5Marks []base.Item
		for i := range 20 {
			k := fmt.Sprintf("d%02d", i)
			l5Marks = append(l5Marks, mark(k))
			bigL6 = append(bigL6, base.Item{Key: []byte(k), Kind: base.KindValue, Value: bytes.Repeat([]byte("v"), 8192)})
		}
		layout(t, e, levelSpecs{
			0: {{file(val("a", "1"))}, {file(val("b", "2"))}},
			5: {{file(l5Marks...)}},
			6: {{file(bigL6...)}},
		})
		cur, _, dense, _ := e.versions.planSnapshot()
		stDense := nextStepWith(cur, false, e.tick(), false, &e.fixed, dense, true)
		if stDense.row != RowDensePushDown {
			t.Fatalf("first choice = %s, want RowDensePushDown", stDense.row)
		}
		stL0 := nextStepWith(cur, false, e.tick(), false, &e.fixed, dense, false)
		if stL0.row != RowMergeLevel0 {
			t.Fatalf("second choice = %s, want RowMergeLevel0", stL0.row)
		}
		inD, cutsD := e.inputOf(cur, stDense, nil)
		in0, cuts0 := e.inputOf(cur, stL0, nil)
		mayDense := boundOf(&e.fixed, inD, cutsD)
		mayL0 := boundOf(&e.fixed, in0, cuts0)
		if mayL0 >= mayDense {
			t.Fatalf("expected mayL0 (%d) < mayDense (%d)", mayL0, mayDense)
		}
		fsys.set(uint64(mayL0))
		r, err := e.StepIfRoom()
		if err != nil {
			t.Fatal(err)
		}
		if !r.Ran() || r.Kind != StepMergeLevel0 || r.Row != RowMergeLevel0 {
			t.Fatalf("StepIfRoom = %+v, want RowMergeLevel0 running in same call", r)
		}
	})

	t.Run("RowDensePushDown disabled while frozen and merge+flush complete", func(t *testing.T) {
		f := denseProductFixed(16 << 20)
		f.BaseSize = 64 << 20
		f.Level0RunsMax = 2
		e := mustOpen(t, options(vfs.NewMem(), f, nil))
		var bigL6, l5Marks []base.Item
		for i := range 20 {
			k := fmt.Sprintf("d%02d", i)
			l5Marks = append(l5Marks, mark(k))
			bigL6 = append(bigL6, base.Item{Key: []byte(k), Kind: base.KindValue, Value: bytes.Repeat([]byte("v"), 8192)})
		}
		layout(t, e, levelSpecs{
			0: {{file(val("a", "1"))}, {file(val("b", "2"))}},
			5: {{file(l5Marks...)}},
			6: {{file(bigL6...)}},
		})
		mustWrite(t, e, "", set("c", "3"))
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		sawFlush := false
		for !sawFlush {
			r, err := e.StepIfRoom()
			if err != nil || !r.Ran() {
				t.Fatalf("StepIfRoom = (%+v, %v)", r, err)
			}
			if r.Row == RowDensePushDown {
				t.Fatal("RowDensePushDown ran while memtable was frozen")
			}
			if r.Row == RowFlush {
				sawFlush = true
			}
		}
	})

	t.Run("RowUrgent beats dense rows at 20h and 160h", func(t *testing.T) {
		f := denseProductFixed(16 << 20)
		o := options(vfs.NewMem(), f, nil)
		clk := o.Clock.(*TestClock)
		e := mustOpen(t, o)
		n := layout(t, e, levelSpecs{
			0: {{file(mark("k"))}},
			5: {{file(mark("m"))}},
			6: {{file(val("k", string(bytes.Repeat([]byte("v"), 8192))), val("m", string(bytes.Repeat([]byte("v"), 8192))))}},
		})
		setFileHidden(t, e, 5, 0, n[5][0][0], opt.Some(uint64(10<<20)))
		setFileHidden(t, e, 0, 0, n[0][0][0], opt.Some(uint64(10<<20)))
		// Verify dense row wins before urgent deadlines.
		if st := nextStep(e.current(), false, e.tick(), false, &e.fixed); st.row != RowDensePushDown {
			t.Fatalf("before urgent deadline nextStep = %s, want RowDensePushDown", st.row)
		}
		// 160h Verified urgent deadline beats both dense rows.
		clk.Advance(f.OldVersionRewriteUrgentAge)
		if st := nextStep(e.current(), false, e.tick(), false, &e.fixed); st.row != RowUrgent {
			t.Fatalf("at 160h nextStep = %s, want RowUrgent", st.row)
		}
		// 20h RangeDeleted urgent deadline beats both dense rows.
		testStep(t, e, nil, func(b *manifest.Builder, cur *manifest.State) {
			r := cur.Runs(6)[0]
			fs := slices.Clone(r.Files())
			fs[0].RangeDeleted = e.tick().Add(-f.RewriteUrgentAge)
			fs[0].Verified = opt.Some(e.tick())
			nr, err := manifest.NewRun(slices.Clone(r.Slices()), fs)
			if err != nil {
				t.Fatal(err)
			}
			b.SetRuns(6, []*manifest.Run{nr})
		})
		if st := nextStep(e.current(), false, e.tick(), false, &e.fixed); st.row != RowUrgent || st.file != n[6][0][0] {
			t.Fatalf("at 20h RangeDeleted nextStep = %+v, want RowUrgent on L6 file", st)
		}
	})
}

func TestEstimateFileHiddenValueFileIndexDifferential(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 23))
	var vfs []manifest.ValueFile
	for i := range 200 {
		a := rng.IntN(100)
		b := a + rng.IntN(100-a)
		vfs = append(vfs, manifest.ValueFile{
			ID:              base.ValueFileID(i + 1),
			Smallest:        fmt.Appendf(nil, "k%02d", a),
			Largest:         fmt.Appendf(nil, "k%02d", b),
			ReferencedBytes: uint64(1 + rng.IntN(5000)),
		})
	}
	// Include a wide spanning file and a zero-key file.
	vfs = append(vfs,
		manifest.ValueFile{ID: 201, Smallest: nil, Largest: []byte("z"), ReferencedBytes: 777},
		manifest.ValueFile{ID: 202, Smallest: nil, Largest: nil, ReferencedBytes: 13},
	)
	var idx valueFileIndex
	idx.ensure(vfs)
	for range 200 {
		var ss []base.Slice
		nSlices := rng.IntN(5)
		lo := 0
		for range nSlices {
			a := lo + rng.IntN(30)
			if a >= 100 {
				break
			}
			b := a + 1 + rng.IntN(25)
			u := base.UpperAt(fmt.Appendf(nil, "k%02d", b))
			if b > 100 {
				u = base.NoUpper()
			}
			ss = append(ss, base.Slice{Range: base.Range{Lower: fmt.Appendf(nil, "k%02d", a), Upper: u}})
			lo = b
		}
		var want uint64
		for _, vf := range vfs {
			rg := base.RangeOf(vf.Smallest, vf.Largest)
			if slices.ContainsFunc(ss, func(sl base.Slice) bool { return rg.Overlaps(sl.Range) }) {
				want = addSat(want, vf.ReferencedBytes)
			}
		}
		if got := idx.overlappingBytes(ss); got != want {
			t.Fatalf("overlappingBytes(%v) = %d, want %d", ss, got, want)
		}
	}
	// Verify gen wrap clears seen markers safely.
	idx.gen = math.MaxUint32
	ss := []base.Slice{{Range: base.Range{Lower: nil, Upper: base.NoUpper()}}}
	var wantAll uint64
	for _, vf := range vfs {
		wantAll = addSat(wantAll, vf.ReferencedBytes)
	}
	if got := idx.overlappingBytes(ss); got != wantAll {
		t.Fatalf("after gen wrap overlappingBytes = %d, want %d", got, wantAll)
	}
}

func TestDenseHiddenValuesInValueFiles(t *testing.T) {
	setup := func(t *testing.T, markLevel int) (*Engine, base.FileName, manifest.DataFile, uint64) {
		t.Helper()
		f := valueFixed()
		f.DataFileSizeTarget = 16 << 20
		f.BaseSize = 64 << 20
		f.Level0MergeRuns = 4
		f.Level0RunsMax = 8
		e := mustOpen(t, options(vfs.NewMem(), f, nil))
		var ops []memtable.Op
		var aMarks []base.Item
		for i := 1; i <= 4; i++ {
			k := fmt.Sprintf("a%d", i)
			ops = append(ops, set(k, big(k, 'a', 1200)))
			aMarks = append(aMarks, mark(k))
		}
		// Add inline keys in the same L6 data file so data-file-only bytes
		// for deleted value references stay well under half of L6 Size.
		pad := string(bytes.Repeat([]byte("p"), 60))
		for i := 1; i <= 8; i++ {
			k := fmt.Sprintf("b%d/%s", i, pad)
			ops = append(ops, set(k, "inline"))
		}
		mustWrite(t, e, "", ops...)
		// Write an unrelated value-file group outside a*'s key range.
		var zOps []memtable.Op
		for i := 1; i <= 4; i++ {
			k := fmt.Sprintf("z%d", i)
			zOps = append(zOps, set(k, big(k, 'z', 400)))
		}
		mustWrite(t, e, "", zOps...)
		mustFlush(t, e)
		// Move the flushed L0 run to L6 while keeping value files intact.
		testStep(t, e, nil, func(b *manifest.Builder, cur *manifest.State) {
			b.SetRuns(6, cur.Runs(0))
			b.SetRuns(0, nil)
		})
		l6File := e.current().Runs(6)[0].Files()[0]
		if l6File.ValueRefs == 0 {
			t.Fatalf("expected L6 file to hold value refs, got %+v", l6File)
		}
		var aRefBytes uint64
		for _, vf := range e.current().ValueFiles() {
			if string(vf.Smallest) < "b" {
				aRefBytes = addSat(aRefBytes, vf.ReferencedBytes)
			}
		}
		if aRefBytes == 0 {
			t.Fatal("expected value files for group a")
		}
		markName := addRun(t, e, aMarks)
		if markLevel != 0 {
			testStep(t, e, nil, func(b *manifest.Builder, cur *manifest.State) {
				b.SetRuns(markLevel, cur.Runs(0))
				b.SetRuns(0, nil)
			})
		}
		return e, markName, l6File, aRefBytes
	}

	t.Run("cheap estimate includes overlapping value file ReferencedBytes", func(t *testing.T) {
		e, _, l6File, aRefBytes := setup(t, 5)
		cur := e.current()
		in := filesOf(cur.Runs(5)[0], func(base.FileName) bool { return true })[0]
		var vfIdx valueFileIndex
		got := estimateFileHidden(cur, &vfIdx, place{level: 5}, in)
		wantWithRefs := mulDivSat(in.file.DeleteMarks, addSat(l6File.RawBytes, aRefBytes), l6File.Items)
		if got != wantWithRefs {
			t.Fatalf("estimateFileHidden = %d, want %d (rawBytes=%d aRefBytes=%d items=%d marks=%d)",
				got, wantWithRefs, l6File.RawBytes, aRefBytes, l6File.Items, in.file.DeleteMarks)
		}
		withoutRefs := mulDivSat(in.file.DeleteMarks, l6File.RawBytes, l6File.Items)
		if got <= withoutRefs {
			t.Fatalf("estimateFileHidden = %d did not exceed data-only estimate %d", got, withoutRefs)
		}
		if dc := denseCandidatesOf(cur, &e.fixed); !dc.pushDown.IsSome() {
			t.Fatalf("denseCandidatesOf did not select L5 dense candidate with value-file refs: %+v", dc)
		}
	})

	t.Run("live measurement includes Ref.Size", func(t *testing.T) {
		e, _, l6File, aRefBytes := setup(t, 0)
		in := filesOf(e.current().Runs(0)[0], func(base.FileName) bool { return true })[0]
		got, err := measureFileHidden(e, e.current(), place{level: 0, run: 0}, in, &datafile.ReadMeter{})
		if err != nil {
			t.Fatal(err)
		}
		if got < aRefBytes || got <= l6File.Size {
			t.Fatalf("measureFileHidden = %d, want >= %d and > l6File.Size (%d)", got, aRefBytes, l6File.Size)
		}
		r, err := e.StepIfRoom()
		if err != nil {
			t.Fatal(err)
		}
		if !r.Ran() || r.Row != RowDenseLevel0 || r.Files == 0 {
			t.Fatalf("StepIfRoom = %+v, want executed RowDenseLevel0 merge", r)
		}
	})
}

func TestDenseMergeResultReadIncludesMeasuredRead(t *testing.T) {
	f := denseProductFixed(16 << 20)
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	payload := bytes.Repeat([]byte("m"), 4096)
	var l6Items, marks []base.Item
	for i := range 50 {
		k := fmt.Sprintf("k%03d", i)
		l6Items = append(l6Items, base.Item{Key: []byte(k), Kind: base.KindValue, Value: payload})
		marks = append(marks, mark(k))
	}
	l6Items = append(l6Items, val("z-keep", "alive"))
	n := layout(t, e, levelSpecs{
		0: {{file(marks...)}},
		6: {{file(l6Items...)}},
	})
	l0File, _ := e.current().DataFile(n[0][0][0])
	l6File, _ := e.current().DataFile(n[6][0][0])
	inputBytes := l0File.Size + l6File.Size

	in := filesOf(e.current().Runs(0)[0], func(base.FileName) bool { return true })[0]
	meter := &datafile.ReadMeter{}
	if _, err := measureFileHidden(e, e.current(), place{level: 0, run: 0}, in, meter); err != nil {
		t.Fatal(err)
	}
	wantMeasured := meter.Bytes()
	if wantMeasured == 0 {
		t.Fatal("expected non-zero measured read bytes")
	}

	r, err := e.StepIfRoom()
	if err != nil {
		t.Fatal(err)
	}
	if !r.Ran() || r.Row != RowDenseLevel0 || r.Files == 0 || r.Written == 0 {
		t.Fatalf("StepIfRoom = %+v, want executed RowDenseLevel0 merge writing output", r)
	}
	if r.Read != inputBytes+wantMeasured {
		t.Fatalf("Result.Read = %d, want %d (input=%d + measured=%d)", r.Read, inputBytes+wantMeasured, inputBytes, wantMeasured)
	}
}

func TestDensePushDownSelectsHighestRatio(t *testing.T) {
	t.Run("cross-level lower level with higher ratio beats higher level", func(t *testing.T) {
		f := denseProductFixed(16 << 20)
		f.BaseSize = 64 << 20
		e := mustOpen(t, options(vfs.NewMem(), f, nil))
		n := layout(t, e, levelSpecs{
			4: {{file(mark("a"))}},
			5: {{file(mark("b"))}},
		})
		l4Name, l5Name := n[4][0][0], n[5][0][0]
		l4File, _ := e.current().DataFile(l4Name)
		l5File, _ := e.current().DataFile(l5Name)
		// L5 has ratio 0.60 (and higher level); L4 has ratio 0.90.
		setFileHidden(t, e, 5, 0, l5Name, opt.Some(l5File.Size*6/10))
		setFileHidden(t, e, 4, 0, l4Name, opt.Some(l4File.Size*9/10))
		st := nextStep(e.current(), false, e.tick(), false, &e.fixed)
		if st.row != RowDensePushDown || st.level != 4 || st.file != l4Name {
			t.Fatalf("nextStep = %+v, want RowDensePushDown on L4 file %s", st, l4Name)
		}
	})

	t.Run("same-level larger name with higher ratio beats smaller name", func(t *testing.T) {
		f := denseProductFixed(16 << 20)
		f.BaseSize = 64 << 20
		e := mustOpen(t, options(vfs.NewMem(), f, nil))
		n := layout(t, e, levelSpecs{
			5: {{file(mark("a")), file(mark("z"))}},
		})
		first, second := n[5][0][0], n[5][0][1]
		if !nameBefore(first, second) {
			first, second = second, first
		}
		f1, _ := e.current().DataFile(first)
		f2, _ := e.current().DataFile(second)
		setFileHidden(t, e, 5, 0, first, opt.Some(f1.Size*55/100))
		setFileHidden(t, e, 5, 0, second, opt.Some(f2.Size*90/100))
		st := nextStep(e.current(), false, e.tick(), false, &e.fixed)
		if st.row != RowDensePushDown || st.level != 5 || st.file != second {
			t.Fatalf("nextStep = %+v, want RowDensePushDown on higher-ratio file %s (not %s)", st, second, first)
		}
	})
}

func TestDenseShadowedDeleteMarksNotDoubleCounted(t *testing.T) {
	f := denseProductFixed(16 << 20)
	f.Level0MergeRuns = 4
	f.Level0RunsMax = 8
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	payload := bytes.Repeat([]byte("s"), 4096)
	var marks, l6Items []base.Item
	for i := range 10 {
		k := fmt.Sprintf("k%02d", i)
		marks = append(marks, mark(k))
		l6Items = append(l6Items, base.Item{Key: []byte(k), Kind: base.KindValue, Value: payload})
	}
	for i := range 15 {
		l6Items = append(l6Items, base.Item{Key: fmt.Appendf(nil, "z%02d", i), Kind: base.KindValue, Value: payload})
	}
	layout(t, e, levelSpecs{
		0: {{file(marks...)}, {file(marks...)}},
		6: {{file(l6Items...)}},
	})
	runs := e.current().Runs(0)
	olderIn := filesOf(runs[0], func(base.FileName) bool { return true })[0]
	newerIn := filesOf(runs[1], func(base.FileName) bool { return true })[0]
	newerHidden, err := measureFileHidden(e, e.current(), place{level: 0, run: 1}, newerIn, &datafile.ReadMeter{})
	if err != nil {
		t.Fatal(err)
	}
	if newerHidden != 0 {
		t.Fatalf("newer shadowed delete marks measured hidden = %d, want 0", newerHidden)
	}
	olderHidden, err := measureFileHidden(e, e.current(), place{level: 0, run: 0}, olderIn, &datafile.ReadMeter{})
	if err != nil {
		t.Fatal(err)
	}
	if olderHidden == 0 {
		t.Fatal("older unshadowed delete marks measured hidden = 0, want > 0")
	}
	// If shadowed marks were counted twice (~80 KiB >= ~100 KiB / 2), this
	// would execute a merge instead of a manifest-only update.
	r, err := e.StepIfRoom()
	if err != nil {
		t.Fatal(err)
	}
	if !r.Ran() || r.Row != RowDenseLevel0 || r.Files != 0 || r.Written != 0 {
		t.Fatalf("StepIfRoom = %+v, want manifest-only RowDenseLevel0 update", r)
	}
}

func TestDenseLevel0FallsBackToMergeLevel0(t *testing.T) {
	f := denseProductFixed(16 << 20)
	f.Level0MergeRuns = 2
	f.Level0RunsMax = 4
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	deadVal := string(bytes.Repeat([]byte("d"), 60))
	liveVal := bytes.Repeat([]byte("l"), 4096)
	var marks, l6Items []base.Item
	for i := range 10 {
		k := fmt.Sprintf("k%02d", i)
		marks = append(marks, mark(k))
		l6Items = append(l6Items, val(k, deadVal))
	}
	for i := range 25 {
		l6Items = append(l6Items, base.Item{Key: fmt.Appendf(nil, "z%02d", i), Kind: base.KindValue, Value: liveVal})
	}
	n := layout(t, e, levelSpecs{
		0: {{file(marks...)}, {file(val("m", "1"))}},
		6: {{file(l6Items...)}},
	})
	setFileHidden(t, e, 0, 0, n[0][0][0], opt.Some(uint64(10<<20)))
	if st := nextStep(e.current(), false, e.tick(), false, &e.fixed); st.row != RowDenseLevel0 {
		t.Fatalf("nextStep = %+v, want RowDenseLevel0 before live re-measure", st)
	}
	r, err := e.StepIfRoom()
	if err != nil {
		t.Fatal(err)
	}
	if !r.Ran() || r.Kind != StepMergeLevel0 || r.Row != RowMergeLevel0 {
		t.Fatalf("StepIfRoom = %+v, want fallback to RowMergeLevel0", r)
	}
	if len(e.current().Runs(0)) != 0 {
		t.Fatalf("level 0 still has %d runs after fallback merge", len(e.current().Runs(0)))
	}
}

func TestDenseRowsDisabledInInspectMode(t *testing.T) {
	f := denseProductFixed(16 << 20)
	f.BaseSize = 64 << 20

	t.Run("RowDensePushDown", func(t *testing.T) {
		fPush := f
		fPush.BaseSize = 1024
		e := mustOpen(t, options(vfs.NewMem(), fPush, nil))
		n := layout(t, e, levelSpecs{
			5: {{file(mark("k"))}},
			6: {{file(val("k", string(bytes.Repeat([]byte("v"), 4096))), val("z", string(bytes.Repeat([]byte("z"), 4096))))}},
		})
		setFileHidden(t, e, 5, 0, n[5][0][0], opt.Some(uint64(10<<20)))
		if st := nextStep(e.current(), false, e.tick(), false, &e.fixed); st.row != RowDensePushDown {
			t.Fatalf("live nextStep = %+v, want RowDensePushDown", st)
		}
		if st := nextStep(e.current(), false, e.tick(), true, &e.fixed); st.row != RowNone {
			t.Fatalf("inspect nextStep = %+v, want RowNone", st)
		}
	})

	t.Run("RowDenseLevel0", func(t *testing.T) {
		e := mustOpen(t, options(vfs.NewMem(), f, nil))
		n := layout(t, e, levelSpecs{
			0: {{file(mark("k"))}},
			6: {{file(val("k", string(bytes.Repeat([]byte("v"), 4096))))}},
		})
		setFileHidden(t, e, 0, 0, n[0][0][0], opt.Some(uint64(10<<20)))
		if st := nextStep(e.current(), false, e.tick(), false, &e.fixed); st.row != RowDenseLevel0 {
			t.Fatalf("live nextStep = %+v, want RowDenseLevel0", st)
		}
		if st := nextStep(e.current(), false, e.tick(), true, &e.fixed); st.row != RowNone {
			t.Fatalf("inspect nextStep = %+v, want RowNone", st)
		}
	})
}
