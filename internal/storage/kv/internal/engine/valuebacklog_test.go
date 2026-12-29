package engine

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

type backlogVF struct {
	id         base.ValueFileID
	valueBytes uint64
	referenced uint64
	deletedAt  time.Time
	verified   opt.Val[time.Time]
}

func backlogState(t *testing.T, runs int, dataFiles []manifest.DataFile, values ...backlogVF) *manifest.State {
	t.Helper()
	b := manifest.Empty().Edit()
	var l0 []*manifest.Run
	for i := range runs {
		name := base.FileNameOf(base.DataFile, fmt.Appendf(nil, "l0-%d", i))
		rg := base.RangeOf(fmt.Appendf(nil, "a%d", i), fmt.Appendf(nil, "a%d~", i))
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
	if len(dataFiles) > 0 {
		var ss []base.Slice
		facts := slices.Clone(dataFiles)
		for i := range facts {
			lo := fmt.Appendf(nil, "d%02d", i)
			rg := base.RangeOf(lo, append(slices.Clone(lo), '~'))
			facts[i].KeyRanges = []base.Range{rg}
			ss = append(ss, base.Slice{File: facts[i].Name, Range: rg})
		}
		r, err := manifest.NewRun(ss, facts)
		if err != nil {
			t.Fatal(err)
		}
		b.SetRuns(manifest.NumLevels-1, []*manifest.Run{r})
	}
	var vfs []manifest.ValueFile
	next := base.ValueFileID(1)
	for _, vf := range values {
		vfs = append(vfs, manifest.ValueFile{
			ID:              vf.id,
			Name:            base.FileNameOf(base.ValueFile, fmt.Appendf(nil, "vf-%d", vf.id)),
			Size:            vf.valueBytes,
			Values:          1,
			ValueBytes:      vf.valueBytes,
			ReferencedBytes: vf.referenced,
			Smallest:        fmt.Appendf(nil, "v%02d", vf.id),
			Largest:         fmt.Appendf(nil, "v%02d", vf.id),
			RangeDeleted:    vf.deletedAt,
			Verified:        vf.verified,
		})
		next = max(next, vf.id+1)
	}
	b.SetValueFiles(vfs)
	b.SetNextValueFileID(next)
	s, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestValueBacklogStepChoice(t *testing.T) {
	f := base.LoadFixed(0)
	slack := uint64(8 * f.ValueFileSizeTarget) // 512 MiB at product thresholds
	if slack != 512<<20 {
		t.Fatalf("8*ValueFileSizeTarget = %d, want %d", slack, uint64(512<<20))
	}
	now := Start.Add(200 * time.Hour)
	dfName := base.FileNameOf(base.DataFile, []byte("urgent-data"))
	none := step{kind: StepNone}
	flush := step{kind: StepFlush, row: RowFlush}
	backlog := func(id base.ValueFileID) step {
		return step{kind: StepRewriteValue, row: RowValueBacklog, optional: true, value: id}
	}
	urgentData := step{kind: StepRewrite, row: RowUrgent, file: dfName}
	urgentDataVer := step{kind: StepRewrite, row: RowUrgent, file: dfName, byVerified: true}
	urgentVF := func(id base.ValueFileID, byVer bool) step {
		return step{kind: StepRewriteValue, row: RowUrgent, value: id, byVerified: byVer}
	}

	const oneGiB = uint64(1 << 30)
	for _, tc := range []struct {
		name          string
		runs          int
		frozen        bool
		inspect       bool
		allowOptional bool
		dataFiles     []manifest.DataFile
		values        []backlogVF
		want          step
	}{
		{
			name:          "unref equals 512 MiB with ref 0",
			allowOptional: true,
			values:        []backlogVF{{id: 1, valueBytes: slack, referenced: 0}},
			want:          step{kind: StepRewriteValue, row: RowValue, value: 1},
		},
		{
			name:          "unref equals 512 MiB with ref 0 and full L0",
			runs:          int(f.Level0RunsMax),
			allowOptional: true,
			values:        []backlogVF{{id: 1, valueBytes: slack, referenced: 0}},
			want:          step{kind: StepMergeLevel0, row: RowMergeLevel0},
		},
		{
			name:          "unref equals ref plus 512 MiB with ref 1 GiB",
			frozen:        true,
			allowOptional: true,
			values: []backlogVF{
				{id: 1, valueBytes: oneGiB, referenced: oneGiB},
				{id: 2, valueBytes: oneGiB + slack, referenced: 0},
			},
			want: flush,
		},
		{
			name:          "unref exceeds 512 MiB by 1 byte with ref 0",
			allowOptional: true,
			values:        []backlogVF{{id: 1, valueBytes: slack + 1, referenced: 0}},
			want:          backlog(1),
		},
		{
			name:          "unref exceeds ref plus 512 MiB by 1 byte picks smallest under half",
			frozen:        true,
			runs:          int(f.Level0RunsMax),
			allowOptional: true,
			values: []backlogVF{
				{id: 1, valueBytes: oneGiB, referenced: oneGiB / 2},             // exactly half: skip
				{id: 2, valueBytes: oneGiB + slack + 1, referenced: oneGiB / 2}, // under half: pick
				{id: 3, valueBytes: 100, referenced: 0},                         // smaller bytes, larger ID
			},
			want: backlog(2),
		},
		{
			name:          "small value file under ValueSplitMin half alone does not trigger backlog",
			allowOptional: true,
			values: []backlogVF{
				{id: 1, valueBytes: uint64(f.ValueSplitMin) / 4, referenced: uint64(f.ValueSplitMin) / 4},
				{id: 2, valueBytes: (slack + 1) * 2, referenced: slack + 1}, // exactly half
			},
			want: step{kind: StepRewriteValue, row: RowValue, value: 1},
		},
		{
			name:          "20h RangeDeleted data file beats backlog",
			allowOptional: true,
			dataFiles:     []manifest.DataFile{{Name: dfName, Size: 10, Items: 1, RangeDeleted: now.Add(-f.RewriteUrgentAge)}},
			values:        []backlogVF{{id: 1, valueBytes: slack + 1, referenced: 0}},
			want:          urgentData,
		},
		{
			name:          "160h Verified data file beats backlog",
			allowOptional: true,
			dataFiles:     []manifest.DataFile{{Name: dfName, Size: 10, Items: 1, Verified: opt.Some(now.Add(-f.OldVersionRewriteUrgentAge))}},
			values:        []backlogVF{{id: 1, valueBytes: slack + 1, referenced: 0}},
			want:          urgentDataVer,
		},
		{
			name:          "20h RangeDeleted value file beats backlog",
			allowOptional: true,
			values: []backlogVF{
				{id: 1, valueBytes: slack + 1, referenced: 0},
				{id: 2, valueBytes: 100, referenced: 100, deletedAt: now.Add(-f.RewriteUrgentAge)},
			},
			want: urgentVF(2, false),
		},
		{
			name:          "160h Verified value file beats backlog",
			allowOptional: true,
			values: []backlogVF{
				{id: 1, valueBytes: slack + 1, referenced: 0},
				{id: 2, valueBytes: 100, referenced: 100, verified: opt.Some(now.Add(-f.OldVersionRewriteUrgentAge))},
			},
			want: urgentVF(2, true),
		},
		{
			name:          "inspect mode disables backlog",
			inspect:       true,
			allowOptional: true,
			values:        []backlogVF{{id: 1, valueBytes: slack + 1, referenced: 0}},
			want:          none,
		},
		{
			name:          "disabling optional rows skips backlog to RowFlush",
			frozen:        true,
			allowOptional: false,
			values:        []backlogVF{{id: 1, valueBytes: slack + 1, referenced: 0}},
			want:          flush,
		},
		{
			name:          "disabling optional rows skips backlog to RowValue when unfrozen",
			allowOptional: false,
			values:        []backlogVF{{id: 1, valueBytes: slack + 1, referenced: 0}},
			want:          step{kind: StepRewriteValue, row: RowValue, value: 1},
		},
		{
			name:          "overflow in ref plus slack stays safe",
			allowOptional: true,
			values: []backlogVF{
				{id: 1, valueBytes: math.MaxUint64 - 100, referenced: math.MaxUint64 - 100},
				{id: 2, valueBytes: slack + 1, referenced: 0},
			},
			want: step{kind: StepRewriteValue, row: RowValue, value: 2},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := backlogState(t, tc.runs, tc.dataFiles, tc.values...)
			got := nextStepWith(s, tc.frozen, now, tc.inspect, &f, denseCandidatesOf(s, &f), tc.allowOptional)
			if got != tc.want {
				t.Fatalf("nextStepWith = %+v (row=%s), want %+v (row=%s)", got, got.row, tc.want, tc.want.row)
			}
		})
	}
}

// TestValueBacklogNoDissolve verifies that a RowValueBacklog rewrite copies
// live values into a new value file instead of dissolving them into a level-0
// run even when live bytes are below half of ValueSplitMin.
func TestValueBacklogNoDissolve(t *testing.T) {
	f := valueFixed()
	f.Level0MergeRuns = noMerge
	f.Level0RunsMax = noMerge
	mem := vfs.NewMem()
	e := mustOpen(t, options(mem, f, nil))
	// 8 values of 8 bytes (64 B total); replace 7 so only 8 B (< ValueSplitMin/2 = 16 B) stay live.
	_, _, want := valueRewriteState(t, e, keysOf("a", 7)...)
	vfsBefore := valueFilesOf(e)
	if len(vfsBefore) != 1 {
		t.Fatalf("setup wrote %d value files, want 1", len(vfsBefore))
	}
	vf1 := vfsBefore[0]
	// Write a real dead value file in group "b" exceeding 8*ValueFileSizeTarget (1024 B)
	// so RowValueBacklog selects vf1 (smallest ID under half referenced).
	deadVal := strings.Repeat("d", 1100)
	mustWrite(t, e, "", set("b1", deadVal))
	mustFlush(t, e)
	mustWrite(t, e, "", set("b1", "x"))
	mustFlush(t, e)
	want["b1"] = "x"
	// Lower referenced estimates to their exact live bytes (8 B on vf1, 0 B on vf2).
	testStep(t, e, nil, func(b *manifest.Builder, cur *manifest.State) {
		files := slices.Clone(cur.ValueFiles())
		files[0].ReferencedBytes = 8
		files[1].ReferencedBytes = 0
		b.SetValueFiles(files)
	})
	runsBefore := len(e.current().Runs(0))
	r, err := e.StepIfRoom()
	if err != nil {
		t.Fatal(err)
	}
	if !r.Ran() || r.Kind != StepRewriteValue || r.Row != RowValueBacklog {
		t.Fatalf("StepIfRoom = %+v, want ran RowValueBacklog", r)
	}
	if got := len(e.current().Runs(0)); got != runsBefore {
		t.Fatalf("RowValueBacklog changed level-0 runs from %d to %d, want no new run", runsBefore, got)
	}
	nf, ok := e.current().ValueFile(vf1.ID)
	if !ok || nf.Name == vf1.Name || nf.ValueBytes != 8 || nf.ReferencedBytes != 8 {
		t.Fatalf("value file after RowValueBacklog = (%+v, %t), want copied file with 8 bytes", nf, ok)
	}
	mustContain(t, e, want)
}

// stageBacklogNoRoom opens an engine with a real ~26.25 MiB partly-live value
// file (1 live 256 KiB value, smallest ID under half referenced), a real data
// file under "drop/", and a real dead value file pushing unreferenced bytes
// past referenced + 8*ValueFileSizeTarget (32 MiB slack).
func stageBacklogNoRoom(t *testing.T, fsys *spaceFS) (*Engine, manifest.ValueFile) {
	t.Helper()
	f := base.LoadFixed(0)
	f.ValueFileSizeTarget = 4 << 20 // 8 * 4 MiB = 32 MiB backlog slack
	f.Level0MergeRuns = 2
	f.Level0RunsMax = 4
	e := mustOpen(t, options(fsys, f, nil))
	livePayload := bytes.Repeat([]byte("l"), 256<<10)
	deadPayload := bytes.Repeat([]byte("d"), 26<<20) // > 24 MiB free space in one value file
	extraDead := bytes.Repeat([]byte("e"), 8<<20)    // pushes unref > ref + 32 MiB
	// Write vf1 (group "a": 256 KiB live + 26 MiB dead in one file, because
	// a value file ends after the value at which it reaches ValueFileSizeTarget).
	mustWrite(t, e, "",
		set("drop/0000", "victim"),
		memtable.Set([]byte("a/0000"), livePayload),
		memtable.Set([]byte("a/0001"), deadPayload),
	)
	mustFlush(t, e)
	if got := valueFilesOf(e); len(got) != 1 || got[0].Size < 26<<20 {
		t.Fatalf("setup vf1 = %+v, want 1 file >= 26 MiB", got)
	}
	// Write vf2 (group "b": 8 MiB dead), overwrite a/0001 and b/0000 inline,
	// and run exactly one merge (L0 -> L6) so vf1.ReferencedBytes == 256 KiB
	// and vf2.ReferencedBytes == 0 without running RowValue yet.
	mustWrite(t, e, "", memtable.Set([]byte("b/0000"), extraDead))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if r, err := e.StepIfRoom(); err != nil || !r.Ran() || r.Row != RowFlush {
		t.Fatalf("vf2 flush = (%+v, %v), want RowFlush", r, err)
	}
	mustWrite(t, e, "", set("a/0001", "x"), set("b/0000", "x"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if r, err := e.StepIfRoom(); err != nil || !r.Ran() || r.Row != RowFlush {
		t.Fatalf("overwrite flush = (%+v, %v), want RowFlush", r, err)
	}
	if r, err := e.StepIfRoom(); err != nil || !r.Ran() || r.Row != RowMergeLevel0 {
		t.Fatalf("setup merge = (%+v, %v), want RowMergeLevel0", r, err)
	}
	vfs := valueFilesOf(e)
	if len(vfs) != 2 || vfs[0].ReferencedBytes != 256<<10 || vfs[1].ReferencedBytes != 0 {
		t.Fatalf("value files after merge = %+v, want vf1 ref=256 KiB and vf2 ref=0", vfs)
	}
	return e, vfs[0]
}

func TestValueBacklogNoRoomGiveWay(t *testing.T) {
	for _, free := range []uint64{12 << 20, 24 << 20} {
		t.Run(fmt.Sprintf("%dMiB_free", free>>20), func(t *testing.T) {
			fsys := newSpaceFS(1 << 40)
			var statfsReads int
			orig := fsys.OnStatfs
			fsys.OnStatfs = func(base vfs.FS, path string) (vfs.DiskSpace, error) {
				statfsReads++
				return orig(base, path)
			}
			e, vf1 := stageBacklogNoRoom(t, fsys)
			// Freeze a memtable holding a DROP range delete.
			mustWrite(t, e, "", memtable.DeleteRange(keyRange("drop/", "drop0")))
			if err := e.Freeze(); err != nil {
				t.Fatal(err)
			}
			fm, cur, _, dense, err := e.versions.stepSnapshot()
			if err != nil || fm == nil {
				t.Fatalf("stepSnapshot = (%v, %v), want frozen memtable", fm, err)
			}
			st := nextStepWith(cur, true, e.tick(), false, &e.fixed, dense, true)
			if st.row != RowValueBacklog || !st.optional || st.value != vf1.ID {
				t.Fatalf("first choice = %+v, want optional RowValueBacklog on vf %d", st, vf1.ID)
			}
			valIn, valCuts := e.inputOf(cur, st, fm)
			valMay := boundOf(&e.fixed, valIn, valCuts)
			flushIn, flushCuts := e.inputOf(cur, step{kind: StepFlush, row: RowFlush}, fm)
			flushMay := boundOf(&e.fixed, flushIn, flushCuts)
			if uint64(flushMay) >= free || uint64(valMay) <= free {
				t.Fatalf("expected flushMay (%d) < free (%d) < valMay (%d)", flushMay, free, valMay)
			}
			genBefore := cur.Generation()
			fsys.set(free)
			statfsReads = 0
			r, err := e.StepIfRoom()
			if err != nil {
				t.Fatal(err)
			}
			if !r.Ran() || r.Kind != StepFlush || r.Row != RowFlush {
				t.Fatalf("StepIfRoom = %+v, want ran RowFlush in same call", r)
			}
			if statfsReads != 2 {
				t.Fatalf("statfsReads = %d, want 2 (RowValueBacklog NoRoom + RowFlush)", statfsReads)
			}
			if e.Unflushed() {
				t.Fatal("expected 0 unflushed batches after give-way flush")
			}
			if got := e.current().Generation(); got != genBefore+1 {
				t.Fatalf("generation = %d, want %d (single flush switch)", got, genBefore+1)
			}
			if _, ok := e.current().ValueFile(vf1.ID); !ok {
				t.Fatalf("value file %d disappeared despite NoRoom", vf1.ID)
			}
			if _, found, err := e.Get([]byte("drop/0000")); err != nil || found {
				t.Fatalf("drop/0000 after flush = (%t, %v), want deleted", found, err)
			}
		})
	}

	t.Run("unfrozen_rechooses_non_optional_step", func(t *testing.T) {
		fsys := newSpaceFS(1 << 40)
		var statfsReads int
		orig := fsys.OnStatfs
		fsys.OnStatfs = func(base vfs.FS, path string) (vfs.DiskSpace, error) {
			statfsReads++
			return orig(base, path)
		}
		e, vf1 := stageBacklogNoRoom(t, fsys)
		// Add two tiny L0 runs so RowMergeLevel0 holds when optional rows are skipped.
		for i := range 2 {
			addRun(t, e, []base.Item{val(fmt.Sprintf("m/%d", i), "x")})
		}
		_, cur, _, dense, err := e.versions.stepSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		now := e.tick()
		st1 := nextStepWith(cur, false, now, false, &e.fixed, dense, true)
		if st1.row != RowValueBacklog || st1.value != vf1.ID {
			t.Fatalf("first choice = %+v, want RowValueBacklog on %d", st1, vf1.ID)
		}
		st2 := nextStepWith(cur, false, now, false, &e.fixed, dense, false)
		if st2.row != RowMergeLevel0 {
			t.Fatalf("second choice = %+v, want RowMergeLevel0", st2)
		}
		valIn, valCuts := e.inputOf(cur, st1, nil)
		valMay := boundOf(&e.fixed, valIn, valCuts)
		mergeIn, mergeCuts := e.inputOf(cur, st2, nil)
		mergeMay := boundOf(&e.fixed, mergeIn, mergeCuts)
		if mergeMay >= valMay {
			t.Fatalf("expected mergeMay (%d) < valMay (%d)", mergeMay, valMay)
		}
		fsys.set(uint64(mergeMay))
		statfsReads = 0
		r, err := e.StepIfRoom()
		if err != nil || !r.Ran() || r.Kind != StepMergeLevel0 || r.Row != RowMergeLevel0 {
			t.Fatalf("StepIfRoom = (%+v, %v), want RowMergeLevel0 in same call", r, err)
		}
		if statfsReads != 2 {
			t.Fatalf("statfsReads = %d, want 2", statfsReads)
		}
	})
}

func TestValueBacklogUrgentPriority(t *testing.T) {
	for _, tc := range []struct {
		name     string
		verified bool
	}{
		{name: "20h_RangeDeleted", verified: false},
		{name: "160h_Verified", verified: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := valueFixed()
			f.ValueFileSizeTarget = 64
			o := options(vfs.NewMem(), f, nil)
			e := mustOpen(t, o)
			// Stage a real dead value file pushing unref > ref + 8*64 (512 B)
			// and a data file in L6 due for RowUrgent.
			mustWrite(t, e, "", set("b1", strings.Repeat("d", 600)))
			mustFlush(t, e)
			mustWrite(t, e, "", set("b1", "x"))
			mustFlush(t, e)
			targetName := addRun(t, e, []base.Item{val("k1", "urgent")})
			now := e.tick()
			testStep(t, e, nil, func(b *manifest.Builder, cur *manifest.State) {
				r := cur.Runs(0)[len(cur.Runs(0))-1]
				fs := slices.Clone(r.Files())
				if tc.verified {
					fs[0].Verified = opt.Some(now.Add(-f.OldVersionRewriteUrgentAge))
				} else {
					fs[0].RangeDeleted = now.Add(-f.RewriteUrgentAge)
					fs[0].Verified = opt.Some(now)
				}
				nr, err := manifest.NewRun(slices.Clone(r.Slices()), fs)
				if err != nil {
					t.Fatal(err)
				}
				b.SetRuns(manifest.NumLevels-1, []*manifest.Run{nr})
				b.SetRuns(0, cur.Runs(0)[:len(cur.Runs(0))-1])
				vfs := slices.Clone(cur.ValueFiles())
				vfs[0].ReferencedBytes = 0
				b.SetValueFiles(vfs)
			})
			r, err := e.StepIfRoom()
			if err != nil {
				t.Fatal(err)
			}
			if !r.Ran() || r.Kind != StepRewrite || r.Row != RowUrgent {
				t.Fatalf("StepIfRoom = %+v, want RowUrgent ahead of RowValueBacklog (target=%s)", r, targetName)
			}
		})
	}
}

// TestValueBacklogCloseFlushesWithoutOptionalRows verifies that Close on a
// disk whose free space holds the flush, but not the rewrite of the value
// file that RowValueBacklog chooses, makes the waiting batch durable.
func TestValueBacklogCloseFlushesWithoutOptionalRows(t *testing.T) {
	fsys := newSpaceFS(1 << 40)
	e, vf1 := stageBacklogNoRoom(t, fsys)
	mustWrite(t, e, "closed", memtable.DeleteRange(keyRange("drop/", "drop0")))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	fm, cur, _, dense, err := e.versions.stepSnapshot()
	if err != nil || fm == nil {
		t.Fatalf("stepSnapshot = (%v, %v), want frozen memtable", fm, err)
	}
	st := nextStepWith(cur, true, e.tick(), false, &e.fixed, dense, true)
	if st.row != RowValueBacklog || st.value != vf1.ID {
		t.Fatalf("first choice = %+v, want RowValueBacklog on vf %d", st, vf1.ID)
	}
	valIn, valCuts := e.inputOf(cur, st, fm)
	flushIn, flushCuts := e.inputOf(cur, step{kind: StepFlush, row: RowFlush}, fm)
	free := uint64(boundOf(&e.fixed, flushIn, flushCuts))
	if valMay := uint64(boundOf(&e.fixed, valIn, valCuts)); valMay <= free || vf1.ReferencedBytes <= free {
		t.Fatalf("the rewrite may write %d and copies %d live bytes, want more than the %d free bytes", valMay, vf1.ReferencedBytes, free)
	}
	fsys.set(free)
	fsys.setEnforce(true)
	if err := e.Close(); err != nil {
		t.Fatalf("Close = %v, want nil: the flush fits", err)
	}
	fsys.setEnforce(false)
	f := e.fixed
	reopened := mustOpen(t, options(fsys, f, nil))
	if rec, err := reopened.DurableApplied(); err != nil || string(rec) != "closed" {
		t.Fatalf("DurableApplied after reopen = (%q, %v), want %q", rec, err, "closed")
	}
	if _, found, err := reopened.Get([]byte("drop/0000")); err != nil || found {
		t.Fatalf("drop/0000 after reopen = (%t, %v), want deleted", found, err)
	}
}
