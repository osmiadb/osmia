package engine

import (
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

func liveAt(id base.TimelineID, now *time.Duration) LiveTimeline {
	return LiveTimeline{
		ID:     id,
		Now:    func() time.Duration { return *now },
		WakeAt: func(rem time.Duration) time.Time { return Start.Add(*now + max(0, rem)) },
	}
}

func TestForeignTimelineRebaseBothDirectionsAndOneShotPersistence(t *testing.T) {
	t.Run("recorded ahead of localNow re-bases down and persists once", func(t *testing.T) {
		mem := vfs.NewMem()
		f := testFixed()
		up := 5000 * time.Hour
		o := options(mem, f, nil)
		o.Timeline = liveAt(base.TimelineID{1}, &up)
		e := mustOpen(t, o)
		mustWrite(t, e, "", set("a", "1"), set("b", "1"), set("c", "1"))
		mustFlush(t, e)
		mustWrite(t, e, "", delRange("b", "c"))
		mustSteps(t, e)
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}

		// Reopen on foreign timeline with localNow = 0.
		up = 0
		o.Timeline = liveAt(base.TimelineID{2}, &up)
		e = mustOpen(t, o)
		genAfterRebase := e.current().Generation()
		origin := base.UptimeOrigin()
		if got := e.current().NewestTime(); !got.Equal(origin) {
			t.Fatalf("newest after foreign re-base = %v, want %v", got, origin)
		}
		if id, ok := e.current().TimelineID(); !ok || id != (base.TimelineID{2}) {
			t.Fatalf("timeline ID after foreign re-base = (%v, %t), want {2}", id, ok)
		}
		name := runNames(e.current(), 0)[0]
		df := fileOf(t, e, name)
		if !df.RangeDeleted.Equal(origin) {
			t.Fatalf("RangeDeleted after re-base = %v, want %v", df.RangeDeleted, origin)
		}
		if v, ok := df.Verified.Get(); !ok || !v.Equal(origin) {
			t.Fatalf("Verified after re-base = (%v, %t), want %v", v, ok, origin)
		}
		if st := nextStep(e.current(), false, e.tick(), false, &e.fixed); st.kind != StepNone {
			t.Fatalf("next step immediately after re-base = %+v, want StepNone", st)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}

		// Repeated < 20h zero-write restart keeps the persisted timeline ID and deadline.
		up = 10 * time.Hour
		e = mustOpen(t, o)
		if got := e.current().Generation(); got != genAfterRebase {
			t.Fatalf("generation changed on matching-timeline restart: got %d, want %d", got, genAfterRebase)
		}
		if got := fileOf(t, e, name).RangeDeleted; !got.Equal(origin) {
			t.Fatalf("RangeDeleted moved forward across matching restart: got %v, want %v", got, origin)
		}
		up = 20 * time.Hour
		if st := nextStep(e.current(), false, e.tick(), false, &e.fixed); st.kind != StepRewrite || st.row != RowUrgent {
			t.Fatalf("at 20h cumulative uptime after re-base, nextStep = %+v, want RowUrgent rewrite", st)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("recorded behind localNow re-bases up with zero urgent rewrite storm", func(t *testing.T) {
		mem := vfs.NewMem()
		f := testFixed()
		up := 10 * time.Hour
		o := options(mem, f, nil)
		o.Timeline = liveAt(base.TimelineID{1}, &up)
		e := mustOpen(t, o)
		mustWrite(t, e, "", set("a", "1"), set("b", "1"), set("c", "1"))
		mustFlush(t, e)
		mustWrite(t, e, "", delRange("b", "c"))
		mustSteps(t, e)
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}

		up = 5000 * time.Hour
		o.Timeline = liveAt(base.TimelineID{3}, &up)
		e = mustOpen(t, o)
		want := base.UptimeOrigin().Add(5000 * time.Hour)
		name := runNames(e.current(), 0)[0]
		df := fileOf(t, e, name)
		if !df.RangeDeleted.Equal(want) {
			t.Fatalf("RangeDeleted = %v, want %v", df.RangeDeleted, want)
		}
		if v, ok := df.Verified.Get(); !ok || !v.Equal(want) {
			t.Fatalf("Verified = (%v, %t), want %v", v, ok, want)
		}
		if st := nextStep(e.current(), false, e.tick(), false, &e.fixed); st.kind != StepNone {
			t.Fatalf("next step after forward foreign re-base = %+v, want StepNone", st)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestDeleteRangeElapsedOriginAndCoalescedOlderOrigin(t *testing.T) {
	up := 15 * time.Hour
	o := options(vfs.NewMem(), testFixed(), nil)
	o.Timeline = liveAt(base.TimelineID{1}, &up)
	e := mustOpen(t, o)
	mustWrite(t, e, "", set("a", "1"), set("b", "1"), set("c", "1"), set("d", "1"), set("e", "1"))
	mustFlush(t, e)

	// Negative Elapsed must be rejected before changing memtable state.
	if err := e.Write([]memtable.Op{memtable.DeleteRangeElapsed(keyRange("b", "c"), -time.Second)}, nil, nil); err == nil {
		t.Fatal("negative Elapsed was accepted")
	}

	// Positive Elapsed backdates RangeDeleted from current uptime.
	mustWrite(t, e, "", memtable.DeleteRangeElapsed(keyRange("b", "c"), 10*time.Hour))
	mustFlush(t, e)
	f1 := runNames(e.current(), 0)[0]
	wantBack := base.UptimeOrigin().Add(5 * time.Hour)
	if got := fileOf(t, e, f1).RangeDeleted; !got.Equal(wantBack) {
		t.Fatalf("RangeDeleted with Elapsed=10h at 15h = %v, want %v", got, wantBack)
	}

	// Elapsed larger than uptime since origin clamps at UptimeOrigin.
	mustWrite(t, e, "", memtable.DeleteRangeElapsed(keyRange("c", "d"), 100*time.Hour))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if ran, err := e.Step(); err != nil || !ran {
		t.Fatalf("flush Step = (%t, %v), want (true, nil)", ran, err)
	}
	if got := fileOf(t, e, f1).RangeDeleted; !got.Equal(base.UptimeOrigin()) {
		t.Fatalf("RangeDeleted with Elapsed=100h at 15h = %v, want origin %v", got, base.UptimeOrigin())
	}
	mustSteps(t, e)

	// Coalesced later-seq deletion with older backdated origin must win.
	mustWrite(t, e, "", set("p", "1"), set("q", "1"), set("r", "1"), set("s", "1"))
	mustFlush(t, e)
	target := runNames(e.current(), 0)[1]
	mustWrite(t, e, "", set("zz", "1"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	up = 20 * time.Hour
	mustWrite(t, e, "", memtable.DeleteRangeElapsed(keyRange("q", "r"), 0))
	up = 21 * time.Hour
	mustWrite(t, e, "", memtable.DeleteRangeElapsed(keyRange("q", "r"), 8*time.Hour))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	mustSteps(t, e)
	wantCoalesced := base.UptimeOrigin().Add(13 * time.Hour)
	if got := fileOf(t, e, target).RangeDeleted; !got.Equal(wantCoalesced) {
		t.Fatalf("coalesced later-seq older-origin RangeDeleted = %v, want %v", got, wantCoalesced)
	}
}

func TestVerifiedStampRulesAndMemtableAgeInvariant(t *testing.T) {
	up := 10 * time.Hour
	f := testFixed()
	f.Level0MergeRuns = 2
	o := options(vfs.NewMem(), f, nil)
	o.Timeline = liveAt(base.TimelineID{1}, &up)
	e := mustOpen(t, o)
	origin := base.UptimeOrigin()

	// StepFlush stamps oldestWrite (within 25m checkpoint wait), not later write/flush time.
	mustWrite(t, e, "", set("a", "1"), set("b", "1"), set("c", "1"))
	oldest := origin.Add(up)
	up += 24 * time.Minute
	mustWrite(t, e, "", set("d", "1"))
	mustFlush(t, e)
	r0 := runNames(e.current(), 0)[0]
	if got, ok := fileOf(t, e, r0).Verified.Get(); !ok || !got.Equal(oldest) {
		t.Fatalf("flush Verified = (%v, %t), want oldestWrite %v", got, ok, oldest)
	}
	if delta := e.current().NewestTime().Sub(oldest); delta > 25*time.Minute {
		t.Fatalf("State.newest - oldestWrite = %s, want <= 25m", delta)
	}

	// StepMergeLevel0 stamps min(Verified) across read inputs while moved files keep their own Verified.
	up = 12 * time.Hour
	mustWrite(t, e, "", set("x", "2"))
	mustFlush(t, e)
	if err := runStep(e, mergeLevel0); err != nil {
		t.Fatal(err)
	}
	merged := fileOf(t, e, runNames(e.current(), 6)[0])
	if got, ok := merged.Verified.Get(); !ok || !got.Equal(oldest) {
		t.Fatalf("merge Verified = (%v, %t), want min input %v", got, ok, oldest)
	}

	// StepRewrite without keptDelete advances Verified to current engine time.
	up = 150 * time.Hour
	e.tick()
	if err := runRewrite(e, merged.Name); err != nil {
		t.Fatal(err)
	}
	rewritten := fileOf(t, e, runNames(e.current(), 6)[0])
	wantNow := origin.Add(150 * time.Hour)
	if got, ok := rewritten.Verified.Get(); !ok || !got.Equal(wantNow) {
		t.Fatalf("rewrite without keptDelete Verified = (%v, %t), want %v", got, ok, wantNow)
	}

	// StepRewrite with keptDelete (because older level holds key) stamps
	// min(now, olderMinVerified).
	up = 200 * time.Hour
	names := layout(t, e, levelSpecs{
		3: {{file(mark("k"), val("m", "3"))}},
		5: {{file(val("k", "5"))}},
	})
	oldIn := origin.Add(160 * time.Hour)
	olderFileV := origin.Add(120 * time.Hour)
	testStep(t, e, nil, func(b *manifest.Builder, cur *manifest.State) {
		r3 := cur.Runs(3)[0]
		fs3 := slices.Clone(r3.Files())
		fs3[0].Verified = opt.Some(oldIn)
		nr3, err := manifest.NewRun(slices.Clone(r3.Slices()), fs3)
		if err != nil {
			t.Fatal(err)
		}
		r5 := cur.Runs(5)[0]
		fs5 := slices.Clone(r5.Files())
		fs5[0].Verified = opt.Some(olderFileV)
		nr5, err := manifest.NewRun(slices.Clone(r5.Slices()), fs5)
		if err != nil {
			t.Fatal(err)
		}
		b.SetRuns(3, []*manifest.Run{nr3})
		b.SetRuns(5, []*manifest.Run{nr5})
	})
	e.tick()
	if err := runRewrite(e, names[3][0][0]); err != nil {
		t.Fatal(err)
	}
	kept := fileOf(t, e, runNames(e.current(), 3)[0])
	if got, ok := kept.Verified.Get(); !ok || !got.Equal(olderFileV) {
		t.Fatalf("rewrite with keptDelete Verified = (%v, %t), want older file Verified %v", got, ok, olderFileV)
	}

	// StepRewriteValue clears RangeDeleted and stamps current engine time.
	vf := valueFixed()
	vup := 2 * time.Hour
	vo := options(vfs.NewMem(), vf, nil)
	vo.Timeline = liveAt(base.TimelineID{1}, &vup)
	ve := mustOpen(t, vo)
	id, _, _ := valueRewriteState(t, ve, "a1", "a2", "a3", "a4")
	vup = 40 * time.Hour
	ve.tick()
	ve.steps.lock()
	err := ve.rewriteValue(ve.current(), step{kind: StepRewriteValue, row: RowRewrite, value: id}, false, &Result{})
	ve.steps.unlock()
	if err != nil {
		t.Fatal(err)
	}
	gotVF, ok := ve.current().ValueFile(id)
	if !ok {
		t.Fatal("copied value file missing")
	}
	if !gotVF.RangeDeleted.IsZero() {
		t.Fatalf("value file RangeDeleted = %v, want zero", gotVF.RangeDeleted)
	}
	if v, ok := gotVF.Verified.Get(); !ok || !v.Equal(origin.Add(40*time.Hour)) {
		t.Fatalf("value file Verified = (%v, %t), want %v", v, ok, origin.Add(40*time.Hour))
	}
}

func TestRewriteDueAndOldestPlaceFirstTieBreaking(t *testing.T) {
	f := testFixed()
	origin := base.UptimeOrigin()
	now := origin.Add(200 * time.Hour)

	makeFile := func(name string, delAt time.Time, ver time.Time) *manifest.Run {
		fn := base.FileNameOf(base.DataFile, []byte(name))
		r, err := manifest.NewRun(
			[]base.Slice{{File: fn, Range: keyRange("a", "z")}},
			[]manifest.DataFile{{Name: fn, Size: 100, Items: 1, RangeDeleted: delAt, Verified: opt.Some(ver)}},
		)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}

	// Same urgent deadline (now): L6 wins over L1, L1 over L0[0], L0[0] over L0[1], L0[1] over value file.
	l0a := makeFile("l0a", time.Time{}, now.Add(-f.OldVersionRewriteUrgentAge))
	l0b := makeFile("l0b", time.Time{}, now.Add(-f.OldVersionRewriteUrgentAge))
	l1 := makeFile("l1", time.Time{}, now.Add(-f.OldVersionRewriteUrgentAge))
	l6 := makeFile("l6", time.Time{}, now.Add(-f.OldVersionRewriteUrgentAge))
	vf := manifest.ValueFile{
		ID: 1, Name: base.FileNameOf(base.ValueFile, []byte("vf1")),
		Size: 100, Values: 1, ValueBytes: 50, ReferencedBytes: 50,
		Smallest: []byte("a"), Largest: []byte("z"),
		Verified: opt.Some(now.Add(-f.OldVersionRewriteUrgentAge)),
	}

	build := func(l6r, l1r *manifest.Run, l0rs []*manifest.Run, vfs []manifest.ValueFile) *manifest.State {
		b := manifest.Empty().Edit()
		if l6r != nil {
			b.SetRuns(6, []*manifest.Run{l6r})
		}
		if l1r != nil {
			b.SetRuns(1, []*manifest.Run{l1r})
		}
		if len(l0rs) > 0 {
			b.SetRuns(0, l0rs)
		}
		if len(vfs) > 0 {
			b.SetValueFiles(vfs)
			b.SetNextValueFileID(2)
		}
		s, err := b.Build()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	check := func(label string, s *manifest.State, wantFile base.FileName, wantVF base.ValueFileID, wantRow Row, wantByVer bool) {
		t.Helper()
		st := nextStep(s, false, now, false, &f)
		if st.row != wantRow || st.file != wantFile || st.value != wantVF || st.byVerified != wantByVer {
			t.Fatalf("%s: nextStep = %+v, want row=%s file=%s vf=%d byVerified=%t", label, st, wantRow, wantFile, wantVF, wantByVer)
		}
	}

	nameOf := func(r *manifest.Run) base.FileName { return r.Files()[0].Name }
	check("L6 beats all", build(l6, l1, []*manifest.Run{l0a, l0b}, []manifest.ValueFile{vf}), nameOf(l6), 0, RowUrgent, true)
	check("L1 beats L0", build(nil, l1, []*manifest.Run{l0a, l0b}, []manifest.ValueFile{vf}), nameOf(l1), 0, RowUrgent, true)
	check("L0[0] beats L0[1]", build(nil, nil, []*manifest.Run{l0a, l0b}, []manifest.ValueFile{vf}), nameOf(l0a), 0, RowUrgent, true)
	check("L0[1] beats value file", build(nil, nil, []*manifest.Run{l0b}, []manifest.ValueFile{vf}), nameOf(l0b), 0, RowUrgent, true)
	check("value file chosen last", build(nil, nil, nil, []manifest.ValueFile{vf}), base.FileName{}, 1, RowUrgent, true)

	// Earlier RangeDeleted deadline beats later Verified deadline in RowRewrite.
	byDel := makeFile("del", now.Add(-f.RewriteStartAge-time.Hour), now)
	byVer := makeFile("ver", time.Time{}, now.Add(-f.OldVersionRewriteStartAge))
	check("earliest deadline wins", build(nil, nil, []*manifest.Run{byVer, byDel}, nil), nameOf(byDel), 0, RowRewrite, false)
}

func TestShadowCursorDropsShadowedItemsAndEmptiesRun(t *testing.T) {
	vf := valueFixed()
	up := time.Hour
	o := options(vfs.NewMem(), vf, nil)
	o.Timeline = liveAt(base.TimelineID{1}, &up)
	e := mustOpen(t, o)

	// Write enough large values in one group (creates ValueFile) plus a small value a1.
	bigKeys := keysOf("k", 4)
	ops := append(sets(bigKeys, 'v', 8), set("a1", "old"))
	mustWrite(t, e, "", ops...)
	mustFlush(t, e)
	oldFiles := runNames(e.current(), 0)
	vfs := valueFilesOf(e)
	if len(vfs) != 1 {
		t.Fatalf("expected 1 value file, got %d", len(vfs))
	}
	vfID := vfs[0].ID

	// Shadow every item in the older run (a1 by value, k1..k4 by tombstone).
	shadow := []memtable.Op{set("a1", "new")}
	for _, k := range bigKeys {
		shadow = append(shadow, del(k))
	}
	mustWrite(t, e, "", shadow...)
	mustFlush(t, e)

	// Rewrite each file of the older run: shadowCursor drops all items and removes the run.
	for _, f := range oldFiles {
		if err := runRewrite(e, f); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(e.current().Runs(0)); got != 1 {
		t.Fatalf("expected empty run removed leaving 1 run, got %d (oldFiles=%d)", got, len(oldFiles))
	}
	afterVF, ok := e.current().ValueFile(vfID)
	if !ok {
		t.Fatal("expected value file metadata to remain until value rewrite")
	}
	if afterVF.ReferencedBytes != 0 {
		t.Fatalf("expected dropped shadowed ValueRef to lower ReferencedBytes to 0, got %d", afterVF.ReferencedBytes)
	}
	mustContain(t, e, map[string]string{"a1": "new"}, bigKeys...)
}

func TestKeptDeleteAndShadowedItemModel168h(t *testing.T) {
	var up time.Duration
	f := testFixed()
	o := options(vfs.NewMem(), f, nil)
	o.Timeline = liveAt(base.TimelineID{1}, &up)
	e := mustOpen(t, o)

	// Write old value in L6 and newer delete mark in L0.
	layout(t, e, levelSpecs{
		6: {{file(val("k", "OLD_SECRET_VALUE"))}},
		0: {{file(mark("k"))}},
	})
	// Advance past OldVersionRewriteUrgentAge (160h < 168h).
	up = f.OldVersionRewriteUrgentAge
	e.tick()

	// Step 1: oldest-place-first rewrites L6 first, shadowCursor drops OLD_SECRET_VALUE, L6 vanishes.
	// Step 2: L0 tombstone rewrite sees no older item via olderCursor, drops tombstone, L0 vanishes.
	n := mustSteps(t, e)
	if n != 2 {
		t.Fatalf("expected 2 steps to erase shadowed value and tombstone, got %d", n)
	}
	if len(e.current().Runs(6)) != 0 || len(e.current().Runs(0)) != 0 {
		t.Fatalf("expected both L6 and L0 empty, got L6=%d L0=%d", len(e.current().Runs(6)), len(e.current().Runs(0)))
	}
	mustContain(t, e, map[string]string{}, "k")
}

func setRunVerified(t *testing.T, e *Engine, level, runIdx int, v time.Time) {
	t.Helper()
	testStep(t, e, nil, func(b *manifest.Builder, cur *manifest.State) {
		runs := slices.Clone(cur.Runs(level))
		r := runs[runIdx]
		fs := slices.Clone(r.Files())
		for i := range fs {
			fs[i].Verified = opt.Some(v)
		}
		nr, err := manifest.NewRun(slices.Clone(r.Slices()), fs)
		if err != nil {
			t.Fatal(err)
		}
		runs[runIdx] = nr
		b.SetRuns(level, runs)
	})
}

func TestRewriteKeptDeleteTerminatesWhenOlderSliceSpansWithoutKey(t *testing.T) {
	f := testFixed()
	origin := base.UptimeOrigin()
	for _, tc := range []struct {
		name string
		age  time.Duration
		row  Row
	}{
		{name: "start age", age: f.OldVersionRewriteStartAge, row: RowRewrite},
		{name: "urgent age", age: f.OldVersionRewriteUrgentAge, row: RowUrgent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := time.Duration(0)
			o := options(vfs.NewMem(), f, nil)
			o.Timeline = liveAt(base.TimelineID{1}, &up)
			e := mustOpen(t, o)
			// Older L6 slice spans [a, z] without actually holding k.
			layout(t, e, levelSpecs{
				0: {{file(mark("k"))}},
				6: {{file(val("a", "va"), val("z", "vz"))}},
			})
			setRunVerified(t, e, 0, 0, origin)
			setRunVerified(t, e, 6, 0, origin.Add(20*time.Hour))

			up = tc.age
			e.tick()
			st := nextStep(e.current(), false, e.tick(), false, &e.fixed)
			if st.kind != StepRewrite || st.row != tc.row {
				t.Fatalf("nextStep = %+v, want StepRewrite %s", st, tc.row)
			}
			// Exactly 1 rewrite must drop D(k) and remove the L0 run with zero loop.
			if n := mustSteps(t, e); n != 1 {
				t.Fatalf("expected 1 rewrite step (no loop), got %d", n)
			}
			if got := len(e.current().Runs(0)); got != 0 {
				t.Fatalf("expected L0 tombstone run dropped, got %d runs", got)
			}
			mustContain(t, e, map[string]string{"a": "va", "z": "vz"}, "k")
		})
	}
}

func TestRewriteKeptDeleteAdvancesToOlderFileVerified(t *testing.T) {
	f := testFixed()
	origin := base.UptimeOrigin()
	for _, tc := range []struct {
		name string
		age  time.Duration
		row  Row
	}{
		{name: "start age", age: f.OldVersionRewriteStartAge, row: RowRewrite},
		{name: "urgent age", age: f.OldVersionRewriteUrgentAge, row: RowUrgent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := time.Duration(0)
			o := options(vfs.NewMem(), f, nil)
			o.Timeline = liveAt(base.TimelineID{1}, &up)
			e := mustOpen(t, o)
			// F_new (L0[0]) holds D(k) with Verified=0h while F_old (L6) holds V(k) with Verified=20h.
			// Using 20h ensures F_old is not yet due for RowRewrite (20h+144h=164h) when F_new hits RowUrgent (160h).
			layout(t, e, levelSpecs{
				0: {{file(mark("k"))}},
				6: {{file(val("k", "OLD_VAL"))}},
			})
			olderV := origin.Add(20 * time.Hour)
			setRunVerified(t, e, 0, 0, origin)
			setRunVerified(t, e, 6, 0, olderV)

			up = tc.age
			e.tick()
			if st := nextStep(e.current(), false, e.tick(), false, &e.fixed); st.kind != StepRewrite || st.row != tc.row {
				t.Fatalf("nextStep at %s = %+v, want StepRewrite %s", tc.age, st, tc.row)
			}
			// F_new rewrites ONCE, keeps D(k), advances Verified to F_old.Verified (20h), and stops.
			if n := mustSteps(t, e); n != 1 {
				t.Fatalf("expected 1 rewrite advancing Verified to F_old.Verified (no loop), got %d", n)
			}
			l0File := fileOf(t, e, runNames(e.current(), 0)[0])
			if got, ok := l0File.Verified.Get(); !ok || !got.Equal(olderV) {
				t.Fatalf("F_new Verified after rewrite = (%v, %t), want F_old.Verified %v", got, ok, olderV)
			}
			if st := nextStep(e.current(), false, e.tick(), false, &e.fixed); st.kind != StepNone {
				t.Fatalf("expected StepNone after advancing Verified, got %+v", st)
			}

			// At F_old.Verified + age, F_old rewrites first (dropping V(k)) and F_new second (dropping D(k)).
			up = 20*time.Hour + tc.age
			e.tick()
			if n := mustSteps(t, e); n != 2 {
				t.Fatalf("expected 2 steps at F_old.Verified+%s, got %d", tc.age, n)
			}
			if len(e.current().Runs(6)) != 0 || len(e.current().Runs(0)) != 0 {
				t.Fatalf("expected L6 and L0 empty, got L6=%d L0=%d", len(e.current().Runs(6)), len(e.current().Runs(0)))
			}
			mustContain(t, e, map[string]string{}, "k")
		})
	}
}

func TestOlderCursorTakesMinVerifiedAcrossMultipleOlderFiles(t *testing.T) {
	f := testFixed()
	origin := base.UptimeOrigin()
	up := 200 * time.Hour
	o := options(vfs.NewMem(), f, nil)
	o.Timeline = liveAt(base.TimelineID{1}, &up)
	e := mustOpen(t, o)
	names := layout(t, e, levelSpecs{
		0: {{file(mark("k"))}, {file(mark("k"))}},
		6: {{file(val("k", "old"))}},
	})
	setRunVerified(t, e, 0, 1, origin)
	setRunVerified(t, e, 0, 0, origin.Add(50*time.Hour))
	minOlderV := origin.Add(10 * time.Hour)
	setRunVerified(t, e, 6, 0, minOlderV)
	e.tick()
	if err := runRewrite(e, names[0][1][0]); err != nil {
		t.Fatal(err)
	}
	gotFile := fileOf(t, e, runNames(e.current(), 0)[1])
	if got, ok := gotFile.Verified.Get(); !ok || !got.Equal(minOlderV) {
		t.Fatalf("Verified with multiple older files = (%v, %t), want min older %v", got, ok, minOlderV)
	}
}

func TestShadowCursorDropsShadowedDelete(t *testing.T) {
	f := testFixed()
	up := time.Hour
	o := options(vfs.NewMem(), f, nil)
	o.Timeline = liveAt(base.TimelineID{1}, &up)
	e := mustOpen(t, o)
	names := layout(t, e, levelSpecs{
		0: {{file(mark("k"))}, {file(mark("k"))}},
		6: {{file(val("k", "old"))}},
	})
	if err := runRewrite(e, names[0][0][0]); err != nil {
		t.Fatal(err)
	}
	// Shadowed delete in L0[0] was dropped leaving only L0[1].
	if got := len(e.current().Runs(0)); got != 1 {
		t.Fatalf("expected shadowed delete run removed leaving 1 L0 run, got %d", got)
	}
	mustContain(t, e, map[string]string{}, "k")
}

func TestInspectModeWritesNothingAndSchedulesNoRewrites(t *testing.T) {
	mem := vfs.NewMem()
	f := testFixed()
	var up time.Duration
	o := options(mem, f, nil)
	o.Timeline = liveAt(base.TimelineID{1}, &up)
	e := mustOpen(t, o)
	mustWrite(t, e, "", set("a", "1"), set("b", "1"), set("c", "1"))
	mustFlush(t, e)
	mustWrite(t, e, "", delRange("b", "c"))
	mustFlush(t, e)
	genBefore := e.current().Generation()
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	for _, mode := range []TimelineMode{InspectMode{}, nil} {
		io := Options{FS: mem, Dir: dir, Fixed: f, Group: firstByte, Clock: NewTestClock(), Timeline: mode}
		ie, err := Open(io)
		if err != nil {
			t.Fatalf("InspectMode Open(%T): %v", mode, err)
		}
		if got := ie.current().Generation(); got != genBefore {
			t.Fatalf("InspectMode(%T) changed generation from %d to %d", mode, genBefore, got)
		}
		if p, err := ie.Plan(); err != nil || p != (Plan{}) {
			t.Fatalf("InspectMode(%T) Plan = (%+v, %v), want zero Plan", mode, p, err)
		}
		if ran, err := ie.Step(); err != nil || ran {
			t.Fatalf("InspectMode(%T) Step = (%t, %v), want (false, nil)", mode, ran, err)
		}
		if err := ie.Close(); err != nil {
			t.Fatalf("InspectMode(%T) Close: %v", mode, err)
		}
	}
}
