//go:build osmiatest

package harness

import (
	"encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestCrashpointDiskFullFiveStatesCachedVsUncached(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC)
	curBoundary := 0
	rec := &recorder{mark: func() int { return curBoundary }}

	// Record a non-exempt INSERT that is invoked at boundary 3 and fails with
	// DISK_FULL at boundary 4, after AckMark at boundary 2 and before ClearMark
	// at boundary 5. Under the live window progression, the same event prefix
	// evaluates differently depending on which disk marks are <= b.
	req := history.Request{
		Life: 0,
		Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t0 (k, w, b, n) VALUES (1, 'w', NULL, 1)"}}},
	}
	curBoundary = 1
	winIdx := rec.recordSpaceSet(0, history.DiskSpaceMark{ServerTime: t0, SpaceGen: 1, StopBytes: 100, AvailBytes: 50})
	curBoundary = 2
	rec.recordSpaceAck(winIdx, history.DiskSpaceMark{ServerTime: t0.Add(time.Second), SpaceGen: 2, StopBytes: 100, AvailBytes: 50})
	curBoundary = 3
	opID, err := rec.request(0, req)
	if err != nil {
		t.Fatal(err)
	}
	curBoundary = 4
	rec.answer(opID, 0, history.EndRequestEvent{
		Outcome: history.Fail,
		Code:    opt.Some("resource_exhausted"),
		Reason:  opt.Some(reasons.DiskFull.Reason()),
	})
	curBoundary = 5
	rec.recordSpaceClear(winIdx, history.DiskSpaceMark{ServerTime: t0.Add(2 * time.Second), SpaceGen: 3, StopBytes: 100, AvailBytes: 200})
	curBoundary = 6
	rec.recordSpaceClearAck(winIdx, history.DiskSpaceMark{ServerTime: t0.Add(3 * time.Second), SpaceGen: 4, StopBytes: 100, AvailBytes: 200})

	// Populate recording with 8 ops so validateScenarioMarks checks boundaries <= 8.
	recDisk := vfs.NewRecording(vfs.NewMem())
	for i := range 8 {
		if err := recDisk.Mkdir(string(rune('a' + i))); err != nil {
			t.Fatal(err)
		}
	}
	orig := &serverScenario{
		disk:     recDisk,
		rec:      rec,
		tenants:  []string{"t-a"},
		shardIDs: node.AllShardIDs(),
		commits:  []history.Commit{{LSN: 1}},
	}
	if err := validateScenarioMarks(orig); err != nil {
		t.Fatalf("validateScenarioMarks: %v", err)
	}

	states := []struct {
		name     string
		boundary int
		wantSet  bool
		wantAck  bool
		wantClr  bool
		wantDone bool
	}{
		{"before_set", 0, false, false, false, false},
		{"set_unacked", 1, true, false, false, false},
		{"full", 2, true, true, false, false},
		{"clear_unacked", 5, true, true, true, false},
		{"cleared", 6, true, true, true, true},
	}

	var prevSigs [][32]byte
	for _, st := range states {
		ws, sig := rec.spaceWindowsPrefix(st.boundary)
		if !st.wantSet {
			if len(ws) != 0 {
				t.Errorf("%s: got %d windows, want 0", st.name, len(ws))
			}
		} else {
			if len(ws) != 1 {
				t.Fatalf("%s: got %d windows, want 1", st.name, len(ws))
			}
			w := ws[0]
			if w.SetMark.IsSome() != st.wantSet || w.AckMark.IsSome() != st.wantAck || w.ClearMark.IsSome() != st.wantClr || w.ClearAckMark.IsSome() != st.wantDone {
				t.Errorf("%s: got (set=%v ack=%v clr=%v clrAck=%v), want (%v %v %v %v)",
					st.name, w.SetMark.IsSome(), w.AckMark.IsSome(), w.ClearMark.IsSome(), w.ClearAckMark.IsSome(),
					st.wantSet, st.wantAck, st.wantClr, st.wantDone)
			}
		}
		if slices.Contains(prevSigs, sig) {
			t.Errorf("%s: spaceSig collided with an earlier transition state", st.name)
		}
		prevSigs = append(prevSigs, sig)
	}

	// Verify cached vs uncached evalHist produce identical results across all 5
	// states, including when the same event prefix is evaluated with different
	// disk-space transition states (before_set vs full vs clear_unacked vs cleared).
	makeScenario := func(r *recorder) *serverScenario {
		return &serverScenario{
			disk:      recDisk,
			rec:       r,
			shardIDs:  node.AllShardIDs(),
			histCache: map[histMemoKey]*histMemoEntry{},
		}
	}
	cached := makeScenario(rec)
	var zeroLSNs crashLSNs
	for _, st := range states {
		gotVs, gotSc, err := cached.evalHist(st.boundary, zeroLSNs)
		if err != nil {
			t.Fatalf("%s cached evalHist (1st): %v", st.name, err)
		}
		gotVs2, gotSc2, err := cached.evalHist(st.boundary, zeroLSNs)
		if err != nil {
			t.Fatalf("%s cached evalHist (2nd): %v", st.name, err)
		}
		uncached := makeScenario(rec)
		wantVs, wantSc, err := uncached.evalHist(st.boundary, zeroLSNs)
		if err != nil {
			t.Fatalf("%s uncached evalHist: %v", st.name, err)
		}
		if !slices.Equal(gotVs, wantVs) || !slices.Equal(gotVs2, wantVs) {
			t.Errorf("%s: cached vs uncached violations differ: got=%v got2=%v want=%v", st.name, gotVs, gotVs2, wantVs)
		}
		if len(gotSc) != len(wantSc) || len(gotSc2) != len(wantSc) {
			t.Errorf("%s: cached vs uncached scenes differ: got=%v got2=%v want=%v", st.name, gotSc, gotSc2, wantSc)
		}
	}
	if len(cached.histCache) != len(states) {
		t.Errorf("histCache has %d entries for %d transition states, want %d (spaceSig must distinguish all 5 states)", len(cached.histCache), len(states), len(states))
	}

	// Prove histCache does NOT alias identical (histLen, consumeSig, lsns) across
	// distinct disk-space transition states by shifting the DISK_FULL failure op to
	// occur before SetMark on one scenario and inside [AckMark, ClearMark) on another.
	sameHist := &recorder{
		events: []history.Event{
			{Index: 0, Op: 0, Kind: history.InvokeRequestEvent{Request: req}},
			{Index: 1, Op: 0, Kind: history.EndRequestEvent{Outcome: history.Fail, Code: opt.Some("resource_exhausted"), Reason: opt.Some(reasons.DiskFull.Reason())}},
		},
		marks: []int{0, 0},
		spaceWindows: []recordedSpaceWindow{{
			window: history.DiskSpaceWindow{
				Life:         0,
				SetMark:      opt.Some(history.DiskSpaceMark{At: 0, ServerTime: t0, SpaceGen: 1, StopBytes: 100, AvailBytes: 50}),
				AckMark:      opt.Some(history.DiskSpaceMark{At: 0, ServerTime: t0, SpaceGen: 2, StopBytes: 100, AvailBytes: 50}),
				ClearMark:    opt.Some(history.DiskSpaceMark{At: 2, ServerTime: t0, SpaceGen: 3, StopBytes: 100, AvailBytes: 200}),
				ClearAckMark: opt.Some(history.DiskSpaceMark{At: 2, ServerTime: t0, SpaceGen: 4, StopBytes: 100, AvailBytes: 200}),
			},
			marks: diskSpaceBoundary{
				Set: opt.Some(1), Ack: opt.Some(2), Clear: opt.Some(3), ClearAck: opt.Some(4),
			},
		}},
	}
	aliasCheck := makeScenario(sameHist)
	vsBefore, _, err := aliasCheck.evalHist(0, zeroLSNs)
	if err != nil {
		t.Fatal(err)
	}
	vsFull, _, err := aliasCheck.evalHist(2, zeroLSNs)
	if err != nil {
		t.Fatal(err)
	}
	if len(vsBefore) == 0 {
		t.Fatalf("expected OP-2 violation for DISK_FULL before SetMark, got none")
	}
	if len(vsFull) != 0 {
		t.Fatalf("expected 0 violations for DISK_FULL inside full window, got %v", vsFull)
	}
	if got := len(aliasCheck.histCache); got != 2 {
		t.Fatalf("histCache aliased before_set and full with identical histLen/lsns: entries=%d, want 2", got)
	}

	// Verify validateScenarioMarks rejects backward, out-of-range, and mismatched
	// mark/boundary presence on disk space windows.
	badRec := &recorder{
		events: rec.history(),
		marks:  rec.marksSnapshot(),
		spaceWindows: []recordedSpaceWindow{{
			window: history.DiskSpaceWindow{Life: 0, SetMark: opt.Some(history.DiskSpaceMark{SpaceGen: 1}), AckMark: opt.Some(history.DiskSpaceMark{SpaceGen: 2})},
			marks:  diskSpaceBoundary{Set: opt.Some(4), Ack: opt.Some(2)},
		}},
	}
	badSc := &serverScenario{disk: recDisk, rec: badRec, commits: []history.Commit{{LSN: 1}}}
	if err := validateScenarioMarks(badSc); err == nil {
		t.Error("validateScenarioMarks accepted backward disk boundary, want error")
	}
	badRec.spaceWindows[0] = recordedSpaceWindow{
		window: history.DiskSpaceWindow{Life: 0, SetMark: opt.Some(history.DiskSpaceMark{SpaceGen: 1})},
		marks:  diskSpaceBoundary{Set: opt.Some(99)},
	}
	if err := validateScenarioMarks(badSc); err == nil {
		t.Error("validateScenarioMarks accepted out-of-range disk boundary, want error")
	}
	badRec.spaceWindows[0] = recordedSpaceWindow{
		window: history.DiskSpaceWindow{Life: 0, SetMark: opt.Some(history.DiskSpaceMark{SpaceGen: 1}), AckMark: opt.Some(history.DiskSpaceMark{SpaceGen: 2})},
		marks:  diskSpaceBoundary{Set: opt.Some(1)},
	}
	if err := validateScenarioMarks(badSc); err == nil {
		t.Error("validateScenarioMarks accepted AckMark without Ack boundary, want error")
	}
	badRec.spaceWindows[0] = recordedSpaceWindow{
		window: history.DiskSpaceWindow{Life: 0, SetMark: opt.Some(history.DiskSpaceMark{SpaceGen: 1})},
		marks:  diskSpaceBoundary{Set: opt.Some(1), Ack: opt.Some(2)},
	}
	if err := validateScenarioMarks(badSc); err == nil {
		t.Error("validateScenarioMarks accepted Ack boundary without AckMark, want error")
	}
}

func TestCrashpointSpaceWindowsRoundTrip(t *testing.T) {
	ctx := Context(t)
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, removedWALDir), 0o755); err != nil {
		t.Fatal(err)
	}
	disk := vfs.NewRecording(vfs.NewMem())
	walDir := filepath.Join(crashDataDir, serverWALDir)
	if err := vfs.MkdirAll(disk, walDir); err != nil {
		t.Fatal(err)
	}
	cl, err := commitlog.Open(disk, walDir, commitlog.Options{Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatal(err)
	}
	sl, err := cl.Shard(node.DefaultShardID)
	if err != nil {
		t.Fatal(err)
	}
	data, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(time.Unix(1, 0).UTC())})
	if err != nil {
		t.Fatal(err)
	}
	ticket := journaltest.MustAppend(t, ctx, sl, data)
	if err := sl.WaitCommitted(ctx, ticket); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(sl.Close(), cl.Close()); err != nil {
		t.Fatal(err)
	}
	recBytes, err := disk.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, crashRecordingFile), recBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	sha := digestScenarioFiles(recBytes, nil)

	t0 := time.Date(2026, 12, 23, 1, 2, 3, 456, time.UTC)
	want := recordedSpaceWindow{
		window: history.DiskSpaceWindow{
			Life:         2,
			SetMark:      opt.Some(history.DiskSpaceMark{At: 0, ServerTime: t0, SpaceGen: 1, StopBytes: 1000, AvailBytes: 500}),
			AckMark:      opt.Some(history.DiskSpaceMark{At: 0, ServerTime: t0.Add(time.Second), SpaceGen: 2, StopBytes: 1000, AvailBytes: 500}),
			ClearMark:    opt.Some(history.DiskSpaceMark{At: 1, ServerTime: t0.Add(2 * time.Second), SpaceGen: 3, StopBytes: 1000, AvailBytes: 1 << 40}),
			ClearAckMark: opt.Some(history.DiskSpaceMark{At: 1, ServerTime: t0.Add(3 * time.Second), SpaceGen: 4, StopBytes: 1000, AvailBytes: 1 << 40}),
		},
		marks: diskSpaceBoundary{
			Set: opt.Some(1), Ack: opt.Some(2), Clear: opt.Some(3), ClearAck: opt.Some(4),
		},
	}
	rec := &recorder{
		events:       []history.Event{{Index: 0, Op: 0, Kind: history.InvokeRequestEvent{Request: history.Request{Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}}}}}},
		marks:        []int{0},
		spaceWindows: []recordedSpaceWindow{want},
	}
	sc := &serverScenario{
		disk:     disk,
		rec:      rec,
		tenants:  []string{"t0"},
		shardIDs: node.AllShardIDs(),
		commits:  []history.Commit{{LSN: 1, Data: data}},
	}
	if err := saveServerScenario(dir, Seed(99), sc, sha); err != nil {
		t.Fatalf("saveServerScenario: %v", err)
	}
	loaded, loadedSeed, loadedSHA, err := loadServerScenario(ctx, dir)
	if err != nil {
		t.Fatalf("loadServerScenario: %v", err)
	}
	if loadedSeed != 99 || loadedSHA != sha {
		t.Fatalf("loadServerScenario got seed=%d sha=%s, want 99 and %s", loadedSeed, loadedSHA, sha)
	}
	gotWindows := loaded.rec.recordedSpaceWindowsSnapshot()
	if len(gotWindows) != 1 || gotWindows[0] != want {
		t.Fatalf("loadServerScenario spaceWindows = %+v, want [%+v]", gotWindows, want)
	}

	// Verify 5-state prefix reconstruction directly on the loaded scenario.
	for _, st := range []struct {
		name     string
		boundary int
		wantLen  int
		wantAck  bool
		wantClr  bool
		wantDone bool
	}{
		{"before_set", 0, 0, false, false, false},
		{"set_unacked", 1, 1, false, false, false},
		{"full", 2, 1, true, false, false},
		{"clear_unacked", 3, 1, true, true, false},
		{"cleared", 4, 1, true, true, true},
	} {
		ws, _ := loaded.rec.spaceWindowsPrefix(st.boundary)
		if len(ws) != st.wantLen {
			t.Fatalf("%s after loadServerScenario: got %d windows, want %d", st.name, len(ws), st.wantLen)
		}
		if st.wantLen == 1 {
			w := ws[0]
			if w.Life != want.window.Life || w.AckMark.IsSome() != st.wantAck || w.ClearMark.IsSome() != st.wantClr || w.ClearAckMark.IsSome() != st.wantDone {
				t.Errorf("%s after loadServerScenario: got %+v", st.name, w)
			}
			if st.wantAck && w.AckMark != want.window.AckMark {
				t.Errorf("%s AckMark = %+v, want %+v", st.name, w.AckMark, want.window.AckMark)
			}
			if st.wantClr && w.ClearMark != want.window.ClearMark {
				t.Errorf("%s ClearMark = %+v, want %+v", st.name, w.ClearMark, want.window.ClearMark)
			}
			if st.wantDone && w.ClearAckMark != want.window.ClearAckMark {
				t.Errorf("%s ClearAckMark = %+v, want %+v", st.name, w.ClearAckMark, want.window.ClearAckMark)
			}
		}
	}

	// A scenario JSON with AckMark set but AckBoundary omitted must fail loadServerScenario.
	badDir := t.TempDir()
	if err := os.Mkdir(filepath.Join(badDir, removedWALDir), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(badDir, crashRecordingFile), recBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, crashScenarioFile))
	if err != nil {
		t.Fatal(err)
	}
	var doc savedServerScenario
	if err := json.Unmarshal(raw, &doc, json.RejectUnknownMembers(true)); err != nil {
		t.Fatal(err)
	}
	doc.SpaceWindows[0].AckBoundary = opt.None[int]()
	badRaw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(badDir, crashScenarioFile), badRaw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := loadServerScenario(ctx, badDir); err == nil {
		t.Fatal("loadServerScenario accepted AckMark without AckBoundary, want error")
	}
}

func TestLifeSceneSnapshotsDeduplicatesAndPreservesPreKill(t *testing.T) {
	var snaps lifeSceneSnapshots
	snaps.record(0, check.Scenes{check.SceneDiskFullRejected: 2, check.SceneDiskFullReclaimAdmitted: 1})
	// Clean exit with higher count on life 0 must take max, not sum.
	snaps.record(0, check.Scenes{check.SceneDiskFullRejected: 3, check.SceneDiskFullResumed: 1})
	// Life 1 is independent and adds onto life 0.
	snaps.record(1, check.Scenes{check.SceneDiskFullRejected: 1})
	out := check.Scenes{}
	snaps.mergeInto(out)
	if out[check.SceneDiskFullRejected] != 4 || out[check.SceneDiskFullReclaimAdmitted] != 1 || out[check.SceneDiskFullResumed] != 1 {
		t.Fatalf("merged scenes = %v, want rejected=4 reclaim=1 resumed=1", out)
	}
}
