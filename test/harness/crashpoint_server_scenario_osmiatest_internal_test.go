//go:build osmiatest

package harness

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestSelectCrashTasksPartitioning(t *testing.T) {
	ops := make([]vfs.Op, 2000)
	for i := range ops {
		if i%500 == 0 {
			ops[i] = vfs.Op{Kind: vfs.OpRename, Path: "/a", NewPath: "/b"}
		} else {
			ops[i] = vfs.Op{Kind: vfs.OpWrite, Path: "/data/wal/000001.wal"}
		}
	}
	all := buildCrashTasks(Seed(4), ops)
	if len(all) <= len(ops)+1 {
		t.Fatalf("expected critical ops to expand tasks beyond %d, got %d", len(ops)+1, len(all))
	}

	for _, n := range []int{1, 2, 3, 4, 6} {
		t.Run(fmt.Sprintf("width_%d", n), func(t *testing.T) {
			seen := make(map[string]int, len(all))
			blockOwner := make(map[int]int)
			for k := range n {
				selected := selectCrashTasks(all, FaultPart{Index: k, Total: n})
				for _, task := range selected {
					key := fmt.Sprintf("%d:%s", task.b, task.fate.name)
					seen[key]++
					block := task.b / crashBoundaryBlock
					if prev, ok := blockOwner[block]; ok && prev != k {
						t.Fatalf("block %d split across shards %d and %d", block, prev, k)
					}
					blockOwner[block] = k
				}
			}
			if len(seen) != len(all) {
				t.Fatalf("partition covered %d unique tasks, want %d", len(seen), len(all))
			}
			for key, count := range seen {
				if count != 1 {
					t.Fatalf("task %s appeared %d times, want 1", key, count)
				}
			}
		})
	}

	// Small scenario (< 512 ops) still covers every task once across 4 shards.
	small := buildCrashTasks(Seed(4), ops[:100])
	totalSmall := 0
	for k := range 4 {
		sel := selectCrashTasks(small, FaultPart{Index: k, Total: 4})
		if k == 0 && len(sel) != len(small) {
			t.Fatalf("small shard 0 got %d tasks, want %d", len(sel), len(small))
		}
		if k > 0 && len(sel) != 0 {
			t.Fatalf("small shard %d got %d tasks, want 0", k, len(sel))
		}
		totalSmall += len(sel)
	}
	if totalSmall != len(small) {
		t.Fatalf("small union got %d tasks, want %d", totalSmall, len(small))
	}
}

func TestResolveCrashPointsConfig(t *testing.T) {
	cfg, err := resolveCrashPointsConfig("", "", "", "")
	if err != nil {
		t.Fatalf("default err=%v", err)
	}
	if _, ok := cfg.(crashDefaultConfig); !ok {
		t.Fatalf("default: got %T, want crashDefaultConfig", cfg)
	}
	cfg, err = resolveCrashPointsConfig("/rec", "", "", "")
	if err != nil {
		t.Fatalf("record err=%v", err)
	}
	if got, ok := cfg.(crashRecordConfig); !ok || got.recordDir != "/rec" {
		t.Fatalf("record: got %#v (%T)", cfg, cfg)
	}
	cfg, err = resolveCrashPointsConfig("", "/sc", "2/4", "/rep.json")
	if err != nil {
		t.Fatalf("replay err=%v", err)
	}
	if got, ok := cfg.(crashReplayConfig); !ok || got.scenarioDir != "/sc" || got.part != (FaultPart{Index: 2, Total: 4}) || got.reportPath != "/rep.json" {
		t.Fatalf("replay: got %#v (%T)", cfg, cfg)
	}

	for _, tc := range []struct {
		name, rec, sc, part, rep string
	}{
		{"record with scenario", "/r", "/s", "", ""},
		{"record with part", "/r", "", "0/2", ""},
		{"record with report", "/r", "", "", "/rep"},
		{"part without scenario", "", "", "0/2", ""},
		{"report without scenario", "", "", "", "/rep"},
		{"invalid part", "", "/s", "4/4", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := resolveCrashPointsConfig(tc.rec, tc.sc, tc.part, tc.rep); err == nil {
				t.Fatalf("expected error for %+v", tc)
			}
		})
	}
}

func TestCrashPointsMergeReports(t *testing.T) {
	const shaA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const shaB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

	t.Run("valid_dual_cohort", func(t *testing.T) {
		dir := t.TempDir()
		for k := range 4 {
			if err := writeCrashPartReport(filepath.Join(dir, fmt.Sprintf("cpu1-%d.json", k)), FaultPart{Index: k, Total: 4}, 1, shaA, 100, 25); err != nil {
				t.Fatal(err)
			}
		}
		for k := range 2 {
			if err := writeCrashPartReport(filepath.Join(dir, fmt.Sprintf("cpu4-%d.json", k)), FaultPart{Index: k, Total: 2}, 4, shaA, 100, 50); err != nil {
				t.Fatal(err)
			}
		}
		cohorts, sha, total, err := mergeCrashPartReports(dir)
		if err != nil {
			t.Fatal(err)
		}
		want := []crashCohortSummary{
			{cpu: 1, partTotal: 4, checkedTasks: 100},
			{cpu: 4, partTotal: 2, checkedTasks: 100},
		}
		if sha != shaA || total != 100 || !slices.Equal(cohorts, want) {
			t.Fatalf("got sha=%s total=%d cohorts=%+v, want %+v", sha, total, cohorts, want)
		}
	})

	t.Run("merge_errors", func(t *testing.T) {
		if _, _, _, err := mergeCrashPartReports(t.TempDir()); err == nil {
			t.Error("empty directory succeeded, want error")
		}

		shaDir := t.TempDir()
		if err := writeCrashPartReport(filepath.Join(shaDir, "p0.json"), FaultPart{Index: 0, Total: 2}, 1, shaA, 10, 5); err != nil {
			t.Fatal(err)
		}
		if err := writeCrashPartReport(filepath.Join(shaDir, "p1.json"), FaultPart{Index: 1, Total: 2}, 1, shaB, 10, 5); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := mergeCrashPartReports(shaDir); err == nil {
			t.Error("SHA mismatch succeeded, want error")
		}

		missingDir := t.TempDir()
		if err := writeCrashPartReport(filepath.Join(missingDir, "p0.json"), FaultPart{Index: 0, Total: 2}, 1, shaA, 10, 10); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := mergeCrashPartReports(missingDir); err == nil {
			t.Error("missing part succeeded, want error")
		}

		dupDir := t.TempDir()
		if err := writeCrashPartReport(filepath.Join(dupDir, "a.json"), FaultPart{Index: 0, Total: 2}, 1, shaA, 10, 5); err != nil {
			t.Fatal(err)
		}
		if err := writeCrashPartReport(filepath.Join(dupDir, "b.json"), FaultPart{Index: 0, Total: 2}, 1, shaA, 10, 5); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := mergeCrashPartReports(dupDir); err == nil {
			t.Error("duplicate part succeeded, want error")
		}

		sumDir := t.TempDir()
		if err := writeCrashPartReport(filepath.Join(sumDir, "p0.json"), FaultPart{Index: 0, Total: 2}, 1, shaA, 10, 4); err != nil {
			t.Fatal(err)
		}
		if err := writeCrashPartReport(filepath.Join(sumDir, "p1.json"), FaultPart{Index: 1, Total: 2}, 1, shaA, 10, 5); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := mergeCrashPartReports(sumDir); err == nil {
			t.Error("checked != total succeeded, want error")
		}

		totalDir := t.TempDir()
		if err := writeCrashPartReport(filepath.Join(totalDir, "p0.json"), FaultPart{Index: 0, Total: 2}, 1, shaA, 10, 5); err != nil {
			t.Fatal(err)
		}
		if err := writeCrashPartReport(filepath.Join(totalDir, "p1.json"), FaultPart{Index: 1, Total: 2}, 1, shaA, 12, 7); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := mergeCrashPartReports(totalDir); err == nil {
			t.Error("total_tasks mismatch succeeded, want error")
		}

		cohortTotalDir := t.TempDir()
		if err := writeCrashPartReport(filepath.Join(cohortTotalDir, "p0.json"), FaultPart{Index: 0, Total: 2}, 1, shaA, 10, 5); err != nil {
			t.Fatal(err)
		}
		if err := writeCrashPartReport(filepath.Join(cohortTotalDir, "p1.json"), FaultPart{Index: 1, Total: 3}, 1, shaA, 10, 5); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := mergeCrashPartReports(cohortTotalDir); err == nil {
			t.Error("part_total mismatch within cohort succeeded, want error")
		}

		unknownFieldDir := t.TempDir()
		raw := fmt.Sprintf(`{"part_index":0,"part_total":1,"cpu":1,"recording_sha256":%q,"total_tasks":1,"checked_tasks":1,"extra":true}`, shaA)
		if err := os.WriteFile(filepath.Join(unknownFieldDir, "p0.json"), []byte(raw), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := mergeCrashPartReports(unknownFieldDir); err == nil {
			t.Error("unknown JSON field succeeded, want error")
		}
	})
}

// writeOneEntryRecording writes to dir the recording of a disk whose WAL has
// one committed entry, and returns the disk, the entry, and the bytes of the
// recording file.
func writeOneEntryRecording(t *testing.T, dir string) (*vfs.Recording, []byte, []byte) {
	t.Helper()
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
	ticket := journaltest.MustAppend(t, t.Context(), sl, data)
	if err := errors.Join(sl.WaitCommitted(t.Context(), ticket), sl.Close(), cl.Close()); err != nil {
		t.Fatal(err)
	}
	recBytes, err := disk.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, crashRecordingFile), recBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	return disk, data, recBytes
}

// A replay reads the scenario from its files, so the check of a post-drain
// probe must give the same violations after the save and the load.
func TestCrashScenarioSaveLoadKeepsAnsweredProbe(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, removedWALDir), 0o755); err != nil {
		t.Fatal(err)
	}
	disk, data, recBytes := writeOneEntryRecording(t, dir)
	req := history.Request{EntryPoint: history.EntryGRPC, Tag: opt.Some(postDrainProbeTag), Body: history.QueryRequest{Step: history.Step{SQL: "SELECT id, tag, statement FROM system.queries"}}}
	sc := &serverScenario{
		disk: disk,
		rec: &recorder{
			events: []history.Event{
				{Index: 0, Op: 0, Kind: history.InvokeRequestEvent{Request: req}},
				{Index: 1, Op: 0, Kind: history.EndRequestEvent{Outcome: history.Unknown, Error: opt.Some("connection reset")}},
			},
			marks: []int{0, 0},
		},
		shardIDs:    node.AllShardIDs(),
		commits:     []history.Commit{{LSN: 1, Data: data}},
		histCache:   map[histMemoKey]*histMemoEntry{},
		drainProbes: []drainedProbeRef{{opID: 0, selfTag: postDrainProbeTag}},
	}
	probeViolations := func(sc *serverScenario) []history.Violation {
		t.Helper()
		vs, _, err := sc.evalHist(2, crashLSNs{})
		if err != nil {
			t.Fatal(err)
		}
		return slices.DeleteFunc(slices.Clone(vs), func(v history.Violation) bool { return v.Invariant != "OP-3" })
	}
	recorded := probeViolations(sc)
	if len(recorded) != 1 {
		t.Fatalf("recorded scenario: got OP-3 violations %+v, want 1", recorded)
	}
	if err := saveServerScenario(dir, Seed(4), sc, digestScenarioFiles(recBytes, nil)); err != nil {
		t.Fatal(err)
	}
	loaded, _, _, err := loadServerScenario(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := probeViolations(loaded); len(got) != 1 {
		t.Fatalf("loaded scenario: got OP-3 violations %+v, want %+v", got, recorded)
	}
}

// The load of a crash scenario runs the light operations of completed events
// and then the post-drain probe, and the saved scenario keeps the probe.
func TestCrashScenarioSaveKeepsRecordedLightOpsAndProbe(t *testing.T) {
	NeedProcesses(t)
	dir := t.TempDir()
	sc, stopped, _, err := recordCrashScenarioToDir(Context(t), dir, Seed(4))
	if err != nil || len(stopped) > 0 {
		t.Fatalf("record the scenario: %v, %v", stopped, err)
	}
	if len(sc.drainProbes) == 0 {
		t.Fatal("the recorded scenario has no post-drain system.queries probe")
	}
	ops, err := history.Ops(sc.rec.history())
	if err != nil {
		t.Fatal(err)
	}
	for _, pfx := range []string{"m33.completed.alter.", "m33.completed.settle_emit.", "m33.completed.read."} {
		if !slices.ContainsFunc(ops, func(op history.Op) bool {
			if op.Request == nil {
				return false
			}
			tg, ok := op.Request.Tag.Get()
			return ok && strings.HasPrefix(tg, pfx) && op.Outcome == history.OK
		}) {
			t.Errorf("the recorded scenario has no OK op with tag prefix %q", pfx)
		}
	}
	loaded, _, _, err := loadServerScenario(Context(t), dir)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(loaded.drainProbes, sc.drainProbes) {
		t.Fatalf("loaded probes %+v, want %+v", loaded.drainProbes, sc.drainProbes)
	}
}

func TestCrashScenarioSaveLoadReplayMergeEndToEnd(t *testing.T) {
	ctx := Context(t)
	scenarioDir := t.TempDir()
	if err := os.Mkdir(filepath.Join(scenarioDir, removedWALDir), 0o755); err != nil {
		t.Fatal(err)
	}
	disk, data, recBytes := writeOneEntryRecording(t, scenarioDir)
	recPath := filepath.Join(scenarioDir, crashRecordingFile)
	sha := digestScenarioFiles(recBytes, nil)

	rec := &recorder{
		events: []history.Event{
			{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}}}}},
		},
		marks: []int{0},
		consumes: []history.ConsumeRecord{
			{Index: 0, At: 0, Worker: 0, Life: 0, Kind: history.ConsumeDelivery, Consumer: "c0", Conn: 1},
		},
	}
	sc := &serverScenario{
		disk:         disk,
		rec:          rec,
		consumeMarks: []consumeMark{{invoke: 0, done: 1}},
		tenants:      []string{"t1"},
		shardIDs:     node.AllShardIDs(),
		commits:      []history.Commit{{LSN: 1, Data: data}},
	}
	if err := saveServerScenario(scenarioDir, Seed(4), sc, sha); err != nil {
		t.Fatal(err)
	}

	loaded, loadedSeed, loadedSHA, err := loadServerScenario(ctx, scenarioDir)
	if err != nil {
		t.Fatal(err)
	}
	if loadedSeed != Seed(4) || loadedSHA != sha {
		t.Fatalf("loaded seed=%s sha=%s, want 4 and %s", loadedSeed, loadedSHA, sha)
	}
	if len(loaded.rec.history()) != 1 || !slices.Equal(loaded.rec.marksSnapshot(), []int{0}) || !slices.Equal(loaded.tenants, []string{"t1"}) || len(loaded.consumeMarks) != 1 || len(loaded.rec.consumeHistory()) != 1 {
		t.Fatalf("round-tripped scenario mismatch: hist=%d marks=%v tenants=%v cMarks=%v consumes=%d",
			len(loaded.rec.history()), loaded.rec.marksSnapshot(), loaded.tenants, loaded.consumeMarks, len(loaded.rec.consumeHistory()))
	}

	reportDir := t.TempDir()
	keepDir := t.TempDir()
	for k := range 2 {
		part := FaultPart{Index: k, Total: 2}
		res, gotSHA, total, checked, err := replayServerCrashPart(ctx, keepDir, scenarioDir, part, 2)
		if err != nil {
			t.Fatalf("replay part %s: %v", part, err)
		}
		if len(res.Violations) > 0 {
			t.Fatalf("replay part %s violations: %v", part, res.Violations)
		}
		if gotSHA != sha {
			t.Fatalf("replay part %s sha=%s want %s", part, gotSHA, sha)
		}
		if err := writeCrashPartReport(filepath.Join(reportDir, fmt.Sprintf("part-%d.json", k)), part, 1, gotSHA, total, checked); err != nil {
			t.Fatal(err)
		}
	}
	cohorts, mergedSHA, mergedTotal, err := mergeCrashPartReports(reportDir)
	if err != nil {
		t.Fatal(err)
	}
	if mergedSHA != sha || mergedTotal != len(buildCrashTasks(Seed(4), loaded.disk.Ops())) || len(cohorts) != 1 || cohorts[0].checkedTasks != mergedTotal {
		t.Fatalf("unexpected merged crash report: sha=%s total=%d cohorts=%+v", mergedSHA, mergedTotal, cohorts)
	}

	// Tampered recording.json must fail SHA verification on load.
	tamperedBytes := slices.Clone(recBytes)
	tamperedBytes = append(tamperedBytes, '\n')
	if err := os.WriteFile(recPath, tamperedBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := loadServerScenario(ctx, scenarioDir); err == nil || !strings.Contains(err.Error(), "recording_sha256 mismatch") {
		t.Fatalf("tampered recording.json err=%v, want recording_sha256 mismatch", err)
	}
	if err := os.WriteFile(recPath, recBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	// Adding a file in removed-wal/ must change the digest, fail loadServerScenario,
	// and fail mergeCrashPartReports when paired with the original digest.
	extraWAL := filepath.Join(scenarioDir, removedWALDir, "000002.wal")
	if err := os.WriteFile(extraWAL, []byte("alpha"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := loadServerScenario(ctx, scenarioDir); err == nil || !strings.Contains(err.Error(), "recording_sha256 mismatch") {
		t.Fatalf("added removed-wal file err=%v, want recording_sha256 mismatch", err)
	}
	addedFiles, err := readRemovedWALFiles(filepath.Join(scenarioDir, removedWALDir))
	if err != nil {
		t.Fatal(err)
	}
	addedSHA := digestScenarioFiles(recBytes, addedFiles)
	if addedSHA == sha {
		t.Fatalf("adding removed-wal file kept digest unchanged: %s", addedSHA)
	}
	tamperMergeDir := t.TempDir()
	if err := writeCrashPartReport(filepath.Join(tamperMergeDir, "part-0.json"), FaultPart{Index: 0, Total: 2}, 1, sha, mergedTotal, mergedTotal/2); err != nil {
		t.Fatal(err)
	}
	if err := writeCrashPartReport(filepath.Join(tamperMergeDir, "part-1.json"), FaultPart{Index: 1, Total: 2}, 1, addedSHA, mergedTotal, mergedTotal-mergedTotal/2); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := mergeCrashPartReports(tamperMergeDir); err == nil {
		t.Fatal("mergeCrashPartReports succeeded with divergent removed-wal digest, want error")
	}

	// Modifying bytes of a file in removed-wal/ must also change the digest,
	// fail loadServerScenario, and fail mergeCrashPartReports.
	if err := os.WriteFile(extraWAL, []byte("beta!"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := loadServerScenario(ctx, scenarioDir); err == nil || !strings.Contains(err.Error(), "recording_sha256 mismatch") {
		t.Fatalf("modified removed-wal file err=%v, want recording_sha256 mismatch", err)
	}
	modFiles, err := readRemovedWALFiles(filepath.Join(scenarioDir, removedWALDir))
	if err != nil {
		t.Fatal(err)
	}
	modSHA := digestScenarioFiles(recBytes, modFiles)
	if modSHA == addedSHA || modSHA == sha {
		t.Fatalf("modifying removed-wal file kept digest unchanged: mod=%s added=%s orig=%s", modSHA, addedSHA, sha)
	}
	modMergeDir := t.TempDir()
	if err := writeCrashPartReport(filepath.Join(modMergeDir, "part-0.json"), FaultPart{Index: 0, Total: 2}, 1, addedSHA, mergedTotal, mergedTotal/2); err != nil {
		t.Fatal(err)
	}
	if err := writeCrashPartReport(filepath.Join(modMergeDir, "part-1.json"), FaultPart{Index: 1, Total: 2}, 1, modSHA, mergedTotal, mergedTotal-mergedTotal/2); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := mergeCrashPartReports(modMergeDir); err == nil {
		t.Fatal("mergeCrashPartReports succeeded with modified removed-wal digest, want error")
	}
}
