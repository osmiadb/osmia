package harness_test

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/authcheck"
	"github.com/osmiadb/osmia/test/harness/check/clockcheck"
	"github.com/osmiadb/osmia/test/harness/check/diskfullcheck"
)

func fullShortScenes() (servers, total check.Scenes, faults *harness.FaultReport) {
	servers = check.Scenes{}
	total = check.Scenes{}
	faults = newFaultTotal(0)
	addAll := func(dst check.Scenes, groups ...[]string) {
		for _, g := range groups {
			for _, sc := range g {
				dst[sc] = 1
			}
		}
	}
	addAll(servers,
		check.StreamSceneNames,
		check.ColumnarSceneNames,
		check.CellSceneNames(),
		check.TTLSceneNames(),
		harness.LimitProbeSceneNames,
		check.UnsettledSceneNames,
		check.SkipSceneNames,
	)
	addAll(total,
		check.AlterSceneNames,
		check.LinkSharedSceneNames,
		check.TenantTypeSceneNames,
		check.DynamicSceneNames,
	)
	size := harness.ShortSize()
	n := len(harness.FixedSeeds())
	faults.Runs = n
	faults.AuthRunsCompleted = size.AuthRuns * n
	faults.Injected = map[string]int{
		harness.FaultKill:              size.Kills * n,
		harness.FaultCrashPoint:        size.CrashPoints * n,
		harness.FaultWrite:             size.WriteFailures * n,
		harness.FaultCorruption:        size.Corruptions * n,
		harness.FaultClock:             size.ClockJumps * n,
		harness.FaultDisconnect:        size.Disconnects * n,
		harness.FaultDiskFull:          size.DiskFulls * n,
		harness.FaultBackupDestination: size.BackupDestinations * n,
		harness.FaultJWKS:              size.JWKS * n,
	}
	for _, kind := range harness.CrashKinds("") {
		faults.CrashScenarios[kind] = 1
	}
	addAll(faults.Scenes,
		size.Scenes(""),
		check.SkipRowSceneNames,
		check.ScheduleSceneNames,
		harness.ScheduleRefusalSceneNames,
		check.OutboxSceneNames,
		harness.OutboxRefusalSceneNames,
		authcheck.SceneNames,
		authcheck.OracleSceneNames,
		check.DMLJobSceneNames(),
	)
	return servers, total, faults
}

func TestResolveShortRunConfig(t *testing.T) {
	fixed := harness.FixedSeeds()

	seeds, part, drawn, err := resolveShortRunConfig("", "", func() harness.Seed { return 99 })
	if err != nil || drawn || part != (harness.FaultPart{}) || !slices.Equal(seeds, fixed) {
		t.Fatalf("default config: seeds=%v part=%v drawn=%v err=%v", seeds, part, drawn, err)
	}

	var union []harness.Seed
	for k := range 3 {
		partSeeds, p, d, err := resolveShortRunConfig("", fmt.Sprintf("%d/3", k), func() harness.Seed { return 99 })
		if err != nil {
			t.Fatalf("part %d/3: %v", k, err)
		}
		if d || p != (harness.FaultPart{Index: k, Total: 3}) {
			t.Fatalf("part %d/3: got part=%v drawn=%v", k, p, d)
		}
		var want []harness.Seed
		for i, s := range fixed {
			if i%3 == k {
				want = append(want, s)
			}
		}
		if !slices.Equal(partSeeds, want) {
			t.Fatalf("part %d/3: seeds=%v want=%v", k, partSeeds, want)
		}
		union = append(union, partSeeds...)
	}
	slices.Sort(union)
	wantAll := slices.Clone(fixed)
	slices.Sort(wantAll)
	if !slices.Equal(union, wantAll) {
		t.Fatalf("union=%v want=%v", union, wantAll)
	}

	for _, tc := range []struct {
		name, seed, part string
	}{
		{"part with numeric seed", "1", "0/3"},
		{"part with new seed", "new", "0/3"},
		{"invalid part", "", "3/3"},
		{"zero total", "", "0/0"},
		{"more parts than fixed seeds", "", fmt.Sprintf("0/%d", len(fixed)+1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, _, err := resolveShortRunConfig(tc.seed, tc.part, func() harness.Seed { return 99 }); err == nil {
				t.Fatalf("resolveShortRunConfig(%q, %q) succeeded, want error", tc.seed, tc.part)
			}
		})
	}
}

func TestShortRunMergeReports(t *testing.T) {
	fixed := harness.FixedSeeds()
	servers, total, faults := fullShortScenes()

	t.Run("valid_merge_passes_outcome_checks", func(t *testing.T) {
		dir := t.TempDir()
		size := harness.ShortSize()
		splitScenes := func(src check.Scenes, shard int) check.Scenes {
			out := check.Scenes{}
			for i, name := range slices.Sorted(maps.Keys(src)) {
				if i%3 == shard {
					out[name] = src[name]
				}
			}
			return out
		}
		perSeedInjected := map[string]int{
			harness.FaultKill:              size.Kills,
			harness.FaultCrashPoint:        size.CrashPoints,
			harness.FaultWrite:             size.WriteFailures,
			harness.FaultCorruption:        size.Corruptions,
			harness.FaultClock:             size.ClockJumps,
			harness.FaultDisconnect:        size.Disconnects,
			harness.FaultDiskFull:          size.DiskFulls,
			harness.FaultBackupDestination: size.BackupDestinations,
			harness.FaultJWKS:              size.JWKS,
		}
		wantCrashCount := 0
		for k := range 3 {
			var partSeeds []harness.Seed
			for i, s := range fixed {
				if i%3 == k {
					partSeeds = append(partSeeds, s)
				}
			}
			ps := splitScenes(servers, k)
			pt := splitScenes(total, k)
			pf := newFaultTotal(0)
			pf.Runs = len(partSeeds)
			pf.AuthRunsCompleted = size.AuthRuns * len(partSeeds)
			for name, perSeed := range perSeedInjected {
				pf.Injected[name] = perSeed * len(partSeeds)
			}
			for _, kind := range harness.CrashKinds("") {
				pf.CrashScenarios[kind] = k + 1
			}
			wantCrashCount += k + 1
			pf.Scenes = splitScenes(faults.Scenes, k)
			if len(ps) == 0 || len(pt) == 0 || len(pf.Scenes) == 0 || pf.Runs == 0 {
				t.Fatalf("shard %d missing distributed test data: servers=%d total=%d scenes=%d runs=%d", k, len(ps), len(pt), len(pf.Scenes), pf.Runs)
			}
			if err := writeShortPartReport(filepath.Join(dir, fmt.Sprintf("part-%d.json", k)), harness.FaultPart{Index: k, Total: 3}, partSeeds, ps, pt, pf); err != nil {
				t.Fatal(err)
			}
		}
		merged, err := mergeShortPartReports(dir)
		if err != nil {
			t.Fatal(err)
		}
		if merged.parts != 3 || len(merged.seeds) != len(fixed) || merged.faults.Runs != len(fixed) || merged.faults.AuthRunsCompleted != size.AuthRuns*len(fixed) {
			t.Fatalf("unexpected merged summary: parts=%d seeds=%d runs=%d auth=%d", merged.parts, len(merged.seeds), merged.faults.Runs, merged.faults.AuthRunsCompleted)
		}
		for name, want := range faults.Injected {
			if got := merged.faults.Injected[name]; got != want {
				t.Errorf("merged injected %s = %d, want %d", name, got, want)
			}
		}
		for _, kind := range harness.CrashKinds("") {
			if got := merged.faults.CrashScenarios[kind]; got != wantCrashCount {
				t.Errorf("merged crash scenario %s = %d, want %d", kind, got, wantCrashCount)
			}
		}
		if probs := shortRunMergedProblems(size, merged); len(probs) > 0 {
			t.Fatalf("unexpected outcome problems: %v", probs)
		}
	})

	t.Run("merge_errors", func(t *testing.T) {
		if _, err := mergeShortPartReports(t.TempDir()); err == nil {
			t.Error("empty directory succeeded, want error")
		}

		missingDir := t.TempDir()
		if err := writeShortPartReport(filepath.Join(missingDir, "p0.json"), harness.FaultPart{Index: 0, Total: 2}, fixed[:1], servers, total, faults); err != nil {
			t.Fatal(err)
		}
		if _, err := mergeShortPartReports(missingDir); err == nil {
			t.Error("missing shard succeeded, want error")
		}

		dupDir := t.TempDir()
		if err := writeShortPartReport(filepath.Join(dupDir, "a.json"), harness.FaultPart{Index: 0, Total: 2}, fixed[:1], servers, total, faults); err != nil {
			t.Fatal(err)
		}
		if err := writeShortPartReport(filepath.Join(dupDir, "b.json"), harness.FaultPart{Index: 0, Total: 2}, fixed[1:], servers, total, faults); err != nil {
			t.Fatal(err)
		}
		if _, err := mergeShortPartReports(dupDir); err == nil {
			t.Error("duplicate shard succeeded, want error")
		}

		totalMismatchDir := t.TempDir()
		if err := writeShortPartReport(filepath.Join(totalMismatchDir, "a.json"), harness.FaultPart{Index: 0, Total: 2}, fixed[:1], servers, total, faults); err != nil {
			t.Fatal(err)
		}
		if err := writeShortPartReport(filepath.Join(totalMismatchDir, "b.json"), harness.FaultPart{Index: 1, Total: 3}, fixed[1:], servers, total, faults); err != nil {
			t.Fatal(err)
		}
		if _, err := mergeShortPartReports(totalMismatchDir); err == nil {
			t.Error("mismatched part_total succeeded, want error")
		}

		missingSeedDir := t.TempDir()
		if err := writeShortPartReport(filepath.Join(missingSeedDir, "a.json"), harness.FaultPart{Index: 0, Total: 1}, fixed[:len(fixed)-1], servers, total, faults); err != nil {
			t.Fatal(err)
		}
		if _, err := mergeShortPartReports(missingSeedDir); err == nil {
			t.Error("missing seed succeeded, want error")
		}

		dupSeedDir := t.TempDir()
		half := len(fixed) / 2
		p0Seeds := slices.Clone(fixed[:half+1])
		p1Seeds := slices.Clone(fixed[half:])
		if err := writeShortPartReport(filepath.Join(dupSeedDir, "a.json"), harness.FaultPart{Index: 0, Total: 2}, p0Seeds, servers, total, faults); err != nil {
			t.Fatal(err)
		}
		if err := writeShortPartReport(filepath.Join(dupSeedDir, "b.json"), harness.FaultPart{Index: 1, Total: 2}, p1Seeds, servers, total, faults); err != nil {
			t.Fatal(err)
		}
		if _, err := mergeShortPartReports(dupSeedDir); err == nil {
			t.Error("duplicate seed across shards succeeded, want error")
		}

		unknownFieldDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(unknownFieldDir, "a.json"), []byte(`{"part_index":0,"part_total":1,"seeds":[],"servers":{},"total":{},"faults":{"runs":0,"injected":{},"crash_scenarios":{},"scenes":{}},"extra":1}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := mergeShortPartReports(unknownFieldDir); err == nil {
			t.Error("unknown field succeeded, want error")
		}

		unknownFaultDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(unknownFaultDir, "a.json"), []byte(`{"part_index":0,"part_total":1,"seeds":[],"servers":{},"total":{},"faults":{"runs":0,"injected":{"bogus":1},"crash_scenarios":{},"scenes":{}}}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := mergeShortPartReports(unknownFaultDir); err == nil {
			t.Error("unknown fault succeeded, want error")
		}
	})

	t.Run("missing_scene_or_fault_fails_outcome_checks", func(t *testing.T) {
		baseMerged := func() *shortMergedReport {
			s, tot, f := fullShortScenes()
			return &shortMergedReport{parts: 3, seeds: slices.Clone(fixed), servers: s, total: tot, faults: f}
		}

		m1 := baseMerged()
		delete(m1.servers, check.StreamSceneNames[0])
		if probs := shortRunMergedProblems(harness.ShortSize(), m1); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), check.StreamSceneNames[0]) {
			t.Errorf("missing stream scene: probs=%v", probs)
		}

		m2 := baseMerged()
		delete(m2.faults.Scenes, check.SkipRowSceneNames[0])
		if probs := shortRunMergedProblems(harness.ShortSize(), m2); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), check.SkipRowSceneNames[0]) {
			t.Errorf("missing fault SkipRow scene: probs=%v", probs)
		}

		m3 := baseMerged()
		m3.faults.Injected[harness.FaultKill]--
		if probs := shortRunMergedProblems(harness.ShortSize(), m3); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), harness.FaultKill) {
			t.Errorf("insufficient fault count: probs=%v", probs)
		}

		m4 := baseMerged()
		m4.faults.AuthRunsCompleted--
		if probs := shortRunMergedProblems(harness.ShortSize(), m4); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), "auth runs") {
			t.Errorf("insufficient auth runs: probs=%v", probs)
		}
		mZeroAuth := baseMerged()
		mZeroAuth.faults.AuthRunsCompleted = 0
		if probs := shortRunMergedProblems(harness.ShortSize(), mZeroAuth); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), "auth runs") {
			t.Errorf("zero auth runs: probs=%v", probs)
		}
		if testport.Enabled {
			for _, sc := range authcheck.SceneNames {
				mZero := baseMerged()
				mZero.faults.Scenes[sc] = 0
				if probs := shortRunMergedProblems(harness.ShortSize(), mZero); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
					t.Errorf("short merge zero auth scene %s: probs=%v", sc, probs)
				}
			}
		}
		for _, sc := range authcheck.OracleSceneNames {
			mZero := baseMerged()
			mZero.faults.Scenes[sc] = 0
			if probs := shortRunMergedProblems(harness.ShortSize(), mZero); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
				t.Errorf("short merge zero auth oracle scene %s: probs=%v", sc, probs)
			}
		}

		if harness.ShortSize().DiskFulls > 0 {
			m5 := baseMerged()
			m5.faults.Injected[harness.FaultDiskFull] = 0
			if probs := shortRunMergedProblems(harness.ShortSize(), m5); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), harness.FaultDiskFull) {
				t.Errorf("zero FaultDiskFull: probs=%v", probs)
			}
			for _, sc := range diskfullcheck.SceneNames {
				mZero := baseMerged()
				mZero.faults.Scenes[sc] = 0
				if probs := shortRunMergedProblems(harness.ShortSize(), mZero); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
					t.Errorf("short merge zero scene %s: probs=%v", sc, probs)
				}
			}
		}
		if harness.ShortSize().BackupDestinations > 0 {
			m6 := baseMerged()
			m6.faults.Injected[harness.FaultBackupDestination]--
			if probs := shortRunMergedProblems(harness.ShortSize(), m6); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), harness.FaultBackupDestination) {
				t.Errorf("insufficient FaultBackupDestination: probs=%v", probs)
			}
			for _, sc := range slices.Concat(harness.BackupFaultSceneNames, check.BackupCompletionSceneNames(), check.QuiesceSceneNames()) {
				mZero := baseMerged()
				mZero.faults.Scenes[sc] = 0
				if probs := shortRunMergedProblems(harness.ShortSize(), mZero); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
					t.Errorf("short merge zero backup/quiesce/restore scene %s: probs=%v", sc, probs)
				}
			}
		}
		if harness.ShortSize().JWKS > 0 {
			m7 := baseMerged()
			m7.faults.Injected[harness.FaultJWKS]--
			if probs := shortRunMergedProblems(harness.ShortSize(), m7); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), harness.FaultJWKS) {
				t.Errorf("insufficient FaultJWKS: probs=%v", probs)
			}
			for _, sc := range authcheck.JWTSceneNames {
				mZero := baseMerged()
				mZero.faults.Scenes[sc] = 0
				if probs := shortRunMergedProblems(harness.ShortSize(), mZero); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
					t.Errorf("short merge zero JWT scene %s: probs=%v", sc, probs)
				}
			}
		}
		if testport.Enabled {
			for _, sc := range []string{testport.CommitHistoryPoolDropped, testport.CommitHistoryAgeEmptied} {
				mZero := baseMerged()
				mZero.faults.Scenes[sc] = 0
				if probs := shortRunMergedProblems(harness.ShortSize(), mZero); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
					t.Errorf("short merge zero history-drop scene %s: probs=%v", sc, probs)
				}
			}
		}
		for _, sc := range check.CellSceneNames() {
			mZero := baseMerged()
			mZero.servers[sc] = 0
			if probs := shortRunMergedProblems(harness.ShortSize(), mZero); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
				t.Errorf("short merge zero cell scene %s: probs=%v", sc, probs)
			}
		}
		if testport.Enabled {
			for _, sc := range check.DMLJobSceneNames() {
				mZero := baseMerged()
				mZero.faults.Scenes[sc] = 0
				if probs := shortRunMergedProblems(harness.ShortSize(), mZero); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
					t.Errorf("short merge zero DML job scene %s: probs=%v", sc, probs)
				}
			}
		}
		for _, sc := range check.TTLSceneNames() {
			mZero := baseMerged()
			mZero.servers[sc] = 0
			if probs := shortRunMergedProblems(harness.ShortSize(), mZero); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
				t.Errorf("short merge zero TTL scene %s: probs=%v", sc, probs)
			}
		}
	})
}

func TestCompletionOutcomeRejectsZeroDiskFullOrScenes(t *testing.T) {
	if harness.CompletionSize.DiskFulls == 0 {
		t.Fatal("CompletionSize.DiskFulls = 0, want > 0")
	}
	if harness.CompletionSize.BackupDestinations != 1000 {
		t.Fatalf("CompletionSize.BackupDestinations = %d, want 1000", harness.CompletionSize.BackupDestinations)
	}
	if harness.CompletionSize.JWKS != 1000 {
		t.Fatalf("CompletionSize.JWKS = %d, want 1000", harness.CompletionSize.JWKS)
	}
	baseReport := func() *harness.FaultReport {
		rep := newFaultTotal(1)
		size := harness.CompletionSize
		rep.AuthRunsCompleted = size.AuthRuns
		rep.Injected = map[string]int{
			harness.FaultKill:              size.Kills,
			harness.FaultCrashPoint:        size.CrashPoints,
			harness.FaultWrite:             size.WriteFailures,
			harness.FaultCorruption:        size.Corruptions,
			harness.FaultClock:             size.ClockJumps,
			harness.FaultDisconnect:        size.Disconnects,
			harness.FaultDiskFull:          size.DiskFulls,
			harness.FaultBackupDestination: size.BackupDestinations,
			harness.FaultJWKS:              size.JWKS,
		}
		for _, kind := range harness.CrashKinds("") {
			rep.CrashScenarios[kind] = 1
		}
		addAll := func(groups ...[]string) {
			for _, g := range groups {
				for _, sc := range g {
					rep.Scenes[sc] = 1
				}
			}
		}
		addAll(
			size.Scenes(""),
			check.SceneNames,
			check.TxSceneNames,
			check.RuleSceneNames,
			check.EngineSceneNames,
			check.StreamSceneNames,
			check.ScheduledSceneNames,
			check.AlterSceneNames,
			check.ConsumerSceneNames,
			harness.LimitProbeSceneNames,
			check.UnsettledSceneNames,
			check.TenantTypeSceneNames,
			check.SkipSceneNames,
			check.ScheduleSceneNames,
			harness.ScheduleRefusalSceneNames,
			harness.FenceFaultSceneNames,
			check.OutboxSceneNames,
			harness.OutboxRefusalSceneNames,
			diskfullcheck.SceneNames,
			authcheck.SceneNames,
			authcheck.OracleSceneNames,
			harness.BackupFaultSceneNames,
			check.BackupCompletionSceneNames(),
			check.QuiesceSceneNames(),
			authcheck.JWTSceneNames,
			check.M33SceneNames(),
			check.WatchServerSceneNames(),
			check.WatchCompletionSceneNames(),
			check.JobServerSceneNames(),
			check.JobCompletionSceneNames(),
			check.DMLJobSceneNames(),
			check.CellSceneNames(),
			check.TTLSceneNames(),
			clockcheck.CompletionSceneNames(),
		)
		return rep
	}

	if probs := completionOutcomeProblems(harness.CompletionSize, baseReport()); len(probs) != 0 {
		t.Fatalf("valid completion report produced problems: %v", probs)
	}
	zeroDisk := baseReport()
	zeroDisk.Injected[harness.FaultDiskFull] = 0
	if probs := completionOutcomeProblems(harness.CompletionSize, zeroDisk); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), harness.FaultDiskFull) {
		t.Errorf("zero FaultDiskFull: probs=%v", probs)
	}
	for _, sc := range check.SceneNames {
		r := baseReport()
		r.Scenes[sc] = 0
		if probs := completionOutcomeProblems(harness.CompletionSize, r); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
			t.Errorf("completion outcome zero base scene %s: probs=%v", sc, probs)
		}
	}
	for _, sc := range diskfullcheck.SceneNames {
		r := baseReport()
		r.Scenes[sc] = 0
		if probs := completionOutcomeProblems(harness.CompletionSize, r); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
			t.Errorf("completion outcome zero scene %s: probs=%v", sc, probs)
		}
	}
	if harness.CompletionSize.AuthRuns == 0 {
		t.Fatal("CompletionSize.AuthRuns = 0, want > 0")
	}
	zeroAuth := baseReport()
	zeroAuth.AuthRunsCompleted = 0
	if probs := completionOutcomeProblems(harness.CompletionSize, zeroAuth); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), "auth runs") {
		t.Errorf("zero AuthRunsCompleted: probs=%v", probs)
	}
	for _, sc := range authcheck.OracleSceneNames {
		r := baseReport()
		r.Scenes[sc] = 0
		if probs := completionOutcomeProblems(harness.CompletionSize, r); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
			t.Errorf("completion outcome zero auth oracle scene %s: probs=%v", sc, probs)
		}
	}
	if testport.Enabled {
		for _, sc := range authcheck.SceneNames {
			r := baseReport()
			r.Scenes[sc] = 0
			if probs := completionOutcomeProblems(harness.CompletionSize, r); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
				t.Errorf("completion outcome zero auth scene %s: probs=%v", sc, probs)
			}
		}
		shortBackup := baseReport()
		shortBackup.Injected[harness.FaultBackupDestination] = 999
		if probs := completionOutcomeProblems(harness.CompletionSize, shortBackup); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), harness.FaultBackupDestination) {
			t.Errorf("999 FaultBackupDestination: probs=%v", probs)
		}
		exactBackup := baseReport()
		exactBackup.Injected[harness.FaultBackupDestination] = 1000
		if probs := completionOutcomeProblems(harness.CompletionSize, exactBackup); len(probs) != 0 {
			t.Errorf("1000 FaultBackupDestination produced problems: %v", probs)
		}
		for _, sc := range slices.Concat(harness.BackupFaultSceneNames, check.BackupCompletionSceneNames(), check.QuiesceSceneNames()) {
			r := baseReport()
			r.Scenes[sc] = 0
			if probs := completionOutcomeProblems(harness.CompletionSize, r); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
				t.Errorf("completion outcome zero backup/quiesce/restore scene %s: probs=%v", sc, probs)
			}
		}
		shortJWKS := baseReport()
		shortJWKS.Injected[harness.FaultJWKS] = 999
		if probs := completionOutcomeProblems(harness.CompletionSize, shortJWKS); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), harness.FaultJWKS) {
			t.Errorf("999 FaultJWKS: probs=%v", probs)
		}
		exactJWKS := baseReport()
		exactJWKS.Injected[harness.FaultJWKS] = 1000
		if probs := completionOutcomeProblems(harness.CompletionSize, exactJWKS); len(probs) != 0 {
			t.Errorf("1000 FaultJWKS produced problems: %v", probs)
		}
		for _, sc := range authcheck.JWTSceneNames {
			r := baseReport()
			r.Scenes[sc] = 0
			if probs := completionOutcomeProblems(harness.CompletionSize, r); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
				t.Errorf("completion outcome zero JWT scene %s: probs=%v", sc, probs)
			}
		}
		for _, sc := range check.M33SceneNames() {
			r := baseReport()
			r.Scenes[sc] = 0
			if probs := completionOutcomeProblems(harness.CompletionSize, r); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
				t.Errorf("completion outcome zero M33 scene %s: probs=%v", sc, probs)
			}
		}
		for _, sc := range check.WatchServerSceneNames() {
			r := baseReport()
			r.Scenes[sc] = 0
			if probs := completionOutcomeProblems(harness.CompletionSize, r); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
				t.Errorf("completion outcome zero Watch server scene %s: probs=%v", sc, probs)
			}
		}
		for _, sc := range check.WatchCompletionSceneNames() {
			r := baseReport()
			r.Scenes[sc] = 0
			if probs := completionOutcomeProblems(harness.CompletionSize, r); len(probs) == 0 || !strings.Contains(strings.Join(probs, "\n"), sc) {
				t.Errorf("completion outcome zero Watch completion scene %s: probs=%v", sc, probs)
			}
		}
		for _, sc := range check.JobServerSceneNames() {
			r := baseReport()
			r.Scenes[sc] = 0
			joined := strings.Join(completionOutcomeProblems(harness.CompletionSize, r), "\n")
			if !strings.Contains(joined, sc) || !strings.Contains(joined, "the M35 Job server hooks") {
				t.Errorf("completion outcome zero Job server scene %s: probs=%q", sc, joined)
			}
		}
		for _, sc := range check.JobCompletionSceneNames() {
			r := baseReport()
			r.Scenes[sc] = 0
			joined := strings.Join(completionOutcomeProblems(harness.CompletionSize, r), "\n")
			if !strings.Contains(joined, sc) || !strings.Contains(joined, "the M35 Job oracle checks") {
				t.Errorf("completion outcome zero Job completion scene %s: probs=%q", sc, joined)
			}
		}
		for _, sc := range check.CellSceneNames() {
			r := baseReport()
			r.Scenes[sc] = 0
			joined := strings.Join(completionOutcomeProblems(harness.CompletionSize, r), "\n")
			if !strings.Contains(joined, sc) || !strings.Contains(joined, "the external cells") {
				t.Errorf("completion outcome zero cell scene %s: probs=%q", sc, joined)
			}
		}
		for _, sc := range check.DMLJobSceneNames() {
			r := baseReport()
			r.Scenes[sc] = 0
			joined := strings.Join(completionOutcomeProblems(harness.CompletionSize, r), "\n")
			if !strings.Contains(joined, sc) || !strings.Contains(joined, "the DML job oracle checks") {
				t.Errorf("completion outcome zero DML job scene %s: probs=%q", sc, joined)
			}
		}
		for _, sc := range check.TTLSceneNames() {
			r := baseReport()
			r.Scenes[sc] = 0
			joined := strings.Join(completionOutcomeProblems(harness.CompletionSize, r), "\n")
			if !strings.Contains(joined, sc) || !strings.Contains(joined, "the table TTL checks") {
				t.Errorf("completion outcome zero TTL scene %s: probs=%q", sc, joined)
			}
		}
		for _, sc := range clockcheck.CompletionSceneNames() {
			r := baseReport()
			r.Scenes[sc] = 0
			joined := strings.Join(completionOutcomeProblems(harness.CompletionSize, r), "\n")
			if !strings.Contains(joined, sc) || !strings.Contains(joined, "the clock rules") {
				t.Errorf("completion outcome zero clockcheck scene %s: probs=%q", sc, joined)
			}
		}
	}
}
