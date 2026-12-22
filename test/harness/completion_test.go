package harness_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness"
	"github.com/osmiadb/osmia/test/harness/check"
)

var (
	completionFlag       = flag.Bool("completion", false, "run the completion run of the faults, with a new seed or the seed of the flag -seed")
	completionPartFlag   = flag.String("completion-part", "", "a part of the completion run, as k/n with 0 <= k < n; needs an explicit decimal -seed")
	completionReportFlag = flag.String("completion-report", "", "path to write the JSON summary of a completion run or part")
	completionMergeFlag  = flag.String("completion-merge", "", "directory of JSON summaries from every part of a completion run to merge and check")
)

type completionPartReport struct {
	Seed              string         `json:"seed"`
	PartIndex         int            `json:"part_index"`
	PartTotal         int            `json:"part_total"`
	Runs              int            `json:"runs"`
	AuthRunsCompleted int            `json:"auth_runs_completed"`
	Injected          map[string]int `json:"injected"`
	CrashScenarios    map[string]int `json:"crash_scenarios"`
	Scenes            check.Scenes   `json:"scenes"`
}

func resolveCompletionConfig(seedVal, partVal string, newSeed func() harness.Seed) (harness.Seed, harness.FaultPart, error) {
	if partVal == "" {
		seed, err := resolveCompletionSeed(seedVal, newSeed)
		return seed, harness.FaultPart{}, err
	}
	part, err := harness.ParseFaultPart(partVal)
	if err != nil {
		return 0, harness.FaultPart{}, err
	}
	if seedVal == "" || seedVal == seedNew {
		return 0, harness.FaultPart{}, errors.New("-completion-part needs an explicit decimal -seed so every part shares one seed")
	}
	seed, err := harness.ParseSeed(seedVal)
	if err != nil {
		return 0, harness.FaultPart{}, err
	}
	return seed, part, nil
}

func writeCompletionPartReport(path string, seed harness.Seed, part harness.FaultPart, rep *harness.FaultReport) error {
	norm := part
	if norm.Total == 0 {
		norm = harness.FaultPart{Index: 0, Total: 1}
	}
	doc := completionPartReport{
		Seed:              seed.String(),
		PartIndex:         norm.Index,
		PartTotal:         norm.Total,
		Runs:              rep.Runs,
		AuthRunsCompleted: rep.AuthRunsCompleted,
		Injected:          rep.Injected,
		CrashScenarios:    rep.CrashScenarios,
		Scenes:            rep.Scenes,
	}
	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return fmt.Errorf("encode completion report: %w", err)
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create directory for completion report: %w", err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("write completion report: %w", err)
	}
	return nil
}

func mergeCompletionPartReports(dir string) (*harness.FaultReport, int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, 0, fmt.Errorf("read completion report directory %s: %w", dir, err)
	}
	var files []string
	for _, e := range entries {
		if !e.IsDir() && filepath.Ext(e.Name()) == ".json" {
			files = append(files, e.Name())
		}
	}
	slices.Sort(files)
	if len(files) == 0 {
		return nil, 0, fmt.Errorf("no .json completion report files in %s", dir)
	}

	var (
		wantSeed  harness.Seed
		wantTotal int
		seen      []string
		merged    *harness.FaultReport
	)
	for i, name := range files {
		full := filepath.Join(dir, name)
		data, err := os.ReadFile(full)
		if err != nil {
			return nil, 0, fmt.Errorf("read %s: %w", full, err)
		}
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.DisallowUnknownFields()
		var doc completionPartReport
		if err := dec.Decode(&doc); err != nil {
			return nil, 0, fmt.Errorf("decode %s: %w", full, err)
		}
		var extra any
		if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
			return nil, 0, fmt.Errorf("decode %s: unexpected trailing data", full)
		}
		seed, err := harness.ParseSeed(doc.Seed)
		if err != nil {
			return nil, 0, fmt.Errorf("%s: %w", full, err)
		}
		if doc.PartTotal < 1 || doc.PartIndex < 0 || doc.PartIndex >= doc.PartTotal {
			return nil, 0, fmt.Errorf("%s: invalid part %d/%d", full, doc.PartIndex, doc.PartTotal)
		}
		if doc.Runs < 0 {
			return nil, 0, fmt.Errorf("%s: negative run count %d", full, doc.Runs)
		}
		if doc.AuthRunsCompleted < 0 {
			return nil, 0, fmt.Errorf("%s: negative auth run count %d", full, doc.AuthRunsCompleted)
		}
		for fault, n := range doc.Injected {
			if !slices.Contains(harness.FaultNames, fault) {
				return nil, 0, fmt.Errorf("%s: unknown fault %q", full, fault)
			}
			if n < 0 {
				return nil, 0, fmt.Errorf("%s: negative count %d for fault %q", full, n, fault)
			}
		}
		for kind, n := range doc.CrashScenarios {
			if !slices.Contains(harness.CrashKinds(""), kind) {
				return nil, 0, fmt.Errorf("%s: unknown kind %q of the scenarios of the crash points", full, kind)
			}
			if n < 0 {
				return nil, 0, fmt.Errorf("%s: negative count %d for the scenarios of the crash points of the kind %q", full, n, kind)
			}
		}
		if i == 0 {
			wantSeed = seed
			wantTotal = doc.PartTotal
			seen = make([]string, wantTotal)
			merged = newFaultTotal(seed)
			for _, fault := range harness.FaultNames {
				merged.Injected[fault] = 0
			}
		} else {
			if seed != wantSeed {
				return nil, 0, fmt.Errorf("%s has seed %s, want %s", full, seed, wantSeed)
			}
			if doc.PartTotal != wantTotal {
				return nil, 0, fmt.Errorf("%s has part_total %d, want %d", full, doc.PartTotal, wantTotal)
			}
		}
		if prev := seen[doc.PartIndex]; prev != "" {
			return nil, 0, fmt.Errorf("duplicate part %d/%d in %s and %s", doc.PartIndex, wantTotal, prev, name)
		}
		seen[doc.PartIndex] = name
		addFaults(merged, &harness.FaultReport{Runs: doc.Runs, AuthRunsCompleted: doc.AuthRunsCompleted, Injected: doc.Injected, CrashScenarios: doc.CrashScenarios, Scenes: doc.Scenes})
	}

	var missing []int
	for idx, name := range seen {
		if name == "" {
			missing = append(missing, idx)
		}
	}
	if len(missing) > 0 {
		return nil, 0, fmt.Errorf("missing parts %v of %d in %s", missing, wantTotal, dir)
	}
	return merged, wantTotal, nil
}

func checkCompletionOutcome(t *testing.T, size harness.Size, rep *harness.FaultReport) {
	t.Helper()
	checkFaults(t, size, "", 1, rep)
	scenes := rep.Scenes
	if missing := scenes.Missing(check.TxSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the load of batches and interactive transactions on a server did not happen", missing)
	}
	if missing := scenes.Missing(check.RuleSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the load of the rules of the tables did not happen", missing)
	}
	if missing := scenes.Missing(check.EngineSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the storage engine did not happen", missing)
	}
	if missing := scenes.Missing(check.StreamSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the Streams did not happen", missing)
	}
	if missing := scenes.Missing(check.ScheduledSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the scheduled events did not happen", missing)
	}
	if missing := scenes.Missing(check.AlterSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the online changes of the definitions of tables did not happen", missing)
	}
	if missing := scenes.Missing(check.ConsumerSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the Consumers did not happen", missing)
	}
	if missing := scenes.Missing(harness.LimitProbeSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the probes of the limits did not happen", missing)
	}
	if missing := scenes.Missing(check.UnsettledSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the probes of the unsettled events did not happen", missing)
	}
	if missing := scenes.Missing(check.TenantTypeSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the tenant types did not happen", missing)
	}
	if missing := scenes.Missing(check.SkipSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of ON ROW ERROR SKIP did not happen", missing)
	}
	if missing := scenes.Missing(slices.Concat(check.ScheduleSceneNames, harness.ScheduleRefusalSceneNames)); len(missing) > 0 {
		t.Errorf("the scenes %v of the Schedules did not happen", missing)
	}
	if missing := scenes.Missing(harness.FenceFaultSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the fences of the tenants did not happen", missing)
	}
	if missing := scenes.Missing(slices.Concat(check.OutboxSceneNames, harness.OutboxRefusalSceneNames)); len(missing) > 0 {
		t.Errorf("the scenes %v of the outboxes did not happen", missing)
	}
}

func measureCompletionPurgeCost(t *testing.T) {
	t.Helper()
	cost, err := harness.MeasurePurgeCost(harness.Context(t), executors(t))
	if err != nil {
		t.Fatalf("measure the cost of the range deletions of PURGE TENANT: %v", err)
	}
	t.Logf("the cost of the range deletions of PURGE TENANT: %s", cost)
}

// TestCompletionRun is the completion run: the faults of the completion size,
// with a new seed or an explicit seed. It needs the test-only build, and runs
// only with the flag -completion. With -completion-part=k/n, it runs part k of
// n parts for an explicit -seed, checks that no run in that part found a
// violation, and writes the part summary when -completion-report is set.
// Without -completion-part, it runs every part, checks the injected counts and
// every scene, and measures the cost that the range deletions of PURGE TENANT
// add to the reads.
func TestCompletionRun(t *testing.T) {
	if !*completionFlag {
		t.Skip("the completion run runs only with the flag -completion")
	}
	seed, part, err := resolveCompletionConfig(*seedFlag, *completionPartFlag, harness.NewSeed)
	if err != nil {
		t.Fatal(err)
	}
	if part.Total > 1 {
		t.Logf("the seed is %s (part %s); run this part again with: go test -tags osmiatest ./test/harness -run '^TestCompletionRun$' -processes -completion -seed=%s -completion-part=%s", seed, part, seed, part)
	} else {
		t.Logf("the seed is %s; run it again with: go test -tags osmiatest ./test/harness -run '^TestCompletionRun$' -processes -completion -seed=%s", seed, seed)
	}
	size := harness.CompletionSize
	rep := runFaultsPart(t, seed, size, "", part)
	t.Logf("faults that the completion run injected: %v, auth runs completed: %d, with the scenarios of the crash points %v", rep.Injected, rep.AuthRunsCompleted, rep.CrashScenarios)
	t.Logf("scenes of the completion run: %v", rep.Scenes)
	if *completionReportFlag != "" {
		if err := writeCompletionPartReport(*completionReportFlag, seed, part, rep); err != nil {
			t.Fatal(err)
		}
	}
	if part.Total <= 1 {
		checkCompletionOutcome(t, size, rep)
		measureCompletionPurgeCost(t)
	}
}

// TestCompletionMerge merges the JSON summaries written by every part of a
// sharded completion run in -completion-merge, checks that every part 0..n-1
// for one seed is present, checks the combined injected counts and scenes
// against CompletionSize, and measures the cost of the range deletions of
// PURGE TENANT.
func TestCompletionMerge(t *testing.T) {
	if *completionMergeFlag == "" {
		t.Skip("the completion merge runs only with the flag -completion-merge")
	}
	if !testport.Enabled {
		t.Fatal("the completion run needs the test-only build; run the tests with -tags osmiatest")
	}
	rep, parts, err := mergeCompletionPartReports(*completionMergeFlag)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("merged %d parts for seed %s: %d runs", parts, rep.Seed, rep.Runs)
	t.Logf("faults that the completion run injected: %v, auth runs completed: %d, with the scenarios of the crash points %v", rep.Injected, rep.AuthRunsCompleted, rep.CrashScenarios)
	t.Logf("scenes of the completion run: %v", rep.Scenes)
	checkCompletionOutcome(t, harness.CompletionSize, rep)
	measureCompletionPurgeCost(t)
}
