package harness_test

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/authcheck"
	"github.com/osmiadb/osmia/test/harness/check/completedcheck"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/statscheck"
	"github.com/osmiadb/osmia/test/harness/check/watchcheck"
)

var (
	seedFlag        = harness.SeedFlag
	shortPartFlag   = flag.String("short-part", "", "a part of the fixed-seed short run, as k/n with 0 <= k < n; cannot be combined with -seed")
	shortReportFlag = flag.String("short-report", "", "path to write the JSON summary of a short run or part")
	shortMergeFlag  = flag.String("short-merge", "", "directory of JSON summaries from every part of a sharded short run to merge and check")
)

type shortFaultSummary struct {
	Runs              int            `json:"runs"`
	AuthRunsCompleted int            `json:"auth_runs_completed"`
	Injected          map[string]int `json:"injected"`
	CrashScenarios    map[string]int `json:"crash_scenarios"`
	Scenes            check.Scenes   `json:"scenes"`
}

type shortPartReport struct {
	PartIndex int               `json:"part_index"`
	PartTotal int               `json:"part_total"`
	Seeds     []string          `json:"seeds"`
	Servers   check.Scenes      `json:"servers"`
	Total     check.Scenes      `json:"total"`
	Faults    shortFaultSummary `json:"faults"`
}

type shortMergedReport struct {
	parts   int
	seeds   []harness.Seed
	servers check.Scenes
	total   check.Scenes
	faults  *harness.FaultReport
}

const seedNew = harness.SeedNew

// keepEnv names the environment variable that holds the directory for the
// runs that find a violation. Without it, the runs go to the directory
// osmia-harness in the temporary directory of the operating system.
const keepEnv = "OSMIA_HARNESS_KEEP"

// logLayers are the Journals that the short run runs on.
var logLayers = []harness.LogLayer{harness.Mem}

// keepRoot returns the directory for the runs that find a violation. It is
// not a directory of the test, because the test removes those at its end.
func keepRoot() string {
	if dir := os.Getenv(keepEnv); dir != "" {
		return dir
	}
	return filepath.Join(os.TempDir(), "osmia-harness")
}

// resolveShortRunSeeds returns the seeds of the short run for flagVal, and
// whether it drew a fresh seed from newSeed.
func resolveShortRunSeeds(flagVal string, newSeed func() harness.Seed) (seeds []harness.Seed, drawn bool, err error) {
	switch flagVal {
	case "":
		return harness.FixedSeeds(), false, nil
	case seedNew:
		return []harness.Seed{newSeed()}, true, nil
	default:
		s, err := harness.ParseSeed(flagVal)
		if err != nil {
			return nil, false, err
		}
		return []harness.Seed{s}, false, nil
	}
}

// resolveCompletionSeed returns the seed of the completion run for flagVal:
// a fresh seed by default or for "new", or the parsed decimal seed.
func resolveCompletionSeed(flagVal string, newSeed func() harness.Seed) (harness.Seed, error) {
	switch flagVal {
	case "", seedNew:
		return newSeed(), nil
	default:
		return harness.ParseSeed(flagVal)
	}
}

// resolveShortRunConfig returns the seeds and optional shard of the short run.
// When partVal is set, seedVal must be empty and the shard receives
// FixedSeeds()[i] where i % n == k.
func resolveShortRunConfig(seedVal, partVal string, newSeed func() harness.Seed) (seeds []harness.Seed, part harness.FaultPart, drawn bool, err error) {
	if partVal == "" {
		seeds, drawn, err = resolveShortRunSeeds(seedVal, newSeed)
		return seeds, harness.FaultPart{}, drawn, err
	}
	if seedVal != "" {
		return nil, harness.FaultPart{}, false, errors.New("-short-part cannot be combined with -seed")
	}
	part, err = harness.ParseFaultPart(partVal)
	if err != nil {
		return nil, harness.FaultPart{}, false, err
	}
	fixed := harness.FixedSeeds()
	if part.Total > len(fixed) {
		return nil, harness.FaultPart{}, false, fmt.Errorf("-short-part %s splits %d fixed seeds into more parts than seeds", part, len(fixed))
	}
	for i, s := range fixed {
		if i%part.Total == part.Index {
			seeds = append(seeds, s)
		}
	}
	return seeds, part, false, nil
}

func writeShortPartReport(path string, part harness.FaultPart, seeds []harness.Seed, servers, total check.Scenes, faults *harness.FaultReport) error {
	norm := part
	if norm.Total == 0 {
		norm = harness.FaultPart{Index: 0, Total: 1}
	}
	seedStrings := make([]string, len(seeds))
	for i, s := range seeds {
		seedStrings[i] = s.String()
	}
	doc := shortPartReport{
		PartIndex: norm.Index,
		PartTotal: norm.Total,
		Seeds:     seedStrings,
		Servers:   servers,
		Total:     total,
		Faults: shortFaultSummary{
			Runs:              faults.Runs,
			AuthRunsCompleted: faults.AuthRunsCompleted,
			Injected:          faults.Injected,
			CrashScenarios:    faults.CrashScenarios,
			Scenes:            faults.Scenes,
		},
	}
	data, err := json.Marshal(doc, json.Deterministic(true), jsontext.WithIndent("  "))
	if err != nil {
		return fmt.Errorf("encode short run report: %w", err)
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create directory for short run report: %w", err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("write short run report: %w", err)
	}
	return nil
}

func mergeShortPartReports(dir string) (*shortMergedReport, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read short run report directory %s: %w", dir, err)
	}
	var files []string
	for _, e := range entries {
		if !e.IsDir() && filepath.Ext(e.Name()) == ".json" {
			files = append(files, e.Name())
		}
	}
	slices.Sort(files)
	if len(files) == 0 {
		return nil, fmt.Errorf("no .json short run report files in %s", dir)
	}

	var (
		wantTotal int
		seen      []string
		gotSeeds  []harness.Seed
		servers   = check.Scenes{}
		total     = check.Scenes{}
		faults    = newFaultTotal(0)
	)
	for _, fault := range harness.FaultNames {
		faults.Injected[fault] = 0
	}
	for i, name := range files {
		full := filepath.Join(dir, name)
		data, err := os.ReadFile(full)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", full, err)
		}
		var doc shortPartReport
		if err := json.Unmarshal(data, &doc, json.RejectUnknownMembers(true)); err != nil {
			return nil, fmt.Errorf("decode %s: %w", full, err)
		}
		if doc.PartTotal < 1 || doc.PartIndex < 0 || doc.PartIndex >= doc.PartTotal {
			return nil, fmt.Errorf("%s: invalid part %d/%d", full, doc.PartIndex, doc.PartTotal)
		}
		if doc.Faults.Runs < 0 {
			return nil, fmt.Errorf("%s: negative fault run count %d", full, doc.Faults.Runs)
		}
		if doc.Faults.AuthRunsCompleted < 0 {
			return nil, fmt.Errorf("%s: negative auth run count %d", full, doc.Faults.AuthRunsCompleted)
		}
		for fault, n := range doc.Faults.Injected {
			if !slices.Contains(harness.FaultNames, fault) {
				return nil, fmt.Errorf("%s: unknown fault %q", full, fault)
			}
			if n < 0 {
				return nil, fmt.Errorf("%s: negative count %d for fault %q", full, n, fault)
			}
		}
		for kind, n := range doc.Faults.CrashScenarios {
			if !slices.Contains(harness.CrashKinds(""), kind) {
				return nil, fmt.Errorf("%s: unknown kind %q of the scenarios of the crash points", full, kind)
			}
			if n < 0 {
				return nil, fmt.Errorf("%s: negative count %d for the scenarios of the crash points of the kind %q", full, n, kind)
			}
		}
		if i == 0 {
			wantTotal = doc.PartTotal
			seen = make([]string, wantTotal)
		} else if doc.PartTotal != wantTotal {
			return nil, fmt.Errorf("%s has part_total %d, want %d", full, doc.PartTotal, wantTotal)
		}
		if prev := seen[doc.PartIndex]; prev != "" {
			return nil, fmt.Errorf("duplicate part %d/%d in %s and %s", doc.PartIndex, wantTotal, prev, name)
		}
		seen[doc.PartIndex] = name
		for _, text := range doc.Seeds {
			s, err := harness.ParseSeed(text)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", full, err)
			}
			gotSeeds = append(gotSeeds, s)
		}
		servers.Add(doc.Servers)
		total.Add(doc.Total)
		addFaults(faults, &harness.FaultReport{
			Runs:              doc.Faults.Runs,
			AuthRunsCompleted: doc.Faults.AuthRunsCompleted,
			Injected:          doc.Faults.Injected,
			CrashScenarios:    doc.Faults.CrashScenarios,
			Scenes:            doc.Faults.Scenes,
		})
	}

	var missing []int
	for idx, name := range seen {
		if name == "" {
			missing = append(missing, idx)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("missing parts %v of %d in %s", missing, wantTotal, dir)
	}
	wantSeeds := slices.Clone(harness.FixedSeeds())
	slices.Sort(wantSeeds)
	slices.Sort(gotSeeds)
	if !slices.Equal(gotSeeds, wantSeeds) {
		return nil, fmt.Errorf("merged seeds %v do not match fixed seeds %v", gotSeeds, wantSeeds)
	}
	return &shortMergedReport{
		parts:   wantTotal,
		seeds:   gotSeeds,
		servers: servers,
		total:   total,
		faults:  faults,
	}, nil
}

// TestShortRun is the short run: the load of every fixed seed (or of the
// single seed selected by -seed), on every Journal and on a server through
// its public entries, and the faults of the short size with each of these
// seeds. It passes when the checkers find no violation, when the run injects
// each fault of the size, and when each scene of the faults of the size
// happens. With the fixed seeds, in the test-only build, whose server
// processes count the scenes of the Streams, each scene of the Streams
// happens in the runs on a server: an EMIT that max_bytes rejects, one that
// max_bytes_per_tenant rejects, the delete of the oldest events to make room
// for an event, the delete of the events older than max_age, and a new
// segment of the Stream layer. Each run on a server, and the runs of the
// faults, reach each scene of SkipRowSceneNames: INSERT into a table, EMIT,
// and INSERT INTO dead_letters() with ON ROW ERROR SKIP that return a row
// and skip another, and the three in one transaction. The runs of the fixed
// seeds also reach each scene of the online changes of the definitions of tables, and the runs on
// a server each scene of the probes of the limits, of the unsettled events,
// and of ON ROW ERROR SKIP, and the runs of the faults each scene of the
// Schedules and of the outboxes. Each run of the fences (harness.FenceRun)
// of a seed reaches each scene of harness.FenceRunSceneNames.
func TestShortRun(t *testing.T) {
	harness.NeedProcesses(t)
	seeds, part, drawn, err := resolveShortRunConfig(*seedFlag, *shortPartFlag, harness.NewSeed)
	if err != nil {
		t.Fatal(err)
	}
	if drawn {
		t.Logf("the new seed is %s; run it again with: go test ./test/harness -run '^TestShortRun$' -processes -seed=%s", seeds[0], seeds[0])
	}
	total := check.Scenes{}
	for _, ll := range logLayers {
		for _, seed := range seeds {
			t.Run(ll.Name+"/seed="+seed.String(), func(t *testing.T) {
				res, err := harness.Run(harness.Context(t), harness.Config{Seed: seed, LogLayer: ll, Root: keepRoot()})
				if err != nil {
					t.Fatal(err)
				}
				t.Logf("%d events, %d commits, state at %s, scenes %v", len(res.History), len(res.Commits), res.Live, res.Scenes)
				total.Add(res.Scenes)
				reportViolations(t, res)
			})
		}
	}
	servers := check.Scenes{}
	for _, seed := range seeds {
		t.Run(harness.ServerLogLayer+"/seed="+seed.String(), func(t *testing.T) {
			res, err := harness.RunServer(harness.Context(t), harness.ServerConfig{Seed: seed, Root: keepRoot()})
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("%d events, %d commits, state at %s, scenes %v", len(res.History), len(res.Commits), res.Live, res.Scenes)
			if missing := res.Scenes.Missing(check.SkipRowSceneNames); len(missing) > 0 {
				t.Errorf("the scenes %v of ON ROW ERROR SKIP did not happen in the run on a server", missing)
			}
			servers.Add(res.Scenes)
			total.Add(res.Scenes)
			reportViolations(t, res)
		})
	}
	for _, seed := range seeds {
		t.Run("fences/seed="+seed.String(), func(t *testing.T) {
			res, err := harness.FenceRun(harness.Context(t), keepRoot(), seed, nil)
			if err != nil {
				t.Fatal(err)
			}
			if missing := res.Scenes.Missing(harness.FenceRunSceneNames); len(missing) > 0 {
				t.Errorf("the scenes %v of the fences did not happen in the run of the fences", missing)
			}
			total.Add(res.Scenes)
			reportViolations(t, res)
		})
	}
	size := harness.ShortSize()
	faults := newFaultTotal(0)
	for _, seed := range seeds {
		t.Run("faults/seed="+seed.String(), func(t *testing.T) {
			addFaults(faults, runFaults(t, seed, size))
		})
	}
	t.Logf("scenes of the short run: %v", total)
	t.Logf("scenes of the faults of the short run, with the size %+v: %v", size, faults.Scenes)
	t.Logf("faults that the short run injected: %v, auth runs completed: %d, with the scenarios of the crash points %v", faults.Injected, faults.AuthRunsCompleted, faults.CrashScenarios)
	if *shortReportFlag != "" {
		if err := writeShortPartReport(*shortReportFlag, part, seeds, servers, total, faults); err != nil {
			t.Fatal(err)
		}
	}
	if part.Total > 1 {
		return
	}
	checkFaults(t, size, "", len(seeds), faults)
	if missing := faults.Scenes.Missing(check.SkipRowSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of ON ROW ERROR SKIP did not happen in the runs of the faults", missing)
	}
	all := check.Scenes{}
	all.Add(total)
	all.Add(faults.Scenes)
	if all[statscheck.SceneStatsReadOK] == 0 {
		t.Errorf("stats_read_ok scene count is 0; statscheck read verification did not run")
	}
	if all[completedcheck.SceneCompletedEventsReadOK] == 0 {
		t.Errorf("completed_events_read_ok scene count is 0; completedcheck read verification did not run")
	}
	if all[watchcheck.SceneCausalReadChecked] == 0 {
		t.Errorf("watch_causal_read_checked scene count is 0; watchcheck WT-1 verification did not run")
	}
	if all[watchcheck.SceneGapCommitCaught] == 0 {
		t.Errorf("watch_gap_commit_caught scene count is 0; watchcheck WT-2 gap verification did not run")
	}
	if all[fencecheck.SceneFenceEvictedWatch] == 0 {
		t.Errorf("fence_evicted_watch scene count is 0; fencecheck TN-4 Watch verification did not run")
	}
	if testport.Enabled {
		if missing := all.Missing(check.WatchCompletionSceneNames()); len(missing) > 0 {
			t.Errorf("Watch completion scenes %v did not happen in the short run", missing)
		}
		if missing := all.Missing(check.WatchServerSceneNames()); len(missing) > 0 {
			t.Errorf("Watch server scenes %v did not happen in the short run", missing)
		}
		if missing := all.Missing(check.JobServerSceneNames()); len(missing) > 0 {
			t.Errorf("Job server scenes %v did not happen in the short run", missing)
		}
		if missing := all.Missing(check.JobCompletionSceneNames()); len(missing) > 0 {
			t.Errorf("Job completion scenes %v did not happen in the short run", missing)
		}
		if missing := all.Missing(check.DMLJobSceneNames()); len(missing) > 0 {
			t.Errorf("DML job scenes %v did not happen in the short run", missing)
		}
		if missing := all.Missing(check.TTLSceneNames()); len(missing) > 0 {
			t.Errorf("TTL scenes %v did not happen in the short run", missing)
		}
	}
	if testport.Enabled && *seedFlag == "" {
		checkShortRunScenes(t, servers, all)
	}
}

// TestShortRunMerge merges the JSON summaries written by every part of a
// sharded fixed-seed short run in -short-merge, checks that every part 0..n-1
// is present with seeds matching FixedSeeds(), and checks the combined fault
// counts, SkipRow scenes, and short-run scene coverage.
func TestShortRunMerge(t *testing.T) {
	if *shortMergeFlag == "" {
		t.Skip("the short run merge runs only with the flag -short-merge")
	}
	if !testport.Enabled {
		t.Fatal("the short run merge needs the test-only build; run the tests with -tags osmiatest")
	}
	merged, err := mergeShortPartReports(*shortMergeFlag)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("merged %d parts covering %d seeds: %d fault runs", merged.parts, len(merged.seeds), merged.faults.Runs)
	for _, msg := range shortRunMergedProblems(harness.ShortSize(), merged) {
		t.Error(msg)
	}
}

// shortRunMergedProblems returns every fault-count or scene-coverage failure
// in merged.
func shortRunMergedProblems(size harness.Size, merged *shortMergedReport) []string {
	var problems []string
	problems = append(problems, faultProblems(size, "", len(merged.seeds), merged.faults)...)
	if missing := merged.faults.Scenes.Missing(check.SkipRowSceneNames); len(missing) > 0 {
		problems = append(problems, fmt.Sprintf("the scenes %v of ON ROW ERROR SKIP did not happen in the runs of the faults", missing))
	}
	all := check.Scenes{}
	all.Add(merged.total)
	all.Add(merged.faults.Scenes)
	if testport.Enabled {
		if missing := all.Missing(check.DMLJobSceneNames()); len(missing) > 0 {
			problems = append(problems, fmt.Sprintf("DML job scenes %v did not happen in the short run", missing))
		}
	}
	problems = append(problems, shortRunSceneProblems(merged.servers, all)...)
	return problems
}

func shortRunSceneProblems(servers, all check.Scenes) []string {
	var problems []string
	checks := []struct {
		have  check.Scenes
		names []string
		label string
	}{
		{servers, check.StreamSceneNames, "the Streams did not happen in the runs of the fixed seeds on a server"},
		{all, check.AlterSceneNames, "the online changes of the definitions of tables did not happen in the runs of the fixed seeds"},
		{all, check.LinkSharedSceneNames, "composite LINKs and SHARED tables did not happen in the runs of the fixed seeds"},
		{all, check.TenantTypeSceneNames, "the tenant types did not happen in the runs of the fixed seeds"},
		{all, check.DynamicSceneNames, "the dynamic SQL and pipelined Transactions did not happen in the runs of the fixed seeds"},
		{servers, check.ColumnarSceneNames, "the columnar projection did not happen in the runs of the fixed seeds on a server"},
		{servers, check.CellSceneNames(), "the external cells did not happen in the runs of the fixed seeds on a server"},
		{servers, check.TTLSceneNames(), "the table TTL checks did not happen in the runs of the fixed seeds on a server"},
		{servers, harness.LimitProbeSceneNames, "the probes of the limits did not happen in the runs of the fixed seeds on a server"},
		{servers, check.UnsettledSceneNames, "the probes of the unsettled events did not happen in the runs of the fixed seeds on a server"},
		{servers, check.SkipSceneNames, "ON ROW ERROR SKIP did not happen in the runs of the fixed seeds on a server"},
		{all, slices.Concat(check.ScheduleSceneNames, harness.ScheduleRefusalSceneNames), "the Schedules did not happen in the runs of the faults of the fixed seeds"},
		{all, slices.Concat(check.OutboxSceneNames, harness.OutboxRefusalSceneNames), "the outboxes did not happen in the runs of the faults of the fixed seeds"},
	}
	for _, c := range checks {
		if missing := c.have.Missing(c.names); len(missing) > 0 {
			problems = append(problems, fmt.Sprintf("the scenes %v of %s", missing, c.label))
		}
	}
	return problems
}

// checkShortRunScenes fails the test unless each scene that the runs of the
// fixed seeds reach happened: servers holds the scenes of the runs on a
// server, and all those of every run and of the faults.
func checkShortRunScenes(t *testing.T, servers, all check.Scenes) {
	t.Helper()
	for _, msg := range shortRunSceneProblems(servers, all) {
		t.Error(msg)
	}
}

// reportViolations fails the test on each violation that the run res found.
func reportViolations(t *testing.T, res *harness.Result) {
	t.Helper()
	if len(res.Violations) == 0 {
		return
	}
	for _, v := range res.Violations {
		t.Error(v)
	}
	t.Errorf("the run of the seed %s found %d violations, and is kept in %s; after the fix, add the seed to the fixed seeds", res.Seed, len(res.Violations), res.Kept)
}

// runFaults runs the faults of size with the seed, and fails the test on
// each violation.
func runFaults(t *testing.T, seed harness.Seed, size harness.Size) *harness.FaultReport {
	t.Helper()
	return runFaultsPart(t, seed, size, "", harness.FaultPart{})
}

// runFaultsPart runs part of the faults of size with the seed and the
// variant (harness.FaultConfig.Variant), and fails the test on each
// violation.
func runFaultsPart(t *testing.T, seed harness.Seed, size harness.Size, variant string, part harness.FaultPart) *harness.FaultReport {
	t.Helper()
	harness.NeedProcesses(t)
	rep, err := harness.RunFaults(harness.Context(t), harness.FaultConfig{Seed: seed, Root: keepRoot(), Size: size, Part: part, Variant: variant})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d runs, faults %v, scenarios of the crash points %v, scenes %v", rep.Runs, rep.Injected, rep.CrashScenarios, rep.Scenes)
	for _, res := range rep.Failed {
		for _, v := range res.Violations {
			t.Errorf("%s: %v", res.Fault, v)
		}
		t.Errorf("the run of the %s found %d violations, and is kept in %s; after the fix, add the seed %s of the run of the faults to the fixed seeds", res.Fault, len(res.Violations), res.Kept, seed)
	}
	return rep
}

// newFaultTotal returns an empty record of runs of the faults with the seed,
// to add the records of runs to.
func newFaultTotal(seed harness.Seed) *harness.FaultReport {
	return &harness.FaultReport{Seed: seed, Injected: map[string]int{}, CrashScenarios: map[string]int{}, Scenes: check.Scenes{}}
}

// addFaults adds the counts of rep to total, which newFaultTotal made.
func addFaults(total, rep *harness.FaultReport) {
	total.Runs += rep.Runs
	total.AuthRunsCompleted += rep.AuthRunsCompleted
	for name, n := range rep.Injected {
		total.Injected[name] += n
	}
	for name, n := range rep.CrashScenarios {
		total.CrashScenarios[name] += n
	}
	total.Scenes.Add(rep.Scenes)
}

func faultProblems(size harness.Size, variant string, n int, rep *harness.FaultReport) []string {
	var problems []string
	want := map[string]int{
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
	for _, name := range harness.FaultNames {
		if got := rep.Injected[name]; got < want[name]*n {
			problems = append(problems, fmt.Sprintf("the runs of the faults injected the fault %s %d times, want at least %d", name, got, want[name]*n))
		}
	}
	if rep.AuthRunsCompleted < size.AuthRuns*n {
		problems = append(problems, fmt.Sprintf("the runs completed %d auth runs, want at least %d", rep.AuthRunsCompleted, size.AuthRuns*n))
	}
	if testport.Enabled && variant == "" && size.AuthRuns > 0 {
		if missing := rep.Scenes.Missing(authcheck.SceneNames); len(missing) > 0 {
			problems = append(problems, fmt.Sprintf("the auth scenes %v did not happen", missing))
		}
	}
	if size.CrashPoints > 0 {
		for _, kind := range harness.CrashKinds(variant) {
			if rep.CrashScenarios[kind] == 0 {
				problems = append(problems, fmt.Sprintf("the runs of the faults ran no scenario of the crash points of the kind %q, want at least one", kind))
			}
		}
	}
	if missing := rep.Scenes.Missing(size.Scenes(variant)); len(missing) > 0 {
		problems = append(problems, fmt.Sprintf("the scenes %v of the faults did not happen", missing))
	}
	return problems
}

// checkFaults fails the test unless the runs of the faults of size with the
// variant and n seeds, whose counts rep holds, injected each fault of the
// size n times, ran a scenario of each kind of the crash points of the
// variant, and made each scene of the faults of the size happen.
func checkFaults(t *testing.T, size harness.Size, variant string, n int, rep *harness.FaultReport) {
	t.Helper()
	for _, msg := range faultProblems(size, variant, n, rep) {
		t.Error(msg)
	}
}
