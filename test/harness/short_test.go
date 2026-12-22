package harness_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness"
	"github.com/osmiadb/osmia/test/harness/check"
)

var seedFlag = harness.SeedFlag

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

// shortRunSeeds returns the seeds of the short run: the fixed seeds by
// default, one new seed with -seed=new, or the seed of -seed.
func shortRunSeeds(t *testing.T) []harness.Seed {
	t.Helper()
	seeds, drawn, err := resolveShortRunSeeds(*seedFlag, harness.NewSeed)
	if err != nil {
		t.Fatal(err)
	}
	if drawn {
		t.Logf("the new seed is %s; run it again with: go test ./test/harness -run '^TestShortRun$' -processes -seed=%s", seeds[0], seeds[0])
	}
	return seeds
}

// TestShortRun is the short run: the load of every fixed seed (or of the
// single seed selected by -seed), on every Journal and on a server through
// its public entries, and the faults of the short size with each of these
// seeds. It passes when the checkers find no violation, when the run injects
// each fault of the size, and when each scene of the faults of the size
// happens. With the fixed seeds, in the test-only build, whose server
// processes count the scenes of the Streams, each scene of the Streams
// happens in the runs on a server: an EMIT that max_size rejects, one that
// max_size_per_tenant rejects, the delete of the oldest events to make room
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
	seeds := shortRunSeeds(t)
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
	t.Logf("faults that the short run injected: %v, with the scenarios of the crash points %v", faults.Injected, faults.CrashScenarios)
	checkFaults(t, size, "", len(seeds), faults)
	if missing := faults.Scenes.Missing(check.SkipRowSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of ON ROW ERROR SKIP did not happen in the runs of the faults", missing)
	}
	all := check.Scenes{}
	all.Add(total)
	all.Add(faults.Scenes)
	if testport.Enabled && *seedFlag == "" {
		checkShortRunScenes(t, servers, all)
	}
}

// checkShortRunScenes fails the test unless each scene that the runs of the
// fixed seeds reach happened: servers holds the scenes of the runs on a
// server, and all those of every run and of the faults.
func checkShortRunScenes(t *testing.T, servers, all check.Scenes) {
	t.Helper()
	if missing := servers.Missing(check.StreamSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the Streams did not happen in the runs of the fixed seeds on a server", missing)
	}
	if missing := all.Missing(check.AlterSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the online changes of the definitions of tables did not happen in the runs of the fixed seeds", missing)
	}
	if missing := all.Missing(check.LinkSharedSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of composite LINKs and SHARED tables did not happen in the runs of the fixed seeds", missing)
	}
	if missing := all.Missing(check.TenantTypeSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the tenant types did not happen in the runs of the fixed seeds", missing)
	}
	if missing := all.Missing(check.DynamicSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the dynamic SQL and pipelined Transactions did not happen in the runs of the fixed seeds", missing)
	}
	if missing := servers.Missing(check.ColumnarSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the columnar projection did not happen in the runs of the fixed seeds on a server", missing)
	}
	if missing := servers.Missing(harness.LimitProbeSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the probes of the limits did not happen in the runs of the fixed seeds on a server", missing)
	}
	if missing := servers.Missing(check.UnsettledSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the probes of the unsettled events did not happen in the runs of the fixed seeds on a server", missing)
	}
	if missing := servers.Missing(check.SkipSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of ON ROW ERROR SKIP did not happen in the runs of the fixed seeds on a server", missing)
	}
	if missing := all.Missing(slices.Concat(check.ScheduleSceneNames, harness.ScheduleRefusalSceneNames)); len(missing) > 0 {
		t.Errorf("the scenes %v of the Schedules did not happen in the runs of the faults of the fixed seeds", missing)
	}
	if missing := all.Missing(slices.Concat(check.OutboxSceneNames, harness.OutboxRefusalSceneNames)); len(missing) > 0 {
		t.Errorf("the scenes %v of the outboxes did not happen in the runs of the faults of the fixed seeds", missing)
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
	for name, n := range rep.Injected {
		total.Injected[name] += n
	}
	for name, n := range rep.CrashScenarios {
		total.CrashScenarios[name] += n
	}
	total.Scenes.Add(rep.Scenes)
}

// checkFaults fails the test unless the runs of the faults of size with the
// variant and n seeds, whose counts rep holds, injected each fault of the
// size n times, ran a scenario of each kind of the crash points of the
// variant, and made each scene of the faults of the size happen.
func checkFaults(t *testing.T, size harness.Size, variant string, n int, rep *harness.FaultReport) {
	t.Helper()
	want := map[string]int{
		harness.FaultKill:       size.Kills,
		harness.FaultCrashPoint: size.CrashPoints,
		harness.FaultWrite:      size.WriteFailures,
		harness.FaultCorruption: size.Corruptions,
		harness.FaultClock:      size.ClockJumps,
		harness.FaultDisconnect: size.Disconnects,
	}
	for _, name := range harness.FaultNames {
		if got := rep.Injected[name]; got < want[name]*n {
			t.Errorf("the runs of the faults injected the fault %s %d times, want at least %d", name, got, want[name]*n)
		}
	}
	if size.CrashPoints > 0 {
		for _, kind := range harness.CrashKinds(variant) {
			if rep.CrashScenarios[kind] == 0 {
				t.Errorf("the runs of the faults ran no scenario of the crash points of the kind %q, want at least one", kind)
			}
		}
	}
	if missing := rep.Scenes.Missing(size.Scenes(variant)); len(missing) > 0 {
		t.Errorf("the scenes %v of the faults did not happen", missing)
	}
}
