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
)

var seedFlag = flag.String("seed", "", `the seed: empty uses each test's default (the fixed seeds for the short run, the first fixed seed for runs with a defect switch, and a new seed for the completion run), "new" draws one new seed, and a decimal integer runs that seed`)

const seedNew = "new"

var (
	shortPartFlag   = flag.String("short-part", "", `a part of the fixed seeds of the short run, as k/n: the short run takes the fixed seeds whose index in their list, modulo n, is k, and leaves out the checks of the scenes, which need every fixed seed; empty takes every seed`)
	shortReportFlag = flag.String("short-report", "", "path to write the JSON summary of the scenes of the part of -short-part")
	shortMergeFlag  = flag.String("short-merge", "", "directory of the JSON summaries of every part of the short run to merge, and to check the scenes of")
)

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

// shortRunPart returns the seeds of seeds whose index modulo n is k, for
// the part "k/n" of the flag -short-part.
func shortRunPart(seeds []harness.Seed, part string) ([]harness.Seed, error) {
	p, err := harness.ParseFaultPart(part)
	if err != nil {
		return nil, err
	}
	var out []harness.Seed
	for i, s := range seeds {
		if i%p.Total == p.Index {
			out = append(out, s)
		}
	}
	return out, nil
}

// resolveDefectSeed returns the seed of a run with a defect switch for
// flagVal: the first fixed seed by default, a fresh seed for "new", or the
// parsed decimal seed.
func resolveDefectSeed(flagVal string, newSeed func() harness.Seed) (harness.Seed, error) {
	switch flagVal {
	case "":
		return harness.FixedSeeds()[0], nil
	case seedNew:
		return newSeed(), nil
	default:
		return harness.ParseSeed(flagVal)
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
// default, one new seed with -seed=new, or else the seed of -seed.
func shortRunSeeds(t *testing.T) []harness.Seed {
	t.Helper()
	seeds, drawn, err := resolveShortRunSeeds(*seedFlag, harness.NewSeed)
	if err != nil {
		t.Fatal(err)
	}
	if *shortPartFlag != "" {
		if *seedFlag != "" {
			t.Fatal("-short-part takes a part of the fixed seeds, and -seed gives other seeds")
		}
		if seeds, err = shortRunPart(seeds, *shortPartFlag); err != nil {
			t.Fatal(err)
		}
		t.Logf("the part %s of the fixed seeds: %v", *shortPartFlag, seeds)
	}
	if drawn {
		t.Logf("the new seed is %s; run it again with: go test ./test/harness -run '^TestShortRun$' -seed=%s", seeds[0], seeds[0])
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
// segment of the Stream layer. The runs of the fixed seeds also reach each
// scene of the Append-Only tables and of the Columnar Store, and each scene
// of the online changes of the definitions of tables. With
// -short-part, the run takes a part of the fixed seeds, and leaves out these
// checks of the scenes, which need every fixed seed. With -short-report, it
// writes the scenes of the part, and TestShortMerge checks them with those of
// the other parts.
func TestShortRun(t *testing.T) {
	seeds := shortRunSeeds(t)
	total := harness.Scenes{}
	for _, ll := range logLayers {
		for _, seed := range seeds {
			t.Run(ll.Name+"/seed="+seed.String(), func(t *testing.T) {
				res, err := harness.Run(t.Context(), harness.Config{Seed: seed, LogLayer: ll, Root: keepRoot()})
				if err != nil {
					t.Fatal(err)
				}
				t.Logf("%d events, %d commits, state at %s, scenes %v", len(res.History), len(res.Commits), res.Live, res.Scenes)
				total.Add(res.Scenes)
				reportViolations(t, res)
			})
		}
	}
	servers := harness.Scenes{}
	for _, seed := range seeds {
		t.Run(harness.ServerLogLayer+"/seed="+seed.String(), func(t *testing.T) {
			res, err := harness.RunServer(t.Context(), harness.ServerConfig{Seed: seed, Root: keepRoot()})
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("%d events, %d commits, state at %s, scenes %v", len(res.History), len(res.Commits), res.Live, res.Scenes)
			servers.Add(res.Scenes)
			total.Add(res.Scenes)
			reportViolations(t, res)
		})
	}
	size := harness.ShortSize()
	faults := harness.Scenes{}
	injected := map[string]int{}
	for _, seed := range seeds {
		t.Run("faults/seed="+seed.String(), func(t *testing.T) {
			rep := runFaults(t, seed, size)
			faults.Add(rep.Scenes)
			for name, n := range rep.Injected {
				injected[name] += n
			}
		})
	}
	t.Logf("scenes of the short run: %v", total)
	t.Logf("scenes of the faults of the short run, with the size %+v: %v", size, faults)
	t.Logf("faults that the short run injected: %v", injected)
	checkFaults(t, size, len(seeds), injected, faults)
	all := harness.Scenes{}
	all.Add(total)
	all.Add(faults)
	if *shortReportFlag != "" {
		if err := writeShortPartReport(*shortReportFlag, *shortPartFlag, seeds, servers, all); err != nil {
			t.Fatal(err)
		}
	}
	if testport.Enabled && *seedFlag == "" && *shortPartFlag == "" {
		checkShortRunScenes(t, servers, all)
	}
}

// checkShortRunScenes fails the test unless each scene that the runs of the
// fixed seeds reach happened: servers holds the scenes of the runs on a
// server, and all those of every run and of the faults.
func checkShortRunScenes(t *testing.T, servers, all harness.Scenes) {
	t.Helper()
	if missing := servers.Missing(harness.StreamSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the Streams did not happen in the runs of the fixed seeds on a server", missing)
	}
	if missing := all.Missing(harness.AppendSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the Append-Only tables did not happen in the runs of the fixed seeds", missing)
	}
	if missing := all.Missing(harness.AlterSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the online changes of the definitions of tables did not happen in the runs of the fixed seeds", missing)
	}
	if missing := all.Missing(harness.LinkSharedSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of composite LINKs and SHARED tables did not happen in the runs of the fixed seeds", missing)
	}
}

// shortPartReport is the JSON summary of a part of the short run.
type shortPartReport struct {
	Part    string         `json:"part"`
	Seeds   []harness.Seed `json:"seeds"`
	Servers harness.Scenes `json:"servers"`
	Scenes  harness.Scenes `json:"scenes"`
}

// writeShortPartReport writes the summary of the part of the short run to
// path.
func writeShortPartReport(path, part string, seeds []harness.Seed, servers, all harness.Scenes) error {
	if part == "" {
		return errors.New("-short-report needs -short-part")
	}
	data, err := json.MarshalIndent(shortPartReport{Part: part, Seeds: seeds, Servers: servers, Scenes: all}, "", "  ")
	if err != nil {
		return fmt.Errorf("encode the report of the short run: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create the directory of the report of the short run: %w", err)
	}
	if err := os.WriteFile(path, append(data, '\n'), 0o644); err != nil {
		return fmt.Errorf("write the report of the short run: %w", err)
	}
	return nil
}

// mergeShortPartReports reads the summaries of the parts of the short run in
// dir. It returns the scenes of the runs on a server and those of every run
// and of the faults, and the number of parts. It refuses the summaries
// unless they are every part k/n of one n, each with the fixed seeds of its
// part.
func mergeShortPartReports(dir string) (servers, all harness.Scenes, parts int, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("read the directory of the reports of the short run %s: %w", dir, err)
	}
	var seen []string
	servers, all = harness.Scenes{}, harness.Scenes{}
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".json" {
			continue
		}
		full := filepath.Join(dir, e.Name())
		data, err := os.ReadFile(full)
		if err != nil {
			return nil, nil, 0, fmt.Errorf("read %s: %w", full, err)
		}
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.DisallowUnknownFields()
		var doc shortPartReport
		if err := dec.Decode(&doc); err != nil {
			return nil, nil, 0, fmt.Errorf("decode %s: %w", full, err)
		}
		if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
			return nil, nil, 0, fmt.Errorf("decode %s: data after the report", full)
		}
		p, err := harness.ParseFaultPart(doc.Part)
		if err != nil {
			return nil, nil, 0, fmt.Errorf("%s: %w", full, err)
		}
		if seen == nil {
			seen = make([]string, p.Total)
		} else if p.Total != len(seen) {
			return nil, nil, 0, fmt.Errorf("%s has the part %s, want a part of %d", full, doc.Part, len(seen))
		}
		if prev := seen[p.Index]; prev != "" {
			return nil, nil, 0, fmt.Errorf("the part %s is in %s and in %s", doc.Part, prev, e.Name())
		}
		seen[p.Index] = e.Name()
		want, err := shortRunPart(harness.FixedSeeds(), doc.Part)
		if err != nil {
			return nil, nil, 0, err
		}
		if !slices.Equal(doc.Seeds, want) {
			return nil, nil, 0, fmt.Errorf("%s has the seeds %v, want the fixed seeds of the part %s: %v", full, doc.Seeds, doc.Part, want)
		}
		servers.Add(doc.Servers)
		all.Add(doc.Scenes)
	}
	if seen == nil {
		return nil, nil, 0, fmt.Errorf("no report of the short run in %s", dir)
	}
	for k, name := range seen {
		if name == "" {
			return nil, nil, 0, fmt.Errorf("no report of the part %d/%d of the short run in %s", k, len(seen), dir)
		}
	}
	return servers, all, len(seen), nil
}

// TestShortMerge merges the summaries that the parts of the short run wrote
// with -short-report into the directory of -short-merge, and checks the
// scenes that need every fixed seed. It needs the test-only build, whose
// server processes count the scenes.
func TestShortMerge(t *testing.T) {
	if *shortMergeFlag == "" {
		t.Skip("the merge of the parts of the short run runs only with the flag -short-merge")
	}
	if !testport.Enabled {
		t.Fatal("the scenes of the short run need the test-only build; run the tests with -tags osmiatest")
	}
	servers, all, parts, err := mergeShortPartReports(*shortMergeFlag)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("merged %d parts of the short run: scenes %v", parts, all)
	checkShortRunScenes(t, servers, all)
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
	return runFaultsPart(t, seed, size, harness.FaultPart{})
}

// runFaultsPart runs part of the faults of size with the seed, and fails the
// test on each violation.
func runFaultsPart(t *testing.T, seed harness.Seed, size harness.Size, part harness.FaultPart) *harness.FaultReport {
	t.Helper()
	rep, err := harness.RunFaults(t.Context(), harness.FaultConfig{Seed: seed, Root: keepRoot(), Size: size, Part: part})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d runs, faults %v, scenes %v", rep.Runs, rep.Injected, rep.Scenes)
	for _, res := range rep.Failed {
		for _, v := range res.Violations {
			t.Errorf("%s: %v", res.Fault, v)
		}
		t.Errorf("the run of the %s found %d violations, and is kept in %s; after the fix, add the seed %s of the run of the faults to the fixed seeds", res.Fault, len(res.Violations), res.Kept, seed)
	}
	return rep
}

// checkFaults fails the test unless the runs of the faults of size with n
// seeds injected each fault of the size n times, and unless each scene of
// the faults of the size happened.
func checkFaults(t *testing.T, size harness.Size, n int, injected map[string]int, scenes harness.Scenes) {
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
		if got := injected[name]; got < want[name]*n {
			t.Errorf("the runs of the faults injected the fault %s %d times, want at least %d", name, got, want[name]*n)
		}
	}
	if missing := scenes.Missing(size.Scenes()); len(missing) > 0 {
		t.Errorf("the scenes %v of the faults did not happen", missing)
	}
}
