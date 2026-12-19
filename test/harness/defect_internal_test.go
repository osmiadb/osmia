//go:build osmiatest

package harness

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The tests with a defect switch. Each runs one run whose lives pass the
// path of its defect, so that the first life that meets the defect leaves a
// record that a check reports, and the test fails unless the run reports a
// violation of the invariant that the defect breaks. Whether the load of the
// runs of the faults reaches each path is what the scenes check.

// violationKind says which violations a run with a defect reports: its name
// for the log, and whether a violation is of the kind.
type violationKind struct {
	name string
	is   func(history.Violation) bool
}

// ofInvariant returns the kind of the violations of the invariant.
func ofInvariant(invariant string) violationKind {
	return violationKind{name: invariant, is: func(v history.Violation) bool { return v.Invariant == invariant }}
}

// ofViolation returns the kind of the violations of the invariant whose
// message holds part, so that a test with a defect names the check that
// reports it.
func ofViolation(invariant, part string) violationKind {
	return violationKind{name: invariant + " that says " + part, is: func(v history.Violation) bool {
		return v.Invariant == invariant && strings.Contains(v.Message, part)
	}}
}

// defectRun runs a run with the seed s in a new directory under root, with
// the defect switches defects in each child process and server process, and
// returns its record. It has the type of the run of a variant of a fault.
type defectRun = func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error)

// checkDefect runs run with the first fixed seed by default, a new seed
// with -seed=new, or the seed of -seed: once without a defect switch, and
// once with the defect switch defect on. The switch is on in this process
// too while the second run runs, for the State Machines and the checks of
// the harness in this process. The test fails unless the first run reports
// no violation, and the second reports a violation of the kind, and is
// kept. So the violation comes from the defect, and not from the run.
//
// A test binary with the race detector skips the runs. They show that the
// checks find a defect, and the test-only build without the race detector
// runs them. The server code that they run is the code of the runs without
// a defect, which the race detector checks in the other tests.
func checkDefect(t *testing.T, defect string, kind violationKind, run defectRun) {
	t.Helper()
	NeedProcesses(t)
	if raceBuild {
		t.Skip("the runs with a defect switch run in the test-only build without the race detector")
	}
	seed, err := ResolveDefectSeed(*SeedFlag, NewSeed)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("the seed is %s; run it again with: go test -tags osmiatest ./test/harness -run '^%s$' -processes -seed=%s", seed, t.Name(), seed)
	logViolations := func(res *Result) {
		for i, v := range res.Violations {
			t.Logf("violation %d: check=%q invariant=%q msg=%q", i, v.Check, v.Invariant, v.Message)
		}
	}
	res, _, err := run(Context(t), t.TempDir(), seed, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Violations) > 0 {
		logViolations(res)
		t.Fatalf("without a defect, the run reported %d violations, want none", len(res.Violations))
	}
	testport.SetDefect(defect, true)
	res, _, err = run(Context(t), t.TempDir(), seed, []string{defect})
	testport.SetDefect(defect, false)
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(res.Violations, kind.is)
	if i < 0 {
		logViolations(res)
		t.Fatalf("with the defect %s, the run reported %d violations, and none of %s", defect, len(res.Violations), kind.name)
	}
	t.Logf("with the defect %s, the run reported %d violations, the first of %s: %s", defect, len(res.Violations), kind.name, res.Violations[i])
	if res.Kept == "" {
		t.Errorf("the run found %d violations, and was not kept", len(res.Violations))
	}
}

// serverScript returns the run on a server whose life with the load runs
// the setup of the load of the seed, and then the requests that script
// gives, one after the other, with the small thresholds. A second life
// reads every table of the load, and SIGTERM stops it.
func serverScript(script func(l workload.TxLoad, p *workload.Planner) []workload.TxOp) defectRun {
	return func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		lives := []serverLife{{load: true, small: true}, {small: true}}
		return runServerFault(ctx, root, serverRun{seed: s, lives: lives, defects: defects, script: script})
	}
}

// setupOnly is the script of a run whose setup meets the defect: it sends
// no request after the setup.
func setupOnly(workload.TxLoad, *workload.Planner) []workload.TxOp { return nil }
