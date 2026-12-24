//go:build !osmiatest

package harness_test

import (
	"testing"

	"github.com/osmiadb/osmia/test/harness"
)

// TestRunFaultsRefusesTheFaultsOfTheTestOnlyBuild checks that this build
// refuses the crash points and the write failures, which need the disk of
// the test-only build, and the defect switches, which only the test-only
// build has, before it runs anything.
func TestRunFaultsRefusesTheFaultsOfTheTestOnlyBuild(t *testing.T) {
	for _, cfg := range []harness.FaultConfig{
		{Size: harness.Size{CrashPoints: 1}},
		{Size: harness.Size{WriteFailures: 1}},
		{Size: harness.Size{BackupDestinations: 1}},
		{Size: harness.Size{JWKS: 1}},
		{Size: harness.Size{Kills: 1}, Defects: []string{"events_without_table_changes"}},
	} {
		cfg.Seed, cfg.Root = 1, t.TempDir()
		if rep, err := harness.RunFaults(harness.Context(t), cfg); err == nil {
			t.Fatalf("RunFaults(%+v) = %+v, want an error", cfg, rep)
		}
		emptyDir(t, cfg.Root)
	}
	root := t.TempDir()
	cfg := harness.ProcessConfig{Seed: 1, Root: root, Lives: []harness.Life{{Load: true}}, Defects: []string{"events_without_table_changes"}}
	if res, err := harness.RunProcess(harness.Context(t), cfg); err == nil {
		t.Fatalf("RunProcess(%+v) = %+v, want an error", cfg, res)
	}
	emptyDir(t, root)
}
