package harness_test

import (
	"flag"
	"testing"

	"github.com/osmiadb/osmia/test/harness"
)

var completionFlag = flag.Bool("completion", false, "run the completion run of the faults, with a new seed or the seed of the flag -seed")

// TestCompletionRun is the completion run: the faults of the completion size,
// with a new seed. It needs the test-only build, and runs only with the flag
// -completion. It passes when the checkers find no violation, when the run
// injects each fault as many times as the size says, when each scene of the
// faults happens, when each scene of the load of batches and interactive
// transactions on a server happens, when each scene of the load of the
// rules of the tables happens, when each scene of the storage engine
// happens, when each scene of the Streams and of the scheduled events
// happens, when each scene of the Append-Only tables and of the Columnar
// Store happens, and when each scene of the online changes of the
// definitions of tables happens. At the end, it measures the cost that the range
// deletions of PURGE TENANT add to the reads, and logs it. The cost has no
// limit, so the test does not judge it.
func TestCompletionRun(t *testing.T) {
	if !*completionFlag {
		t.Skip("the completion run runs only with the flag -completion")
	}
	seed, err := resolveCompletionSeed(*seedFlag, harness.NewSeed)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("the seed is %s; run it again with: go test -tags osmiatest ./test/harness -run '^TestCompletionRun$' -completion -seed=%s", seed, seed)
	size := harness.CompletionSize
	rep := runFaults(t, seed, size)
	t.Logf("faults that the completion run injected: %v", rep.Injected)
	t.Logf("scenes of the completion run: %v", rep.Scenes)
	checkFaults(t, size, 1, rep.Injected, rep.Scenes)
	if missing := rep.Scenes.Missing(harness.TxSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the load of batches and interactive transactions on a server did not happen", missing)
	}
	if missing := rep.Scenes.Missing(harness.RuleSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the load of the rules of the tables did not happen", missing)
	}
	if missing := rep.Scenes.Missing(harness.EngineSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the storage engine did not happen", missing)
	}
	if missing := rep.Scenes.Missing(harness.StreamSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the Streams did not happen", missing)
	}
	if missing := rep.Scenes.Missing(harness.ScheduledSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the scheduled events did not happen", missing)
	}
	if missing := rep.Scenes.Missing(harness.AppendSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the Append-Only tables and of the Columnar Store did not happen", missing)
	}
	if missing := rep.Scenes.Missing(harness.AlterSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the online changes of the definitions of tables did not happen", missing)
	}
	cost, err := harness.MeasurePurgeCost(t.Context())
	if err != nil {
		t.Fatalf("measure the cost of the range deletions of PURGE TENANT: %v", err)
	}
	t.Logf("the cost of the range deletions of PURGE TENANT: %s", cost)
}
