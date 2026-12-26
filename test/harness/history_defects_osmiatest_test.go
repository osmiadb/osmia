//go:build osmiatest

package harness

import (
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestRunFaultsHistoryDropSkipsLimited(t *testing.T) {
	checkDefect(t, testport.DefectHistoryDropSkipsLimited, ofInvariant("WT-3"), historyDropFaultRun)
}

func TestRunFaultsHistoryDropKeepsTransactions(t *testing.T) {
	NeedProcesses(t)
	seed, err := ResolveDefectSeed(*SeedFlag, NewSeed)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("the seed is %s; run it again with: go test -tags osmiatest ./test/harness -run '^%s$' -processes -seed=%s", seed, t.Name(), seed)
	res, _, err := runServerFault(Context(t), t.TempDir(), serverRun{
		seed:           seed,
		lives:          []serverLife{{load: true, small: true}, {small: true}},
		historyWindow:  historyDropWindow,
		historyPoolCap: historyDropPoolCap,
		noStraddles:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("history drop scenes: %s=%d %s=%d",
		testport.CommitHistoryPoolDropped, res.Scenes[testport.CommitHistoryPoolDropped],
		testport.CommitHistoryAgeEmptied, res.Scenes[testport.CommitHistoryAgeEmptied])
	if len(res.Violations) > 0 {
		for i, v := range res.Violations {
			t.Logf("violation %d: check=%q invariant=%q msg=%q", i, v.Check, v.Invariant, v.Message)
		}
		t.Fatalf("with history drops (%s window, %d-byte pool cap), the server run reported %d violations, want none", historyDropWindow, historyDropPoolCap, len(res.Violations))
	}
	if res.Scenes[testport.CommitHistoryPoolDropped] == 0 {
		t.Errorf("expected %s scene count > 0 under %d-byte pool cap", testport.CommitHistoryPoolDropped, historyDropPoolCap)
	}
}
