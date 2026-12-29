package harness

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// TestQuiesceRunKeepsItsDeliveriesOnASlowRunner holds the deliveries of the
// quiesce run unsettled in real time while the server runs its background
// work, as a slow runner does, and checks that the server ends none of them
// before the run settles them.
func TestQuiesceRunKeepsItsDeliveriesOnASlowRunner(t *testing.T) {
	NeedProcesses(t)
	if !testport.Enabled {
		t.Skip("the quiesce run uses the control clock of the test-only build")
	}
	seed, err := ResolveDefectSeed(*SeedFlag, NewSeed)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("the seed is %s; run it again with: go test -tags osmiatest ./test/harness -run '^%s$' -processes -seed=%s", seed, t.Name(), seed)
	res, life2Settled, life2Resumed, err := runQuiesceFault(Context(t), t.TempDir(), seed, nil, 1500*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range res.Violations {
		t.Errorf("violation %d: %s", i, v)
	}
	if !life2Settled || !life2Resumed {
		t.Errorf("life 2 settled the overdue deliveries = %t and resumed = %t, want both", life2Settled, life2Resumed)
	}
}
