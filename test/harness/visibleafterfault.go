package harness

import (
	"context"
	"errors"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// visibleAfterKillGap advances the OS clock of Life 1 past the 1-hour
// VISIBLE AFTER delay of the per-tenant setup events in ev_sched.
const visibleAfterKillGap = 2 * time.Hour

// visibleAfterKillFaultRun runs a server kill fault that promotes the due
// scheduled events created during load setup after SIGKILL and a restart past
// their VISIBLE AFTER delay. It needs the test-only build to pin the OS clock
// of each life.
func visibleAfterKillFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	if !testport.Enabled {
		return nil, 0, errors.New("a VISIBLE AFTER kill fault pins the clock of the server, which needs the test-only build; run the tests with -tags osmiatest")
	}
	return runServerFault(ctx, root, planVisibleAfterKillRun(s, defects))
}

// planVisibleAfterKillRun plans two lives for the seed s. Life 0 pins the
// clock to start, runs only the load setup (which commits one VISIBLE AFTER
// 1 hour event in ev_sched per tenant), and exits on SIGKILL from drive;
// script is non-nil so the server fault runner skips the random load workers
// and invokes drive. Life 1 boots visibleAfterKillGap later, where the runner
// enables promotion_hold automatically after a kill so the standard PromoteOps
// batches promote the due ev_sched events synchronously.
func planVisibleAfterKillRun(s Seed, defects []string) serverRun {
	start := clock.Real{}.WallNow().Time().Truncate(time.Minute).Add(10 * time.Second)
	return serverRun{
		seed:    s,
		defects: defects,
		lives: []serverLife{
			{load: true, small: true, bootClock: clockAt{at: start}},
			{small: true, bootClock: clockAt{at: start.Add(visibleAfterKillGap)}},
		},
		script: func(_ workload.TxLoad, _ *workload.Planner) []workload.TxOp {
			return nil
		},
		drive: func(_ context.Context, srv scriptServer) error {
			return srv.kill()
		},
	}
}
