//go:build osmiatest

package harness_test

import (
	"testing"

	"github.com/osmiadb/osmia/test/harness"
)

// TestServerRunsReachTheScenesOfTheStreams runs the load of the fixed seeds
// on a server, in their order, until each scene of the Streams has happened.
// The scenes are of the test-only build, which the server process counts:
// an EMIT that max_size rejects, one that max_size_per_tenant rejects, the
// delete of the oldest events to make room for an event, the delete of the
// events older than max_age, and a new segment of the Stream layer. A burst
// of the load reaches the limits, and a load that waits for the max_age
// reaches the delete of the old events. The test passes when the runs find
// no violation, and each scene happened.
func TestServerRunsReachTheScenesOfTheStreams(t *testing.T) {
	total := harness.Scenes{}
	for _, seed := range harness.FixedSeeds() {
		if len(total.Missing(harness.StreamSceneNames)) == 0 {
			break
		}
		res, err := harness.RunServer(t.Context(), harness.ServerConfig{Seed: seed, Root: keepRoot()})
		if err != nil {
			t.Fatal(err)
		}
		reportViolations(t, res)
		total.Add(res.Scenes)
	}
	for _, name := range harness.StreamSceneNames {
		t.Logf("the scene %s happened %d times", name, total[name])
	}
	if missing := total.Missing(harness.StreamSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the Streams did not happen in the runs of the fixed seeds on a server", missing)
	}
}
