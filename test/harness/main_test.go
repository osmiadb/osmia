package harness_test

import (
	"os"
	"testing"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/test/harness"
)

// TestMain runs one life of a run in child processes when the test binary is
// such a child process, and runs the tests otherwise.
func TestMain(m *testing.M) {
	harness.ChildMain()
	os.Exit(leakcheck.Run(m))
}

// executors makes the executors of backgroundtest for the nodes that a
// measure of t opens in the process.
func executors(t *testing.T) harness.Executors {
	return func(c clock.Clock) *background.Executor { return backgroundtest.New(t, c) }
}
