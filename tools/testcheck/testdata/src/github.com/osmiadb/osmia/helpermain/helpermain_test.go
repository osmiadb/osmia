package helpermain

import (
	"os"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) {
	os.Exit(runWithSetup(m))
}

func runWithSetup(m *testing.M) int {
	return runInner(m)
}

func runInner(m *testing.M) int {
	return leakcheck.Run(m)
}

func TestA(t *testing.T) {}
