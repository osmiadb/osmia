package discardblank

import (
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) {
	_ = leakcheck.Run(m) // want `TestMain discards the exit code`
}

func TestA(t *testing.T) {}
