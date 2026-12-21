package holdcounter

import (
	"os"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func TestNewUsesSharedOrPrivateFlag(t *testing.T) {
	var shared atomic.Bool
	c1 := New(&shared)
	c2 := New(&shared)
	if c1.flag != &shared || c2.flag != &shared {
		t.Fatal("New with shared flag must use the supplied atomic.Bool")
	}
	priv := New(nil)
	if priv.flag != &priv.own {
		t.Fatal("New(nil) must bind to its own private atomic.Bool")
	}
	// With testport disabled or fault inactive, Wait is a non-blocking no-op.
	c1.Wait()
	priv.Wait()
}
