//go:build !osmiatest

package boot

import (
	"testing"

	"github.com/osmiadb/osmia/internal/node"
)

func assertReservedWatchSlotsZero(*testing.T, *node.Node) {}
