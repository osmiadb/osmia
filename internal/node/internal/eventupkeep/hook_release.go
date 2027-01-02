//go:build !osmiatest

package eventupkeep

import (
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
)

func scatteredBeforeCommit(ids.ShardID) func(*commitrequest.Request) { return nil }
