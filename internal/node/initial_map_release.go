//go:build !osmiatest

package node

import (
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
)

type testOptions struct{}

func (testOptions) initialShardMap() (opt.Val[shardmap.Map], error) {
	return opt.None[shardmap.Map](), nil
}
