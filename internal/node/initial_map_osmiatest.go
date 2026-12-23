//go:build osmiatest

package node

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
)

type testOptions struct {
	// InitialShardMap, when non-empty, supplies the protobuf-encoded shard map
	// (from shardmap.Marshal) used to initialize a new database and write 0x17.
	InitialShardMap []byte
}

func (o testOptions) initialShardMap() (opt.Val[shardmap.Map], error) {
	if len(o.InitialShardMap) == 0 {
		return opt.None[shardmap.Map](), nil
	}
	sm, err := shardmap.Unmarshal(o.InitialShardMap)
	if err != nil {
		return opt.None[shardmap.Map](), fmt.Errorf("open the node: invalid initial shard map: %w", err)
	}
	return opt.Some(sm), nil
}
