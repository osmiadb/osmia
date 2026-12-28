package backup

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
)

func makeShardMap(tenants int, epoch ids.ShardMapEpoch) shardmap.Map {
	ranges := make([]shardmap.BucketRange, tenants)
	var start uint16
	base := keyspace.BucketCount / tenants
	rem := keyspace.BucketCount % tenants
	for i := range tenants {
		w := base
		if i < rem {
			w++
		}
		ranges[i] = shardmap.BucketRange{
			Start:   start,
			End:     start + uint16(w),
			ShardID: shardmap.DataShardID(i + 1),
		}
		start += uint16(w)
	}
	return shardmap.Map{Epoch: epoch, Ranges: ranges}
}
