package node

import (
	"bytes"
	"fmt"

	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/node/internal/watchreg"
	"github.com/osmiadb/osmia/internal/opt"
)

func initWatchRegistry(n *Node) *watchreg.Registry {
	epoch := n.router.currentMap().Epoch
	shards := make([]watchreg.ShardInit, 0, len(n.dataShards))
	for _, sh := range n.dataShards {
		shards = append(shards, watchreg.ShardInit{
			ID: sh.id,
			Pos: watchreg.Pos{
				LSN:            sh.machine.AppliedLSN(),
				CatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
				ShardMapEpoch:  epoch,
			},
		})
	}
	refRoot := n.ref.Root()
	return watchreg.New(watchreg.Config{
		Shards:            shards,
		ShardMapEpoch:     epoch,
		RefLSN:            refRoot.Published,
		RefCatalogVersion: ids.CatalogVersion(refRoot.Catalog),
	})
}

func watchFenceState(f keyspace.TenantFence) watchreg.FenceState {
	return watchreg.FenceState{
		FenceID:     fencetoken.NewFenceID(f.FenceID),
		TokenDigest: f.TokenDigest,
	}
}

func watchFenceMap(fences map[keyspace.Tenant]keyspace.TenantFence) map[keyspace.Tenant]watchreg.FenceState {
	if len(fences) == 0 {
		return nil
	}
	out := make(map[keyspace.Tenant]watchreg.FenceState, len(fences))
	for kt, f := range fences {
		out[kt] = watchFenceState(f)
	}
	return out
}

func applyWatchFences(n *Node, sh *shardUnit, mutations []logentry.Mutation) error {
	for _, m := range mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			k, ok := keys.KindOf(m.Key)
			if !ok || k != keys.TenantFence {
				continue
			}
			kt, err := keyspace.DecodeTenantFenceKey(m.Key)
			if err != nil {
				return fmt.Errorf("decode tenant fence key on shard %q: %w", sh.id, err)
			}
			f, err := keyspace.DecodeTenantFence(m.Value)
			if err != nil {
				return fmt.Errorf("decode tenant fence value on shard %q: %w", sh.id, err)
			}
			n.watches.OnFenceApplied(sh.id, kt, opt.Some(watchFenceState(f)))
		case logentry.TableDelete:
			k, ok := keys.KindOf(m.Key)
			if !ok || k != keys.TenantFence {
				continue
			}
			kt, err := keyspace.DecodeTenantFenceKey(m.Key)
			if err != nil {
				return fmt.Errorf("decode tenant fence key delete on shard %q: %w", sh.id, err)
			}
			n.watches.OnFenceApplied(sh.id, kt, opt.None[watchreg.FenceState]())
		case logentry.TableDeleteRange:
			if bytes.Compare(m.Lower, keys.TenantFence.End()) < 0 && (m.Upper == nil || bytes.Compare(keys.TenantFence.Tag(), m.Upper) < 0) {
				fences, err := n.loadFences(sh)
				if err != nil {
					return fmt.Errorf("reload tenant fences on shard %q after range delete: %w", sh.id, err)
				}
				n.watches.OnShardFencesReplaced(sh.id, watchFenceMap(fences))
			}
		}
	}
	return nil
}
