package node

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/watchreg"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func initWatchRegistry(n *Node) *watchreg.Registry {
	epoch := n.router.currentMap().Epoch
	shards := make([]watchreg.ShardInit, 0, len(n.shards))
	for _, sh := range n.shards {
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
		RefLSN:            refRoot.Published,
		RefCatalogVersion: ids.CatalogVersion(refRoot.Catalog),
		FormatFenceErr: func(tn tenant.Key, rej *commitrequest.FenceRejected) error {
			return formatWatchFenceErr(n, tn, rej)
		},
	})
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
			n.watches.OnFenceApplied(sh.id, kt, opt.Some(f))
		case logentry.TableDelete:
			k, ok := keys.KindOf(m.Key)
			if !ok || k != keys.TenantFence {
				continue
			}
			kt, err := keyspace.DecodeTenantFenceKey(m.Key)
			if err != nil {
				return fmt.Errorf("decode tenant fence key delete on shard %q: %w", sh.id, err)
			}
			n.watches.OnFenceApplied(sh.id, kt, opt.None[keyspace.TenantFence]())
		case logentry.TableDeleteRange:
			if bytes.Compare(m.Lower, keys.TenantFence.End()) < 0 && (m.Upper == nil || bytes.Compare(keys.TenantFence.Tag(), m.Upper) < 0) {
				fences, err := n.loadFences(sh)
				if err != nil {
					return fmt.Errorf("reload tenant fences on shard %q after range delete: %w", sh.id, err)
				}
				n.watches.OnShardFencesReplaced(sh.id, fences)
			}
		}
	}
	return nil
}

func formatWatchFenceErr(n *Node, tn tenant.Key, rej *commitrequest.FenceRejected) error {
	if rej.Fenced {
		return n.tenantFenced(tn, rej.FenceID)
	}
	v, err := n.meta.machine.Views().View()
	if err != nil {
		return dberr.New(reasons.LeaderUnavailable, "the meta state machine stopped")
	}
	names, err := catalog.Scan(v.Scan).TenantTypeNames()
	if err = errors.Join(err, v.Close()); err != nil {
		return err
	}
	typeName, ok := names[tn.TypeID()]
	if !ok {
		return errors.New("the tenant type of a fenced tenant has no name in the catalog")
	}
	return dberr.New(reasons.TenantFenced, "the tenant is not fenced with the fence_token of the watch; send it again without fence_token",
		dberr.FieldIdent(reasons.MetadataTenantType, typeName),
		dberr.FieldIdent(reasons.MetadataTenant, dberr.IdentOf(tn)))
}
