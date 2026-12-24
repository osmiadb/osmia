//go:build osmiatest

package multiview

import (
	"context"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
)

// ChunkKeys and ChunkBytes expose the scan chunk limits for osmiatest
// integration tests in package queryprocessor.
const (
	ChunkKeys  = chunkKeys
	ChunkBytes = chunkBytes
)

// ErrChunkFull and ErrQueryEnded expose internal sentinel errors for osmiatest
// integration tests in package queryprocessor.
var (
	ErrChunkFull  = errChunkFull
	ErrQueryEnded = errQueryEnded
)

// ShardSnap exposes shardSnap for osmiatest synthetic MultiView tests that
// also require a real queryprocessor.Processor topology.
type ShardSnap = shardSnap

// OpenConfig configures a synthetic MultiView constructed from pre-opened
// shard snapshots for osmiatest integration tests.
//
//exhaustruct:enforce
type OpenConfig struct {
	Router   Router
	Meta     *ShardSnap
	Global   *ShardSnap
	Shared   *ShardSnap
	Data     []*ShardSnap
	Cross    bool
	Taken    time.Time
	Catalogs *catalog.Versions
	Request  *account.Request
}

// OpenShardSnapshot exposes openShardSnapshot for osmiatest synthetic
// MultiView tests.
func OpenShardSnapshot(ctx context.Context, sh Shard) (*ShardSnap, error) {
	return openShardSnapshot(ctx, sh, slotgate.Counted)
}

// Open constructs a synthetic MultiView from pre-opened shard snapshots owned
// by the returned MultiView until Close.
func Open(ctx context.Context, cfg OpenConfig) *MultiView {
	qctx, qcancel := context.WithCancel(ctx)
	byID := map[ids.ShardID]*shardSnap{}
	var all []*shardSnap
	if cfg.Meta != nil {
		byID[cfg.Meta.id] = cfg.Meta
		all = append(all, cfg.Meta)
	}
	if cfg.Global != nil {
		byID[cfg.Global.id] = cfg.Global
		all = append(all, cfg.Global)
	}
	for _, sn := range cfg.Data {
		byID[sn.id] = sn
		all = append(all, sn)
	}
	shared := cfg.Shared
	if shared == nil {
		shared = cfg.Global
	}
	if shared != nil && !slices.Contains(all, shared) {
		all = append(all, shared)
	}
	var catVer *catalog.Version
	if cfg.Catalogs != nil && cfg.Meta != nil {
		catVer = cfg.Catalogs.Take(cfg.Meta.view.CatalogVersion())
	}
	mv := &MultiView{
		router:     cfg.Router,
		ctx:        qctx,
		cancel:     qcancel,
		meta:       cfg.Meta,
		global:     cfg.Global,
		shared:     shared,
		dataShards: slices.Clone(cfg.Data),
		cross:      cfg.Cross,
		byID:       byID,
		all:        all,
		taken:      cfg.Taken,
		catalog:    catVer,
		catalogs:   cfg.Catalogs,
		tableType:  map[catalog.ObjectID]ids.TenantTypeID{},
	}
	mv.acct = cfg.Request.Transaction(mv.checkExpired)
	return mv
}
