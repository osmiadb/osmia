package node

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/outbox"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

type nodeShard struct {
	n    *Node
	unit *shardUnit
}

var _ queryprocessor.Shard = nodeShard{}

func (s nodeShard) ID() ids.ShardID                 { return s.unit.id }
func (s nodeShard) Storage() queryprocessor.Storage { return stateViews{s.unit.machine.Views()} }
func (s nodeShard) Journal() queryprocessor.Journal { return s.unit.log }
func (s nodeShard) LeaderTime() time.Time {
	return termAdjudicator{n: s.n, sh: s.unit}.LeaderTime()
}
func (s nodeShard) MonoNow() clock.Mono {
	return s.n.o.Clock.MonoNow()
}
func (s nodeShard) Processor() (*queryprocessor.Processor, bool) {
	return s.unit.proc, s.unit.proc != nil
}

func (s nodeShard) BeginInFlight(mode queryprocessor.SlotAdmission) (func(), error) {
	if s.unit.proc == nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the shard leader is starting")
	}
	return s.unit.proc.BeginSlot(mode)
}

type nodeRouter struct {
	node      *Node
	meta      nodeShard
	global    nodeShard
	data      []nodeShard
	byID      map[ids.ShardID]nodeShard
	mu        sync.RWMutex
	placement shardmap.Map
}

var _ queryprocessor.ShardRouter = (*nodeRouter)(nil)

func newNodeRouter(n *Node, initMap opt.Val[shardmap.Map]) *nodeRouter {
	byID := make(map[ids.ShardID]nodeShard, len(n.shards))
	for _, sh := range n.shards {
		byID[sh.id] = nodeShard{n: n, unit: sh}
	}
	data := make([]nodeShard, 0, max(0, len(n.dataShards)-1))
	for _, sh := range n.dataShards {
		if sh.id != shardmap.GlobalID {
			data = append(data, byID[sh.id])
		}
	}
	placement := shardmap.Default()
	if sm, ok := initMap.Get(); ok {
		placement = sm
	}
	return &nodeRouter{
		node:      n,
		meta:      byID[shardmap.MetaID],
		global:    byID[shardmap.GlobalID],
		data:      data,
		byID:      byID,
		placement: placement,
	}
}

func (r *nodeRouter) setMap(m shardmap.Map) {
	r.mu.Lock()
	r.placement = m
	r.node.watches.OnShardMapEpoch(m.Epoch)
	r.mu.Unlock()
}

func (r *nodeRouter) currentMap() shardmap.Map {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.placement
}

func (r *nodeRouter) Meta() queryprocessor.Shard   { return r.meta }
func (r *nodeRouter) Global() queryprocessor.Shard { return r.global }

func (r *nodeRouter) DataShards() []queryprocessor.Shard {
	out := make([]queryprocessor.Shard, len(r.data))
	for i, sh := range r.data {
		out[i] = sh
	}
	return out
}

func (r *nodeRouter) ShardForTenant(typeID ids.TenantTypeID, tenantID string) (queryprocessor.Shard, error) {
	sh, err := r.shardForTenantIn(r.currentMap(), typeID, tenantID)
	if err != nil {
		return nil, err
	}
	return sh, nil
}

// shardForTenantIn returns the shard that the ShardMap m gives the tenant.
func (r *nodeRouter) shardForTenantIn(m shardmap.Map, typeID ids.TenantTypeID, tenantID string) (nodeShard, error) {
	id := m.ShardForTenant(typeID, tenantID)
	sh, ok := r.byID[id]
	if !ok {
		return nodeShard{}, fmt.Errorf("shard %q for a tenant is not open on this node", id)
	}
	if defectOn(defectRouteWrongShard) && len(r.data) > 1 {
		for i, cand := range r.data {
			if cand.ID() == id {
				return r.data[(i+1)%len(r.data)], nil
			}
		}
	}
	return sh, nil
}

func (r *nodeRouter) DatabaseHistory() opt.Val[ids.DatabaseHistory] {
	return r.node.DatabaseHistory()
}

func (r *nodeRouter) SignStamp(st ids.Stamp) (string, error) {
	return r.node.dbID.SignStamp(st)
}

func (r *nodeRouter) VerifyStamp(p stamp.Parsed) (ids.Stamp, error) {
	return r.node.dbID.VerifyStamp(p)
}

func (r *nodeRouter) ShardMapEpoch() ids.ShardMapEpoch {
	return r.currentMap().Epoch
}

func (r *nodeRouter) Watches() (queryprocessor.WatchRegistry, bool) {
	if r.node == nil || r.node.watches == nil {
		return nil, false
	}
	return nodeWatchRegistry{n: r.node}, true
}

func (r *nodeRouter) MetaCatalogVersion(ctx context.Context) (logentry.LSN, error) {
	lsn, err := r.node.meta.log.ReadLSN(ctx)
	if err != nil {
		return 0, readLSNError(ctx, r.node.meta, err)
	}
	if err := r.node.waitShardAppliedLSN(ctx, r.node.meta, lsn); err != nil {
		return 0, err
	}
	v, err := r.node.meta.machine.Views().View()
	if err != nil {
		return 0, dberr.New(reasons.LeaderUnavailable, "the meta state machine stopped")
	}
	ver := v.CatalogVersion()
	if cerr := v.Close(); cerr != nil {
		return 0, cerr
	}
	return ver, nil
}

func (r *nodeRouter) CatchUpCatalog(ctx context.Context, minVersion logentry.LSN, shardIDs ...ids.ShardID) error {
	return r.CatchUpCatalogFor(ctx, minVersion, "x-osmia-min-catalog-version", shardIDs...)
}

func (r *nodeRouter) CatchUpCatalogFor(ctx context.Context, minVersion logentry.LSN, subject dberr.ConstMsg, shardIDs ...ids.ShardID) error {
	metaVer, err := r.MetaCatalogVersion(ctx)
	if err != nil {
		return err
	}
	if minVersion > metaVer {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the requested %s %d exceeds the committed catalog version %d", dberr.Const(subject), uint64(minVersion), uint64(metaVer)))
	}
	if subject == "x-osmia-min-catalog-version" && defectOn(defectIgnoreMinCatalogVer) {
		return nil
	}
	target := max(minVersion, metaVer)
	return r.node.syncer.SyncShardsTo(ctx, target, shardIDs...)
}

// DropOutbox discards the undelivered events of EMIT ASYNC INTO that d names,
// preserving confirmed-committed per-shard counts on partial failure.
func (r *nodeRouter) DropOutbox(ctx context.Context, d queryprocessor.OutboxDrop) ([]queryprocessor.ShardDiscardCount, error) {
	target := outbox.DropTarget{
		To:               d.To,
		Tenant:           d.Tenant,
		Target:           d.Target,
		DiskFullPolicy:   d.DiskFullPolicy,
		OnUnknownDiscard: d.OnUnknownDiscard,
	}
	counts, err := r.node.outbox.Drop(ctx, target)
	var out []queryprocessor.ShardDiscardCount
	if len(counts) > 0 {
		out = make([]queryprocessor.ShardDiscardCount, len(counts))
		for i, c := range counts {
			out[i] = queryprocessor.ShardDiscardCount{ShardID: c.ShardID, Count: c.Count}
		}
	}
	return out, err
}

func (r *nodeRouter) AwaitJobStopBarrier(ctx context.Context, target queryprocessor.StopBarrierTarget, commitLSN logentry.LSN) error {
	return r.node.jobs.AwaitStopBarrier(ctx, target, commitLSN)
}

func (r *nodeRouter) initOrLoadShardMap(ctx context.Context) (shardmap.Map, error) {
	n := r.node
	view, err := n.meta.machine.Views().View()
	if err != nil {
		return shardmap.Map{}, err
	}
	key := keyspace.ShardMapKey()
	val, found, gerr := view.Get(key)
	catVer := view.CatalogVersion()
	lsn := view.LSN()
	gerr = errors.Join(gerr, view.Close())
	if gerr != nil {
		return shardmap.Map{}, gerr
	}
	if found {
		sm, err := shardmap.Unmarshal(val)
		if err != nil {
			return shardmap.Map{}, diskerr.Corrupted(fmt.Errorf("decode shard map from meta: %w", err))
		}
		if err := r.validateShardMapOwnership(sm); err != nil {
			return shardmap.Map{}, diskerr.Corrupted(err)
		}
		return sm, nil
	}
	sm := r.currentMap()
	data, err := shardmap.Marshal(sm)
	if err != nil {
		return shardmap.Map{}, err
	}
	if err := r.validateShardMapOwnership(sm); err != nil {
		return shardmap.Map{}, diskerr.Corrupted(err)
	}
	unexpected := func(ans commitrequest.Answer) error {
		if ans.Err != nil {
			return ans.Err
		}
		return fmt.Errorf("persist initial shard map got answer %d", ans.Kind)
	}
	if _, err := (shardcommit.Committer{
		Leading: func() (shardcommit.Leader, error) { return n.meta.leading() },
		Build: func(context.Context) (commitrequest.Request, error) {
			return commitrequest.Request{
				Snapshot:           lsn,
				Reads:              []commitrequest.Range{commitrequest.Point(key)},
				Writes:             []commitrequest.Range{commitrequest.Point(key)},
				Mutations:          []logentry.Mutation{logentry.TablePut{Key: key, Value: data}},
				BaseCatalogVersion: ids.CatalogVersion(catVer),
				DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
			}, nil
		},
		Committed: func(ctx context.Context, ans commitrequest.Answer) error {
			select {
			case <-n.meta.machine.Views().Wait(ans.LSN):
				return nil
			case <-n.stopCh:
				return n.failureErr()
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		Unknown:      shardcommit.UnknownErr,
		BeforeCommit: nil,
	}).CommitOnce(ctx, shardcommit.SingleShot{
		OnAborted:    unexpected,
		OnBuildAgain: func(_ context.Context, ans commitrequest.Answer) error { return unexpected(ans) },
	}); err != nil {
		return shardmap.Map{}, err
	}
	return sm, nil
}

func (r *nodeRouter) validateShardMapOwnership(sm shardmap.Map) error {
	n := r.node
	if err := sm.Validate(); err != nil {
		return err
	}
	active := sm.ActiveTenantShards()
	activeSet := make(map[ids.ShardID]struct{}, len(active))
	for _, sid := range active {
		activeSet[sid] = struct{}{}
		if r.byID[sid].unit == nil {
			return fmt.Errorf("shard map references missing shard %q", sid)
		}
	}
	var extras []ids.ShardID
	for _, sh := range n.dataShards {
		if sh.id == shardmap.GlobalID {
			continue
		}
		if _, ok := activeSet[sh.id]; !ok {
			extras = append(extras, sh.id)
		}
	}
	if len(extras) > 0 {
		slices.SortFunc(extras, shardmap.CompareDataShardIDs)
		return fmt.Errorf("unreferenced tenant shard directory %q is not in shard map", extras[0])
	}
	for _, wid := range n.initialWALShards {
		if r.byID[wid].unit == nil {
			return fmt.Errorf("commit log header references missing shard %q", wid)
		}
		if wid != shardmap.MetaID && wid != shardmap.GlobalID {
			if _, ok := activeSet[wid]; !ok {
				return fmt.Errorf("commit log header references tenant shard %q absent from shard map", wid)
			}
		}
	}
	return nil
}
