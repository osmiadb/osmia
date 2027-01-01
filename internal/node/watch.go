package node

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/commithistory"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/node/internal/watchreg"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
)

type nodeWatchRegistry struct {
	n *Node
}

var _ queryprocessor.WatchRegistry = nodeWatchRegistry{}

func (r nodeWatchRegistry) ReserveSlot() (func(), error) {
	return r.n.watches.ReserveSlot()
}

func (r nodeWatchRegistry) RegisterProvisional(ctx context.Context, spec queryprocessor.WatchSpec) (queryprocessor.WatchHandle, queryprocessor.WatchPos, error) {
	var tenantSpec opt.Val[watchreg.TenantSpec]
	if ts, ok := spec.Tenant.Get(); ok {
		tenantSpec = opt.Some(watchreg.TenantSpec{
			Key:        ts.Key,
			TypeName:   ts.TypeName,
			FenceKey:   ts.FenceKey,
			FenceToken: ts.FenceToken,
		})
	}
	h, pos, err := r.n.watches.RegisterProvisional(ctx, watchreg.Spec{
		ID:                 spec.ID,
		ShardID:            spec.ShardID,
		BasePos:            toWatchregPos(spec.BasePos),
		ReadsShared:        spec.ReadsShared,
		LocalReads:         spec.LocalReads,
		SharedReads:        spec.SharedReads,
		ReadRecordBytes:    spec.ReadRecordBytes,
		Tenant:             tenantSpec,
		Principal:          spec.Principal,
		Tag:                spec.Tag,
		StartedAt:          spec.StartedAt,
		Fingerprint:        spec.Fingerprint,
		Statement:          spec.Statement,
		StatementTruncated: spec.StatementTruncated,
		Evict:              spec.Evict,
	})
	if err != nil {
		return nil, queryprocessor.WatchPos{}, err
	}
	return nodeWatchHandle{h: h}, fromWatchregPos(pos), nil
}

func (r nodeWatchRegistry) CheckLocalHistory(shardID ids.ShardID, baseLSN logentry.LSN, reads []commitrequest.Range) queryprocessor.WatchHistoryResult {
	if len(reads) == 0 {
		return queryprocessor.WatchHistoryClean
	}
	sh := r.n.byID[shardID]
	if sh == nil || sh.history == nil {
		return queryprocessor.WatchHistoryTrimmed
	}
	return fromCommitHistoryWatch(sh.history.CheckWatch(baseLSN, reads))
}

func (r nodeWatchRegistry) CheckRefHistory(baseRefLSN logentry.LSN, reads []commitrequest.Range) queryprocessor.WatchHistoryResult {
	if len(reads) == 0 {
		return queryprocessor.WatchHistoryClean
	}
	if r.n.ref == nil {
		return queryprocessor.WatchHistoryTrimmed
	}
	return fromCommitHistoryWatch(r.n.ref.CheckWatch(baseRefLSN, reads))
}

func (r nodeWatchRegistry) RecordEvent(shardID ids.ShardID, outcome queryprocessor.WatchOutcome) {
	switch outcome.(type) {
	case queryprocessor.WatchOutcomeChanged:
		r.n.watches.RecordEvent(shardID, watchreg.OutcomeChanged{})
	case queryprocessor.WatchOutcomeCatalogChanged:
		r.n.watches.RecordEvent(shardID, watchreg.OutcomeCatalogChanged{})
	case queryprocessor.WatchOutcomeHistoryOverflow:
		r.n.watches.RecordEvent(shardID, watchreg.OutcomeHistoryOverflow{})
	case queryprocessor.WatchOutcomeSnapshotRestored:
		r.n.watches.RecordEvent(shardID, watchreg.OutcomeSnapshotRestored{})
	case queryprocessor.WatchOutcomeFenced, queryprocessor.WatchOutcomeKilled, queryprocessor.WatchOutcomeClosed:
	}
}

func (r nodeWatchRegistry) Kill(id ids.WatchID) bool {
	return r.n.watches.Kill(id)
}

func activeWatches(reg *watchreg.Registry, nodeID string) func() []sysview.WatchStat {
	if reg == nil {
		return nil
	}
	return func() []sysview.WatchStat {
		snaps := reg.Snapshot(nodeID)
		out := make([]sysview.WatchStat, len(snaps))
		for i, sn := range snaps {
			roleNames := make([]string, len(sn.RoleNames))
			for j, r := range sn.RoleNames {
				roleNames[j] = r.String()
			}
			var tokenName, issuerName, subject opt.Val[string]
			if tn, ok := sn.TokenName.Get(); ok {
				tokenName = opt.Some(tn.String())
			}
			if iss, ok := sn.TokenIssuerName.Get(); ok {
				issuerName = opt.Some(iss.String())
			}
			if sub, ok := sn.Subject.Get(); ok {
				subject = opt.Some(sub.CatalogText())
			}
			var qt opt.Val[sysview.QueryTenant]
			if tk, ok := sn.Tenant.Get(); ok {
				if tt, hasTT := sn.TenantType.Get(); hasTT {
					qt = opt.Some(sysview.QueryTenant{
						Key:      tk,
						TypeName: tt.String(),
					})
				}
			}
			out[i] = sysview.WatchStat{
				ID:                 sn.ID.UUID(),
				NodeID:             sn.NodeID,
				ShardID:            sn.ShardID,
				Tenant:             qt,
				Tag:                sn.Tag,
				RoleNames:          roleNames,
				TokenName:          tokenName,
				TokenIssuerName:    issuerName,
				Subject:            subject,
				StartedAt:          sn.StartedAt,
				Fingerprint:        sn.Fingerprint,
				Statement:          sn.Statement,
				StatementTruncated: sn.StatementTruncated,
				ReadRecordBytes:    uint64(sn.ReadRecordBytes),
				ReadsShared:        sn.ReadsShared,
			}
		}
		return out
	}
}

type nodeWatchHandle struct {
	h *watchreg.Handle
}

func (h nodeWatchHandle) ID() ids.WatchID { return h.h.ID() }
func (h nodeWatchHandle) Promote() bool   { return h.h.Promote() }
func (h nodeWatchHandle) Close()          { h.h.Close() }

func (h nodeWatchHandle) TryWake() (queryprocessor.WatchWakeEvent, bool) {
	select {
	case ev := <-h.h.Wake():
		return fromWatchregWake(ev), true
	default:
		return queryprocessor.WatchWakeEvent{}, false
	}
}

func (h nodeWatchHandle) Wait(ctx context.Context, hb <-chan time.Time) queryprocessor.WatchWaitResult {
	return queryprocessor.WaitWatchChannels(ctx, h.h.Wake(), hb, fromWatchregWake)
}

func toWatchregPos(p queryprocessor.WatchPos) watchreg.Pos {
	return watchreg.Pos{
		LSN:            p.LSN,
		RefLSN:         p.RefLSN,
		CatalogVersion: p.CatalogVersion,
		ShardMapEpoch:  p.ShardMapEpoch,
	}
}

func fromWatchregPos(p watchreg.Pos) queryprocessor.WatchPos {
	return queryprocessor.WatchPos{
		LSN:            p.LSN,
		RefLSN:         p.RefLSN,
		CatalogVersion: p.CatalogVersion,
		ShardMapEpoch:  p.ShardMapEpoch,
	}
}

func fromWatchregWake(ev watchreg.WakeEvent) queryprocessor.WatchWakeEvent {
	var out queryprocessor.WatchOutcome
	switch o := ev.Outcome.(type) {
	case watchreg.OutcomeChanged:
		out = queryprocessor.WatchOutcomeChanged{}
	case watchreg.OutcomeCatalogChanged:
		out = queryprocessor.WatchOutcomeCatalogChanged{}
	case watchreg.OutcomeHistoryOverflow:
		out = queryprocessor.WatchOutcomeHistoryOverflow{}
	case watchreg.OutcomeSnapshotRestored:
		out = queryprocessor.WatchOutcomeSnapshotRestored{}
	case watchreg.OutcomeFenced:
		out = queryprocessor.WatchOutcomeFenced{
			Tenant:  o.Tenant,
			Fenced:  o.Fenced,
			FenceID: o.FenceID,
		}
	case watchreg.OutcomeKilled:
		out = queryprocessor.WatchOutcomeKilled{}
	case watchreg.OutcomeClosed:
		out = queryprocessor.WatchOutcomeClosed{}
	}
	return queryprocessor.WatchWakeEvent{
		Outcome: out,
		Pos:     fromWatchregPos(ev.Pos),
	}
}

func fromCommitHistoryWatch(res commithistory.WatchHistoryResult) queryprocessor.WatchHistoryResult {
	switch res {
	case commithistory.WatchHistoryClean:
		return queryprocessor.WatchHistoryClean
	case commithistory.WatchHistoryChanged:
		return queryprocessor.WatchHistoryChanged
	case commithistory.WatchHistoryTrimmed:
		return queryprocessor.WatchHistoryTrimmed
	}
	return queryprocessor.WatchHistoryTrimmed
}

func initWatchRegistry(n *Node) *watchreg.Registry {
	epoch := n.router.currentMap().Epoch
	shards := make([]watchreg.ShardInit, 0, len(n.dataShards))
	for _, sh := range n.dataShards {
		shards = append(shards, watchreg.ShardInit{
			ID: sh.id,
			Pos: watchreg.ShardPos{
				LSN:            sh.machine.AppliedLSN(),
				CatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
			},
		})
	}
	refRoot := n.ref.Root()
	return watchreg.New(watchreg.Config{
		Shards:            shards,
		ShardMapEpoch:     epoch,
		RefLSN:            refRoot.Published,
		RefCatalogVersion: ids.CatalogVersion(refRoot.Catalog),
		Budget:            n.memory,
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
