package multiview

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/keyroute"
)

func (mv *MultiView) shardForKey(key []byte) (*ShardSnap, error) {
	kind, route, ok := keyroute.Key(key)
	if !ok {
		return mv.meta, nil
	}
	switch route.Placement {
	case keyroute.Meta:
		return mv.meta, nil
	case keyroute.Global:
		return mv.globalOrMeta(), nil
	case keyroute.Stream:
		return mv.streamShardForKey(kind, key)
	case keyroute.Fence:
		return mv.fenceShard(key)
	case keyroute.Outbox:
		kt, _, err := outboxParty(kind, key)
		if err != nil {
			return nil, err
		}
		return mv.outboxShard(kt)
	case keyroute.RowData, keyroute.Table, keyroute.TableCounter:
		return mv.tableShardForKey(kind, route.Placement, key)
	}
	return nil, unroutedKind(kind)
}

func (mv *MultiView) scanShards(lower, upper []byte) ([]*ShardSnap, error) {
	kind, route, ok := keyroute.Key(lower)
	if !ok {
		return []*ShardSnap{mv.meta}, nil
	}
	switch route.Placement {
	case keyroute.Meta:
		return []*ShardSnap{mv.meta}, nil
	case keyroute.Global:
		return []*ShardSnap{mv.globalOrMeta()}, nil
	case keyroute.Stream:
		return mv.streamShards(kind, lower, upper)
	case keyroute.Fence:
		if kt, single := singleTenantRange(kind, lower, upper, 0); single {
			return mv.viewShards(kt)
		}
		return mv.dataShards, nil
	case keyroute.Outbox:
		return mv.outboxShards(kind, lower, upper)
	case keyroute.RowData, keyroute.Table, keyroute.TableCounter:
		_, group, ok := keyspace.GroupID(lower)
		tableID := ids.ObjectID(group)
		if !ok {
			return nil, fmt.Errorf("cannot route scan range for kind %s", kind.Name())
		}
		typ, err := mv.tenantType(tableID)
		if err != nil {
			return nil, err
		}
		if typ == 0 {
			sn, err := mv.noTenantShard(route.Placement, tableID)
			if err != nil {
				return nil, err
			}
			return []*ShardSnap{sn}, nil
		}
		if kt, single := singleTenantRange(kind, lower, upper, typ); single {
			return mv.viewShards(kt)
		}
		return mv.dataShards, nil
	}
	return nil, unroutedKind(kind)
}

func unroutedKind(k keys.Kind) error {
	return fmt.Errorf("the keys of the kind %s have no placement", k.Name())
}

func (mv *MultiView) globalOrMeta() *ShardSnap {
	if mv.global != nil {
		return mv.global
	}
	return mv.meta
}

func (mv *MultiView) tenantShard(kt keyspace.Tenant) (*ShardSnap, error) {
	id, _ := kt.ID()
	sh, err := mv.router.ShardForTenant(kt.TypeID(), id)
	if err != nil {
		return nil, err
	}
	sn, ok := mv.byID[sh.ID()]
	if !ok {
		return nil, fmt.Errorf("shard %q snapshot was not opened for tenant %q", sh.ID(), id)
	}
	return sn, nil
}

func (mv *MultiView) viewShard(kt keyspace.Tenant) (*ShardSnap, error) {
	sn, err := mv.tenantShard(kt)
	if err != nil || mv.only == nil || sn == mv.only {
		return sn, err
	}
	return nil, nil
}

func (mv *MultiView) viewShards(kt keyspace.Tenant) ([]*ShardSnap, error) {
	sn, err := mv.viewShard(kt)
	if err != nil || sn == nil {
		return nil, err
	}
	return []*ShardSnap{sn}, nil
}

type tableKeyTenantDecoder func(k keys.Kind, key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error)

func notTableTenant(k keys.Kind, _ []byte, _ ids.TenantTypeID) (keyspace.Tenant, error) {
	return keyspace.Tenant{}, fmt.Errorf("a key of the kind %s has no table tenant decoder", k.Name())
}

var tableKeyTenantDecoders = keys.NewTable(keys.Cases[tableKeyTenantDecoder]{
	TableRow: func(_ keys.Kind, key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, kt, _, err := tablekey.DecodeTableRowPrefix(key, typ)
		return kt, err
	},
	IndexEntry: func(_ keys.Kind, key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, _, kt, _, err := tablekey.DecodeIndexEntryPrefix(key, typ)
		return kt, err
	},
	UniqueEntry: func(_ keys.Kind, key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, _, kt, _, err := tablekey.DecodeUniqueEntryPrefix(key, typ)
		return kt, err
	},
	AutoIncrement: func(_ keys.Kind, key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, _, kt, err := tablekey.DecodeAutoIncrementKey(key, typ)
		return kt, err
	},
	RowIdCounter: func(_ keys.Kind, key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, kt, err := tablekey.DecodeRowIdCounterKey(key, typ)
		return kt, err
	},
	RowIdMap: func(_ keys.Kind, key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, kt, _, err := tablekey.DecodeRowIdMapKey(key, typ)
		return kt, err
	},
	ColumnarWatermark: func(_ keys.Kind, key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, kt, err := tablekey.DecodeColumnarWatermarkKey(key, typ)
		return kt, err
	},
	ColumnarMark: func(_ keys.Kind, key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, kt, _, err := tablekey.DecodeColumnarMarkKey(key, typ)
		return kt, err
	},
	IdempotencyKey: notTableTenant,
	Job:            notTableTenant,
	StatementStats: notTableTenant,
	Descriptor:     notTableTenant,
	Name:           notTableTenant,
	IdCounter:      notTableTenant,
	ConsumerState:  notTableTenant,
	Role:           notTableTenant,
	Grant:          notTableTenant,
	Token:          notTableTenant,
	Issuer:         notTableTenant,
	TokenHash:      notTableTenant,
	ClusterState:   notTableTenant,
	StreamEnd:      notTableTenant,
	ColumnarPart:   notTableTenant,
	ShardMap:       notTableTenant,
	StreamEvent:    notTableTenant,
	StreamMeta:     notTableTenant,
	ScheduleState:  notTableTenant,
	TenantFence:    notTableTenant,
	OutboxMeta:     notTableTenant,
	OutboxPayload:  notTableTenant,
	InboxDedup:     notTableTenant,
	RetiredDedup:   notTableTenant,
	ControlState:   notTableTenant,
})

func (mv *MultiView) tableShardForKey(k keys.Kind, place keyroute.Placement, key []byte) (*ShardSnap, error) {
	_, group, ok := keyspace.GroupID(key)
	tableID := ids.ObjectID(group)
	if !ok {
		return nil, fmt.Errorf("cannot route malformed key of kind %s", k.Name())
	}
	typ, err := mv.tenantType(tableID)
	if err != nil {
		return nil, err
	}
	if typ == 0 {
		return mv.noTenantShard(place, tableID)
	}
	kt, err := tableKeyTenantDecoders.Get(k)(k, key, typ)
	if err != nil {
		return nil, err
	}
	if !kt.HasTenant() {
		return nil, fmt.Errorf("table %d key has no tenant ID", tableID)
	}
	return mv.viewShard(kt)
}

func (mv *MultiView) noTenantShard(place keyroute.Placement, tableID ids.ObjectID) (*ShardSnap, error) {
	if place == keyroute.TableCounter && mv.global != nil {
		return mv.global, nil
	}
	if mv.shared == nil {
		return nil, fmt.Errorf("no snapshot was opened for the table %d without a tenant column", tableID)
	}
	return mv.shared, nil
}

func (mv *MultiView) fenceShard(key []byte) (*ShardSnap, error) {
	kt, err := keyspace.DecodeTenantFenceKey(key)
	if err != nil {
		return nil, err
	}
	if !kt.HasTenant() {
		return nil, fmt.Errorf("a key of the kind %s has no tenant ID", keys.TenantFence.Name())
	}
	return mv.viewShard(kt)
}

func (mv *MultiView) streamShardForKey(k keys.Kind, key []byte) (*ShardSnap, error) {
	kt, err := streamTenant(k, key)
	if err != nil {
		return nil, err
	}
	if kt.HasTenant() {
		return mv.viewShard(kt)
	}
	if mv.global == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for the events with no tenant", mv.router.Global().ID())
	}
	return mv.global, nil
}

func (mv *MultiView) eventShard(k keys.Kind, key []byte) (*ShardSnap, error) {
	sn, err := mv.streamShardForKey(k, key)
	if err == nil && sn == nil {
		err = errors.New("the event of the key is on a shard that the view of one shard does not read")
	}
	return sn, err
}

func notStreamKey(k keys.Kind, _ []byte) (keyspace.Tenant, error) {
	return keyspace.Tenant{}, fmt.Errorf("a key of the kind %s is not a key of a Stream", k.Name())
}

var streamTenantDecoders = keys.NewTable(keys.Cases[func(k keys.Kind, key []byte) (keyspace.Tenant, error)]{
	StreamEvent: func(_ keys.Kind, key []byte) (keyspace.Tenant, error) {
		_, kt, _, err := streamkey.DecodeStreamEventPrefix(key)
		return kt, err
	},
	ConsumerState: func(_ keys.Kind, key []byte) (keyspace.Tenant, error) {
		_, kt, _, err := consumerkey.DecodeConsumerStatePrefix(key)
		return kt, err
	},
	StreamMeta: func(keys.Kind, []byte) (keyspace.Tenant, error) {
		return keyspace.Tenant{}, fmt.Errorf("a key of the kind %s belongs to each shard, so a read of one such key has no shard", keys.StreamMeta.Name())
	},
	TableRow:          notStreamKey,
	IndexEntry:        notStreamKey,
	UniqueEntry:       notStreamKey,
	AutoIncrement:     notStreamKey,
	IdempotencyKey:    notStreamKey,
	Job:               notStreamKey,
	StatementStats:    notStreamKey,
	Descriptor:        notStreamKey,
	Name:              notStreamKey,
	IdCounter:         notStreamKey,
	Role:              notStreamKey,
	Grant:             notStreamKey,
	Token:             notStreamKey,
	Issuer:            notStreamKey,
	TokenHash:         notStreamKey,
	ClusterState:      notStreamKey,
	StreamEnd:         notStreamKey,
	ColumnarPart:      notStreamKey,
	ColumnarWatermark: notStreamKey,
	ShardMap:          notStreamKey,
	RowIdCounter:      notStreamKey,
	RowIdMap:          notStreamKey,
	ColumnarMark:      notStreamKey,
	ScheduleState:     notStreamKey,
	TenantFence:       notStreamKey,
	OutboxMeta:        notStreamKey,
	OutboxPayload:     notStreamKey,
	InboxDedup:        notStreamKey,
	RetiredDedup:      notStreamKey,
	ControlState:      notStreamKey,
})

func streamTenant(k keys.Kind, key []byte) (keyspace.Tenant, error) {
	return streamTenantDecoders.Get(k)(k, key)
}

func noNoTenantRange([]byte, []byte) bool { return false }

var noTenantStreamRangeChecks = keys.NewTable(keys.Cases[func(lower, upper []byte) bool]{
	StreamEvent:       noTenantStreamRange,
	ConsumerState:     noTenantConsumerRange,
	TableRow:          noNoTenantRange,
	IndexEntry:        noNoTenantRange,
	UniqueEntry:       noNoTenantRange,
	AutoIncrement:     noNoTenantRange,
	IdempotencyKey:    noNoTenantRange,
	Job:               noNoTenantRange,
	StatementStats:    noNoTenantRange,
	Descriptor:        noNoTenantRange,
	Name:              noNoTenantRange,
	IdCounter:         noNoTenantRange,
	Role:              noNoTenantRange,
	Grant:             noNoTenantRange,
	Token:             noNoTenantRange,
	Issuer:            noNoTenantRange,
	TokenHash:         noNoTenantRange,
	ClusterState:      noNoTenantRange,
	StreamEnd:         noNoTenantRange,
	ColumnarPart:      noNoTenantRange,
	ColumnarWatermark: noNoTenantRange,
	ShardMap:          noNoTenantRange,
	RowIdCounter:      noNoTenantRange,
	RowIdMap:          noNoTenantRange,
	ColumnarMark:      noNoTenantRange,
	StreamMeta:        noNoTenantRange,
	ScheduleState:     noNoTenantRange,
	TenantFence:       noNoTenantRange,
	OutboxMeta:        noNoTenantRange,
	OutboxPayload:     noNoTenantRange,
	InboxDedup:        noNoTenantRange,
	RetiredDedup:      noNoTenantRange,
	ControlState:      noNoTenantRange,
})

func (mv *MultiView) streamShards(k keys.Kind, lower, upper []byte) ([]*ShardSnap, error) {
	if kt, single := singleTenantRange(k, lower, upper, 0); single {
		return mv.viewShards(kt)
	}
	if mv.cross {
		return mv.dataShards, nil
	}
	if mv.global == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for the events with no tenant", mv.router.Global().ID())
	}
	if noTenantStreamRangeChecks.Get(k)(lower, upper) {
		return []*ShardSnap{mv.global}, nil
	}
	return mv.globalAndData(), nil
}

func (mv *MultiView) globalAndData() []*ShardSnap {
	shards := []*ShardSnap{mv.global}
	for _, sn := range mv.dataShards {
		if sn != mv.global {
			shards = append(shards, sn)
		}
	}
	return shards
}

func noTenantStreamRange(lower, upper []byte) bool {
	if upper == nil {
		return false
	}
	streamID, kt, _, err := streamkey.DecodeStreamEventPrefix(lower)
	if err != nil || kt.HasTenant() {
		return false
	}
	span, err := streamkey.StreamEventSpan(streamID, kt.Scope())
	return err == nil && bytes.Compare(upper, span.End) <= 0
}

func noTenantConsumerRange(lower, upper []byte) bool {
	if upper == nil {
		return false
	}
	consumerID, kt, _, err := consumerkey.DecodeConsumerStatePrefix(lower)
	if err != nil || kt.HasTenant() {
		return false
	}
	span, err := consumerkey.ConsumerTenantStateSpan(consumerID, kt)
	return err == nil && bytes.Compare(lower, span.Start) >= 0 && bytes.Compare(upper, span.End) <= 0
}

func notOutboxKey(k keys.Kind, _ []byte) (keyspace.Tenant, keyspace.Span, error) {
	return keyspace.Tenant{}, keyspace.Span{}, fmt.Errorf("a key of the kind %s is not a key of EMIT ASYNC INTO", k.Name())
}

var outboxPartyDecoders = keys.NewTable(keys.Cases[func(k keys.Kind, key []byte) (keyspace.Tenant, keyspace.Span, error)]{
	OutboxMeta: func(_ keys.Kind, key []byte) (keyspace.Tenant, keyspace.Span, error) {
		if outboxkey.OutboxShardMetaSpan().Contains(key) {
			return keyspace.Tenant{}, keyspace.Span{}, errOutboxShardState
		}
		kt, _, err := outboxkey.DecodeOutboxMetaPrefix(key)
		if err != nil {
			return keyspace.Tenant{}, keyspace.Span{}, err
		}
		span, err := outboxkey.OutboxSenderMetaSpan(kt.Scope())
		return kt, span, err
	},
	OutboxPayload: func(_ keys.Kind, key []byte) (keyspace.Tenant, keyspace.Span, error) {
		hour, kt, _, err := outboxkey.DecodeOutboxPayloadPrefix(key)
		if err != nil {
			return keyspace.Tenant{}, keyspace.Span{}, err
		}
		span, err := outboxkey.OutboxPayloadSpan(hour, kt.Scope())
		return kt, span, err
	},
	InboxDedup: func(_ keys.Kind, key []byte) (keyspace.Tenant, keyspace.Span, error) {
		kt, _, err := outboxkey.DecodeInboxDedupPrefix(key)
		if err != nil {
			return keyspace.Tenant{}, keyspace.Span{}, err
		}
		span, err := outboxkey.InboxDedupSpan(kt.Scope())
		return kt, span, err
	},
	RetiredDedup: func(_ keys.Kind, key []byte) (keyspace.Tenant, keyspace.Span, error) {
		hour, kt, _, err := outboxkey.DecodeRetiredDedupPrefix(key)
		if err != nil {
			return keyspace.Tenant{}, keyspace.Span{}, err
		}
		span, err := outboxkey.RetiredDedupSpan(hour, kt.Scope())
		return kt, span, err
	},
	TableRow:          notOutboxKey,
	IndexEntry:        notOutboxKey,
	UniqueEntry:       notOutboxKey,
	AutoIncrement:     notOutboxKey,
	IdempotencyKey:    notOutboxKey,
	Job:               notOutboxKey,
	StatementStats:    notOutboxKey,
	Descriptor:        notOutboxKey,
	Name:              notOutboxKey,
	IdCounter:         notOutboxKey,
	ConsumerState:     notOutboxKey,
	Role:              notOutboxKey,
	Grant:             notOutboxKey,
	Token:             notOutboxKey,
	Issuer:            notOutboxKey,
	TokenHash:         notOutboxKey,
	ClusterState:      notOutboxKey,
	StreamEnd:         notOutboxKey,
	ColumnarPart:      notOutboxKey,
	ColumnarWatermark: notOutboxKey,
	ShardMap:          notOutboxKey,
	RowIdCounter:      notOutboxKey,
	RowIdMap:          notOutboxKey,
	ColumnarMark:      notOutboxKey,
	StreamEvent:       notOutboxKey,
	StreamMeta:        notOutboxKey,
	ScheduleState:     notOutboxKey,
	TenantFence:       notOutboxKey,
	ControlState:      notOutboxKey,
})

func outboxParty(k keys.Kind, key []byte) (keyspace.Tenant, keyspace.Span, error) {
	return outboxPartyDecoders.Get(k)(k, key)
}

var errOutboxShardState = errors.New("the outbox_meta keys of the state of the delivery belong to each shard, so a read of them through one view has no shard")

func (mv *MultiView) outboxShard(kt keyspace.Tenant) (*ShardSnap, error) {
	if kt.HasTenant() {
		return mv.viewShard(kt)
	}
	if mv.global == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for the keys of EMIT ASYNC INTO with no tenant", mv.router.Global().ID())
	}
	return mv.global, nil
}

func (mv *MultiView) outboxShards(k keys.Kind, lower, upper []byte) ([]*ShardSnap, error) {
	if band := outboxkey.OutboxShardMetaSpan(); k == keys.OutboxMeta && bytes.Compare(lower, band.End) < 0 && (upper == nil || bytes.Compare(upper, band.Start) > 0) {
		return nil, errOutboxShardState
	}
	if kt, span, err := outboxParty(k, lower); err == nil && upper != nil && bytes.Compare(upper, span.End) <= 0 {
		sn, err := mv.outboxShard(kt)
		if err != nil || sn == nil {
			return nil, err
		}
		return []*ShardSnap{sn}, nil
	}
	if mv.global == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for the keys of EMIT ASYNC INTO with no tenant", mv.router.Global().ID())
	}
	return mv.globalAndData(), nil
}
