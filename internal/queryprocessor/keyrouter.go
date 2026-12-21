package queryprocessor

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

// The routing of a MultiView takes the shard of the keys of each kind from
// keyroute, and decodes the tenant of a key to find its Data Shard. A view
// of ShardViews reads the keys of the tenants of its shard alone: each
// route to the Data Shard of a tenant goes through viewShard, which gives
// no shard for a tenant of another shard. A get then finds no key, and a
// scan reads nothing on that shard.

// shardForKey returns the snapshot of the shard of key, or nil for a view of
// ShardViews whose shard is not the shard of key.
func (mv *MultiView) shardForKey(key []byte) (*shardSnap, error) {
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

// scanShards returns the snapshots of the shards that hold the keys of
// [lower, upper), each once: none when the range is of one tenant of
// another shard than the shard of a view of ShardViews.
func (mv *MultiView) scanShards(lower, upper []byte) ([]*shardSnap, error) {
	kind, route, ok := keyroute.Key(lower)
	if !ok {
		return []*shardSnap{mv.meta}, nil
	}
	switch route.Placement {
	case keyroute.Meta:
		return []*shardSnap{mv.meta}, nil
	case keyroute.Global:
		return []*shardSnap{mv.globalOrMeta()}, nil
	case keyroute.Stream:
		return mv.streamShards(kind, lower, upper)
	case keyroute.Fence:
		// The fence of one tenant is on its Data Shard, and the fences of
		// many tenants are on the Data Shards.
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
			return []*shardSnap{sn}, nil
		}
		if kt, single := singleTenantRange(kind, lower, upper, typ); single {
			return mv.viewShards(kt)
		}
		return mv.dataShards, nil
	}
	return nil, unroutedKind(kind)
}

// unroutedKind is the failure of the routing of a key of the kind k, whose
// route keyroute does not give.
func unroutedKind(k keys.Kind) error {
	return fmt.Errorf("the keys of the kind %s have no placement", k.Name())
}

// globalOrMeta returns the snapshot of the Global Shard, or of Meta for a
// view without the Global Shard.
func (mv *MultiView) globalOrMeta() *shardSnap {
	if mv.global != nil {
		return mv.global
	}
	return mv.meta
}

// tenantShard returns the snapshot of the Data Shard of the tenant kt.
func (mv *MultiView) tenantShard(kt keyspace.Tenant) (*shardSnap, error) {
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

// viewShard returns the snapshot of the Data Shard of the tenant kt, which
// holds the keys of the tenant, or nil for a view of ShardViews whose shard
// is another: the view reads no key of the tenant.
func (mv *MultiView) viewShard(kt keyspace.Tenant) (*shardSnap, error) {
	sn, err := mv.tenantShard(kt)
	if err != nil || mv.only == nil || sn == mv.only {
		return sn, err
	}
	return nil, nil
}

// viewShards returns the snapshot of viewShard alone, or none when
// viewShard gives none.
func (mv *MultiView) viewShards(kt keyspace.Tenant) ([]*shardSnap, error) {
	sn, err := mv.viewShard(kt)
	if err != nil || sn == nil {
		return nil, err
	}
	return []*shardSnap{sn}, nil
}

// tableShardForKey returns the snapshot of the shard of key, a key of the
// kind k of a table with the placement place: the Data Shard of its tenant,
// or the shard of noTenantShard for a table without a tenant column.
type tableKeyTenantDecoder func(key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error)

var tableKeyTenantDecoders = keys.NewTable(keys.Cases[tableKeyTenantDecoder]{
	TableRow: func(key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, kt, _, err := tablekey.DecodeTableRowPrefix(key, typ)
		return kt, err
	},
	IndexEntry: func(key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, _, kt, _, err := tablekey.DecodeIndexEntryPrefix(key, typ)
		return kt, err
	},
	UniqueEntry: func(key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, _, kt, _, err := tablekey.DecodeUniqueEntryPrefix(key, typ)
		return kt, err
	},
	AutoIncrement: func(key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, _, kt, err := tablekey.DecodeAutoIncrementKey(key, typ)
		return kt, err
	},
	RowIdCounter: func(key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, kt, err := tablekey.DecodeRowIdCounterKey(key, typ)
		return kt, err
	},
	RowIdMap: func(key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, kt, _, err := tablekey.DecodeRowIdMapKey(key, typ)
		return kt, err
	},
	ColumnarWatermark: func(key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, kt, err := tablekey.DecodeColumnarWatermarkKey(key, typ)
		return kt, err
	},
	ColumnarMark: func(key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, kt, _, err := tablekey.DecodeColumnarMarkKey(key, typ)
		return kt, err
	},
	IdempotencyKey: nil,
	Job:            nil,
	StatementStats: nil,
	Descriptor:     nil,
	Name:           nil,
	IdCounter:      nil,
	ConsumerState:  nil,
	Role:           nil,
	Grant:          nil,
	Token:          nil,
	Issuer:         nil,
	TokenHash:      nil,
	ClusterState:   nil,
	StreamEnd:      nil,
	ColumnarPart:   nil,
	ShardMap:       nil,
	StreamEvent:    nil,
	StreamMeta:     nil,
	ScheduleState:  nil,
	TenantFence:    nil,
	OutboxMeta:     nil,
	OutboxPayload:  nil,
	InboxDedup:     nil,
	RetiredDedup:   nil,
	ControlState:   nil,
})

func (mv *MultiView) tableShardForKey(k keys.Kind, place keyroute.Placement, key []byte) (*shardSnap, error) {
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
	var kt keyspace.Tenant
	if dec := tableKeyTenantDecoders.Get(k); dec != nil {
		kt, err = dec(key, typ)
	}
	if err != nil {
		return nil, err
	}
	if !kt.HasTenant() {
		return nil, fmt.Errorf("table %d key has no tenant ID", tableID)
	}
	return mv.viewShard(kt)
}

// noTenantShard returns the snapshot that holds the keys with the placement
// place of the table tableID, which has no tenant column: the Global Shard
// for its counters when the view has it, and shared otherwise.
func (mv *MultiView) noTenantShard(place keyroute.Placement, tableID ids.ObjectID) (*shardSnap, error) {
	if place == keyroute.TableCounter && mv.global != nil {
		return mv.global, nil
	}
	if mv.shared == nil {
		return nil, fmt.Errorf("no snapshot was opened for the table %d without a tenant column", tableID)
	}
	return mv.shared, nil
}

// fenceShard returns the shard of key, the key of the fence of a tenant:
// the Data Shard of the tenant, or nil for a view of ShardViews whose shard
// is another. Every key of a fence has a tenant.
func (mv *MultiView) fenceShard(key []byte) (*shardSnap, error) {
	kt, err := keyspace.DecodeTenantFenceKey(key)
	if err != nil {
		return nil, err
	}
	if !kt.HasTenant() {
		return nil, fmt.Errorf("a key of the kind %s has no tenant ID", keys.TenantFence.Name())
	}
	return mv.viewShard(kt)
}

// streamShardForKey returns the shard of key, a key of the kind k of a
// Stream: the Data Shard of the tenant of a stream_event or a consumer_state
// key, or nil for a view of ShardViews whose shard is another, and Shard 0
// for one with no tenant. A stream_meta key belongs to each shard, so a read
// of one key has no shard.
func (mv *MultiView) streamShardForKey(k keys.Kind, key []byte) (*shardSnap, error) {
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

// eventShard returns the shard of key, a key of the kind k of a Stream, for
// a read of an event that key names. It fails on a view of ShardViews whose
// shard is not the shard of key: the view reads no event of that shard.
func (mv *MultiView) eventShard(k keys.Kind, key []byte) (*shardSnap, error) {
	sn, err := mv.streamShardForKey(k, key)
	if err == nil && sn == nil {
		err = errors.New("the event of the key is on a shard that the view of one shard does not read")
	}
	return sn, err
}

var streamTenantDecoders = keys.NewTable(keys.Cases[func(key []byte) (keyspace.Tenant, error)]{
	StreamEvent: func(key []byte) (keyspace.Tenant, error) {
		_, kt, _, err := streamkey.DecodeStreamEventPrefix(key)
		return kt, err
	},
	ConsumerState: func(key []byte) (keyspace.Tenant, error) {
		_, kt, _, err := consumerkey.DecodeConsumerStatePrefix(key)
		return kt, err
	},
	StreamMeta: func([]byte) (keyspace.Tenant, error) {
		return keyspace.Tenant{}, fmt.Errorf("a key of the kind %s belongs to each shard, so a read of one such key has no shard", keys.StreamMeta.Name())
	},
	TableRow:          nil,
	IndexEntry:        nil,
	UniqueEntry:       nil,
	AutoIncrement:     nil,
	IdempotencyKey:    nil,
	Job:               nil,
	StatementStats:    nil,
	Descriptor:        nil,
	Name:              nil,
	IdCounter:         nil,
	Role:              nil,
	Grant:             nil,
	Token:             nil,
	Issuer:            nil,
	TokenHash:         nil,
	ClusterState:      nil,
	StreamEnd:         nil,
	ColumnarPart:      nil,
	ColumnarWatermark: nil,
	ShardMap:          nil,
	RowIdCounter:      nil,
	RowIdMap:          nil,
	ColumnarMark:      nil,
	ScheduleState:     nil,
	TenantFence:       nil,
	OutboxMeta:        nil,
	OutboxPayload:     nil,
	InboxDedup:        nil,
	RetiredDedup:      nil,
	ControlState:      nil,
})

// streamTenant returns the tenant of key, a key of the kind k of a Stream.
// It fails for a stream_meta key, which belongs to each shard.
func streamTenant(k keys.Kind, key []byte) (keyspace.Tenant, error) {
	if dec := streamTenantDecoders.Get(k); dec != nil {
		return dec(key)
	}
	return keyspace.Tenant{}, fmt.Errorf("a key of the kind %s is not a key of a Stream", k.Name())
}

// streamShards returns the shards that hold the keys of the kind k of a
// Stream in [lower, upper): the Data Shard of one tenant when the range is
// in the span of that tenant, or none for a view of ShardViews whose shard
// is another, the Data Shards for a CROSS TENANT query, which reads no event
// with no tenant, Shard 0 when it is in the span of the events with no
// tenant or in the per-tenant state of a Consumer with no tenant, and Shard
// 0 and every Data Shard otherwise (including the keys of the state of the
// shard of a Consumer). Each shard is once in the result.
func (mv *MultiView) streamShards(k keys.Kind, lower, upper []byte) ([]*shardSnap, error) {
	if k == keys.StreamEvent || k == keys.ConsumerState {
		if kt, single := singleTenantRange(k, lower, upper, 0); single {
			return mv.viewShards(kt)
		}
	}
	if mv.cross {
		// A CROSS TENANT query reads the keys of the tenants alone, which
		// are on the Data Shards.
		return mv.dataShards, nil
	}
	if mv.global == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for the events with no tenant", mv.router.Global().ID())
	}
	if k == keys.StreamEvent && noTenantStreamRange(lower, upper) {
		return []*shardSnap{mv.global}, nil
	}
	if k == keys.ConsumerState && noTenantConsumerRange(lower, upper) {
		return []*shardSnap{mv.global}, nil
	}
	return mv.globalAndData(), nil
}

// globalAndData returns the Global Shard and every Data Shard, each once.
func (mv *MultiView) globalAndData() []*shardSnap {
	shards := []*shardSnap{mv.global}
	for _, sn := range mv.dataShards {
		if sn != mv.global {
			shards = append(shards, sn)
		}
	}
	return shards
}

// noTenantStreamRange reports whether [lower, upper) falls within the span
// of the events with no tenant of one Stream.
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

// noTenantConsumerRange reports whether [lower, upper) falls within the span
// of the per-tenant Consumer state keys (keyspace.ConsumerTenantStateSpan,
// without the keys of the state of the shard) of one Consumer with no
// tenant, which live exclusively on Shard 0.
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

// outboxParty returns the party of key, a key of the kind k of EMIT ASYNC
// INTO, and the range of the keys of that party in the kind: the keys of a
// sender, for the outbox_meta keys, and the keys of the hour of key, for
// the outbox_payload and the retired_dedup keys. Each key has a party: the
// sender of an outbox_meta key of a sender or of an outbox_payload key, and
// the receiver of an inbox_dedup or a retired_dedup key. It fails for a key
// of the state of the delivery on a shard, which each shard has under the
// same bytes (outboxkey.OutboxShardMetaSpan): a read of those reads each
// shard on its own, with SystemShardLookup.
var outboxPartyDecoders = keys.NewTable(keys.Cases[func(key []byte) (keyspace.Tenant, keyspace.Span, error)]{
	OutboxMeta: func(key []byte) (keyspace.Tenant, keyspace.Span, error) {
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
	OutboxPayload: func(key []byte) (keyspace.Tenant, keyspace.Span, error) {
		hour, kt, _, err := outboxkey.DecodeOutboxPayloadPrefix(key)
		if err != nil {
			return keyspace.Tenant{}, keyspace.Span{}, err
		}
		span, err := outboxkey.OutboxPayloadSpan(hour, kt.Scope())
		return kt, span, err
	},
	InboxDedup: func(key []byte) (keyspace.Tenant, keyspace.Span, error) {
		kt, _, err := outboxkey.DecodeInboxDedupPrefix(key)
		if err != nil {
			return keyspace.Tenant{}, keyspace.Span{}, err
		}
		span, err := outboxkey.InboxDedupSpan(kt.Scope())
		return kt, span, err
	},
	RetiredDedup: func(key []byte) (keyspace.Tenant, keyspace.Span, error) {
		hour, kt, _, err := outboxkey.DecodeRetiredDedupPrefix(key)
		if err != nil {
			return keyspace.Tenant{}, keyspace.Span{}, err
		}
		span, err := outboxkey.RetiredDedupSpan(hour, kt.Scope())
		return kt, span, err
	},
	TableRow:          nil,
	IndexEntry:        nil,
	UniqueEntry:       nil,
	AutoIncrement:     nil,
	IdempotencyKey:    nil,
	Job:               nil,
	StatementStats:    nil,
	Descriptor:        nil,
	Name:              nil,
	IdCounter:         nil,
	ConsumerState:     nil,
	Role:              nil,
	Grant:             nil,
	Token:             nil,
	Issuer:            nil,
	TokenHash:         nil,
	ClusterState:      nil,
	StreamEnd:         nil,
	ColumnarPart:      nil,
	ColumnarWatermark: nil,
	ShardMap:          nil,
	RowIdCounter:      nil,
	RowIdMap:          nil,
	ColumnarMark:      nil,
	StreamEvent:       nil,
	StreamMeta:        nil,
	ScheduleState:     nil,
	TenantFence:       nil,
	ControlState:      nil,
})

func outboxParty(k keys.Kind, key []byte) (keyspace.Tenant, keyspace.Span, error) {
	if dec := outboxPartyDecoders.Get(k); dec != nil {
		return dec(key)
	}
	return keyspace.Tenant{}, keyspace.Span{}, fmt.Errorf("a key of the kind %s is not a key of EMIT ASYNC INTO", k.Name())
}

// errOutboxShardState is the error of a read of the outbox_meta keys of the
// state of the delivery on a shard through the routing of a key to one
// shard.
var errOutboxShardState = errors.New("the outbox_meta keys of the state of the delivery belong to each shard, so a read of them through one view has no shard")

// outboxShard returns the shard of the party kt of a key of EMIT ASYNC
// INTO: the Data Shard of a tenant, or nil for a view of ShardViews whose
// shard is another, and the Global Shard for no tenant.
func (mv *MultiView) outboxShard(kt keyspace.Tenant) (*shardSnap, error) {
	if kt.HasTenant() {
		return mv.viewShard(kt)
	}
	if mv.global == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for the keys of EMIT ASYNC INTO with no tenant", mv.router.Global().ID())
	}
	return mv.global, nil
}

// outboxShards returns the shards that hold the keys of the kind k of EMIT
// ASYNC INTO in [lower, upper): the shard of one party when the range is
// in the range of its keys, and the Global Shard and every Data Shard
// otherwise. It fails when the range reaches the keys of the state of the
// delivery on a shard.
func (mv *MultiView) outboxShards(k keys.Kind, lower, upper []byte) ([]*shardSnap, error) {
	if band := outboxkey.OutboxShardMetaSpan(); k == keys.OutboxMeta && bytes.Compare(lower, band.End) < 0 && (upper == nil || bytes.Compare(upper, band.Start) > 0) {
		return nil, errOutboxShardState
	}
	if kt, span, err := outboxParty(k, lower); err == nil && upper != nil && bytes.Compare(upper, span.End) <= 0 {
		sn, err := mv.outboxShard(kt)
		if err != nil || sn == nil {
			return nil, err
		}
		return []*shardSnap{sn}, nil
	}
	if mv.global == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for the keys of EMIT ASYNC INTO with no tenant", mv.router.Global().ID())
	}
	return mv.globalAndData(), nil
}
