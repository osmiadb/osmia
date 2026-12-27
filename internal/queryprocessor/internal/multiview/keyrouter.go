package multiview

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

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
	case keyroute.PerShard:
		return nil, shardLocalKeyError(kind)
	case keyroute.Stream:
		return mv.streamShardForKey(kind, key)
	case keyroute.Fence:
		return mv.fenceShard(key)
	case keyroute.TenantOnly:
		return tenantOnlyShard(mv, kind, key)
	case keyroute.TenantOrGlobal:
		return tenantOrGlobalShard(mv, kind, key)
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
	case keyroute.PerShard:
		return mv.perShardScan(kind)
	case keyroute.Stream:
		return mv.streamShards(kind, lower, upper)
	case keyroute.Fence, keyroute.TenantOnly:
		// A tenant-only key lives on its tenant's Data Shard, and a scan
		// across tenants reads all Data Shards.
		if kt, single := singleTenantRange(kind, lower, upper, 0); single {
			return mv.viewShards(kt)
		}
		return mv.dataShards, nil
	case keyroute.TenantOrGlobal:
		if kt, single := singleTenantRange(kind, lower, upper, 0); single {
			return mv.viewShards(kt)
		}
		if mv.only != nil {
			return []*shardSnap{mv.only}, nil
		}
		g, err := tenantOrGlobalGlobal(mv, kind)
		if err != nil {
			return nil, err
		}
		if noTenantTenantOrGlobalRangeChecks.Get(kind)(lower, upper) {
			return []*shardSnap{g}, nil
		}
		return mv.globalAndData(), nil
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

func unroutedKind(k keys.Kind) error {
	return fmt.Errorf("the keys of the kind %s have no placement", k.Name())
}

func shardLocalKeyError(k keys.Kind) error {
	return fmt.Errorf("a key of the kind %s belongs to each shard, so a read of one such key has no shard", k.Name())
}

// perShardScan returns the snapshots owned by mv for a per-shard kind such as
// statement_stats: the single shard for a ShardViews child, or each distinct
// snapshot across Meta, Global, and all Data Shards. When mv.only is nil, it
// returns an error if Meta, Global, or any Data Shard is not open.
func (mv *MultiView) perShardScan(k keys.Kind) ([]*shardSnap, error) {
	if mv.only != nil {
		return []*shardSnap{mv.only}, nil
	}
	if mv.meta == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for per-shard key %s", mv.router.Meta().ID(), k.Name())
	}
	if mv.global == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for per-shard key %s", mv.router.Global().ID(), k.Name())
	}
	for _, sh := range mv.router.DataShards() {
		if !slices.ContainsFunc(mv.dataShards, func(sn *shardSnap) bool { return sn.id == sh.ID() }) {
			return nil, fmt.Errorf("shard %q snapshot was not opened for per-shard key %s", sh.ID(), k.Name())
		}
	}
	shards := make([]*shardSnap, 0, 2+len(mv.dataShards))
	add := func(sn *shardSnap) {
		if !slices.Contains(shards, sn) {
			shards = append(shards, sn)
		}
	}
	add(mv.meta)
	add(mv.global)
	for _, sn := range mv.dataShards {
		add(sn)
	}
	return shards, nil
}

func (mv *MultiView) globalOrMeta() *shardSnap {
	if mv.global != nil {
		return mv.global
	}
	return mv.meta
}

// tenantShard returns the snapshot of the Data Shard that holds tenant kt.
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

// viewShard returns the snapshot of the Data Shard of kt when mv reads it,
// or nil when mv is a view of ShardViews of another shard.
func (mv *MultiView) viewShard(kt keyspace.Tenant) (*shardSnap, error) {
	sn, err := mv.tenantShard(kt)
	if err != nil || mv.only == nil || sn == mv.only {
		return sn, err
	}
	return nil, nil
}

// viewShards returns the snapshot of viewShard(kt), or none when viewShard
// returns nil.
func (mv *MultiView) viewShards(kt keyspace.Tenant) ([]*shardSnap, error) {
	sn, err := mv.viewShard(kt)
	if err != nil || sn == nil {
		return nil, err
	}
	return []*shardSnap{sn}, nil
}

type tableKeyTenantDecoder func(k keys.Kind, key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error)

func notTableTenant(k keys.Kind, _ []byte, _ ids.TenantTypeID) (keyspace.Tenant, error) {
	return keyspace.Tenant{}, fmt.Errorf("a key of the kind %s has no table tenant decoder", k.Name())
}

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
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
	DatabaseId:     notTableTenant,
	TenantStats:    notTableTenant,
	CompletedEvent: notTableTenant,
	JobProgress:    notTableTenant,
	TenantJob:      notTableTenant,
	TableJobLease:  notTableTenant,
	ActiveDmlJob:   notTableTenant,
	JobData:        notTableTenant,
	RowCell: func(_ keys.Kind, key []byte, typ ids.TenantTypeID) (keyspace.Tenant, error) {
		_, kt, _, err := tablekey.DecodeRowCellPrefix(key, typ)
		return kt, err
	},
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
	kt, err := tableKeyTenantDecoders.Get(k)(k, key, typ)
	if err != nil {
		return nil, err
	}
	if !kt.HasTenant() {
		return nil, fmt.Errorf("table %d key has no tenant ID", tableID)
	}
	return mv.viewShard(kt)
}

func (mv *MultiView) noTenantShard(place keyroute.Placement, tableID ids.ObjectID) (*shardSnap, error) {
	if place == keyroute.TableCounter && mv.global != nil {
		return mv.global, nil
	}
	if mv.shared == nil {
		return nil, fmt.Errorf("no snapshot was opened for the table %d without a tenant column", tableID)
	}
	return mv.shared, nil
}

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

func tenantOnlyShard(mv *MultiView, k keys.Kind, key []byte) (*shardSnap, error) {
	if k != keys.TenantJob {
		return nil, fmt.Errorf("a key of the kind %s is not a tenant-only key", k.Name())
	}
	kt, _, err := keyspace.DecodeTenantJobKey(key)
	if err != nil {
		return nil, err
	}
	if !kt.HasTenant() {
		return nil, fmt.Errorf("a key of the kind %s has no tenant ID", k.Name())
	}
	return mv.viewShard(kt)
}

func notTenantOrGlobalKey(k keys.Kind, _ []byte) (keyspace.Tenant, error) {
	return keyspace.Tenant{}, fmt.Errorf("a key of the kind %s is not a tenant-or-global key", k.Name())
}

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var tenantOrGlobalDecoders = keys.NewTable(keys.Cases[func(k keys.Kind, key []byte) (keyspace.Tenant, error)]{
	ActiveDmlJob: func(_ keys.Kind, key []byte) (keyspace.Tenant, error) {
		kt, _, err := keyspace.DecodeActiveDmlJobKey(key)
		return kt, err
	},
	JobData: func(_ keys.Kind, key []byte) (keyspace.Tenant, error) {
		kt, _, err := keyspace.DecodeJobDataPrefix(key)
		return kt, err
	},
	TableRow:          notTenantOrGlobalKey,
	IndexEntry:        notTenantOrGlobalKey,
	UniqueEntry:       notTenantOrGlobalKey,
	AutoIncrement:     notTenantOrGlobalKey,
	IdempotencyKey:    notTenantOrGlobalKey,
	Job:               notTenantOrGlobalKey,
	StatementStats:    notTenantOrGlobalKey,
	Descriptor:        notTenantOrGlobalKey,
	Name:              notTenantOrGlobalKey,
	IdCounter:         notTenantOrGlobalKey,
	ConsumerState:     notTenantOrGlobalKey,
	Role:              notTenantOrGlobalKey,
	Grant:             notTenantOrGlobalKey,
	Token:             notTenantOrGlobalKey,
	Issuer:            notTenantOrGlobalKey,
	TokenHash:         notTenantOrGlobalKey,
	ClusterState:      notTenantOrGlobalKey,
	StreamEnd:         notTenantOrGlobalKey,
	ColumnarPart:      notTenantOrGlobalKey,
	ColumnarWatermark: notTenantOrGlobalKey,
	ShardMap:          notTenantOrGlobalKey,
	RowIdCounter:      notTenantOrGlobalKey,
	RowIdMap:          notTenantOrGlobalKey,
	ColumnarMark:      notTenantOrGlobalKey,
	StreamEvent:       notTenantOrGlobalKey,
	StreamMeta:        notTenantOrGlobalKey,
	ScheduleState:     notTenantOrGlobalKey,
	TenantFence:       notTenantOrGlobalKey,
	OutboxMeta:        notTenantOrGlobalKey,
	OutboxPayload:     notTenantOrGlobalKey,
	InboxDedup:        notTenantOrGlobalKey,
	RetiredDedup:      notTenantOrGlobalKey,
	ControlState:      notTenantOrGlobalKey,
	DatabaseId:        notTenantOrGlobalKey,
	TenantStats:       notTenantOrGlobalKey,
	CompletedEvent:    notTenantOrGlobalKey,
	JobProgress:       notTenantOrGlobalKey,
	TenantJob:         notTenantOrGlobalKey,
	TableJobLease:     notTenantOrGlobalKey,
	RowCell:           notTenantOrGlobalKey,
})

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var noTenantTenantOrGlobalRangeChecks = keys.NewTable(keys.Cases[func(lower, upper []byte) bool]{
	ActiveDmlJob:      noTenantActiveDmlJobRange,
	JobData:           noTenantJobDataRange,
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
	ConsumerState:     noNoTenantRange,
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
	StreamEvent:       noNoTenantRange,
	StreamMeta:        noNoTenantRange,
	ScheduleState:     noNoTenantRange,
	TenantFence:       noNoTenantRange,
	OutboxMeta:        noNoTenantRange,
	OutboxPayload:     noNoTenantRange,
	InboxDedup:        noNoTenantRange,
	RetiredDedup:      noNoTenantRange,
	ControlState:      noNoTenantRange,
	DatabaseId:        noNoTenantRange,
	TenantStats:       noNoTenantRange,
	CompletedEvent:    noNoTenantRange,
	JobProgress:       noNoTenantRange,
	TenantJob:         noNoTenantRange,
	TableJobLease:     noNoTenantRange,
	RowCell:           noNoTenantRange,
})

func noTenantActiveDmlJobRange(lower, upper []byte) bool {
	if upper == nil {
		return false
	}
	kt, _, err := keyspace.DecodeActiveDmlJobPrefix(lower)
	if err != nil || kt.HasTenant() {
		return false
	}
	span, err := keyspace.ActiveDmlJobSpan(kt.Scope())
	return err == nil && bytes.Compare(lower, span.Start) >= 0 && bytes.Compare(upper, span.End) <= 0
}

func noTenantJobDataRange(lower, upper []byte) bool {
	if upper == nil {
		return false
	}
	kt, _, err := keyspace.DecodeJobDataPrefix(lower)
	if err != nil || kt.HasTenant() {
		return false
	}
	span, err := keyspace.JobDataSpan(kt.Scope())
	return err == nil && bytes.Compare(lower, span.Start) >= 0 && bytes.Compare(upper, span.End) <= 0
}

func tenantOrGlobalGlobal(mv *MultiView, k keys.Kind) (*shardSnap, error) {
	if mv.global == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for the tenantless keys of %s", mv.router.Global().ID(), k.Name())
	}
	return mv.global, nil
}

func tenantOrGlobalShard(mv *MultiView, k keys.Kind, key []byte) (*shardSnap, error) {
	kt, err := tenantOrGlobalDecoders.Get(k)(k, key)
	if err != nil {
		return nil, err
	}
	if kt.HasTenant() {
		return mv.viewShard(kt)
	}
	if mv.only != nil {
		return mv.only, nil
	}
	return tenantOrGlobalGlobal(mv, k)
}

// streamShardForKey returns the shard of a key of a Stream: the Data Shard of
// its tenant, or the Global Shard when the key has no tenant.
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

// eventShard returns the shard of a key of an event or of the state of a
// Consumer. A view of ShardViews fails when the event belongs to another
// shard.
func (mv *MultiView) eventShard(k keys.Kind, key []byte) (*shardSnap, error) {
	sn, err := mv.streamShardForKey(k, key)
	if err == nil && sn == nil {
		err = errors.New("the event of the key is on a shard that the view of one shard does not read")
	}
	return sn, err
}

func notStreamKey(k keys.Kind, _ []byte) (keyspace.Tenant, error) {
	return keyspace.Tenant{}, fmt.Errorf("a key of the kind %s is not a key of a Stream", k.Name())
}

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var streamTenantDecoders = keys.NewTable(keys.Cases[func(k keys.Kind, key []byte) (keyspace.Tenant, error)]{
	StreamEvent: func(_ keys.Kind, key []byte) (keyspace.Tenant, error) {
		_, kt, _, err := streamkey.DecodeStreamEventPrefix(key)
		return kt, err
	},
	ConsumerState: func(_ keys.Kind, key []byte) (keyspace.Tenant, error) {
		_, kt, _, err := consumerkey.DecodeConsumerStatePrefix(key)
		return kt, err
	},
	TenantStats: func(_ keys.Kind, key []byte) (keyspace.Tenant, error) {
		if keyspace.DecodeTenantStatsMinVisiblePeriodKey(key) == nil {
			return keyspace.Tenant{}, shardLocalKeyError(keys.TenantStats)
		}
		row, err := keyspace.DecodeTenantStatsRowKey(key)
		if err != nil {
			return keyspace.Tenant{}, err
		}
		switch r := row.(type) {
		case keyspace.TenantStatsTenantRow:
			return r.Tenant, nil
		case keyspace.TenantStatsTenantlessRow:
			return keyspace.NoTenant(), nil
		case keyspace.TenantStatsOtherRow:
			return keyspace.Tenant{}, shardLocalKeyError(keys.TenantStats)
		}
		return keyspace.Tenant{}, fmt.Errorf("cannot route unexpected tenant_stats row %T", row)
	},
	CompletedEvent: func(_ keys.Kind, key []byte) (keyspace.Tenant, error) {
		if _, err := consumerkey.DecodeCompletedShardCountsKey(key); err == nil {
			return keyspace.Tenant{}, shardLocalKeyError(keys.CompletedEvent)
		}
		if _, _, _, err := consumerkey.DecodeCompletedBucketAgeKey(key); err == nil {
			return keyspace.Tenant{}, shardLocalKeyError(keys.CompletedEvent)
		}
		if _, _, err := consumerkey.DecodeCompletedBucketByIDKey(key); err == nil {
			return keyspace.Tenant{}, shardLocalKeyError(keys.CompletedEvent)
		}
		if _, tn, err := consumerkey.DecodeCompletedCountsKey(key); err == nil {
			return tn, nil
		}
		if _, tn, _, err := consumerkey.DecodeCompletedRecordKey(key); err == nil {
			return tn, nil
		}
		if _, tn, _, _, err := consumerkey.DecodeCompletedByTimeKey(key); err == nil {
			return tn, nil
		}
		return keyspace.Tenant{}, fmt.Errorf("cannot route malformed key of kind %s", keys.CompletedEvent.Name())
	},
	StreamMeta: func(keys.Kind, []byte) (keyspace.Tenant, error) {
		return keyspace.Tenant{}, shardLocalKeyError(keys.StreamMeta)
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
	DatabaseId:        notStreamKey,
	JobProgress:       notStreamKey,
	TenantJob:         notStreamKey,
	TableJobLease:     notStreamKey,
	ActiveDmlJob:      notStreamKey,
	JobData:           notStreamKey,
	RowCell:           notStreamKey,
})

func streamTenant(k keys.Kind, key []byte) (keyspace.Tenant, error) {
	return streamTenantDecoders.Get(k)(k, key)
}

func noNoTenantRange([]byte, []byte) bool { return false }

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var noTenantStreamRangeChecks = keys.NewTable(keys.Cases[func(lower, upper []byte) bool]{
	StreamEvent:       noTenantStreamRange,
	ConsumerState:     noTenantConsumerRange,
	CompletedEvent:    noTenantCompletedRange,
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
	DatabaseId:        noNoTenantRange,
	TenantStats:       noNoTenantRange,
	JobProgress:       noNoTenantRange,
	TenantJob:         noNoTenantRange,
	TableJobLease:     noNoTenantRange,
	ActiveDmlJob:      noNoTenantRange,
	JobData:           noNoTenantRange,
	RowCell:           noNoTenantRange,
})

// streamShards returns the shards that hold the keys of [lower, upper) of a
// Stream or of a Consumer: one tenant's Data Shard, the Global Shard for a
// bounded no-tenant range, or the Global Shard and Data Shards together.
func (mv *MultiView) streamShards(k keys.Kind, lower, upper []byte) ([]*shardSnap, error) {
	if kt, single := singleTenantRange(k, lower, upper, 0); single {
		return mv.viewShards(kt)
	}
	if mv.cross {
		if k == keys.TenantStats && mv.only == nil {
			if mv.global == nil {
				return nil, fmt.Errorf("shard %q snapshot was not opened for the tenantless rows of %s", mv.router.Global().ID(), k.Name())
			}
			return mv.globalAndData(), nil
		}
		return mv.dataShards, nil
	}
	if mv.global == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for the events with no tenant", mv.router.Global().ID())
	}
	if noTenantStreamRangeChecks.Get(k)(lower, upper) {
		return []*shardSnap{mv.global}, nil
	}
	return mv.globalAndData(), nil
}

// globalAndData returns the Global Shard snapshot followed by each distinct
// Data Shard snapshot.
func (mv *MultiView) globalAndData() []*shardSnap {
	shards := []*shardSnap{mv.global}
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

func noTenantCompletedRange(lower, upper []byte) bool {
	if upper == nil {
		return false
	}
	objectID, kt, _, err := consumerkey.DecodeCompletedEventPrefix(lower)
	if err != nil || kt.HasTenant() {
		return false
	}
	span, err := consumerkey.CompletedTenantStateSpan(objectID, kt)
	return err == nil && bytes.Compare(lower, span.Start) >= 0 && bytes.Compare(upper, span.End) <= 0
}

func notOutboxKey(k keys.Kind, _ []byte) (keyspace.Tenant, keyspace.Span, error) {
	return keyspace.Tenant{}, keyspace.Span{}, fmt.Errorf("a key of the kind %s is not a key of EMIT ASYNC INTO", k.Name())
}

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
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
	DatabaseId:        notOutboxKey,
	TenantStats:       notOutboxKey,
	CompletedEvent:    notOutboxKey,
	JobProgress:       notOutboxKey,
	TenantJob:         notOutboxKey,
	TableJobLease:     notOutboxKey,
	ActiveDmlJob:      notOutboxKey,
	JobData:           notOutboxKey,
	RowCell:           notOutboxKey,
})

func outboxParty(k keys.Kind, key []byte) (keyspace.Tenant, keyspace.Span, error) {
	return outboxPartyDecoders.Get(k)(k, key)
}

var errOutboxShardState = errors.New("the outbox_meta keys of the state of the delivery belong to each shard, so a read of them through one view has no shard")

// outboxShard returns the shard of an outbox/inbox key for party kt: the Data
// Shard of kt when it has a tenant, or the Global Shard otherwise.
func (mv *MultiView) outboxShard(kt keyspace.Tenant) (*shardSnap, error) {
	if kt.HasTenant() {
		return mv.viewShard(kt)
	}
	if mv.global == nil {
		return nil, fmt.Errorf("shard %q snapshot was not opened for the keys of EMIT ASYNC INTO with no tenant", mv.router.Global().ID())
	}
	return mv.global, nil
}

// outboxShards returns the shards that hold the keys of [lower, upper) of
// EMIT ASYNC INTO. Ranges reaching shard-local outbox delivery state fail
// because those keys exist under identical bytes on every shard.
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
