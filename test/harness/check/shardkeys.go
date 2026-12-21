package check

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

var outboxPartyOf = keys.NewTable(keys.Cases[func([]byte) (keyspace.Tenant, bool, error)]{
	OutboxMeta: func(key []byte) (keyspace.Tenant, bool, error) {
		k, err := outboxkey.DecodeOutboxMetaKey(key)
		if err != nil {
			return keyspace.Tenant{}, false, err
		}
		switch k.Kind {
		case outboxkey.OutboxShardStats, outboxkey.OutboxHourRefCount, outboxkey.OutboxPendingRetire:
			return keyspace.Tenant{}, true, nil
		case outboxkey.OutboxSenderStats, outboxkey.OutboxGroupStats, outboxkey.OutboxEntryKind, outboxkey.OutboxSenderHourCount,
			outboxkey.OutboxGroupAge, outboxkey.OutboxDestIndex:
		}
		return k.Group.Src, false, nil
	},
	OutboxPayload: func(key []byte) (keyspace.Tenant, bool, error) {
		_, g, _, err := outboxkey.DecodeOutboxPayloadKey(key)
		return g.Src, false, err
	},
	InboxDedup: func(key []byte) (keyspace.Tenant, bool, error) {
		k, err := outboxkey.DecodeInboxDedupKey(key)
		return k.Dst, false, err
	},
	RetiredDedup: func(key []byte) (keyspace.Tenant, bool, error) {
		_, dst, _, err := outboxkey.DecodeRetiredDedupKey(key)
		return dst, false, err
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

var columnarTenantOf = keys.NewTable(keys.Cases[func([]byte, ids.TenantTypeID) (keyspace.Tenant, bool, error)]{
	ColumnarPart: func([]byte, ids.TenantTypeID) (keyspace.Tenant, bool, error) {
		return keyspace.Tenant{}, true, nil
	},
	ColumnarWatermark: func(key []byte, typ ids.TenantTypeID) (keyspace.Tenant, bool, error) {
		_, tn, err := tablekey.DecodeColumnarWatermarkKey(key, typ)
		return tn, false, err
	},
	TableRow:       nil,
	IndexEntry:     nil,
	UniqueEntry:    nil,
	AutoIncrement:  nil,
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
	ShardMap:       nil,
	RowIdCounter:   nil,
	RowIdMap:       nil,
	ColumnarMark:   nil,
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
