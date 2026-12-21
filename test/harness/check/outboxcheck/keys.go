package outboxcheck

import (
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

var outboxGroupDecoders = keys.NewTable(keys.Cases[func(key []byte) (outboxGroupID, keyspace.Span, error)]{
	OutboxMeta: func(key []byte) (outboxGroupID, keyspace.Span, error) {
		id := outboxGroupID{kind: outboxMetaKey}
		var span keyspace.Span
		var err error
		if id.tenant, _, err = outboxkey.DecodeOutboxMetaPrefix(key); err == nil {
			span, err = outboxkey.OutboxMetaSpan(id.tenant.Scope())
		}
		return id, span, err
	},
	OutboxPayload: func(key []byte) (outboxGroupID, keyspace.Span, error) {
		id := outboxGroupID{kind: outboxPayloadKey}
		var span keyspace.Span
		var err error
		if id.hour, id.tenant, _, err = outboxkey.DecodeOutboxPayloadPrefix(key); err == nil {
			span, err = outboxkey.OutboxPayloadSpan(id.hour, id.tenant.Scope())
		}
		return id, span, err
	},
	InboxDedup: func(key []byte) (outboxGroupID, keyspace.Span, error) {
		id := outboxGroupID{kind: inboxDedupKey}
		var span keyspace.Span
		var err error
		if id.tenant, _, err = outboxkey.DecodeInboxDedupPrefix(key); err == nil {
			span, err = outboxkey.InboxDedupSpan(id.tenant.Scope())
		}
		return id, span, err
	},
	RetiredDedup: func(key []byte) (outboxGroupID, keyspace.Span, error) {
		id := outboxGroupID{kind: retiredDedupKey}
		var span keyspace.Span
		var err error
		if id.hour, id.tenant, _, err = outboxkey.DecodeRetiredDedupPrefix(key); err == nil {
			span, err = outboxkey.RetiredDedupSpan(id.hour, id.tenant.Scope())
		}
		return id, span, err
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

type outboxPutKind uint8

const (
	outboxPutNone outboxPutKind = iota
	outboxPutControl
	outboxPutMeta
	outboxPutPayload
	outboxPutInbox
	outboxPutRetired
)

var outboxPutKinds = keys.NewTable(keys.Cases[outboxPutKind]{
	ControlState:      outboxPutControl,
	OutboxMeta:        outboxPutMeta,
	OutboxPayload:     outboxPutPayload,
	InboxDedup:        outboxPutInbox,
	RetiredDedup:      outboxPutRetired,
	TableRow:          outboxPutNone,
	IndexEntry:        outboxPutNone,
	UniqueEntry:       outboxPutNone,
	AutoIncrement:     outboxPutNone,
	IdempotencyKey:    outboxPutNone,
	Job:               outboxPutNone,
	StatementStats:    outboxPutNone,
	Descriptor:        outboxPutNone,
	Name:              outboxPutNone,
	IdCounter:         outboxPutNone,
	ConsumerState:     outboxPutNone,
	Role:              outboxPutNone,
	Grant:             outboxPutNone,
	Token:             outboxPutNone,
	Issuer:            outboxPutNone,
	TokenHash:         outboxPutNone,
	ClusterState:      outboxPutNone,
	StreamEnd:         outboxPutNone,
	ColumnarPart:      outboxPutNone,
	ColumnarWatermark: outboxPutNone,
	ShardMap:          outboxPutNone,
	RowIdCounter:      outboxPutNone,
	RowIdMap:          outboxPutNone,
	ColumnarMark:      outboxPutNone,
	StreamEvent:       outboxPutNone,
	StreamMeta:        outboxPutNone,
	ScheduleState:     outboxPutNone,
	TenantFence:       outboxPutNone,
})
