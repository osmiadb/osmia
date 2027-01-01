package outboxcheck

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

func notOutboxGroupKey(key []byte) (outboxGroupID, keyspace.Span, error) {
	return outboxGroupID{}, keyspace.Span{}, fmt.Errorf("the key %x is not a key of the events of EMIT ASYNC INTO", key)
}

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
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
	TableRow:          notOutboxGroupKey,
	IndexEntry:        notOutboxGroupKey,
	UniqueEntry:       notOutboxGroupKey,
	AutoIncrement:     notOutboxGroupKey,
	IdempotencyKey:    notOutboxGroupKey,
	Job:               notOutboxGroupKey,
	StatementStats:    notOutboxGroupKey,
	Descriptor:        notOutboxGroupKey,
	Name:              notOutboxGroupKey,
	IdCounter:         notOutboxGroupKey,
	ConsumerState:     notOutboxGroupKey,
	Role:              notOutboxGroupKey,
	Grant:             notOutboxGroupKey,
	Token:             notOutboxGroupKey,
	Issuer:            notOutboxGroupKey,
	TokenHash:         notOutboxGroupKey,
	ClusterState:      notOutboxGroupKey,
	StreamEnd:         notOutboxGroupKey,
	ColumnarPart:      notOutboxGroupKey,
	ColumnarWatermark: notOutboxGroupKey,
	ShardMap:          notOutboxGroupKey,
	RowIdCounter:      notOutboxGroupKey,
	RowIdMap:          notOutboxGroupKey,
	ColumnarMark:      notOutboxGroupKey,
	StreamEvent:       notOutboxGroupKey,
	StreamMeta:        notOutboxGroupKey,
	ScheduleState:     notOutboxGroupKey,
	TenantFence:       notOutboxGroupKey,
	ControlState:      notOutboxGroupKey,
	DatabaseId:        notOutboxGroupKey,
	TenantStats:       notOutboxGroupKey,
	JobProgress:       notOutboxGroupKey,
	TenantJob:         notOutboxGroupKey,
	TableJobLease:     notOutboxGroupKey,
	ActiveDmlJob:      notOutboxGroupKey,
	JobData:           notOutboxGroupKey,
	RowCell:           notOutboxGroupKey,
	StampSigningKey:   notOutboxGroupKey,
	EventEntry:        notOutboxGroupKey,
	EventMeta:         notOutboxGroupKey,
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

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var outboxPutKinds = keys.NewTable(keys.Cases[outboxPutKind]{
	ControlState:      outboxPutControl,
	DatabaseId:        outboxPutNone,
	StampSigningKey:   outboxPutNone,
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
	TenantStats:       outboxPutNone,
	JobProgress:       outboxPutNone,
	TenantJob:         outboxPutNone,
	TableJobLease:     outboxPutNone,
	ActiveDmlJob:      outboxPutNone,
	JobData:           outboxPutNone,
	RowCell:           outboxPutNone,
	EventEntry:        outboxPutNone,
	EventMeta:         outboxPutNone,
})
