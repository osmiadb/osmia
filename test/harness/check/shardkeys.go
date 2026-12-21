package check

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
)

type outboxPartyKind uint8

const (
	outboxPartyNone outboxPartyKind = iota
	outboxPartyShard
	outboxPartyTenant
)

type outboxPartyResult struct {
	kind   outboxPartyKind
	tenant keyspace.Tenant
}

func notOutboxParty([]byte) (outboxPartyResult, error) {
	return outboxPartyResult{kind: outboxPartyNone}, nil
}

var outboxPartyOf = keys.NewTable(keys.Cases[func([]byte) (outboxPartyResult, error)]{
	OutboxMeta: func(key []byte) (outboxPartyResult, error) {
		k, err := outboxkey.DecodeOutboxMetaKey(key)
		if err != nil {
			return outboxPartyResult{}, err
		}
		switch k.Kind {
		case outboxkey.OutboxShardStats, outboxkey.OutboxHourRefCount, outboxkey.OutboxPendingRetire:
			return outboxPartyResult{kind: outboxPartyShard}, nil
		case outboxkey.OutboxSenderStats, outboxkey.OutboxGroupStats, outboxkey.OutboxEntryKind, outboxkey.OutboxSenderHourCount,
			outboxkey.OutboxGroupAge, outboxkey.OutboxDestIndex:
		}
		return outboxPartyResult{kind: outboxPartyTenant, tenant: k.Group.Src}, nil
	},
	OutboxPayload: func(key []byte) (outboxPartyResult, error) {
		_, g, _, err := outboxkey.DecodeOutboxPayloadKey(key)
		return outboxPartyResult{kind: outboxPartyTenant, tenant: g.Src}, err
	},
	InboxDedup: func(key []byte) (outboxPartyResult, error) {
		k, err := outboxkey.DecodeInboxDedupKey(key)
		return outboxPartyResult{kind: outboxPartyTenant, tenant: k.Dst}, err
	},
	RetiredDedup: func(key []byte) (outboxPartyResult, error) {
		_, dst, _, err := outboxkey.DecodeRetiredDedupKey(key)
		return outboxPartyResult{kind: outboxPartyTenant, tenant: dst}, err
	},
	TableRow:          notOutboxParty,
	IndexEntry:        notOutboxParty,
	UniqueEntry:       notOutboxParty,
	AutoIncrement:     notOutboxParty,
	IdempotencyKey:    notOutboxParty,
	Job:               notOutboxParty,
	StatementStats:    notOutboxParty,
	Descriptor:        notOutboxParty,
	Name:              notOutboxParty,
	IdCounter:         notOutboxParty,
	ConsumerState:     notOutboxParty,
	Role:              notOutboxParty,
	Grant:             notOutboxParty,
	Token:             notOutboxParty,
	Issuer:            notOutboxParty,
	TokenHash:         notOutboxParty,
	ClusterState:      notOutboxParty,
	StreamEnd:         notOutboxParty,
	ColumnarPart:      notOutboxParty,
	ColumnarWatermark: notOutboxParty,
	ShardMap:          notOutboxParty,
	RowIdCounter:      notOutboxParty,
	RowIdMap:          notOutboxParty,
	ColumnarMark:      notOutboxParty,
	StreamEvent:       notOutboxParty,
	StreamMeta:        notOutboxParty,
	ScheduleState:     notOutboxParty,
	TenantFence:       notOutboxParty,
	ControlState:      notOutboxParty,
})

// outboxKeyParty returns the party of key, a key of EMIT ASYNC INTO, whose
// shard holds it: the sender of an outbox_meta key of a sender, of a key of
// a group by its age or by its receiver, and of an outbox_payload key, and
// the receiver of an inbox_dedup and a retired_dedup key. shard is true for
// the other outbox_meta keys of the state of the delivery on the shard,
// which each shard but the Meta Shard can hold. ok is false when key is no
// key of EMIT ASYNC INTO.
func outboxKeyParty(key []byte) (party keyspace.Tenant, shard, ok bool, err error) {
	kind, found := keys.KindOf(key)
	if !found {
		return keyspace.Tenant{}, false, false, nil
	}
	res, err := outboxPartyOf.Get(kind)(key)
	if err != nil {
		return keyspace.Tenant{}, false, true, err
	}
	switch res.kind {
	case outboxPartyNone:
		return keyspace.Tenant{}, false, false, nil
	case outboxPartyShard:
		return keyspace.Tenant{}, true, true, nil
	case outboxPartyTenant:
		return res.tenant, false, true, nil
	}
	return keyspace.Tenant{}, false, false, nil
}

func skipColumnarTenant([]byte, ids.TenantTypeID) (opt.Val[keyspace.Tenant], error) {
	return opt.None[keyspace.Tenant](), nil
}

var columnarTenantOf = keys.NewTable(keys.Cases[func([]byte, ids.TenantTypeID) (opt.Val[keyspace.Tenant], error)]{
	ColumnarPart: skipColumnarTenant,
	ColumnarWatermark: func(key []byte, typ ids.TenantTypeID) (opt.Val[keyspace.Tenant], error) {
		_, tn, err := tablekey.DecodeColumnarWatermarkKey(key, typ)
		if err != nil {
			return opt.None[keyspace.Tenant](), err
		}
		return opt.Some(tn), nil
	},
	ColumnarMark: func(key []byte, typ ids.TenantTypeID) (opt.Val[keyspace.Tenant], error) {
		_, tn, _, err := tablekey.DecodeColumnarMarkKey(key, typ)
		if err != nil {
			return opt.None[keyspace.Tenant](), err
		}
		return opt.Some(tn), nil
	},
	TableRow:       skipColumnarTenant,
	IndexEntry:     skipColumnarTenant,
	UniqueEntry:    skipColumnarTenant,
	AutoIncrement:  skipColumnarTenant,
	IdempotencyKey: skipColumnarTenant,
	Job:            skipColumnarTenant,
	StatementStats: skipColumnarTenant,
	Descriptor:     skipColumnarTenant,
	Name:           skipColumnarTenant,
	IdCounter:      skipColumnarTenant,
	ConsumerState:  skipColumnarTenant,
	Role:           skipColumnarTenant,
	Grant:          skipColumnarTenant,
	Token:          skipColumnarTenant,
	Issuer:         skipColumnarTenant,
	TokenHash:      skipColumnarTenant,
	ClusterState:   skipColumnarTenant,
	StreamEnd:      skipColumnarTenant,
	ShardMap:       skipColumnarTenant,
	RowIdCounter:   skipColumnarTenant,
	RowIdMap:       skipColumnarTenant,
	StreamEvent:    skipColumnarTenant,
	StreamMeta:     skipColumnarTenant,
	ScheduleState:  skipColumnarTenant,
	TenantFence:    skipColumnarTenant,
	OutboxMeta:     skipColumnarTenant,
	OutboxPayload:  skipColumnarTenant,
	InboxDedup:     skipColumnarTenant,
	RetiredDedup:   skipColumnarTenant,
	ControlState:   skipColumnarTenant,
})
