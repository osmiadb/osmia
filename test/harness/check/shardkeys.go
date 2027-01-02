package check

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

type outboxParty interface {
	outboxParty()
}

type outboxPartyNone struct{}

func (outboxPartyNone) outboxParty() {}

type outboxPartyShardState struct{}

func (outboxPartyShardState) outboxParty() {}

type outboxPartyTenant struct {
	tenant keyspace.Tenant
}

func (outboxPartyTenant) outboxParty() {}

func notOutboxParty([]byte) (outboxParty, error) {
	return outboxPartyNone{}, nil
}

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var outboxPartyOf = keys.NewTable(keys.Cases[func([]byte) (outboxParty, error)]{
	OutboxMeta: func(key []byte) (outboxParty, error) {
		k, err := outboxkey.DecodeOutboxMetaKey(key)
		if err != nil {
			return nil, err
		}
		switch k.Kind {
		case outboxkey.OutboxShardStats, outboxkey.OutboxHourRefCount, outboxkey.OutboxPendingRetire:
			return outboxPartyShardState{}, nil
		case outboxkey.OutboxSenderStats, outboxkey.OutboxGroupStats, outboxkey.OutboxEntryKind, outboxkey.OutboxSenderHourCount,
			outboxkey.OutboxGroupAge, outboxkey.OutboxDestIndex:
		}
		return outboxPartyTenant{tenant: k.Group.Src}, nil
	},
	OutboxPayload: func(key []byte) (outboxParty, error) {
		_, g, _, err := outboxkey.DecodeOutboxPayloadKey(key)
		if err != nil {
			return nil, err
		}
		return outboxPartyTenant{tenant: g.Src}, nil
	},
	InboxDedup: func(key []byte) (outboxParty, error) {
		k, err := outboxkey.DecodeInboxDedupKey(key)
		if err != nil {
			return nil, err
		}
		return outboxPartyTenant{tenant: k.Dst}, nil
	},
	RetiredDedup: func(key []byte) (outboxParty, error) {
		_, dst, _, err := outboxkey.DecodeRetiredDedupKey(key)
		if err != nil {
			return nil, err
		}
		return outboxPartyTenant{tenant: dst}, nil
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
	DatabaseId:        notOutboxParty,
	TenantStats:       notOutboxParty,
	JobProgress:       notOutboxParty,
	TenantJob:         notOutboxParty,
	TableJobLease:     notOutboxParty,
	ActiveDmlJob:      notOutboxParty,
	JobData:           notOutboxParty,
	RowCell:           notOutboxParty,
	StampSigningKey:   notOutboxParty,
	EventEntry:        notOutboxParty,
	EventMeta:         notOutboxParty,
})

// outboxKeyParty returns the party of key, a key of EMIT ASYNC INTO, whose
// shard holds it: outboxPartyTenant for the sender of an outbox_meta key of a
// sender, of a key of a group by its age or by its receiver, and of an
// outbox_payload key, and for the receiver of an inbox_dedup and a
// retired_dedup key; outboxPartyShardState for the other outbox_meta keys of
// the state of the delivery on the shard, which each shard but the Meta Shard
// can hold; and outboxPartyNone when key is no key of EMIT ASYNC INTO.
func outboxKeyParty(key []byte) (outboxParty, error) {
	kind, found := keys.KindOf(key)
	if !found {
		return outboxPartyNone{}, nil
	}
	return outboxPartyOf.Get(kind)(key)
}

// checkOutboxPlacement returns the violations of SH-1 of key, a key of
// EMIT ASYNC INTO on the shard shardID: the keys of a tenant are on the
// Data Shard of the tenant, the keys with no tenant on the Global Shard,
// and the other keys of the state of the delivery on any shard but the Meta
// Shard.
func checkOutboxPlacement(sm shardmap.Map, shardID ids.ShardID, key []byte, where string) []history.Violation {
	party, err := outboxKeyParty(key)
	if err != nil {
		return []history.Violation{ShardViolation("SH-1", "shard %q (%s) has the key %x of EMIT ASYNC INTO, which does not decode: %v", shardID, where, key, err)}
	}
	var vs []history.Violation
	switch p := party.(type) {
	case outboxPartyNone:
	case outboxPartyShardState:
		if shardID == shardmap.MetaID {
			vs = append(vs, ShardViolation("SH-1", "the key %x of the state of the delivery of EMIT ASYNC INTO is on %q (%s)", key, shardID, where))
		}
	case outboxPartyTenant:
		want := shardmap.GlobalID
		tenantID, hasTenant := p.tenant.ID()
		if hasTenant {
			want = sm.ShardForTenant(p.tenant.TypeID(), tenantID)
		}
		if shardID != want {
			vs = append(vs, ShardViolation("SH-1", "the key %x of EMIT ASYNC INTO %s is on shard %q (%s), want %q", key, checkcore.DescribeTenant(hasTenant, tenantID), shardID, where, want))
		}
	}
	return vs
}

func skipColumnarTenant([]byte, ids.TenantTypeID) (opt.Val[keyspace.Tenant], error) {
	return opt.None[keyspace.Tenant](), nil
}

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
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
	TableRow:        skipColumnarTenant,
	IndexEntry:      skipColumnarTenant,
	UniqueEntry:     skipColumnarTenant,
	AutoIncrement:   skipColumnarTenant,
	IdempotencyKey:  skipColumnarTenant,
	Job:             skipColumnarTenant,
	StatementStats:  skipColumnarTenant,
	Descriptor:      skipColumnarTenant,
	Name:            skipColumnarTenant,
	IdCounter:       skipColumnarTenant,
	ConsumerState:   skipColumnarTenant,
	Role:            skipColumnarTenant,
	Grant:           skipColumnarTenant,
	Token:           skipColumnarTenant,
	Issuer:          skipColumnarTenant,
	TokenHash:       skipColumnarTenant,
	ClusterState:    skipColumnarTenant,
	StreamEnd:       skipColumnarTenant,
	ShardMap:        skipColumnarTenant,
	RowIdCounter:    skipColumnarTenant,
	RowIdMap:        skipColumnarTenant,
	StreamEvent:     skipColumnarTenant,
	StreamMeta:      skipColumnarTenant,
	ScheduleState:   skipColumnarTenant,
	TenantFence:     skipColumnarTenant,
	OutboxMeta:      skipColumnarTenant,
	OutboxPayload:   skipColumnarTenant,
	InboxDedup:      skipColumnarTenant,
	RetiredDedup:    skipColumnarTenant,
	ControlState:    skipColumnarTenant,
	DatabaseId:      skipColumnarTenant,
	TenantStats:     skipColumnarTenant,
	JobProgress:     skipColumnarTenant,
	TenantJob:       skipColumnarTenant,
	TableJobLease:   skipColumnarTenant,
	ActiveDmlJob:    skipColumnarTenant,
	JobData:         skipColumnarTenant,
	RowCell:         skipColumnarTenant,
	StampSigningKey: skipColumnarTenant,
	EventEntry:      skipColumnarTenant,
	EventMeta:       skipColumnarTenant,
})
