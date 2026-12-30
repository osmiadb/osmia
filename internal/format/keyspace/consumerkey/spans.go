package consumerkey

import (
	"math"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
)

// consumerSpan returns the range of the keys of the Consumer and the tenant
// with mark after their prefix.
func consumerSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, mark byte) (keyspace.Span, error) {
	key, err := consumerKey(consumerID, tenant, mark)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(key), nil
}

// ConsumerTenantKeys gives the keys and the ranges of the state of a
// Consumer for one tenant. It encodes the prefix of the tenant once, so a
// caller that needs several of them does not encode the tenant for each.
type ConsumerTenantKeys struct {
	prefix []byte
}

// NewConsumerTenantKeys returns the ConsumerTenantKeys of the Consumer and
// the tenant. It fails when the tenant ID has the byte that ends a tenant ID
// in a key.
func NewConsumerTenantKeys(consumerID ids.ObjectID, tenant keyspace.Tenant) (ConsumerTenantKeys, error) {
	prefix, err := ConsumerStatePrefix(consumerID, tenant)
	if err != nil {
		return ConsumerTenantKeys{}, err
	}
	return ConsumerTenantKeys{prefix: prefix}, nil
}

func (k ConsumerTenantKeys) key(mark byte) []byte { return keyenc.MarkKey(k.prefix, mark) }
func (k ConsumerTenantKeys) span(mark byte) keyspace.Span {
	return keyenc.MarkSpan(k.prefix, mark, mark+1)
}

// StatsKey returns the key of the counts of the tenant
// (ConsumerTenantStatsKey).
func (k ConsumerTenantKeys) StatsKey() []byte { return k.key(consumerTenantStatsMark) }

// StateSpan returns the range of the keys of the state of the tenant
// (ConsumerTenantStateSpan).
func (k ConsumerTenantKeys) StateSpan() keyspace.Span {
	return keyenc.MarkSpan(k.prefix, consumerTenantStatsMark, ConsumerTenantEndMark)
}

// PendingSpan, ActiveSpan, StateDueSpan, and BySeqSpan return the ranges of
// the keys of the band b of the events that wait for a delivery, of the
// events in process, of the events in process by state, and of the events
// that are not settled by sequence number.
func (k ConsumerTenantKeys) PendingSpan(b ConsumerBand) keyspace.Span {
	return k.span(b.first() + bandPending)
}
func (k ConsumerTenantKeys) ActiveSpan(b ConsumerBand) keyspace.Span {
	return k.span(b.first() + bandActive)
}
func (k ConsumerTenantKeys) StateDueSpan(b ConsumerBand) keyspace.Span {
	return k.span(b.first() + bandStateDue)
}
func (k ConsumerTenantKeys) BySeqSpan(b ConsumerBand) keyspace.Span {
	return k.span(b.first() + bandBySeq)
}

// DLQSpan returns the range of the keys of the events in the DLQ
// (ConsumerDLQSpan).
func (k ConsumerTenantKeys) DLQSpan() keyspace.Span { return k.span(consumerDLQMark) }

// HeldPosSpan returns the range of the keys of the positions that h holds
// (ConsumerHeldPosSpan).
func (k ConsumerTenantKeys) HeldPosSpan(h ConsumerHolder) (keyspace.Span, error) {
	mark, err := h.mark()
	if err != nil {
		return keyspace.Span{}, err
	}
	return k.span(mark), nil
}

// ConsumerTenantStateSpan returns the range of the keys of the state of the
// Consumer for the tenant: all the keys of the tenant, without the keys of
// the state of the shard that the prefix of no tenant also has.
func ConsumerTenantStateSpan(consumerID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	k, err := NewConsumerTenantKeys(consumerID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	return k.StateSpan(), nil
}

// ConsumerTenantEndMark is the byte after the prefix of a tenant at the end
// of ConsumerTenantStateSpan: the keys of the state of a tenant have a lower
// byte there, and the keys of the state of the shard after them have it or
// a higher one.
const ConsumerTenantEndMark = consumerDLQAgeMark

// ConsumerTransientSpan returns the range of the keys of the state of the
// Consumer for the tenant that a SEEK replaces: the band in the Stream. The
// DLQ and the band out of the Stream are not in it.
func ConsumerTransientSpan(consumerID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	prefix, err := ConsumerStatePrefix(consumerID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.MarkSpan(prefix, consumerInStreamMark, consumerDLQMark), nil
}

// ConsumerShardTailSpan returns the range of the keys of the state of the
// shard that come after the keys of every tenant of the Consumer: the keys
// of the oldest events of the DLQs of the tenants, and of the tenants whose
// SEEK gives events in later entries.
func ConsumerShardTailSpan(consumerID ids.ObjectID) keyspace.Span {
	start := consumerShardKey(consumerID, consumerDLQAgeMark)
	return keyspace.Span{Start: start, End: keyenc.PrefixSpan(start[:len(start)-1]).End}
}

// ConsumerDLQAgeSpan returns the range of the keys of the oldest events in
// the DLQ of the tenants of the Consumer.
func ConsumerDLQAgeSpan(consumerID ids.ObjectID) keyspace.Span {
	return keyenc.PrefixSpan(consumerShardKey(consumerID, consumerDLQAgeMark))
}

// ConsumerSeekSpan returns the range of the keys of the tenants of the
// Consumer whose SEEK gives events in later entries.
func ConsumerSeekSpan(consumerID ids.ObjectID) keyspace.Span {
	return keyenc.PrefixSpan(consumerShardKey(consumerID, consumerSeekMark))
}

// ConsumerWaitDueSpan returns the range of the keys of the earliest waiting
// events of the tenants of the Consumer.
func ConsumerWaitDueSpan(consumerID ids.ObjectID) keyspace.Span {
	return keyenc.PrefixSpan(consumerShardKey(consumerID, consumerWaitDueMark))
}

// ConsumerWaitDueAfterSpan returns the part of ConsumerWaitDueSpan(consumerID)
// whose due times are strictly after at. For at == math.MaxInt64 it returns an
// empty span because at + 1 would wrap to math.MinInt64 and cover the whole
// index. Otherwise Start omits the tenant suffix instead of encoding
// keyspace.NoTenant(), because the no-tenant marker sorts after every real
// tenant type ID and would skip real-tenant keys at at + 1.
func ConsumerWaitDueAfterSpan(consumerID ids.ObjectID, at ids.EpochMicros) keyspace.Span {
	span := ConsumerWaitDueSpan(consumerID)
	if at == math.MaxInt64 {
		return keyspace.Span{Start: span.End, End: span.End}
	}
	start := keyenc.AppendInt64Of(consumerShardKey(consumerID, consumerWaitDueMark), at+1)
	return keyspace.Span{Start: start, End: span.End}
}

// ConsumerPendingSpan returns the range of the keys of the events of the
// tenant that wait for a delivery by the Consumer in the band b.
func ConsumerPendingSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, b.first()+bandPending)
}

// ConsumerInflightSpan returns the range of the keys of the events of the
// tenant in process in the band b.
func ConsumerInflightSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, b.first()+bandActive)
}

// ConsumerStateDueSpan returns the range of the keys of the events of the
// tenant in process in the band b by state.
func ConsumerStateDueSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, b.first()+bandStateDue)
}

// ConsumerStateDueStateSpan returns the range of the keys of the events of the
// tenant in process in the band b in the state state, by the time of their
// next change.
func ConsumerStateDueStateSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, state ConsumerDeliveryState) (keyspace.Span, error) {
	key, err := consumerKey(consumerID, tenant, b.first()+bandStateDue)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(append(key, byte(state))), nil
}

// ConsumerOrderingSpan returns the range of the keys of the ordering keys of
// the tenant that events in process in the band b hold.
func ConsumerOrderingSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, b.first()+bandOrdLock)
}

// ConsumerUnsettledSpan returns the range of the keys of the events of the
// tenant that are not settled in the band b, by sequence number.
func ConsumerUnsettledSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, b.first()+bandBySeq)
}

// ConsumerUnsettledByOrdSpan returns the range of the keys of the events of
// the tenant with the ordering key orderingKey that are not settled in the
// band b.
func ConsumerUnsettledByOrdSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, b ConsumerBand, orderingKey string) (keyspace.Span, error) {
	key, err := consumerKey(consumerID, tenant, b.first()+bandByOrd)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(keyenc.AppendString(key, orderingKey)), nil
}

// ConsumerDLQSpan returns the range of the keys of the events of the tenant
// in the DLQ of the Consumer.
func ConsumerDLQSpan(consumerID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, consumerDLQMark)
}

// ConsumerDLQByIDSpan returns the range of the keys of the events of the
// tenant in the DLQ of the Consumer, by event ID.
func ConsumerDLQByIDSpan(consumerID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, consumerDLQByIDMark)
}

// ConsumerDLQByOrdSpan returns the range of the keys of the events of the
// tenant with the ordering key orderingKey in the DLQ of the Consumer.
func ConsumerDLQByOrdSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, orderingKey string) (keyspace.Span, error) {
	key, err := consumerKey(consumerID, tenant, consumerDLQByOrdMark)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(keyenc.AppendString(key, orderingKey)), nil
}

// ConsumerHeldPosSpan returns the range of the keys of the positions that
// the events of the tenant that h names hold for the Consumer.
func ConsumerHeldPosSpan(consumerID ids.ObjectID, tenant keyspace.Tenant, h ConsumerHolder) (keyspace.Span, error) {
	k, err := NewConsumerTenantKeys(consumerID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	return k.HeldPosSpan(h)
}

// ConsumerSeekSkipSpan returns the range of the keys of the events of the
// tenant that the last SEEK of the Consumer does not give.
func ConsumerSeekSkipSpan(consumerID ids.ObjectID, tenant keyspace.Tenant) (keyspace.Span, error) {
	return consumerSpan(consumerID, tenant, consumerSeekSkipMark)
}
