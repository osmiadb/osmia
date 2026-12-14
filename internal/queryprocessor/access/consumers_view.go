package access

import (
	"bytes"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The state of a Consumer on a shard has one key of the counts of the
// shard, and one key of the counts of each tenant. A tenant with events
// that the Consumer has not finished has live events in the Stream, or
// events whose bytes the Consumer holds: the events in its DLQ, and the
// events that came back from it. The keys of the lowest positions of the
// owners of positions of the Stream name both kinds of tenants: a key of the
// tenant for its live events, and a key of the Consumer for the events that
// it holds. So the views of the Consumers find the tenants of a Consumer by
// those keys, one or two for each tenant, and not for each event.

// ConsumerTotals is what the shards hold of the state of one Consumer: the
// sums of the counts of each shard.
type ConsumerTotals struct {
	// InflightCount is the number of the events in process: in delivery,
	// waiting for a redelivery, or deferred.
	InflightCount uint64
	// DLQCount is the number of the events in the DLQ, and DLQBytes the sum
	// of their sizes.
	DLQCount, DLQBytes uint64
	// DroppedUnconsumedCount and DLQDroppedCount count the events that the
	// limits of the Stream and of the DLQ removed, and RedrivenCount the
	// events that REDRIVE moved back from the DLQ.
	DroppedUnconsumedCount, DLQDroppedCount, RedrivenCount uint64
}

// ReadConsumerTotals reads with look the counts of the Consumer id on the
// shards that look reads. Each shard has its own key of the counts of the
// Consumer, so look passes one for each shard where the Consumer has state.
// It passes each key through acct.
func ReadConsumerTotals(look Look, acct *account.Statement, id catalog.ObjectID) (ConsumerTotals, error) {
	var t ConsumerTotals
	key := keyspace.ConsumerShardMetaKey(uint64(id))
	err := look(key, append(bytes.Clone(key), 0), func(k, v []byte) error {
		if err := pass(acct, len(k)+len(v)); err != nil {
			return err
		}
		m, err := keyspace.DecodeConsumerShardMeta(v)
		if err != nil {
			return err
		}
		t.InflightCount += m.ShardInProcessCount
		t.DLQCount += m.ShardDLQCount
		t.DLQBytes += m.ShardDLQBytes
		t.DroppedUnconsumedCount += m.DroppedUnconsumedCount
		t.DLQDroppedCount += m.DLQDroppedCount
		t.RedrivenCount += m.RedrivenCount
		return nil
	})
	return t, err
}

// ConsumerTenant is the counts of one Consumer for one tenant, or for the
// events with no tenant.
type ConsumerTenant struct {
	// Tenant is the tenant, which has no tenant ID for the events with no
	// tenant.
	Tenant keyspace.Tenant
	Stats  keyspace.ConsumerTenantStats
}

// ReadConsumerTenants calls fn with the counts of the Consumer c for each
// tenant that has events that the Consumer has not finished: waiting, in
// process, or in the DLQ. It reads them with look: of the tenant tn alone,
// or of every tenant and of the events with no tenant for the zero ID. It
// passes each key through acct, when it is not nil.
func ReadConsumerTenants(look Look, acct *account.Statement, c *catalog.Consumer, tn tenant.Key, fn func(ConsumerTenant) error) error {
	id, stream := uint64(c.ID), uint64(c.Stream)
	if s, ok := tn.Get(); ok {
		return consumerTenant(look, acct, id, keyspace.ForTenant(tn.TypeID(), s), fn)
	}
	owners := keyspace.StreamShardMinPosSpan(stream)
	return look(owners.Start, owners.End, func(k, v []byte) error {
		if err := pass(acct, len(k)+len(v)); err != nil {
			return err
		}
		_, _, owner, err := keyspace.DecodeStreamShardMinPosKey(k)
		if err != nil {
			return err
		}
		kt, err := keyspace.DecodeStreamTenantPart(v)
		if err != nil {
			return err
		}
		if consumerID, ok := owner.Consumer(); ok {
			if consumerID != id {
				return nil
			}
			// A tenant with live events has a key of its own, which
			// reads its counts.
			live, err := hasKey(look, acct, func() ([]byte, error) { return keyspace.StreamTenantStatsKey(stream, kt) })
			if err != nil || live {
				return err
			}
		}
		return consumerTenant(look, acct, id, kt, fn)
	})
}

// consumerTenant calls fn with the counts of the Consumer id for the tenant
// kt, when the Consumer has events of the tenant that it has not finished.
func consumerTenant(look Look, acct *account.Statement, id uint64, kt keyspace.Tenant, fn func(ConsumerTenant) error) error {
	key, err := keyspace.ConsumerTenantStatsKey(id, kt)
	if err != nil {
		// A tenant ID that a key cannot hold has no events.
		return nil
	}
	var stats *keyspace.ConsumerTenantStats
	err = look(key, append(bytes.Clone(key), 0), func(k, v []byte) error {
		if err := pass(acct, len(k)+len(v)); err != nil {
			return err
		}
		s, err := keyspace.DecodeConsumerTenantStats(v)
		if err != nil {
			return err
		}
		stats = &s
		return nil
	})
	if err != nil || stats == nil || stats.PendingCount()+stats.InProcess()+stats.DLQCount == 0 {
		return err
	}
	return fn(ConsumerTenant{Tenant: kt, Stats: *stats})
}

// hasKey reports whether look finds the key that key returns. A key that
// cannot be built is not found.
func hasKey(look Look, acct *account.Statement, key func() ([]byte, error)) (bool, error) {
	k, err := key()
	if err != nil {
		return false, nil
	}
	found := false
	err = look(k, append(bytes.Clone(k), 0), func(key, value []byte) error {
		found = true
		return pass(acct, len(key)+len(value))
	})
	return found, err
}

// InflightEvent is an event in process of a Consumer: in delivery, waiting
// for a redelivery, or deferred.
type InflightEvent struct {
	Tenant   keyspace.Tenant
	EventID  [16]byte
	Inflight keyspace.ConsumerInflight
}

// ReadInflight calls fn with each event of the tenant kt in process of the
// Consumer id, in the order of the event IDs in each band of its events, as
// look reads them. It passes each key through acct, when it is not nil.
func ReadInflight(look Look, acct *account.Statement, id catalog.ObjectID, kt keyspace.Tenant, fn func(InflightEvent) error) error {
	for _, b := range []keyspace.ConsumerBand{keyspace.BandInStream, keyspace.BandOutOfStream} {
		span, err := keyspace.ConsumerInflightSpan(uint64(id), kt, b)
		if err != nil {
			// A tenant ID that a key cannot hold has no events.
			return nil
		}
		err = look(span.Start, span.End, func(k, v []byte) error {
			if err := pass(acct, len(k)+len(v)); err != nil {
				return err
			}
			_, _, _, eventID, err := keyspace.DecodeConsumerInflightKey(k)
			if err != nil {
				return err
			}
			f, err := keyspace.DecodeConsumerInflight(v)
			if err != nil {
				return err
			}
			return fn(InflightEvent{Tenant: kt, EventID: eventID, Inflight: f})
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// pass passes size bytes through acct, or through nothing when acct is nil,
// as the metrics of the node read the state of a shard outside any
// statement.
func pass(acct *account.Statement, size int) error {
	if acct == nil {
		return nil
	}
	return acct.Pass(size)
}
