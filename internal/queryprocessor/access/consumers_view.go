package access

import (
	"bytes"
	"errors"
	"math"
	"math/bits"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/opt"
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
	// DLQCount is the number of the events in the DLQ, and DLQBytes the sum
	// of their sizes. HeldBytes is the sum of the bytes that the limits of
	// the DLQ count on each shard (keyspace.ConsumerShardMeta.HeldBytes),
	// math.MaxUint64 when it does not fit.
	DLQCount, DLQBytes, HeldBytes uint64
	// DroppedUnconsumedCount and DLQDroppedCount count the events that the
	// limits of the Stream and of the DLQ removed, and RedrivenCount the
	// events that REDRIVE moved back from the DLQ.
	DroppedUnconsumedCount, DLQDroppedCount, RedrivenCount uint64
	// CompletedCount is the number of 0x02 completed_event records kept on
	// the shards, and CompletedSizeBytes is the sum of their 0x02 key and
	// value sizes.
	CompletedCount, CompletedSizeBytes uint64
}

// ReadConsumerTotals reads with look the counts of the Consumer id on the
// shards that look reads. Each shard has its own key of the counts of the
// Consumer, so look passes one for each shard where the Consumer has state.
// It also reads the shard-level 0x26 completed_event counts key (0x00).
// It passes each key through acct.
func ReadConsumerTotals(look Look, acct *account.Statement, id catalog.ObjectID) (ConsumerTotals, error) {
	var t ConsumerTotals
	key := consumerkey.ConsumerShardMetaKey(id)
	err := look(key, append(bytes.Clone(key), 0), func(k, v []byte) error {
		if err := pass(acct, len(k)+len(v)); err != nil {
			return err
		}
		m, err := consumerkey.DecodeConsumerShardMeta(v)
		if err != nil {
			return err
		}
		t.DLQCount += m.ShardDLQCount
		t.DLQBytes += m.ShardDLQBytes
		if held, carry := bits.Add64(t.HeldBytes, m.HeldBytes(), 0); carry == 0 {
			t.HeldBytes = held
		} else {
			t.HeldBytes = math.MaxUint64
		}
		t.DroppedUnconsumedCount += m.DroppedUnconsumedCount
		t.DLQDroppedCount += m.DLQDroppedCount
		t.RedrivenCount += m.RedrivenCount
		return nil
	})
	if err != nil {
		return ConsumerTotals{}, err
	}
	ckey := consumerkey.CompletedShardCountsKey(id)
	err = look(ckey, append(bytes.Clone(ckey), 0), func(k, v []byte) error {
		if err := pass(acct, len(k)+len(v)); err != nil {
			return err
		}
		c, err := consumerkey.DecodeCompletedCounts(v)
		if err != nil {
			return err
		}
		t.CompletedCount += c.Count
		t.CompletedSizeBytes += c.SizeBytes
		return nil
	})
	return t, err
}

var errNextCompletedTenant = errors.New("advance to next completed tenant")

// ReadCompletedCounts reads with look the 0x26 completed_event counts (0x01)
// of object id for tenant kt, returning zero counts when absent.
func ReadCompletedCounts(look Look, acct *account.Statement, id catalog.ObjectID, kt keyspace.Tenant) (consumerkey.CompletedCounts, error) {
	key, err := consumerkey.CompletedCountsKey(id, kt)
	if err != nil {
		// A tenant ID that a key cannot hold has no completed records.
		return consumerkey.CompletedCounts{}, nil
	}
	var counts consumerkey.CompletedCounts
	err = look(key, append(bytes.Clone(key), 0), func(k, v []byte) error {
		if err := pass(acct, len(k)+len(v)); err != nil {
			return err
		}
		c, err := consumerkey.DecodeCompletedCounts(v)
		if err != nil {
			return err
		}
		counts = c
		return nil
	})
	return counts, err
}

// ForEachCompletedTenant calls fn once for each tenant with 0x26
// completed_event records for object id whose encoded tenant part is not set
// in skip. It skips shard-local NoTenant keys by stopping before the NoTenant
// marker and jumps across each tenant's span so it does not scan 0x02/0x03.
func ForEachCompletedTenant(look Look, acct *account.Statement, id catalog.ObjectID, skip map[string]bool, fn func(keyspace.Tenant, consumerkey.CompletedCounts) error) error {
	pos := consumerkey.CompletedEventGroupSpan(id).Start
	end := bytes.TrimSuffix(consumerkey.CompletedShardCountsKey(id), []byte{0x00})
	for bytes.Compare(pos, end) < 0 {
		var (
			found  bool
			kt     keyspace.Tenant
			counts consumerkey.CompletedCounts
			has01  bool
		)
		err := look(pos, end, func(k, v []byte) error {
			if err := pass(acct, len(k)+len(v)); err != nil {
				return err
			}
			_, decodedTenant, _, err := consumerkey.DecodeCompletedEventPrefix(k)
			if err != nil {
				return err
			}
			if !decodedTenant.HasTenant() {
				return errNextCompletedTenant
			}
			found, kt = true, decodedTenant
			if _, _, err := consumerkey.DecodeCompletedCountsKey(k); err == nil {
				c, err := consumerkey.DecodeCompletedCounts(v)
				if err != nil {
					return err
				}
				counts, has01 = c, true
			}
			return errNextCompletedTenant
		})
		if err != nil && !errors.Is(err, errNextCompletedTenant) {
			return err
		}
		if !found {
			return nil
		}
		span, err := consumerkey.CompletedEventSpan(id, kt.Scope())
		if err != nil {
			return err
		}
		pos = span.End
		part, err := streamkey.EncodeStreamTenantPart(kt)
		if err != nil {
			return err
		}
		if skip[string(part)] {
			continue
		}
		if !has01 {
			counts, err = ReadCompletedCounts(look, acct, id, kt)
			if err != nil {
				return err
			}
		}
		if counts.Count == 0 {
			continue
		}
		if err := fn(kt, counts); err != nil {
			return err
		}
	}
	return nil
}

// ConsumerTenant is the counts of one Consumer for one tenant, or for the
// events with no tenant.
type ConsumerTenant struct {
	// Tenant is the tenant, which has no tenant ID for the events with no
	// tenant.
	Tenant keyspace.Tenant
	Stats  consumerkey.ConsumerTenantStats
}

// ReadConsumerTenants calls fn with the counts of the Consumer consumer of
// the Stream stream for each tenant that has events that the Consumer has
// not finished: waiting, in process, or in the DLQ. A Queue is its own
// Stream and its own Consumer, so both IDs of a Queue are its ID. It reads
// them with look: of the tenant tn alone, or of every tenant and of the
// events with no tenant for the zero ID. It passes each key through acct,
// when it is not nil.
func ReadConsumerTenants(look Look, acct *account.Statement, consumer, stream catalog.ObjectID, tn tenant.Key, fn func(ConsumerTenant) error) error {
	return eachTenant(look, acct, consumer, stream, tn, func(kt keyspace.Tenant) error {
		return consumerTenant(look, acct, consumer, kt, fn)
	})
}

// eachTenant calls fn with the tenant tn, or, for the zero ID, with each
// tenant that has live events in the Stream stream or whose positions the
// Consumer consumer holds, once each, and with the events with no tenant
// when they have such events.
func eachTenant(look Look, acct *account.Statement, consumer, stream catalog.ObjectID, tn tenant.Key, fn func(kt keyspace.Tenant) error) error {
	if s, ok := tn.Get(); ok {
		return fn(keyspace.ForTenant(tn.TypeID(), s))
	}
	owners := streamkey.StreamShardMinPosSpan(stream)
	return look(owners.Start, owners.End, func(k, v []byte) error {
		if err := pass(acct, len(k)+len(v)); err != nil {
			return err
		}
		_, _, owner, err := streamkey.DecodeStreamShardMinPosKey(k)
		if err != nil {
			return err
		}
		kt, err := streamkey.DecodeStreamTenantPart(v)
		if err != nil {
			return err
		}
		if consumerID, ok := owner.Consumer(); ok {
			if consumerID != consumer {
				return nil
			}
			// A tenant with live events has a key of its own, which
			// names it.
			live, err := hasKey(look, acct, func() ([]byte, error) { return streamkey.StreamTenantStatsKey(stream, kt) })
			if err != nil || live {
				return err
			}
		}
		return fn(kt)
	})
}

// consumerTenant calls fn with the counts of the Consumer id for the tenant
// kt, when the Consumer has events of the tenant that it has not finished.
func consumerTenant(look Look, acct *account.Statement, id catalog.ObjectID, kt keyspace.Tenant, fn func(ConsumerTenant) error) error {
	stats, err := readConsumerTenantStats(look, acct, id, kt)
	if err != nil || stats.PendingCount()+stats.InProcess()+stats.DLQCount == 0 {
		return err
	}
	return fn(ConsumerTenant{Tenant: kt, Stats: stats})
}

// readConsumerTenantStats reads with look the counts of the Consumer id for
// the tenant kt, which are zero when the shard has no key of them.
func readConsumerTenantStats(look Look, acct *account.Statement, id catalog.ObjectID, kt keyspace.Tenant) (consumerkey.ConsumerTenantStats, error) {
	key, err := consumerkey.ConsumerTenantStatsKey(id, kt)
	if err != nil {
		// A tenant ID that a key cannot hold has no events.
		return consumerkey.ConsumerTenantStats{}, nil
	}
	var stats consumerkey.ConsumerTenantStats
	err = look(key, append(bytes.Clone(key), 0), func(k, v []byte) error {
		if err := pass(acct, len(k)+len(v)); err != nil {
			return err
		}
		s, err := consumerkey.DecodeConsumerTenantStats(v)
		if err != nil {
			return err
		}
		stats = s
		return nil
	})
	return stats, err
}

// QueueTenant is what a shard holds of one tenant of a Queue, or of its
// events with no tenant: the counts of its events that the Queue keeps,
// and the counts of their deliveries.
type QueueTenant struct {
	Tenant   keyspace.Tenant
	Events   TenantStreamStats
	Delivery consumerkey.ConsumerTenantStats
}

// ReadQueueTenants calls fn with what look reads of each tenant of the
// Queue id that has events: kept, visible or scheduled, or in its DLQ. It
// reads the tenant tn alone, or every tenant and the events with no tenant
// for the zero ID. A Queue is its own Stream and its own Consumer, so the
// keys of the lowest positions of the Queue name both the tenants with
// kept events and the tenants whose events the Queue holds. It passes each
// key through acct, when it is not nil.
func ReadQueueTenants(look Look, acct *account.Statement, id catalog.ObjectID, tn tenant.Key, fn func(QueueTenant) error) error {
	return eachTenant(look, acct, id, id, tn, func(kt keyspace.Tenant) error {
		return queueTenant(look, acct, id, kt, fn)
	})
}

// queueTenant calls fn with what look reads of the tenant kt of the Queue
// id, when the tenant has events that the Queue keeps or holds.
func queueTenant(look Look, acct *account.Statement, id catalog.ObjectID, kt keyspace.Tenant, fn func(QueueTenant) error) error {
	events, _, err := readTenantStreamStats(look, acct, id, kt)
	if err != nil {
		return err
	}
	delivery, err := readConsumerTenantStats(look, acct, id, kt)
	if err != nil || events.EventCount+delivery.PendingCount()+delivery.InProcess()+delivery.DLQCount == 0 {
		return err
	}
	if _, has := kt.ID(); has {
		events.Tenant = opt.Some(kt)
	}
	return fn(QueueTenant{Tenant: kt, Events: events, Delivery: delivery})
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

// pass passes size bytes through acct, or through nothing when acct is nil,
// as the metrics of the node read the state of a shard outside any
// statement.
func pass(acct *account.Statement, size int) error {
	if acct == nil {
		return nil
	}
	return acct.Pass(size)
}
