package sysview

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The views of the Consumers list the Consumers by namespace and then by
// name. system.consumers reads the definitions alone. Each shard keeps the
// counts of a Consumer on the shard and for each of its tenants.
// system.consumer_stats sums the counts of every shard, which it reads
// through SystemLookup, and the counts of each tenant, which it finds as
// access.ReadConsumerTenants does. system.consumer_tenants reads the tenant
// of the Query in the mode 1, and every tenant in the mode 3, and skips the
// events with no tenant. The number of the workers is the state of the
// node, which the Server of the context gives. The state and the paused
// time of a Consumer are in its definition.
//
// The views of the Consumers and of the Queues take the counts of the events
// in process in each state from the same counts of the tenants, and give
// inflight_count as their sum, so that inflight_count is always
// delivering_count + retry_waiting_count + deferred_count.

// The values of the column state of a Consumer or a Queue: consumerActive
// when it is not paused, and consumerPaused when it is.
const (
	consumerActive = "ACTIVE"
	consumerPaused = "PAUSED"
)

// pauseState returns the values of the columns state and paused_at of the
// Consumer or the Queue id, paused at at when present.
func pauseState(id catalog.ObjectID, at opt.Val[ids.EpochMicros]) (state, pausedAt types.Value, err error) {
	micros, paused := at.Get()
	if !paused {
		return types.StringValue(consumerActive), types.Null(), nil
	}
	ts, ok := timeval.TimestampFromMicros(int64(micros))
	if !ok {
		return types.Value{}, types.Value{}, fmt.Errorf("the object %d was paused at %d microseconds, outside the range of TIMESTAMP", id, micros)
	}
	return types.StringValue(consumerPaused), types.TimestampValue(ts), nil
}

// eachConsumer calls fn with the name of the namespace, the name, and the
// definition of each Consumer of the catalog of c, by namespace and then by
// name. The definition is shared, so fn does not change it.
func eachConsumer(c *Context, fn func(schema, name string, d *catalog.Consumer) error) error {
	return eachNamespace(c, func(schema string, ns catalog.ObjectID) error {
		return c.names().Names(ns, func(name string, target catalog.NameTarget) error {
			if target.Kind != catalog.KindConsumer {
				return nil
			}
			d, found, err := c.Catalog.Descriptor(target.ID)
			if err != nil {
				return err
			}
			def, ok := d.(*catalog.Consumer)
			if !found || !ok {
				return fmt.Errorf("the name of the consumer %d names no definition of a consumer", target.ID)
			}
			return fn(schema, name, def)
		})
	})
}

// deliveryValues are the settings of the deliveries as the views show them.
type deliveryValues struct {
	MaxInflightPerTenant, MaxInflight, AckWait, MaxDeliver, MaxDefer  types.Value
	RetryDelayMin, RetryDelayMax, DeadLetterMaxAge, DeadLetterMaxSize types.Value
	DeadLetterMaxSizePerTenant                                        types.Value
}

// deliveryValuesOf returns the settings p and the limits for one tenant l
// of the deliveries of the object id as the views show them. A setting that
// the object does not have is NULL.
func deliveryValuesOf(id catalog.ObjectID, p catalog.DeliveryPolicy, l catalog.TenantDeliveryLimits) (deliveryValues, error) {
	v := deliveryValues{
		MaxInflightPerTenant:       optionalCount(l.MaxInflightPerTenant),
		MaxInflight:                optionalCount(p.MaxInflight),
		MaxDeliver:                 types.Uint64Value(p.MaxDeliver),
		MaxDefer:                   types.Uint64Value(p.MaxDefer),
		DeadLetterMaxAge:           types.Null(),
		DeadLetterMaxSize:          optionalCount(p.DeadLetterMaxSize),
		DeadLetterMaxSizePerTenant: optionalCount(l.DeadLetterMaxSizePerTenant),
	}
	var err error
	if v.AckWait, err = interval(id, "ack_wait", p.AckWait); err != nil {
		return deliveryValues{}, err
	}
	if v.RetryDelayMin, err = interval(id, "retry_delay_min", p.RetryDelayMin); err != nil {
		return deliveryValues{}, err
	}
	if v.RetryDelayMax, err = interval(id, "retry_delay_max", p.RetryDelayMax); err != nil {
		return deliveryValues{}, err
	}
	if age, ok := p.DeadLetterMaxAge.Get(); ok {
		if v.DeadLetterMaxAge, err = interval(id, "dead_letter_max_age", age); err != nil {
			return deliveryValues{}, err
		}
	}
	return v, nil
}

// optionalCount returns the value of n as a UINT64, or NULL when n holds
// none: the object does not have the setting.
func optionalCount(n opt.Val[uint64]) types.Value {
	if v, ok := n.Get(); ok {
		return types.Uint64Value(v)
	}
	return types.Null()
}

// deliveryCounts are the counts of the deliveries of a Consumer or a Queue:
// of one tenant, or the sums of its tenants.
type deliveryCounts struct {
	pending, delivering, retryWaiting, deferred, blocked uint64
	// oldestPendingAt is the time at which the oldest event that waits for a
	// delivery began to wait, in microseconds, when pending is more than 0.
	oldestPendingAt ids.EpochMicros
}

// add adds the counts s of a tenant to d.
func (d *deliveryCounts) add(s consumerkey.ConsumerTenantStats) {
	if n := s.PendingCount(); n > 0 {
		if d.pending == 0 || s.OldestPendingAt() < d.oldestPendingAt {
			d.oldestPendingAt = s.OldestPendingAt()
		}
		d.pending += n
	}
	d.delivering += s.Of(consumerkey.StateDelivering)
	d.retryWaiting += s.Of(consumerkey.StateRetryWaiting)
	d.deferred += s.Of(consumerkey.StateDeferred)
	d.blocked += s.BlockedKeyCount()
}

// inflight returns the number of the events in process: the sum of the
// events in each state of the process.
func (d deliveryCounts) inflight() uint64 { return d.delivering + d.retryWaiting + d.deferred }

// oldestPendingAge returns how long the oldest event that waits for a
// delivery of the Consumer or the Queue id has waited at the time of the
// statement, or NULL when no event waits.
func (d deliveryCounts) oldestPendingAge(c *Context, id catalog.ObjectID) (types.Value, error) {
	if d.pending == 0 {
		return types.Null(), nil
	}
	return interval(id, "pending event age", ids.DurationMicros(max(0, int64(ids.EpochMicrosOf(c.Now)-d.oldestPendingAt))))
}

// workers returns the number of the Consume streams connected to the
// Consumer or the Queue id.
func workers(c *Context, id catalog.ObjectID) uint64 {
	if c.Server.ConsumerWorkers == nil {
		return 0
	}
	return c.Server.ConsumerWorkers(id)
}

// readConsumers reads system.consumers: each Consumer, with its settings.
// It reads the catalog alone.
func readConsumers(c *Context, yield func(row systemviews.ConsumersRow[types.Value]) error) error {
	return eachConsumer(c, func(schema, name string, d *catalog.Consumer) error {
		v, err := deliveryValuesOf(d.ID, d.DeliveryPolicy, d.TenantDeliveryLimits)
		if err != nil {
			return err
		}
		completedMaxAge, err := interval(d.ID, "completed_max_age", d.EffectiveCompletedMaxAge())
		if err != nil {
			return err
		}
		return yield(systemviews.ConsumersRow[types.Value]{
			SchemaName:                      types.StringValue(schema),
			ConsumerName:                    types.StringValue(name),
			StreamSchema:                    types.StringValue(d.StreamSchema),
			StreamName:                      types.StringValue(d.StreamName),
			MaxInflightPerTenant:            v.MaxInflightPerTenant,
			MaxInflight:                     v.MaxInflight,
			AckWait:                         v.AckWait,
			MaxDeliver:                      v.MaxDeliver,
			MaxDefer:                        v.MaxDefer,
			RetryDelayMin:                   v.RetryDelayMin,
			RetryDelayMax:                   v.RetryDelayMax,
			DeadLetterMaxAge:                v.DeadLetterMaxAge,
			DeadLetterMaxSizeBytes:          v.DeadLetterMaxSize,
			DeadLetterMaxSizePerTenantBytes: v.DeadLetterMaxSizePerTenant,
			CompletedMaxAge:                 completedMaxAge,
			CompletedMaxSizeBytes:           types.Uint64Value(d.EffectiveCompletedMaxSize()),
		})
	})
}

// readConsumerStats reads system.consumer_stats: each Consumer, with the
// number of its workers, and the sums of its counts on every shard.
func readConsumerStats(c *Context, yield func(row systemviews.ConsumerStatsRow[types.Value]) error) error {
	look := everyShard(c)
	return eachConsumer(c, func(schema, name string, d *catalog.Consumer) error {
		t, err := access.ReadConsumerTotals(look, c.Acct, d.ID)
		if err != nil {
			return err
		}
		var counts deliveryCounts
		err = access.ReadConsumerTenants(look, c.Acct, d.ID, d.Stream, tenant.Key{}, func(ct access.ConsumerTenant) error {
			counts.add(ct.Stats)
			return nil
		})
		if err != nil {
			return err
		}
		oldest, err := counts.oldestPendingAge(c, d.ID)
		if err != nil {
			return err
		}
		state, pausedAt, err := pauseState(d.ID, d.PausedAt)
		if err != nil {
			return err
		}
		return yield(systemviews.ConsumerStatsRow[types.Value]{
			SchemaName:              types.StringValue(schema),
			ConsumerName:            types.StringValue(name),
			StreamSchema:            types.StringValue(d.StreamSchema),
			StreamName:              types.StringValue(d.StreamName),
			State:                   state,
			PausedAt:                pausedAt,
			WorkerCount:             types.Uint64Value(workers(c, d.ID)),
			PendingCount:            types.Uint64Value(counts.pending),
			InflightCount:           types.Uint64Value(counts.inflight()),
			DeliveringCount:         types.Uint64Value(counts.delivering),
			RetryWaitingCount:       types.Uint64Value(counts.retryWaiting),
			DeferredCount:           types.Uint64Value(counts.deferred),
			OldestPendingAge:        oldest,
			BlockedOrderingKeyCount: types.Uint64Value(counts.blocked),
			DroppedUnconsumedCount:  types.Uint64Value(t.DroppedUnconsumedCount),
			DeadLetterCount:         types.Uint64Value(t.DLQCount),
			DeadLetterSizeBytes:     types.Uint64Value(t.DLQBytes),
			DeadLetterHeldBytes:     types.Uint64Value(t.HeldBytes),
			DeadLetterDroppedCount:  types.Uint64Value(t.DLQDroppedCount),
			CompletedCount:          types.Uint64Value(t.CompletedCount),
			CompletedSizeBytes:      types.Uint64Value(t.CompletedSizeBytes),
		})
	})
}

// readConsumerTenants reads system.consumer_tenants: each tenant of each
// Consumer with unfinished events or kept completed_event records, with their
// counts. In the mode 1, it reads the tenant of the Query alone.
func readConsumerTenants(c *Context, yield func(row systemviews.ConsumerTenantsRow[types.Value]) error) error {
	var only tenant.Key
	if !c.all() {
		only = c.Tenant
	}
	look := access.Look(c.Look)
	emit := func(schema, name string, d *catalog.Consumer, kt keyspace.Tenant, stats consumerkey.ConsumerTenantStats, comp consumerkey.CompletedCounts) error {
		id, ok := kt.ID()
		if !ok {
			return nil
		}
		typeName, err := c.tenantTypeName(kt.TypeID())
		if err != nil {
			return err
		}
		var counts deliveryCounts
		counts.add(stats)
		oldest, err := counts.oldestPendingAge(c, d.ID)
		if err != nil {
			return err
		}
		return yield(systemviews.ConsumerTenantsRow[types.Value]{
			SchemaName:              types.StringValue(schema),
			ConsumerName:            types.StringValue(name),
			TenantType:              types.StringValue(typeName),
			Tenant:                  types.StringValue(id),
			PendingCount:            types.Uint64Value(counts.pending),
			InflightCount:           types.Uint64Value(counts.inflight()),
			DeliveringCount:         types.Uint64Value(counts.delivering),
			RetryWaitingCount:       types.Uint64Value(counts.retryWaiting),
			DeferredCount:           types.Uint64Value(counts.deferred),
			OldestPendingAge:        oldest,
			BlockedOrderingKeyCount: types.Uint64Value(counts.blocked),
			DeadLetterCount:         types.Uint64Value(stats.DLQCount),
			DeadLetterSizeBytes:     types.Uint64Value(stats.DLQBytes),
			DeadLetterHeldBytes:     types.Uint64Value(stats.HeldBytes()),
			CompletedCount:          types.Uint64Value(comp.Count),
			CompletedSizeBytes:      types.Uint64Value(comp.SizeBytes),
		})
	}
	return eachConsumer(c, func(schema, name string, d *catalog.Consumer) error {
		if !c.all() {
			sd, found, err := c.Catalog.Descriptor(d.Stream)
			if err != nil {
				return err
			}
			stream, ok := sd.(*catalog.Stream)
			if !found || !ok {
				return fmt.Errorf("the stream %d of the consumer %d has no definition of a stream", d.Stream, d.ID)
			}
			if !stream.Schema.HasTenant() || stream.Schema.TenantTypeID() != only.TypeID() {
				return nil
			}
		}
		emitted := false
		var seen map[string]bool
		if c.all() {
			seen = make(map[string]bool)
		}
		err := access.ReadConsumerTenants(look, c.Acct, d.ID, d.Stream, only, func(ct access.ConsumerTenant) error {
			if !ct.Tenant.HasTenant() {
				return nil
			}
			if seen != nil {
				part, err := streamkey.EncodeStreamTenantPart(ct.Tenant)
				if err != nil {
					return err
				}
				seen[string(part)] = true
			}
			comp, err := access.ReadCompletedCounts(look, c.Acct, d.ID, ct.Tenant)
			if err != nil {
				return err
			}
			emitted = true
			return emit(schema, name, d, ct.Tenant, ct.Stats, comp)
		})
		if err != nil {
			return err
		}
		if !c.all() {
			if emitted {
				return nil
			}
			s, ok := only.Get()
			if !ok {
				return nil
			}
			kt := keyspace.ForTenant(only.TypeID(), s)
			comp, err := access.ReadCompletedCounts(look, c.Acct, d.ID, kt)
			if err != nil || comp.Count == 0 {
				return err
			}
			return emit(schema, name, d, kt, consumerkey.ConsumerTenantStats{}, comp)
		}
		return access.ForEachCompletedTenant(look, c.Acct, d.ID, seen, func(kt keyspace.Tenant, comp consumerkey.CompletedCounts) error {
			return emit(schema, name, d, kt, consumerkey.ConsumerTenantStats{}, comp)
		})
	})
}

// interval returns micros, the setting what of the Consumer or the Queue
// id, as an INTERVAL.
func interval(id catalog.ObjectID, what string, micros ids.DurationMicros) (types.Value, error) {
	v, ok := timeval.IntervalFromMicros(int64(micros))
	if !ok {
		return types.Value{}, fmt.Errorf("the object %d has a %s of %d microseconds, outside the range of INTERVAL", id, what, micros)
	}
	return types.IntervalValue(v), nil
}
