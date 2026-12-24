package sysview

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The views of the Queues list the Queues by namespace and then by name. A
// Queue is its own Stream and its own Consumer: the shards keep the counts
// of its events under its ID as they keep the counts of the events of a
// Stream, and the counts of their deliveries under its ID as they keep the
// counts of a Consumer. So the columns of the events that it keeps have the
// meaning of the columns of system.stream_stats and
// system.stream_tenants, and the columns of the deliveries and of the DLQ
// the meaning of the columns of system.consumer_stats and
// system.consumer_tenants. system.queues reads the definitions alone.
// system.queue_stats sums the counts of every shard, which it reads through
// SystemLookup. system.queue_tenants reads the tenant of the Query in the
// mode 1, and every tenant in the mode 3, which access.ReadQueueTenants
// finds: the tenants with events that the Queue keeps, visible or
// scheduled, and the tenants whose events it holds. The state and the
// paused time of a Queue are in its definition.

// eachQueue calls fn with the name of the namespace, the name, and the
// definition of each Queue of the catalog of c, by namespace and then by
// name. The definition is shared, so fn does not change it.
func eachQueue(c *Context, fn func(schema, name string, q *catalog.Queue) error) error {
	return eachNamespace(c, func(schema string, ns catalog.ObjectID) error {
		return c.names().Names(ns, func(name string, target catalog.NameTarget) error {
			if target.Kind != catalog.KindQueue {
				return nil
			}
			d, found, err := c.Catalog.Descriptor(target.ID)
			if err != nil {
				return err
			}
			q, ok := d.(*catalog.Queue)
			if !found || !ok {
				return fmt.Errorf("the name of the queue %d names no definition of a queue", target.ID)
			}
			return fn(schema, name, q)
		})
	})
}

// readQueues reads system.queues: each Queue, with its settings. It reads
// the catalog alone.
func readQueues(c *Context, yield func(row systemviews.QueuesRow[types.Value]) error) error {
	return eachQueue(c, func(schema, name string, q *catalog.Queue) error {
		scope, tenantType, tenantColumn, err := eventScope(q.ID, &q.Schema)
		if err != nil {
			return err
		}
		v, err := deliveryValuesOf(q.ID, q.DeliveryPolicy, q.TenantDeliveryLimits)
		if err != nil {
			return err
		}
		completedMaxAge, err := interval(q.ID, "completed_max_age", q.EffectiveCompletedMaxAge())
		if err != nil {
			return err
		}
		row := systemviews.QueuesRow[types.Value]{
			SchemaName:                      types.StringValue(schema),
			QueueName:                       types.StringValue(name),
			Scope:                           scope,
			TenantType:                      tenantType,
			TenantKeyColumn:                 tenantColumn,
			MaxSizeBytes:                    types.Null(),
			MaxSizePerTenantBytes:           types.Null(),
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
			CompletedMaxSizeBytes:           types.Uint64Value(q.EffectiveCompletedMaxSize()),
		}
		if size, has := q.MaxSize.Get(); has {
			row.MaxSizeBytes = types.Uint64Value(size)
		}
		if size, has := q.MaxSizePerTenant.Get(); has {
			row.MaxSizePerTenantBytes = types.Uint64Value(size)
		}
		return yield(row)
	})
}

// readQueueStats reads system.queue_stats: each Queue, with the number of
// its workers, and the sums of the counts of its events and of their
// deliveries on every shard.
func readQueueStats(c *Context, yield func(row systemviews.QueueStatsRow[types.Value]) error) error {
	look := everyShard(c)
	return eachQueue(c, func(schema, name string, q *catalog.Queue) error {
		events, err := access.ReadStreamTotals(look, c.Acct, q.ID)
		if err != nil {
			return err
		}
		t, err := access.ReadConsumerTotals(look, c.Acct, q.ID)
		if err != nil {
			return err
		}
		var counts deliveryCounts
		err = access.ReadConsumerTenants(look, c.Acct, q.ID, q.ID, tenant.Key{}, func(ct access.ConsumerTenant) error {
			counts.add(ct.Stats)
			return nil
		})
		if err != nil {
			return err
		}
		oldest, err := counts.oldestPendingAge(c, q.ID)
		if err != nil {
			return err
		}
		next, err := nextScheduledAt(q.ID, events.NextScheduledAt)
		if err != nil {
			return err
		}
		state, pausedAt, err := pauseState(q.ID, q.PausedAt)
		if err != nil {
			return err
		}
		return yield(systemviews.QueueStatsRow[types.Value]{
			SchemaName:              types.StringValue(schema),
			QueueName:               types.StringValue(name),
			Scope:                   types.StringValue(scopeOf(&q.Schema)),
			State:                   state,
			PausedAt:                pausedAt,
			WorkerCount:             types.Uint64Value(workers(c, q.ID)),
			PendingCount:            types.Uint64Value(counts.pending),
			InflightCount:           types.Uint64Value(counts.inflight()),
			DeliveringCount:         types.Uint64Value(counts.delivering),
			RetryWaitingCount:       types.Uint64Value(counts.retryWaiting),
			DeferredCount:           types.Uint64Value(counts.deferred),
			SizeBytes:               types.Uint64Value(events.SizeBytes),
			UtilizationPct:          utilization(events.MaxShardBytes, q.MaxSize),
			OldestPendingAge:        oldest,
			BlockedOrderingKeyCount: types.Uint64Value(counts.blocked),
			ScheduledEventCount:     types.Uint64Value(events.ScheduledCount),
			NextScheduledAt:         next,
			DeadLetterCount:         types.Uint64Value(t.DLQCount),
			DeadLetterSizeBytes:     types.Uint64Value(t.DLQBytes),
			DeadLetterHeldBytes:     types.Uint64Value(t.HeldBytes),
			DeadLetterDroppedCount:  types.Uint64Value(t.DLQDroppedCount),
			CompletedCount:          types.Uint64Value(t.CompletedCount),
			CompletedSizeBytes:      types.Uint64Value(t.CompletedSizeBytes),
		})
	})
}

// readQueueTenants reads system.queue_tenants: each tenant with events or
// kept completed_event records in each Queue, with the counts of its events
// and of their deliveries. In the mode 1, it reads the tenant of the Query alone.
func readQueueTenants(c *Context, yield func(row systemviews.QueueTenantsRow[types.Value]) error) error {
	var only tenant.Key
	if !c.all() {
		only = c.Tenant
	}
	look := access.Look(c.Look)
	emit := func(schema, name string, q *catalog.Queue, kt keyspace.Tenant, events access.TenantStreamStats, delivery consumerkey.ConsumerTenantStats, comp consumerkey.CompletedCounts) error {
		tid, ok := kt.ID()
		if !ok {
			return nil
		}
		typeName, err := c.tenantTypeName(kt.TypeID())
		if err != nil {
			return err
		}
		var counts deliveryCounts
		counts.add(delivery)
		oldest, err := counts.oldestPendingAge(c, q.ID)
		if err != nil {
			return err
		}
		next, err := nextScheduledAt(q.ID, events.NextScheduledAt)
		if err != nil {
			return err
		}
		return yield(systemviews.QueueTenantsRow[types.Value]{
			SchemaName:              types.StringValue(schema),
			QueueName:               types.StringValue(name),
			TenantType:              types.StringValue(typeName),
			Tenant:                  types.StringValue(tid),
			PendingCount:            types.Uint64Value(counts.pending),
			InflightCount:           types.Uint64Value(counts.inflight()),
			DeliveringCount:         types.Uint64Value(counts.delivering),
			RetryWaitingCount:       types.Uint64Value(counts.retryWaiting),
			DeferredCount:           types.Uint64Value(counts.deferred),
			SizeBytes:               types.Uint64Value(events.SizeBytes),
			UtilizationPct:          utilization(events.SizeBytes, q.MaxSizePerTenant),
			OldestPendingAge:        oldest,
			BlockedOrderingKeyCount: types.Uint64Value(counts.blocked),
			ScheduledEventCount:     types.Uint64Value(events.ScheduledCount),
			NextScheduledAt:         next,
			DeadLetterCount:         types.Uint64Value(delivery.DLQCount),
			DeadLetterSizeBytes:     types.Uint64Value(delivery.DLQBytes),
			DeadLetterHeldBytes:     types.Uint64Value(delivery.HeldBytes()),
			CompletedCount:          types.Uint64Value(comp.Count),
			CompletedSizeBytes:      types.Uint64Value(comp.SizeBytes),
		})
	}
	return eachQueue(c, func(schema, name string, q *catalog.Queue) error {
		if !c.all() && (!q.Schema.HasTenant() || q.Schema.TenantTypeID() != only.TypeID()) {
			return nil
		}
		emitted := false
		var seen map[string]bool
		if c.all() {
			seen = make(map[string]bool)
		}
		err := access.ReadQueueTenants(look, c.Acct, q.ID, only, func(qt access.QueueTenant) error {
			kt, ok := qt.Events.Tenant.Get()
			if !ok {
				return nil
			}
			if seen != nil {
				part, err := streamkey.EncodeStreamTenantPart(kt)
				if err != nil {
					return err
				}
				seen[string(part)] = true
			}
			comp, err := access.ReadCompletedCounts(look, c.Acct, q.ID, kt)
			if err != nil {
				return err
			}
			emitted = true
			return emit(schema, name, q, kt, qt.Events, qt.Delivery, comp)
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
			comp, err := access.ReadCompletedCounts(look, c.Acct, q.ID, kt)
			if err != nil || comp.Count == 0 {
				return err
			}
			return emit(schema, name, q, kt, access.TenantStreamStats{}, consumerkey.ConsumerTenantStats{}, comp)
		}
		return access.ForEachCompletedTenant(look, c.Acct, q.ID, seen, func(kt keyspace.Tenant, comp consumerkey.CompletedCounts) error {
			return emit(schema, name, q, kt, access.TenantStreamStats{}, consumerkey.ConsumerTenantStats{}, comp)
		})
	})
}
