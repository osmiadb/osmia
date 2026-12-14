package sysview

import (
	"fmt"
	"math"
	"uuid"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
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
// events with no tenant. system.inflight reads the tenant of the Query in
// the mode 1, the events with no tenant in the mode 2, and the events of
// every shard in the mode 3. The number of the workers is the state of the
// node, which the Server of the context gives. No Consumer is paused: the
// views show each as 'ACTIVE'. A Consumer receives every event of its
// Stream: the column filter of system.consumers is '#', the pattern that
// matches every event.

// The values of the column state of the views of the Consumers.
const (
	consumerActive       = "ACTIVE"
	inflightDelivered    = "INFLIGHT"
	inflightRetryWaiting = "RETRY_WAITING"
	// filterEveryEvent is the value of the column filter.
	filterEveryEvent = "#"
)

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

// readConsumers reads system.consumers: each Consumer, with its settings.
// It reads the catalog alone.
func readConsumers(c *Context, yield func(row systemviews.ConsumersRow[types.Value]) error) error {
	return eachConsumer(c, func(schema, name string, d *catalog.Consumer) error {
		ackWait, err := interval(d, "ack_wait", d.AckWaitMicros)
		if err != nil {
			return err
		}
		retryMin, err := interval(d, "retry_delay_min", d.RetryDelayMinMicros)
		if err != nil {
			return err
		}
		retryMax, err := interval(d, "retry_delay_max", d.RetryDelayMaxMicros)
		if err != nil {
			return err
		}
		row := systemviews.ConsumersRow[types.Value]{
			SchemaName:             types.StringValue(schema),
			ConsumerName:           types.StringValue(name),
			StreamSchema:           types.StringValue(d.StreamSchema),
			StreamName:             types.StringValue(d.StreamName),
			Filter:                 types.StringValue(filterEveryEvent),
			MaxInflightPerTenant:   types.Uint64Value(d.MaxInflightPerTenant),
			AckWait:                ackWait,
			MaxDeliver:             types.Uint64Value(d.MaxDeliver),
			RetryDelayMin:          retryMin,
			RetryDelayMax:          retryMax,
			DeadLetterMaxAge:       types.Null(),
			DeadLetterMaxSizeBytes: types.Null(),
		}
		if d.HasDeadLetterMaxAge {
			if row.DeadLetterMaxAge, err = interval(d, "dead_letter_max_age", d.DeadLetterMaxAge); err != nil {
				return err
			}
		}
		if d.HasDeadLetterMaxSize {
			row.DeadLetterMaxSizeBytes = types.Uint64Value(d.DeadLetterMaxSize)
		}
		return yield(row)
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
		var lag, blocked uint64
		oldest := int64(math.MaxInt64)
		err = access.ReadConsumerTenants(look, c.Acct, d, tenant.Key{}, func(ct access.ConsumerTenant) error {
			lag += ct.Stats.PendingCount()
			blocked += ct.Stats.BlockedKeyCount()
			if ct.Stats.PendingCount() > 0 {
				oldest = min(oldest, ct.Stats.OldestPendingAt())
			}
			return nil
		})
		if err != nil {
			return err
		}
		var workers uint64
		if c.Server.ConsumerWorkers != nil {
			workers = c.Server.ConsumerWorkers(d.ID)
		}
		row := systemviews.ConsumerStatsRow[types.Value]{
			SchemaName:             types.StringValue(schema),
			ConsumerName:           types.StringValue(name),
			StreamSchema:           types.StringValue(d.StreamSchema),
			StreamName:             types.StringValue(d.StreamName),
			State:                  types.StringValue(consumerActive),
			PausedAt:               types.Null(),
			WorkerCount:            types.Uint64Value(workers),
			LagCount:               types.Uint64Value(lag),
			InflightCount:          types.Uint64Value(t.InflightCount),
			OldestPendingAge:       types.Null(),
			BlockedOrderingKeys:    types.Uint64Value(blocked),
			DroppedUnconsumedCount: types.Uint64Value(t.DroppedUnconsumedCount),
			DeadLetterCount:        types.Uint64Value(t.DLQCount),
			DeadLetterSizeBytes:    types.Uint64Value(t.DLQBytes),
			DeadLetterDroppedCount: types.Uint64Value(t.DLQDroppedCount),
		}
		if lag > 0 {
			if row.OldestPendingAge, err = age(c, d, oldest); err != nil {
				return err
			}
		}
		return yield(row)
	})
}

// readConsumerTenants reads system.consumer_tenants: each tenant of each
// Consumer with events that the Consumer has not finished, with their
// counts. In the mode 1, it reads the tenant of the Query alone.
func readConsumerTenants(c *Context, yield func(row systemviews.ConsumerTenantsRow[types.Value]) error) error {
	var only tenant.Key
	if !c.all() {
		only = c.Tenant
	}
	return eachConsumer(c, func(schema, name string, d *catalog.Consumer) error {
		return access.ReadConsumerTenants(access.Look(c.Look), c.Acct, d, only, func(ct access.ConsumerTenant) error {
			id, ok := ct.Tenant.ID()
			if !ok {
				return nil
			}
			typeName, err := c.tenantTypeName(ct.Tenant.TypeID())
			if err != nil {
				return err
			}
			row := systemviews.ConsumerTenantsRow[types.Value]{
				SchemaName:          types.StringValue(schema),
				ConsumerName:        types.StringValue(name),
				TenantType:          types.StringValue(typeName),
				Tenant:              types.StringValue(id),
				LagCount:            types.Uint64Value(ct.Stats.PendingCount()),
				InflightCount:       types.Uint64Value(ct.Stats.InProcess()),
				OldestPendingAge:    types.Null(),
				BlockedOrderingKeys: types.Uint64Value(ct.Stats.BlockedKeyCount()),
				DeadLetterCount:     types.Uint64Value(ct.Stats.DLQCount),
				DeadLetterSizeBytes: types.Uint64Value(ct.Stats.DLQBytes),
			}
			if ct.Stats.PendingCount() > 0 {
				if row.OldestPendingAge, err = age(c, d, ct.Stats.OldestPendingAt()); err != nil {
					return err
				}
			}
			return yield(row)
		})
	})
}

// readInflight reads system.inflight: each event of each Consumer in
// process, of each tenant with such events,
// in the order of the event IDs within a tenant. It reads the tenant of the
// Query in the mode 1, the events with no tenant in the mode 2, and every
// event of every shard in the mode 3.
func readInflight(c *Context, yield func(row systemviews.InflightRow[types.Value]) error) error {
	look := access.Look(c.Look)
	if c.all() {
		look = everyShard(c)
	}
	return eachConsumer(c, func(schema, name string, d *catalog.Consumer) error {
		return access.ReadConsumerTenants(look, c.Acct, d, c.Tenant, func(ct access.ConsumerTenant) error {
			if ct.Stats.InProcess() == 0 || c.Mode == catalog.ModeNoTenant && ct.Tenant.HasTenant() {
				return nil
			}
			return access.ReadInflight(look, c.Acct, d.ID, ct.Tenant, func(e access.InflightEvent) error {
				f := e.Inflight
				delivered, err := timestamp(d, f.DeliveredAt)
				if err != nil {
					return err
				}
				deadline, err := timestamp(d, f.DueAt)
				if err != nil {
					return err
				}
				state := inflightDelivered
				if !f.Delivering() {
					state = inflightRetryWaiting
				}
				orderingKey := types.Null()
				if f.Event.HasOrderingKey {
					orderingKey = types.StringValue(f.Event.OrderingKey)
				}
				return yield(systemviews.InflightRow[types.Value]{
					SchemaName:    types.StringValue(schema),
					ConsumerName:  types.StringValue(name),
					EventId:       types.UUIDValue(uuid.UUID(e.EventID)),
					Seq:           types.Uint64Value(f.Event.Seq),
					Tenant:        tenantValue(e.Tenant),
					OrderingKey:   orderingKey,
					DeliverCount:  types.Uint64Value(f.DeliverCount),
					DeliveredAt:   delivered,
					AckDeadlineAt: deadline,
					State:         types.StringValue(state),
				})
			})
		})
	})
}

// tenantValue returns the tenant ID of kt as a STRING, or NULL for no
// tenant.
func tenantValue(kt keyspace.Tenant) types.Value {
	if id, ok := kt.ID(); ok {
		return types.StringValue(id)
	}
	return types.Null()
}

// interval returns micros, the setting what of the Consumer d, as an
// INTERVAL.
func interval(d *catalog.Consumer, what string, micros int64) (types.Value, error) {
	v, ok := timeval.IntervalFromMicros(micros)
	if !ok {
		return types.Value{}, fmt.Errorf("the consumer %d has a %s of %d microseconds, outside the range of INTERVAL", d.ID, what, micros)
	}
	return types.IntervalValue(v), nil
}

// timestamp returns at, a time of an event of the Consumer d in
// microseconds since the Unix epoch, as a TIMESTAMP.
func timestamp(d *catalog.Consumer, at int64) (types.Value, error) {
	v, ok := timeval.TimestampFromMicros(at)
	if !ok {
		return types.Value{}, fmt.Errorf("an event of the consumer %d has the time %d microseconds, outside the range of TIMESTAMP", d.ID, at)
	}
	return types.TimestampValue(v), nil
}

// age returns the age at the time of the statement of an event of the
// Consumer d that became visible at at, in microseconds, as an INTERVAL.
func age(c *Context, d *catalog.Consumer, at int64) (types.Value, error) {
	return interval(d, "pending event age", max(0, c.Now.UnixMicro()-at))
}
