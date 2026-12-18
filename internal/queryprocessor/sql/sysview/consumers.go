package sysview

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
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
// Consumer or the Queue id, which paused says is paused at the time at, in
// microseconds since the Unix epoch.
func pauseState(id catalog.ObjectID, paused bool, at int64) (state, pausedAt types.Value, err error) {
	if !paused {
		return types.StringValue(consumerActive), types.Null(), nil
	}
	ts, ok := timeval.TimestampFromMicros(at)
	if !ok {
		return types.Value{}, types.Value{}, fmt.Errorf("the object %d was paused at %d microseconds, outside the range of TIMESTAMP", id, at)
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

// deliverySettings are the settings of the deliveries of a Consumer or a
// Queue id, each time in microseconds. A limit that it does not have has
// its has field false, and max_inflight_per_tenant or max_inflight is 0
// when it does not have it.
type deliverySettings struct {
	id                                    catalog.ObjectID
	maxInflightPerTenant, maxInflight     uint64
	ackWait, retryDelayMin, retryDelayMax int64
	maxDeliver, maxDefer                  uint64
	hasDeadLetterMaxAge                   bool
	deadLetterMaxAge                      int64
	hasDeadLetterMaxSize                  bool
	deadLetterMaxSize                     uint64
	hasDeadLetterMaxSizePerTenant         bool
	deadLetterMaxSizePerTenant            uint64
}

// deliveryValues are the settings of the deliveries as the views show them.
type deliveryValues struct {
	MaxInflightPerTenant, MaxInflight, AckWait, MaxDeliver, MaxDefer  types.Value
	RetryDelayMin, RetryDelayMax, DeadLetterMaxAge, DeadLetterMaxSize types.Value
	DeadLetterMaxSizePerTenant                                        types.Value
}

// values returns the settings of s as the views show them.
func (s deliverySettings) values() (deliveryValues, error) {
	v := deliveryValues{
		MaxInflightPerTenant: optionalCount(s.maxInflightPerTenant),
		MaxInflight:          optionalCount(s.maxInflight),
		MaxDeliver:           types.Uint64Value(s.maxDeliver),
		MaxDefer:             types.Uint64Value(s.maxDefer),
		DeadLetterMaxAge:     types.Null(),
		DeadLetterMaxSize:    types.Null(),

		DeadLetterMaxSizePerTenant: types.Null(),
	}
	var err error
	if v.AckWait, err = interval(s.id, "ack_wait", s.ackWait); err != nil {
		return deliveryValues{}, err
	}
	if v.RetryDelayMin, err = interval(s.id, "retry_delay_min", s.retryDelayMin); err != nil {
		return deliveryValues{}, err
	}
	if v.RetryDelayMax, err = interval(s.id, "retry_delay_max", s.retryDelayMax); err != nil {
		return deliveryValues{}, err
	}
	if s.hasDeadLetterMaxAge {
		if v.DeadLetterMaxAge, err = interval(s.id, "dead_letter_max_age", s.deadLetterMaxAge); err != nil {
			return deliveryValues{}, err
		}
	}
	if s.hasDeadLetterMaxSize {
		v.DeadLetterMaxSize = types.Uint64Value(s.deadLetterMaxSize)
	}
	if s.hasDeadLetterMaxSizePerTenant {
		v.DeadLetterMaxSizePerTenant = types.Uint64Value(s.deadLetterMaxSizePerTenant)
	}
	return v, nil
}

// optionalCount returns n as a UINT64, or NULL when n is 0: the object does
// not have the setting.
func optionalCount(n uint64) types.Value {
	if n == 0 {
		return types.Null()
	}
	return types.Uint64Value(n)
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
	return interval(id, "pending event age", max(0, int64(ids.EpochMicrosOf(c.Now)-d.oldestPendingAt)))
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
		v, err := deliverySettings{
			id: d.ID, maxInflightPerTenant: d.MaxInflightPerTenant, maxInflight: d.MaxInflight,
			ackWait: d.AckWaitMicros, retryDelayMin: d.RetryDelayMinMicros, retryDelayMax: d.RetryDelayMaxMicros,
			maxDeliver: d.MaxDeliver, maxDefer: d.MaxDefer,
			hasDeadLetterMaxAge: d.HasDeadLetterMaxAge, deadLetterMaxAge: d.DeadLetterMaxAge,
			hasDeadLetterMaxSize: d.HasDeadLetterMaxSize, deadLetterMaxSize: d.DeadLetterMaxSize,
			hasDeadLetterMaxSizePerTenant: d.HasDeadLetterMaxSizePerTenant, deadLetterMaxSizePerTenant: d.DeadLetterMaxSizePerTenant,
		}.values()
		if err != nil {
			return err
		}
		return yield(systemviews.ConsumersRow[types.Value]{
			SchemaName:             types.StringValue(schema),
			ConsumerName:           types.StringValue(name),
			StreamSchema:           types.StringValue(d.StreamSchema),
			StreamName:             types.StringValue(d.StreamName),
			MaxInflightPerTenant:   v.MaxInflightPerTenant,
			MaxInflight:            v.MaxInflight,
			AckWait:                v.AckWait,
			MaxDeliver:             v.MaxDeliver,
			MaxDefer:               v.MaxDefer,
			RetryDelayMin:          v.RetryDelayMin,
			RetryDelayMax:          v.RetryDelayMax,
			DeadLetterMaxAge:       v.DeadLetterMaxAge,
			DeadLetterMaxSizeBytes: v.DeadLetterMaxSize,

			DeadLetterMaxSizePerTenantBytes: v.DeadLetterMaxSizePerTenant,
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
		state, pausedAt, err := pauseState(d.ID, d.Paused, d.PausedAtMicros)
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
		})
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
		return access.ReadConsumerTenants(access.Look(c.Look), c.Acct, d.ID, d.Stream, only, func(ct access.ConsumerTenant) error {
			id, ok := ct.Tenant.ID()
			if !ok {
				return nil
			}
			typeName, err := c.tenantTypeName(uint64(ct.Tenant.TypeID()))
			if err != nil {
				return err
			}
			var counts deliveryCounts
			counts.add(ct.Stats)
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
				DeadLetterCount:         types.Uint64Value(ct.Stats.DLQCount),
				DeadLetterSizeBytes:     types.Uint64Value(ct.Stats.DLQBytes),
				DeadLetterHeldBytes:     types.Uint64Value(ct.Stats.HeldBytes()),
			})
		})
	})
}

// interval returns micros, the setting what of the Consumer or the Queue
// id, as an INTERVAL.
func interval(id catalog.ObjectID, what string, micros int64) (types.Value, error) {
	v, ok := timeval.IntervalFromMicros(micros)
	if !ok {
		return types.Value{}, fmt.Errorf("the object %d has a %s of %d microseconds, outside the range of INTERVAL", id, what, micros)
	}
	return types.IntervalValue(v), nil
}
