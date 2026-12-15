package sysview

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The views of the Schedules list the Schedules by namespace and then by
// name. system.schedules reads the definitions alone: a Schedule has the
// settings of the deliveries of a global Queue, which the view shows as
// system.queues shows them, with no max_inflight_per_tenant.

// eachSchedule calls fn with the name of the namespace, the name, and the
// definition of each Schedule of the catalog of c, by namespace and then by
// name. The definition is shared, so fn does not change it.
func eachSchedule(c *Context, fn func(schema, name string, s *catalog.Schedule) error) error {
	return eachNamespace(c, func(schema string, ns catalog.ObjectID) error {
		return c.names().Names(ns, func(name string, target catalog.NameTarget) error {
			if target.Kind != catalog.KindSchedule {
				return nil
			}
			d, found, err := c.Catalog.Descriptor(target.ID)
			if err != nil {
				return err
			}
			s, ok := d.(*catalog.Schedule)
			if !found || !ok {
				return fmt.Errorf("the name of the schedule %d names no definition of a schedule", target.ID)
			}
			return fn(schema, name, s)
		})
	})
}

// readSchedules reads system.schedules: each Schedule, with its settings.
// It reads the catalog alone.
func readSchedules(c *Context, yield func(row systemviews.SchedulesRow[types.Value]) error) error {
	return eachSchedule(c, func(schema, name string, s *catalog.Schedule) error {
		v, err := deliverySettings{
			id: s.ID, maxInflight: s.MaxInflight,
			ackWait: s.AckWaitMicros, retryDelayMin: s.RetryDelayMinMicros, retryDelayMax: s.RetryDelayMaxMicros,
			maxDeliver: s.MaxDeliver, maxDefer: s.MaxDefer,
			hasDeadLetterMaxAge: s.HasDeadLetterMaxAge, deadLetterMaxAge: s.DeadLetterMaxAge,
			hasDeadLetterMaxSize: s.HasDeadLetterMaxSize, deadLetterMaxSize: s.DeadLetterMaxSize,
		}.values()
		if err != nil {
			return err
		}
		return yield(systemviews.SchedulesRow[types.Value]{
			SchemaName:             types.StringValue(schema),
			ScheduleName:           types.StringValue(name),
			Cron:                   types.StringValue(s.Cron),
			TimeZone:               types.StringValue(s.TimeZone),
			MaxSizeBytes:           types.Uint64Value(s.MaxSizeBytes),
			MaxInflight:            v.MaxInflight,
			AckWait:                v.AckWait,
			MaxDeliver:             v.MaxDeliver,
			MaxDefer:               v.MaxDefer,
			RetryDelayMin:          v.RetryDelayMin,
			RetryDelayMax:          v.RetryDelayMax,
			DeadLetterMaxAge:       v.DeadLetterMaxAge,
			DeadLetterMaxSizeBytes: v.DeadLetterMaxSize,
		})
	})
}
