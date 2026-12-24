package sysview

import (
	"bytes"
	"fmt"

	"github.com/osmiadb/osmia/internal/cron"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The views of the Schedules list the Schedules by namespace and then by
// name. system.schedules reads the definitions alone: a Schedule has the
// settings of the deliveries of a global Queue, which the view shows as
// system.queues shows them, with no max_inflight_per_tenant.
// system.schedule_stats reads the state of the firing and the counts of the
// ticks, which the Global Shard holds, as system.queue_stats reads those of
// a global Queue.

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
		v, err := deliveryValuesOf(s.ID, s.DeliveryPolicy, catalog.TenantDeliveryLimits{})
		if err != nil {
			return err
		}
		completedMaxAge, err := interval(s.ID, "completed_max_age", s.EffectiveCompletedMaxAge())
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
			CompletedMaxAge:        completedMaxAge,
			CompletedMaxSizeBytes:  types.Uint64Value(s.EffectiveCompletedMaxSize()),
		})
	})
}

// readScheduleStats reads system.schedule_stats: each Schedule, with the
// state of its automatic firing on the Global Shard and the counts of its
// ticks. The next scheduled time comes from the rule of the Schedule and
// the state of its firing: the first time after its anchor, after the last
// RESUME BACKGROUND commit time, and after the last time that the firing
// counted. While the firing waits, that time is
// in the past. A paused Schedule has no next time and no wait.
func readScheduleStats(c *Context, yield func(row systemviews.ScheduleStatsRow[types.Value]) error) error {
	control, err := catalog.Get(c.controlState).ControlState()
	if err != nil {
		return err
	}
	look := everyShard(c)
	return eachSchedule(c, func(schema, name string, s *catalog.Schedule) error {
		events, err := access.ReadStreamTotals(look, c.Acct, s.ID)
		if err != nil {
			return err
		}
		t, err := access.ReadConsumerTotals(look, c.Acct, s.ID)
		if err != nil {
			return err
		}
		var counts deliveryCounts
		err = access.ReadConsumerTenants(look, c.Acct, s.ID, s.ID, tenant.Key{}, func(ct access.ConsumerTenant) error {
			counts.add(ct.Stats)
			return nil
		})
		if err != nil {
			return err
		}
		oldest, err := counts.oldestPendingAge(c, s.ID)
		if err != nil {
			return err
		}
		state, pausedAt, err := pauseState(s.ID, s.PausedAt)
		if err != nil {
			return err
		}
		st, err := readFiring(look, c, s.ID)
		if err != nil {
			return err
		}
		row := systemviews.ScheduleStatsRow[types.Value]{
			SchemaName:             types.StringValue(schema),
			ScheduleName:           types.StringValue(name),
			State:                  state,
			PausedAt:               pausedAt,
			NextAt:                 types.Null(),
			BlockedReason:          types.Null(),
			LastScheduledAt:        types.Null(),
			SkippedCount:           types.Uint64Value(st.SkippedMissedCount + st.SkippedStillRunningCount),
			LastSkipReason:         types.Null(),
			WorkerCount:            types.Uint64Value(workers(c, s.ID)),
			PendingCount:           types.Uint64Value(counts.pending),
			InflightCount:          types.Uint64Value(counts.inflight()),
			DeliveringCount:        types.Uint64Value(counts.delivering),
			RetryWaitingCount:      types.Uint64Value(counts.retryWaiting),
			DeferredCount:          types.Uint64Value(counts.deferred),
			SizeBytes:              types.Uint64Value(events.SizeBytes),
			UtilizationPct:         utilization(events.SizeBytes, opt.Some(s.MaxSizeBytes)),
			OldestPendingAge:       oldest,
			DeadLetterCount:        types.Uint64Value(t.DLQCount),
			DeadLetterSizeBytes:    types.Uint64Value(t.DLQBytes),
			DeadLetterDroppedCount: types.Uint64Value(t.DLQDroppedCount),
			CompletedCount:         types.Uint64Value(t.CompletedCount),
			CompletedSizeBytes:     types.Uint64Value(t.CompletedSizeBytes),
		}
		if st.HasLastScheduled {
			if row.LastScheduledAt, err = scheduleTime(s.ID, "last scheduled time", int64(st.LastScheduledMicros)); err != nil {
				return err
			}
		}
		switch st.LastSkipReason {
		case streamkey.SkipNone:
		case streamkey.SkipMissed:
			row.LastSkipReason = types.StringValue(skipMissed)
		case streamkey.SkipStillRunning:
			row.LastSkipReason = types.StringValue(skipStillRunning)
		}
		if s.PausedAt.IsSome() {
			return yield(row)
		}
		switch st.BlockedReason {
		case streamkey.BlockedNone:
		case streamkey.BlockedBufferFull:
			row.BlockedReason = types.StringValue(blockedBufferFull)
		case streamkey.BlockedDiskFull:
			row.BlockedReason = types.StringValue(blockedDiskFull)
		}
		rule, err := cron.Parse(s.Cron, s.TimeZone)
		if err != nil {
			return fmt.Errorf("the schedule %d has the cron expression %q in the time zone %q: %w", s.ID, s.Cron, s.TimeZone, err)
		}
		anchor, err := s.CommittedAnchor()
		if err != nil {
			return err
		}
		base := int64(anchor)
		if r, ok := control.ScheduleResumeMicros.Get(); ok {
			base = max(base, int64(r))
		}
		if st.HasLastScheduled {
			base = max(base, int64(st.LastScheduledMicros))
		}
		if next, ok := rule.Next(base); ok {
			if row.NextAt, err = scheduleTime(s.ID, "next scheduled time", next); err != nil {
				return err
			}
		}
		return yield(row)
	})
}

// The values of the columns blocked_reason and last_skip_reason of
// system.schedule_stats.
const (
	blockedBufferFull = "BUFFER_FULL"
	blockedDiskFull   = "DISK_FULL"
	skipMissed        = "MISSED"
	skipStillRunning  = "STILL_RUNNING"
)

// readFiring returns the state of the firing of the Schedule id, which the
// Global Shard holds, or the zero state when it has none.
func readFiring(look access.Look, c *Context, id catalog.ObjectID) (streamkey.ScheduleState, error) {
	var st streamkey.ScheduleState
	key := streamkey.ScheduleStateKey(id)
	err := look(key, append(bytes.Clone(key), 0), func(k, v []byte) error {
		if err := c.Acct.Pass(len(k) + len(v)); err != nil {
			return err
		}
		var err error
		st, err = streamkey.DecodeScheduleState(v)
		return err
	})
	return st, err
}

// scheduleTime returns the time micros of the Schedule id, which what names,
// as a TIMESTAMP.
func scheduleTime(id catalog.ObjectID, what string, micros int64) (types.Value, error) {
	ts, ok := timeval.TimestampFromMicros(micros)
	if !ok {
		return types.Value{}, fmt.Errorf("the %s of the schedule %d is %d microseconds, outside the range of TIMESTAMP", what, id, micros)
	}
	return types.TimestampValue(ts), nil
}
