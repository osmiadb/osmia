package sysview

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The views of the Streams list the Streams by namespace and then by name.
// system.streams reads the definitions alone. Each shard that holds events
// of a Stream keeps its counts: the Global Shard the counts of the events
// with no tenant, and each Tenant Shard the counts of the events of its
// tenants. system.stream_stats sums the counts of every shard, which it
// reads through SystemLookup, and its utilization_pct is the use of the
// shard that is closest to max_size, which bounds one shard. The keys of
// the oldest events of the tenants on each shard name the tenants that have
// events, so system.stream_tenants reads one key for each tenant, and not
// for each event. It skips the events with no tenant.
//
// The counts of a shard keep the visible and the scheduled events apart.
// event_count, size_bytes, and utilization_pct count both, because both
// take room in the Stream. Only a visible event can be delivered, so
// unmatched_count and oldest_unmatched_age count the visible events alone,
// and scheduled_event_count and next_scheduled_at the scheduled ones.
//
// The counts of a 'WORKQUEUE' Stream also count its visible events that no
// Consumer took, and keep the oldest of them for each tenant. A 'LIMITS'
// Stream keeps each event for its limits, so no event counts as unmatched.
// No Schedule exists: the columns of cron have the values of a Stream with
// no cron.

// The values of the columns of the views of the Streams.
const (
	retentionLimits    = "LIMITS"
	retentionWorkQueue = "WORKQUEUE"
	onFullReject       = "REJECT"
	onFullDropOldest   = "DROP_OLDEST"
	// noCronTimeZone is the cron_time_zone of a Stream with no cron.
	noCronTimeZone = "UTC"
)

// eachStream calls fn with the name of the namespace, the name, and the
// definition of each Stream of the catalog of c, by namespace and then by
// name. The definition is shared, so fn does not change it.
func eachStream(c *Context, fn func(schema, name string, s *catalog.Stream) error) error {
	return eachNamespace(c, func(schema string, ns catalog.ObjectID) error {
		return c.names().Names(ns, func(name string, target catalog.NameTarget) error {
			if target.Kind != catalog.KindStream {
				return nil
			}
			d, found, err := c.Catalog.Descriptor(target.ID)
			if err != nil {
				return err
			}
			s, ok := d.(*catalog.Stream)
			if !found || !ok {
				return fmt.Errorf("the name of the stream %d names no definition of a stream", target.ID)
			}
			return fn(schema, name, s)
		})
	})
}

// everyShard returns the reader of the keys of the events of the Streams on
// every shard that holds them, through SystemLookup, or on the state of the
// statement alone when c has no SystemLookup.
func everyShard(c *Context) access.Look {
	if c.SystemLookup == nil {
		return access.Look(c.Look)
	}
	return func(lower, upper []byte, fn func(key, value []byte) error) error {
		return c.SystemLookup(nil, lower, upper, fn)
	}
}

// readStreams reads system.streams: each Stream, with its settings. It
// reads the catalog alone.
func readStreams(c *Context, yield func(row systemviews.StreamsRow[types.Value]) error) error {
	return eachStream(c, func(schema, name string, s *catalog.Stream) error {
		row := systemviews.StreamsRow[types.Value]{
			SchemaName:            types.StringValue(schema),
			StreamName:            types.StringValue(name),
			Retention:             types.StringValue(retention(s)),
			MaxAge:                types.Null(),
			MaxSizeBytes:          types.Null(),
			MaxSizePerTenantBytes: types.Null(),
			OnFull:                types.StringValue(onFull(s)),
			Cron:                  types.Null(),
			CronTimeZone:          types.StringValue(noCronTimeZone),
			CronNextAt:            types.Null(),
			CronBlockedReason:     types.Null(),
			CronLastScheduledAt:   types.Null(),
			CronSkippedCount:      types.Uint64Value(0),
		}
		if s.HasMaxAge {
			age, ok := timeval.IntervalFromMicros(s.MaxAgeMicros)
			if !ok {
				return fmt.Errorf("the stream %d has a max_age of %d microseconds, outside the range of INTERVAL", s.ID, s.MaxAgeMicros)
			}
			row.MaxAge = types.IntervalValue(age)
		}
		if s.HasMaxSize {
			row.MaxSizeBytes = types.Uint64Value(s.MaxSizeBytes)
		}
		if s.HasMaxSizePerTenant {
			row.MaxSizePerTenantBytes = types.Uint64Value(s.MaxSizePerTenantBytes)
		}
		return yield(row)
	})
}

// readStreamStats reads system.stream_stats: each Stream, with the sums of
// the counts of its events on every shard.
func readStreamStats(c *Context, yield func(row systemviews.StreamStatsRow[types.Value]) error) error {
	look := everyShard(c)
	return eachStream(c, func(schema, name string, s *catalog.Stream) error {
		t, err := access.ReadStreamTotals(look, c.Acct, s.ID)
		if err != nil {
			return err
		}
		row := systemviews.StreamStatsRow[types.Value]{
			SchemaName:          types.StringValue(schema),
			StreamName:          types.StringValue(name),
			EventCount:          types.Uint64Value(t.EventCount),
			SizeBytes:           types.Uint64Value(t.SizeBytes),
			UtilizationPct:      types.Null(),
			UnmatchedCount:      types.Uint64Value(0),
			OldestUnmatchedAge:  types.Null(),
			ScheduledEventCount: types.Uint64Value(t.ScheduledCount),
			NextScheduledAt:     types.Null(),
		}
		if t.HasNextScheduled {
			if row.NextScheduledAt, err = nextScheduledAt(s, t.NextScheduledAt); err != nil {
				return err
			}
		}
		if s.HasMaxSize {
			row.UtilizationPct = utilization(t.MaxShardBytes, s.MaxSizeBytes)
		}
		if row.UnmatchedCount, row.OldestUnmatchedAge, err = unmatched(c, s, t.UnmatchedCount, t.HasOldestUnmatched, t.OldestUnmatchedAt); err != nil {
			return err
		}
		return yield(row)
	})
}

// readStreamTenants reads system.stream_tenants: each tenant with events in
// each Stream, with their counts. In the mode 1, it reads the events of the
// tenant of the Query alone.
func readStreamTenants(c *Context, yield func(row systemviews.StreamTenantsRow[types.Value]) error) error {
	var only tenant.Key
	if !c.all() {
		only = c.Tenant
	}
	return eachStream(c, func(schema, name string, s *catalog.Stream) error {
		return access.ReadTenantStreamStats(access.Look(c.Look), c.Acct, s.ID, only, func(st access.TenantStreamStats) error {
			if !st.HasTenant {
				return nil
			}
			typeName, err := c.tenantTypeName(st.TenantTypeID)
			if err != nil {
				return err
			}
			row := systemviews.StreamTenantsRow[types.Value]{
				SchemaName:          types.StringValue(schema),
				StreamName:          types.StringValue(name),
				TenantType:          types.StringValue(typeName),
				Tenant:              types.StringValue(st.Tenant),
				EventCount:          types.Uint64Value(st.EventCount),
				SizeBytes:           types.Uint64Value(st.SizeBytes),
				UtilizationPct:      types.Null(),
				UnmatchedCount:      types.Uint64Value(0),
				OldestUnmatchedAge:  types.Null(),
				ScheduledEventCount: types.Uint64Value(st.ScheduledCount),
				NextScheduledAt:     types.Null(),
			}
			if st.ScheduledCount > 0 {
				if row.NextScheduledAt, err = nextScheduledAt(s, st.NextScheduledAt); err != nil {
					return err
				}
			}
			if s.HasMaxSizePerTenant {
				row.UtilizationPct = utilization(st.SizeBytes, s.MaxSizePerTenantBytes)
			}
			if row.UnmatchedCount, row.OldestUnmatchedAge, err = unmatched(c, s, st.UnmatchedCount, st.UnmatchedCount > 0, st.OldestUnmatchedAt); err != nil {
				return err
			}
			return yield(row)
		})
	})
}

// retention returns the retention of s as the views show it.
func retention(s *catalog.Stream) string {
	if s.Retention == catalog.RetentionWorkQueue {
		return retentionWorkQueue
	}
	return retentionLimits
}

// onFull returns the on_full of s as the views show it.
func onFull(s *catalog.Stream) string {
	if s.OnFull == catalog.OnFullDropOldest {
		return onFullDropOldest
	}
	return onFullReject
}

// utilization returns used bytes of the limit of limit bytes, in percent.
func utilization(used, limit uint64) types.Value {
	return types.Float64Value(float64(used) / float64(limit) * 100)
}

// nextScheduledAt returns the visible_at at, in microseconds, of the next
// scheduled event of the Stream s as a TIMESTAMP.
func nextScheduledAt(s *catalog.Stream, at int64) (types.Value, error) {
	ts, ok := timeval.TimestampFromMicros(at)
	if !ok {
		return types.Value{}, fmt.Errorf("the next scheduled event of the stream %d becomes visible at %d microseconds, outside the range of TIMESTAMP", s.ID, at)
	}
	return types.TimestampValue(ts), nil
}

// unmatched returns n, the number of the visible events of the Stream s
// that no Consumer took, and the age at the time of the statement of the
// oldest of them, whose visible_at is oldest when has is true. No event of
// a 'LIMITS' Stream counts.
func unmatched(c *Context, s *catalog.Stream, n uint64, has bool, oldest int64) (types.Value, types.Value, error) {
	if s.Retention != catalog.RetentionWorkQueue || n == 0 || !has {
		return types.Uint64Value(0), types.Null(), nil
	}
	age, ok := timeval.IntervalFromMicros(max(0, c.Now.UnixMicro()-oldest))
	if !ok {
		return types.Value{}, types.Value{}, fmt.Errorf("the oldest event of the stream %d is %d microseconds old, outside the range of INTERVAL", s.ID, c.Now.UnixMicro()-oldest)
	}
	return types.Uint64Value(n), types.IntervalValue(age), nil
}
