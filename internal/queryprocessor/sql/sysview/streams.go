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
// take room in the Stream, and scheduled_event_count and next_scheduled_at
// the scheduled ones alone.
//
// No Schedule exists: the columns of cron have the values of a Stream with
// no cron.

// The values of the columns of the views of the Streams and the Queues.
const (
	onFullReject     = "REJECT"
	onFullDropOldest = "DROP_OLDEST"
	scopeTenant      = "TENANT"
	scopeGlobal      = "GLOBAL"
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
		scope, tenantType, tenantColumn, err := eventScope(s.ID, &s.Schema)
		if err != nil {
			return err
		}
		row := systemviews.StreamsRow[types.Value]{
			SchemaName:            types.StringValue(schema),
			StreamName:            types.StringValue(name),
			Scope:                 scope,
			TenantType:            tenantType,
			TenantKeyColumn:       tenantColumn,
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
		next, err := nextScheduledAt(s.ID, t.HasNextScheduled, t.NextScheduledAt)
		if err != nil {
			return err
		}
		return yield(systemviews.StreamStatsRow[types.Value]{
			SchemaName:          types.StringValue(schema),
			StreamName:          types.StringValue(name),
			Scope:               types.StringValue(scopeOf(&s.Schema)),
			EventCount:          types.Uint64Value(t.EventCount),
			SizeBytes:           types.Uint64Value(t.SizeBytes),
			UtilizationPct:      utilization(s.HasMaxSize, t.MaxShardBytes, s.MaxSizeBytes),
			ScheduledEventCount: types.Uint64Value(t.ScheduledCount),
			NextScheduledAt:     next,
		})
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
			next, err := nextScheduledAt(s.ID, st.ScheduledCount > 0, st.NextScheduledAt)
			if err != nil {
				return err
			}
			return yield(systemviews.StreamTenantsRow[types.Value]{
				SchemaName:          types.StringValue(schema),
				StreamName:          types.StringValue(name),
				TenantType:          types.StringValue(typeName),
				Tenant:              types.StringValue(st.Tenant),
				EventCount:          types.Uint64Value(st.EventCount),
				SizeBytes:           types.Uint64Value(st.SizeBytes),
				UtilizationPct:      utilization(s.HasMaxSizePerTenant, st.SizeBytes, s.MaxSizePerTenantBytes),
				ScheduledEventCount: types.Uint64Value(st.ScheduledCount),
				NextScheduledAt:     next,
			})
		})
	})
}

// onFull returns the on_full of s as the views show it.
func onFull(s *catalog.Stream) string {
	if s.OnFull == catalog.OnFullDropOldest {
		return onFullDropOldest
	}
	return onFullReject
}

// scopeOf returns the scope of a Stream or a Queue whose events are of the
// schema e, as the views show it.
func scopeOf(e *catalog.EventSchema) string {
	if e.HasTenant() {
		return scopeTenant
	}
	return scopeGlobal
}

// eventScope returns the scope, the tenant type as <schema>.<type>, and the
// name of the TENANT KEY column of the Stream or the Queue id whose events
// are of the schema e, as the views show them. The tenant type and the
// column are NULL without TENANT KEY.
func eventScope(id catalog.ObjectID, e *catalog.EventSchema) (scope, tenantType, column types.Value, err error) {
	if !e.HasTenant() {
		return types.StringValue(scopeGlobal), types.Null(), types.Null(), nil
	}
	i, found := e.ColumnIndex(e.TenantColumn)
	if !found {
		return types.Value{}, types.Value{}, types.Value{}, fmt.Errorf("the object %d has the tenant column %d, which is not a column of its events", id, e.TenantColumn)
	}
	col := e.Columns[i]
	return types.StringValue(scopeTenant), types.StringValue(col.Type.NominalTarget().FullName()), types.StringValue(col.Name), nil
}

// utilization returns used bytes of the limit of limit bytes, in percent,
// or NULL when has is false: there is no limit.
func utilization(has bool, used, limit uint64) types.Value {
	if !has {
		return types.Null()
	}
	return types.Float64Value(float64(used) / float64(limit) * 100)
}

// nextScheduledAt returns at, the visible_at in microseconds of the next
// scheduled event of the Stream or the Queue id, as a TIMESTAMP, or NULL
// when has is false: it has no scheduled event.
func nextScheduledAt(id catalog.ObjectID, has bool, at int64) (types.Value, error) {
	if !has {
		return types.Null(), nil
	}
	ts, ok := timeval.TimestampFromMicros(at)
	if !ok {
		return types.Value{}, fmt.Errorf("the next scheduled event of the object %d becomes visible at %d microseconds, outside the range of TIMESTAMP", id, at)
	}
	return types.TimestampValue(ts), nil
}
