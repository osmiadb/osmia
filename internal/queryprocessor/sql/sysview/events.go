package sysview

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

func eachEvent(c *Context, fn func(schema, name string, ev *catalog.Event) error) error {
	return eachNamespace(c, func(schema string, ns catalog.ObjectID) error {
		return c.names().Names(ns, func(name string, target catalog.NameTarget) error {
			if target.Kind != catalog.KindEvent {
				return nil
			}
			d, found, err := c.Catalog.Descriptor(target.ID)
			if err != nil {
				return err
			}
			ev, ok := d.(*catalog.Event)
			if !found || !ok {
				return fmt.Errorf("the name of the event %d names no definition of an event", target.ID)
			}
			return fn(schema, name, ev)
		})
	})
}

func eventLogScope(ev *catalog.Event) (scope, tenantType, column types.Value, err error) {
	spec, has := ev.TenantKey.Get()
	if !has {
		return types.StringValue(scopeGlobal), types.Null(), types.Null(), nil
	}
	i, found := ev.ColumnIndex(spec.Column)
	if !found {
		return types.Value{}, types.Value{}, types.Value{}, fmt.Errorf("the event %d has the tenant column %d, which is not a column of the event", ev.ID, spec.Column)
	}
	col := ev.Columns[i]
	return types.StringValue(scopeTenant), types.StringValue(col.Type.NominalTarget().FullName()), types.StringValue(col.Name), nil
}

// readEvents reads system.events: each Event descriptor ordered by
// (schema_name, event_name). It reads the catalog alone with O(1) buffered
// rows.
func readEvents(c *Context, yield func(row systemviews.EventsRow[types.Value]) error) error {
	return eachEvent(c, func(schema, name string, ev *catalog.Event) error {
		scope, tenantType, tenantColumn, err := eventLogScope(ev)
		if err != nil {
			return err
		}
		row := systemviews.EventsRow[types.Value]{
			SchemaName:        types.StringValue(schema),
			EventName:         types.StringValue(name),
			Scope:             scope,
			TenantType:        tenantType,
			TenantKeyColumn:   tenantColumn,
			MaxAge:            types.Null(),
			MaxBytes:          types.Null(),
			MaxBytesPerTenant: types.Null(),
		}
		if ageMicros, has := ev.MaxAge.Get(); has {
			age, ok := timeval.IntervalFromMicros(int64(ageMicros))
			if !ok {
				return fmt.Errorf("the event %d has a max_age of %d microseconds, outside the range of INTERVAL", ev.ID, ageMicros)
			}
			row.MaxAge = types.IntervalValue(age)
		}
		if size, has := ev.MaxSize.Get(); has {
			row.MaxBytes = types.Uint64Value(size)
		}
		if size, has := ev.MaxSizePerTenant.Get(); has {
			row.MaxBytesPerTenant = types.Uint64Value(size)
		}
		return yield(row)
	})
}
