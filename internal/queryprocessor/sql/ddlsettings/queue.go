package ddlsettings

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// Queue is the settings of a Queue that WITH (...) of CREATE QUEUE and SET
// (...) of ALTER QUEUE write: the size limits of a Stream without max_age
// and on_full, and the settings of the deliveries of a Consumer. CheckQueue
// checks them.
var Queue = Schema{
	Object: "queue",
	Settings: append([]Setting{
		{Name: "max_size", Kind: Size, Nullable: true, Mutable: true, Min: minMaxSize, Default: Value{Null: true}},
		{Name: "max_size_per_tenant", Kind: Size, Nullable: true, Mutable: true, Min: minMaxSize, Default: Value{Null: true}},
	}, deliverySettings()...),
}

// deliverySettings returns the settings of the deliveries of a Consumer and
// of a Queue, which share their names, their bounds, and their defaults.
func deliverySettings() []Setting {
	return []Setting{
		{Name: "max_inflight_per_tenant", Kind: Integer, Mutable: true, Min: catalog.ConsumerMaxInflightMin, Max: catalog.ConsumerMaxInflightPerTenantMax, Default: Value{Int: 16}},
		{Name: "max_inflight", Kind: Integer, Mutable: true, Min: catalog.ConsumerMaxInflightMin, Max: catalog.ConsumerMaxInflightMax, Default: Value{Int: 16}},
		{Name: "ack_wait", Kind: Interval, Mutable: true, Min: catalog.ConsumerAckWaitMinMicros, Max: catalog.ConsumerAckWaitMaxMicros, Default: seconds(30)},
		{Name: "max_deliver", Kind: Integer, Mutable: true, Min: catalog.ConsumerMaxDeliverMin, Max: catalog.ConsumerMaxDeliverMax, Default: Value{Int: 20}},
		{Name: "max_defer", Kind: Integer, Mutable: true, Min: catalog.ConsumerMaxDeferMin, Max: catalog.ConsumerMaxDeferMax, Default: Value{Int: catalog.ConsumerMaxDeferDefault}},
		{Name: "retry_delay_min", Kind: Interval, Mutable: true, Min: catalog.ConsumerRetryDelayMinMicros, Max: catalog.ConsumerRetryDelayMaxMicros, Default: seconds(1)},
		{Name: "retry_delay_max", Kind: Interval, Mutable: true, Min: catalog.ConsumerRetryDelayMinMicros, Max: catalog.ConsumerRetryDelayMaxMicros, Default: seconds(5 * 60)},
		{Name: "dead_letter_max_age", Kind: Interval, Nullable: true, Mutable: true, Min: catalog.DeadLetterMaxAgeMinMicros, Default: Value{Null: true}},
		{Name: "dead_letter_max_size", Kind: Size, Nullable: true, Mutable: true, Min: catalog.DeadLetterMaxSizeMinBytes, Default: Value{Null: true}},
		{Name: "dead_letter_max_size_per_tenant", Kind: Size, Nullable: true, Mutable: true, Min: catalog.DeadLetterMaxSizeMinBytes, Default: Value{Null: true}},
		{Name: "completed_max_age", Kind: Interval, Mutable: true, Default: seconds(int64(catalog.ConsumerCompletedMaxAgeDefaultMicros / 1_000_000))},
		{Name: "completed_max_size", Kind: Size, Mutable: true, Min: int64(catalog.CompletedMaxSizeMinBytes), Default: Value{Size: catalog.CompletedMaxSizeDefaultBytes}},
	}
}

// CheckQueue checks the settings list of a CREATE QUEUE or an ALTER QUEUE,
// as Queue.Check does, for a Queue with TENANT KEY when tenant is true. A
// Queue with TENANT KEY takes max_inflight_per_tenant and no max_inflight,
// and a Queue without it the other way: the other one fails with
// INVALID_REQUEST, as max_size_per_tenant on a Queue without TENANT KEY
// does. For CREATE QUEUE, the values have only the one of the two that the
// Queue takes.
func CheckQueue(op Op, list []*syntax.Setting, tenant bool) (map[string]Value, error) {
	return checkDelivery(&Queue, op, list, tenant)
}

// checkDelivery checks the settings list of a statement of the kind op on a
// Consumer or a Queue whose settings s has, for an object whose events have
// a TENANT KEY when tenant is true. NULL for completed_max_age or
// completed_max_size fails with INVALID_VALUE.
func checkDelivery(s *Schema, op Op, list []*syntax.Setting, tenant bool) (map[string]Value, error) {
	for _, w := range list {
		if st := s.lookup(w.Name); st != nil && (st.Name == "completed_max_age" || st.Name == "completed_max_size") && isNull(w.Value) {
			return nil, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the setting %s of a %s does not take NULL", settingMsg(st.Name), objectMsg(s.Object)))
		}
	}
	values, err := s.Check(op, list)
	if err != nil {
		return nil, err
	}
	if err := checkInflight(s, list, tenant); err != nil {
		return nil, err
	}
	if !tenant {
		delete(values, "max_inflight_per_tenant")
	} else {
		delete(values, "max_inflight")
	}
	if err := CheckPerTenant(s.Object, values, tenant); err != nil {
		return nil, err
	}
	return values, nil
}

// checkInflight fails with INVALID_REQUEST when list, the settings of an
// object whose settings s has, writes max_inflight_per_tenant and the
// events of the object have no TENANT KEY, or writes max_inflight and they
// have one.
func checkInflight(s *Schema, list []*syntax.Setting, tenant bool) error {
	switch {
	case !tenant && s.written(list, "max_inflight_per_tenant"):
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a %s of events without TENANT KEY has no tenant, and takes max_inflight in place of max_inflight_per_tenant", objectMsg(s.Object)))
	case tenant && s.written(list, "max_inflight"):
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a %s of events with TENANT KEY takes max_inflight_per_tenant in place of max_inflight", objectMsg(s.Object)))
	}
	return nil
}
