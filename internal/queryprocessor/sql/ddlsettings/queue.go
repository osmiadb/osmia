package ddlsettings

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

var queueSettingSpecs = systemviews.QueuesSettings[Setting]{
	MaxBytes:                    Setting{Name: "max_bytes", Kind: ByteSize, Nullable: true, Mutable: true, Min: minMaxBytes, Default: Value{Null: true}},
	MaxBytesPerTenant:           Setting{Name: "max_bytes_per_tenant", Kind: ByteSize, Nullable: true, Mutable: true, Min: minMaxBytes, Default: Value{Null: true}},
	MaxDeliveringPerTenant:      Setting{Name: "max_delivering_per_tenant", Kind: Uint64Count, Mutable: true, Min: catalog.ConsumerMaxInflightMin, Max: catalog.ConsumerMaxInflightPerTenantMax, Default: Value{Int: 16}},
	MaxDelivering:               Setting{Name: "max_delivering", Kind: Uint64Count, Mutable: true, Min: catalog.ConsumerMaxInflightMin, Max: catalog.ConsumerMaxInflightMax, Default: Value{Int: 16}},
	AckWait:                     Setting{Name: "ack_wait", Kind: Interval, Mutable: true, Min: catalog.ConsumerAckWaitMinMicros, Max: catalog.ConsumerAckWaitMaxMicros, Default: seconds(30)},
	MaxDeliver:                  Setting{Name: "max_deliver", Kind: Uint64Count, Mutable: true, Min: catalog.ConsumerMaxDeliverMin, Max: catalog.ConsumerMaxDeliverMax, Default: Value{Int: 20}},
	MaxDefer:                    Setting{Name: "max_defer", Kind: Uint64Count, Mutable: true, Min: catalog.ConsumerMaxDeferMin, Max: catalog.ConsumerMaxDeferMax, Default: Value{Int: catalog.ConsumerMaxDeferDefault}},
	RetryDelayMin:               Setting{Name: "retry_delay_min", Kind: Interval, Mutable: true, Min: catalog.ConsumerRetryDelayMinMicros, Max: catalog.ConsumerRetryDelayMaxMicros, Default: seconds(1)},
	RetryDelayMax:               Setting{Name: "retry_delay_max", Kind: Interval, Mutable: true, Min: catalog.ConsumerRetryDelayMinMicros, Max: catalog.ConsumerRetryDelayMaxMicros, Default: seconds(5 * 60)},
	DeadLetterMaxAge:            Setting{Name: "dead_letter_max_age", Kind: Interval, Nullable: true, Mutable: true, Min: catalog.DeadLetterMaxAgeMinMicros, Default: Value{Null: true}},
	DeadLetterMaxBytes:          Setting{Name: "dead_letter_max_bytes", Kind: ByteSize, Nullable: true, Mutable: true, Min: catalog.DeadLetterMaxSizeMinBytes, Default: Value{Null: true}},
	DeadLetterMaxBytesPerTenant: Setting{Name: "dead_letter_max_bytes_per_tenant", Kind: ByteSize, Nullable: true, Mutable: true, Min: catalog.DeadLetterMaxSizeMinBytes, Default: Value{Null: true}},
	CompletedMaxAge:             Setting{Name: "completed_max_age", Kind: Interval, NullIsInvalidValue: true, Mutable: true, Default: seconds(int64(catalog.ConsumerCompletedMaxAgeDefaultMicros / 1_000_000))},
	CompletedMaxBytes:           Setting{Name: "completed_max_bytes", Kind: ByteSize, NullIsInvalidValue: true, Mutable: true, Min: int64(catalog.CompletedMaxSizeMinBytes), Default: Value{Size: catalog.CompletedMaxSizeDefaultBytes}},
}

// Queue is the settings of a Queue written by CREATE QUEUE and ALTER QUEUE.
// CheckQueue checks them.
var Queue = Schema{
	Object: "queue",
	Settings: []Setting{
		queueSettingSpecs.MaxBytes,
		queueSettingSpecs.MaxBytesPerTenant,
		queueSettingSpecs.MaxDeliveringPerTenant,
		queueSettingSpecs.MaxDelivering,
		queueSettingSpecs.AckWait,
		queueSettingSpecs.MaxDeliver,
		queueSettingSpecs.MaxDefer,
		queueSettingSpecs.RetryDelayMin,
		queueSettingSpecs.RetryDelayMax,
		queueSettingSpecs.DeadLetterMaxAge,
		queueSettingSpecs.DeadLetterMaxBytes,
		queueSettingSpecs.DeadLetterMaxBytesPerTenant,
		queueSettingSpecs.CompletedMaxAge,
		queueSettingSpecs.CompletedMaxBytes,
	},
}

// CheckQueue checks the settings list of a CREATE QUEUE or an ALTER QUEUE
// written in form, for a Queue with TENANT KEY when tenant is true. A Queue
// with TENANT KEY takes max_delivering_per_tenant and no max_delivering, and
// a Queue without it takes the other: writing the wrong one fails with
// INVALID_REQUEST.
func CheckQueue(op Op, list []*syntax.Setting, form syntax.SettingsForm, tenant bool) (map[string]Value, error) {
	return checkDelivery(&Queue, op, list, form, tenant)
}

func checkDelivery(s *Schema, op Op, list []*syntax.Setting, form syntax.SettingsForm, tenant bool) (map[string]Value, error) {
	values, err := s.Check(op, list, form)
	if err != nil {
		return nil, err
	}
	if err := checkDelivering(s, list, form, tenant); err != nil {
		return nil, err
	}
	if !tenant {
		delete(values, "max_delivering_per_tenant")
	} else {
		delete(values, "max_delivering")
	}
	if err := CheckPerTenant(s.Object, values, tenant); err != nil {
		return nil, err
	}
	return values, nil
}

func checkDelivering(s *Schema, list []*syntax.Setting, form syntax.SettingsForm, tenant bool) error {
	switch {
	case !tenant && s.written(list, form, "max_delivering_per_tenant"):
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a %s of events without TENANT KEY has no tenant, and takes max_delivering in place of max_delivering_per_tenant", objectMsg(s.Object)))
	case tenant && s.written(list, form, "max_delivering"):
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a %s of events with TENANT KEY takes max_delivering_per_tenant in place of max_delivering", objectMsg(s.Object)))
	}
	return nil
}
