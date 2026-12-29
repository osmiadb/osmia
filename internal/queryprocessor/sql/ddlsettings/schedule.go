package ddlsettings

import (
	"github.com/osmiadb/osmia/internal/cron"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/tzdata"
)

var scheduleSettingSpecs = systemviews.SchedulesSettings[Setting]{
	Cron:               Setting{Name: "cron", Kind: Text, NullIsInvalidValue: true, Mutable: true, Text: checkCron},
	TimeZone:           Setting{Name: "time_zone", Kind: Text, NullIsInvalidValue: true, Mutable: true, Text: checkTimeZone, Default: Value{Text: "UTC"}},
	MaxBytes:           Setting{Name: "max_bytes", Kind: ByteSize, NullIsInvalidValue: true, Mutable: true, Min: minMaxBytes, Default: Value{Size: 64 << 20}},
	MaxDelivering:      Setting{Name: "max_delivering", Kind: Uint64Count, NullIsInvalidValue: true, Mutable: true, Min: catalog.ConsumerMaxInflightMin, Max: catalog.ConsumerMaxInflightMax, Default: Value{Int: 1}},
	AckWait:            Setting{Name: "ack_wait", Kind: Interval, NullIsInvalidValue: true, Mutable: true, Min: catalog.ConsumerAckWaitMinMicros, Max: catalog.ConsumerAckWaitMaxMicros, Default: seconds(5 * 60)},
	MaxDeliver:         Setting{Name: "max_deliver", Kind: Uint64Count, NullIsInvalidValue: true, Mutable: true, Min: catalog.ConsumerMaxDeliverMin, Max: catalog.ConsumerMaxDeliverMax, Default: Value{Int: 5}},
	MaxDefer:           Setting{Name: "max_defer", Kind: Uint64Count, NullIsInvalidValue: true, Mutable: true, Min: catalog.ConsumerMaxDeferMin, Max: catalog.ConsumerMaxDeferMax, Default: Value{Int: catalog.ConsumerMaxDeferDefault}},
	RetryDelayMin:      Setting{Name: "retry_delay_min", Kind: Interval, NullIsInvalidValue: true, Mutable: true, Min: catalog.ConsumerRetryDelayMinMicros, Max: catalog.ConsumerRetryDelayMaxMicros, Default: seconds(5)},
	RetryDelayMax:      Setting{Name: "retry_delay_max", Kind: Interval, NullIsInvalidValue: true, Mutable: true, Min: catalog.ConsumerRetryDelayMinMicros, Max: catalog.ConsumerRetryDelayMaxMicros, Default: seconds(5 * 60)},
	DeadLetterMaxAge:   Setting{Name: "dead_letter_max_age", Kind: Interval, Nullable: true, Mutable: true, Min: catalog.DeadLetterMaxAgeMinMicros, Default: Value{Null: true}},
	DeadLetterMaxBytes: Setting{Name: "dead_letter_max_bytes", Kind: ByteSize, Nullable: true, Mutable: true, Min: catalog.DeadLetterMaxSizeMinBytes, Default: Value{Null: true}},
	CompletedMaxAge:    Setting{Name: "completed_max_age", Kind: Interval, NullIsInvalidValue: true, Mutable: true, Default: seconds(int64(catalog.ScheduleCompletedMaxAgeDefaultMicros / 1_000_000))},
	CompletedMaxBytes:  Setting{Name: "completed_max_bytes", Kind: ByteSize, NullIsInvalidValue: true, Mutable: true, Min: int64(catalog.CompletedMaxSizeMinBytes), Default: Value{Size: catalog.CompletedMaxSizeDefaultBytes}},
}

// Schedule is the settings of a Schedule written by CREATE SCHEDULE and ALTER
// SCHEDULE. CheckSchedule checks them.
var Schedule = Schema{
	Object: "schedule",
	Settings: []Setting{
		scheduleSettingSpecs.Cron,
		scheduleSettingSpecs.TimeZone,
		scheduleSettingSpecs.MaxBytes,
		scheduleSettingSpecs.MaxDelivering,
		scheduleSettingSpecs.AckWait,
		scheduleSettingSpecs.MaxDeliver,
		scheduleSettingSpecs.MaxDefer,
		scheduleSettingSpecs.RetryDelayMin,
		scheduleSettingSpecs.RetryDelayMax,
		scheduleSettingSpecs.DeadLetterMaxAge,
		scheduleSettingSpecs.DeadLetterMaxBytes,
		scheduleSettingSpecs.CompletedMaxAge,
		scheduleSettingSpecs.CompletedMaxBytes,
	},
}

// CheckSchedule checks the settings list of a CREATE SCHEDULE or an ALTER
// SCHEDULE written in form. NULL for any non-nullable setting fails with
// INVALID_VALUE. CREATE SCHEDULE without cron fails with INVALID_REQUEST.
func CheckSchedule(op Op, list []*syntax.Setting, form syntax.SettingsForm) (map[string]Value, error) {
	s := &Schedule
	values, err := s.Check(op, list, form)
	if err != nil {
		return nil, err
	}
	if op == Create && !s.written(list, form, "cron") {
		return nil, dberr.New(reasons.InvalidRequest, "CREATE SCHEDULE has no setting cron; write SET cron = '<expression>', such as cron = '0 9 * * *'")
	}
	return values, nil
}

// checkCron checks the text of a cron expression. The expression does not
// depend on the time zone, which checkTimeZone checks.
func checkCron(expr string) error {
	_, err := cron.Parse(expr, "UTC")
	return err
}

// checkTimeZone checks that name is the name of a zone of the IANA Time Zone
// Database that the server has.
func checkTimeZone(name string) error {
	if _, ok := tzdata.LoadLocation(name); !ok {
		return dberr.New(reasons.InvalidValue, "the name is not a time zone of the IANA Time Zone Database that the server has; a name is case-sensitive, such as Asia/Tokyo")
	}
	return nil
}
