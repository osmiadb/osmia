package ddlsettings

import (
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// checkSchedule checks the settings of the statement sql, a CREATE
// SCHEDULE or an ALTER SCHEDULE.
func checkSchedule(t *testing.T, sql string) (map[string]Value, error) {
	t.Helper()
	parsed, err := syntax.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	switch s := parsed.Statement.(type) {
	case *syntax.CreateSchedule:
		return CheckSchedule(Create, s.Settings)
	case *syntax.AlterSchedule:
		return CheckSchedule(Alter, s.Settings)
	}
	t.Fatalf("Parse(%q) is a %T", sql, parsed.Statement)
	return nil, nil
}

// A CREATE SCHEDULE with only cron takes the defaults: one tick at a time,
// UTC, a max_size of 64 MiB, completed_max_age of 7 days, and
// completed_max_size of 64 MiB.
func TestScheduleDefaults(t *testing.T) {
	got, err := checkSchedule(t, "CREATE SCHEDULE s WITH (cron = '0 9 * * *')")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Value{
		"cron":                 {Text: "0 9 * * *"},
		"time_zone":            {Text: "UTC"},
		"max_size":             {Size: 64 << 20},
		"max_inflight":         {Int: 1},
		"ack_wait":             {Interval: interval(t, 300_000_000)},
		"max_deliver":          {Int: 5},
		"max_defer":            {Int: catalog.ConsumerMaxDeferDefault},
		"retry_delay_min":      {Interval: interval(t, 5_000_000)},
		"retry_delay_max":      {Interval: interval(t, 300_000_000)},
		"dead_letter_max_age":  {Null: true},
		"dead_letter_max_size": {Null: true},
		"completed_max_age":    {Interval: interval(t, int64(catalog.ScheduleCompletedMaxAgeDefaultMicros))},
		"completed_max_size":   {Size: catalog.CompletedMaxSizeDefaultBytes},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("CheckSchedule = %+v, want %+v", got, want)
	}
}

// An ALTER SCHEDULE gives only the settings that it writes, and needs no
// cron.
func TestAScheduleAltersTheSettingsThatItWrites(t *testing.T) {
	got, err := checkSchedule(t, "ALTER SCHEDULE s SET (time_zone = 'Asia/Tokyo', dead_letter_max_age = NULL, max_inflight = 10000)")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Value{"time_zone": {Text: "Asia/Tokyo"}, "dead_letter_max_age": {Null: true}, "max_inflight": {Int: 10_000}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("CheckSchedule = %+v, want %+v", got, want)
	}
}

// Each setting takes the values at the bounds of the settings of a Queue,
// and fails with INVALID_VALUE just past them. NULL fails with
// INVALID_VALUE for every setting but the limits of the DLQ.
func TestAScheduleSettingIsInItsBounds(t *testing.T) {
	for _, sql := range []string{
		"max_size = '1 MiB'",
		"max_size = '16 TiB'",
		"max_inflight = 1",
		"ack_wait = '1 second'",
		"ack_wait = '1 hour'",
		"max_deliver = 1",
		"max_deliver = 1000",
		"max_defer = 1",
		"max_defer = 1000",
		"retry_delay_min = '1 millisecond'",
		"retry_delay_max = '24 hours'",
		"dead_letter_max_age = '1 second'",
		"dead_letter_max_age = NULL",
		"dead_letter_max_size = '1 MiB'",
		"dead_letter_max_size = NULL",
		"completed_max_age = '0 seconds'",
		"completed_max_age = '3650 days'",
		"completed_max_size = '1 MiB'",
		"completed_max_size = '16 TiB'",
		"cron = '*/15 0-6,22-23 * 1-12/3 1-5'",
		"time_zone = 'America/New_York'",
	} {
		if _, err := checkSchedule(t, "ALTER SCHEDULE s SET ("+sql+")"); err != nil {
			t.Errorf("SET (%s): %v", sql, err)
		}
	}
	invalid := []string{
		"max_size = '1048575 B'",
		"max_inflight = 0",
		"max_inflight = 10001",
		"ack_wait = '999 milliseconds'",
		"ack_wait = '3601 seconds'",
		"max_deliver = 0",
		"max_deliver = 1001",
		"max_defer = 0",
		"max_defer = 1001",
		"retry_delay_min = '999 microseconds'",
		"retry_delay_max = '86401 seconds'",
		"dead_letter_max_age = '999 milliseconds'",
		"dead_letter_max_size = '1048575 B'",
		"completed_max_age = '-1 second'",
		"completed_max_size = '1048575 B'",
		"cron = '0 9 * *'",
		"cron = '0 9 * * * *'",
		"cron = '60 9 * * *'",
		"cron = '0 9 1 * MON'",
		"cron = '0 9 30 2 *'",
		"cron = ''",
		"time_zone = 'asia/tokyo'",
		"time_zone = 'Mars/Olympus'",
		"time_zone = ''",
	}
	for _, s := range Schedule.Settings {
		if !s.Nullable {
			invalid = append(invalid, s.Name+" = NULL")
		}
	}
	for _, sql := range invalid {
		_, err := checkSchedule(t, "ALTER SCHEDULE s SET ("+sql+")")
		wantReason(t, "SET ("+sql+")", err, reasons.InvalidValue)
	}
}

// A CREATE SCHEDULE without cron, a setting that a Schedule does not have,
// and a setting written twice fail with INVALID_REQUEST.
func TestAScheduleRefusesWhatItDoesNotTake(t *testing.T) {
	for sql, want := range map[string]reasons.Error{
		"CREATE SCHEDULE s":                                                       reasons.InvalidRequest,
		"CREATE SCHEDULE s WITH (time_zone = 'UTC')":                              reasons.InvalidRequest,
		"CREATE SCHEDULE s WITH (cron = '0 9 * * *', max_age = '1 day')":          reasons.InvalidRequest,
		"CREATE SCHEDULE s WITH (cron = '0 9 * * *', on_full = 'REJECT')":         reasons.InvalidRequest,
		"CREATE SCHEDULE s WITH (cron = '0 9 * * *', max_size_per_tenant = NULL)": reasons.InvalidRequest,
		"ALTER SCHEDULE s SET (max_inflight_per_tenant = 4)":                      reasons.InvalidRequest,
		"ALTER SCHEDULE s SET (cron = '0 9 * * *', cron = '0 10 * * *')":          reasons.InvalidRequest,
		"ALTER SCHEDULE s SET (cron = 5)":                                         reasons.TypeMismatch,
	} {
		_, err := checkSchedule(t, sql)
		wantReason(t, sql, err, want)
	}
}
