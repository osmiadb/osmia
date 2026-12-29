package ddlsettings

import (
	"reflect"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func checkSchedule(t *testing.T, sql string) (map[string]Value, error) {
	t.Helper()
	parsed, err := syntax.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	switch s := parsed.Statement.(type) {
	case *syntax.CreateSchedule:
		return CheckSchedule(Create, s.Settings, s.SettingsForm)
	case *syntax.AlterSchedule:
		return CheckSchedule(Alter, s.Settings, s.SettingsForm)
	}
	t.Fatalf("Parse(%q) is a %T", sql, parsed.Statement)
	return nil, nil
}

func TestScheduleDefaults(t *testing.T) {
	got, err := checkSchedule(t, "CREATE SCHEDULE s SET cron = '0 9 * * *'")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Value{
		"cron":                  {Text: "0 9 * * *"},
		"time_zone":             {Text: "UTC"},
		"max_bytes":             {Size: 64 << 20},
		"max_delivering":        {Int: 1},
		"ack_wait":              {Interval: interval(t, 300_000_000)},
		"max_deliver":           {Int: 5},
		"max_defer":             {Int: catalog.ConsumerMaxDeferDefault},
		"retry_delay_min":       {Interval: interval(t, 5_000_000)},
		"retry_delay_max":       {Interval: interval(t, 300_000_000)},
		"dead_letter_max_age":   {Null: true},
		"dead_letter_max_bytes": {Null: true},
		"completed_max_age":     {Interval: interval(t, int64(catalog.ScheduleCompletedMaxAgeDefaultMicros))},
		"completed_max_bytes":   {Size: catalog.CompletedMaxSizeDefaultBytes},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("CheckSchedule = %+v, want %+v", got, want)
	}
}

func TestAScheduleAltersTheSettingsThatItWrites(t *testing.T) {
	got, err := checkSchedule(t, "ALTER SCHEDULE s SET time_zone = 'Asia/Tokyo', dead_letter_max_age = NULL, max_delivering = 10000")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Value{"time_zone": {Text: "Asia/Tokyo"}, "dead_letter_max_age": {Null: true}, "max_delivering": {Int: 10_000}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("CheckSchedule = %+v, want %+v", got, want)
	}
}

func TestAScheduleSettingIsInItsBounds(t *testing.T) {
	for _, sql := range []string{
		"max_bytes = 1MiB",
		"max_bytes = 16TiB",
		"max_delivering = 1",
		"ack_wait = 1s",
		"ack_wait = 1h",
		"max_deliver = 1",
		"max_deliver = 1000",
		"max_defer = 1",
		"max_defer = 1000",
		"retry_delay_min = 1ms",
		"retry_delay_max = 24h",
		"dead_letter_max_age = 1s",
		"dead_letter_max_age = NULL",
		"dead_letter_max_bytes = 1MiB",
		"dead_letter_max_bytes = NULL",
		"completed_max_age = 0s",
		"completed_max_age = 3650d",
		"completed_max_bytes = 1MiB",
		"completed_max_bytes = 16TiB",
		"cron = '*/15 0-6,22-23 * 1-12/3 1-5'",
		"time_zone = 'America/New_York'",
	} {
		if _, err := checkSchedule(t, "ALTER SCHEDULE s SET "+sql); err != nil {
			t.Errorf("SET %s: %v", sql, err)
		}
	}
	invalid := []string{
		"max_bytes = 1048575B",
		"max_delivering = 0",
		"max_delivering = 10001",
		"ack_wait = 999ms",
		"ack_wait = 3601s",
		"max_deliver = 0",
		"max_deliver = 1001",
		"max_defer = 0",
		"max_defer = 1001",
		"retry_delay_min = 999us",
		"retry_delay_max = 86401s",
		"dead_letter_max_age = 999ms",
		"dead_letter_max_bytes = 1048575B",
		"completed_max_bytes = 1048575B",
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
		_, err := checkSchedule(t, "ALTER SCHEDULE s SET "+sql)
		wantReason(t, "SET "+sql, err, reasons.InvalidValue)
	}
}

func TestAScheduleRefusesWhatItDoesNotTake(t *testing.T) {
	_, missingErr := checkSchedule(t, "CREATE SCHEDULE s")
	wantReason(t, "CREATE SCHEDULE s", missingErr, reasons.InvalidRequest)
	if !strings.Contains(missingErr.Error(), "write SET cron =") {
		t.Errorf("CREATE SCHEDULE missing cron error = %q, want 'write SET cron ='", missingErr.Error())
	}
	for sql, want := range map[string]reasons.Error{
		"CREATE SCHEDULE s SET time_zone = 'UTC'":                               reasons.InvalidRequest,
		"CREATE SCHEDULE s SET cron = '0 9 * * *', max_age = 1d":                reasons.InvalidRequest,
		"CREATE SCHEDULE s SET cron = '0 9 * * *', on_full = 'REJECT'":          reasons.InvalidRequest,
		"CREATE SCHEDULE s SET cron = '0 9 * * *', max_bytes_per_tenant = NULL": reasons.InvalidRequest,
		"CREATE SCHEDULE s SET cron = '0 9 * * *', max_size = 1MiB":             reasons.InvalidRequest,
		"ALTER SCHEDULE s SET max_delivering_per_tenant = 4":                    reasons.InvalidRequest,
		"ALTER SCHEDULE s SET max_deliver = 1KiB":                               reasons.TypeMismatch,
		"ALTER SCHEDULE s SET max_bytes = 1048576":                              reasons.TypeMismatch,
		"ALTER SCHEDULE s SET max_bytes = '64 MiB'":                             reasons.TypeMismatch,
		`ALTER SCHEDULE s SET "CRON" = '0 9 * * *'`:                             reasons.InvalidRequest,
		"ALTER SCHEDULE s SET cron = '0 9 * * *', cron = '0 10 * * *'":          reasons.InvalidRequest,
		"ALTER SCHEDULE s SET cron = 5":                                         reasons.TypeMismatch,
	} {
		_, err := checkSchedule(t, sql)
		wantReason(t, sql, err, want)
	}
}
