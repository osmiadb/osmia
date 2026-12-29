package ddlsettings

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

func checkConsumer(t *testing.T, sql string, perTenant bool) (map[string]Value, error) {
	t.Helper()
	op, list, form := settingsOf(t, sql)
	return CheckConsumer(op, list, form, perTenant)
}

func wantReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: no error, want %s", what, want.Reason())
		return
	}
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != want {
		t.Errorf("%s = %v, want %s", what, err, want.Reason())
	}
}

func interval(t *testing.T, micros int64) timeval.Interval {
	t.Helper()
	i, ok := timeval.IntervalFromMicros(micros)
	if !ok {
		t.Fatalf("no interval of %d microseconds", micros)
	}
	return i
}

func second(t *testing.T) timeval.Timestamp {
	t.Helper()
	ts, ok := timeval.TimestampFromMicros(1_000_000)
	if !ok {
		t.Fatal("no time of one second")
	}
	return ts
}

func TestConsumerDefaults(t *testing.T) {
	for _, perTenant := range []bool{false, true} {
		got, err := checkConsumer(t, "CREATE CONSUMER c ON s", perTenant)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]Value{
			"ack_wait":                         {Interval: interval(t, 30_000_000)},
			"max_deliver":                      {Int: 20},
			"max_defer":                        {Int: catalog.ConsumerMaxDeferDefault},
			"retry_delay_min":                  {Interval: interval(t, 1_000_000)},
			"retry_delay_max":                  {Interval: interval(t, 300_000_000)},
			"dead_letter_max_age":              {Null: true},
			"dead_letter_max_bytes":            {Null: true},
			"dead_letter_max_bytes_per_tenant": {Null: true},
			"completed_max_age":                {Interval: interval(t, int64(catalog.ConsumerCompletedMaxAgeDefaultMicros))},
			"completed_max_bytes":              {Size: catalog.CompletedMaxSizeDefaultBytes},
		}
		if perTenant {
			want["max_delivering_per_tenant"] = Value{Int: 16}
		} else {
			want["max_delivering"] = Value{Int: 16}
		}
		if len(got) != len(want) {
			t.Errorf("CREATE CONSUMER c ON s with TENANT KEY %t has %d settings, want %d: %+v", perTenant, len(got), len(want), got)
		}
		for name, v := range want {
			if !got[name].Equal(v) {
				t.Errorf("with TENANT KEY %t: %s = %+v, want %+v", perTenant, name, got[name], v)
			}
		}
	}
}

func TestConsumerTakesNoStartAtAndNoFilter(t *testing.T) {
	for _, sql := range []string{
		"CREATE CONSUMER c ON s SET start_at = 'EARLIEST'",
		"CREATE CONSUMER c ON s SET filter = '#'",
		"ALTER CONSUMER c SET start_at = 'EARLIEST'",
		"ALTER CONSUMER c SET filter = '#'",
	} {
		_, err := checkConsumer(t, sql, false)
		wantReason(t, sql, err, reasons.InvalidRequest)
	}
}

func TestCheckRetryDelays(t *testing.T) {
	for _, c := range []struct {
		min, max ids.DurationMicros
		ok       bool
	}{{1_000, 1_000, true}, {1_000, 2_000, true}, {2_000, 1_000, false}} {
		err := CheckRetryDelays(c.min, c.max)
		if c.ok && err != nil {
			t.Errorf("CheckRetryDelays(%d, %d) = %v, want nil", c.min, c.max, err)
		}
		if !c.ok {
			wantReason(t, "CheckRetryDelays", err, reasons.InvalidValue)
		}
	}
}

func TestDeliverySettings(t *testing.T) {
	checks := map[string]func(Op, []*syntax.Setting, syntax.SettingsForm, bool) (map[string]Value, error){
		"CONSUMER": CheckConsumer,
		"QUEUE":    CheckQueue,
	}
	for kind, checkOf := range checks {
		run := func(sql string, tenant bool) (map[string]Value, error) {
			op, list, form := settingsOf(t, sql)
			return checkOf(op, list, form, tenant)
		}
		create := "CREATE QUEUE q SET "
		alter := "ALTER QUEUE q SET "
		if kind == "CONSUMER" {
			create, alter = "CREATE CONSUMER c ON s SET ", "ALTER CONSUMER c SET "
		}
		for _, tenant := range []bool{true, false} {
			got, err := run(create+"ack_wait = 30s", tenant)
			if err != nil {
				t.Fatalf("%s: %v", kind, err)
			}
			want := map[string]Value{
				"ack_wait":                         {Interval: interval(t, 30_000_000)},
				"max_deliver":                      {Int: 20},
				"max_defer":                        {Int: 100},
				"retry_delay_min":                  {Interval: interval(t, 1_000_000)},
				"retry_delay_max":                  {Interval: interval(t, 300_000_000)},
				"dead_letter_max_age":              {Null: true},
				"dead_letter_max_bytes":            {Null: true},
				"dead_letter_max_bytes_per_tenant": {Null: true},
				"completed_max_age":                {Interval: interval(t, int64(catalog.ConsumerCompletedMaxAgeDefaultMicros))},
				"completed_max_bytes":              {Size: catalog.CompletedMaxSizeDefaultBytes},
			}
			if tenant {
				want["max_delivering_per_tenant"] = Value{Int: 16}
			} else {
				want["max_delivering"] = Value{Int: 16}
			}
			if kind == "QUEUE" {
				want["max_bytes"], want["max_bytes_per_tenant"] = Value{Null: true}, Value{Null: true}
			}
			if len(got) != len(want) {
				t.Errorf("%s with TENANT KEY %t has %d settings, want %d: %+v", kind, tenant, len(got), len(want), got)
			}
			for name, v := range want {
				if !got[name].Equal(v) {
					t.Errorf("%s with TENANT KEY %t: %s = %+v, want %+v", kind, tenant, name, got[name], v)
				}
			}
		}
		for _, c := range []struct {
			sql    string
			tenant bool
			want   reasons.Error
		}{
			{create + "max_delivering_per_tenant = 1000", true, reasons.Error{}},
			{create + "max_delivering_per_tenant = 1001", true, reasons.InvalidValue},
			{create + "max_delivering_per_tenant = 0", true, reasons.InvalidValue},
			{create + "max_delivering = 10000", false, reasons.Error{}},
			{create + "max_delivering = 10001", false, reasons.InvalidValue},
			{create + "max_delivering = 0", false, reasons.InvalidValue},
			{create + "max_delivering = 16", true, reasons.InvalidRequest},
			{create + "max_delivering_per_tenant = 16", false, reasons.InvalidRequest},
			{create + "max_inflight = 16", false, reasons.InvalidRequest},
			{create + "max_deliver = 1KiB", false, reasons.TypeMismatch},
			{create + "ACK_WAIT = 30s", false, reasons.Error{}},
			{create + `"ack_wait" = 30s`, false, reasons.Error{}},
			{create + `"ACK_WAIT" = 30s`, false, reasons.InvalidRequest},
			{create + "ack_wait = NULL", false, reasons.InvalidRequest},
			{create + "max_deliver = NULL", false, reasons.InvalidRequest},
			{create + "max_defer = 1000", true, reasons.Error{}},
			{create + "max_defer = 1001", true, reasons.InvalidValue},
			{create + "max_defer = 0", true, reasons.InvalidValue},
			{create + "dead_letter_max_age = 1d, dead_letter_max_bytes = 1MiB", true, reasons.Error{}},
			{create + "dead_letter_max_bytes = 1048576", true, reasons.TypeMismatch},
			{create + "dead_letter_max_bytes = '1 MiB'", true, reasons.TypeMismatch},
			{create + "dead_letter_max_bytes_per_tenant = 1MiB", true, reasons.Error{}},
			{create + "dead_letter_max_bytes_per_tenant = 1023KiB", true, reasons.InvalidValue},
			{create + "dead_letter_max_bytes_per_tenant = 1MiB", false, reasons.InvalidRequest},
			{create + "dead_letter_max_bytes_per_tenant = NULL", false, reasons.Error{}},
			{alter + "dead_letter_max_bytes_per_tenant = 1MiB", false, reasons.InvalidRequest},
			{create + "completed_max_age = 0s", true, reasons.Error{}},
			{create + "completed_max_age = 1h", true, reasons.Error{}},
			{create + "completed_max_age = '1 hour'", true, reasons.TypeMismatch},
			{create + "completed_max_age = INTERVAL '1 hour'", true, reasons.TypeMismatch},
			{create + "completed_max_age = NULL", true, reasons.InvalidValue},
			{create + "completed_max_bytes = 1MiB", false, reasons.Error{}},
			{create + "completed_max_bytes = 16TiB", false, reasons.Error{}},
			{create + "completed_max_bytes = 1023KiB", false, reasons.InvalidValue},
			{create + "completed_max_bytes = NULL", false, reasons.InvalidValue},
			{alter + "completed_max_age = 0s, completed_max_bytes = 2MiB", true, reasons.Error{}},
			{alter + "completed_max_age = NULL", false, reasons.InvalidValue},
			{alter + "completed_max_bytes = NULL", true, reasons.InvalidValue},
			{create + "filter = '#'", true, reasons.InvalidRequest},
			{create + "start_at = 'EARLIEST'", true, reasons.InvalidRequest},
			{alter + "max_delivering = 5", false, reasons.Error{}},
			{alter + "max_delivering = 5", true, reasons.InvalidRequest},
			{alter + "max_defer = 3", true, reasons.Error{}},
		} {
			_, err := run(c.sql, c.tenant)
			if c.want == (reasons.Error{}) {
				if err != nil {
					t.Errorf("%s with TENANT KEY %t: %v", c.sql, c.tenant, err)
				}
				continue
			}
			wantReason(t, c.sql, err, c.want)
		}
	}
	op, list, form := settingsOf(t, "CREATE QUEUE q SET max_bytes_per_tenant = 1MiB")
	if _, err := CheckQueue(op, list, form, true); err != nil {
		t.Errorf("max_bytes_per_tenant of a Queue with TENANT KEY: %v", err)
	}
	_, err := CheckQueue(op, list, form, false)
	wantReason(t, "max_bytes_per_tenant of a Queue without TENANT KEY", err, reasons.InvalidRequest)
	for _, sql := range []string{"CREATE QUEUE q SET dead_letter_max_bytes_per_tenant = 1MiB", "ALTER QUEUE q SET dead_letter_max_bytes_per_tenant = 2MiB"} {
		op, list, form := settingsOf(t, sql)
		if _, err := CheckQueue(op, list, form, true); err != nil {
			t.Errorf("%s with TENANT KEY: %v", sql, err)
		}
		_, err := CheckQueue(op, list, form, false)
		wantReason(t, sql+" without TENANT KEY", err, reasons.InvalidRequest)
	}
	for _, sql := range []string{"CREATE QUEUE q SET dead_letter_max_bytes_per_tenant = NULL", "CREATE QUEUE q"} {
		op, list, form := settingsOf(t, sql)
		if _, err := CheckQueue(op, list, form, false); err != nil {
			t.Errorf("%s without TENANT KEY: %v", sql, err)
		}
	}
}

func TestStartTime(t *testing.T) {
	parsed, perr := syntax.Parse("CREATE CONSUMER c ON s START AT TIMESTAMP '1970-01-01T00:00:01Z'")
	if perr != nil {
		t.Fatal(perr)
	}
	got, err := StartTime(parsed.Statement.(*syntax.CreateConsumer).StartValue)
	if err != nil || got != second(t) {
		t.Errorf("START AT TIMESTAMP = %v, %v, want one second", got, err)
	}
	for sql, want := range map[string]reasons.Error{
		"CREATE CONSUMER c ON s START AT TIMESTAMP $p1":                   reasons.InvalidRequest,
		"CREATE CONSUMER c ON s START AT TIMESTAMP '2026-01-15 09:00:00'": reasons.InvalidValue,
	} {
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		_, err := StartTime(parsed.Statement.(*syntax.CreateConsumer).StartValue)
		wantReason(t, sql, err, want)
	}
}
