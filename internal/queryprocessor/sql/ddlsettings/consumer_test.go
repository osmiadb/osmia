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

// checkConsumer checks the settings of the statement sql, a CREATE
// CONSUMER or an ALTER CONSUMER, of a Consumer that takes
// max_inflight_per_tenant when perTenant is true, and max_inflight
// otherwise.
func checkConsumer(t *testing.T, sql string, perTenant bool) (map[string]Value, error) {
	t.Helper()
	op, list := settingsOf(t, sql)
	return CheckConsumer(op, list, perTenant)
}

// wantReason fails the test when err does not have the reason want.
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

// second returns the time one second after the Unix epoch.
func second(t *testing.T) timeval.Timestamp {
	t.Helper()
	ts, ok := timeval.TimestampFromMicros(1_000_000)
	if !ok {
		t.Fatal("no time of one second")
	}
	return ts
}

// A CREATE CONSUMER without WITH takes the defaults: a Consumer of a
// Stream without TENANT KEY takes max_inflight, and one of a Stream with
// TENANT KEY max_inflight_per_tenant, each 16.
func TestConsumerDefaults(t *testing.T) {
	for _, perTenant := range []bool{false, true} {
		got, err := checkConsumer(t, "CREATE CONSUMER c ON s", perTenant)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]Value{
			"ack_wait":                        {Interval: interval(t, 30_000_000)},
			"max_deliver":                     {Int: 20},
			"max_defer":                       {Int: catalog.ConsumerMaxDeferDefault},
			"retry_delay_min":                 {Interval: interval(t, 1_000_000)},
			"retry_delay_max":                 {Interval: interval(t, 300_000_000)},
			"dead_letter_max_age":             {Null: true},
			"dead_letter_max_size":            {Null: true},
			"dead_letter_max_size_per_tenant": {Null: true},
			"completed_max_age":               {Interval: interval(t, int64(catalog.ConsumerCompletedMaxAgeDefaultMicros))},
			"completed_max_size":              {Size: catalog.CompletedMaxSizeDefaultBytes},
		}
		if perTenant {
			want["max_inflight_per_tenant"] = Value{Int: 16}
		} else {
			want["max_inflight"] = Value{Int: 16}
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

// WITH (...) of CREATE CONSUMER takes neither start_at, which START AT
// writes, nor filter: a Consumer receives every event of its Stream.
func TestConsumerTakesNoStartAtAndNoFilter(t *testing.T) {
	for _, sql := range []string{
		"CREATE CONSUMER c ON s WITH (start_at = 'EARLIEST')",
		"CREATE CONSUMER c ON s WITH (filter = '#')",
		"ALTER CONSUMER c SET (start_at = 'EARLIEST')",
		"ALTER CONSUMER c SET (filter = '#')",
	} {
		_, err := checkConsumer(t, sql, false)
		wantReason(t, sql, err, reasons.InvalidRequest)
	}
}

// retry_delay_min is at most retry_delay_max, which the caller checks on
// the definition after the statement.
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

// The settings of a Consumer in WITH (...) and of a Queue: a Consumer or a
// Queue of events with TENANT KEY takes max_inflight_per_tenant from 1 to
// 1,000, and one of events without it max_inflight from 1 to 10,000. The
// DLQ has no limit unless a statement gives one, and the records of
// completed events are not kept.
func TestDeliverySettings(t *testing.T) {
	checks := map[string]func(Op, []*syntax.Setting, bool) (map[string]Value, error){
		"CONSUMER": CheckConsumer,
		"QUEUE":    CheckQueue,
	}
	for kind, checkOf := range checks {
		run := func(sql string, tenant bool) (map[string]Value, error) {
			op, list := settingsOf(t, sql)
			return checkOf(op, list, tenant)
		}
		create := "CREATE QUEUE q WITH "
		alter := "ALTER QUEUE q SET "
		if kind == "CONSUMER" {
			create, alter = "CREATE CONSUMER c ON s WITH ", "ALTER CONSUMER c SET "
		}
		for _, tenant := range []bool{true, false} {
			got, err := run(create+"(ack_wait = '30 seconds')", tenant)
			if err != nil {
				t.Fatalf("%s: %v", kind, err)
			}
			want := map[string]Value{
				"ack_wait":                        {Interval: interval(t, 30_000_000)},
				"max_deliver":                     {Int: 20},
				"max_defer":                       {Int: 100},
				"retry_delay_min":                 {Interval: interval(t, 1_000_000)},
				"retry_delay_max":                 {Interval: interval(t, 300_000_000)},
				"dead_letter_max_age":             {Null: true},
				"dead_letter_max_size":            {Null: true},
				"dead_letter_max_size_per_tenant": {Null: true},
				"completed_max_age":               {Interval: interval(t, int64(catalog.ConsumerCompletedMaxAgeDefaultMicros))},
				"completed_max_size":              {Size: catalog.CompletedMaxSizeDefaultBytes},
			}
			if tenant {
				want["max_inflight_per_tenant"] = Value{Int: 16}
			} else {
				want["max_inflight"] = Value{Int: 16}
			}
			if kind == "QUEUE" {
				want["max_size"], want["max_size_per_tenant"] = Value{Null: true}, Value{Null: true}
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
			{create + "(max_inflight_per_tenant = 1000)", true, reasons.Error{}},
			{create + "(max_inflight_per_tenant = 1001)", true, reasons.InvalidValue},
			{create + "(max_inflight_per_tenant = 0)", true, reasons.InvalidValue},
			{create + "(max_inflight = 10000)", false, reasons.Error{}},
			{create + "(max_inflight = 10001)", false, reasons.InvalidValue},
			{create + "(max_inflight = 0)", false, reasons.InvalidValue},
			{create + "(max_inflight = 16)", true, reasons.InvalidRequest},
			{create + "(max_inflight_per_tenant = 16)", false, reasons.InvalidRequest},
			{create + "(max_defer = 1000)", true, reasons.Error{}},
			{create + "(max_defer = 1001)", true, reasons.InvalidValue},
			{create + "(max_defer = 0)", true, reasons.InvalidValue},
			{create + "(dead_letter_max_age = '1 day', dead_letter_max_size = '1 MiB')", true, reasons.Error{}},
			{create + "(dead_letter_max_size_per_tenant = '1 MiB')", true, reasons.Error{}},
			{create + "(dead_letter_max_size_per_tenant = '1023 KiB')", true, reasons.InvalidValue},
			{create + "(dead_letter_max_size_per_tenant = '1 MiB')", false, reasons.InvalidRequest},
			{create + "(dead_letter_max_size_per_tenant = NULL)", false, reasons.Error{}},
			{alter + "(dead_letter_max_size_per_tenant = '1 MiB')", false, reasons.InvalidRequest},
			{create + "(completed_max_age = '0 seconds')", true, reasons.Error{}},
			{create + "(completed_max_age = '1 hour')", true, reasons.Error{}},
			{create + "(completed_max_age = '-1 second')", true, reasons.InvalidValue},
			{create + "(completed_max_age = NULL)", true, reasons.InvalidValue},
			{create + "(completed_max_size = '1 MiB')", false, reasons.Error{}},
			{create + "(completed_max_size = '16 TiB')", false, reasons.Error{}},
			{create + "(completed_max_size = '1023 KiB')", false, reasons.InvalidValue},
			{create + "(completed_max_size = NULL)", false, reasons.InvalidValue},
			{alter + "(completed_max_age = '0 seconds', completed_max_size = '2 MiB')", true, reasons.Error{}},
			{alter + "(completed_max_age = NULL)", false, reasons.InvalidValue},
			{alter + "(completed_max_size = NULL)", true, reasons.InvalidValue},
			{create + "(filter = '#')", true, reasons.InvalidRequest},
			{create + "(start_at = 'EARLIEST')", true, reasons.InvalidRequest},
			{alter + "(max_inflight = 5)", false, reasons.Error{}},
			{alter + "(max_inflight = 5)", true, reasons.InvalidRequest},
			{alter + "(max_defer = 3)", true, reasons.Error{}},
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
	op, list := settingsOf(t, "CREATE QUEUE q WITH (max_size_per_tenant = '1 MiB')")
	if _, err := CheckQueue(op, list, true); err != nil {
		t.Errorf("max_size_per_tenant of a Queue with TENANT KEY: %v", err)
	}
	_, err := CheckQueue(op, list, false)
	wantReason(t, "max_size_per_tenant of a Queue without TENANT KEY", err, reasons.InvalidRequest)
	for _, sql := range []string{"CREATE QUEUE q WITH (dead_letter_max_size_per_tenant = '1 MiB')", "ALTER QUEUE q SET (dead_letter_max_size_per_tenant = '2 MiB')"} {
		op, list := settingsOf(t, sql)
		if _, err := CheckQueue(op, list, true); err != nil {
			t.Errorf("%s with TENANT KEY: %v", sql, err)
		}
		_, err := CheckQueue(op, list, false)
		wantReason(t, sql+" without TENANT KEY", err, reasons.InvalidRequest)
	}
	for _, sql := range []string{"CREATE QUEUE q WITH (dead_letter_max_size_per_tenant = NULL)", "CREATE QUEUE q"} {
		op, list := settingsOf(t, sql)
		if _, err := CheckQueue(op, list, false); err != nil {
			t.Errorf("%s without TENANT KEY: %v", sql, err)
		}
	}
}

// START AT TIMESTAMP takes a TIMESTAMP literal of a time with its offset.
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
