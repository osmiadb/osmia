package ddlsettings

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// checkConsumer checks the settings of the statement sql, a CREATE CONSUMER
// or an ALTER CONSUMER, on a Stream that is a 'WORKQUEUE' Stream when
// workQueue is true.
func checkConsumer(t *testing.T, sql string, workQueue bool) (map[string]Value, error) {
	t.Helper()
	op, list := settingsOf(t, sql)
	return CheckConsumer(op, list, workQueue)
}

// wantReason fails the test when err does not have the reason want.
func wantReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: no error, want %s", what, want.Reason())
		return
	}
	if got, _ := metadata(t, err); got != want.Reason() {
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

func TestConsumerDefaults(t *testing.T) {
	got, err := checkConsumer(t, "CREATE CONSUMER c ON s", false)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Value{
		"filter":                  {Text: "#"},
		"start_at":                {Enum: "LATEST"},
		"max_inflight_per_tenant": {Int: 16},
		"ack_wait":                {Interval: interval(t, 30_000_000)},
		"max_deliver":             {Int: 20},
		"retry_delay_min":         {Interval: interval(t, 1_000_000)},
		"retry_delay_max":         {Interval: interval(t, 300_000_000)},
		"dead_letter_max_age":     {Interval: interval(t, 14*86_400_000_000)},
		"dead_letter_max_size":    {Size: 1 << 30},
	}
	if len(got) != len(want) {
		t.Errorf("CREATE CONSUMER c ON s has %d settings, want %d", len(got), len(want))
	}
	for name, v := range want {
		if got[name] != v {
			t.Errorf("%s = %+v, want %+v", name, got[name], v)
		}
	}
}

// start_at takes 'EARLIEST', 'LATEST', or a time with its offset, and a
// Consumer of a 'WORKQUEUE' Stream takes no start_at.
func TestConsumerStartAt(t *testing.T) {
	for _, c := range []struct {
		value string
		want  Value
	}{
		{"'EARLIEST'", Value{Enum: "EARLIEST"}},
		{"'LATEST'", Value{Enum: "LATEST"}},
		{"'1970-01-01T00:00:01+00:00'", Value{Timestamp: second(t)}},
	} {
		got, err := checkConsumer(t, "CREATE CONSUMER c ON s (start_at = "+c.value+")", false)
		if err != nil || got["start_at"] != c.want {
			t.Errorf("start_at = %s gives %+v, %v, want %+v", c.value, got["start_at"], err, c.want)
		}
		_, err = checkConsumer(t, "CREATE CONSUMER c ON s (filter = 'a', start_at = "+c.value+")", true)
		wantReason(t, "start_at = "+c.value+" on a 'WORKQUEUE' stream", err, reasons.InvalidRequest)
	}
	for _, v := range []string{"'earliest'", "'NOW'", "'2026-01-15 09:00:00'"} {
		_, err := checkConsumer(t, "CREATE CONSUMER c ON s (start_at = "+v+")", false)
		wantReason(t, "start_at = "+v, err, reasons.InvalidValue)
	}
	_, err := checkConsumer(t, "CREATE CONSUMER c ON s (start_at = 5)", false)
	wantReason(t, "start_at = 5", err, reasons.TypeMismatch)
	if _, err := checkConsumer(t, "CREATE CONSUMER c ON s (filter = 'a')", true); err != nil {
		t.Errorf("a Consumer of a 'WORKQUEUE' stream without start_at: %v", err)
	}
	_, err = checkConsumer(t, "ALTER CONSUMER c SET (start_at = 'EARLIEST')", false)
	wantReason(t, "ALTER of start_at", err, reasons.InvalidRequest)
}

// filter takes a valid pattern of TYPEs, and does not change.
func TestConsumerFilter(t *testing.T) {
	got, err := checkConsumer(t, "CREATE CONSUMER c ON s (filter = 'email.*.#')", false)
	if err != nil || got["filter"] != (Value{Text: "email.*.#"}) {
		t.Errorf("filter = 'email.*.#' gives %+v, %v", got["filter"], err)
	}
	_, err = checkConsumer(t, "CREATE CONSUMER c ON s (filter = 'a..b')", false)
	wantReason(t, "filter = 'a..b'", err, reasons.InvalidValue)
	_, err = checkConsumer(t, "CREATE CONSUMER c ON s (filter = 1)", false)
	wantReason(t, "filter = 1", err, reasons.TypeMismatch)
	_, err = checkConsumer(t, "CREATE CONSUMER c ON s (filter = NULL)", false)
	wantReason(t, "filter = NULL", err, reasons.InvalidRequest)
	_, err = checkConsumer(t, "ALTER CONSUMER c SET (filter = '#')", false)
	wantReason(t, "ALTER of filter", err, reasons.InvalidRequest)
}

// retry_delay_min is at most retry_delay_max, which the caller checks on
// the definition after the statement.
func TestCheckRetryDelays(t *testing.T) {
	for _, c := range []struct {
		min, max int64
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
