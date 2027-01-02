package ddlsettings

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

func TestEventSettingsAndBoundaries(t *testing.T) {
	t.Run("defaults on create", func(t *testing.T) {
		got, err := check(t, &Event, "CREATE EVENT ev")
		if err != nil {
			t.Fatalf("CREATE EVENT defaults: %v", err)
		}
		for _, k := range []string{"max_age", "max_bytes", "max_bytes_per_tenant"} {
			if v, ok := got[k]; !ok || !v.Null {
				t.Errorf("got[%q] = (%+v, %t), want Null", k, v, ok)
			}
		}
		if len(got) != 3 {
			t.Fatalf("len(got) = %d, want 3", len(got))
		}
	})

	t.Run("exact minimum bounds accepted", func(t *testing.T) {
		got, err := check(t, &Event, "CREATE EVENT ev SET max_age = 1s, max_bytes = 1MiB, max_bytes_per_tenant = 1MiB")
		if err != nil {
			t.Fatalf("CREATE EVENT at minimum bounds: %v", err)
		}
		wantAge, _ := timeval.IntervalFromMicros(1_000_000)
		if got["max_age"].Null || got["max_age"].Interval != wantAge {
			t.Errorf("max_age = %+v, want %v", got["max_age"], wantAge)
		}
		if got["max_bytes"].Null || got["max_bytes"].Size != 1<<20 {
			t.Errorf("max_bytes = %+v, want %d", got["max_bytes"], 1<<20)
		}
		if got["max_bytes_per_tenant"].Null || got["max_bytes_per_tenant"].Size != 1<<20 {
			t.Errorf("max_bytes_per_tenant = %+v, want %d", got["max_bytes_per_tenant"], 1<<20)
		}
	})

	t.Run("just below minimum bounds rejected", func(t *testing.T) {
		for _, sql := range []string{
			"CREATE EVENT ev SET max_age = 999ms",
			"ALTER EVENT ev SET max_age = 0s",
			"CREATE EVENT ev SET max_bytes = 1048575B",
			"ALTER EVENT ev SET max_bytes_per_tenant = 1048575B",
		} {
			_, err := check(t, &Event, sql)
			if err == nil {
				t.Errorf("%s: expected INVALID_VALUE, got nil", sql)
				continue
			}
			if reason, _ := metadata(t, err); reason != reasons.InvalidValue.Reason() {
				t.Errorf("%s: reason = %q, want %q", sql, reason, reasons.InvalidValue.Reason())
			}
		}
	})

	t.Run("stream delivery and on_full settings rejected", func(t *testing.T) {
		for _, sql := range []string{
			"CREATE EVENT ev SET on_full = 'REJECT'",
			"CREATE EVENT ev SET on_full = 'DROP_OLDEST'",
			"ALTER EVENT ev SET on_full = 'DROP_OLDEST'",
			"CREATE EVENT ev SET max_deliver = 5",
			"ALTER EVENT ev SET ack_wait = 30s",
		} {
			_, err := check(t, &Event, sql)
			if err == nil {
				t.Errorf("%s: expected INVALID_REQUEST, got nil", sql)
				continue
			}
			if reason, _ := metadata(t, err); reason != reasons.InvalidRequest.Reason() {
				t.Errorf("%s: reason = %q, want %q", sql, reason, reasons.InvalidRequest.Reason())
			}
		}
	})

	t.Run("alter permits NULL reset", func(t *testing.T) {
		got, err := check(t, &Event, "ALTER EVENT ev SET max_age = NULL, max_bytes = NULL, max_bytes_per_tenant = NULL")
		if err != nil {
			t.Fatalf("ALTER EVENT NULL reset: %v", err)
		}
		for _, k := range []string{"max_age", "max_bytes", "max_bytes_per_tenant"} {
			if !got[k].Null {
				t.Errorf("got[%q] = %+v, want Null", k, got[k])
			}
		}
	})

	t.Run("non-tenant event rejects max_bytes_per_tenant", func(t *testing.T) {
		got, err := check(t, &Event, "CREATE EVENT ev SET max_bytes_per_tenant = 1MiB")
		if err != nil {
			t.Fatalf("check: %v", err)
		}
		err = CheckPerTenant("event", got, false)
		if err == nil {
			t.Fatal("CheckPerTenant accepted max_bytes_per_tenant on global event")
		}
		if reason, _ := metadata(t, err); reason != reasons.InvalidRequest.Reason() {
			t.Fatalf("reason = %q, want %q", reason, reasons.InvalidRequest.Reason())
		}
	})
}
