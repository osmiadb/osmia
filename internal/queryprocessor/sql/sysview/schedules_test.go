package sysview

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// system.schedules shows each Schedule with its settings, by namespace and
// then by name, and no other object: the Queue jobs of eventCatalog has no
// row. A Schedule shows the limits of its DLQ that it has, and NULL for
// those that it does not have.
func TestSystemSchedulesListsTheSchedulesWithTheirSettings(t *testing.T) {
	s := newState()
	eventCatalog(t, s)
	s.object(t, catalog.NoNamespace, "billing", &catalog.Namespace{ID: 40})
	s.object(t, 40, "daily_report", &catalog.Schedule{
		ID: 41, Cron: "0 9 * * *", TimeZone: "Asia/Tokyo", MaxSizeBytes: 64 << 20,
		MaxInflight: 1, AckWaitMicros: 300_000_000, MaxDeliver: 5, MaxDefer: catalog.ConsumerMaxDeferDefault,
		RetryDelayMinMicros: 5_000_000, RetryDelayMaxMicros: 300_000_000,
		Paused: true, PausedAtMicros: 2, AnchorMicros: 1,
	})
	s.object(t, catalog.PublicID, "sync_rates", &catalog.Schedule{
		ID: 42, Cron: "0 * * * *", TimeZone: "UTC", MaxSizeBytes: 1 << 20,
		MaxInflight: 10_000, AckWaitMicros: 120_000_000, MaxDeliver: 1000, MaxDefer: 1,
		RetryDelayMinMicros: 1_000, RetryDelayMaxMicros: 86_400_000_000,
		HasDeadLetterMaxAge: true, DeadLetterMaxAge: 1_000_000, HasDeadLetterMaxSize: true, DeadLetterMaxSize: 1 << 20,
		AnchorMicros: 1,
	})
	s.object(t, catalog.PublicID, "a_report", &catalog.Schedule{
		ID: 43, Cron: "30 18 1 * *", TimeZone: "UTC", MaxSizeBytes: 1 << 20,
		MaxInflight: 1, AckWaitMicros: 1_000_000, MaxDeliver: 1, MaxDefer: 1,
		RetryDelayMinMicros: 1_000, RetryDelayMaxMicros: 1_000, AnchorMicros: 1,
	})
	want := []string{
		"'billing' | 'daily_report' | '0 9 * * *' | 'Asia/Tokyo' | 67108864 | 1 | INTERVAL 300000000 µs | 5 | 100 | INTERVAL 5000000 µs | INTERVAL 300000000 µs | NULL | NULL",
		"'public' | 'a_report' | '30 18 1 * *' | 'UTC' | 1048576 | 1 | INTERVAL 1000000 µs | 1 | 1 | INTERVAL 1000 µs | INTERVAL 1000 µs | NULL | NULL",
		"'public' | 'sync_rates' | '0 * * * *' | 'UTC' | 1048576 | 10000 | INTERVAL 120000000 µs | 1000 | 1 | INTERVAL 1000 µs | INTERVAL 86400000000 µs | INTERVAL 1000000 µs | 1048576",
	}
	if got := read(t, systemviews.Schedules, s.context(t, "")); !slices.Equal(got, want) {
		t.Errorf("system.schedules has the rows\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
