package metrics

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// The metrics of the Schedules read the Schedules at each scrape: before
// the server observes them, they have no series, and after it each has a
// series of osmia_schedule_overdue_seconds, and one of
// osmia_schedule_skipped_total for each reason. When they cannot give their
// numbers, /metrics answers 500.
func TestTheMetricsOfTheSchedulesReadTheSchedules(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	overdue := func(name string) string {
		return fmt.Sprintf(`osmia_schedule_overdue_seconds{schedule_name=%q,schema_name="public"}`, name)
	}
	skipped := func(name, reason string) string {
		return fmt.Sprintf(`osmia_schedule_skipped_total{reason=%q,schedule_name=%q,schema_name="public"}`, reason, name)
	}
	if got := scrapeLine(t, r, overdue("tick")); got != "" {
		t.Errorf("before the Schedules, /metrics has %q, want no series", got)
	}
	schedules := []Schedule{
		{SchemaName: "public", ScheduleName: "tick", Overdue: 90 * time.Second, SkippedMissed: 3, SkippedStillRunning: 2},
		{SchemaName: "public", ScheduleName: "idle"},
	}
	var readErr error
	r.ObserveSchedules(func() ([]Schedule, error) { return schedules, readErr })
	for _, want := range []string{
		overdue("tick") + " 90",
		overdue("idle") + " 0",
		skipped("tick", "missed") + " 3",
		skipped("tick", "still_running") + " 2",
		skipped("idle", "missed") + " 0",
		skipped("idle", "still_running") + " 0",
	} {
		name := want[:strings.LastIndex(want, " ")]
		if got := scrapeLine(t, r, name); got != want {
			t.Errorf("/metrics has %q, want %q", got, want)
		}
	}
	readErr = errors.New("a view of a shard failed")
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("GET /metrics with Schedules that give no numbers = %d, want 500", rec.Code)
	}
}

// A Schedule has the series of the deliveries of a Queue, with the
// object_type SCHEDULE, and no series of osmia_delivery_paused: PAUSE
// SCHEDULE holds no delivery.
func TestAScheduleHasNoSeriesOfThePauseOfTheDeliveries(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	r.ObserveDeliveries(func() ([]Delivery, error) {
		return []Delivery{{ObjectType: ObjectSchedule, SchemaName: "public", ObjectName: "tick", Workers: 1, PendingEvents: 2}}, nil
	})
	series := func(name string) string {
		return fmt.Sprintf(`%s{object_name="tick",object_type="SCHEDULE",schema_name="public"}`, name)
	}
	if got, want := scrapeLine(t, r, series("osmia_delivery_pending_events")), series("osmia_delivery_pending_events")+" 2"; got != want {
		t.Errorf("/metrics has %q, want %q", got, want)
	}
	if got := scrapeLine(t, r, series("osmia_delivery_paused")); got != "" {
		t.Errorf("/metrics has %q, want no series of osmia_delivery_paused for a Schedule", got)
	}
}
