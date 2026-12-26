package metrics

import (
	"testing"
	"time"
)

func TestHeavyStatementMetrics(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	if got := scrapeLine(t, r, "osmia_heavy_statement_seats"); got != "osmia_heavy_statement_seats 0" {
		t.Fatalf("initial seats = %q, want 0", got)
	}
	if got := scrapeLine(t, r, "osmia_heavy_statements_running"); got != "osmia_heavy_statements_running 0" {
		t.Fatalf("initial running = %q, want 0", got)
	}
	if got := scrapeLine(t, r, "osmia_heavy_statements_waiting"); got != "osmia_heavy_statements_waiting 0" {
		t.Fatalf("initial waiting = %q, want 0", got)
	}

	cur := HeavyStatements{Seats: 2, Running: 1, Waiting: 3}
	ObserveHeavyStatements(r, func() HeavyStatements { return cur })
	RecordHeavyStatementWait(r, 250*time.Millisecond)

	if got := scrapeLine(t, r, "osmia_heavy_statement_seats"); got != "osmia_heavy_statement_seats 2" {
		t.Fatalf("seats = %q, want 2", got)
	}
	if got := scrapeLine(t, r, "osmia_heavy_statements_running"); got != "osmia_heavy_statements_running 1" {
		t.Fatalf("running = %q, want 1", got)
	}
	if got := scrapeLine(t, r, "osmia_heavy_statements_waiting"); got != "osmia_heavy_statements_waiting 3" {
		t.Fatalf("waiting = %q, want 3", got)
	}
	if got := scrapeLine(t, r, "osmia_heavy_statement_wait_seconds_count"); got != "osmia_heavy_statement_wait_seconds_count 1" {
		t.Fatalf("wait count = %q, want 1", got)
	}
	if got := scrapeLine(t, r, "osmia_heavy_statement_wait_seconds_sum"); got != "osmia_heavy_statement_wait_seconds_sum 0.25" {
		t.Fatalf("wait sum = %q, want 0.25", got)
	}
}
