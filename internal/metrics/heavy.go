package metrics

import (
	"fmt"
	"time"
)

// HeavyStatements holds the node-wide heavy-statement seat gauges returned on
// each /metrics scrape.
type HeavyStatements struct {
	Seats   int
	Running int
	Waiting int
}

// ObserveHeavyStatements makes osmia_heavy_statement_seats,
// osmia_heavy_statements_running, and osmia_heavy_statements_waiting read from
// read on each scrape of r.
func ObserveHeavyStatements(r *Registry, read func() HeavyStatements) {
	r.heavyStatements.Store(&read)
}

// RecordHeavyStatementWait observes the seat wait duration d of one heavy
// statement goroutine in osmia_heavy_statement_wait_seconds. A statement with
// parallel parts gives one observation for each goroutine that waited.
func RecordHeavyStatementWait(r *Registry, d time.Duration) {
	if r == nil || r.heavyWait == nil {
		return
	}
	r.heavyWait.Observe(max(0, d).Seconds())
}

func registerHeavy(r *Registry) error {
	load := func() HeavyStatements {
		read := r.heavyStatements.Load()
		if read == nil {
			return HeavyStatements{}
		}
		return (*read)()
	}
	if err := r.reg.RegisterOsmiaHeavyStatementSeatsFunc(func() (float64, error) {
		return float64(load().Seats), nil
	}); err != nil {
		return fmt.Errorf("register osmia_heavy_statement_seats: %w", err)
	}
	if err := r.reg.RegisterOsmiaHeavyStatementsRunningFunc(func() (float64, error) {
		return float64(load().Running), nil
	}); err != nil {
		return fmt.Errorf("register osmia_heavy_statements_running: %w", err)
	}
	if err := r.reg.RegisterOsmiaHeavyStatementsWaitingFunc(func() (float64, error) {
		return float64(load().Waiting), nil
	}); err != nil {
		return fmt.Errorf("register osmia_heavy_statements_waiting: %w", err)
	}
	var err error
	if r.heavyWait, err = r.reg.RegisterOsmiaHeavyStatementWaitSeconds(); err != nil {
		return fmt.Errorf("register osmia_heavy_statement_wait_seconds: %w", err)
	}
	return nil
}
