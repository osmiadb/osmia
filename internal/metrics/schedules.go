package metrics

import (
	"fmt"
	"time"
)

// Schedule is the numbers of the metrics osmia_schedule_* of one Schedule.
type Schedule struct {
	SchemaName, ScheduleName string
	// Overdue is how long the next scheduled time has passed while no tick
	// was added for it, or 0.
	Overdue time.Duration
	// SkippedMissed and SkippedStillRunning count the scheduled times for
	// which the automatic firing added no tick, by reason, since the node
	// began to lead the Global Shard.
	SkippedMissed, SkippedStillRunning uint64
}

// The values of the label reason of osmia_schedule_skipped_total.
const (
	skipStillRunning = "still_running"
	skipMissed       = "missed"
)

// ObserveSchedules makes the metrics osmia_schedule_overdue_seconds and
// osmia_schedule_skipped_total return the numbers that read returns, at
// each scrape: one series for each Schedule, and for
// osmia_schedule_skipped_total one for each Schedule and reason. Before the
// server sets it, the metrics have no series. When read fails, /metrics
// answers 500.
func (r *Registry) ObserveSchedules(read func() ([]Schedule, error)) { r.schedules.Store(&read) }

// eachSchedule calls fn with the numbers of each Schedule.
func (r *Registry) eachSchedule(fn func(s Schedule)) error {
	read := r.schedules.Load()
	if read == nil {
		return nil
	}
	schedules, err := (*read)()
	if err != nil {
		return err
	}
	for _, s := range schedules {
		fn(s)
	}
	return nil
}

func (r *Registry) registerSchedules() error {
	err := r.reg.RegisterOsmiaScheduleOverdueSecondsFunc(func(add func(schemaName, scheduleName string, n float64)) error {
		return r.eachSchedule(func(s Schedule) { add(s.SchemaName, s.ScheduleName, s.Overdue.Seconds()) })
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_schedule_overdue_seconds", err)
	}
	err = r.reg.RegisterOsmiaScheduleSkippedTotalFunc(func(add func(schemaName, scheduleName, reason string, n float64)) error {
		return r.eachSchedule(func(s Schedule) {
			add(s.SchemaName, s.ScheduleName, skipStillRunning, float64(s.SkippedStillRunning))
			add(s.SchemaName, s.ScheduleName, skipMissed, float64(s.SkippedMissed))
		})
	})
	if err != nil {
		return fmt.Errorf("register %s: %w", "osmia_schedule_skipped_total", err)
	}
	return nil
}
