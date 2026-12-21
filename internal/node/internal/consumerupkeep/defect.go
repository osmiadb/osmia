package consumerupkeep

import "github.com/osmiadb/osmia/internal/testkit/testport"

const (
	// defectConsumerColdStartIgnoresInflight makes the transition pass skip
	// expiring deliveries of a Consumer whose state has not been loaded yet.
	defectConsumerColdStartIgnoresInflight = "consumer_cold_start_ignores_inflight"
	// defectScheduleFiresBeforeScheduledAt makes the transition pass fire a
	// Schedule before its next scheduled time arrives.
	defectScheduleFiresBeforeScheduledAt = "schedule_fires_before_scheduled_at"
	// defectScheduleFiresWhilePaused makes the transition pass fire a paused
	// Schedule.
	defectScheduleFiresWhilePaused = "schedule_fires_while_paused"
)

func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
