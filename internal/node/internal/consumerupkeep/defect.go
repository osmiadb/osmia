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
	// defectScheduleSkipsWhenDiskFull makes the transition pass keep calling
	// ScheduleFire during DISK_FULL instead of holding on BlockedDiskFull.
	defectScheduleSkipsWhenDiskFull = "schedule_skips_when_disk_full"
	// defectBackgroundPausedIgnored makes the transition pass keep running
	// autonomous consumer and schedule work while background_paused is true.
	defectBackgroundPausedIgnored = testport.BackgroundPausedIgnored
)

func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
