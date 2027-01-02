package consumerupkeep

import "github.com/osmiadb/osmia/internal/testkit/testport"

const (
	// defectConsumerColdStartIgnoresInflight makes the transition pass skip
	// expiring deliveries of a Consumer whose state has not been loaded yet.
	defectConsumerColdStartIgnoresInflight = "consumer_cold_start_ignores_inflight"
	// defectBackgroundPausedIgnored makes the transition pass keep running
	// autonomous consumer work while background_paused is true.
	defectBackgroundPausedIgnored = testport.BackgroundPausedIgnored
)

func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
