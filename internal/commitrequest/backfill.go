package commitrequest

import "github.com/osmiadb/osmia/internal/testkit/testport"

// MaxBackfilledEvents returns the most events that one ConsumerBackfill
// gives.
func MaxBackfilledEvents() int { return int(testport.Threshold(1000, 3)) }

// MaxSeekEvents returns the most events that the entry of a ConsumerSeek
// gives.
func MaxSeekEvents() int { return int(testport.Threshold(256, 2)) }
