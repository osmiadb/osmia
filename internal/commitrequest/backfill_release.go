//go:build !osmiatest

package commitrequest

const (
	// MaxBackfilledEvents is the most events that one ConsumerBackfill gives.
	MaxBackfilledEvents = 1000
	// MaxSeekEvents is the most events that the entry of a ConsumerSeek
	// gives.
	MaxSeekEvents = 256
)
