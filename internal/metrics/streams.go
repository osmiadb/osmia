package metrics

import (
	"fmt"
	"time"
)

// Stream is the numbers of the metrics osmia_stream_* of one Stream, summed
// over the shards that the node leads.
type Stream struct {
	SchemaName, StreamName string
	// Events is the number of the events that the Stream keeps, and
	// SizeBytes their size.
	Events, SizeBytes uint64
	// MaxSizeBytes is the setting max_size, when HasMaxSize is true.
	HasMaxSize   bool
	MaxSizeBytes uint64
	// UnmatchedEvents is the number of the events that match no Consumer,
	// and OldestUnmatchedAge the age of the oldest of them, when
	// HasOldestUnmatched is true.
	UnmatchedEvents    uint64
	HasOldestUnmatched bool
	OldestUnmatchedAge time.Duration
	// EmittedEvents is the number of the events that commits made final
	// since the node began to lead.
	EmittedEvents uint64
}

// ObserveStreams makes the metrics osmia_stream_events,
// osmia_stream_size_bytes, osmia_stream_max_size_bytes,
// osmia_stream_unmatched_events, osmia_stream_oldest_unmatched_age_seconds,
// and osmia_stream_emitted_events_total return the numbers that read
// returns, at each scrape: one series for each Stream. A Stream with no
// max_size has no series of osmia_stream_max_size_bytes, and a Stream with
// no unmatched event has no series of
// osmia_stream_oldest_unmatched_age_seconds. Before the server sets it, the
// metrics have no series. When read fails, /metrics answers 500.
func (r *Registry) ObserveStreams(read func() ([]Stream, error)) { r.streams.Store(&read) }

// eachStream calls fn with the numbers of each Stream.
func (r *Registry) eachStream(fn func(s Stream)) error {
	read := r.streams.Load()
	if read == nil {
		return nil
	}
	streams, err := (*read)()
	if err != nil {
		return err
	}
	for _, s := range streams {
		fn(s)
	}
	return nil
}

func (r *Registry) registerStreams() error {
	gauges := []struct {
		name     string
		register func(f func(add func(schemaName, streamName string, n float64)) error) error
		value    func(s Stream) (float64, bool)
	}{
		{"osmia_stream_events", r.reg.RegisterOsmiaStreamEventsFunc, func(s Stream) (float64, bool) { return float64(s.Events), true }},
		{"osmia_stream_size_bytes", r.reg.RegisterOsmiaStreamSizeBytesFunc, func(s Stream) (float64, bool) { return float64(s.SizeBytes), true }},
		{"osmia_stream_max_size_bytes", r.reg.RegisterOsmiaStreamMaxSizeBytesFunc, func(s Stream) (float64, bool) { return float64(s.MaxSizeBytes), s.HasMaxSize }},
		{"osmia_stream_unmatched_events", r.reg.RegisterOsmiaStreamUnmatchedEventsFunc, func(s Stream) (float64, bool) { return float64(s.UnmatchedEvents), true }},
		{"osmia_stream_oldest_unmatched_age_seconds", r.reg.RegisterOsmiaStreamOldestUnmatchedAgeSecondsFunc, func(s Stream) (float64, bool) {
			return s.OldestUnmatchedAge.Seconds(), s.HasOldestUnmatched
		}},
		{"osmia_stream_emitted_events_total", r.reg.RegisterOsmiaStreamEmittedEventsTotalFunc, func(s Stream) (float64, bool) { return float64(s.EmittedEvents), true }},
	}
	for _, g := range gauges {
		value := g.value
		err := g.register(func(add func(schemaName, streamName string, n float64)) error {
			return r.eachStream(func(s Stream) {
				if n, ok := value(s); ok {
					add(s.SchemaName, s.StreamName, n)
				}
			})
		})
		if err != nil {
			return fmt.Errorf("register %s: %w", g.name, err)
		}
	}
	return nil
}
