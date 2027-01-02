package metrics

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/opt"
)

// The values of the label object_type of the metrics of the Streams, the
// Events, the Queues, the Consumers, and the Schedules.
const (
	ObjectStream   = "STREAM"
	ObjectEvent    = "EVENT"
	ObjectQueue    = "QUEUE"
	ObjectConsumer = "CONSUMER"
	ObjectSchedule = "SCHEDULE"
)

// Buffer is the numbers of the metrics osmia_buffer_* and
// osmia_emitted_events_total of one Stream, Event, Queue, or Schedule, summed
// over the shards that the node leads. The events of a Schedule are its ticks
// that are not settled.
type Buffer struct {
	// ObjectType is ObjectStream, ObjectEvent, ObjectQueue, or ObjectSchedule.
	ObjectType, SchemaName, ObjectName string
	// Events is the number of the events that the Stream or the Queue
	// keeps, and SizeBytes their size.
	Events, SizeBytes uint64
	// MaxSizeBytes is the setting max_bytes, when set.
	MaxSizeBytes opt.Val[uint64]
	// EmittedEvents is the number of the events that entries emitted since
	// the node began to lead. An event that an INSERT INTO dead_letters()
	// puts in a DLQ is not emitted.
	EmittedEvents uint64
}

// ObserveBuffers makes the metrics osmia_buffer_events,
// osmia_buffer_size_bytes, osmia_buffer_max_size_bytes, and
// osmia_emitted_events_total return the numbers that read returns, at each
// scrape: one series for each Stream and each Queue. One with no max_bytes
// has no series of osmia_buffer_max_size_bytes. Before the server sets it,
// the metrics have no series. When read fails, /metrics answers 500.
func (r *Registry) ObserveBuffers(read func() ([]Buffer, error)) { r.buffers.Store(&read) }

// eachBuffer calls fn with the numbers of each Stream and each Queue.
func (r *Registry) eachBuffer(fn func(b Buffer)) error {
	read := r.buffers.Load()
	if read == nil {
		return nil
	}
	buffers, err := (*read)()
	if err != nil {
		return err
	}
	for _, b := range buffers {
		fn(b)
	}
	return nil
}

func (r *Registry) registerBuffers() error {
	gauges := []struct {
		name     string
		register func(f func(add func(objectType, schemaName, objectName string, n float64)) error) error
		value    func(b Buffer) (float64, bool)
	}{
		{"osmia_buffer_events", r.reg.RegisterOsmiaBufferEventsFunc, func(b Buffer) (float64, bool) { return float64(b.Events), true }},
		{"osmia_buffer_size_bytes", r.reg.RegisterOsmiaBufferSizeBytesFunc, func(b Buffer) (float64, bool) { return float64(b.SizeBytes), true }},
		{"osmia_buffer_max_size_bytes", r.reg.RegisterOsmiaBufferMaxSizeBytesFunc, func(b Buffer) (float64, bool) {
			n, ok := b.MaxSizeBytes.Get()
			return float64(n), ok
		}},
		{"osmia_emitted_events_total", r.reg.RegisterOsmiaEmittedEventsTotalFunc, func(b Buffer) (float64, bool) { return float64(b.EmittedEvents), true }},
	}
	for _, g := range gauges {
		value := g.value
		err := g.register(func(add func(objectType, schemaName, objectName string, n float64)) error {
			return r.eachBuffer(func(b Buffer) {
				if n, ok := value(b); ok {
					add(b.ObjectType, b.SchemaName, b.ObjectName, n)
				}
			})
		})
		if err != nil {
			return fmt.Errorf("register %s: %w", g.name, err)
		}
	}
	return nil
}
