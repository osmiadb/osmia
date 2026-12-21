package check

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/test/harness/history"
)

// ReadLayers reads every key and value of tables, and every event of
// streams that is not deleted.
func ReadLayers(tables kv.Store, streams *stream.Store) (history.Model, error) {
	m := history.Model{Tables: map[string]string{}, Streams: map[logentry.StreamID][]history.StreamEvent{}}
	if err := tables.Scan(nil, nil, func(key, value []byte) error {
		m.Tables[string(key)] = string(value)
		return nil
	}); err != nil {
		return history.Model{}, fmt.Errorf("read the table / state layer: %w", err)
	}
	for _, id := range streams.Streams() {
		events := []history.StreamEvent{}
		if err := streams.Scan(id, func(pos logentry.StreamPos, event []byte) error {
			events = append(events, history.StreamEvent{Pos: uint64(pos), Data: string(event)})
			return nil
		}); err != nil {
			return history.Model{}, fmt.Errorf("read stream %d of the stream layer: %w", id, err)
		}
		m.Streams[logentry.StreamID(id)] = events
	}
	return m, nil
}

// ReadMachine reads the layers of m, as ReadLayers does. It runs on the
// goroutine that applies the entries to m.
func ReadMachine(m *statemachine.Machine) (history.Model, error) {
	tables, streams := m.Layers()
	return ReadLayers(tables, streams)
}
