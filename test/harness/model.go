package harness

import (
	"bytes"
	"cmp"
	bin "encoding/binary"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// Model is the content of the Table / State layer, of the Stream layer, and
// of the Columnar Store, in a form that needs no State Machine.
type Model struct {
	// Tables maps each key of the Table / State layer to its value, without
	// the keys of the kinds columnar_part and columnar_tombstone. Those keys
	// name the files of the Columnar Store, which its steps change outside
	// the entries, so the model holds the rows of the Columnar Store in
	// their place.
	Tables map[string]string `json:"tables"`
	// Streams holds the events of each stream that has at least one
	// position, that no StreamDelete deleted, in the order of their
	// positions. A stream whose events are all deleted has an empty list.
	Streams map[logentry.StreamID][]StreamEvent `json:"streams"`
	// Columnar holds the rows of each table of the Columnar Store that has
	// at least one row, in the order of a scan: by day, and in each day by
	// the tenant ID, the time index value, and the sequence number.
	Columnar map[uint64][]columnar.Row `json:"columnar,omitempty"`
}

// StreamEvent is an event of a stream of the Stream layer at its position.
type StreamEvent struct {
	Pos  uint64 `json:"pos"`
	Data string `json:"data"`
}

// columnarKey reports whether key is of a kind that names the files of the
// Columnar Store, which the model leaves out.
func columnarKey(key []byte) bool {
	return bytes.HasPrefix(key, keys.ColumnarPart.Tag()) || bytes.HasPrefix(key, keys.ColumnarTombstone.Tag())
}

// StreamEndKey returns the key of the kind stream_end of the stream id: its
// tag, and the stream ID.
func StreamEndKey(id logentry.StreamID) string {
	return string(keyspace.StreamEndKey(uint64(id)))
}

// StreamEndValue returns the value of a key of the kind stream_end for the
// end n of a stream with no deleted position: n as 8 bytes, big endian.
func StreamEndValue(n int) string { return string(bin.BigEndian.AppendUint64(nil, uint64(n))) }

// streamEndValue returns the value of a key of the kind stream_end for the
// end n of a stream with the deleted positions: n as 8 bytes, big endian,
// and then the encoding of the positions.
func streamEndValue(n uint64, deleted stream.Positions) string {
	return string(deleted.AppendEncoding(bin.BigEndian.AppendUint64(nil, n)))
}

// ReadLayers reads every key and value of tables, without the keys that
// name the files of the Columnar Store, and every event of streams that is
// not deleted.
func ReadLayers(tables kv.Store, streams *stream.Store) (Model, error) {
	m := Model{Tables: map[string]string{}, Streams: map[logentry.StreamID][]StreamEvent{}}
	if err := tables.Scan(nil, nil, func(key, value []byte) error {
		if !columnarKey(key) {
			m.Tables[string(key)] = string(value)
		}
		return nil
	}); err != nil {
		return Model{}, fmt.Errorf("read the table / state layer: %w", err)
	}
	for _, id := range streams.Streams() {
		events := []StreamEvent{}
		if err := streams.Scan(id, func(pos uint64, event []byte) error {
			events = append(events, StreamEvent{Pos: pos, Data: string(event)})
			return nil
		}); err != nil {
			return Model{}, fmt.Errorf("read stream %d of the stream layer: %w", id, err)
		}
		m.Streams[logentry.StreamID(id)] = events
	}
	return m, nil
}

// ReadMachine reads the layers of m, as ReadLayers does, and the rows of
// its Columnar Store. It runs on the goroutine that applies the entries to
// m.
func ReadMachine(m *statemachine.Machine) (Model, error) {
	tables, streams := m.Layers()
	model, err := ReadLayers(tables, streams)
	if err != nil {
		return Model{}, err
	}
	model.Columnar = map[uint64][]columnar.Row{}
	if err := m.ScanColumnar(func(table uint64, r columnar.Row) error {
		model.Columnar[table] = append(model.Columnar[table], r)
		return nil
	}); err != nil {
		return Model{}, fmt.Errorf("read the columnar store: %w", err)
	}
	return model, nil
}

// modelStream is a stream as ModelOf builds it: the events at all of its
// positions, and the positions that are deleted.
type modelStream struct {
	events  []string
	deleted stream.Positions
}

// ModelOf applies the committed entries up to lsn to an empty Model, in the
// commit order, without a State Machine. A TablePut sets the value of its
// key, a TableDelete removes its key, a TableDeleteRange removes each key
// from its Lower up to its Upper, a StreamAppend adds its events to the end
// of its stream, and a StreamDelete deletes positions of its stream, or
// drops the stream. A ColumnarAppend adds its rows, with the LSN of its
// entry, a ColumnarDelete removes the rows of its table, or of its tenant,
// from the entries before its own, and an ExpireColumnarParts removes the
// rows of each of its days up to the highest time index value of the day,
// from the entries before its own. An entry that appends to or deletes from
// a stream also sets the key of the kind stream_end of the stream to its end
// and its deleted positions, after its other mutations, or deletes the key
// of a stream that it drops. ModelOf fails when the commits do not reach
// lsn, when a commit is not an entry, when a StreamAppend does not start at
// the end of its stream, and when a StreamDelete deletes a position at the
// end of its stream or after it.
func ModelOf(commits []Commit, lsn logentry.LSN) (Model, error) {
	m := Model{Tables: map[string]string{}, Streams: map[logentry.StreamID][]StreamEvent{}, Columnar: map[uint64][]columnar.Row{}}
	streams := map[logentry.StreamID]*modelStream{}
	var last logentry.LSN
	for _, c := range commits {
		if c.LSN > lsn {
			break
		}
		e, err := logentry.DecodeEntry(c.LSN, c.Data)
		if err != nil {
			return Model{}, err
		}
		changed := map[logentry.StreamID]bool{}
		for i, eff := range e.Mutations {
			switch eff := eff.(type) {
			case logentry.TablePut:
				m.Tables[string(eff.Key)] = string(eff.Value)
			case logentry.TableDelete:
				delete(m.Tables, string(eff.Key))
			case logentry.TableDeleteRange:
				for k := range m.Tables {
					if k >= string(eff.Lower) && k < string(eff.Upper) {
						delete(m.Tables, k)
					}
				}
			case logentry.StreamAppend:
				s := streams[eff.Stream]
				if s == nil {
					s = &modelStream{}
				}
				if n := uint64(len(s.events)); eff.Position != n {
					return Model{}, fmt.Errorf("mutation %d of %d of the entry at LSN %d appends to stream %d at position %d, and the stream has %d events", i, len(e.Mutations), c.LSN, eff.Stream, eff.Position, n)
				}
				if len(eff.Events) == 0 {
					continue
				}
				for _, ev := range eff.Events {
					s.events = append(s.events, string(ev))
				}
				streams[eff.Stream] = s
				changed[eff.Stream] = true
			case logentry.StreamDelete:
				s := streams[eff.Stream]
				for _, r := range eff.Ranges {
					if s == nil || r.End > uint64(len(s.events)) {
						return Model{}, fmt.Errorf("mutation %d of %d of the entry at LSN %d deletes the positions of stream %d up to %d, after the end of the stream", i, len(e.Mutations), c.LSN, eff.Stream, r.End)
					}
					s.deleted.Add(r.Start, r.End)
				}
				if eff.Drop {
					delete(streams, eff.Stream)
				}
				changed[eff.Stream] = true
			case logentry.ColumnarAppend:
				a, err := columnar.CheckAppend(i, len(e.Mutations), eff)
				if err != nil {
					return Model{}, fmt.Errorf("the entry at LSN %d: %w", c.LSN, err)
				}
				for _, r := range a.Rows {
					r.LSN = uint64(c.LSN)
					m.Columnar[eff.TableID] = append(m.Columnar[eff.TableID], r)
				}
			case logentry.ColumnarDelete:
				m.Columnar[eff.TableID] = slices.DeleteFunc(m.Columnar[eff.TableID], func(r columnar.Row) bool {
					return r.LSN < uint64(c.LSN) && (!eff.HasTenant || r.Tenant == eff.Tenant)
				})
			case logentry.ExpireColumnarParts:
				for _, p := range eff.Partitions {
					m.Columnar[eff.TableID] = slices.DeleteFunc(m.Columnar[eff.TableID], func(r columnar.Row) bool {
						return r.LSN < uint64(c.LSN) && columnar.DayOf(r.Time) == p.PartitionDay && r.Time <= p.MaxTimestamp
					})
				}
			default:
				return Model{}, fmt.Errorf("mutation %d of %d of the entry at LSN %d has the type %T, which the model cannot apply", i, len(e.Mutations), c.LSN, eff)
			}
		}
		for id := range changed {
			if s, ok := streams[id]; ok {
				m.Tables[StreamEndKey(id)] = streamEndValue(uint64(len(s.events)), s.deleted)
			} else {
				delete(m.Tables, StreamEndKey(id))
			}
		}
		last = c.LSN
	}
	if last != lsn {
		return Model{}, fmt.Errorf("the committed entries reach LSN %d, and the state is at LSN %d", last, lsn)
	}
	for id, s := range streams {
		events := []StreamEvent{}
		for pos, ev := range s.events {
			if !s.deleted.Contains(uint64(pos)) {
				events = append(events, StreamEvent{Pos: uint64(pos), Data: ev})
			}
		}
		m.Streams[id] = events
	}
	for table, rows := range m.Columnar {
		if len(rows) == 0 {
			delete(m.Columnar, table)
			continue
		}
		slices.SortFunc(rows, scanOrder)
	}
	return m, nil
}

// scanOrder compares the rows a and b in the order of a scan of their
// table.
func scanOrder(a, b columnar.Row) int {
	if c := cmp.Compare(columnar.DayOf(a.Time), columnar.DayOf(b.Time)); c != 0 {
		return c
	}
	if c := strings.Compare(a.Tenant, b.Tenant); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Time, b.Time); c != 0 {
		return c
	}
	return cmp.Compare(a.Seq, b.Seq)
}

// CheckModel checks TX-2 at the unit of an entry, without a State Machine.
// commits are the committed entries in LSN order. state is the state of the
// State Machine of the run, and layers is the content of its two layers.
// The layers must hold exactly what ModelOf builds from the commits up to the
// LSN of state.
//
// CheckHistory and CheckReplay build their states through the same State
// Machine as the run, so they do not see a defect that every State Machine
// repeats. CheckModel sees it.
//
// The messages name the keys and the streams, and not the values or the
// events.
func CheckModel(commits []Commit, state State, layers Model) []Violation {
	var vs []Violation
	add := func(format string, args ...any) {
		vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "TX-2", Message: fmt.Sprintf(format, args...)})
	}
	want, err := ModelOf(commits, state.LSN)
	if err != nil {
		add("the committed entries up to LSN %d build no model to compare with the layers: %v", state.LSN, err)
		return vs
	}
	keys := slices.Sorted(maps.Keys(want.Tables))
	for k := range layers.Tables {
		if _, ok := want.Tables[k]; !ok {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for _, k := range keys {
		w, inModel := want.Tables[k]
		g, inLayer := layers.Tables[k]
		switch {
		case !inLayer:
			add("the table / state layer has no value at key %q, and the committed entries up to LSN %d put one there", k, state.LSN)
		case !inModel:
			add("the table / state layer has a value at key %q, and the committed entries up to LSN %d leave no value there", k, state.LSN)
		case g != w:
			add("the table / state layer has a value of %d bytes at key %q, which is not the value of %d bytes that the committed entries up to LSN %d put there", len(g), k, len(w), state.LSN)
		}
	}
	vs = append(vs, checkColumnar(want, layers, state.LSN)...)
	ids := slices.Sorted(maps.Keys(want.Streams))
	for id := range layers.Streams {
		if _, ok := want.Streams[id]; !ok {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		w, g := want.Streams[id], layers.Streams[id]
		if len(g) != len(w) {
			add("stream %d of the stream layer has %d events, and the committed entries up to LSN %d leave %d events in it", id, len(g), state.LSN, len(w))
			continue
		}
		for i := range w {
			switch {
			case g[i].Pos != w[i].Pos:
				add("stream %d of the stream layer has an event at position %d, and the committed entries up to LSN %d leave an event at position %d in its place", id, g[i].Pos, state.LSN, w[i].Pos)
			case g[i].Data != w[i].Data:
				add("the event at position %d of stream %d of the stream layer is not the event that the committed entries up to LSN %d append there", w[i].Pos, id, state.LSN)
			default:
				continue
			}
			break
		}
	}
	return vs
}

// checkColumnar returns a violation of TX-2 for each table of the Columnar
// Store whose rows in layers are not the rows of want, the model of the
// committed entries up to lsn. A Model of the layers that has no Columnar
// holds no rows of the Columnar Store, and checkColumnar skips it.
func checkColumnar(want, layers Model, lsn logentry.LSN) []Violation {
	if layers.Columnar == nil {
		return nil
	}
	var vs []Violation
	ids := slices.Sorted(maps.Keys(want.Columnar))
	for id := range layers.Columnar {
		if _, ok := want.Columnar[id]; !ok {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		w, g := want.Columnar[id], layers.Columnar[id]
		if len(g) != len(w) {
			vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "TX-2", Message: fmt.Sprintf("table %d of the columnar store has %d rows, and the committed entries up to LSN %d leave %d", id, len(g), lsn, len(w))})
			continue
		}
		for i := range w {
			if g[i].Tenant != w[i].Tenant || g[i].Time != w[i].Time || g[i].Seq != w[i].Seq || g[i].LSN != w[i].LSN || !bytes.Equal(g[i].Value, w[i].Value) {
				vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "TX-2", Message: fmt.Sprintf("row %d of table %d of the columnar store is not the row that the committed entries up to LSN %d put there", i, id, lsn)})
				break
			}
		}
	}
	return vs
}

// hexTables returns tables with each key and each value in hexadecimal. A
// key or a value of the Table / State layer can hold bytes that are not
// UTF-8, such as the end of a stream, and a JSON string holds only UTF-8.
func hexTables(tables map[string]string) map[string]string {
	if tables == nil {
		return nil
	}
	out := make(map[string]string, len(tables))
	for k, v := range tables {
		out[hex.EncodeToString([]byte(k))] = hex.EncodeToString([]byte(v))
	}
	return out
}

// unhexTables returns the tables that hexTables wrote as hex.
func unhexTables(hexed map[string]string) (map[string]string, error) {
	if hexed == nil {
		return nil, nil
	}
	out := make(map[string]string, len(hexed))
	for k, v := range hexed {
		key, err := hex.DecodeString(k)
		if err != nil {
			return nil, fmt.Errorf("a key of the tables is not hexadecimal: %w", err)
		}
		value, err := hex.DecodeString(v)
		if err != nil {
			return nil, fmt.Errorf("a value of the tables is not hexadecimal: %w", err)
		}
		out[string(key)] = string(value)
	}
	return out, nil
}

// jsonModel is a Model as JSON holds it: its tables in hexadecimal.
type jsonModel struct {
	Tables   map[string]string                   `json:"tables"`
	Streams  map[logentry.StreamID][]StreamEvent `json:"streams"`
	Columnar map[uint64][]columnar.Row           `json:"columnar,omitempty"`
}

// MarshalJSON writes m with the keys and the values of its tables in
// hexadecimal.
func (m Model) MarshalJSON() ([]byte, error) {
	return json.Marshal(jsonModel{Tables: hexTables(m.Tables), Streams: m.Streams, Columnar: m.Columnar})
}

// UnmarshalJSON reads a Model that MarshalJSON wrote.
func (m *Model) UnmarshalJSON(b []byte) error {
	var j jsonModel
	if err := json.Unmarshal(b, &j); err != nil {
		return err
	}
	tables, err := unhexTables(j.Tables)
	if err != nil {
		return err
	}
	m.Tables, m.Streams, m.Columnar = tables, j.Streams, j.Columnar
	return nil
}
