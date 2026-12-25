package history

import (
	"bytes"
	bin "encoding/binary"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// Commit is one committed entry, as the Journal passed it to a State
// Machine.
type Commit struct {
	LSN  logentry.LSN
	Data []byte
	// CatalogSync is true for a catalog-sync entry of a Data Shard, one whose
	// Entry.CatalogVersion advanced past that of the shard, in the unified
	// commit stream of all shards that check.BuildEpochCommits returns, which
	// keeps only some of these entries. Only BuildEpochCommits sets it. A
	// commit slice of one shard, such as one that a server run or a crash
	// point builds, leaves it false, also for a sync entry.
	CatalogSync bool
	// TerminalJobs names jobs whose terminal Meta record (0x06) physically
	// preceded a Data Shard job_progress (0x27) cleanup entry in the
	// CommitLog, even when that shard has not yet synced Meta's terminal
	// catalog version. Only check.BuildEpochCommits sets it.
	TerminalJobs []ids.JobID
}

// Model is the content of the Table / State layer and of the Stream layer,
// in a form that needs no State Machine.
type Model struct {
	// Tables maps each key of the Table / State layer to its value.
	Tables map[string]string `json:"tables"`
	// Streams holds the events of each stream that has at least one
	// position, that no StreamDelete deleted, in the order of their
	// positions. A stream whose events are all deleted has an empty list.
	Streams map[logentry.StreamID][]StreamEvent `json:"streams"`
}

// StreamEvent is an event of a stream of the Stream layer at its position.
type StreamEvent struct {
	Pos  uint64 `json:"pos"`
	Data string `json:"data"`
}

// StreamEndKey returns the key of the kind stream_end of the stream id: its
// tag, and the stream ID.
func StreamEndKey(id logentry.StreamID) string {
	return string(streamkey.StreamEndKey(id))
}

// StreamEndValue returns the value of a key of the kind stream_end for the
// end n of a stream with no deleted position: n as 8 bytes, big endian.
func StreamEndValue(n int) string { return string(bin.BigEndian.AppendUint64(nil, uint64(n))) }

// streamEndValue returns the value of a key of the kind stream_end for the
// end n of a stream with the deleted positions: n as 8 bytes, big endian,
// and then the encoding of the positions.
func streamEndValue(n uint64, deleted *bitmap.RoaringBitmap) string {
	return string(append(bin.BigEndian.AppendUint64(nil, n), deleted.Encode()...))
}

// IsColumnarKey reports whether key is a key of the projection of the
// tables, which the State Machine of each replica writes on its own, with no
// entry.
func IsColumnarKey(key []byte) bool {
	return bytes.HasPrefix(key, keys.ColumnarPart.Tag()) || bytes.HasPrefix(key, keys.ColumnarWatermark.Tag()) || bytes.HasPrefix(key, keys.ColumnarMark.Tag())
}

// modelStream is a stream as ModelOf builds it: the events at all of its
// positions, and the positions that are deleted.
type modelStream struct {
	events  []string
	deleted bitmap.RoaringBitmap
}

// ModelOf applies the committed entries up to lsn to an empty Model, in the
// commit order, without a State Machine. A TablePut sets the value of its
// key, a TableDelete removes its key, a TableDeleteRange removes each key
// from its Lower up to its Upper, a StreamAppend adds its events to the end
// of its stream, and a StreamDelete deletes positions of its stream, or
// drops the stream. An entry that appends to or deletes from a stream also
// sets the key of the kind stream_end of the stream to its end and its
// deleted positions, after its other mutations, or deletes the key of a
// stream that it drops. ModelOf fails when the commits do not reach lsn,
// when a commit is not an entry, when a StreamAppend does not start at the
// end of its stream, and when a StreamDelete deletes a position at the end of
// its stream or after it.
func ModelOf(commits []Commit, lsn logentry.LSN) (Model, error) {
	m := Model{Tables: map[string]string{}, Streams: map[logentry.StreamID][]StreamEvent{}}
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
				for _, k := range slices.Sorted(maps.Keys(m.Tables)) {
					if k >= string(eff.Lower) && k < string(eff.Upper) {
						delete(m.Tables, k)
					}
				}
			case logentry.StreamAppend:
				s := streams[eff.Stream]
				if s == nil {
					s = &modelStream{}
				}
				if n := logentry.StreamPos(len(s.events)); eff.Position != n {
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
					if s == nil || r.End > logentry.StreamPos(len(s.events)) {
						return Model{}, fmt.Errorf("mutation %d of %d of the entry at LSN %d deletes the positions of stream %d up to %d, after the end of the stream", i, len(e.Mutations), c.LSN, eff.Stream, r.End)
					}
					s.deleted.AddRange(uint64(r.Start), uint64(r.End))
				}
				if eff.Drop {
					delete(streams, eff.Stream)
				}
				changed[eff.Stream] = true
			default:
				return Model{}, fmt.Errorf("mutation %d of %d of the entry at LSN %d has the type %T, which the model cannot apply", i, len(e.Mutations), c.LSN, eff)
			}
		}
		for _, id := range slices.Sorted(maps.Keys(changed)) {
			if s, ok := streams[id]; ok {
				m.Tables[StreamEndKey(id)] = streamEndValue(uint64(len(s.events)), &s.deleted)
			} else {
				delete(m.Tables, StreamEndKey(id))
			}
		}
		last = c.LSN
	}
	if last != lsn {
		return Model{}, fmt.Errorf("the committed entries reach LSN %d, and the state is at LSN %d", last, lsn)
	}
	for _, id := range slices.Sorted(maps.Keys(streams)) {
		s := streams[id]
		events := []StreamEvent{}
		for pos, ev := range s.events {
			if !s.deleted.Contains(uint64(pos)) {
				events = append(events, StreamEvent{Pos: uint64(pos), Data: ev})
			}
		}
		m.Streams[id] = events
	}
	return m, nil
}

// CheckModel checks TX-2 at the unit of an entry, without a State Machine.
// commits are the committed entries in LSN order, lsn is the LSN of the
// state of the State Machine of the run, and layers is the content of its two
// layers. The layers must hold exactly what ModelOf builds from the commits
// up to lsn, but the keys of the projection of the tables (IsColumnarKey).
//
// A check that builds its state through the same State Machine as the run
// does not see a defect that every State Machine repeats. CheckModel sees
// it.
//
// The messages name the keys and the streams, and not the values or the
// events.
func CheckModel(commits []Commit, lsn logentry.LSN, layers Model) []Violation {
	var vs []Violation
	add := func(format string, args ...any) {
		vs = append(vs, Violation{Check: CheckNameHistory, Invariant: "TX-2", Message: fmt.Sprintf(format, args...)})
	}
	want, err := ModelOf(commits, lsn)
	if err != nil {
		add("the committed entries up to LSN %d build no model to compare with the layers: %v", lsn, err)
		return vs
	}
	keys := slices.Sorted(maps.Keys(want.Tables))
	for _, k := range slices.Sorted(maps.Keys(layers.Tables)) {
		if _, ok := want.Tables[k]; !ok {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for _, k := range keys {
		w, inModel := want.Tables[k]
		g, inLayer := layers.Tables[k]
		switch {
		case IsColumnarKey([]byte(k)):
		case !inLayer:
			add("the table / state layer has no value at key %q, and the committed entries up to LSN %d put one there", k, lsn)
		case !inModel:
			add("the table / state layer has a value at key %q, and the committed entries up to LSN %d leave no value there", k, lsn)
		case g != w:
			add("the table / state layer has a value of %d bytes at key %q, which is not the value of %d bytes that the committed entries up to LSN %d put there", len(g), k, len(w), lsn)
		}
	}
	ids := slices.Sorted(maps.Keys(want.Streams))
	for _, id := range slices.Sorted(maps.Keys(layers.Streams)) {
		if _, ok := want.Streams[id]; !ok {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		w, g := want.Streams[id], layers.Streams[id]
		if len(g) != len(w) {
			add("stream %d of the stream layer has %d events, and the committed entries up to LSN %d leave %d events in it", id, len(g), lsn, len(w))
			continue
		}
		for i := range w {
			switch {
			case g[i].Pos != w[i].Pos:
				add("stream %d of the stream layer has an event at position %d, and the committed entries up to LSN %d leave an event at position %d in its place", id, g[i].Pos, lsn, w[i].Pos)
			case g[i].Data != w[i].Data:
				add("the event at position %d of stream %d of the stream layer is not the event that the committed entries up to LSN %d append there", w[i].Pos, id, lsn)
			default:
				continue
			}
			break
		}
	}
	return vs
}

// jsonModel is a Model as JSON holds it: its tables in hexadecimal, as a
// key or a value of the Table / State layer can hold bytes that are not
// UTF-8, and a JSON string holds only UTF-8.
type jsonModel struct {
	Tables  map[string]string                   `json:"tables"`
	Streams map[logentry.StreamID][]StreamEvent `json:"streams"`
}

// MarshalJSON writes m with the keys and the values of its tables in
// hexadecimal.
func (m Model) MarshalJSON() ([]byte, error) {
	return json.Marshal(jsonModel{Tables: HexTables(m.Tables), Streams: m.Streams}, json.Deterministic(true))
}

// UnmarshalJSON reads a Model that MarshalJSON wrote.
func (m *Model) UnmarshalJSON(b []byte) error {
	var j jsonModel
	if err := json.Unmarshal(b, &j); err != nil {
		return err
	}
	tables, err := UnhexTables(j.Tables)
	if err != nil {
		return err
	}
	m.Tables, m.Streams = tables, j.Streams
	return nil
}

// HexTables returns the keys and the values of the tables of the Table /
// State layer in hexadecimal, as JSON holds them: a key or a value can hold
// bytes that are not UTF-8, and a JSON string holds only UTF-8.
func HexTables(tables map[string]string) map[string]string {
	if tables == nil {
		return nil
	}
	out := make(map[string]string, len(tables))
	for _, k := range slices.Sorted(maps.Keys(tables)) {
		v := tables[k]
		out[hex.EncodeToString([]byte(k))] = hex.EncodeToString([]byte(v))
	}
	return out
}

// UnhexTables returns the tables that HexTables wrote.
func UnhexTables(hexed map[string]string) (map[string]string, error) {
	if hexed == nil {
		return nil, nil
	}
	out := make(map[string]string, len(hexed))
	for _, k := range slices.Sorted(maps.Keys(hexed)) {
		v := hexed[k]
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
