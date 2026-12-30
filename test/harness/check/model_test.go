package check_test

import (
	"maps"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// events returns the events at the positions from first.
func events(first uint64, evs ...string) []history.StreamEvent {
	out := []history.StreamEvent{}
	for i, ev := range evs {
		out = append(out, history.StreamEvent{Pos: first + uint64(i), Data: ev})
	}
	return out
}

// goodModel returns the content of the layers of goodRecord, written by
// hand: the keys, the end of each stream, and the events.
func goodModel() history.Model {
	return history.Model{
		Tables: map[string]string{
			"k1":                    "e",
			history.StreamEndKey(1): history.StreamEndValue(3),
			history.StreamEndKey(2): history.StreamEndValue(1),
		},
		Streams: map[logentry.StreamID][]history.StreamEvent{1: events(0, "a.e0", "a.e1", "c.e0"), 2: events(0, "e.e0")},
	}
}

func TestModelOfAppliesTheCommittedEntriesWithoutAStateMachine(t *testing.T) {
	r := goodRecord(t)
	got, err := history.ModelOf(r.commits, 3)
	if err != nil {
		t.Fatalf("ModelOf: %v", err)
	}
	if vs := history.CheckModel(r.commits, r.state(t).LSN, got); len(vs) > 0 {
		t.Errorf("the model of the commits is not the model of the layers: %v", vs)
	}
	before, err := history.ModelOf(r.commits, 1)
	if err != nil {
		t.Fatalf("ModelOf up to LSN 1: %v", err)
	}
	if len(before.Tables) != 2 || before.Tables["k1"] != "a" || before.Tables[history.StreamEndKey(1)] != history.StreamEndValue(2) || len(before.Streams[1]) != 2 {
		t.Errorf("ModelOf up to LSN 1 = %v, want only the mutations of the entry at LSN 1", before)
	}
}

// rangeRecord returns a record whose second entry deletes the keys from k2
// up to k5, and then puts k3 again.
func rangeRecord(t *testing.T) *record {
	t.Helper()
	r := newRecord(t)
	r.commit(t, logentry.Entry{LeaderTime: ids.StampOf(at(0)), Mutations: []logentry.Mutation{put("k1", "a"), put("k2", "a"), put("k3", "a"), put("k5", "a")}})
	r.commit(t, logentry.Entry{LeaderTime: ids.StampOf(at(1)), Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: []byte("k2"), Upper: []byte("k5")}, put("k3", "b")}})
	return r
}

func TestModelOfAppliesARangeDelete(t *testing.T) {
	r := rangeRecord(t)
	got, err := history.ModelOf(r.commits, 2)
	if err != nil {
		t.Fatalf("ModelOf: %v", err)
	}
	want := map[string]string{"k1": "a", "k3": "b", "k5": "a"}
	if !maps.Equal(got.Tables, want) {
		t.Errorf("ModelOf = %v, want the tables %v", got.Tables, want)
	}
	if vs := history.CheckModel(r.commits, r.state(t).LSN, got); len(vs) > 0 {
		t.Errorf("CheckModel found violations in the layers of the committed entries: %v", vs)
	}
}

func TestCheckModelReportsAKeyThatARangeDeleteLeaves(t *testing.T) {
	r := rangeRecord(t)
	m := history.Model{Tables: map[string]string{"k1": "a", "k2": "a", "k3": "b", "k5": "a"}, Streams: map[logentry.StreamID][]history.StreamEvent{}}
	wantViolations(t, history.CheckModel(r.commits, r.state(t).LSN, m), `a value at key "k2"`, "TX-2")
}

func TestCheckModelPassesTheLayersOfTheCommittedEntries(t *testing.T) {
	r := goodRecord(t)
	if vs := history.CheckModel(r.commits, r.state(t).LSN, goodModel()); len(vs) > 0 {
		t.Errorf("CheckModel found violations in the layers of the committed entries: %v", vs)
	}
}

func TestCheckModelReportsLayersThatDoNotHoldTheCommittedEntries(t *testing.T) {
	for _, tc := range []struct {
		name     string
		change   func(m *history.Model)
		contains string
	}{
		{"another value", func(m *history.Model) { m.Tables["k1"] = "ee" }, `value of 2 bytes at key "k1"`},
		{"a lost key", func(m *history.Model) { delete(m.Tables, "k1") }, `no value at key "k1"`},
		{"a deleted key that is still there", func(m *history.Model) { m.Tables["k2"] = "b" }, `a value at key "k2"`},
		{"a lost event", func(m *history.Model) { m.Streams[1] = m.Streams[1][:2] }, "stream 1 of the stream layer has 2 events"},
		{"another event", func(m *history.Model) { m.Streams[2] = events(0, "x") }, "the event at position 0 of stream 2"},
		{"an event at another position", func(m *history.Model) { m.Streams[2] = events(1, "e.e0") }, "stream 2 of the stream layer has an event at position 1"},
		{"a stream of no committed entry", func(m *history.Model) { m.Streams[3] = events(0, "x") }, "stream 3 of the stream layer has 1 events"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := goodRecord(t)
			m := goodModel()
			tc.change(&m)
			wantViolations(t, history.CheckModel(r.commits, r.state(t).LSN, m), tc.contains, "TX-2")
		})
	}
}

func TestCheckModelReportsCommitsThatBuildNoModel(t *testing.T) {
	for _, tc := range []struct {
		name     string
		commits  func(t *testing.T) []history.Commit
		contains string
	}{
		{"commits that do not reach the state", func(t *testing.T) []history.Commit {
			return goodRecord(t).commits[:2]
		}, "the committed entries reach LSN 2"},
		{"bytes that are not an entry", func(t *testing.T) []history.Commit {
			cs := goodRecord(t).commits
			cs[1].Data = []byte{0xff, 0xff, 0xff}
			return cs
		}, "build no model"},
		{"a deletion after the end of its stream", func(t *testing.T) []history.Commit {
			return []history.Commit{
				{LSN: 1, Data: encode(t, entryA)},
				{LSN: 2, Data: encode(t, logentry.Entry{LeaderTime: ids.StampOf(at(1)), Mutations: []logentry.Mutation{logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 1, End: 3}}}}})},
				{LSN: 3, Data: encode(t, entryE)},
			}
		}, "deletes the positions of stream 1 up to 3, after the end of the stream"},
		{"an append that does not start at the end of its stream", func(t *testing.T) []history.Commit {
			return []history.Commit{
				{LSN: 1, Data: encode(t, entryA)},
				{LSN: 2, Data: encode(t, logentry.Entry{LeaderTime: ids.StampOf(at(1)), Mutations: []logentry.Mutation{emit(1, 1, "x")}})},
				{LSN: 3, Data: encode(t, entryE)},
			}
		}, "appends to stream 1 at position 1, and the stream has 2 events"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := goodRecord(t)
			wantViolations(t, history.CheckModel(tc.commits(t), r.state(t).LSN, goodModel()), tc.contains, "TX-2")
		})
	}
}

// deleteRecord returns a record whose entries append to two streams, delete
// events of one of them, and drop the other.
func deleteRecord(t *testing.T) *record {
	t.Helper()
	r := newRecord(t)
	r.commit(t, logentry.Entry{LeaderTime: ids.StampOf(at(0)), Mutations: []logentry.Mutation{emit(1, 0, "a", "b", "c", "d"), emit(2, 0, "x")}})
	r.commit(t, logentry.Entry{LeaderTime: ids.StampOf(at(1)), Mutations: []logentry.Mutation{
		logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}, {Start: 2, End: 3}}},
		logentry.StreamDelete{Stream: 2, Drop: true},
		emit(1, 4, "e"),
	}})
	return r
}

// TestModelOfDeletesEventsAndDropsStreams builds the model of entries that
// delete events and drop a stream. It has the events that are not deleted,
// at their positions, the end and the deleted positions of the stream, and
// nothing of the dropped stream, as the layers of a State Machine have.
func TestModelOfDeletesEventsAndDropsStreams(t *testing.T) {
	r := deleteRecord(t)
	got, err := history.ModelOf(r.commits, 2)
	if err != nil {
		t.Fatalf("ModelOf: %v", err)
	}
	want := []history.StreamEvent{{Pos: 1, Data: "b"}, {Pos: 3, Data: "d"}, {Pos: 4, Data: "e"}}
	if !slices.Equal(got.Streams[1], want) || len(got.Streams) != 1 {
		t.Errorf("ModelOf has the streams %v, want only stream 1 with %v", got.Streams, want)
	}
	if _, ok := got.Tables[history.StreamEndKey(2)]; ok {
		t.Error("ModelOf has the end of the dropped stream 2")
	}
	if vs := history.CheckModel(r.commits, r.state(t).LSN, got); len(vs) > 0 {
		t.Errorf("the model of the commits is not the model of the layers: %v", vs)
	}
	tables, streams := r.m.Layers()
	layers, err := check.ReadLayers(tables, streams)
	if err != nil {
		t.Fatalf("ReadLayers: %v", err)
	}
	if vs := history.CheckModel(r.commits, r.state(t).LSN, layers); len(vs) > 0 {
		t.Errorf("CheckModel found violations in the layers of the committed entries: %v", vs)
	}
	m := layers
	m.Streams = maps.Clone(layers.Streams)
	m.Streams[1] = append([]history.StreamEvent{{Pos: 0, Data: "a"}}, layers.Streams[1]...)
	wantViolations(t, history.CheckModel(r.commits, r.state(t).LSN, m), "stream 1 of the stream layer has 4 events", "TX-2")
}

// TestCheckOpenedReportsAKeyThatNoEntryWrites applies a put at LSN 1, and
// checks SE-1 on all the keys of the Table / State layer: the key of the put
// is no violation, and a key that no entry writes is.
func TestCheckOpenedReportsAKeyThatNoEntryWrites(t *testing.T) {
	r := newRecord(t)
	r.commit(t, logentry.Entry{LeaderTime: ids.StampOf(at(0)), Mutations: []logentry.Mutation{put("k1", "a")}})
	tables, _ := r.m.Layers()
	opened := check.TableState{LSN: 1, Tables: map[string]string{}}
	if err := tables.Scan(nil, nil, func(key, value []byte) error {
		opened.Tables[string(key)] = string(value)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if vs := check.CheckOpened(r.commits, opened); len(vs) > 0 {
		t.Errorf("CheckOpened reports violations in the layer of a correct Machine: %v", vs)
	}
	opened.Tables["k9"] = "x"
	wantViolations(t, check.CheckOpened(r.commits, opened), `"k9"`, "SE-1")
}
