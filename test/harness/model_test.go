package harness_test

import (
	bin "encoding/binary"
	"maps"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/test/harness"
)

// events returns the events at the positions from first.
func events(first uint64, evs ...string) []harness.StreamEvent {
	out := []harness.StreamEvent{}
	for i, ev := range evs {
		out = append(out, harness.StreamEvent{Pos: first + uint64(i), Data: ev})
	}
	return out
}

// goodModel returns the content of the layers of goodRecord, written by
// hand: the keys, the end of each stream, and the events.
func goodModel() harness.Model {
	return harness.Model{
		Tables: map[string]string{
			"k1":                    "e",
			harness.StreamEndKey(1): harness.StreamEndValue(3),
			harness.StreamEndKey(2): harness.StreamEndValue(1),
		},
		Streams: map[logentry.StreamID][]harness.StreamEvent{1: events(0, "a.e0", "a.e1", "c.e0"), 2: events(0, "e.e0")},
	}
}

func TestModelOfAppliesTheCommittedEntriesWithoutAStateMachine(t *testing.T) {
	r := goodRecord(t)
	got, err := harness.ModelOf(r.commits, 3)
	if err != nil {
		t.Fatalf("ModelOf: %v", err)
	}
	if vs := harness.CheckModel(r.commits, r.state(t), got); len(vs) > 0 {
		t.Errorf("the model of the commits is not the model of the layers: %v", vs)
	}
	before, err := harness.ModelOf(r.commits, 1)
	if err != nil {
		t.Fatalf("ModelOf up to LSN 1: %v", err)
	}
	if len(before.Tables) != 2 || before.Tables["k1"] != "a" || before.Tables[harness.StreamEndKey(1)] != harness.StreamEndValue(2) || len(before.Streams[1]) != 2 {
		t.Errorf("ModelOf up to LSN 1 = %v, want only the mutations of the entry at LSN 1", before)
	}
}

// rangeRecord returns a record whose second entry deletes the keys from k2
// up to k5, and then puts k3 again.
func rangeRecord(t *testing.T) *record {
	t.Helper()
	r := newRecord(t)
	r.commit(t, logentry.Entry{LeaderTime: at(0), Mutations: []logentry.Mutation{put("k1", "a"), put("k2", "a"), put("k3", "a"), put("k5", "a")}})
	r.commit(t, logentry.Entry{LeaderTime: at(1), Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: []byte("k2"), Upper: []byte("k5")}, put("k3", "b")}})
	return r
}

func TestModelOfAppliesARangeDelete(t *testing.T) {
	r := rangeRecord(t)
	got, err := harness.ModelOf(r.commits, 2)
	if err != nil {
		t.Fatalf("ModelOf: %v", err)
	}
	want := map[string]string{"k1": "a", "k3": "b", "k5": "a"}
	if !maps.Equal(got.Tables, want) {
		t.Errorf("ModelOf = %v, want the tables %v", got.Tables, want)
	}
	if vs := harness.CheckModel(r.commits, r.state(t), got); len(vs) > 0 {
		t.Errorf("CheckModel found violations in the layers of the committed entries: %v", vs)
	}
}

func TestCheckModelReportsAKeyThatARangeDeleteLeaves(t *testing.T) {
	r := rangeRecord(t)
	m := harness.Model{Tables: map[string]string{"k1": "a", "k2": "a", "k3": "b", "k5": "a"}, Streams: map[logentry.StreamID][]harness.StreamEvent{}}
	wantViolations(t, harness.CheckModel(r.commits, r.state(t), m), `a value at key "k2"`, "TX-2")
}

func TestCheckModelPassesTheLayersOfTheCommittedEntries(t *testing.T) {
	r := goodRecord(t)
	if vs := harness.CheckModel(r.commits, r.state(t), goodModel()); len(vs) > 0 {
		t.Errorf("CheckModel found violations in the layers of the committed entries: %v", vs)
	}
}

func TestCheckModelReportsLayersThatDoNotHoldTheCommittedEntries(t *testing.T) {
	for _, tc := range []struct {
		name     string
		change   func(m *harness.Model)
		contains string
	}{
		{"another value", func(m *harness.Model) { m.Tables["k1"] = "ee" }, `value of 2 bytes at key "k1"`},
		{"a lost key", func(m *harness.Model) { delete(m.Tables, "k1") }, `no value at key "k1"`},
		{"a deleted key that is still there", func(m *harness.Model) { m.Tables["k2"] = "b" }, `a value at key "k2"`},
		{"a lost event", func(m *harness.Model) { m.Streams[1] = m.Streams[1][:2] }, "stream 1 of the stream layer has 2 events"},
		{"another event", func(m *harness.Model) { m.Streams[2] = events(0, "x") }, "the event at position 0 of stream 2"},
		{"an event at another position", func(m *harness.Model) { m.Streams[2] = events(1, "e.e0") }, "stream 2 of the stream layer has an event at position 1"},
		{"a stream of no committed entry", func(m *harness.Model) { m.Streams[3] = events(0, "x") }, "stream 3 of the stream layer has 1 events"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := goodRecord(t)
			m := goodModel()
			tc.change(&m)
			wantViolations(t, harness.CheckModel(r.commits, r.state(t), m), tc.contains, "TX-2")
		})
	}
}

func TestCheckModelReportsCommitsThatBuildNoModel(t *testing.T) {
	for _, tc := range []struct {
		name     string
		commits  func(t *testing.T) []harness.Commit
		contains string
	}{
		{"commits that do not reach the state", func(t *testing.T) []harness.Commit {
			return goodRecord(t).commits[:2]
		}, "the committed entries reach LSN 2"},
		{"bytes that are not an entry", func(t *testing.T) []harness.Commit {
			cs := goodRecord(t).commits
			cs[1].Data = []byte{0xff, 0xff, 0xff}
			return cs
		}, "build no model"},
		{"a deletion after the end of its stream", func(t *testing.T) []harness.Commit {
			return []harness.Commit{
				{LSN: 1, Data: encode(t, entryA)},
				{LSN: 2, Data: encode(t, logentry.Entry{LeaderTime: at(1), Mutations: []logentry.Mutation{logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 1, End: 3}}}}})},
				{LSN: 3, Data: encode(t, entryE)},
			}
		}, "deletes the positions of stream 1 up to 3, after the end of the stream"},
		{"an append that does not start at the end of its stream", func(t *testing.T) []harness.Commit {
			return []harness.Commit{
				{LSN: 1, Data: encode(t, entryA)},
				{LSN: 2, Data: encode(t, logentry.Entry{LeaderTime: at(1), Mutations: []logentry.Mutation{emit(1, 1, "x")}})},
				{LSN: 3, Data: encode(t, entryE)},
			}
		}, "appends to stream 1 at position 1, and the stream has 2 events"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := goodRecord(t)
			wantViolations(t, harness.CheckModel(tc.commits(t), r.state(t), goodModel()), tc.contains, "TX-2")
		})
	}
}

// deleteRecord returns a record whose entries append to two streams, delete
// events of one of them, and drop the other.
func deleteRecord(t *testing.T) *record {
	t.Helper()
	r := newRecord(t)
	r.commit(t, logentry.Entry{LeaderTime: at(0), Mutations: []logentry.Mutation{emit(1, 0, "a", "b", "c", "d"), emit(2, 0, "x")}})
	r.commit(t, logentry.Entry{LeaderTime: at(1), Mutations: []logentry.Mutation{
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
	got, err := harness.ModelOf(r.commits, 2)
	if err != nil {
		t.Fatalf("ModelOf: %v", err)
	}
	want := []harness.StreamEvent{{Pos: 1, Data: "b"}, {Pos: 3, Data: "d"}, {Pos: 4, Data: "e"}}
	if !slices.Equal(got.Streams[1], want) || len(got.Streams) != 1 {
		t.Errorf("ModelOf has the streams %v, want only stream 1 with %v", got.Streams, want)
	}
	if _, ok := got.Tables[harness.StreamEndKey(2)]; ok {
		t.Error("ModelOf has the end of the dropped stream 2")
	}
	if vs := harness.CheckModel(r.commits, r.state(t), got); len(vs) > 0 {
		t.Errorf("the model of the commits is not the model of the layers: %v", vs)
	}
	tables, streams := r.m.Layers()
	layers, err := harness.ReadLayers(tables, streams)
	if err != nil {
		t.Fatalf("ReadLayers: %v", err)
	}
	if vs := harness.CheckModel(r.commits, r.state(t), layers); len(vs) > 0 {
		t.Errorf("CheckModel found violations in the layers of the committed entries: %v", vs)
	}
	m := layers
	m.Streams = maps.Clone(layers.Streams)
	m.Streams[1] = append([]harness.StreamEvent{{Pos: 0, Data: "a"}}, layers.Streams[1]...)
	wantViolations(t, harness.CheckModel(r.commits, r.state(t), m), "stream 1 of the stream layer has 4 events", "TX-2")
}

// columnarRow returns an append of one row to the Append-Only table 7 of the
// tenant, with the sequence number seq, at the second sec of a day.
func columnarRow(tenant string, seq uint64, sec int64) logentry.ColumnarAppend {
	us := int64(20000)*logentry.MicrosPerDay + sec*1_000_000
	payload := bin.AppendVarint(nil, us)
	row := append(bin.AppendUvarint(bin.AppendUvarint(nil, 1), uint64(len(payload))+1), payload...)
	return logentry.ColumnarAppend{
		TableID: 7, PartitionDay: 20000, HasTenant: true, Tenant: tenant, TimeIndexColumnID: 1, FirstSeq: seq,
		Columns:    []logentry.ColumnarColumnSpec{{ColumnID: 1, Kind: uint8(internalv1.TypeKind_TYPE_KIND_TIMESTAMP)}},
		Timestamps: []int64{us},
		Rows:       [][]byte{row},
	}
}

// TestCheckModelComparesTheRowsOfTheColumnarStore commits appends, a
// deletion of a tenant, and an expiry, with checkpoints and the steps of
// the Columnar Store between them, so that the keys of the parts change
// outside the entries. The model of the entries agrees with the layers,
// and a layer that misses a row breaks CL-1.
func TestCheckModelComparesTheRowsOfTheColumnarStore(t *testing.T) {
	r := newRecord(t)
	entries := []logentry.Entry{
		{LeaderTime: at(0), Mutations: []logentry.Mutation{put("k1", "a"), columnarRow("a", 1, 1)}},
		{LeaderTime: at(1), Mutations: []logentry.Mutation{columnarRow("b", 1, 2), columnarRow("a", 2, 3)}},
		{LeaderTime: at(2), Mutations: []logentry.Mutation{columnarRow("b", 2, 4)}},
		{LeaderTime: at(3), Mutations: []logentry.Mutation{logentry.ColumnarDelete{TableID: 7, HasTenant: true, Tenant: "a"}, columnarRow("a", 3, 5)}},
		{LeaderTime: at(4), Mutations: []logentry.Mutation{logentry.ExpireColumnarParts{TableID: 7, Partitions: []logentry.ExpiredPartition{{PartitionDay: 20000, MaxTimestamp: int64(20000)*logentry.MicrosPerDay + 2_000_000}}}}},
	}
	for _, e := range entries {
		r.commit(t, e)
		if err := r.m.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		for {
			st, err := r.m.PlanColumnarStep()
			if err != nil || st == nil {
				break
			}
			err = st.Run()
			if err == nil {
				err = r.m.CommitColumnarStep(st)
			}
			st.Release()
			if err != nil {
				t.Fatalf("a step of the columnar store: %v", err)
			}
		}
	}
	layers, err := harness.ReadMachine(r.m)
	if err != nil {
		t.Fatalf("ReadMachine: %v", err)
	}
	if got := len(layers.Columnar[7]); got != 2 {
		t.Fatalf("the columnar store holds %d rows, want 2", got)
	}
	if vs := harness.CheckModel(r.commits, r.state(t), layers); len(vs) > 0 {
		t.Errorf("the model of the commits is not the model of the layers: %v", vs)
	}
	layers.Columnar[7] = layers.Columnar[7][1:]
	wantViolations(t, harness.CheckModel(r.commits, r.state(t), layers), "table 7 of the columnar store", "CL-1")
}

// TestCheckOpenedLeavesOutTheKeysOfTheColumnarStore applies an append at
// LSN 1, which flushes its rows into a part, and checks SE-1 on all the keys
// of the Table / State layer: the keys of the part are no violation, and a
// key that no entry writes is.
func TestCheckOpenedLeavesOutTheKeysOfTheColumnarStore(t *testing.T) {
	r := newRecord(t)
	r.commit(t, logentry.Entry{LeaderTime: at(0), Mutations: []logentry.Mutation{put("k1", "a"), columnarRow("a", 1, 1)}})
	tables, _ := r.m.Layers()
	opened := harness.TableState{LSN: 1, Tables: map[string]string{}}
	if err := tables.Scan(nil, nil, func(key, value []byte) error {
		opened.Tables[string(key)] = string(value)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(opened.Tables) < 2 {
		t.Fatalf("the layer has %d keys, want the keys of a part too", len(opened.Tables))
	}
	if vs := harness.CheckOpened(r.commits, opened); len(vs) > 0 {
		t.Errorf("CheckOpened reports violations in the layer of a correct Machine: %v", vs)
	}
	opened.Tables["k9"] = "x"
	wantViolations(t, harness.CheckOpened(r.commits, opened), `"k9"`, "SE-1")
}
