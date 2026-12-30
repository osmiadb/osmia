package statemachine_test

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// history is a list of committed entries in LSN order. Later entries replace
// and remove the values of earlier ones, and append to the same streams, so
// that only the LSN order builds the state of the end. A range deletion
// removes keys that earlier entries wrote, and the same entry and a later one
// write keys in the range again. No range holds the keys of the ends of the
// streams, which the State Machine writes. The last entries delete events,
// out of the order of their segments, drop a stream, and drop a stream that
// does not exist.
var history = []entry{
	{at: t0, mutations: []logentry.Mutation{put("a", "1"), put("b", "1"), emit(1, 0, "e0", "e1")}},
	{at: t0.Add(time.Second), mutations: []logentry.Mutation{put("a", "2"), del("b"), emit(1, 2, "e2"), emit(2, 0, "f0")}},
	{at: t0.Add(time.Second + time.Microsecond), mutations: []logentry.Mutation{del("a"), put("b", "3"), put("c", "1"), emit(2, 1, "f1", "f2"), emit(1, 3, "e3")}},
	{at: t0.Add(2 * time.Second), mutations: []logentry.Mutation{put("a", "4"), put("a", "5"), emit(1, 4), emit(1, 4, "e4", "e5", "e6")}},
	{at: t0.Add(3 * time.Second), mutations: []logentry.Mutation{del("c"), del("never"), put("", "empty key"), emit(3, 0, "")}},
	{at: t0.Add(3*time.Second + time.Microsecond), mutations: []logentry.Mutation{put("b", ""), emit(2, 3, "f3"), emit(3, 1, "g1")}},
	{at: t0.Add(4 * time.Second), mutations: []logentry.Mutation{put("c", "7"), delRange("a", "c"), put("a\x00", "7"), delRange("x", "y"), emit(1, 7, "e7")}},
	{at: t0.Add(4*time.Second + time.Microsecond), mutations: []logentry.Mutation{put("b", "8"), delRange("", "\x14"), delRange("\x17", "\x1d"), delRange("\x1e", "a\x00"), put("a", "8")}},
	{at: t0.Add(5 * time.Second), mutations: []logentry.Mutation{deleteEvents(1, 2, 4, 6, 7), emit(1, 8, "e8"), put("d", "9")}},
	{at: t0.Add(5*time.Second + time.Microsecond), mutations: []logentry.Mutation{dropStream(3), emit(2, 4, "f4"), deleteEvents(2, 0, 2)}},
	{at: t0.Add(6 * time.Second), mutations: []logentry.Mutation{deleteEvents(1, 0, 2, 4, 6), dropStream(9), deleteEvents(2, 2, 3)}},
}

// deleteEvents returns a StreamDelete of the stream of the ranges, each a
// start and an end.
func deleteEvents(stream logentry.StreamID, bounds ...uint64) logentry.Mutation {
	d := logentry.StreamDelete{Stream: stream}
	for i := 0; i < len(bounds); i += 2 {
		d.Ranges = append(d.Ranges, logentry.StreamPosRange{Start: logentry.StreamPos(bounds[i]), End: logentry.StreamPos(bounds[i+1])})
	}
	return d
}

// dropStream returns a StreamDelete that drops the stream.
func dropStream(stream logentry.StreamID) logentry.Mutation {
	return logentry.StreamDelete{Stream: stream, Drop: true}
}

// model is the state that a list of entries builds, applied in LSN order.
// tables holds the keys of the Table / State layer, also the end of each
// stream, which the State Machine writes. streams holds the events of each
// stream at their positions, and deleted the positions that are deleted.
type model struct {
	tables  map[string]string
	streams map[uint64][]string
	deleted map[uint64]map[uint64]bool
}

func newModel() *model {
	return &model{tables: map[string]string{}, streams: map[uint64][]string{}, deleted: map[uint64]map[uint64]bool{}}
}

// endKey returns the key of the end of the stream id.
func endKey(id uint64) string { return string(streamkey.StreamEndKey(ids.ObjectID(id))) }

// endValue returns the value of the key of the end n of a stream with no
// deleted position.
func endValue(n int) string { return string(binary.BigEndian.AppendUint64(nil, uint64(n))) }

// endOf returns the value of the key of the end of the stream id of md: the
// end, and the encoding of the deleted positions.
func (md *model) endOf(t *testing.T, id uint64) string {
	t.Helper()
	var deleted bitmap.RoaringBitmap
	for _, p := range slices.Sorted(maps.Keys(md.deleted[id])) {
		deleted.Add(p)
	}
	return string(append(binary.BigEndian.AppendUint64(nil, uint64(len(md.streams[id]))), deleted.Encode()...))
}

// apply applies the mutations of e to the model.
func (md *model) apply(t *testing.T, e entry) {
	t.Helper()
	changed := map[uint64]bool{}
	for _, eff := range e.mutations {
		switch eff := eff.(type) {
		case logentry.TablePut:
			md.tables[string(eff.Key)] = string(eff.Value)
		case logentry.TableDelete:
			delete(md.tables, string(eff.Key))
		case logentry.TableDeleteRange:
			maps.DeleteFunc(md.tables, func(k, _ string) bool {
				return k >= string(eff.Lower) && k < string(eff.Upper)
			})
		case logentry.StreamAppend:
			id := uint64(eff.Stream)
			for _, ev := range eff.Events {
				md.streams[id] = append(md.streams[id], string(ev))
			}
			if len(eff.Events) > 0 {
				changed[id] = true
			}
		case logentry.StreamDelete:
			id := uint64(eff.Stream)
			for _, r := range eff.Ranges {
				for p := r.Start; p < r.End; p++ {
					if md.deleted[id] == nil {
						md.deleted[id] = map[uint64]bool{}
					}
					md.deleted[id][uint64(p)] = true
				}
			}
			changed[id] = true
			if eff.Drop {
				delete(md.streams, id)
				delete(md.deleted, id)
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(changed)) {
		if _, ok := md.streams[id]; ok {
			md.tables[endKey(id)] = md.endOf(t, id)
		} else {
			delete(md.tables, endKey(id))
		}
	}
}

// check fails the test when the layers of m do not hold the state of the
// model, and when the applied record of the Table / State layer does not
// name lsn.
func (md *model) check(t *testing.T, m *statemachine.Machine, lsn logentry.LSN) {
	t.Helper()
	tables, streams := m.Layers()
	var keys []string
	if err := tables.Scan(nil, nil, func(key, value []byte) error {
		keys = append(keys, string(key))
		if want, ok := md.tables[string(key)]; !ok || want != string(value) {
			t.Errorf("after LSN %d, the table / state layer has %q at %q, want %q (present: %t)", lsn, value, key, want, ok)
		}
		return nil
	}); err != nil {
		t.Fatalf("Scan of the table / state layer: %v", err)
	}
	if want := slices.Sorted(maps.Keys(md.tables)); !slices.Equal(keys, want) {
		t.Errorf("after LSN %d, the table / state layer has the keys %q, want %q", lsn, keys, want)
	}
	if got := appliedLSN(t, tables); got != lsn {
		t.Errorf("after LSN %d, the applied record of the table / state layer names LSN %d", lsn, got)
	}

	if got, want := streams.Streams(), slices.Sorted(maps.Keys(md.streams)); !slices.EqualFunc(got, want, func(a logentry.StreamID, b uint64) bool { return uint64(a) == b }) {
		t.Errorf("after LSN %d, the stream layer has the streams %v, want %v", lsn, got, want)
	}
	for _, id := range slices.Sorted(maps.Keys(md.streams)) {
		var want []string
		for p, ev := range md.streams[id] {
			if !md.deleted[id][uint64(p)] {
				want = append(want, fmt.Sprint(p), ev)
			}
		}
		var got []string
		if err := streams.Scan(logentry.StreamID(id), func(pos logentry.StreamPos, ev []byte) error {
			got = append(got, fmt.Sprint(pos), string(ev))
			return nil
		}); err != nil {
			t.Fatalf("Scan of stream %d: %v", id, err)
		}
		if !slices.Equal(got, want) {
			t.Errorf("after LSN %d, stream %d has the positions and events %q, want %q", lsn, id, got, want)
		}
	}
}

// appliedLSN returns the LSN that the applied record of tables names, or 0
// when it has none.
func appliedLSN(t *testing.T, tables kv.Store) logentry.LSN {
	t.Helper()
	record, err := tables.Applied()
	if err != nil {
		t.Fatalf("Applied: %v", err)
	}
	var msg internalv1.AppliedRecord
	if err := proto.Unmarshal(record, &msg); err != nil {
		t.Fatalf("the applied record %x is not valid: %v", record, err)
	}
	return logentry.LSN(msg.GetLsn())
}

// TestApplyWritesEachEntryToBothLayersInLSNOrder applies the committed
// entries one at a time, and reads the two layers after each one. Each
// entry adds its table changes and the ends of its streams to the Table /
// State layer and its events to the Stream layer, on top of the entries
// before it.
func TestApplyWritesEachEntryToBothLayersInLSNOrder(t *testing.T) {
	m, _ := openMachine(t, vfs.NewMem(), smallSegments)
	md := newModel()
	md.check(t, m, 0)
	for i, e := range history {
		lsn := logentry.LSN(i + 1)
		applyAll(t, m, e)
		md.apply(t, e)
		md.check(t, m, lsn)
	}
}

// TestOpenStartsAgainAtTheCheckpointOfAClosedMachine closes a Machine, which
// makes a checkpoint, and opens a Machine on its directory. The second Machine
// starts at the last entry of the first, with its state, and applies the
// next entry.
func TestOpenStartsAgainAtTheCheckpointOfAClosedMachine(t *testing.T) {
	fsys := vfs.NewMem()
	first, _ := openMachine(t, fsys, smallSegments)
	applyAll(t, first, history[:3]...)
	want := digest(t, first)
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	second, _ := openMachine(t, fsys, smallSegments)
	if second.AppliedLSN() != 3 || second.LeaderTime() != opt.Some(ids.StampOf(history[2].at)) {
		t.Errorf("after Open, the state is at LSN %d with the leader time %v, want LSN 3 and %s", second.AppliedLSN(), second.LeaderTime(), history[2].at)
	}
	if got := digest(t, second); got != want {
		t.Errorf("the state digest after Open is %s, want %s", got, want)
	}
	modelAt(t, 3).check(t, second, 3)
	applyAll(t, second, history[3:]...)
	if got, want := digest(t, second), digest(t, build(t, history...)); got != want {
		t.Errorf("the state digest after the next entries is %s, want %s", got, want)
	}
}

// writeRoot writes the batch b to the Table / State layer of a Machine in the
// directory "state" on fsys, and closes the layer, which makes b durable.
func writeRoot(t *testing.T, fsys vfs.FS, b *kv.Batch) {
	t.Helper()
	if err := fsys.Mkdir("state"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	tables, err := kv.Open(fsys, "state/kv", kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{}), Group: keyspace.Group})
	if err != nil {
		t.Fatalf("kv.Open: %v", err)
	}
	if err := tables.Write(b); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := tables.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// record returns an applied record with the LSN lsn and the leader time at,
// or with no leader time when at is nil.
func record(t *testing.T, lsn uint64, at *timestamppb.Timestamp) []byte {
	t.Helper()
	return marshal(t, &internalv1.AppliedRecord{Lsn: lsn, LeaderTime: at})
}

// TestOpenRefusesARootThatIsNotValid writes a root that no Machine writes to
// the Table / State layer. Open fails, and reports corrupted data.
func TestOpenRefusesARootThatIsNotValid(t *testing.T) {
	cases := []struct {
		name  string
		batch func(t *testing.T) *kv.Batch
		// missing is true when a stream lacks events that the root names.
		missing bool
	}{
		{"a record that is not valid", func(*testing.T) *kv.Batch {
			var b kv.Batch
			b.SetApplied([]byte{0xff})
			return &b
		}, false},
		{"a record with no leader time", func(t *testing.T) *kv.Batch {
			var b kv.Batch
			b.SetApplied(record(t, 1, nil))
			return &b
		}, false},
		{"a key of an end with bytes after the stream", func(t *testing.T) *kv.Batch {
			var b kv.Batch
			b.Set([]byte(endKey(1)+"x"), []byte(endValue(1)))
			b.SetApplied(record(t, 1, timestamppb.New(t0)))
			return &b
		}, false},
		{"an end that is not 8 bytes", func(t *testing.T) *kv.Batch {
			var b kv.Batch
			b.Set([]byte(endKey(1)), []byte{1})
			b.SetApplied(record(t, 1, timestamppb.New(t0)))
			return &b
		}, false},
		{"an end of a stream with fewer events", func(t *testing.T) *kv.Batch {
			var b kv.Batch
			b.Set([]byte(endKey(1)), []byte(endValue(1)))
			b.SetApplied(record(t, 1, timestamppb.New(t0)))
			return &b
		}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fsys := vfs.NewMem()
			writeRoot(t, fsys, c.batch(t))
			m, err := statemachine.Open(fsys, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}})
			if err == nil {
				if cerr := m.Close(); cerr != nil {
					t.Errorf("Close: %v", cerr)
				}
			}
			if !errors.Is(err, statemachine.ErrDataCorrupted) || errors.Is(err, stream.ErrMissingData) != c.missing {
				t.Fatalf("Open returned %v, want an error with %v (with %v: %t)", err, statemachine.ErrDataCorrupted, stream.ErrMissingData, c.missing)
			}
		})
	}
}
