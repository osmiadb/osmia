package statemachine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// stateItem is one item of the state of a Machine: a part that the state
// digest hashes.
type stateItem struct {
	name string
	// field is the field of Machine that holds the item.
	field string
	// read returns the item in m, as a value that reflect.DeepEqual compares.
	read func(t *testing.T, m *Machine) any
	// change changes the item in m, whose disk is fsys, and no other item.
	change func(t *testing.T, m *Machine, fsys vfs.FS)
}

// stateItems are the items of the state. A field of Machine that holds a part
// of the state has one or more items here.
var stateItems = []stateItem{
	{
		name:   "the applied LSN",
		field:  "applied",
		read:   func(_ *testing.T, m *Machine) any { return m.applied },
		change: func(_ *testing.T, m *Machine, _ vfs.FS) { m.applied++ },
	},
	{
		name:  "the leader time",
		field: "leaderTime",
		read:  func(_ *testing.T, m *Machine) any { return m.leaderTime },
		change: func(_ *testing.T, m *Machine, _ vfs.FS) {
			v, _ := m.leaderTime.Get()
			m.leaderTime = opt.Some(v.Next())
		},
	},
	{
		name:   "the catalog version",
		field:  "catalog",
		read:   func(_ *testing.T, m *Machine) any { return m.catalog },
		change: func(_ *testing.T, m *Machine, _ vfs.FS) { m.catalog++ },
	},
	{
		name:   "a key of the Table / State layer",
		field:  "tables",
		read:   readTables,
		change: func(t *testing.T, m *Machine, _ vfs.FS) { writeTable(t, m, "b", "1") },
	},
	{
		name:   "a value of the Table / State layer",
		field:  "tables",
		read:   readTables,
		change: func(t *testing.T, m *Machine, _ vfs.FS) { writeTable(t, m, "a", "2") },
	},
	{
		name:   "a stream of the Stream layer",
		field:  "streams",
		read:   readStreams,
		change: func(t *testing.T, m *Machine, _ vfs.FS) { appendEvents(t, m, 8, 0, "e") },
	},
	{
		name:   "the number of events of a stream",
		field:  "streams",
		read:   readStreams,
		change: func(t *testing.T, m *Machine, _ vfs.FS) { appendEvents(t, m, 3, uint64(m.streams.Load().Len(3)), "e") },
	},
	{
		name:  "an event of a stream",
		field: "streams",
		read:  readStreams,
		change: func(t *testing.T, _ *Machine, fsys vfs.FS) {
			// The second event of stream 3 is "e1", after the header of
			// the first segment and the record of "e0". A record of the
			// same position and size with a good checksum takes its place.
			writeRecord(t, fsys, "state/streams/00000000000000000003/00000000000000000000-00000000.seg", 32+18, 1, "f1")
		},
	},
}

// notState holds each field of Machine that is not a part of the state, and
// why.
var notState = map[string]string{
	"views":        "the Views read the Table / State layer, which is an item of the state",
	"failed":       "a Machine with a failed write has no digest",
	"closed":       "a closed Machine has no state to read",
	"fsys":         "the disk holds the layers, which are items of the state",
	"dir":          "the directory holds the layers, which are items of the state",
	"tablesOpts":   "the options of the Table / State layer do not change what it holds",
	"streamsOpts":  "the options of the Stream layer do not change what it holds",
	"broken":       "a Machine whose layer broke writes nothing more, as after a failed write",
	"onBroken":     "the callback of a broken layer does not change the state",
	"colOpts":      "the options of the Columnar Store do not change what it holds",
	"col":          "the Columnar Store and its keys are a projection of the Table / State layer that each replica builds on its own, which the digest skips",
	"catalogOnly":  "the options of the Machine do not change what its layers hold",
	"files":        "the pool of the open files keeps files open for reads, and does not change what the layers hold",
	"rangeDeletes": "the monotonic counter of applied range deletes only wakes disk space refresh, and is not part of the durable state",
}

// TestEachFieldOfAMachineIsAnItemOfTheStateOrNot fails when a field of
// Machine is neither an item of the state nor in notState. A new field of the
// state then fails the test until the test has an item for it, and so until
// the test checks that the digest holds it.
func TestEachFieldOfAMachineIsAnItemOfTheStateOrNot(t *testing.T) {
	items := map[string]bool{}
	for _, item := range stateItems {
		items[item.field] = true
	}
	fields := map[string]bool{}
	for f := range reflect.TypeFor[Machine]().Fields() {
		fields[f.Name] = true
		if items[f.Name] == (notState[f.Name] != "") {
			t.Errorf("the field %s of Machine is an item of the state and also not a part of it, or neither; add an item of the state for it, or say in notState why it is not a part of the state", f.Name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(items)) {
		if !fields[name] {
			t.Errorf("an item of the state names the field %s, which Machine does not have", name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(notState)) {
		if !fields[name] {
			t.Errorf("notState names the field %s, which Machine does not have", name)
		}
	}
}

// TestEachItemOfTheStateIsInTheDigest builds a state in which every item has
// a value. It changes one item at a time. The digest must change. The tests
// of Open check that the durable state keeps each item.
func TestEachItemOfTheStateIsInTheDigest(t *testing.T) {
	m, _ := fullState(t)
	base := stateDigest(t, m)
	for _, item := range stateItems {
		t.Run(item.name, func(t *testing.T) {
			m, fsys := fullState(t)
			before := item.read(t, m)
			item.change(t, m, fsys)
			if reflect.DeepEqual(item.read(t, m), before) {
				t.Fatalf("the change of %s does not change it", item.name)
			}
			if stateDigest(t, m) == base {
				t.Errorf("a change of %s does not change the state digest", item.name)
			}
		})
	}
}

// fullState returns a Machine in which every item of the state has a value
// that is not the zero value. It fails the test when an item has the zero
// value, so that each change of an item changes a value that is there.
func fullState(t *testing.T) (*Machine, vfs.FS) {
	t.Helper()
	fsys := vfs.NewMem()
	m := openState(t, fsys)
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime:     ids.StampOf(time.Date(2026, 12, 1, 9, 0, 0, 5, time.UTC)),
		CatalogVersion: 1,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: []byte("a"), Value: []byte("1")},
			logentry.StreamAppend{Stream: 3, Position: 0, Events: [][]byte{[]byte("e0"), []byte("e1")}},
		},
	})
	if err != nil {
		t.Fatalf("EncodeEntry: %v", err)
	}
	if err := m.Apply(1, data); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	for _, item := range stateItems {
		if v := reflect.ValueOf(item.read(t, m)); v.IsZero() || v.Kind() == reflect.Slice && v.Len() == 0 {
			t.Fatalf("%s has the zero value in the full state; give it a value", item.name)
		}
	}
	return m, fsys
}

// openState returns a Machine on new empty layers on fsys. It closes the
// Machine at the end of the test.
func openState(t *testing.T, fsys vfs.FS) *Machine {
	t.Helper()
	m, err := Open(fsys, "state", Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return m
}

func stateDigest(t *testing.T, m *Machine) Digest {
	t.Helper()
	d, err := m.Digest()
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	return d
}

// readTables returns each key and value of the Table / State layer, in the
// order of the keys.
func readTables(t *testing.T, m *Machine) any {
	t.Helper()
	var out [][2]string
	err := m.tables.Scan(nil, nil, func(key, value []byte) error {
		out = append(out, [2]string{string(key), string(value)})
		return nil
	})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	return out
}

// readStreams returns the events of each stream of the Stream layer that
// are not deleted, each after its position.
func readStreams(t *testing.T, m *Machine) any {
	t.Helper()
	out := map[uint64][]string{}
	streams := m.streams.Load()
	for _, id := range streams.Streams() {
		events := []string{}
		if err := streams.Scan(id, func(pos logentry.StreamPos, event []byte) error {
			events = append(events, fmt.Sprint(pos), string(bytes.Clone(event)))
			return nil
		}); err != nil {
			t.Fatalf("Scan the stream %d: %v", id, err)
		}
		out[uint64(id)] = events
	}
	return out
}

// writeTable sets the key to the value in the Table / State layer of m.
func writeTable(t *testing.T, m *Machine, key, value string) {
	t.Helper()
	var b kv.Batch
	b.Set([]byte(key), []byte(value))
	if err := m.tables.Write(&b); err != nil {
		t.Fatalf("Write: %v", err)
	}
}

// appendEvents appends events to the stream id of m at position.
func appendEvents(t *testing.T, m *Machine, id, position uint64, events ...string) {
	t.Helper()
	var evs [][]byte
	for _, e := range events {
		evs = append(evs, []byte(e))
	}
	if err := m.streams.Load().Append(logentry.StreamID(id), logentry.StreamPos(position), slices.Clip(evs)); err != nil {
		t.Fatalf("Append: %v", err)
	}
}

// writeRecord writes the record of the event at the position pos at the
// offset off of the segment at path: the position, the length, the bytes,
// and the checksum.
func writeRecord(t *testing.T, fsys vfs.FS, path string, off int64, pos uint64, event string) {
	t.Helper()
	record := binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint64(nil, pos), uint32(len(event)))
	record = append(record, event...)
	record = binary.BigEndian.AppendUint32(record, crc32.Checksum(record, crc32.MakeTable(crc32.Castagnoli)))
	f, err := fsys.OpenReadWrite(path)
	if err != nil {
		t.Fatalf("OpenReadWrite: %v", err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()
	if _, err := f.WriteAt(record, off); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
}

// TestMachineFailedAndBrokenRemainDistinct verifies that broken (a layer break
// reported by another goroutine) stops writes while leaving Digest readable,
// whereas failed (a failed write of an entry) stops Digest with the failed
// write error and takes precedence in failure().
func TestMachineFailedAndBrokenRemainDistinct(t *testing.T) {
	m, err := Open(vfs.NewMem(), "state", Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	errFailed := errors.New("write failed")
	t.Cleanup(func() {
		if err := m.Close(); !errors.Is(err, errFailed) {
			t.Errorf("Close = %v, want %v", err, errFailed)
		}
	})
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime:     ids.StampOf(time.Date(2026, 12, 1, 9, 0, 0, 5, time.UTC)),
		CatalogVersion: 1,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: []byte("a"), Value: []byte("1")},
		},
	})
	if err != nil {
		t.Fatalf("EncodeEntry: %v", err)
	}
	if err := m.Apply(1, data); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	base := stateDigest(t, m)

	errBroken := errors.New("layer broke")
	m.onBroken(errBroken)
	if got := m.failure(); !errors.Is(got, errBroken) {
		t.Fatalf("failure() with broken only = %v, want %v", got, errBroken)
	}
	if got := stateDigest(t, m); got != base {
		t.Fatalf("Digest() with broken only = %s, want %s", got, base)
	}
	entryData, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: ids.StampOf(time.Date(2026, 12, 1, 9, 0, 1, 0, time.UTC)),
	})
	if err != nil {
		t.Fatalf("EncodeEntry: %v", err)
	}
	if err := m.Apply(2, entryData); !errors.Is(err, errBroken) {
		t.Fatalf("Apply() with broken only = %v, want %v", err, errBroken)
	}

	m.fail(errFailed)
	if got := m.failure(); !errors.Is(got, errFailed) {
		t.Fatalf("failure() with failed and broken = %v, want %v", got, errFailed)
	}
	_, derr := m.Digest()
	if !errors.Is(derr, errFailed) || !strings.Contains(derr.Error(), "a write of the entry at LSN") {
		t.Fatalf("Digest() with failed set = %v, want %v mentioning failed write", derr, errFailed)
	}
}
