package statemachine_test

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// entry is one entry that a test applies: a leader time and the mutations.
type entry struct {
	at        time.Time
	mutations []logentry.Mutation
}

// newMachine returns a Machine on new empty layers in memory. It closes the
// Machine at the end of the test.
func newMachine(t *testing.T) *statemachine.Machine {
	t.Helper()
	m, err := statemachine.Open(vfs.NewMem(), "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}})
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

// build applies the entries at the LSNs 1, 2, 3, and so on, to a new
// Machine.
func build(t *testing.T, entries ...entry) *statemachine.Machine {
	t.Helper()
	m := newMachine(t)
	applyAll(t, m, entries...)
	return m
}

// applyAll applies the entries to m, at the LSNs after the last one of m.
func applyAll(t *testing.T, m *statemachine.Machine, entries ...entry) {
	t.Helper()
	for _, e := range entries {
		lsn := m.AppliedLSN() + 1
		if err := m.Apply(lsn, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(e.at), Mutations: e.mutations})); err != nil {
			t.Fatalf("Apply the entry at LSN %d: %v", lsn, err)
		}
	}
}

// digest returns the state digest of m.
func digest(t *testing.T, m *statemachine.Machine) statemachine.Digest {
	t.Helper()
	d, err := m.Digest()
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	return d
}

func put(k, v string) logentry.Mutation {
	return logentry.TablePut{Key: []byte(k), Value: []byte(v)}
}

func del(k string) logentry.Mutation { return logentry.TableDelete{Key: []byte(k)} }

func delRange(lower, upper string) logentry.Mutation {
	return logentry.TableDeleteRange{Lower: []byte(lower), Upper: []byte(upper)}
}

func emit(stream logentry.StreamID, position uint64, events ...string) logentry.Mutation {
	a := logentry.StreamAppend{Stream: stream, Position: logentry.StreamPos(position)}
	for _, ev := range events {
		a.Events = append(a.Events, []byte(ev))
	}
	return a
}

// smallSegments makes a segment of the Stream layer end after about two
// events, so that the tests write many segments: a segment has a header of
// 32 bytes, and a record has 16 bytes and the event.
const smallSegments = 80

// openMachine opens a Machine in the directory "state" on fsys, with the
// segment size size of the Stream layer, on the clock of the operating
// system and on an executor of backgroundtest on that clock. It returns the
// Machine and the executor, and closes the Machine at the end of the test,
// unless the test closed it.
func openMachine(t *testing.T, fsys vfs.FS, size int64) (*statemachine.Machine, *background.Executor) {
	t.Helper()
	ex := backgroundtest.New(t, clock.Real{})
	m, err := statemachine.Open(fsys, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: ex}, StreamSegmentSize: size})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		// A test that closes the Machine itself makes this Close fail
		// with ErrClosed of the layers.
		if err := m.Close(); err != nil && (!errors.Is(err, kv.ErrClosed) || !errors.Is(err, stream.ErrClosed)) {
			t.Errorf("Close: %v", err)
		}
	})
	return m, ex
}

func TestApplyKeepsTheLSNAndTheLeaderTime(t *testing.T) {
	m := build(t, entry{at: t0}, entry{at: t0.Add(time.Second)})
	if got := m.AppliedLSN(); got != 2 {
		t.Errorf("AppliedLSN = %d, want 2", got)
	}
	if got := m.LeaderTime(); got != opt.Some(ids.StampOf(t0.Add(time.Second))) {
		t.Errorf("LeaderTime = %v, want %s", got, t0.Add(time.Second))
	}
	empty := newMachine(t)
	if empty.AppliedLSN() != 0 || empty.LeaderTime().IsSome() {
		t.Errorf("a new Machine has the LSN %d and the leader time %v, want 0 and the zero time", empty.AppliedLSN(), empty.LeaderTime())
	}
}

// TestApplyBuildsTheSameStateFromAbsoluteWrites builds the same state along
// different paths. The state digest is the same, because each mutation writes
// an absolute value.
func TestApplyBuildsTheSameStateFromAbsoluteWrites(t *testing.T) {
	t1 := t0.Add(time.Microsecond)
	want := digest(t, build(t,
		entry{at: t0, mutations: []logentry.Mutation{put("a", "1"), put("b", "2"), emit(1, 0, "x", "y")}},
		entry{at: t1, mutations: []logentry.Mutation{emit(2, 0, "z")}},
	))
	paths := []struct {
		name    string
		entries []entry
	}{
		{"keys in another order", []entry{
			{at: t0, mutations: []logentry.Mutation{put("b", "2"), emit(1, 0, "x", "y"), put("a", "1")}},
			{at: t1, mutations: []logentry.Mutation{emit(2, 0, "z")}},
		}},
		{"a value that a later put replaces", []entry{
			{at: t0, mutations: []logentry.Mutation{put("a", "0"), put("b", "2"), put("a", "1"), emit(1, 0, "x", "y")}},
			{at: t1, mutations: []logentry.Mutation{emit(2, 0, "z")}},
		}},
		{"a key that a later delete removes", []entry{
			{at: t0, mutations: []logentry.Mutation{put("a", "1"), put("c", "3"), emit(1, 0, "x")}},
			{at: t1, mutations: []logentry.Mutation{del("c"), put("b", "2"), del("never"), emit(1, 1, "y"), emit(2, 0, "z")}},
		}},
		{"keys that a later range deletion removes", []entry{
			{at: t0, mutations: []logentry.Mutation{put("a", "0"), put("a\x00", "0"), put("c", "3"), emit(1, 0, "x")}},
			{at: t1, mutations: []logentry.Mutation{delRange("a", "d"), put("a", "1"), put("b", "2"), emit(1, 1, "y"), emit(2, 0, "z")}},
		}},
		{"the events in two appends of one entry", []entry{
			{at: t0, mutations: []logentry.Mutation{put("a", "1"), put("b", "2"), emit(1, 0, "x"), emit(1, 1, "y")}},
			{at: t1, mutations: []logentry.Mutation{emit(2, 0), emit(2, 0, "z")}},
		}},
	}
	for _, p := range paths {
		t.Run(p.name, func(t *testing.T) {
			if got := digest(t, build(t, p.entries...)); got != want {
				t.Errorf("Digest = %s, want %s", got, want)
			}
		})
	}
}

// TestDigestCoversAllState changes one part of the state at a time. Each
// change gives another digest.
func TestDigestCoversAllState(t *testing.T) {
	t1 := t0.Add(time.Microsecond)
	t2 := t0.Add(2 * time.Microsecond)
	base := []entry{
		{at: t0, mutations: []logentry.Mutation{put("a", "1"), put("b", "2"), emit(1, 0, "x", "y")}},
		{at: t1, mutations: []logentry.Mutation{emit(2, 0, "z")}},
	}
	variants := []struct {
		name    string
		entries []entry
	}{
		{"the applied LSN", append(base[:2:2], entry{at: t2})},
		{"the leader time", []entry{base[0], {at: t2, mutations: base[1].mutations}}},
		{"a value", []entry{{at: t0, mutations: []logentry.Mutation{put("a", "1"), put("b", "3"), emit(1, 0, "x", "y")}}, base[1]}},
		{"a key", []entry{{at: t0, mutations: []logentry.Mutation{put("a", "1"), put("c", "2"), emit(1, 0, "x", "y")}}, base[1]}},
		{"an empty value", []entry{{at: t0, mutations: []logentry.Mutation{put("a", "1"), put("b", "2"), put("c", ""), emit(1, 0, "x", "y")}}, base[1]}},
		{"an empty key", []entry{{at: t0, mutations: []logentry.Mutation{put("", ""), put("a", "1"), put("b", "2"), emit(1, 0, "x", "y")}}, base[1]}},
		{"a key and a value that split the same bytes", []entry{{at: t0, mutations: []logentry.Mutation{put("a", "1"), put("b2", ""), emit(1, 0, "x", "y")}}, base[1]}},
		{"an event", []entry{{at: t0, mutations: []logentry.Mutation{put("a", "1"), put("b", "2"), emit(1, 0, "x", "w")}}, base[1]}},
		{"the order of the events", []entry{{at: t0, mutations: []logentry.Mutation{put("a", "1"), put("b", "2"), emit(1, 0, "y", "x")}}, base[1]}},
		{"the events that split the same bytes", []entry{{at: t0, mutations: []logentry.Mutation{put("a", "1"), put("b", "2"), emit(1, 0, "xy")}}, base[1]}},
		{"an empty event", []entry{base[0], {at: t1, mutations: []logentry.Mutation{emit(2, 0, "z", "")}}}},
		{"the stream of an event", []entry{base[0], {at: t1, mutations: []logentry.Mutation{emit(3, 0, "z")}}}},
		{"one more event", []entry{base[0], {at: t1, mutations: []logentry.Mutation{emit(2, 0, "z", "z")}}}},
	}
	want := digest(t, build(t, base...))
	seen := map[statemachine.Digest]string{want: "the base state"}
	for _, v := range variants {
		got := digest(t, build(t, v.entries...))
		if other, ok := seen[got]; ok {
			t.Errorf("the state that differs in %s has the digest %s of %s", v.name, got, other)
		}
		seen[got] = "the state that differs in " + v.name
	}
}

// TestDigestDoesNotDependOnTheSegments builds one state on segments of
// different sizes: the history, whose last entries delete events and drop a
// stream. The digest is the same, because the files are not part of the
// state, also after a checkpoint, which removes the retired segments of the
// small sizes and none of the largest.
func TestDigestDoesNotDependOnTheSegments(t *testing.T) {
	var digests []statemachine.Digest
	for _, size := range []int64{1, smallSegments, 1 << 10, stream.DefaultSegmentSize} {
		m, _ := openMachine(t, vfs.NewMem(), size)
		applyAll(t, m, history...)
		digests = append(digests, digest(t, m))
		if err := m.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		digests = append(digests, digest(t, m))
	}
	for i := 1; i < len(digests); i++ {
		if digests[i] != digests[0] {
			t.Errorf("the digests on segments of different sizes are %v, want all equal", digests)
		}
	}
}

// TestDigestCoversTheDeletedEvents builds states that differ only in which
// events are deleted. Each has another digest.
func TestDigestCoversTheDeletedEvents(t *testing.T) {
	base := entry{at: t0, mutations: []logentry.Mutation{emit(1, 0, "a", "b", "c"), emit(2, 0, "d")}}
	seen := map[statemachine.Digest]string{}
	for _, c := range []struct {
		name string
		last []logentry.Mutation
	}{
		{"no deletion", nil},
		{"the first deleted", []logentry.Mutation{deleteEvents(1, 0, 1)}},
		{"the second deleted", []logentry.Mutation{deleteEvents(1, 1, 2)}},
		{"two deleted", []logentry.Mutation{deleteEvents(1, 0, 2)}},
		{"all deleted", []logentry.Mutation{deleteEvents(1, 0, 3)}},
		{"the stream dropped", []logentry.Mutation{dropStream(1)}},
		{"the other deleted", []logentry.Mutation{deleteEvents(2, 0, 1)}},
		{"the other dropped", []logentry.Mutation{dropStream(2)}},
		{"both streams change", []logentry.Mutation{deleteEvents(1, 2, 3), deleteEvents(2, 0, 1)}},
	} {
		got := digest(t, build(t, base, entry{at: t0.Add(time.Microsecond), mutations: c.last}))
		if other, ok := seen[got]; ok {
			t.Errorf("the state with %s has the digest of the state with %s", c.name, other)
		}
		seen[got] = c.name
	}
}

func TestApplyRefusesAnEntryThatCannotFollowTheState(t *testing.T) {
	before := []entry{{at: t0, mutations: []logentry.Mutation{put("a", "1"), emit(1, 0, "x")}}}
	cases := []struct {
		name string
		lsn  logentry.LSN
		data func(t *testing.T) []byte
	}{
		{"the same LSN again", 1, encoded(entry{at: t0})},
		{"an LSN after the next one", 3, encoded(entry{at: t0})},
		{"LSN 0", 0, encoded(entry{at: t0})},
		{"data that is not an entry", 2, func(*testing.T) []byte { return []byte{0xff} }},
		{"a leader time that goes back", 2, encoded(entry{at: t0.Add(-time.Nanosecond)})},
		{"an append after the end of the stream", 2, encoded(entry{at: t0, mutations: []logentry.Mutation{emit(1, 2, "y")}})},
		{"an append before the end of the stream", 2, encoded(entry{at: t0, mutations: []logentry.Mutation{emit(1, 0, "y")}})},
		{"an append to a new stream after position 0", 2, encoded(entry{at: t0, mutations: []logentry.Mutation{emit(9, 1, "y")}})},
		{"a second append of one entry at the position of the first", 2, encoded(entry{at: t0, mutations: []logentry.Mutation{emit(1, 1, "y"), emit(1, 1, "z")}})},
		{"a bad append after a good mutation", 2, encoded(entry{at: t0, mutations: []logentry.Mutation{put("a", "2"), del("a"), emit(2, 0, "w"), emit(1, 5, "y")}})},
		{"a range deletion whose lower key is its upper key", 2, rangeEntry("a", "a")},
		{"a range deletion whose lower key is after its upper key", 2, rangeEntry("b", "a")},
		{"a range deletion with two empty keys", 2, rangeEntry("", "")},
		{"a put of the end of a stream", 2, encoded(entry{at: t0, mutations: []logentry.Mutation{put(endKey(1), "x")}})},
		{"a delete of the end of a stream", 2, encoded(entry{at: t0, mutations: []logentry.Mutation{del(endKey(1))}})},
		{"a range deletion of the ends of the streams", 2, encoded(entry{at: t0, mutations: []logentry.Mutation{delRange("", "a")}})},
		{"a range deletion that ends in an end of a stream", 2, encoded(entry{at: t0, mutations: []logentry.Mutation{delRange("\x13", endKey(0)+"\x00")}})},
		{"a deletion of a position at the end of the stream", 2, encoded(entry{at: t0, mutations: []logentry.Mutation{deleteEvents(1, 0, 2)}})},
		{"a deletion of a position of a stream with no event", 2, encoded(entry{at: t0, mutations: []logentry.Mutation{deleteEvents(5, 0, 1)}})},
		{"an append at the old end of a stream that the entry dropped", 2, encoded(entry{at: t0, mutations: []logentry.Mutation{dropStream(1), emit(1, 1, "y")}})},
		{"a deletion of a position of a stream that the entry dropped", 2, encoded(entry{at: t0, mutations: []logentry.Mutation{dropStream(1), deleteEvents(1, 0, 1)}})},
		{"a mutation of a kind that an earlier build removed", 2, reservedKindEntry},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := build(t, before...)
			want := digest(t, m)
			if err := m.Apply(c.lsn, c.data(t)); err == nil {
				t.Fatal("Apply succeeded, want an error")
			}
			if got := digest(t, m); got != want {
				t.Errorf("the failed Apply changed the state digest from %s to %s", want, got)
			}
			// The refused entry did not stop the Machine.
			applyAll(t, m, entry{at: t0.Add(time.Microsecond), mutations: []logentry.Mutation{emit(1, 1, "y")}})
		})
	}
}

// rangeEntry returns the encoding of an entry at t0 with one range deletion
// from lower up to upper. EncodeEntry refuses such an entry when lower is not
// before upper, so rangeEntry encodes the message itself.
func rangeEntry(lower, upper string) func(t *testing.T) []byte {
	return func(t *testing.T) []byte {
		r := &internalv1.TableDeleteRange{Lower: []byte(lower), Upper: []byte(upper)}
		return marshal(t, &internalv1.Entry{LeaderTime: timestamppb.New(t0), Effects: []*internalv1.Effect{
			{Kind: &internalv1.Effect_TableDeleteRange{TableDeleteRange: r}},
		}})
	}
}

// reservedKindEntry returns the encoding of an entry at t0 with one mutation
// of the kind with the field number 5 of Effect, which the build reserves
// after it removed the kind.
func reservedKindEntry(t *testing.T) []byte {
	eff := &internalv1.Effect{}
	eff.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, 5, protowire.BytesType), nil))
	return marshal(t, &internalv1.Entry{LeaderTime: timestamppb.New(t0), Effects: []*internalv1.Effect{eff}})
}

func encoded(e entry) func(t *testing.T) []byte {
	return func(t *testing.T) []byte {
		return mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(e.at), Mutations: e.mutations})
	}
}

func TestApplyRefusesAStampEqualToTheLastOne(t *testing.T) {
	m := build(t, entry{at: t0})
	if err := m.Apply(2, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0)})); err == nil {
		t.Fatal("Apply accepted a stamp equal to the last one")
	}
}

func TestApplyForwardsTableDeleteRangeElapsed(t *testing.T) {
	vc := clock.NewVirtual(clock.Real{})
	start := vc.Freeze().Now.Time()
	ex := backgroundtest.New(t, vc)
	tl := kv.LiveTimeline{
		ID:  kv.TimelineID{1},
		Now: func() time.Duration { return 15*time.Hour + max(0, vc.WallNow().Time().Sub(start)) },
	}
	m, err := statemachine.Open(vfs.NewMem(), "state", statemachine.Options{
		Tables: kv.Options{Clock: vc, Timeline: tl, Executor: ex},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{put("a", "1"), put("b", "2"), put("c", "3")}})
	if err := m.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}
	applyAll(t, m, entry{at: t0.Add(time.Second), mutations: []logentry.Mutation{
		logentry.TableDeleteRange{Lower: []byte("b"), Upper: []byte("c"), Elapsed: 10 * time.Hour},
	}})
	if err := m.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}
	st, err := m.TableStats()
	if err != nil {
		t.Fatalf("TableStats: %v", err)
	}
	if st.DeletedDataFiles != 1 || st.DeletedDataOldestAge != 10*time.Hour {
		t.Fatalf("TableStats after Elapsed=10h delete = %+v, want DeletedDataFiles=1 DeletedDataOldestAge=10h", st)
	}
}
