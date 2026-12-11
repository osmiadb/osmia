package statemachine_test

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// view returns a View of the state of m, and fails the test on an error.
func view(t *testing.T, m *statemachine.Machine) *statemachine.View {
	t.Helper()
	v, err := m.Views().View()
	if err != nil {
		t.Fatalf("View: %v", err)
	}
	return v
}

// closeView closes v, and fails the test on an error.
func closeView(t *testing.T, v *statemachine.View) {
	t.Helper()
	if err := v.Close(); err != nil {
		t.Errorf("Close of the View: %v", err)
	}
}

// isClosed reports whether ch is closed, without waiting. The code of the
// State Machine has no select, so isClosed tries one receive through
// reflect. Nothing sends on ch, so a receive that does not wait finds ch
// closed.
func isClosed(ch <-chan struct{}) bool {
	received, _ := reflect.ValueOf(ch).TryRecv()
	return received.IsValid()
}

// modelAt returns the model of the first n entries of the history.
func modelAt(t *testing.T, n int) *model {
	t.Helper()
	md := newModel()
	for _, e := range history[:n] {
		md.apply(t, e)
	}
	return md
}

// checkView fails the test when v does not read the tables and the events of
// md at lsn.
func checkView(t *testing.T, v *statemachine.View, md *model, lsn logentry.LSN) {
	t.Helper()
	for _, id := range []uint64{1, 2, 3, 9} {
		for pos := range uint64(12) {
			got, err := v.StreamEvent(logentry.StreamID(id), pos)
			events := md.streams[id]
			if pos < uint64(len(events)) && !md.deleted[id][pos] {
				if err != nil || string(got) != events[pos] {
					t.Errorf("StreamEvent(%d, %d) of the View at LSN %d = %q, %v, want %q", id, pos, v.LSN(), got, err, events[pos])
				}
			} else if !errors.Is(err, statemachine.ErrNoEvent) {
				t.Errorf("StreamEvent(%d, %d) of the View at LSN %d = %q, %v, want %v", id, pos, v.LSN(), got, err, statemachine.ErrNoEvent)
			}
		}
	}
	if v.LSN() != lsn {
		t.Errorf("the View is at LSN %d, want LSN %d", v.LSN(), lsn)
	}
	got := map[string]string{}
	var forward, reverse []string
	if err := v.Scan(nil, nil, func(key, value []byte) error {
		got[string(key)] = string(value)
		forward = append(forward, string(key)+"="+string(value))
		return nil
	}); err != nil {
		t.Fatalf("Scan of the View: %v", err)
	}
	if !maps.Equal(got, md.tables) {
		t.Errorf("the View at LSN %d reads %q, want %q", v.LSN(), got, md.tables)
	}
	if err := v.ScanReverse(nil, nil, func(key, value []byte) error {
		reverse = append(reverse, string(key)+"="+string(value))
		return nil
	}); err != nil {
		t.Fatalf("ScanReverse of the View: %v", err)
	}
	slices.Reverse(forward)
	if !slices.Equal(reverse, forward) {
		t.Errorf("ScanReverse of the View at LSN %d gave %q, want %q", v.LSN(), reverse, forward)
	}
	// The keys that any entry of the history writes, and one that none
	// writes.
	keys := []string{"never"}
	for _, e := range history {
		for _, eff := range e.mutations {
			if p, ok := eff.(logentry.TablePut); ok {
				keys = append(keys, string(p.Key))
			}
		}
	}
	for _, k := range keys {
		value, found, err := v.Get([]byte(k))
		want, ok := md.tables[k]
		if err != nil || found != ok || string(value) != want {
			t.Errorf("Get(%q) of the View at LSN %d = %q, %t, %v, want %q, %t", k, v.LSN(), value, found, err, want, ok)
		}
	}
}

// TestAViewReadsTheStateAtItsLSNWhileTheMachineAppliesLaterEntries takes a
// View after each entry of the history, and then applies the later entries
// and makes a checkpoint, which moves the data to the files of the disk. The
// later entries replace values, delete keys, and delete ranges. The View
// still reads the state at its LSN, and a new View reads the last state.
func TestAViewReadsTheStateAtItsLSNWhileTheMachineAppliesLaterEntries(t *testing.T) {
	for k := range len(history) + 1 {
		t.Run(fmt.Sprintf("a view at LSN %d", k), func(t *testing.T) {
			m, _ := openMachine(t, vfs.NewMem(), smallSegments)
			applyAll(t, m, history[:k]...)
			v := view(t, m)
			defer closeView(t, v)
			applyAll(t, m, history[k:]...)
			if err := m.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			checkView(t, v, modelAt(t, k), logentry.LSN(k))

			last := view(t, m)
			defer closeView(t, last)
			checkView(t, last, modelAt(t, len(history)), logentry.LSN(len(history)))
		})
	}
}

// TestWaitClosesWhenTheMachineAppliesTheEntry waits for LSNs before the
// Machine applies their entries. Each channel closes when the Machine
// applied its entry, and not before.
func TestWaitClosesWhenTheMachineAppliesTheEntry(t *testing.T) {
	m := newMachine(t)
	views := m.Views()
	if !isClosed(views.Wait(0)) {
		t.Error("Wait(0) of a new Machine is open, want it closed: the empty state is the state at LSN 0")
	}
	first, second := views.Wait(1), views.Wait(2)
	if isClosed(first) || isClosed(second) {
		t.Fatal("a channel of Wait is closed before the Machine applied its entry")
	}
	applyAll(t, m, history[0])
	if !isClosed(first) || isClosed(second) {
		t.Fatalf("after LSN 1, the channels of Wait(1) and Wait(2) are closed: %t and %t, want true and false", isClosed(first), isClosed(second))
	}
	if lsn, err := views.Applied(); lsn != 1 || err != nil {
		t.Errorf("Applied = %d, %v after LSN 1, want 1 and no error", lsn, err)
	}
	applyAll(t, m, history[1])
	if !isClosed(second) || !isClosed(views.Wait(2)) {
		t.Error("after LSN 2, a channel of Wait(2) is open, want it closed")
	}
	v := view(t, m)
	defer closeView(t, v)
	checkView(t, v, modelAt(t, 2), 2)
}

// TestViewsFailAfterTheMachineCloses closes a Machine while a View is open
// and a channel of Wait waits. The channel closes, the Views and the View
// fail, and the Close of the Machine succeeds.
func TestViewsFailAfterTheMachineCloses(t *testing.T) {
	m, err := statemachine.Open(vfs.NewMem(), "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	applyAll(t, m, history[0])
	views := m.Views()
	v := view(t, m)
	waits := views.Wait(5)
	if err := m.Close(); err != nil {
		t.Fatalf("Close of the Machine with an open View: %v", err)
	}
	if !isClosed(waits) {
		t.Error("the channel of Wait is open after Close, want it closed")
	}
	if _, err := views.View(); !errors.Is(err, statemachine.ErrClosed) {
		t.Errorf("View after Close returned %v, want an error with %v", err, statemachine.ErrClosed)
	}
	if _, err := views.Applied(); !errors.Is(err, statemachine.ErrClosed) {
		t.Errorf("Applied after Close returned %v, want an error with %v", err, statemachine.ErrClosed)
	}
	if !isClosed(views.Wait(6)) {
		t.Error("Wait after Close returned an open channel, want a closed one")
	}
	calls := []struct {
		name string
		err  error
	}{
		{"Get", func() error { _, _, err := v.Get([]byte("a")); return err }()},
		{"Scan", v.Scan(nil, nil, func([]byte, []byte) error { return nil })},
		{"ScanReverse", v.ScanReverse(nil, nil, func([]byte, []byte) error { return nil })},
		{"Close", v.Close()},
	}
	for _, c := range calls {
		if !errors.Is(c.err, kv.ErrClosed) {
			t.Errorf("%s of a View after Close of the Machine returned %v, want an error with %v", c.name, c.err, kv.ErrClosed)
		}
	}
}

// TestViewsStartAtTheLSNOfTheRoot opens a Machine on the directory of a
// closed Machine. Its Views give the state at the LSN of the root at once, with
// the leader time of the entry at that LSN.
func TestViewsStartAtTheLSNOfTheRoot(t *testing.T) {
	fsys := vfs.NewMem()
	first, _ := openMachine(t, fsys, smallSegments)
	applyAll(t, first, history[:4]...)
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	m, _ := openMachine(t, fsys, smallSegments)
	views := m.Views()
	if !isClosed(views.Wait(4)) {
		t.Error("after Open at LSN 4, the channel of Wait(4) is open, want it closed")
	}
	if lsn, err := views.Applied(); lsn != 4 || err != nil {
		t.Errorf("Applied = %d, %v after Open, want 4 and no error", lsn, err)
	}
	if at := views.LeaderTime(); !at.Equal(history[3].at) {
		t.Errorf("LeaderTime after Open = %v, want %v", at, history[3].at)
	}
	v := view(t, m)
	defer closeView(t, v)
	checkView(t, v, modelAt(t, 4), 4)
}

// TestViewsGiveWholeEntriesWhileTheMachineApplies applies entries on one
// goroutine while other goroutines take Views. Each entry deletes the range
// of the keys of the test, and writes its LSN to each key. So each View reads
// one entry whole: every key holds the LSN of the View. A channel of Wait
// that closed before a View was taken promises a View at its LSN or after.
func TestViewsGiveWholeEntriesWhileTheMachineApplies(t *testing.T) {
	const entries, readers, viewsPerReader, keys = 100, 4, 200, 3
	var data [][]byte
	for n := 1; n <= entries; n++ {
		mutations := []logentry.Mutation{delRange("k", "l")}
		for k := range keys {
			mutations = append(mutations, put(fmt.Sprintf("k%d", k), strconv.Itoa(n)))
		}
		data = append(data, mustEncode(t, logentry.Entry{LeaderTime: t0, Mutations: mutations}))
	}
	m := newMachine(t)
	err := testworkers.Start(1+readers, func(i int) error {
		if i == 0 {
			for n, d := range data {
				if err := m.Apply(logentry.LSN(n+1), d); err != nil {
					return err
				}
			}
			return nil
		}
		for j := range viewsPerReader {
			lsn := logentry.LSN(1 + (i*viewsPerReader+j)%entries)
			done, err := checkWholeEntry(m.Views(), lsn, entries, keys)
			if err != nil || done {
				return err
			}
		}
		return nil
	}).Wait()
	if err != nil {
		t.Fatal(err)
	}
}

// checkWholeEntry checks one View of views, and reports whether it is at the
// LSN last. It fails when the View does not read one entry whole, or when the
// channel of Wait(lsn) closed before the View, and the View is before lsn.
func checkWholeEntry(views *statemachine.Views, lsn, last logentry.LSN, keys int) (done bool, err error) {
	waited := isClosed(views.Wait(lsn))
	v, err := views.View()
	if err != nil {
		return false, fmt.Errorf("View: %w", err)
	}
	defer func() {
		if cerr := v.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("Close of the View: %w", cerr))
		}
	}()
	if waited && v.LSN() < lsn {
		return false, fmt.Errorf("after the channel of Wait(%d) closed, View returned a View at LSN %d", lsn, v.LSN())
	}
	var got []string
	if err := v.Scan(nil, nil, func(key, value []byte) error {
		got = append(got, string(key)+"="+string(value))
		return nil
	}); err != nil {
		return false, fmt.Errorf("Scan of the View at LSN %d: %w", v.LSN(), err)
	}
	var want []string
	if v.LSN() > 0 {
		for k := range keys {
			want = append(want, fmt.Sprintf("k%d=%d", k, v.LSN()))
		}
	}
	if !slices.Equal(got, want) {
		return false, fmt.Errorf("the View at LSN %d reads %q, want %q", v.LSN(), got, want)
	}
	return v.LSN() == last, nil
}

// TestViewsGiveTheLeaderTimeOfThePublishedEntry checks that the leader time
// of the Views follows the LSN that it publishes.
func TestViewsGiveTheLeaderTimeOfThePublishedEntry(t *testing.T) {
	m := newMachine(t)
	if at := m.Views().LeaderTime(); !at.IsZero() {
		t.Errorf("LeaderTime of the empty state = %v, want the zero time", at)
	}
	applyAll(t, m, history[:4]...)
	if at := m.Views().LeaderTime(); !at.Equal(history[3].at) {
		t.Errorf("LeaderTime after LSN 4 = %v, want %v", at, history[3].at)
	}
}

// TestViewScanReverseCoversRangesAndCursor verifies View.ScanReverse and
// Cursor.ScanReverse across empty ranges, nil bounds, empty keys, single-key
// ranges, shadowed versions, range deletions, and early callback stops.
func TestViewScanReverseCoversRangesAndCursor(t *testing.T) {
	m := newMachine(t)
	applyAll(t, m,
		entry{at: t0, mutations: []logentry.Mutation{
			put("", "v0"),
			put("a", "1"),
			put("b", "2"),
			put("c", "3"),
			put("d", "4"),
		}},
		entry{at: t0, mutations: []logentry.Mutation{
			put("b", "2b"),
			delRange("c", "d"),
			put("e", "5"),
		}},
	)
	if err := m.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	v := view(t, m)
	defer closeView(t, v)
	c, err := v.Cursor()
	if err != nil {
		t.Fatalf("Cursor: %v", err)
	}
	defer func() {
		if err := c.Close(); err != nil {
			t.Errorf("Close of Cursor: %v", err)
		}
	}()
	for _, r := range [][2][]byte{
		{nil, nil},
		{{}, nil},
		{nil, {}},
		{{}, {}},
		{nil, {0}},
		{[]byte("b"), []byte("b\x00")},
		{[]byte("a"), []byte("e")},
		{[]byte("d"), []byte("b")},
		{[]byte("z"), nil},
	} {
		var want []string
		if err := v.Scan(r[0], r[1], func(k, val []byte) error {
			want = append(want, string(k)+"="+string(val))
			return nil
		}); err != nil {
			t.Fatalf("Scan(%q, %q): %v", r[0], r[1], err)
		}
		slices.Reverse(want)
		var gotView []string
		if err := v.ScanReverse(r[0], r[1], func(k, val []byte) error {
			gotView = append(gotView, string(k)+"="+string(val))
			return nil
		}); err != nil {
			t.Fatalf("ScanReverse(%q, %q): %v", r[0], r[1], err)
		}
		if !slices.Equal(gotView, want) {
			t.Errorf("View.ScanReverse(%q, %q) = %q, want %q", r[0], r[1], gotView, want)
		}
		var gotCursor []string
		if err := c.ScanReverse(r[0], r[1], func(k, val []byte) error {
			gotCursor = append(gotCursor, string(k)+"="+string(val))
			return nil
		}); err != nil {
			t.Fatalf("Cursor.ScanReverse(%q, %q): %v", r[0], r[1], err)
		}
		if !slices.Equal(gotCursor, want) {
			t.Errorf("Cursor.ScanReverse(%q, %q) = %q, want %q", r[0], r[1], gotCursor, want)
		}
	}
	stop := errors.New("stop")
	calls := 0
	err = v.ScanReverse(nil, nil, func(k, _ []byte) error {
		calls++
		if string(k) != "e" {
			t.Errorf("first reverse key = %q, want e", k)
		}
		return stop
	})
	if !errors.Is(err, stop) || calls != 1 {
		t.Errorf("ScanReverse early stop = %v after %d calls, want %v after 1 call", err, calls, stop)
	}
}

// segmentFiles returns the names of the files of each stream of the Stream
// layer of a Machine in the directory "state" on fsys.
func segmentFiles(t *testing.T, fsys vfs.FS) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	dirs, err := fsys.List("state/streams")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	for _, d := range dirs {
		names, err := fsys.List("state/streams/" + d)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		out[d] = names
	}
	return out
}

// beforeDeletions is the number of the first entries of the history, which
// delete no event.
const beforeDeletions = 8

// startDeletions applies the first entries of the history, which delete no
// event, to a Machine with small segments, makes a checkpoint, and returns
// the disk, the Machine, its executor, and the files of the Stream layer
// then.
func startDeletions(t *testing.T) (*vfs.Mem, *statemachine.Machine, *background.Executor, map[string][]string) {
	t.Helper()
	fsys := vfs.NewMem()
	m, ex := openMachine(t, fsys, smallSegments)
	applyAll(t, m, history[:beforeDeletions]...)
	checkpointAndWait(t, ex, m)
	return fsys, m, ex, segmentFiles(t, fsys)
}

// checkpointAndWait makes a checkpoint, and runs the background work of the
// Machine on its executor ex until the executor is quiet: the stage of the
// flushes of the Table / State layer lets the Stream layer remove its files
// after the flush.
func checkpointAndWait(t *testing.T, ex *background.Executor, m *statemachine.Machine) {
	t.Helper()
	if err := m.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	ex.RunUntilQuiet()
}

// checkKept fails the test when a file of all is no longer on fsys.
func checkKept(t *testing.T, fsys vfs.FS, all map[string][]string, when string) {
	t.Helper()
	got := segmentFiles(t, fsys)
	for _, d := range slices.Sorted(maps.Keys(all)) {
		for _, name := range all[d] {
			if !slices.Contains(got[d], name) {
				t.Fatalf("%s, the file %s of the stream %s is removed: the files are %v", when, name, d, got)
			}
		}
	}
}

// checkRemoved fails the test when the Stream layer on fsys still has the
// dropped stream 3, or a segment that the history retired: the segments 0,
// 2, and 4 of stream 1, and 0 of stream 2.
func checkRemoved(t *testing.T, fsys vfs.FS) {
	t.Helper()
	got := segmentFiles(t, fsys)
	if _, ok := got[fmt.Sprintf("%020d", 3)]; ok {
		t.Errorf("the dropped stream 3 still has the files %v", got)
	}
	for _, r := range []struct{ stream, first uint64 }{{1, 0}, {1, 2}, {1, 4}, {2, 0}} {
		if name := fmt.Sprintf("%020d-%08x.seg", r.first, 0); slices.Contains(got[fmt.Sprintf("%020d", r.stream)], name) {
			t.Errorf("stream %d still has its retired segment %s: %v", r.stream, name, got)
		}
	}
}

// TestTheStreamLayerKeepsWhatTheDurableStateNeeds applies the entries of the
// history that delete events and drop a stream. The Stream layer keeps the
// files of the deleted events while the durable state is before their
// deletion, also when a View closes, and removes them after the checkpoint.
func TestTheStreamLayerKeepsWhatTheDurableStateNeeds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys, m, ex, all := startDeletions(t)
		applyAll(t, m, history[beforeDeletions:]...)
		closeView(t, view(t, m))
		checkKept(t, fsys, all, "before the checkpoint")
		checkpointAndWait(t, ex, m)
		checkRemoved(t, fsys)
	})
}

// TestTheStreamLayerKeepsWhatAViewReads takes a View before the entries of
// the history that delete events and drop a stream. The Stream layer keeps
// the files of the deleted events while the View reads the state before
// their deletion, also after the checkpoint, and removes them when the View
// closes.
func TestTheStreamLayerKeepsWhatAViewReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys, m, ex, all := startDeletions(t)
		v := view(t, m)
		applyAll(t, m, history[beforeDeletions:]...)
		checkpointAndWait(t, ex, m)
		checkKept(t, fsys, all, "while a View reads the state before the deletions")
		checkView(t, v, modelAt(t, beforeDeletions), beforeDeletions)
		closeView(t, v)
		checkRemoved(t, fsys)
		last := view(t, m)
		checkView(t, last, modelAt(t, len(history)), logentry.LSN(len(history)))
		closeView(t, last)
		if err := m.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		again, _ := openMachine(t, fsys, smallSegments)
		if got, want := digest(t, again), digest(t, build(t, history...)); got != want {
			t.Errorf("after the Machine opened again, the digest is %s, want %s", got, want)
		}
	})
}

// TestTheEndOfAStreamStaysShortAfterTheGapsAreDeleted deletes every second
// event of a stream, one entry each, as expiry and DROP_OLDEST of several
// tenants leave them, and then the events between them, as the retirement
// of truncated events does. The value of the end of the stream has one run
// of deleted positions then.
func TestTheEndOfAStreamStaysShortAfterTheGapsAreDeleted(t *testing.T) {
	m, _ := openMachine(t, vfs.NewMem(), smallSegments)
	const n = 400
	var events []string
	for i := range n {
		events = append(events, strconv.Itoa(i))
	}
	applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{emit(1, 0, events...)}})
	endSize := func() int {
		t.Helper()
		v := view(t, m)
		defer closeView(t, v)
		value, _, err := v.Get([]byte(endKey(1)))
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		return len(value)
	}
	for i := uint64(0); i < n; i += 2 {
		applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{deleteEvents(1, i, i+1)}})
	}
	if size := endSize(); size < n {
		t.Fatalf("with %d runs of deleted positions, the end has %d bytes, want one or more for each run", n/2, size)
	}
	var bounds []uint64
	for i := uint64(1); i < n-1; i += 2 {
		bounds = append(bounds, i, i+1)
	}
	applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{deleteEvents(1, bounds...)}})
	if size := endSize(); size > 8+8 {
		t.Errorf("after the gaps were deleted, the end has %d bytes, want at most %d", size, 8+8)
	}
	if err := m.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
}

// TestApplyOfAnEntryDoesNotDependOnTheRemovalOfADroppedStream applies an
// append to the ID of a dropped stream, which a leader with a defect could
// send: while the Stream layer still holds the dropped stream, after a
// checkpoint let it remove the stream, and after a restart. Apply gives the
// same answer, and builds the same state, each time: it depends only on the
// state and the entry, and not on when the Stream layer removed its files.
func TestApplyOfAnEntryDoesNotDependOnTheRemovalOfADroppedStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var errs []error
		var digests []statemachine.Digest
		for _, when := range []string{"held", "removed", "restarted"} {
			fsys := vfs.NewMem()
			m, ex := openMachine(t, fsys, smallSegments)
			applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{emit(1, 0, "x")}}, entry{at: t0, mutations: []logentry.Mutation{dropStream(1)}})
			switch when {
			case "removed":
				checkpointAndWait(t, ex, m)
			case "restarted":
				if err := m.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				m, _ = openMachine(t, fsys, smallSegments)
			}
			err := m.Apply(m.AppliedLSN()+1, mustEncode(t, logentry.Entry{LeaderTime: t0, Mutations: []logentry.Mutation{emit(1, 0, "y")}}))
			errs = append(errs, err)
			if err == nil {
				digests = append(digests, digest(t, m))
			}
		}
		for i := 1; i < len(errs); i++ {
			if (errs[i] == nil) != (errs[0] == nil) {
				t.Fatalf("Apply of the append to the dropped stream returned %v while the Stream layer held the stream, after it removed it, and after a restart", errs)
			}
		}
		for i := 1; i < len(digests); i++ {
			if digests[i] != digests[0] {
				t.Errorf("the states after the append differ: %v", digests)
			}
		}
	})
}

// TestViewDigestMatchesMachineDigestAcrossMutationsAndCompactions pins Views
// at earlier LSNs and verifies (*View).Digest() matches Machine.Digest()
// bit-for-bit even after subsequent KV range deletes, Columnar background
// steps and unlinks, and Stream <50% compactions and stream drops, including
// under concurrent Apply.
func TestViewDigestMatchesMachineDigestAcrossMutationsAndCompactions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		m, ex := openMachine(t, fsys, 120)

		// Build initial state with KV, multiple Stream segments, and Columnar rows.
		t1 := t0.Add(time.Second)
		t2 := t0.Add(2 * time.Second)
		t3 := t0.Add(3 * time.Second)
		applyAll(t, m,
			entry{at: t0, mutations: []logentry.Mutation{
				put("k/1", "v1"),
				put("k/2", "v2"),
				put("k/3", "v3"),
				emit(1, 0, "a0", "a1", "a2", "a3", "a4", "a5"),
				emit(2, 0, "b0", "b1"),
				emit(3, 0, "c0", "c1"),
				appendRows(7, "t1", 1, 1),
				appendRows(7, "t2", 1, 2),
			}},
			entry{at: t1, mutations: []logentry.Mutation{
				deleteEvents(1, 0, 3), // leaves 1 of 4 live in seg 0 -> <50% compactable at LSN 2
				deleteEvents(2, 0, 2), // all positions deleted, stream not dropped
				appendRows(7, "t1", 2, 3),
			}},
		)
		want1 := digest(t, m)
		v1 := view(t, m)

		if !v1.LeaderTime().Equal(t1) {
			t.Fatalf("v1.LeaderTime() = %v, want %v", v1.LeaderTime(), t1)
		}
		got1, err := v1.Digest()
		if err != nil {
			t.Fatalf("v1.Digest before later mutations: %v", err)
		}
		if got1 != want1 {
			t.Fatalf("v1.Digest = %s, want %s", got1, want1)
		}

		// Apply entry 3 (so v2 is at LSN 3 > compactLSN 2), pin v2, then mutate all
		// 3 stores heavily: KV range delete, Columnar tenant delete + rewrite step +
		// unlink, and Stream drop.
		applyAll(t, m, entry{at: t2, mutations: []logentry.Mutation{
			put("k/4", "v4"),
			appendRows(7, "t2", 2, 4),
		}})
		want2 := digest(t, m)
		v2 := view(t, m)
		defer closeView(t, v2)

		applyAll(t, m, entry{at: t3, mutations: []logentry.Mutation{
			delRange("k/", "k/\xff"),
			dropStream(3),
			logentry.ColumnarDelete{TableID: 7, HasTenant: true, Tenant: "t1"},
			appendRows(7, "t2", 3, 5),
		}})
		checkpointAndWait(t, ex, m)
		for {
			st, err := m.PlanColumnarStep()
			if err != nil {
				t.Fatalf("PlanColumnarStep: %v", err)
			}
			if st == nil {
				break
			}
			if err := st.Run(); err != nil {
				st.Release()
				t.Fatalf("Step.Run: %v", err)
			}
			if err := m.CommitColumnarStep(st); err != nil {
				st.Release()
				t.Fatalf("CommitColumnarStep: %v", err)
			}
			st.Release()
		}
		checkpointAndWait(t, ex, m)

		// Verify v1 still matches want1 before closing v1.
		if d1, err := v1.Digest(); err != nil || d1 != want1 {
			t.Fatalf("v1.Digest after mutations = %s, %v, want %s", d1, err, want1)
		}

		// Closing v1 raises minOpenViewLSN from 2 to 3 (> compactLSN 2), triggering
		// actual <50% compaction of stream 1 seg 0 while v2 remains pinned!
		closeView(t, v1)
		segFiles, err := fsys.List("state/streams/00000000000000000001")
		if err != nil {
			t.Fatalf("List stream 1 dir: %v", err)
		}
		if !slices.Contains(segFiles, "00000000000000000000-00000001.seg") {
			t.Fatalf("stream 1 segments = %v, want compacted generation 1 segment", segFiles)
		}

		// v2 must still match want2 concurrently while later entries are applied.
		err = testworkers.Start(3, func(i int) error {
			if i == 0 {
				for n := range 10 {
					lsn := m.AppliedLSN() + 1
					data, err := logentry.EncodeEntry(logentry.Entry{
						LeaderTime: t3.Add(time.Duration(n+1) * time.Millisecond),
						Mutations:  []logentry.Mutation{put("later/"+strconv.Itoa(n), "x")},
					})
					if err != nil {
						return err
					}
					if err := m.Apply(lsn, data); err != nil {
						return err
					}
				}
				return nil
			}
			for range 5 {
				d2, err := v2.Digest()
				if err != nil {
					return fmt.Errorf("v2.Digest: %w", err)
				}
				if d2 != want2 {
					return fmt.Errorf("v2.Digest = %s, want %s", d2, want2)
				}
			}
			return nil
		}).Wait()
		if err != nil {
			t.Fatal(err)
		}
	})
}
