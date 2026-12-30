// Package recovery holds the tests of recovery on the WAL and the State
// Machine together: a restart of the State Machine from its checkpoint, and a
// crash at each write and each sync of a node that makes checkpoints. Each
// recovery must start every store at one LSN, and build the state digest of
// a replay of every committed entry from the empty state.
package recovery_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// t0 is the leader time of the first entry.
var t0 = time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)

// entries returns n entries. They put and delete keys, delete a range of
// keys, append to three streams, delete positions of two streams, drop the
// third, and move the leader time, so that their state depends on their
// order. An entry that deletes the range writes a key in it again after the
// delete.
//
// The entry at 9 deletes the first four positions of stream 2, which fill
// its first segment, so that a flush after it lets the Stream layer remove
// the segment. The entry at 15 drops stream 3, and no later entry appends to
// it. The entry at 17 deletes two of the three positions of the first
// segment of stream 1, so that the Stream layer compacts the segment.
func entries(t testing.TB, n int) [][]byte {
	t.Helper()
	lengths := map[logentry.StreamID]uint64{}
	dropped := map[logentry.StreamID]bool{}
	var out [][]byte
	for i := 1; i <= n; i++ {
		key := []byte(fmt.Sprintf("k%d", i%7))
		mutations := []logentry.Mutation{logentry.TablePut{Key: key, Value: fmt.Appendf(nil, "v%d", i)}}
		if i%3 == 0 {
			mutations = append(mutations, logentry.TableDelete{Key: []byte(fmt.Sprintf("k%d", (i+2)%7))})
		}
		if i%5 == 0 {
			mutations = append(mutations,
				logentry.TableDeleteRange{Lower: []byte("k2"), Upper: []byte("k5")},
				logentry.TablePut{Key: []byte("k3"), Value: fmt.Appendf(nil, "r%d", i)})
		}
		if s := logentry.StreamID(1 + i%3); i%2 == 1 && !dropped[s] {
			events := [][]byte{fmt.Appendf(nil, "e%d.0", i), fmt.Appendf(nil, "e%d.1", i)}
			mutations = append(mutations, logentry.StreamAppend{Stream: s, Position: logentry.StreamPos(lengths[s]), Events: events})
			lengths[s] += uint64(len(events))
		}
		switch i {
		case 9:
			mutations = append(mutations, logentry.StreamDelete{Stream: 2, Ranges: []logentry.StreamPosRange{{Start: 0, End: 4}}})
		case 15:
			mutations = append(mutations, logentry.StreamDelete{Stream: 3, Drop: true})
			dropped[3] = true
		case 17:
			mutations = append(mutations, logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 1, End: 3}}})
		}
		data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: ids.StampOf(t0.Add(time.Duration(i) * time.Millisecond)), Mutations: mutations})
		if err != nil {
			t.Fatalf("EncodeEntry: %v", err)
		}
		out = append(out, data)
	}
	return out
}

// appendCommitted appends the entries to l, and waits until each one is
// committed.
func appendCommitted(t testing.TB, l journal.Log, entries ...[]byte) {
	t.Helper()
	for _, data := range entries {
		ticket := journaltest.MustAppend(t, t.Context(), l, data)
		if err := l.WaitCommitted(t.Context(), ticket); err != nil {
			t.Fatalf("WaitCommitted(%d): %v", ticket.LSN(), err)
		}
	}
}

// runTo runs l on m until m has the entries up to target, and no entry after
// it.
func runTo(t testing.TB, l journal.Log, m *statemachine.Machine, target logentry.LSN) {
	t.Helper()
	if err := tryRunTo(t.Context(), l, m, target); err != nil {
		t.Fatal(err)
	}
}

// tryRunTo is runTo that returns its error.
func tryRunTo(ctx context.Context, l journal.Log, m *statemachine.Machine, target logentry.LSN) error {
	return journaltest.RunTo(ctx, l, journaltest.WithoutSnapshots(m), target)
}

// openMachine opens the Machine in dir on disk, on a new executor of
// backgroundtest. The test closes the Machine.
func openMachine(t testing.TB, disk vfs.FS, dir string) *statemachine.Machine {
	t.Helper()
	m, err := openMachineOn(disk, dir, clock.Real{}, backgroundtest.New(t, clock.Real{}))
	if err != nil {
		t.Fatalf("Open the state machine in %s: %v", dir, err)
	}
	return m
}

// openMachineOn opens the Machine in dir on disk, with its Table / State
// layer on the clock c and on the executor ex, which runs on c too.
func openMachineOn(disk vfs.FS, dir string, c clock.Clock, ex *background.Executor) (*statemachine.Machine, error) {
	return statemachine.Open(disk, dir, statemachine.Options{Tables: kv.Options{Clock: c, Executor: ex}, StreamSegmentSize: segmentSize})
}

// segmentSize is the size of a segment of the Stream layer of the Machines:
// the header of a segment and three records of the events of the entries.
// So the deletions of the entries retire a whole segment, and leave a
// segment with one live event of three, which a compaction rewrites.
const segmentSize = 96

// closeMachine closes m, and fails the test on an error.
func closeMachine(t testing.TB, m *statemachine.Machine) {
	t.Helper()
	if err := m.Close(); err != nil {
		t.Fatalf("Close the state machine: %v", err)
	}
}

// digestOf returns the state digest of m.
func digestOf(t testing.TB, m *statemachine.Machine) statemachine.Digest {
	t.Helper()
	d, err := m.Digest()
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	return d
}
