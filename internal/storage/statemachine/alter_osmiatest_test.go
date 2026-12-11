//go:build osmiatest

package statemachine_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// TestAChangeOfTheColumnsSurvivesEachCrash records a Machine that applies
// alterHistory, makes a checkpoint after the first change of the columns,
// and closes. The test crashes the disk at each boundary of the recording,
// keeps or loses what is not durable, and opens a Machine on the disk that
// the crash left. The Machine starts with the digest of the state at its
// LSN, also when the changes of the columns are behind its checkpoint and
// its parts lack the added columns, and the rest of the history builds the
// digest of the whole history.
func TestAChangeOfTheColumnsSurvivesEachCrash(t *testing.T) {
	rec := vfs.NewRecording(vfs.NewMem())
	m, err := statemachine.Open(rec, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	start := len(rec.Ops())
	applyAll(t, m, alterHistory[:7]...)
	if err := m.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	applyAll(t, m, alterHistory[7:]...)
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	digests := []statemachine.Digest{}
	for n := range len(alterHistory) + 1 {
		digests = append(digests, digest(t, build(t, alterHistory[:n]...)))
	}
	want := digests[len(alterHistory)]
	for b := start; b <= len(rec.Ops()); b++ {
		for _, fate := range []vfs.Crash{vfs.LoseUnsynced, vfs.KeepUnsynced} {
			disk, err := rec.Crash(b, fate)
			if err != nil {
				t.Fatalf("Crash at boundary %d: %v", b, err)
			}
			if err := checkAlterStart(t, disk, digests, want); err != nil {
				t.Fatalf("a crash at boundary %d: %v", b, err)
			}
		}
	}
}

// checkAlterStart opens a Machine on disk, checks that it starts with the
// digest of the state at its LSN, and applies the rest of alterHistory.
func checkAlterStart(t *testing.T, disk vfs.FS, digests []statemachine.Digest, want statemachine.Digest) (err error) {
	t.Helper()
	m, err := statemachine.Open(disk, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, m.Close()) }()
	for m.AppliedLSN() < m.StateLSN() {
		n := m.AppliedLSN()
		if err := m.Apply(n+1, mustEncode(t, logentry.Entry{LeaderTime: alterHistory[n].at, Mutations: alterHistory[n].mutations})); err != nil {
			return fmt.Errorf("replay the entry at LSN %d: %w", n+1, err)
		}
	}
	n := m.AppliedLSN()
	if got := digest(t, m); got != digests[n] {
		return fmt.Errorf("the Machine starts at LSN %d with the digest %s, and the state at LSN %d has %s", n, got, n, digests[n])
	}
	applyAll(t, m, alterHistory[n:]...)
	if got := digest(t, m); got != want {
		return fmt.Errorf("after the rest of the history from LSN %d, the digest is %s, want %s", n, got, want)
	}
	return nil
}

// TestAStartReplaysTheChangesOfTheColumnsOnTheMemParts applies alterHistory
// with no checkpoint, so the rows of each entry stay in the MemParts,
// flushes the Table / State layer alone, and crashes. The Machine on the
// disk of the crash replays the entries to the MemParts, the changes of the
// columns among them, and has the digest of the history.
func TestAStartReplaysTheChangesOfTheColumnsOnTheMemParts(t *testing.T) {
	rec := vfs.NewRecording(vfs.NewMem())
	m, err := statemachine.Open(rec, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}})
	if err != nil {
		t.Fatal(err)
	}
	applyAll(t, m, alterHistory...)
	tables, _ := m.Layers()
	if err := tables.Flush(); err != nil {
		t.Fatal(err)
	}
	disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m, _ = openMachine(t, disk, 0)
	if m.AppliedLSN() >= m.StateLSN() {
		t.Fatalf("the Machine starts at LSN %d with its table / state layer at LSN %d, and replays nothing", m.AppliedLSN(), m.StateLSN())
	}
	for m.AppliedLSN() < m.StateLSN() {
		n := m.AppliedLSN()
		if err := m.Apply(n+1, mustEncode(t, logentry.Entry{LeaderTime: alterHistory[n].at, Mutations: alterHistory[n].mutations})); err != nil {
			t.Fatalf("replay the entry at LSN %d: %v", n+1, err)
		}
	}
	if got, want := digest(t, m), digest(t, build(t, alterHistory...)); got != want {
		t.Errorf("after the replay, the digest is %s, want %s", got, want)
	}
}
