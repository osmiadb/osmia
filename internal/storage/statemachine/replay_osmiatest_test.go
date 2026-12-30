//go:build osmiatest

package statemachine_test

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// TestAStartReplaysTheEntriesAfterTheDurableLSN applies five entries, makes
// a checkpoint after the third, and crashes with what is not durable lost.
// CheckpointLSN names the LSN of the durable applied record. The Machine on
// the disk of the crash starts at that LSN, gives a View of it at once,
// refuses the entry at that LSN again, and the entries strictly after it
// build the digest of the whole history.
func TestAStartReplaysTheEntriesAfterTheDurableLSN(t *testing.T) {
	entries := []entry{
		{at: t0, mutations: []logentry.Mutation{put("a", "1"), emit(1, 0, "e0")}},
		{at: t0.Add(time.Microsecond), mutations: []logentry.Mutation{put("b", "2")}},
		{at: t0.Add(2 * time.Microsecond), mutations: []logentry.Mutation{emit(1, 1, "e1"), deleteEvents(1, 0, 1)}},
		{at: t0.Add(3 * time.Microsecond), mutations: []logentry.Mutation{put("a", "3"), emit(2, 0, "f0")}},
		{at: t0.Add(4 * time.Microsecond), mutations: []logentry.Mutation{del("b")}},
	}
	rec := vfs.NewRecording(vfs.NewMem())
	m, err := statemachine.Open(rec, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}})
	if err != nil {
		t.Fatal(err)
	}
	applyAll(t, m, entries[:3]...)
	if err := m.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if got, err := m.CheckpointLSN(); err != nil || got != 3 {
		t.Fatalf("CheckpointLSN after the checkpoint at LSN 3 = %d, %v, want 3", got, err)
	}
	applyAll(t, m, entries[3:]...)
	if got, err := m.CheckpointLSN(); err != nil || got != 3 {
		t.Fatalf("CheckpointLSN after two entries with no flush = %d, %v, want 3", got, err)
	}
	disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}

	m, _ = openMachine(t, disk, 0)
	if got := m.AppliedLSN(); got != 3 {
		t.Fatalf("the Machine starts at LSN %d, want the durable LSN 3", got)
	}
	if got, err := m.CheckpointLSN(); err != nil || got != 3 {
		t.Fatalf("CheckpointLSN at the start = %d, %v, want 3", got, err)
	}
	if got, err := m.Views().Applied(); err != nil || got != 3 {
		t.Fatalf("Views published LSN %d, %v at the start, want 3", got, err)
	}
	closeView(t, view(t, m))
	if got, want := digest(t, m), digest(t, build(t, entries[:3]...)); got != want {
		t.Fatalf("the Machine starts with the digest %s, want the digest %s of the state at LSN 3", got, want)
	}
	if err := m.Apply(3, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(entries[2].at), Mutations: entries[2].mutations})); err == nil {
		t.Fatal("the Machine applied the entry at the durable LSN 3 again")
	}
	applyAll(t, m, entries[3:]...)
	if got, want := digest(t, m), digest(t, build(t, entries...)); got != want {
		t.Errorf("after the replay of LSN 4 and 5, the digest is %s, want %s", got, want)
	}
}
