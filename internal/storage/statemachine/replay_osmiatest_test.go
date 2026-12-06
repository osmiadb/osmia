//go:build osmiatest

package statemachine_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// TestAStartReplaysTheMemPartsBeforeItGivesAView applies appends whose rows
// stay in the MemParts, flushes the Table / State layer alone, and crashes.
// The Machine on the disk of the crash starts at the columnar flushed LSN,
// before the LSN of its Table / State layer. It gives no View, and a wait
// for an LSN up to that of the layer does not end, until it applied the
// entries up to it to the Columnar Store. Then it has the digest of the
// replay of the entries.
func TestAStartReplaysTheMemPartsBeforeItGivesAView(t *testing.T) {
	var entries [][]byte
	for i := range 5 {
		entries = append(entries, mustEncode(t, logentry.Entry{LeaderTime: t0, Mutations: []logentry.Mutation{appendRows(7, "a", uint64(i+1), int64(i))}}))
	}
	want := build(t)
	for i, data := range entries {
		if err := want.Apply(logentry.LSN(i+1), data); err != nil {
			t.Fatal(err)
		}
	}
	rec := vfs.NewRecording(vfs.NewMem())
	m, err := statemachine.Open(rec, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}}})
	if err != nil {
		t.Fatal(err)
	}
	for i, data := range entries {
		if err := m.Apply(logentry.LSN(i+1), data); err != nil {
			t.Fatal(err)
		}
	}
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

	m = openMachine(t, disk, 0)
	if m.AppliedLSN() != 1 || m.StateLSN() != 5 {
		t.Fatalf("the Machine starts at LSN %d with its table / state layer at LSN %d, want 1 and 5", m.AppliedLSN(), m.StateLSN())
	}
	wait := m.Views().Wait(5)
	for i := 1; i < 5; i++ {
		if _, err := m.Views().View(); err == nil {
			t.Fatalf("at LSN %d, before the replay ended, Views gives a View", m.AppliedLSN())
		}
		select {
		case <-wait:
			t.Fatalf("at LSN %d, the wait for LSN 5 ended", m.AppliedLSN())
		default:
		}
		if err := m.Apply(logentry.LSN(i+1), entries[i]); err != nil {
			t.Fatalf("replay the entry at LSN %d: %v", i+1, err)
		}
	}
	select {
	case <-wait:
	default:
		t.Fatalf("after the replay, the wait for LSN 5 did not end")
	}
	v := view(t, m)
	if got := rowsAt(t, v, 7); len(got) != 5 {
		t.Errorf("after the replay, a View reads %q, want 5 rows", got)
	}
	closeView(t, v)
	if got, w := digest(t, m), digest(t, want); got != w {
		t.Errorf("after the replay, the digest is %s, want %s", got, w)
	}
}
