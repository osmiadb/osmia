//go:build osmiatest

package node

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// TestAStartOnAStatePastTheEndOfTheWALStopsWithDataCorrupted commits two
// entries that the WAL syncs, and two more that the defect of the test-only
// build commits without a sync, applies them, and makes the Table / State
// layer durable. A crash then loses the last two entries of the WAL, and
// keeps the state that holds them. The WAL can never give those entries
// again, so the start fails with data_corrupted: when the entries append
// rows to the MemParts, whose replay could never end, and when they only
// change the Table / State layer.
func TestAStartOnAStatePastTheEndOfTheWALStopsWithDataCorrupted(t *testing.T) {
	for _, c := range []struct {
		name  string
		entry func(t *testing.T, i int) []byte
	}{
		{"rows of an Append-Only table", func(t *testing.T, i int) []byte { return rowEntry(t, uint64(i+1), int64(i), 10) }},
		{"table changes", func(t *testing.T, i int) []byte {
			entries, _ := sizedEntries(t, i+1)
			return entries[i]
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h, _, _ := testHalter()
				rec := vfs.NewRecording(vfs.NewMem())
				n, err := Open(Options{FS: rec, Dir: "data", Clock: clock.Real{}, Stop: h.Stop})
				if err != nil {
					t.Fatal(err)
				}
				n.stopRun()
				for _, sh := range n.shards {
					if err := sh.run.stage.Stop(); !errors.Is(err, context.Canceled) {
						t.Fatalf("the journal stopped with %v", err)
					}
				}
				<-n.timed
				<-n.colDone
				t.Cleanup(func() { testport.SetDefect("commit_without_fsync", false) })
				for i := range 4 {
					testport.SetDefect("commit_without_fsync", i >= 2)
					lsn, err := n.global.log.Append(t.Context(), c.entry(t, i))
					if err != nil {
						t.Fatal(err)
					}
					if err := n.global.log.WaitCommitted(t.Context(), lsn); err != nil {
						t.Fatal(err)
					}
				}
				testport.SetDefect("commit_without_fsync", false)
				if err := n.applyCommitted(); err != nil {
					t.Fatalf("apply the committed entries: %v", err)
				}
				tables, _ := n.global.machine.Layers()
				if err := tables.Flush(); err != nil {
					t.Fatal(err)
				}
				disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
				if err != nil {
					t.Fatal(err)
				}
				closeStopped(t, n)

				n, err = Open(Options{FS: disk, Dir: "data", Clock: clock.Real{}, Stop: h.Stop})
				if err == nil {
					closeErr := n.Close(context.Background(), false)
					t.Fatalf("the start on a state past the end of the WAL succeeded (close: %v), want data_corrupted", closeErr)
				}
				if !errors.Is(err, diskerr.ErrDataCorrupted) {
					t.Errorf("the start on a state past the end of the WAL = %v, want data_corrupted", err)
				}
			})
		})
	}
}
