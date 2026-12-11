//go:build osmiatest

package node

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// rowEntry returns an entry that appends one row of a STRING of size bytes
// at the second sec of a day to the Append-Only table 7, with the sequence
// number seq.
func rowEntry(t *testing.T, seq uint64, sec int64, size int) []byte {
	t.Helper()
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(sec) * time.Second).UnixMicro()
	field := func(b []byte, id uint64, payload []byte) []byte {
		b = binary.AppendUvarint(binary.AppendUvarint(b, id), uint64(len(payload))+1)
		return append(b, payload...)
	}
	a := logentry.ColumnarAppend{
		TableID: 7, PartitionDay: logentry.PartitionDayOf(at), TimeIndexColumnID: 1, FirstSeq: seq,
		Columns: []logentry.ColumnarColumnSpec{
			{ColumnID: 1, Kind: uint8(internalv1.TypeKind_TYPE_KIND_TIMESTAMP)},
			{ColumnID: 2, Kind: uint8(internalv1.TypeKind_TYPE_KIND_STRING)},
		},
		Timestamps: []int64{at},
		Rows:       [][]byte{field(field(nil, 1, binary.AppendVarint(nil, at)), 2, []byte(strings.Repeat("x", size)))},
	}
	data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: time.Unix(sec, 0), Mutations: []logentry.Mutation{a}})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// stopBackground stops the runs of the Journals of n, and closes the
// checkpoint by time and the steps of the Columnar Stores, as Close does
// before its checkpoint, so that only the test calls the State Machines.
func stopBackground(t *testing.T, n *Node) {
	t.Helper()
	for _, sh := range n.shards {
		if err := sh.run.stage.Stop(); !errors.Is(err, context.Canceled) {
			t.Fatalf("the journal of shard %q stopped with %v, want %v", sh.id, err, context.Canceled)
		}
	}
	if err := errors.Join(closeTask("checkpoint by time", n.checkpointTask), n.columnar.close()); err != nil {
		t.Fatal(err)
	}
}

// closeStopped closes the parts of a node whose run loops the test stopped,
// as Close does after it stopped them.
func closeStopped(t *testing.T, n *Node) {
	t.Helper()
	for _, sh := range n.shards {
		if err := sh.log.Close(); err != nil {
			t.Errorf("close shard %q journal: %v", sh.id, err)
		}
	}
	if err := n.commitLog.Close(); err != nil {
		t.Errorf("close the CommitLog: %v", err)
	}
	for _, sh := range n.shards {
		if err := sh.machine.Close(); err != nil {
			t.Errorf("close shard %q state machine: %v", sh.id, err)
		}
	}
	if err := n.pool.Close(); err != nil {
		t.Errorf("close the KV pool: %v", err)
	}
}

// TestARestartAppliesTheEntriesOfADayWithTheUnmergedPartsOfAStall commits
// entries whose rows flush the unmerged parts of a stall into one day, and
// one more whose rows stay in the MemParts, applies them as Close does,
// makes the Table / State layer durable, and crashes. The node on the disk
// of the crash applies the last entry to the Columnar Store alone, which
// plans no merge, so the stall must not hold the apply of a committed entry.
// Then the merges end the stall, in an hour of a virtual clock.
func TestARestartAppliesTheEntriesOfADayWithTheUnmergedPartsOfAStall(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		rec := vfs.NewRecording(vfs.NewMem())
		n, err := Open(withExecutor(t, Options{FS: rec, Dir: "data", Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		// The Journal passes no entry, and no step runs, as after the
		// start of Close.
		stopBackground(t, n)
		const parts = 12
		for i := range parts + 1 {
			size := 5000
			if i == parts {
				size = 10
			}
			lsn, err := n.global.log.Append(t.Context(), rowEntry(t, uint64(i+1), int64(i), size))
			if err != nil {
				t.Fatal(err)
			}
			if err := n.global.log.WaitCommitted(t.Context(), lsn); err != nil {
				t.Fatal(err)
			}
		}
		if err := n.applyCommitted(); err != nil {
			t.Fatalf("apply the committed entries: %v", err)
		}
		if stalled, _ := n.global.machine.Columnar().Stalled(); !stalled {
			t.Fatalf("the day has %d unmerged parts, and the appends do not stall", n.global.machine.Columnar().Stats().MaxUnmerged)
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

		clk := clock.NewVirtual(clock.Real{})
		n, err = Open(withExecutor(t, Options{FS: disk, Dir: "data", Clock: clk, Stop: h.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		backgroundtest.RunFor(t, n.o.Executor, clk, time.Hour)
		m := n.global.machine
		if applied, err := m.Views().Applied(); err != nil || applied != parts+1 {
			t.Errorf("an hour after the start, the shard applied up to LSN %d, %v, want %d (the columnar store from LSN %d, the table / state layer at LSN %d)", applied, err, parts+1, m.AppliedLSN(), m.StateLSN())
		}
		if stalled, _ := m.Columnar().Stalled(); stalled {
			t.Errorf("an hour after the start, the appends still stall, with %d unmerged parts", m.Columnar().Stats().MaxUnmerged)
		}
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("close the node: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("the node stopped the process with the codes %v", *codes)
		}
	})
}

// TestTheMemoryLimitMakesNewAppendsWaitAndFlushesNothing applies appends
// while the MemParts of the node hold the memory limit of the columnar
// Pool. The committed entries apply, and no flush comes from the limit: the
// limit is no point of a flush. A new append that the Query Processor
// commits waits before its commit until the memory is below the limit.
func TestTheMemoryLimitMakesNewAppendsWaitAndFlushesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, _ := columnarNode(t, clock.Real{}, nil)
		createAppendOnlyTable(t, n, 0)
		day := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
		n.colPool.SetMemoryLimit(1)
		appendEvents(t, n, day)
		appendEvents(t, n, day.Add(time.Second))
		n.o.Executor.RunUntilQuiet()
		if st := n.global.machine.Columnar().Stats(); st.Parts != 0 {
			t.Fatalf("the appends at the memory limit flushed %d parts", st.Parts)
		}

		sa := shardAdjudicator{Adjudicator: n.global.adj, n: n, sh: n.global}
		before := n.global.log.CommittedLSN()
		done := make(chan error, 1)
		req := appendRequest(t, n.global, day.Add(2*time.Second))
		go func() {
			ans, err := sa.Commit(t.Context(), req)
			if err == nil {
				sa.Release(ans.LSN)
			}
			done <- err
		}()
		synctest.Wait()
		if got := n.global.log.CommittedLSN(); got != before {
			t.Fatalf("a new append committed at LSN %d while the memory is at the limit", got)
		}
		n.colPool.SetMemoryLimit(1 << 40)
		if err := <-done; err != nil {
			t.Fatalf("the commit after the memory went below the limit: %v", err)
		}
		if got := n.global.log.CommittedLSN(); got == before {
			t.Errorf("the new append did not commit after the memory went below the limit")
		}
	})
}

// owePace takes the turn of the KV Pool of n, and ends it with a step of
// about 2^62 bytes, so that the steps that are not urgent owe a pace of
// about a century.
func owePace(t *testing.T, n *Node) {
	t.Helper()
	turn := n.pool.Turn(func() {})
	if ok, _ := turn.Claim(n.o.Executor.Elapsed()); !ok {
		t.Fatal("the KV Pool of a new node gave no turn")
	}
	turn.Done(n.o.Executor.Elapsed(), 1<<62)
}

// TestAPriorityMergeRunsWhileAStepWaitsForItsPace makes the background
// steps of the Pool owe a pace of about a century, and appends rows of one
// day, which the small thresholds flush into a part at each commit. The merge
// of the first parts is not urgent, and waits for that pace. Each new part
// ends the wait, and the steps plan again, so the merge of the parts of a
// priority merge, which is urgent, runs at once. The background work runs
// after each part.
func TestAPriorityMergeRunsWhileAStepWaitsForItsPace(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n, _ := columnarNode(t, clk, nil)
		createAppendOnlyTable(t, n, 0)
		owePace(t, n)
		day := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
		const parts, rows = 5, 200
		for i := range parts {
			times := make([]time.Time, rows)
			for j := range times {
				times[j] = day.Add(time.Duration(i*rows+j) * time.Second)
			}
			appendEvents(t, n, times...)
			n.o.Executor.RunUntilQuiet()
		}
		backgroundtest.RunFor(t, n.o.Executor, clk, time.Minute)
		st := n.global.machine.Columnar().Stats()
		if st.StepBytes[1] == 0 || st.MaxUnmerged >= parts-1 {
			t.Errorf("a minute after %d flushes of one day, the merges wrote %d bytes, and the day has %d unmerged parts: the priority merge waits behind the pace of a merge that is not urgent", parts, st.StepBytes[1], st.MaxUnmerged)
		}
	})
}

// TestAPriorityMergeRunsBeforeTheStepsOfTheOtherShards makes the background
// steps of the Pool owe a pace of about a century. The Data Shard after
// Global has a merge of one day that is not urgent, and Global a merge of
// another day that is not urgent. A new part of Global then makes the merge
// of Global a priority merge, which runs at once, before the step of the
// other shard, whichever of the two steps waits for its pace at that moment.
// The case with one more part of the other shard before the new part of
// Global makes the other step the one that waits.
func TestAPriorityMergeRunsBeforeTheStepsOfTheOtherShards(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	for _, more := range []bool{false, true} {
		t.Run(fmt.Sprintf("one more part of the other shard %v", more), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				n, _ := columnarNode(t, clk, nil)
				createAppendOnlyTable(t, n, 0)
				owePace(t, n)
				const rows = 200
				part := func(sh *shardUnit, day time.Time, i int) {
					times := make([]time.Time, rows)
					for j := range times {
						times[j] = day.Add(time.Duration(i*rows+j) * time.Second)
					}
					appendEventsTo(t, sh, times...)
					n.o.Executor.RunUntilQuiet()
				}
				other := n.dataShards[1]
				first := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
				second := first.AddDate(0, 0, 1)
				part(other, first, 0)
				part(other, first, 1)
				for i := range 3 {
					part(n.global, second, i)
				}
				if more {
					part(other, first, 2)
				}
				part(n.global, second, 3)
				backgroundtest.RunFor(t, n.o.Executor, clk, time.Minute)
				st := n.global.machine.Columnar().Stats()
				if st.StepBytes[1] == 0 || st.MaxUnmerged >= 3 {
					t.Errorf("a minute after the fourth part of a day of Global, its merges wrote %d bytes, and the day has %d unmerged parts: the priority merge waits behind the pace of a step of another shard", st.StepBytes[1], st.MaxUnmerged)
				}
			})
		})
	}
}

// A step of the Columnar Stores that cannot read its parts stops the
// process through the stop function of the node. The executor runs in the
// stepped mode, so that no merge reads the parts before the disk fails.
func TestAFailedStepOfTheColumnarStoresStopsTheProcess(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	synctest.Test(t, func(t *testing.T) {
		errDisk := errors.New("the disk failed")
		var failing atomic.Bool
		fsys := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, name string) error {
			if failing.Load() && class == vfs.ClassRead && strings.Contains(name, "/columnar/") {
				return errDisk
			}
			return nil
		})
		ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
		calls := &stopCalls{}
		n, err := Open(Options{FS: fsys, Dir: "data", Clock: clock.Real{}, Stop: calls.stop, Executor: ex})
		if err != nil {
			t.Fatalf("open the node: %v", err)
		}
		defer func() {
			failing.Store(false)
			if err := n.Close(context.Background(), false); !errors.Is(err, errDisk) {
				t.Errorf("close the node after the failed step = %v, want an error with %v", err, errDisk)
			}
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		}()
		if _, err := n.Lead(t.Context()); err != nil {
			t.Fatalf("lead: %v", err)
		}
		createAppendOnlyTable(t, n, 0)
		day := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
		const parts, rows = 3, 200
		for i := range parts {
			times := make([]time.Time, rows)
			for j := range times {
				times[j] = day.Add(time.Duration(i*rows+j) * time.Second)
			}
			appendEvents(t, n, times...)
		}
		failing.Store(true)
		if ran := ex.RunUntilQuiet(); ran["columnar steps"] == 0 {
			t.Fatalf("RunUntilQuiet ran %v, want a step of the columnar store", ran)
		}
		if got := calls.with("columnar store"); len(got) != 1 || !errors.Is(got[0], errDisk) {
			t.Errorf("the stops are %v, want one of a step of the columnar store with %v", calls.errs, errDisk)
		}
	})
}
