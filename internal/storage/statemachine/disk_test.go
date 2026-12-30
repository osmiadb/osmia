//go:build osmiatest

package statemachine_test

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// errDisk is the error of the disk in the tests of failures.
var errDisk = errors.New("the disk failed on purpose")

// TestApplyStopsAfterAFailedWrite makes a write to one layer fail. The Apply
// fails with a failed write, which stops the process, and the Machine refuses
// every later entry, the digest, and a View, because the layers can hold a
// part of the entry. A channel of Wait for the entry closes.
func TestApplyStopsAfterAFailedWrite(t *testing.T) {
	cases := []struct {
		name string
		// dir is the directory of the layer whose writes fail.
		dir string
		// meet makes the layer meet the failing disk before the Apply.
		meet func(m *statemachine.Machine) error
	}{
		{"the stream layer", "state/streams", func(*statemachine.Machine) error { return nil }},
		{"the table / state layer", "state/kv", func(m *statemachine.Machine) error {
			tables, _ := m.Layers()
			return tables.Flush()
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var failing atomic.Bool
			fsys := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, path string) error {
				if failing.Load() && class == vfs.ClassWrite && strings.HasPrefix(path, c.dir) {
					return errDisk
				}
				return nil
			})
			m, err := statemachine.Open(fsys, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}, StreamSegmentSize: smallSegments})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			applyAll(t, m, history[0])
			waits := m.Views().Wait(2)
			failing.Store(true)
			if err := c.meet(m); err != nil && !errors.Is(err, errDisk) {
				t.Fatalf("the layer failed with %v, want %v", err, errDisk)
			}
			if err := m.Apply(2, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(history[1].at), Mutations: history[1].mutations})); !errors.Is(err, errDisk) || !errors.Is(err, diskerr.ErrWriteFailed) {
				t.Fatalf("Apply returned %v, want an error with %v and %v", err, errDisk, diskerr.ErrWriteFailed)
			}
			if m.AppliedLSN() != 1 {
				t.Errorf("AppliedLSN = %d after the failed Apply, want 1", m.AppliedLSN())
			}
			if !isClosed(waits) {
				t.Error("the channel of Wait(2) is open after the failed Apply, want it closed")
			}
			if v, err := m.Views().View(); !errors.Is(err, errDisk) {
				if err == nil {
					closeView(t, v)
				}
				t.Errorf("View after the failed Apply returned %v, want %v", err, errDisk)
			}
			failing.Store(false)
			if err := m.Apply(2, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(history[1].at)})); !errors.Is(err, errDisk) {
				t.Errorf("Apply after the failed Apply returned %v, want %v", err, errDisk)
			}
			if _, err := m.Digest(); !errors.Is(err, errDisk) {
				t.Errorf("Digest after the failed Apply returned %v, want %v", err, errDisk)
			}
			if err := m.Close(); !errors.Is(err, errDisk) {
				t.Errorf("Close after the failed Apply returned %v, want %v", err, errDisk)
			}
		})
	}
}

// TestApplyThatSeesABrokenLayerFindsWaitClosed breaks the Table / State
// layer with a failed flush, and runs the report of the break. The report
// stops at StageBrokenReport, where an Apply runs. The Apply refuses the
// entry, and the channel of Wait for the entry is closed then, so that a
// waiter never waits for an entry that the Machine refused.
func TestApplyThatSeesABrokenLayerFindsWaitClosed(t *testing.T) {
	var failing atomic.Bool
	fsys := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, path string) error {
		if failing.Load() && class == vfs.ClassWrite && strings.HasPrefix(path, "state/kv") {
			return errDisk
		}
		return nil
	})
	ex := backgroundtest.New(t, clock.Real{})
	m, err := statemachine.Open(fsys, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: ex}, StreamSegmentSize: smallSegments})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	applyAll(t, m, history[0])
	waits := m.Views().Wait(2)
	type seen struct {
		apply  error
		closed bool
	}
	report := make(chan seen, 1)
	var armed atomic.Bool
	armed.Store(true)
	statemachine.SetCommitHook(func(stage statemachine.CommitStage) {
		if stage != statemachine.StageBrokenReport || !armed.CompareAndSwap(true, false) {
			return
		}
		err := m.Apply(2, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(history[1].at), Mutations: history[1].mutations}))
		report <- seen{apply: err, closed: isClosed(waits)}
	})
	defer statemachine.SetCommitHook(nil)
	failing.Store(true)
	tables, _ := m.Layers()
	if err := tables.Flush(); !errors.Is(err, errDisk) {
		t.Fatalf("Flush returned %v, want %v", err, errDisk)
	}
	ex.RunUntilQuiet()
	got := <-report
	if !errors.Is(got.apply, errDisk) {
		t.Errorf("Apply in the report of the break returned %v, want %v", got.apply, errDisk)
	}
	if !got.closed {
		t.Error("the channel of Wait(2) is open when Apply refused the entry, want it closed")
	}
	failing.Store(false)
	if err := m.Close(); !errors.Is(err, errDisk) {
		t.Errorf("Close after the broken layer returned %v, want %v", err, errDisk)
	}
}

// TestOpenStopsAfterAFailedWriteOfTheTables makes the first manifest of the
// Table / State layer fail to sync while Open makes the layers. Open fails
// with a failed write, which stops the process.
func TestOpenStopsAfterAFailedWriteOfTheTables(t *testing.T) {
	fsys := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, path string) error {
		if class == vfs.ClassSync && strings.HasPrefix(path, "state/kv/") && strings.Contains(path, ".manifest") {
			return errDisk
		}
		return nil
	})
	m, err := statemachine.Open(fsys, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}})
	if !errors.Is(err, errDisk) || !errors.Is(err, diskerr.ErrWriteFailed) {
		t.Errorf("Open returned %v, want an error with %v and %v", err, errDisk, diskerr.ErrWriteFailed)
	}
	if err == nil {
		if err := m.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}
}

// TestCheckpointStopsAfterAFailedWrite makes one write or sync of a
// checkpoint fail. The Checkpoint fails with a failed write, which stops the
// process, and the Machine refuses every later entry and checkpoint, because
// a failed sync cannot be tried again. Open on the disk then starts at the
// checkpoint before, and the entries after it build the state.
func TestCheckpointStopsAfterAFailedWrite(t *testing.T) {
	cases := []struct {
		name  string
		class vfs.Class
		path  string
	}{
		{"a sync of the stream layer", vfs.ClassSync, "state/streams/"},
		{"a write of the table / state layer", vfs.ClassWrite, "state/kv/"},
		{"a sync of the table / state layer", vfs.ClassSync, "state/kv/"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			disk := vfs.NewMem()
			var failing atomic.Bool
			fsys := vfs.NewFault(disk, func(class vfs.Class, path string) error {
				if failing.Load() && class == c.class && strings.HasPrefix(path, c.path) {
					return errDisk
				}
				return nil
			})
			m, err := statemachine.Open(fsys, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			applyAll(t, m, history[:2]...)
			if err := m.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			applyAll(t, m, history[2:4]...)
			failing.Store(true)
			if err := m.Checkpoint(); !errors.Is(err, errDisk) || !errors.Is(err, diskerr.ErrWriteFailed) {
				t.Fatalf("Checkpoint returned %v, want an error with %v and %v", err, errDisk, diskerr.ErrWriteFailed)
			}
			failing.Store(false)
			if err := m.Apply(5, mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(history[4].at), Mutations: history[4].mutations})); !errors.Is(err, errDisk) {
				t.Errorf("Apply after the failed Checkpoint returned %v, want %v", err, errDisk)
			}
			if err := m.Checkpoint(); !errors.Is(err, errDisk) {
				t.Errorf("Checkpoint after the failed Checkpoint returned %v, want %v", err, errDisk)
			}
			if err := m.Close(); !errors.Is(err, errDisk) {
				t.Errorf("Close after the failed Checkpoint returned %v, want %v", err, errDisk)
			}
			again, err := statemachine.Open(disk, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}})
			if err != nil {
				t.Fatalf("Open after the failed Checkpoint: %v", err)
			}
			defer func() {
				if err := again.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			}()
			if again.AppliedLSN() != 2 {
				t.Fatalf("Open after the failed Checkpoint started at LSN %d, want LSN 2", again.AppliedLSN())
			}
			modelAt(t, 2).check(t, again, 2)
			applyAll(t, again, history[again.AppliedLSN():]...)
			if got, want := digest(t, again), digest(t, build(t, history...)); got != want {
				t.Errorf("after the entries after the checkpoint, the state digest is %s, want %s", got, want)
			}
		})
	}
}

// TestOpenStartsBothLayersAtTheLSNOfTheRootAfterEachCrash records a Machine
// that applies the history, makes a checkpoint after the second entry, and
// closes. The range deletions of the seventh and the eighth entries make the
// Table / State layer flush by itself, with no call of Checkpoint, and the
// flush of the close lets the Stream layer remove the segments and the stream
// that the last entries retired and dropped. The test crashes the
// disk at each boundary of the recording, keeps or loses what is not durable,
// and opens a Machine on the disk that the crash left. The Machine starts at
// the LSN of the applied record of the Table / State layer, both layers hold
// the state of the entries up to that LSN, and the entries after it build
// the state of the whole history.
func TestOpenStartsBothLayersAtTheLSNOfTheRootAfterEachCrash(t *testing.T) {
	rec := vfs.NewRecording(vfs.NewMem())
	m, err := statemachine.Open(rec, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}, StreamSegmentSize: smallSegments})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	start := len(rec.Ops())
	applyAll(t, m, history[:2]...)
	if err := m.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	checkpointed := len(rec.Ops())
	applyAll(t, m, history[2:]...)
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ops := rec.Ops()
	want := digest(t, build(t, history...))
	digests := []statemachine.Digest{}
	for n := range len(history) + 1 {
		digests = append(digests, digest(t, build(t, history[:n]...)))
	}
	for b := start; b <= len(ops); b++ {
		for _, fate := range []struct {
			name  string
			crash vfs.Crash
		}{{"lose", vfs.LoseUnsynced}, {"keep", vfs.KeepUnsynced}} {
			disk, err := rec.Crash(b, fate.crash)
			if err != nil {
				t.Fatalf("Crash at boundary %d: %v", b, err)
			}
			if err := checkStart(t, disk, b >= checkpointed, digests, want); err != nil {
				t.Fatalf("a crash at boundary %d of %d that %ss what is not durable: %v", b, len(ops), fate.name, err)
			}
		}
	}
}

// checkStart opens a Machine on disk, checks that its state is the state at
// the LSN at which it starts, and applies the rest of the history. With
// checkpointed, the Machine must start at LSN 2 or after.
func checkStart(t *testing.T, disk vfs.FS, checkpointed bool, digests []statemachine.Digest, want statemachine.Digest) (err error) {
	t.Helper()
	m, err := statemachine.Open(disk, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}, StreamSegmentSize: smallSegments})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, m.Close()) }()
	n := m.AppliedLSN()
	if checkpointed && n < 2 {
		return fmt.Errorf("the Machine starts at LSN %d, before the checkpoint at LSN 2", n)
	}
	if got := digest(t, m); got != digests[n] {
		return fmt.Errorf("the Machine starts at LSN %d with the digest %s, and the state at LSN %d has %s", n, got, n, digests[n])
	}
	if n > 0 && m.LeaderTime() != opt.Some(ids.StampOf(history[n-1].at)) {
		return fmt.Errorf("the Machine starts at LSN %d with the leader time %v, want %s", n, m.LeaderTime(), history[n-1].at)
	}
	applyAll(t, m, history[n:]...)
	if got := digest(t, m); got != want {
		return fmt.Errorf("after the rest of the history from LSN %d, the digest is %s, want %s", n, got, want)
	}
	return nil
}

// TestViewCloseStreamReclaimFailureCallsOnBroken checks that when View.Close
// unpins an LSN and triggers a stream segment unlink or <50% compaction that
// fails, the unified OnBroken callback fires once immediately, even when only
// Tables.OnBroken was provided.
func TestViewCloseStreamReclaimFailureCallsOnBroken(t *testing.T) {
	cases := []struct {
		name   string
		delete logentry.Mutation
		suffix string
	}{
		{
			name:   "retired segment unlink",
			delete: deleteEvents(1, 0, 2),
			suffix: "-00000000.seg",
		},
		{
			name:   "compaction temp create",
			delete: deleteEvents(1, 0, 3),
			suffix: ".tmp",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var failing atomic.Bool
				fsys := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, path string) error {
					if failing.Load() && class == vfs.ClassWrite && strings.HasPrefix(path, "state/streams/") && strings.HasSuffix(path, tc.suffix) {
						return errDisk
					}
					return nil
				})
				var mu sync.Mutex
				var broken []error
				onBroken := func(err error) {
					mu.Lock()
					broken = append(broken, err)
					mu.Unlock()
				}
				// SegmentSize 120 holds 4 events of 2 bytes (32 + 4*18 = 104 <= 120),
				// so 6 events span 2 segments; deleting 3 of 4 in seg 0 triggers <50%
				// compaction, and deleting all 4 retires seg 0.
				segSize := int64(120)
				if tc.name == "retired segment unlink" {
					segSize = smallSegments
				}
				ex := backgroundtest.New(t, clock.Real{})
				m, err := statemachine.Open(fsys, "state", statemachine.Options{
					Tables:            kv.Options{Clock: clock.Real{}, Executor: ex, OnBroken: onBroken},
					StreamSegmentSize: segSize,
				})
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				defer func() { _ = m.Close() }()

				if tc.name == "retired segment unlink" {
					applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{emit(1, 0, "e0", "e1", "e2", "e3")}})
				} else {
					applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{emit(1, 0, "e0", "e1", "e2", "e3", "e4", "e5")}})
				}
				checkpointAndWait(t, ex, m)

				// Pin a View before the delete so Checkpoint 2 cannot reclaim seg 0.
				v := view(t, m)
				applyAll(t, m, entry{at: t0.Add(time.Microsecond), mutations: []logentry.Mutation{tc.delete}})
				checkpointAndWait(t, ex, m)

				// Arm the disk fault, then close the View to trigger Views.reclaim().
				failing.Store(true)
				closeErr := v.Close()
				if !errors.Is(closeErr, errDisk) || !errors.Is(closeErr, diskerr.ErrWriteFailed) {
					t.Fatalf("View.Close returned %v, want %v with ErrWriteFailed", closeErr, errDisk)
				}
				mu.Lock()
				got := append([]error(nil), broken...)
				mu.Unlock()
				if len(got) != 1 || !errors.Is(got[0], errDisk) {
					t.Fatalf("OnBroken calls = %v, want 1 call with %v", got, errDisk)
				}
			})
		})
	}
}

// TestOnBrokenUnifiedAcrossBothStores verifies that fatal errors across KV
// and Stream fire OnBroken at most once, even when only Tables.OnBroken is set
// or when explicit per-store callbacks are set.
func TestOnBrokenUnifiedAcrossBothStores(t *testing.T) {
	t.Run("stream read corruption with only Tables.OnBroken", func(t *testing.T) {
		mem := vfs.NewMem()
		var mu sync.Mutex
		var broken []error
		m, err := statemachine.Open(mem, "state", statemachine.Options{
			Tables:            kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{}), OnBroken: func(err error) { mu.Lock(); broken = append(broken, err); mu.Unlock() }},
			StreamSegmentSize: smallSegments,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = m.Close() }()
		applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{emit(1, 0, "e0", "e1")}})
		f, err := mem.OpenReadWrite("state/streams/00000000000000000001/00000000000000000000-00000000.seg")
		if err != nil {
			t.Fatalf("OpenReadWrite: %v", err)
		}
		if _, err := f.WriteAt([]byte("X"), 32+12); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		_ = f.Close()

		v := view(t, m)
		defer func() { _ = v.Close() }()
		if _, err := v.StreamEvent(1, 0); !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Fatalf("StreamEvent = %v, want ErrDataCorrupted", err)
		}
		mu.Lock()
		got := append([]error(nil), broken...)
		mu.Unlock()
		if len(got) != 1 || !errors.Is(got[0], diskerr.ErrDataCorrupted) {
			t.Fatalf("OnBroken = %v, want 1 call with ErrDataCorrupted", got)
		}
	})

	t.Run("cascading beforeFlush failure fires OnBroken once", func(t *testing.T) {
		var failing atomic.Bool
		fsys := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, path string) error {
			if failing.Load() && class == vfs.ClassSync && strings.HasPrefix(path, "state/streams/") {
				return errDisk
			}
			return nil
		})
		var calls atomic.Int32
		onBroken := func(error) { calls.Add(1) }
		m, err := statemachine.Open(fsys, "state", statemachine.Options{
			Tables:  kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{}), OnBroken: onBroken},
			Streams: stream.Options{OnBroken: onBroken},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = m.Close() }()
		applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{emit(1, 0, "e0")}})
		failing.Store(true)
		if err := m.Checkpoint(); !errors.Is(err, errDisk) {
			t.Fatalf("Checkpoint = %v, want %v", err, errDisk)
		}
		if got := calls.Load(); got != 1 {
			t.Fatalf("OnBroken called %d times on cascading stream+kv break, want 1", got)
		}
	})
}
