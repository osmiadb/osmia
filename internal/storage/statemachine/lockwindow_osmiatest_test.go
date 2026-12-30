//go:build osmiatest

package statemachine_test

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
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
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

var errInjectedFault = errors.New("injected disk fault")

// stageGate pauses the first arrival at targetStage using two 1-channel
// handshakes (zero multi-channel select).
type stageGate struct {
	target  statemachine.CommitStage
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func newStageGate(target statemachine.CommitStage) *stageGate {
	return &stageGate{
		target:  target,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (g *stageGate) hook(stage statemachine.CommitStage) {
	if stage != g.target || !g.armed.CompareAndSwap(true, false) {
		return
	}
	close(g.entered)
	<-g.release
}

// TestLockWindowStreamMutate pauses Apply(L) at StageAfterStreamMutate (after
// stream mutations and before tables.Write) and proves concurrent Views().View()
// observes L-1 cleanly without seeing appended or deleted stream positions.
func TestLockWindowStreamMutate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ex := backgroundtest.New(t, clock.Real{})
		m, err := statemachine.Open(vfs.NewMem(), umDir, statemachine.Options{
			Tables:            kv.Options{Clock: clock.Real{}, Executor: ex},
			StreamSegmentSize: umSegSize,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := m.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()

		applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{
			emit(1, 0, "a0", "a1"),
			emit(2, 0, "b0", "b1"),
		}})
		refBefore := digest(t, m)

		gate := newStageGate(statemachine.StageAfterStreamMutate)
		statemachine.SetCommitHook(gate.hook)
		defer statemachine.SetCommitHook(nil)

		rawL2 := mustEncode(t, logentry.Entry{
			LeaderTime: ids.StampOf(t0.Add(time.Second)),
			Mutations: []logentry.Mutation{
				emit(1, 2, "a2", "a3"),
				dropStream(2),
			},
		})

		var pinned *statemachine.View
		gate.armed.Store(true)
		err = testworkers.Start(2, func(i int) error {
			if i == 0 {
				return m.Apply(2, rawL2)
			}
			<-gate.entered
			v, err := m.Views().View()
			if err != nil {
				close(gate.release)
				return fmt.Errorf("View at StageAfterStreamMutate: %w", err)
			}
			pinned = v
			if v.LSN() != 1 {
				close(gate.release)
				return fmt.Errorf("View.LSN() = %d, want 1", v.LSN())
			}
			if _, err := v.StreamEvent(1, 2); !errors.Is(err, statemachine.ErrNoEvent) {
				close(gate.release)
				return fmt.Errorf("StreamEvent(1, 2) = %w, want ErrNoEvent", err)
			}
			if ev, err := v.StreamEvent(2, 0); err != nil {
				close(gate.release)
				return fmt.Errorf("StreamEvent(2, 0): %w", err)
			} else if string(ev) != "b0" {
				close(gate.release)
				return fmt.Errorf("StreamEvent(2, 0) = %q, want b0", ev)
			}
			if d, err := v.Digest(); err != nil {
				close(gate.release)
				return fmt.Errorf("View.Digest: %w", err)
			} else if d != refBefore {
				close(gate.release)
				return fmt.Errorf("View.Digest = %s, want %s", d, refBefore)
			}
			close(gate.release)
			return nil
		}).Wait()
		if err != nil {
			if pinned != nil {
				closeView(t, pinned)
			}
			t.Fatal(err)
		}

		refAfter := digest(t, m)
		checkpointAndWait(t, ex, m)
		if d, err := pinned.Digest(); err != nil || d != refBefore {
			closeView(t, pinned)
			t.Fatalf("pinned View.Digest after L=2 + Checkpoint = (%s, %v), want %s", d, err, refBefore)
		}
		closeView(t, pinned)

		vAfter := view(t, m)
		defer closeView(t, vAfter)
		if d, err := vAfter.Digest(); err != nil || vAfter.LSN() != 2 || d != refAfter {
			t.Fatalf("post-commit View = (LSN %d, %s, %v), want (2, %s)", vAfter.LSN(), d, err, refAfter)
		}
	})
}

// TestLockWindowW2TablesWrite pauses Apply(L) at StageAfterTablesWrite (after
// tables.Write, BEFORE the publication of L), freezes the KV memtable, as a
// checkpoint of the owner does while the entries go on, and lets the KV
// flush of the stage and afterFlush complete while paused, proves concurrent Views().View() observes
// L with Ref[L].Digest, and proves zero retired .seg files remain on disk
// after v.Close().
func TestLockWindowW2TablesWrite(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })

	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		ex := backgroundtest.New(t, clock.Real{})
		m, err := statemachine.Open(mem, umDir, statemachine.Options{
			Tables:            kv.Options{Clock: clock.Real{}, Executor: ex},
			StreamSegmentSize: smallSegments,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := m.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()

		// LSN 1: create stream 1 with 2 segments (seg 0 = pos 0..1, seg 1 = pos 2..3),
		// and KV keys that the range deletes of LSN 2 narrow.
		applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{
			emit(1, 0, "e0", "e1", "e2", "e3"),
			put("r/a", "1"), put("r/b", "2"), put("r/c", "3"), put("r/d", "4"),
		}})
		checkpointAndWait(t, ex, m)

		// Name the .seg that LSN 2 retires.
		retiredSeg := "00000000000000000000-00000000.seg"

		// Prepare LSN 2: retire stream 1 seg 0 (pos 0..2), and include 4
		// TableDeleteRanges.
		entryL2 := logentry.Entry{
			LeaderTime: ids.StampOf(t0.Add(time.Second)),
			Mutations: []logentry.Mutation{
				deleteEvents(1, 0, 2),
				delRange("r/a", "r/b"),
				delRange("r/b", "r/c"),
				delRange("r/c", "r/d"),
				delRange("r/d", "r/e"),
			},
		}
		rawL2 := mustEncode(t, entryL2)

		// Precompute Ref[2].Digest on an empty Machine.
		refM := build(t, entry{at: t0, mutations: []logentry.Mutation{
			emit(1, 0, "e0", "e1", "e2", "e3"),
			put("r/a", "1"), put("r/b", "2"), put("r/c", "3"), put("r/d", "4"),
		}})
		if err := refM.Apply(2, rawL2); err != nil {
			t.Fatalf("refM.Apply(2): %v", err)
		}
		refL2 := digest(t, refM)

		gate := newStageGate(statemachine.StageAfterTablesWrite)
		statemachine.SetCommitHook(gate.hook)
		defer statemachine.SetCommitHook(nil)

		var vAtW2 *statemachine.View
		gate.armed.Store(true)
		err = testworkers.Start(2, func(i int) error {
			if i == 0 {
				return m.Apply(2, rawL2)
			}
			<-gate.entered
			// Freeze, and let the KV flush & afterFlush finish BEFORE the publication of LSN 2.
			if _, err := m.Freeze(); err != nil {
				close(gate.release)
				return fmt.Errorf("Freeze at W2: %w", err)
			}
			ex.RunUntilQuiet()
			durable, err := m.CheckpointLSN()
			if err != nil {
				close(gate.release)
				return fmt.Errorf("CheckpointLSN at W2: %w", err)
			}
			if durable != 2 {
				close(gate.release)
				return fmt.Errorf("expected the KV flush to reach LSN 2 at W2, got LSN %d", durable)
			}

			// Concurrent View at W2 (after KV flush + afterFlush, before the publication).
			v, err := m.Views().View()
			if err != nil {
				close(gate.release)
				return fmt.Errorf("View at W2: %w", err)
			}
			vAtW2 = v
			if v.LSN() != 2 {
				close(gate.release)
				return fmt.Errorf("W2 View.LSN() = %d, want 2", v.LSN())
			}
			if d, err := v.Digest(); err != nil {
				close(gate.release)
				return fmt.Errorf("W2 View.Digest: %w", err)
			} else if d != refL2 {
				close(gate.release)
				return fmt.Errorf("W2 View.Digest = %s, want %s", d, refL2)
			}
			close(gate.release)
			return nil
		}).Wait()
		if err != nil {
			if vAtW2 != nil {
				closeView(t, vAtW2)
			}
			t.Fatal(err)
		}

		// After Apply(2) publishes LSN 2, vAtW2 must still match Ref[2].
		if d, err := vAtW2.Digest(); err != nil || d != refL2 {
			closeView(t, vAtW2)
			t.Fatalf("W2 View.Digest after Apply returned = (%s, %v), want %s", d, err, refL2)
		}
		// Close vAtW2 and wait; zero retired .seg files may remain on disk.
		closeView(t, vAtW2)
		ex.RunUntilQuiet()

		if segFiles, err := mem.List(filepath.Join(umDir, "streams", fmt.Sprintf("%020d", 1))); err == nil && slices.Contains(segFiles, retiredSeg) {
			t.Fatalf("retired stream segment %s still on disk after W2 View.Close: %v", retiredSeg, segFiles)
		}
	})
}

// TestLockWindowW4StreamReclaim pauses View.Close() at StageBeforeStreamReclaim
// and runs concurrent Views().View(), StreamEvent, and Digest reads both before
// and concurrently with streams.Reclaim (covering segment compaction, retired
// segment unlink, and dropped stream removal).
func TestLockWindowW4StreamReclaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		ex := backgroundtest.New(t, clock.Real{})
		m, err := statemachine.Open(mem, umDir, statemachine.Options{
			Tables:            kv.Options{Clock: clock.Real{}, Executor: ex},
			StreamSegmentSize: umSegSize,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := m.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()

		// Stream 1: 10 events -> seg 0 (pos 0..7) + seg 1 (pos 8..9); stream 2: 2 events (will be dropped).
		applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{
			emit(1, 0, "e000", "e001", "e002", "e003", "e004", "e005", "e006", "e007", "e008", "e009"),
			emit(2, 0, "d0", "d1"),
		}})
		checkpointAndWait(t, ex, m)
		vOld := view(t, m)

		// Delete 5 of 8 in seg 0 (<50% compactable) and drop stream 2; checkpoint so durable == 2.
		applyAll(t, m, entry{at: t0.Add(time.Second), mutations: []logentry.Mutation{
			deleteEvents(1, 0, 5),
			dropStream(2),
		}})
		checkpointAndWait(t, ex, m)

		// Advance to LSN 3 so a View pinned at LSN 3 has minOpen == 3 > deleteLSN 2,
		// letting vOld.Close() execute real compaction + dropped-stream removal!
		applyAll(t, m, entry{at: t0.Add(2 * time.Second), mutations: []logentry.Mutation{
			put("marker", "3"),
		}})
		ref3 := digest(t, m)
		vNew := view(t, m)
		defer closeView(t, vNew)

		gate := newStageGate(statemachine.StageBeforeStreamReclaim)
		statemachine.SetCommitHook(gate.hook)
		defer statemachine.SetCommitHook(nil)

		gate.armed.Store(true)
		err = testworkers.Start(3, func(i int) error {
			switch i {
			case 0:
				return vOld.Close()
			case 1:
				<-gate.entered
				// Take a concurrent View while vOld.Close is paused at StageBeforeStreamReclaim.
				vConc, err := m.Views().View()
				if err != nil {
					close(gate.release)
					return fmt.Errorf("concurrent View at W4: %w", err)
				}
				if d, err := vConc.Digest(); err != nil {
					_ = vConc.Close()
					close(gate.release)
					return fmt.Errorf("W4 paused View.Digest: %w", err)
				} else if d != ref3 {
					_ = vConc.Close()
					close(gate.release)
					return fmt.Errorf("W4 paused View.Digest = %s, want %s", d, ref3)
				}
				// Release vOld.Close so streams.Reclaim runs concurrently with our reads.
				close(gate.release)
				for range 20 {
					for pos := uint64(5); pos < 10; pos++ {
						ev, err := vConc.StreamEvent(1, pos)
						want := fmt.Sprintf("e%03d", pos)
						if err != nil {
							_ = vConc.Close()
							return fmt.Errorf("concurrent StreamEvent(1, %d): %w", pos, err)
						}
						if string(ev) != want {
							_ = vConc.Close()
							return fmt.Errorf("concurrent StreamEvent(1, %d) = %q, want %q", pos, ev, want)
						}
					}
					if d, err := vConc.Digest(); err != nil {
						_ = vConc.Close()
						return fmt.Errorf("concurrent View.Digest during reclaim: %w", err)
					} else if d != ref3 {
						_ = vConc.Close()
						return fmt.Errorf("concurrent View.Digest during reclaim = %s, want %s", d, ref3)
					}
				}
				return vConc.Close()
			default:
				<-gate.entered
				for range 20 {
					vTmp, err := m.Views().View()
					if err != nil {
						return fmt.Errorf("worker 2 View: %w", err)
					}
					ev, err := vTmp.StreamEvent(1, 7)
					if err != nil {
						_ = vTmp.Close()
						return fmt.Errorf("worker 2 StreamEvent(1, 7): %w", err)
					}
					if string(ev) != "e007" {
						_ = vTmp.Close()
						return fmt.Errorf("worker 2 StreamEvent(1, 7) = %q, want e007", ev)
					}
					if err := vTmp.Close(); err != nil {
						return fmt.Errorf("worker 2 View.Close: %w", err)
					}
				}
				return nil
			}
		}).Wait()
		if err != nil {
			t.Fatal(err)
		}

		// Verify compaction gen 1 ran and dropped stream 2 directory is gone.
		segFiles, err := mem.List(filepath.Join(umDir, "streams", fmt.Sprintf("%020d", 1)))
		if err != nil || !slices.Contains(segFiles, "00000000000000000000-00000001.seg") {
			t.Fatalf("stream 1 segments after W4 reclaim = %v, %v, want gen-1 compacted segment", segFiles, err)
		}
		if stDirs, err := mem.List(filepath.Join(umDir, "streams")); err != nil || slices.Contains(stDirs, fmt.Sprintf("%020d", 2)) {
			t.Fatalf("stream dirs after W4 reclaim = %v, %v, want dropped stream 2 removed", stDirs, err)
		}
	})
}

// Fault Matrix F1-F5.

type faultEnv struct {
	mem        *vfs.Mem
	fsys       *vfs.Fault
	armed      atomic.Bool
	broken     atomic.Bool
	onBrokenN  atomic.Int32
	mu         sync.Mutex
	brokenErrs []error
	afterOps   []string
	match      func(class vfs.Class, path string) bool
}

func newFaultEnv(match func(class vfs.Class, path string) bool) *faultEnv {
	fe := &faultEnv{match: match}
	fe.mem = vfs.NewMem()
	fe.fsys = vfs.NewFault(fe.mem, func(class vfs.Class, path string) error {
		if fe.broken.Load() && class != vfs.ClassRead {
			fe.mu.Lock()
			fe.afterOps = append(fe.afterOps, string(class)+" "+path)
			fe.mu.Unlock()
		}
		if fe.armed.Load() && fe.match != nil && fe.match(class, path) {
			return errInjectedFault
		}
		return nil
	})
	return fe
}

func (fe *faultEnv) onBroken(err error) {
	fe.broken.Store(true)
	fe.onBrokenN.Add(1)
	fe.mu.Lock()
	fe.brokenErrs = append(fe.brokenErrs, err)
	fe.mu.Unlock()
}

func (fe *faultEnv) assertBrokenOnceNoPostWrites(t *testing.T, wantErr error) {
	t.Helper()
	if n := fe.onBrokenN.Load(); n != 1 {
		t.Fatalf("OnBroken called %d times, want 1 (errs=%v)", n, fe.brokenErrs)
	}
	fe.mu.Lock()
	errs := slices.Clone(fe.brokenErrs)
	after := slices.Clone(fe.afterOps)
	fe.mu.Unlock()
	if wantErr != nil && !errors.Is(errs[0], wantErr) {
		t.Fatalf("OnBroken err = %v, want %v", errs[0], wantErr)
	}
	if len(after) != 0 {
		t.Fatalf("disk writes/syncs occurred after OnBroken: %v", after)
	}
}

// assertCleanReopen opens a fresh Machine on disk, replays commits from
// AppliedLSN()+1..len(commits), and verifies Digest() == wantDigest.
func assertCleanReopen(t *testing.T, disk *vfs.Mem, segSize int64, commits [][]byte, wantDigest statemachine.Digest) {
	t.Helper()
	m, err := statemachine.Open(disk, umDir, statemachine.Options{
		Tables:            kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})},
		StreamSegmentSize: segSize,
	})
	if err != nil {
		t.Fatalf("reopen after fault: %v", err)
	}
	defer func() {
		if err := m.Close(); err != nil {
			t.Errorf("close reopened Machine: %v", err)
		}
	}()
	for m.AppliedLSN() < logentry.LSN(len(commits)) {
		next := m.AppliedLSN() + 1
		if err := m.Apply(next, commits[next-1]); err != nil {
			t.Fatalf("reopen replay LSN %d: %v", next, err)
		}
	}
	if got := digest(t, m); got != wantDigest {
		t.Fatalf("reopened Digest = %s, want %s", got, wantDigest)
	}
}

// TestFaultMatrixF1BeforeFlushSync injects vfs.Fault into beforeFlush Stream
// Sync, proving OnBroken fires exactly once, zero disk
// mutations occur after break, and reopening recovers cleanly from prior manifest.
func TestFaultMatrixF1BeforeFlushSync(t *testing.T) {
	cases := []struct {
		name   string
		prefix string
		mut    logentry.Mutation
	}{
		{"F1a stream Sync", filepath.Join(umDir, "streams") + "/", emit(1, 1, "e1")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fe := newFaultEnv(func(class vfs.Class, path string) bool {
					return class == vfs.ClassSync && strings.HasPrefix(path, tc.prefix)
				})
				ex := backgroundtest.New(t, clock.Real{})
				m, err := statemachine.Open(fe.fsys, umDir, statemachine.Options{
					Tables:            kv.Options{Clock: clock.Real{}, Executor: ex, OnBroken: fe.onBroken},
					StreamSegmentSize: smallSegments,
				})
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				e1 := mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0), Mutations: []logentry.Mutation{
					emit(1, 0, "e0"),
				}})
				e2 := mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0.Add(time.Second)), Mutations: []logentry.Mutation{tc.mut}})
				if err := m.Apply(1, e1); err != nil {
					t.Fatalf("Apply(1): %v", err)
				}
				checkpointAndWait(t, ex, m)
				if err := m.Apply(2, e2); err != nil {
					t.Fatalf("Apply(2): %v", err)
				}
				ref2 := digest(t, m)

				fe.armed.Store(true)
				if err := m.Checkpoint(); !errors.Is(err, errInjectedFault) {
					t.Fatalf("Checkpoint = %v, want %v", err, errInjectedFault)
				}
				ex.RunUntilQuiet()
				_ = m.Close()
				fe.assertBrokenOnceNoPostWrites(t, errInjectedFault)
				assertCleanReopen(t, fe.mem.Clone(), smallSegments, [][]byte{e1, e2}, ref2)
			})
		})
	}
}

// TestFaultMatrixF3AfterFlushStreamReclaim injects vfs.Fault into afterFlush
// streams.Reclaim across (a) retired .seg unlink, (b) <50% .seg.tmp write,
// (c) <50% .seg.tmp sync, and (d) <50% .seg read during compaction.
func TestFaultMatrixF3AfterFlushStreamReclaim(t *testing.T) {
	cases := []struct {
		name    string
		segSize int64
		emitEvs []string
		del     logentry.Mutation
		match   func(class vfs.Class, path string) bool
	}{
		{
			name:    "F3a retired seg unlink",
			segSize: smallSegments,
			emitEvs: []string{"e0", "e1", "e2", "e3"},
			del:     deleteEvents(1, 0, 2),
			match: func(class vfs.Class, path string) bool {
				return class == vfs.ClassWrite && strings.HasPrefix(path, filepath.Join(umDir, "streams")+"/") && strings.HasSuffix(path, "-00000000.seg")
			},
		},
		{
			name:    "F3b compact seg.tmp write",
			segSize: 120,
			emitEvs: []string{"e0", "e1", "e2", "e3", "e4", "e5"},
			del:     deleteEvents(1, 0, 3),
			match: func(class vfs.Class, path string) bool {
				return class == vfs.ClassWrite && strings.HasPrefix(path, filepath.Join(umDir, "streams")+"/") && strings.HasSuffix(path, ".tmp")
			},
		},
		{
			name:    "F3c compact seg.tmp sync",
			segSize: 120,
			emitEvs: []string{"e0", "e1", "e2", "e3", "e4", "e5"},
			del:     deleteEvents(1, 0, 3),
			match: func(class vfs.Class, path string) bool {
				return class == vfs.ClassSync && strings.HasPrefix(path, filepath.Join(umDir, "streams")+"/") && strings.HasSuffix(path, ".tmp")
			},
		},
		{
			name:    "F3d compact seg read",
			segSize: 120,
			emitEvs: []string{"e0", "e1", "e2", "e3", "e4", "e5"},
			del:     deleteEvents(1, 0, 3),
			match: func(class vfs.Class, path string) bool {
				return class == vfs.ClassRead && strings.HasPrefix(path, filepath.Join(umDir, "streams")+"/") && strings.HasSuffix(path, "-00000000.seg")
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fe := newFaultEnv(tc.match)
				ex := backgroundtest.New(t, clock.Real{})
				m, err := statemachine.Open(fe.fsys, umDir, statemachine.Options{
					Tables:            kv.Options{Clock: clock.Real{}, Executor: ex, OnBroken: fe.onBroken},
					StreamSegmentSize: tc.segSize,
				})
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				e1 := mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0), Mutations: []logentry.Mutation{emit(1, 0, tc.emitEvs...)}})
				e2 := mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0.Add(time.Second)), Mutations: []logentry.Mutation{tc.del}})
				if err := m.Apply(1, e1); err != nil {
					t.Fatalf("Apply(1): %v", err)
				}
				checkpointAndWait(t, ex, m)
				if err := m.Apply(2, e2); err != nil {
					t.Fatalf("Apply(2): %v", err)
				}
				ref2 := digest(t, m)

				fe.armed.Store(true)
				if err := m.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint: %v", err)
				}
				ex.RunUntilQuiet()
				_ = m.Close()
				fe.assertBrokenOnceNoPostWrites(t, errInjectedFault)
				assertCleanReopen(t, fe.mem.Clone(), tc.segSize, [][]byte{e1, e2}, ref2)
			})
		})
	}
}

// TestFaultMatrixF4ViewCloseDelayedReclaim injects vfs.Fault into View.Close()
// delayed .seg unlink / compaction, proving OnBroken
// fires once, zero writes occur after break, and reopening recovers cleanly.
func TestFaultMatrixF4ViewCloseDelayedReclaim(t *testing.T) {
	t.Run("F4b delayed seg unlink", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fe := newFaultEnv(func(class vfs.Class, path string) bool {
				return class == vfs.ClassWrite && strings.HasPrefix(path, filepath.Join(umDir, "streams")+"/") && strings.HasSuffix(path, "-00000000.seg")
			})
			ex := backgroundtest.New(t, clock.Real{})
			m, err := statemachine.Open(fe.fsys, umDir, statemachine.Options{
				Tables:            kv.Options{Clock: clock.Real{}, Executor: ex, OnBroken: fe.onBroken},
				StreamSegmentSize: smallSegments,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			e1 := mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0), Mutations: []logentry.Mutation{emit(1, 0, "e0", "e1", "e2", "e3")}})
			e2 := mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0.Add(time.Second)), Mutations: []logentry.Mutation{deleteEvents(1, 0, 2)}})
			if err := m.Apply(1, e1); err != nil {
				t.Fatalf("Apply(1): %v", err)
			}
			checkpointAndWait(t, ex, m)
			v := view(t, m)
			if err := m.Apply(2, e2); err != nil {
				t.Fatalf("Apply(2): %v", err)
			}
			ref2 := digest(t, m)
			checkpointAndWait(t, ex, m)

			fe.armed.Store(true)
			if err := v.Close(); !errors.Is(err, errInjectedFault) {
				t.Fatalf("View.Close = %v, want %v", err, errInjectedFault)
			}
			ex.RunUntilQuiet()
			_ = m.Close()
			fe.assertBrokenOnceNoPostWrites(t, errInjectedFault)
			assertCleanReopen(t, fe.mem.Clone(), smallSegments, [][]byte{e1, e2}, ref2)
		})
	})

	t.Run("F4c delayed seg.tmp compaction", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fe := newFaultEnv(func(class vfs.Class, path string) bool {
				return class == vfs.ClassWrite && strings.HasPrefix(path, filepath.Join(umDir, "streams")+"/") && strings.HasSuffix(path, ".tmp")
			})
			ex := backgroundtest.New(t, clock.Real{})
			m, err := statemachine.Open(fe.fsys, umDir, statemachine.Options{
				Tables:            kv.Options{Clock: clock.Real{}, Executor: ex, OnBroken: fe.onBroken},
				StreamSegmentSize: 120,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			e1 := mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0), Mutations: []logentry.Mutation{emit(1, 0, "e0", "e1", "e2", "e3", "e4", "e5")}})
			e2 := mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0.Add(time.Second)), Mutations: []logentry.Mutation{deleteEvents(1, 0, 3)}})
			if err := m.Apply(1, e1); err != nil {
				t.Fatalf("Apply(1): %v", err)
			}
			checkpointAndWait(t, ex, m)
			v := view(t, m)
			if err := m.Apply(2, e2); err != nil {
				t.Fatalf("Apply(2): %v", err)
			}
			ref2 := digest(t, m)
			checkpointAndWait(t, ex, m)

			fe.armed.Store(true)
			if err := v.Close(); !errors.Is(err, errInjectedFault) {
				t.Fatalf("View.Close = %v, want %v", err, errInjectedFault)
			}
			ex.RunUntilQuiet()
			_ = m.Close()
			fe.assertBrokenOnceNoPostWrites(t, errInjectedFault)
			assertCleanReopen(t, fe.mem.Clone(), 120, [][]byte{e1, e2}, ref2)
		})
	})
}

// TestFaultMatrixF5StreamCorruption verifies that bit-flip corruption during
// StreamEvent fires OnBroken exactly once with zero post-break disk mutations.
func TestFaultMatrixF5StreamCorruption(t *testing.T) {
	t.Run("F5b StreamEvent bit-flip corruption", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fe := newFaultEnv(nil)
			ex := backgroundtest.New(t, clock.Real{})
			m, err := statemachine.Open(fe.fsys, umDir, statemachine.Options{
				Tables:            kv.Options{Clock: clock.Real{}, Executor: ex, OnBroken: fe.onBroken},
				StreamSegmentSize: smallSegments,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			e1 := mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0), Mutations: []logentry.Mutation{emit(1, 0, "ev0", "ev1")}})
			if err := m.Apply(1, e1); err != nil {
				t.Fatalf("Apply(1): %v", err)
			}
			checkpointAndWait(t, ex, m)
			cleanBackup := fe.mem.Clone()
			ref1 := digest(t, m)

			segPath := filepath.Join(umDir, "streams", fmt.Sprintf("%020d", 1), "00000000000000000000-00000000.seg")
			f, err := fe.mem.OpenReadWrite(segPath)
			if err != nil {
				t.Fatalf("OpenReadWrite %s: %v", segPath, err)
			}
			var b [1]byte
			if _, err := f.ReadAt(b[:], 32+16); err != nil {
				t.Fatalf("ReadAt: %v", err)
			}
			b[0] ^= 0xff
			if _, err := f.WriteAt(b[:], 32+16); err != nil {
				t.Fatalf("WriteAt: %v", err)
			}
			_ = f.Close()

			v := view(t, m)
			if _, err := v.StreamEvent(1, 0); !errors.Is(err, diskerr.ErrDataCorrupted) {
				_ = v.Close()
				t.Fatalf("StreamEvent on bit-flipped .seg = %v, want ErrDataCorrupted", err)
			}
			_ = v.Close()
			ex.RunUntilQuiet()
			_ = m.Close()
			fe.assertBrokenOnceNoPostWrites(t, diskerr.ErrDataCorrupted)
			assertCleanReopen(t, cleanBackup, smallSegments, [][]byte{e1}, ref1)
		})
	})
}
