//go:build osmiatest

package engine

import (
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// TestSnapshotOpenDoesNotWaitForBoundsComputation blocks real flush
// (installFlush) and merge (swapState) steps inside summarizeState
// (boundsOfState / denseCandidatesOf) and verifies versionState.mu is not held
// and View returns immediately while the swap is blocked. It also verifies
// that resetTimelineState does not run summarizeState under versionState.mu,
// and that Open with a new timeline resets the TimelineID.
func TestSnapshotOpenDoesNotWaitForBoundsComputation(t *testing.T) {
	checkBlockedStep := func(t *testing.T, wantKind StepKind, setup func(t *testing.T) *Engine) {
		t.Helper()
		synctest.Test(t, func(t *testing.T) {
			e := setup(t)
			entered := make(chan struct{})
			release := make(chan struct{})
			var enterOnce, releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			var armed atomic.Bool
			armed.Store(true)
			var hookHits atomic.Int64
			var muHeld atomic.Bool
			setHook(t, &onBeforeBounds, func() {
				hookHits.Add(1)
				if !e.versions.mu.TryLock() {
					muHeld.Store(true)
					enterOnce.Do(func() { close(entered) })
					return
				}
				e.versions.mu.Unlock()
				if armed.CompareAndSwap(true, false) {
					enterOnce.Do(func() { close(entered) })
					<-release
				}
			})

			done := make(chan struct{})
			var res Result
			var stepErr error
			go func() {
				defer close(done)
				res, stepErr = e.StepIfRoom()
			}()
			defer func() {
				unblock()
				<-done
			}()

			<-entered
			if !muHeld.Load() {
				snap, err := e.View()
				if err != nil {
					t.Fatal(err)
				}
				if err := snap.Close(); err != nil {
					t.Fatal(err)
				}
			}
			unblock()
			<-done
			if muHeld.Load() {
				t.Fatalf("step %v: versionState.mu was held during summarizeState", wantKind)
			}
			if hookHits.Load() == 0 {
				t.Fatalf("step %v: onBeforeBounds hook did not run", wantKind)
			}
			if stepErr != nil {
				t.Fatalf("StepIfRoom = %v", stepErr)
			}
			if !res.Ran() || res.Kind != wantKind {
				t.Fatalf("StepIfRoom = %+v, want kind %v", res, wantKind)
			}
		})
	}

	t.Run("real flush installFlush", func(t *testing.T) {
		checkBlockedStep(t, StepFlush, func(t *testing.T) *Engine {
			e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
			mustWrite(t, e, "", set("k", "v"))
			if err := e.Freeze(); err != nil {
				t.Fatal(err)
			}
			return e
		})
	})

	t.Run("real merge swapState", func(t *testing.T) {
		checkBlockedStep(t, StepMergeLevel0, func(t *testing.T) *Engine {
			f := testFixed()
			f.Level0MergeRuns = 2
			f.Level0RunsMax = 4
			e := mustOpen(t, options(vfs.NewMem(), f, nil))
			mustWrite(t, e, "", set("k1", "v1"))
			if err := e.Freeze(); err != nil {
				t.Fatal(err)
			}
			if r, err := e.StepIfRoom(); err != nil || r.Kind != StepFlush {
				t.Fatalf("flush 1 = (%+v, %v), want StepFlush", r, err)
			}
			mustWrite(t, e, "", set("k2", "v2"))
			if err := e.Freeze(); err != nil {
				t.Fatal(err)
			}
			if r, err := e.StepIfRoom(); err != nil || r.Kind != StepFlush {
				t.Fatalf("flush 2 = (%+v, %v), want StepFlush", r, err)
			}
			return e
		})
	})

	t.Run("resetTimelineState", func(t *testing.T) {
		e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
		cur := e.current()
		sum := summarizeState(cur, &e.fixed)
		held := false
		setHook(t, &onBeforeBounds, func() {
			if !e.versions.mu.TryLock() {
				held = true
				return
			}
			e.versions.mu.Unlock()
		})
		e.versions.resetTimelineState(cur, e.tick(), sum)
		if held {
			t.Fatal("versionState.mu was held during summarizeState")
		}
	})

	t.Run("open timeline reset", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			mem := vfs.NewMem()
			e := mustOpen(t, options(mem, testFixed(), nil))
			mustWrite(t, e, "", set("k", "v"))
			mustFlush(t, e)
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}

			o := options(mem, testFixed(), nil)
			clk := o.Clock.(*TestClock)
			tl := testTimeline(clk)
			tl.ID = base.TimelineID{2}
			o.Timeline = tl
			e2 := mustOpen(t, o)
			if id, ok := e2.current().TimelineID(); !ok || id != (base.TimelineID{2}) {
				t.Fatalf("reopened TimelineID = (%v, %t), want %v", id, ok, base.TimelineID{2})
			}
		})
	})
}
