//go:build osmiatest

package engine

import (
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

// TestSnapshotOpenDoesNotWaitForBoundsComputation blocks a state swap inside
// summarizeState (boundsOf / dense candidate computation) and verifies that
// View returns immediately while the swap is blocked.
func TestSnapshotOpenDoesNotWaitForBoundsComputation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
		mustWrite(t, e, "", set("k", "v"))
		mustFlush(t, e)

		entered := make(chan struct{})
		release := make(chan struct{})
		armed := true
		setHook(t, &onBeforeBounds, func() {
			if !armed {
				return
			}
			armed = false
			close(entered)
			<-release
		})

		done := make(chan struct{})
		go func() {
			defer close(done)
			testStep(t, e, nil, func(b *manifest.Builder, _ *manifest.State) {
				b.SetApplied([]byte("swap"))
			})
		}()

		<-entered
		// View must complete while summarizeState is still blocked.
		snap, err := e.View()
		if err != nil {
			t.Fatal(err)
		}
		if err := snap.Close(); err != nil {
			t.Fatal(err)
		}
		close(release)
		<-done
	})
}
