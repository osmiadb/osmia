//go:build osmiatest

package manifest

import (
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// TestCheckNamesAllowsInFlightRemoval checks that CheckNames permits a file
// that is currently tracked in removing while its VFS Remove runs outside
// Dir.mu.
func TestCheckNamesAllowsInFlightRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		hfs := &vfstest.HookFS{Base: mem}
		d := mustOpen(t, hfs)
		e := newEngine(d, 401)
		e.mustStep(t, change{data: 1})
		dropped := dataNames(e.state)[0]
		h := mustHold(t, d, e.state)
		e.mustStep(t, change{drop: []base.FileName{dropped}})

		gate := newRemoveGate(dropped.String())
		hfs.OnRemove = gate.hook

		relDone := make(chan error, 1)
		go func() { relDone <- h.Release() }()
		<-gate.entered
		synctest.Wait()

		if err := d.CheckNames(false); err != nil {
			t.Fatalf("CheckNames failed while %s was in flight: %v", dropped, err)
		}

		close(gate.release)
		if err := <-relDone; err != nil {
			t.Fatal(err)
		}
		if err := d.CheckNames(false); err != nil {
			t.Fatalf("CheckNames failed after removal completed: %v", err)
		}
		mustClose(t, d)
	})
}
