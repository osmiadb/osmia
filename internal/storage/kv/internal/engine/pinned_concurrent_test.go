package engine

import (
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// TestReadersOfHeldSnapshotsSeeTheirVersionWhileTheirMemtablesMove runs
// readers on several goroutines, with no memory for pinned memtables. Each
// reader holds a snapshot over several reads, while the test goroutine
// writes the versions, freezes, and flushes. A flush moves the memtable of
// each snapshot that holds it at that moment, while its reader reads it.
// Each read of a snapshot gives the version that its first read gave
// (SE-2). The race detector checks the change of the form of the memtables.
// The order of the moves and the reads depends on the goroutines; the test
// of the points of the move forces each order.
func TestReadersOfHeldSnapshotsSeeTheirVersionWhileTheirMemtablesMove(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), pinnedFixed(0), nil))
	var done atomic.Bool
	calls := testworkers.Start(4, func(int) error {
		for !done.Load() {
			s, err := e.View()
			if err != nil {
				return err
			}
			first, err := checkVersion(s)
			for range 4 {
				if err != nil {
					break
				}
				var v int
				if v, err = checkVersion(s); err == nil && v != first {
					err = fmt.Errorf("a snapshot read the version %d, and then the version %d", first, v)
				}
			}
			err = errors.Join(err, s.Close())
			if err != nil {
				return err
			}
		}
		return nil
	})
	var werr error
	for v := 1; v <= versions && werr == nil; v++ {
		werr = e.Write(versionBatch(v), []byte(strconv.Itoa(v)), nil)
		if werr == nil && v%3 == 0 {
			werr = e.Freeze()
		}
		if werr == nil && v%3 == 0 {
			_, werr = e.Step()
		}
	}
	done.Store(true)
	if err := calls.Wait(); err != nil {
		t.Fatal(err)
	}
	if werr != nil {
		t.Fatal(werr)
	}
	if err := CheckPinned(e); err != nil {
		t.Fatal(err)
	}
	if err := e.checkFiles(nil); err != nil {
		t.Fatal(err)
	}
}
