package harness

import (
	"context"
	"errors"
	"path/filepath"
	"syscall"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// streamDir is the directory of the Stream Store in the directory of a
// State Machine.
const streamDir = "streams"

// StepStreamCompact is the step of the Stream Store that a DiskFault can
// wait for: a compaction of a segment.
const StepStreamCompact = "stream_compact"

// storeRoot returns the store directory root and kind ("kv" or "streams")
// containing path, or ok=false when path is outside both store directories.
func storeRoot(path string) (root, kind string, ok bool) {
	cur := filepath.Clean(path)
	for {
		base := filepath.Base(cur)
		if base == check.EngineDir || base == streamDir {
			return cur, base, true
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", "", false
		}
		cur = parent
	}
}

// storeStopScenes returns the store-specific fault scenes for a server life
// that stopped as expected with want after injecting disk faults.
func storeStopScenes(want string, disk []DiskFault) []string {
	if want != events.WriteFailed(dberr.Msg{}).Event() {
		return nil
	}
	var out []string
	for _, f := range disk {
		if f.Step == StepStreamCompact {
			out = append(out, SceneStopOnStreamCompactFailure)
		}
		if f.Step == "" && f.File == ".seg" && (f.Op == DiskSync || (f.Op == DiskWrite && f.Errno == syscall.EIO)) {
			out = append(out, SceneStopOnStreamWriteFailure)
		}
	}
	return out
}

// storeKillScenes returns the store-specific fault scenes for a server life
// that killed itself during a store step.
func storeKillScenes(disk []DiskFault) []string {
	var out []string
	for _, f := range disk {
		if f.Kill && f.Step == StepStreamCompact {
			out = append(out, SceneKillInStreamCompact)
		}
	}
	return out
}

// runTxWorkers runs the workers of the load against the server at addr, in
// the life life, and waits for them. The workers start together, so that
// their requests overlap.
func runTxWorkersWithAuth(ctx context.Context, addr string, auth authIdentity, life int, workers []workload.TxWorker, rec *recorder) error {
	errs := make([]error, len(workers))
	begin := make(chan struct{})
	calls := testworkers.Start(len(workers), func(w int) error {
		<-begin
		errs[w] = sendAllWithAuth(ctx, addr, workers[w].Entry, auth, life, w, workers[w].Ops, rec)
		return nil
	})
	close(begin)
	return errors.Join(append(errs, calls.Wait())...)
}
