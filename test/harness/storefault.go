package harness

import (
	"context"
	"errors"
	"path/filepath"
	"syscall"

	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// streamDir is the directory of the Stream Store in the directory of a
// State Machine.
const streamDir = "streams"

// Additional store step names that a DiskFault can wait for across the
// Columnar Store and the Stream Store.
const (
	StepColumnarMerge   = "columnar_merge"
	StepColumnarRewrite = "columnar_rewrite"
	StepStreamCompact   = "stream_compact"
)

// storeRoot returns the store directory root and kind ("kv", "columnar", or
// "streams") containing path, or ok=false when path is outside all three
// store directories.
func storeRoot(path string) (root, kind string, ok bool) {
	cur := filepath.Clean(path)
	for {
		base := filepath.Base(cur)
		if base == engineDir || base == columnarDir || base == streamDir {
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
	if want != events.WriteFailed("").Event() {
		return nil
	}
	var out []string
	for _, f := range disk {
		switch f.Step {
		case StepColumnarMerge:
			out = append(out, SceneStopOnColumnarMergeFailure)
		case StepColumnarRewrite:
			out = append(out, SceneStopOnColumnarRewriteFailure)
		case StepStreamCompact:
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
		if !f.Kill {
			continue
		}
		switch f.Step {
		case StepColumnarMerge:
			out = append(out, SceneKillInColumnarMerge)
		case StepColumnarRewrite:
			out = append(out, SceneKillInColumnarRewrite)
		case StepStreamCompact:
			out = append(out, SceneKillInStreamCompact)
		}
	}
	return out
}

// runTxWorkers runs the workers of the load against the server at addr, in
// the life life, and waits for them. The workers start together, so that
// their requests overlap.
func runTxWorkers(ctx context.Context, addr string, life int, workers []txWorker, rec *recorder) error {
	errs := make([]error, len(workers))
	begin := make(chan struct{})
	calls := testworkers.Start(len(workers), func(w int) error {
		<-begin
		errs[w] = sendAll(ctx, addr, workers[w].entry, life, w, workers[w].ops, rec)
		return nil
	})
	close(begin)
	return errors.Join(append(errs, calls.Wait())...)
}
