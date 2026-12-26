package commitlog

import (
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/logstate"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/reclaim"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/segindex"
	"github.com/osmiadb/osmia/internal/opt"
)

// checkpointer owns the outermost CommitLog lock (checkpointer.mu), serializing
// checkpoint advancement, rotation waits, and segment reclamation against Close
// teardown.
//
// Invariants:
//   - Lock ordering is strictly checkpointer.mu -> reclaim.Remover.sem ->
//     segindex.Index.readMu -> logstate.State.mu -> gate.Gate.mu.
//   - Rotation waits run after state.AdvanceCheckpoint and before
//     remover.ReclaimEligible, and reclaim.Remover exposes no lock primitives,
//     so Remover.sem can never be held across a rotation wait.
//   - close is called strictly after writer.stage.Stop returns, so writer.file
//     has no concurrent owner and no remover call can run concurrently.
type checkpointer struct {
	mu           sync.Mutex
	dir          string
	state        *logstate.State
	remover      *reclaim.Remover
	index        *segindex.Index
	writer       *segmentWriter
	lock         io.Closer
	executor     *background.Executor
	ownsExecutor bool
}

func (cp *checkpointer) checkpoint(sh *logstate.Shard, isHandleClosed func() bool, lsn logentry.LSN) error {
	if isHandleClosed() {
		return journal.ErrClosed
	}
	cp.mu.Lock()
	defer cp.mu.Unlock()
	if isHandleClosed() {
		return journal.ErrClosed
	}
	switch step := cp.state.AdvanceCheckpoint(sh, lsn).(type) {
	case logstate.CheckpointClosed:
		return journal.ErrClosed
	case logstate.CheckpointAfterCommit:
		return fmt.Errorf("drop the entries of shard %q at checkpoint LSN %d: the last committed LSN is %d, and a checkpoint cannot be after it", sh.ID(), lsn, step.Committed)
	case logstate.CheckpointNoop:
		if err := cp.state.Failed(); err != nil {
			return err
		}
	case logstate.CheckpointFailed:
		return fmt.Errorf("drop the entries of shard %q at checkpoint LSN %d: %w", sh.ID(), lsn, step.Err)
	case logstate.CheckpointAdvanced:
		return cp.rotateAndReclaim(step.Rotation, sh.ID(), lsn, "checkpoint")
	}
	if err := cp.remover.ReclaimEligible(sh.ID(), lsn); err != nil {
		cp.state.Fail(err)
		return err
	}
	return nil
}

func (cp *checkpointer) markShipped(shardID ids.ShardID, lsn logentry.LSN) error {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	rot, err := cp.state.MarkShipped(shardID, lsn)
	if err != nil {
		return err
	}
	return cp.rotateAndReclaim(rot, shardID, lsn, "mark shipped")
}

func (cp *checkpointer) setCloneFloor(shardID ids.ShardID, floor opt.Val[logentry.LSN]) error {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	rot, err := cp.state.SetCloneFloor(shardID, floor)
	if err != nil {
		return err
	}
	lsn, _ := floor.Get()
	return cp.rotateAndReclaim(rot, shardID, lsn, "clone floor")
}

func (cp *checkpointer) rotateAndReclaim(rot logstate.Rotation, shardID ids.ShardID, lsn logentry.LSN, action string) error {
	switch r := rot.(type) {
	case logstate.NoRotation:
	case logstate.PendingRotation:
		if err := r.Wait(); err != nil {
			return fmt.Errorf("rotate CommitLog segment at %s of shard %q at LSN %d: %w", action, shardID, lsn, err)
		}
	}
	if err := cp.remover.ReclaimEligible(shardID, lsn); err != nil {
		cp.state.Fail(err)
		return err
	}
	return nil
}

func (cp *checkpointer) close(runErr error) error {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	err := errors.Join(runErr, cp.state.Failed())
	if cerr := cp.writer.closeFile(); cerr != nil {
		err = errors.Join(err, cerr)
	}
	err = errors.Join(err, cp.index.CloseAll())
	if cp.lock != nil {
		if cerr := cp.lock.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("unlock the CommitLog directory %s: %w", cp.dir, cerr))
		}
	}
	if cp.ownsExecutor {
		if xerr := cp.executor.Close(); xerr != nil {
			err = errors.Join(err, xerr)
		}
	}
	return err
}
