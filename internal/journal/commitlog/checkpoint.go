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
//   - Only cut requests a segment rotation; it holds checkpointer.mu until the
//     rotation completes and eligible closed segments are reclaimed so at most
//     one rotateReq is active in logstate.State.
//   - checkpoint, markShipped, and setCloneFloor never wait on a rotation and
//     only reclaim closed segments already eligible in logstate.State.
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

func (cp *checkpointer) cut() error {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	switch step := cp.state.RequestCut().(type) {
	case logstate.CutClosed:
		return journal.ErrClosed
	case logstate.CutFailed:
		return fmt.Errorf("cut CommitLog segment: %w", step.Err)
	case logstate.CutNoop:
		return nil
	case logstate.CutPending:
		if err := step.Rotation.Wait(); err != nil {
			return fmt.Errorf("rotate CommitLog segment at cut: %w", err)
		}
		if err := cp.remover.ReclaimEligibleAtCut(); err != nil {
			cp.state.Fail(err)
			return err
		}
		return nil
	}
	return nil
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
	if err := cp.state.MarkShipped(shardID, lsn); err != nil {
		return err
	}
	if err := cp.remover.ReclaimEligible(shardID, lsn); err != nil {
		cp.state.Fail(err)
		return err
	}
	return nil
}

func (cp *checkpointer) setCloneFloor(shardID ids.ShardID, floor opt.Val[logentry.LSN]) error {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	if err := cp.state.SetCloneFloor(shardID, floor); err != nil {
		return err
	}
	lsn, _ := floor.Get()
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
