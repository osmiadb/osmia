package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// nodeBackupHost adapts *Node to backup.Host without adding methods to *Node
// or exposing hub internals to package backup.
type nodeBackupHost struct {
	n *Node
}

func (h nodeBackupHost) DatabaseID() opt.Val[ids.DatabaseID] {
	dh, ok := h.n.DatabaseHistory().Get()
	if !ok {
		return opt.None[ids.DatabaseID]()
	}
	return opt.Some(dh.DatabaseID())
}

func (h nodeBackupHost) ShardIDs() []ids.ShardID {
	out := make([]ids.ShardID, len(h.n.shards))
	for i, sh := range h.n.shards {
		out[i] = sh.id
	}
	return out
}

func (h nodeBackupHost) CloseShardTime(ctx context.Context, shardID ids.ShardID) (time.Time, logentry.LSN, error) {
	sh := h.n.byID[shardID]
	if sh == nil {
		return time.Time{}, 0, fmt.Errorf("backup close shard time: unknown shard %q", shardID)
	}
	closed, err := h.n.CloseShardTime(ctx, shardID)
	if err != nil {
		return time.Time{}, 0, err
	}
	return closed, sh.log.CommittedLSN(), nil
}

func (h nodeBackupHost) ScanShardRange(ctx context.Context, shardID ids.ShardID, afterLSN, upToLSN logentry.LSN, fn func(logentry.LSN, []byte) error) error {
	if h.n.cluster == nil {
		return fmt.Errorf("backup scan shard %q: node has no shared commit log", shardID)
	}
	err := h.n.cluster.ScanShardRange(ctx, shardID, afterLSN, upToLSN, fn)
	if reclaimed, ok := errors.AsType[*journal.ErrRangeReclaimed](err); ok {
		return &backup.RangeReclaimedError{
			Requested: reclaimed.Requested,
			Available: reclaimed.Available,
		}
	}
	return err
}

func (h nodeBackupHost) AdvanceWatermarkFloor(t time.Time) error {
	return h.n.AdvanceWatermarkFloor(t)
}

func (h nodeBackupHost) MarkShipped(shardID ids.ShardID, lsn logentry.LSN) error {
	if h.n.cluster == nil {
		return fmt.Errorf("backup mark shard %q shipped: node has no shared commit log", shardID)
	}
	return h.n.cluster.MarkShipped(shardID, lsn)
}

func (h nodeBackupHost) UnshippedBytes() int64 {
	if h.n.cluster == nil {
		return 0
	}
	return h.n.cluster.UnshippedBytes()
}

func (h nodeBackupHost) HoldShardCheckpoint(ctx context.Context, shardID ids.ShardID) (backup.HeldCheckpoint, error) {
	held, err := h.n.HoldShardCheckpoint(ctx, shardID)
	if err != nil {
		return nil, err
	}
	return heldCheckpointAdapter{held: held}, nil
}

func (h nodeBackupHost) ShardMapEpoch() ids.ShardMapEpoch {
	return h.n.router.currentMap().Epoch
}

func (h nodeBackupHost) IsDiskFull() bool {
	return h.n.diskMon.IsDiskFull()
}

type heldCheckpointAdapter struct {
	held *statemachine.HeldSnapshot
}

func (a heldCheckpointAdapter) LSN() logentry.LSN            { return a.held.LSN() }
func (a heldCheckpointAdapter) LeaderTime() time.Time        { return a.held.LeaderTime() }
func (a heldCheckpointAdapter) CatalogVersion() logentry.LSN { return a.held.CatalogVersion() }

func (a heldCheckpointAdapter) Files() []backup.CheckpointFile {
	files := a.held.Files()
	out := make([]backup.CheckpointFile, len(files))
	for i, f := range files {
		out[i] = backup.CheckpointFile{Path: f.Path, Size: f.Size}
	}
	return out
}

func (a heldCheckpointAdapter) Check(path string, mayRead func() error) (statemachine.FileSums, error) {
	return a.held.Check(path, mayRead)
}

func (a heldCheckpointAdapter) Open(path string, sums statemachine.FileSums) (io.Reader, error) {
	return a.held.Open(path, sums)
}

func (a heldCheckpointAdapter) Close() error {
	return a.held.Close()
}

func initBackupShipper(n *Node, o Options) (*backup.Shipper, error) {
	if o.Backup == nil {
		return nil, nil
	}
	var onFirstLag func()
	if o.Metrics != nil {
		reg := o.Metrics
		onFirstLag = func() {
			if err := reg.EnableBackupLag(); err != nil {
				n.stopOnFailure(err)
			}
		}
	}
	sh, err := backup.New(backup.Config{
		Store:      o.Backup.Store,
		Retention:  o.Backup.Retention,
		Host:       nodeBackupHost{n: n},
		Clock:      o.Clock,
		Logger:     o.Logger,
		OnFirstLag: onFirstLag,
	})
	if err != nil {
		return nil, err
	}
	task := o.Executor.Register("backup", background.Maintenance, sh.Step, n.stopOnFailure)
	sh.Attach(task)
	return sh, nil
}

func closeShipperIfAny(sh *backup.Shipper) error {
	if sh == nil {
		return nil
	}
	return sh.Close()
}

func backupMetricsOf(n *Node) metrics.Backup {
	if n.shipper == nil {
		return metrics.Backup{}
	}
	pending, lag := n.shipper.Stats()
	return metrics.Backup{PendingWALBytes: pending, Lag: lag}
}

// CloneHost returns a backup.CloneHost adapter backed by n without adding
// methods to *Node.
func CloneHost(n *Node) backup.CloneHost {
	return nodeCloneHost{nodeBackupHost: nodeBackupHost{n: n}}
}

type nodeCloneHost struct {
	nodeBackupHost
}

func (h nodeCloneHost) AppliedLSN(shardID ids.ShardID) (logentry.LSN, error) {
	sh := h.n.byID[shardID]
	if sh == nil {
		return 0, fmt.Errorf("clone applied LSN: unknown shard %q", shardID)
	}
	return sh.machine.Views().Applied()
}

func (h nodeCloneHost) CommittedLSN(shardID ids.ShardID) (logentry.LSN, error) {
	sh := h.n.byID[shardID]
	if sh == nil {
		return 0, fmt.Errorf("clone committed LSN: unknown shard %q", shardID)
	}
	return sh.log.CommittedLSN(), nil
}

func (h nodeCloneHost) SetCloneFloor(shardID ids.ShardID, floor opt.Val[logentry.LSN]) error {
	if h.n.cluster == nil {
		return fmt.Errorf("clone set floor for shard %q: node has no shared commit log", shardID)
	}
	return h.n.cluster.SetCloneFloor(shardID, floor)
}

func (h nodeCloneHost) PinnedCloneBytes() int64 {
	if h.n.cluster == nil {
		return 0
	}
	return h.n.cluster.PinnedCloneBytes()
}

func (h nodeCloneHost) OldestPinnedCloneSegmentAge() opt.Val[time.Duration] {
	if h.n.cluster == nil {
		return opt.None[time.Duration]()
	}
	return h.n.cluster.OldestPinnedCloneSegmentAge()
}

func (h nodeCloneHost) OldestSegmentAge() opt.Val[time.Duration] {
	if h.n.cluster == nil {
		return opt.None[time.Duration]()
	}
	return h.n.cluster.OldestSegmentAge()
}

func (h nodeCloneHost) ReserveClosedCut(ctx context.Context) (time.Time, error) {
	return h.n.ReserveClosedCut(ctx)
}
