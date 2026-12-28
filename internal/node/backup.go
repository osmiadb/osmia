package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/atomicfile"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// nodeBackupHost adapts *Node to backup.Host without adding methods to *Node
// or exposing hub internals to package backup.
type nodeBackupHost struct {
	n *Node
}

func (h nodeBackupHost) DatabaseHistory() opt.Val[ids.DatabaseHistory] {
	return h.n.dbID.Get()
}

func (h nodeBackupHost) ShardIDs() []ids.ShardID {
	out := make([]ids.ShardID, len(h.n.shards))
	for i, sh := range h.n.shards {
		out[i] = sh.id
	}
	return out
}

func (h nodeBackupHost) CloseCut(ctx context.Context) (time.Time, error) {
	closed, err := h.n.ReserveClosedCut(ctx)
	return closed.UTC(), err
}

// closeCutAtStop is CloseCut while the node closes. The shards share one clock,
// so the first time that it closes is before every entry that comes later.
func (h nodeBackupHost) closeCutAtStop(ctx context.Context) (time.Time, error) {
	var cut time.Time
	for _, sh := range h.n.shards {
		adj, err := sh.leading()
		if err != nil {
			return time.Time{}, err
		}
		closed, err := adj.CloseTimeAtStop(ctx)
		if err != nil {
			return time.Time{}, err
		}
		if cut.IsZero() {
			cut = closed
		}
	}
	return cut.UTC(), nil
}

func (h nodeBackupHost) CommittedLSN(shardID ids.ShardID) (logentry.LSN, error) {
	sh := h.n.byID[shardID]
	if sh == nil {
		return 0, fmt.Errorf("backup committed LSN: unknown shard %q", shardID)
	}
	return sh.log.CommittedLSN(), nil
}

// recordFile stores the durable backup ledger record inside the data directory.
type recordFile struct {
	fs  vfs.FS
	dir string
}

func (r recordFile) Path() string { return filepath.Join(r.dir, backup.RecordFile) }

func (r recordFile) Load() (opt.Val[[]byte], error) {
	data, err := vfs.ReadFile(r.fs, r.Path())
	if errors.Is(err, fs.ErrNotExist) {
		return opt.None[[]byte](), nil
	}
	if err != nil {
		return opt.None[[]byte](), err
	}
	return opt.Some(data), nil
}

func (r recordFile) Save(data []byte) error {
	path := r.Path()
	if err := atomicfile.Write(r.fs, r.dir, path, data); err != nil {
		return diskerr.WriteFailed(fmt.Errorf("write backup record %s: %w", path, err))
	}
	return nil
}

// markLocalChange records the first client-initiated change on a restored data
// directory before a request goes to the Adjudicator. On a write failure it
// stops the process with write_failed and returns the error so nothing commits.
func (n *Node) markLocalChange() error {
	if n.records == nil {
		return nil
	}
	if err := n.records.MarkLocalChange(n.o.Clock.Now()); err != nil {
		n.stopOnFailure(err)
		return err
	}
	return nil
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
	records := n.records
	if records == nil {
		records = backup.NewRecordStore(recordFile{fs: n.o.FS, dir: n.o.Dir})
		n.records = records
	}
	dataDir := o.Backup.DataDir
	if dataDir == "" {
		dataDir = n.o.Dir
	}
	sh, err := backup.New(backup.Config{
		Store:      o.Backup.Store,
		URL:        o.Backup.URL,
		DataDir:    dataDir,
		Retention:  o.Backup.Retention,
		Records:    records,
		Host:       nodeBackupHost{n: n},
		Clock:      o.Clock,
		Logger:     o.Logger,
		OnFirstLag: onFirstLag,
		LastSend:   o.Backup.LastSend,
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
	st := n.shipper.Stats()
	var halt opt.Val[metrics.BackupHaltReason]
	if r, ok := st.HaltReason.Get(); ok {
		switch r {
		case backup.HaltHistoryConflict:
			halt = opt.Some(metrics.BackupHaltHistoryConflict)
		case backup.HaltDestinationMissing:
			halt = opt.Some(metrics.BackupHaltDestinationMissing)
		case backup.HaltDestinationInUse:
			halt = opt.Some(metrics.BackupHaltDestinationInUse)
		}
	}
	return metrics.Backup{
		PendingWALBytes: st.PendingWALBytes,
		Lag:             st.Lag,
		HaltReason:      halt,
		Unrestorable:    st.Unrestorable,
	}
}

func backupSysviewStatsOf(sh *backup.Shipper) sysview.BackupStats {
	st := sh.Stats()
	var halt opt.Val[sysview.BackupHaltReason]
	if r, ok := st.HaltReason.Get(); ok {
		switch r {
		case backup.HaltHistoryConflict:
			halt = opt.Some(sysview.BackupHaltHistoryConflict)
		case backup.HaltDestinationMissing:
			halt = opt.Some(sysview.BackupHaltDestinationMissing)
		case backup.HaltDestinationInUse:
			halt = opt.Some(sysview.BackupHaltDestinationInUse)
		}
	}
	return sysview.BackupStats{
		PendingWALBytes: st.PendingWALBytes,
		Lag:             st.Lag,
		HaltReason:      halt,
		RestorableFrom:  st.RestorableFrom,
		RestorableTo:    st.RestorableTo,
	}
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
