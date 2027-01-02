package node

import (
	"context"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/node/internal/watchreg"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// The Journal of a shard asks the node for a snapshot of the state of the
// shard, to send it to a replica that needs the entries that the Journal
// dropped, and gives the node such a snapshot when the node is behind the
// entries that the Journal keeps. The State Machine takes and installs the
// snapshot, under the lock of the apply of the shard.
//
// An install skips the entries up to the LSN of the snapshot, so the node
// sets again each thing that it keeps from the entries that it applies. It
// does so after the State Machine opened the installed state and before it
// publishes it, reading the state through the View that the install gives,
// so that no reader of the installed state, and no wait for its LSN, sees
// what the node kept from before:
//
//   - the saved LSN of the shard, which is the LSN of the installed state,
//     and, once the state is published, the entries that the run of its
//     Journal passed;
//   - on the Global Shard, the projection of the SHARED tables, which it
//     builds again from the installed state, and its history of the writes
//     of the SHARED tables, whose floor becomes the LSN of the snapshot, so
//     that a commit that read SHARED tables at a snapshot before it aborts
//     and runs again;
//   - on Meta, the catalog changes that the CatalogSyncer keeps, whose base
//     becomes the catalog version of the snapshot, so that a Data Shard
//     behind it catches up by the difference of the catalogs, and the
//     workers of each subscription whose name binding the catalog of the
//     snapshot invalidates, without a wait for the steps of their
//     dispatchers, which can wait for the install;
//   - the time of the next transition of the shard, the Consumers and the
//     Streams of its catalog, the ends of its streams for the counters of
//     the emitted events, and the count of the records of its idempotency
//     keys.

// machineSnapshot is a snapshot of a State Machine as a Journal reads it.
type machineSnapshot struct {
	*statemachine.Snapshot
}

func (s machineSnapshot) Files() []journal.SnapshotFile {
	files := s.Snapshot.Files()
	out := make([]journal.SnapshotFile, len(files))
	for i, f := range files {
		out[i] = journal.SnapshotFile{Path: f.Path, Size: f.Size, CRC32C: f.CRC32C}
	}
	return out
}

// journalSnapshot is a snapshot of a Journal as a State Machine installs it.
type journalSnapshot struct {
	journal.Snapshot
}

func (s journalSnapshot) Files() []statemachine.SnapshotFile {
	files := s.Snapshot.Files()
	out := make([]statemachine.SnapshotFile, len(files))
	for i, f := range files {
		out[i] = statemachine.SnapshotFile{Path: f.Path, Size: f.Size, CRC32C: f.CRC32C}
	}
	return out
}

// HoldShardCheckpoint captures an aligned three-layer hold of shardID under
// its apply lock without reading snapshot files or waiting for KV flushes or
// stream compaction rewrites (it acquires only the stream store lock shared
// with Append and brief compaction install/remove updates), then waits outside
// the apply lock until the KV flush for that LSN completes. If a frozen
// memtable already awaits flush while the active memtable is non-empty, it
// releases sh.applyMu, waits for that flush (honoring ctx), and retries at the
// current LSN unless Apply already armed a hold for it. The caller closes the
// returned HeldSnapshot.
func (n *Node) HoldShardCheckpoint(ctx context.Context, shardID ids.ShardID) (*statemachine.HeldSnapshot, error) {
	sh := n.byID[shardID]
	if sh == nil {
		return nil, fmt.Errorf("hold checkpoint of shard %q: unknown shard", shardID)
	}
	var retry statemachine.HoldRetry
	defer func() { retry.Release() }()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		sh.applyMu.Lock()
		attempt, err := sh.machine.BeginHold()
		retry.Release()
		retry = statemachine.HoldRetry{}
		sh.applyMu.Unlock()
		if err != nil {
			return nil, fmt.Errorf("hold checkpoint of shard %q: %w", shardID, err)
		}
		var pending *statemachine.PendingHold
		switch a := attempt.(type) {
		case *statemachine.PendingHold:
			pending = a
		case statemachine.FlushBusy:
			res, err := a.Wait(ctx)
			if err != nil {
				return nil, fmt.Errorf("hold checkpoint of shard %q: %w", shardID, err)
			}
			switch r := res.(type) {
			case statemachine.HoldArmed:
				pending = r.Hold
			case statemachine.HoldRetry:
				retry = r
				continue
			default:
				return nil, fmt.Errorf("hold checkpoint of shard %q: unexpected flush busy result %T", shardID, res)
			}
		default:
			return nil, fmt.Errorf("hold checkpoint of shard %q: unexpected hold attempt %T", shardID, attempt)
		}
		held, err := pending.Wait(ctx)
		if err != nil {
			return nil, fmt.Errorf("hold checkpoint of shard %q: %w", shardID, err)
		}
		if err := ctx.Err(); err != nil {
			return nil, errors.Join(err, held.Close())
		}
		return held, nil
	}
}

// TakeSnapshot returns a snapshot of the state of the shard at the LSN of
// the last entry that it applied. It holds sh.applyMu only for BeginHold and
// waits for the flush and computes checksums outside sh.applyMu.
func (a shardApplier) TakeSnapshot() (journal.Snapshot, error) {
	var retry statemachine.HoldRetry
	defer func() { retry.Release() }()
	for {
		a.sh.applyMu.Lock()
		attempt, err := a.sh.machine.BeginHold()
		retry.Release()
		retry = statemachine.HoldRetry{}
		a.sh.applyMu.Unlock()
		if err != nil {
			return nil, fmt.Errorf("take a snapshot of shard %q: %w", a.sh.id, err)
		}
		var pending *statemachine.PendingHold
		switch h := attempt.(type) {
		case *statemachine.PendingHold:
			pending = h
		case statemachine.FlushBusy:
			res, err := h.Wait(context.Background())
			if err != nil {
				return nil, fmt.Errorf("take a snapshot of shard %q: %w", a.sh.id, err)
			}
			switch r := res.(type) {
			case statemachine.HoldArmed:
				pending = r.Hold
			case statemachine.HoldRetry:
				retry = r
				continue
			default:
				return nil, fmt.Errorf("take a snapshot of shard %q: unexpected flush busy result %T", a.sh.id, res)
			}
		default:
			return nil, fmt.Errorf("take a snapshot of shard %q: unexpected hold attempt %T", a.sh.id, attempt)
		}
		held, err := pending.Wait(context.Background())
		if err != nil {
			return nil, fmt.Errorf("take a snapshot of shard %q: %w", a.sh.id, err)
		}
		snap, err := held.Materialize()
		if err != nil {
			return nil, fmt.Errorf("take a snapshot of shard %q: %w", a.sh.id, err)
		}
		return machineSnapshot{snap}, nil
	}
}

// InstallSnapshot replaces the state of the shard with snap, and sets again
// what the node keeps from the entries of the shard, as the documentation of
// the package says, before any reader sees the installed state.
func (a shardApplier) InstallSnapshot(snap journal.Snapshot) error {
	return a.install(snap, nil)
}

// install is InstallSnapshot, and calls passed with the LSN of snap, when it
// is not nil, after the State Machine published the installed state, as the
// run of the Journal counts an entry as passed after its Apply.
func (a shardApplier) install(snap journal.Snapshot, passed func(logentry.LSN)) error {
	sh := a.sh
	lsn := snap.LSN()
	var (
		metaVer  ids.CatalogVersion
		metaSnap authz.Snapshot
		fences   map[keyspace.Tenant]keyspace.TenantFence
		catVer   ids.CatalogVersion
	)
	releaseCol := a.n.columnar.AcquireShard(sh.id)
	// A checkpoint flushes the State Machine without the lock of the apply,
	// so the install waits for it.
	releaseCP := a.n.checkpointer.Acquire()
	var pendingCol bool
	sh.applyMu.Lock()
	err := sh.machine.InstallSnapshotWith(journalSnapshot{snap}, func(v *statemachine.View) error {
		sh.saved = lsn
		a.n.checkpointer.MarkSnapshotInstalled(sh.id)
		err := a.n.installed(sh, v)
		if err == nil && sh.id != shardmap.MetaID {
			fences, err = adjudicator.LoadFences(v.Scan)
		}
		if err == nil && sh.id == shardmap.MetaID && !defectOn(defectNodeKeepsStaleState) {
			rawVer := v.CatalogVersion()
			metaVer = ids.CatalogVersion(rawVer)
			if metaVer > 0 {
				metaSnap, err = a.n.loadMetaAuthSnapshot(rawVer, v.Scan)
				if err != nil {
					err = fmt.Errorf("load auth catalog snapshot from snapshot of shard %q at LSN %d: %w", sh.id, v.LSN(), err)
				}
			}
		}
		return err
	})
	if err == nil {
		catVer = ids.CatalogVersion(sh.machine.CatalogVersion())
	}
	if err == nil && sh.id != shardmap.MetaID {
		pendingCol = a.n.columnar.SyncUptime(sh.id, sh.machine.ColumnarParts())
	}
	if err == nil && passed != nil {
		passed(lsn)
	}
	sh.applyMu.Unlock()
	releaseCP()
	releaseCol()
	if err != nil {
		return fmt.Errorf("install a snapshot of shard %q: %w", sh.id, err)
	}
	var refPos opt.Val[watchreg.ShardPos]
	if sh.id == shardmap.GlobalID {
		refRoot := a.n.ref.Root()
		refPos = opt.Some(watchreg.ShardPos{
			LSN:            refRoot.Published,
			CatalogVersion: ids.CatalogVersion(refRoot.Catalog),
		})
	}
	if sh.id != shardmap.MetaID {
		a.n.watches.OnShardFencesReplaced(sh.id, watchFenceMap(fences))
	}
	a.n.watches.OnSnapshotRestored(sh.id, watchreg.ShardPos{LSN: lsn, CatalogVersion: catVer}, refPos)
	if pendingCol {
		a.n.columnar.Wake()
	}
	a.n.diskMon.Wake()
	switch sh.id {
	case shardmap.GlobalID:
		a.n.tableTTL.WakeAll()
	case shardmap.MetaID:
		a.n.tableTTL.WakeAllData(false)
	default:
		a.n.tableTTL.WakeShard(sh.id, true)
	}
	if sh.id == shardmap.MetaID && metaVer > 0 {
		a.n.notifyAuthObservers(metaSnap, metaVer, a.n.o.Clock.WallNow())
	}
	return nil
}

// installed sets again what the node keeps from the entries of sh after sh
// installed a snapshot whose state v reads. The installed state is not
// published yet, so it reads that state from v. On Meta, it detaches the
// workers of the subscriptions that the snapshot invalidates.
func (n *Node) installed(sh *shardUnit, v *statemachine.View) error {
	lsn := v.LSN()
	stale := defectOn(defectNodeKeepsStaleState)
	switch sh.id {
	case shardmap.GlobalID:
		if err := n.ref.Rebuild(v, !stale); err != nil {
			return err
		}
	case shardmap.MetaID:
		if !stale {
			n.syncer.Reset(v.CatalogVersion())
			n.streamUpkeep.WakeRetirement()
			n.eventUpkeep.WakeRetirement()
			n.eventUpkeep.WakeTransitions()
			err := n.consumers.DetachInvalid(func(id ids.ObjectID, kind catalog.ObjectKind, schema, object string) (bool, error) {
				return delivery.SubscriptionValid(v.Get, id, kind, schema, object)
			})
			if err != nil {
				return fmt.Errorf("detach the workers of the subscriptions invalidated by the snapshot of shard %q at LSN %d: %w", sh.id, lsn, err)
			}
		}
	}
	sh.history.ResetWatchFloor(lsn)
	if sh.id != shardmap.MetaID {
		stamps := sh.machine.StreamDeletedStamps()
		entries := make([]uptime.SegEntry, 0, len(stamps))
		for _, st := range stamps {
			if del, ok := st.DeletedAt.Get(); ok {
				entries = append(entries, uptime.SegEntry{
					Key:       uptime.SegKey{Shard: sh.id, Stream: st.Stream, Pos: st.First},
					DeletedAt: del,
				})
			}
		}
		n.uptime.ReplaceShardSegs(sh.id, entries)
	}
	n.streamUpkeep.ResetShard(sh.id)
	n.eventUpkeep.ResetShard(sh.id)
	n.consumerUpkeep.ResetShard(sh.id)
	n.outbox.Reset(sh.id)
	n.outbox.WakeShard(sh.id)
	if sh.proc != nil {
		sh.proc.RecountIdempotencyRecords()
	}
	return nil
}
