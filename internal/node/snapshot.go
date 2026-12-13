package node

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The Journal of a shard asks the node for a snapshot of the state of the
// shard, to send it to a replica that needs the entries that the Journal
// dropped, and gives the node such a snapshot when the node is behind the
// entries that the Journal keeps. The State Machine takes and installs the
// snapshot, under the lock of the apply of the shard.
//
// An install skips the entries up to the LSN of the snapshot, so the node
// sets again each thing that it keeps from the entries that it applies:
//
//   - the saved LSN of the shard, which is the LSN of the installed state,
//     and the entries that the run of its Journal passed;
//   - on Shard 0, the history of the writes of the SHARED tables, whose
//     floor becomes the LSN of the snapshot, so that a commit that read
//     SHARED tables at a snapshot before it aborts and runs again;
//   - on Meta, the catalog changes that the CatalogSyncer keeps, whose base
//     becomes the catalog version of the snapshot, so that a Data Shard
//     behind it catches up by the difference of the catalogs, and the
//     workers of each Consumer that the catalog of the snapshot does not
//     have;
//   - the time of the next transition of the shard, the Consumers and the
//     Streams of its catalog, the ends of its streams for the counters of
//     the emitted events, and the count of the records of its idempotency
//     keys.

// defectNodeKeepsStaleState is the defect switch that makes an install of a
// snapshot keep the history of the writes of the SHARED tables and the
// catalog changes of the CatalogSyncer from before the snapshot.
const defectNodeKeepsStaleState = "node_keeps_stale_state_on_snapshot"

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

// TakeSnapshot returns a snapshot of the state of the shard at the LSN of
// the last entry that it applied.
func (a shardApplier) TakeSnapshot() (journal.Snapshot, error) {
	a.sh.applyMu.Lock()
	defer a.sh.applyMu.Unlock()
	snap, err := a.sh.machine.TakeSnapshot()
	if err != nil {
		return nil, fmt.Errorf("take a snapshot of shard %q: %w", a.sh.id, err)
	}
	return machineSnapshot{snap}, nil
}

// InstallSnapshot replaces the state of the shard with snap, and then sets
// again what the node keeps from the entries of the shard, as the
// documentation of the package says.
func (a shardApplier) InstallSnapshot(snap journal.Snapshot) error {
	sh := a.sh
	sh.applyMu.Lock()
	err := sh.machine.InstallSnapshot(journalSnapshot{snap})
	if err == nil {
		var cp logentry.LSN
		cp, err = sh.machine.CheckpointLSN()
		if err == nil {
			sh.saved = cp
		}
	}
	sh.applyMu.Unlock()
	if err != nil {
		return fmt.Errorf("install a snapshot of shard %q: %w", sh.id, err)
	}
	return a.n.installed(sh, snap.LSN())
}

// installed sets again what the node keeps from the entries of sh after sh
// installed a snapshot at lsn.
func (n *Node) installed(sh *shardUnit, lsn logentry.LSN) error {
	stale := testport.Enabled && testport.Defect(defectNodeKeepsStaleState)
	switch sh.id {
	case shardmap.GlobalID:
		if !stale {
			n.shard0History.ResetFloor(lsn)
		}
	case shardmap.MetaID:
		if !stale {
			n.syncer.reset(sh.catalogVersion())
			if err := n.consumers.dropMissing(func(id uint64) (bool, error) { return n.consumerExists(catalog.ObjectID(id)) }); err != nil {
				return fmt.Errorf("drop the workers of the consumers that the snapshot of shard %q at LSN %d does not have: %w", sh.id, lsn, err)
			}
		}
	}
	sh.nextTransition.Store(noTransition)
	sh.consumers.reset()
	n.streamDefs.reset()
	if sh != n.meta {
		n.recordLeadEnds(sh)
	}
	if sh.proc != nil {
		sh.proc.RecountIdempotencyRecords()
	}
	return nil
}
