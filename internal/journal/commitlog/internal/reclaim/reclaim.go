// Package reclaim serializes CommitLog segment unlinks and directory syncs so
// segments are always removed in ascending sequence order and never ahead of
// an earlier segment whose unlink is still in flight.
//
// Invariants:
//   - Remover.sem is acquired only inside single-segment install or unlink
//     critical sections and always released via defer before returning.
//   - Because this package accepts no rotation channel and exposes no acquire or
//     release methods, callers cannot hold Remover.sem across a rotation wait.
//   - Lock ordering is strictly Remover.sem -> segindex.Index.readMu ->
//     logstate.State.mu.
package reclaim

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/logstate"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/segindex"
)

// SyncDir opens dir, fsyncs it, and closes it, wrapping failures with
// diskerr.WriteFailed.
func SyncDir(fsys vfs.FS, dir string) error {
	d, err := fsys.OpenDir(dir)
	if err != nil {
		return diskerr.WriteFailed(fmt.Errorf("open the directory %s to sync it: %w", dir, err))
	}
	serr := d.Sync()
	cerr := d.Close()
	if serr != nil {
		return diskerr.WriteFailed(fmt.Errorf("sync the directory %s: %w", dir, serr))
	}
	if cerr != nil {
		return diskerr.WriteFailed(fmt.Errorf("close the directory %s after its sync: %w", dir, cerr))
	}
	return nil
}

// Remover owns the bounded-1 channel semaphore serializing segment
// installation and unlink/dirsync. A channel semaphore is used instead of
// sync.Mutex because removal holds it across filesystem calls that may block
// on channels inside testing/synctest bubbles, where synctest.Wait treats
// channel waits (unlike sync.Mutex.Lock) as durably blocked.
type Remover struct {
	sem   chan struct{}
	fsys  vfs.FS
	dir   string
	index *segindex.Index
}

// New constructs a Remover operating on dir within fsys and backed by index.
func New(fsys vfs.FS, dir string, index *segindex.Index) *Remover {
	return &Remover{
		sem:   make(chan struct{}, 1),
		fsys:  fsys,
		dir:   dir,
		index: index,
	}
}

func (r *Remover) acquire() { r.sem <- struct{}{} }
func (r *Remover) release() { <-r.sem }

// ReclaimEligible removes and directory-syncs every oldest closed segment
// eligible for reclamation (all entries checkpointed, shipped when
// RetainUntilShipped is enabled, and below any active clone floor), releasing
// Remover.sem between segments.
func (r *Remover) ReclaimEligible(shardID ids.ShardID, lsn logentry.LSN) error {
	return r.reclaimAll(func(path string, err error) error {
		return fmt.Errorf("remove the CommitLog segment %s after checkpoint of shard %q at LSN %d: %w", path, shardID, lsn, err)
	})
}

// ReclaimEligibleAtCut removes and directory-syncs every oldest closed segment
// eligible for reclamation after a Cut seals the previous active segment,
// releasing Remover.sem between segments.
func (r *Remover) ReclaimEligibleAtCut() error {
	return r.reclaimAll(func(path string, err error) error {
		return fmt.Errorf("remove the CommitLog segment %s at cut: %w", path, err)
	})
}

func (r *Remover) reclaimAll(removeErr func(path string, err error) error) error {
	for {
		removed, err := r.reclaimOne(removeErr)
		if err != nil || !removed {
			return err
		}
	}
}

func (r *Remover) reclaimOne(removeErr func(path string, err error) error) (bool, error) {
	r.acquire()
	defer r.release()
	segOpt, err := r.index.TakeReclaimable()
	if err != nil {
		return false, err
	}
	seg, ok := segOpt.Get()
	if !ok {
		return false, nil
	}
	if err := r.fsys.Remove(seg.Path); err != nil {
		return false, diskerr.WriteFailed(removeErr(seg.Path, err))
	}
	if err := SyncDir(r.fsys, r.dir); err != nil {
		return false, err
	}
	return true, nil
}

// InstallSegment installs meta and records into the segment index and removes
// and directory-syncs any empty head segment popped during installation.
func (r *Remover) InstallSegment(meta logstate.SegmentMeta, records []logstate.ShardRecord) error {
	r.acquire()
	defer r.release()
	dropOpt, err := r.index.InstallSegment(meta, records)
	if err != nil {
		return err
	}
	drop, ok := dropOpt.Get()
	if !ok {
		return nil
	}
	if err := r.fsys.Remove(drop.Path); err != nil {
		return diskerr.WriteFailed(fmt.Errorf("remove the empty CommitLog segment %s: %w", drop.Path, err))
	}
	return SyncDir(r.fsys, r.dir)
}
