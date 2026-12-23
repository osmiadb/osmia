// Package segindex coordinates concurrent segment reads against segment
// removal and close, and caches one read-only vfs.File per live segment.
//
// Invariants:
//   - Lock ordering is strictly Index.readMu -> logstate.State.mu on state calls
//     and Index.readMu -> segReader.mu on file cache calls. logstate.State.mu
//     and segReader.mu are never held at the same time.
//   - No external callback runs while Index.readMu is held, and this package
//     cannot import reclaim or commitlog, so reclaim.Remover.sem and
//     checkpointer.mu can never be acquired under Index.readMu.
//   - Every live segment in logstate has an entry in Index.readers inserted
//     under Index.readMu.Lock and deleted on removal or CloseAll under
//     Index.readMu.Lock.
package segindex

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/logstate"
	"github.com/osmiadb/osmia/internal/opt"
)

// segReader caches one segment's open read-only file descriptor. A read opens
// it lazily under Index.readMu.RLock and segReader.mu; removal and CloseAll
// close it under Index.readMu.Lock after deleting it from Index.readers.
type segReader struct {
	mu   sync.Mutex
	path string
	f    vfs.File
}

func (r *segReader) open(fsys vfs.FS) (vfs.File, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.f == nil {
		f, err := fsys.Open(r.path)
		if err != nil {
			return nil, err
		}
		r.f = f
	}
	return r.f, nil
}

func (r *segReader) close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.f == nil {
		return nil
	}
	f := r.f
	r.f = nil
	if err := f.Close(); err != nil {
		return diskerr.Corrupted(fmt.Errorf("close the CommitLog segment %s after reads: %w", r.path, err))
	}
	return nil
}

// Index owns the read/write lock guarding segment file readers and mirrors
// live segment membership from logstate.State.
type Index struct {
	readMu  sync.RWMutex
	fsys    vfs.FS
	state   *logstate.State
	closed  bool
	readers map[logstate.SegmentSeq]*segReader
}

// New constructs an Index seeded with the recovered segments.
func New(fsys vfs.FS, state *logstate.State, initial []logstate.SegmentMeta) *Index {
	readers := make(map[logstate.SegmentSeq]*segReader, len(initial))
	for _, seg := range initial {
		readers[seg.Seq] = &segReader{path: seg.Path}
	}
	return &Index{
		fsys:    fsys,
		state:   state,
		readers: readers,
	}
}

func (idx *Index) openLocked(seg logstate.SegmentMeta) (vfs.File, error) {
	if idx.closed {
		return nil, journal.ErrClosed
	}
	r, ok := idx.readers[seg.Seq]
	if !ok {
		return nil, &fs.PathError{Op: "open", Path: seg.Path, Err: fs.ErrNotExist}
	}
	return r.open(idx.fsys)
}

// FindShardSegment locates the oldest surviving segment holding an entry for
// sh at or after next, returning the segment metadata and sh's current
// checkpointed LSN. It returns journal.ErrClosed if CloseAll has run.
func (idx *Index) FindShardSegment(sh *logstate.Shard, next logentry.LSN) (opt.Val[logstate.SegmentMeta], logentry.LSN, error) {
	idx.readMu.RLock()
	defer idx.readMu.RUnlock()
	if idx.closed {
		return opt.None[logstate.SegmentMeta](), 0, journal.ErrClosed
	}
	segOpt, cp := idx.state.FindSegmentForShard(sh, next)
	return segOpt, cp, nil
}

// FindShardRangeSegment locates the segment holding exact LSN next for sh,
// or returns opt.None and the first available LSN if next was reclaimed.
func (idx *Index) FindShardRangeSegment(sh *logstate.Shard, next logentry.LSN) (opt.Val[logstate.SegmentMeta], logentry.LSN, logentry.LSN, error) {
	idx.readMu.RLock()
	defer idx.readMu.RUnlock()
	if idx.closed {
		return opt.None[logstate.SegmentMeta](), 0, 0, journal.ErrClosed
	}
	segOpt, firstAvailable, cp := idx.state.FindShardRangeSegment(sh, next)
	return segOpt, firstAvailable, cp, nil
}

// ReadAt reads from seg's cached read-only file at offset off while holding
// Index.readMu for reading. Only the reader lookup, lazy open, and VFS ReadAt
// execute while Index.readMu is held.
func (idx *Index) ReadAt(seg logstate.SegmentMeta, p []byte, off int64) (int, error) {
	idx.readMu.RLock()
	defer idx.readMu.RUnlock()
	f, err := idx.openLocked(seg)
	if err != nil {
		return 0, err
	}
	return f.ReadAt(p, off)
}

// WriterPending reports whether a writer currently holds or is waiting for
// Index.readMu. It does not retain the lock.
func (idx *Index) WriterPending() bool {
	if !idx.readMu.TryRLock() {
		return true
	}
	idx.readMu.RUnlock()
	return false
}

// InstallSegment acquires readMu for writing, installs meta and records into
// state, registers meta's reader, and removes and closes any popped empty
// head segment's reader.
func (idx *Index) InstallSegment(meta logstate.SegmentMeta, records []logstate.ShardRecord, now time.Time) (opt.Val[logstate.SegmentMeta], error) {
	idx.readMu.Lock()
	defer idx.readMu.Unlock()
	droppedOpt := idx.state.InstallSegment(meta, records, now)
	idx.readers[meta.Seq] = &segReader{path: meta.Path}
	dropped, ok := droppedOpt.Get()
	if !ok {
		return opt.None[logstate.SegmentMeta](), nil
	}
	r := idx.readers[dropped.Seq]
	delete(idx.readers, dropped.Seq)
	if r != nil {
		if err := r.close(); err != nil {
			return opt.None[logstate.SegmentMeta](), err
		}
	}
	return opt.Some(dropped), nil
}

// TakeReclaimable acquires readMu for writing, pops the oldest reclaimable
// segment from state if any, removes its reader entry, and closes its file.
func (idx *Index) TakeReclaimable() (opt.Val[logstate.SegmentMeta], error) {
	idx.readMu.Lock()
	defer idx.readMu.Unlock()
	segOpt := idx.state.TakeReclaimable()
	seg, ok := segOpt.Get()
	if !ok {
		return opt.None[logstate.SegmentMeta](), nil
	}
	r := idx.readers[seg.Seq]
	delete(idx.readers, seg.Seq)
	if r != nil {
		if err := r.close(); err != nil {
			return opt.None[logstate.SegmentMeta](), err
		}
	}
	return opt.Some(seg), nil
}

// CloseAll marks the index closed and closes every open segment reader in
// ascending sequence order, joining all close errors.
func (idx *Index) CloseAll() error {
	idx.readMu.Lock()
	defer idx.readMu.Unlock()
	idx.closed = true
	seqs := slices.Sorted(maps.Keys(idx.readers))
	var err error
	for _, seq := range seqs {
		r := idx.readers[seq]
		delete(idx.readers, seq)
		err = errors.Join(err, r.close())
	}
	return err
}
