// Package segindex coordinates concurrent segment reads against segment
// removal and close, and caches one read-only vfs.File per live segment.
//
// Invariants:
//   - Lock ordering is strictly Index.readMu -> logstate.State.mu on state calls
//     and Index.readMu -> segReader.mu on file cache calls. logstate.State.mu
//     and segReader.mu are never held at the same time.
//   - Because this package cannot import reclaim or commitlog, it cannot
//     acquire removeMu or checkpointMu while holding readMu.
//   - Every live segment in logstate has an entry in Index.readers inserted
//     under readMu.Lock and deleted on removal or CloseAll under readMu.Lock.
package segindex

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"sync"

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

// ReadShard holds readMu for reading while locating the oldest segment holding
// an entry for sh at or after next, opening its cached file, and calling fn.
// When no segment holds next, ReadShard returns (false, checkpointed, nil)
// without calling fn.
func (idx *Index) ReadShard(sh *logstate.Shard, next logentry.LSN, fn func(vfs.File, logstate.SegmentMeta) error) (found bool, checkpointed logentry.LSN, err error) {
	idx.readMu.RLock()
	defer idx.readMu.RUnlock()
	if idx.closed {
		return false, 0, journal.ErrClosed
	}
	segOpt, cp := idx.state.FindSegmentForShard(sh, next)
	seg, ok := segOpt.Get()
	if !ok {
		return false, cp, nil
	}
	f, err := idx.openLocked(seg)
	if err != nil {
		return true, cp, err
	}
	return true, cp, fn(f, seg)
}

// ReadSegment holds readMu for reading while opening seg's cached file and
// calling fn.
func (idx *Index) ReadSegment(seg logstate.SegmentMeta, fn func(vfs.File) error) error {
	idx.readMu.RLock()
	defer idx.readMu.RUnlock()
	f, err := idx.openLocked(seg)
	if err != nil {
		return err
	}
	return fn(f)
}

// InstallSegment acquires readMu for writing, installs meta and records into
// state, registers meta's reader, and removes and closes any popped empty
// head segment's reader.
func (idx *Index) InstallSegment(meta logstate.SegmentMeta, records []logstate.ShardRecord) (opt.Val[logstate.SegmentMeta], error) {
	idx.readMu.Lock()
	defer idx.readMu.Unlock()
	droppedOpt := idx.state.InstallSegment(meta, records)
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
