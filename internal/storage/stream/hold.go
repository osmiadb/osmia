package stream

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/filepool"
)

// Hold keeps on the disk the segment files that hold the events of a Store
// that are not deleted at one moment, until Release. A Hold is for a copy of
// the Store: the files of a Hold, cut to the sizes that it names, make a
// directory that opens at the roots of that moment.
//
// A Hold works as a snapshot of the owner that is open: while it holds, Reclaim
// does not remove, and does not compact, anything whose LSN is not before
// the LSN of the Hold. The LSN of a Hold is the LSN that Hold gets, or the
// LSN from which a segment of the Hold is compactable, when that is lower.
// So a file of the Hold is not removed: its segment retires, and its stream
// drops, only at a later LSN, and its segment does not compact.
type Hold struct {
	s     *Store
	files []*segFile
}

// HeldFile is a segment file of a Hold.
type HeldFile struct {
	// Path is the path of the file, relative to the directory of the Store,
	// with slashes.
	Path string
	// Size is the size of the file at the moment of the Hold. Appends make
	// the last segment of a stream longer later, and the bytes after Size
	// are not part of the Hold.
	Size int64
	// file is the file of the segment. A move of the directory of a
	// dropped stream changes its path.
	file *segFile
}

// holdTable tracks active Holds and per-file pin counts under Store.mu.
type holdTable struct {
	byHold map[*Hold]logentry.LSN
	pinned map[*segFile]int
}

func (t *holdTable) add(h *Hold, keep logentry.LSN, files []*segFile) {
	if t.byHold == nil {
		t.byHold = map[*Hold]logentry.LSN{}
	}
	if t.pinned == nil {
		t.pinned = map[*segFile]int{}
	}
	t.byHold[h] = keep
	for _, f := range files {
		t.pinned[f]++
	}
}

func (t *holdTable) release(h *Hold) {
	if _, ok := t.byHold[h]; !ok {
		return
	}
	delete(t.byHold, h)
	for _, f := range h.files {
		if t.pinned[f] <= 1 {
			delete(t.pinned, f)
		} else {
			t.pinned[f]--
		}
	}
	h.files = nil
}

func (t *holdTable) minLSN() logentry.LSN {
	if len(t.byHold) == 0 {
		return noReclaim
	}
	return slices.Sorted(maps.Values(t.byHold))[0]
}

func (t *holdTable) hasFile(f *segFile) bool {
	return f != nil && t.pinned[f] > 0
}

func (t *holdTable) hasSeg(seg *segment) bool {
	return t.hasFile(seg.file) || t.hasFile(seg.prev)
}

func (t *holdTable) hasStream(st *stream) bool {
	for _, seg := range st.segments {
		if t.hasSeg(seg) {
			return true
		}
	}
	return false
}

// Hold returns a hold of the files that hold the events of the Store that
// are not deleted now, and those files, in the order of their paths. lsn is
// the LSN of the owner now. The caller releases the hold.
func (s *Store) Hold(lsn logentry.LSN) (_ *Hold, _ []HeldFile, err error) {
	defer func() { s.reportIfBroken(err) }()
	// Hold does not acquire reclaiming and never waits for compaction
	// segment rewrites or .seg.tmp fsyncs. It acquires only mu, which
	// Append and brief compaction install/remove manifest updates share.
	// Each held *segFile is pinned in meta.holds, so a concurrent compaction
	// that finishes keeps the previous file in seg.prev until Release.
	var (
		h        *Hold
		files    []HeldFile
		checkErr error
		toFail   opt.Val[breakage]
	)
	s.locks.withMu(func() {
		toFail, checkErr = s.meta.checkState(s.disk.closeFailed.Load(), false)
		if checkErr != nil || toFail.IsSome() {
			return
		}
		keep := lsn
		var pinned []*segFile
		for _, id := range slices.Sorted(maps.Keys(s.meta.streams)) {
			for _, seg := range s.meta.streams[id].segments {
				if seg.compactable() {
					keep = min(keep, seg.compactLSN)
				}
				if seg.live == 0 {
					continue
				}
				rel, rerr := filepath.Rel(s.disk.dir, seg.file.path)
				if rerr != nil {
					checkErr = fmt.Errorf("hold the files of the stream store in %s: %w", s.disk.dir, rerr)
					return
				}
				files = append(files, HeldFile{Path: filepath.ToSlash(rel), Size: seg.file.size, file: seg.file})
				pinned = append(pinned, seg.file)
			}
		}
		h = &Hold{s: s, files: pinned}
		s.meta.holds.add(h, keep, pinned)
	})
	if checkErr != nil {
		return nil, nil, checkErr
	}
	if b, ok := toFail.Get(); ok {
		return nil, nil, s.drain(b)
	}
	return h, files, nil
}

// Release ends the hold. The next Reclaim can then remove and compact what
// only the hold kept. A second Release, and a Release after Close, does
// nothing.
func (h *Hold) Release() {
	h.s.locks.withMu(func() {
		h.s.meta.holds.release(h)
	})
}

// ReadAt reads the bytes of the held file f at off, as io.ReaderAt does. It
// reads the file where it is now: the directory of a stream that a Delete
// dropped moves when the owner appends to the ID of the stream again. It
// fails after Close of the Store.
func (h *Hold) ReadAt(f HeldFile, p []byte, off int64) (_ int, err error) {
	s := h.s
	defer func() { s.reportIfBroken(err) }()
	file, failErr, err := h.open(f)
	if b, ok := failErr.Get(); ok {
		return 0, s.drain(b)
	}
	if err != nil {
		return 0, err
	}
	n, err := file.File().ReadAt(p, off)
	if cerr := closeRead(&file); cerr != nil {
		if errors.Is(err, io.EOF) {
			err = nil
		}
		err = s.failClose(err, cerr)
	}
	return n, err
}

// open opens the held file f under mu, so that a move of its directory does
// not run between the choice of its path and the open. Any error that must
// break the Store is latched and returned as failErr, which ReadAt gives to
// drain outside mu.
func (h *Hold) open(f HeldFile) (file filepool.Handle[vfs.File], failErr opt.Val[breakage], err error) {
	s := h.s
	s.locks.withMu(func() {
		failErr, err = s.meta.checkState(s.disk.closeFailed.Load(), false)
		if err != nil || failErr.IsSome() {
			return
		}
		var oerr error
		file, oerr = s.disk.files.Open(f.file.path)
		if oerr != nil {
			failErr = opt.Some(s.meta.latch(fmt.Errorf("open the held segment file %s: %w", f.file.path, diskerr.Corrupted(oerr))))
		}
	})
	return file, failErr, err
}
