package stream

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"syscall"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// ErrMissingData is in the chain of the error of Cut and Open when a
// position before the end of a stream that its root does not name as
// deleted is not in a segment. The disk then lost data that a Sync made
// durable.
var ErrMissingData = errors.New("a stream does not hold the events that a sync made durable")

// Cut cuts the store in the directory dir on fsys back to roots, before
// Open. roots holds the end and the deleted positions of each stream. Cut
// removes every stream that has no root, or the end 0, and, in each other
// stream, the segments that start at its end or after it, and the bytes
// after the last whole record that it keeps of each segment. It also removes
// each segment whose positions are all deleted, except the last one: such a
// segment retired before a crash, and Reclaim did not remove it yet. A crash
// can leave written bytes after the end, a part of a record, segments and
// streams that no Sync made durable, and retired segments, so Open would
// refuse the store without the cut. Cut syncs what it changes. A segment
// that Reclaim removed before the crash can be missing: its positions are
// all deleted.
//
// Cut fails, with ErrMissingData and diskerr.ErrDataCorrupted in the chain,
// when a position of a stream before its end that its root does not name as
// deleted is in no segment. A failed read, and a record with a checksum
// that does not match before the end, have diskerr.ErrDataCorrupted, and a
// failed write, removal, or sync has diskerr.ErrWriteFailed, as in the other
// methods. Cut leaves the names that are not streams and segments to Open,
// which refuses them.
func Cut(fsys vfs.FS, dir string, roots map[uint64]StreamRoot) error {
	if err := cut(fsys, dir, roots); err != nil {
		return fmt.Errorf("cut the stream store in %s back to the roots of %d streams: %w", dir, len(roots), err)
	}
	return nil
}

func cut(fsys vfs.FS, dir string, roots map[uint64]StreamRoot) error {
	// keep holds the root of each stream that has a position.
	keep := map[uint64]StreamRoot{}
	for id, root := range roots {
		if root.End > 0 {
			keep[id] = root
		}
	}
	var names []string
	switch info, err := fsys.Stat(dir); {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return diskerr.Corrupted(err)
	case !info.IsDir():
		return &fs.PathError{Op: "cut", Path: dir, Err: syscall.ENOTDIR}
	default:
		if names, err = fsys.List(dir); err != nil {
			return diskerr.Corrupted(err)
		}
	}
	rootDirty := false
	for _, name := range names {
		id, ok := parseNumber(name)
		if !ok {
			continue
		}
		path := filepath.Join(dir, name)
		root, kept := keep[id]
		if !kept {
			if err := vfs.RemoveAll(fsys, path); err != nil {
				return diskerr.WriteFailed(err)
			}
			rootDirty = true
			continue
		}
		if err := cutStream(fsys, id, path, root); err != nil {
			return err
		}
		delete(keep, id)
	}
	for _, id := range slices.Sorted(maps.Keys(keep)) {
		if err := checkGap(id, keep[id], 0, keep[id].End); err != nil {
			return err
		}
	}
	if rootDirty {
		return diskerr.WriteFailed(syncDir(fsys, dir))
	}
	return nil
}

// cutStream cuts the stream id in the directory path back to root, whose
// end is not 0.
func cutStream(fsys vfs.FS, id uint64, path string, root StreamRoot) error {
	names, err := fsys.List(path)
	if err != nil {
		return diskerr.Corrupted(err)
	}
	dirDirty := false
	remove := func(name string) error {
		if err := fsys.Remove(filepath.Join(path, name)); err != nil {
			return diskerr.WriteFailed(err)
		}
		dirDirty = true
		return nil
	}
	// firsts holds the first position of each segment that starts before
	// the end, in increasing order, as List sorts the names.
	var firsts []uint64
	var segs []string
	for _, name := range names {
		first, ok := parseSegmentName(name)
		switch {
		case !ok:
		case first >= root.End:
			if err := remove(name); err != nil {
				return err
			}
		default:
			firsts, segs = append(firsts, first), append(segs, name)
		}
	}
	var next uint64
	for i, name := range segs {
		// A segment holds no position of the segment after it.
		limit := root.End
		if i+1 < len(firsts) {
			limit = firsts[i+1]
		}
		count, err := cutSegment(fsys, filepath.Join(path, name), limit-firsts[i])
		if err != nil {
			return fmt.Errorf("segment %s of stream %d: %w", name, id, err)
		}
		if err := checkGap(id, root, next, firsts[i]); err != nil {
			return err
		}
		next = firsts[i] + count
		if i+1 < len(segs) && root.Deleted.CountIn(firsts[i], next) == count {
			if err := remove(name); err != nil {
				return err
			}
		}
	}
	if err := checkGap(id, root, next, root.End); err != nil {
		return err
	}
	if dirDirty {
		return diskerr.WriteFailed(syncDir(fsys, path))
	}
	return nil
}

// cutSegment cuts the segment at path after its whole records, at most n of
// them, and syncs it when it changes. It returns the number of the records
// that it keeps.
func cutSegment(fsys vfs.FS, path string, n uint64) (_ uint64, err error) {
	f, err := fsys.Open(path)
	if err != nil {
		return 0, diskerr.Corrupted(err)
	}
	info, err := fsys.Stat(path)
	if err != nil {
		return 0, errors.Join(diskerr.Corrupted(err), closeRead(f))
	}
	size := info.Size()
	keep, count, err := wholeRecords(f, size, n)
	if cerr := closeRead(f); err == nil {
		err = cerr
	}
	if err != nil || keep == size {
		return count, err
	}
	w, err := fsys.OpenReadWrite(path)
	if err != nil {
		return 0, diskerr.WriteFailed(err)
	}
	defer func() {
		if cerr := w.Close(); cerr != nil {
			err = errors.Join(err, diskerr.WriteFailed(cerr))
		}
	}()
	if err := w.Truncate(keep); err != nil {
		return 0, diskerr.WriteFailed(err)
	}
	return count, diskerr.WriteFailed(w.Sync())
}
