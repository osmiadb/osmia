package stream

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// ErrMissingData is in the chain of the error of Cut and Open when a
// position before the end of a stream that its root does not name as
// deleted is not in a segment. The disk then lost data that a Sync made
// durable.
var ErrMissingData = errors.New("a stream does not hold the events that a sync made durable")

// Cut cuts the store in the directory dir on fsys back to roots, before
// Open. roots holds the end and the deleted positions of each stream at the
// LSN lsn of the durable root of the owner. First, Cut takes each directory
// that Append moved a dropped stream to: it removes the directory when lsn
// is at the drop or after it, and otherwise moves the first of them back to
// the name of the stream, in place of a stream with that ID that came after
// the drop. Then Cut removes every stream that has no root, or the end 0.
//
// In each other stream, Cut removes the segments that start at its end or
// after it, and the files that a compaction wrote before its rename. Of the
// files of each segment, it keeps the latest generation whose compacted LSN
// is lsn or before it: a later one names deletions after the root, which a
// start at the root does not have, and an earlier one waited for the root
// that names those deletions. It removes the bytes after the last whole
// record that it keeps of each file, and the records of a compaction at the
// end of the stream or after it, which the root does not name. It removes
// the other files only after it checked the files that it keeps, so a file
// that does not hold what the root names never takes the place of one that
// does. It also removes each segment whose positions are all
// deleted, except the last one: such a segment retired before a crash, and
// Reclaim did not remove it yet. A crash can leave all these, so Open would
// refuse the store without the cut. Cut syncs what it changes. A segment
// that Reclaim removed before the crash can be missing: its positions are
// all deleted.
//
// Cut fails, with ErrMissingData and diskerr.ErrDataCorrupted in the chain,
// when a position of a stream before its end that its root does not name as
// deleted is in no segment. A failed read, and a record that Cut reads and
// that is not whole or has a checksum that does not match, have
// diskerr.ErrDataCorrupted, and Cut then changes no byte of that file: it
// reads the records before the end, and of a compaction also its first
// record at the end or after it. A failed write, removal, or sync has
// diskerr.ErrWriteFailed, as in the other methods. Cut leaves the names
// that are not streams and segments to Open, which refuses them.
func Cut(fsys vfs.FS, dir string, roots map[logentry.StreamID]StreamRoot, lsn logentry.LSN) error {
	if err := cut(fsys, dir, roots, lsn); err != nil {
		// The mark of diskerr goes outside, so that it holds the name of
		// the file.
		return diskerr.Outside(fmt.Errorf("cut the stream store in %s back to the roots of %d streams at LSN %d: %w", dir, len(roots), lsn, err))
	}
	return nil
}

func cut(fsys vfs.FS, dir string, roots map[logentry.StreamID]StreamRoot, lsn logentry.LSN) error {
	// keep holds the root of each stream that has a position.
	keep := map[logentry.StreamID]StreamRoot{}
	for _, id := range slices.Sorted(maps.Keys(roots)) {
		root := roots[id]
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
	rootDirty, err := restoreDropped(fsys, dir, names, lsn)
	if err != nil {
		return err
	}
	if rootDirty {
		if names, err = fsys.List(dir); err != nil {
			return diskerr.Corrupted(err)
		}
	}
	for _, name := range names {
		rawID, ok := parseNumber(name)
		if !ok {
			continue
		}
		id := logentry.StreamID(rawID)
		path := filepath.Join(dir, name)
		root, kept := keep[id]
		if !kept {
			if err := vfs.RemoveAll(fsys, path); err != nil {
				return diskerr.WriteFailed(err)
			}
			rootDirty = true
			continue
		}
		if err := cutStream(fsys, id, path, &root, lsn); err != nil {
			return err
		}
		delete(keep, id)
	}
	for _, id := range slices.Sorted(maps.Keys(keep)) {
		root := keep[id]
		if err := checkGap(id, &root, 0, root.End); err != nil {
			return err
		}
	}
	if rootDirty {
		return diskerr.WriteFailed(syncDir(fsys, dir))
	}
	return nil
}

// restoreDropped takes each directory of a dropped stream in the directory
// dir, which holds the names: it removes the directory when lsn is at the
// drop or after it, and otherwise moves the first of the directories of the
// stream back to the name of the stream. It reports whether it changed a
// name.
func restoreDropped(fsys vfs.FS, dir string, names []string, lsn logentry.LSN) (bool, error) {
	changed := false
	restored := map[logentry.StreamID]bool{}
	// List sorts the names, so the drops of each stream are in the order of
	// their LSNs.
	for _, name := range names {
		id, drop, ok := parseDroppedName(name)
		if !ok {
			continue
		}
		path := filepath.Join(dir, name)
		changed = true
		if drop <= lsn || restored[id] {
			if err := vfs.RemoveAll(fsys, path); err != nil {
				return false, diskerr.WriteFailed(err)
			}
			continue
		}
		restored[id] = true
		target := filepath.Join(dir, formatNumber(uint64(id)))
		if err := vfs.RemoveAll(fsys, target); err != nil {
			return false, diskerr.WriteFailed(err)
		}
		if err := fsys.Rename(path, target); err != nil {
			return false, diskerr.WriteFailed(err)
		}
	}
	return changed, nil
}

// parseDroppedName returns the stream and the LSN of the drop that the name
// of the directory of a dropped stream names.
func parseDroppedName(name string) (id logentry.StreamID, drop logentry.LSN, ok bool) {
	idPart, dropPart, found := strings.Cut(name, ".")
	if !found {
		return 0, 0, false
	}
	rawID, ok1 := parseNumber(idPart)
	d, ok2 := parseNumber(dropPart)
	return logentry.StreamID(rawID), logentry.LSN(d), ok1 && ok2
}

// cutStream cuts the stream id in the directory path back to root at lsn,
// whose end is not 0.
func cutStream(fsys vfs.FS, id logentry.StreamID, path string, root *StreamRoot, lsn logentry.LSN) error {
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
	// segs holds the files of each segment that starts before the end, in
	// increasing order of the first positions and then of the generations,
	// as List sorts the names.
	type files struct {
		first logentry.StreamPos
		gens  []uint32
	}
	var segs []files
	for _, name := range names {
		if base, ok := strings.CutSuffix(name, tmpSuffix); ok {
			if _, _, ok := parseSegmentName(base); ok {
				if err := remove(name); err != nil {
					return err
				}
			}
			continue
		}
		first, gen, ok := parseSegmentName(name)
		switch {
		case !ok:
		case first >= root.End:
			if err := remove(name); err != nil {
				return err
			}
		case len(segs) > 0 && segs[len(segs)-1].first == first:
			segs[len(segs)-1].gens = append(segs[len(segs)-1].gens, gen)
		default:
			segs = append(segs, files{first: first, gens: []uint32{gen}})
		}
	}
	// kept holds the generation that Cut keeps of each segment, and others
	// the names of the other files, which go only after Cut checked that
	// the kept files hold what the root names: a file that does not must
	// not take the place of one that does.
	kept := make([]uint32, len(segs))
	var others []string
	for i, sf := range segs {
		keep := -1
		for j := len(sf.gens) - 1; j >= 0 && keep < 0; j-- {
			gen := sf.gens[j]
			if gen > 0 {
				compacted, err := compactedLSN(fsys, filepath.Join(path, segmentName(sf.first, gen)), gen)
				if err != nil {
					return fmt.Errorf("segment %s of stream %d: %w", segmentName(sf.first, gen), id, err)
				}
				if compacted > lsn {
					continue
				}
			}
			keep = j
		}
		if keep < 0 {
			return diskerr.Corrupted(fmt.Errorf("stream %d: %w: the segment at position %d has no file of generation 0, and each of its files has a compacted LSN after the root at LSN %d", id, ErrMissingData, sf.first, lsn))
		}
		kept[i] = sf.gens[keep]
		for j, gen := range sf.gens {
			if j != keep {
				others = append(others, segmentName(sf.first, gen))
			}
		}
	}
	var next logentry.StreamPos
	for i, sf := range segs {
		// A segment holds no position of the segment after it.
		limit := root.End
		if i+1 < len(segs) {
			limit = segs[i+1].first
		}
		name := segmentName(sf.first, kept[i])
		if err := checkGap(id, root, next, sf.first); err != nil {
			return err
		}
		end, err := cutFile(fsys, filepath.Join(path, name), kept[i], sf.first, limit, func(lo, hi logentry.StreamPos) error {
			return checkGap(id, root, lo, hi)
		})
		if err != nil {
			return fmt.Errorf("segment %s of stream %d: %w", name, id, err)
		}
		next = end
		if i+1 < len(segs) && root.Deleted.CountRange(uint64(sf.first), uint64(end)) == uint64(end-sf.first) {
			others = append(others, name)
		}
	}
	if err := checkGap(id, root, next, root.End); err != nil {
		return err
	}
	for _, name := range others {
		if err := remove(name); err != nil {
			return err
		}
	}
	if dirDirty {
		return diskerr.WriteFailed(syncDir(fsys, path))
	}
	return nil
}

// compactedLSN returns the compacted LSN of the header of the segment file
// at path of the generation gen.
func compactedLSN(fsys vfs.FS, path string, gen uint32) (_ logentry.LSN, err error) {
	f, err := fsys.Open(path)
	if err != nil {
		return 0, diskerr.Corrupted(err)
	}
	defer func() {
		if cerr := closeFile(f); err == nil {
			err = cerr
		}
	}()
	info, err := fsys.Stat(path)
	if err != nil {
		return 0, diskerr.Corrupted(err)
	}
	h, err := readSegmentHeader(f, info.Size(), gen)
	return h.compacted, err
}

// cutFile cuts the segment file at path of the generation gen, whose first
// position is first, after its whole records before limit, and syncs it
// when it changes. It returns the end of the segment: the position after its
// last record for generation 0, and limit, or the end of its header when
// that is lower, for a compaction. It calls gap with each range of the
// positions of a compaction from first up to that end that the file left
// out.
func cutFile(fsys vfs.FS, path string, gen uint32, first, limit logentry.StreamPos, gap func(lo, hi logentry.StreamPos) error) (_ logentry.StreamPos, err error) {
	f, err := fsys.Open(path)
	if err != nil {
		return 0, diskerr.Corrupted(err)
	}
	info, err := fsys.Stat(path)
	if err != nil {
		return 0, errors.Join(diskerr.Corrupted(err), closeFile(f))
	}
	size := info.Size()
	keep, end, err := wholeRecords(f, path, size, gen, first, limit, gap)
	if cerr := closeFile(f); err == nil {
		err = cerr
	}
	if err != nil || keep == size {
		return end, err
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
	return end, diskerr.WriteFailed(w.Sync())
}

// wholeRecords reads the records of the segment file f at path of size bytes
// and of the generation gen, whose first position is first, up to limit, and
// returns the size of the header and the records that it keeps, and the end
// of the segment, as cutFile returns it. It checks each record that it reads
// before it uses its position, so that a changed byte never decides what Cut
// removes. Of a file of generation 0, it reads only the records of the
// positions before limit, which a sync made durable, and keeps them: a crash
// can tear the records after the root, and leave zeros where a later write
// passed them, so the count of the records ends them, and wholeRecords does
// not read their bytes. A compaction syncs its file before it renames it, so
// wholeRecords reads each of its records, and keeps those before the first
// one at limit or after it. It fails when the header is not valid, when a
// record that it reads is not whole, has a checksum that does not match, or
// has a position out of order, and with the error of gap.
func wholeRecords(f vfs.File, path string, size int64, gen uint32, first, limit logentry.StreamPos, gap func(lo, hi logentry.StreamPos) error) (int64, logentry.StreamPos, error) {
	h, err := readSegmentHeader(f, size, gen)
	if err != nil {
		return 0, 0, err
	}
	if gen > 0 {
		if h.end <= first {
			return 0, 0, diskerr.Corrupted(fmt.Errorf("the header names the end %d, which is not after the first position %d", h.end, first))
		}
		limit = min(limit, h.end)
	}
	rr := newRecordReader(f, path, size)
	keep, next := int64(segmentHeaderSize), first
	for gen > 0 || next < limit {
		rec, ok, err := rr.next()
		switch {
		case err != nil:
			return 0, 0, err
		case !ok && gen == 0:
			return keep, next, nil
		case !ok:
			return keep, limit, gap(next, limit)
		case rec.pos < next || (gen == 0 && rec.pos != next):
			return 0, 0, diskerr.Corrupted(fmt.Errorf("the record at offset %d has the position %d, and the position after the record before it is %d", rec.off, rec.pos, next))
		case rec.pos >= limit:
			return keep, limit, gap(next, limit)
		}
		if gen > 0 {
			if err := gap(next, rec.pos); err != nil {
				return 0, 0, err
			}
		}
		keep, next = rr.off, rec.pos+1
	}
	return keep, next, nil
}
