//go:build osmiatest

package stream_test

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// TestEveryCrashOfACompactionOpensAtTheDurableRoot compacts, removes the
// generations before the compactions, retires, drops, and appends on a
// Recording, and crashes at each boundary of the recording: at each create,
// write, sync, rename, and removal, with the unsynced operations lost, kept,
// and kept with each write torn. Cut and Open then go back to the last
// durable root, and the store holds exactly the events that the root names:
// also from a root before the compacted LSN of a compaction, whose file Cut
// removes, and from a root before the last events of a segment that a
// compaction holds, whose records Cut removes. After each crash, each stream
// gets a new event at its end, and opens again with it.
func TestEveryCrashOfACompactionOpensAtTheDurableRoot(t *testing.T) {
	rec := vfs.NewRecording(vfs.NewMem())
	s := open(t, rec, ten, nil)
	appended := map[uint64][]string{}
	add := func(id uint64, from, to int) {
		t.Helper()
		if from != len(appended[id]) {
			t.Fatalf("stream %d has %d events, and the test appends at %d", id, len(appended[id]), from)
		}
		mustAppend(t, s, logentry.StreamID(id), logentry.StreamPos(from), evs(from, to)...)
		appended[id] = append(appended[id], evs(from, to)...)
	}
	lsn := logentry.LSN(0)
	next := func() logentry.LSN { lsn++; return lsn }
	checkpoints := []checkpoint{{boundary: 0, roots: map[logentry.StreamID]stream.StreamRoot{}}}
	// snapshot returns the roots and the events of the store now.
	snapshot := func() checkpoint {
		events := map[uint64][]string{}
		for id, e := range appended {
			events[id] = slices.Clone(e)
		}
		return checkpoint{lsn: lsn, roots: rootsOf(s), events: events}
	}
	// durable syncs the store, and makes cp the durable root of the owner.
	durable := func(cp checkpoint) {
		t.Helper()
		if err := s.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		cp.boundary = len(rec.Ops())
		checkpoints = append(checkpoints, cp)
	}
	reclaimNow := func(minOpen logentry.LSN) {
		t.Helper()
		reclaim(t, s, checkpoints[len(checkpoints)-1].lsn, minOpen)
	}
	compactions := testport.SceneCount("stream_segment_compacted")

	// A compaction whose generation before stays for a view and for the
	// root, and a second compaction of the same segment.
	add(1, 0, 18)
	add(2, 0, 12)
	next()
	durable(snapshot())
	del(t, s, 1, next(), logentry.StreamPosRange{Start: 0, End: 5})
	del(t, s, 1, next(), logentry.StreamPosRange{Start: 6, End: 7})
	durable(snapshot())
	// The compaction leaves out a deletion after the durable root, so a
	// crash before the next root goes back to the generation before.
	del(t, s, 1, next(), logentry.StreamPosRange{Start: 7, End: 8})
	reclaimNow(lsn)
	durable(snapshot())
	reclaimNow(noView)
	del(t, s, 1, next(), logentry.StreamPosRange{Start: 8, End: 9})
	del(t, s, 1, next(), logentry.StreamPosRange{Start: 5, End: 6})
	durable(snapshot())
	reclaimNow(noView)
	reclaimNow(noView)

	// A compaction of a segment that got its last events after the durable
	// root.
	del(t, s, 1, next(), logentry.StreamPosRange{Start: 10, End: 17})
	before := snapshot()
	add(1, 18, 21)
	durable(before)
	reclaimNow(noView)
	reclaimNow(noView)
	next()
	durable(snapshot())

	// A compaction of a stream that a drop and an append to its ID move
	// aside, with the generation before it.
	del(t, s, 2, next(), logentry.StreamPosRange{Start: 0, End: 8})
	durable(snapshot())
	reclaimNow(lsn + 1)
	if err := s.Delete(2, next(), true, false, nil); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	delete(appended, 2)
	next()
	add(2, 0, 3)
	durable(snapshot())
	reclaimNow(noView)
	del(t, s, 1, next(), logentry.StreamPosRange{Start: 17, End: 18})
	add(1, 21, 23)
	add(1, 23, 24)
	if got := testport.SceneCount("stream_segment_compacted") - compactions; got != 4 {
		t.Fatalf("the store compacted %d segments, want 4", got)
	}

	torn := func(_ int, op vfs.Op) vfs.Fate {
		if op.Kind == vfs.OpWrite && len(op.Data) > 1 {
			return vfs.Fate{Keep: true, Torn: len(op.Data) / 2}
		}
		return vfs.Fate{Keep: true}
	}
	crashes := map[string]vfs.Crash{"lose": vfs.LoseUnsynced, "keep": vfs.KeepUnsynced, "torn": torn}
	ops := len(rec.Ops())
	for b := 0; b <= ops; b++ {
		cp := checkpoints[0]
		for _, c := range checkpoints {
			if c.boundary <= b {
				cp = c
			}
		}
		for _, name := range slices.Sorted(maps.Keys(crashes)) {
			disk, err := rec.Crash(b, crashes[name])
			if err != nil {
				t.Fatalf("Crash(%d, %s): %v", b, name, err)
			}
			at := func(format string) string { return "a crash at boundary %d of %d (%s): " + format }
			if err := stream.Cut(disk, "streams", cp.roots, cp.lsn); err != nil {
				t.Fatalf(at("Cut: %v"), b, ops, name, err)
			}
			after, err := stream.Open(disk, "streams", cp.roots, ten)
			if err != nil {
				t.Fatalf(at("Open: %v"), b, ops, name, err)
			}
			check := func(s *stream.Store, roots map[logentry.StreamID]stream.StreamRoot, events map[uint64][]string) {
				t.Helper()
				for id, root := range roots {
					var want []string
					var wantPositions []uint64
					for pos := range root.End {
						if !root.Deleted.Contains(uint64(pos)) {
							want = append(want, events[uint64(id)][pos])
							wantPositions = append(wantPositions, uint64(pos))
						}
					}
					got, positions := read(t, s, uint64(id))
					if !slices.Equal(got, want) || !slices.Equal(positions, wantPositions) {
						t.Fatalf(at("stream %d has %q at %v, want %q at %v"), b, ops, name, id, got, positions, want, wantPositions)
					}
					for i, pos := range wantPositions {
						if ev, err := readAt(s, uint64(id), now, pos); ev != want[i] || err != nil {
							t.Fatalf(at("ReadPosition(%d, %d) = %q, %v, want %q"), b, ops, name, id, pos, ev, err, want[i])
						}
					}
				}
				if got := len(s.Streams()); got != len(roots) {
					t.Fatalf(at("the store has %d streams, want %d"), b, ops, name, got, len(roots))
				}
			}
			check(after, cp.roots, cp.events)
			events := map[uint64][]string{}
			for id, root := range cp.roots {
				events[uint64(id)] = append(slices.Clone(cp.events[uint64(id)][:root.End]), "new")
				mustAppend(t, after, id, root.End, "new")
			}
			roots := rootsOf(after)
			if err := after.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			again, err := stream.Open(disk, "streams", roots, ten)
			if err != nil {
				t.Fatalf(at("Open after an append: %v"), b, ops, name, err)
			}
			check(again, roots, events)
			if err := again.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}
	}
}

// TestAFailedCompactionBreaksTheStore makes each operation of a compaction
// fail: the create, a write, and the sync of the new file, its rename, the
// sync of the directory, the read of the file before it, and the removal of
// that file. Reclaim fails with the mark of a failed write, or of corrupted
// data for the read, and every later call returns the same error. The store
// then cuts and opens at the durable root with all its events.
func TestAFailedCompactionBreaksTheStore(t *testing.T) {
	cases := []struct {
		name   string
		class  vfs.Class
		target string
		// skip is the number of the operations of the class on the target
		// that run before the one that fails.
		skip    int
		mark    error
		removal bool
	}{
		{"the create of the new file", vfs.ClassWrite, ".tmp", 0, diskerr.ErrWriteFailed, false},
		{"a write of the new file", vfs.ClassWrite, ".tmp", 1, diskerr.ErrWriteFailed, false},
		{"the sync of the new file", vfs.ClassSync, ".tmp", 0, diskerr.ErrWriteFailed, false},
		{"the rename of the new file", vfs.ClassWrite, ".tmp", 2, diskerr.ErrWriteFailed, false},
		{"the sync of the directory", vfs.ClassSync, streamDir(1), 0, diskerr.ErrWriteFailed, false},
		{"the read of the file before", vfs.ClassRead, "-00000000.seg", 0, diskerr.ErrDataCorrupted, false},
		{"the removal of the file before", vfs.ClassWrite, "-00000000.seg", 0, diskerr.ErrWriteFailed, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var failing atomic.Bool
			var seen atomic.Int64
			mem := vfs.NewMem()
			fsys := vfs.NewFault(mem, func(class vfs.Class, path string) error {
				if failing.Load() && class == c.class && strings.HasSuffix(path, c.target) && seen.Add(1) > int64(c.skip) {
					return errDisk
				}
				return nil
			})
			s := open(t, fsys, ten, nil)
			mustAppend(t, s, 1, 0, evs(0, 12)...)
			del(t, s, 1, 4, logentry.StreamPosRange{Start: 0, End: 7})
			if err := s.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			roots := rootsOf(s)
			reclaimLSN := logentry.LSN(4)
			if c.removal {
				// Add a deletion after LSN 4 so the first Reclaim compacts at
				// LSN 4 while keeping gen 0 until LSN 5 is ready.
				del(t, s, 1, 5, logentry.StreamPosRange{Start: 7, End: 8})
				reclaim(t, s, 4, 5)
				reclaimLSN = 5
			}
			failing.Store(true)
			if err := s.Reclaim(reclaimLSN, noView); !errors.Is(err, errDisk) || !errors.Is(err, c.mark) {
				t.Fatalf("Reclaim returned %v, want %v with the mark %v", err, errDisk, c.mark)
			}
			failing.Store(false)
			if err := s.Append(1, 12, events("x")); !errors.Is(err, errDisk) {
				t.Errorf("Append after the failure returned %v, want %v", err, errDisk)
			}
			if err := s.Reclaim(4, noView); !errors.Is(err, errDisk) {
				t.Errorf("Reclaim after the failure returned %v, want %v", err, errDisk)
			}
			if err := s.Close(); !errors.Is(err, errDisk) {
				t.Errorf("Close after the failure returned %v, want %v", err, errDisk)
			}
			if err := stream.Cut(mem, "streams", roots, 4); err != nil {
				t.Fatalf("Cut: %v", err)
			}
			again := open(t, mem, ten, roots)
			if got, _ := read(t, again, 1); !slices.Equal(got, evs(7, 12)) {
				t.Errorf("after the failure, the stream has %q, want %q", got, evs(7, 12))
			}
		})
	}
}

// TestCutStopsAtTheEndBeforeAWriteThatACrashTore appends twice after the
// durable root without a Sync, and crashes with each write kept in half, so
// the second write leaves zeros after the half of the first. Cut stops at
// the end of the root without reading the records after it, of a file of
// generation 0 and of a compaction, and the store opens at the root.
func TestCutStopsAtTheEndBeforeAWriteThatACrashTore(t *testing.T) {
	torn := func(_ int, op vfs.Op) vfs.Fate {
		if op.Kind == vfs.OpWrite && len(op.Data) > 1 {
			return vfs.Fate{Keep: true, Torn: len(op.Data) / 2}
		}
		return vfs.Fate{Keep: true}
	}
	t.Run("generation 0", func(t *testing.T) {
		rec := vfs.NewRecording(vfs.NewMem())
		s := open(t, rec, ten, nil)
		mustAppend(t, s, 1, 0, "00")
		if err := s.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		roots := rootsOf(s)
		mustAppend(t, s, 1, 1, "first-unsynced")
		mustAppend(t, s, 1, 2, "second-unsynced")
		disk, err := rec.Crash(len(rec.Ops()), torn)
		if err != nil {
			t.Fatalf("Crash: %v", err)
		}
		if err := stream.Cut(disk, "streams", roots, 0); err != nil {
			t.Fatalf("Cut: %v", err)
		}
		checkStream(t, open(t, disk, ten, roots), 1, "00")
	})
	t.Run("a compaction", func(t *testing.T) {
		// The compaction holds the events after the root, and the
		// unsynced appends tear the last segment.
		rec := vfs.NewRecording(vfs.NewMem())
		s := open(t, rec, ten, nil)
		mustAppend(t, s, 1, 0, evs(0, 7)...)
		del(t, s, 1, 4, logentry.StreamPosRange{Start: 0, End: 6})
		roots := rootsOf(s)
		mustAppend(t, s, 1, 7, evs(7, 11)...)
		if err := s.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		reclaim(t, s, 4, noView)
		reclaim(t, s, 4, noView)
		mustAppend(t, s, 1, 11, "first-unsynced")
		mustAppend(t, s, 1, 12, "second-unsynced")
		disk, err := rec.Crash(len(rec.Ops()), torn)
		if err != nil {
			t.Fatalf("Crash: %v", err)
		}
		if err := stream.Cut(disk, "streams", roots, 4); err != nil {
			t.Fatalf("Cut: %v", err)
		}
		s = open(t, disk, ten, roots)
		if got, pos := read(t, s, 1); !slices.Equal(got, []string{"06"}) || !slices.Equal(pos, []uint64{6}) {
			t.Errorf("after Cut, Scan gave %q at %v, want 06 at 6", got, pos)
		}
	})
}
