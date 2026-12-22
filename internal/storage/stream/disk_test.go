//go:build osmiatest

package stream_test

import (
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// TestSyncMakesTheWritesDurable crashes the disk before and after each Sync.
// A crash keeps only what a Sync made durable: the events, and the new
// segments and streams.
func TestSyncMakesTheWritesDurable(t *testing.T) {
	rec := vfs.NewRecording(vfs.NewMem())
	s := open(t, rec, small, nil)
	// durable holds the roots of the last Sync.
	var durable map[logentry.StreamID]stream.StreamRoot
	afterCrash := func(t *testing.T) *stream.Store {
		t.Helper()
		disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
		if err != nil {
			t.Fatalf("Crash: %v", err)
		}
		if err := stream.Cut(disk, "streams", durable, 0); err != nil {
			t.Fatalf("Cut: %v", err)
		}
		return open(t, disk, small, durable)
	}
	sync := func(t *testing.T) {
		t.Helper()
		if err := s.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		durable = rootsOf(s)
	}

	mustAppend(t, s, 1, 0, "e0", "e1", "e2")
	t.Run("after Append", func(t *testing.T) {
		checkStream(t, afterCrash(t), 1)
	})
	sync(t)
	t.Run("after Sync", func(t *testing.T) {
		checkStream(t, afterCrash(t), 1, "e0", "e1", "e2")
	})
	mustAppend(t, s, 1, 3, "e3", "e4")
	mustAppend(t, s, 2, 0, "f0")
	t.Run("after more appends", func(t *testing.T) {
		after := afterCrash(t)
		checkStream(t, after, 1, "e0", "e1", "e2")
		checkStream(t, after, 2)
	})
}

// errDisk is the error of the disk in the tests of failures.
var errDisk = errors.New("the disk failed on purpose")

// TestAFailedWriteBreaksTheStore makes a write or a sync of the disk fail.
// The call fails, and every later call returns the same error, because the
// files can hold a part of the write.
func TestAFailedWriteBreaksTheStore(t *testing.T) {
	cases := []struct {
		name  string
		class vfs.Class
		// do is the call that meets the failing disk.
		do func(s *stream.Store) error
	}{
		{"a new segment", vfs.ClassWrite, func(s *stream.Store) error { return s.Append(1, 2, events("e2", "e3")) }},
		{"a write to a segment", vfs.ClassWrite, func(s *stream.Store) error { return s.Append(1, 1, events("e1")) }},
		{"a new stream", vfs.ClassWrite, func(s *stream.Store) error { return s.Append(2, 0, events("f0")) }},
		{"a sync", vfs.ClassSync, func(s *stream.Store) error { return s.Sync() }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var failing atomic.Bool
			fsys := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, _ string) error {
				if failing.Load() && class == c.class {
					return errDisk
				}
				return nil
			})
			s, err := stream.Open(fsys, "streams", nil, small)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			mustAppend(t, s, 1, 0, "e0")
			if c.name == "a new segment" {
				mustAppend(t, s, 1, 1, "e1")
			}
			failing.Store(true)
			if err := c.do(s); !errors.Is(err, errDisk) || !errors.Is(err, diskerr.ErrWriteFailed) || errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("the call returned %v, want %v with the mark of a failed write", err, errDisk)
			}
			_, readErr := s.ReadPosition(1, now, 0)
			calls := map[string]error{
				"Append":       s.Append(3, 0, events("g0")),
				"Scan":         s.Scan(1, func(logentry.StreamPos, []byte) error { return nil }),
				"ReadPosition": readErr,
				"Sync":         s.Sync(),
				"Close":        s.Close(),
			}
			for name, err := range calls {
				if !errors.Is(err, errDisk) {
					t.Errorf("%s after the failure returned %v, want %v", name, err, errDisk)
				}
			}
		})
	}
}

// TestAFailedReadIsCorruptedData makes the reads of the disk fail. Scan,
// ReadPosition, and Open fail with the mark of corrupted data, and Scan and
// ReadPosition break the Store.
func TestAFailedReadIsCorruptedData(t *testing.T) {
	corrupted := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, errDisk) || !errors.Is(err, diskerr.ErrDataCorrupted) || errors.Is(err, diskerr.ErrWriteFailed) {
			t.Errorf("%s returned %v, want %v with the mark of corrupted data", what, err, errDisk)
		}
	}

	var failing atomic.Bool
	mem := vfs.NewMem()
	fsys := vfs.NewFault(mem, func(class vfs.Class, _ string) error {
		if failing.Load() && class == vfs.ClassRead {
			return errDisk
		}
		return nil
	})
	s, err := stream.Open(fsys, "streams", nil, small)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	mustAppend(t, s, 1, 0, "e0", "e1", "e2")
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	roots := rootsOf(s)

	failing.Store(true)
	corrupted("Scan", s.Scan(1, func(logentry.StreamPos, []byte) error { return nil }))
	failing.Store(false)
	corrupted("Close after Scan break", s.Close())

	s2, err := stream.Open(fsys, "streams", roots, small)
	if err != nil {
		t.Fatalf("Open for ReadPosition: %v", err)
	}
	failing.Store(true)
	_, err = s2.ReadPosition(1, now, 1)
	corrupted("ReadPosition", err)
	failing.Store(false)
	corrupted("Close after ReadPosition break", s2.Close())

	failing.Store(true)
	reopened, err := stream.Open(fsys, "streams", roots, small)
	if err == nil {
		closeStore(t, reopened)
	}
	corrupted("Open", err)
}

// checkpoint is a root that a Sync made durable: what a crash after its
// boundary in the recording keeps at least.
type checkpoint struct {
	boundary int
	lsn      logentry.LSN
	roots    map[logentry.StreamID]stream.StreamRoot
	// events holds the events of each stream at their positions then.
	events map[uint64][]string
}

// TestEveryCrashOpensAtTheDurableRoot appends, deletes, drops, syncs, and
// reclaims on a Recording, and crashes at each boundary of the recording:
// with the unsynced operations lost, kept, and kept with each write torn.
// Cut and Open then go back to the last durable root, and the store holds
// exactly the events that the root names, also after Reclaim removed the
// segments that retired before the crash, and after an append to the ID of a
// dropped stream moved the dropped stream aside.
func TestEveryCrashOpensAtTheDurableRoot(t *testing.T) {
	rec := vfs.NewRecording(vfs.NewMem())
	s := open(t, rec, small, nil)
	appended := map[uint64][]string{}
	add := func(id uint64, evs ...string) {
		t.Helper()
		mustAppend(t, s, logentry.StreamID(id), logentry.StreamPos(len(appended[id])), evs...)
		appended[id] = append(appended[id], evs...)
	}
	lsn := logentry.LSN(0)
	next := func() logentry.LSN { lsn++; return lsn }
	checkpoints := []checkpoint{{boundary: 0, roots: map[logentry.StreamID]stream.StreamRoot{}}}
	sync := func() {
		t.Helper()
		if err := s.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		events := map[uint64][]string{}
		for id, evs := range appended {
			events[id] = slices.Clone(evs)
		}
		checkpoints = append(checkpoints, checkpoint{boundary: len(rec.Ops()), lsn: lsn, roots: rootsOf(s), events: events})
	}
	reclaimNow := func() {
		t.Helper()
		reclaim(t, s, checkpoints[len(checkpoints)-1].lsn, noView)
	}

	add(1, "e0", "e1", "e2")
	add(2, "f0")
	next()
	sync()
	add(1, "e3", "e4")
	del(t, s, 1, next(), logentry.StreamPosRange{Start: 0, End: 2})
	add(2, "f1", "f2")
	sync()
	reclaimNow()
	del(t, s, 1, next(), logentry.StreamPosRange{Start: 2, End: 4})
	if err := s.Delete(2, next(), true, false, nil); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	// An append to the ID of the dropped stream, which the store still
	// keeps.
	delete(appended, 2)
	next()
	add(2, "h0")
	add(1, "e5", "e6")
	add(3, "g0", "g1", "g2")
	reclaimNow()
	sync()
	reclaimNow()
	del(t, s, 3, next(), logentry.StreamPosRange{Start: 1, End: 2})
	add(1, "e7")
	sync()
	reclaimNow()
	add(1, "e8")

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
		for name, crash := range crashes {
			disk, err := rec.Crash(b, crash)
			if err != nil {
				t.Fatalf("Crash(%d, %s): %v", b, name, err)
			}
			if err := stream.Cut(disk, "streams", cp.roots, cp.lsn); err != nil {
				t.Fatalf("a crash at boundary %d of %d (%s): Cut: %v", b, ops, name, err)
			}
			after, err := stream.Open(disk, "streams", cp.roots, small)
			if err != nil {
				t.Fatalf("a crash at boundary %d of %d (%s): Open: %v", b, ops, name, err)
			}
			for id, root := range cp.roots {
				var want []string
				var wantPositions []uint64
				for pos := range root.End {
					if !root.Deleted.Contains(uint64(pos)) {
						want = append(want, cp.events[uint64(id)][pos])
						wantPositions = append(wantPositions, uint64(pos))
					}
				}
				got, positions := read(t, after, uint64(id))
				if !slices.Equal(got, want) || !slices.Equal(positions, wantPositions) {
					t.Errorf("a crash at boundary %d of %d (%s): stream %d has %q at %v, want %q at %v", b, ops, name, id, got, positions, want, wantPositions)
				}
			}
			if got := len(after.Streams()); got != len(cp.roots) {
				t.Errorf("a crash at boundary %d of %d (%s): the store has %d streams, want %d", b, ops, name, got, len(cp.roots))
			}
			if err := after.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}
	}
}

// TestAFailedRemovalBreaksTheStore makes the removal of a retired segment
// fail. Reclaim fails with the mark of a failed write, and every later call
// returns the same error.
func TestAFailedRemovalBreaksTheStore(t *testing.T) {
	for _, class := range []vfs.Class{vfs.ClassWrite, vfs.ClassSync} {
		t.Run(string(class), func(t *testing.T) {
			var failing atomic.Bool
			fsys := vfs.NewFault(vfs.NewMem(), func(c vfs.Class, _ string) error {
				if failing.Load() && c == class {
					return errDisk
				}
				return nil
			})
			s := open(t, fsys, small, nil)
			mustAppend(t, s, 1, 0, "e0", "e1", "e2")
			if err := s.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			del(t, s, 1, 1, logentry.StreamPosRange{Start: 0, End: 2})
			failing.Store(true)
			if err := s.Reclaim(1, noView); !errors.Is(err, errDisk) || !errors.Is(err, diskerr.ErrWriteFailed) {
				t.Fatalf("Reclaim returned %v, want %v with the mark of a failed write", err, errDisk)
			}
			failing.Store(false)
			if err := s.Append(1, 3, events("e3")); !errors.Is(err, errDisk) {
				t.Errorf("Append after the failure returned %v, want %v", err, errDisk)
			}
			if err := s.Reclaim(1, noView); !errors.Is(err, errDisk) {
				t.Errorf("Reclaim after the failure returned %v, want %v", err, errDisk)
			}
			if err := s.Close(); !errors.Is(err, errDisk) {
				t.Errorf("Close after the failure returned %v, want %v", err, errDisk)
			}
		})
	}
}
