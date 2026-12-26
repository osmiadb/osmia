package stream

import (
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestMaxSegmentBytesTracksOpenAppendCompactAndRemove(t *testing.T) {
	fsys := vfs.NewMem()
	const segSize = int64(256)
	s, err := Open(fsys, "streams", nil, Options{SegmentSize: segSize})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	if got := s.MaxSegmentBytes(); got != segSize {
		t.Fatalf("empty MaxSegmentBytes = %d, want %d", got, segSize)
	}

	// Single oversized event exceeds segmentSize.
	big := make([]byte, 512)
	if err := s.Append(1, 0, [][]byte{big}); err != nil {
		t.Fatal(err)
	}
	bigSegSize := s.meta.streams[1].segments[0].file.size
	if bigSegSize <= segSize {
		t.Fatalf("oversized segment size = %d, want > %d", bigSegSize, segSize)
	}
	if got := s.MaxSegmentBytes(); got != bigSegSize {
		t.Fatalf("after oversized Append, MaxSegmentBytes = %d, want %d", got, bigSegSize)
	}

	// Second event forces a new segment while the oversized segment remains live.
	if err := s.Append(1, 1, [][]byte{[]byte("next")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if got := s.MaxSegmentBytes(); got != bigSegSize {
		t.Fatalf("with live oversized segment, MaxSegmentBytes = %d, want %d", got, bigSegSize)
	}

	// Reopening preserves the largest segment size.
	root, ok := s.Root(1)
	if !ok {
		t.Fatal("missing root for stream 1")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(fsys, "streams", map[logentry.StreamID]StreamRoot{1: root}, Options{SegmentSize: segSize})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if got := s.MaxSegmentBytes(); got != bigSegSize {
		t.Fatalf("after reopen, MaxSegmentBytes = %d, want %d", got, bigSegSize)
	}

	// Retiring and reclaiming the oversized segment drops MaxSegmentBytes back to segSize.
	if err := s.Delete(1, 2, false, false, []logentry.StreamPosRange{{Start: 0, End: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Reclaim(2, 3); err != nil {
		t.Fatal(err)
	}
	if got := s.MaxSegmentBytes(); got != segSize {
		t.Fatalf("after reclaim, MaxSegmentBytes = %d, want %d", got, segSize)
	}

	// Compaction keeps MaxSegmentBytes at prev.size until prev is reclaimed.
	s2, err := Open(fsys, "streams2", nil, Options{SegmentSize: 1024})
	if err != nil {
		t.Fatal(err)
	}
	if err := s2.Append(2, 0, [][]byte{make([]byte, 70), make([]byte, 70), make([]byte, 70), make([]byte, 70), make([]byte, 70)}); err != nil {
		t.Fatal(err)
	}
	if err := s2.Append(2, 5, [][]byte{make([]byte, 600)}); err != nil {
		t.Fatal(err)
	}
	if err := s2.Sync(); err != nil {
		t.Fatal(err)
	}
	root2, ok := s2.Root(2)
	if !ok {
		t.Fatal("missing root for stream 2")
	}
	origSize := s2.meta.streams[2].segments[0].file.size
	if origSize <= segSize {
		t.Fatalf("stream 2 seg 0 size = %d, want > %d", origSize, segSize)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen with smaller SegmentSize so seg 0 (3 events) exceeds segSize.
	s2, err = Open(fsys, "streams2", map[logentry.StreamID]StreamRoot{2: root2}, Options{SegmentSize: segSize})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s2.Close() })
	// Delete seg 1 (the oversized tail) only after adding a small tail segment.
	tailPos := s2.Len(2)
	if err := s2.Append(2, tailPos, [][]byte{[]byte("t")}); err != nil {
		t.Fatal(err)
	}
	if err := s2.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s2.Delete(2, 4, false, false, []logentry.StreamPosRange{{Start: 5, End: tailPos}}); err != nil {
		t.Fatal(err)
	}
	if err := s2.Reclaim(4, 5); err != nil {
		t.Fatal(err)
	}
	if got := s2.MaxSegmentBytes(); got != origSize {
		t.Fatalf("before compaction, MaxSegmentBytes = %d, want %d", got, origSize)
	}
	// Delete 3 of 5 at LSN 5 (compactable at 5) and 1 more at LSN 6 so
	// compacted LSN (6) keeps prev held until LSN 6 is ready.
	if err := s2.Delete(2, 5, false, false, []logentry.StreamPosRange{{Start: 0, End: 3}}); err != nil {
		t.Fatal(err)
	}
	if err := s2.Delete(2, 6, false, false, []logentry.StreamPosRange{{Start: 3, End: 4}}); err != nil {
		t.Fatal(err)
	}
	if err := s2.Reclaim(5, 6); err != nil {
		t.Fatal(err)
	}
	if s2.meta.streams[2].segments[0].prev == nil {
		t.Fatal("expected prev segment file after compaction")
	}
	if got := s2.MaxSegmentBytes(); got != origSize {
		t.Fatalf("with prev held, MaxSegmentBytes = %d, want %d", got, origSize)
	}
	if err := s2.Reclaim(6, 7); err != nil {
		t.Fatal(err)
	}
	if got := s2.MaxSegmentBytes(); got != segSize {
		t.Fatalf("after removing prev, MaxSegmentBytes = %d, want %d", got, segSize)
	}
}

func TestRewriteGateRoomCheckAndMissingStampFallback(t *testing.T) {
	t.Run("room_check_blocks_without_breaking_store", func(t *testing.T) {
		var now atomic.Int64
		var avail atomic.Uint64
		avail.Store(1)
		fsys := vfs.NewMem()
		s, err := Open(fsys, "streams", nil, Options{
			SegmentSize: 1024,
			Timeline: LiveTimeline{
				Now: func() time.Duration { return time.Duration(now.Load()) },
				FreeSpace: func() (opt.Val[uint64], error) {
					return opt.Some(avail.Load()), nil
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		if err := s.Append(1, 0, [][]byte{[]byte("a1"), []byte("a2"), []byte("a3"), []byte("a4")}); err != nil {
			t.Fatal(err)
		}
		if err := s.Delete(1, 2, false, true, []logentry.StreamPosRange{{Start: 0, End: 1}}); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		now.Store(int64(EraseRewriteAge))
		res, err := s.Maintain(2, 3)
		if err != nil {
			t.Fatalf("low space broke store: %v", err)
		}
		if !res.RoomBlocked || res.NextAfter != opt.Some(storagefixed.RoomRetryInterval) {
			t.Fatalf("Maintain under low space = %+v, want RoomBlocked with RoomRetryInterval", res)
		}
		avail.Store(1 << 20)
		res, err = s.Maintain(2, 3)
		if err != nil || !res.DidWork || res.RoomBlocked {
			t.Fatalf("Maintain after space restored = (%+v, %v), want work without block", res, err)
		}
	})

	t.Run("missing_stamp_fallback_and_stale_cleanup", func(t *testing.T) {
		fsys := vfs.NewMem()
		s, err := Open(fsys, "streams", nil, Options{SegmentSize: 1024})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Append(1, 0, [][]byte{[]byte("d0"), []byte("k1"), []byte("k2")}); err != nil {
			t.Fatal(err)
		}
		if err := s.Delete(1, 2, false, true, []logentry.StreamPosRange{{Start: 0, End: 1}}); err != nil {
			t.Fatal(err)
		}
		root, _ := s.Root(1)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		var now atomic.Int64
		now.Store(int64(5 * time.Hour))
		var emitted []SegStamp
		reopened, err := Open(fsys, "streams", map[logentry.StreamID]StreamRoot{1: root}, Options{
			SegmentSize: 1024,
			Timeline: LiveTimeline{
				Now: func() time.Duration { return time.Duration(now.Load()) },
				InitialDeleted: map[logentry.StreamID]map[ids.StreamPos]time.Duration{
					99: {0: time.Hour},
				},
				OnSegmentDeleted: func(sid logentry.StreamID, first ids.StreamPos, del opt.Val[time.Duration]) {
					emitted = append(emitted, SegStamp{Stream: sid, First: first, DeletedAt: del})
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reopened.Close() })
		if got := reopened.meta.streams[1].segments[0].deletedAt; got != opt.Some(5*time.Hour) {
			t.Fatalf("fallback deletedAt = %v, want 5h", got)
		}
		wantEmitted := []SegStamp{
			{Stream: 1, First: 0, DeletedAt: opt.Some(5 * time.Hour)},
			{Stream: 99, First: 0, DeletedAt: opt.None[time.Duration]()},
		}
		if !slices.Equal(emitted, wantEmitted) {
			t.Fatalf("emitted stamps = %+v, want %+v", emitted, wantEmitted)
		}
	})

	t.Run("inspect_mode_and_nil_now", func(t *testing.T) {
		if _, err := Open(vfs.NewMem(), "streams", nil, Options{Timeline: LiveTimeline{}}); err == nil {
			t.Fatal("Open accepted LiveTimeline with nil Now")
		}
		s, err := Open(vfs.NewMem(), "streams", nil, Options{SegmentSize: 1024, Timeline: InspectMode{}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		if err := s.Append(1, 0, [][]byte{[]byte("x"), []byte("y")}); err != nil {
			t.Fatal(err)
		}
		if err := s.Delete(1, 2, false, true, []logentry.StreamPosRange{{Start: 0, End: 1}}); err != nil {
			t.Fatal(err)
		}
		if res, err := s.Maintain(2, 3); err != nil || res != (MaintenanceResult{}) {
			t.Fatalf("InspectMode Maintain = (%+v, %v), want zero result", res, err)
		}
		if s.meta.streams[1].segments[0].deletedAt.IsSome() {
			t.Fatal("InspectMode stamped segment")
		}
	})
}
