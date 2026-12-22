package stream

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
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
	bigSegSize := s.streams[1].segments[0].file.size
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
	if err := s.Delete(1, 2, false, []logentry.StreamPosRange{{Start: 0, End: 1}}); err != nil {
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
	if err := s2.Append(2, 0, [][]byte{make([]byte, 120), make([]byte, 120), make([]byte, 120)}); err != nil {
		t.Fatal(err)
	}
	if err := s2.Append(2, 3, [][]byte{make([]byte, 600)}); err != nil {
		t.Fatal(err)
	}
	if err := s2.Sync(); err != nil {
		t.Fatal(err)
	}
	root2, ok := s2.Root(2)
	if !ok {
		t.Fatal("missing root for stream 2")
	}
	origSize := s2.streams[2].segments[0].file.size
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
	if err := s2.Delete(2, 4, false, []logentry.StreamPosRange{{Start: 3, End: tailPos}}); err != nil {
		t.Fatal(err)
	}
	if err := s2.Reclaim(4, 5); err != nil {
		t.Fatal(err)
	}
	if got := s2.MaxSegmentBytes(); got != origSize {
		t.Fatalf("before compaction, MaxSegmentBytes = %d, want %d", got, origSize)
	}
	if err := s2.Delete(2, 5, false, []logentry.StreamPosRange{{Start: 0, End: 2}}); err != nil {
		t.Fatal(err)
	}
	if err := s2.Reclaim(5, 6); err != nil {
		t.Fatal(err)
	}
	// prev is still held until compacted LSN (5) is ready again on next Reclaim.
	if s2.streams[2].segments[0].prev == nil {
		t.Fatal("expected prev segment file after compaction")
	}
	if got := s2.MaxSegmentBytes(); got != origSize {
		t.Fatalf("with prev held, MaxSegmentBytes = %d, want %d", got, origSize)
	}
	if err := s2.Reclaim(5, 6); err != nil {
		t.Fatal(err)
	}
	if got := s2.MaxSegmentBytes(); got != segSize {
		t.Fatalf("after removing prev, MaxSegmentBytes = %d, want %d", got, segSize)
	}
}
