package commitlog

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/logstate"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/walformat"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func TestMultiShardGroupCommitAndMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		counts := map[string]int{}
		counting := false
		gates := newSyncGates(1)

		clk := clock.NewVirtual(clock.Real{})
		reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			t.Fatalf("NewRegistry: %v", err)
		}

		fsys := hookFS(vfs.NewMem(), func(op, path string) error {
			mu.Lock()
			if counting {
				counts[op]++
			}
			mu.Unlock()
			return gates.hook(op, path)
		})

		c := mustOpen(t, fsys, Options{Clock: clk, Metrics: reg})
		gates.freeAtEnd(t)
		s0 := mustShard(t, c, "meta")
		s1 := mustShard(t, c, "shard_0")
		s2 := mustShard(t, c, "shard_1")

		// Pre-register all three shards in segment header so group commit
		// batches across them without mid-batch shard-table rotations.
		appendCommitted(t, s0, payload("meta", 1))
		appendCommitted(t, s1, payload("shard_0", 1))
		appendCommitted(t, s2, payload("shard_1", 1))

		mu.Lock()
		counting = true
		mu.Unlock()
		gates.arm()

		// The first write starts a sync, which the gate holds.
		mustAppend(t, s0, payload("meta", 2))
		<-gates.entered[0]

		// Queue entries across all three shards while the first sync is blocked.
		mustAppend(t, s0, payload("meta", 3))
		mustAppend(t, s1, payload("shard_0", 2))
		mustAppend(t, s1, payload("shard_0", 3))
		mustAppend(t, s2, payload("shard_1", 2))

		// Verify none of the blocked-batch entries are committed yet.
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		waited := make(chan error, 1)
		go func() { waited <- s1.WaitCommitted(ctx, at(2)) }()
		synctest.Wait()
		select {
		case err := <-waited:
			t.Fatalf("WaitCommitted(2) returned %v while sync blocked", err)
		default:
		}
		if got := s1.CommittedLSN(); got != 1 {
			t.Errorf("shard_0 CommittedLSN = %d while sync blocked, want 1", got)
		}
		cancel()
		if err := <-waited; !errors.Is(err, context.Canceled) {
			t.Errorf("WaitCommitted after cancel = %v, want Canceled", err)
		}

		if _, err := clk.Advance(15 * time.Millisecond); err != nil {
			t.Fatal(err)
		}
		gates.free(0)

		if err := s0.WaitCommitted(t.Context(), at(3)); err != nil {
			t.Fatalf("s0.WaitCommitted(3): %v", err)
		}
		if err := s1.WaitCommitted(t.Context(), at(3)); err != nil {
			t.Fatalf("s1.WaitCommitted(3): %v", err)
		}
		if err := s2.WaitCommitted(t.Context(), at(2)); err != nil {
			t.Fatalf("s2.WaitCommitted(2): %v", err)
		}

		mu.Lock()
		counting = false
		writes, syncs := counts[opWrite], counts[opSync]
		mu.Unlock()
		if writes != 2 || syncs != 2 {
			t.Errorf("writes=%d syncs=%d, want 2 of each (1 for meta#2, 1 batched for all 4 pending entries)", writes, syncs)
		}

		// Verify metrics recorded both fsyncs (3 pre-reg + 2 group fsyncs = 5).
		rec := httptest.NewRecorder()
		reg.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
		body := rec.Body.String()
		if !strings.Contains(body, "osmia_commitlog_fsync_duration_seconds_count 5") {
			t.Errorf("expected 5 fsync duration observations in:\n%s", body)
		}
		if !strings.Contains(body, "osmia_commitlog_group_size_count 5") || !strings.Contains(body, "osmia_commitlog_group_size_sum 8") {
			t.Errorf("expected group_size count=5 sum=8 (1+1+1+1+4) in:\n%s", body)
		}

		checkCollected(t, collect(t, s0, 0), 0, payloads("meta", 1, 3))
		checkCollected(t, collect(t, s1, 0), 0, payloads("shard_0", 1, 3))
		checkCollected(t, collect(t, s2, 0), 0, payloads("shard_1", 1, 2))
	})
}

func TestSegmentReclamationIdleShardAndPendingBytes(t *testing.T) {
	fsys := vfs.NewMem()
	opts := Options{SegmentSize: 1}
	c := mustOpen(t, fsys, opts)
	if _, err := c.Shard(""); err == nil {
		t.Fatal("Shard(\"\") succeeded, want error")
	}
	meta := mustShard(t, c, "meta")
	s0 := mustShard(t, c, "shard_0")
	idle := mustShard(t, c, "shard_idle")

	// Write entries on all three shards so they appear in an early segment.
	appendCommitted(t, meta, payload("meta", 1))
	appendCommitted(t, s0, payload("shard_0", 1))
	appendCommitted(t, idle, payload("shard_idle", 1), payload("shard_idle", 2))

	// Checkpointing only idle does not drop segments that still hold meta/s0,
	// nor does checkpointing meta alone.
	if err := idle.Checkpointed(2); err != nil {
		t.Fatal(err)
	}
	if err := meta.Checkpointed(1); err != nil {
		t.Fatal(err)
	}
	if c.PendingBytes() <= 0 {
		t.Fatalf("PendingBytes = %d, want > 0 while s0 is uncheckpointed", c.PendingBytes())
	}

	// Write more entries on s0 across several new segments, then Cut before
	// checkpointing s0 so every entry sits in a sealed segment.
	appendCommitted(t, s0, payload("shard_0", 2), payload("shard_0", 3), payload("shard_0", 4))
	if err := c.Cut(); err != nil {
		t.Fatal(err)
	}
	if err := s0.Checkpointed(4); err != nil {
		t.Fatal(err)
	}
	if got := c.PendingBytes(); got != 0 {
		t.Fatalf("PendingBytes after all shards checkpointed = %d, want 0", got)
	}
	if got := len(segments(t, fsys)); got != 1 {
		t.Fatalf("expected 1 surviving segment after all shards checkpointed, got %v", segments(t, fsys))
	}
	mustClose(t, c)

	// Reopen: idle shard's entries lived only in deleted segments, yet it must
	// recover committed=2, checkpointed=2, next=3, and reject AppliedLSN < 2.
	c = mustOpen(t, fsys, opts)
	idle = mustShard(t, c, "shard_idle")
	s0 = mustShard(t, c, "shard_0")
	meta = mustShard(t, c, "meta")

	if got := idle.CommittedLSN(); got != 2 {
		t.Fatalf("idle CommittedLSN after restart = %d, want 2", got)
	}
	if got := s0.CommittedLSN(); got != 4 {
		t.Fatalf("s0 CommittedLSN after restart = %d, want 4", got)
	}
	if got := meta.CommittedLSN(); got != 1 {
		t.Fatalf("meta CommittedLSN after restart = %d, want 1", got)
	}
	if _, err := tryCollect(t, idle, 1); !errors.Is(err, journal.ErrDataCorrupted) {
		t.Fatalf("idle Run from LSN 1 (< checkpointed 2) = %v, want ErrDataCorrupted", err)
	}
	checkCollected(t, collect(t, idle, 2), 2, nil)
	if nextLSN := mustAppend(t, idle, payload("shard_idle", 3)); nextLSN != 3 {
		t.Fatalf("idle Append after restart = LSN %d, want 3", nextLSN)
	}
	if err := idle.WaitCommitted(t.Context(), at(3)); err != nil {
		t.Fatal(err)
	}
	checkCollected(t, collect(t, idle, 2), 2, payloads("shard_idle", 3, 3))
}

func TestCutReclaimsAlreadyCheckpointedSealedSegment(t *testing.T) {
	fsys := vfs.NewMem()
	opts := Options{SegmentSize: 1 << 20}
	c := mustOpen(t, fsys, opts)
	s0 := mustShard(t, c, "shard_0")

	// Write entries into the active segment and checkpoint them without rotating,
	// so the active segment holds only already-checkpointed entries.
	appendCommitted(t, s0, payload("s0", 1), payload("s0", 2))
	if err := s0.Checkpointed(2); err != nil {
		t.Fatal(err)
	}
	if got := len(segments(t, fsys)); got != 1 {
		t.Fatalf("segments before Cut = %v, want 1 active segment", segments(t, fsys))
	}

	// Cut seals that segment and must reclaim it immediately even though no
	// newer write triggers Checkpointed.
	if err := c.Cut(); err != nil {
		t.Fatal(err)
	}
	if got := len(segments(t, fsys)); got != 1 {
		t.Fatalf("segments after Cut = %v, want 1 empty active segment", segments(t, fsys))
	}
	if got := c.PendingBytes(); got != 0 {
		t.Fatalf("PendingBytes after Cut = %d, want 0", got)
	}
	mustClose(t, c)
}

func TestStaggeredCheckpointsAcrossSharedSegment(t *testing.T) {
	fsys := vfs.NewMem()
	opts := Options{SegmentSize: 1 << 20}
	c := mustOpen(t, fsys, opts)
	s0 := mustShard(t, c, "shard_0")
	s1 := mustShard(t, c, "shard_1")

	// Pre-register both shards in segment 2, then write entries for both in segment 2.
	appendCommitted(t, s0, payload("s0", 1))
	appendCommitted(t, s1, payload("s1", 1))
	appendCommitted(t, s0, payload("s0", 2))
	appendCommitted(t, s1, payload("s1", 2))
	if err := s0.Checkpointed(1); err != nil {
		t.Fatal(err)
	}
	// Now both s0(2) and s1(2) sit in the newest segment. Cut to seal it,
	// then checkpoint s0(2) without deleting the segment because s1(2) is not
	// checkpointed yet.
	if err := c.Cut(); err != nil {
		t.Fatal(err)
	}
	if err := s0.Checkpointed(2); err != nil {
		t.Fatal(err)
	}
	segsBefore := segments(t, fsys)
	if len(segsBefore) < 2 {
		t.Fatalf("expected >= 2 segments before s1 checkpoints, got %v", segsBefore)
	}
	// Now checkpoint s1(2) without writing any new frames or rotating again.
	// The sealed segment is reclaimed and recovery computes checkpointed=2
	// from the oldest surviving header's committed LSN.
	if err := s1.Checkpointed(2); err != nil {
		t.Fatal(err)
	}
	segsAfter := segments(t, fsys)
	if len(segsAfter) != 1 {
		t.Fatalf("expected 1 segment after both shards checkpointed, got %v", segsAfter)
	}
	mustClose(t, c)

	c = mustOpen(t, fsys, opts)
	s0 = mustShard(t, c, "shard_0")
	s1 = mustShard(t, c, "shard_1")
	if _, err := tryCollect(t, s1, 1); !errors.Is(err, journal.ErrDataCorrupted) {
		t.Fatalf("s1 Run from 1 after staggered checkpoint = %v, want ErrDataCorrupted", err)
	}
	if _, err := tryCollect(t, s0, 1); !errors.Is(err, journal.ErrDataCorrupted) {
		t.Fatalf("s0 Run from 1 after staggered checkpoint = %v, want ErrDataCorrupted", err)
	}
	checkCollected(t, collect(t, s1, 2), 2, nil)
}

func TestOpenCutsATornTail(t *testing.T) {
	build := func(t *testing.T, last []byte) (*vfs.Mem, string, int64, int64) {
		t.Helper()
		fsys := vfs.NewMem()
		c := mustOpen(t, fsys, Options{})
		s := mustShard(t, c, "shard_0")
		appendCommitted(t, s, payloads("s0", 1, 3)...)
		segs := segments(t, fsys)
		path := filepath.Join(dir, segs[len(segs)-1])
		start := fileSize(t, fsys, path)
		appendCommitted(t, s, last)
		end := fileSize(t, fsys, path)
		mustClose(t, c)
		return fsys, path, start, end
	}
	check := func(t *testing.T, fsys vfs.FS, kept int) {
		t.Helper()
		c := mustOpen(t, fsys, Options{})
		s := mustShard(t, c, "shard_0")
		if got := s.CommittedLSN(); got != logentry.LSN(kept) {
			t.Fatalf("CommittedLSN after Open = %d, want %d", got, kept)
		}
		checkCollected(t, collect(t, s, 0), 0, payloads("s0", 1, kept))
		appendCommitted(t, s, []byte("after the cut"))
		mustClose(t, c)
		c = mustOpen(t, fsys, Options{})
		s = mustShard(t, c, "shard_0")
		checkCollected(t, collect(t, s, 0), 0, append(payloads("s0", 1, kept), []byte("after the cut")))
		mustClose(t, c)
	}
	large := bytes.Repeat([]byte("x"), 3*sectorSize)

	t.Run("the file ends in the frame", func(t *testing.T) {
		_, path, start, end := build(t, payload("s0", 4))
		for cut := start; cut < end; cut++ {
			fsys, _, _, _ := build(t, payload("s0", 4))
			truncate(t, fsys, path, cut)
			check(t, fsys, 3)
		}
	})
	t.Run("the frame reads as zeros", func(t *testing.T) {
		fsys, path, start, end := build(t, payload("s0", 4))
		writeAt(t, fsys, path, make([]byte, end-start), start)
		check(t, fsys, 3)
	})
	t.Run("the header prefix written, rest zeros", func(t *testing.T) {
		fsys, path, start, end := build(t, payload("s0", 4))
		writeAt(t, fsys, path, make([]byte, end-start-10), start+10)
		check(t, fsys, 3)
	})
	t.Run("end of frame from a sector reads as zeros", func(t *testing.T) {
		fsys, path, start, end := build(t, large)
		from := (start/sectorSize + 2) * sectorSize
		writeAt(t, fsys, path, make([]byte, end-from), from)
		check(t, fsys, 3)
	})
	t.Run("a sector in the frame reads as zeros", func(t *testing.T) {
		fsys, path, start, _ := build(t, large)
		writeAt(t, fsys, path, make([]byte, sectorSize), (start/sectorSize+1)*sectorSize)
		check(t, fsys, 3)
	})
	t.Run("zeros follow the last frame", func(t *testing.T) {
		fsys, path, _, end := build(t, payload("s0", 4))
		writeAt(t, fsys, path, make([]byte, 100), end)
		check(t, fsys, 4)
	})
}

// TestOpenFailsWhenItCannotMakeTheLogDurable fails each change and each sync
// that Open makes on a CommitLog with a torn tail. Open must not give a
// CommitLog whose entries a loss of power can take away. The next Open finds
// every whole frame.
func TestOpenFailsWhenItCannotMakeTheLogDurable(t *testing.T) {
	inDir := func(want string) func(string) bool {
		return func(path string) bool { return path == want }
	}
	cases := []struct {
		name  string
		op    string
		match func(string) bool
	}{
		{"the sync of the parent of the directory", opSyncDir, inDir(filepath.Dir(dir))},
		{"the cut of the torn tail", opTruncate, isSegment},
		{"the write of the last frame", opWrite, isSegment},
		{"the sync of the last segment", opSync, isSegment},
		{"the sync of the directory", opSyncDir, inDir(dir)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := vfs.NewMem()
			c := mustOpen(t, mem, Options{})
			appendCommitted(t, mustShard(t, c, "shard_0"), payloads("s0", 1, 3)...)
			mustClose(t, c)
			path := filepath.Join(dir, segments(t, mem)[0])
			writeAt(t, mem, path, make([]byte, 100), fileSize(t, mem, path))

			f := &faults{}
			f.arm(tc.op, tc.match)
			if _, err := Open(hookFS(mem, f.hook), dir, Options{Gate: gate.New(gate.Config{})}); !errors.Is(err, journal.ErrWriteFailed) || !errors.Is(err, errInjected) {
				t.Fatalf("Open = %v, want ErrWriteFailed with errInjected", err)
			}

			c = mustOpen(t, mem, Options{})
			checkCollected(t, collect(t, mustShard(t, c, "shard_0"), 0), 0, payloads("s0", 1, 3))
		})
	}
}

// TestOpenAndCloseDoNotGrowTheLog opens and closes a CommitLog many times.
// Each Open writes the last frame again in place, so the files stay the same.
func TestOpenAndCloseDoNotGrowTheLog(t *testing.T) {
	mem := vfs.NewMem()
	opts := Options{SegmentSize: 128}
	c := mustOpen(t, mem, opts)
	appendCommitted(t, mustShard(t, c, "shard_0"), payloads("s0", 1, 10)...)
	mustClose(t, c)
	read := func() map[string]string {
		names, err := mem.List(dir)
		if err != nil {
			t.Fatal(err)
		}
		files := map[string]string{}
		for _, name := range names {
			data, err := vfs.ReadFile(mem, filepath.Join(dir, name))
			if err != nil {
				t.Fatal(err)
			}
			files[name] = string(data)
		}
		return files
	}
	want := read()
	for range 20 {
		mustClose(t, mustOpen(t, mem, opts))
	}
	if got := read(); !maps.Equal(got, want) {
		t.Errorf("after 20 restarts, the files of the CommitLog are %q, want %q", got, want)
	}
}

// TestOpenDoesNotWriteWhenSegmentHasOnlyHeader verifies that Open skips
// WriteAt when the last segment holds only its header.
func TestOpenDoesNotWriteWhenSegmentHasOnlyHeader(t *testing.T) {
	mem := vfs.NewMem()
	mustClose(t, mustOpen(t, mem, Options{}))
	f := &faults{}
	f.arm(opWrite, isSegment)
	mustClose(t, mustOpen(t, hookFS(mem, f.hook), Options{}))
}

func TestOpenReportsCorruptedData(t *testing.T) {
	build := func(t *testing.T, last []byte) (*vfs.Mem, string, []int64) {
		t.Helper()
		fsys := vfs.NewMem()
		c := mustOpen(t, fsys, Options{})
		s := mustShard(t, c, "shard_0")
		appendCommitted(t, s, payload("s0", 1))
		segs := segments(t, fsys)
		path := filepath.Join(dir, segs[len(segs)-1])
		offs := []int64{fileSize(t, fsys, path)}
		for _, data := range append(payloads("s0", 2, 3), last) {
			appendCommitted(t, s, data)
			offs = append(offs, fileSize(t, fsys, path))
		}
		mustClose(t, c)
		return fsys, path, offs
	}
	wantCorrupted := func(t *testing.T, fsys vfs.FS, what string) {
		t.Helper()
		c, err := Open(fsys, dir, Options{SegmentSize: 1, Executor: backgroundtest.New(t, clock.Real{}), Gate: gate.New(gate.Config{})})
		if !errors.Is(err, journal.ErrDataCorrupted) {
			if err == nil {
				mustClose(t, c)
			}
			t.Fatalf("Open with %s = %v, want ErrDataCorrupted", what, err)
		}
	}

	t.Run("changed byte in a non-last frame", func(t *testing.T) {
		_, path, offs := build(t, payload("s0", 4))
		for off := offs[0]; off < offs[1]; off++ {
			fsys, _, _ := build(t, payload("s0", 4))
			flip(t, fsys, path, off)
			wantCorrupted(t, fsys, "changed byte in earlier frame")
		}
	})
	t.Run("changed byte in the last frame", func(t *testing.T) {
		long := bytes.Repeat([]byte("y"), 3*sectorSize)
		for _, last := range [][]byte{payload("s0", 4), long} {
			_, path, offs := build(t, last)
			for off := offs[2]; off < offs[3]; off += max(1, (offs[3]-offs[2])/40) {
				fsys, _, _ := build(t, last)
				flip(t, fsys, path, off)
				wantCorrupted(t, fsys, "changed byte in last frame")
			}
		}
	})
	t.Run("changed byte in segment header", func(t *testing.T) {
		_, path, _ := build(t, payload("s0", 4))
		for off := range int64(segmentHeaderSize) {
			fsys, _, _ := build(t, payload("s0", 4))
			flip(t, fsys, path, off)
			wantCorrupted(t, fsys, "changed byte in segment header")
		}
	})

	buildSegments := func(t *testing.T) (*vfs.Mem, []string) {
		t.Helper()
		fsys := vfs.NewMem()
		c := mustOpen(t, fsys, Options{SegmentSize: 1})
		s := mustShard(t, c, "shard_0")
		appendCommitted(t, s, payloads("s0", 1, 5)...)
		segs := segments(t, fsys)
		mustClose(t, c)
		return fsys, segs
	}
	t.Run("changed byte in earlier segment", func(t *testing.T) {
		fsys, segs := buildSegments(t)
		p := filepath.Join(dir, segs[0])
		flip(t, fsys, p, fileSize(t, fsys, p)-1)
		wantCorrupted(t, fsys, "changed byte in earlier segment")
	})
	t.Run("torn frame in earlier segment", func(t *testing.T) {
		fsys, segs := buildSegments(t)
		p := filepath.Join(dir, segs[0])
		truncate(t, fsys, p, fileSize(t, fsys, p)-1)
		wantCorrupted(t, fsys, "torn frame in earlier segment")
	})
	t.Run("missing middle segment", func(t *testing.T) {
		fsys, segs := buildSegments(t)
		if err := fsys.Remove(filepath.Join(dir, segs[1])); err != nil {
			t.Fatal(err)
		}
		wantCorrupted(t, fsys, "missing middle segment")
	})
	t.Run("earlier segment frames missing vs next header", func(t *testing.T) {
		fsys, segs := buildSegments(t)
		p := filepath.Join(dir, segs[0])
		seq, _ := parseSegmentName(segs[0])
		data, err := vfs.ReadFile(fsys, p)
		if err != nil {
			t.Fatal(err)
		}
		hdrEnd, _, err := decodeSegmentHeader(data, seq)
		if err != nil {
			t.Fatal(err)
		}
		truncate(t, fsys, p, hdrEnd)
		wantCorrupted(t, fsys, "truncated frames in earlier segment")
	})
	t.Run("missing frames for shard idle in later segment", func(t *testing.T) {
		fsys := vfs.NewMem()
		c := mustOpen(t, fsys, Options{SegmentSize: 1})
		s0 := mustShard(t, c, "shard_0")
		s1 := mustShard(t, c, "shard_1")
		appendCommitted(t, s0, payload("s0", 1))
		appendCommitted(t, s1, payload("s1", 1))
		segs := segments(t, fsys)
		mustClose(t, c)
		// segs[0] holds shard_0#1; segs[1] holds shard_1#1 and records shard_0 committed=1.
		p := filepath.Join(dir, segs[0])
		seq, _ := parseSegmentName(segs[0])
		data, err := vfs.ReadFile(fsys, p)
		if err != nil {
			t.Fatal(err)
		}
		hdrEnd, _, err := decodeSegmentHeader(data, seq)
		if err != nil {
			t.Fatal(err)
		}
		truncate(t, fsys, p, hdrEnd)
		wantCorrupted(t, fsys, "missing frames for shard idle in later segment")
	})
	t.Run("bad shard LSN in last frame", func(t *testing.T) {
		fsys, path, offs := build(t, payload("s0", 4))
		change(t, fsys, path, func(f vfs.File) error {
			frame := make([]byte, offs[3]-offs[2])
			if _, err := f.ReadAt(frame, offs[2]); err != nil {
				return err
			}
			// Payload starts at walformat.FrameHeaderSize: [shard_num uint32][lsn uint64]
			binary.LittleEndian.PutUint64(frame[walformat.FrameHeaderSize+4:], 99)
			walformat.SealFrame(frame, 1)
			_, err := f.WriteAt(frame, offs[2])
			return err
		})
		wantCorrupted(t, fsys, "wrong shard LSN")
	})
}

func TestOpenFormatVersionLockAndDirErrors(t *testing.T) {
	t.Run("format version mismatch", func(t *testing.T) {
		fsys := vfs.NewMem()
		c := mustOpen(t, fsys, Options{})
		s := mustShard(t, c, "shard_0")
		appendCommitted(t, s, payload("s0", 1))
		segs := segments(t, fsys)
		path := filepath.Join(dir, segs[len(segs)-1])
		mustClose(t, c)

		change(t, fsys, path, func(f vfs.File) error {
			data := make([]byte, 128)
			n, _ := f.ReadAt(data, 0)
			data = data[:n]
			extLen := binary.LittleEndian.Uint32(data[24:])
			hdrLen := segmentHeaderSize + int(extLen)
			binary.LittleEndian.PutUint64(data[8:], formatVersion+1)
			binary.LittleEndian.PutUint32(data[28:], walformat.Checksum(data[:28], data[segmentHeaderSize:hdrLen]))
			_, err := f.WriteAt(data[:hdrLen], 0)
			return err
		})
		_, err := Open(fsys, dir, Options{Gate: gate.New(gate.Config{})})
		if err == nil || errors.Is(err, journal.ErrDataCorrupted) || errors.Is(err, journal.ErrWriteFailed) {
			t.Fatalf("Open = %v, want non-corruption non-write error", err)
		}
		if !strings.Contains(err.Error(), "format version") {
			t.Errorf("error %q missing format version", err)
		}
	})

	t.Run("LOCK contention", func(t *testing.T) {
		fsys := vfs.NewMem()
		mustOpen(t, fsys, Options{})
		if c2, err := Open(fsys, dir, Options{Executor: backgroundtest.New(t, clock.Real{}), Gate: gate.New(gate.Config{})}); err == nil {
			mustClose(t, c2)
			t.Fatal("second Open succeeded while locked")
		} else if errors.Is(err, journal.ErrDataCorrupted) || errors.Is(err, journal.ErrWriteFailed) {
			t.Errorf("second Open = %v, want lock error", err)
		}
	})

	t.Run("missing parent or file at dir", func(t *testing.T) {
		fsys := vfs.NewMem()
		if _, err := Open(fsys, "/no/commitlog", Options{Gate: gate.New(gate.Config{})}); err == nil {
			t.Error("Open under missing parent succeeded")
		}
		if err := writeFile(fsys, dir, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(fsys, dir, Options{Gate: gate.New(gate.Config{})}); err == nil {
			t.Error("Open on file path succeeded")
		}
	})
}

func TestWriteFailuresBreakAllShards(t *testing.T) {
	cases := []struct {
		name  string
		opts  Options
		op    string
		match func(string) bool
	}{
		{"frame write", Options{}, opWrite, isSegment},
		{"frame sync", Options{}, opSync, isSegment},
		{"segment create", Options{SegmentSize: 1}, opCreate, isSegment},
		{"segment rename", Options{SegmentSize: 1}, opRename, isSegment},
		{"directory sync", Options{SegmentSize: 1}, opSyncDir, anyPath},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &faults{}
			mem := vfs.NewMem()
			c := mustOpen(t, hookFS(mem, f.hook), tc.opts)
			s0 := mustShard(t, c, "shard_0")
			s1 := mustShard(t, c, "shard_1")
			appendCommitted(t, s0, payload("s0", 1))
			appendCommitted(t, s1, payload("s1", 1))

			f.arm(tc.op, tc.match)
			lsn := mustAppend(t, s0, payload("s0", 2))
			err := s0.WaitCommitted(t.Context(), at(lsn))
			if !errors.Is(err, journal.ErrWriteFailed) || !errors.Is(err, errInjected) {
				t.Fatalf("WaitCommitted after failure = %v, want ErrWriteFailed with errInjected", err)
			}
			// Both shards see the broken state and refuse further appends.
			if _, err := s0.Append(t.Context(), payload("s0", 3)); !errors.Is(err, journal.ErrWriteFailed) {
				t.Errorf("s0.Append after failure = %v, want ErrWriteFailed", err)
			}
			if _, err := s1.Append(t.Context(), payload("s1", 2)); !errors.Is(err, journal.ErrWriteFailed) {
				t.Errorf("s1.Append after failure = %v, want ErrWriteFailed", err)
			}
			if got := s0.CommittedLSN(); got != 1 {
				t.Errorf("s0.CommittedLSN after failure = %d, want 1", got)
			}
			sm := &collector{}
			if err := journaltest.RunTo(t.Context(), s0, sm, 2); !errors.Is(err, journal.ErrWriteFailed) {
				t.Errorf("s0.Run after failure = %v, want ErrWriteFailed", err)
			}
			checkCollected(t, sm.got, 0, payloads("s0", 1, 1))
			if err := c.Close(); !errors.Is(err, journal.ErrWriteFailed) {
				t.Errorf("c.Close after failure = %v, want ErrWriteFailed", err)
			}

			c = mustOpen(t, mem, tc.opts)
			s0 = mustShard(t, c, "shard_0")
			got := collect(t, s0, 0)
			if len(got.entries) < 1 || len(got.entries) > 2 {
				t.Fatalf("after failure s0 has %d entries, want 1 or 2", len(got.entries))
			}
			checkCollected(t, got, 0, payloads("s0", 1, len(got.entries)))
		})
	}
}

func TestReadFailuresAndRunCorruption(t *testing.T) {
	build := func(t *testing.T) (*vfs.Mem, string) {
		mem := vfs.NewMem()
		c := mustOpen(t, mem, Options{})
		s := mustShard(t, c, "shard_0")
		appendCommitted(t, s, payloads("s0", 1, 3)...)
		segs := segments(t, mem)
		path := filepath.Join(dir, segs[len(segs)-1])
		mustClose(t, c)
		return mem, path
	}
	t.Run("Open read error", func(t *testing.T) {
		mem, _ := build(t)
		f := &faults{}
		f.arm(opRead, isSegment)
		if _, err := Open(hookFS(mem, f.hook), dir, Options{Gate: gate.New(gate.Config{})}); !errors.Is(err, journal.ErrDataCorrupted) || !errors.Is(err, errInjected) {
			t.Fatalf("Open = %v, want ErrDataCorrupted with errInjected", err)
		}
	})
	t.Run("Run read error", func(t *testing.T) {
		mem, _ := build(t)
		f := &faults{}
		c := mustOpen(t, hookFS(mem, f.hook), Options{})
		s := mustShard(t, c, "shard_0")
		f.arm(opRead, isSegment)
		if _, err := tryCollect(t, s, 0); !errors.Is(err, journal.ErrDataCorrupted) {
			t.Fatalf("Run = %v, want ErrDataCorrupted", err)
		}
	})
	t.Run("Run detects post-Open corruption", func(t *testing.T) {
		mem, path := build(t)
		c := mustOpen(t, mem, Options{})
		s := mustShard(t, c, "shard_0")
		flip(t, mem, path, fileSize(t, mem, path)-1)
		if _, err := tryCollect(t, s, 0); !errors.Is(err, journal.ErrDataCorrupted) {
			t.Fatalf("Run = %v, want ErrDataCorrupted", err)
		}
	})
}

func TestOpenCleansTmpFilesAndConcurrentAppends(t *testing.T) {
	fsys := vfs.NewMem()
	c := mustOpen(t, fsys, Options{SegmentSize: 128})
	shards := []*ShardLog{
		mustShard(t, c, "meta"),
		mustShard(t, c, "shard_0"),
		mustShard(t, c, "shard_1"),
		mustShard(t, c, "shard_2"),
	}

	const perShard = 25
	w := testworkers.Start(len(shards), func(idx int) error {
		id := shards[idx].shard.ID()
		for i := 1; i <= perShard; i++ {
			res, err := shards[idx].Append(t.Context(), payload(string(id), i))
			if err != nil {
				return err
			}
			var ticket logentry.Ticket
			switch v := res.(type) {
			case logentry.Accepted:
				ticket = v.Ticket
			case logentry.Full:
				return errors.New("Append returned Full; expected Accepted")
			default:
				return fmt.Errorf("Append returned unexpected result %T", res)
			}
			if int(ticket.LSN()) != i {
				return errors.New("unexpected LSN order")
			}
		}
		return shards[idx].WaitCommitted(t.Context(), at(perShard))
	})
	if err := w.Wait(); err != nil {
		t.Fatal(err)
	}
	mustClose(t, c)

	if err := writeFile(fsys, filepath.Join(dir, segmentName(99)+tmpSuffix), []byte("leftover")); err != nil {
		t.Fatal(err)
	}
	if err := writeFile(fsys, filepath.Join(dir, "notes"), []byte("keep")); err != nil {
		t.Fatal(err)
	}

	c = mustOpen(t, fsys, Options{SegmentSize: 128})
	names, err := fsys.List(dir)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(names, segmentName(99)+tmpSuffix) {
		t.Errorf("leftover .tmp segment was not removed: %v", names)
	}
	if !slices.Contains(names, "notes") {
		t.Errorf("non-CommitLog file was removed: %v", names)
	}
	for _, id := range []ids.ShardID{"meta", "shard_0", "shard_1", "shard_2"} {
		s := mustShard(t, c, id)
		checkCollected(t, collect(t, s, 0), 0, payloads(string(id), 1, perShard))
	}
}

func TestMaxGroupAndMaxEntryLimits(t *testing.T) {
	fsys := vfs.NewMem()
	c := mustOpen(t, fsys, Options{
		maxEntry: 8,
		maxGroup: walformat.EntryHeaderSize + 4,
	})
	s := mustShard(t, c, "shard_0")
	if _, err := s.Append(t.Context(), []byte("123456789")); err == nil {
		t.Fatal("Append over maxEntry succeeded")
	}
	appendCommitted(t, s, []byte("abcd"))
	segs := segments(t, fsys)
	if len(segs) == 0 {
		t.Fatal("no segments")
	}
	if got := frameCounts(t, fsys, filepath.Join(dir, segs[len(segs)-1])); !slices.Equal(got, []int{1}) {
		t.Fatalf("frameCounts = %v, want [1]", got)
	}
}

func TestShardCloseDrainsAndRejectsFurtherCalls(t *testing.T) {
	fsys := vfs.NewMem()
	c := mustOpen(t, fsys, Options{})
	s := mustShard(t, c, "shard_0")
	lsn := mustAppend(t, s, payload("s0", 1))
	if err := s.Close(); err != nil {
		t.Fatalf("ShardLog.Close: %v", err)
	}
	if _, err := s.Append(t.Context(), payload("s0", 2)); !errors.Is(err, journal.ErrClosed) {
		t.Errorf("Append after Close = %v, want ErrClosed", err)
	}
	if err := s.WaitCommitted(t.Context(), at(lsn)); !errors.Is(err, journal.ErrClosed) {
		t.Errorf("WaitCommitted after Close = %v, want ErrClosed", err)
	}
	if err := s.Checkpointed(lsn); !errors.Is(err, journal.ErrClosed) {
		t.Errorf("Checkpointed after Close = %v, want ErrClosed", err)
	}
	if err := s.Close(); !errors.Is(err, journal.ErrClosed) {
		t.Errorf("second Close = %v, want ErrClosed", err)
	}
	mustClose(t, c)

	// Reopen and confirm the entry queued before ShardLog.Close was drained.
	c = mustOpen(t, fsys, Options{})
	s = mustShard(t, c, "shard_0")
	if got := s.CommittedLSN(); got != 1 {
		t.Fatalf("CommittedLSN = %d, want 1", got)
	}
}

// unlinkOrderFS is a vfs.FS that records the removes of segments, and the
// removes of files that are still open. The remove of the segment pauseSeq
// closes paused, and waits until release closes.
type unlinkOrderFS struct {
	vfstest.HookFS
	mu               sync.Mutex
	openFiles        map[vfs.File]string
	removedWhileOpen []string
	removedSeqs      []uint64
	pauseSeq         uint64
	paused           chan struct{}
	release          chan struct{}
}

func newUnlinkOrderFS(fsys vfs.FS, paused, release chan struct{}) *unlinkOrderFS {
	u := &unlinkOrderFS{openFiles: map[vfs.File]string{}, paused: paused, release: release}
	u.HookFS = vfstest.HookFS{
		Base: fsys,
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			return u.track(base.Create(name))(name)
		},
		OnOpenReadWrite: func(base vfs.FS, name string) (vfs.File, error) {
			return u.track(base.OpenReadWrite(name))(name)
		},
		OnRename: u.rename,
		OnRemove: u.remove,
	}
	return u
}

// track returns a function that keeps f open at its name until f closes.
func (u *unlinkOrderFS) track(f vfs.File, err error) func(name string) (vfs.File, error) {
	return func(name string) (vfs.File, error) {
		if err != nil {
			return nil, err
		}
		uf := &vfstest.HookFile{Base: f}
		uf.OnClose = func(base vfs.File) error {
			err := base.Close()
			u.mu.Lock()
			delete(u.openFiles, uf)
			u.mu.Unlock()
			return err
		}
		u.mu.Lock()
		u.openFiles[uf] = name
		u.mu.Unlock()
		return uf, nil
	}
}

func (u *unlinkOrderFS) rename(base vfs.FS, oldname, newname string) error {
	if err := base.Rename(oldname, newname); err != nil {
		return err
	}
	u.mu.Lock()
	for uf, p := range u.openFiles {
		if p == oldname {
			u.openFiles[uf] = newname
		}
	}
	u.mu.Unlock()
	return nil
}

func (u *unlinkOrderFS) remove(base vfs.FS, name string) error {
	seq, isSeg := parseSegmentName(filepath.Base(name))
	if isSeg {
		u.mu.Lock()
		shouldPause := u.pauseSeq == seq
		if shouldPause {
			u.pauseSeq = 0
		}
		for _, p := range u.openFiles {
			if p == name {
				u.removedWhileOpen = append(u.removedWhileOpen, name)
				break
			}
		}
		u.mu.Unlock()
		if shouldPause {
			close(u.paused)
			<-u.release
		}
	}
	if err := base.Remove(name); err != nil {
		return err
	}
	if isSeg {
		u.mu.Lock()
		u.removedSeqs = append(u.removedSeqs, seq)
		u.mu.Unlock()
	}
	return nil
}

func TestConcurrentSegmentUnlinksStayInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		paused := make(chan struct{})
		release := make(chan struct{})
		endPause := sync.OnceFunc(func() { close(release) })
		defer endPause()

		ufs := newUnlinkOrderFS(mem, paused, release)

		c := mustOpen(t, ufs, Options{SegmentSize: 1 << 20})
		s0 := mustShard(t, c, "shard_0")
		s1 := mustShard(t, c, "shard_1")

		// Both shards commit entry 1 into segment 2 (segment 1 was dropped as empty).
		appendCommitted(t, s0, payload("s0", 1))
		appendCommitted(t, s1, payload("s1", 1))

		// Cut to segment 3 (empty) and checkpoint s0, leaving [seg2(frames), seg3(empty)].
		if err := c.Cut(); err != nil {
			t.Fatalf("Cut: %v", err)
		}
		if err := s0.Checkpointed(1); err != nil {
			t.Fatalf("s0.Checkpointed(1): %v", err)
		}

		// Pause when segment 2 is about to be unlinked.
		ufs.mu.Lock()
		ufs.pauseSeq = 2
		ufs.mu.Unlock()

		cpErr := make(chan error, 1)
		go func() { cpErr <- s1.Checkpointed(1) }()
		<-paused

		// While s1.Checkpointed(1) is paused before Remove(seg2), append to a new
		// shard so startSegment() rotates and tries to drop empty seg3.
		s2 := mustShard(t, c, "shard_2")
		mustAppend(t, s2, payload("s2", 1))
		synctest.Wait()

		// While seg2 is still on disk, seg3 must NOT have been removed ahead of it.
		names, err := mem.List(dir)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Fatal(err)
		}
		var onDisk []uint64
		for _, n := range names {
			if seq, ok := parseSegmentName(n); ok {
				onDisk = append(onDisk, seq)
			}
		}
		for i := 1; i < len(onDisk); i++ {
			if onDisk[i] != onDisk[i-1]+1 {
				t.Errorf("sequence gap on disk while seg2 unlink paused: %v", onDisk)
				break
			}
		}

		endPause()
		if err := <-cpErr; err != nil {
			t.Fatalf("s1.Checkpointed(1): %v", err)
		}
		if err := s2.WaitCommitted(t.Context(), at(1)); err != nil {
			t.Fatalf("s2.WaitCommitted(1): %v", err)
		}
		mustClose(t, c)

		ufs.mu.Lock()
		removed := slices.Clone(ufs.removedSeqs)
		removedOpen := slices.Clone(ufs.removedWhileOpen)
		ufs.mu.Unlock()
		if len(removedOpen) > 0 {
			t.Errorf("segments unlinked while writable handle still open: %v", removedOpen)
		}
		if !slices.IsSorted(removed) {
			t.Errorf("segments unlinked out of sequence order: %v", removed)
		}

		// Verify clean recovery after restart.
		c = mustOpen(t, mem, Options{SegmentSize: 1 << 20})
		for _, id := range []ids.ShardID{"shard_0", "shard_1", "shard_2"} {
			if got := mustShard(t, c, id).CommittedLSN(); got != 1 {
				t.Errorf("reopened %s CommittedLSN = %d, want 1", id, got)
			}
		}
	})
}

func TestScanShard(t *testing.T) {
	t.Run("archived segments across checkpoints", func(t *testing.T) {
		liveFS := vfs.NewMem()
		archiveFS := vfs.NewMem()
		const liveDir, archiveDir = "/live", "/archive"
		if err := liveFS.Mkdir(liveDir); err != nil {
			t.Fatal(err)
		}
		if err := archiveFS.Mkdir(archiveDir); err != nil {
			t.Fatal(err)
		}

		c, err := Open(liveFS, liveDir, Options{SegmentSize: 80, Executor: backgroundtest.New(t, clock.Real{}), Gate: gate.New(gate.Config{})})
		if err != nil {
			t.Fatal(err)
		}
		s := mustShard(t, c, "shard_0")
		var want [][]byte
		for i := 1; i <= 6; i++ {
			p := payload("shard_0", i)
			want = append(want, p)
			appendCommitted(t, s, p)
		}
		// Copy all pre-checkpoint segments before Checkpointed deletes older ones.
		copySegs := func() {
			names, err := liveFS.List(liveDir)
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range names {
				if _, ok := parseSegmentName(name); !ok {
					continue
				}
				data, err := vfs.ReadFile(liveFS, liveDir+"/"+name)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := archiveFS.Stat(archiveDir + "/" + name); err == nil {
					continue
				}
				f, err := archiveFS.Create(archiveDir + "/" + name)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.WriteAt(data, 0); err != nil {
					t.Fatal(err)
				}
				if err := f.Close(); err != nil {
					t.Fatal(err)
				}
			}
		}
		copySegs()
		if err := s.Checkpointed(4); err != nil {
			t.Fatalf("Checkpointed(4): %v", err)
		}
		for i := 7; i <= 10; i++ {
			p := payload("shard_0", i)
			want = append(want, p)
			appendCommitted(t, s, p)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("ShardLog.Close: %v", err)
		}
		mustClose(t, c)
		copySegs()

		// Opening the archived segments records checkpointed=4 in the later
		// segment headers, yet ScanShard replays from LSN 1.
		archived, err := Open(archiveFS, archiveDir, Options{Executor: backgroundtest.New(t, clock.Real{}), Gate: gate.New(gate.Config{})})
		if err != nil {
			t.Fatal(err)
		}
		defer mustClose(t, archived)

		col := &collector{}
		if err := archived.ScanShard(t.Context(), "shard_0", func(lsn logentry.LSN, data []byte) error {
			return col.Apply(logentry.NewTicket(0, lsn), data)
		}); err != nil {
			t.Fatalf("ScanShard: %v", err)
		}
		checkCollected(t, col.got, 0, want)

		// Opening only the live directory (whose LSN 1..4 segments were deleted)
		// fails ScanShard with ErrDataCorrupted.
		live, err := Open(liveFS, liveDir, Options{Executor: backgroundtest.New(t, clock.Real{}), Gate: gate.New(gate.Config{})})
		if err != nil {
			t.Fatal(err)
		}
		defer mustClose(t, live)
		if err := live.ScanShard(t.Context(), "shard_0", func(logentry.LSN, []byte) error { return nil }); !errors.Is(err, journal.ErrDataCorrupted) {
			t.Fatalf("ScanShard with deleted segments = %v, want ErrDataCorrupted", err)
		}
	})
}

func TestScanFramesPreservesMultiShardFrameOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gates := newSyncGates(1)
		c := mustOpen(t, hookFS(vfs.NewMem(), gates.hook), Options{})
		gates.freeAtEnd(t)
		sMeta := mustShard(t, c, "meta")
		s0 := mustShard(t, c, "shard_0")
		s1 := mustShard(t, c, "shard_1")

		appendCommitted(t, sMeta, payload("meta", 1))
		appendCommitted(t, s0, payload("shard_0", 1))
		appendCommitted(t, s1, payload("shard_1", 1))

		gates.arm()
		mustAppend(t, sMeta, payload("meta", 2))
		<-gates.entered[0]

		mustAppend(t, s0, payload("shard_0", 2))
		mustAppend(t, s1, payload("shard_1", 2))
		gates.free(0)

		if err := s0.WaitCommitted(t.Context(), at(2)); err != nil {
			t.Fatal(err)
		}
		if err := s1.WaitCommitted(t.Context(), at(2)); err != nil {
			t.Fatal(err)
		}

		var frames [][]FrameEntry
		if err := c.ScanFrames(t.Context(), func(frame []FrameEntry) error {
			frames = append(frames, frame)
			return nil
		}); err != nil {
			t.Fatalf("ScanFrames: %v", err)
		}
		mustClose(t, c)

		// Expect 3 single-entry pre-reg frames, 1 meta#2 frame, and 1 grouped frame with shard_0#2 + shard_1#2.
		if len(frames) != 5 {
			t.Fatalf("got %d frames, want 5: %+v", len(frames), frames)
		}
		last := frames[4]
		if len(last) != 2 || last[0].ShardID != "shard_0" || last[0].LSN != 2 || last[1].ShardID != "shard_1" || last[1].LSN != 2 {
			t.Fatalf("last grouped frame = %+v, want [shard_0#2 shard_1#2]", last)
		}
	})
}

// The Close of the CommitLog ends the leadership of each open ShardLog: the
// channel of LeaderState closes, and the handle no longer leads.
func TestCloseOfTheCommitLogEndsTheLeadershipOfItsShards(t *testing.T) {
	c := mustOpen(t, vfs.NewMem(), Options{})
	s := mustShard(t, c, "shard_0")
	st, changed := s.LeaderState()
	if !st.Leading || !st.Ready {
		t.Fatalf("LeaderState of an open handle = %+v, want a ready leader", st)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("CommitLog.Close: %v", err)
	}
	select {
	case <-changed:
	default:
		t.Fatal("the channel of LeaderState is open after the Close of the CommitLog")
	}
	if st, _ := s.LeaderState(); st.Leading || st.Ready {
		t.Errorf("LeaderState after the Close of the CommitLog = %+v, want a handle that does not lead", st)
	}
	if err := s.Close(); err != nil && !errors.Is(err, journal.ErrClosed) {
		t.Errorf("ShardLog.Close after the Close of the CommitLog: %v", err)
	}
}

func TestWALReclaimAfterRotationBeforeUnlink(t *testing.T) {
	f := &faults{}
	mem := vfs.NewMem()
	opts := Options{SegmentSize: 1}
	c := mustOpen(t, hookFS(mem, f.hook), opts)
	s := mustShard(t, c, "shard_0")
	appendCommitted(t, s, payload("s0", 1))
	// Cut before checkpointing, then fail the unlink of the sealed segment.
	if err := c.Cut(); err != nil {
		t.Fatalf("Cut: %v", err)
	}
	f.arm(opRemove, isSegment)
	if err := s.Checkpointed(1); err == nil {
		t.Fatal("Checkpointed(1) succeeded despite injected unlink failure")
	}
	if got := len(segments(t, mem)); got < 2 {
		t.Fatalf("expected >= 2 segments after interrupted unlink, got %v", segments(t, mem))
	}
	_ = c.Close()

	// Restart with zero new writes and call Checkpointed(1) to reclaim the sealed segment.
	c = mustOpen(t, mem, opts)
	s = mustShard(t, c, "shard_0")
	if err := s.Checkpointed(1); err != nil {
		t.Fatalf("Checkpointed(1) after restart: %v", err)
	}
	if got := len(segments(t, mem)); got != 1 {
		t.Fatalf("expected 1 segment after CheckpointNoop reclaim, got %v", segments(t, mem))
	}
	mustClose(t, c)
}

func TestRetainUntilShippedMarkShippedAndUnshippedBytes(t *testing.T) {
	mem := vfs.NewMem()
	opts := Options{SegmentSize: 1, RetainUntilShipped: true}
	c := mustOpen(t, mem, opts)
	s0 := mustShard(t, c, "shard_0")
	s1 := mustShard(t, c, "shard_1")

	appendCommitted(t, s0, payload("s0", 1))
	appendCommitted(t, s1, payload("s1", 1))
	appendCommitted(t, s0, payload("s0", 2))
	if got := c.UnshippedBytes(); got <= 0 {
		t.Fatalf("UnshippedBytes before MarkShipped = %d, want > 0", got)
	}
	if err := c.Cut(); err != nil {
		t.Fatalf("Cut: %v", err)
	}
	if err := s0.Checkpointed(2); err != nil {
		t.Fatalf("s0.Checkpointed(2): %v", err)
	}
	if err := s1.Checkpointed(1); err != nil {
		t.Fatalf("s1.Checkpointed(1): %v", err)
	}
	// Checkpointed past every entry, yet RetainUntilShipped keeps all segments.
	segsBefore := segments(t, mem)
	if len(segsBefore) < 3 {
		t.Fatalf("segments retained by RetainUntilShipped = %v, want >= 3", segsBefore)
	}
	if got := c.PendingBytes(); got != 0 {
		t.Fatalf("PendingBytes after checkpoints = %d, want 0", got)
	}
	if got := c.UnshippedBytes(); got <= 0 {
		t.Fatalf("UnshippedBytes while retained = %d, want > 0", got)
	}

	// Reopening retains segments because shipped watermarks are not persisted.
	mustClose(t, c)
	c = mustOpen(t, mem, opts)
	s0 = mustShard(t, c, "shard_0")
	s1 = mustShard(t, c, "shard_1")
	if got := segments(t, mem); !slices.Equal(got, segsBefore) {
		t.Fatalf("segments after reopen = %v, want %v", got, segsBefore)
	}
	if got := c.UnshippedBytes(); got <= 0 {
		t.Fatalf("UnshippedBytes after reopen = %d, want > 0", got)
	}
	// Re-report durable checkpoints after restart (matching node startup sync)
	// because headers created before Checkpointed carry only the lower bound.
	if err := s0.Checkpointed(2); err != nil {
		t.Fatalf("s0.Checkpointed(2) after reopen: %v", err)
	}
	if err := s1.Checkpointed(1); err != nil {
		t.Fatalf("s1.Checkpointed(1) after reopen: %v", err)
	}

	// Error paths on MarkShipped.
	if err := c.MarkShipped("", 1); err == nil {
		t.Fatal("MarkShipped with empty shard ID succeeded")
	}
	if err := c.MarkShipped("unknown", 1); err == nil {
		t.Fatal("MarkShipped on unknown shard with LSN > 0 succeeded")
	}
	if err := c.MarkShipped("shard_0", 3); err == nil {
		t.Fatal("MarkShipped past committed succeeded")
	}

	// Marking only s0 shipped keeps segments holding s1#1.
	if err := c.MarkShipped("shard_0", 2); err != nil {
		t.Fatalf("MarkShipped(s0, 2): %v", err)
	}
	if got := len(segments(t, mem)); got < 2 {
		t.Fatalf("segments with s1#1 still unshipped = %v, want >= 2", segments(t, mem))
	}
	if err := c.MarkShipped("shard_1", 1); err != nil {
		t.Fatalf("MarkShipped(s1, 1): %v", err)
	}
	if got := len(segments(t, mem)); got != 1 {
		t.Fatalf("segments after all shards shipped = %v, want 1", segments(t, mem))
	}
	if got := c.UnshippedBytes(); got != 0 {
		t.Fatalf("UnshippedBytes after all shipped = %d, want 0", got)
	}

	// Cut before checkpointing while retained, then verify MarkShipped unlinks
	// the sealed segments without rotating and recovery preserves checkpointed=3
	// via the oldest surviving segment header's committed LSN.
	appendCommitted(t, s0, payload("s0", 3))
	appendCommitted(t, s1, payload("s1", 2))
	if err := c.Cut(); err != nil {
		t.Fatalf("Cut: %v", err)
	}
	if err := s1.Checkpointed(2); err != nil {
		t.Fatalf("s1.Checkpointed(2): %v", err)
	}
	if err := s0.Checkpointed(3); err != nil {
		t.Fatalf("s0.Checkpointed(3): %v", err)
	}
	if err := c.MarkShipped("shard_1", 2); err != nil {
		t.Fatalf("MarkShipped(s1, 2): %v", err)
	}
	if err := c.MarkShipped("shard_0", 3); err != nil {
		t.Fatalf("MarkShipped(s0, 3): %v", err)
	}
	if got := len(segments(t, mem)); got != 1 {
		t.Fatalf("segments after unblocking reclaim = %v, want 1", segments(t, mem))
	}
	mustClose(t, c)
	c = mustOpen(t, mem, opts)
	defer mustClose(t, c)
	if got := c.PendingBytes(); got != 0 {
		t.Fatalf("PendingBytes after reopen = %d, want 0", got)
	}
	s0 = mustShard(t, c, "shard_0")
	if _, err := tryCollect(t, s0, 2); !errors.Is(err, journal.ErrDataCorrupted) {
		t.Fatalf("s0 Run from 2 (< recovered checkpoint 3) = %v, want ErrDataCorrupted", err)
	}
}

func TestSetCloneFloorRollingAndAge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		c := mustOpen(t, mem, Options{SegmentSize: 1})
		s0 := mustShard(t, c, "shard_0")
		s1 := mustShard(t, c, "shard_1")

		if age := c.OldestPinnedCloneSegmentAge(); age.IsSome() {
			t.Fatalf("OldestPinnedCloneSegmentAge when unpinned = %v, want None", age)
		}
		if err := c.SetCloneFloor("", opt.Some(logentry.LSN(1))); err == nil {
			t.Fatal("SetCloneFloor with empty shard ID succeeded")
		}
		if err := c.SetCloneFloor("shard_0", opt.Some(logentry.LSN(0))); err == nil {
			t.Fatal("SetCloneFloor with LSN 0 succeeded")
		}

		appendCommitted(t, s0, payload("s0", 1))
		appendCommitted(t, s0, payload("s0", 2))
		appendCommitted(t, s0, payload("s0", 3))
		appendCommitted(t, s1, payload("s1", 1))

		// Pin only shard_0 from LSN 2 onward; shard_1#1's closed segment is free to reclaim.
		if err := c.SetCloneFloor("shard_0", opt.Some(logentry.LSN(2))); err != nil {
			t.Fatalf("SetCloneFloor(s0, 2): %v", err)
		}
		// Lower floor value must not move floor backward.
		if err := c.SetCloneFloor("shard_0", opt.Some(logentry.LSN(1))); err != nil {
			t.Fatalf("SetCloneFloor(s0, 1): %v", err)
		}
		if err := c.Cut(); err != nil {
			t.Fatalf("Cut: %v", err)
		}
		if err := s0.Checkpointed(3); err != nil {
			t.Fatalf("s0.Checkpointed(3): %v", err)
		}
		if err := s1.Checkpointed(1); err != nil {
			t.Fatalf("s1.Checkpointed(1): %v", err)
		}
		// s0#1 is reclaimed (< floor 2); s0#2 and s0#3 stay pinned (>= floor 2).
		if err := c.ScanShardRange(t.Context(), "shard_0", 0, 3, func(logentry.LSN, []byte) error { return nil }); err == nil {
			t.Fatal("ScanShardRange(s0, 0, 3) succeeded after s0#1 was reclaimed")
		} else if gap, ok := errors.AsType[*journal.ErrRangeReclaimed](err); !ok || gap.Requested != 1 || gap.Available != 2 {
			t.Fatalf("ScanShardRange(s0, 0, 3) err = %v, want ErrRangeReclaimed{1,2}", err)
		}
		var got []logentry.LSN
		if err := c.ScanShardRange(t.Context(), "shard_0", 1, 3, func(lsn logentry.LSN, _ []byte) error {
			got = append(got, lsn)
			return nil
		}); err != nil || !slices.Equal(got, []logentry.LSN{2, 3}) {
			t.Fatalf("ScanShardRange(s0, 1, 3) = (%v, %v), want [2 3]", got, err)
		}

		// Monotonic age grows with virtual monotonic time while pinned.
		<-clock.NewElapsedTimer(5 * time.Second).C()
		ageOpt := c.OldestPinnedCloneSegmentAge()
		age, ok := ageOpt.Get()
		if !ok || age < 5*time.Second {
			t.Fatalf("OldestPinnedCloneSegmentAge = %v, want Some(>=5s)", ageOpt)
		}

		// Roll forward to LSN 3: s0#2 is reclaimed, s0#3 stays.
		if err := c.SetCloneFloor("shard_0", opt.Some(logentry.LSN(3))); err != nil {
			t.Fatalf("SetCloneFloor(s0, 3): %v", err)
		}
		if err := c.ScanShardRange(t.Context(), "shard_0", 1, 3, func(logentry.LSN, []byte) error { return nil }); err == nil {
			t.Fatal("ScanShardRange(s0, 1, 3) succeeded after s0#2 was reclaimed")
		} else if gap, ok := errors.AsType[*journal.ErrRangeReclaimed](err); !ok || gap.Requested != 2 || gap.Available != 3 {
			t.Fatalf("ScanShardRange(s0, 1, 3) err = %v, want ErrRangeReclaimed{2,3}", err)
		}

		// Release clone floor: remaining closed segments reclaim immediately.
		if err := c.SetCloneFloor("shard_0", opt.None[logentry.LSN]()); err != nil {
			t.Fatalf("SetCloneFloor(s0, None): %v", err)
		}
		if age := c.OldestPinnedCloneSegmentAge(); age.IsSome() {
			t.Fatalf("OldestPinnedCloneSegmentAge after release = %v, want None", age)
		}
		if got := len(segments(t, mem)); got != 1 {
			t.Fatalf("segments after clone floor release = %v, want 1", segments(t, mem))
		}
		mustClose(t, c)
		c = mustOpen(t, mem, Options{SegmentSize: 1})
		defer mustClose(t, c)
		if got := c.PendingBytes(); got != 0 {
			t.Fatalf("PendingBytes after clone release reopen = %d, want 0", got)
		}
		s0 = mustShard(t, c, "shard_0")
		if _, err := tryCollect(t, s0, 2); !errors.Is(err, journal.ErrDataCorrupted) {
			t.Fatalf("s0 Run from 2 (< recovered checkpoint 3) after clone release = %v, want ErrDataCorrupted", err)
		}
	})
}

func TestOldestSegmentAgeExcludesEmptyAndMeasuresFirstFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		c := mustOpen(t, mem, Options{SegmentSize: 1})
		s0 := mustShard(t, c, "shard_0")

		// Empty active segment is excluded even after 2h idle.
		if age := c.OldestSegmentAge(); age.IsSome() {
			t.Fatalf("empty segment OldestSegmentAge = %v, want None", age)
		}
		<-clock.NewElapsedTimer(2 * time.Hour).C()
		if age := c.OldestSegmentAge(); age.IsSome() {
			t.Fatalf("empty segment OldestSegmentAge after 2h = %v, want None", age)
		}

		// Writing the first frame starts the age clock at the frame's timestamp.
		appendCommitted(t, s0, payload("s0", 1))
		ageOpt := c.OldestSegmentAge()
		if age, ok := ageOpt.Get(); !ok || age >= time.Minute {
			t.Fatalf("OldestSegmentAge right after first frame = %v, want Some(<1m)", ageOpt)
		}

		// Aging the framed segment past 1h reports >= 1h.
		<-clock.NewElapsedTimer(time.Hour + time.Minute).C()
		ageOpt = c.OldestSegmentAge()
		if age, ok := ageOpt.Get(); !ok || age < time.Hour {
			t.Fatalf("OldestSegmentAge after 1h1m with frames = %v, want Some(>=1h)", ageOpt)
		}

		// Cut after writing a second frame so the first frame sits in a
		// closed segment; pinned age starts from its first frame, not creation.
		if err := c.SetCloneFloor("shard_0", opt.Some(logentry.LSN(1))); err != nil {
			t.Fatalf("SetCloneFloor: %v", err)
		}
		appendCommitted(t, s0, payload("s0", 2))
		if err := c.Cut(); err != nil {
			t.Fatalf("Cut: %v", err)
		}
		if err := s0.Checkpointed(2); err != nil {
			t.Fatalf("Checkpointed: %v", err)
		}
		pinnedOpt := c.OldestPinnedCloneSegmentAge()
		if age, ok := pinnedOpt.Get(); !ok || age < time.Hour {
			t.Fatalf("OldestPinnedCloneSegmentAge = %v, want Some(>=1h)", pinnedOpt)
		}
		mustClose(t, c)

		// Reopening a WAL with framed segments seeds firstFrameAt at open time.
		c2 := mustOpen(t, mem, Options{SegmentSize: 1})
		reopenOpt := c2.OldestSegmentAge()
		if age, ok := reopenOpt.Get(); !ok || age >= time.Minute {
			t.Fatalf("OldestSegmentAge right after reopen with frames = %v, want Some(<1m)", reopenOpt)
		}
		<-clock.NewElapsedTimer(time.Hour + time.Second).C()
		reopenOpt = c2.OldestSegmentAge()
		if age, ok := reopenOpt.Get(); !ok || age < time.Hour {
			t.Fatalf("OldestSegmentAge 1h1s after reopen with frames = %v, want Some(>=1h)", reopenOpt)
		}
		mustClose(t, c2)
	})
}

func TestScanShardRangeAndGapError(t *testing.T) {
	mem := vfs.NewMem()
	c := mustOpen(t, mem, Options{SegmentSize: 1})
	s0 := mustShard(t, c, "shard_0")
	appendCommitted(t, s0, payloads("s0", 1, 5)...)

	var got []string
	err := c.ScanShardRange(t.Context(), "shard_0", 1, 4, func(lsn logentry.LSN, data []byte) error {
		got = append(got, string(data))
		return nil
	})
	if err != nil {
		t.Fatalf("ScanShardRange(1, 4): %v", err)
	}
	want := []string{"s0 entry 2", "s0 entry 3", "s0 entry 4"}
	if !slices.Equal(got, want) {
		t.Fatalf("ScanShardRange(1, 4) = %q, want %q", got, want)
	}

	// Empty and invalid range arguments.
	if err := c.ScanShardRange(t.Context(), "shard_0", 3, 3, func(logentry.LSN, []byte) error {
		return errors.New("unexpected call")
	}); err != nil {
		t.Fatalf("ScanShardRange(3, 3): %v", err)
	}
	if err := c.ScanShardRange(t.Context(), "shard_0", 4, 2, func(logentry.LSN, []byte) error { return nil }); err == nil {
		t.Fatal("ScanShardRange(4, 2) succeeded")
	}
	if err := c.ScanShardRange(t.Context(), "shard_0", 0, 6, func(logentry.LSN, []byte) error { return nil }); err == nil {
		t.Fatal("ScanShardRange(0, 6) succeeded past committed")
	}
	if err := c.ScanShardRange(t.Context(), "unknown", 0, 0, func(logentry.LSN, []byte) error { return nil }); err != nil {
		t.Fatalf("ScanShardRange(unknown, 0, 0): %v", err)
	}
	if err := c.ScanShardRange(t.Context(), "unknown", 0, 1, func(logentry.LSN, []byte) error { return nil }); err == nil {
		t.Fatal("ScanShardRange(unknown, 0, 1) succeeded")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.ScanShardRange(ctx, "shard_0", 0, 1, func(logentry.LSN, []byte) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("ScanShardRange canceled err = %v, want context.Canceled", err)
	}
	stopErr := errors.New("stop")
	if err := c.ScanShardRange(t.Context(), "shard_0", 0, 5, func(logentry.LSN, []byte) error { return stopErr }); !errors.Is(err, stopErr) {
		t.Fatalf("ScanShardRange callback err = %v, want stop", err)
	}

	// Reclaim entries 1..3 so requesting (1, 5] returns ErrRangeReclaimed with
	// Available=4 even though segments for 4..5 remain.
	if err := s0.Checkpointed(3); err != nil {
		t.Fatalf("s0.Checkpointed(3): %v", err)
	}
	if err := c.ScanShardRange(t.Context(), "shard_0", 1, 5, func(logentry.LSN, []byte) error { return nil }); err == nil {
		t.Fatal("ScanShardRange(1, 5) succeeded across reclaimed gap")
	} else if gap, ok := errors.AsType[*journal.ErrRangeReclaimed](err); !ok || gap.Requested != 2 || gap.Available != 4 {
		t.Fatalf("ScanShardRange(1, 5) err = %v, want ErrRangeReclaimed{2,4}", err)
	}

	// Existing ScanShard still reports ErrDataCorrupted from LSN 1.
	if err := c.ScanShard(t.Context(), "shard_0", func(logentry.LSN, []byte) error { return nil }); !errors.Is(err, journal.ErrDataCorrupted) {
		t.Fatalf("ScanShard after checkpoint err = %v, want ErrDataCorrupted", err)
	}

	// Corrupting a frame payload in the surviving segment causes CRC failure.
	segs := segments(t, mem)
	segPath := filepath.Join(dir, segs[0])
	flip(t, mem, segPath, fileSize(t, mem, segPath)-1)
	if err := c.ScanShardRange(t.Context(), "shard_0", 3, 4, func(logentry.LSN, []byte) error { return nil }); !errors.Is(err, journal.ErrDataCorrupted) {
		t.Fatalf("ScanShardRange on corrupted frame err = %v, want ErrDataCorrupted", err)
	}
}

func TestScanShardRangeConcurrentReclaimReturnsGapError(t *testing.T) {
	mem := vfs.NewMem()
	headerEntered := make(chan struct{})
	headerRelease := make(chan struct{})
	releaseHeader := sync.OnceFunc(func() { close(headerRelease) })
	defer releaseHeader()

	var armMu sync.Mutex
	pauseHeaderPath := ""
	fsys := &vfstest.HookFS{
		Base: mem,
		OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.Open(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookFile{
				Base: f,
				OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
					armMu.Lock()
					hold := pauseHeaderPath != "" && name == pauseHeaderPath && len(p) == walformat.FrameHeaderSize
					if hold {
						pauseHeaderPath = ""
					}
					armMu.Unlock()
					if hold {
						close(headerEntered)
						<-headerRelease
					}
					return base.ReadAt(p, off)
				},
			}, nil
		},
	}

	c := mustOpen(t, fsys, Options{SegmentSize: 1 << 20})
	s0 := mustShard(t, c, "shard_0")
	s1 := mustShard(t, c, "shard_1")
	appendCommitted(t, s0, payload("s0", 1))
	appendCommitted(t, s1, payload("s1", 1))
	if err := c.Cut(); err != nil {
		t.Fatal(err)
	}
	if err := s0.Checkpointed(1); err != nil {
		t.Fatal(err)
	}
	if err := s1.Checkpointed(1); err != nil {
		t.Fatal(err)
	}
	appendCommitted(t, s0, payload("s0", 2))
	appendCommitted(t, s1, payload("s1", 2))
	targetSeg := filepath.Join(dir, segments(t, mem)[0])
	if err := c.SetCloneFloor("shard_0", opt.Some(logentry.LSN(2))); err != nil {
		t.Fatal(err)
	}
	if err := c.Cut(); err != nil {
		t.Fatal(err)
	}
	if err := s0.Checkpointed(2); err != nil {
		t.Fatal(err)
	}
	if err := s1.Checkpointed(2); err != nil {
		t.Fatal(err)
	}
	armMu.Lock()
	pauseHeaderPath = targetSeg
	armMu.Unlock()

	startReclaim := make(chan struct{})
	var scanErr error
	w := testworkers.Start(3, func(idx int) error {
		switch idx {
		case 0:
			scanErr = c.ScanShardRange(t.Context(), "shard_0", 1, 2, func(logentry.LSN, []byte) error { return nil })
			return nil
		case 1:
			<-headerEntered
			close(startReclaim)
			return c.SetCloneFloor("shard_0", opt.None[logentry.LSN]())
		default:
			<-startReclaim
			for !c.index.WriterPending() {
				runtime.Gosched()
			}
			releaseHeader()
			return nil
		}
	})
	if err := w.Wait(); err != nil {
		t.Fatalf("concurrent reclaim during ScanShardRange failed: %v", err)
	}
	if gap, ok := errors.AsType[*journal.ErrRangeReclaimed](scanErr); !ok || gap.Requested != 2 || gap.Available != 3 {
		t.Fatalf("ScanShardRange err = %v, want ErrRangeReclaimed{2,3}", scanErr)
	}
}

func TestSeedAndReopenMonotonicLSNs(t *testing.T) {
	mem := vfs.NewMem()
	if err := Seed(mem, dir, []SeedShard{{ShardID: "", AppliedLSN: 1}}); err == nil {
		t.Fatal("Seed with empty shard ID succeeded")
	}
	if err := Seed(mem, dir, []SeedShard{{ShardID: "s1", AppliedLSN: 1}, {ShardID: "s1", AppliedLSN: 2}}); err == nil {
		t.Fatal("Seed with duplicate shard ID succeeded")
	}

	input := []SeedShard{
		{ShardID: "shard_2", AppliedLSN: 25},
		{ShardID: "meta", AppliedLSN: 10},
		{ShardID: "global", AppliedLSN: 0},
	}
	if err := Seed(mem, dir, input); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	// Reject seeding a directory that already contains a .wal file.
	if err := Seed(mem, dir, input); err == nil {
		t.Fatal("Seed succeeded on directory with existing .wal file")
	}

	segPath := filepath.Join(dir, "00000000000000000001.wal")
	data, err := vfs.ReadFile(mem, segPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", segPath, err)
	}
	_, recs, err := decodeSegmentHeader(data, 1)
	if err != nil {
		t.Fatalf("decodeSegmentHeader: %v", err)
	}
	wantIDs := []ids.ShardID{"global", "meta", "shard_2"}
	wantLSNs := []logentry.LSN{0, 10, 25}
	if len(recs) != len(wantIDs) {
		t.Fatalf("seeded records = %+v, want %d records", recs, len(wantIDs))
	}
	for i, r := range recs {
		if r.shardID != wantIDs[i] || r.committed != wantLSNs[i] || r.checkpointed != wantLSNs[i] {
			t.Fatalf("record %d = %+v, want id=%q committed=checkpointed=%d", i, r, wantIDs[i], wantLSNs[i])
		}
	}

	c := mustOpen(t, mem, Options{SegmentSize: 1})
	meta := mustShard(t, c, "meta")
	s2 := mustShard(t, c, "shard_2")
	global := mustShard(t, c, "global")
	if meta.CommittedLSN() != 10 || s2.CommittedLSN() != 25 || global.CommittedLSN() != 0 {
		t.Fatalf("reopened committed LSNs = (meta:%d s2:%d global:%d), want (10 25 0)", meta.CommittedLSN(), s2.CommittedLSN(), global.CommittedLSN())
	}
	if err := c.ScanShardRange(t.Context(), "meta", 9, 10, func(logentry.LSN, []byte) error { return nil }); err == nil {
		t.Fatal("ScanShardRange(meta, 9, 10) succeeded on seeded empty WAL")
	} else if gap, ok := errors.AsType[*journal.ErrRangeReclaimed](err); !ok || gap.Requested != 10 || gap.Available != 11 {
		t.Fatalf("ScanShardRange(meta, 9, 10) err = %v, want ErrRangeReclaimed{10,11}", err)
	}

	// Next appends continue strictly monotonically from AppliedLSN+1.
	metaLSN := mustAppend(t, meta, payload("meta", 11))
	s2LSN := mustAppend(t, s2, payload("s2", 26))
	globalLSN := mustAppend(t, global, payload("global", 1))
	if metaLSN != 11 || s2LSN != 26 || globalLSN != 1 {
		t.Fatalf("post-seed LSNs = (meta:%d s2:%d global:%d), want (11 26 1)", metaLSN, s2LSN, globalLSN)
	}
	for _, pair := range []struct {
		s   *ShardLog
		lsn logentry.LSN
	}{{meta, metaLSN}, {s2, s2LSN}, {global, globalLSN}} {
		if err := pair.s.WaitCommitted(t.Context(), at(pair.lsn)); err != nil {
			t.Fatal(err)
		}
	}
	mustClose(t, c)

	// Reopen again and confirm monotonic LSNs and ScanShardRange survive.
	c = mustOpen(t, mem, Options{SegmentSize: 1})
	meta = mustShard(t, c, "meta")
	if meta.CommittedLSN() != 11 {
		t.Fatalf("second reopen meta CommittedLSN = %d, want 11", meta.CommittedLSN())
	}
	var got []string
	if err := c.ScanShardRange(t.Context(), "meta", 10, 11, func(lsn logentry.LSN, data []byte) error {
		if lsn != 11 {
			t.Errorf("unexpected lsn %d", lsn)
		}
		got = append(got, string(data))
		return nil
	}); err != nil || !slices.Equal(got, []string{string(payload("meta", 11))}) {
		t.Fatalf("ScanShardRange(meta, 10, 11) = (%q, %v), want [%q]", got, err, payload("meta", 11))
	}
	mustClose(t, c)
}

func writeRawSegment(t *testing.T, fsys vfs.FS, seq uint64, recs []shardRecord, frames [][]byte) int64 {
	t.Helper()
	path := segmentPath(dir, logstate.SegmentSeq(seq))
	header := encodeSegmentHeader(seq, recs)
	f, err := fsys.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	off := int64(len(header))
	if _, err := f.WriteAt(header, 0); err != nil {
		t.Fatalf("write header %s: %v", path, err)
	}
	var frameBytes int64
	for _, fr := range frames {
		if _, err := f.WriteAt(fr, off); err != nil {
			t.Fatalf("write frame %s: %v", path, err)
		}
		off += int64(len(fr))
		frameBytes += int64(len(fr))
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("sync %s: %v", path, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
	return frameBytes
}

func sealOneEntryFrame(shardNum logstate.ShardNum, lsn logentry.LSN, data []byte) []byte {
	buf := make([]byte, walformat.FrameHeaderSize, walformat.FrameHeaderSize+walformat.EntryHeaderSize+len(data))
	buf = walformat.AppendEntry(buf, shardNum, lsn, data)
	walformat.SealFrame(buf, 1)
	return buf
}

func TestOpenCompatibleWithPreCutFirstHeadersAndValidatesRaw(t *testing.T) {
	t.Run("last_header_above_oldest_committed", func(t *testing.T) {
		mem := vfs.NewMem()
		if err := mem.Mkdir(dir); err != nil {
			t.Fatal(err)
		}
		seg1Frames := writeRawSegment(t, mem, 1,
			[]shardRecord{{shardNum: 1, shardID: "shard_0", committed: 1, checkpointed: 0}},
			[][]byte{
				sealOneEntryFrame(1, 2, payload("s0", 2)),
				sealOneEntryFrame(1, 3, payload("s0", 3)),
			},
		)
		seg2Frames := writeRawSegment(t, mem, 2,
			[]shardRecord{
				{shardNum: 1, shardID: "shard_0", committed: 3, checkpointed: 2},
				{shardNum: 2, shardID: "shard_1", committed: 0, checkpointed: 0},
			},
			[][]byte{sealOneEntryFrame(1, 4, payload("s0", 4))},
		)
		c := mustOpen(t, mem, Options{})
		defer mustClose(t, c)
		if got, want := c.PendingBytes(), seg1Frames+seg2Frames; got != want {
			t.Fatalf("PendingBytes = %d, want %d", got, want)
		}
		s0 := mustShard(t, c, "shard_0")
		s1 := mustShard(t, c, "shard_1")
		if got := s0.CommittedLSN(); got != 4 {
			t.Fatalf("s0 CommittedLSN = %d, want 4", got)
		}
		if got := s1.CommittedLSN(); got != 0 {
			t.Fatalf("s1 CommittedLSN = %d, want 0", got)
		}
		if _, err := tryCollect(t, s0, 1); !errors.Is(err, journal.ErrDataCorrupted) {
			t.Fatalf("s0 Run from 1 (< checkpoint 2) = %v, want ErrDataCorrupted", err)
		}
		checkCollected(t, collect(t, s0, 2), 2, payloads("s0", 3, 4))
	})

	t.Run("later_header_below_oldest_committed_stays_valid", func(t *testing.T) {
		mem := vfs.NewMem()
		if err := mem.Mkdir(dir); err != nil {
			t.Fatal(err)
		}
		seg1Frames := writeRawSegment(t, mem, 1,
			[]shardRecord{
				{shardNum: 1, shardID: "shard_0", committed: 2, checkpointed: 0},
				{shardNum: 2, shardID: "shard_1", committed: 0, checkpointed: 0},
			},
			[][]byte{sealOneEntryFrame(2, 1, payload("s1", 1))},
		)
		writeRawSegment(t, mem, 2,
			[]shardRecord{
				{shardNum: 1, shardID: "shard_0", committed: 2, checkpointed: 1},
				{shardNum: 2, shardID: "shard_1", committed: 1, checkpointed: 0},
			},
			nil,
		)
		c := mustOpen(t, mem, Options{})
		defer mustClose(t, c)
		if got := c.PendingBytes(); got != seg1Frames {
			t.Fatalf("PendingBytes = %d, want %d", got, seg1Frames)
		}
		s0 := mustShard(t, c, "shard_0")
		if _, err := tryCollect(t, s0, 1); !errors.Is(err, journal.ErrDataCorrupted) {
			t.Fatalf("s0 Run from 1 (< oldest header committed 2) = %v, want ErrDataCorrupted", err)
		}
		s1 := mustShard(t, c, "shard_1")
		checkCollected(t, collect(t, s1, 0), 0, payloads("s1", 1, 1))
	})

	t.Run("invalid_raw_checkpoint_regression_rejected", func(t *testing.T) {
		mem := vfs.NewMem()
		if err := mem.Mkdir(dir); err != nil {
			t.Fatal(err)
		}
		writeRawSegment(t, mem, 1,
			[]shardRecord{{shardNum: 1, shardID: "shard_0", committed: 2, checkpointed: 2}},
			nil,
		)
		writeRawSegment(t, mem, 2,
			[]shardRecord{{shardNum: 1, shardID: "shard_0", committed: 2, checkpointed: 1}},
			nil,
		)
		if c, err := Open(mem, dir, Options{Executor: backgroundtest.New(t, clock.Real{}), Gate: gate.New(gate.Config{})}); err == nil {
			_ = c.Close()
			t.Fatal("Open accepted raw checkpoint regression from 2 to 1")
		} else if !errors.Is(err, journal.ErrDataCorrupted) {
			t.Fatalf("Open error = %v, want ErrDataCorrupted", err)
		}
	})
}
