package commitlog

import (
	"bytes"
	"errors"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/walformat"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func TestEntryBytesMatchesWALFormatHeaderSize(t *testing.T) {
	for _, n := range []int{0, 1, 15, 16, 17, 1024, 65536} {
		data := make([]byte, n)
		got := gate.EntryBytes(data)
		want := int64(walformat.EntryHeaderSize) + int64(len(data))
		if got != want {
			t.Errorf("gate.EntryBytes(len=%d) = %d, want walformat.EntryHeaderSize+%d = %d", n, got, n, want)
		}
	}
}

func entrySize(data []byte) int64 {
	return int64(walformat.EntryHeaderSize) + int64(len(data))
}

func checkGateWAL(t *testing.T, phase string, g *gate.Gate, want int64) {
	t.Helper()
	if got := g.WALBytes(); got != want {
		t.Fatalf("%s: gate.WALBytes() = %d, want %d", phase, got, want)
	}
}

func TestGateCountsMatchIndependentModel(t *testing.T) {
	t.Run("append_before_fsync", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rawFS := vfs.NewMem()
			syncEntered := make(chan struct{})
			releaseSync := make(chan struct{})
			holdNext := false
			fsys := hookFS(rawFS, func(op, path string) error {
				if op == opSync && holdNext && isSegment(path) {
					holdNext = false
					close(syncEntered)
					<-releaseSync
				}
				return nil
			})
			g := gate.New(gate.Config{})
			c := mustOpen(t, fsys, Options{Gate: g, SegmentSize: 4096})
			sA := mustShard(t, c, "shard_a")
			sB := mustShard(t, c, "shard_b")

			var want int64
			d1 := bytes.Repeat([]byte("a"), 20)
			holdNext = true
			tk1 := journaltest.MustAppend(t, t.Context(), sA, d1)
			want += entrySize(d1)
			checkGateWAL(t, "after append d1 before fsync", g, want)

			synctest.Wait()
			<-syncEntered

			d2 := bytes.Repeat([]byte("b"), 45)
			tk2 := journaltest.MustAppend(t, t.Context(), sB, d2)
			want += entrySize(d2)
			checkGateWAL(t, "after append d2 while fsync blocked", g, want)

			close(releaseSync)
			if err := sA.WaitCommitted(t.Context(), tk1); err != nil {
				t.Fatal(err)
			}
			if err := sB.WaitCommitted(t.Context(), tk2); err != nil {
				t.Fatal(err)
			}
			checkGateWAL(t, "after fsync commit", g, want)
		})
	})

	t.Run("rotation_partial_checkpoint_clone_backup_and_reopen", func(t *testing.T) {
		fsys := vfs.NewMem()
		g1 := gate.New(gate.Config{})
		c1, err := Open(fsys, dir, Options{
			Gate:               g1,
			SegmentSize:        160,
			RetainUntilShipped: true,
			Executor:           backgroundtest.New(t, clock.Real{}),
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() {
			if err := c1.Close(); err != nil && !errors.Is(err, journal.ErrClosed) {
				t.Errorf("Close c1: %v", err)
			}
		})
		sA := mustShard(t, c1, "shard_a")
		sB := mustShard(t, c1, "shard_b")

		// Register both shards in the segment header, cut, and checkpoint the
		// warmup entries so a1 and b1 land together in a fresh empty segment.
		appendCommitted(t, sA, []byte("wa"))
		appendCommitted(t, sB, []byte("wb"))
		if err := c1.Cut(); err != nil {
			t.Fatal(err)
		}
		if err := sA.Checkpointed(1); err != nil {
			t.Fatal(err)
		}
		if err := sB.Checkpointed(1); err != nil {
			t.Fatal(err)
		}
		if err := c1.MarkShipped("shard_a", 1); err != nil {
			t.Fatal(err)
		}
		if err := c1.MarkShipped("shard_b", 1); err != nil {
			t.Fatal(err)
		}
		checkGateWAL(t, "after warmup checkpoint", g1, 0)

		// Pin clone floor at LSN 2 and keep shipped at 1 so the segment holding
		// a1 and b1 stays on disk even after both shards checkpoint past it.
		if err := c1.SetCloneFloor("shard_a", opt.Some(logentry.LSN(2))); err != nil {
			t.Fatal(err)
		}

		// Both a1 (sA#2) and b1 (sB#2) land in the current active segment.
		segsAtWarmup := segments(t, fsys)
		a1 := bytes.Repeat([]byte("A"), 20)
		b1 := bytes.Repeat([]byte("B"), 25)
		appendCommitted(t, sA, a1)
		appendCommitted(t, sB, b1)
		if got := segments(t, fsys); len(got) != len(segsAtWarmup) || got[len(got)-1] != segsAtWarmup[len(segsAtWarmup)-1] {
			t.Fatalf("expected a1 and b1 in same segment %v, got %v", segsAtWarmup, got)
		}
		segFirst := entrySize(a1) + entrySize(b1)
		checkGateWAL(t, "after shared segment entries", g1, segFirst)

		// Force rotation into a second segment with a2 (sA#3).
		a2 := bytes.Repeat([]byte("C"), 180)
		appendCommitted(t, sA, a2)
		segSecond := entrySize(a2)
		// Force rotation into a third segment with a3 (sA#4).
		a3 := bytes.Repeat([]byte("D"), 180)
		appendCommitted(t, sA, a3)
		segThird := entrySize(a3)
		if got := segments(t, fsys); len(got) != 3 {
			t.Fatalf("expected 3 segments after rotation, got %v", got)
		}
		checkGateWAL(t, "after segment rotation", g1, segFirst+segSecond+segThird)

		// Checkpoint sA#2 only; sB#2 in the same oldest data segment is still uncheckpointed.
		if err := sA.Checkpointed(2); err != nil {
			t.Fatal(err)
		}
		checkGateWAL(t, "after partial-shard checkpoint of sA#2", g1, segFirst+segSecond+segThird)

		// Checkpoint sB#2; now the oldest data segment has no uncheckpointed entries,
		// so its full entry byte sum drops to 0 even though cloneFloor and shipped
		// keep the segment file on disk.
		firstSeg := segments(t, fsys)[0]
		if err := sB.Checkpointed(2); err != nil {
			t.Fatal(err)
		}
		if segs := segments(t, fsys); segs[0] != firstSeg {
			t.Fatalf("expected clone/backup to retain %s, got %v", firstSeg, segs)
		}
		checkGateWAL(t, "after sB#2 completes oldest data segment", g1, segSecond+segThird)

		// Advance backup shipped LSN and release clone floor; gate count must not double-free.
		if err := c1.MarkShipped("shard_a", 2); err != nil {
			t.Fatal(err)
		}
		if err := c1.MarkShipped("shard_b", 2); err != nil {
			t.Fatal(err)
		}
		if err := c1.SetCloneFloor("shard_a", opt.None[logentry.LSN]()); err != nil {
			t.Fatal(err)
		}
		checkGateWAL(t, "after clone floor and shipped LSN advance", g1, segSecond+segThird)

		// Cut to seal segThird, then checkpoint sA#3 so segSecond drops to 0
		// while segThird remains.
		if err := c1.Cut(); err != nil {
			t.Fatal(err)
		}
		if err := sA.Checkpointed(3); err != nil {
			t.Fatal(err)
		}
		checkGateWAL(t, "after sA#3 checkpoint", g1, segThird)

		// Because segSecond is retained unshipped and Checkpointed did not
		// write a new header, reopening sees sA.checkpointed=2 and seeds both
		// segSecond and segThird until startup re-reports sA#3.
		mustClose(t, c1)
		g2 := gate.New(gate.Config{})
		c2 := mustOpen(t, fsys, Options{
			Gate:               g2,
			SegmentSize:        160,
			RetainUntilShipped: true,
		})
		checkGateWAL(t, "after reopen with segSecond and segThird unshipped", g2, segSecond+segThird)
		sA2 := mustShard(t, c2, "shard_a")
		if err := sA2.Checkpointed(3); err != nil {
			t.Fatal(err)
		}
		checkGateWAL(t, "after re-reporting sA#3 checkpoint", g2, segThird)

		// Shipping shard_a#3 unlinks segSecond so segThird's header raises
		// oldestCommitted to 3; reopen now seeds only segThird.
		if err := c2.MarkShipped("shard_a", 3); err != nil {
			t.Fatal(err)
		}
		mustClose(t, c2)
		g3 := gate.New(gate.Config{})
		c3 := mustOpen(t, fsys, Options{
			Gate:               g3,
			SegmentSize:        160,
			RetainUntilShipped: true,
		})
		checkGateWAL(t, "after reopen with unshipped segThird retained", g3, segThird)

		// Checkpoint and ship remaining entry so only the empty active segment
		// survives, then reopen and verify seed is 0.
		sA3 := mustShard(t, c3, "shard_a")
		if err := sA3.Checkpointed(4); err != nil {
			t.Fatal(err)
		}
		checkGateWAL(t, "after checkpointing last entry", g3, 0)
		if err := c3.MarkShipped("shard_a", 4); err != nil {
			t.Fatal(err)
		}
		if segs := segments(t, fsys); len(segs) != 1 {
			t.Fatalf("surviving segments after shipping last entry = %v, want 1 empty active segment", segs)
		}
		mustClose(t, c3)

		g4 := gate.New(gate.Config{})
		_ = mustOpen(t, fsys, Options{
			Gate:               g4,
			SegmentSize:        160,
			RetainUntilShipped: true,
		})
		checkGateWAL(t, "after reopen with only empty active segment", g4, 0)
	})

	t.Run("checkpoint_all_in_active_segment_then_append_and_reopen", func(t *testing.T) {
		fsys := vfs.NewMem()
		g1 := gate.New(gate.Config{})
		c1, err := Open(fsys, dir, Options{
			Gate:        g1,
			SegmentSize: 4096,
			Executor:    backgroundtest.New(t, clock.Real{}),
		})
		if err != nil {
			t.Fatal(err)
		}
		sA := mustShard(t, c1, "shard_a")
		d1 := bytes.Repeat([]byte("x"), 64)
		d2 := bytes.Repeat([]byte("y"), 32)
		appendCommitted(t, sA, d1)
		checkGateWAL(t, "before active-segment checkpoint", g1, entrySize(d1))

		if err := c1.Cut(); err != nil {
			t.Fatal(err)
		}
		if err := sA.Checkpointed(1); err != nil {
			t.Fatal(err)
		}
		if segs := segments(t, fsys); len(segs) != 1 {
			t.Fatalf("segments after cut+checkpoint = %v, want 1 empty active segment", segs)
		}
		checkGateWAL(t, "after checkpointing all entries in cut segment", g1, 0)

		appendCommitted(t, sA, d2)
		checkGateWAL(t, "after one more append following cut+checkpoint", g1, entrySize(d2))

		mustClose(t, c1)
		g2 := gate.New(gate.Config{})
		_ = mustOpen(t, fsys, Options{Gate: g2, SegmentSize: 4096})
		// Because d2 lives in the new active segment created by Cut before
		// Checkpointed(1), reopen counts only d2.
		checkGateWAL(t, "after reopen with only d2 in uncheckpointed segment", g2, entrySize(d2))
	})

	t.Run("cut_checkpoint_empty_active_segment_reopen", func(t *testing.T) {
		fsys := vfs.NewMem()
		g1 := gate.New(gate.Config{})
		c1, err := Open(fsys, dir, Options{
			Gate:        g1,
			SegmentSize: 4096,
			Executor:    backgroundtest.New(t, clock.Real{}),
		})
		if err != nil {
			t.Fatal(err)
		}
		sA := mustShard(t, c1, "shard_a")
		d1 := bytes.Repeat([]byte("z"), 48)
		appendCommitted(t, sA, d1)
		checkGateWAL(t, "before cut", g1, entrySize(d1))
		if err := c1.Cut(); err != nil {
			t.Fatal(err)
		}
		checkGateWAL(t, "after cut before checkpoint", g1, entrySize(d1))
		if err := sA.Checkpointed(1); err != nil {
			t.Fatal(err)
		}
		if segs := segments(t, fsys); len(segs) != 1 {
			t.Fatalf("segments after cut+checkpoint = %v, want 1 empty active segment", segs)
		}
		checkGateWAL(t, "after cut+checkpoint leaving empty active segment", g1, 0)
		mustClose(t, c1)

		g2 := gate.New(gate.Config{})
		c2 := mustOpen(t, fsys, Options{Gate: g2, SegmentSize: 4096})
		checkGateWAL(t, "after reopen with empty active segment", g2, 0)
		if got := mustShard(t, c2, "shard_a").CommittedLSN(); got != 1 {
			t.Fatalf("reopened CommittedLSN = %d, want 1", got)
		}
	})

	t.Run("reopen_counts_all_entries_in_segments_from_oldest_uncheckpointed", func(t *testing.T) {
		fsys := vfs.NewMem()
		g1 := gate.New(gate.Config{})
		c1, err := Open(fsys, dir, Options{
			Gate:        g1,
			SegmentSize: 4096,
			Executor:    backgroundtest.New(t, clock.Real{}),
		})
		if err != nil {
			t.Fatal(err)
		}
		sA := mustShard(t, c1, "shard_a")
		sB := mustShard(t, c1, "shard_b")
		dA := bytes.Repeat([]byte("a"), 30)
		dB := bytes.Repeat([]byte("b"), 40)
		appendCommitted(t, sA, dA)
		appendCommitted(t, sB, dB)
		if err := sA.Checkpointed(1); err != nil {
			t.Fatal(err)
		}
		want := entrySize(dA) + entrySize(dB)
		checkGateWAL(t, "before reopen with mixed segment", g1, want)
		mustClose(t, c1)

		g2 := gate.New(gate.Config{})
		_ = mustOpen(t, fsys, Options{Gate: g2, SegmentSize: 4096})
		// The segment holds an uncheckpointed entry (sB#1), so reopen counts
		// all entries in that segment including checkpointed sA#1.
		checkGateWAL(t, "after reopen with mixed segment", g2, want)
	})
}

func TestOpenRejectsNilGate(t *testing.T) {
	fsys := vfs.NewMem()
	if _, err := Open(fsys, dir, Options{}); err == nil {
		t.Fatal("Open with nil Gate succeeded, want error")
	}
	if _, err := fsys.Stat(dir); err == nil {
		t.Fatalf("Open with nil Gate created %s", dir)
	}
}

func TestGateClosesOnCommitLogCloseAndWriteFail(t *testing.T) {
	t.Run("close", func(t *testing.T) {
		fsys := vfs.NewMem()
		var (
			c          *CommitLog
			presses    int
			sawPending bool
		)
		g := gate.New(gate.Config{
			WALLimit: opt.Some[int64](1),
			OnPress: func() {
				presses++
				if c != nil {
					// Must not hold State.mu when invoking OnPress.
					_ = c.PendingBytes()
					sawPending = true
				}
			},
		})
		var err error
		c, err = Open(fsys, dir, Options{
			Gate:     g,
			Executor: backgroundtest.New(t, clock.Real{}),
		})
		if err != nil {
			t.Fatal(err)
		}
		s := mustShard(t, c, "s0")
		first := journaltest.MustAppend(t, t.Context(), s, []byte("ok"))
		if err := s.WaitCommitted(t.Context(), first); err != nil {
			t.Fatal(err)
		}
		res, err := s.Append(t.Context(), []byte("blocked"))
		if err != nil {
			t.Fatalf("second Append: %v", err)
		}
		full, ok := res.(logentry.Full)
		if !ok {
			t.Fatalf("second Append = %T, want logentry.Full", res)
		}
		if presses != 1 || !sawPending {
			t.Fatalf("OnPress presses=%d sawPending=%v, want 1 and true", presses, sawPending)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-full.Opened:
		default:
			t.Fatal("CommitLog.Close did not close Full.Opened")
		}
		if _, err := s.Append(t.Context(), []byte("after-close")); !errors.Is(err, journal.ErrClosed) {
			t.Fatalf("Append after Close = %v, want ErrClosed", err)
		}
	})

	t.Run("fail", func(t *testing.T) {
		// The sync of a segment waits for release and then fails, so the
		// writer cannot fail the CommitLog before release.
		var holdSync bool
		releaseSync := make(chan struct{})
		release := sync.OnceFunc(func() { close(releaseSync) })
		fsys := hookFS(vfs.NewMem(), func(op, path string) error {
			if holdSync && op == opSync && isSegment(path) {
				<-releaseSync
				return errInjected
			}
			return nil
		})
		var (
			c          *CommitLog
			presses    int
			sawPending bool
		)
		g := gate.New(gate.Config{
			WALLimit: opt.Some[int64](1),
			OnPress: func() {
				presses++
				if c != nil {
					// Must not hold State.mu when invoking OnPress.
					_ = c.PendingBytes()
					sawPending = true
				}
			},
		})
		c = mustOpen(t, fsys, Options{Gate: g})
		// Deferred calls run before the Close of mustOpen, which waits for
		// the writer.
		defer release()
		s := mustShard(t, c, "s0")
		holdSync = true
		first := journaltest.MustAppend(t, t.Context(), s, []byte("fail-me"))
		res, err := s.Append(t.Context(), []byte("blocked"))
		if err != nil {
			t.Fatalf("second Append: %v", err)
		}
		full, ok := res.(logentry.Full)
		if !ok {
			t.Fatalf("second Append = %T, want logentry.Full", res)
		}
		if presses != 1 || !sawPending {
			t.Fatalf("OnPress presses=%d sawPending=%v, want 1 and true", presses, sawPending)
		}
		release()
		if werr := s.WaitCommitted(t.Context(), first); !errors.Is(werr, journal.ErrWriteFailed) {
			t.Fatalf("WaitCommitted = %v, want ErrWriteFailed", werr)
		}
		select {
		case <-full.Opened:
		default:
			t.Fatal("CommitLog fatal write error did not close Full.Opened")
		}
		if _, err := s.Append(t.Context(), []byte("after-fail")); !errors.Is(err, journal.ErrWriteFailed) {
			t.Fatalf("Append after Fail = %v, want ErrWriteFailed", err)
		}
	})
}
