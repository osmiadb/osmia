package commithistory

import (
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestPoolSchedulesFirstTrimAfterSegmentSpanAndTrimsInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ex := backgroundtest.New(t, clock.Real{})
		h1 := NewCommitHistory(0)
		h2 := NewCommitHistory(0)
		h1.Add(1, points("\x01a"))
		h2.Add(1, points("\x01b"))

		pool := NewPool(clock.Real{}, func(err error) { t.Errorf("pool task failed: %v", err) })
		pool.Add(h1)
		pool.Add(h2)
		pool.Start(ex)
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("pool.Close: %v", err)
			}
		})

		// First trim run must be scheduled one full SegmentSpan after Start,
		// so the executor is quiet immediately after Start.
		if quiet, next := ex.Quiet(); !quiet || next.IsZero() {
			t.Fatalf("Quiet() = (%t, %v), want (true, non-zero deadline)", quiet, next)
		}

		// After 390 s both members must be emptied by the 30 s trim task.
		<-clock.NewElapsedTimer(390 * time.Second).C()
		ex.RunUntilQuiet()
		if h1.Size() != 0 || h2.Size() != 0 {
			t.Fatalf("sizes after 390 s = (%d, %d), want (0, 0)", h1.Size(), h2.Size())
		}
	})
}

// The trim deadline is on the clock of the executor. A test that advances a
// virtual clock thus runs the next trim at once, and does not wait for
// SegmentSpan to pass on the monotonic clock.
func TestPoolNextTrimFollowsTheClockOfTheExecutor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		// The free mode, in which a duration and a deadline differ.
		ex := background.New(background.Options{Clock: v})
		pool := NewPool(v, func(err error) { t.Errorf("pool task failed: %v", err) })
		pool.Start(ex)
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("pool.Close: %v", err)
			}
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})

		start := clock.Monotonic()
		for range 2 {
			if _, err := v.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			if ran := ex.RunUntilQuiet(); ran[trimTaskName] != 1 {
				t.Fatalf("RunUntilQuiet() = %v, want one trim", ran)
			}
			want := v.WallNow().Time().Add(SegmentSpan)
			if quiet, next := ex.Quiet(); !quiet || !next.Equal(want) {
				t.Fatalf("Quiet() = (%t, %v), want (true, %v)", quiet, next, want)
			}
		}
		if waited := clock.Monotonic().Sub(start); waited != 0 {
			t.Errorf("the trims waited %s on the monotonic clock, want 0", waited)
		}
	})
}

func makeSpan(prefix byte, size int) Range {
	lo := make([]byte, 8)
	lo[0] = prefix
	hi := make([]byte, max(size, 8))
	hi[0] = prefix
	hi[len(hi)-1] = 1
	return Range{Lower: lo, Upper: hi}
}

func makePointKey(shard, entry, slot int, length int) []byte {
	k := make([]byte, length)
	k[0] = '\x01'
	k[1] = byte(shard)
	k[2] = byte(slot)
	k[3] = byte(entry >> 24)
	k[4] = byte(entry >> 16)
	k[5] = byte(entry >> 8)
	k[6] = byte(entry)
	return k
}

func TestPoolNoLimitWhenBudgetNil(t *testing.T) {
	pool := NewPool(clock.Real{}, nil, WithPoolBudget(nil))
	t.Cleanup(func() { _ = pool.Close() })
	if pool.Limit().IsSome() {
		t.Fatalf("Limit() = %v, want None", pool.Limit())
	}
	h := NewCommitHistory(0)
	pool.Add(h)
	if pool.segBytes.Load() != 0 {
		t.Fatalf("segBytes = %d, want 0 with no budget", pool.segBytes.Load())
	}
	h.Add(1, []Range{makeSpan('\x01', 1<<20)})
	if reason, _, abort := h.CheckConflict(0, 0, []Range{Point([]byte("\x01z"))}); abort {
		t.Fatalf("unexpected abort %v with no budget", reason)
	}
	if err := pool.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestPoolMemberScaledSegmentLimit(t *testing.T) {
	const mib = int64(1 << 20)
	for _, tc := range []struct {
		budget  int64
		members int
		want    int64
	}{
		{budget: 128 * mib, members: 1, want: 1 * mib},
		{budget: 128 * mib, members: 11, want: (16 * mib) / (16 * 11)},
		{budget: 128 * mib, members: 32, want: 32 << 10},
		{budget: 128 * mib, members: 64, want: DefaultPoolSegmentFloor},
		{budget: 128 * mib, members: 67, want: DefaultPoolSegmentFloor},
		{budget: 512 * mib, members: 1, want: 4 * mib},
		{budget: 512 * mib, members: 11, want: (64 * mib) / (16 * 11)},
		{budget: 1024 * mib, members: 1, want: 8 * mib},
	} {
		b := memlimit.NewBudget(tc.budget)
		p := NewPool(clock.Real{}, nil, WithPoolBudget(b))
		var first *CommitHistory
		for range tc.members {
			h := NewCommitHistory(0)
			if first == nil {
				first = h
			}
			p.Add(h)
		}
		if got := p.segBytes.Load(); got != tc.want {
			t.Fatalf("budget %d members %d: pool segBytes = %d, want %d", tc.budget, tc.members, got, tc.want)
		}
		if got := first.mu.pool.effectiveSegBytes(first.segBytes); got != tc.want {
			t.Fatalf("budget %d members %d: effective segBytes = %d, want %d", tc.budget, tc.members, got, tc.want)
		}
		_ = p.Close()
		if got := b.Reserved(); got != 0 {
			t.Fatalf("budget %d: Reserved after Close = %d, want 0", tc.budget, got)
		}
	}
	// A small shard cap keeps shardCap/16 when smaller than the pool segment limit.
	p := NewPool(clock.Real{}, nil, WithPoolLimit(64*mib))
	small := NewCommitHistory(0, WithBudget(1024))
	p.Add(small)
	if got := small.mu.pool.effectiveSegBytes(small.segBytes); got != 64 {
		t.Fatalf("small shard effective segBytes = %d, want 64", got)
	}
	_ = p.Close()
}

func TestPoolLargePendingEvictsOnlySelfAndKeepsQuietShards(t *testing.T) {
	const mib = int64(1 << 20)
	for _, budgetBytes := range []int64{128 * mib, 512 * mib} {
		t.Run(fmt.Sprintf("budget_%dMiB", budgetBytes>>20), func(t *testing.T) {
			b := memlimit.NewBudget(budgetBytes)
			poolCap, _ := b.HistoryLimit().Get()
			pool := NewPool(clock.Real{}, nil, WithPoolBudget(b))
			t.Cleanup(func() { _ = pool.Close() })

			// 10 quiet histories holding ~221 KiB total in applied segments.
			quiet := make([]*CommitHistory, 10)
			for i := range quiet {
				h := NewCommitHistory(0)
				pool.Add(h)
				quiet[i] = h
				h.Add(1, []Range{makeSpan('\x01', 16<<10)})
			}
			quietTotal := pool.Used()
			if quietTotal < 160<<10 || quietTotal > 250<<10 {
				t.Fatalf("quietTotal = %d, want ~221 KiB", quietTotal)
			}

			big := NewCommitHistory(0)
			pool.Add(big)
			// Single pending entry exceeding poolCap while staying below the 128 MiB shard cap.
			big.RecordPending(logentry.NewTicket(1, 1), []Range{makeSpan('\x02', int(poolCap)+(1<<20))})

			if got := pool.Used(); got > poolCap {
				t.Fatalf("pool.Used() = %d > poolCap %d", got, poolCap)
			}
			if got := b.Reserved(); got != pool.Used() {
				t.Fatalf("budget.Reserved() = %d != pool.Used() = %d", got, pool.Used())
			}
			if err := pool.CheckInvariants(); err != nil {
				t.Fatal(err)
			}
			for i, h := range quiet {
				if h.conflict.limited != 0 || h.watchOnly.limited != 0 || h.backfill.limited != 0 {
					t.Fatalf("quiet shard %d was evicted: limited=(%d,%d,%d)", i, h.conflict.limited, h.watchOnly.limited, h.backfill.limited)
				}
			}
			if r, _, abort := big.CheckConflict(0, 0, []Range{Point([]byte("\x01z"))}); !abort || r != HistoryLimit {
				t.Fatalf("big pending CheckConflict(0) = (%v, %t), want HistoryLimit", r, abort)
			}
		})
	}
}

func TestPoolVictimDropsAppliedBeforePending(t *testing.T) {
	pool := NewPool(clock.Real{}, nil, WithPoolLimit(64<<10), WithPoolSegmentFloor(4<<10))
	t.Cleanup(func() { _ = pool.Close() })

	quiet := NewCommitHistory(0)
	victim := NewCommitHistory(0)
	pool.Add(quiet)
	pool.Add(victim)

	quiet.Add(1, []Range{makeSpan('\x01', 4<<10)})
	victim.Add(1, []Range{makeSpan('\x01', 2<<10)})
	victim.RecordPending(logentry.NewTicket(1, 2), []Range{makeSpan('\x02', 80<<10)})

	if got := pool.Used(); got > 64<<10 {
		t.Fatalf("pool.Used() = %d > 64 KiB", got)
	}
	if quiet.conflict.limited != 0 || quiet.watchOnly.limited != 0 || quiet.backfill.limited != 0 {
		t.Fatalf("quiet shard evicted: (%d,%d,%d)", quiet.conflict.limited, quiet.watchOnly.limited, quiet.backfill.limited)
	}
	if victim.watchOnly.limited < 1 {
		t.Fatalf("victim.watchOnly.limited = %d, want >= 1 (applied segment dropped first)", victim.watchOnly.limited)
	}
	if victim.conflict.limited < 2 || victim.backfill.limited < 2 {
		t.Fatalf("victim limited = (%d,%d), want both >= 2 (pending segment dropped after applied)", victim.conflict.limited, victim.backfill.limited)
	}
	if err := pool.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestPoolTieBreaksByLowestIndex(t *testing.T) {
	pool := NewPool(clock.Real{}, nil, WithPoolLimit(40<<10), WithPoolSegmentFloor(4<<10))
	t.Cleanup(func() { _ = pool.Close() })

	h0 := NewCommitHistory(0)
	h1 := NewCommitHistory(0)
	pool.Add(h0)
	pool.Add(h1)

	span := []Range{makeSpan('\x01', 16<<10)}
	h0.Add(1, span)
	h1.Add(1, span)
	if h0.Memory() != h1.Memory() {
		t.Fatalf("setup mismatch: h0=%d h1=%d", h0.Memory(), h1.Memory())
	}
	// Drop the tie-broken member directly without triggering relieve on Add.
	pool.mu.Lock()
	dropped := pool.dropOneLocked()
	pool.mu.Unlock()
	if !dropped {
		t.Fatal("expected dropOneLocked to drop one member")
	}
	if h0.conflict.limited != 1 || h1.conflict.limited != 0 {
		t.Fatalf("tie-break limited = (h0:%d, h1:%d), want (1, 0)", h0.conflict.limited, h1.conflict.limited)
	}
}

func TestPoolZeroCrossShardLockWait(t *testing.T) {
	t.Run("quiet_shard_not_evicted_when_largest_is_locked", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pool := NewPool(clock.Real{}, nil, WithPoolLimit(72<<10), WithPoolSegmentFloor(4<<10))
			t.Cleanup(func() { _ = pool.Close() })

			shardA := NewCommitHistory(0)
			shardB := NewCommitHistory(0)
			shardC := NewCommitHistory(0)
			pool.Add(shardA)
			pool.Add(shardB)
			pool.Add(shardC)

			// shardB (~65 KiB) and shardC (~4 KiB) stay within 72 KiB (fairShare = 24 KiB).
			shardB.Add(1, []Range{makeSpan('\x01', 40<<10)})
			shardC.Add(1, []Range{makeSpan('\x01', 2<<10)})
			if shardB.conflict.limited != 0 || shardC.conflict.limited != 0 {
				t.Fatalf("unexpected pre-test eviction: B=%d C=%d", shardB.conflict.limited, shardC.conflict.limited)
			}

			// Hold shardB's write lock while shardA pushes the pool over limit.
			shardB.mu.Lock()
			done := make(chan struct{})
			go func() {
				shardA.RecordPending(logentry.NewTicket(1, 1), []Range{makeSpan('\x02', 12<<10)})
				shardA.AddApplied(logentry.NewTicket(1, 1), []Range{makeSpan('\x02', 12<<10)})
				close(done)
			}()
			synctest.Wait()
			select {
			case <-done:
			default:
				shardB.mu.Unlock()
				t.Fatal("shardA blocked waiting for shardB.mu")
			}
			if pool.Used() <= 72<<10 {
				shardB.mu.Unlock()
				t.Fatalf("expected pool.Used() > 72 KiB while shardB locked, got %d", pool.Used())
			}
			shardB.mu.Unlock()

			// Quiet shardC stayed within its fair share and must remain untouched.
			if shardC.conflict.limited != 0 {
				t.Fatalf("quiet shardC.limited = %d, want 0", shardC.conflict.limited)
			}
		})
	})

	t.Run("contended_largest_falls_back_to_next_above_fair_share", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pool := NewPool(clock.Real{}, nil, WithPoolLimit(104<<10), WithPoolSegmentFloor(4<<10))
			t.Cleanup(func() { _ = pool.Close() })

			shardA := NewCommitHistory(0)
			shardB := NewCommitHistory(0)
			shardC := NewCommitHistory(0)
			shardD := NewCommitHistory(0)
			pool.Add(shardA)
			pool.Add(shardB)
			pool.Add(shardC)
			pool.Add(shardD)

			// spanArena chunks round to 1/4/16/32/64 KiB, so shardB (~65 KiB),
			// shardD (~33 KiB), and shardC (~2 KiB) stay within 104 KiB
			// (fairShare = 26 KiB). Adding shardA (~17 KiB) pushes total over
			// 104 KiB while shardB is locked; fallback must pick shardD (> 26 KiB).
			shardB.Add(1, []Range{makeSpan('\x01', 40<<10)})
			shardD.Add(1, []Range{makeSpan('\x01', 20<<10)})
			shardC.Add(1, []Range{makeSpan('\x01', 1<<10)})
			if shardB.conflict.limited != 0 || shardD.conflict.limited != 0 || shardC.conflict.limited != 0 {
				t.Fatalf("unexpected pre-test eviction: B=%d D=%d C=%d", shardB.conflict.limited, shardD.conflict.limited, shardC.conflict.limited)
			}

			shardB.mu.Lock()
			done := make(chan struct{})
			go func() {
				shardA.Add(1, []Range{makeSpan('\x02', 12<<10)})
				close(done)
			}()
			synctest.Wait()
			select {
			case <-done:
			default:
				shardB.mu.Unlock()
				t.Fatal("shardA blocked waiting for shardB.mu")
			}
			shardB.mu.Unlock()

			if shardD.conflict.limited != 1 {
				t.Fatalf("unlocked over-share shardD.limited = %d, want 1", shardD.conflict.limited)
			}
			if shardC.conflict.limited != 0 {
				t.Fatalf("quiet shardC.limited = %d, want 0", shardC.conflict.limited)
			}
		})
	})

	t.Run("locked_holder_relieves_on_unlock", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pool := NewPool(clock.Real{}, nil, WithPoolLimit(72<<10), WithPoolSegmentFloor(4<<10))
			t.Cleanup(func() { _ = pool.Close() })

			shardA := NewCommitHistory(0)
			shardB := NewCommitHistory(0)
			pool.Add(shardA)
			pool.Add(shardB)

			shardB.Add(1, []Range{makeSpan('\x01', 40<<10)})
			if shardB.conflict.limited != 0 {
				t.Fatalf("unexpected pre-test eviction on shardB: limited=%d", shardB.conflict.limited)
			}
			entered := make(chan struct{})
			release := make(chan struct{})
			var armed, fired atomic.Bool
			shardB.SetSizeObserver(func(int64) {
				if armed.Load() && fired.CompareAndSwap(false, true) {
					close(entered)
					<-release
				}
			})
			armed.Store(true)

			bDone := make(chan struct{})
			go func() {
				shardB.Add(2, []Range{makeSpan('\x03', 100)})
				close(bDone)
			}()
			<-entered

			aDone := make(chan struct{})
			go func() {
				shardA.RecordPending(logentry.NewTicket(1, 1), []Range{makeSpan('\x02', 12<<10)})
				close(aDone)
			}()
			synctest.Wait()
			select {
			case <-aDone:
			default:
				close(release)
				t.Fatal("shardA blocked waiting for shardB.mu")
			}
			if pool.Used() <= 72<<10 {
				close(release)
				t.Fatalf("expected pool.Used() > 72 KiB while shardB locked, got %d", pool.Used())
			}
			close(release)
			<-bDone
			if got := pool.Used(); got > 72<<10 {
				t.Fatalf("pool.Used() after shardB unlocked = %d, want <= 72 KiB", got)
			}
		})
	})
}

func TestPoolRelieveRechecksWhenPoolMuBusy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := NewPool(clock.Real{}, nil, WithPoolLimit(32<<10), WithPoolSegmentFloor(4<<10))
		t.Cleanup(func() { _ = pool.Close() })

		shardA := NewCommitHistory(0)
		shardB := NewCommitHistory(0)
		pool.Add(shardA)
		pool.Add(shardB)

		entered := make(chan struct{})
		release := make(chan struct{})
		var once atomic.Bool
		pool.beforeRelieveUnlock = func() {
			if once.CompareAndSwap(false, true) {
				close(entered)
				<-release
			}
		}

		doneA := make(chan struct{})
		go func() {
			// Push shardA over limit so it acquires pool.mu, drops shardA, and pauses before Unlock.
			shardA.Add(1, []Range{makeSpan('\x01', 40<<10)})
			close(doneA)
		}()
		<-entered

		// While pool.mu is busy, shardB pushes pool.used over limit and its TryLock fails immediately.
		doneB := make(chan struct{})
		go func() {
			shardB.Add(1, []Range{makeSpan('\x02', 40<<10)})
			close(doneB)
		}()
		synctest.Wait()
		select {
		case <-doneB:
		default:
			close(release)
			t.Fatal("shardB blocked on busy pool.mu")
		}
		if pool.Used() <= 32<<10 {
			close(release)
			t.Fatalf("expected pool.Used() > 32 KiB while pool.mu held, got %d", pool.Used())
		}

		close(release)
		<-doneA
		if got := pool.Used(); got > 32<<10 {
			t.Fatalf("pool.Used() = %d > 32 KiB after relieve holder unlocked (lost relieve wakeup)", got)
		}
		if err := pool.CheckInvariants(); err != nil {
			t.Fatal(err)
		}
	})
}

func run64ShardShortHold(t *testing.T, scale int64, durationSec int) (peakUsed, limit int64, conflicts1s, conflicts5s int, drops int) {
	t.Helper()
	const (
		shards    = 64
		keysPerTx = 3
		keyLen    = 100
	)
	poolCap := (16 << 20) / scale
	shardCap := (128 << 20) / scale
	segFloor := DefaultPoolSegmentFloor / scale
	rate := int(100 / scale)
	clk := &syntheticMonoClock{now: time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)}

	pool := NewPool(clk, nil, WithPoolLimit(poolCap), WithPoolSegmentFloor(segFloor))
	t.Cleanup(func() { _ = pool.Close() })
	hs := make([]*CommitHistory, shards)
	lsnBySec := make([]logentry.LSN, durationSec+1)
	for i := range hs {
		hs[i] = NewCommitHistory(0, WithBudget(shardCap))
		pool.Add(hs[i])
	}

	disjoint := []Range{Point([]byte("\x09disjoint"))}
	var seq int
	for sec := 1; sec <= durationSec; sec++ {
		clk.mono.Store(int64(time.Duration(sec) * time.Second))
		for range rate {
			seq++
			lsn := logentry.LSN(seq)
			for s := range shards {
				writes := make([]Range, keysPerTx)
				for k := range keysPerTx {
					writes[k] = Point(makePointKey(s, seq, k, keyLen))
				}
				hs[s].Add(lsn, writes)
				if used := pool.Used(); used > peakUsed {
					peakUsed = used
				}
			}
		}
		lsnBySec[sec] = logentry.LSN(seq)
		if sec >= 5 {
			for s := range shards {
				if r, _, abort := hs[s].CheckConflict(0, lsnBySec[sec-1], disjoint); abort && r == HistoryLimit {
					conflicts1s++
				}
				if r, _, abort := hs[s].CheckConflict(0, lsnBySec[sec-5], disjoint); abort && r == HistoryLimit {
					conflicts5s++
				}
			}
		}
	}
	for _, h := range hs {
		if h.conflict.limited > 0 {
			drops++
		}
	}
	if err := pool.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
	return peakUsed, poolCap, conflicts1s, conflicts5s, drops
}

func TestPool64ShardShortHoldProtection(t *testing.T) {
	// Scaled by 4 so default and -race -tags osmiatest suites stay fast.
	peak, limit, c1, c5, drops := run64ShardShortHold(t, 4, 10)
	if drops == 0 {
		t.Fatal("expected pool eviction to occur during steady-state writes")
	}
	if peak > limit {
		t.Fatalf("peak pool.Used() = %d > limit %d", peak, limit)
	}
	if c1 != 0 || c5 != 0 {
		t.Fatalf("short-hold HistoryLimit conflicts: 1s=%d 5s=%d, want 0 and 0", c1, c5)
	}
}

func runSpecLoadWindow(t *testing.T, budgetBytes, scale int64, keysPerTx, keyLen, durationSec int) (maxCleanSec, firstLimitSec int, peakUsed, limit int64) {
	t.Helper()
	b := memlimit.NewBudget(budgetBytes)
	fullCap, _ := b.HistoryLimit().Get()
	poolCap := fullCap / scale
	shardCap := int64(MaxHistoryBytes) / scale
	segFloor := DefaultPoolSegmentFloor / scale
	rate := int(1000 / scale)

	clk := &syntheticMonoClock{now: time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)}
	pool := NewPool(clk, nil, WithPoolLimit(poolCap), WithPoolSegmentFloor(segFloor))
	t.Cleanup(func() { _ = pool.Close() })
	h := NewCommitHistory(0, WithBudget(shardCap))
	pool.Add(h)

	lsnBySec := make([]logentry.LSN, durationSec+1)
	var seq int
	for sec := 1; sec <= durationSec; sec++ {
		clk.mono.Store(int64(time.Duration(sec) * time.Second))
		for range rate {
			seq++
			writes := make([]Range, keysPerTx)
			for k := range keysPerTx {
				writes[k] = Point(makePointKey(0, seq, k, keyLen))
			}
			h.Add(logentry.LSN(seq), writes)
			if used := pool.Used(); used > peakUsed {
				peakUsed = used
			}
		}
		lsnBySec[sec] = logentry.LSN(seq)
	}
	disjoint := []Range{Point([]byte("\x09disjoint"))}
	firstLimitSec = -1
	for age := 1; age <= durationSec; age++ {
		snap := lsnBySec[durationSec-age]
		if snap == 0 {
			continue
		}
		r, _, abort := h.CheckConflict(0, snap, disjoint)
		if abort && r == HistoryLimit {
			if firstLimitSec < 0 {
				firstLimitSec = age
			}
		} else {
			if age > maxCleanSec {
				maxCleanSec = age
			}
		}
	}
	if err := pool.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
	return maxCleanSec, firstLimitSec, peakUsed, poolCap
}

func TestPoolSpecLoadWindow(t *testing.T) {
	// Scaled by 10 for fast default and -race -tags osmiatest runs.
	maxClean1G, firstLim1G, peak1G, cap1G := runSpecLoadWindow(t, 1<<30, 10, 1, 300, 300)
	if peak1G > cap1G {
		t.Fatalf("1 GiB scaled: peak %d > cap %d", peak1G, cap1G)
	}
	if firstLim1G != -1 || maxClean1G < 299 {
		t.Fatalf("1 GiB scaled: maxClean=%ds firstLimit=%ds, want no HistoryLimit up to 5 min", maxClean1G, firstLim1G)
	}

	maxClean512, firstLim512, peak512, cap512 := runSpecLoadWindow(t, 512<<20, 10, 1, 300, 300)
	if peak512 > cap512 {
		t.Fatalf("512 MiB scaled: peak %d > cap %d", peak512, cap512)
	}
	if firstLim512 < 140 || firstLim512 > 220 {
		t.Fatalf("512 MiB scaled: maxClean=%ds firstLimit=%ds, want shortened window around ~184s", maxClean512, firstLim512)
	}
}

func TestPoolConcurrentStress(t *testing.T) {
	const (
		shards = 8
		iters  = 80
	)
	b := memlimit.NewBudget(128 << 20)
	poolCap, _ := b.HistoryLimit().Get()
	pool := NewPool(clock.Real{}, nil, WithPoolBudget(b), WithPoolSegmentFloor(4<<10))
	t.Cleanup(func() { _ = pool.Close() })

	hs := make([]*CommitHistory, shards)
	for i := range hs {
		hs[i] = NewCommitHistory(0)
		pool.Add(hs[i])
	}
	disjoint := []Range{Point([]byte("\x09probe"))}
	workers := testworkers.Start(shards, func(id int) error {
		h := hs[id]
		for i := 1; i <= iters; i++ {
			lsn := logentry.LSN(i)
			tk := logentry.NewTicket(1, lsn)
			w := []Range{makeSpan(byte(1+id%4), 16<<10)}
			switch i % 4 {
			case 0:
				h.RecordPending(tk, w)
			case 1:
				h.AddApplied(tk, w)
			case 2:
				h.Add(lsn, w)
			default:
				h.Trim()
			}
			h.CheckConflict(0, lsn/2, disjoint)
			h.CheckWatch(lsn/2, disjoint)
		}
		return nil
	})
	if err := workers.Wait(); err != nil {
		t.Fatal(err)
	}
	// Every relief blocked by contention runs on the release that unblocks it,
	// so the cap holds as soon as the workers return.
	if got := pool.Used(); got > poolCap {
		t.Fatalf("pool.Used() = %d > poolCap %d after the workers returned", got, poolCap)
	}
	if got := b.Reserved(); got != pool.Used() {
		t.Fatalf("budget.Reserved() = %d != pool.Used() = %d", got, pool.Used())
	}
	if err := pool.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	if got := b.Reserved(); got != 0 {
		t.Fatalf("budget.Reserved() after Close = %d, want 0", got)
	}
}

// A relief that finds the largest member locked, while the holder of that
// member finds Pool.mu busy, must leave no excess once both are done.
func TestPoolRelievesAfterContendedVictimReleases(t *testing.T) {
	const limit = int64(72 << 10)
	for _, tc := range []struct {
		name string
		// hold makes victim hold its lock: it calls pause while locked.
		hold func(pool *Pool, victim *CommitHistory, pause func())
	}{
		{name: "writer", hold: func(_ *Pool, victim *CommitHistory, pause func()) {
			var armed atomic.Bool
			victim.SetSizeObserver(func(int64) {
				if armed.CompareAndSwap(true, false) {
					pause()
				}
			})
			armed.Store(true)
			victim.Add(2, []Range{makeSpan('\x03', 100)})
		}},
		{name: "check_conflict", hold: func(pool *Pool, victim *CommitHistory, pause func()) {
			pauseNextRead(pool, pause)
			victim.CheckConflict(0, 1, []Range{Point([]byte("\x01z"))})
		}},
		{name: "decide_conflict", hold: func(pool *Pool, victim *CommitHistory, pause func()) {
			pauseNextRead(pool, pause)
			victim.DecideConflict(0, 2, 0, commitrequest.Request{Snapshot: 1, Reads: []Range{Point([]byte("\x01z"))}})
		}},
		{name: "check_watch", hold: func(pool *Pool, victim *CommitHistory, pause func()) {
			pauseNextRead(pool, pause)
			victim.CheckWatch(1, []Range{Point([]byte("\x01z"))})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pool := NewPool(clock.Real{}, nil, WithPoolLimit(limit), WithPoolSegmentFloor(4<<10))
				t.Cleanup(func() { _ = pool.Close() })
				other := NewCommitHistory(0)
				victim := NewCommitHistory(0)
				pool.Add(other)
				pool.Add(victim)
				victim.Add(1, []Range{makeSpan('\x01', 40<<10)})

				paused := make(chan struct{})
				release := make(chan struct{})
				done := make(chan struct{})
				go func() {
					tc.hold(pool, victim, func() {
						close(paused)
						<-release
					})
					close(done)
				}()
				<-paused

				// The relief of other finds victim locked. Before it unlocks
				// Pool.mu, victim releases and finds Pool.mu busy.
				var forced atomic.Bool
				pool.beforeRelieveUnlock = func() {
					if !forced.CompareAndSwap(false, true) {
						return
					}
					if got := pool.Used(); got <= limit {
						t.Errorf("pool.Used() = %d with the victim locked, want > %d", got, limit)
					}
					close(release)
					<-done
				}
				other.RecordPending(logentry.NewTicket(1, 1), []Range{makeSpan('\x02', 12<<10)})

				if !forced.Load() {
					t.Fatal("the relief did not run")
				}
				if got := pool.Used(); got > limit {
					t.Fatalf("pool.Used() = %d > %d with no lock held", got, limit)
				}
				if err := pool.CheckInvariants(); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

// pauseNextRead makes the next read release of a member of pool call pause
// while the read lock is still held.
func pauseNextRead(pool *Pool, pause func()) {
	var fired atomic.Bool
	pool.beforeReadRelease = func() {
		if fired.CompareAndSwap(false, true) {
			pause()
		}
	}
}

// A mutation of a history that runs as soon as Add releases it must find the
// history's bytes already charged.
func TestPoolAddChargesBeforeReleasingMember(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := memlimit.NewBudget(128 << 20)
		pool := NewPool(clock.Real{}, nil, WithPoolBudget(b))
		t.Cleanup(func() { _ = pool.Close() })
		h := NewCommitHistory(0)
		h.Add(1, []Range{makeSpan('\x01', 16<<10)})

		var ran bool
		pool.afterMemberRelease = func() {
			ran = true
			h.ResetFloor(2)
			if used, reserved := pool.Used(), b.Reserved(); used < 0 || reserved < 0 {
				t.Errorf("after ResetFloor inside Add: Used() = %d, Reserved() = %d, want >= 0", used, reserved)
			}
		}
		pool.Add(h)

		if !ran {
			t.Fatal("hook did not run")
		}
		if got, want := pool.Used(), h.Memory(); got != want || b.Reserved() != want {
			t.Fatalf("Used() = %d, Reserved() = %d, want %d", got, b.Reserved(), want)
		}
		if err := pool.CheckInvariants(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestPoolAddChargesAndRelievesPopulatedHistory(t *testing.T) {
	const limit = int64(64 << 10)
	b := memlimit.NewBudget(128 << 20)
	pool := NewPool(clock.Real{}, nil, WithPoolBudget(b), WithPoolLimit(limit), WithPoolSegmentFloor(4<<10))
	t.Cleanup(func() { _ = pool.Close() })

	small := NewCommitHistory(0)
	small.Add(1, []Range{makeSpan('\x01', 1<<10)})
	pool.Add(small)
	if got, want := pool.Used(), small.Memory(); got != want || b.Reserved() != want {
		t.Fatalf("under the cap: Used() = %d, Reserved() = %d, want %d", got, b.Reserved(), want)
	}

	big := NewCommitHistory(0)
	big.Add(1, []Range{makeSpan('\x02', 100<<10)})
	if big.Memory() <= limit {
		t.Fatalf("setup: big.Memory() = %d, want > %d", big.Memory(), limit)
	}
	pool.Add(big)
	if got := pool.Used(); got > limit || b.Reserved() != got {
		t.Fatalf("over the cap: Used() = %d, Reserved() = %d, want equal and <= %d", got, b.Reserved(), limit)
	}
	if _, _, abort := big.CheckConflict(0, 0, []Range{Point([]byte("\x01z"))}); !abort {
		t.Fatal("big history kept its segment over the cap")
	}
	if err := pool.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestPoolTrimRelievesExcess(t *testing.T) {
	const limit = int64(72 << 10)
	pool := NewPool(clock.Real{}, nil, WithPoolLimit(limit), WithPoolSegmentFloor(4<<10))
	t.Cleanup(func() { _ = pool.Close() })
	other := NewCommitHistory(0)
	victim := NewCommitHistory(0)
	pool.Add(other)
	pool.Add(victim)
	victim.Add(1, []Range{makeSpan('\x01', 40<<10)})

	// Release the victim without its relief, which leaves the excess that only
	// Trim can still find.
	victim.mu.Lock()
	other.RecordPending(logentry.NewTicket(1, 1), []Range{makeSpan('\x02', 12<<10)})
	victim.mu.unlockNoRelieve()
	if got := pool.Used(); got <= limit {
		t.Fatalf("setup: pool.Used() = %d, want > %d", got, limit)
	}

	pool.Trim()
	if got := pool.Used(); got > limit {
		t.Fatalf("pool.Used() = %d > %d after Trim", got, limit)
	}
	if err := pool.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

type hookedMonoClock struct {
	onMono func()
}

func (c *hookedMonoClock) WallNow() clock.Wall { return clock.Real{}.WallNow() }
func (c *hookedMonoClock) MonoNow() clock.Mono {
	if c.onMono != nil {
		c.onMono()
	}
	return clock.Real{}.MonoNow()
}

// A Trim that waits for one member must not keep another member from relieving
// its own excess.
func TestPoolTrimDoesNotBlockReliefOfOtherMembers(t *testing.T) {
	const limit = int64(64 << 10)
	synctest.Test(t, func(t *testing.T) {
		paused := make(chan struct{})
		release := make(chan struct{})
		var armed atomic.Bool
		clk := &hookedMonoClock{onMono: func() {
			if armed.CompareAndSwap(true, false) {
				close(paused)
				<-release
			}
		}}
		pool := NewPool(clk, nil, WithPoolLimit(limit), WithPoolSegmentFloor(4<<10))
		t.Cleanup(func() { _ = pool.Close() })
		trimmed := NewCommitHistory(0)
		writer := NewCommitHistory(0)
		pool.Add(trimmed)
		pool.Add(writer)

		// Trim reads the clock of trimmed while holding trimmed.mu.
		armed.Store(true)
		done := make(chan struct{})
		go func() {
			pool.Trim()
			close(done)
		}()
		<-paused

		writer.Add(1, []Range{makeSpan('\x01', 100<<10)})
		if got := pool.Used(); got > limit {
			t.Errorf("pool.Used() = %d > %d while Trim waits for another member", got, limit)
		}
		close(release)
		<-done
		if err := pool.CheckInvariants(); err != nil {
			t.Fatal(err)
		}
	})
}

// CheckInvariants of a Pool over its limit must neither drop segments nor ask a
// relief to run again.
func TestPoolCheckInvariantsOnlyReads(t *testing.T) {
	const limit = int64(72 << 10)
	pool := NewPool(clock.Real{}, nil, WithPoolLimit(limit), WithPoolSegmentFloor(4<<10))
	t.Cleanup(func() { _ = pool.Close() })
	other := NewCommitHistory(0)
	victim := NewCommitHistory(0)
	pool.Add(other)
	pool.Add(victim)
	victim.Add(1, []Range{makeSpan('\x01', 40<<10)})

	// Release the victim without its relief, which leaves the excess that any
	// relief could drop.
	victim.mu.Lock()
	other.RecordPending(logentry.NewTicket(1, 1), []Range{makeSpan('\x02', 12<<10)})
	victim.mu.unlockNoRelieve()
	before := pool.Used()
	if before <= limit {
		t.Fatalf("setup: pool.Used() = %d, want > %d", before, limit)
	}

	var wanted, relieved bool
	pool.beforeReadRelease = func() { wanted = wanted || pool.relieveWanted.Load() }
	pool.beforeRelieveUnlock = func() { relieved = true }
	if err := pool.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
	if wanted || pool.relieveWanted.Load() {
		t.Error("CheckInvariants asked for a relief")
	}
	if relieved {
		t.Error("CheckInvariants ran a relief")
	}
	if got := pool.Used(); got != before {
		t.Fatalf("pool.Used() = %d after CheckInvariants, want %d", got, before)
	}
}

// A Trim that finds the Pool over its limit drops expired segments before it
// lets a relief take a live one.
func TestPoolTrimDropsExpiredBeforeLiveSegments(t *testing.T) {
	const limit = int64(72 << 10)
	clk := &syntheticMonoClock{now: time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)}
	pool := NewPool(clk, nil, WithPoolLimit(limit), WithPoolSegmentFloor(4<<10))
	t.Cleanup(func() { _ = pool.Close() })
	live := NewCommitHistory(0)
	pool.Add(live)
	stale := NewCommitHistory(0, WithClock(clk.MonoNow))
	stale.Add(1, []Range{makeSpan('\x02', 12<<10)})
	clk.mono.Store(int64(Window))
	live.Add(1, []Range{makeSpan('\x01', 40<<10)})
	// Lock live while adopting stale (still aged exactly Window on clk) so
	// relief cannot touch live, leaving excess over limit until Trim expires stale.
	live.mu.Lock()
	pool.Add(stale)
	live.mu.unlockNoRelieve()
	if got := pool.Used(); got <= limit {
		t.Fatalf("setup: pool.Used() = %d, want > %d", got, limit)
	}
	clk.mono.Add(int64(time.Nanosecond))

	pool.Trim()
	if got := pool.Used(); got > limit {
		t.Fatalf("pool.Used() = %d > %d after Trim", got, limit)
	}
	if reason, _, abort := live.CheckConflict(0, 0, []Range{Point([]byte("\xffz"))}); abort {
		t.Fatalf("CheckConflict of the live member = %v, want its segment kept", reason)
	}
}

// Pending segments split at the member-scaled limit, so each relief drops only
// the oldest pending writes and the newest ones always stay.
func TestPoolPendingSegmentsSplitAtMemberScaledLimit(t *testing.T) {
	const (
		entries = 40
		newest  = 8
	)
	pool := NewPool(clock.Real{}, nil, WithPoolLimit(64<<10), WithPoolSegmentFloor(4<<10))
	t.Cleanup(func() { _ = pool.Close() })
	quiet := NewCommitHistory(0)
	leader := NewCommitHistory(0)
	pool.Add(quiet)
	pool.Add(leader)

	disjoint := []Range{Point([]byte("\xffz"))}
	for i := 1; i <= entries; i++ {
		leader.RecordPending(logentry.NewTicket(1, logentry.LSN(i)), []Range{makeSpan(byte(i), 2<<10)})
		snapshot := logentry.LSN(max(0, i-newest))
		if r, _, abort := leader.CheckConflict(0, snapshot, disjoint); abort && i > newest {
			t.Fatalf("after %d records: CheckConflict(%d) = %v, want the newest %d kept", i, snapshot, r, newest)
		}
	}
	if r, _, abort := leader.CheckConflict(0, 0, disjoint); !abort || r != HistoryLimit {
		t.Fatalf("CheckConflict(0) = (%v, %t), want HistoryLimit: nothing was dropped", r, abort)
	}
	if err := pool.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestPoolSharesMonoClockWithMembers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		ex := background.New(background.Options{Clock: v})
		pool := NewPool(v, func(err error) { t.Errorf("pool task failed: %v", err) })
		h := NewCommitHistory(0)
		pool.Add(h)
		pool.Start(ex)
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("pool.Close: %v", err)
			}
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})

		h.Add(1, points("\x01k"))
		// Advancing v by Window keeps the segment (strict > Window).
		if _, err := v.Advance(Window); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := h.Size(); got == 0 {
			t.Fatalf("segment dropped at exact Window; Size() = %d", got)
		}
		// One nanosecond later, both the member's clock and the trim task moved with v.
		if _, err := v.Advance(time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		if _, err := v.Advance(SegmentSpan); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := h.Size(); got != 0 {
			t.Fatalf("segment remained after Window+1ns on Pool's virtual clock; Size() = %d", got)
		}
		if r, _, abort := h.CheckConflict(0, 0, points("\x01k")); !abort || r != HistoryLimit {
			t.Fatalf("CheckConflict(0) = (%v, %t), want HistoryLimit", r, abort)
		}
	})
}

type wallOnlyClock struct {
	base *clock.Virtual
	wall atomic.Int64
}

func (c *wallOnlyClock) WallNow() clock.Wall {
	return c.base.WallNow().Add(time.Duration(c.wall.Load()))
}
func (c *wallOnlyClock) MonoNow() clock.Mono { return c.base.MonoNow() }

func TestPoolTrimIgnoresWallClockJump(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		clk := &wallOnlyClock{base: v}
		ex := background.New(background.Options{Clock: clk})
		pool := NewPool(clk, func(err error) { t.Errorf("pool task failed: %v", err) })
		h := NewCommitHistory(0)
		pool.Add(h)
		pool.Start(ex)
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("pool.Close: %v", err)
			}
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})

		h.Add(1, points("\x01k"))
		clk.wall.Store(int64(20 * 24 * time.Hour))
		synctest.Wait()
		if got := h.Size(); got == 0 {
			t.Fatalf("segment dropped after wall-only +20d jump; Size() = %d", got)
		}
		pool.Trim()
		if got := h.Size(); got == 0 {
			t.Fatalf("Pool.Trim dropped segment after wall-only +20d jump; Size() = %d", got)
		}
	})
}

type syntheticMonoClock struct {
	now  time.Time
	mono atomic.Int64
}

func (c *syntheticMonoClock) WallNow() clock.Wall { return clock.WallOf(c.now) }
func (c *syntheticMonoClock) MonoNow() clock.Mono {
	return clock.MonoFromElapsed(time.Duration(c.mono.Load()))
}

// TestPoolAddRebasesPopulatedHistoryClock verifies that adopting a history
// already populated on another monotonic clock origin neither freezes
// expiration forever nor drops fresh segments prematurely.
func TestPoolAddRebasesPopulatedHistoryClock(t *testing.T) {
	t.Run("synthetic_pool_clock_expires_after_window", func(t *testing.T) {
		clk := &syntheticMonoClock{now: time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)}
		pool := NewPool(clk, nil)
		t.Cleanup(func() { _ = pool.Close() })

		h := NewCommitHistory(0)
		h.Add(1, points("\x01k"))
		pool.Add(h)

		// Segment is fresh right after adoption.
		pool.Trim()
		if got := h.Size(); got == 0 {
			t.Fatal("fresh pre-Add segment dropped immediately after adoption onto synthetic clock")
		}
		// Advancing pool clock past Window drops the adopted segment.
		clk.mono.Add(int64(24 * time.Hour))
		pool.Trim()
		if got := h.Size(); got != 0 {
			t.Fatalf("after +24h on pool clock, pre-Add segment remained (Size()=%d)", got)
		}
	})

	t.Run("advanced_virtual_pool_clock_keeps_fresh_segment", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			if _, err := v.Advance(10 * time.Minute); err != nil {
				t.Fatal(err)
			}
			pool := NewPool(v, nil)
			t.Cleanup(func() { _ = pool.Close() })

			h := NewCommitHistory(0)
			h.Add(1, points("\x01k"))
			pool.Add(h)

			pool.Trim()
			if got := h.Size(); got == 0 {
				t.Fatal("fresh pre-Add segment dropped immediately on Pool.Trim() with advanced Virtual clock")
			}
			h.Add(2, points("\x01m"))
			if r, _, abort := h.CheckConflict(0, 0, points("\x01z")); abort {
				t.Fatalf("fresh pre-Add segment dropped on next Add: %v", r)
			}
			if _, err := v.Advance(Window + time.Second); err != nil {
				t.Fatal(err)
			}
			pool.Trim()
			if got := h.Size(); got != 0 {
				t.Fatalf("after Window+1s on Virtual clock, adopted segments remained (Size()=%d)", got)
			}
		})
	})

	t.Run("behind_frozen_virtual_pool_clock_expires_after_window", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			v := clock.NewVirtual(clock.Real{})
			v.Freeze()
			<-clock.NewElapsedTimer(10 * time.Minute).C()
			h := NewCommitHistory(0)
			h.Add(1, points("\x01a"))
			pool := NewPool(v, nil)
			t.Cleanup(func() { _ = pool.Close() })
			pool.Add(h)

			pool.Trim()
			if got := h.Size(); got == 0 {
				t.Fatal("fresh pre-Add segment dropped immediately on adoption onto behind frozen Virtual clock")
			}
			if _, err := v.Advance(Window + time.Second); err != nil {
				t.Fatal(err)
			}
			pool.Trim()
			if got := h.Size(); got != 0 {
				t.Fatalf("after Window+1s on behind frozen Virtual clock, Size()=%d, want 0", got)
			}
		})
	})
}

// TestPoolAddRebasesPendingSegmentClock verifies that pending[i].firstAt is
// rebased onto the pool's monotonic clock origin on Pool.Add so subsequent
// pending records split at segSpan in both clock directions.
func TestPoolAddRebasesPendingSegmentClock(t *testing.T) {
	const segSpan = 10 * time.Second
	for _, tc := range []struct {
		name      string
		oldStart  time.Duration
		poolStart time.Duration
	}{
		{name: "pool_clock_behind", oldStart: 10 * time.Minute, poolStart: 0},
		{name: "pool_clock_ahead", oldStart: 0, poolStart: 10 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			oldClk := &syntheticMonoClock{now: time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)}
			oldClk.mono.Store(int64(tc.oldStart))
			poolClk := &syntheticMonoClock{now: time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)}
			poolClk.mono.Store(int64(tc.poolStart))
			pool := NewPool(poolClk, nil)
			t.Cleanup(func() { _ = pool.Close() })

			h := NewCommitHistory(0, WithSegmentSpan(segSpan), WithClock(oldClk.MonoNow))
			h.RecordPending(logentry.NewTicket(1, 1), points("\x01a"))
			if len(h.pending) != 1 {
				t.Fatalf("setup: len(pending) = %d, want 1", len(h.pending))
			}

			pool.Add(h)
			poolClk.mono.Store(int64(tc.poolStart + segSpan - time.Nanosecond))
			h.RecordPending(logentry.NewTicket(1, 2), points("\x01b"))
			if len(h.pending) != 1 {
				t.Fatalf("at segSpan-1ns on pool clock, len(pending) = %d, want 1", len(h.pending))
			}

			poolClk.mono.Store(int64(tc.poolStart + segSpan))
			h.RecordPending(logentry.NewTicket(1, 3), points("\x01c"))
			if len(h.pending) != 2 {
				t.Fatalf("at segSpan on pool clock, len(pending) = %d, want 2", len(h.pending))
			}
			if err := pool.CheckInvariants(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
