package statstore

import (
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/opt"
)

type wallShiftClock struct {
	base   *clock.Virtual
	mu     sync.Mutex
	offset time.Duration
}

func (c *wallShiftClock) Now() time.Time {
	c.mu.Lock()
	off := c.offset
	c.mu.Unlock()
	return c.base.Now().Add(off)
}

func (c *wallShiftClock) MonoNow() clock.Mono { return c.base.MonoNow() }

func (c *wallShiftClock) setOffset(d time.Duration) {
	c.mu.Lock()
	c.offset = d
	c.mu.Unlock()
}

func TestStatstoreFuturePeriodIgnoredForAgeAndSizeAndDiskFullCutMovesBack(t *testing.T) {
	t.Run("age_uses_deletable_up_to_not_future_period", func(t *testing.T) {
		p2026 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)))
		p2026Old := p2026 - ids.StatsPeriodStart(RetentionPeriod.Microseconds()+ids.StatsPeriodMicros)
		p2030 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(time.Date(2030, 6, 1, 12, 0, 0, 0, time.UTC)))

		term := leaderTerm{
			periodBytes: map[ids.StatsPeriodStart]int64{
				p2026Old: 100,
				p2026:    100,
				p2030:    100,
			},
			persistedBytes: 300,
		}
		// With deletable == p2026, p2026Old is >14d old so it is evicted
		// (target is the first period to keep, p2026Old + 10m), while p2026 stays.
		wantTarget := p2026Old + ids.StatsPeriodStart(ids.StatsPeriodMicros)
		target, ok := term.computeEvictionTargetLocked(p2026, p2026).Get()
		if !ok || target != wantTarget {
			t.Fatalf("with deletable=2026: target=(%d, %v), want (%d, true)", target, ok, wantTarget)
		}
		// When D is 2 days behind p2026, p2026Old (14d10m before p2026, so 12d10m
		// before D) is NOT yet age-expired.
		dBehind := p2026 - ids.StatsPeriodStart(2*24*time.Hour/time.Microsecond)
		if got := term.computeEvictionTargetLocked(p2026, dBehind); got.IsSome() {
			t.Fatalf("with D 2d behind: target=%v, want None", got)
		}
	})

	t.Run("size_loop_ignores_future_period_bytes_and_ignores_D", func(t *testing.T) {
		p0 := ids.StatsPeriodStart(0)
		p1 := p0 + ids.StatsPeriodStart(ids.StatsPeriodMicros)
		p2 := p1 + ids.StatsPeriodStart(ids.StatsPeriodMicros)
		pFuture := p2 + ids.StatsPeriodStart(365*24*time.Hour/time.Microsecond)

		term := leaderTerm{
			periodBytes: map[ids.StatsPeriodStart]int64{
				p0:      70 << 20,
				p1:      50 << 20,
				p2:      1 << 20,
				pFuture: 100 << 20, // pushes total to 221 MiB, but present total is only 121 MiB
			},
			persistedBytes: 221 << 20,
		}
		// Present bytes (p0+p1+p2 = 121 MiB) <= 128 MiB -> no size eviction.
		if got := term.computeEvictionTargetLocked(p2, p0); got.IsSome() {
			t.Fatalf("future period triggered size eviction: target=%v, want None", got)
		}
		// Add 10 MiB to p2 (present total = 131 MiB > 128 MiB) -> size eviction triggers
		// immediately even with deletable=p0 (D behind W).
		term.periodBytes[p2] += 10 << 20
		term.persistedBytes += 10 << 20
		target, ok := term.computeEvictionTargetLocked(p2, p0).Get()
		if !ok || target != p1 {
			t.Fatalf("over 128 MiB with D behind: target=(%d, %v), want (%d, true)", target, ok, p1)
		}
	})

	t.Run("diskFullCut_moves_back_when_clock_steps_back", func(t *testing.T) {
		ts := newTestShard(t, testBase)
		sc := &wallShiftClock{base: ts.clk}
		st := ts.coord.shards[ts.id]
		st.clk = sc
		st.cfg.LeaderTime = sc.Now
		ts.coord.clk = sc

		rec := ts.coord.Recorder(ts.id)
		pNow := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
		pFuture := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase.Add(2 * time.Hour)))

		// Record a statement at +2h while disk is full so diskFullCut advances to pFuture.
		sc.setOffset(2 * time.Hour)
		ts.storeDisk(true)
		ts.coord.OnDiskTransition(ts.diskState())
		rec.RecordStatement(makeSample(pFuture, "app.future", 1, "SELECT 1", 10, "t1", 0, opt.None[string]()))
		ts.ex.RunUntilQuiet()

		st.mu.Lock()
		tm, _ := st.term.Get()
		if tm.diskFullCut != pFuture {
			got := tm.diskFullCut
			st.mu.Unlock()
			t.Fatalf("setup diskFullCut = %d, want %d", got, pFuture)
		}
		st.mu.Unlock()

		// Step wall clock back to testBase while disk stays full: diskFullCut must
		// move back to pNow so statements recorded at pNow remain visible.
		sc.setOffset(0)
		rec.RecordStatement(makeSample(pNow, "app.now", 2, "SELECT 2", 10, "t2", 0, opt.None[string]()))
		st.mu.Lock()
		tm, _ = st.term.Get()
		gotCut := tm.diskFullCut
		st.mu.Unlock()
		if gotCut != pNow {
			t.Fatalf("after backward clock step while disk full: diskFullCut = %d, want %d", gotCut, pNow)
		}
		rows := ts.readAll(t)
		found := false
		for _, r := range rows {
			if stmt, ok := r.Value.Statement.Get(); ok && stmt == "SELECT 2" {
				found = true
			}
		}
		if !found {
			t.Fatalf("SELECT 2 hidden after backward step while disk full: rows=%+v", rows)
		}

		// Also verify OnDiskTransition recovery clamps diskFullCut back when time moved back.
		sc.setOffset(3 * time.Hour)
		pFuture2 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase.Add(3 * time.Hour)))
		rec.RecordStatement(makeSample(pFuture2, "app.future2", 3, "SELECT 3", 10, "t3", 0, opt.None[string]()))
		sc.setOffset(0)
		ts.storeDisk(false)
		ts.coord.OnDiskTransition(ts.diskState())
		st.mu.Lock()
		tm, _ = st.term.Get()
		gotCut = tm.diskFullCut
		st.mu.Unlock()
		if gotCut > pNow {
			t.Fatalf("after recovery following backward step: diskFullCut = %d, want <= %d", gotCut, pNow)
		}
	})
}

func TestStatstoreUsesUptimeDeletableUpTo(t *testing.T) {
	ts := newTestShard(t, testBase)
	sc := &wallShiftClock{base: ts.clk}
	tr, err := uptime.Open(nil, "", sc, true)
	if err != nil {
		t.Fatal(err)
	}
	ts.coord.clk = sc
	ts.coord.shards[ts.id].clk = sc
	ts.coord.shards[ts.id].cfg.LeaderTime = sc.Now
	ts.coord.shards[ts.id].deletableUpTo = tr.DeletableUpTo
	pOld := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
	k, v := encodeRowKV(t, pOld, 1, "SELECT ?", 1)
	ts.appendRawMutations(t, testBase, []logentry.Mutation{
		logentry.TablePut{Key: k, Value: v},
	})
	ts.coord.OnSteppedDown(ts.id)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.coord.OnBecameLeader(ts.id)
	ts.ex.RunUntilQuiet()
	if got := ts.coord.Metrics()[0].Bytes; got == 0 {
		t.Fatal("setup: statstore did not load persisted period")
	}

	// Step W 20 days ahead while D stays at testBase.
	sc.setOffset(20 * 24 * time.Hour)
	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()
	if got := ts.coord.Metrics()[0].Bytes; got == 0 {
		t.Fatal("statstore evicted period while D stayed behind W")
	}
}
