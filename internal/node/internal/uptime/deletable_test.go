package uptime_test

import (
	"errors"
	"io/fs"
	"math"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
)

type shiftClock struct {
	base   *clock.Virtual
	offset atomic.Int64
}

func (c *shiftClock) WallNow() clock.Wall {
	return c.base.WallNow().Add(time.Duration(c.offset.Load()))
}
func (c *shiftClock) MonoNow() clock.Mono { return c.base.MonoNow() }
func (c *shiftClock) shift(d time.Duration) {
	c.offset.Add(int64(d))
}

func TestDeletableUpToClockAheadAndCorrection(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &manualClock{now: t0}
	fsys := vfs.NewMem()
	if err := fsys.Mkdir("data"); err != nil {
		t.Fatal(err)
	}
	tr, err := uptime.Open(fsys, "data", clk, false)
	if err != nil {
		t.Fatal(err)
	}

	// New database starts with D = W, then W jumps 20 days ahead immediately.
	clk.set(t0.Add(20 * 24 * time.Hour))
	if got, want := tr.DeletableUpTo(), ids.EpochMicrosOf(t0); got != want {
		t.Fatalf("right after +20d jump: DeletableUpTo = %v, want %v", got.Time(), want.Time())
	}

	// Run 30 minutes (reading every minute): D gains 25 * 30m = 12h30m, nowhere near 7 days or 20 days.
	for range 30 {
		clk.advance(time.Minute)
		_ = tr.DeletableUpTo()
	}
	wantD := t0.Add(25 * 30 * time.Minute)
	if got := tr.DeletableUpTo(); got != ids.EpochMicrosOf(wantD) {
		t.Fatalf("after 30m with W 20d ahead: DeletableUpTo = %v, want %v", got.Time(), wantD)
	}

	// Correct W back to real time (t0 + 30m). D stands at t0 + 12h30m, but
	// DeletableUpTo returns min(W, D) = W so newly written 1h-TTL data survives.
	corrected := t0.Add(30 * time.Minute)
	clk.set(corrected)
	if got := tr.DeletableUpTo(); got != ids.EpochMicrosOf(corrected) {
		t.Fatalf("after correction: DeletableUpTo = %v, want W=%v", got.Time(), corrected)
	}
	// If W jumps ahead again by 2 hours immediately (0 monotonic time elapsed),
	// D stands at wantD (not reset to corrected and not advancing without delta_M).
	clk.set(corrected.Add(2 * time.Hour))
	if got := tr.DeletableUpTo(); got != ids.EpochMicrosOf(corrected.Add(2*time.Hour)) {
		t.Fatalf("W below standing D: DeletableUpTo = %v, want %v", got.Time(), corrected.Add(2*time.Hour))
	}
	clk.set(t0.Add(48 * time.Hour))
	if got := tr.DeletableUpTo(); got != ids.EpochMicrosOf(wantD) {
		t.Fatalf("W above standing D without delta_M: DeletableUpTo = %v, want %v", got.Time(), wantD)
	}
}

func TestDeletableUpToCatchesUpAfterStepAt25x(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &manualClock{now: t0}
	tr, err := uptime.Open(nil, "", clk, true)
	if err != nil {
		t.Fatal(err)
	}

	// W steps 10 hours ahead at once (for example after sleep).
	target := t0.Add(10 * time.Hour)
	clk.set(target)
	if got := tr.DeletableUpTo(); got != ids.EpochMicrosOf(t0) {
		t.Fatalf("at 0m: DeletableUpTo = %v, want %v", got.Time(), t0)
	}

	// After 23 minutes, D gained 23*25 = 575m < 600m (10h).
	clk.advance(23 * time.Minute)
	want23 := t0.Add(23 * 25 * time.Minute)
	if got := tr.DeletableUpTo(); got != ids.EpochMicrosOf(want23) {
		t.Fatalf("at 23m: DeletableUpTo = %v, want %v", got.Time(), want23)
	}

	// After 2 more minutes (total 25m -> 625m budget vs 625m elapsed on W):
	// D catches up exactly to W (never exceeds W).
	clk.advance(2 * time.Minute)
	wantW := target.Add(25 * time.Minute)
	if got := tr.DeletableUpTo(); got != ids.EpochMicrosOf(wantW) {
		t.Fatalf("at 25m: DeletableUpTo = %v, want W=%v", got.Time(), wantW)
	}
}

func TestDeletableUpToDoesNotSaveUpBudget(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &manualClock{now: t0}
	tr, err := uptime.Open(nil, "", clk, true)
	if err != nil {
		t.Fatal(err)
	}

	// 8 hours of normal running: unused 25x budget must NOT accumulate.
	for range 8 {
		clk.advance(time.Hour)
		_ = tr.DeletableUpTo()
	}
	goodEnd := t0.Add(8 * time.Hour)
	if got := tr.DeletableUpTo(); got != ids.EpochMicrosOf(goodEnd) {
		t.Fatalf("after 8h normal running: DeletableUpTo = %v, want %v", got.Time(), goodEnd)
	}

	// Jump W 8 days ahead with 0 monotonic progress: D must NOT jump.
	clk.set(goodEnd.Add(8 * 24 * time.Hour))
	if got := tr.DeletableUpTo(); got != ids.EpochMicrosOf(goodEnd) {
		t.Fatalf("after +8d jump following 8h good running: DeletableUpTo = %v, want %v", got.Time(), goodEnd)
	}
	// Advance 1 minute: D gains only 25 minutes.
	clk.advance(time.Minute)
	want := goodEnd.Add(25 * time.Minute)
	if got := tr.DeletableUpTo(); got != ids.EpochMicrosOf(want) {
		t.Fatalf("after +1m post-jump: DeletableUpTo = %v, want %v", got.Time(), want)
	}
}

func TestDeletableUpToPersistsAndMissingFileStartsAtW(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	fsys := vfs.NewMem()
	if err := fsys.Mkdir("data"); err != nil {
		t.Fatal(err)
	}
	clk := &manualClock{now: t0}
	tr, err := uptime.Open(fsys, "data", clk, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.Save(); err != nil {
		t.Fatal(err)
	}

	// Reopen with W 10 days ahead: D is loaded from the file (10d behind W).
	clk.set(t0.Add(10 * 24 * time.Hour))
	reopened, err := uptime.Open(fsys, "data", clk, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := reopened.DeletableUpTo(); got != ids.EpochMicrosOf(t0) {
		t.Fatalf("reopened with file: DeletableUpTo = %v, want persisted D=%v", got.Time(), t0)
	}

	// Remove the uptime file (simulating new DB, restore, or clone): D starts at W.
	if err := fsys.Remove(filepath.Join("data", uptime.FileName)); err != nil {
		t.Fatal(err)
	}
	fresh, err := uptime.Open(fsys, "data", clk, false)
	if err != nil {
		t.Fatal(err)
	}
	wantW := t0.Add(10 * 24 * time.Hour)
	if got := fresh.DeletableUpTo(); got != ids.EpochMicrosOf(wantW) {
		t.Fatalf("reopened without file: DeletableUpTo = %v, want W=%v", got.Time(), wantW)
	}
}

func TestDeletableUpToWaitForAndEdgeCases(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := &manualClock{now: t0}
	tr, err := uptime.Open(nil, "", clk, true)
	if err != nil {
		t.Fatal(err)
	}

	// Both W and D reached deadline.
	if got := tr.WaitFor(ids.EpochMicrosOf(t0)); got != 0 {
		t.Fatalf("WaitFor(now) = %s, want 0", got)
	}
	// W before deadline by 12s -> 12s.
	if got := tr.WaitFor(ids.EpochMicrosOf(t0.Add(12 * time.Second))); got != 12*time.Second {
		t.Fatalf("WaitFor(+12s) = %s, want 12s", got)
	}
	// W before deadline by 2h -> capped at SaveInterval (1m).
	if got := tr.WaitFor(ids.EpochMicrosOf(t0.Add(2 * time.Hour))); got != uptime.SaveInterval {
		t.Fatalf("WaitFor(+2h) = %s, want %s", got, uptime.SaveInterval)
	}

	// Step W 10h ahead so W >= deadline while D stays at t0.
	clk.set(t0.Add(10 * time.Hour))
	// Deadline 50s ahead of D -> 50s/25 = 2s.
	if got := tr.WaitFor(ids.EpochMicrosOf(t0.Add(50 * time.Second))); got != 2*time.Second {
		t.Fatalf("WaitFor(D+50s) = %s, want 2s", got)
	}
	// Non-multiple-of-25 remainders round up so sleeping WaitFor reaches deadline on the first wake.
	dlRem24 := ids.EpochMicrosOf(t0.Add(50*time.Second + 24*time.Microsecond))
	wantRem24 := 2*time.Second + time.Microsecond
	if got := tr.WaitFor(dlRem24); got != wantRem24 {
		t.Fatalf("WaitFor(D+50s+24us) = %s, want %s", got, wantRem24)
	}
	dlRem1 := ids.EpochMicrosOf(t0.Add(50*time.Second + time.Microsecond))
	if got := tr.WaitFor(dlRem1); got != wantRem24 {
		t.Fatalf("WaitFor(D+50s+1us) = %s, want %s", got, wantRem24)
	}
	// Overflow-safe cap on extreme deadline differences.
	if got := tr.WaitFor(ids.EpochMicros(math.MaxInt64)); got != uptime.SaveInterval {
		t.Fatalf("WaitFor(MaxInt64) = %s, want %s", got, uptime.SaveInterval)
	}
	// Sleeping the WaitFor duration for D+50s+24us reaches deadline on the first wake.
	clk.advance(wantRem24)
	if got := tr.DeletableUpTo(); got < dlRem24 {
		t.Fatalf("after sleeping WaitFor(%s): DeletableUpTo = %d, want >= %d", wantRem24, got, dlRem24)
	}
	if got := tr.WaitFor(dlRem24); got != 0 {
		t.Fatalf("after sleeping WaitFor(%s): WaitFor = %s, want 0", wantRem24, got)
	}
	// Reset baseline for remaining checks using a fresh tracker.
	clk = &manualClock{now: t0}
	tr, err = uptime.Open(nil, "", clk, true)
	if err != nil {
		t.Fatal(err)
	}
	clk.set(t0.Add(10 * time.Hour))
	// Deadline 10s ahead of D -> 10s/25 = 400ms, clamped to minimum 1s.
	if got := tr.WaitFor(ids.EpochMicrosOf(t0.Add(10 * time.Second))); got != time.Second {
		t.Fatalf("WaitFor(D+10s) = %s, want 1s", got)
	}
	// Deadline 2h ahead of D -> 2h/25 = 4m48s, capped at 1m.
	if got := tr.WaitFor(ids.EpochMicrosOf(t0.Add(2 * time.Hour))); got != uptime.SaveInterval {
		t.Fatalf("WaitFor(D+2h) = %s, want %s", got, uptime.SaveInterval)
	}

	// Sub-microsecond monotonic reads accumulate without truncation.
	for range 1000 {
		clk.advance(500 * time.Nanosecond)
		_ = tr.Now()
	}
	// 500us elapsed * 25 = 12.5ms gained on D.
	wantSub := t0.Add(12500 * time.Microsecond)
	if got := tr.DeletableUpTo(); got != ids.EpochMicrosOf(wantSub) {
		t.Fatalf("after 1000x500ns reads: DeletableUpTo = %v, want %v", got.Time(), wantSub)
	}

	// Huge deltaM does not overflow int64 multiplication.
	clk.setMono(math.MaxInt64 / 2)
	if got := tr.DeletableUpTo(); got != ids.EpochMicrosOf(clk.WallNow().Time()) {
		t.Fatalf("after huge deltaM: DeletableUpTo = %v, want W=%v", got.Time(), clk.WallNow().Time())
	}
}

func TestDeletableUpToNegativeEpochRoundTrip(t *testing.T) {
	want := ids.EpochMicros(-1_234_567)
	enc, err := uptime.Encode(uptime.State{
		TimelineID:    uptime.TimelineID{9},
		Uptime:        time.Second,
		DeletableUpTo: want,
	})
	if err != nil {
		t.Fatal(err)
	}
	dec, err := uptime.Decode(enc)
	if err != nil {
		t.Fatal(err)
	}
	if dec.DeletableUpTo != want {
		t.Fatalf("decoded DeletableUpTo = %d, want %d", dec.DeletableUpTo, want)
	}
}

func TestInMemoryStartAdvancesDeletableEveryMinuteWithoutFile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		if err := fsys.Mkdir("data"); err != nil {
			t.Fatal(err)
		}
		v := clock.NewVirtual(clock.Real{})
		sc := &shiftClock{base: v}
		t0 := ids.EpochMicrosOf(sc.WallNow().Time()).Time()
		tr, err := uptime.Open(fsys, "data", sc, true)
		if err != nil {
			t.Fatal(err)
		}
		ex := background.New(background.Options{Clock: v, Stepped: true})
		t.Cleanup(func() {
			if err := tr.Close(); err != nil {
				t.Error(err)
			}
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		tr.Start(ex, func(err error) { t.Errorf("unexpected stop: %v", err) })

		// Step W ahead by 10 hours without calling DeletableUpTo for 10 minutes.
		sc.shift(10 * time.Hour)
		for range 10 {
			if _, err := v.Advance(time.Minute); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
		}
		// Because the in-memory save task ticked every minute, D already gained 10 * 25m = 250m.
		wantD := t0.Add(10 * 25 * time.Minute)
		if got := tr.DeletableUpTo(); got != ids.EpochMicrosOf(wantD) {
			t.Fatalf("in-memory DeletableUpTo after 10m = %v, want %v", got.Time(), wantD)
		}
		if _, err := fsys.Stat(filepath.Join("data", uptime.FileName)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("in-memory mode wrote uptime file: err=%v", err)
		}
	})
}
