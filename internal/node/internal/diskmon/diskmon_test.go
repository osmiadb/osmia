package diskmon

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

type syncBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuf) events(t *testing.T) []string {
	t.Helper()
	b.mu.Lock()
	data := bytes.Clone(b.buf.Bytes())
	b.mu.Unlock()
	var out []string
	for line := range bytes.SplitSeq(bytes.TrimSpace(data), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var rec struct {
			Event string `json:"event"`
		}
		if err := json.Unmarshal(line, &rec); err != nil {
			t.Fatalf("unmarshal log line %q: %v", line, err)
		}
		out = append(out, rec.Event)
	}
	return out
}

func newTestFS(avail *atomic.Uint64, errPtr *atomic.Pointer[error]) vfs.FS {
	return &vfstest.HookFS{
		Base: vfs.NewMem(),
		OnStatfs: func(_ vfs.FS, _ string) (vfs.DiskSpace, error) {
			if ep := errPtr.Load(); ep != nil && *ep != nil {
				return vfs.DiskSpace{}, *ep
			}
			return vfs.DiskSpace{Avail: avail.Load(), Total: 1 << 50}, nil
		},
	}
}

func TestStopBytesFormulaAndUnsupportedOrInMemory(t *testing.T) {
	vc := clock.NewVirtual(clock.Real{})
	var avail atomic.Uint64
	avail.Store(1 << 40)
	var statErr atomic.Pointer[error]
	fsys := newTestFS(&avail, &statErr)

	wantBase := uint64(columnar.DefaultTargetFileBytes) + uint64(stream.DefaultSegmentSize) + TxLimitBytes + ReservedMarginBytes
	refMax := int64(5 << 20)

	m := New(Config{
		FS:            fsys,
		Dir:           "data",
		InMemory:      false,
		Clock:         vc,
		Logger:        nil,
		StopOnFailure: func(error) {},
		KVStores:      nil,
		RefStepMax:    func() int64 { return refMax },
		DataShards:    nil,
	})
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	if got, want := uint64(m.StopBytes()), wantBase+uint64(refMax); got != want {
		t.Fatalf("StopBytes = %d, want %d", got, want)
	}
	if free, ok := m.FreeBytes().Get(); !ok || uint64(free) != 1<<40 {
		t.Fatalf("FreeBytes = (%d, %v), want (%d, true)", free, ok, uint64(1<<40))
	}

	// ErrUnsupported clears threshold and free bytes.
	unsup := errors.ErrUnsupported
	statErr.Store(&unsup)
	if err := m.Refresh(); err != nil {
		t.Fatalf("Refresh(ErrUnsupported) = %v, want nil", err)
	}
	if m.StopBytes() != 0 || m.FreeBytes().IsSome() || m.IsDiskFull() || m.DiskSpaceLow() {
		t.Fatalf("after ErrUnsupported snapshot = %+v, want all zero/false/None", m.Snapshot())
	}

	// InMemory always stays at 0/None/false.
	memMon := New(Config{
		FS:            nil,
		Dir:           "",
		InMemory:      true,
		Clock:         vc,
		Logger:        nil,
		StopOnFailure: func(error) {},
		KVStores:      nil,
		RefStepMax:    func() int64 { return refMax },
		DataShards:    nil,
	})
	if err := memMon.Refresh(); err != nil {
		t.Fatal(err)
	}
	if memMon.StopBytes() != 0 || memMon.FreeBytes().IsSome() || memMon.IsDiskFull() || memMon.DiskSpaceLow() {
		t.Fatalf("in-memory snapshot = %+v, want all zero/false/None", memMon.Snapshot())
	}
}

type stepClock struct {
	mu      sync.Mutex
	now     time.Time
	elapsed time.Duration
}

func newStepClock(t time.Time) *stepClock { return &stepClock{now: t} }

func (c *stepClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.now)
}

func (c *stepClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.elapsed)
}

func (c *stepClock) After(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	ch <- c.WallNow().Time().Add(d)
	return ch
}

func (c *stepClock) Advance(d time.Duration) (time.Time, error) {
	if d < 0 {
		return time.Time{}, errors.New("stepClock.Advance requires non-negative duration")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	c.elapsed += d
	return c.now, nil
}

func (c *stepClock) JumpWall(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestDiskFullTransitionsForecastHysteresisAndBackwardClock(t *testing.T) {
	vc := newStepClock(time.Unix(1_700_000_000, 0).UTC())
	var avail atomic.Uint64
	var statErr atomic.Pointer[error]
	fsys := newTestFS(&avail, &statErr)
	var buf syncBuf
	logger := logging.New(&buf, slog.LevelInfo)

	m := New(Config{
		FS:            fsys,
		Dir:           "data",
		InMemory:      false,
		Clock:         vc,
		Logger:        logger,
		StopOnFailure: func(error) {},
		KVStores:      nil,
		RefStepMax:    func() int64 { return 0 },
		DataShards:    nil,
	})
	stop := uint64(columnar.DefaultTargetFileBytes) + uint64(stream.DefaultSegmentSize) + TxLimitBytes + ReservedMarginBytes

	// Seed ring at stop + 100 GiB.
	const giB = uint64(1 << 30)
	avail.Store(stop + 100*giB)
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	if m.IsDiskFull() || m.DiskSpaceLow() {
		t.Fatalf("initial snapshot = %+v, want healthy", m.Snapshot())
	}

	// A brief burst shorter than SampleInterval does not trigger a false
	// 72h forecast warning while free space remains well above stop.
	if _, err := vc.Advance(200 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	avail.Store(stop + 100*giB - (1 << 20))
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	if m.DiskSpaceLow() {
		t.Fatalf("200ms drop triggered DiskSpaceLow before SampleInterval elapsed: %+v", m.Snapshot())
	}

	// After 30m, drop 720 MiB (rate 1440 MiB/h): ETA = 101680/1440 = 70.61h <= 72h -> enters disk_space_low.
	if _, err := vc.Advance(30*time.Minute - 200*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	avail.Store(stop + 100*giB - (720 << 20))
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	if !m.DiskSpaceLow() || m.IsDiskFull() {
		t.Fatalf("at <=72h ETA snapshot = %+v, want low=true full=false", m.Snapshot())
	}

	// Advance SampleInterval (total dt = 0.515625h, still inside the 1h window
	// anchored at t0) with net drop 700 MiB -> ETA = 74.91h (72h..76h) -> stays low.
	if _, err := vc.Advance(SampleInterval); err != nil {
		t.Fatal(err)
	}
	avail.Store(stop + 100*giB - (700 << 20))
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	if !m.DiskSpaceLow() {
		t.Fatalf("at ~74.91h ETA (hysteresis band) DiskSpaceLow became false")
	}

	// Advance SampleInterval (total dt = 0.53125h) with net drop 690 MiB -> ETA = 78.31h > 76h -> exits low.
	if _, err := vc.Advance(SampleInterval); err != nil {
		t.Fatal(err)
	}
	avail.Store(stop + 100*giB - (690 << 20))
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	if m.DiskSpaceLow() {
		t.Fatalf("at ~78.31h ETA (>76h exit horizon) DiskSpaceLow stayed true")
	}

	// Enter DISK_FULL and verify enter and recovery callbacks run outside mu.
	var entered, recovered atomic.Int32
	enter := func(g TransitionGen) {
		if !g.Full() {
			return
		}
		if !m.IsDiskFull() || m.State() != g {
			t.Error("enter callback observed IsDiskFull=false")
		}
		// Registering a callback inside enter proves mu is not held.
		m.OnTransition(func(TransitionGen) {})
		entered.Add(1)
	}
	m.OnTransition(enter)
	m.OnRecover(func() {
		if m.IsDiskFull() {
			t.Error("recovery callback observed IsDiskFull=true")
		}
		// Registering a callback inside recovery proves mu is not held.
		m.OnRecover(func() {})
		recovered.Add(1)
	})
	resumedBefore := testport.SceneCount(testport.DiskFullResumed)
	avail.Store(stop - 1)
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	if !m.IsDiskFull() || !m.DiskSpaceLow() || entered.Load() != 1 {
		t.Fatalf("below stop snapshot=%+v entered=%d, want full=true low=true entered=1", m.Snapshot(), entered.Load())
	}
	// Second refresh while still full emits no duplicate transition.
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	if entered.Load() != 1 {
		t.Fatalf("duplicate refresh while full fired the enter transition %d times, want 1", entered.Load())
	}
	avail.Store(stop + 100*giB)
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	if m.IsDiskFull() || m.DiskSpaceLow() || recovered.Load() != 1 {
		t.Fatalf("after recovery snapshot=%+v recovered=%d, want healthy and recovered=1", m.Snapshot(), recovered.Load())
	}
	if testport.Enabled && testport.SceneCount(testport.DiskFullResumed)-resumedBefore != 1 {
		t.Fatalf("disk_full_resumed scene delta = %d, want 1", testport.SceneCount(testport.DiskFullResumed)-resumedBefore)
	}

	gotEvents := buf.events(t)
	wantEvents := []string{
		"disk_space_low",
		"disk_space_recovered",
		"writes_rejected",
		"disk_space_low",
		"writes_resumed",
		"disk_space_recovered",
	}
	if len(gotEvents) != len(wantEvents) {
		t.Fatalf("events = %v, want %v", gotEvents, wantEvents)
	}
	for i := range wantEvents {
		if gotEvents[i] != wantEvents[i] {
			t.Fatalf("events[%d] = %q (all %v), want %v", i, gotEvents[i], gotEvents, wantEvents)
		}
	}
}

func TestSampleRingWindowCapacityAndHysteresisExactMath(t *testing.T) {
	var r sampleRing
	for i := range ForecastSlots + 5 {
		r.update(clock.MonoFromElapsed(time.Duration(i)*SampleInterval), signedBytes{mag: uint64(1000 - i)})
	}
	if r.len != ForecastSlots {
		t.Fatalf("ring len = %d, want %d", r.len, ForecastSlots)
	}
	if got, want := r.at(0).at, clock.MonoFromElapsed(5*SampleInterval); got != want {
		t.Fatalf("oldest ring sample = %v, want %v", got, want)
	}
	// A sample closer than SampleInterval to the newest sample is ignored.
	newest := r.at(r.len - 1)
	r.update(newest.at.Add(SampleInterval-time.Nanosecond), signedBytes{mag: 1})
	if r.len != ForecastSlots || r.at(r.len-1) != newest {
		t.Fatalf("ring accepted sample before SampleInterval elapsed: len=%d newest=%+v", r.len, r.at(r.len-1))
	}
	// Advancing past ForecastWindow drops samples outside the 1h window.
	later := newest.at.Add(ForecastWindow + SampleInterval)
	r.update(later, signedBytes{mag: 500})
	if r.len != 1 || r.at(0).at != later {
		t.Fatalf("ring after >ForecastWindow jump = (len=%d oldest=%v), want (1, %v)", r.len, r.at(0).at, later)
	}
	// Exact 72h boundary and 76h boundary with 128-bit arithmetic.
	if !withinHorizon(72, 1, time.Hour, ForecastEntryHorizon) {
		t.Fatal("exact 72h ETA should enter disk_space_low")
	}
	if withinHorizon(73, 1, time.Hour, ForecastEntryHorizon) {
		t.Fatal("73h ETA should not enter disk_space_low")
	}
	if !withinHorizon(76, 1, time.Hour, ForecastExitHorizon) {
		t.Fatal("exact 76h ETA should stay inside hysteresis")
	}
	if withinHorizon(77, 1, time.Hour, ForecastExitHorizon) {
		t.Fatal("77h ETA should exit disk_space_low")
	}
	// Large values that would overflow 64-bit multiplication.
	const big = uint64(1) << 50
	if !withinHorizon(big, big/72+1, time.Hour, ForecastEntryHorizon) {
		t.Fatal("128-bit withinHorizon failed on large margin")
	}
}

func TestForecastIgnoresWallJumps(t *testing.T) {
	const giB = uint64(1 << 30)
	stop := uint64(columnar.DefaultTargetFileBytes) + uint64(stream.DefaultSegmentSize) + TxLimitBytes + ReservedMarginBytes

	newMon := func(t *testing.T) (*Monitor, *stepClock, *atomic.Uint64) {
		t.Helper()
		vc := newStepClock(time.Unix(1_700_000_000, 0).UTC())
		var avail atomic.Uint64
		var statErr atomic.Pointer[error]
		m := New(Config{
			FS:            newTestFS(&avail, &statErr),
			Dir:           "data",
			InMemory:      false,
			Clock:         vc,
			Logger:        nil,
			StopOnFailure: func(error) {},
			KVStores:      nil,
			RefStepMax:    func() int64 { return 0 },
			DataShards:    nil,
		})
		avail.Store(stop + 100*giB)
		if err := m.Refresh(); err != nil {
			t.Fatal(err)
		}
		return m, vc, &avail
	}

	t.Run("forward_50m_wall_jump_does_not_delay_low", func(t *testing.T) {
		m, vc, avail := newMon(t)
		vc.JumpWall(50 * time.Minute)
		if _, err := vc.Advance(30 * time.Minute); err != nil {
			t.Fatal(err)
		}
		// On M, dt=30m and drop=720 MiB -> rate=1440 MiB/h, ETA=70.61h <= 72h.
		// On W, dt=80m > 1h would evict t0 and delay disk_space_low.
		avail.Store(stop + 100*giB - (720 << 20))
		if err := m.Refresh(); err != nil {
			t.Fatal(err)
		}
		if !m.DiskSpaceLow() {
			t.Fatalf("forward +50m wall jump delayed DiskSpaceLow: %+v", m.Snapshot())
		}
	})

	t.Run("backward_35m_wall_jump_does_not_trigger_false_low", func(t *testing.T) {
		m, vc, avail := newMon(t)
		if _, err := vc.Advance(40 * time.Minute); err != nil {
			t.Fatal(err)
		}
		vc.JumpWall(-35 * time.Minute)
		// On M, dt=40m and drop=200 MiB -> rate=300 MiB/h, ETA=340.7h > 72h.
		// On W, dt=5m would report rate=2400 MiB/h, ETA=42.6h <= 72h.
		avail.Store(stop + 100*giB - (200 << 20))
		if err := m.Refresh(); err != nil {
			t.Fatal(err)
		}
		if m.DiskSpaceLow() {
			t.Fatalf("backward -35m wall jump triggered false DiskSpaceLow: %+v", m.Snapshot())
		}
	})
}

func TestNextLowHoldsAcrossBackwardClockAndLongGap(t *testing.T) {
	const giB = uint64(1 << 30)
	stop := uint64(columnar.DefaultTargetFileBytes) + uint64(stream.DefaultSegmentSize) + TxLimitBytes + ReservedMarginBytes

	enterLow := func(t *testing.T) (*Monitor, *stepClock, *atomic.Uint64, *syncBuf) {
		t.Helper()
		vc := newStepClock(time.Unix(1_700_000_000, 0).UTC())
		var avail atomic.Uint64
		var statErr atomic.Pointer[error]
		var buf syncBuf
		m := New(Config{
			FS:            newTestFS(&avail, &statErr),
			Dir:           "data",
			InMemory:      false,
			Clock:         vc,
			Logger:        logging.New(&buf, slog.LevelInfo),
			StopOnFailure: func(error) {},
			KVStores:      nil,
			RefStepMax:    func() int64 { return 0 },
			DataShards:    nil,
		})
		avail.Store(stop + 100*giB)
		if err := m.Refresh(); err != nil {
			t.Fatal(err)
		}
		if _, err := vc.Advance(30 * time.Minute); err != nil {
			t.Fatal(err)
		}
		avail.Store(stop + 100*giB - (720 << 20))
		if err := m.Refresh(); err != nil {
			t.Fatal(err)
		}
		if !m.DiskSpaceLow() || m.IsDiskFull() {
			t.Fatalf("failed to enter forecast low state: %+v", m.Snapshot())
		}
		return m, vc, &avail, &buf
	}

	t.Run("backward_wall_clock_keeps_low", func(t *testing.T) {
		m, vc, avail, buf := enterLow(t)
		vc.JumpWall(-40 * time.Minute)
		avail.Store(stop + 100*giB - (800 << 20))
		if err := m.Refresh(); err != nil {
			t.Fatal(err)
		}
		if !m.DiskSpaceLow() {
			t.Fatal("backward wall clock jump while low prematurely cleared DiskSpaceLow")
		}
		if evs := buf.events(t); len(evs) != 1 || evs[0] != "disk_space_low" {
			t.Fatalf("events after backward wall jump = %v, want [disk_space_low]", evs)
		}
		// Once a fresh window of flat free space passes, recovery clears low.
		if _, err := vc.Advance(ForecastWindow + SampleInterval); err != nil {
			t.Fatal(err)
		}
		if err := m.Refresh(); err != nil {
			t.Fatal(err)
		}
		if !m.DiskSpaceLow() {
			t.Fatal(">1h gap with unchanged margin prematurely cleared DiskSpaceLow")
		}
		if _, err := vc.Advance(SampleInterval); err != nil {
			t.Fatal(err)
		}
		if err := m.Refresh(); err != nil {
			t.Fatal(err)
		}
		if m.DiskSpaceLow() {
			t.Fatal("DiskSpaceLow stayed true after SampleInterval of flat free space")
		}
	})

	t.Run("long_gap_over_1h", func(t *testing.T) {
		m, vc, avail, buf := enterLow(t)
		if _, err := vc.Advance(2 * time.Hour); err != nil {
			t.Fatal(err)
		}
		avail.Store(stop + 100*giB - (800 << 20))
		if err := m.Refresh(); err != nil {
			t.Fatal(err)
		}
		if !m.DiskSpaceLow() {
			t.Fatal(">1h refresh gap while low prematurely cleared DiskSpaceLow")
		}
		if evs := buf.events(t); len(evs) != 1 || evs[0] != "disk_space_low" {
			t.Fatalf("events after >1h gap = %v, want [disk_space_low]", evs)
		}
		if _, err := vc.Advance(SampleInterval); err != nil {
			t.Fatal(err)
		}
		if err := m.Refresh(); err != nil {
			t.Fatal(err)
		}
		if m.DiskSpaceLow() {
			t.Fatal("DiskSpaceLow stayed true after SampleInterval of flat free space")
		}
	})

	t.Run("leaving_full_with_smaller_margin_keeps_low", func(t *testing.T) {
		m, vc, avail, buf := enterLow(t)
		for _, step := range []struct {
			advance time.Duration
			avail   uint64
		}{
			{2 * time.Hour, stop + 40*giB},
			{time.Second, stop - 1},
			{time.Second, stop + 1},
		} {
			if _, err := vc.Advance(step.advance); err != nil {
				t.Fatal(err)
			}
			avail.Store(step.avail)
			if err := m.Refresh(); err != nil {
				t.Fatal(err)
			}
			if !m.DiskSpaceLow() {
				t.Fatalf("DiskSpaceLow cleared at %+v", m.Snapshot())
			}
		}
		want := []string{"disk_space_low", "writes_rejected", "writes_resumed"}
		if evs := buf.events(t); !slices.Equal(evs, want) {
			t.Fatalf("events = %v, want %v", evs, want)
		}
	})

	t.Run("short_dt_requires_strictly_increased_margin", func(t *testing.T) {
		m, vc, avail, _ := enterLow(t)
		// Evict t0 via a >1h gap so the ring resets to a single sample (dt=0).
		if _, err := vc.Advance(2 * time.Hour); err != nil {
			t.Fatal(err)
		}
		baseAvail := stop + 100*giB - (720 << 20)
		avail.Store(baseAvail)
		if err := m.Refresh(); err != nil {
			t.Fatal(err)
		}
		// Advance 10s so 0 < dt < SampleInterval relative to that single sample.
		if _, err := vc.Advance(10 * time.Second); err != nil {
			t.Fatal(err)
		}
		// Equal margin must keep DiskSpaceLow active.
		avail.Store(baseAvail)
		if err := m.Refresh(); err != nil {
			t.Fatal(err)
		}
		if !m.DiskSpaceLow() {
			t.Fatal("equal margin with 0 < dt < SampleInterval prematurely cleared DiskSpaceLow")
		}
		// Strictly increased margin clears DiskSpaceLow.
		if _, err := vc.Advance(10 * time.Second); err != nil {
			t.Fatal(err)
		}
		avail.Store(baseAvail + 1)
		if err := m.Refresh(); err != nil {
			t.Fatal(err)
		}
		if m.DiskSpaceLow() {
			t.Fatal("strictly increased margin with 0 < dt < SampleInterval did not clear DiskSpaceLow")
		}
	})
}

func TestUnexpectedStatfsErrorAndConcurrentReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vc := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: vc, Stepped: true})
		defer func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		}()
		var avail atomic.Uint64
		avail.Store(1 << 40)
		var statErr atomic.Pointer[error]
		var stops atomic.Int32
		m := New(Config{
			FS:            newTestFS(&avail, &statErr),
			Dir:           "data",
			InMemory:      false,
			Clock:         vc,
			Logger:        nil,
			StopOnFailure: func(error) { stops.Add(1) },
			KVStores:      nil,
			RefStepMax:    func() int64 { return 0 },
			DataShards:    nil,
		})
		// Before Start, unexpected error returns without calling stopOnFailure.
		ioErr := errors.New("statfs io failure")
		statErr.Store(&ioErr)
		if err := m.Refresh(); !errors.Is(err, ioErr) || stops.Load() != 0 {
			t.Fatalf("pre-Start Refresh = (%v, stops=%d), want (%v, 0)", err, stops.Load(), ioErr)
		}
		statErr.Store(nil)
		m.Start(ex)
		defer func() {
			if err := m.Close(); err != nil {
				t.Error(err)
			}
		}()

		// Debounced Wake schedules within 10ms.
		m.Wake()
		m.Wake()
		if err := m.Refresh(); err != nil {
			t.Fatal(err)
		}
		w := testworkers.Start(2, func(i int) error {
			for range 20 {
				if i == 0 {
					_ = m.Refresh()
				} else {
					_ = m.IsDiskFull()
					_ = m.Snapshot()
				}
			}
			return nil
		})
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		// After Start, unexpected error triggers stopOnFailure.
		statErr.Store(&ioErr)
		if err := m.Refresh(); !errors.Is(err, ioErr) || stops.Load() != 1 {
			t.Fatalf("post-Start Refresh = (%v, stops=%d), want (%v, 1)", err, stops.Load(), ioErr)
		}
	})
}

func TestChangedClosesOnEachDiskFullTransition(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	var avail atomic.Uint64
	avail.Store(10 << 30)
	fsys := &vfstest.HookFS{
		Base: vfs.NewMem(),
		OnStatfs: func(vfs.FS, string) (vfs.DiskSpace, error) {
			return vfs.DiskSpace{Avail: avail.Load(), Total: 10 << 30}, nil
		},
	}
	m := New(Config{
		FS:            fsys,
		Dir:           "data",
		InMemory:      false,
		Clock:         clk,
		Logger:        nil,
		StopOnFailure: func(error) {},
		KVStores:      nil,
		RefStepMax:    nil,
		DataShards:    nil,
	})
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	ch1 := m.Changed()
	select {
	case <-ch1:
		t.Fatal("Changed closed before any transition")
	default:
	}
	// Refresh with no state change keeps the same open channel.
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	if m.Changed() != ch1 {
		t.Fatal("Changed channel replaced without transition")
	}
	// Enter DISK_FULL closes ch1 and exposes a fresh open channel with IsDiskFull()==true.
	avail.Store(1)
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch1:
	default:
		t.Fatal("Changed did not close on entry to DISK_FULL")
	}
	if !m.IsDiskFull() {
		t.Fatal("IsDiskFull() = false after Changed closed on entry")
	}
	ch2 := m.Changed()
	select {
	case <-ch2:
		t.Fatal("new Changed channel closed immediately")
	default:
	}
	// Recover closes ch2 and clears IsDiskFull().
	avail.Store(10 << 30)
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch2:
	default:
		t.Fatal("Changed did not close on exit from DISK_FULL")
	}
	if m.IsDiskFull() {
		t.Fatal("IsDiskFull() = true after Changed closed on exit")
	}
}

type wallJumpClock struct {
	*clock.Virtual
	wallOffset atomic.Int64
}

func (c *wallJumpClock) WallNow() clock.Wall {
	return c.Virtual.WallNow().Add(time.Duration(c.wallOffset.Load()))
}

func TestStartWaitsForFirstPeriodAndIgnoresBackwardWallJump(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		clk := &wallJumpClock{Virtual: v}
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		var calls atomic.Int64
		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnStatfs: func(vfs.FS, string) (vfs.DiskSpace, error) {
				calls.Add(1)
				return vfs.DiskSpace{Avail: 1 << 40, Total: 1 << 40}, nil
			},
		}
		m := New(Config{
			FS:            fsys,
			Dir:           "data",
			InMemory:      false,
			Clock:         clk,
			Logger:        nil,
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
			KVStores:      nil,
			RefStepMax:    func() int64 { return 0 },
			DataShards:    nil,
		})
		m.Start(ex)
		t.Cleanup(func() {
			if err := m.Close(); err != nil {
				t.Error(err)
			}
		})

		// Does nothing before its first period ends.
		ex.RunUntilQuiet()
		if got := calls.Load(); got != 0 {
			t.Fatalf("Statfs called %d times immediately after Start, want 0", got)
		}
		clk.wallOffset.Store(-int64(time.Hour))
		if _, err := v.Advance(RefreshInterval - time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := calls.Load(); got != 0 {
			t.Fatalf("Statfs called %d times before first period ended, want 0", got)
		}
		if _, err := v.Advance(time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := calls.Load(); got != 1 {
			t.Fatalf("Statfs called %d times at first period after -1h wall jump, want 1", got)
		}
		if _, err := v.Advance(RefreshInterval); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := calls.Load(); got != 2 {
			t.Fatalf("Statfs called %d times after 2 periods with -1h wall jump, want 2", got)
		}
	})
}

func TestWakeDebounceAndNoStarvation(t *testing.T) {
	newMon := func(t *testing.T, onStatfs func(m *Monitor, call int64)) (*Monitor, *background.Executor, *clock.Virtual, *atomic.Int64) {
		t.Helper()
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		ex := background.New(background.Options{Clock: v, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		var calls atomic.Int64
		var m *Monitor
		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnStatfs: func(vfs.FS, string) (vfs.DiskSpace, error) {
				call := calls.Add(1)
				if onStatfs != nil {
					onStatfs(m, call)
				}
				return vfs.DiskSpace{Avail: 1 << 40, Total: 1 << 40}, nil
			},
		}
		m = New(Config{
			FS:            fsys,
			Dir:           "data",
			InMemory:      false,
			Clock:         v,
			Logger:        nil,
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
			KVStores:      nil,
			RefStepMax:    func() int64 { return 0 },
			DataShards:    nil,
		})
		m.Start(ex)
		t.Cleanup(func() {
			if err := m.Close(); err != nil {
				t.Error(err)
			}
		})
		return m, ex, v, &calls
	}

	t.Run("two_wakes_same_instant_refresh_once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m, ex, _, calls := newMon(t, nil)
			m.Wake()
			m.Wake()
			ex.RunUntilQuiet()
			if got := calls.Load(); got != 1 {
				t.Fatalf("Statfs called %d times after two wakes at the same instant, want 1", got)
			}
		})
	})

	t.Run("continuous_wakes_do_not_starve", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m, ex, v, calls := newMon(t, nil)
			for range 1000 {
				m.Wake()
				m.Wake()
				ex.RunUntilQuiet()
				if _, err := v.Advance(WakeDebounce); err != nil {
					t.Fatal(err)
				}
			}
			m.Wake()
			m.Wake()
			ex.RunUntilQuiet()
			if got := calls.Load(); got != 1001 {
				t.Fatalf("Statfs called %d times across 1000 WakeDebounce windows, want 1001", got)
			}
		})
	})

	t.Run("rapid_wakes_debounced_until_interval_elapses", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m, ex, v, calls := newMon(t, nil)
			m.Wake()
			ex.RunUntilQuiet()
			if got := calls.Load(); got != 1 {
				t.Fatalf("initial Statfs calls = %d, want 1", got)
			}
			if _, err := v.Advance(time.Millisecond); err != nil {
				t.Fatal(err)
			}
			m.Wake()
			ex.RunUntilQuiet()
			if _, err := v.Advance(4 * time.Millisecond); err != nil {
				t.Fatal(err)
			}
			m.Wake()
			if got := ex.RunUntilQuiet()[taskName]; got != 0 {
				t.Fatalf("coalesced Wake ran the step %d times, want 0", got)
			}
			if _, err := v.Advance(WakeDebounce - 5*time.Millisecond - time.Nanosecond); err != nil {
				t.Fatal(err)
			}
			m.Wake()
			if got := ex.RunUntilQuiet()[taskName]; got != 0 {
				t.Fatalf("coalesced Wake ran the step %d times, want 0", got)
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("Statfs called %d times before WakeDebounce elapsed, want 1", got)
			}
			if _, err := v.Advance(time.Nanosecond); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if got := calls.Load(); got != 2 {
				t.Fatalf("Statfs called %d times once WakeDebounce elapsed, want 2", got)
			}
		})
	})

	t.Run("wake_during_refresh_refreshes_again", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m, ex, v, calls := newMon(t, func(m *Monitor, call int64) {
				if call == 1 {
					m.Wake()
				}
			})
			m.Wake()
			ex.RunUntilQuiet()
			if _, err := v.Advance(WakeDebounce); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if got := calls.Load(); got != 2 {
				t.Fatalf("Statfs called %d times after a wake during a refresh, want 2", got)
			}
		})
	})
}

func TestStepReturnsUntilWakeDebounceDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		ex := background.New(background.Options{Clock: v, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		var avail atomic.Uint64
		avail.Store(1 << 40)
		var statErr atomic.Pointer[error]
		m := New(Config{
			FS:            newTestFS(&avail, &statErr),
			Dir:           "data",
			InMemory:      false,
			Clock:         v,
			Logger:        nil,
			StopOnFailure: func(err error) { t.Error(err) },
			KVStores:      nil,
			RefStepMax:    func() int64 { return 0 },
			DataShards:    nil,
		})
		m.ex.Store(ex)

		if _, err := v.Advance(3 * time.Millisecond); err != nil {
			t.Fatal(err)
		}
		if _, err := m.step(t.Context()); err != nil {
			t.Fatalf("initial step: %v", err)
		}
		want := 3*time.Millisecond + WakeDebounce
		if _, err := v.Advance(2 * time.Millisecond); err != nil {
			t.Fatal(err)
		}
		next, err := m.step(t.Context())
		if err != nil {
			t.Fatalf("debounced step: %v", err)
		}
		if next != background.Until(want) {
			t.Fatalf("debounced step() = %+v, want Until(%s)", next, want)
		}
	})
}
