// Package clock is the only way that the server reads the time. Code reads
// the time through a Clock, so that a test can give it another time. A
// goroutine that waits for a time waits on a Timer of the Clock, from
// NewTimer.
package clock

import (
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/heapx"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Wall is a reading of the operating system wall clock in UTC with no
// monotonic clock reading. It has no Sub method, so measuring an elapsed
// duration by subtracting two Wall readings does not compile; use Mono for
// durations and EpochMicros for the difference between two calendar dates.
type Wall struct {
	t time.Time
}

// WallOf converts t to a UTC Wall reading without its monotonic clock reading.
func WallOf(t time.Time) Wall {
	if t.IsZero() {
		return Wall{}
	}
	return Wall{t: t.UTC().Round(0)}
}

// Before reports whether w is before u.
func (w Wall) Before(u Wall) bool { return w.t.Before(u.t) }

// After reports whether w is after u.
func (w Wall) After(u Wall) bool { return w.t.After(u.t) }

// Equal reports whether w and u represent the same instant.
func (w Wall) Equal(u Wall) bool { return w.t.Equal(u.t) }

// Add returns w moved forward or backward by d.
func (w Wall) Add(d time.Duration) Wall { return Wall{t: w.t.Add(d).UTC().Round(0)} }

// IsZero reports whether w is the zero value.
func (w Wall) IsZero() bool { return w.t.IsZero() }

// EpochMicros returns w in whole microseconds since the Unix epoch.
func (w Wall) EpochMicros() ids.EpochMicros { return ids.EpochMicrosOf(w.t) }

// Time returns w as a UTC time.Time with no monotonic clock reading, for
// formatting, text output, or standard library boundaries.
func (w Wall) Time() time.Time { return w.t }

// Mono is a reading of a monotonic clock, which measures the time that
// passes. Compare and subtract a Mono only with other readings from the same
// clock. It has no conversion to time.Time, so comparing a monotonic reading
// with a wall-clock date does not compile.
type Mono struct {
	t time.Time
}

// monoEpoch is a non-zero origin used by MonoFromElapsed so elapsed 0 is not
// confused with the zero Mono value.
var monoEpoch = time.Unix(0, 0).UTC()

// MonoFromElapsed returns a non-zero Mono offset from a fixed origin by d.
// Synthetic and test clocks use it to construct monotonic readings from an
// elapsed duration without exposing a conversion back to time.Time.
func MonoFromElapsed(d time.Duration) Mono { return Mono{t: monoEpoch.Add(d)} }

// Add returns m moved forward or backward by d.
func (m Mono) Add(d time.Duration) Mono { return Mono{t: m.t.Add(d)} }

// Sub returns the duration m - u.
func (m Mono) Sub(u Mono) time.Duration { return m.t.Sub(u.t) }

// Before reports whether m is before u.
func (m Mono) Before(u Mono) bool { return m.t.Before(u.t) }

// IsZero reports whether m is the zero value.
func (m Mono) IsZero() bool { return m.t.IsZero() }

// Clock gives the current wall-clock date and monotonic reading.
type Clock interface {
	WallNow() Wall
	MonoNow() Mono
}

// Real is the clock of the operating system. In the test-only build, a test
// can stop it at a time and advance it through the control connection.
type Real struct{}

func init() {
	if testport.Enabled {
		testport.SetClock(func() time.Time { return (Real{}).WallNow().Time() })
	}
}

// WallNow returns the current wall-clock time of the operating system in UTC
// without a monotonic clock reading.
func (Real) WallNow() Wall { return WallOf(testport.OSClock(time.Now())) }

// MonoNow returns the monotonic reading of the operating system plus the
// total of the advance requests of the test port in the test-only build. A
// set request or HoldOSClock does not change it. In a bubble of
// testing/synctest, it runs on the virtual time of the bubble.
func (Real) MonoNow() Mono {
	now := time.Now()
	if testport.Enabled {
		now = now.Add(testport.OSMonoAdvance())
	}
	return Mono{t: now}
}

// Monotonic returns a reading of the monotonic clock of the operating
// system, which measures the time that passes. No Clock moves it: a clock
// of the operating system that a test of the test-only build stops or
// sets, and a Virtual that a test advances, do not change it. Compare and
// subtract a reading only with other readings of Monotonic. In a bubble of
// testing/synctest, it runs on the virtual time of the bubble.
func Monotonic() Mono { return Mono{t: time.Now()} }

// Deadline returns the time value of m for setting I/O connection deadlines
// (such as net.Conn and net/http response deadlines). Do not use it to compare
// a monotonic reading with a wall-clock date.
func Deadline(m Mono) time.Time { return m.t }

// Virtual is a clock that a test can advance, freeze, and unfreeze. It
// starts at the time of a base clock, and runs with it: its time is the time
// of the base clock plus the total of the advances. A frozen Virtual stands
// at the time at which it froze, and moves only when a test advances it. An
// unfrozen Virtual runs again from the time at which it stood, so the time
// for which it stood frozen does not count, and its time no longer follows
// the wall clock of the base clock. No operation moves it back.
//
// Its monotonic reading (MonoNow) follows the same rule on the base clock's
// monotonic reading: it stands while frozen and advances only on Advance. Its
// unfreezable elapsed reading (ElapsedNow) counts OS monotonic time, test
// port advances, and Virtual advances, and does not stop while frozen.
//
// The times of a Virtual hold no monotonic clock reading, so that times of
// a Virtual compare by their wall clock.
//
// A Virtual makes its own timers, which fire when its time reaches their
// deadline: at an advance, or, while it runs on Real, once the time of the
// operating system passed. A frozen Virtual fires its timers only at an
// advance. A Virtual starts no goroutine: a timer of the operating system
// calls it back when the first deadline comes, so a Virtual that a test
// drops needs no close.
type Virtual struct {
	base Clock
	// osTimers is whether a timer of the operating system wakes the
	// timers of the Virtual while it runs. It is true when the base clock
	// is Real, the only base that moves with the time of the operating
	// system.
	osTimers bool

	mu sync.Mutex
	// advance is the total of the advances.
	advance time.Duration
	run     runMode
	// at is the time at which the Virtual stands while it is frozen. Once
	// it resumed, it is the time at which it ran again, when the base clock
	// read monoSince.
	at Wall
	// monoAt is the monotonic reading at which the Virtual stands while it
	// is frozen. Once it resumed, it is the monotonic reading at which it
	// ran again, when the base clock read monoSince.
	monoAt, monoSince Mono
	// timers holds the timers that did not fire and were not stopped, with
	// the first deadline first.
	timers heapx.Heap[*virtualTimer]
	// host is the timer of the operating system that wakes the Virtual at
	// the first deadline of timers. It is nil until a timer needs it.
	host *time.Timer
	// moved holds callbacks registered by onAdvance, keyed by lastMoved.
	moved     map[uint64]func()
	lastMoved uint64
}

var (
	_ Clock = Real{}
	_ Clock = (*Virtual)(nil)
)

// runMode is how a Virtual reads its time.
type runMode uint8

const (
	// following reads the time of the base clock plus the total of the
	// advances.
	following runMode = iota
	// frozen reads at.
	frozen
	// resumed reads at plus the time that the base clock moved since monoSince.
	resumed
)

// NewVirtual returns a Virtual that starts at the time of base.
func NewVirtual(base Clock) *Virtual {
	_, onOS := base.(Real)
	return &Virtual{base: base, osTimers: onOS, timers: heapx.NewIndexed(
		func(a, b *virtualTimer) bool { return a.deadline.Before(b.deadline) },
		func(tm *virtualTimer, i int) { tm.index = i },
	)}
}

// Reading is the time of a Virtual, and whether it was frozen, at one
// instant.
type Reading struct {
	Now    Wall
	Frozen bool
}

// WallNow returns the wall-clock time of the Virtual.
func (v *Virtual) WallNow() Wall { return v.Read().Now }

// MonoNow returns the monotonic reading of the Virtual. While running, it
// moves with its base clock plus the total of its advances. While frozen, it
// stands and moves only when Advance moves it.
func (v *Virtual) MonoNow() Mono {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.monoNow()
}

// elapsedSnapshotNow reads the unfreezable elapsed reading, the monotonic
// reading, and the frozen flag under a single lock so callers see one instant
// without interleaving with Advance, Freeze, or Unfreeze.
func (v *Virtual) elapsedSnapshotNow() ElapsedSnapshot {
	v.mu.Lock()
	defer v.mu.Unlock()
	realMono := (Real{}).MonoNow()
	var mono Mono
	switch v.run {
	case frozen:
		mono = v.monoAt
	case resumed:
		if v.osTimers {
			mono = v.monoAt.Add(realMono.Sub(v.monoSince))
		} else {
			mono = v.monoAt.Add(v.base.MonoNow().Sub(v.monoSince))
		}
	case following:
		if v.osTimers {
			mono = realMono.Add(v.advance)
		} else {
			mono = v.base.MonoNow().Add(v.advance)
		}
	}
	return ElapsedSnapshot{
		Elapsed: realMono.Add(v.advance),
		Mono:    mono,
		Frozen:  v.run == frozen,
	}
}

// elapsedNow returns the unfreezable elapsed reading: OS monotonic time plus
// test port advances plus the total advances of v. Freezing v does not stop
// it.
func (v *Virtual) elapsedNow() Mono {
	v.mu.Lock()
	adv := v.advance
	v.mu.Unlock()
	return (Real{}).MonoNow().Add(adv)
}

// onAdvance registers f to run after each successful Advance until remove is
// called. f runs with no lock of v held and must not wait.
func (v *Virtual) onAdvance(f func()) (remove func()) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.moved == nil {
		v.moved = make(map[uint64]func())
	}
	v.lastMoved++
	id := v.lastMoved
	v.moved[id] = f
	return func() {
		v.mu.Lock()
		defer v.mu.Unlock()
		delete(v.moved, id)
	}
}

func (v *Virtual) movedCallsLocked() []func() {
	if len(v.moved) == 0 {
		return nil
	}
	calls := make([]func(), 0, len(v.moved))
	for _, id := range slices.Sorted(maps.Keys(v.moved)) {
		calls = append(calls, v.moved[id])
	}
	return calls
}

// Read returns the time of the Virtual, and whether it is frozen.
func (v *Virtual) Read() Reading {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.readingLocked()
}

// maxAdvance is the largest total of the advances of a Virtual.
const maxAdvance = time.Duration(math.MaxInt64)

// maxTime is the last time of a timestamp.
var maxTime = time.Date(9999, time.December, 31, 23, 59, 59, 999_999_999, time.UTC)

// AdvanceError is the sealed error returned by Virtual.Advance when it refuses
// to move the clock.
//
//sumtype:decl
type AdvanceError interface {
	error
	Msg() dberr.Msg
	advanceError()
}

// AdvanceNonPositiveError reports that delta was zero or negative.
type AdvanceNonPositiveError struct {
	Delta time.Duration
}

func (*AdvanceNonPositiveError) advanceError()   {}
func (e *AdvanceNonPositiveError) Error() string { return e.Msg().String() }
func (e *AdvanceNonPositiveError) Msg() dberr.Msg {
	return dberr.Sprintf("the virtual clock moves only forward, and cannot advance by %s", dberr.DurationMsg(e.Delta))
}

// AdvanceOverLimitError reports that the total advance would exceed Limit.
type AdvanceOverLimitError struct {
	Delta time.Duration
	Limit time.Duration
	Total time.Duration
}

func (*AdvanceOverLimitError) advanceError()   {}
func (e *AdvanceOverLimitError) Error() string { return e.Msg().String() }
func (e *AdvanceOverLimitError) Msg() dberr.Msg {
	return dberr.Sprintf("the virtual clock cannot advance by %s; the total advance would pass the limit of %s, and the clock has advanced by %s", dberr.DurationMsg(e.Delta), dberr.DurationMsg(e.Limit), dberr.DurationMsg(e.Total))
}

// AdvancePastMaxTimeError reports that the resulting time would exceed MaxTime.
type AdvancePastMaxTimeError struct {
	Delta   time.Duration
	MaxTime time.Time
}

func (*AdvancePastMaxTimeError) advanceError()   {}
func (e *AdvancePastMaxTimeError) Error() string { return e.Msg().String() }
func (e *AdvancePastMaxTimeError) Msg() dberr.Msg {
	return dberr.Sprintf("the virtual clock cannot advance by %s; the time after the advance would pass %s, the last time of a timestamp", dberr.DurationMsg(e.Delta), dberr.RFC3339NanoMsg(e.MaxTime))
}

// Advance moves the clock forward by d, fires each timer whose deadline it
// passed, and returns the time after the move. A frozen clock stays frozen.
// It fails, and does not move the clock, when d is not positive, when the
// total of the advances would pass maxAdvance, or when the time after the
// move would be after the last time of a timestamp.
func (v *Virtual) Advance(d time.Duration) (Reading, error) {
	if d <= 0 {
		return Reading{}, &AdvanceNonPositiveError{Delta: d}
	}
	v.mu.Lock()
	if d > maxAdvance-v.advance {
		v.mu.Unlock()
		return Reading{}, &AdvanceOverLimitError{Delta: d, Limit: maxAdvance, Total: v.advance}
	}
	if v.now().Add(d).After(WallOf(maxTime)) {
		v.mu.Unlock()
		return Reading{}, &AdvancePastMaxTimeError{Delta: d, MaxTime: maxTime}
	}
	v.advance += d
	if v.run != following {
		v.at = v.at.Add(d)
		v.monoAt = v.monoAt.Add(d)
	}
	r := v.readingLocked()
	v.fireLocked(r.Now)
	v.armLocked(r.Now)
	calls := v.movedCallsLocked()
	v.mu.Unlock()
	for _, f := range calls {
		f()
	}
	return r, nil
}

// Freeze stops the clock at its time, fires each timer whose deadline came,
// and returns the time at which the clock stands. A frozen clock stays at
// its time.
func (v *Virtual) Freeze() Reading {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.run != frozen {
		v.at, v.monoAt, v.run = v.now(), v.monoNow(), frozen
		v.fireLocked(v.at)
		v.armLocked(v.at)
	}
	return v.readingLocked()
}

// Unfreeze makes a frozen clock run again from the time at which it stands,
// and returns that time. A clock that runs keeps running.
func (v *Virtual) Unfreeze() Reading {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.run != frozen {
		return v.readingLocked()
	}
	v.monoSince, v.run = v.base.MonoNow(), resumed
	v.armLocked(v.at)
	return Reading{Now: v.at}
}

// readingLocked returns the reading of v. The caller holds mu.
func (v *Virtual) readingLocked() Reading {
	return Reading{Now: v.now(), Frozen: v.run == frozen}
}

// now returns the time of v. The caller holds mu. The time that the base
// clock moved since the Virtual resumed is measured on the monotonic reading
// of the base clock, so a jump of the wall clock of the operating system does
// not move a resumed Virtual.
func (v *Virtual) now() Wall {
	switch v.run {
	case frozen:
		return v.at
	case resumed:
		return v.at.Add(v.base.MonoNow().Sub(v.monoSince))
	case following:
	}
	return v.base.WallNow().Add(v.advance)
}

// monoNow returns the monotonic reading of v. The caller holds mu.
func (v *Virtual) monoNow() Mono {
	switch v.run {
	case frozen:
		return v.monoAt
	case resumed:
		return v.monoAt.Add(v.base.MonoNow().Sub(v.monoSince))
	case following:
	}
	return v.base.MonoNow().Add(v.advance)
}

// NewTimer returns a timer that fires once the time of v passed d. A timer
// whose d is not positive has fired.
func (v *Virtual) NewTimer(d time.Duration) Timer {
	v.mu.Lock()
	defer v.mu.Unlock()
	now := v.now()
	return v.timerLocked(now, now.Add(d))
}

// timerLocked returns a timer of v with the deadline at, now being the time
// of v. The caller holds mu.
func (v *Virtual) timerLocked(now, at Wall) Timer {
	tm := &virtualTimer{v: v, c: make(chan time.Time, 1), index: -1}
	if !at.After(now) {
		tm.c <- now.t
		return tm
	}
	tm.deadline = at.t
	v.timers.Push(tm)
	v.armLocked(now)
	return tm
}

// fireLocked fires each timer whose deadline is at now or before it. The
// caller holds mu.
func (v *Virtual) fireLocked(now Wall) {
	for {
		tm, ok := v.timers.Peek()
		if !ok || tm.deadline.After(now.t) {
			return
		}
		v.timers.Pop()
		tm.c <- now.t
	}
}

// armLocked sets the timer of the operating system to the first deadline of
// the timers of v, now being the time of v, or stops it when no timer of v
// waits for the time of the operating system. The caller holds mu.
func (v *Virtual) armLocked(now Wall) {
	first, ok := v.timers.Peek()
	if !v.osTimers || v.run == frozen || !ok {
		if v.host != nil {
			v.host.Stop()
		}
		return
	}
	d := first.deadline.Sub(now.t)
	if v.host == nil {
		v.host = afterOS(d, v.wake)
		return
	}
	v.host.Reset(d)
}

// wake runs when the timer of the operating system fires. It fires the
// timers whose deadline came, and sets the timer of the operating system to
// the next deadline. A call that a Freeze, an advance, or a Stop overtook
// compares the deadlines with the time of v as it is now, so it fires no
// timer early, and no timer twice.
func (v *Virtual) wake() {
	v.mu.Lock()
	defer v.mu.Unlock()
	now := v.now()
	v.fireLocked(now)
	v.armLocked(now)
}

// virtualTimer is a timer of a Virtual.
type virtualTimer struct {
	v        *Virtual
	deadline time.Time
	c        chan time.Time
	// index is the place of the timer in the timers of v, or -1 when the
	// timer fired or stopped. v.mu guards it.
	index int
}

func (tm *virtualTimer) C() <-chan time.Time { return tm.c }

func (tm *virtualTimer) Stop() bool {
	v := tm.v
	v.mu.Lock()
	defer v.mu.Unlock()
	if tm.index < 0 {
		return false
	}
	first := tm.index == 0
	v.timers.Remove(tm.index)
	if first {
		v.armLocked(v.now())
	}
	return true
}
