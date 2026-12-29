//go:build osmiatest

package testport

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
)

// Enabled reports whether this build has the ports. It is true in the
// test-only build.
const Enabled = true

// The names of the ports, and the kinds of faults, as the ports request
// returns them.
var (
	portNames  = []string{"fault", "scene", "defect", "threshold"}
	faultKinds = []FaultKind{Disk, Clock, Network}
)

// unknownNameReason is the structured reason returned on the control socket
// when a request names a fault, defect, or scene not in the registry.
const unknownNameReason = "unknown_name"

// checkName returns an error when the port p does not take name. what names
// the port in the error, such as "the defect".
func checkName(p PortKind, what, name string) error {
	if names[name] == p {
		return nil
	}
	var known []string
	for _, n := range slices.Sorted(maps.Keys(names)) {
		if names[n] == p {
			known = append(known, n)
		}
	}
	if len(known) == 0 {
		return fmt.Errorf("%s %q is not in the list of names; that port takes no name", what, name)
	}
	return fmt.Errorf("%s %q is not in the list of names; the names are %s", what, name, strings.Join(known, ", "))
}

// unknownNameResponse returns a structured error response for a name that port
// p does not accept, with reason unknownNameReason and metadata naming the
// port, the requested name, and (for fault ports) the fault kind.
func unknownNameResponse(p PortKind, what, port string, kind opt.Val[FaultKind], name string) (response, bool) {
	err := checkName(p, what, name)
	if err == nil {
		return response{}, false
	}
	md := map[string]string{"port": port, "name": name}
	if k, ok := kind.Get(); ok {
		md["kind"] = string(k)
	}
	return response{Error: err.Error(), Reason: unknownNameReason, Metadata: md}, true
}

// mustName stops the process when the port p does not take name. A call in
// the process with a name that is not in the list is a defect in the code
// that calls it.
func mustName(p PortKind, what, name string) {
	if err := checkName(p, what, name); err != nil {
		panic("testport: " + err.Error())
	}
}

// faultPoint is a point in the code where a fault of one kind can happen.
type faultPoint struct {
	kind FaultKind
	name string
}

// The state of the ports. mu guards all of it.
var (
	mu     sync.Mutex
	faults = map[faultPoint]bool{}
	// stalled counts the goroutines that wait in Stall at each point.
	stalled = map[faultPoint]int{}
	// passes counts the pass requests at each point. A goroutine that waits
	// in Stall goes on when the count of its point changes.
	passes  = map[faultPoint]uint64{}
	scenes  = map[string]uint64{}
	defects = map[string]bool{}
	// smallThresholds reports that the test turned on the small
	// thresholds.
	smallThresholds bool
	// smallPageScan reports that the test turned on the small cutoff of
	// the scan of a page.
	smallPageScan bool
	// watchHistoryBudget overrides CommitHistory's default byte budget when > 0.
	watchHistoryBudget int64
	// historyWindow overrides CommitHistory's retention window and sets Pool's
	// trim period to half the window when > 0.
	historyWindow time.Duration
	// historyPoolCap overrides CommitHistory Pool's node-wide byte cap and
	// disables the member segment floor when > 0.
	historyPoolCap int64
	// dmlChunkRows overrides DML and table TTL chunk-row limits when > 0.
	dmlChunkRows int64
	// released is true after the control connection ended. Then no stall
	// waits, because the test can no longer turn a fault off. A process has
	// one control connection, so serve sets it to false when it starts.
	released bool
	// answering is true while serve writes the answer to a request that
	// lets stalls go on: a fault request or a pass request. The stalls go on
	// only after the answer, because a stall that goes on can let the
	// process end at once and close the connection, and the test then gets
	// no answer.
	answering bool
	// changed wakes the stalls when a fault changes, or when the control
	// connection ends. It also wakes the stalled requests when a stall
	// begins.
	changed = sync.NewCond(&mu)
	// holds holds the waiters that Hold counts as stalls, until they go on.
	holds []*hold
)

// hold is a waiter that Hold counts as a stall at the point p, after the
// pass request at p counted pass. The ports call wake when it goes on.
type hold struct {
	p    faultPoint
	pass uint64
	wake func()
}

// The clock of the operating system, as the process reads it through
// OSClock. clockMu guards it. clockStopped is false until the first clock
// request. After it, the clock stands still at clockAt. moved holds the
// functions that each move calls, by the number that OnOSClockMove gave
// them, and lastMoved is the last such number.
var (
	clockMu      sync.Mutex
	clockStopped bool
	clockAt      time.Time
	monoAdvance  time.Duration
	spaceClock   func() time.Time
	moved        = map[uint64]func(){}
	lastMoved    uint64
)

var (
	spaceMu       sync.Mutex
	spaceHandlers = map[uint64]func(DiskSpaceRequest) (DiskSpaceReply, error){}
	spaceLastID   uint64
	spacePending  DiskSpaceRequest
	spaceApplying chan struct{}
	spaceGen      atomic.Uint64
)

var (
	clonePinnedMu      sync.Mutex
	clonePinnedLastID  uint64
	clonePinnedReaders = map[uint64]func() int64{}
)

// OnClonePinnedBytes registers fn to report WAL bytes currently pinned by
// active clone floors for the clone_pinned control op. The returned remove
// function detaches only this registration.
func OnClonePinnedBytes(fn func() int64) (remove func()) {
	if fn == nil {
		return func() {}
	}
	clonePinnedMu.Lock()
	clonePinnedLastID++
	id := clonePinnedLastID
	clonePinnedReaders[id] = fn
	clonePinnedMu.Unlock()
	return func() {
		clonePinnedMu.Lock()
		delete(clonePinnedReaders, id)
		clonePinnedMu.Unlock()
	}
}

func readClonePinnedBytes() (int64, error) {
	clonePinnedMu.Lock()
	if len(clonePinnedReaders) == 0 {
		clonePinnedMu.Unlock()
		return 0, errors.New("no clone pinned bytes reader is registered")
	}
	ids := slices.Sorted(maps.Keys(clonePinnedReaders))
	fn := clonePinnedReaders[ids[len(ids)-1]]
	clonePinnedMu.Unlock()
	return fn(), nil
}

const (
	wireSpaceAvail = "avail"
	wireSpaceCap   = "cap"
	wireSpaceClear = "clear"
)

// SetClock configures the clock reader used for space replies while os_clock
// is running.
func SetClock(now func() time.Time) {
	clockMu.Lock()
	spaceClock = now
	clockMu.Unlock()
}

// DiskSpaceGen returns the monotonic transition sequence bumped on each space
// control request or SetDiskSpace call.
func DiskSpaceGen() uint64 { return spaceGen.Load() }

// OnDiskSpace binds h under a monotonic ID to apply simulated disk-space
// transitions outside testport mutexes. Any pending startup override is
// consumed and applied through h before subsequent SetDiskSpace calls run, and
// before OnDiskSpace returns; if applying it fails, h is detached and the
// error is returned. The returned remove function detaches only this binding.
func OnDiskSpace(h func(DiskSpaceRequest) (DiskSpaceReply, error)) (remove func(), err error) {
	if h == nil {
		return nil, errors.New("register disk space handler: handler is nil")
	}
	spaceMu.Lock()
	for spaceApplying != nil {
		ch := spaceApplying
		spaceMu.Unlock()
		<-ch
		spaceMu.Lock()
	}
	spaceLastID++
	id := spaceLastID
	spaceHandlers[id] = h
	pending := spacePending
	spacePending = nil
	var done chan struct{}
	if pending != nil {
		done = make(chan struct{})
		spaceApplying = done
	}
	spaceMu.Unlock()

	if pending != nil {
		ok := false
		func() {
			defer func() {
				spaceMu.Lock()
				if !ok {
					delete(spaceHandlers, id)
				}
				spaceApplying = nil
				close(done)
				spaceMu.Unlock()
			}()
			_, err = h(pending)
			ok = err == nil
		}()
		if err != nil {
			return nil, err
		}
	}

	return func() {
		spaceMu.Lock()
		delete(spaceHandlers, id)
		spaceMu.Unlock()
	}, nil
}

// SetDiskSpace records and applies req, bumps DiskSpaceGen, and invokes the
// newest bound disk-space handler outside testport mutexes. It waits for any
// in-flight startup override application to complete before running.
func SetDiskSpace(req DiskSpaceRequest) (DiskSpaceReply, uint64, error) {
	if err := validateDiskSpaceRequest(req); err != nil {
		return DiskSpaceReply{}, 0, err
	}
	spaceMu.Lock()
	for spaceApplying != nil {
		ch := spaceApplying
		spaceMu.Unlock()
		<-ch
		spaceMu.Lock()
	}
	gen := spaceGen.Add(1)
	var h func(DiskSpaceRequest) (DiskSpaceReply, error)
	if len(spaceHandlers) > 0 {
		ids := slices.Sorted(maps.Keys(spaceHandlers))
		h = spaceHandlers[ids[len(ids)-1]]
	} else if _, isClear := req.(DiskSpaceClear); isClear {
		spacePending = nil
	} else {
		spacePending = req
	}
	spaceMu.Unlock()
	if h != nil {
		reply, err := h(req)
		if err != nil {
			return DiskSpaceReply{}, gen, err
		}
		return reply, gen, nil
	}
	now := spaceNow()
	switch r := req.(type) {
	case DiskSpaceAvail:
		return DiskSpaceReply{AvailBytes: r.AvailBytes, Now: now}, gen, nil
	case DiskSpaceCap:
		return DiskSpaceReply{AvailBytes: r.CapBytes, Now: now}, gen, nil
	case DiskSpaceClear:
		return DiskSpaceReply{Now: now}, gen, nil
	default:
		return DiskSpaceReply{Now: now}, gen, nil
	}
}

func spaceNow() time.Time {
	clockMu.Lock()
	stopped, at, read := clockStopped, clockAt, spaceClock
	clockMu.Unlock()
	if stopped {
		return at
	}
	if read != nil {
		return read()
	}
	return time.Time{}
}

func validateDiskSpaceRequest(req DiskSpaceRequest) error {
	switch req.(type) {
	case DiskSpaceAvail, DiskSpaceCap, DiskSpaceClear:
		return nil
	case nil:
		return errors.New("the space request is nil; use DiskSpaceAvail, DiskSpaceCap, or DiskSpaceClear")
	default:
		return fmt.Errorf("unknown space request type %T", req)
	}
}

func buildDiskSpaceRequest(req request) (DiskSpaceRequest, error) {
	switch req.Mode {
	case wireSpaceAvail:
		if req.AvailBytes == nil {
			return nil, errors.New("the space request with mode avail requires avail_bytes")
		}
		if req.CapBytes != nil || req.ENOSPC {
			return nil, errors.New("the space request with mode avail takes neither cap_bytes nor enospc")
		}
		return DiskSpaceAvail{AvailBytes: *req.AvailBytes}, nil
	case wireSpaceCap:
		if req.CapBytes == nil {
			return nil, errors.New("the space request with mode cap requires cap_bytes")
		}
		if req.AvailBytes != nil {
			return nil, errors.New("the space request with mode cap does not take avail_bytes")
		}
		return DiskSpaceCap{CapBytes: *req.CapBytes, ENOSPC: req.ENOSPC}, nil
	case wireSpaceClear:
		if req.AvailBytes != nil || req.CapBytes != nil || req.ENOSPC {
			return nil, errors.New("the space request with mode clear takes no avail_bytes, cap_bytes, or enospc")
		}
		return DiskSpaceClear{}, nil
	default:
		return nil, fmt.Errorf("unknown space mode %q; the modes are avail, cap, clear", req.Mode)
	}
}

// OSClock returns the time of the clock of the operating system, as the
// process sees it. now is the time that the operating system gives. Until
// the test sends the first clock request, OSClock returns now. After it,
// OSClock returns the time at which the clock requests put the clock.
func OSClock(now time.Time) time.Time {
	clockMu.Lock()
	defer clockMu.Unlock()
	if !clockStopped {
		return now
	}
	return clockAt
}

// OSMonoAdvance returns the total duration by which advance clock requests
// moved the operating system clock. set requests and HoldOSClock do not
// change it.
func OSMonoAdvance() time.Duration {
	clockMu.Lock()
	defer clockMu.Unlock()
	return monoAdvance
}

// SetOSClock pins OSClock to at for an in-process test, invokes OnOSClockMove
// callbacks, and returns a restore function that reverts clockStopped,
// clockAt, and monoAdvance. It does not change OSMonoAdvance.
func SetOSClock(at time.Time) (restore func()) {
	prevStopped, prevAt, prevMono := setOSClockAt(at)
	notifyOSClockMove()
	return restoreOSClock(prevStopped, prevAt, prevMono)
}

// AdvanceOSClock advances OSClock and OSMonoAdvance by d for an in-process
// test, invokes OnOSClockMove callbacks, and returns a restore function that
// reverts clockStopped, clockAt, and monoAdvance. It fails without changing
// state when d is not positive, when the clock was not set first, or when the
// total advance would overflow time.Duration.
func AdvanceOSClock(d time.Duration) (restore func(), err error) {
	prevStopped, prevAt, prevMono, _, err := advanceOSClockBy(d)
	if err != nil {
		return func() {}, err
	}
	notifyOSClockMove()
	return restoreOSClock(prevStopped, prevAt, prevMono), nil
}

func restoreOSClock(prevStopped bool, prevAt time.Time, prevMono time.Duration) func() {
	return func() {
		clockMu.Lock()
		clockStopped, clockAt, monoAdvance = prevStopped, prevAt, prevMono
		clockMu.Unlock()
	}
}

func setOSClockAt(at time.Time) (prevStopped bool, prevAt time.Time, prevMono time.Duration) {
	clockMu.Lock()
	defer clockMu.Unlock()
	prevStopped, prevAt, prevMono = clockStopped, clockAt, monoAdvance
	clockStopped, clockAt = true, at
	return prevStopped, prevAt, prevMono
}

func advanceOSClockBy(d time.Duration) (prevStopped bool, prevAt time.Time, prevMono time.Duration, nextAt time.Time, err error) {
	if d <= 0 {
		return false, time.Time{}, 0, time.Time{}, fmt.Errorf("the clock request advances the clock by %s; an advance moves the clock forward, so it is positive", d)
	}
	clockMu.Lock()
	defer clockMu.Unlock()
	if !clockStopped {
		return false, time.Time{}, 0, time.Time{}, fmt.Errorf("the clock request advances the clock by %s before a clock request set it; set the clock first", d)
	}
	if d > time.Duration(math.MaxInt64)-monoAdvance {
		return false, time.Time{}, 0, time.Time{}, fmt.Errorf("the clock request advances the clock by %s; the total advance would pass the limit of %s, and the clock has advanced by %s", d, time.Duration(math.MaxInt64), monoAdvance)
	}
	prevStopped, prevAt, prevMono = clockStopped, clockAt, monoAdvance
	clockAt = clockAt.Add(d)
	monoAdvance += d
	return prevStopped, prevAt, prevMono, clockAt, nil
}

func notifyOSClockMove() {
	clockMu.Lock()
	var calls []func()
	for _, id := range slices.Sorted(maps.Keys(moved)) {
		calls = append(calls, moved[id])
	}
	clockMu.Unlock()
	for _, f := range calls {
		f()
	}
}

// HoldOSClock pins OSClock to at for an in-process test and returns a restore
// function that reverts the previous stopped state and time. It does not call
// OnOSClockMove callbacks or advance OSMonoAdvance.
func HoldOSClock(at time.Time) (restore func()) {
	clockMu.Lock()
	prevStopped, prevAt := clockStopped, clockAt
	clockStopped, clockAt = true, at
	clockMu.Unlock()
	return func() {
		clockMu.Lock()
		clockStopped, clockAt = prevStopped, prevAt
		clockMu.Unlock()
	}
}

// OnOSClockMove makes each move of the clock of the operating system by a
// clock request call f, after the move, until remove is called. A move fires
// no timer of the operating system, so a goroutine that waits on such a
// timer for a time of that clock calls OnOSClockMove to read the clock again
// at each move. f runs on the goroutine of the request, with no lock of the
// ports held, and must not wait. A move calls the functions in the order in
// which OnOSClockMove got them.
func OnOSClockMove(f func()) (remove func()) {
	clockMu.Lock()
	defer clockMu.Unlock()
	lastMoved++
	id := lastMoved
	moved[id] = f
	return func() {
		clockMu.Lock()
		defer clockMu.Unlock()
		delete(moved, id)
	}
}

// moveClock stops the clock of the operating system at the time set, or
// advances it by the duration advance, and returns its time after the move.
// The request gives exactly one of set and advance. Only a clock that a set
// stopped can advance, so the test always knows the time of the clock.
// advance must be positive, because an advance moves the clock forward. set
// can be before the time of the clock. After the move, it calls the
// functions of OnOSClockMove.
func moveClock(set, advance string) (time.Time, error) {
	at, err := setClock(set, advance)
	if err != nil {
		return time.Time{}, err
	}
	notifyOSClockMove()
	return at, nil
}

// setClock moves the clock of the operating system as moveClock says, and
// returns its time after the move.
func setClock(set, advance string) (time.Time, error) {
	switch {
	case set != "" && advance != "":
		return time.Time{}, errors.New("the clock request has both set and advance; it takes one of them")
	case set != "":
		t, err := time.Parse(time.RFC3339Nano, set)
		if err != nil {
			return time.Time{}, fmt.Errorf("the time %q of the clock request is not an RFC 3339 time: %w", set, err)
		}
		setOSClockAt(t)
		return t, nil
	case advance != "":
		d, err := time.ParseDuration(advance)
		if err != nil {
			return time.Time{}, fmt.Errorf("the duration %q of the clock request is not a duration: %w", advance, err)
		}
		_, _, _, nextAt, err := advanceOSClockBy(d)
		return nextAt, err
	}
	return time.Time{}, errors.New("the clock request has neither set nor advance; it takes one of them")
}

// Threshold returns small when the test has turned on the small thresholds,
// and release otherwise. The code of the DB calls it for an internal size
// when it opens the part that has the size.
func Threshold(release, small int64) int64 {
	mu.Lock()
	defer mu.Unlock()
	if smallThresholds {
		return small
	}
	return release
}

// SetSmallThresholds turns the small thresholds on or off, as the threshold
// request does. It is for a test that runs the code of the DB in its own
// process. A part that is open keeps the size that it opened with.
func SetSmallThresholds(on bool) {
	mu.Lock()
	defer mu.Unlock()
	smallThresholds = on
}

// PageScanThreshold returns small when the test has turned on the small
// cutoff of the scan of a page, and release otherwise. Unlike the sizes of
// Threshold, the cutoff decides where a page ends, which a client sees, so
// it has a switch of its own: a test of the small thresholds whose model
// reads whole pages keeps the release cutoff.
func PageScanThreshold(release, small int64) int64 {
	mu.Lock()
	defer mu.Unlock()
	if smallPageScan {
		return small
	}
	return release
}

// SetSmallPageScan turns the small cutoff of the scan of a page on or off.
// It is for a test that runs the code of the DB in its own process.
func SetSmallPageScan(on bool) {
	mu.Lock()
	defer mu.Unlock()
	smallPageScan = on
}

// WatchHistoryBudget returns the configured CommitHistory override budget when
// positive, or defaultBytes otherwise.
func WatchHistoryBudget(defaultBytes int64) int64 {
	mu.Lock()
	defer mu.Unlock()
	if watchHistoryBudget > 0 {
		return watchHistoryBudget
	}
	return defaultBytes
}

// SetWatchHistoryBudget sets the CommitHistory override budget for Watch
// history-eviction tests (0 restores the default).
func SetWatchHistoryBudget(bytes int64) {
	mu.Lock()
	defer mu.Unlock()
	watchHistoryBudget = bytes
}

// HistoryWindow returns the configured CommitHistory retention window override
// when positive, or defaultWindow otherwise.
func HistoryWindow(defaultWindow time.Duration) time.Duration {
	mu.Lock()
	defer mu.Unlock()
	if historyWindow > 0 {
		return historyWindow
	}
	return defaultWindow
}

// SetHistoryWindow sets the CommitHistory retention window override (0 or
// negative restores the default).
func SetHistoryWindow(d time.Duration) {
	mu.Lock()
	defer mu.Unlock()
	historyWindow = d
}

// HistoryPoolCap returns the configured CommitHistory Pool byte-cap override
// when positive, or defaultBytes otherwise.
func HistoryPoolCap(defaultBytes int64) int64 {
	mu.Lock()
	defer mu.Unlock()
	if historyPoolCap > 0 {
		return historyPoolCap
	}
	return defaultBytes
}

// SetHistoryPoolCap sets the CommitHistory Pool byte-cap override (0 or
// negative restores the default).
func SetHistoryPoolCap(bytes int64) {
	mu.Lock()
	defer mu.Unlock()
	historyPoolCap = bytes
}

// DMLChunkRows returns the configured override when positive, small when
// small thresholds are enabled, and release otherwise.
func DMLChunkRows(release, small int64) int64 {
	mu.Lock()
	defer mu.Unlock()
	if dmlChunkRows > 0 {
		return dmlChunkRows
	}
	if smallThresholds {
		return small
	}
	return release
}

// SetDMLChunkRows sets the DML and table TTL chunk-row threshold override (0
// or negative restores the default Threshold behavior).
func SetDMLChunkRows(rows int64) {
	mu.Lock()
	defer mu.Unlock()
	dmlChunkRows = rows
}

// SceneCount returns the count of the scene name, as the scene request does.
// It is for a test that runs the code of the DB in its own process. It
// panics when name is not a scene in the list of names.
func SceneCount(name string) uint64 {
	mustName(PortScene, "the scene", name)
	mu.Lock()
	defer mu.Unlock()
	return scenes[name]
}

// Fault reports whether the test has turned on the fault of the kind at the
// point name. It panics when name is not a fault of the kind in the list of
// names.
func Fault(kind FaultKind, name string) bool {
	mustName(faultPorts[kind], "the "+string(kind)+" fault", name)
	mu.Lock()
	defer mu.Unlock()
	return faults[faultPoint{kind, name}]
}

// Stall waits while the test has the fault of the kind at the point name
// on, as a disk or a network that does not answer would. It returns when the
// test turns the fault off, when the test lets the goroutines that wait at
// the point pass, or when the control connection ends. It panics when name
// is not a fault of the kind in the list of names.
func Stall(kind FaultKind, name string) {
	mustName(faultPorts[kind], "the "+string(kind)+" fault", name)
	p := faultPoint{kind, name}
	mu.Lock()
	defer mu.Unlock()
	if !faults[p] || released {
		return
	}
	stalled[p]++
	changed.Broadcast()
	pass := passes[p]
	for !released && (answering || faults[p] && passes[p] == pass) {
		changed.Wait()
	}
	// The pass request took the goroutines that it let go off the count.
	if passes[p] == pass {
		stalled[p]--
	}
}

// StallContext behaves like Stall but also unblocks promptly when ctx is
// canceled.
func StallContext(ctx context.Context, kind FaultKind, name string) {
	mustName(faultPorts[kind], "the "+string(kind)+" fault", name)
	p := faultPoint{kind, name}
	mu.Lock()
	if !faults[p] || released || ctx.Err() != nil {
		mu.Unlock()
		return
	}
	stop := context.AfterFunc(ctx, func() {
		mu.Lock()
		changed.Broadcast()
		mu.Unlock()
	})
	stalled[p]++
	changed.Broadcast()
	pass := passes[p]
	for !released && ctx.Err() == nil && (answering || faults[p] && passes[p] == pass) {
		changed.Wait()
	}
	if passes[p] == pass {
		stalled[p]--
	}
	mu.Unlock()
	stop()
}

// Hold is Stall for a waiter that must not wait, such as a step of a task of
// the background executor. When the test has the fault of the kind at the
// point name on, it counts the waiter as a stall at the point, and returns
// true. The waiter then goes on when a stall would: the ports call wake
// once, with no lock of the ports held, and wake must not wait. When the
// fault is off, Hold counts nothing, and returns false. It panics when name
// is not a fault of the kind in the list of names.
func Hold(kind FaultKind, name string, wake func()) bool {
	mustName(faultPorts[kind], "the "+string(kind)+" fault", name)
	p := faultPoint{kind, name}
	mu.Lock()
	defer mu.Unlock()
	if !faults[p] || released {
		return false
	}
	stalled[p]++
	holds = append(holds, &hold{p: p, pass: passes[p], wake: wake})
	changed.Broadcast()
	return true
}

// goOnLocked takes the holds that go on now off the list, as a stall would
// go on, and returns their functions wake, which the caller calls after it
// unlocked mu. The caller holds mu.
func goOnLocked() []func() {
	var wakes []func()
	holds = slices.DeleteFunc(holds, func(h *hold) bool {
		if !released && (answering || faults[h.p] && passes[h.p] == h.pass) {
			return false
		}
		// The pass request took the holds that it let go off the count.
		if passes[h.p] == h.pass {
			stalled[h.p]--
		}
		wakes = append(wakes, h.wake)
		return true
	})
	return wakes
}

// wakeAll calls each of wakes.
func wakeAll(wakes []func()) {
	for _, wake := range wakes {
		wake()
	}
}

// Scene adds one to the counter of the scene name. It panics when name is
// not a scene in the list of names.
func Scene(name string) {
	mustName(PortScene, "the scene", name)
	mu.Lock()
	defer mu.Unlock()
	scenes[name]++
}

// Defect reports whether the test has turned on the defect name. It panics
// when name is not a defect in the list of names.
func Defect(name string) bool {
	mustName(PortDefect, "the defect", name)
	mu.Lock()
	defer mu.Unlock()
	return defects[name]
}

// SetDefect turns the defect name on or off, as the defect request does. It
// is for a test that runs the code of the DB in its own process, and so has
// no control connection. It panics when name is not a defect in the list of
// names.
func SetDefect(name string, on bool) {
	mustName(PortDefect, "the defect", name)
	mu.Lock()
	defer mu.Unlock()
	defects[name] = on
}

// SetFault turns the fault of the kind at the point name on or off, as the
// fault request does. It is for a test that runs the code of the DB in its
// own process, and so has no control connection. It panics when name is not
// a fault of the kind in the list of names, or when it is the clock of the
// operating system, which only the clock request sets.
func SetFault(kind FaultKind, name string, on bool) {
	mustName(faultPorts[kind], "the "+string(kind)+" fault", name)
	if kind == Clock && name == OsClock {
		panic(clockByRequest)
	}
	if kind == Disk && name == DiskSpace {
		panic(spaceByRequest)
	}
	mu.Lock()
	faults[faultPoint{kind, name}] = on
	changed.Broadcast()
	wakes := goOnLocked()
	mu.Unlock()
	wakeAll(wakes)
}

// Stalled returns the number of the goroutines that stall at the fault of
// the kind at the point name now. Unlike the stalled request, it does not
// wait for one. It is for a test that runs the code of the DB in its own
// process. It panics when name is not a fault of the kind in the list of
// names.
func Stalled(kind FaultKind, name string) int {
	mustName(faultPorts[kind], "the "+string(kind)+" fault", name)
	mu.Lock()
	defer mu.Unlock()
	return stalled[faultPoint{kind, name}]
}

// Start opens the control connection when the environment variable that
// ControlEnv names is set. It connects to the Unix domain socket at that path,
// and returns after the test sends the resume request. It returns an error
// when it cannot connect, or when the connection ends before the resume
// request. When the variable is not set, Start does nothing.
//
// After Start returns, the connection keeps serving requests. When it ends,
// the ports keep their state, and nothing can change it.
func Start() error {
	path := os.Getenv(ControlEnv)
	if path == "" {
		return nil
	}
	conn, err := net.Dial("unix", path)
	if err != nil {
		return fmt.Errorf("connect to the test control socket %s: %w", path, err)
	}
	resumed := make(chan struct{})
	ended := make(chan error, 1)
	go func() { ended <- serve(conn, resumed) }()
	select {
	case <-resumed:
		return nil
	case err := <-ended:
		return fmt.Errorf("the test control connection ended before the resume request: %w", err)
	}
}

// errClosed reports that the test closed the control connection.
var errClosed = errors.New("the test closed the connection")

// serve answers the requests on conn until conn ends, and then closes conn.
// It closes resumed after it answers the first resume request. It returns
// why conn ended.
func serve(conn io.ReadWriteCloser, resumed chan<- struct{}) (err error) {
	setReleased(false)
	defer func() {
		setReleased(true)
		if cerr := conn.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close the connection: %w", cerr))
		}
	}()
	var once sync.Once
	s := bufio.NewScanner(conn)
	for s.Scan() {
		resume := false
		b, err := json.Marshal(handle(s.Bytes(), func() { resume = true }))
		if err != nil {
			return fmt.Errorf("encode a response: %w", err)
		}
		if _, err := conn.Write(append(b, '\n')); err != nil {
			return fmt.Errorf("write a response: %w", err)
		}
		answered()
		// The process resumes only after the response is written, because a
		// resumed process can stop at once and close conn.
		if resume {
			once.Do(func() { close(resumed) })
		}
	}
	if err := s.Err(); err != nil {
		return fmt.Errorf("read a request: %w", err)
	}
	return errClosed
}

// answered lets the stalls go on after the answer to a request.
func answered() {
	mu.Lock()
	var wakes []func()
	if answering {
		answering = false
		changed.Broadcast()
		wakes = goOnLocked()
	}
	mu.Unlock()
	wakeAll(wakes)
}

// setReleased sets released, and wakes the stalls.
func setReleased(r bool) {
	mu.Lock()
	released = r
	answering = false
	changed.Broadcast()
	wakes := goOnLocked()
	mu.Unlock()
	wakeAll(wakes)
}

// request is one request on the control connection.
type request struct {
	Op   string    `json:"op"`
	Kind FaultKind `json:"kind"`
	Name string    `json:"name"`
	On   bool      `json:"on"`
	// Set and Advance are the time and the duration of the clock request.
	Set     string `json:"set"`
	Advance string `json:"advance"`
	// Count is the number of the goroutines that the stalled request waits
	// for. With no count, it waits for one.
	Count int `json:"count"`
	// Names is the list of scene names requested by the scenes op.
	Names []string `json:"names,omitempty"`
	// Mode, AvailBytes, CapBytes, and ENOSPC configure the space request.
	Mode       string  `json:"mode,omitempty"`
	AvailBytes *uint64 `json:"avail_bytes,omitempty"`
	CapBytes   *uint64 `json:"cap_bytes,omitempty"`
	ENOSPC     bool    `json:"enospc,omitempty"`
}

// response is the answer to one request.
type response struct {
	Ports      []string    `json:"ports,omitempty"`
	FaultKinds []FaultKind `json:"fault_kinds,omitempty"`
	Count      *uint64     `json:"count,omitempty"`
	// Scenes holds the counts returned by the scenes request.
	Scenes map[string]uint64 `json:"scenes,omitempty"`
	// Now is the time of the clock after the clock or space request, in RFC 3339Nano.
	Now              string            `json:"now,omitempty"`
	AvailBytes       *uint64           `json:"avail_bytes,omitempty"`
	UsedBytes        *uint64           `json:"used_bytes,omitempty"`
	SpaceGen         *uint64           `json:"space_gen,omitempty"`
	PinnedCloneBytes *int64            `json:"pinned_clone_bytes,omitempty"`
	Error            string            `json:"error,omitempty"`
	Reason           string            `json:"reason,omitempty"`
	Metadata         map[string]string `json:"metadata,omitempty"`
}

// handle runs the request in the line b, and returns the response.
func handle(b []byte, resume func()) response {
	var req request
	if err := json.Unmarshal(b, &req, json.RejectUnknownMembers(true)); err != nil {
		return response{Error: fmt.Sprintf("decode the request: %v", err)}
	}
	switch req.Op {
	case "ports":
		return response{Ports: portNames, FaultKinds: faultKinds}
	case "fault":
		if !slices.Contains(faultKinds, req.Kind) {
			return response{Error: fmt.Sprintf("unknown fault kind %q; the kinds are %s", req.Kind, kindList())}
		}
		if req.Name == "" {
			return response{Error: "the fault request has no name"}
		}
		if resp, bad := unknownNameResponse(faultPorts[req.Kind], "the "+string(req.Kind)+" fault", "fault", opt.Some(req.Kind), req.Name); bad {
			return resp
		}
		if req.Kind == Clock && req.Name == OsClock {
			return response{Error: clockByRequest}
		}
		if req.Kind == Disk && req.Name == DiskSpace {
			return response{Error: spaceByRequest}
		}
		mu.Lock()
		defer mu.Unlock()
		faults[faultPoint{req.Kind, req.Name}] = req.On
		answering = true
		return response{}
	case "defect":
		if req.Name == "" {
			return response{Error: "the defect request has no name"}
		}
		if resp, bad := unknownNameResponse(PortDefect, "the defect", "defect", opt.None[FaultKind](), req.Name); bad {
			return resp
		}
		mu.Lock()
		defer mu.Unlock()
		defects[req.Name] = req.On
		return response{}
	case "stalled":
		if !slices.Contains(faultKinds, req.Kind) {
			return response{Error: fmt.Sprintf("unknown fault kind %q; the kinds are %s", req.Kind, kindList())}
		}
		if req.Name == "" {
			return response{Error: "the stalled request has no name"}
		}
		if resp, bad := unknownNameResponse(faultPorts[req.Kind], "the "+string(req.Kind)+" fault", "fault", opt.Some(req.Kind), req.Name); bad {
			return resp
		}
		if req.Kind == Clock && req.Name == OsClock {
			return response{Error: clockByRequest}
		}
		if req.Kind == Disk && req.Name == DiskSpace {
			return response{Error: spaceByRequest}
		}
		if req.Count < 0 {
			return response{Error: fmt.Sprintf("the stalled request has the count %d; the count is at least 1", req.Count)}
		}
		p := faultPoint{req.Kind, req.Name}
		mu.Lock()
		defer mu.Unlock()
		for stalled[p] < max(1, req.Count) {
			changed.Wait()
		}
		n := uint64(stalled[p])
		return response{Count: &n}
	case "pass":
		if !slices.Contains(faultKinds, req.Kind) {
			return response{Error: fmt.Sprintf("unknown fault kind %q; the kinds are %s", req.Kind, kindList())}
		}
		if req.Name == "" {
			return response{Error: "the pass request has no name"}
		}
		if resp, bad := unknownNameResponse(faultPorts[req.Kind], "the "+string(req.Kind)+" fault", "fault", opt.Some(req.Kind), req.Name); bad {
			return resp
		}
		if req.Kind == Disk && req.Name == DiskSpace {
			return response{Error: spaceByRequest}
		}
		p := faultPoint{req.Kind, req.Name}
		mu.Lock()
		defer mu.Unlock()
		n := uint64(stalled[p])
		if n == 0 {
			return response{Error: fmt.Sprintf("no goroutine stalls at the %s fault %s, so none can pass; the stalled request waits for one", req.Kind, req.Name)}
		}
		stalled[p] = 0
		passes[p]++
		answering = true
		return response{Count: &n}
	case "scene":
		if req.Name == "" {
			return response{Error: "the scene request has no name"}
		}
		if resp, bad := unknownNameResponse(PortScene, "the scene", "scene", opt.None[FaultKind](), req.Name); bad {
			return resp
		}
		mu.Lock()
		defer mu.Unlock()
		n := scenes[req.Name]
		return response{Count: &n}
	case "scenes":
		if len(req.Names) == 0 {
			return response{Error: "the scenes request has no names"}
		}
		for _, name := range req.Names {
			if name == "" {
				return response{Error: "the scenes request has an empty name"}
			}
			if resp, bad := unknownNameResponse(PortScene, "the scene", "scene", opt.None[FaultKind](), name); bad {
				return resp
			}
		}
		mu.Lock()
		defer mu.Unlock()
		out := make(map[string]uint64, len(req.Names))
		for _, name := range req.Names {
			out[name] = scenes[name]
		}
		return response{Scenes: out}
	case "threshold":
		mu.Lock()
		defer mu.Unlock()
		smallThresholds = req.On
		return response{}
	case "clock":
		if req.Name == "" {
			return response{Error: "the clock request has no name"}
		}
		if resp, bad := unknownNameResponse(PortClockFault, "the clock fault", "fault", opt.Some(Clock), req.Name); bad {
			return resp
		}
		if req.Name != OsClock {
			return response{Error: fmt.Sprintf("the clock request takes the clock fault %s; the fault request turns on the clock fault %q", OsClock, req.Name)}
		}
		now, err := moveClock(req.Set, req.Advance)
		if err != nil {
			return response{Error: err.Error()}
		}
		return response{Now: now.Format(time.RFC3339Nano)}
	case "space":
		if req.Name == "" {
			return response{Error: "the space request has no name"}
		}
		if resp, bad := unknownNameResponse(PortDiskFault, "the disk fault", "fault", opt.Some(Disk), req.Name); bad {
			return resp
		}
		if req.Name != DiskSpace {
			return response{Error: fmt.Sprintf("the space request takes the disk fault %s; the fault request turns on the disk fault %q", DiskSpace, req.Name)}
		}
		dsReq, err := buildDiskSpaceRequest(req)
		if err != nil {
			return response{Error: err.Error()}
		}
		reply, gen, err := SetDiskSpace(dsReq)
		if err != nil {
			return response{Error: err.Error()}
		}
		var nowStr string
		if !reply.Now.IsZero() {
			nowStr = reply.Now.UTC().Format(time.RFC3339Nano)
		}
		return response{
			AvailBytes: new(reply.AvailBytes),
			UsedBytes:  new(reply.UsedBytes),
			Now:        nowStr,
			SpaceGen:   new(gen),
		}
	case "clone_pinned":
		pinned, err := readClonePinnedBytes()
		if err != nil {
			return response{Error: err.Error()}
		}
		return response{PinnedCloneBytes: new(pinned)}
	case "resume":
		resume()
		return response{}
	default:
		return response{Error: fmt.Sprintf("unknown op %q; the ops are ports, fault, stalled, pass, defect, scene, scenes, threshold, clock, space, clone_pinned, resume", req.Op)}
	}
}

// clockByRequest is the error of a fault request or a stalled request for
// the clock of the operating system, which only the clock request moves.
const clockByRequest = "the clock fault " + OsClock + " moves with the clock request; the fault request and the stalled request do not take it"

// spaceByRequest is the error of a fault, stalled, or pass request for the
// simulated disk space fault, which only the space request controls.
const spaceByRequest = "the disk fault " + DiskSpace + " moves with the space request; the fault request, stalled request, and pass request do not take it"

// kindList returns the kinds of faults, separated by commas.
func kindList() string {
	names := make([]string, len(faultKinds))
	for i, k := range faultKinds {
		names[i] = string(k)
	}
	return strings.Join(names, ", ")
}
