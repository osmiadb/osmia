package harness

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// recorder records the history of a run. Its methods are safe for
// concurrent use.
type recorder struct {
	mu     sync.Mutex
	events []history.Event
	ops    int
	// sink, when it is not nil, gets each event as one line of JSON, with
	// one write, when the recorder records the event. So the sink holds
	// every event that the recorder recorded before the process ended, also
	// when SIGKILL ended it.
	sink io.Writer
	// sinkErr is the first error of a write to sink.
	sinkErr error
	// mark, when it is not nil, returns the mark of each event, which the
	// recorder keeps in marks. The marks do not go down.
	mark  func() int
	marks []int
	// killAt, when it is not 0, is the number of events after which the
	// recorder calls kill, which ends the process.
	killAt int
	kill   func()
	// at, when it is not nil, runs after each event, with the number of the
	// events so far. It runs with mu held.
	at func(events int)
	// consumes are the records of the Consumers (consumerworker.go).
	consumes []history.ConsumeRecord
	// spaceWindows couples each life-scoped DiskSpaceWindow with its matching
	// VFS recording boundaries so marks and boundaries stay paired atomically.
	spaceWindows []recordedSpaceWindow
	// eventCountLen mirrors len(events) for lock-free reads inside clock hooks
	// that may execute while mu is already held by the caller.
	eventCountLen atomic.Int64
	// currentLife and lifeStart tag each recorded event with its life and
	// elapsed harness monotonic time.
	currentLife  atomic.Int64
	lifeStart    atomic.Pointer[lifeStart]
	eventTimings []workload.EventTiming
}

// lifeStart is the start of a life: a monotonic reading and the clock that
// gave it, which is the only clock that the reading compares with.
type lifeStart struct {
	clk  clock.Clock
	mono clock.Mono
}

func (r *recorder) startLife(life int, clk clock.Clock, monoStart clock.Mono) {
	r.currentLife.Store(int64(life))
	r.lifeStart.Store(&lifeStart{clk: clk, mono: monoStart})
}

func (r *recorder) eventCountAtomic() int {
	return int(r.eventCountLen.Load())
}

func (r *recorder) lifeElapsedMono() time.Duration {
	s := r.lifeStart.Load()
	if s == nil {
		return 0
	}
	return s.elapsed()
}

func (s *lifeStart) elapsed() time.Duration {
	return max(0, s.clk.MonoNow().Sub(s.mono))
}

// eventTiming returns the timing of an event that happens now. Both times are
// on the clock of the life. Before the start of a life there is no such clock,
// and the date is that of the operating system.
func (r *recorder) eventTiming() workload.EventTiming {
	life := int(r.currentLife.Load())
	s := r.lifeStart.Load()
	if s == nil {
		return workload.EventTiming{Life: life, Wall: clock.Real{}.WallNow().Time()}
	}
	return workload.EventTiming{Life: life, Mono: s.elapsed(), Wall: s.clk.WallNow().Time()}
}

func (r *recorder) timings() []workload.EventTiming {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]workload.EventTiming(nil), r.eventTimings...)
}

type recordedSpaceWindow struct {
	window history.DiskSpaceWindow
	marks  diskSpaceBoundary
}

type diskSpaceBoundary struct {
	Set      opt.Val[int]
	Ack      opt.Val[int]
	Clear    opt.Val[int]
	ClearAck opt.Val[int]
}

// add records ev at the end of the history and returns a one-shot kill callback
// to run after releasing r.mu when len(r.events) reaches killAt. It runs with
// mu held.
func (r *recorder) add(ev history.Event) func() {
	ev.Index = len(r.events)
	r.events = append(r.events, ev)
	r.eventCountLen.Store(int64(len(r.events)))
	r.eventTimings = append(r.eventTimings, r.eventTiming())
	if r.mark != nil {
		r.marks = append(r.marks, r.mark())
	}
	if r.sink != nil && r.sinkErr == nil {
		b, err := json.Marshal(ev)
		if err == nil {
			_, err = r.sink.Write(append(b, '\n'))
		}
		if err != nil {
			r.sinkErr = fmt.Errorf("write event %d of the history: %w", ev.Index, err)
		}
	}
	var killFn func()
	if r.killAt > 0 && len(r.events) == r.killAt {
		killFn = r.kill
		r.killAt, r.kill = 0, nil
	}
	if r.at != nil {
		r.at(len(r.events))
	}
	return killFn
}

// start records the start of an operation of worker that sends e, and
// returns the number of the operation.
func (r *recorder) start(worker int, e logentry.Entry) (int, error) {
	rec, err := history.RecordOf(e)
	if err != nil {
		return 0, err
	}
	r.mu.Lock()
	op := r.ops
	r.ops++
	killFn := r.add(history.Event{Op: op, Worker: worker, Kind: history.InvokeEntryEvent{Entry: *rec}})
	sinkErr := r.sinkErr
	r.mu.Unlock()
	if killFn != nil {
		killFn()
	}
	if sinkErr != nil {
		return 0, sinkErr
	}
	return op, nil
}

// request records the start of an operation of worker that sends req to a
// server, and returns the number of the operation.
func (r *recorder) request(worker int, req history.Request) (int, error) {
	r.mu.Lock()
	op := r.ops
	r.ops++
	killFn := r.add(history.Event{Op: op, Worker: worker, Kind: history.InvokeRequestEvent{Request: req}})
	sinkErr := r.sinkErr
	r.mu.Unlock()
	if killFn != nil {
		killFn()
	}
	if sinkErr != nil {
		return 0, sinkErr
	}
	return op, nil
}

// step records the statement s that the Transaction op of worker sends next.
// The worker records it before it sends it.
func (r *recorder) step(op, worker int, s history.Step) error {
	return r.stepWithCausal(op, worker, s, nil)
}

// stepWithCausal records the statement s along with optional pre-send causal
// settlements that the Transaction op of worker sends next.
func (r *recorder) stepWithCausal(op, worker int, s history.Step, causal []history.CausalSettlement) error {
	r.mu.Lock()
	killFn := r.add(history.Event{Op: op, Worker: worker, Kind: history.StepEvent{Step: s, CausalSettlements: causal}})
	sinkErr := r.sinkErr
	r.mu.Unlock()
	if killFn != nil {
		killFn()
	}
	return sinkErr
}

// answer records the end ev of the operation op of worker, which sent a
// request.
func (r *recorder) answer(op, worker int, end history.EndRequestEvent) {
	r.mu.Lock()
	killFn := r.add(history.Event{Op: op, Worker: worker, Kind: end})
	r.mu.Unlock()
	if killFn != nil {
		killFn()
	}
}

// end records the end of the operation op of worker. An error of the sink
// stays in the recorder, and err returns it.
func (r *recorder) end(op, worker int, o history.Outcome, lsn logentry.LSN, err error) {
	end := history.EndEntryEvent{Outcome: o}
	if lsn != 0 {
		end.LSN = opt.Some(lsn)
	}
	if err != nil {
		end.Error = opt.Some(err.Error())
	}
	r.mu.Lock()
	killFn := r.add(history.Event{Op: op, Worker: worker, Kind: end})
	r.mu.Unlock()
	if killFn != nil {
		killFn()
	}
}

func optString(s string) opt.Val[string] {
	if s == "" {
		return opt.None[string]()
	}
	return opt.Some(s)
}

func optInt64(n int64) opt.Val[int64] {
	if n == 0 {
		return opt.None[int64]()
	}
	return opt.Some(n)
}

func optResponse(res *history.Response) opt.Val[history.Response] {
	if res == nil {
		return opt.None[history.Response]()
	}
	return opt.Some(*res)
}

func valOrZero[T any](v opt.Val[T]) T {
	x, _ := v.Get()
	return x
}

// history returns the events so far.
func (r *recorder) history() []history.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]history.Event(nil), r.events...)
}

// eventCount returns the number of events recorded so far.
func (r *recorder) eventCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.events)
}

// err returns the first error of a write to the sink, or nil.
func (r *recorder) err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sinkErr
}

// recordSpaceSet appends a new life-scoped DiskSpaceWindow under r.mu.
func (r *recorder) recordSpaceSet(life int, mark history.DiskSpaceMark) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	mark.At = len(r.events)
	var bm diskSpaceBoundary
	if r.mark != nil {
		bm.Set = opt.Some(r.mark())
	}
	r.spaceWindows = append(r.spaceWindows, recordedSpaceWindow{
		window: history.DiskSpaceWindow{Life: life, SetMark: opt.Some(mark)},
		marks:  bm,
	})
	return len(r.spaceWindows) - 1
}

func (r *recorder) recordSpaceAck(idx int, mark history.DiskSpaceMark) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if idx >= 0 && idx < len(r.spaceWindows) {
		mark.At = len(r.events)
		r.spaceWindows[idx].window.AckMark = opt.Some(mark)
		if r.mark != nil {
			r.spaceWindows[idx].marks.Ack = opt.Some(r.mark())
		}
	}
}

func (r *recorder) recordSpaceClear(idx int, mark history.DiskSpaceMark) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if idx >= 0 && idx < len(r.spaceWindows) {
		mark.At = len(r.events)
		r.spaceWindows[idx].window.ClearMark = opt.Some(mark)
		if r.mark != nil {
			r.spaceWindows[idx].marks.Clear = opt.Some(r.mark())
		}
	}
}

func (r *recorder) recordSpaceClearAck(idx int, mark history.DiskSpaceMark) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if idx >= 0 && idx < len(r.spaceWindows) {
		mark.At = len(r.events)
		r.spaceWindows[idx].window.ClearAckMark = opt.Some(mark)
		if r.mark != nil {
			r.spaceWindows[idx].marks.ClearAck = opt.Some(r.mark())
		}
	}
}

func (r *recorder) diskSpaceWindows() []history.DiskSpaceWindow {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]history.DiskSpaceWindow, len(r.spaceWindows))
	for i, rw := range r.spaceWindows {
		out[i] = rw.window
	}
	return out
}

// errNoWait is why the outcome of an operation whose worker did not wait for
// the commit is unknown.
var errNoWait = errors.New("the worker did not wait for the commit")
