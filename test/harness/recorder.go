package harness

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/test/harness/history"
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
}

// add records ev at the end of the history. It runs with mu held.
func (r *recorder) add(ev history.Event) {
	ev.Index = len(r.events)
	r.events = append(r.events, ev)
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
	if r.killAt > 0 && len(r.events) == r.killAt {
		r.kill()
	}
	if r.at != nil {
		r.at(len(r.events))
	}
}

// start records the start of an operation of worker that sends e, and
// returns the number of the operation.
func (r *recorder) start(worker int, e logentry.Entry) (int, error) {
	rec, err := history.RecordOf(e)
	if err != nil {
		return 0, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	op := r.ops
	r.ops++
	r.add(history.Event{Op: op, Worker: worker, Type: history.TypeInvoke, Entry: rec})
	if r.sinkErr != nil {
		return 0, r.sinkErr
	}
	return op, nil
}

// request records the start of an operation of worker that sends req to a
// server, and returns the number of the operation.
func (r *recorder) request(worker int, req *history.Request) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	op := r.ops
	r.ops++
	r.add(history.Event{Op: op, Worker: worker, Type: history.TypeInvoke, Request: req})
	if r.sinkErr != nil {
		return 0, r.sinkErr
	}
	return op, nil
}

// step records the statement s that the Transaction op of worker sends
// next. The worker records it before it sends it.
func (r *recorder) step(op, worker int, s history.Step) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.add(history.Event{Op: op, Worker: worker, Type: history.TypeStep, Step: &s})
	return r.sinkErr
}

// answer records the end ev of the operation op of worker, which sent a
// request: its outcome in Type, the response, the error with its code and
// its reason, and how a Transaction ended.
func (r *recorder) answer(op, worker int, ev history.Event) {
	ev.Op, ev.Worker = op, worker
	r.mu.Lock()
	defer r.mu.Unlock()
	r.add(ev)
}

// end records the end of the operation op of worker. An error of the sink
// stays in the recorder, and err returns it.
func (r *recorder) end(op, worker int, o history.Outcome, lsn logentry.LSN, err error) {
	ev := history.Event{Op: op, Worker: worker, Type: string(o), LSN: lsn}
	if err != nil {
		ev.Error = err.Error()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.add(ev)
}

// history returns the events so far.
func (r *recorder) history() []history.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]history.Event(nil), r.events...)
}

// err returns the first error of a write to the sink, or nil.
func (r *recorder) err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sinkErr
}

// errNoWait is why the outcome of an operation whose worker did not wait for
// the commit is unknown.
var errNoWait = errors.New("the worker did not wait for the commit")
