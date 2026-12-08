package harness

import (
	"bufio"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

// Outcome is how an operation ended, as its worker saw it.
type Outcome string

const (
	// OK says that Append gave the entry an LSN, and that WaitCommitted
	// reported the commit. The mutations of the entry must stay. For a request
	// to a server, it says that the server answered with a response. The
	// mutations of the request must stay.
	OK Outcome = "ok"
	// Fail says that Append returned an error. The entry got no LSN, and the
	// Journal never commits it. The mutations of the entry must not appear.
	// For a request to a server, it says that the server answered with an
	// error that says that the request did not run. The mutations of the
	// request must not appear.
	Fail Outcome = "fail"
	// Unknown says that the worker does not know whether the entry is
	// committed. The mutations of the entry appear all together, or not at all.
	// For a request to a server, it says that the worker does not know
	// whether the request ran.
	Unknown Outcome = "unknown"
)

// typeInvoke is the type of the event that starts an operation, and
// typeStep the type of the event of a statement that a Transaction sends.
const (
	typeInvoke = "invoke"
	typeStep   = "step"
)

// How the client ended a Transaction: with CommitTx or with RollbackTx.
const (
	FinishCommit   = "commit"
	FinishRollback = "rollback"
)

// Event is one event of the history: the start of an operation, a statement
// that a Transaction sends, or the end of an operation. The history holds
// the events in the order in which they happened. Each event is one line of
// JSON in a kept history.
type Event struct {
	// Index is the position of the event in the history, from 0.
	Index int `json:"index"`
	// Op names the operation. The operations get the numbers 0, 1, 2, and so
	// on, in the order of their starts.
	Op int `json:"op"`
	// Worker is the worker of the load that ran the operation.
	Worker int `json:"worker"`
	// Type is "invoke" for the start, "step" for a statement of a
	// Transaction, and the Outcome for the end.
	Type string `json:"type"`
	// Entry is the entry that the operation sent to the Journal, and
	// Request is the request that the operation sent to a server. Only the
	// start has one of them. The request of a Transaction has no statements.
	Entry   *EntryRecord `json:"entry,omitempty"`
	Request *Request     `json:"request,omitempty"`
	// Step is the statement that a Transaction sends. The client records it
	// before it sends it, so the history has each statement that a commit
	// can hold. Only an event of the type "step" has it.
	Step *Step `json:"step,omitempty"`
	// LSN is the LSN that Append gave the entry. It is 0 when Append gave
	// none.
	LSN logentry.LSN `json:"lsn,omitzero"`
	// Response is the answer of the server to a request whose outcome is
	// OK. For a Transaction, it holds the results that the client got,
	// whatever the outcome. Only the end has it.
	Response *Response `json:"response,omitempty"`
	// Finish is how the client ended a Transaction: FinishCommit when it
	// sent CommitTx, FinishRollback when it sent RollbackTx, and "" when it
	// sent neither. Cut says that the client cut its connection while the
	// request ran. Only the end has them.
	Finish string `json:"finish,omitempty"`
	Cut    bool   `json:"cut,omitempty"`
	// Code, Reason, and ErrorLimit are the code, the reason, and the
	// metadata "limit" field of the error that ended a request, such as
	// "already_exists" and "UNIQUE_VIOLATION". Reason is "" when the error
	// has no reason.
	Code       string `json:"code,omitempty"`
	Reason     string `json:"reason,omitempty"`
	ErrorLimit string `json:"error_limit,omitempty"`
	// AppendIndex and RowIndex are the metadata "appendIndex" and
	// "rowIndex" of the error that ended a batch with appends, or "".
	AppendIndex string `json:"append_index,omitempty"`
	RowIndex    string `json:"row_index,omitempty"`
	// Error is the error that ended the operation, or why its outcome is
	// unknown.
	Error string `json:"error,omitempty"`
}

// EntryRecord is an entry in the history. The keys, the values, and the
// events of the load are text, so that a kept history is readable.
type EntryRecord struct {
	LeaderTime time.Time      `json:"leader_time"`
	Effects    []EffectRecord `json:"effects"`
}

// EffectRecord is one mutation of an entry. Exactly one of its members is set.
// The Columnar mutations keep the fields of their types.
type EffectRecord struct {
	Put            *PutRecord                    `json:"put,omitempty"`
	Delete         *DeleteRecord                 `json:"delete,omitempty"`
	DeleteRange    *DeleteRangeRecord            `json:"delete_range,omitempty"`
	Append         *AppendRecord                 `json:"append,omitempty"`
	ColumnarAppend *logentry.ColumnarAppend      `json:"columnar_append,omitempty"`
	ColumnarDelete *logentry.ColumnarDelete      `json:"columnar_delete,omitempty"`
	ColumnarExpiry *logentry.ExpireColumnarParts `json:"columnar_expiry,omitempty"`
	ColumnarAlter  *logentry.ColumnarAlterTable  `json:"columnar_alter,omitempty"`
}

// PutRecord is a logentry.TablePut.
type PutRecord struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// DeleteRecord is a logentry.TableDelete.
type DeleteRecord struct {
	Key string `json:"key"`
}

// DeleteRangeRecord is a logentry.TableDeleteRange.
type DeleteRangeRecord struct {
	Lower string `json:"lower"`
	Upper string `json:"upper"`
}

// AppendRecord is a logentry.StreamAppend.
type AppendRecord struct {
	Stream   logentry.StreamID `json:"stream"`
	Position uint64            `json:"position"`
	Events   []string          `json:"events"`
}

// recordOf returns the record of e. It fails when a mutation is not one of
// the mutations of the statemachine package.
func recordOf(e logentry.Entry) (*EntryRecord, error) {
	r := &EntryRecord{LeaderTime: e.LeaderTime, Effects: make([]EffectRecord, len(e.Mutations))}
	for i, eff := range e.Mutations {
		switch eff := eff.(type) {
		case logentry.TablePut:
			r.Effects[i].Put = &PutRecord{Key: string(eff.Key), Value: string(eff.Value)}
		case logentry.TableDelete:
			r.Effects[i].Delete = &DeleteRecord{Key: string(eff.Key)}
		case logentry.TableDeleteRange:
			r.Effects[i].DeleteRange = &DeleteRangeRecord{Lower: string(eff.Lower), Upper: string(eff.Upper)}
		case logentry.StreamAppend:
			a := &AppendRecord{Stream: eff.Stream, Position: eff.Position, Events: make([]string, len(eff.Events))}
			for j, ev := range eff.Events {
				a.Events[j] = string(ev)
			}
			r.Effects[i].Append = a
		case logentry.ColumnarAppend:
			r.Effects[i].ColumnarAppend = &eff
		case logentry.ColumnarDelete:
			r.Effects[i].ColumnarDelete = &eff
		case logentry.ExpireColumnarParts:
			r.Effects[i].ColumnarExpiry = &eff
		case logentry.ColumnarAlterTable:
			r.Effects[i].ColumnarAlter = &eff
		default:
			return nil, fmt.Errorf("mutation %d of %d has the type %T, which the history cannot record", i, len(e.Mutations), eff)
		}
	}
	return r, nil
}

// entry returns the entry of r. It fails when a mutation does not have
// exactly one member.
func (r *EntryRecord) entry() (logentry.Entry, error) {
	e := logentry.Entry{LeaderTime: r.LeaderTime, Mutations: make([]logentry.Mutation, len(r.Effects))}
	for i, eff := range r.Effects {
		set := 0
		if eff.Put != nil {
			set++
			e.Mutations[i] = logentry.TablePut{Key: []byte(eff.Put.Key), Value: []byte(eff.Put.Value)}
		}
		if eff.Delete != nil {
			set++
			e.Mutations[i] = logentry.TableDelete{Key: []byte(eff.Delete.Key)}
		}
		if eff.DeleteRange != nil {
			set++
			e.Mutations[i] = logentry.TableDeleteRange{Lower: []byte(eff.DeleteRange.Lower), Upper: []byte(eff.DeleteRange.Upper)}
		}
		if eff.Append != nil {
			set++
			a := logentry.StreamAppend{Stream: eff.Append.Stream, Position: eff.Append.Position, Events: make([][]byte, len(eff.Append.Events))}
			for j, ev := range eff.Append.Events {
				a.Events[j] = []byte(ev)
			}
			e.Mutations[i] = a
		}
		if eff.ColumnarAppend != nil {
			set++
			e.Mutations[i] = *eff.ColumnarAppend
		}
		if eff.ColumnarDelete != nil {
			set++
			e.Mutations[i] = *eff.ColumnarDelete
		}
		if eff.ColumnarExpiry != nil {
			set++
			e.Mutations[i] = *eff.ColumnarExpiry
		}
		if eff.ColumnarAlter != nil {
			set++
			e.Mutations[i] = *eff.ColumnarAlter
		}
		if set != 1 {
			return logentry.Entry{}, fmt.Errorf("mutation %d of %d has %d of the members put, delete, delete_range, append, columnar_append, columnar_delete, columnar_expiry, and columnar_alter, and a mutation has exactly 1", i, len(r.Effects), set)
		}
	}
	return e, nil
}

// Op is one operation of the history: its start and its end together.
type Op struct {
	ID     int
	Worker int
	// Entry is the entry that the operation sent to the Journal. It is
	// empty for an operation that sent a request to a server.
	Entry logentry.Entry
	// Request is the request that the operation sent to a server, or nil
	// for an operation that sent an entry.
	Request *Request
	Outcome Outcome
	// LSN is the LSN that Append gave the entry, or 0 when it gave none.
	LSN logentry.LSN
	// Response is the answer of the server to a request whose outcome is
	// OK, and for a Transaction, the results that the client got. Code and
	// Reason are the code and the reason of the error that ended a request.
	Response                 *Response
	Code, Reason, ErrorLimit string
	// AppendIndex and RowIndex are those of the end.
	AppendIndex, RowIndex string
	// Finish and Cut are the Finish and the Cut of the end.
	Finish string
	Cut    bool
	// Error is the error that ended the operation, or why its outcome is
	// unknown.
	Error string
	// Invoked and Ended are the indexes in the history of the start and of
	// the end of the operation. Ended is -1 when the history has no end.
	Invoked, Ended int
}

// errNoEnd is the reason for the unknown outcome of an operation that has
// no end in the history.
const errNoEnd = "the history has no end of the operation"

// Ops returns the operations of the history h, in the order of their starts.
// An operation that has no end has the outcome Unknown. The request of a
// Transaction gets the statements of its events of the type "step", in their
// order. Ops fails when h is not a history that the harness records: when an
// event is out of order, when an operation starts twice or ends twice, when
// an end has no start, or when a statement is not of a Transaction that has
// started and has not ended.
func Ops(h []Event) ([]Op, error) {
	var ops []Op
	ended := map[int]bool{}
	for i, ev := range h {
		if ev.Index != i {
			return nil, fmt.Errorf("event %d of the history has the index %d", i, ev.Index)
		}
		if ev.Type == typeInvoke {
			if ev.Op != len(ops) {
				return nil, fmt.Errorf("event %d starts operation %d, and the next operation to start is %d", i, ev.Op, len(ops))
			}
			op := Op{ID: ev.Op, Worker: ev.Worker, Request: ev.Request, Outcome: Unknown, Error: errNoEnd, Invoked: i, Ended: -1}
			switch {
			case (ev.Entry == nil) == (ev.Request == nil):
				return nil, fmt.Errorf("event %d starts operation %d, and has not exactly one of an entry and a request", i, ev.Op)
			case ev.Entry != nil:
				e, err := ev.Entry.entry()
				if err != nil {
					return nil, fmt.Errorf("event %d starts operation %d: %w", i, ev.Op, err)
				}
				op.Entry = e
			case ev.Request.Method == MethodTransaction:
				req := *ev.Request
				req.Steps = nil
				op.Request = &req
			}
			ops = append(ops, op)
			continue
		}
		if ev.Type == typeStep {
			switch {
			case ev.Op < 0 || ev.Op >= len(ops) || ended[ev.Op]:
				return nil, fmt.Errorf("event %d is a statement of operation %d, which has not started or has ended", i, ev.Op)
			case ops[ev.Op].Request == nil || ops[ev.Op].Request.Method != MethodTransaction:
				return nil, fmt.Errorf("event %d is a statement of operation %d, which is not a Transaction", i, ev.Op)
			case ev.Step == nil:
				return nil, fmt.Errorf("event %d is a statement of operation %d, and has no statement", i, ev.Op)
			case ev.Worker != ops[ev.Op].Worker:
				return nil, fmt.Errorf("event %d is a statement of operation %d of worker %d, and operation %d is of worker %d", i, ev.Op, ev.Worker, ev.Op, ops[ev.Op].Worker)
			}
			req := ops[ev.Op].Request
			req.Steps = append(req.Steps, *ev.Step)
			continue
		}
		switch o := Outcome(ev.Type); o {
		case OK, Fail, Unknown:
			if ev.Op < 0 || ev.Op >= len(ops) {
				return nil, fmt.Errorf("event %d ends operation %d, which has not started", i, ev.Op)
			}
			if ended[ev.Op] {
				return nil, fmt.Errorf("event %d ends operation %d, which has ended", i, ev.Op)
			}
			if ev.Worker != ops[ev.Op].Worker {
				return nil, fmt.Errorf("event %d ends operation %d of worker %d, and operation %d is of worker %d", i, ev.Op, ev.Worker, ev.Op, ops[ev.Op].Worker)
			}
			ended[ev.Op] = true
			op := &ops[ev.Op]
			op.Outcome, op.LSN, op.Error = o, ev.LSN, ev.Error
			op.Response, op.Code, op.Reason, op.ErrorLimit, op.Ended = ev.Response, ev.Code, ev.Reason, ev.ErrorLimit, i
			op.AppendIndex, op.RowIndex = ev.AppendIndex, ev.RowIndex
			op.Finish, op.Cut = ev.Finish, ev.Cut
		default:
			return nil, fmt.Errorf("event %d has the type %q; the types are invoke, step, ok, fail, and unknown", i, ev.Type)
		}
	}
	return ops, nil
}

// WriteHistory writes h to w, one event on each line.
func WriteHistory(w io.Writer, h []Event) error {
	bw := bufio.NewWriter(w)
	for _, ev := range h {
		b, err := json.Marshal(ev)
		if err != nil {
			return fmt.Errorf("encode event %d of the history: %w", ev.Index, err)
		}
		if _, err := bw.Write(append(b, '\n')); err != nil {
			return fmt.Errorf("write event %d of the history: %w", ev.Index, err)
		}
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("write the history: %w", err)
	}
	return nil
}

// ReadHistory reads a history that WriteHistory wrote.
func ReadHistory(r io.Reader) ([]Event, error) {
	var h []Event
	s := bufio.NewScanner(r)
	s.Buffer(nil, 64<<20)
	for n := 1; s.Scan(); n++ {
		var ev Event
		if err := json.Unmarshal(s.Bytes(), &ev, json.RejectUnknownMembers(true)); err != nil {
			return nil, fmt.Errorf("line %d of the history is not an event: %w", n, err)
		}
		h = append(h, ev)
	}
	if err := s.Err(); err != nil {
		return nil, fmt.Errorf("read the history: %w", err)
	}
	return h, nil
}

// recorder records the history of a run. Its methods are safe for
// concurrent use.
type recorder struct {
	mu     sync.Mutex
	events []Event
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
	consumes []ConsumeRecord
}

// add records ev at the end of the history. It runs with mu held.
func (r *recorder) add(ev Event) {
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
	rec, err := recordOf(e)
	if err != nil {
		return 0, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	op := r.ops
	r.ops++
	r.add(Event{Op: op, Worker: worker, Type: typeInvoke, Entry: rec})
	if r.sinkErr != nil {
		return 0, r.sinkErr
	}
	return op, nil
}

// request records the start of an operation of worker that sends req to a
// server, and returns the number of the operation.
func (r *recorder) request(worker int, req *Request) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	op := r.ops
	r.ops++
	r.add(Event{Op: op, Worker: worker, Type: typeInvoke, Request: req})
	if r.sinkErr != nil {
		return 0, r.sinkErr
	}
	return op, nil
}

// step records the statement s that the Transaction op of worker sends
// next. The worker records it before it sends it.
func (r *recorder) step(op, worker int, s Step) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.add(Event{Op: op, Worker: worker, Type: typeStep, Step: &s})
	return r.sinkErr
}

// answer records the end ev of the operation op of worker, which sent a
// request: its outcome in Type, the response, the error with its code and
// its reason, and how a Transaction ended.
func (r *recorder) answer(op, worker int, ev Event) {
	ev.Op, ev.Worker = op, worker
	r.mu.Lock()
	defer r.mu.Unlock()
	r.add(ev)
}

// end records the end of the operation op of worker. An error of the sink
// stays in the recorder, and err returns it.
func (r *recorder) end(op, worker int, o Outcome, lsn logentry.LSN, err error) {
	ev := Event{Op: op, Worker: worker, Type: string(o), LSN: lsn}
	if err != nil {
		ev.Error = err.Error()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.add(ev)
}

// history returns the events so far.
func (r *recorder) history() []Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Event(nil), r.events...)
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
