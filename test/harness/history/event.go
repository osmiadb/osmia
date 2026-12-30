package history

import (
	"bufio"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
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

// TypeInvoke is the type of the event that starts an operation, and TypeStep
// the type of the event of a statement that a Transaction sends. The type of
// the event that ends an operation is its Outcome.
const (
	TypeInvoke = "invoke"
	TypeStep   = "step"
)

// End target discriminators written in JSON for operation end events.
const (
	endKindEntry   = "entry"
	endKindRequest = "request"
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
	Index int
	// Op names the operation. The operations get the numbers 0, 1, 2, and so
	// on, in the order of their starts.
	Op int
	// Worker is the worker of the load that ran the operation.
	Worker int
	// Kind holds the variant-specific payload of the event.
	Kind EventKind
}

// EventKind is the sealed set of event payloads: InvokeEntryEvent,
// InvokeRequestEvent, StepEvent, EndEntryEvent, or EndRequestEvent.
type EventKind interface {
	accept(eventKindVisitor)
}

// EventKindCases holds one function for each EventKind variant. exhaustruct
// fails on a literal that leaves out a variant, so every caller of Match
// handles every event shape.
//
//exhaustruct:enforce
type EventKindCases[R any] struct {
	InvokeEntry   func(InvokeEntryEvent) R
	InvokeRequest func(InvokeRequestEvent) R
	Step          func(StepEvent) R
	EndEntry      func(EndEntryEvent) R
	EndRequest    func(EndRequestEvent) R
}

type eventKindVisitor interface {
	invokeEntry(InvokeEntryEvent)
	invokeRequest(InvokeRequestEvent)
	step(StepEvent)
	endEntry(EndEntryEvent)
	endRequest(EndRequestEvent)
}

type eventKindMatcher[R any] struct {
	cases EventKindCases[R]
	out   R
}

func (m *eventKindMatcher[R]) invokeEntry(k InvokeEntryEvent)     { m.out = m.cases.InvokeEntry(k) }
func (m *eventKindMatcher[R]) invokeRequest(k InvokeRequestEvent) { m.out = m.cases.InvokeRequest(k) }
func (m *eventKindMatcher[R]) step(k StepEvent)                   { m.out = m.cases.Step(k) }
func (m *eventKindMatcher[R]) endEntry(k EndEntryEvent)           { m.out = m.cases.EndEntry(k) }
func (m *eventKindMatcher[R]) endRequest(k EndRequestEvent)       { m.out = m.cases.EndRequest(k) }

// Match runs the case of c for the variant held in ev.Kind.
func (ev Event) Match[R any](c EventKindCases[R]) R {
	m := &eventKindMatcher[R]{cases: c}
	ev.Kind.accept(m)
	return m.out
}

// InvokeEntryEvent starts a Journal entry operation.
type InvokeEntryEvent struct {
	Entry EntryRecord
}

func (k InvokeEntryEvent) accept(v eventKindVisitor) { v.invokeEntry(k) }

// InvokeRequestEvent starts a server request operation.
type InvokeRequestEvent struct {
	Request Request
}

func (k InvokeRequestEvent) accept(v eventKindVisitor) { v.invokeRequest(k) }

// StepEvent records a statement that a Transaction sends before sending it.
type StepEvent struct {
	Step Step
	// CausalSettlements and CausalEmits record pre-send causal inputs for
	// interactive Transaction statements before RPC dispatch.
	CausalSettlements []CausalSettlement
	CausalEmits       []CausalEmit
}

func (k StepEvent) accept(v eventKindVisitor) { v.step(k) }

// ControlResult records the structured response fields of a Control RPC (such
// as KILL QUERY or DROP OUTBOX).
type ControlResult struct {
	Changed opt.Val[bool]   `json:"changed,omitzero"`
	Count   opt.Val[uint64] `json:"count,omitzero"`
}

// EndEntryEvent ends a Journal entry operation.
type EndEntryEvent struct {
	Outcome Outcome
	LSN     opt.Val[logentry.LSN]
	Error   opt.Val[string]
}

func (k EndEntryEvent) accept(v eventKindVisitor) { v.endEntry(k) }

// EndRequestEvent ends a server request operation.
type EndRequestEvent struct {
	Outcome Outcome
	// Response is the answer of the server to a request whose outcome is
	// OK. For a Transaction, it holds the results that the client got,
	// whatever the outcome.
	Response opt.Val[Response]
	// Finish is how the client ended a Transaction: FinishCommit when it
	// sent CommitTx, FinishRollback when it sent RollbackTx, and None when
	// it sent neither. Cut says that the client cut its connection while
	// the request ran.
	Finish opt.Val[string]
	Cut    bool
	// Code, Reason, and ErrorLimit are the code, the reason, and the
	// metadata "limit" field of the error that ended a request.
	// ErrorMatchedCount, ErrorChangedCount, and ErrorStepIndex preserve the
	// structured ErrorInfo metadata fields matchedCount, changedCount, and
	// stepIndex when present (distinguishing absent from 0).
	Code              opt.Val[string]
	Reason            opt.Val[string]
	ErrorLimit        opt.Val[string]
	ErrorMatchedCount opt.Val[uint64]
	ErrorChangedCount opt.Val[uint64]
	ErrorStepIndex    opt.Val[uint32]
	// Control holds the structured response fields of a Control RPC (such as
	// KILL QUERY or DROP OUTBOX). Ops rejects it on non-Control requests.
	Control opt.Val[ControlResult]
	// Error is the error that ended the operation, or why its outcome is
	// unknown.
	Error opt.Val[string]
}

func (k EndRequestEvent) accept(v eventKindVisitor) { v.endRequest(k) }

// Type returns the wire event type of ev ("invoke", "step", "ok", "fail", or
// "unknown").
func (ev Event) Type() string {
	return ev.Match(EventKindCases[string]{
		InvokeEntry:   func(InvokeEntryEvent) string { return TypeInvoke },
		InvokeRequest: func(InvokeRequestEvent) string { return TypeInvoke },
		Step:          func(StepEvent) string { return TypeStep },
		EndEntry:      func(k EndEntryEvent) string { return string(k.Outcome) },
		EndRequest:    func(k EndRequestEvent) string { return string(k.Outcome) },
	})
}

func validOutcome(o Outcome) bool {
	switch o {
	case OK, Fail, Unknown:
		return true
	}
	return false
}

type eventHeaderWire struct {
	Index  int    `json:"index"`
	Op     int    `json:"op"`
	Worker int    `json:"worker"`
	Type   string `json:"type"`
}

type invokeEntryEventWire struct {
	eventHeaderWire
	Entry EntryRecord `json:"entry"`
}

type invokeRequestEventWire struct {
	eventHeaderWire
	Request Request `json:"request"`
}

type stepEventWire struct {
	eventHeaderWire
	Step              Step               `json:"step"`
	CausalSettlements []CausalSettlement `json:"causal_settlements,omitempty"`
	CausalEmits       []CausalEmit       `json:"causal_emits,omitempty"`
}

type endEntryEventWire struct {
	eventHeaderWire
	End   string                `json:"end"`
	LSN   opt.Val[logentry.LSN] `json:"lsn,omitzero"`
	Error opt.Val[string]       `json:"error,omitzero"`
}

type endRequestEventWire struct {
	eventHeaderWire
	End               string                 `json:"end"`
	Response          opt.Val[Response]      `json:"response,omitzero"`
	Finish            opt.Val[string]        `json:"finish,omitzero"`
	Cut               bool                   `json:"cut,omitzero"`
	Code              opt.Val[string]        `json:"code,omitzero"`
	Reason            opt.Val[string]        `json:"reason,omitzero"`
	ErrorLimit        opt.Val[string]        `json:"error_limit,omitzero"`
	ErrorMatchedCount opt.Val[uint64]        `json:"error_matched_count,omitzero"`
	ErrorChangedCount opt.Val[uint64]        `json:"error_changed_count,omitzero"`
	ErrorStepIndex    opt.Val[uint32]        `json:"error_step_index,omitzero"`
	Control           opt.Val[ControlResult] `json:"control,omitzero"`
	Error             opt.Val[string]        `json:"error,omitzero"`
}

func (ev Event) headerWire(typ string) eventHeaderWire {
	return eventHeaderWire{Index: ev.Index, Op: ev.Op, Worker: ev.Worker, Type: typ}
}

func (h eventHeaderWire) toEvent(kind EventKind) Event {
	return Event{Index: h.Index, Op: h.Op, Worker: h.Worker, Kind: kind}
}

// MarshalJSON encodes ev as a single JSON object tagged by "type" (and "end"
// for end events).
func (ev Event) MarshalJSON() ([]byte, error) {
	if ev.Kind == nil {
		return nil, errors.New("event has no kind")
	}
	return ev.Match(EventKindCases[func() ([]byte, error)]{
		InvokeEntry: func(k InvokeEntryEvent) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(invokeEntryEventWire{
					eventHeaderWire: ev.headerWire(TypeInvoke),
					Entry:           k.Entry,
				}, json.Deterministic(true))
			}
		},
		InvokeRequest: func(k InvokeRequestEvent) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(invokeRequestEventWire{
					eventHeaderWire: ev.headerWire(TypeInvoke),
					Request:         k.Request,
				}, json.Deterministic(true))
			}
		},
		Step: func(k StepEvent) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(stepEventWire{
					eventHeaderWire:   ev.headerWire(TypeStep),
					Step:              k.Step,
					CausalSettlements: k.CausalSettlements,
					CausalEmits:       k.CausalEmits,
				}, json.Deterministic(true))
			}
		},
		EndEntry: func(k EndEntryEvent) func() ([]byte, error) {
			return func() ([]byte, error) {
				if !validOutcome(k.Outcome) {
					return nil, fmt.Errorf("end entry event has outcome %q; the outcomes are ok, fail, and unknown", k.Outcome)
				}
				return json.Marshal(endEntryEventWire{
					eventHeaderWire: ev.headerWire(string(k.Outcome)),
					End:             endKindEntry,
					LSN:             k.LSN,
					Error:           k.Error,
				}, json.Deterministic(true))
			}
		},
		EndRequest: func(k EndRequestEvent) func() ([]byte, error) {
			return func() ([]byte, error) {
				if !validOutcome(k.Outcome) {
					return nil, fmt.Errorf("end request event has outcome %q; the outcomes are ok, fail, and unknown", k.Outcome)
				}
				return json.Marshal(endRequestEventWire{
					eventHeaderWire:   ev.headerWire(string(k.Outcome)),
					End:               endKindRequest,
					Response:          k.Response,
					Finish:            k.Finish,
					Cut:               k.Cut,
					Code:              k.Code,
					Reason:            k.Reason,
					ErrorLimit:        k.ErrorLimit,
					ErrorMatchedCount: k.ErrorMatchedCount,
					ErrorChangedCount: k.ErrorChangedCount,
					ErrorStepIndex:    k.ErrorStepIndex,
					Control:           k.Control,
					Error:             k.Error,
				}, json.Deterministic(true))
			}
		},
	})()
}

// UnmarshalJSON decodes a JSON object written by MarshalJSON, rejecting
// unknown members and members belonging to another event variant.
func (ev *Event) UnmarshalJSON(data []byte) error {
	var head struct {
		Type string `json:"type"`
		End  string `json:"end"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return err
	}
	switch head.Type {
	case TypeInvoke:
		var probe struct {
			Entry   opt.Val[EntryRecord] `json:"entry"`
			Request opt.Val[Request]     `json:"request"`
		}
		if err := json.Unmarshal(data, &probe); err != nil {
			return err
		}
		hasEntry, hasReq := probe.Entry.IsSome(), probe.Request.IsSome()
		switch {
		case hasEntry == hasReq:
			return errors.New("invoke event must have exactly one of entry and request")
		case hasEntry:
			var w invokeEntryEventWire
			if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
				return err
			}
			*ev = w.toEvent(InvokeEntryEvent{Entry: w.Entry})
			return nil
		default:
			var w invokeRequestEventWire
			if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
				return err
			}
			*ev = w.toEvent(InvokeRequestEvent{Request: w.Request})
			return nil
		}
	case TypeStep:
		var probe struct {
			Step opt.Val[Step] `json:"step"`
		}
		if err := json.Unmarshal(data, &probe); err != nil {
			return err
		}
		if !probe.Step.IsSome() {
			return errors.New("step event has no step")
		}
		var w stepEventWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		*ev = w.toEvent(StepEvent{
			Step:              w.Step,
			CausalSettlements: w.CausalSettlements,
			CausalEmits:       w.CausalEmits,
		})
		return nil
	case string(OK), string(Fail), string(Unknown):
		outcome := Outcome(head.Type)
		switch head.End {
		case endKindEntry:
			var w endEntryEventWire
			if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
				return err
			}
			*ev = w.toEvent(EndEntryEvent{Outcome: outcome, LSN: w.LSN, Error: w.Error})
			return nil
		case endKindRequest:
			var w endRequestEventWire
			if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
				return err
			}
			*ev = w.toEvent(EndRequestEvent{
				Outcome:           outcome,
				Response:          w.Response,
				Finish:            w.Finish,
				Cut:               w.Cut,
				Code:              w.Code,
				Reason:            w.Reason,
				ErrorLimit:        w.ErrorLimit,
				ErrorMatchedCount: w.ErrorMatchedCount,
				ErrorChangedCount: w.ErrorChangedCount,
				ErrorStepIndex:    w.ErrorStepIndex,
				Control:           w.Control,
				Error:             w.Error,
			})
			return nil
		default:
			return fmt.Errorf("end event has end %q; the end kinds are entry and request", head.End)
		}
	default:
		return fmt.Errorf("event has the type %q; the types are invoke, step, ok, fail, and unknown", head.Type)
	}
}

// EntryRecord is an entry in the history. The keys, the values, and the
// events of the load are text, so that a kept history is readable.
type EntryRecord struct {
	LeaderTime time.Time          `json:"leader_time"`
	Date       opt.Val[time.Time] `json:"date,omitzero"`
	Effects    []EffectRecord     `json:"effects"`
}

// EffectRecord is one mutation of an entry. Exactly one of its members is set.
type EffectRecord struct {
	Put         *PutRecord         `json:"put,omitempty"`
	Delete      *DeleteRecord      `json:"delete,omitempty"`
	DeleteRange *DeleteRangeRecord `json:"delete_range,omitempty"`
	Append      *AppendRecord      `json:"append,omitempty"`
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

// RecordOf returns the record of e. It fails when a mutation is not a
// TablePut, a TableDelete, a TableDeleteRange, or a StreamAppend.
func RecordOf(e logentry.Entry) (*EntryRecord, error) {
	r := &EntryRecord{LeaderTime: e.LeaderTime.Time(), Effects: make([]EffectRecord, len(e.Mutations))}
	if date, ok := e.Date.Get(); ok {
		r.Date = opt.Some(date.Time())
	}
	for i, eff := range e.Mutations {
		switch eff := eff.(type) {
		case logentry.TablePut:
			r.Effects[i].Put = &PutRecord{Key: string(eff.Key), Value: string(eff.Value)}
		case logentry.TableDelete:
			r.Effects[i].Delete = &DeleteRecord{Key: string(eff.Key)}
		case logentry.TableDeleteRange:
			r.Effects[i].DeleteRange = &DeleteRangeRecord{Lower: string(eff.Lower), Upper: string(eff.Upper)}
		case logentry.StreamAppend:
			a := &AppendRecord{Stream: eff.Stream, Position: uint64(eff.Position), Events: make([]string, len(eff.Events))}
			for j, ev := range eff.Events {
				a.Events[j] = string(ev)
			}
			r.Effects[i].Append = a
		default:
			return nil, fmt.Errorf("mutation %d of %d has the type %T, which the history cannot record", i, len(e.Mutations), eff)
		}
	}
	return r, nil
}

// Entry returns the entry of r. It fails when a mutation does not have
// exactly one member.
func (r *EntryRecord) Entry() (logentry.Entry, error) {
	e := logentry.Entry{LeaderTime: ids.StampOf(r.LeaderTime), Mutations: make([]logentry.Mutation, len(r.Effects))}
	if date, ok := r.Date.Get(); ok {
		e.Date = opt.Some(ids.EpochMicrosOf(date))
	}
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
			a := logentry.StreamAppend{Stream: eff.Append.Stream, Position: logentry.StreamPos(eff.Append.Position), Events: make([][]byte, len(eff.Append.Events))}
			for j, ev := range eff.Append.Events {
				a.Events[j] = []byte(ev)
			}
			e.Mutations[i] = a
		}
		if set != 1 {
			return logentry.Entry{}, fmt.Errorf("mutation %d of %d has %d of the members put, delete, delete_range, and append, and a mutation has exactly 1", i, len(r.Effects), set)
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
	// ErrorMatchedCount, ErrorChangedCount, and ErrorStepIndex hold the
	// structured ErrorInfo metadata fields decoded from the error that ended
	// a request, keeping absent distinct from 0.
	ErrorMatchedCount opt.Val[uint64]
	ErrorChangedCount opt.Val[uint64]
	ErrorStepIndex    opt.Val[uint32]
	// Control carries the structured answer of a Control RPC (such as KILL
	// QUERY or DROP OUTBOX) when present.
	Control opt.Val[ControlResult]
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

// ErrNoEnd is the Error of an operation that has no end in the history,
// whose outcome is Unknown.
const ErrNoEnd = "the history has no end of the operation"

// Ops returns the operations of the history h, in the order of their starts.
// An operation that has no end has the outcome Unknown. The request of a
// Transaction gets the statements of its StepEvent events, in their order.
// Ops fails when h is not a history that the harness records: when an event
// is out of order, when an operation starts twice or ends twice, when an end
// has no start, when an end kind does not match its start, or when a
// statement is not of a Transaction that has started and has not ended.
func Ops(h []Event) ([]Op, error) {
	var ops []Op
	ended := map[int]bool{}
	for i, ev := range h {
		if ev.Index != i {
			return nil, fmt.Errorf("event %d of the history has the index %d", i, ev.Index)
		}
		if ev.Kind == nil {
			return nil, fmt.Errorf("event %d has no kind", i)
		}
		err := ev.Match(EventKindCases[error]{
			InvokeEntry: func(k InvokeEntryEvent) error {
				if ev.Op != len(ops) {
					return fmt.Errorf("event %d starts operation %d, and the next operation to start is %d", i, ev.Op, len(ops))
				}
				e, err := k.Entry.Entry()
				if err != nil {
					return fmt.Errorf("event %d starts operation %d: %w", i, ev.Op, err)
				}
				ops = append(ops, Op{ID: ev.Op, Worker: ev.Worker, Entry: e, Outcome: Unknown, Error: ErrNoEnd, Invoked: i, Ended: -1})
				return nil
			},
			InvokeRequest: func(k InvokeRequestEvent) error {
				if ev.Op != len(ops) {
					return fmt.Errorf("event %d starts operation %d, and the next operation to start is %d", i, ev.Op, len(ops))
				}
				if k.Request.Body == nil {
					return fmt.Errorf("event %d starts operation %d with a request that has no body", i, ev.Op)
				}
				req := k.Request
				if tx, ok := req.Transaction(); ok {
					tx.Steps = nil
					tx.CausalSettlements = nil
					tx.CausalEmits = nil
					req.Body = tx
				}
				ops = append(ops, Op{ID: ev.Op, Worker: ev.Worker, Request: &req, Outcome: Unknown, Error: ErrNoEnd, Invoked: i, Ended: -1})
				return nil
			},
			Step: func(k StepEvent) error {
				if ev.Op < 0 || ev.Op >= len(ops) || ended[ev.Op] {
					return fmt.Errorf("event %d is a statement of operation %d, which has not started or has ended", i, ev.Op)
				}
				op := &ops[ev.Op]
				if op.Request == nil {
					return fmt.Errorf("event %d is a statement of operation %d, which is not a Transaction", i, ev.Op)
				}
				tx, ok := op.Request.Transaction()
				if !ok {
					return fmt.Errorf("event %d is a statement of operation %d, which is not a Transaction", i, ev.Op)
				}
				if ev.Worker != op.Worker {
					return fmt.Errorf("event %d is a statement of operation %d of worker %d, and operation %d is of worker %d", i, ev.Op, ev.Worker, ev.Op, op.Worker)
				}
				tx.Steps = append(tx.Steps, k.Step)
				tx.CausalSettlements = append(tx.CausalSettlements, k.CausalSettlements...)
				tx.CausalEmits = append(tx.CausalEmits, k.CausalEmits...)
				op.Request.Body = tx
				return nil
			},
			EndEntry: func(k EndEntryEvent) error {
				if !validOutcome(k.Outcome) {
					return fmt.Errorf("event %d has outcome %q; the outcomes are ok, fail, and unknown", i, k.Outcome)
				}
				if ev.Op < 0 || ev.Op >= len(ops) {
					return fmt.Errorf("event %d ends operation %d, which has not started", i, ev.Op)
				}
				if ended[ev.Op] {
					return fmt.Errorf("event %d ends operation %d, which has ended", i, ev.Op)
				}
				op := &ops[ev.Op]
				if op.Request != nil {
					return fmt.Errorf("event %d ends operation %d as an entry, and operation %d sent a request", i, ev.Op, ev.Op)
				}
				if ev.Worker != op.Worker {
					return fmt.Errorf("event %d ends operation %d of worker %d, and operation %d is of worker %d", i, ev.Op, ev.Worker, ev.Op, op.Worker)
				}
				ended[ev.Op] = true
				op.Outcome, op.Ended = k.Outcome, i
				if lsn, ok := k.LSN.Get(); ok {
					op.LSN = lsn
				}
				if msg, ok := k.Error.Get(); ok {
					op.Error = msg
				} else {
					op.Error = ""
				}
				return nil
			},
			EndRequest: func(k EndRequestEvent) error {
				if !validOutcome(k.Outcome) {
					return fmt.Errorf("event %d has outcome %q; the outcomes are ok, fail, and unknown", i, k.Outcome)
				}
				if ev.Op < 0 || ev.Op >= len(ops) {
					return fmt.Errorf("event %d ends operation %d, which has not started", i, ev.Op)
				}
				if ended[ev.Op] {
					return fmt.Errorf("event %d ends operation %d, which has ended", i, ev.Op)
				}
				op := &ops[ev.Op]
				if op.Request == nil {
					return fmt.Errorf("event %d ends operation %d as a request, and operation %d sent an entry", i, ev.Op, ev.Op)
				}
				if ev.Worker != op.Worker {
					return fmt.Errorf("event %d ends operation %d of worker %d, and operation %d is of worker %d", i, ev.Op, ev.Worker, ev.Op, op.Worker)
				}
				ended[ev.Op] = true
				op.Outcome, op.Ended = k.Outcome, i
				if resp, ok := k.Response.Get(); ok {
					op.Response = new(resp)
				}
				if finish, ok := k.Finish.Get(); ok {
					op.Finish = finish
				}
				op.Cut = k.Cut
				if code, ok := k.Code.Get(); ok {
					op.Code = code
				}
				if reason, ok := k.Reason.Get(); ok {
					op.Reason = reason
				}
				if lim, ok := k.ErrorLimit.Get(); ok {
					op.ErrorLimit = lim
				}
				op.ErrorMatchedCount = k.ErrorMatchedCount
				op.ErrorChangedCount = k.ErrorChangedCount
				if k.Control.IsSome() {
					if _, isCtrl := op.Request.Control(); !isCtrl {
						return fmt.Errorf("event %d ends operation %d with control response fields, and operation %d is a %s request", i, ev.Op, ev.Op, op.Request.Method())
					}
				}
				op.ErrorStepIndex = k.ErrorStepIndex
				op.Control = k.Control
				if msg, ok := k.Error.Get(); ok {
					op.Error = msg
				} else {
					op.Error = ""
				}
				return nil
			},
		})
		if err != nil {
			return nil, err
		}
	}
	return ops, nil
}

// WriteHistory writes h to w, one event on each line.
func WriteHistory(w io.Writer, h []Event) error {
	bw := bufio.NewWriter(w)
	for _, ev := range h {
		b, err := json.Marshal(ev, json.Deterministic(true))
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

// ReadHistory reads a history that WriteHistory wrote. It fails on a line
// that is not an event, and on a member that Event does not have.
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
