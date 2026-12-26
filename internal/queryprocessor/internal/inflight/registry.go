// Package inflight tracks active queries, transactions, and watches on a node
// and coordinates KILL QUERY cancellation with commit submission and retry.
//
// # Invariants
//
//   - Handle.mu is never held while waiting on attemptDone or done, or while
//     calling cancel or onWin. Registry.mu is never held while locking
//     Handle.mu or waiting on a Handle channel.
//   - Registry.byID removes an entry exclusively in Handle.Close. Finish and
//     LeaveCommit mark the Handle closed without removing it from byID, and
//     List omits handles in the closed state.
//   - Each Handle runs a 5-state machine: stateRunning, stateCommitting,
//     stateCommitKilling, stateKilling, and stateClosed.
//   - EnterCommit transitions stateRunning -> stateCommitting and returns a
//     context that retains all values of killCtx, ignores KILL QUERY
//     cancellation, and still cancels when the registration parent context
//     cancels.
//   - LeaveCommit(OutcomeRetryableAbort) transitions stateCommitting ->
//     stateRunning (returning nil so batch retries continue without spurious
//     QUERY_KILLED) and transitions stateCommitKilling -> stateClosed (setting
//     killWon = true and returning QUERY_KILLED).
//   - LeaveCommit(OutcomeCommitted) and LeaveCommit(OutcomeUnknown) transition
//     stateCommitting or stateCommitKilling -> stateClosed with killWon = false,
//     unblocking any waiting Kill with false.
//   - Kill(ctx, id, onWin) waits (with no registry or handle lock held) until
//     the target exits, finishes its in-flight commit attempt, or ctx ends.
//     Only the primary Kill registers onWin. When killWon transitions to true,
//     onWin runs synchronously with no lock held before attemptDone or done
//     closes, even if ctx already ended. When killWon settles to false, onWin
//     is cleared and never called. When waitCh and ctx.Done are both ready,
//     waitCh wins. When ctx ends first, Kill returns (false, ctx.Err()) and
//     the delivered kill signal still proceeds.
//   - MapErr rewrites context.Canceled to QUERY_KILLED only when Handle.state
//     is stateKilling or stateClosed with killWon = true. It never inspects
//     context.Cause and never rewrites cancellation after OutcomeCommitted or
//     OutcomeUnknown.
//   - Only the first Kill call that transitions out of stateRunning or
//     stateCommitting can return true; concurrent Kill calls wait for the same
//     channel and return false.
//   - Transitioning ExecState to ExecIdle retains the last recorded normalized
//     SQL statement and truncation flag.
//   - Entry and Snapshot carry no NodeID.
package inflight

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Kind identifies the category of an in-flight execution.
type Kind uint8

const (
	KindQuery Kind = iota + 1
	KindBatchTx
	KindInteractiveTx
	KindWatch
)

// Valid reports whether k is one of the defined Kind values.
func (k Kind) Valid() bool {
	switch k {
	case KindQuery, KindBatchTx, KindInteractiveTx, KindWatch:
		return true
	}
	return false
}

// String returns the canonical system.queries kind label for k.
func (k Kind) String() string {
	switch k {
	case KindQuery:
		return "QUERY"
	case KindBatchTx:
		return "BATCH_TX"
	case KindInteractiveTx:
		return "INTERACTIVE_TX"
	case KindWatch:
		return "WATCH"
	}
	return fmt.Sprintf("UNKNOWN_KIND_%d", k)
}

// ExecState reports whether an execution is actively running on the server,
// waiting for a heavy-statement seat, or waiting for the next client message
// in an interactive transaction.
type ExecState uint8

const (
	ExecRunning ExecState = iota + 1
	ExecWaiting
	ExecIdle
)

// String returns the canonical system.queries state label for s.
func (s ExecState) String() string {
	switch s {
	case ExecRunning:
		return "RUNNING"
	case ExecWaiting:
		return "WAITING"
	case ExecIdle:
		return "IDLE"
	}
	return fmt.Sprintf("UNKNOWN_STATE_%d", s)
}

// Outcome classifies the result of one commit submission passed to LeaveCommit.
type Outcome uint8

const (
	// OutcomeCommitted indicates the commit entry was committed.
	OutcomeCommitted Outcome = iota + 1
	// OutcomeRetryableAbort indicates the commit attempt did not commit and
	// can safely retry (or fail with QUERY_KILLED if a kill was requested).
	OutcomeRetryableAbort
	// OutcomeUnknown indicates whether the commit committed is unknown.
	OutcomeUnknown
)

// FinishOutcome classifies the terminal outcome of an execution passed to Finish.
type FinishOutcome uint8

const (
	FinishOK FinishOutcome = iota + 1
	FinishKilled
	FinishFailed
)

type state uint8

const (
	stateRunning state = iota + 1
	stateCommitting
	stateCommitKilling
	stateKilling
	stateClosed
)

type handleKey struct{}

// TenantInfo pairs a tenant key with the snapshot tenant type name recorded
// when the execution started.
type TenantInfo struct {
	Key  tenant.Key
	Type dberr.Ident
}

// Entry holds the immutable metadata supplied when registering an execution.
type Entry struct {
	Kind      Kind
	Principal authz.Principal
	Tenant    opt.Val[TenantInfo]
	Tag       opt.Val[ids.Tag]
	StartedAt time.Time
	Statement opt.Val[syntax.Shape]
}

// Snapshot is an immutable point-in-time view of one active Handle.
type Snapshot struct {
	ID                 ids.QueryID
	Kind               Kind
	Principal          authz.Principal
	Tenant             opt.Val[TenantInfo]
	Tag                opt.Val[ids.Tag]
	StartedAt          time.Time
	State              ExecState
	Statement          opt.Val[syntax.NormalizedSQL]
	StatementTruncated bool
}

// Registry tracks all live Handles across one node. Its methods are safe for
// concurrent use.
type Registry struct {
	mu   sync.Mutex
	byID map[ids.QueryID]*Handle
}

// New returns an empty Registry.
func New() *Registry {
	return &Registry{byID: make(map[ids.QueryID]*Handle)}
}

// Register allocates a random non-zero QueryID and registers e with parent.
func (r *Registry) Register(parent context.Context, e Entry) (context.Context, *Handle, error) {
	id, err := ids.NewQueryID(rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	return r.RegisterWithID(parent, id, e)
}

// RegisterWithID registers e under the caller-supplied non-zero id. It fails
// if id is zero, e.Kind is invalid, or id is already registered in r.
func (r *Registry) RegisterWithID(parent context.Context, id ids.QueryID, e Entry) (context.Context, *Handle, error) {
	if r == nil {
		return nil, nil, dberr.Internal(errors.New("inflight registry is nil"))
	}
	if id == (ids.QueryID{}) {
		return nil, nil, errors.New("register inflight query: query ID is zero")
	}
	if !e.Kind.Valid() {
		return nil, nil, fmt.Errorf("register inflight query: invalid kind %d", e.Kind)
	}
	killCtx, cancel := context.WithCancelCause(parent)
	var stmt opt.Val[syntax.NormalizedSQL]
	var truncated bool
	if shape, ok := e.Statement.Get(); ok {
		stmt = opt.Some(shape.Statement)
		truncated = shape.Truncated
	}
	h := &Handle{
		reg:           r,
		id:            id,
		kind:          e.Kind,
		principal:     e.Principal,
		tenant:        e.Tenant,
		tag:           e.Tag,
		startedAt:     e.StartedAt,
		parent:        parent,
		cancel:        cancel,
		done:          make(chan struct{}),
		state:         stateRunning,
		execState:     ExecRunning,
		stmt:          stmt,
		stmtTruncated: truncated,
	}
	h.killCtx = context.WithValue(killCtx, handleKey{}, h)
	r.mu.Lock()
	if _, exists := r.byID[id]; exists {
		r.mu.Unlock()
		cancel(nil)
		return nil, nil, fmt.Errorf("register inflight query: query ID %s is already active", id)
	}
	r.byID[id] = h
	r.mu.Unlock()
	return h.killCtx, h, nil
}

// LookupHandle returns the Handle attached to ctx, if any.
func LookupHandle(ctx context.Context) (*Handle, bool) {
	h, ok := ctx.Value(handleKey{}).(*Handle)
	return h, ok && h != nil
}

// WithoutHandle returns a child context that preserves ctx cancellation and
// values while detaching any active inflight Handle so internal coordination
// commits do not close the caller's handle.
func WithoutHandle(ctx context.Context) context.Context {
	return context.WithValue(ctx, handleKey{}, (*Handle)(nil))
}

// Len returns the number of handles currently stored in byID, including closed
// handles whose Close has not yet run.
func (r *Registry) Len() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.byID)
}

// Kill requests termination of the execution identified by id and waits (with
// no registry or handle lock held) until the execution either exits, finishes
// its in-flight commit attempt, or ctx ends. It returns true only for the
// single primary caller that caused termination. If non-nil, onWin is
// registered only by the primary caller and runs synchronously with no lock
// held before Kill's wait channel closes when termination succeeds (even if
// ctx ends first), and is discarded if termination fails. When the wait
// channel and ctx.Done are both ready, the wait channel wins. If ctx ends
// before the target settles, Kill returns (false, ctx.Err()) while the
// delivered kill signal proceeds.
func (r *Registry) Kill(ctx context.Context, id ids.QueryID, onWin func()) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if r == nil || id == (ids.QueryID{}) {
		return false, nil
	}
	r.mu.Lock()
	h := r.byID[id]
	r.mu.Unlock()
	if h == nil {
		return false, nil
	}
	return h.kill(ctx, onWin)
}

// List returns snapshots of all non-closed executions sorted by
// (StartedAt truncated to microseconds, ID).
func (r *Registry) List() []Snapshot {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	handles := make([]*Handle, 0, len(r.byID))
	for _, h := range r.byID {
		handles = append(handles, h)
	}
	r.mu.Unlock()

	out := make([]Snapshot, 0, len(handles))
	for _, h := range handles {
		if snap, ok := h.snapshot(); ok {
			out = append(out, snap)
		}
	}
	slices.SortFunc(out, func(a, b Snapshot) int {
		am := ids.EpochMicrosOf(a.StartedAt.Truncate(time.Microsecond))
		bm := ids.EpochMicrosOf(b.StartedAt.Truncate(time.Microsecond))
		if c := cmp.Compare(am, bm); c != 0 {
			return c
		}
		ab, bb := a.ID.Bytes(), b.ID.Bytes()
		return bytes.Compare(ab[:], bb[:])
	})
	return out
}

// KillError returns a fresh QUERY_KILLED error.
func KillError() error {
	return dberr.New(reasons.QueryKilled, "the query was stopped by KILL QUERY")
}

// IsKilled reports whether err is a *dberr.Error with reason QUERY_KILLED.
func IsKilled(err error) bool {
	e, ok := errors.AsType[*dberr.Error](err)
	return ok && e.Reason() == reasons.QueryKilled
}

// Handle represents one registered execution in a Registry. Its methods are
// safe for concurrent use.
type Handle struct {
	reg       *Registry
	id        ids.QueryID
	kind      Kind
	principal authz.Principal
	tenant    opt.Val[TenantInfo]
	tag       opt.Val[ids.Tag]
	startedAt time.Time
	parent    context.Context
	killCtx   context.Context
	cancel    context.CancelCauseFunc
	done      chan struct{}

	mu            sync.Mutex
	state         state
	execState     ExecState
	waiting       func() bool
	stmt          opt.Val[syntax.NormalizedSQL]
	stmtTruncated bool
	attemptDone   chan struct{}
	stopSend      func()
	onWin         func()
	killWon       bool
}

// ID returns the QueryID of h.
func (h *Handle) ID() ids.QueryID { return h.id }

// ParentCtx returns the registration parent context, which cancels when the
// caller cancels the request but not when KILL QUERY cancels h.
func (h *Handle) ParentCtx() context.Context { return h.parent }

// SetState updates the reported execution state unless h is closed.
// Transitioning to ExecIdle preserves the last recorded statement.
// ExecWaiting is derived at snapshot time from SetWaiting and is ignored here.
func (h *Handle) SetState(s ExecState) {
	if s != ExecRunning && s != ExecIdle {
		return
	}
	h.mu.Lock()
	if h.state != stateClosed {
		h.execState = s
	}
	h.mu.Unlock()
}

// SetWaiting registers fn to report whether h waits for a heavy-statement seat
// with no part currently computing. Passing nil clears the predicate.
func (h *Handle) SetWaiting(fn func() bool) {
	h.mu.Lock()
	if h.state != stateClosed {
		h.waiting = fn
	}
	h.mu.Unlock()
}

// SetStatement records the normalized SQL shape currently running on h unless h
// is closed.
func (h *Handle) SetStatement(stmt syntax.NormalizedSQL, truncated bool) {
	h.mu.Lock()
	if h.state != stateClosed {
		h.stmt = opt.Some(stmt)
		h.stmtTruncated = truncated
	}
	h.mu.Unlock()
}

// EnterCommit transitions stateRunning -> stateCommitting and returns a commit
// context derived from context.WithoutCancel(killCtx) that still cancels when
// the registration parent context cancels. If a kill was already requested, it
// returns QUERY_KILLED and refuses submission.
func (h *Handle) EnterCommit() (context.Context, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch h.state {
	case stateRunning:
		h.state = stateCommitting
		h.attemptDone = make(chan struct{})
		base := context.WithoutCancel(h.killCtx)
		if h.parent.Done() == nil {
			return base, nil
		}
		sendCtx, cancelSend := context.WithCancelCause(base)
		if h.parent.Err() != nil {
			cancelSend(context.Cause(h.parent))
			return sendCtx, nil
		}
		stopParent := context.AfterFunc(h.parent, func() {
			cancelSend(context.Cause(h.parent))
		})
		h.stopSend = func() {
			stopParent()
			cancelSend(nil)
		}
		return sendCtx, nil
	case stateKilling:
		return nil, KillError()
	case stateClosed:
		if h.killWon {
			return nil, KillError()
		}
		return nil, dberr.Internal(errors.New("inflight handle entered commit after close"))
	case stateCommitting, stateCommitKilling:
		return nil, dberr.Internal(errors.New("inflight handle entered commit while already committing"))
	default:
		return nil, dberr.Internal(fmt.Errorf("inflight handle has invalid state %d", h.state))
	}
}

// LeaveCommit completes one commit attempt started by EnterCommit.
// OutcomeRetryableAbort returns stateCommitting -> stateRunning with nil
// error, or transitions stateCommitKilling -> stateClosed with killWon = true,
// invokes onWin with no lock held before unblocking waiters, and returns
// QUERY_KILLED. OutcomeCommitted and OutcomeUnknown transition to stateClosed
// with killWon = false and discard onWin.
func (h *Handle) LeaveCommit(outcome Outcome) error {
	h.mu.Lock()
	if h.state != stateCommitting && h.state != stateCommitKilling {
		h.mu.Unlock()
		return dberr.Internal(fmt.Errorf("inflight handle left commit in state %d", h.state))
	}
	stopSend := h.stopSend
	h.stopSend = nil
	attemptDone := h.attemptDone
	h.attemptDone = nil
	var (
		retErr    error
		closeDone bool
		onWin     func()
	)
	switch outcome {
	case OutcomeRetryableAbort:
		if h.state == stateCommitKilling {
			h.state = stateClosed
			h.killWon = true
			onWin = h.onWin
			h.onWin = nil
			closeDone = true
			retErr = KillError()
		} else {
			h.state = stateRunning
		}
	case OutcomeCommitted, OutcomeUnknown:
		wasKilling := h.state == stateCommitKilling
		h.state = stateClosed
		if outcome == OutcomeCommitted && wasKilling && testport.Enabled && testport.Defect(testport.KillQueryReportsChangedAfterCommit) {
			h.killWon = true
			onWin = h.onWin
		} else {
			h.killWon = false
		}
		h.onWin = nil
		closeDone = true
	default:
		h.state = stateClosed
		h.killWon = false
		h.onWin = nil
		closeDone = true
		retErr = dberr.Internal(fmt.Errorf("inflight handle left commit with invalid outcome %d", outcome))
	}
	h.mu.Unlock()
	if stopSend != nil {
		stopSend()
	}
	if onWin != nil {
		onWin()
	}
	if attemptDone != nil {
		close(attemptDone)
	}
	if closeDone {
		close(h.done)
	}
	return retErr
}

// Finish marks h closed with outcome and wakes any waiting Kill caller. When
// termination wins, onWin runs with no lock held before waiters unblock. A
// call after h is already closed is a no-op so LeaveCommit outcomes are
// preserved.
func (h *Handle) Finish(outcome FinishOutcome) {
	h.mu.Lock()
	if h.state == stateClosed {
		h.mu.Unlock()
		return
	}
	stopSend := h.stopSend
	h.stopSend = nil
	attemptDone := h.attemptDone
	h.attemptDone = nil
	wasKilling := h.state == stateKilling || h.state == stateCommitKilling
	h.state = stateClosed
	h.killWon = wasKilling && outcome == FinishKilled
	var onWin func()
	if h.killWon {
		onWin = h.onWin
	}
	h.onWin = nil
	h.mu.Unlock()
	if stopSend != nil {
		stopSend()
	}
	if onWin != nil {
		onWin()
	}
	if attemptDone != nil {
		close(attemptDone)
	}
	close(h.done)
}

// Close finishes h if not already finished, cancels its derived context to
// release parent resources, and removes h.id from its Registry.
func (h *Handle) Close() {
	h.Finish(FinishFailed)
	h.cancel(nil)
	h.reg.mu.Lock()
	if h.reg.byID[h.id] == h {
		delete(h.reg.byID, h.id)
	}
	h.reg.mu.Unlock()
}

// KillErr returns QUERY_KILLED when a kill has been requested or won on h.
func (h *Handle) KillErr() error {
	h.mu.Lock()
	killed := h.state == stateKilling || h.state == stateCommitKilling || (h.state == stateClosed && h.killWon)
	h.mu.Unlock()
	if killed {
		return KillError()
	}
	return nil
}

// MapErr replaces context.Canceled with QUERY_KILLED only when h is in
// stateKilling or closed with killWon = true. It never inspects context.Cause
// and never rewrites cancellation after OutcomeCommitted or OutcomeUnknown.
func (h *Handle) MapErr(err error) error {
	if err == nil || !errors.Is(err, context.Canceled) {
		return err
	}
	h.mu.Lock()
	killed := h.state == stateKilling || (h.state == stateClosed && h.killWon)
	h.mu.Unlock()
	if killed {
		return KillError()
	}
	return err
}

func (h *Handle) kill(ctx context.Context, onWin func()) (bool, error) {
	h.mu.Lock()
	var (
		waitCh            chan struct{}
		primary           bool
		doCancel          bool
		enteredCommitKill bool
	)
	switch h.state {
	case stateClosed:
		h.mu.Unlock()
		return false, nil
	case stateRunning:
		h.state = stateKilling
		h.onWin = onWin
		waitCh = h.done
		primary = true
		doCancel = true
	case stateCommitting:
		h.state = stateCommitKilling
		h.onWin = onWin
		waitCh = h.attemptDone
		primary = true
		doCancel = true
		enteredCommitKill = true
	case stateKilling:
		waitCh = h.done
	case stateCommitKilling:
		waitCh = h.attemptDone
	}
	h.mu.Unlock()

	if doCancel {
		h.cancel(KillError())
	}
	if enteredCommitKill && testport.Enabled {
		testport.Hold(testport.Disk, testport.CommitApplyHold, func() {})
	}
	select {
	case <-waitCh:
	case <-ctx.Done():
		select {
		case <-waitCh:
		default:
			return false, ctx.Err()
		}
	}
	if !primary {
		return false, nil
	}
	h.mu.Lock()
	won := h.killWon
	h.mu.Unlock()
	return won, nil
}

func (h *Handle) snapshot() (Snapshot, bool) {
	h.mu.Lock()
	if h.state == stateClosed {
		h.mu.Unlock()
		return Snapshot{}, false
	}
	execState := h.execState
	waiting := h.waiting
	snap := Snapshot{
		ID:                 h.id,
		Kind:               h.kind,
		Principal:          h.principal,
		Tenant:             h.tenant,
		Tag:                h.tag,
		StartedAt:          h.startedAt,
		State:              execState,
		Statement:          h.stmt,
		StatementTruncated: h.stmtTruncated,
	}
	h.mu.Unlock()
	if snap.State == ExecRunning && waiting != nil && waiting() {
		snap.State = ExecWaiting
	}
	return snap, true
}
