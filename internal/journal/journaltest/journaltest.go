// Package journaltest runs a Journal for a test, and waits for the State
// Machine that the Journal feeds.
//
// Run of a Journal returns only when its context ends, when the State
// Machine fails, or when the Journal closes. So a test that wants the State
// Machine to have some entries must stop Run at the right time, or call Run
// in another goroutine and wait. A wait that a test writes for itself goes
// wrong in two ways. It reads a field that the goroutine of Run writes. Or
// it waits in a select for "the State Machine has the entries" and for "Run
// returned", and when both are true, the select takes one of them at random.
// The tests wait only through this package:
//
//   - RunTo calls Run in the goroutine of the test, and decides after Run
//     returned.
//   - Start calls Run in a new goroutine. The waits of its Run read one state
//     under one lock, and look first at whether the State Machine has the
//     entries.
//
// NoSnapshots gives the snapshot methods to a State Machine of a test that
// runs on a Journal of one node, which never passes or asks for a snapshot.
//
// ApplyGate holds the State Machine of one shard at an LSN, while the Journal
// goes on to commit. LSNs are per shard, so each shard needs its own gate.
// The gate waits before it calls Apply or InstallSnapshot of the State
// Machine, and so outside the apply locks of the code under test. When the
// context of Run ends during a hold, the call returns the error of the context
// and does not reach the State Machine. A caller that gives a gated Log to a
// durable node.Node must call Release before Node.Close, because Close drains
// the committed entries with a context that does not end.
//
// # A simulated group of nodes
//
// Cluster simulates several nodes in one process, on the parts of
// internal/testkit/sim, and Group is the Journal of one shard on them: a
// Raft group with a replica on some of the nodes. Log of a node is the
// journal.Log of the shard on that node, so the boundary tests and the tests
// of a node run on it as on a Journal of one node. A test also cuts and
// heals links, makes a replica start an election, moves the leadership, adds
// a node, restarts a node, and waits on the virtual time.
//
// A replica follows Raft. Its term only grows. A candidate needs the votes
// of a quorum, and a node votes only for a log at least as new as its own. A
// new leader appends an entry with no LSN, and is ready when that entry
// commits, at the LSN of the last entry before it. A leader that heard from
// no quorum for an election timeout steps down. A read waits for the next
// round of heartbeats after it, and one round confirms every read that waits
// for it. A follower drops the entries after the first entry whose term
// differs from the leader, and only entries that are not committed. An
// entry and its ticket have the term of the leader that received it, and
// the commit of an entry of a later term at or after its index tells that
// the entry is lost.
//
// A replica drops the entries up to a checkpoint. When a replica needs the
// entries that the leader dropped, the leader sends the snapshot that it
// keeps, or asks the Run on its node for one with TakeSnapshot, after the
// State Machine applied every committed entry. A snapshot carries the
// membership at its LSN, and a replica refuses a snapshot whose membership
// does not have it. The leader keeps the last snapshot that it took, and a
// follower the last one that it got. Run passes that snapshot in place of
// the entries that the log no longer has.
//
// Every event of the simulation, and every call of a Log, holds one lock of
// the Cluster. Its driver runs one event at a time, when every other
// goroutine of the bubble waits. So the replicas change only in the events
// and in the calls of the test, and the same seed with the same calls gives
// the same trace. Defects turn on bugs that the boundary tests must catch.
package journaltest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
)

// waitLimit is the longest time that a wait of this package waits. A Log
// Layer that passes no entry then fails the test with what the State Machine
// has, and not with the end of the whole run of the tests.
const waitLimit = 30 * time.Second

// errLimit is the cause of the end of a wait that took waitLimit.
var errLimit = fmt.Errorf("the wait took more than %s", waitLimit)

// ErrStopped is in the chain of the error of WaitApplied when Run returned
// before the State Machine had the entries. The error of Run is in the chain
// too.
var ErrStopped = errors.New("Run returned before the state machine had the entries")

// errNoError stands in the text of an error for the error of a Run that
// returned nil. A Run of a Journal that keeps its promises returns an
// error always.
var errNoError = errors.New("no error")

// errPastTarget is the error of the State Machine of RunTo for an entry
// after its target.
var errPastTarget = errors.New("the entry is after the target of the run")

// RunTo runs l on sm until sm has the entries up to LSN target, and no entry
// after it. It calls Run in the calling goroutine, and returns after Run
// returned. It returns nil at once when sm has the entries up to target
// before the call.
//
// RunTo stops Run when sm reaches target, and refuses each entry and each
// snapshot of the state after target. Run can pass the next entry before it sees that it must stop, so
// RunTo decides only after Run returned, from whether sm reached target. It
// returns an error when Run returned before that, with the error of Run in
// the chain, and when Run returned another error than the one of its stop.
func RunTo(ctx context.Context, l journal.Log, sm journal.StateMachine, target logentry.LSN) error {
	if sm.AppliedLSN() >= target {
		return nil
	}
	//detcheck:allow waitLimit caps a stalled Journal run using virtual time inside synctest and a safety deadline outside
	ctx, cancel := context.WithTimeoutCause(ctx, waitLimit, errLimit)
	defer cancel()
	s := &upTo{sm: sm, target: target, stop: cancel}
	err := l.Run(ctx, s)
	if !s.hasReached() {
		return fmt.Errorf("Run returned before the state machine reached LSN %d; it has the entries up to LSN %d: %w", target, sm.AppliedLSN(), withCause(ctx, err))
	}
	if !errors.Is(err, context.Canceled) && !errors.Is(err, errPastTarget) {
		return fmt.Errorf("Run returned after the state machine reached LSN %d: %w", target, orNoError(err))
	}
	return nil
}

// upTo is the State Machine that RunTo gives to Run. It passes the calls to
// sm, stops the run when sm reaches target, and refuses the entries after
// target.
type upTo struct {
	sm     journal.StateMachine
	target logentry.LSN
	// stop ends the context of the run.
	stop func()

	mu      sync.Mutex
	reached bool
}

func (s *upTo) AppliedLSN() logentry.LSN { return s.sm.AppliedLSN() }

func (s *upTo) Apply(ticket logentry.Ticket, data []byte) error {
	if ticket.LSN() > s.target {
		return errPastTarget
	}
	if err := s.sm.Apply(ticket, data); err != nil {
		return err
	}
	s.check()
	return nil
}

func (s *upTo) TakeSnapshot() (journal.Snapshot, error) { return s.sm.TakeSnapshot() }

func (s *upTo) InstallSnapshot(snap journal.Snapshot) error {
	if snap.LSN() > s.target {
		return errPastTarget
	}
	if err := s.sm.InstallSnapshot(snap); err != nil {
		return err
	}
	s.check()
	return nil
}

// check records that sm reached target, and stops the run then.
func (s *upTo) check() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.reached && s.sm.AppliedLSN() >= s.target {
		s.reached = true
		s.stop()
	}
}

func (s *upTo) hasReached() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reached
}

// Run is one call of Run of a Journal in a goroutine of its own. Its
// methods are safe for concurrent use.
type Run struct {
	// cancel ends the context of the call.
	cancel context.CancelFunc

	// mu guards the fields below. changed tells the waits that one of them
	// changed, or that the context of a wait ended.
	mu      sync.Mutex
	changed *sync.Cond
	// applied is the LSN of the last entry that the State Machine has.
	applied logentry.LSN
	// returned says that the call returned, with the error err.
	returned bool
	err      error
}

// Start calls l.Run with sm in a new goroutine, and returns the call. The
// call ends when ctx ends, at Stop, or when Run returns by itself. Stop or
// Wait waits for its end.
//
// The Journal gets sm inside a State Machine that records each entry that
// sm took. So WaitApplied does not read sm.
func Start(ctx context.Context, l journal.Log, sm journal.StateMachine) *Run {
	ctx, cancel := context.WithCancel(ctx)
	r := &Run{cancel: cancel, applied: sm.AppliedLSN()}
	r.changed = sync.NewCond(&r.mu)
	//detcheck:allow Run runs beside the test until Stop, and Wait waits for its end
	go func() {
		err := l.Run(ctx, tracked{sm: sm, run: r})
		r.mu.Lock()
		defer r.mu.Unlock()
		r.returned, r.err = true, err
		r.changed.Broadcast()
	}()
	return r
}

// tracked is the State Machine that Start gives to Run. It passes the calls
// to sm, and records in run what sm took.
type tracked struct {
	sm  journal.StateMachine
	run *Run
}

func (t tracked) AppliedLSN() logentry.LSN { return t.sm.AppliedLSN() }

func (t tracked) Apply(ticket logentry.Ticket, data []byte) error {
	if err := t.sm.Apply(ticket, data); err != nil {
		return err
	}
	t.run.advance(ticket.LSN())
	return nil
}

func (t tracked) TakeSnapshot() (journal.Snapshot, error) { return t.sm.TakeSnapshot() }

func (t tracked) InstallSnapshot(snap journal.Snapshot) error {
	if err := t.sm.InstallSnapshot(snap); err != nil {
		return err
	}
	t.run.advance(t.sm.AppliedLSN())
	return nil
}

// advance records that the State Machine has the entries up to lsn.
func (r *Run) advance(lsn logentry.LSN) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.applied = lsn
	r.changed.Broadcast()
}

// WaitApplied waits until the State Machine has the entries up to lsn. It
// returns nil when the State Machine has them, also when Run returned after
// it passed them.
//
// It returns an error with ErrStopped and the error of Run in its chain when
// Run returned and the State Machine does not have the entries. It returns
// an error when ctx ends first, or after 30 seconds.
func (r *Run) WaitApplied(ctx context.Context, lsn logentry.LSN) error {
	return r.wait(ctx, func() (bool, error) {
		switch {
		case r.applied >= lsn:
			return true, nil
		case r.returned:
			return true, fmt.Errorf("%w up to LSN %d; it has the entries up to LSN %d: %w", ErrStopped, lsn, r.applied, orNoError(r.err))
		}
		return false, nil
	}, func(cause error) error {
		return fmt.Errorf("the state machine has the entries up to LSN %d, want up to LSN %d: %w", r.applied, lsn, cause)
	})
}

// Wait waits until Run returns by itself, and returns the error of Run. It
// returns another error when ctx ends first, or after 30 seconds.
func (r *Run) Wait(ctx context.Context) error {
	return r.wait(ctx, func() (bool, error) {
		return r.returned, r.err
	}, func(cause error) error {
		return fmt.Errorf("Run did not return: %w", cause)
	})
}

// Stop ends the context of the call, waits until Run returned, and returns
// the error of Run. That is the error of the context for a Run that Stop
// ended.
func (r *Run) Stop() error {
	r.cancel()
	r.mu.Lock()
	defer r.mu.Unlock()
	for !r.returned {
		r.changed.Wait()
	}
	return r.err
}

// wait waits until done reports true, and returns the error of done. It
// calls done with mu held, after each change of the state of the run. When
// ctx ends first, or after waitLimit, it returns the error of late for the
// cause of the end.
//
// done runs before the look at ctx. So a wait whose end is there returns it,
// also when ctx has ended.
func (r *Run) wait(ctx context.Context, done func() (bool, error), late func(cause error) error) error {
	//detcheck:allow waitLimit caps a stalled Journal wait using virtual time inside synctest and a safety deadline outside
	ctx, cancel := context.WithTimeoutCause(ctx, waitLimit, errLimit)
	defer cancel()
	// A wait on changed does not see the end of ctx, so the end of ctx
	// wakes it.
	stop := context.AfterFunc(ctx, func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.changed.Broadcast()
	})
	defer stop()

	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		if ok, err := done(); ok {
			return err
		}
		if ctx.Err() != nil {
			return late(context.Cause(ctx))
		}
		r.changed.Wait()
	}
}

// orNoError returns err, or errNoError for nil.
func orNoError(err error) error {
	if err == nil {
		return errNoError
	}
	return err
}

// withCause returns the error err of a Run. When the context of the run
// ended because the wait took waitLimit, the error says so.
func withCause(ctx context.Context, err error) error {
	err = orNoError(err)
	if cause := context.Cause(ctx); errors.Is(cause, errLimit) {
		return fmt.Errorf("%w: %w", err, cause)
	}
	return err
}

// ErrNoSnapshots is the error of the methods of NoSnapshots.
var ErrNoSnapshots = errors.New("the state machine of the test takes and installs no snapshot")

// NoSnapshots gives the snapshot methods of journal.StateMachine to a State
// Machine of a test that embeds it. Both methods fail with ErrNoSnapshots.
type NoSnapshots struct{}

// TakeSnapshot fails with ErrNoSnapshots.
func (NoSnapshots) TakeSnapshot() (journal.Snapshot, error) { return nil, ErrNoSnapshots }

// InstallSnapshot fails with ErrNoSnapshots.
func (NoSnapshots) InstallSnapshot(journal.Snapshot) error { return ErrNoSnapshots }

// Applier is a State Machine without the snapshot methods.
type Applier interface {
	AppliedLSN() logentry.LSN
	Apply(lsn logentry.LSN, data []byte) error
}

// WithoutSnapshots returns the State Machine a, whose snapshot methods fail
// with ErrNoSnapshots.
func WithoutSnapshots(a Applier) journal.StateMachine {
	return withoutSnapshots{Applier: a}
}

type withoutSnapshots struct {
	Applier
	NoSnapshots
}

func (w withoutSnapshots) Apply(ticket logentry.Ticket, data []byte) error {
	return w.Applier.Apply(ticket.LSN(), data)
}

// MustAppend calls l.Append(ctx, data) and returns the assigned Ticket when l
// accepts the entry. It fails tb on an error or on any logentry.Appended value
// other than logentry.Accepted.
func MustAppend(tb testing.TB, ctx context.Context, l journal.Log, data []byte) logentry.Ticket {
	tb.Helper()
	res, err := l.Append(ctx, data)
	if err != nil {
		tb.Fatalf("Append: %v", err)
	}
	switch v := res.(type) {
	case logentry.Accepted:
		return v.Ticket
	case logentry.Full:
		tb.Fatalf("Append returned Full; expected Accepted")
	default:
		tb.Fatalf("Append returned unexpected result %T", res)
	}
	return logentry.Ticket{}
}
