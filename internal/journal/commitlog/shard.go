package commitlog

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/logstate"
)

// ShardLog is a per-shard handle implementing journal.Log. It is the leader
// of term 1 from Shard until its Close or the Close of its CommitLog, ready
// from the LSN that the shard had committed when Shard returned it.
//
// ShardLog.mu is a leaf mutex guarding only closed; it is never held while
// calling into CommitLog, checkpointer, segindex, or logstate.
type ShardLog struct {
	log      *CommitLog
	shard    *logstate.Shard
	handleID logstate.HandleID
	// ready is the committed LSN of the shard when Shard returned the
	// handle.
	ready logentry.LSN
	// leading is closed, once by endLeading, when the handle stops being
	// the leader: at its Close or at the Close of the CommitLog.
	leading    chan struct{}
	endLeading sync.Once

	mu     sync.Mutex
	closed bool
}

// term is the term of leadership of every ShardLog.
const term logentry.Term = 1

var _ journal.Log = (*ShardLog)(nil)

var errRunning = errors.New("the log layer passes entries to a state machine already, and passes them to one state machine at a time")

func (s *ShardLog) isClosed() bool {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	return closed
}

// Append assigns the next per-shard LSN to data and queues it for commit, or
// returns logentry.Full when the node's gate is full.
func (s *ShardLog) Append(ctx context.Context, data []byte) (logentry.Appended, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("append an entry to shard %q: %w", s.shard.ID(), err)
	}
	c := s.log
	if len(data) > c.maxEntry {
		return nil, fmt.Errorf("append an entry of %d bytes to shard %q: the CommitLog takes entries of at most %d bytes", len(data), s.shard.ID(), c.maxEntry)
	}
	if s.isClosed() {
		return nil, journal.ErrClosed
	}
	switch res := c.state.Enqueue(s.shard, data, c.maxGroup).(type) {
	case logstate.EnqueueClosed:
		return nil, journal.ErrClosed
	case logstate.EnqueueFailed:
		return nil, fmt.Errorf("append an entry to shard %q: %w", s.shard.ID(), res.Err)
	case logstate.EnqueueFull:
		c.gate.Press()
		return logentry.Full{Opened: res.Opened}, nil
	case logstate.Enqueued:
		return logentry.Accepted{Ticket: logentry.NewTicket(term, res.LSN)}, nil
	default:
		panic(fmt.Sprintf("unexpected EnqueueResult %T", res))
	}
}

// WaitCommitted waits until the entry of ticket is durably committed for
// this shard.
func (s *ShardLog) WaitCommitted(ctx context.Context, ticket logentry.Ticket) error {
	lsn := ticket.LSN()
	c := s.log
	sh := s.shard
	for {
		if s.isClosed() {
			return journal.ErrClosed
		}
		switch res := c.state.CheckWaitCommitted(sh, ticket.Term(), term, lsn).(type) {
		case logstate.WaitClosed:
			return journal.ErrClosed
		case logstate.WaitNoEntry:
			return fmt.Errorf("wait for the commit of shard %q at LSN %d of term %d: no entry has this ticket, and the last entry has LSN %d in term %d", sh.ID(), lsn, ticket.Term(), res.Last, term)
		case logstate.WaitDone:
			return nil
		case logstate.WaitFailed:
			return fmt.Errorf("wait for the commit of shard %q at LSN %d: %w", sh.ID(), lsn, res.Err)
		case logstate.WaitPending:
			select {
			case <-ctx.Done():
				return fmt.Errorf("wait for the commit of shard %q at LSN %d: %w", sh.ID(), lsn, ctx.Err())
			case <-res.Changed:
			}
		}
	}
}

// CommittedLSN returns the last committed LSN of this shard.
func (s *ShardLog) CommittedLSN() logentry.LSN {
	return s.log.state.CommittedLSN(s.shard)
}

// LeaderState returns the leader of term 1 until the Close of the handle or
// of its CommitLog.
func (s *ShardLog) LeaderState() (journal.LeaderState, <-chan struct{}) {
	select {
	case <-s.leading:
		return journal.LeaderState{Term: term}, s.leading
	default:
		return journal.LeaderState{Term: term, Leading: true, Ready: true, ReadyLSN: s.ready}, s.leading
	}
}

// stopLeading ends the leadership of the handle: it closes leading once.
func (s *ShardLog) stopLeading() {
	s.endLeading.Do(func() { close(s.leading) })
}

// ReadLSN returns the last committed LSN of this shard, because no other
// node can take the leadership.
func (s *ShardLog) ReadLSN(ctx context.Context) (logentry.LSN, error) {
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("confirm the leadership of shard %q for a read: %w", s.shard.ID(), err)
	}
	if s.isClosed() {
		return 0, journal.ErrClosed
	}
	return s.log.state.ReadLSN(s.shard)
}

// Run passes committed entries of this shard to sm in LSN order.
func (s *ShardLog) Run(ctx context.Context, sm journal.StateMachine) error {
	c := s.log
	sh := s.shard
	if s.isClosed() {
		return journal.ErrClosed
	}
	switch c.state.StartRun(sh) {
	case logstate.StartRunClosed:
		return journal.ErrClosed
	case logstate.StartRunAlreadyRunning:
		return errRunning
	case logstate.StartRunOK:
	}
	defer c.state.StopRun(sh)

	next := sm.AppliedLSN() + 1
	var cur cursor
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.isClosed() {
			return journal.ErrClosed
		}
		switch dec := c.state.CheckRunPosition(sh, next).(type) {
		case logstate.RunClosed:
			return journal.ErrClosed
		case logstate.RunAhead:
			return fmt.Errorf("pass entries of shard %q to the state machine: the state machine applied up to LSN %d, after the last committed LSN %d", sh.ID(), next-1, dec.Committed)
		case logstate.RunDropped:
			return dropped(sh.ID(), next, dec.Checkpointed)
		case logstate.RunFailed:
			return fmt.Errorf("pass the entry of shard %q at LSN %d to the state machine: the CommitLog commits no entry after LSN %d: %w", sh.ID(), next, next-1, dec.Err)
		case logstate.RunWait:
			select {
			case <-ctx.Done():
			case <-dec.Changed:
			}
			continue
		case logstate.RunReady:
		}

		entries, err := c.readShard(sh, &cur, next)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			entryTerm := term
			if e.lsn <= s.ready {
				entryTerm = 0
			}
			if err := sm.Apply(logentry.NewTicket(entryTerm, e.lsn), e.data); err != nil {
				return fmt.Errorf("pass the entry of shard %q at LSN %d to the state machine: %w", sh.ID(), e.lsn, err)
			}
			next = e.lsn + 1
		}
	}
}

// Checkpointed advances the durable checkpoint floor for this shard to lsn and
// unlinks any closed segment once every shard with entries in that segment has
// checkpointed past its highest LSN in that segment, satisfies
// RetainUntilShipped when enabled, and holds no LSN at or after an active
// clone floor. It does not rotate the active segment; callers invoke
// CommitLog.Cut first to seal entries before reclaiming them.
func (s *ShardLog) Checkpointed(lsn logentry.LSN) error {
	return s.log.cp.checkpoint(s.shard, s.isClosed, lsn)
}

// Close closes this ShardLog handle after waiting for any previously accepted
// entries of the shard to commit or fail.
func (s *ShardLog) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return journal.ErrClosed
	}
	s.closed = true
	s.mu.Unlock()
	s.stopLeading()
	return s.log.state.CloseHandleAndWait(s.shard, s.handleID)
}
