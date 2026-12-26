// Package mem is the Journal for --in-memory. It keeps the entries in
// memory, and commits each entry when it receives it. It writes nothing to
// the disk, so the entries end with the process. A Log is the leader of term
// 1 from New or Cluster.Shard to Close.
//
// A Cluster holds the Logs of the shards of a node. The Logs of one Cluster
// share one counter: each entry takes the next value of it while the lock of
// its Log is held, so the values order the entries of each Log by LSN, and
// order the entries of all the Logs by the time of their Append. ScanFrames
// passes the entries in that order.
//
// A Log keeps entries after its last checkpoint, plus any checkpointed entries
// pinned by an active clone floor. Checkpointed advances the logical
// checkpoint LSN and drops entries below any active clone floor;
// Cluster.PendingBytes counts only entries after the logical checkpoint LSN.
package mem

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/opt"
)

// Log is the Journal for --in-memory. It keeps every entry after the last
// checkpoint. The zero value is not usable. Call New.
type Log struct {
	mu sync.Mutex
	// changed is closed, and replaced by a new channel, when an entry
	// commits, and at Close.
	changed chan struct{}
	// leading is closed at Close, when the Log stops being the leader.
	leading chan struct{}
	closed  bool
	running bool
	// checkpointed is the LSN of the newest dropped entry (entries[0] is at
	// checkpointed + 1). logicalCheckpointed is the highest LSN passed to
	// Checkpointed, which cloneFloor may temporarily hold above checkpointed.
	checkpointed        logentry.LSN
	logicalCheckpointed logentry.LSN
	cloneFloor          opt.Val[logentry.LSN]
	// entries holds the retained entries starting at checkpointed + 1.
	// entries[i] has the LSN checkpointed + 1 + i. The Log never changes an
	// entry after Append.
	entries []entry
	// pendingBytes is the sum of the sizes of the data of entries after
	// logicalCheckpointed (entries waiting for a checkpoint, excluding entries
	// retained solely by cloneFloor).
	pendingBytes int64
	// order gives each entry its place among the entries of the Logs that
	// share it.
	order *atomic.Uint64
	// gate tracks pending WAL bytes across the Log or its owning Cluster.
	// ownsGate is true only for standalone Logs created by New.
	gate     *gate.Gate
	ownsGate bool
}

// entry is an entry that a Log keeps.
type entry struct {
	// order is the place of the entry among the entries of the Logs that
	// share the counter of its Log.
	order uint64
	data  []byte
}

var _ journal.Log = (*Log)(nil)

// term is the term of leadership of every Log.
const term logentry.Term = 1

// New returns a Log with no entries.
func New() *Log {
	return newLog(new(atomic.Uint64), gate.New(gate.Config{}), true)
}

// newLog returns a Log with no entries that orders its entries with order.
func newLog(order *atomic.Uint64, g *gate.Gate, ownsGate bool) *Log {
	return &Log{changed: make(chan struct{}), leading: make(chan struct{}), order: order, gate: g, ownsGate: ownsGate}
}

// last returns the LSN of the last entry. l.mu must be held.
func (l *Log) last() logentry.LSN {
	return l.checkpointed + logentry.LSN(len(l.entries))
}

// notify wakes the Run that waits for a change. l.mu must be held.
func (l *Log) notify() {
	close(l.changed)
	l.changed = make(chan struct{})
}

// Append receives the entry, and commits it at once, or returns logentry.Full
// when the gate is full.
func (l *Log) Append(ctx context.Context, data []byte) (logentry.Appended, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("append an entry: %w", err)
	}
	size := gate.EntryBytes(data)
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil, journal.ErrClosed
	}
	if full, ok := l.gate.Take(size).Get(); ok {
		l.mu.Unlock()
		l.gate.Press()
		return full, nil
	}
	l.entries = append(l.entries, entry{order: l.order.Add(1), data: bytes.Clone(data)})
	l.pendingBytes += int64(len(data))
	l.notify()
	ticket := logentry.NewTicket(term, l.last())
	l.mu.Unlock()
	return logentry.Accepted{Ticket: ticket}, nil
}

// WaitCommitted returns nil when Append gave ticket, because the Log commits
// each entry when it receives it.
func (l *Log) WaitCommitted(_ context.Context, ticket logentry.Ticket) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return journal.ErrClosed
	}
	if lsn := ticket.LSN(); ticket.Term() != term || lsn == 0 || lsn > l.last() {
		return fmt.Errorf("wait for the commit of the entry at LSN %d of term %d: no entry has this ticket, and the last entry has LSN %d in term %d", lsn, ticket.Term(), l.last(), term)
	}
	return nil
}

// CommittedLSN returns the LSN of the last entry.
func (l *Log) CommittedLSN() logentry.LSN {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.last()
}

// LeaderState returns the leader of term 1, ready from LSN 0, until Close.
func (l *Log) LeaderState() (journal.LeaderState, <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return journal.LeaderState{Term: term}, l.leading
	}
	return journal.LeaderState{Term: term, Leading: true, Ready: true}, l.leading
}

// ReadLSN returns the LSN of the last entry, because no other node can
// take the leadership.
func (l *Log) ReadLSN(ctx context.Context) (logentry.LSN, error) {
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("confirm the leadership for a read: %w", err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, journal.ErrClosed
	}
	return l.last(), nil
}

// errRunning is the error of a second Run while one runs.
var errRunning = errors.New("the log layer passes entries to a state machine already, and passes them to one state machine at a time")

// Run passes the committed entries to sm.
func (l *Log) Run(ctx context.Context, sm journal.StateMachine) error {
	l.mu.Lock()
	switch {
	case l.closed:
		l.mu.Unlock()
		return journal.ErrClosed
	case l.running:
		l.mu.Unlock()
		return errRunning
	}
	l.running = true
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.running = false
		l.mu.Unlock()
	}()

	next := sm.AppliedLSN() + 1
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			return journal.ErrClosed
		}
		if last := l.last(); next > last+1 {
			l.mu.Unlock()
			return fmt.Errorf("pass entries to the state machine: the state machine applied up to LSN %d, after the last committed LSN %d", next-1, last)
		}
		if next <= l.checkpointed {
			checkpointed := l.checkpointed
			l.mu.Unlock()
			return diskerr.Corrupted(fmt.Errorf("pass the entry at LSN %d to the state machine: the log layer keeps the entries after the checkpoint at LSN %d, and the state is at LSN %d", next, checkpointed, next-1))
		}
		if next > l.last() {
			changed := l.changed
			l.mu.Unlock()
			select {
			case <-ctx.Done():
			case <-changed:
			}
			continue
		}
		// The entries do not change after Append, and Checkpointed puts the
		// entries that it keeps in a new slice, so the entries are safe to
		// read without the lock.
		first := next
		pending := l.entries[first-l.checkpointed-1:]
		l.mu.Unlock()
		for i, e := range pending {
			if err := ctx.Err(); err != nil {
				return err
			}
			lsn := first + logentry.LSN(i)
			if err := sm.Apply(logentry.NewTicket(term, lsn), e.data); err != nil {
				return fmt.Errorf("pass the entry at LSN %d to the state machine: %w", lsn, err)
			}
			next = lsn + 1
		}
	}
}

// Checkpointed records lsn as checkpointed and drops entries up to lsn,
// stopping below cloneFloor when a clone floor is pinned.
func (l *Log) Checkpointed(lsn logentry.LSN) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch {
	case l.closed:
		return journal.ErrClosed
	case lsn > l.last():
		return fmt.Errorf("drop the entries of the checkpoint at LSN %d: the last committed LSN is %d, and a checkpoint cannot be after it", lsn, l.last())
	case lsn <= l.logicalCheckpointed:
		return nil
	}
	var freed int64
	for _, e := range l.entries[l.logicalCheckpointed-l.checkpointed : lsn-l.checkpointed] {
		l.pendingBytes -= int64(len(e.data))
		freed += gate.EntryBytes(e.data)
	}
	if freed > 0 {
		l.gate.Free(freed)
	}
	l.logicalCheckpointed = lsn
	l.dropEligibleLocked()
	return nil
}

func (l *Log) setCloneFloor(floor opt.Val[logentry.LSN]) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return journal.ErrClosed
	}
	if lsn, ok := floor.Get(); ok {
		if cur, has := l.cloneFloor.Get(); !has || lsn > cur {
			l.cloneFloor = opt.Some(lsn)
		}
	} else {
		l.cloneFloor = opt.None[logentry.LSN]()
	}
	l.dropEligibleLocked()
	return nil
}

func (l *Log) dropEligibleLocked() {
	target := l.logicalCheckpointed
	if floor, ok := l.cloneFloor.Get(); ok && floor > 0 && floor-1 < target {
		target = floor - 1
	}
	if target <= l.checkpointed {
		return
	}
	drop := target - l.checkpointed
	l.entries = slices.Clone(l.entries[drop:])
	l.checkpointed = target
}

// pending returns the size of the data of the entries after
// logicalCheckpointed (excluding entries retained only by cloneFloor).
func (l *Log) pending() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.pendingBytes
}

func (l *Log) pinnedCloneBytes() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	floor, ok := l.cloneFloor.Get()
	if !ok {
		return 0
	}
	var total int64
	for i, e := range l.entries {
		lsn := l.checkpointed + 1 + logentry.LSN(i)
		if lsn >= floor {
			total += int64(len(e.data))
		}
	}
	return total
}

// kept returns the LSN of the last checkpoint and the entries after it. The
// entries do not change after Append, and Checkpointed puts the entries that
// it keeps in a new slice, so the caller reads them without the lock.
func (l *Log) kept() (logentry.LSN, []entry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.checkpointed, l.entries
}

// Close drops every entry.
func (l *Log) Close() error {
	if !l.end() {
		return journal.ErrClosed
	}
	return nil
}

// end closes the Log, drops every entry, and reports whether the Log was
// open.
func (l *Log) end() bool {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return false
	}
	var freed int64
	for _, e := range l.entries[l.logicalCheckpointed-l.checkpointed:] {
		freed += gate.EntryBytes(e.data)
	}
	l.closed = true
	l.entries = nil
	l.pendingBytes = 0
	l.notify()
	close(l.leading)
	l.mu.Unlock()
	if freed > 0 {
		l.gate.Free(freed)
	}
	if l.ownsGate {
		l.gate.Close()
	}
	return true
}
