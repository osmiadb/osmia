// Package leadertime_test checks, in the process, that the leader time does
// not go back (TX-7): not when the clock of the operating system goes back,
// and not across a restart. The node in the test is the WAL Journal and
// the State Machine on one disk in memory. The test stands in for the
// leader: it reads the leader time of each entry from an
// adjudicator.LeaderClock on a clock that it sets, and appends the entry to
// the Journal.
package leadertime_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// walDir is the directory of the WAL on the disk of the node.
const walDir = "wal"

var t0 = time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)

// osClock stands in for the clock of the operating system. The test sets it
// to any time, also to an earlier one. It moves only the wall clock; its
// monotonic reading stays at zero.
type osClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *osClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.now)
}

func (c *osClock) MonoNow() clock.Mono {
	return clock.MonoFromElapsed(0)
}

func (c *osClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

// TestLeaderTimeDoesNotGoBackAcrossClockJumpsAndRestarts sets the clock of
// the operating system back while the node runs, and before each restart.
// After each restart, the node replays the WAL into a new State Machine,
// and the leader starts its clock at the leader time of that state. The
// test checks that no leader time is before an earlier one, as the leader
// reads them and as the WAL keeps them in LSN order.
func TestLeaderTimeDoesNotGoBackAcrossClockJumpsAndRestarts(t *testing.T) {
	disk := vfs.NewMem()
	sys := &osClock{now: t0}
	// used holds the leader times that the leader used, in LSN order.
	var used []ids.Stamp
	appendAt := func(n *node, clockAt time.Time) {
		t.Helper()
		sys.set(clockAt)
		at := n.appendEntry(t, len(used)+1)
		for i, earlier := range used {
			if at <= earlier {
				t.Fatalf("the clock of the operating system is at %s, and the stamp of the entry at LSN %d is %v, which is not after the stamp %v of the entry at LSN %d", clockAt, len(used)+1, at, earlier, i+1)
			}
		}
		used = append(used, at)
	}
	restart := func(n *node, gen int, clockAt time.Time) *node {
		t.Helper()
		n.close(t)
		last := used[len(used)-1]
		if ids.StampOf(clockAt) >= last {
			t.Fatalf("the test sets the clock to %s for the restart, which must be before the last stamp %v", clockAt, last)
		}
		sys.set(clockAt)
		next := startNode(t, disk, sys, gen)
		if got := next.sm.leaderTimes(); len(got) != len(used) {
			t.Fatalf("after the restart, the state machine has %d entries, want the %d committed entries", len(got), len(used))
		}
		return next
	}

	n := startNode(t, disk, sys, 1)
	appendAt(n, t0)
	appendAt(n, t0.Add(time.Second))
	appendAt(n, t0.Add(-time.Hour))
	appendAt(n, t0.Add(time.Millisecond))
	appendAt(n, t0.Add(2*time.Second))

	n = restart(n, 2, t0.Add(-24*time.Hour))
	appendAt(n, t0.Add(-24*time.Hour))
	appendAt(n, t0.Add(3*time.Second))
	appendAt(n, t0.Add(-time.Minute))

	n = restart(n, 3, t0.Add(-48*time.Hour))
	appendAt(n, t0.Add(-48*time.Hour))
	appendAt(n, t0.Add(4*time.Second))

	// The last restart replays every entry. The leader times in the WAL, in
	// LSN order, are the ones that the leader used.
	n = restart(n, 4, t0.Add(-72*time.Hour))
	got := n.sm.leaderTimes()
	for i := range used {
		if got[i] != used[i] {
			t.Fatalf("the WAL keeps the stamp %v for the entry at LSN %d, want %v", got[i], i+1, used[i])
		}
		if i > 0 && got[i] <= got[i-1] {
			t.Fatalf("the stamp %v of the entry at LSN %d is not after the stamp %v of the entry at LSN %d", got[i], i+1, got[i-1], i)
		}
	}
	n.close(t)
}

// node is the WAL Journal, a State Machine that Run feeds, and the clock
// of the leader.
type node struct {
	cl     *commitlog.CommitLog
	log    *commitlog.ShardLog
	sm     *machine
	run    *journaltest.Run
	leader *adjudicator.LeaderClock
	closed bool
}

// startNode opens the CommitLog on disk, and replays the log into a new State
// Machine with the empty state. The State Machine of each start has its own
// directory, generation gen, because it starts from the empty state. When
// the State Machine has every committed entry, startNode starts the clock
// of the leader at the leader time of that state. The CommitLog and the
// State Machine run their background work on one executor of
// backgroundtest, as the stores of a node do.
func startNode(t *testing.T, disk vfs.FS, base clock.Clock, gen int) *node {
	t.Helper()
	ex := backgroundtest.New(t, clock.Real{})
	cl, err := commitlog.Open(disk, walDir, commitlog.Options{Executor: ex, Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatalf("open the CommitLog: %v", err)
	}
	l, err := cl.Shard(shardmap.GlobalID)
	if err != nil {
		t.Fatalf("open shard %q: %v", shardmap.GlobalID, errors.Join(err, cl.Close()))
	}
	m, err := statemachine.Open(disk, fmt.Sprintf("state-%d", gen), statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: ex}})
	if err != nil {
		t.Fatalf("open the state machine: %v", errors.Join(err, l.Close(), cl.Close()))
	}
	n := &node{cl: cl, log: l, sm: &machine{m: m}}
	n.run = journaltest.Start(t.Context(), l, n.sm)
	// A test that fails before it closes the node closes it here.
	t.Cleanup(func() {
		if !n.closed {
			if err := n.shutdown(); err != nil {
				t.Errorf("close the node at the end of the test: %v", err)
			}
		}
	})
	n.waitApplied(t, l.CommittedLSN())
	n.leader = adjudicator.NewLeaderClock(base, n.sm.leaderTime())
	return n
}

// appendEntry makes the entry of the operation i with the time of the
// leader, appends it, and waits until the State Machine applied it. The
// State Machine refuses an entry whose leader time goes back. appendEntry
// returns the leader time of the entry.
func (n *node) appendEntry(t *testing.T, i int) ids.Stamp {
	t.Helper()
	at, _ := n.leader.Next(opt.None[ids.Stamp]())
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: at,
		Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("k"), Value: fmt.Appendf(nil, "op %d", i)}},
	})
	if err != nil {
		t.Fatalf("encode the entry of operation %d: %v", i, err)
	}
	ticket := journaltest.MustAppend(t, t.Context(), n.log, data)
	lsn := ticket.LSN()
	if err := n.log.WaitCommitted(t.Context(), ticket); err != nil {
		t.Fatalf("wait for the commit of the entry at LSN %d: %v", lsn, err)
	}
	n.waitApplied(t, lsn)
	return at
}

// waitApplied waits until the State Machine applied the entries up to lsn.
// It fails the test when Run returns before that, or after 30 seconds.
func (n *node) waitApplied(t *testing.T, lsn logentry.LSN) {
	t.Helper()
	if err := n.run.WaitApplied(t.Context(), lsn); err != nil {
		t.Fatal(err)
	}
}

// close stops Run, and closes the State Machine and the WAL. It fails the
// test unless Run stopped because its context ended.
func (n *node) close(t *testing.T) {
	t.Helper()
	if err := n.shutdown(); err != nil {
		t.Fatalf("close the node: %v", err)
	}
}

// shutdown stops Run, and closes the State Machine and the WAL. It returns
// the error of Run unless Run stopped because its context ended.
func (n *node) shutdown() error {
	n.closed = true
	var errs []error
	if err := n.run.Stop(); !errors.Is(err, context.Canceled) {
		errs = append(errs, fmt.Errorf("Run returned %w after its context ended, want the error of the context", err))
	}
	if err := n.sm.m.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close the state machine: %w", err))
	}
	if err := n.log.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close the shard log: %w", err))
	}
	if err := n.cl.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close the CommitLog: %w", err))
	}
	return errors.Join(errs...)
}

// machine passes the calls of the Journal to a Machine under a lock, and
// records the leader time of each entry that the Machine applied. So the
// test reads the Machine while Run runs.
type machine struct {
	journaltest.NoSnapshots
	m *statemachine.Machine

	mu sync.Mutex
	// times are the leader times of the applied entries, in LSN order.
	times []ids.Stamp
}

func (s *machine) AppliedLSN() logentry.LSN {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m.AppliedLSN()
}

func (s *machine) Apply(ticket logentry.Ticket, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.m.Apply(ticket.LSN(), data); err != nil {
		return err
	}
	if st, ok := s.m.LeaderTime().Get(); ok {
		s.times = append(s.times, st)
	}
	return nil
}

// leaderTime returns the leader time of the state of the Machine.
func (s *machine) leaderTime() opt.Val[ids.Stamp] {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m.LeaderTime()
}

// leaderTimes returns the leader times of the applied entries, in LSN order.
func (s *machine) leaderTimes() []ids.Stamp {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]ids.Stamp(nil), s.times...)
}
