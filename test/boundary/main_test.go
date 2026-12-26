// Package boundary holds the boundary tests. They check, in the process, the
// promises that a Journal keeps toward the State Machine. They call the Log
// Layer through the interface journal.Log, and they stand in for the State
// Machine with a recorder. Each test runs on every Journal of logLayers, so
// that one Journal can replace another. One of them is a group of nodes that
// journaltest simulates, and its leader is the Journal of the tests.
//
// The cases that only a group of nodes has run on the simulated group, in a
// fixed order, on several seeds: a cut, an election, a heal, and a new node
// make each case happen. A test with seeded defects checks that the cases
// catch each defect, and random sweeps run operations and faults that a seed
// chooses.
package boundary_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
)

// logLayer is a Journal that the boundary tests run on.
type logLayer struct {
	name string
	// open returns a new Journal with no entries, and closes it at the end
	// of the test.
	open func(t *testing.T) journal.Log
	// restart closes l, opens the Journal again on what l stored, and
	// returns it. It is nil for a Journal that keeps nothing across a
	// restart.
	restart func(t *testing.T, l journal.Log) journal.Log
	// bubble says that the Journal runs in a bubble of testing/synctest.
	bubble bool
}

// logLayers are the Journals that the boundary tests run on.
var logLayers = []logLayer{{
	name: "mem",
	open: func(t *testing.T) journal.Log {
		l := mem.New()
		closeAtEnd(t, "Close", l.Close)
		return l
	},
}, {
	name: "mem-cluster",
	open: func(t *testing.T) journal.Log {
		c := mem.NewCluster(gate.New(gate.Config{}))
		closeAtEnd(t, "Cluster.Close", c.Close)
		s, err := c.Shard("shard_0")
		if err != nil {
			t.Fatalf("Shard: %v", err)
		}
		closeAtEnd(t, "ShardLog.Close", s.Close)
		return s
	},
}, {
	name: "commitlog",
	open: func(t *testing.T) journal.Log {
		return openCommitLog(t, filepath.Join(t.TempDir(), "commitlog"))
	},
	restart: func(t *testing.T, l journal.Log) journal.Log {
		v, ok := commitlogStates.Load(l)
		if !ok {
			t.Fatalf("restart of a log layer that openCommitLog did not open")
		}
		st := v.(commitlogState)
		if err := l.Close(); err != nil && !errors.Is(err, journal.ErrClosed) {
			t.Fatalf("ShardLog.Close before the restart: %v", err)
		}
		if err := st.cl.Close(); err != nil && !errors.Is(err, journal.ErrClosed) {
			t.Fatalf("CommitLog.Close before the restart: %v", err)
		}
		return openCommitLog(t, st.dir)
	},
}, {
	name:   "sim-multinode",
	bubble: true,
	open: func(t *testing.T) journal.Log {
		c := journaltest.NewCluster(journaltest.ClusterConfig{Seed: 1, Nodes: 3})
		t.Cleanup(func() {
			if err := c.Err(); err != nil {
				t.Error(err)
			}
		})
		t.Cleanup(c.Close)
		g := c.NewGroup("shard_0")
		l := leaderLog(t, g)
		closeAtEnd(t, "Close", l.Close)
		keepGroup(t, l, g)
		return l
	},
	restart: func(t *testing.T, l journal.Log) journal.Log {
		v, ok := groups.Load(l)
		if !ok {
			t.Fatalf("restart of a log layer that the cluster did not open")
		}
		g := v.(*journaltest.Group)
		g.Cluster().RestartAll()
		l = leaderLog(t, g)
		keepGroup(t, l, g)
		return l
	},
}}

// groups holds the group of each Journal of sim-multinode, until the end of
// the test that opened the Journal.
var groups sync.Map

// keepGroup keeps g as the group of l in groups until the end of the test.
func keepGroup(t *testing.T, l journal.Log, g *journaltest.Group) {
	groups.Store(l, g)
	t.Cleanup(func() { groups.Delete(l) })
}

// closeAtEnd calls close at the end of the test, and fails the test when
// it fails for another reason than a close before. Each Journal and its
// CommitLog has one such cleanup, from the function that opened it.
func closeAtEnd(t *testing.T, what string, close func() error) {
	t.Cleanup(func() {
		if err := close(); err != nil && !errors.Is(err, journal.ErrClosed) {
			t.Errorf("%s: %v", what, err)
		}
	})
}

// leaderLog waits until a replica of g leads and is ready, and returns its
// Journal.
func leaderLog(t *testing.T, g *journaltest.Group) journal.Log {
	t.Helper()
	id, err := g.WaitLeader(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return g.Log(id)
}

// walSegmentSize is the segment size of the CommitLog in the boundary tests.
// It is small, so that the tests cross segments, and Checkpointed removes some.
const walSegmentSize = 128

type commitlogState struct {
	dir string
	cl  *commitlog.CommitLog
}

// commitlogStates holds the directory and the CommitLog of each Journal of
// commitlog, until the end of the test that opened the Journal.
var commitlogStates sync.Map

func openCommitLog(t *testing.T, dir string) journal.Log {
	t.Helper()
	cl, err := commitlog.Open(vfs.OS{}, dir, commitlog.Options{SegmentSize: walSegmentSize, Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatalf("open the CommitLog in %s: %v", dir, err)
	}
	s, err := cl.Shard("shard_0")
	if err != nil {
		_ = cl.Close()
		t.Fatalf("open shard_0 on CommitLog in %s: %v", dir, err)
	}
	commitlogStates.Store(s, commitlogState{dir: dir, cl: cl})
	t.Cleanup(func() { commitlogStates.Delete(s) })
	closeAtEnd(t, "CommitLog.Close", cl.Close)
	closeAtEnd(t, "ShardLog.Close", s.Close)
	return s
}

// forEachLogLayer runs f on each Journal, in a subtest with the name of the
// Journal.
func forEachLogLayer(t *testing.T, f func(t *testing.T, ll logLayer)) {
	t.Helper()
	for _, ll := range logLayers {
		t.Run(ll.name, func(t *testing.T) {
			if ll.bubble {
				synctest.Test(t, func(t *testing.T) { f(t, ll) })
				return
			}
			f(t, ll)
		})
	}
}

func payload(i int) []byte { return fmt.Appendf(nil, "entry %d", i) }

func mustAppend(t *testing.T, l journal.Log, data []byte) logentry.Ticket {
	t.Helper()
	return journaltest.MustAppend(t, t.Context(), l, data)
}

// appendCommitted appends the entries, and waits until each is committed.
func appendCommitted(t *testing.T, l journal.Log, entries ...[]byte) {
	t.Helper()
	for _, data := range entries {
		ticket := mustAppend(t, l, data)
		if err := l.WaitCommitted(t.Context(), ticket); err != nil {
			t.Fatalf("WaitCommitted(%d): %v", ticket.LSN(), err)
		}
	}
}

// payloads returns payload(from) to payload(to).
func payloads(from, to int) [][]byte {
	var out [][]byte
	for i := from; i <= to; i++ {
		out = append(out, payload(i))
	}
	return out
}

// event is one call of the Journal to the State Machine.
type event struct {
	// lsn is the LSN of the entry.
	lsn logentry.LSN
	// data is the data of the entry.
	data []byte
}

func (e event) String() string { return fmt.Sprintf("Apply(LSN %d, %q)", e.lsn, e.data) }

func applied(lsn logentry.LSN, data []byte) event { return event{lsn: lsn, data: data} }

// appliedFrom returns the events of Apply for the entries from LSN first,
// with the data of entries in order.
func appliedFrom(first logentry.LSN, entries [][]byte) []event {
	var out []event
	for i, data := range entries {
		out = append(out, applied(first+logentry.LSN(i), data))
	}
	return out
}

// recorder stands in for the State Machine. It records each call, and
// reports a call that breaks a promise of the Journal: an entry that is not
// the one after the last, and an entry that is not committed.
type recorder struct {
	journaltest.NoSnapshots
	t   *testing.T
	log journal.Log
	// failAt makes Apply of the entry at this LSN fail, once, when it is not
	// 0.
	failAt logentry.LSN

	mu      sync.Mutex
	applied logentry.LSN
	events  []event
}

// errApply is the error of Apply at failAt.
var errApply = errors.New("the recorder fails the entry on purpose")

// newRecorder returns a recorder whose state has the entries up to LSN
// applied.
func newRecorder(t *testing.T, l journal.Log, applied logentry.LSN) *recorder {
	return &recorder{t: t, log: l, applied: applied}
}

func (r *recorder) AppliedLSN() logentry.LSN {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.applied
}

func (r *recorder) Apply(ticket logentry.Ticket, data []byte) error {
	lsn := ticket.LSN()
	// The Journal holds no lock while it calls the State Machine, so this
	// call does not wait.
	committed := r.log.CommittedLSN()
	r.mu.Lock()
	defer r.mu.Unlock()
	if lsn != r.applied+1 {
		r.t.Errorf("the log layer passed the entry at LSN %d after the entry at LSN %d, want the entry at LSN %d", lsn, r.applied, r.applied+1)
	}
	if lsn > committed {
		r.t.Errorf("the log layer passed the entry at LSN %d, and the last committed LSN is %d", lsn, committed)
	}
	if lsn == r.failAt {
		r.failAt = 0
		return errApply
	}
	r.events = append(r.events, applied(lsn, bytes.Clone(data)))
	r.applied = lsn
	return nil
}

// calls returns the events so far.
func (r *recorder) calls() []event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]event(nil), r.events...)
}

// run is one call of Run in its own goroutine.
type run struct{ *journaltest.Run }

// start calls l.Run(ctx, r) in a new goroutine. The test ends the call at
// its end, when it did not stop it.
func start(t *testing.T, l journal.Log, r *recorder) run {
	t.Helper()
	ru := run{journaltest.Start(t.Context(), l, r)}
	t.Cleanup(func() {
		if err := ru.Stop(); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, journal.ErrClosed) {
			t.Errorf("Run: %v", err)
		}
	})
	return ru
}

// stopCanceled stops the run, and fails the test unless Run returned the
// error of its context.
func (ru run) stopCanceled(t *testing.T) {
	t.Helper()
	if err := ru.Stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v after its context ended, want %v", err, context.Canceled)
	}
}

// wait waits until the state machine of the run has the entries up to LSN
// lsn. It fails the test when Run returns before that, or after 30 seconds.
func (ru run) wait(t *testing.T, lsn logentry.LSN) {
	t.Helper()
	if err := ru.WaitApplied(t.Context(), lsn); err != nil {
		t.Fatal(err)
	}
}

// checkEvents fails the test when the recorder did not get want.
func (r *recorder) checkEvents(t *testing.T, want []event) {
	t.Helper()
	got := r.calls()
	if len(got) != len(want) {
		t.Fatalf("the state machine got %d calls, want %d:\ngot  %v\nwant %v", len(got), len(want), got, want)
	}
	for i := range want {
		if got[i].lsn != want[i].lsn || !bytes.Equal(got[i].data, want[i].data) {
			t.Fatalf("call %d of the state machine is %v, want %v:\ngot  %v\nwant %v", i, got[i], want[i], got, want)
		}
	}
}
