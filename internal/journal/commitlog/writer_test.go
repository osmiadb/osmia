package commitlog

import (
	"errors"
	"sync"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// syncGates holds the syncs of the segments in order, once armed: the sync
// i closes entered[i] and waits for release[i]. The syncs after the last
// gate pass.
type syncGates struct {
	entered []chan struct{}
	release []chan struct{}
	freed   []sync.Once

	mu    sync.Mutex
	armed bool
	next  int
}

func newSyncGates(n int) *syncGates {
	g := &syncGates{freed: make([]sync.Once, n)}
	for range n {
		g.entered = append(g.entered, make(chan struct{}))
		g.release = append(g.release, make(chan struct{}))
	}
	return g
}

// freeAtEnd frees the syncs that the test still holds when it ends. The
// CommitLog closes after it: a cleanup that t registers later runs first.
func (g *syncGates) freeAtEnd(t *testing.T) {
	t.Cleanup(func() {
		for i := range g.release {
			g.free(i)
		}
	})
}

func (g *syncGates) arm() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.armed = true
}

func (g *syncGates) free(i int) { g.freed[i].Do(func() { close(g.release[i]) }) }

func (g *syncGates) hook(op, path string) error {
	if op != opSync || !isSegment(path) {
		return nil
	}
	g.mu.Lock()
	i := g.next
	hold := g.armed && i < len(g.entered)
	if hold {
		g.next++
	}
	g.mu.Unlock()
	if hold {
		close(g.entered[i])
		<-g.release[i]
	}
	return nil
}

// isClosed reports whether ch is closed, without a wait.
func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// The writer is a stage of the executor. The executor is not quiet while an
// entry that Append took waits for its commit: while the writer syncs its
// group, and while it waits in a later group after the writer committed the
// first one. RunUntilQuiet returns after the writer committed the last entry,
// which is of another shard than the first group.
func TestQuietWaitsForTheWriterToCommitTheEntries(t *testing.T) {
	ex := backgroundtest.New(t, clock.Real{})
	gates := newSyncGates(2)
	c := mustOpen(t, &hookFS{FS: vfs.NewMem(), hook: gates.hook}, Options{Executor: ex})
	gates.freeAtEnd(t)
	a, b := mustShard(t, c, "a"), mustShard(t, c, "b")
	// The first entries put the shards in the header of a segment, so the
	// next groups start no segment, and each has one sync.
	appendCommitted(t, a, payload("a", 1))
	appendCommitted(t, b, payload("b", 1))
	if quiet, _ := ex.Quiet(); !quiet {
		t.Fatal("Quiet() = false after the writer committed every entry")
	}

	gates.arm()
	first := mustAppend(t, a, payload("a", 2))
	<-gates.entered[0]
	mustAppend(t, a, payload("a", 3))
	last := mustAppend(t, b, payload("b", 2))
	caughtUp := c.caughtUp()
	if quiet, _ := ex.Quiet(); quiet {
		t.Fatal("Quiet() = true while the writer syncs the group of an entry")
	}

	gates.free(0)
	<-gates.entered[1]
	if got := a.CommittedLSN(); got != first {
		t.Fatalf("shard a committed up to LSN %d while the writer syncs the second group, want LSN %d", got, first)
	}
	if isClosed(caughtUp) {
		t.Fatal("the channel of caughtUp closed after the commit of the first group, before the commit of the second group that waited at the call")
	}
	if quiet, _ := ex.Quiet(); quiet {
		t.Fatal("Quiet() = true while the second group waits for its commit")
	}

	gates.free(1)
	ex.RunUntilQuiet()
	if got := b.CommittedLSN(); got != last {
		t.Fatalf("after RunUntilQuiet, shard b committed up to LSN %d, want LSN %d", got, last)
	}
	if !isClosed(caughtUp) {
		t.Fatal("the channel of caughtUp is open after the writer committed every entry")
	}
	if quiet, _ := ex.Quiet(); !quiet {
		t.Fatal("Quiet() = false after the writer committed every entry")
	}
}

// After a failed write, the writer holds no entry that it can commit. The
// stage ends, and the executor is quiet with the entry not committed.
func TestTheWriterIsQuietAfterAFailedWrite(t *testing.T) {
	ex := backgroundtest.New(t, clock.Real{})
	f := &faults{}
	c := mustOpen(t, &hookFS{FS: vfs.NewMem(), hook: f.hook}, Options{Executor: ex})
	s := mustShard(t, c, "s")
	appendCommitted(t, s, payload("s", 1))

	f.arm(opSync, isSegment)
	lsn := mustAppend(t, s, payload("s", 2))
	if err := s.WaitCommitted(t.Context(), at(lsn)); !errors.Is(err, journal.ErrWriteFailed) {
		t.Fatalf("WaitCommitted(%d) = %v, want an error with %v", lsn, err, journal.ErrWriteFailed)
	}
	ex.RunUntilQuiet()
	if quiet, _ := ex.Quiet(); !quiet {
		t.Fatal("Quiet() = false after the writer failed")
	}
	if got := s.CommittedLSN(); got != lsn-1 {
		t.Fatalf("the shard committed up to LSN %d after the failed write, want LSN %d", got, lsn-1)
	}
}
