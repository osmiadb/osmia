package commitlog

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// openCountFS is a vfs.FS that counts the opens for reading of each path,
// and the files of each path that such opens left open.
type openCountFS struct {
	vfstest.HookFS

	mu    sync.Mutex
	opens map[string]int
	open  map[string]int
	// failClose makes the closes of the files fail.
	failClose bool
}

func newOpenCountFS() *openCountFS {
	c := &openCountFS{opens: map[string]int{}, open: map[string]int{}}
	c.HookFS = vfstest.HookFS{Base: vfs.NewMem(), OnOpen: c.openFile}
	return c
}

func (c *openCountFS) openFile(base vfs.FS, name string) (vfs.File, error) {
	f, err := base.Open(name)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.opens[name]++
	c.open[name]++
	return &vfstest.HookFile{Base: f, OnClose: func(base vfs.File) error {
		c.mu.Lock()
		c.open[name]--
		fail := c.failClose
		c.mu.Unlock()
		if err := base.Close(); err != nil {
			return err
		}
		if fail {
			return errInjected
		}
		return nil
	}}, nil
}

// counts returns the opens and the open files of each path, and resets the
// opens.
func (c *openCountFS) counts() (opens, open map[string]int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	opens, open = c.opens, map[string]int{}
	for p, n := range c.open {
		if n > 0 {
			open[p] = n
		}
	}
	c.opens = map[string]int{}
	return opens, open
}

func (c *openCountFS) setFailClose(fail bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failClose = fail
}

// chain is a State Machine that appends the next entry of its shard in each
// Apply, so that Run wakes up for each entry, until it applied last.
type chain struct {
	journaltest.NoSnapshots
	t       *testing.T
	s       *ShardLog
	last    logentry.LSN
	applied logentry.LSN
}

func (c *chain) AppliedLSN() logentry.LSN { return c.applied }

func (c *chain) Apply(ticket logentry.Ticket, data []byte) error {
	lsn := ticket.LSN()
	if lsn != c.applied+1 {
		return fmt.Errorf("the log passed the entry at LSN %d after the entry at LSN %d", lsn, c.applied)
	}
	c.applied = lsn
	if lsn < c.last {
		res, err := c.s.Append(c.t.Context(), payload("chain", int(lsn)+1))
		if err != nil {
			return err
		}
		switch res.(type) {
		case logentry.Accepted:
		case logentry.Full:
			return errors.New("Append returned Full; expected Accepted")
		default:
			return fmt.Errorf("Append returned unexpected result %T", res)
		}
	}
	return nil
}

func TestRunOpensEachSegmentOnceAcrossItsWakeups(t *testing.T) {
	const entries = 200
	fsys := newOpenCountFS()
	c := mustOpen(t, fsys, Options{SegmentSize: 512})
	s := mustShard(t, c, "chain")
	appendCommitted(t, s, payload("chain", 1))
	fsys.counts()

	sm := &chain{t: t, s: s, last: entries}
	if err := journaltest.RunTo(t.Context(), s, sm, entries); err != nil {
		t.Fatal(err)
	}
	segs := segments(t, fsys)
	if len(segs) < 4 {
		t.Fatalf("the entries are in %d segments, want several", len(segs))
	}
	opens, _ := fsys.counts()
	for path, n := range opens {
		if n != 1 {
			t.Errorf("Run opened the segment %s %d times over %d entries, want once", path, n, entries)
		}
	}
	if len(opens) > len(segs) {
		t.Errorf("Run opened %d files, and the CommitLog has %d segments", len(opens), len(segs))
	}

	// A second Run reads the segments through the files that are open.
	checkCollected(t, collect(t, s, 0), 0, payloads("chain", 1, entries))
	if opens, _ := fsys.counts(); len(opens) != 0 {
		t.Errorf("a second Run opened %v, want no open", opens)
	}

	// The removal of the segments closes their files.
	if err := s.Checkpointed(entries); err != nil {
		t.Fatal(err)
	}
	left := segments(t, fsys)
	_, open := fsys.counts()
	for path := range open {
		if !slices.Contains(left, path[len(dir)+1:]) {
			t.Errorf("the removed segment %s has %d open files", path, open[path])
		}
	}
	mustClose(t, c)
	if _, open := fsys.counts(); len(open) != 0 {
		t.Errorf("after Close, the files %v are open", open)
	}
}

// TestAFailedCloseOfARemovedSegmentBreaksTheCommitLog reads the entries of
// a shard, so that the files of its segments are open, and fails their
// closes. The removal of the segments after a checkpoint fails with the
// error of the close, and breaks the CommitLog.
func TestAFailedCloseOfARemovedSegmentBreaksTheCommitLog(t *testing.T) {
	fsys := newOpenCountFS()
	c, err := Open(fsys, dir, Options{SegmentSize: 1, Executor: backgroundtest.New(t, clock.Real{}), Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatal(err)
	}
	s := mustShard(t, c, "s")
	appendCommitted(t, s, payloads("s", 1, 3)...)
	checkCollected(t, collect(t, s, 0), 0, payloads("s", 1, 3))
	fsys.setFailClose(true)
	if err := s.Checkpointed(3); !errors.Is(err, journal.ErrDataCorrupted) || !errors.Is(err, errInjected) {
		t.Fatalf("Checkpointed = %v, want the error of the close with the mark of corrupted data", err)
	}
	fsys.setFailClose(false)
	if _, err := s.Append(t.Context(), payload("s", 4)); !errors.Is(err, errInjected) {
		t.Fatalf("Append after the failed close = %v, want the error that broke the CommitLog", err)
	}
	if err := c.Close(); !errors.Is(err, errInjected) {
		t.Fatalf("Close = %v, want the error that broke the CommitLog", err)
	}
}

// TestAFailedRemovalAtACutBreaksTheCommitLog checkpoints an entry while its
// segment is the active one, so that the cut is what removes the segment, and
// fails the removal. The cut fails with the error of the removal, and breaks
// the CommitLog.
func TestAFailedRemovalAtACutBreaksTheCommitLog(t *testing.T) {
	f := &faults{}
	c := mustOpen(t, hookFS(vfs.NewMem(), f.hook), Options{SegmentSize: 1 << 20})
	s := mustShard(t, c, "s")
	appendCommitted(t, s, payload("s", 1))
	if err := s.Checkpointed(1); err != nil {
		t.Fatal(err)
	}
	f.arm(opRemove, isSegment)
	if err := c.Cut(); !errors.Is(err, errInjected) {
		t.Fatalf("Cut = %v, want the error of the removal", err)
	}
	f.arm("", nil)
	if _, err := s.Append(t.Context(), payload("s", 2)); !errors.Is(err, errInjected) {
		t.Fatalf("Append after the failed removal = %v, want the error that broke the CommitLog", err)
	}
	if err := c.Close(); !errors.Is(err, errInjected) {
		t.Fatalf("Close = %v, want the error that broke the CommitLog", err)
	}
}
