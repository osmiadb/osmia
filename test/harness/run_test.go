package harness_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/test/harness"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
)

// collector is a State Machine that collects the data of every entry.
type collector struct {
	journaltest.NoSnapshots

	data [][]byte
}

func (c *collector) AppliedLSN() logentry.LSN { return logentry.LSN(len(c.data)) }

func (c *collector) Apply(_ logentry.Ticket, data []byte) error {
	c.data = append(c.data, bytes.Clone(data))
	return nil
}

// entriesOf returns the data of every committed entry of l.
func entriesOf(l journal.Log) ([][]byte, error) {
	c := &collector{}
	if err := journaltest.RunTo(context.Background(), l, c, l.CommittedLSN()); err != nil {
		return nil, err
	}
	return c.data, nil
}

// restartable is a Journal that keeps its entries across a restart. It
// stands in for a Journal on a disk. On a restart, it loses its last lose
// entries. It writes the file "log" in its data directory.
func restartable(lose int) harness.LogLayer {
	return harness.LogLayer{
		Name: "restartable",
		Open: func(disk vfs.FS, dir string) (journal.Log, error) {
			f, err := disk.Create(filepath.Join(dir, "log"))
			if err != nil {
				return nil, err
			}
			if err := f.Close(); err != nil {
				return nil, err
			}
			return mem.New(), nil
		},
		Reopen: func(l journal.Log, _ vfs.FS, _ string) (journal.Log, error) {
			entries, err := entriesOf(l)
			if err != nil {
				return nil, err
			}
			if err := l.Close(); err != nil {
				return nil, err
			}
			n := mem.New()
			for _, data := range entries[:max(0, len(entries)-lose)] {
				res, err := n.Append(context.Background(), data)
				if err != nil {
					return nil, err
				}
				switch res.(type) {
				case logentry.Accepted:
				case logentry.Full:
					return nil, errors.New("Append returned Full; expected Accepted")
				default:
					return nil, fmt.Errorf("Append returned unexpected result %T", res)
				}
			}
			return n, nil
		},
	}
}

// backClock goes back by an hour from the reading after the tenth reading
// of its base clock.
type backClock struct {
	base clock.Clock

	mu    sync.Mutex
	reads int
}

func (c *backClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reads++
	if c.reads > 10 {
		return c.base.WallNow().Add(-time.Hour)
	}
	return c.base.WallNow()
}

func (c *backClock) MonoNow() clock.Mono { return c.base.MonoNow() }

// recordedFaults records the calls of the run, and makes the clock of the
// leader go back.
type recordedFaults struct {
	disks   int
	clocks  int
	reopens []string
}

func (f *recordedFaults) Disk(disk vfs.FS) vfs.FS { f.disks++; return disk }

func (f *recordedFaults) Clock(c clock.Clock) clock.Clock {
	f.clocks++
	return &backClock{base: c}
}

func (f *recordedFaults) BeforeReopen(_ vfs.FS, dir string) error {
	f.reopens = append(f.reopens, dir)
	return nil
}

func (f *recordedFaults) Stop() string { return "" }

// emptyDir fails the test unless dir has no entries.
func emptyDir(t *testing.T, dir string) {
	t.Helper()
	names, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(names) > 0 {
		t.Errorf("%s holds %v after a run without violations, want nothing", dir, names)
	}
}

func TestRunReadsTheDataDirectoryAfterARestart(t *testing.T) {
	root := t.TempDir()
	faults := &recordedFaults{}
	res, err := harness.Run(harness.Context(t), harness.Config{Seed: 7, LogLayer: restartable(0), Root: root, Faults: faults})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Violations) > 0 {
		t.Errorf("the run found violations: %v", res.Violations)
	}
	if res.Kept != "" {
		t.Errorf("the run without violations is kept in %s", res.Kept)
	}
	emptyDir(t, root)
	if faults.disks != 1 || faults.clocks != 1 || len(faults.reopens) != 1 || filepath.Base(faults.reopens[0]) != "data" {
		t.Errorf("the run called Disk %d times, Clock %d times, and BeforeReopen with %q, want once each, with the data directory", faults.disks, faults.clocks, faults.reopens)
	}
	if len(res.Commits) == 0 || res.Replays[0].State != res.Live {
		t.Errorf("the run read %d commits, and the replay built %v, want the commits and the state %v", len(res.Commits), res.Replays, res.Live)
	}
}

// overCheckpointLog is a Journal that drops one entry more than each
// checkpoint holds.
type overCheckpointLog struct {
	*mem.Log
}

func (l overCheckpointLog) Checkpointed(lsn logentry.LSN) error {
	if lsn < l.CommittedLSN() {
		lsn++
	}
	return l.Log.Checkpointed(lsn)
}

// TestRunReplaysFromACheckpoint checks the replay from a checkpoint. On a
// Journal that drops only the entries that the checkpoint holds, both
// replays build the state of the run. On a Journal that drops one entry
// more, only the replay from the empty state does, and the replay check finds
// a violation of TX-1 on the path of the checkpoint.
func TestRunReplaysFromACheckpoint(t *testing.T) {
	paths := func(rs []check.Replay) []string {
		var out []string
		for _, r := range rs {
			out = append(out, r.Path)
		}
		return out
	}
	t.Run("a log layer that drops the entries of the checkpoint", func(t *testing.T) {
		res, err := harness.Run(harness.Context(t), harness.Config{Seed: 7, LogLayer: harness.Mem, Root: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := paths(res.Replays), []string{check.PathEmpty, check.PathCheckpoint}; !slices.Equal(got, want) {
			t.Fatalf("the run replayed along %q, want %q", got, want)
		}
		for _, r := range res.Replays {
			if r.State != res.Live || r.Error != "" {
				t.Errorf("the %s built %v with the error %q, want the state %v", r.Path, r.State, r.Error, res.Live)
			}
		}
		if res.Replays[1].From == 0 {
			t.Errorf("the %s started at LSN 0, want the LSN of the checkpoint", res.Replays[1].Path)
		}
		if len(res.Violations) > 0 {
			t.Errorf("the run found violations: %v", res.Violations)
		}
	})
	t.Run("a log layer that drops one entry more", func(t *testing.T) {
		ll := harness.LogLayer{
			Name: "over-checkpoint",
			Open: func(vfs.FS, string) (journal.Log, error) { return overCheckpointLog{mem.New()}, nil },
		}
		res, err := harness.Run(harness.Context(t), harness.Config{Seed: 7, LogLayer: ll, Root: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		if res.Replays[0].State != res.Live {
			t.Errorf("the %s built %v, want the state %v", res.Replays[0].Path, res.Replays[0].State, res.Live)
		}
		var found []history.Violation
		for _, v := range res.Violations {
			if v.Check == history.CheckNameReplay && v.Invariant == "TX-1" && strings.Contains(v.Message, check.PathCheckpoint) {
				found = append(found, v)
			}
		}
		if len(found) != 1 || len(res.Violations) != 1 {
			t.Errorf("the run found %v, want one violation of TX-1 on the %s", res.Violations, check.PathCheckpoint)
		}
	})
}

func TestRunKeepsTheSeedTheHistoryAndTheDataDirectoryOfARunWithAViolation(t *testing.T) {
	root := t.TempDir()
	res, err := harness.Run(harness.Context(t), harness.Config{Seed: 7, LogLayer: restartable(1), Root: root})
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range res.Violations {
		t.Logf("found: %v", v)
	}
	if !slices.ContainsFunc(res.Violations, func(v history.Violation) bool {
		return v.Check == history.CheckNameReplay && v.Invariant == "TX-1"
	}) {
		t.Errorf("the run that lost a committed entry found %v, want a violation of TX-1 in the replay check", res.Violations)
	}
	if res.Kept == "" || filepath.Dir(res.Kept) != root {
		t.Fatalf("the run with violations is kept in %q, want a directory in %s", res.Kept, root)
	}
	for _, name := range []string{"run.json", "history.jsonl", "commits.jsonl", filepath.Join("data", "log")} {
		if _, err := os.Stat(filepath.Join(res.Kept, name)); err != nil {
			t.Errorf("the kept run has no %s: %v", name, err)
		}
	}
	run, err := os.ReadFile(filepath.Join(res.Kept, "run.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(run), `"seed": 7`) || !strings.Contains(string(run), "TX-1") {
		t.Errorf("run.json does not have the seed 7 and the violations:\n%s", run)
	}
	f, err := os.Open(filepath.Join(res.Kept, "history.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	h, err := history.ReadHistory(f)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(h, res.History) {
		t.Error("the kept history is not the history of the run")
	}
}

// stoppingLog is a Journal whose Run stops at once.
type stoppingLog struct {
	*mem.Log
}

var errDiskFailed = errors.New("the disk failed")

func (stoppingLog) Run(context.Context, journal.StateMachine) error { return errDiskFailed }

func TestRunReportsAStopThatNoFaultCauses(t *testing.T) {
	ll := harness.LogLayer{
		Name: "stopping",
		Open: func(vfs.FS, string) (journal.Log, error) { return stoppingLog{mem.New()}, nil },
	}
	res, err := harness.Run(harness.Context(t), harness.Config{Seed: 7, LogLayer: ll, Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Stop.Stopped || !strings.Contains(res.Stop.Cause, errDiskFailed.Error()) {
		t.Errorf("the run recorded the stop %+v, want a stop because %v", res.Stop, errDiskFailed)
	}
	if !slices.ContainsFunc(res.Violations, func(v history.Violation) bool {
		return v.Check == history.CheckNameStop && v.Invariant == ""
	}) {
		t.Errorf("the run found %v, want a violation of the stop check", res.Violations)
	}
}

// lateLog is a Journal that commits an entry only when a caller waits for
// its commit, or at a restart. So an entry that no caller waits for stays
// uncommitted, as an entry of the WAL stays uncommitted until its sync
// returns.
type lateLog struct {
	*mem.Log

	mu sync.Mutex
	// pending holds the entries that Append took and that are not
	// committed, in LSN order.
	pending [][]byte
}

func (l *lateLog) Append(ctx context.Context, data []byte) (logentry.Appended, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pending = append(l.pending, bytes.Clone(data))
	st, _ := l.LeaderState()
	return logentry.Accepted{Ticket: logentry.NewTicket(st.Term, l.CommittedLSN()+logentry.LSN(len(l.pending)))}, nil
}

func (l *lateLog) WaitCommitted(ctx context.Context, ticket logentry.Ticket) error {
	if err := l.commit(ticket.LSN()); err != nil {
		return err
	}
	return l.Log.WaitCommitted(ctx, ticket)
}

// commit commits the entries up to lsn.
func (l *lateLog) commit(lsn logentry.LSN) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for len(l.pending) > 0 && l.CommittedLSN() < lsn {
		res, err := l.Log.Append(context.Background(), l.pending[0])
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
		l.pending = l.pending[1:]
	}
	return nil
}

// lateLayer is the Journal of a lateLog. A restart commits every entry
// that waits, and keeps every committed entry.
var lateLayer = harness.LogLayer{
	Name: "late",
	Open: func(vfs.FS, string) (journal.Log, error) { return &lateLog{Log: mem.New()}, nil },
	Reopen: func(l journal.Log, _ vfs.FS, _ string) (journal.Log, error) {
		ll, ok := l.(*lateLog)
		if !ok {
			return nil, fmt.Errorf("the late log layer reopens a %T", l)
		}
		if err := ll.commit(math.MaxUint64); err != nil {
			return nil, err
		}
		return ll.Log, nil
	},
}

// TestRunWaitsForTheEntriesThatNoWorkerWaitsFor runs the load on a Journal
// that commits an entry only when a caller waits for its commit, or at the
// restart. In the load of the seed 452, the last operation of each worker
// that appends does not wait for the commit. So no worker waits for the entry
// with the last LSN, and the restart commits it unless the run waits for it.
// The state of the run must have that entry.
func TestRunWaitsForTheEntriesThatNoWorkerWaitsFor(t *testing.T) {
	res, err := harness.Run(harness.Context(t), harness.Config{Seed: 452, LogLayer: lateLayer, Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	ops, err := history.Ops(res.History)
	if err != nil {
		t.Fatal(err)
	}
	last := slices.MaxFunc(ops, func(a, b history.Op) int { return cmp.Compare(a.LSN, b.LSN) })
	if last.Outcome != history.Unknown {
		t.Fatalf("the operation %d with the last LSN %d has the outcome %s, and the test needs a load whose last entry no worker waits for", last.ID, last.LSN, last.Outcome)
	}
	for _, v := range res.Violations {
		t.Error(v)
	}
	if res.Live.LSN != last.LSN {
		t.Errorf("the state of the run is at %v, want the state at LSN %d, the last LSN that Append gave", res.Live, last.LSN)
	}
}

// uncommittingLog is a Journal whose WaitCommitted fails.
type uncommittingLog struct {
	*mem.Log
}

func (uncommittingLog) WaitCommitted(context.Context, logentry.Ticket) error { return errDiskFailed }

func TestRunReportsAStopWhenTheLastEntryIsNotCommitted(t *testing.T) {
	ll := harness.LogLayer{
		Name: "uncommitting",
		Open: func(vfs.FS, string) (journal.Log, error) { return uncommittingLog{mem.New()}, nil },
	}
	res, err := harness.Run(harness.Context(t), harness.Config{Seed: 7, LogLayer: ll, Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Stop.Stopped || !strings.Contains(res.Stop.Cause, "the log layer did not commit the entry at LSN") || !strings.Contains(res.Stop.Cause, errDiskFailed.Error()) {
		t.Errorf("the run recorded the stop %+v, want a stop because the log layer did not commit the last entry: %v", res.Stop, errDiskFailed)
	}
	if !slices.ContainsFunc(res.Violations, func(v history.Violation) bool {
		return v.Check == history.CheckNameStop && v.Invariant == ""
	}) {
		t.Errorf("the run found %v, want a violation of the stop check", res.Violations)
	}
}
