package harness

import (
	"bytes"
	"context"
	"crypto/sha256"
	binenc "encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// LogLayer is a Journal that the harness runs on.
type LogLayer struct {
	Name string
	// Open opens a new Journal with no entries, which keeps its data in the
	// directory dir of disk. A Journal that keeps nothing on a disk
	// ignores disk and dir.
	Open func(disk vfs.FS, dir string) (journal.Log, error)
	// Reopen closes l, and opens the Journal again on what l stored in dir
	// of disk. It is nil for a Journal that keeps nothing across a
	// restart. Then the harness reads the committed entries from l itself.
	Reopen func(l journal.Log, disk vfs.FS, dir string) (journal.Log, error)
}

// Mem is the Journal for --in-memory.
var Mem = LogLayer{
	Name: "mem",
	Open: func(vfs.FS, string) (journal.Log, error) { return mem.New(), nil },
}

// Faults injects faults into a run. The run calls it at each point where a
// fault can happen. NoFaults injects none.
type Faults interface {
	// Disk returns the disk that the Journal of the run reads and writes.
	// disk is the disk that holds the directory of the run.
	Disk(disk vfs.FS) vfs.FS
	// Clock returns the clock that the leader of the run reads. c is the
	// clock that the seed moves.
	Clock(c clock.Clock) clock.Clock
	// BeforeReopen runs after the load, before the run opens the Journal
	// again on its data directory dir of disk. It runs only on a Journal
	// with Reopen.
	BeforeReopen(disk vfs.FS, dir string) error
	// Stop returns the event that the table of the cases where the DB stops
	// gives for the injected faults. It returns "" when the DB must keep
	// running.
	Stop() string
}

// NoFaults injects no fault.
type NoFaults struct{}

func (NoFaults) Disk(disk vfs.FS) vfs.FS           { return disk }
func (NoFaults) Clock(c clock.Clock) clock.Clock   { return c }
func (NoFaults) BeforeReopen(vfs.FS, string) error { return nil }
func (NoFaults) Stop() string                      { return "" }

// Config is the configuration of a run.
type Config struct {
	Seed     Seed
	LogLayer LogLayer
	// Root is the directory that holds the directories of the runs, on the
	// disk of the operating system. The run makes its own directory in it.
	Root string
	// Faults injects the faults. A nil Faults injects none.
	Faults Faults
}

// Result is the record of a run: what the checkers read, and what they
// found.
type Result struct {
	Seed     Seed
	LogLayer string
	History  []history.Event
	// WatchHistory holds the durable wire Watch records of a Watch run.
	WatchHistory []history.WatchRecord
	// Consumes is the record of the Consumers of a run on a server.
	Consumes []history.ConsumeRecord
	// SpaceWindows holds the life-scoped DiskSpaceWindow marks recorded during
	// the run.
	SpaceWindows []history.DiskSpaceWindow
	// Commits are the committed entries in LSN order, as the data directory
	// holds them after the load.
	Commits []history.Commit
	// Live is the state that the State Machine of the run built while the
	// load ran.
	Live check.State
	// Layers is the content of the two layers of the State Machine of the
	// run, in the state Live.
	Layers  history.Model
	Replays []check.Replay
	Stop    check.Stop
	// Killed is the number of lives that a kill ended.
	Killed int
	Scenes check.Scenes
	// Fault describes the fault of a run of the faults.
	Fault string
	// Violations are what the checkers found.
	Violations []history.Violation
	// Kept is the directory that keeps the run, or "" when the run found no
	// violation and removed its directory.
	Kept string
}

// Run runs the load of cfg.Seed on the Journal of cfg, checks the record of
// the run, and returns it. A run that finds a violation keeps its record and
// its data directory in its directory under cfg.Root. Result.Kept names that
// directory.
//
// Run returns an error when it cannot run the load or check it, which is a
// defect in the harness or in its environment and not a violation. Then it
// also keeps the directory of the run, and the error names it.
func Run(ctx context.Context, cfg Config) (*Result, error) {
	if cfg.Faults == nil {
		cfg.Faults = NoFaults{}
	}
	if err := os.MkdirAll(cfg.Root, 0o755); err != nil {
		return nil, fmt.Errorf("make the directory of the runs: %w", err)
	}
	dir, err := os.MkdirTemp(cfg.Root, fmt.Sprintf("%s-seed-%s-", cfg.LogLayer.Name, cfg.Seed))
	if err != nil {
		return nil, fmt.Errorf("make the directory of the run: %w", err)
	}
	res := &Result{Seed: cfg.Seed, LogLayer: cfg.LogLayer.Name}
	if err := run(ctx, cfg, filepath.Join(dir, "data"), res); err != nil {
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return nil, fmt.Errorf("run the seed %s on the log layer %s, kept in %s: %w", cfg.Seed, cfg.LogLayer.Name, dir, err)
	}
	if len(res.Violations) == 0 {
		if err := os.RemoveAll(dir); err != nil {
			return nil, fmt.Errorf("remove the directory of the run: %w", err)
		}
		return res, nil
	}
	res.Kept = dir
	if err := res.Keep(dir); err != nil {
		return nil, fmt.Errorf("keep the run of the seed %s in %s: %w", cfg.Seed, dir, err)
	}
	return res, nil
}

// run runs the load, reads the data directory, and checks the record.
func run(ctx context.Context, cfg Config, dataDir string, res *Result) (err error) {
	if err := os.Mkdir(dataDir, 0o755); err != nil {
		return fmt.Errorf("make the data directory: %w", err)
	}
	disk := cfg.Faults.Disk(vfs.OS{})
	l, err := cfg.LogLayer.Open(disk, dataDir)
	if err != nil {
		return fmt.Errorf("open the log layer: %w", err)
	}
	// open is the Journal that the run has open. A run that fails closes
	// it here.
	open := l
	defer func() {
		if open == nil {
			return
		}
		if cerr := open.Close(); cerr != nil && !errors.Is(cerr, journal.ErrClosed) {
			err = errors.Join(err, fmt.Errorf("close the log layer: %w", cerr))
		}
	}()

	memDisk := vfs.NewMem()
	sfs := newSectionFS(memDisk, "state")
	lm, err := check.OpenMachine(sfs, "state", nil)
	if err != nil {
		return fmt.Errorf("open the state machine of the run: %w", err)
	}
	// finished says that the run closed lm itself.
	finished := false
	defer func() {
		if finished {
			return
		}
		if cerr := lm.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close the state machine of the run: %w", cerr))
		}
	}()
	kvStore, _ := lm.Layers()
	live := &liveMachine{m: lm.Machine, kvFlush: kvStore, hold: true}
	liveRun := journaltest.Start(ctx, l, live)
	rec := &recorder{}
	ld := newLeader(l, cfg.Faults.Clock(newSeedClock(cfg.Seed)), rec)
	workersErr := runWorkers(ctx, ld, newLoad(cfg.Seed))
	res.History = rec.history()
	if err := workersErr; err != nil {
		if serr := stopRun(liveRun); serr != nil {
			err = errors.Join(err, fmt.Errorf("the state machine of the run stopped: %w", serr))
		}
		return err
	}

	var stops []error
	// An operation whose worker does not wait for the commit ends while the
	// Journal can still commit its entry. So the run waits for the commit
	// of the last entry that Append took before it reads the committed LSN.
	// Otherwise the Journal can commit an entry after the State Machine
	// of the run stopped.
	if last := ld.lastTicket(); !last.IsZero() {
		if err := l.WaitCommitted(ctx, last); err != nil {
			stops = append(stops, fmt.Errorf("the log layer did not commit the entry at LSN %d: %w", last.LSN(), err))
		}
	}
	var lag *history.Violation
	target := l.CommittedLSN()
	switch err := liveRun.WaitApplied(ctx, target); {
	case errors.Is(err, journaltest.ErrStopped):
	case err != nil:
		lag = &history.Violation{Check: history.CheckNameHistory, Invariant: "TX-1", Message: fmt.Sprintf("the log layer did not pass the committed entries up to LSN %d to the state machine of the run: %v", target, err)}
	}
	if err := stopRun(liveRun); err != nil {
		stops = append(stops, fmt.Errorf("the state machine of the run stopped: %w", err))
	}
	if res.Live, err = check.StateOf(live.m); err != nil {
		return fmt.Errorf("read the state of the state machine of the run: %w", err)
	}
	if res.Layers, err = lm.Model(); err != nil {
		return fmt.Errorf("read the layers of the state machine of the run: %w", err)
	}
	views, err := live.readViews()
	if err != nil {
		return fmt.Errorf("read the views of the state machine of the run: %w", err)
	}
	finished = true
	if err := lm.Close(); err != nil {
		return fmt.Errorf("close the state machine of the run: %w", err)
	}

	if cfg.LogLayer.Reopen != nil {
		if err := cfg.Faults.BeforeReopen(disk, dataDir); err != nil {
			return fmt.Errorf("inject the faults before the restart: %w", err)
		}
		open = nil
		reopened, err := cfg.LogLayer.Reopen(l, disk, dataDir)
		if err != nil {
			stops = append(stops, fmt.Errorf("the log layer did not open again on its data directory: %w", err))
		}
		open = reopened
	}
	if open != nil {
		replayed, err := check.NewMachine()
		if err != nil {
			return fmt.Errorf("open the state machine of the replay: %w", err)
		}
		t, rerr := readBack(ctx, open, replayed.Machine)
		if rerr != nil {
			stops = append(stops, fmt.Errorf("the replay of the data directory stopped: %w", rerr))
		}
		state, err := check.StateOf(replayed.Machine)
		if cerr := replayed.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
		if err != nil {
			return fmt.Errorf("read the state of the replay: %w", err)
		}
		replay := check.Replay{Path: check.PathEmpty, State: state}
		if t.refused != nil {
			replay.Error = t.refused.Error()
		}
		res.Commits = t.commits
		res.Replays = []check.Replay{replay}
		if len(t.commits) > 0 {
			fromCheckpoint, err := replayFromCheckpoint(ctx, open, t.commits)
			if err != nil {
				return fmt.Errorf("replay from a checkpoint: %w", err)
			}
			res.Replays = append(res.Replays, fromCheckpoint)
		}
		cerr := open.Close()
		open = nil
		// A Journal that stopped by itself can be closed already.
		if cerr != nil && !errors.Is(cerr, journal.ErrClosed) {
			return fmt.Errorf("close the log layer: %w", cerr)
		}
	}

	res.Stop = check.Stop{Want: cfg.Faults.Stop(), Stopped: len(stops) > 0}
	if err := errors.Join(stops...); err != nil {
		res.Stop.Cause = err.Error()
	}
	if err := res.check(lag); err != nil {
		return err
	}
	if len(res.Commits) > 0 {
		res.Violations = append(res.Violations, check.CheckViews(res.Commits, views)...)
		if !res.Stop.Stopped && res.Stop.Want == "" {
			secVs, err := checkSectionReplays(res.Commits, res.Live, sfs.snapshotList())
			if err != nil {
				return fmt.Errorf("replay captured cross-section flushes: %w", err)
			}
			res.Violations = append(res.Violations, secVs...)
		}
	}
	if sc, ok := cfg.Faults.(sceneCounter); ok {
		res.Scenes.Add(sc.Scenes())
	}
	return nil
}

// sceneCounter is a Faults that counts the scenes of what it injects.
type sceneCounter interface {
	// Scenes returns the scenes of the run, after the run.
	Scenes() check.Scenes
}

// check runs the checkers on the record, and counts the scenes.
func (res *Result) check(lag *history.Violation) error {
	if lag != nil {
		res.Violations = append(res.Violations, *lag)
	}
	ops, err := history.Ops(res.History)
	if err != nil {
		return fmt.Errorf("read the history: %w", err)
	}
	hv, err := check.CheckHistory(ops, res.Commits, res.Live)
	if err != nil {
		return fmt.Errorf("check the history: %w", err)
	}
	res.Violations = append(res.Violations, hv...)
	res.Violations = append(res.Violations, history.CheckModel(res.Commits, res.Live.LSN, res.Layers)...)
	res.Violations = append(res.Violations, check.CheckReplay(res.Live, res.Replays)...)
	res.Violations = append(res.Violations, check.CheckLeaderTime(res.Commits)...)
	res.Violations = append(res.Violations, check.CheckStop(res.Stop, res.SpaceWindows)...)
	res.Scenes = check.CountScenes(res.History, res.Commits)
	return nil
}

// liveMachine is the State Machine of a run. It passes each call to its
// Machine.
type liveMachine struct {
	journaltest.NoSnapshots

	m *statemachine.Machine
	// kvFlush, when non-nil, flushes KV alone every kvFlushEvery entries, as
	// the layer does by itself between the checkpoints, so sectionFS
	// captures more durable states.
	kvFlush *kv.EngineStore
	// every, when it is not 0, makes the Machine make a checkpoint after
	// each entry whose LSN is a multiple of every.
	every int
	// hold, when it is true, makes the Machine hold one long-lived anchor view
	// plus sliding views closed mid-run so minOpen advances dynamically.
	hold        bool
	anchor      *statemachine.View
	views       []*statemachine.View
	closedViews []check.TableState
	seenStreams map[logentry.StreamID]bool
}

// The views that a life with the load holds: one after each viewEvery
// entries, rotating sliding views and periodically advancing the long-lived
// anchor so minOpen advances dynamically during the run.
const (
	viewEvery    = 5
	viewsMax     = 4
	kvFlushEvery = 9
)

func (s *liveMachine) AppliedLSN() logentry.LSN { return s.m.AppliedLSN() }

func (s *liveMachine) seenStreamIDs() []logentry.StreamID {
	return slices.Sorted(maps.Keys(s.seenStreams))
}

func (s *liveMachine) recordEntryStreams(lsn logentry.LSN, data []byte) {
	e, err := logentry.DecodeEntry(lsn, data)
	if err != nil {
		return
	}
	for _, mu := range e.Mutations {
		switch mu := mu.(type) {
		case logentry.StreamAppend:
			if s.seenStreams == nil {
				s.seenStreams = map[logentry.StreamID]bool{}
			}
			s.seenStreams[mu.Stream] = true
		case logentry.StreamDelete:
			if s.seenStreams == nil {
				s.seenStreams = map[logentry.StreamID]bool{}
			}
			s.seenStreams[mu.Stream] = true
		}
	}
}

func (s *liveMachine) Apply(ticket logentry.Ticket, data []byte) error {
	lsn := ticket.LSN()
	if s.hold {
		s.recordEntryStreams(lsn, data)
	}
	if err := s.m.Apply(lsn, data); err != nil {
		return err
	}
	// Run the checkpoint or flush before opening a view at the same LSN so that
	// the new view pins the active memtable that later batches write to, rather
	// than a memtable that the same-LSN flush freezes immediately.
	if s.every > 0 && uint64(lsn)%uint64(s.every) == 0 {
		if err := s.m.Checkpoint(); err != nil {
			return err
		}
	} else if s.kvFlush != nil && uint64(lsn)%kvFlushEvery == 0 {
		if err := s.kvFlush.Flush(); err != nil {
			return err
		}
	}
	if s.hold && uint64(lsn)%viewEvery == 0 {
		v, err := s.m.Views().View()
		if err != nil {
			return err
		}
		if s.anchor == nil {
			s.anchor = v
		} else {
			s.views = append(s.views, v)
			// Close the oldest sliding view once we exceed viewsMax-1 sliding
			// views, and rotate the long-lived anchor periodically so minOpen
			// advances dynamically and triggers mid-run stream reclamation.
			if len(s.views) > viewsMax-1 {
				oldest := s.views[0]
				s.views = s.views[1:]
				ts, rerr := readAndCloseView(oldest, s.seenStreamIDs())
				if rerr != nil {
					return rerr
				}
				s.closedViews = append(s.closedViews, ts)
			}
			if uint64(lsn)%(viewEvery*(viewsMax+2)) == 0 && len(s.views) > 0 {
				ts, rerr := readAndCloseView(s.anchor, s.seenStreamIDs())
				if rerr != nil {
					return rerr
				}
				s.closedViews = append(s.closedViews, ts)
				s.anchor = s.views[0]
				s.views = s.views[1:]
			}
		}
	}
	return nil
}

// tap is the State Machine that reads the data directory. It records each
// committed entry after the state of its Machine, and applies it to the
// Machine. It accepts every entry, also after the Machine refuses one, so
// that the record has every commit.
type tap struct {
	journaltest.NoSnapshots

	m *statemachine.Machine

	// The goroutine of Run writes these fields. The run reads them after Run
	// returns.
	applied logentry.LSN
	commits []history.Commit
	// refused says why the Machine refused an entry, or is nil.
	refused error
}

func (t *tap) AppliedLSN() logentry.LSN { return t.applied }

func (t *tap) Apply(ticket logentry.Ticket, data []byte) error {
	lsn := ticket.LSN()
	t.commits = append(t.commits, history.Commit{LSN: lsn, Data: append([]byte(nil), data...)})
	if t.refused == nil {
		if err := t.m.Apply(lsn, data); err != nil {
			t.refused = err
		}
	}
	t.applied = lsn
	return nil
}

// readBack reads every committed entry of l, and replays the entries into
// m, which has the empty state. The tap that it returns holds the commits,
// and why m refused an entry. readBack returns an error when Run stops before
// the last committed entry. Then the tap holds what Run passed.
func readBack(ctx context.Context, l journal.Log, m *statemachine.Machine) (*tap, error) {
	t := &tap{m: m, applied: m.AppliedLSN()}
	return t, runTap(ctx, l, t)
}

// runTap runs l on t until t has every committed entry. It returns an error
// when Run stops before the last committed entry.
func runTap(ctx context.Context, l journal.Log, t *tap) error {
	r := journaltest.Start(ctx, l, t)
	target := l.CommittedLSN()
	werr := r.WaitApplied(ctx, target)
	if err := stopRun(r); err != nil {
		return err
	}
	if werr != nil {
		return fmt.Errorf("read the committed entries up to LSN %d: %w", target, werr)
	}
	return nil
}

// replayFromCheckpoint builds the state at the middle of the commits from
// the empty state, on a disk of its own, and closes its Machine, which makes
// a checkpoint. It passes the LSN of the checkpoint to l, which can then drop
// the entries up to it. A new Machine then opens on that disk at the
// checkpoint, and l passes it the entries after it. This is the path of every
// start: a state at one LSN, and the entries after it. It returns an error
// only when it cannot build the checkpoint, which is a defect in the
// harness. The commits are in the order in which the Journal passed them
// from the empty state.
func replayFromCheckpoint(ctx context.Context, l journal.Log, commits []history.Commit) (_ check.Replay, err error) {
	replay := check.Replay{Path: check.PathCheckpoint}
	disk := vfs.NewMem()
	source, err := check.OpenMachine(disk, "state", nil)
	if err != nil {
		return replay, err
	}
	half := commits[:(len(commits)+1)/2]
	for _, c := range half {
		if err := source.Apply(c.LSN, c.Data); err != nil {
			replay.Error = fmt.Sprintf("the entry at LSN %d does not apply: %v", c.LSN, err)
			return replay, source.Close()
		}
	}
	if err := source.Close(); err != nil {
		return replay, err
	}
	at := half[len(half)-1].LSN
	if err := l.Checkpointed(at); err != nil {
		replay.Error = fmt.Sprintf("the log layer did not take the checkpoint at LSN %d: %v", at, err)
		return replay, nil
	}
	m, err := check.OpenMachine(disk, "state", nil)
	if err != nil {
		return replay, err
	}
	defer func() {
		if cerr := m.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	replay.From = m.AppliedLSN()
	t := &tap{m: m.Machine, applied: m.AppliedLSN()}
	rerr := runTap(ctx, l, t)
	if replay.State, err = check.StateOf(m.Machine); err != nil {
		return replay, err
	}
	switch {
	case rerr != nil:
		replay.Error = rerr.Error()
	case t.refused != nil:
		replay.Error = t.refused.Error()
	}
	return replay, nil
}

// stopRun stops r. It returns the error of Run, or nil when Run ended because
// its context ended.
func stopRun(r *journaltest.Run) error {
	if err := r.Stop(); !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

// readViews reads each remaining view that the Machine of the run holds,
// closes it, and returns all mid-run and end-of-run view snapshots.
func (s *liveMachine) readViews() ([]check.TableState, error) {
	out := slices.Clone(s.closedViews)
	var errs []error
	ids := s.seenStreamIDs()
	var open []*statemachine.View
	if s.anchor != nil {
		open = append(open, s.anchor)
		s.anchor = nil
	}
	open = append(open, s.views...)
	s.views = nil
	s.closedViews = nil
	for _, v := range open {
		ts, err := readAndCloseView(v, ids)
		if err != nil {
			errs = append(errs, err)
		}
		out = append(out, ts)
	}
	return out, errors.Join(errs...)
}

// readAndCloseView reads KV, StreamRoot/StreamEvent (including
// ErrNoEvent probes at deleted, past-end, and unborn/dropped endpoints),
// CatalogVersion, and View.Digest() from v, and closes v.
func readAndCloseView(v *statemachine.View, seenStreams []logentry.StreamID) (check.TableState, error) {
	var errs []error
	ts := check.TableState{
		LSN:            v.LSN(),
		CatalogVersion: v.CatalogVersion(),
		Tables:         map[string]string{},
		Streams:        map[logentry.StreamID][]history.StreamEvent{},
		HasDigest:      true,
	}
	streamIDs := map[logentry.StreamID]bool{999999: true}
	for _, id := range seenStreams {
		streamIDs[id] = true
	}
	err := v.Scan(nil, nil, func(key, value []byte) error {
		ts.Tables[string(key)] = string(value)
		if bytes.HasPrefix(key, keys.StreamEnd.Tag()) && len(key) == len(keys.StreamEnd.Tag())+8 {
			id := logentry.StreamID(binenc.BigEndian.Uint64(key[len(keys.StreamEnd.Tag()):]))
			streamIDs[id] = true
		}
		return nil
	})
	if err != nil {
		errs = append(errs, fmt.Errorf("read the view at LSN %d: %w", v.LSN(), err))
	}
	// Read StreamRoot and StreamEvent for every live, deleted, unborn, and
	// dropped stream endpoint.
	for _, id := range slices.Sorted(maps.Keys(streamIDs)) {
		root, found, serr := v.StreamRoot(id)
		if serr != nil {
			if ts.StreamError == "" {
				ts.StreamError = fmt.Sprintf("StreamRoot(%d): %v", id, serr)
			}
			continue
		}
		if !found {
			if _, eerr := v.StreamEvent(id, 0); !errors.Is(eerr, statemachine.ErrNoEvent) {
				if ts.StreamError == "" {
					ts.StreamError = fmt.Sprintf("StreamEvent(%d, 0) on absent/dropped stream returned %v, want ErrNoEvent", id, eerr)
				}
			}
			continue
		}
		events := []history.StreamEvent{}
		for pos := range uint64(root.End) {
			if root.Deleted.Contains(pos) {
				if _, eerr := v.StreamEvent(id, pos); !errors.Is(eerr, statemachine.ErrNoEvent) {
					if ts.StreamError == "" {
						ts.StreamError = fmt.Sprintf("StreamEvent(%d, %d) on deleted position returned %v, want ErrNoEvent", id, pos, eerr)
					}
				}
				continue
			}
			ev, eerr := v.StreamEvent(id, pos)
			if eerr != nil {
				if ts.StreamError == "" {
					ts.StreamError = fmt.Sprintf("StreamEvent(%d, %d): %v", id, pos, eerr)
				}
				continue
			}
			events = append(events, history.StreamEvent{Pos: pos, Data: string(ev)})
		}
		if _, eerr := v.StreamEvent(id, uint64(root.End)); !errors.Is(eerr, statemachine.ErrNoEvent) {
			if ts.StreamError == "" {
				ts.StreamError = fmt.Sprintf("StreamEvent(%d, %d) past end returned %v, want ErrNoEvent", id, root.End, eerr)
			}
		}
		if root.End > 0 {
			ts.Streams[id] = events
		}
	}
	if d, derr := v.Digest(); derr != nil {
		ts.DigestError = derr.Error()
	} else {
		ts.Digest = d
	}
	if cerr := v.Close(); cerr != nil {
		errs = append(errs, fmt.Errorf("close the view at LSN %d: %w", v.LSN(), cerr))
	}
	return ts, errors.Join(errs...)
}

// sectionSnap is a CoW snapshot of the State Machine disk captured at a
// durable manifest sync or post-reclaim removal.
type sectionSnap struct {
	label string
	sig   [sha256.Size]byte
	disk  *vfs.Mem
}

// sectionFS wraps a *vfs.Mem and captures deduplicated CoW mem.Clone()
// snapshots on every KV manifest directory sync and on every post-reclaim file
// removal in the Stream directory.
type sectionFS struct {
	vfstest.HookFS
	mem   *vfs.Mem
	root  string
	kvDir string
	stDir string

	mu              sync.Mutex
	manifestRenamed bool
	seen            map[[sha256.Size]byte]bool
	sections        []sectionSnap
}

func newSectionFS(mem *vfs.Mem, rootDir string) *sectionFS {
	c := &sectionFS{
		mem:   mem,
		root:  filepath.Clean(rootDir),
		kvDir: filepath.Clean(filepath.Join(rootDir, check.EngineDir)),
		stDir: filepath.Clean(filepath.Join(rootDir, streamDir)),
		seen:  map[[sha256.Size]byte]bool{},
	}
	c.HookFS = vfstest.HookFS{Base: mem, OnRename: c.rename, OnRemove: c.remove, OnOpenDir: c.openDir}
	return c
}

func (c *sectionFS) capture(label string) {
	snap := c.mem.Clone()
	sig := hashMemTree(snap, c.root)
	c.mu.Lock()
	if !c.seen[sig] {
		c.seen[sig] = true
		c.sections = append(c.sections, sectionSnap{label: label, sig: sig, disk: snap})
	}
	c.mu.Unlock()
}

func (c *sectionFS) snapshotList() []sectionSnap {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.sections)
}

func (c *sectionFS) rename(base vfs.FS, oldname, newname string) error {
	err := base.Rename(oldname, newname)
	if err == nil && filepath.Clean(filepath.Dir(newname)) == c.kvDir && strings.HasSuffix(newname, ".manifest") {
		c.mu.Lock()
		c.manifestRenamed = true
		c.mu.Unlock()
	}
	return err
}

func (c *sectionFS) remove(base vfs.FS, name string) error {
	err := base.Remove(name)
	if err == nil {
		clean := filepath.Clean(name)
		if strings.HasPrefix(clean, c.stDir+string(filepath.Separator)) {
			c.capture("post-reclaim:" + filepath.Base(clean))
		}
	}
	return err
}

func (c *sectionFS) openDir(base vfs.FS, name string) (vfs.Dir, error) {
	d, err := base.OpenDir(name)
	if err != nil {
		return nil, err
	}
	if filepath.Clean(name) != c.kvDir {
		return d, nil
	}
	return &vfstest.HookDir{Base: d, OnSync: func(base vfs.Dir) error {
		if err := base.Sync(); err != nil {
			return err
		}
		c.mu.Lock()
		fire := c.manifestRenamed
		c.manifestRenamed = false
		c.mu.Unlock()
		if fire {
			c.capture("kv-manifest-sync")
		}
		return nil
	}}, nil
}

// hashMemTree computes a deterministic SHA-256 digest over all paths and file
// bytes under root in fsys.
func hashMemTree(fsys *vfs.Mem, root string) [sha256.Size]byte {
	h := sha256.New()
	var lenBuf [8]byte
	var walk func(dir, relPrefix string)
	walk = func(dir, relPrefix string) {
		names, err := fsys.List(dir)
		if err != nil {
			return
		}
		slices.Sort(names)
		for _, name := range names {
			p := filepath.Join(dir, name)
			rel := name
			if relPrefix != "" {
				rel = relPrefix + "/" + name
			}
			fi, serr := fsys.Stat(p)
			if serr != nil {
				continue
			}
			if fi.IsDir() {
				_, _ = io.WriteString(h, "D\x00"+rel+"\x00")
				walk(p, rel)
				continue
			}
			data, rerr := vfs.ReadFile(fsys, p)
			if rerr != nil {
				continue
			}
			_, _ = io.WriteString(h, "F\x00"+rel+"\x00")
			binenc.LittleEndian.PutUint64(lenBuf[:], uint64(len(data)))
			_, _ = h.Write(lenBuf[:])
			_, _ = h.Write(data)
		}
	}
	walk(root, "")
	var out [sha256.Size]byte
	h.Sum(out[:0])
	return out
}

// checkSectionReplays reopens every captured CoW sectionFS flush, replays the
// trailing commits, and checks exact state digest parity against live.
func checkSectionReplays(commits []history.Commit, live check.State, sections []sectionSnap) ([]history.Violation, error) {
	if len(sections) == 0 {
		return nil, nil
	}
	replays := make([]check.Replay, 0, len(sections))
	for _, sec := range sections {
		snap := sec.disk.Clone()
		rp := check.Replay{Path: check.PathCheckpoint}
		m, err := check.OpenMachine(snap, "state", nil)
		if err != nil {
			rp.Error = fmt.Sprintf("open cross-section %s: %v", sec.label, err)
			replays = append(replays, rp)
			continue
		}
		rp.From = m.AppliedLSN()
		var applyErr error
		for _, c := range commits {
			if c.LSN <= m.AppliedLSN() {
				continue
			}
			if aerr := m.Apply(c.LSN, c.Data); aerr != nil {
				applyErr = fmt.Errorf("cross-section %s apply LSN %d: %w", sec.label, c.LSN, aerr)
				break
			}
		}
		st, serr := check.StateOf(m.Machine)
		cerr := m.Close()
		if applyErr != nil {
			rp.Error = applyErr.Error()
		} else if jerr := errors.Join(serr, cerr); jerr != nil {
			rp.Error = fmt.Sprintf("cross-section %s state/close: %v", sec.label, jerr)
		} else {
			rp.State = st
		}
		replays = append(replays, rp)
	}
	return check.CheckReplay(live, replays), nil
}
