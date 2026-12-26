package harness

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// ChildMain runs one life of a run in child processes, or a server process
// of a run on a server, and ends the process, when the process is such a
// child process. Otherwise it returns at once.
//
// The child process writes the log lines of the server to its stdout, and
// stops itself through a halt.Halter, as the server does. It ends with the
// exit code 0 after a life that ended, and with childFailed when it could
// not run the life. A server process ends with the exit codes of the osmia
// binary, and with childFailed when it cannot read its settings.
func ChildMain() {
	if path, ok := os.LookupEnv(serverEnv); ok {
		os.Exit(runServer(path).Code())
	}
	path, ok := os.LookupEnv(childEnv)
	if !ok {
		return
	}
	if err := runLife(path); err != nil {
		failChild(err)
	}
	os.Exit(0)
}

// failChild ends a child process that could not run its life because of
// err. The parent reads the line on stderr, which is not a log line. When the
// line cannot be written, the exit code still tells the parent.
func failChild(err error) {
	_, _ = fmt.Fprintf(os.Stderr, "harness: %v\n", err)
	os.Exit(childFailed)
}

// runLife runs the life in the file at path. It returns when the life ended,
// or when it could not run the life. A stop ends the process in the Halter.
func runLife(path string) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read the life: %w", err)
	}
	var spec childSpec
	if err := json.Unmarshal(b, &spec, json.RejectUnknownMembers(true)); err != nil {
		return fmt.Errorf("decode the life: %w", err)
	}
	for _, name := range spec.Defects {
		testport.SetDefect(name, true)
	}
	if spec.Race {
		raceOnPurpose(nil)
	}
	ctx := context.Background()
	rec := &recorder{}
	// The files of the history and of the trace get each line with one
	// write as the life runs, so that they have every line when SIGKILL ends
	// the process.
	var files []*os.File
	if spec.Load {
		f, err := os.Create(spec.History)
		if err != nil {
			return fmt.Errorf("make the file of the history: %w", err)
		}
		rec.sink = f
		files = append(files, f)
	}
	trace, err := os.Create(spec.Trace)
	if err != nil {
		return fmt.Errorf("make the file of the trace of the disk: %w", err)
	}
	files = append(files, trace)
	t := &tracer{out: trace, kill: killSelf}
	h := halt.New(logging.New(os.Stdout, slog.LevelDebug), func(code int) {
		// The history keeps every operation that can reach the WAL before
		// the process ends: an operation records its start before it
		// appends its entry, and no operation starts after the freeze.
		if err := errors.Join(rec.freeze(), t.failed()); err != nil {
			failChild(fmt.Errorf("after the stop: %w", err))
		}
		os.Exit(code)
	})
	watchSteps(nil)
	disk, err := faultDisk(vfs.OS{}, spec.Disk, nil, nil)
	if err != nil {
		return err
	}
	disk = newTraceDisk(disk, t)
	var kill *killer
	if spec.Load && spec.Kill != nil {
		kill = startKill(*spec.Kill, t, rec)
	}
	cl, err := commitlog.Open(disk, spec.Data, commitlog.Options{Gate: gate.New(gate.Config{})})
	if err != nil {
		if halt.Fatal(err) {
			return h.Stop(ctx, err)
		}
		return fmt.Errorf("open the CommitLog: %w", err)
	}
	sl, err := cl.Shard(node.DefaultShardID)
	if err != nil {
		if cerr := cl.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close the CommitLog: %w", cerr))
		}
		return fmt.Errorf("open shard %q on the CommitLog: %w", node.DefaultShardID, err)
	}
	l := node.StopOnFailure(sl, h.Stop)
	machines := stateMachines{h: h, disk: disk, dir: spec.State}
	var out *lifeRecord
	if spec.Load {
		out, err = loadLife(ctx, spec, l, machines, rec)
	} else {
		out, err = readLife(ctx, l, machines)
	}
	closeLog := func() error {
		var cerrs []error
		if cerr := l.Close(); cerr != nil && !errors.Is(cerr, journal.ErrClosed) {
			cerrs = append(cerrs, fmt.Errorf("close the shard log: %w", cerr))
		}
		if cerr := cl.Close(); cerr != nil && !errors.Is(cerr, journal.ErrClosed) {
			if halt.Fatal(cerr) {
				cerr = h.Stop(ctx, cerr)
			}
			cerrs = append(cerrs, fmt.Errorf("close the CommitLog: %w", cerr))
		}
		return errors.Join(cerrs...)
	}
	if err != nil {
		return errors.Join(err, closeLog())
	}
	if err := closeLog(); err != nil {
		return err
	}
	errs := []error{rec.err(), t.failed()}
	for _, f := range files {
		errs = append(errs, f.Close())
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("write the history and the trace of the life: %w", err)
	}
	if kill != nil {
		// A life with a kill does not end by itself. The kill lands at its
		// time, or now when the life did not reach its point.
		kill.wait()
	}
	out.Scenes = check.EngineScenes()
	b, err = json.Marshal(out, jsontext.WithIndent("  "))
	if err != nil {
		return fmt.Errorf("encode the record of the life: %w", err)
	}
	if err := os.WriteFile(spec.Out, b, 0o644); err != nil {
		return fmt.Errorf("write the record of the life: %w", err)
	}
	return nil
}

// freeze stops the recording, and returns the first error of a write to
// the sink. Each later start and end waits until the process ends. A child
// process calls it just before it ends.
func (r *recorder) freeze() error {
	r.mu.Lock()
	return r.sinkErr
}

// killSelf ends the process with SIGKILL, as the operating system or an
// operator ends a server. It does not return.
func killSelf() {
	if err := sigkill(); err != nil {
		failChild(fmt.Errorf("kill the process with SIGKILL: %w", err))
	}
	select {}
}

// killer kills the process at the point of a Kill.
type killer struct {
	// timed says that the kill is at a time.
	timed bool
}

// startKill starts the kill k. A kill at a time starts its time now. A kill
// at the sync of a frame waits in t, and a kill at an event of the history
// in rec.
func startKill(k childKill, t *tracer, rec *recorder) *killer {
	switch {
	case k.FrameSync > 0:
		t.mu.Lock()
		t.killAt = k.FrameSync
		t.mu.Unlock()
		return &killer{}
	case k.Events > 0:
		rec.mu.Lock()
		rec.killAt, rec.kill = k.Events, killSelf
		rec.mu.Unlock()
		return &killer{}
	}
	//testcheck:allow a kill at a time waits on real time, as a server is killed at any time
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(k.After))
	context.AfterFunc(ctx, func() {
		cancel()
		killSelf()
	})
	return &killer{timed: true}
}

// wait waits for a kill at a time, and kills the process at once for a kill
// at a point that the life did not reach. It does not return.
func (kl *killer) wait() {
	if !kl.timed {
		killSelf()
	}
	select {}
}

// stateMachines opens the State Machines of a life: on new layers in memory,
// or on new layers in the directory dir of the disk of the life. Each error
// of a State Machine stops the process through h, as the server stops. So
// does a break of the Table / State layer on the disk in one of its own
// goroutines.
type stateMachines struct {
	h    *halt.Halter
	disk vfs.FS
	// dir is the directory of the layers on the disk, or "" for layers in
	// memory.
	dir string
}

// stop stops the process because of the error err of what.
func (sm stateMachines) stop(ctx context.Context, what string, err error) error {
	return sm.h.Stop(ctx, fmt.Errorf("%s: %w", what, err))
}

// onBroken stops the process because the Table / State layer broke with err.
// The goroutine of the layer that found the failure calls it, and it has no
// caller that could get the error of the stop.
func (sm stateMachines) onBroken(err error) {
	_ = sm.h.Stop(context.Background(), err)
}

// open opens a State Machine with the empty state.
func (sm stateMachines) open(ctx context.Context) (*check.Machine, error) {
	open := check.NewMachine
	if sm.dir != "" {
		open = func() (*check.Machine, error) {
			return check.OpenMachine(sm.disk, sm.dir, sm.onBroken)
		}
	}
	m, err := open()
	if err != nil {
		return nil, sm.stop(ctx, "open the state machine", err)
	}
	return m, nil
}

// finish returns the state of m and the content of its layers, and closes
// m. A Machine on the disk closes first, which makes a checkpoint. Then the
// state and the layers are those of a Machine that opens the layers again at
// that checkpoint, as a restart does, so that the layers are read back from
// the disk.
func (sm stateMachines) finish(ctx context.Context, m *check.Machine) (check.State, history.Model, error) {
	if sm.dir != "" {
		lsn := m.AppliedLSN()
		if err := m.Close(); err != nil {
			return check.State{}, history.Model{}, sm.stop(ctx, "close the state machine", err)
		}
		var err error
		if m, err = check.OpenMachine(sm.disk, sm.dir, sm.onBroken); err != nil {
			return check.State{}, history.Model{}, sm.stop(ctx, fmt.Sprintf("open the state machine again at LSN %d", lsn), err)
		}
	}
	state, err := check.StateOf(m.Machine)
	if err != nil {
		return check.State{}, history.Model{}, errors.Join(sm.stop(ctx, "read the state of the state machine", err), m.Close())
	}
	layers, err := m.Model()
	if err != nil {
		return check.State{}, history.Model{}, errors.Join(sm.stop(ctx, "read the layers of the state machine", err), m.Close())
	}
	if err := m.Close(); err != nil {
		return check.State{}, history.Model{}, sm.stop(ctx, "close the state machine", err)
	}
	return state, layers, nil
}

// lifeLoad returns the load of a life with Load: the entries of its script,
// as the operations of one worker, or the load of the seed.
func lifeLoad(spec childSpec) (load, error) {
	if spec.Script == nil {
		return newLoad(spec.Seed), nil
	}
	ops := make([]plannedOp, len(spec.Script))
	for i, data := range spec.Script {
		e, err := logentry.DecodeEntry(0, data)
		if err != nil {
			return load{}, fmt.Errorf("entry %d of the script: %w", i, err)
		}
		ops[i] = plannedOp{mutations: e.Mutations}
	}
	return load{workers: [][]plannedOp{ops}}, nil
}

// errCut is why the outcome of the entry of a life with TornTail is unknown.
var errCut = errors.New("the harness cuts the write of the entry in the middle, as a crash during the write does")

// loadLife runs the load of the life on l (lifeLoad), and records the
// history in rec. After the load, it waits until every entry that got an LSN
// is committed, and the State Machine of the life applied it. Then it
// appends the foreign entries and the entry of a torn tail.
func loadLife(ctx context.Context, spec childSpec, l journal.Log, machines stateMachines, rec *recorder) (_ *lifeRecord, err error) {
	plan, err := lifeLoad(spec)
	if err != nil {
		return nil, err
	}
	lm, err := machines.open(ctx)
	if err != nil {
		return nil, err
	}
	finished := false
	defer func() {
		if finished {
			return
		}
		if cerr := lm.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close the state machine of the life: %w", cerr))
		}
	}()
	live := &liveMachine{m: lm.Machine, every: spec.Checkpoint, hold: true}
	liveRun := journaltest.Start(ctx, l, live)
	ld := newLeader(l, newSeedClock(spec.Seed), rec)
	if err := runWorkers(ctx, ld, plan); err != nil {
		if serr := stopRun(liveRun); serr != nil {
			err = errors.Join(err, fmt.Errorf("the state machine of the life stopped: %w", serr))
		}
		return nil, err
	}
	var last logentry.LSN
	for _, ev := range rec.history() {
		if end, ok := ev.Kind.(history.EndEntryEvent); ok {
			if lsn, hasLSN := end.LSN.Get(); hasLSN {
				last = max(last, lsn)
			}
		}
	}
	if ticket := ld.lastTicket(); !ticket.IsZero() {
		if err := l.WaitCommitted(ctx, ticket); err != nil {
			return nil, errors.Join(err, stopRun(liveRun))
		}
	}
	if err := liveRun.WaitApplied(ctx, last); err != nil {
		return nil, errors.Join(fmt.Errorf("the state machine of the life did not apply the entries up to LSN %d: %w", last, err), stopRun(liveRun))
	}
	if err := stopRun(liveRun); err != nil {
		return nil, fmt.Errorf("the state machine of the life stopped: %w", err)
	}
	views, err := live.readViews()
	if err != nil {
		return nil, machines.stop(ctx, "read the views of the state", err)
	}
	finished = true
	state, layers, err := machines.finish(ctx, lm)
	if err != nil {
		return nil, err
	}
	out := &lifeRecord{Live: &state, Layers: &layers, Views: views}

	for i, data := range spec.Foreign {
		res, err := l.Append(ctx, data)
		if err == nil {
			switch v := res.(type) {
			case logentry.Accepted:
				err = l.WaitCommitted(ctx, v.Ticket)
			case logentry.Full:
				err = fmt.Errorf("append foreign entry %d: journal gate is full", i)
			default:
				err = fmt.Errorf("append foreign entry %d: unexpected result %T", i, res)
			}
		}
		if err != nil {
			return nil, fmt.Errorf("append foreign entry %d: %w", i, err)
		}
	}
	if spec.TornTail {
		cut, err := tornTail(ctx, spec.Data, ld, len(plan.workers))
		if err != nil {
			return nil, err
		}
		out.Cut = cut
	}
	return out, nil
}

// tornTail appends one more entry through ld, as worker w, and waits for its
// commit. It returns the place in the middle of the write of the entry: the
// one file of the data directory dir that the entry made longer, at the
// middle of the bytes that the entry added.
func tornTail(ctx context.Context, dir string, ld *leader, w int) (*tailCut, error) {
	before, err := fileSizes(dir)
	if err != nil {
		return nil, err
	}
	mutations := []logentry.Mutation{logentry.TablePut{Key: []byte("torn"), Value: []byte("the entry of the torn tail")}}
	op, ticket, appendErr, err := ld.appendEntry(ctx, w, mutations)
	switch {
	case err != nil:
		return nil, err
	case appendErr != nil:
		return nil, fmt.Errorf("append the entry of the torn tail: %w", appendErr)
	}
	if err := ld.log.WaitCommitted(ctx, ticket); err != nil {
		return nil, fmt.Errorf("wait for the commit of the entry of the torn tail: %w", err)
	}
	ld.history.end(op, w, history.Unknown, ticket.LSN(), errCut)
	after, err := fileSizes(dir)
	if err != nil {
		return nil, err
	}
	var cuts []tailCut
	for name, size := range after {
		if old := before[name]; size > old {
			cuts = append(cuts, tailCut{Name: name, Size: old + (size-old)/2})
		}
	}
	if len(cuts) != 1 {
		return nil, fmt.Errorf("the entry of the torn tail made %d files of the data directory longer, want 1: %v", len(cuts), cuts)
	}
	return &cuts[0], nil
}

// fileSizes returns the size of each file in the directory dir.
func fileSizes(dir string) (map[string]int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("list the data directory: %w", err)
	}
	sizes := map[string]int64{}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, err := os.Stat(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, fmt.Errorf("read the size of a file of the data directory: %w", err)
		}
		sizes[e.Name()] = info.Size()
	}
	return sizes, nil
}

// readLife reads back every committed entry of l, and applies the entries to
// a new State Machine in memory: the replay from the empty state. A life
// whose State Machine keeps its layers on the disk then starts it, as a
// server does when it starts: the State Machine opens its layers at their
// last checkpoint, and l passes it the entries after the checkpoint. A
// refused entry stops the process, because the Run of l then fails.
func readLife(ctx context.Context, l journal.Log, machines stateMachines) (*lifeRecord, error) {
	r, state, layers, err := replayLife(ctx, l, stateMachines{h: machines.h})
	if err != nil {
		return nil, err
	}
	out := &lifeRecord{Commits: r.commits, Replay: &check.Replay{Path: check.PathEmpty, State: state}, Layers: &layers}
	if machines.dir == "" {
		return out, nil
	}
	r, state, layers, err = replayLife(ctx, l, machines)
	if err != nil {
		return nil, err
	}
	out.Checkpoint = &check.Replay{Path: check.PathCheckpoint, From: r.from, State: state}
	out.CheckpointLayers = &layers
	out.Opened = r.opened
	return out, nil
}

// replayLife opens a State Machine of machines, runs l on it up to the last
// committed entry, and returns what it applied, its state, and its layers,
// as finish returns them.
func replayLife(ctx context.Context, l journal.Log, machines stateMachines) (_ *restart, _ check.State, _ history.Model, err error) {
	m, err := machines.open(ctx)
	if err != nil {
		return nil, check.State{}, history.Model{}, err
	}
	finished := false
	defer func() {
		if finished {
			return
		}
		if cerr := m.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close the state machine of the life: %w", cerr))
		}
	}()
	r := &restart{m: m.Machine, from: m.AppliedLSN()}
	if machines.dir != "" {
		opened, err := check.ReadOpened(m.Tables, m.Streams)
		if err != nil {
			return nil, check.State{}, history.Model{}, machines.stop(ctx, "read the table / state layer that the start opened", err)
		}
		r.opened = &opened
	}
	target := l.CommittedLSN()
	if m.AppliedLSN() < target {
		run := journaltest.Start(ctx, l, r)
		werr := run.WaitApplied(ctx, target)
		if err := stopRun(run); err != nil {
			return nil, check.State{}, history.Model{}, fmt.Errorf("the replay of the data directory stopped: %w", err)
		}
		if werr != nil {
			return nil, check.State{}, history.Model{}, fmt.Errorf("read the committed entries up to LSN %d: %w", target, werr)
		}
	}
	finished = true
	state, layers, err := machines.finish(ctx, m)
	if err != nil {
		return nil, check.State{}, history.Model{}, err
	}
	return r, state, layers, nil
}

// restart is the State Machine of a life that reads back the committed
// entries. It records each entry, and applies it. Unlike a tap, it fails on
// an entry that the Machine refuses.
type restart struct {
	journaltest.NoSnapshots

	m *statemachine.Machine
	// from is the LSN of the state of the Machine when it opened, and
	// opened is the Table / State layer that it opened from the disk, or
	// nil for layers in memory.
	from   logentry.LSN
	opened *check.TableState
	// The goroutine of Run writes commits. The life reads it after Run
	// returns.
	commits []history.Commit
}

func (r *restart) AppliedLSN() logentry.LSN { return r.m.AppliedLSN() }

func (r *restart) Apply(ticket logentry.Ticket, data []byte) error {
	lsn := ticket.LSN()
	r.commits = append(r.commits, history.Commit{LSN: lsn, Data: append([]byte(nil), data...)})
	return r.m.Apply(lsn, data)
}
