//go:build osmiatest

package harness

import (
	"context"
	"crypto/sha256"
	binenc "encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// A crash point run records a scenario on a disk in memory that records each
// write and each sync (vfs.Recording): the WAL, and a State Machine that keeps
// its layers on the disk and makes checkpoints, under a short load
// (crashRun). Then it rebuilds the disk that a crash leaves at every boundary
// of the recording, starts the WAL and the State Machine on it, and checks
// TX-1 and TX-2 at the unit of an entry: the history at the boundary, the
// committed entries, the state, and the two layers.

// The directories of a crash scenario, on its disk.
const (
	crashWAL   = "wal"
	crashState = "state"
)

// crashSegmentSize is the segment size of the WAL of a crash scenario. It is
// small, so that the scenario starts new segments.
const crashSegmentSize = 512

// crashLogLayer is the name of the Journal of a crash point run.
const crashLogLayer = "wal-recording"

// crashRun is what a crash scenario runs: the load of its workers, and the
// interval of the checkpoints of its State Machine, which makes a
// checkpoint after each entry whose LSN is a multiple of every.
type crashRun struct {
	load  load
	every int
}

// crashRunOf returns the crash scenario of the seed s: the first operations
// of the first workers of the load of the seed, so that the recording stays
// short, and the interval of the checkpoints of the seed.
func crashRunOf(s Seed) crashRun {
	l := newLoad(s)
	l.workers = l.workers[:min(3, len(l.workers))]
	for w, ops := range l.workers {
		l.workers[w] = ops[:min(6, len(ops))]
	}
	return crashRun{load: l, every: checkpointEvery(s.Rand(StreamFaults))}
}

// scenario is the record of a crash scenario.
type scenario struct {
	disk *vfs.Recording
	// rec holds the history. The mark of each event is the boundary of the
	// recording at which the event happened.
	rec *recorder
}

// recordScenario runs run on a new recording, with the clock of the seed s.
func recordScenario(ctx context.Context, s Seed, run crashRun) (_ *scenario, err error) {
	disk := vfs.NewRecording(vfs.NewMem())
	sc := &scenario{disk: disk, rec: &recorder{mark: func() int { return len(disk.Ops()) }}}
	cl, err := commitlog.Open(disk, crashWAL, commitlog.Options{SegmentSize: crashSegmentSize, Gate: gate.New(gate.Config{})})
	if err != nil {
		return nil, fmt.Errorf("open the CommitLog: %w", err)
	}
	l, err := cl.Shard(node.DefaultShardID)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("open shard %q on the CommitLog: %w", node.DefaultShardID, err), cl.Close())
	}
	defer func() {
		if cerr := l.Close(); cerr != nil && !errors.Is(cerr, journal.ErrClosed) {
			err = errors.Join(err, fmt.Errorf("close the shard log: %w", cerr))
		}
		if cerr := cl.Close(); cerr != nil && !errors.Is(cerr, journal.ErrClosed) {
			err = errors.Join(err, fmt.Errorf("close the CommitLog: %w", cerr))
		}
	}()
	m, err := check.OpenMachine(disk, crashState, nil)
	if err != nil {
		return nil, fmt.Errorf("open the state machine: %w", err)
	}
	live := &liveMachine{m: m.Machine, every: run.every}
	liveRun := journaltest.Start(ctx, l, live)
	ld := newLeader(l, newSeedClock(s), sc.rec)
	werr := runWorkers(ctx, ld, run.load)
	var last logentry.LSN
	for _, ev := range sc.rec.history() {
		if end, ok := ev.Kind.(history.EndEntryEvent); ok {
			if lsn, hasLSN := end.LSN.Get(); hasLSN {
				last = max(last, lsn)
			}
		}
	}
	if ticket := ld.lastTicket(); werr == nil && !ticket.IsZero() {
		werr = l.WaitCommitted(ctx, ticket)
	}
	if werr == nil {
		werr = liveRun.WaitApplied(ctx, last)
	}
	werr = errors.Join(werr, stopRun(liveRun), m.Close())
	if werr != nil {
		return nil, werr
	}
	return sc, nil
}

// prefix returns the events whose marks are at most m. They are the first
// events of the history, because the marks do not go down.
func (r *recorder) prefix(m int) []history.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for n < len(r.marks) && r.marks[n] <= m {
		n++
	}
	return append([]history.Event(nil), r.events[:n]...)
}

// spaceWindowsPrefix reconstructs the disk-space transition windows visible at
// VFS recording boundary b, keeping only marks whose recorded boundary is <= b,
// and returns a collision-free SHA-256 identity digest for crash memoization.
func (r *recorder) spaceWindowsPrefix(b int) ([]history.DiskSpaceWindow, [32]byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []history.DiskSpaceWindow
	h := sha256.New()
	var buf [8]byte
	writeU64 := func(v uint64) {
		binenc.LittleEndian.PutUint64(buf[:], v)
		h.Write(buf[:])
	}
	writeMark := func(tag byte, m opt.Val[history.DiskSpaceMark]) {
		v, ok := m.Get()
		if !ok {
			h.Write([]byte{tag, 0})
			return
		}
		h.Write([]byte{tag, 1})
		writeU64(uint64(v.At))
		writeU64(uint64(v.ServerTime.UnixNano()))
		writeU64(v.SpaceGen)
		writeU64(uint64(v.StopBytes))
		writeU64(uint64(v.AvailBytes))
	}
	for _, rw := range r.spaceWindows {
		w, bm := rw.window, rw.marks
		setB, hasSet := bm.Set.Get()
		if !hasSet || b < setB {
			continue
		}
		pw := history.DiskSpaceWindow{Life: w.Life, SetMark: w.SetMark}
		if ackB, ok := bm.Ack.Get(); ok && b >= ackB {
			pw.AckMark = w.AckMark
		}
		if clrB, ok := bm.Clear.Get(); ok && b >= clrB {
			pw.ClearMark = w.ClearMark
		}
		if clrAckB, ok := bm.ClearAck.Get(); ok && b >= clrAckB {
			pw.ClearAckMark = w.ClearAckMark
		}
		out = append(out, pw)
		writeU64(uint64(pw.Life))
		writeMark('s', pw.SetMark)
		writeMark('a', pw.AckMark)
		writeMark('c', pw.ClearMark)
		writeMark('k', pw.ClearAckMark)
	}
	var sig [32]byte
	h.Sum(sig[:0])
	return out, sig
}

// crashFate is what a crash keeps of the operations that were not durable.
type crashFate struct {
	name  string
	crash func() vfs.Crash
}

// fateAt returns the fate of the crash at the boundary b of the scenario of
// the seed s.
func fateAt(s Seed, b int) crashFate {
	r := rand.New(rand.NewPCG(uint64(s), uint64(b)))
	switch r.IntN(4) {
	case 0:
		return crashFate{"lose what is not durable", func() vfs.Crash { return vfs.LoseUnsynced }}
	case 1:
		return crashFate{"keep what is not durable", func() vfs.Crash { return vfs.KeepUnsynced }}
	case 2:
		return crashFate{"keep each write in half, and lose the names", func() vfs.Crash { return tearHalf }}
	}
	seed := r.Uint64()
	return crashFate{fmt.Sprintf("keep, lose, or tear at random with the seed %d", seed), func() vfs.Crash {
		return randomFate(rand.New(rand.NewPCG(seed, 0)))
	}}
}

// tearHalf keeps the first half of each write that is not durable, and loses
// the other operations.
func tearHalf(_ int, op vfs.Op) vfs.Fate {
	if op.Kind == vfs.OpWrite && len(op.Data) > 1 {
		return vfs.Fate{Keep: true, Torn: len(op.Data) / 2}
	}
	return vfs.Fate{}
}

// randomFate keeps, loses, or tears each operation at random. It keeps or
// loses each change of a name on its own, also in the directory of the Table
// / State layer: no layer relies on a file system that keeps the changes of
// the names in their order.
func randomFate(r *rand.Rand) vfs.Crash {
	return func(_ int, op vfs.Op) vfs.Fate {
		f := vfs.Fate{Keep: r.IntN(2) == 0}
		if op.Kind == vfs.OpWrite && f.Keep && len(op.Data) > 1 && r.IntN(2) == 0 {
			f.Torn = 1 + r.IntN(len(op.Data)-1)
		}
		return f
	}
}

// runCrashPoints records the crash scenario of the seed s, and checks a
// crash at each boundary of its recording, parallel at a time. It returns
// the record of the run, and the number of crash points. A run that finds a
// violation is kept in its directory under root.
func runCrashPoints(ctx context.Context, root string, s Seed, parallel int) (*Result, int, error) {
	return runCrashPointsOf(ctx, root, s, parallel, crashRunOf(s))
}

// runCrashPointsOf is runCrashPoints with the scenario run in place of the
// scenario of the seed. The seed gives the clock and the fate of each crash.
func runCrashPointsOf(ctx context.Context, root string, s Seed, parallel int, run crashRun) (*Result, int, error) {
	sc, err := recordScenario(ctx, s, run)
	if err != nil {
		return nil, 0, fmt.Errorf("record the crash scenario: %w", err)
	}
	ops := sc.disk.Ops()
	points := len(ops) + 1
	type outcome struct {
		vs     []history.Violation
		scenes check.Scenes
	}
	outs := make([]outcome, points)
	prog := newProgress(ctx, points, fmt.Sprintf("crash points of the recording of the seed %s in the test binary", s))
	err = testworkers.EachOn(parallel, points, func(b int) error {
		fate := fateAt(s, b)
		vs, scenes, err := checkCrash(ctx, sc, b, fate)
		where := fmt.Sprintf("crash at boundary %d of %d, after %s, with the fate %q", b, len(ops), opBefore(ops, b), fate.name)
		if err != nil {
			return fmt.Errorf("%s: %w", where, err)
		}
		prog.step()
		for i := range vs {
			vs[i].Message = where + ": " + vs[i].Message
		}
		outs[b] = outcome{vs, scenes}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}

	res := &Result{Seed: s, LogLayer: crashLogLayer, History: sc.rec.history(), Scenes: check.Scenes{}}
	for _, o := range outs {
		res.Violations = append(res.Violations, o.vs...)
		res.Scenes.Add(o.scenes)
	}
	if len(res.Violations) == 0 {
		return res, points, nil
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, 0, fmt.Errorf("make the directory of the runs: %w", err)
	}
	dir, err := os.MkdirTemp(root, fmt.Sprintf("%s-seed-%s-", crashLogLayer, s))
	if err != nil {
		return nil, 0, fmt.Errorf("make the directory of the run: %w", err)
	}
	res.Kept = dir
	if err := res.Keep(dir); err != nil {
		return nil, 0, fmt.Errorf("keep the crash points of the seed %s in %s: %w", s, dir, err)
	}
	return res, points, nil
}

// opBefore describes the operation before the boundary b.
func opBefore(ops []vfs.Op, b int) string {
	if b == 0 {
		return "no operation"
	}
	return ops[b-1].String()
}

// checkCrash rebuilds the disk that a crash at the boundary b of the scenario
// leaves, with the fate f, starts the WAL and the State Machine on it, and
// checks them. It returns the violations and the scenes. It returns an error
// only when it cannot check the crash, which is a defect in the harness.
func checkCrash(ctx context.Context, sc *scenario, b int, f crashFate) (_ []history.Violation, _ check.Scenes, err error) {
	crashed, err := sc.disk.Crash(b, f.crash())
	if err != nil {
		return nil, nil, err
	}
	// The start runs on a recording of the disk after the crash, so that
	// the harness sees the cut of a torn tail.
	disk := vfs.NewRecording(crashed)
	windows, _ := sc.rec.spaceWindowsPrefix(b)
	stopped := func(format string, args ...any) ([]history.Violation, check.Scenes, error) {
		return check.CheckStop(check.Stop{Stopped: true, Cause: fmt.Sprintf(format, args...)}, windows), check.Scenes{}, nil
	}
	cl, err := commitlog.Open(disk, crashWAL, commitlog.Options{SegmentSize: crashSegmentSize, Gate: gate.New(gate.Config{})})
	if err != nil {
		return stopped("the CommitLog did not open after the crash: %v", err)
	}
	l, err := cl.Shard(node.DefaultShardID)
	if err != nil {
		_ = cl.Close()
		return stopped("the shard log did not open after the crash: %v", err)
	}
	defer func() {
		if cerr := l.Close(); cerr != nil && !errors.Is(cerr, journal.ErrClosed) {
			err = errors.Join(err, fmt.Errorf("close the shard log: %w", cerr))
		}
		if cerr := cl.Close(); cerr != nil && !errors.Is(cerr, journal.ErrClosed) {
			err = errors.Join(err, fmt.Errorf("close the CommitLog: %w", cerr))
		}
	}()
	scenes := check.Scenes{}
	for _, op := range disk.Ops() {
		if op.Kind == vfs.OpTruncate && strings.HasSuffix(op.Path, ".wal") {
			scenes[check.SceneTornTailCut]++
		}
	}
	c := &collector{}
	if err := runUntil(ctx, l, c); err != nil {
		return stopped("the WAL did not pass its committed entries after the crash: %v", err)
	}
	m, err := check.OpenMachine(disk, crashState, nil)
	if err != nil {
		return stopped("the state machine did not open after the crash: %v", err)
	}
	// The State Machine applies only committed entries, so a state past the
	// end of the WAL holds entries that the WAL lost, and a start refuses it
	// with data_corrupted, as a server does.
	if state, committed := m.AppliedLSN(), l.CommittedLSN(); state > committed {
		if cerr := m.Close(); cerr != nil {
			return stopped("the state machine did not close after the crash: %v", cerr)
		}
		return stopped("the state holds the entries up to LSN %d after the crash, past the end of the WAL at LSN %d, and the start stops with data_corrupted", state, committed)
	}
	opened, err := check.ReadOpened(m.Tables, m.Streams)
	if err != nil {
		return stopped("the table / state layer could not be read after the crash: %v", errors.Join(err, m.Close()))
	}
	r := &restart{m: m.Machine}
	rerr := error(nil)
	if m.AppliedLSN() < l.CommittedLSN() {
		rerr = runUntil(ctx, l, r)
	}
	state, serr := check.StateOf(m.Machine)
	layers, lerr := m.Model()
	if err := errors.Join(serr, lerr, m.Close()); err != nil {
		return stopped("the state machine failed after the crash: %v", err)
	}
	if rerr != nil {
		return stopped("the state machine did not apply the committed entries after the crash: %v", rerr)
	}
	h := sc.rec.prefix(b)
	ops, err := history.Ops(h)
	if err != nil {
		return nil, nil, fmt.Errorf("read the history: %w", err)
	}
	vs, err := check.CheckHistory(ops, c.commits, state)
	if err != nil {
		return nil, nil, fmt.Errorf("check the history: %w", err)
	}
	vs = append(vs, history.CheckModel(c.commits, state.LSN, layers)...)
	vs = append(vs, check.CheckOpened(c.commits, opened)...)
	vs = append(vs, check.CheckLeaderTime(c.commits)...)
	scenes.Add(check.CountScenes(h, c.commits))
	return vs, scenes, nil
}

// collector is a State Machine that records each committed entry, and keeps
// no state.
type collector struct {
	journaltest.NoSnapshots

	// The goroutine of Run writes these fields. The run reads them after Run
	// returns.
	applied logentry.LSN
	commits []history.Commit
}

func (c *collector) AppliedLSN() logentry.LSN { return c.applied }

func (c *collector) Apply(ticket logentry.Ticket, data []byte) error {
	lsn := ticket.LSN()
	c.commits = append(c.commits, history.Commit{LSN: lsn, Data: append([]byte(nil), data...)})
	c.applied = lsn
	return nil
}

// runUntil runs l on sm until sm has the entries up to the last committed
// entry of l. It returns an error when Run stops before it.
func runUntil(ctx context.Context, l journal.Log, sm journal.StateMachine) error {
	target := l.CommittedLSN()
	if sm.AppliedLSN() >= target {
		return nil
	}
	r := journaltest.Start(ctx, l, sm)
	werr := r.WaitApplied(ctx, target)
	if err := stopRun(r); err != nil {
		return err
	}
	if werr != nil {
		return fmt.Errorf("read the committed entries up to LSN %d: %w", target, werr)
	}
	return nil
}
