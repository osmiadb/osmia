//go:build osmiatest

package harness

import (
	"context"
	"crypto/sha256"
	binenc "encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// A crash point run on a server records a fixed scenario of batches on a
// server process whose data directory is on a disk in memory that records
// each write and each sync (vfs.Recording): the setup and the first batches
// of the first workers of the load of the seed, with the small thresholds,
// so that the server makes checkpoints, and a stop with SIGTERM. The mark of
// each event of the history is the number of the operations of the
// recording when the harness recorded the event.
//
// Then the harness rebuilds the disk that a crash leaves at every boundary
// of the recording, and starts the WAL and the State Machine on it, as the
// server does when it starts. It checks the stop, the history at the
// boundary against the committed entries (TX-1, TX-2, TX-4, and the writes
// of each batch), the replay of the committed entries from the empty state
// against the state that the start built, the committed state (TX-5), the
// keys that the committed entries removed in that state, and the leader
// times.

// crashServerLogLayer is the name of the Journal of a crash point run on a
// server.
const crashServerLogLayer = "server-recording"

// crashDataDir is the data directory of a crash scenario on a server, on its
// disk in memory.
const crashDataDir = "/data"

// crashTxLoad returns the load of a crash scenario on a server: the setup,
// and the first requests of the first workers of the load of the seed, so
// that the recording stays short.
func crashTxLoad(s Seed) txLoad {
	l := newTxLoad(s)
	l.workers = l.workers[:min(2, len(l.workers))]
	for w := range l.workers {
		l.workers[w].ops = l.workers[w].ops[:min(8, len(l.workers[w].ops))]
	}
	return l
}

// recordingDisk returns a disk in memory that records each write and each
// sync, for a server process. The function that it returns writes the
// recording to the file at path. When marks is not "", the process answers
// on the Unix socket at that path, as serverSpec says.
func recordingDisk(path, marks string) (vfs.FS, func() error, error) {
	rec := vfs.NewRecording(vfs.NewMem())
	if marks != "" {
		ln, err := net.Listen("unix", marks)
		if err != nil {
			return nil, nil, fmt.Errorf("listen on the socket of the marks: %w", err)
		}
		//testcheck:allow the server process tells the marks to the harness while the server runs
		go serveMarks(ln, rec)
	}
	finish := func() error {
		b, err := rec.MarshalJSON()
		if err != nil {
			return fmt.Errorf("encode the recording of the disk: %w", err)
		}
		if err := os.WriteFile(path, b, 0o644); err != nil {
			return fmt.Errorf("write the recording of the disk: %w", err)
		}
		return nil
	}
	return rec, finish, nil
}

// serveMarks takes one connection on ln, and answers each byte on it with
// the number of the operations of rec so far, until the connection ends. A
// failure ends the connection, and the harness, which waits for the answer,
// gets the error of its read: the process has no caller for it.
func serveMarks(ln net.Listener, rec *vfs.Recording) {
	conn, err := ln.Accept()
	if err = errors.Join(err, ln.Close()); err != nil {
		if conn != nil {
			err = errors.Join(err, conn.Close())
		}
		failChild(fmt.Errorf("take the connection of the marks: %w", err))
	}
	var b [8]byte
	for {
		if _, err := io.ReadFull(conn, b[:1]); err != nil {
			// The harness closed the connection.
			if cerr := conn.Close(); cerr != nil {
				failChild(fmt.Errorf("close the connection of the marks: %w", cerr))
			}
			return
		}
		binenc.LittleEndian.PutUint64(b[:], uint64(len(rec.Ops())))
		if _, err := conn.Write(b[:]); err != nil {
			failChild(fmt.Errorf("answer the harness with a mark: %w", err))
		}
	}
}

// marks reads the marks of a server process through its socket. Its
// method mark runs with the mutex of the recorder held.
type marks struct {
	conn net.Conn
	// last is the last mark, and err the first error of a read.
	last int
	err  error
}

func (m *marks) mark() int {
	if m.err != nil {
		return m.last
	}
	var b [8]byte
	if _, err := m.conn.Write(b[:1]); err != nil {
		m.err = fmt.Errorf("ask the server process for a mark: %w", err)
		return m.last
	}
	if _, err := io.ReadFull(m.conn, b[:]); err != nil {
		m.err = fmt.Errorf("read a mark of the server process: %w", err)
		return m.last
	}
	m.last = int(binenc.LittleEndian.Uint64(b[:]))
	return m.last
}

// serverScenario is the record of a crash scenario on a server.
type serverScenario struct {
	disk *vfs.Recording
	// rec holds the history, with the marks.
	rec *recorder
	// commits are the epoch-grouped global committed entries of the scenario.
	commits           []Commit
	commitsByShard    map[string][]Commit
	frames            []commitlog.FrameEntry
	shardIDs          []string
	replaysByShard    map[string][]Replay
	leaderTimeByShard map[string][][]Violation

	histMu    sync.Mutex
	histCache map[histMemoKey]*histMemoEntry

	stateMu    sync.Mutex
	stateCache map[crashLSNs]*stateMemoEntry

	shardMu      sync.Mutex
	shardCache   map[shardCrashKey]*shardCrashEntry
	noShardCache bool
}

const serverShardCount = 10

type crashLSNs [serverShardCount]logentry.LSN

type shardCrashKey struct {
	shardIdx   int
	dirExists  bool
	dirHash    [32]byte
	firstLSN   logentry.LSN
	frameCount int
	committed  logentry.LSN
}

type shardCrashResult struct {
	stoppedVs []Violation
	vs        []Violation
	state     State
	layers    Model
	replayOK  bool
}

type shardCrashEntry struct {
	once sync.Once
	res  shardCrashResult
}

type shardWALSummary struct {
	firstLSN logentry.LSN
	lastLSN  logentry.LSN
	count    int
	ok       bool
}

type histMemoKey struct {
	histLen int
	lsns    crashLSNs
}

type histMemoEntry struct {
	once   sync.Once
	vs     []Violation
	scenes Scenes
	err    error
}

type stateMemoEntry struct {
	once sync.Once
	vs   []Violation
}

// serverCrashRun configures a crash point run on a server.
type serverCrashRun struct {
	seed            Seed
	parallel        int
	smallThresholds bool
	defects         []string
}

// recordServerScenario runs the crash scenario on a server of the seed s in
// the directory dir with the small thresholds. Each server process turns on
// the defects. It returns the scenario, or the violations of the stop of a
// server that did not run the scenario to its end.
func recordServerScenario(ctx context.Context, dir string, s Seed, defects []string) (*serverScenario, []Violation, error) {
	return recordServerScenarioWith(ctx, dir, s, true, defects)
}

// recordServerScenarioWith runs the crash scenario on a server of the seed s
// in the directory dir. smallThresholds sets whether the server uses the small
// thresholds of the test-only build. Each server process turns on the defects
// after setup.
func recordServerScenarioWith(ctx context.Context, dir string, s Seed, smallThresholds bool, defects []string) (_ *serverScenario, _ []Violation, err error) {
	sockets, err := socketDir()
	if err != nil {
		return nil, nil, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(sockets)) }()
	keep := filepath.Join(dir, removedWALDir)
	if err := os.Mkdir(keep, 0o755); err != nil {
		return nil, nil, fmt.Errorf("make the directory of the removed WAL segments: %w", err)
	}
	recording := filepath.Join(dir, "recording.json")
	spec := serverSpec{
		Args: serverArgs(crashDataDir), KeepWAL: keep, SmallThresholds: smallThresholds,
		Record: recording, Marks: filepath.Join(sockets, "marks.sock"),
	}
	var ctl *controlSocket
	if len(defects) > 0 {
		ctl, err = listenControl()
		if err != nil {
			return nil, nil, err
		}
		defer func() { err = errors.Join(err, ctl.close()) }()
	}
	p, err := startServer(ctx, dir, "life-0.spec.json", spec, ctl)
	if err != nil {
		return nil, nil, err
	}
	sc := &serverScenario{rec: &recorder{}}
	var loadErr error
	if p.addr != "" {
		var afterSetup func() error
		if len(defects) > 0 {
			afterSetup = func() error {
				for _, d := range defects {
					if _, derr := p.control.do(controlRequest{Op: "defect", Name: d, On: true}); derr != nil {
						return derr
					}
				}
				return nil
			}
		}
		loadErr = recordServerLoad(ctx, p.addr, spec.Marks, s, sc.rec, afterSetup)
	}
	stop, _, err := endServer(p, dir, 0, syscall.SIGTERM)
	if err = errors.Join(loadErr, err); err != nil {
		return nil, nil, err
	}
	if vs := CheckStop(stop); len(vs) > 0 {
		return nil, vs, nil
	}
	data, err := os.ReadFile(recording)
	if err != nil {
		return nil, nil, fmt.Errorf("read the recording of the disk of the server: %w", err)
	}
	sc.disk = &vfs.Recording{}
	if err := sc.disk.UnmarshalJSON(data); err != nil {
		return nil, nil, fmt.Errorf("decode the recording of the disk of the server: %w", err)
	}
	final, err := sc.disk.Crash(len(sc.disk.Ops()), vfs.KeepUnsynced)
	if err != nil {
		return nil, nil, fmt.Errorf("rebuild the disk of the server at its end: %w", err)
	}
	commits, byShard, frames, err := readAllCommits(ctx, final, keep)
	if err != nil {
		return nil, nil, err
	}
	sc.commits, sc.commitsByShard, sc.frames = commits, byShard, frames
	sc.shardIDs = node.AllShardIDs()
	if len(sc.shardIDs) != serverShardCount {
		return nil, nil, fmt.Errorf("unexpected shard count %d, want %d", len(sc.shardIDs), serverShardCount)
	}
	sc.replaysByShard = make(map[string][]Replay, len(sc.shardIDs))
	sc.leaderTimeByShard = make(map[string][][]Violation, len(sc.shardIDs))
	sc.histCache = make(map[histMemoKey]*histMemoEntry)
	sc.stateCache = make(map[crashLSNs]*stateMemoEntry)
	sc.shardCache = make(map[shardCrashKey]*shardCrashEntry)
	for _, sid := range sc.shardIDs {
		shardCommits := sc.commitsByShard[sid]
		replays, rerr := precomputeReplays(ctx, shardCommits)
		if rerr != nil {
			return nil, nil, fmt.Errorf("precompute replays for shard %q: %w", sid, rerr)
		}
		sc.replaysByShard[sid] = replays
		lt := make([][]Violation, len(shardCommits)+1)
		for k := range len(shardCommits) + 1 {
			lt[k] = CheckLeaderTime(shardCommits[:k])
		}
		sc.leaderTimeByShard[sid] = lt
	}
	return sc, nil, nil
}

// recordServerLoad runs the load of the crash scenario of the seed s on the
// server at addr, and records the history in rec with the marks from the
// socket at the path marksPath.
func recordServerLoad(ctx context.Context, addr, marksPath string, s Seed, rec *recorder, afterSetup func() error) (err error) {
	conn, err := net.Dial("unix", marksPath)
	if err != nil {
		return fmt.Errorf("connect to the socket of the marks: %w", err)
	}
	defer func() { err = errors.Join(err, conn.Close()) }()
	m := &marks{conn: conn}
	rec.mark = m.mark
	plan := crashTxLoad(s)
	driver := len(plan.workers)
	if err := sendAll(ctx, addr, EntryGRPC, 0, driver, plan.setup, rec); err != nil {
		return err
	}
	for _, ev := range rec.history() {
		if ev.Type != typeInvoke && ev.Type != typeStep && ev.Type != string(OK) {
			return fmt.Errorf("the setup of the crash scenario did not succeed: %s", ev.Error)
		}
	}
	if afterSetup != nil {
		if err := afterSetup(); err != nil {
			return err
		}
	}
	err = runTxWorkers(ctx, addr, 0, plan.workers, rec)
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return errors.Join(err, m.err)
}

// readAllCommits reads every committed entry of the WAL of the crash
// scenario, from the first entry: the segments that the WAL removed, which
// are in the directory removed of the disk of the operating system, and the
// segments of the WAL on the disk disk.
func readAllCommits(ctx context.Context, disk vfs.FS, removed string) (_ []Commit, _ map[string][]Commit, _ []commitlog.FrameEntry, err error) {
	copied := vfs.NewMem()
	const into = "/wal"
	if err := copied.Mkdir(into); err != nil {
		return nil, nil, nil, err
	}
	entries, err := os.ReadDir(removed)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("list the removed WAL segments: %w", err)
	}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(removed, e.Name()))
		if err != nil {
			return nil, nil, nil, fmt.Errorf("read the removed WAL segment %s: %w", e.Name(), err)
		}
		if err := writeMem(copied, filepath.Join(into, e.Name()), data); err != nil {
			return nil, nil, nil, err
		}
	}
	walDir := filepath.Join(crashDataDir, serverWALDir)
	names, err := disk.List(walDir)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("list the WAL of the server: %w", err)
	}
	for _, name := range names {
		if !strings.HasSuffix(name, walSuffix) {
			continue
		}
		data, err := vfs.ReadFile(disk, filepath.Join(walDir, name))
		if err != nil {
			return nil, nil, nil, fmt.Errorf("read the WAL segment %s: %w", name, err)
		}
		if err := writeMem(copied, filepath.Join(into, name), data); err != nil {
			return nil, nil, nil, err
		}
	}
	cl, err := commitlog.Open(copied, into, commitlog.Options{})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("open the CommitLog of the crash scenario from its first entry: %w", err)
	}
	defer func() {
		if cerr := cl.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close the copy of the CommitLog: %w", cerr))
		}
	}()
	var frames []commitlog.FrameEntry
	if err := cl.ScanFrames(ctx, func(fes []commitlog.FrameEntry) error {
		frames = append(frames, fes...)
		return nil
	}); err != nil {
		return nil, nil, nil, fmt.Errorf("scan frames of the crash scenario: %w", err)
	}
	shardFrames, err := bucketFramesByShard(frames)
	if err != nil {
		return nil, nil, nil, err
	}
	byShard := make(map[string][]Commit, len(node.AllShardIDs()))
	for _, sid := range node.AllShardIDs() {
		sfs := shardFrames[sid]
		commits := make([]Commit, len(sfs))
		for i, fe := range sfs {
			commits[i] = Commit{LSN: fe.LSN, Data: append([]byte(nil), fe.Data...)}
		}
		byShard[sid] = commits
	}
	globalCommits, _, _, _, err := buildEpochCommits(frames)
	if err != nil {
		return nil, nil, nil, err
	}
	return globalCommits, byShard, frames, nil
}

// writeMem writes a new file with data to the disk in memory m.
func writeMem(m *vfs.Mem, name string, data []byte) error {
	f, err := m.Create(name)
	if err != nil {
		return err
	}
	_, werr := f.WriteAt(data, 0)
	return errors.Join(werr, f.Close())
}

// runServerCrashPoints records the crash scenario on a server of the seed s
// with the small thresholds, and checks a crash at each boundary of its
// recording, parallel at a time. Each server process turns on the defects. It
// returns the record of the run, and the number of crash points. A run that
// finds a violation is kept in its directory under root.
func runServerCrashPoints(ctx context.Context, root string, s Seed, parallel int, defects []string) (*Result, int, error) {
	return runServerCrashPointsWith(ctx, root, serverCrashRun{
		seed:            s,
		parallel:        parallel,
		smallThresholds: true,
		defects:         defects,
	})
}

// runServerCrashPointsWith records and checks a server crash point run with
// the settings in run.
func runServerCrashPointsWith(ctx context.Context, root string, run serverCrashRun) (*Result, int, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, 0, fmt.Errorf("make the directory of the runs: %w", err)
	}
	dir, err := os.MkdirTemp(root, fmt.Sprintf("%s-seed-%s-", crashServerLogLayer, run.seed))
	if err != nil {
		return nil, 0, fmt.Errorf("make the directory of the run: %w", err)
	}
	res := &Result{Seed: run.seed, LogLayer: crashServerLogLayer, Scenes: Scenes{}}
	points, err := checkServerCrashes(ctx, dir, run, res)
	if err != nil {
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return nil, 0, fmt.Errorf("the crash points on a server of the seed %s, kept in %s: %w", run.seed, dir, err)
	}
	if len(res.Violations) == 0 {
		if err := os.RemoveAll(dir); err != nil {
			return nil, 0, fmt.Errorf("remove the directory of the run: %w", err)
		}
		return res, points, nil
	}
	res.Kept = dir
	if err := res.Keep(dir); err != nil {
		return nil, 0, fmt.Errorf("keep the crash points on a server of the seed %s in %s: %w", run.seed, dir, err)
	}
	return res, points, nil
}

// checkServerCrashes records the crash scenario of run in the directory dir,
// checks each crash point, and adds the record to res. It returns the number
// of crash points.
func checkServerCrashes(ctx context.Context, dir string, run serverCrashRun, res *Result) (int, error) {
	sc, stopped, err := recordServerScenarioWith(ctx, dir, run.seed, run.smallThresholds, run.defects)
	if err != nil {
		return 0, fmt.Errorf("record the crash scenario: %w", err)
	}
	if sc == nil {
		res.Violations = append(res.Violations, stopped...)
		return 0, nil
	}
	res.History, res.Commits = sc.rec.history(), sc.commits
	ops := sc.disk.Ops()
	points := len(ops) + 1
	type outcome struct {
		vs     []Violation
		scenes Scenes
	}
	outs := make([]outcome, points)
	err = testworkers.EachOn(run.parallel, points, func(b int) error {
		fate := fateAt(run.seed, b)
		vs, scenes, err := checkServerCrash(ctx, sc, b, fate)
		where := fmt.Sprintf("crash at boundary %d of %d, after %s, with the fate %q", b, len(ops), opBefore(ops, b), fate.name)
		if err != nil {
			return fmt.Errorf("%s: %w", where, err)
		}
		for i := range vs {
			vs[i].Message = where + ": " + vs[i].Message
		}
		outs[b] = outcome{vs, scenes}
		return nil
	})
	if err != nil {
		return 0, err
	}
	for _, o := range outs {
		res.Violations = append(res.Violations, o.vs...)
		res.Scenes.Add(o.scenes)
	}
	return points, nil
}

// checkServerCrash rebuilds the disk that a crash at the boundary b of the
// scenario leaves, with the fate f, starts the WAL and the State Machine on
// it as the server does, and checks them. It returns the violations and the
// scenes. It returns an error only when it cannot check the crash, which is
// a defect in the harness.
func checkServerCrash(ctx context.Context, sc *serverScenario, b int, f crashFate) (_ []Violation, _ Scenes, err error) {
	crashed, err := sc.disk.Crash(b, f.crash())
	if err != nil {
		return nil, nil, err
	}
	// The start runs on a recording of the disk after the crash, so that
	// the harness sees the cut of a torn tail.
	disk := vfs.NewRecording(crashed)
	stopped := func(format string, args ...any) ([]Violation, Scenes, error) {
		return CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf(format, args...)}), Scenes{}, nil
	}
	// A server makes its data directory and shards directory when they do not exist.
	if _, err := disk.Stat(crashDataDir); errors.Is(err, fs.ErrNotExist) {
		if err := disk.Mkdir(crashDataDir); err != nil {
			return stopped("the data directory could not be made after the crash: %v", err)
		}
	}
	shardsRoot := filepath.Join(crashDataDir, serverShardsDir)
	if _, err := disk.Stat(shardsRoot); errors.Is(err, fs.ErrNotExist) {
		if err := disk.Mkdir(shardsRoot); err != nil {
			return stopped("the shards directory could not be made after the crash: %v", err)
		}
	}
	cl, err := commitlog.Open(disk, filepath.Join(crashDataDir, serverWALDir), commitlog.Options{})
	if err != nil {
		return stopped("the CommitLog did not open after the crash: %v", err)
	}
	var closeLogs []journal.Log
	defer func() {
		for _, sl := range closeLogs {
			if cerr := sl.Close(); cerr != nil && !errors.Is(cerr, journal.ErrClosed) {
				err = errors.Join(err, fmt.Errorf("close the shard log: %w", cerr))
			}
		}
		if cerr := cl.Close(); cerr != nil && !errors.Is(cerr, journal.ErrClosed) {
			err = errors.Join(err, fmt.Errorf("close the CommitLog: %w", cerr))
		}
	}()
	scenes := Scenes{}
	for _, op := range disk.Ops() {
		if op.Kind == vfs.OpTruncate && strings.HasSuffix(op.Path, walSuffix) {
			scenes[SceneTornTailCut]++
		}
	}

	var recoveredFrames []commitlog.FrameEntry
	if err := cl.ScanFrames(ctx, func(fes []commitlog.FrameEntry) error {
		recoveredFrames = append(recoveredFrames, fes...)
		return nil
	}); err != nil {
		return stopped("scan CommitLog frames after the crash: %v", err)
	}

	walSummary := make(map[string]shardWALSummary, len(sc.shardIDs))
	for _, sid := range sc.shardIDs {
		walSummary[sid] = shardWALSummary{ok: true}
	}
	// Verify SH-4: every recovered WAL frame entry matches sc.commitsByShard
	// and no recovered shard entry exceeds committed prefix.
	var sh4Vs []Violation
	for _, fe := range recoveredFrames {
		ws := walSummary[fe.ShardID]
		recShard := sc.commitsByShard[fe.ShardID]
		if int(fe.LSN) == 0 || int(fe.LSN) > len(recShard) || string(fe.Data) != string(recShard[fe.LSN-1].Data) {
			sh4Vs = append(sh4Vs, shardViolation("SH-4", "recovered WAL frame entry (%q, LSN %d) does not match committed scenario entry", fe.ShardID, fe.LSN))
			ws.ok = false
		}
		if ws.count == 0 {
			ws.firstLSN = fe.LSN
			ws.lastLSN = fe.LSN
			ws.count = 1
		} else {
			if fe.LSN != ws.lastLSN+1 {
				ws.ok = false
			}
			ws.lastLSN = fe.LSN
			ws.count++
		}
		walSummary[fe.ShardID] = ws
	}

	var vs []Violation
	var lsns crashLSNs
	allReplayOK := true
	committedByShard := make(map[string][]Commit, len(sc.shardIDs))
	liveLayers := make(map[string]Model, len(sc.shardIDs))
	liveStates := make(map[string]State, len(sc.shardIDs))
	for i, sid := range sc.shardIDs {
		sl, serr := cl.Shard(sid)
		if serr != nil {
			return stopped("shard %q log did not open after the crash: %v", sid, serr)
		}
		closeLogs = append(closeLogs, sl)

		committed := sl.CommittedLSN()
		recShard := sc.commitsByShard[sid]
		if int(committed) > len(recShard) {
			return append(vs, Violation{Check: CheckNameHistory, Invariant: "TX-1", Message: fmt.Sprintf("shard %q WAL after the crash has entries up to LSN %d, and the scenario committed %d", sid, committed, len(recShard))}), scenes, nil
		}
		lsns[i] = committed
		prefix := recShard[:committed]

		ws := walSummary[sid]
		var dirExists bool
		var dirHash [32]byte
		digestOK := false
		if !sc.noShardCache && ctx.Err() == nil && ws.ok && (ws.count == 0 || ws.lastLSN == committed) {
			dirExists, dirHash, digestOK = hashShardDir(crashed, node.ShardDir(crashDataDir, sid))
		}
		var res shardCrashResult
		if digestOK {
			key := shardCrashKey{
				shardIdx:   i,
				dirExists:  dirExists,
				dirHash:    dirHash,
				firstLSN:   ws.firstLSN,
				frameCount: ws.count,
				committed:  committed,
			}
			sc.shardMu.Lock()
			if sc.shardCache == nil {
				sc.shardCache = make(map[shardCrashKey]*shardCrashEntry)
			}
			entry, ok := sc.shardCache[key]
			if !ok {
				entry = &shardCrashEntry{}
				sc.shardCache[key] = entry
			}
			sc.shardMu.Unlock()
			entry.once.Do(func() {
				entry.res = sc.recoverShardCrash(ctx, disk, sl, sid, prefix, committed)
			})
			res = entry.res
		} else {
			res = sc.recoverShardCrash(ctx, disk, sl, sid, prefix, committed)
		}
		if len(res.stoppedVs) > 0 {
			return slices.Clone(res.stoppedVs), scenes, nil
		}
		if !res.replayOK {
			allReplayOK = false
		}
		committedByShard[sid] = prefix
		liveLayers[sid] = res.layers
		liveStates[sid] = res.state
		vs = append(vs, res.vs...)
	}

	vs = append(vs, sh4Vs...)

	histVs, histScenes, err := sc.evalHist(b, lsns)
	if err != nil {
		return nil, nil, err
	}
	vs = append(vs, histVs...)
	scenes.Add(histScenes)

	if allReplayOK {
		vs = append(vs, sc.evalState(lsns, committedByShard, liveStates, liveLayers)...)
	} else {
		vs = append(vs, evalShardState(sc.shardIDs, committedByShard, liveStates, liveLayers)...)
	}
	return vs, scenes, nil
}

func (sc *serverScenario) evalHist(b int, lsns crashLSNs) ([]Violation, Scenes, error) {
	h := sc.rec.prefix(b)
	key := histMemoKey{histLen: len(h), lsns: lsns}
	sc.histMu.Lock()
	entry, ok := sc.histCache[key]
	if !ok {
		entry = &histMemoEntry{}
		sc.histCache[key] = entry
	}
	sc.histMu.Unlock()
	entry.once.Do(func() {
		committedByID := make(map[string]logentry.LSN, len(sc.shardIDs))
		for i, sid := range sc.shardIDs {
			committedByID[sid] = lsns[i]
		}
		var survivingFrames []commitlog.FrameEntry
		for _, fe := range sc.frames {
			if fe.LSN <= committedByID[fe.ShardID] {
				survivingFrames = append(survivingFrames, fe)
			}
		}
		globalCommits, shardOf, _, _, err := buildEpochCommits(survivingFrames)
		if err != nil {
			entry.err = err
			return
		}
		ops, err := Ops(h)
		if err != nil {
			entry.err = fmt.Errorf("read the history: %w", err)
			return
		}
		tc, err := checkTransactionsMulti(ops, globalCommits, shardOf)
		if err != nil {
			entry.err = fmt.Errorf("check the history: %w", err)
			return
		}
		var vs []Violation
		vs = append(vs, tc.violations...)
		vs = append(vs, CheckCatalogSync(survivingFrames, ops)...)
		vs = append(vs, CheckOnlineChanges(survivingFrames, ops)...)
		entry.vs = vs
		entry.scenes = CountScenes(h, globalCommits)
	})
	return entry.vs, entry.scenes, entry.err
}

func (sc *serverScenario) evalState(lsns crashLSNs, committedByShard map[string][]Commit, liveStates map[string]State, liveLayers map[string]Model) []Violation {
	sc.stateMu.Lock()
	entry, ok := sc.stateCache[lsns]
	if !ok {
		entry = &stateMemoEntry{}
		sc.stateCache[lsns] = entry
	}
	sc.stateMu.Unlock()
	entry.once.Do(func() {
		entry.vs = evalShardState(sc.shardIDs, committedByShard, liveStates, liveLayers)
	})
	return entry.vs
}

func evalShardState(shardIDs []string, committedByShard map[string][]Commit, liveStates map[string]State, liveLayers map[string]Model) []Violation {
	var vs []Violation
	for _, sid := range shardIDs {
		vs = append(vs, CheckRemovedKeys(committedByShard[sid], liveStates[sid], liveLayers[sid])...)
	}
	if _, found := liveLayers[shardmap.MetaID].Tables[string(keyspace.ShardMapKey())]; found {
		vs = append(vs, CheckShardPlacement(liveLayers, committedByShard)...)
	}
	merged, mergeVs := mergeShardLayers(liveLayers)
	vs = append(vs, mergeVs...)
	vs = append(vs, CheckState(merged)...)
	return vs
}

// precomputeReplays applies commits sequentially to a single State Machine and
// records the Replay state at every prefix length k in 0..len(commits).
func precomputeReplays(ctx context.Context, commits []Commit) (_ []Replay, err error) {
	m, err := newMachine()
	if err != nil {
		return nil, err
	}
	defer func() {
		if cerr := m.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	out := make([]Replay, len(commits)+1)
	st0, err := stateOf(m.Machine)
	if err != nil {
		return nil, err
	}
	out[0] = Replay{Path: PathEmpty, State: st0}
	var applyErr string
	for i, c := range commits {
		if applyErr != "" {
			out[i+1] = out[i]
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if aerr := m.Apply(c.LSN, c.Data); aerr != nil {
			applyErr = aerr.Error()
		}
		st, err := stateOf(m.Machine)
		if err != nil {
			return nil, err
		}
		out[i+1] = Replay{Path: PathEmpty, State: st, Error: applyErr}
	}
	return out, nil
}

// serverRestart is the State Machine of a start of a server after a crash:
// it verifies each WAL entry's bytes against the committed scenario entry and
// applies it onto its durable state.
type serverRestart struct {
	sid    string
	m      *statemachine.Machine
	prefix []Commit
	vs     []Violation
}

func (r *serverRestart) AppliedLSN() logentry.LSN { return r.m.AppliedLSN() }

func (r *serverRestart) Apply(lsn logentry.LSN, data []byte) error {
	if int(lsn) >= 1 && int(lsn) <= len(r.prefix) && string(data) != string(r.prefix[lsn-1].Data) {
		r.vs = append(r.vs, Violation{
			Check:     CheckNameHistory,
			Invariant: "TX-2",
			Message:   fmt.Sprintf("shard %q WAL after the crash has another entry at LSN %d than committed", r.sid, lsn),
		})
	}
	return r.m.Apply(lsn, data)
}

func (sc *serverScenario) recoverShardCrash(ctx context.Context, disk vfs.FS, sl journal.Log, sid string, prefix []Commit, committed logentry.LSN) shardCrashResult {
	stopped := func(format string, args ...any) shardCrashResult {
		return shardCrashResult{stoppedVs: CheckStop(Stop{Stopped: true, Cause: fmt.Sprintf(format, args...)})}
	}
	m, merr := openMachine(disk, node.ShardDir(crashDataDir, sid), nil)
	if merr != nil {
		return stopped("shard %q state machine did not open after the crash: %v", sid, merr)
	}
	// The State Machine applies only committed entries, so a state past the
	// end of the WAL holds entries that the WAL lost, and a start of the
	// server refuses it with data_corrupted, as the harness does here.
	if state := m.StateLSN(); state > committed {
		if cerr := m.Close(); cerr != nil {
			return stopped("shard %q state machine did not close after the crash: %v", sid, cerr)
		}
		return stopped("shard %q holds the entries up to LSN %d after the crash, past the end of its WAL at LSN %d, and the start stops with data_corrupted", sid, state, committed)
	}
	opened, oerr := readOpened(m.tables, m.streams)
	if oerr != nil {
		return stopped("shard %q table / state layer could not be read after the crash: %v", sid, errors.Join(oerr, m.Close()))
	}
	r := &serverRestart{sid: sid, m: m.Machine, prefix: prefix}
	var rerr error
	if m.AppliedLSN() < committed {
		rerr = runUntil(ctx, sl, r)
	}
	state, stErr := stateOf(m.Machine)
	layers, lyErr := m.layers()
	if jerr := errors.Join(stErr, lyErr, m.Close()); jerr != nil {
		return stopped("shard %q state machine failed after the crash: %v", sid, jerr)
	}
	if rerr != nil {
		return stopped("shard %q state machine did not apply committed entries after the crash: %v", sid, rerr)
	}
	var vs []Violation
	vs = append(vs, r.vs...)
	replayVs := CheckReplay(state, []Replay{sc.replaysByShard[sid][committed]})
	replayOK := len(replayVs) == 0
	vs = append(vs, replayVs...)
	vs = append(vs, CheckOpened(prefix, opened)...)
	vs = append(vs, sc.leaderTimeByShard[sid][committed]...)
	return shardCrashResult{
		vs:       vs,
		state:    state,
		layers:   layers,
		replayOK: replayOK,
	}
}

func hashShardDir(fsys *vfs.Mem, root string) (exists bool, digest [32]byte, ok bool) {
	info, err := fsys.Stat(root)
	if errors.Is(err, fs.ErrNotExist) {
		return false, [32]byte{}, true
	}
	if err != nil || !info.IsDir() {
		return false, [32]byte{}, false
	}
	h := sha256.New()
	var lenBuf [8]byte
	var walk func(dir, relPrefix string) bool
	walk = func(dir, relPrefix string) bool {
		names, lerr := fsys.List(dir)
		if lerr != nil {
			return false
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
				return false
			}
			if fi.IsDir() {
				_, _ = io.WriteString(h, "D\x00")
				_, _ = io.WriteString(h, rel)
				_, _ = io.WriteString(h, "\x00")
				if !walk(p, rel) {
					return false
				}
				continue
			}
			data, rerr := vfs.ReadFile(fsys, p)
			if rerr != nil {
				return false
			}
			_, _ = io.WriteString(h, "F\x00")
			_, _ = io.WriteString(h, rel)
			_, _ = io.WriteString(h, "\x00")
			binenc.LittleEndian.PutUint64(lenBuf[:], uint64(len(data)))
			_, _ = h.Write(lenBuf[:])
			_, _ = h.Write(data)
		}
		return true
	}
	if !walk(root, "") {
		return false, [32]byte{}, false
	}
	h.Sum(digest[:0])
	return true, digest, true
}

// runTxWorkers runs the workers of the load against the server at addr, in
// the life life, and waits for them. The workers start together, so that
// their requests overlap.
func runTxWorkers(ctx context.Context, addr string, life int, workers []txWorker, rec *recorder) error {
	errs := make([]error, len(workers))
	begin := make(chan struct{})
	calls := testworkers.Start(len(workers), func(w int) error {
		<-begin
		errs[w] = sendAll(ctx, addr, workers[w].entry, life, w, workers[w].ops, rec)
		return nil
	})
	close(begin)
	return errors.Join(append(errs, calls.Wait())...)
}
