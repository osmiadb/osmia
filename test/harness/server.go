package harness

import (
	"bytes"
	"context"
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/authcheck"
	"github.com/osmiadb/osmia/test/harness/check/diskfullcheck"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/serverexitcodes"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/server/boot"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// A server process is a child process of the test binary that runs the code
// of the server, as the osmia binary does, on the settings that the harness
// gives. The load reaches it only through the public entries, on the address
// of its line of server_started.
//
// The server runs in a child process of the test binary, and not in the
// osmia binary, so that the code of the harness runs in the process of the
// server: it gives the server what server.Deps takes, such as the clock, as
// the lives of the runs in child processes give the WAL the disk of the
// harness.

// serverEnv names the environment variable that makes a test binary run the
// server as a child process. Its value is the path of the file of the
// serverSpec.
const serverEnv = "OSMIA_HARNESS_SERVER"

// databaseHistorySpec encodes an ids.DatabaseHistory override in serverSpec.
type databaseHistorySpec struct {
	DatabaseID    ids.DatabaseID    `json:"database_id"`
	HistoryNumber ids.HistoryNumber `json:"history_number"`
	HistoryID     ids.HistoryID     `json:"history_id"`
}

// serverSpec is what a server process runs. The parent writes it to a file.
type serverSpec struct {
	// Args are the settings of the server, as the command line of osmia
	// gives them.
	Args []string `json:"args"`
	// KeepWAL is the directory to which the disk of the server moves each
	// segment that the WAL of the data directory removes. "" keeps none.
	KeepWAL string `json:"keep_wal,omitempty"`
	// SmallThresholds turns on the small thresholds of the test-only build,
	// and the small cutoff of the scan of a page. The release build has
	// none.
	SmallThresholds bool `json:"small_thresholds,omitempty"`
	// WatchHistoryBudget, when positive, overrides CommitHistory's default
	// byte budget inside the child server process via testport.
	WatchHistoryBudget int64 `json:"watch_history_budget,omitzero"`
	// HistoryWindow, when positive, overrides CommitHistory's retention window
	// and sets Pool's trim period to half the window inside the child server
	// process via testport.
	HistoryWindow time.Duration `json:"history_window,omitzero"`
	// HistoryPoolCap, when positive, overrides CommitHistory Pool's node-wide
	// byte cap and disables the member segment floor inside the child server
	// process via testport.
	HistoryPoolCap int64 `json:"history_pool_cap,omitzero"`
	// DatabaseHistory, when set, overrides the initial DatabaseHistory written
	// to Meta on an empty data directory via testport. It needs the test-only
	// build.
	DatabaseHistory opt.Val[databaseHistorySpec] `json:"database_history,omitzero"`
	// Defects names the defect switches of the test-only build that the
	// process turns on before the server starts.
	Defects []string `json:"defects,omitempty"`
	// Disk holds the faults of the disk of the server. They need the
	// test-only build. The process makes the file Injected before the
	// operation that a fault makes fail, and before it kills itself at a
	// point of the trace.
	Disk     []DiskFault `json:"disk,omitempty"`
	Injected string      `json:"injected,omitempty"`
	// Trace is the file of the trace of the disk, or "" for no trace.
	Trace string `json:"trace,omitempty"`
	// KillFrameSync, when it is not 0, makes the process kill itself with
	// SIGKILL at the start of the sync of the WAL frame with this number,
	// from 1. KillCheckpoint, when it is not 0, makes it kill itself at the
	// start of the operation of a checkpoint with this number, from 1. Both
	// need Trace.
	KillFrameSync  int `json:"kill_frame_sync,omitzero"`
	KillCheckpoint int `json:"kill_checkpoint,omitzero"`
	// Record, when it is not "", keeps the data directory on a disk in
	// memory that records each write and each sync. When the server stops
	// after SIGTERM, the process writes the recording to the file Record.
	// The process answers each byte on the Unix socket at the path Marks
	// with the number of the operations of the recording so far, as 8 bytes
	// in little endian. Record needs the test-only build.
	Record string `json:"record,omitempty"`
	Marks  string `json:"marks,omitempty"`
	// Scenes, when it is not "", is the file to which the process writes the
	// counts of batchScenes, the scenes of the test-only build that the load
	// of batches aims at, when it ends without a kill: after the stop that
	// SIGTERM asks for, and at a stop of the server.
	Scenes string `json:"scenes,omitempty"`
	// HoldSteps makes each step of the storage engine wait until the
	// process gets SIGTERM, so that no step reads or writes a file of the
	// storage engine while the server serves. It needs the test-only build,
	// and the release thresholds: a checkpoint waits for a flush step, and
	// the node makes one when its entries pass the checkpoint amount. The
	// small amount is a few kilobytes, which the loops of the leader can
	// commit by themselves while the server serves. The server would then
	// stop applying entries until SIGTERM.
	HoldSteps bool `json:"hold_steps,omitempty"`
	// SelfStop, when it is not "", names a data file of the storage engine.
	// The process then stops by itself through its Halter, with
	// data_corrupted for a read of the file, as a step of the storage engine
	// that reads a changed bit of the file does: right after its line of
	// server_stopping with SelfStopInTerm, and at the latest when the stop
	// of SIGTERM ended, and at SIGUSR1 on a Unix system otherwise. Tests set
	// it to fix the order of such a stop and SIGTERM.
	SelfStop       string `json:"self_stop,omitempty"`
	SelfStopInTerm bool   `json:"self_stop_in_term,omitempty"`
	// AuthBootstrapSeed, when set, causes the child server process to derive
	// the initial --admin-token in memory from this non-secret seed before
	// config.Load and boot.Run, so no raw token secret is written to disk.
	AuthBootstrapSeed opt.Val[uint64] `json:"auth_bootstrap_seed,omitzero"`
	// Env supplies the isolated lookup environment read by config.Load and
	// server.Deps.LookupEnv (with IsolateBackupEnv enabled), never os.Environ().
	Env map[string]string `json:"env,omitempty"`
	// Race makes the process race on purpose before the server starts: see
	// raceOnPurpose.
	Race bool `json:"race,omitempty"`
}

// runServer runs the server of the spec in the file at path, as the osmia
// binary does, and returns the exit code of the process. A stop of the
// server ends the process in its Halter.
//
// When the environment has the path of a control socket of the test-only
// build, the process connects to it first, and waits there until the
// parent sends the resume request.
func runServer(path string) serverexitcodes.Item {
	b, err := os.ReadFile(path)
	if err != nil {
		failChild(fmt.Errorf("read the settings of the server: %w", err))
	}
	var spec serverSpec
	if err := json.Unmarshal(b, &spec, json.RejectUnknownMembers(true), jsonv1.FormatDurationAsNano(true)); err != nil {
		failChild(fmt.Errorf("decode the settings of the server: %w", err))
	}
	for _, name := range spec.Defects {
		testport.SetDefect(name, true)
	}
	if spec.Race {
		raceOnPurpose(nil)
	}
	// Recording scenarios back SpaceFS with vfs.Mem, independent of host free space.
	if spec.Record == "" {
		if _, _, err := testport.SetDiskSpace(testport.DiskSpaceAvail{AvailBytes: uint64(harnessDefaultAvailBytes)}); err != nil {
			failChild(fmt.Errorf("pin default simulated free disk space: %w", err))
		}
	}
	defer writeScenes(spec.Scenes)
	if err := testport.Start(); err != nil {
		failChild(fmt.Errorf("open the control connection: %w", err))
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	args := slices.Clone(spec.Args)
	if seed, ok := spec.AuthBootstrapSeed.Get(); ok {
		if hasRawAdminTokenArg(args) {
			failChild(errors.New("server spec Args must not carry --admin-token or a raw static token secret"))
		}
		tok, _, derr := deriveBootstrapAdminToken(seed)
		if derr != nil {
			failChild(fmt.Errorf("derive bootstrap admin token: %w", derr))
		}
		if !slices.Contains(args, "--auth") {
			args = append(args, "--auth")
		}
		args = append(args, "--admin-token", tok.Raw())
	}
	lookupEnv := func(key string) (string, bool) {
		v, ok := spec.Env[key]
		return v, ok
	}
	cfg, err := config.Load(args, lookupEnv, os.ReadFile)
	if err != nil {
		return startupFailed(ctx, logging.New(os.Stdout, slog.LevelInfo), err)
	}
	testport.SetSmallThresholds(spec.SmallThresholds)
	testport.SetSmallPageScan(spec.SmallThresholds)
	testport.SetWatchHistoryBudget(spec.WatchHistoryBudget)
	testport.SetHistoryWindow(spec.HistoryWindow)
	testport.SetHistoryPoolCap(spec.HistoryPoolCap)
	var initialDBHistory opt.Val[ids.DatabaseHistory]
	if dhs, ok := spec.DatabaseHistory.Get(); ok {
		if !testport.Enabled {
			failChild(errors.New("the database history override needs the test-only build; run the tests with -tags osmiatest"))
		}
		dh, derr := ids.NewDatabaseHistory(dhs.DatabaseID, dhs.HistoryNumber, dhs.HistoryID)
		if derr != nil {
			failChild(fmt.Errorf("decode initial database history override: %w", derr))
		}
		initialDBHistory = opt.Some(dh)
	}
	testport.SetInitialDatabaseHistory(initialDBHistory)
	var hold <-chan struct{}
	if spec.HoldSteps {
		if !testport.Enabled {
			failChild(errors.New("the hold of the steps of the storage engine needs the test-only build; run the tests with -tags osmiatest"))
		}
		if spec.SmallThresholds {
			failChild(errors.New("the hold of the steps of the storage engine needs the release thresholds; with the small thresholds, a checkpoint waits for a held flush"))
		}
		hold = ctx.Done()
	}
	disk, t, finish, err := serverDisk(spec, cfg.DataDir, hold)
	if err != nil {
		failChild(err)
	}
	var halter *halt.Halter
	w := startedWriter{w: os.Stdout}
	if spec.SelfStop != "" && spec.SelfStopInTerm {
		var once sync.Once
		w.stopping = func() {
			once.Do(func() {
				// The write of the line of server_stopping holds the logger,
				// which the line of the stop needs.
				//testcheck:allow the process stops by itself after the write of its line of server_stopping
				go stopByItself(halter, spec.SelfStop)
			})
		}
	}
	logger := logging.New(w, cfg.LogLevel)
	halter = halt.New(logger, func(code int) {
		writeScenes(spec.Scenes)
		os.Exit(code)
	})
	if spec.SelfStop != "" && !spec.SelfStopInTerm {
		stopOnSignal(halter, spec.SelfStop)
	}
	// The process decides its memory limit once, and passes it down, as the
	// command osmia does.
	limit, err := memlimit.Set(os.LookupEnv, os.DirFS("/"))
	if err != nil {
		return startupFailed(ctx, logger, fmt.Errorf("derive the memory limit: %w", err))
	}
	err = boot.Run(ctx, server.Deps{
		Config:           cfg,
		Logger:           logger,
		Clock:            clock.Real{},
		Halt:             halter,
		Disk:             disk,
		MemoryLimit:      limit,
		LookupEnv:        lookupEnv,
		IsolateBackupEnv: true,
	})
	if _, ok := errors.AsType[*server.StartupError](err); ok {
		return startupFailed(ctx, logger, err)
	} else if err != nil {
		_ = halter.Stop(ctx, err)
		return serverexitcodes.Code1
	}
	if t != nil {
		if err := t.failed(); err != nil {
			failChild(err)
		}
	}
	if finish != nil {
		if err := finish(); err != nil {
			failChild(err)
		}
	}
	if spec.SelfStop != "" && spec.SelfStopInTerm {
		// The life ends by the stop by itself, also when the stop of SIGTERM
		// ended before the goroutine of that stop began it. A stop that the
		// goroutine began first ends the process, and this call waits for it.
		stopByItself(halter, spec.SelfStop)
	}
	// A stop that began on another goroutine while the server stopped
	// decides the exit code.
	return halter.End()
}

// served says that the server of this process wrote its line of
// server_started. A fault of the disk with Served counts only the operations
// after it.
var served atomic.Bool

// startedWriter passes each write to w. It sets served before it passes the
// line of server_started, so that served is set before the parent reads the
// line. It calls stopping, when it is not nil, after it passed the line of
// server_stopping. The logger writes each line in one write.
type startedWriter struct {
	w        io.Writer
	stopping func()
}

func (s startedWriter) Write(p []byte) (int, error) {
	if !served.Load() && bytes.Contains(p, []byte(`"event":"`+events.ServerStarted(dberr.Msg{}, dberr.Msg{}, nil).Event()+`"`)) {
		served.Store(true)
	}
	n, err := s.w.Write(p)
	if s.stopping != nil && bytes.Contains(p, []byte(`"event":"`+events.ServerStopping().Event()+`"`)) {
		s.stopping()
	}
	return n, err
}

// stopByItself stops the process through h, with data_corrupted for a read
// of the data file file, as a step of the storage engine that reads a
// changed bit of the file does. The Halter of the process ends the process,
// so it does not return.
func stopByItself(h *halt.Halter, file string) {
	_ = h.Stop(context.Background(), diskerr.Corrupted(fmt.Errorf("read a block of the data file %s: the block does not match its checksum", file)))
}

// serverSceneNames lists every testport scene exported from child server
// processes on clean exit and queried immediately before deliberate SIGKILL.
var serverSceneNames = slices.Concat(check.BatchScenes, diskfullcheck.SceneNames, authcheck.SceneNames, authcheck.JWTSceneNames, check.M33SceneNames(), check.WatchServerSceneNames(), check.JobServerSceneNames())

// writeScenes writes the counts of serverSceneNames to the file at path, as a
// JSON object, or does nothing when path is "".
func writeScenes(path string) {
	if path == "" {
		return
	}
	s := check.Scenes{}
	for _, name := range serverSceneNames {
		s[name] = testport.SceneCount(name)
	}
	b, err := json.Marshal(s)
	if err == nil {
		// The harness can kill the process while it writes the file, so the
		// counts go to a file of their own first. The file at path is then
		// whole, or absent.
		err = os.WriteFile(path+".tmp", b, 0o644)
	}
	if err == nil {
		err = os.Rename(path+".tmp", path)
	}
	if err != nil {
		failChild(fmt.Errorf("write the counts of the scenes of the server: %w", err))
	}
}

// readScenes reads the counts of the scenes that a server process wrote to
// the file at path. A process that a kill ended wrote no file, and has no
// counts.
func readScenes(path string) (check.Scenes, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return check.Scenes{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the counts of the scenes of the server: %w", err)
	}
	var s check.Scenes
	if err := json.Unmarshal(b, &s, json.RejectUnknownMembers(true)); err != nil {
		return nil, fmt.Errorf("decode the counts of the scenes of the server: %w", err)
	}
	return s, nil
}

// serverDisk returns the disk of the server of spec, whose data directory
// is dataDir, and its tracer, or nil without a trace. finish, when it is not
// nil, ends the disk after the server stopped.
func serverDisk(spec serverSpec, dataDir string, hold <-chan struct{}) (_ vfs.FS, _ *tracer, finish func() error, _ error) {
	var base vfs.FS = vfs.OS{}
	keep := linkInto(spec.KeepWAL)
	if spec.Record != "" {
		rec, fin, err := recordingDisk(spec.Record, spec.Marks)
		if err != nil {
			return nil, nil, nil, err
		}
		base, finish, keep = rec, fin, copyInto(rec, spec.KeepWAL)
	}
	var injected func()
	if spec.Injected != "" {
		injected = func() {
			if err := os.WriteFile(spec.Injected, nil, 0o644); err != nil {
				failChild(fmt.Errorf("tell the parent that the fault of the process was injected: %w", err))
			}
		}
	}
	var after func(string)
	if spec.Injected != "" {
		path := spec.Injected + afterSuffix
		after = func(what string) {
			if what == "" {
				if err := os.Remove(path); err != nil {
					failChild(fmt.Errorf("take back a violation of SE-10 that the break of the storage engine ended: %w", err))
				}
				return
			}
			if err := os.WriteFile(path, []byte(what), 0o644); err != nil {
				failChild(fmt.Errorf("tell the parent of a violation of SE-10: %w", err))
			}
		}
	}
	watchSteps(hold)
	disk, err := faultDisk(base, spec.Disk, injected, after)
	if err != nil {
		return nil, nil, nil, err
	}
	var t *tracer
	if spec.Trace != "" {
		// The process ends without a close of the file. Each line of the
		// trace has its own write, so the file has every line also after a
		// kill.
		f, err := os.Create(spec.Trace)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("make the file of the trace of the disk: %w", err)
		}
		kill := killSelf
		if injected != nil {
			// The parent learns of the kill from the file, before it sees
			// the exit of the process.
			kill = func() {
				injected()
				killSelf()
			}
		}
		t = &tracer{out: f, kill: kill, killAt: spec.KillFrameSync, killAtCheckpoint: spec.KillCheckpoint}
		disk = newTraceDisk(disk, t)
	}
	if spec.KeepWAL != "" {
		disk = newKeepDisk(disk, filepath.Join(dataDir, serverWALDir), keep)
	}
	return disk, t, finish, nil
}

// startupFailed writes the line that says that the server did not start
// because of err, and returns the exit code for it.
func startupFailed(ctx context.Context, logger *logging.Logger, err error) serverexitcodes.Item {
	//msgcheck:allow the error of the start names settings and their values, paths, and addresses, as in the osmia binary
	logger.Log(ctx, events.StartupFailed(dberr.Sprintf("%s", err.Error())))
	return serverexitcodes.Code3
}

// serverProcess is a server process that the harness started.
type serverProcess struct {
	// proc holds the lines of the stdout and the stderr of the process. The
	// stderr has no log line.
	proc *procrunner.Process[string]
	// addr is the address of the line of server_started, or "" when the
	// process exited before it wrote the line.
	addr string
	// control is the control connection of the process, or nil.
	control *control
	// killing is set when the harness sends SIGKILL to the process, before
	// the signal.
	killing atomic.Bool
}

// serverMemoryLimit is the GOMEMLIMIT of each server process, in bytes,
// unless the environment of the test binary gives a GOMEMLIMIT that is not
// empty. Without a GOMEMLIMIT, a server takes its limit from the memory of
// the machine, so its memory budget, and the pools that the budget splits,
// differ from one machine to the next. With a limit, the memtables of all
// the storage engines of the server share one pool, and a Write flushes the
// memtables of other engines when the pool is full. The small thresholds
// make that pool small, whatever the limit.
//
// The limit is far above the memory of a server of the harness, so that
// the garbage collector does not run for the limit: in the short run
// without the race detector, the largest resident memory of a server was
// 418 MiB. With 1 GiB, the block cache keeps the size that it has without
// a limit.
const serverMemoryLimit = 1 << 30

// serverMemoryEnv returns a copy of env, with GOMEMLIMIT=serverMemoryLimit
// added unless the last GOMEMLIMIT of env is not empty. A process takes the
// last of the entries of a variable, and an empty GOMEMLIMIT gives no limit,
// as no GOMEMLIMIT does. The variable that serverMemoryEnv adds comes
// later, so it wins.
func serverMemoryEnv(env []string) []string {
	for i := len(env) - 1; i >= 0; i-- {
		if limit, ok := strings.CutPrefix(env[i], "GOMEMLIMIT="); ok {
			if limit != "" {
				return slices.Clone(env)
			}
			break
		}
	}
	return append(slices.Clone(env), "GOMEMLIMIT="+strconv.Itoa(serverMemoryLimit))
}

// startServer starts a server process that runs spec, and returns when the
// server wrote its line of server_started, or when the process exited
// before the line. Then the address of the process is "". It keeps spec in
// the file name in the directory dir. It returns an error when the process
// did not start. The process gets SIGQUIT at the limit of a life, also when
// the harness does not stop it, and SIGKILL when ctx ends.
//
// When ctl is not nil, the process connects to it, and startServer sends
// the resume request before it waits for the line.
//
// startServer rejects raw secret arguments before checking -processes, and
// returns errNoProcesses without the flag -processes.
func startServer(ctx context.Context, dir, name string, spec serverSpec, ctl *controlSocket, init ...controlRequest) (*serverProcess, error) {
	if hasRawAdminTokenArg(spec.Args) {
		return nil, errors.New("server spec Args must not carry --admin-token or a raw static token secret; use AuthBootstrapSeed")
	}
	if err := canStart(); err != nil {
		return nil, err
	}
	specPath := filepath.Join(dir, name)
	b, err := json.Marshal(spec, jsontext.WithIndent("  "), jsonv1.FormatDurationAsNano(true))
	if err != nil {
		return nil, fmt.Errorf("encode the settings of the server: %w", err)
	}
	if err := os.WriteFile(specPath, b, 0o644); err != nil {
		return nil, fmt.Errorf("write the settings of the server: %w", err)
	}
	exe, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("find the test binary: %w", err)
	}
	env := append(serverMemoryEnv(os.Environ()), serverEnv+"="+specPath)
	if ctl != nil {
		env = append(env, testport.ControlEnv+"="+ctl.path)
	}
	logStart(ctx, specPath)
	// A test binary whose TestMain does not call ChildMain runs no test.
	proc, err := procrunner.Start(ctx, procrunner.Command{Path: exe, Args: []string{"-test.run=^$"}, Env: env, Limit: childLimit}, rawLine)
	if err != nil {
		return nil, fmt.Errorf("start the server process: %w", err)
	}
	p := &serverProcess{proc: proc}
	if ctl != nil {
		if err := p.resume(ctl, init...); err != nil {
			return nil, errors.Join(err, p.signal(syscall.SIGKILL), p.waitOnly())
		}
	}
	// The life of the process bounds the wait.
	lines, _ := proc.Await(0, func(lines []string) bool { return startedAddress(lines) != "" })
	p.addr = startedAddress(lines)
	return p, nil
}

// hasRawAdminTokenArg reports whether args contains --admin-token or a raw
// static token literal (osmia_tok_).
func hasRawAdminTokenArg(args []string) bool {
	return slices.ContainsFunc(args, func(a string) bool {
		return a == "--admin-token" || strings.HasPrefix(a, "--admin-token=") || strings.Contains(a, fencetoken.StaticPrefix)
	})
}

// rawLine returns the line b of the output of a process as it is.
func rawLine(b []byte) string { return string(b) }

// startedAddress returns the address of the line of server_started in
// lines, or "" when lines have no such line.
func startedAddress(lines []string) string {
	for _, line := range lines {
		var l struct {
			Event   string `json:"event"`
			Address string `json:"address"`
		}
		if json.Unmarshal([]byte(line), &l) == nil && l.Event == events.ServerStarted(dberr.Msg{}, dberr.Msg{}, nil).Event() && l.Address != "" {
			return l.Address
		}
	}
	return ""
}

// joinLines returns lines as the output that they came from: each line
// with a line break after it.
func joinLines(lines []string) string {
	var b strings.Builder
	for _, l := range lines {
		b.WriteString(l)
		b.WriteByte('\n')
	}
	return b.String()
}

// stdout returns the stdout of the process so far.
func (p *serverProcess) stdout() string { return joinLines(p.proc.Lines(procrunner.Stdout)) }

// stderr returns the stderr of the process so far.
func (p *serverProcess) stderr() string { return joinLines(p.proc.Lines(procrunner.Stderr)) }

// resume takes the control connection of p from ctl, applies any init requests,
// and sends the resume request on it.
func (p *serverProcess) resume(ctl *controlSocket, init ...controlRequest) error {
	conn, err := ctl.accept(p.proc.Life())
	if err != nil {
		return fmt.Errorf("take the control connection of the server process: %w", err)
	}
	p.control = newControl(conn)
	for _, req := range init {
		if _, err := p.control.do(req); err != nil {
			return fmt.Errorf("configure the server process before resume: %w", err)
		}
	}
	if _, err := p.control.do(controlRequest{Op: "resume"}); err != nil {
		return fmt.Errorf("resume the server process: %w", err)
	}
	return nil
}

// waitOnly waits for the exit of p, and returns an error when the process
// did not exit.
func (p *serverProcess) waitOnly() error {
	_, _, err := p.wait()
	return err
}

// hasExited reports whether the process exited.
func (p *serverProcess) hasExited() bool { return p.proc.HasExited() }

// waitExit waits at most d for the exit of the process, and reports whether
// it exited.
func (p *serverProcess) waitExit(d time.Duration) bool { return p.proc.ExitsWithin(d) }

// signal sends sig to the process. A process that exited already gets no
// signal, and that is no error.
func (p *serverProcess) signal(sig os.Signal) error {
	if sig == syscall.SIGKILL {
		p.killing.Store(true)
	}
	if err := p.proc.Signal(sig); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("send %v to the server process: %w", sig, err)
	}
	return nil
}

// signalRunning sends sig to the process, as signal does, and reports
// whether the process still ran when sig went out. A process that exited
// gets no signal.
func (p *serverProcess) signalRunning(sig os.Signal) (bool, error) {
	ran := !p.hasExited()
	return ran, p.signal(sig)
}

// wait waits for the exit of the process, and returns its exit code, and
// whether SIGKILL ended it. It returns an error when the process did not
// exit, or when the limit of its life or the end of its context ended it.
func (p *serverProcess) wait() (code int, killed bool, err error) {
	exit, werr := p.proc.Wait()
	if c := p.control; c != nil {
		p.control = nil
		if cerr := c.close(); cerr != nil {
			return 0, false, fmt.Errorf("close the control connection: %w", cerr)
		}
	}
	if werr != nil {
		return 0, false, fmt.Errorf("the server process did not exit: %w", werr)
	}
	if sig, ok := exit.Signal(); ok && sig == syscall.SIGKILL {
		return exit.Code(), true, nil
	}
	if exit.Code() < 0 {
		return 0, false, fmt.Errorf("the server process did not exit: %v", exit)
	}
	return exit.Code(), false, nil
}
