package harness

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/events"
)

// A run in child processes runs the DB on the WAL in child processes of the
// test binary, one after the other, on one data directory. Each child process
// is one life of the DB: it starts on the data directory, and ends, or stops
// itself as the server does. It writes the log lines of the server to its
// stdout. The harness checks the exit code and the log lines of each life
// with CheckStop, and checks the history and the replay after the last life
// that read back the committed entries.
//
// The TestMain of a package whose tests call RunProcess calls ChildMain
// first:
//
//	func TestMain(m *testing.M) {
//		harness.ChildMain()
//		os.Exit(m.Run())
//	}

// ProcessLogLayer is the name of the Journal of a run in child processes.
const ProcessLogLayer = "wal"

// Life is one life of the DB in a run in child processes.
type Life struct {
	// Load says that the life runs the load of the seed, or Script, on the
	// empty data directory. Only the first life can have it. The history of
	// the run is the history of this life. A life without Load reads back
	// every committed entry, and applies the entries to a new State Machine,
	// as a server does when it starts.
	Load bool
	// Script, when it is not nil, holds the entries that a life with Load
	// appends in place of the load of the seed: one worker appends them one
	// after the other, and waits for the commit of each. Each is an entry
	// that logentry.EncodeEntry encodes. The leader of the life gives it its
	// leader time, the positions of its stream appends, and the first
	// sequence numbers of its Columnar appends.
	Script [][]byte
	// Foreign holds the bytes of entries that a life with Load appends after
	// the load, as another build of the DB does. The State Machine of the
	// life does not apply them, and the history does not have them.
	Foreign [][]byte
	// TornTail says that a life with Load appends one more entry after the
	// load and Foreign, and that the harness then cuts the write of that
	// entry in the middle, as a crash during the write does. The outcome of
	// the entry is unknown in the history.
	TornTail bool
	// StateOnDisk says that the State Machine of the life keeps its two
	// layers on the disk of the life, in a new directory of its own. Without
	// it, the layers are in memory. At its end, the life closes the State
	// Machine, which makes the layers durable, opens it again on the layers,
	// and reads the state of the life from them. A life without Load first
	// replays every committed entry into a State Machine in memory, and then
	// starts the State Machine on the disk, as a server does when it starts.
	StateOnDisk bool
	// KeepState says that the State Machine of the life opens the layers
	// that the life before it left on the disk, at their last checkpoint,
	// and not a new directory. The life and the life before it need
	// StateOnDisk.
	KeepState bool
	// Checkpoint, when it is not 0, makes the State Machine of a life with
	// Load and StateOnDisk make a checkpoint after each entry whose LSN is a
	// multiple of Checkpoint.
	Checkpoint int
	// Kill, when it is not nil, ends the child process of a life with Load
	// with SIGKILL at the point of the kill. The life never ends by itself:
	// when it finishes before the point, the kill lands after its end.
	Kill *Kill
	// Flip changes one bit of a committed WAL frame before the life starts.
	// The frames are the frames that the first life wrote, which needs Load.
	Flip *Flip
	// Disk holds the faults of the disk of the life: of the WAL, and of the
	// layers of a life with StateOnDisk. They need the test-only build.
	Disk []DiskFault
	// Before changes the data directory dir before the life starts, as a
	// fault of the disk does. It can be nil.
	Before func(dir string) error
	// Want is the event of the case where the DB stops in this life, or ""
	// when the life must end without a stop.
	Want string
}

// Kill is the point at which the harness ends the child process of a life
// with SIGKILL. The child process sends the signal to itself, so that the
// point does not depend on how fast the parent sees the child.
//
// At most one of the fields is not zero. A Kill with only zero fields kills
// at the start of the life.
type Kill struct {
	// After is the time from the start of the life to the kill.
	After time.Duration
	// Events, when it is not 0, kills the process when the history of the
	// load has this many events. The other goroutines of the process run on
	// meanwhile, so the kill lands at a point in the load that does not
	// depend on how fast the disk is.
	Events int
	// FrameSync, when it is not 0, kills the process at the start of the
	// sync of the WAL frame with this number, from 1: after the write of
	// the frame, and before its sync.
	FrameSync int
}

// Flip is a change of one bit of a committed WAL frame. The harness picks
// the frame, the byte, and the bit with the random numbers of Seed.
type Flip struct {
	// Last picks the last frame of the last segment. Otherwise the harness
	// picks a frame before it. In the last frame, the harness picks only a
	// change after which a crash cannot explain the frame: the frame does
	// not end in a zero, and no sector after the first sector of the frame
	// reads as zeros.
	Last bool
	Seed uint64
}

// The classes of the operations of a DiskFault.
const (
	// DiskWrite is a write to a file, or a change of its size.
	DiskWrite = "write"
	// DiskSync is a sync of a file or of a directory.
	DiskSync = "fsync"
	// DiskRead is a read from a file.
	DiskRead = "read"
)

// DiskFault is a fault of the disk of a life: one operation of the class Op
// fails with Errno. The operation is the one after the first After
// operations of the class on the files whose names contain File. The name of
// an open file is the name with which it was opened, also after a rename.
// Only that operation fails, so that a second try of it succeeds.
//
// With Step, the fault counts only the operations on the files of the
// storage engine of the Table / State layer while a step of that kind runs:
// StepFlush, or StepMerge for a merge of level 0 and a push-down. With
// Kill, the process kills itself with SIGKILL at the start of the operation,
// in place of its failure. Both need the test-only build. With Served, the
// fault counts only the operations after a server process wrote its line of
// server_started, so that the fault lands after the start, whatever the start
// reads. In a child process that runs no server, such a fault never lands.
type DiskFault struct {
	Op     string        `json:"op"`
	File   string        `json:"file"`
	After  int           `json:"after"`
	Errno  syscall.Errno `json:"errno"`
	Step   string        `json:"step,omitempty"`
	Kill   bool          `json:"kill,omitempty"`
	Served bool          `json:"served,omitempty"`
}

// The kinds of the steps of the storage engine that a DiskFault can wait
// for, and StepColumnarFlush, a flush of the MemParts of the Columnar Store,
// whose fault counts only the operations on the files of the parts of the
// flush.
const (
	StepFlush         = "flush"
	StepMerge         = "merge"
	StepColumnarFlush = "columnar_flush"
)

// ProcessConfig is the configuration of a run in child processes.
type ProcessConfig struct {
	Seed Seed
	// Root is the directory that holds the directories of the runs, on the
	// disk of the operating system.
	Root string
	// Lives are the lives of the DB, in order.
	Lives []Life
	// Defects names the defect switches of the test-only build that each
	// child process turns on before its life starts.
	Defects []string
}

// childEnv names the environment variable that makes a test binary run one
// life as a child process. Its value is the path of the file of the life.
const childEnv = "OSMIA_HARNESS_CHILD"

// childFailed is the exit code of a child process that could not run its
// life, which is a defect in the harness or in its environment. The child
// process writes why to its stderr.
const childFailed = 3

// childLimit is the longest time that a life runs. It ends a child process
// or a server process that hangs, so it is well above the longest life that
// does not hang: the life with the load of a run on a server, with the race
// detector on a slow runner. Measured with the race detector on 4 CPUs, with
// the runs on a disk: the longest life of the race jobs of the harness took
// 49 seconds. On the runners of CI the longest took 99 seconds, and one life
// took about 128 seconds, so a limit of 2 minutes ended it while it served.
// The limit is more than twice that.
const childLimit = 5 * time.Minute

// childSpec is what a child process runs. The parent writes it to a file.
type childSpec struct {
	Seed       Seed        `json:"seed"`
	Data       string      `json:"data"`
	Load       bool        `json:"load"`
	Script     [][]byte    `json:"script,omitempty"`
	Foreign    [][]byte    `json:"foreign,omitempty"`
	TornTail   bool        `json:"torn_tail,omitempty"`
	Disk       []DiskFault `json:"disk,omitempty"`
	Checkpoint int         `json:"checkpoint,omitzero"`
	Kill       *childKill  `json:"kill,omitzero"`
	Defects    []string    `json:"defects,omitempty"`
	// State is the directory of the layers of the State Machine, or "" for
	// layers in memory.
	State string `json:"state,omitempty"`
	// History is the file of the history, which a life with Load writes as
	// it runs.
	History string `json:"history"`
	// Trace is the file of the trace of the disk.
	Trace string `json:"trace"`
	// Out is the file of the record of a life that ends.
	Out string `json:"out"`
	// Race makes the process race on purpose before the life starts: see
	// raceOnPurpose.
	Race bool `json:"race,omitempty"`
}

// childKill is a Kill in a childSpec.
type childKill struct {
	After     int64 `json:"after_ns,omitzero"`
	Events    int   `json:"events,omitzero"`
	FrameSync int   `json:"frame_sync,omitzero"`
}

// lifeRecord is the record of a life that ended without a stop.
type lifeRecord struct {
	// Live is the state that the State Machine of a life with Load built.
	Live *State `json:"live,omitempty"`
	// Commits and Replay are what a life without Load read back.
	Commits []Commit `json:"commits,omitempty"`
	Replay  *Replay  `json:"replay,omitempty"`
	// Layers is the content of the two layers of the State Machine of the
	// life, in the state Live or in the state of Replay.
	Layers *Model `json:"layers,omitempty"`
	// Checkpoint is the state of the State Machine on the disk of a life
	// without Load and with StateOnDisk, and CheckpointLayers is the content
	// of its layers.
	Checkpoint       *Replay `json:"checkpoint,omitempty"`
	CheckpointLayers *Model  `json:"checkpoint_layers,omitempty"`
	// Cut is where the harness cuts the write of the last entry of a life
	// with TornTail.
	Cut *tailCut `json:"cut,omitempty"`
	// Opened is the Table / State layer that a life without Load and with
	// StateOnDisk opened from the disk, before it applied an entry.
	Opened *TableState `json:"opened,omitempty"`
	// Views are the reads of the views of the state that a life with Load
	// held while it applied later entries.
	Views []TableState `json:"views,omitempty"`
	// Columnar is what the State Machine of a life with StateOnDisk left of
	// its Columnar Store when it closed: of the life with Load, or of the
	// start at the checkpoint of a life without Load.
	Columnar *ColumnarFiles `json:"columnar,omitempty"`
	// Scenes are the scenes of the storage engine that the test-only build
	// counted in the process of the life.
	Scenes Scenes `json:"scenes,omitempty"`
}

// lifeTables is the Table / State layer that the life opened.
type lifeTables struct {
	life   int
	tables TableState
}

// tailCut is the place of a write that the harness cuts: the size to which
// it cuts the file Name of the data directory.
type tailCut struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

// check returns an error when the configuration cannot run.
func (cfg ProcessConfig) check() error {
	if len(cfg.Lives) == 0 {
		return errors.New("a run in child processes needs at least one life")
	}
	if err := checkDefects(cfg.Defects); err != nil {
		return err
	}
	for i, life := range cfg.Lives {
		if life.Load && i > 0 {
			return fmt.Errorf("life %d has Load, and only the first life runs the load", i)
		}
		if !life.Load && (len(life.Foreign) > 0 || life.TornTail || life.Script != nil) {
			return fmt.Errorf("life %d has Foreign, Script, or TornTail without Load", i)
		}
		for _, f := range life.Disk {
			if f.Op != DiskWrite && f.Op != DiskSync && f.Op != DiskRead {
				return fmt.Errorf("life %d has a fault of the disk with the class %q; the classes are %s, %s, and %s", i, f.Op, DiskWrite, DiskSync, DiskRead)
			}
		}
		if len(life.Disk) > 0 && !diskFaultsBuilt {
			return fmt.Errorf("life %d has faults of the disk, which need the test-only build; run the tests with -tags osmiatest", i)
		}
		if life.Want != "" && !stopEvents[life.Want] {
			return fmt.Errorf("life %d expects a stop with the event %q, which is not the event of a case where the DB stops", i, life.Want)
		}
		if life.KeepState && (i == 0 || !life.StateOnDisk || !cfg.Lives[i-1].StateOnDisk) {
			return fmt.Errorf("life %d has KeepState, which needs StateOnDisk in the life and in the life before it", i)
		}
		if life.Checkpoint < 0 || life.Checkpoint > 0 && (!life.Load || !life.StateOnDisk) {
			return fmt.Errorf("life %d makes a checkpoint after each %d entries; a checkpoint is after a positive number of entries, and needs Load and StateOnDisk", i, life.Checkpoint)
		}
		if k := life.Kill; k != nil {
			points := 0
			for _, set := range []bool{k.After != 0, k.Events != 0, k.FrameSync != 0} {
				if set {
					points++
				}
			}
			if !life.Load || life.Want != "" || k.After < 0 || k.Events < 0 || k.FrameSync < 0 || points > 1 {
				return fmt.Errorf("life %d has the kill %+v; a kill needs Load, no Want, and at most one point, which is not negative", i, *k)
			}
		}
		if life.Flip != nil && (i == 0 || !cfg.Lives[0].Load || cfg.Lives[0].Kill != nil) {
			return fmt.Errorf("life %d has Flip, which needs a first life with Load and without a kill", i)
		}
	}
	return nil
}

// RunProcess runs the lives of cfg in child processes, checks the record of
// the run, and returns it. Result.Stop is the stop of the first life that
// expects a stop or that stopped, or of the last life when no life did.
// Each life adds the violations of its own stop. A run that finds a
// violation keeps its record, its data directory, and the output of each
// life in its directory under cfg.Root. Result.Kept names that directory.
//
// RunProcess returns an error when it cannot run the lives or check them,
// which is a defect in the harness or in its environment. Then it also keeps
// the directory of the run, and the error names it.
func RunProcess(ctx context.Context, cfg ProcessConfig) (*Result, error) {
	if err := cfg.check(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.Root, 0o755); err != nil {
		return nil, fmt.Errorf("make the directory of the runs: %w", err)
	}
	dir, err := os.MkdirTemp(cfg.Root, fmt.Sprintf("%s-process-seed-%s-", ProcessLogLayer, cfg.Seed))
	if err != nil {
		return nil, fmt.Errorf("make the directory of the run: %w", err)
	}
	res := &Result{Seed: cfg.Seed, LogLayer: ProcessLogLayer}
	if err := runLives(ctx, cfg, dir, res); err != nil {
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return nil, fmt.Errorf("run the seed %s in child processes, kept in %s: %w", cfg.Seed, dir, err)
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

// runLives runs each life, and checks the record.
func runLives(ctx context.Context, cfg ProcessConfig, dir string, res *Result) error {
	dataDir := filepath.Join(dir, "data")
	if err := os.Mkdir(dataDir, 0o755); err != nil {
		return fmt.Errorf("make the data directory: %w", err)
	}
	historyPath := filepath.Join(dir, fileHistory)
	res.Scenes = Scenes{}
	var (
		// live is the state of the life with Load, when it ended, and
		// liveLayers is the content of its layers.
		live       *State
		liveLayers *Model
		liveLife   int
		// liveFiles is what the State Machine of the life with Load left of
		// its Columnar Store.
		liveFiles *ColumnarFiles
		// read is the record of the last life that read back the entries
		// and ended.
		read     *lifeRecord
		readLife int
		// stopSet says that res.Stop holds the stop of a life.
		stopSet bool
		// killed says that a kill ended the life with Load.
		killed bool
		// frames are the frames that the first life wrote.
		frames []frameWrite
		// stateDir is the directory of the layers of the life before.
		stateDir string
		// opened holds the Table / State layer that each life opened from
		// the disk, and views the views of the life with Load.
		opened    []lifeTables
		views     []TableState
		viewsLife int
	)
	for i, life := range cfg.Lives {
		if life.Before != nil {
			if err := life.Before(dataDir); err != nil {
				return fmt.Errorf("change the data directory before life %d: %w", i, err)
			}
		}
		if life.Flip != nil {
			if _, err := flipFrame(dataDir, frames, *life.Flip); err != nil {
				return fmt.Errorf("change a bit of a committed WAL frame before life %d: %w", i, err)
			}
		}
		spec := childSpec{
			Seed: cfg.Seed, Data: dataDir, Load: life.Load, Script: life.Script, Foreign: life.Foreign, TornTail: life.TornTail, Disk: life.Disk,
			Checkpoint: life.Checkpoint, Defects: cfg.Defects, History: historyPath,
			Trace: filepath.Join(dir, fmt.Sprintf("life-%d.trace", i)), Out: filepath.Join(dir, fmt.Sprintf("life-%d.json", i)),
		}
		if k := life.Kill; k != nil {
			spec.Kill = &childKill{After: int64(k.After), Events: k.Events, FrameSync: k.FrameSync}
		}
		if life.StateOnDisk {
			if !life.KeepState {
				stateDir = filepath.Join(dir, fmt.Sprintf("state-%d", i))
			}
			spec.State = stateDir
		}
		stop, rec, err := runChild(ctx, dir, i, spec)
		if err != nil {
			return err
		}
		stop.Want = life.Want
		sv := lifeViolations(i, CheckStop(stop))
		res.Violations = append(res.Violations, sv...)
		if len(sv) == 0 && stop.Stopped {
			for _, name := range stopScenes(life) {
				res.Scenes[name]++
			}
		}
		trace, err := readTrace(spec.Trace)
		if err != nil {
			return fmt.Errorf("life %d: %w", i, err)
		}
		if cutTornTail(trace) {
			res.Scenes[SceneTornTailCut]++
		}
		if stop.Killed {
			killed = true
			res.Killed++
			if killedInGroupCommit(trace) {
				res.Scenes[SceneKillInGroupCommit]++
			}
		}
		if i == 0 {
			frames = frameWrites(trace)
		}
		if !stopSet && (life.Want != "" || stop.Stopped || i == len(cfg.Lives)-1) {
			res.Stop, stopSet = stop, true
		}
		if rec == nil {
			continue
		}
		res.Scenes.Add(rec.Scenes)
		if rec.Opened != nil {
			opened = append(opened, lifeTables{life: i, tables: *rec.Opened})
		}
		if !life.Load {
			read, readLife = rec, i
			continue
		}
		live, liveLayers, liveLife, liveFiles = rec.Live, rec.Layers, i, rec.Columnar
		views, viewsLife = rec.Views, i
		if rec.Cut != nil {
			if err := os.Truncate(filepath.Join(dataDir, rec.Cut.Name), rec.Cut.Size); err != nil {
				return fmt.Errorf("cut the write of the last entry of life %d: %w", i, err)
			}
		}
	}

	if cfg.Lives[0].Load {
		h, err := readHistoryFile(historyPath, killed)
		if err != nil {
			return err
		}
		res.History = h
	}
	if read != nil {
		res.Commits = read.Commits
		res.Replays = []Replay{*read.Replay}
		if read.Checkpoint != nil {
			res.Replays = append(res.Replays, *read.Checkpoint)
		}
		// After a stop or a kill of the life with Load, the state of the run
		// is the state that the replay from the empty state built.
		state := read.Replay.State
		if live != nil {
			res.Live, state = *live, *live
		}
		ops, err := Ops(res.History)
		if err != nil {
			return fmt.Errorf("read the history: %w", err)
		}
		hv, err := CheckHistory(ops, res.Commits, state)
		if err != nil {
			return fmt.Errorf("check the history: %w", err)
		}
		res.Violations = append(res.Violations, hv...)
		if live != nil {
			res.Violations = append(res.Violations, CheckReplay(*live, res.Replays)...)
			res.Layers = *liveLayers
			res.Violations = append(res.Violations, lifeViolations(liveLife, CheckModel(res.Commits, *live, *liveLayers))...)
		} else {
			res.Violations = append(res.Violations, CheckReplay(state, res.Replays[1:])...)
		}
		res.Violations = append(res.Violations, lifeViolations(readLife, CheckModel(res.Commits, read.Replay.State, *read.Layers))...)
		if read.Checkpoint != nil {
			res.Violations = append(res.Violations, lifeViolations(readLife, CheckModel(res.Commits, read.Checkpoint.State, *read.CheckpointLayers))...)
		}
		res.Violations = append(res.Violations, CheckLeaderTime(res.Commits)...)
		for _, o := range opened {
			res.Violations = append(res.Violations, lifeViolations(o.life, CheckOpened(res.Commits, o.tables))...)
		}
		res.Violations = append(res.Violations, lifeViolations(viewsLife, CheckViews(res.Commits, views))...)
		if live != nil && liveFiles != nil {
			res.Violations = append(res.Violations, lifeViolations(liveLife, CheckParts(res.Commits, live.LSN, cfg.Lives[liveLife].Checkpoint, liveFiles.Parts))...)
			res.Violations = append(res.Violations, lifeViolations(liveLife, CheckColumnarFiles("the state machine of the life", *liveFiles))...)
		}
		if read.Columnar != nil {
			res.Violations = append(res.Violations, lifeViolations(readLife, CheckColumnarFiles("the state machine of the start at the checkpoint", *read.Columnar))...)
		}
	} else if live != nil {
		res.Live, res.Layers = *live, *liveLayers
	}
	res.Scenes.Add(CountScenes(res.History, res.Commits))
	return nil
}

// stopScenes returns the scenes of a life that stopped as it expects, after
// the faults that it injects.
func stopScenes(life Life) []string {
	seen := map[string]bool{}
	var out []string
	add := func(name string) {
		if !seen[name] {
			seen[name] = true
			out = append(out, name)
		}
	}
	switch life.Want {
	case events.WriteFailed("").Event():
		for _, f := range life.Disk {
			switch {
			case f.Op == DiskSync:
				add(SceneStopOnFailedSync)
			case f.Op == DiskWrite && f.Errno == syscall.EIO:
				add(SceneStopOnWriteError)
			}
			switch f.Step {
			case StepFlush:
				add(SceneStopOnFlushFailure)
			case StepMerge:
				add(SceneStopOnMergeFailure)
			case StepColumnarFlush:
				add(SceneStopOnMemPartFlushFailure)
			}
		}
	case events.DataCorrupted("").Event():
		for _, f := range life.Disk {
			if f.Op == DiskRead {
				add(SceneStopOnReadError)
			}
		}
		if life.Flip != nil {
			add(SceneStopOnChecksum)
		}
	}
	return out
}

// sectorSize is the unit that a disk writes whole.
const sectorSize = 512

// bitChange is a change of one bit of a file.
type bitChange struct {
	path string
	off  int64
	bit  byte
	// removable says that the DB can remove the file after the change, as
	// the storage engine removes a data file whose items a merge moved into
	// other files. A life that writes can merge the file, also a life that
	// runs no load: the leader removes the expired records of the
	// idempotency keys by itself.
	removable bool
}

// undo changes the bit back. A removable file that the DB removed has no bit
// to change back.
func (c bitChange) undo() error {
	data, err := os.ReadFile(c.path)
	if c.removable && errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if c.off >= int64(len(data)) {
		return fmt.Errorf("the file %s has %d bytes, and the changed bit is in byte %d", c.path, len(data), c.off)
	}
	data[c.off] ^= c.bit
	return os.WriteFile(c.path, data, 0o600)
}

// flipFrame changes one bit of a frame in frames, in the directory dir of
// the WAL, as f picks it, and returns the change. frames are the frames that
// the first life wrote, in order.
func flipFrame(dir string, frames []frameWrite, f Flip) (bitChange, error) {
	if len(frames) < 2 {
		return bitChange{}, fmt.Errorf("the first life wrote %d WAL frames, and the change of a bit needs at least 2", len(frames))
	}
	r := rand.New(rand.NewPCG(f.Seed, 0))
	fr := frames[len(frames)-1]
	if !f.Last {
		fr = frames[r.IntN(len(frames)-1)]
	}
	path := filepath.Join(dir, fr.File)
	data, err := os.ReadFile(path)
	if err != nil {
		return bitChange{}, err
	}
	end := fr.Off + fr.Len
	switch {
	case end > int64(len(data)):
		return bitChange{}, fmt.Errorf("the frame at offset %d of %s has %d bytes, and the segment has %d bytes", fr.Off, fr.File, fr.Len, len(data))
	case f.Last && end != int64(len(data)):
		return bitChange{}, fmt.Errorf("the last frame of %s ends at offset %d, and the segment has %d bytes", fr.File, end, len(data))
	}
	// A change of a bit can make a byte zero. In the last frame, a crash
	// then explains a frame that ends in zeros, or that has a sector of
	// zeros, so the harness picks another change. A crash also explains a
	// last frame whose last byte is zero, so then only a change of that
	// byte can make a frame that a crash cannot explain.
	for range 64 {
		i := fr.Off + r.Int64N(fr.Len)
		if f.Last && data[end-1] == 0 {
			i = end - 1
		}
		bit := byte(1) << r.IntN(8)
		data[i] ^= bit
		if !f.Last || !crashExplains(data[fr.Off:end], fr.Off) {
			return bitChange{path: path, off: i, bit: bit}, os.WriteFile(path, data, 0o600)
		}
		data[i] ^= bit
	}
	return bitChange{}, fmt.Errorf("found no change of a bit of the last frame of %s that a crash cannot explain", fr.File)
}

// crashExplains reports whether a crash can explain the last frame of a
// segment, which starts at offset off: the frame ends in a zero, or a sector
// after the first sector of the frame reads as zeros up to the end of the
// frame. The first sector holds the start of the write, which a crash that
// keeps any part of the write keeps.
func crashExplains(frame []byte, off int64) bool {
	if len(frame) == 0 || frame[len(frame)-1] == 0 {
		return true
	}
	end := off + int64(len(frame))
	for s := (off/sectorSize + 1) * sectorSize; s < end; s += sectorSize {
		part := frame[max(s, off)-off : min(s+sectorSize, end)-off]
		if len(bytes.Trim(part, "\x00")) == 0 {
			return true
		}
	}
	return false
}

// lifeViolations returns vs with the life i named in each message.
func lifeViolations(i int, vs []Violation) []Violation {
	for k := range vs {
		vs[k].Message = fmt.Sprintf("life %d: %s", i, vs[k].Message)
	}
	return vs
}

// readHistoryFile reads the history that a life with Load wrote. It returns
// no events when the life wrote none. A kill can end the history in the
// middle of a line, so when killed is true, readHistoryFile drops a last line
// without its end. A start that it drops is of an operation that did not
// append its entry, because the life writes the start before it appends the
// entry. An end that it drops leaves the outcome of its operation unknown.
func readHistoryFile(path string, killed bool) ([]Event, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the history of the run: %w", err)
	}
	if killed {
		data = data[:bytes.LastIndexByte(data, '\n')+1]
	}
	h, err := ReadHistory(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("read the history of the run: %w", err)
	}
	return h, nil
}

// childCommand returns the command of the child process that runs the life
// in the file at specPath. The command runs the test binary itself. The child
// process ends when ctx ends. See endWithTestBinary for a test binary that
// ends before the child process. It returns errNoProcesses without the flag
// -processes.
func childCommand(ctx context.Context, specPath string) (*exec.Cmd, error) {
	if err := canStart(); err != nil {
		return nil, err
	}
	exe, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("find the test binary: %w", err)
	}
	// A test binary whose TestMain does not call ChildMain runs no test.
	cmd := exec.CommandContext(ctx, exe, "-test.run=^$")
	cmd.Env = append(os.Environ(), childEnv+"="+specPath)
	endWithTestBinary(cmd)
	return cmd, nil
}

// runChild runs life i of spec in a child process, and returns how it ended,
// and its record when it ended without a stop. It keeps the output of the
// child process in dir.
func runChild(ctx context.Context, dir string, i int, spec childSpec) (Stop, *lifeRecord, error) {
	fail := func(format string, args ...any) (Stop, *lifeRecord, error) {
		return Stop{}, nil, fmt.Errorf("life %d: %s", i, fmt.Sprintf(format, args...))
	}
	specPath := filepath.Join(dir, fmt.Sprintf("life-%d.spec.json", i))
	b, err := json.Marshal(spec, jsontext.WithIndent("  "))
	if err != nil {
		return fail("encode the life: %v", err)
	}
	if err := os.WriteFile(specPath, b, 0o644); err != nil {
		return fail("write the life: %v", err)
	}
	//testcheck:allow the limit ends a child process that hangs
	limit, cancel := context.WithTimeout(ctx, childLimit)
	defer cancel()
	cmd, err := childCommand(limit, specPath)
	if err != nil {
		return fail("%v", err)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	logStart(ctx, specPath)
	// On Linux, the kernel ends the child process when the thread that
	// started it ends. The Go runtime ends a thread when a goroutine that
	// keeps the thread returns. So this goroutine keeps its thread from the
	// start of the child process to its exit. No other goroutine runs on the
	// thread meanwhile, and the thread ends before the exit only with the
	// test binary.
	runtime.LockOSThread()
	runErr := cmd.Run()
	runtime.UnlockOSThread()
	for name, out := range map[string][]byte{"stdout": stdout.Bytes(), "stderr": stderr.Bytes()} {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("life-%d.%s", i, name)), out, 0o644); err != nil {
			return fail("keep the %s of the child process: %v", name, err)
		}
	}
	if raceReported(stderr.Bytes()) {
		return fail("the child process reported a data race; its stderr is kept in %s", filepath.Join(dir, fmt.Sprintf("life-%d.stderr", i)))
	}
	code, killed := 0, false
	if runErr != nil {
		ee, ok := errors.AsType[*exec.ExitError](runErr)
		if !ok || limit.Err() != nil {
			return fail("the child process did not exit: %v; its stderr: %s", runErr, stderr.String())
		}
		ws, isStatus := ee.Sys().(syscall.WaitStatus)
		killed = spec.Kill != nil && isStatus && ws.Signaled() && ws.Signal() == syscall.SIGKILL
		if !killed && ee.ExitCode() < 0 {
			return fail("the child process did not exit: %v; its stderr: %s", runErr, stderr.String())
		}
		code = ee.ExitCode()
	}
	if code == childFailed {
		return fail("the child process could not run the life: %s", strings.TrimSpace(stderr.String()))
	}
	lines, err := ParseLogLines(stdout.Bytes())
	if err != nil {
		return fail("the stdout of the child process is not log lines; the TestMain of the test binary must call harness.ChildMain: %v", err)
	}
	if killed {
		return Stop{Killed: true, Lines: lines}, nil, nil
	}
	if code == 0 && spec.Kill != nil {
		return fail("the child process of a life with a kill exited with the code 0, and such a life does not end by itself")
	}
	stop := Stop{Stopped: code != 0, ExitCode: code, Lines: lines}
	if code != 0 {
		stop.Cause = fmt.Sprintf("the child process of life %d exited with the code %d; its stderr: %s", i, code, strings.TrimSpace(stderr.String()))
		return stop, nil, nil
	}
	out, err := os.ReadFile(spec.Out)
	if err != nil {
		return fail("the child process ended, and wrote no record of the life; the TestMain of the test binary must call harness.ChildMain: %v", err)
	}
	var rec lifeRecord
	if err := json.Unmarshal(out, &rec); err != nil {
		return fail("decode the record of the life: %v", err)
	}
	if rec.Layers == nil || spec.Load && rec.Live == nil || !spec.Load && (rec.Replay == nil || rec.Live != nil) {
		return fail("the record of the life does not have the states of a life with Load %t", spec.Load)
	}
	return stop, &rec, nil
}
