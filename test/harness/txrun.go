package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/clockcheck"
	"github.com/osmiadb/osmia/test/harness/check/diskfullcheck"
	"github.com/osmiadb/osmia/test/harness/check/jobcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
)

// A run on a server runs the load of batches and queries of a seed through
// the public entries of a server that keeps its data in a data directory.
// The server runs in child processes of the test binary, one life after the
// other, on one data directory:
//
//   - Life 0 runs the setup batch, which creates the tables, and then the
//     workers of the load. Then SIGTERM stops the server.
//   - Life 1 starts the server again on the data directory, and reads every
//     table of the load with a Query. Then SIGTERM stops the server.
//
// The WAL of the server removes the segments whose entries are all in a
// checkpoint, which the server makes after a set amount of entries and at
// its stop. The disk of the server process keeps each removed segment in the
// directory removed-wal of the run. With the small thresholds of the
// test-only build, which the server process turns on, the server makes
// checkpoints while the load runs.
//
// The harness then reads the committed entries from the WAL of the data
// directory and from the removed segments, and checks the history against
// them with CheckTransactions. It also checks each stop with CheckStop, the
// replay of the committed entries from the empty state against the
// checkpoint that the server made at its last stop, with the committed
// entries after it, with CheckReplay, the layers of that state against the
// committed entries with CheckModel, that state with CheckState and
// CheckRemovedKeys, the leader times of the entries with CheckLeaderTime, and
// the online changes of the definitions of the tables with
// CheckOnlineChanges, the analytic queries with CheckAnalytics, the
// columnar projection of each shard, with the .cpart files of the state, with
// checkColumnarShard, and the fence tokens of the requests in the committed
// entries and in that state with CheckFenceTokenLeaks. Then a serial run
// sends the batches again, one at a time, to a new server, and CheckSerial
// and CheckSerialState check it.

// ServerLogLayer is the name of the Journal of a run on a server: the WAL
// in the data directory of the server.
const ServerLogLayer = "server"

// ServerConfig is the configuration of a run on a server.
type ServerConfig struct {
	Seed Seed
	// Root is the directory that holds the directories of the runs, on the
	// disk of the operating system.
	Root string
}

// The directories of the data directory of a server.
const (
	serverWALDir    = "wal"
	serverShardsDir = "shards"
)

// removedWALDir is the directory of a run that keeps the segments that the
// WAL of the server removed.
const removedWALDir = "removed-wal"

// RunServer runs the load of cfg.Seed on a server, checks the record of the
// run, and returns it. A run that finds a violation keeps its record, the
// data directory of the server, and the output of each life in its directory
// under cfg.Root. Result.Kept names that directory.
//
// RunServer returns an error when it cannot run the load or check it, which
// is a defect in the harness or in its environment. Then it also keeps the
// directory of the run, and the error names it.
func RunServer(ctx context.Context, cfg ServerConfig) (*Result, error) {
	if err := os.MkdirAll(cfg.Root, 0o755); err != nil {
		return nil, fmt.Errorf("make the directory of the runs: %w", err)
	}
	dir, err := os.MkdirTemp(cfg.Root, fmt.Sprintf("%s-seed-%s-", ServerLogLayer, cfg.Seed))
	if err != nil {
		return nil, fmt.Errorf("make the directory of the run: %w", err)
	}
	res := &Result{Seed: cfg.Seed, LogLayer: ServerLogLayer}
	if err := runServerLives(ctx, cfg.Seed, dir, res); err != nil {
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return nil, fmt.Errorf("run the seed %s on a server, kept in %s: %w", cfg.Seed, dir, err)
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

// runServerLives runs the lives of a run on a server in the directory dir,
// and checks the record.
func runServerLives(ctx context.Context, seed Seed, dir string, res *Result) error {
	lives := []serverLife{{load: true, small: true}, {small: true, sqlCLIPagination: true, dlqCLI: true, sqlSkipCLI: true}}
	_, err := runServerRun(ctx, serverRun{seed: seed, lives: lives, serial: true, waits: true, includeTTL: true}, dir, res)
	return err
}

// checkServerRun reads the committed entries of the run in the directory
// dir, whose data directory is dataDir, and checks the record of the run in
// res. clean says that the last life of the run ended with the stop that
// SIGTERM asks for, so that the checkpoint of that stop holds every
// committed entry. Then checkServerRun also checks the state of that
// checkpoint, and with serial, it runs the serial run. ends is what the
// lives did.
func checkServerRun(ctx context.Context, dir, dataDir string, res *Result, clean, serial bool, ends workload.LifeEnds, logLines []check.LogLine, authSeed opt.Val[uint64], auth authIdentity, layout sqlmodel.TenantLayout) error {
	return checkServerRunWithSecrets(ctx, dir, dataDir, res, clean, serial, ends, logLines, authSeed, auth, layout, check.SecretWatch{})
}

func checkServerRunWithSecrets(ctx context.Context, dir, dataDir string, res *Result, clean, serial bool, ends workload.LifeEnds, logLines []check.LogLine, authSeed opt.Val[uint64], auth authIdentity, layout sqlmodel.TenantLayout, watch check.SecretWatch) (err error) {
	return checkServerRunWithProbes(ctx, dir, dataDir, res, clean, serial, ends, logLines, authSeed, auth, layout, watch, nil)
}

func checkServerRunWithProbes(ctx context.Context, dir, dataDir string, res *Result, clean, serial bool, ends workload.LifeEnds, logLines []check.LogLine, authSeed opt.Val[uint64], auth authIdentity, layout sqlmodel.TenantLayout, watch check.SecretWatch, drainProbes []drainedProbeRef) (err error) {
	var ops []history.Op
	var tc *check.TxChecker
	var shardCommits []check.NamedBytes
	var encodedCommits []check.NamedBytes
	defer func() {
		if err != nil {
			return
		}
		if ops == nil {
			parsed, herr := history.Ops(res.History)
			if herr != nil {
				err = fmt.Errorf("read the history: %w", herr)
				return
			}
			ops = parsed
		}
		surfaces, serr := buildTokenLeakSurfaces(res, shardCommits, encodedCommits, logLines)
		if serr != nil {
			err = errors.Join(err, fmt.Errorf("encode token-leak surfaces: %w", serr))
			return
		}
		res.Violations = append(res.Violations, check.CheckTokenLeaksWithSecrets(surfaces, watch)...)
		if dirVs, serr := check.ScanDirForTokenLeaksWithSecrets(dir, watch, "admin-token"); serr != nil {
			err = errors.Join(err, fmt.Errorf("scan run directory for token leaks: %w", serr))
			return
		} else {
			res.Violations = append(res.Violations, dirVs...)
		}
		if tc != nil {
			res.Violations = append(res.Violations, tc.CheckOutputLeaksWithSecrets(res.Consumes, logLines, watch)...)
			return
		}
		res.Violations = append(res.Violations, check.CheckOutputLeaksWithSecrets(ops, res.Consumes, logLines, watch)...)
	}()
	mr, err := readMultiCommits(ctx, filepath.Join(dataDir, serverWALDir), filepath.Join(dir, removedWALDir), filepath.Join(dir, "readback"))
	if v, ok := check.EngineFailure(err); ok {
		res.Violations = append(res.Violations, v)
		return nil
	}
	if err != nil {
		if strings.Contains(err.Error(), "CommitLog segment") {
			res.Violations = append(res.Violations, check.ShardViolation("SH-4", "CommitLog verification failed: %v", err))
			return nil
		}
		return err
	}
	globalCommits, shardOf, localOf, _, err := check.BuildEpochCommits(mr.frames)
	if err != nil {
		return err
	}
	res.Commits = globalCommits
	commitsByShard := make(map[ids.ShardID][]history.Commit, len(mr.byShard))
	replayLayers := make(map[ids.ShardID]history.Model, len(mr.byShard))
	shardIDs := make([]ids.ShardID, 0, len(mr.byShard))
	for sid, sb := range mr.byShard {
		commitsByShard[sid] = sb.commits
		replayLayers[sid] = sb.layers
		shardIDs = append(shardIDs, sid)
	}
	slices.Sort(shardIDs)
	for _, sid := range shardIDs {
		sb := mr.byShard[sid]
		if len(sb.commits) == 0 {
			continue
		}
		var cb bytes.Buffer
		if err := writeCommits(&cb, sb.commits); err != nil {
			return err
		}
		encodedCommits = append(encodedCommits, check.NamedBytes{Name: fmt.Sprintf("%s/%s", sid, fileCommits), Data: cb.Bytes()})
		for _, cm := range sb.commits {
			shardCommits = append(shardCommits, check.NamedBytes{Name: fmt.Sprintf("%s/lsn-%d", sid, cm.LSN), Data: cm.Data})
		}
	}
	ops, err = history.Ops(res.History)
	if err != nil {
		return fmt.Errorf("read the history: %w", err)
	}
	tc, err = check.CheckRunTransactions(ops, res.Commits, shardOf, localOf, res.Consumes, res.SpaceWindows, layout, ends.WallClockMovedFromLife, ends.WallClockBackLives, ends.ClockPatternLives, ends.Lives, ends.Events)
	if err != nil {
		return fmt.Errorf("check the history: %w", err)
	}
	res.Violations = append(res.Violations, tc.Violations()...)
	res.Violations = append(res.Violations, tc.CheckAnalytics()...)
	res.Violations = append(res.Violations, check.CheckCatalogSync(mr.frames, ops)...)
	res.Violations = append(res.Violations, check.CheckOnlineChanges(mr.frames, ops, res.SpaceWindows, ends.Lives, ends.Events)...)
	rawJobFrames, err := check.ExtractJobFrames(mr.frames)
	if err != nil {
		return fmt.Errorf("extract job frames: %w", err)
	}
	jf := checkcore.NewFindings(nil, nil)
	if err := jobcheck.Check(jobcheck.Input{
		ShardMap:  shardmap.Default(),
		Layout:    layout,
		RawFrames: rawJobFrames,
		Findings:  jf,
	}); err != nil {
		return fmt.Errorf("check jobs: %w", err)
	}
	res.Violations = append(res.Violations, jf.Violations()...)
	res.Scenes.Add(jf.Scenes())

	globalRB := mr.byShard[shardmap.GlobalID]
	replay := check.Replay{Path: check.PathEmpty, State: globalRB.state}
	if globalRB.refused != nil {
		replay.Error = globalRB.refused.Error()
	}
	res.Replays = []check.Replay{replay}
	m33Layers := replayLayers
	if clean {
		liveStates, liveLayers, colVs, err := openStopAllChecked(dataDir, mr.byShard, true)
		res.Violations = append(res.Violations, colVs...)
		if v, ok := check.EngineFailure(err); ok {
			res.Violations = append(res.Violations, v)
			return nil
		}
		if err != nil {
			res.Violations = append(res.Violations, history.Violation{Check: history.CheckNameReplay, Invariant: "TX-1", Message: fmt.Sprintf("the state that the server kept at its stop does not open, or does not apply the committed entries after it: %v", err)})
		} else {
			m33Layers = liveLayers
			for _, sid := range node.AllShardIDs() {
				sb := mr.byShard[sid]
				shardReplay := check.Replay{Path: check.PathEmpty, State: sb.state}
				if sb.refused != nil {
					shardReplay.Error = sb.refused.Error()
				}
				res.Violations = append(res.Violations, check.CheckReplay(liveStates[sid], []check.Replay{shardReplay})...)
				res.Violations = append(res.Violations, history.CheckModel(sb.commits, liveStates[sid].LSN, liveLayers[sid])...)
				res.Violations = append(res.Violations, check.CheckRemovedKeys(sb.commits, liveStates[sid], liveLayers[sid])...)
			}
			res.Violations = append(res.Violations, check.CheckShardPlacement(liveLayers, commitsByShard)...)
			res.Violations = append(res.Violations, check.CheckShardRowCells(liveLayers)...)
			refVs, matched, err := check.CheckRefKV(filepath.Join(dataDir, node.RefKVDir), liveLayers[shardmap.GlobalID], liveStates[shardmap.GlobalID].LSN)
			if err != nil {
				return err
			}
			res.Violations = append(res.Violations, refVs...)
			res.Scenes.Add(check.Scenes{check.SceneRefKVMatched: uint64(check.BoolInt(matched))})
			merged, mergeVs := check.MergeShardLayers(liveLayers)
			res.Layers = merged
			res.Violations = append(res.Violations, mergeVs...)
			res.Live = liveStates[shardmap.GlobalID]
			res.Violations = append(res.Violations, check.CheckState(res.Layers, layout)...)
			if serial {
				sv, err := checkSerial(ctx, filepath.Join(dir, "serial"), tc, res.Layers, authSeed, auth, layout)
				if err != nil {
					return err
				}
				res.Violations = append(res.Violations, sv...)
			}
		}
	} else {
		res.Violations = append(res.Violations, check.CheckShardPlacement(replayLayers, commitsByShard)...)
		res.Violations = append(res.Violations, check.CheckShardRowCells(replayLayers)...)
	}
	commitOpIdx := make(map[checkcore.CommitRef]int, len(globalCommits))
	commitOpID := make(map[checkcore.CommitRef]int, len(globalCommits))
	commitOps := make(map[checkcore.CommitRef][]int, len(globalCommits))
	for _, cm := range globalCommits {
		ref := checkcore.CommitRef{Shard: shardOf[cm.LSN], LSN: localOf[cm.LSN]}
		if opIdx, ok := tc.CommitOp(cm.LSN); ok && opIdx >= 0 && opIdx < len(ops) {
			commitOpIdx[ref] = opIdx
			commitOpID[ref] = ops[opIdx].ID
		}
		if cands, ok := tc.CommitOps(cm.LSN); ok {
			commitOps[ref] = cands
		}
	}
	m33Vs, m33Scenes, err := checkM33ServerRun(ops, m33Layers, commitsByShard, commitOpIdx, commitOpID, res.SpaceWindows, drainProbes, layout, ends.Lives)
	if err != nil {
		return fmt.Errorf("check M33 invariants: %w", err)
	}
	res.Violations = append(res.Violations, m33Vs...)
	res.Scenes.Add(m33Scenes)
	clockFindings := checkcore.NewFindings(nil, nil)
	clockVs, err := check.CheckClock(clockcheck.Input{
		ShardMap:       shardmap.Default(),
		Layout:         layout,
		CommitsByShard: commitsByShard,
		Ops:            ops,
		History:        res.History,
		Consumes:       res.Consumes,
		CommitOps: func(sid ids.ShardID, lsn logentry.LSN) ([]int, bool) {
			cands, ok := commitOps[checkcore.CommitRef{Shard: sid, LSN: lsn}]
			return cands, ok
		},
		Lives:        ends.Lives,
		Events:       ends.Events,
		TTLDeletions: tc.TTLDeletions(),
		Findings:     clockFindings,
	})
	if err != nil {
		return fmt.Errorf("check clock invariants: %w", err)
	}
	res.Violations = append(res.Violations, clockVs...)
	res.Scenes.Add(clockFindings.Scenes())
	res.Violations = append(res.Violations, check.CheckFenceTokenLeaks(ops, res.Commits, res.Layers)...)
	res.Scenes.Add(check.CountScenes(res.History, res.Commits))
	res.Scenes.Add(check.CountTxScenes(ops, len(res.History)))
	res.Scenes.Add(tc.CountRuleScenes(len(res.History)))
	// l.lifeScenes is the sole authoritative owner of diskfullcheck.SceneNames
	// in server-process runs; strip them here while leaving diskfullcheck and
	// schedulecheck outputs untouched for unit tests and non-process paths.
	txScenes := maps.Clone(tc.Scenes())
	for _, name := range diskfullcheck.SceneNames {
		delete(txScenes, name)
	}
	res.Scenes.Add(txScenes)
	res.Scenes[check.SceneKillAfterPurge] += check.CountKillsAfterPurge(tc, ends.Killed)
	res.Scenes.Add(check.CountAlterScenes(ops, tc, ends.Killed))
	res.Scenes.Add(check.CountLifeScheduledScenes(tc, ends))
	res.Scenes.Add(check.CountLifeConsumerScenes(tc, ends))
	res.Scenes.Add(check.CountLifeScheduleScenes(tc, ends))
	res.Scenes.Add(check.CountOutboxKillScenes(tc, ends))
	return nil
}

// openStopAll opens the state that the server kept for every shard under
// dataDir at its stop, applies any trailing committed entries from byShard, and
// returns each shard's live State and decoded Model. It opens each shard
// once: an open right after the close of the same shard can find the lock of
// its key-value store still held, because a process that the harness forks
// at that moment shares the locked file until it starts its program.
// A violation of the check of the projection of a state (shardStateView) is
// an error.
func openStopAll(dataDir string, byShard map[ids.ShardID]*shardReadBack) (map[ids.ShardID]check.State, map[ids.ShardID]history.Model, error) {
	states, layers, vs, err := openStopAllChecked(dataDir, byShard, false)
	if err == nil && len(vs) > 0 {
		err = fmt.Errorf("the check of the projection of the state that the server kept at its stop found %d violations, the first: %v", len(vs), vs[0])
	}
	return states, layers, err
}

// openStopAllChecked opens the state of every shard as openStopAll does,
// reads the state of each shard with shardStateView, and returns the
// violations of its projection. With columnar, it also checks the columnar
// projection of each shard (check.CheckColumnarShard), with the files of
// its Columnar Store before the open.
func openStopAllChecked(dataDir string, byShard map[ids.ShardID]*shardReadBack, columnar bool) (map[ids.ShardID]check.State, map[ids.ShardID]history.Model, []history.Violation, error) {
	states := make(map[ids.ShardID]check.State, len(node.AllShardIDs()))
	layers := make(map[ids.ShardID]history.Model, len(node.AllShardIDs()))
	var vs []history.Violation
	for _, sid := range node.AllShardIDs() {
		var files check.ColumnarFiles
		if columnar {
			var fvs []history.Violation
			var err error
			if files, fvs, err = check.ReadColumnarFiles(string(sid), node.ShardDir(dataDir, sid)); err != nil {
				return nil, nil, nil, err
			}
			vs = append(vs, fvs...)
		}
		m, err := check.OpenMachine(vfs.OS{}, node.ShardDir(dataDir, sid), nil)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("shard %q: %w", sid, err)
		}
		if byShard != nil {
			if sb := byShard[sid]; sb != nil {
				for _, c := range sb.commits {
					if c.LSN <= m.AppliedLSN() {
						continue
					}
					if err := m.Apply(c.LSN, c.Data); err != nil {
						return nil, nil, nil, errors.Join(fmt.Errorf("shard %q apply committed entry at LSN %d: %w", sid, c.LSN, err), m.Close())
					}
				}
			}
		}
		// A corrupted .cpart file stops the Machine, and a stopped Machine
		// gives no View, so the View of the check of the state opens before
		// the checks that read the files.
		v, err := m.Views().View()
		if err != nil {
			return nil, nil, nil, errors.Join(fmt.Errorf("shard %q: %w", sid, err), m.Close())
		}
		var colErr error
		if columnar {
			var cvs []history.Violation
			cvs, colErr = check.CheckColumnarShard(sid, m.Machine, files)
			vs = append(vs, cvs...)
		}
		ly, lerr := m.Model()
		st, svs, corrupted, serr := shardStateView(sid, v)
		vs = append(vs, svs...)
		verr := v.Close()
		cerr := closeChecked(m, corrupted)
		if err := errors.Join(colErr, serr, verr, lerr, cerr); err != nil {
			return nil, nil, nil, fmt.Errorf("shard %q: %w", sid, err)
		}
		states[sid] = st
		layers[sid] = ly
	}
	return states, layers, vs, nil
}

// serverArgs returns the settings of a server on the data directory dataDir,
// on the address of serverHost, and on a port that the operating system
// chooses.
func serverArgs(dataDir string) []string {
	return []string{"--data-dir", dataDir, "--listen", serverHost() + ":0"}
}

// runServerLife runs life i of a run in the directory dir: it starts a
// server on the data directory dataDir, runs load against its address, and
// stops the server with SIGTERM. It returns how the server ended, and keeps
// the output of the server in dir. The server has the small thresholds of
// the test-only build, and keeps the segments that its WAL removes in the
// directory removedWALDir of dir.
func runServerLife(ctx context.Context, dir string, i int, dataDir string, authSeed opt.Val[uint64], load func(addr string) error) (check.Stop, error) {
	keep := filepath.Join(dir, removedWALDir)
	if err := os.MkdirAll(keep, 0o755); err != nil {
		return check.Stop{}, fmt.Errorf("life %d: make the directory of the removed WAL segments: %w", i, err)
	}
	args := serverArgs(dataDir)
	if authSeed.IsSome() {
		args = append(args, "--auth")
	}
	spec := serverSpec{Args: args, KeepWAL: keep, SmallThresholds: true, AuthBootstrapSeed: authSeed}
	p, err := startServer(ctx, dir, fmt.Sprintf("life-%d.spec.json", i), spec, nil)
	if err != nil {
		return check.Stop{}, fmt.Errorf("life %d: %w", i, err)
	}
	// A server that stopped before it served has no address, and the stop
	// check reports it.
	var loadErr error
	if p.addr != "" {
		loadErr = load(p.addr)
	}
	stop, _, err := endServer(p, dir, i, syscall.SIGTERM)
	if err = errors.Join(loadErr, err); err != nil {
		return check.Stop{}, fmt.Errorf("life %d: %w", i, err)
	}
	return stop, nil
}

// endServer sends sig (when non-zero) to the server process p of life i, waits
// for its exit, keeps its output in dir, and returns how it ended. It also
// reports whether p still ran when sig went out (ran): a process that exited
// before sig stopped by itself, and sig did not begin its stop.
func endServer(p *serverProcess, dir string, i int, sig syscall.Signal) (_ check.Stop, ran bool, _ error) {
	var signalErr error
	if sig != 0 {
		ran, signalErr = p.signalRunning(sig)
	}
	code, killed, err := p.wait()
	if err = errors.Join(signalErr, err); err != nil {
		return check.Stop{}, false, err
	}
	stdout, stderr := p.stdout(), p.stderr()
	for name, out := range map[string]string{"stdout": stdout, "stderr": stderr} {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("life-%d.%s", i, name)), []byte(out), 0o644); err != nil {
			return check.Stop{}, false, fmt.Errorf("keep the %s of the server process: %w", name, err)
		}
	}
	if raceReported([]byte(stderr)) {
		return check.Stop{}, false, fmt.Errorf("the server process of life %d reported a data race; its stderr is kept in %s", i, filepath.Join(dir, fmt.Sprintf("life-%d.stderr", i)))
	}
	if code == childFailed {
		return check.Stop{}, false, fmt.Errorf("the server process could not run the server: %s", strings.TrimSpace(stderr))
	}
	lines, err := check.ParseLogLines([]byte(stdout))
	if err != nil {
		return check.Stop{}, false, fmt.Errorf("the stdout of the server process is not log lines: %w", err)
	}
	if killed {
		return check.Stop{Killed: true, Lines: lines}, ran, nil
	}
	stop := check.Stop{Stopped: code != 0, ExitCode: code, Lines: lines}
	if code != 0 {
		stop.Cause = fmt.Sprintf("the server process of life %d exited with the code %d after %v; its stderr: %s", i, code, sig, strings.TrimSpace(stderr))
	}
	return stop, ran, nil
}

// copySegments copies the WAL segments, the files *.wal, in the directory
// from to the directory into. A directory from that does not exist has no
// segment. Any error reading a listed segment, including fs.ErrNotExist, is
// returned.
func copySegments(from, into string) error {
	return copySegmentsWithOptions(from, into, false, nil)
}

func copySegmentsWithOptions(from, into string, skipMissing bool, beforeRead func(name string)) error {
	entries, err := os.ReadDir(from)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("list the WAL segments in %s: %w", from, err)
	}
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), walSuffix) || !e.Type().IsRegular() {
			continue
		}
		if beforeRead != nil {
			beforeRead(e.Name())
		}
		data, err := os.ReadFile(filepath.Join(from, e.Name()))
		if err != nil {
			if skipMissing && errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return fmt.Errorf("read the WAL segment %s: %w", e.Name(), err)
		}
		if err := os.WriteFile(filepath.Join(into, e.Name()), data, 0o644); err != nil {
			return fmt.Errorf("copy the WAL segment %s: %w", e.Name(), err)
		}
	}
	return nil
}

// liveCopyHooks holds optional callbacks that force archival interleavings
// during copyLiveSegmentsWithHooks. The zero value runs no hooks.
type liveCopyHooks struct {
	beforeReadWALFile     func(name string)
	beforeReadRemovedFile func(name string)
	betweenDirs           func()
}

// copyLiveSegments snapshots WAL segments from a running server whose disk
// keeps removed segments via newKeepDisk(linkInto(removed)).
func copyLiveSegments(walDir, removed, into string) error {
	return copyLiveSegmentsWithHooks(walDir, removed, into, liveCopyHooks{})
}

// copyLiveSegmentsWithHooks copies walDir first and removed second into into:
//
//   - createSegment writes and syncs a .tmp file before atomically renaming it
//     to .wal, so every visible .wal file has a valid header.
//   - segmentWriter stops appending to and syncs seq.wal before creating
//     (seq+1).wal, so only the highest segment in walDir can still be
//     receiving appends.
//   - reclaim.Remover removes closed segments in strictly ascending sequence
//     order, and newKeepDisk (linkInto) links walDir/seq.wal into
//     removed/seq.wal before unlinking walDir/seq.wal.
//
// Copying walDir first (tolerating fs.ErrNotExist only for individual .wal
// files unlinked between os.ReadDir and os.ReadFile) and then removed (without
// tolerating fs.ErrNotExist, overwriting any segment already copied from
// walDir with its sealed immutable copy) guarantees a contiguous 1..S_max
// prefix where every segment below S_max is sealed and complete and every
// commit acknowledged before the copy started is included. Any torn active
// tail on S_max is truncated cleanly by commitlog.Open.
func copyLiveSegmentsWithHooks(walDir, removed, into string, hooks liveCopyHooks) error {
	if err := copySegmentsWithOptions(walDir, into, true, hooks.beforeReadWALFile); err != nil {
		return err
	}
	if hooks.betweenDirs != nil {
		hooks.betweenDirs()
	}
	return copySegmentsWithOptions(removed, into, false, hooks.beforeReadRemovedFile)
}

func scanCopiedCommitLogFrames(ctx context.Context, into string) (_ []commitlog.FrameEntry, err error) {
	cl, err := commitlog.Open(vfs.OS{}, into, commitlog.Options{Gate: gate.New(gate.Config{})})
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("open the copy of the CommitLog: %w", err)
		}
		return nil, fmt.Errorf("open the copy of the CommitLog, which starts at the first entry of the WAL: the WAL dropped segments that the commit order needs, or it is broken: %w", err)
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
		return nil, fmt.Errorf("scan frames of the copy of the CommitLog: %w", err)
	}
	return frames, nil
}

// readLiveCommitLogFrames copies WAL segments from a running server using
// copyLiveSegments, opens the copied CommitLog, and returns all scanned frames.
func readLiveCommitLogFrames(ctx context.Context, walDir, removed, into string) ([]commitlog.FrameEntry, error) {
	if err := os.Mkdir(into, 0o755); err != nil {
		return nil, fmt.Errorf("make the directory of the copy of the WAL: %w", err)
	}
	if err := copyLiveSegments(walDir, removed, into); err != nil {
		return nil, err
	}
	return scanCopiedCommitLogFrames(ctx, into)
}

type shardReadBack struct {
	commits []history.Commit
	state   check.State
	layers  history.Model
	refused error
}

type multiReadBack struct {
	frames  []commitlog.FrameEntry
	byShard map[ids.ShardID]*shardReadBack
}

// readMultiCommits reads all CommitLog frames and per-shard committed entries
// from a stopped server's walDir + removed by copying segments into into
// strictly (never tolerating fs.ErrNotExist on individual files), and replays
// each shard's entries into a fresh empty State Machine.
func readMultiCommits(ctx context.Context, walDir, removed, into string) (_ *multiReadBack, err error) {
	if err := os.Mkdir(into, 0o755); err != nil {
		return nil, fmt.Errorf("make the directory of the copy of the WAL: %w", err)
	}
	for _, from := range []string{removed, walDir} {
		if err := copySegments(from, into); err != nil {
			return nil, err
		}
	}
	frames, err := scanCopiedCommitLogFrames(ctx, into)
	if err != nil {
		return nil, err
	}
	shardFrames, err := bucketFramesByShard(frames)
	if err != nil {
		return nil, err
	}
	byShard := make(map[ids.ShardID]*shardReadBack, len(node.AllShardIDs()))
	for _, sid := range node.AllShardIDs() {
		m, merr := check.NewMachine()
		if merr != nil {
			return nil, merr
		}
		t := &tap{m: m.Machine, applied: m.AppliedLSN()}
		var scErr error
		for _, fe := range shardFrames[sid] {
			if err := ctx.Err(); err != nil {
				scErr = err
				break
			}
			if err := t.Apply(logentry.NewTicket(0, fe.LSN), fe.Data); err != nil {
				scErr = err
				break
			}
		}
		var st check.State
		var ly history.Model
		if scErr == nil {
			st, scErr = check.StateOf(m.Machine)
		}
		if scErr == nil {
			ly, scErr = m.Model()
		}
		if cerr := m.Close(); cerr != nil {
			scErr = errors.Join(scErr, cerr)
		}
		if scErr != nil {
			return nil, fmt.Errorf("read the committed entries of shard %q from the copy of the CommitLog: %w", sid, scErr)
		}
		byShard[sid] = &shardReadBack{
			commits: t.commits,
			state:   st,
			layers:  ly,
			refused: t.refused,
		}
	}
	return &multiReadBack{frames: frames, byShard: byShard}, nil
}

func bucketFramesByShard(frames []commitlog.FrameEntry) (map[ids.ShardID][]commitlog.FrameEntry, error) {
	byShard := make(map[ids.ShardID][]commitlog.FrameEntry, len(node.AllShardIDs()))
	for _, fe := range frames {
		list := byShard[ids.ShardID(fe.ShardID)]
		want := logentry.LSN(len(list) + 1)
		if fe.LSN != want {
			return nil, fmt.Errorf("shard %q frame has LSN %d, want contiguous LSN %d", fe.ShardID, fe.LSN, want)
		}
		byShard[ids.ShardID(fe.ShardID)] = append(list, fe)
	}
	return byShard, nil
}

func buildTokenLeakSurfaces(res *Result, rawCommits, encodedCommits []check.NamedBytes, logLines []check.LogLine) (check.TokenLeakSurfaces, error) {
	surfaces := check.TokenLeakSurfaces{
		Logs: logLines,
	}
	if len(res.History) > 0 {
		var hb bytes.Buffer
		if err := history.WriteHistory(&hb, res.History); err != nil {
			return check.TokenLeakSurfaces{}, fmt.Errorf("encode history: %w", err)
		}
		surfaces.History = append(surfaces.History, check.NamedBytes{Name: fileHistory, Data: hb.Bytes()})
	}
	if len(res.Consumes) > 0 {
		var cb bytes.Buffer
		if err := writeConsumes(&cb, res.Consumes); err != nil {
			return check.TokenLeakSurfaces{}, fmt.Errorf("encode consumes: %w", err)
		}
		surfaces.Consumes = append(surfaces.Consumes, check.NamedBytes{Name: fileConsumes, Data: cb.Bytes()})
	}
	if len(encodedCommits) > 0 || len(rawCommits) > 0 {
		surfaces.Commits = append(surfaces.Commits, encodedCommits...)
		surfaces.Commits = append(surfaces.Commits, rawCommits...)
	} else if len(res.Commits) > 0 {
		var cb bytes.Buffer
		if err := writeCommits(&cb, res.Commits); err != nil {
			return check.TokenLeakSurfaces{}, fmt.Errorf("encode commits: %w", err)
		}
		surfaces.Commits = append(surfaces.Commits, check.NamedBytes{Name: fileCommits, Data: cb.Bytes()})
		for _, cm := range res.Commits {
			surfaces.Commits = append(surfaces.Commits, check.NamedBytes{Name: fmt.Sprintf("lsn-%d", cm.LSN), Data: cm.Data})
		}
	}
	return surfaces, nil
}
