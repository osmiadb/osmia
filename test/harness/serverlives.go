package harness

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// reads returns the reads of the life life after the load. After a kill, a
// batch that makes the scheduled events whose time came visible ends them.
func (l *serverLives) reads(life int) []workload.TxOp {
	if len(l.run.lives) > 0 && l.run.lives[0].eventCompact {
		ops := eventCompactFinalReads(l.plan.Tenants)
		if l.run.reads != nil {
			ops = append(ops, l.run.reads()...)
		}
		return ops
	}
	ops := l.plan.FinalReads()
	if l.killed {
		ops = append(ops, workload.PromoteOps(life, l.plan.Tenants)...)
	}
	if l.run.reads != nil {
		ops = append(ops, l.run.reads()...)
	}
	return ops
}

// driver returns the worker of the requests of the setup, of the batches
// after the workers, and of the reads of the last life: one more worker,
// after the workers of the load.
func (l *serverLives) driver() int { return len(l.plan.Workers) }

// The batches that a life sends after the workers of the load, until its
// fault lands.
const (
	// fillerLimit is the most batches that a life sends. A fault that has
	// not landed then is a defect in the plan of the fault.
	fillerLimit = 4000
)

// stopWait is the longest time for which a life waits for the stop of a
// server after the server made an operation of its disk fail. A server
// that still runs then does not stop after the fault, and the harness ends
// it with SIGKILL.
const stopWait = 2 * time.Second

// txLoadEvents returns the least number of the events of the history of the
// setup and the workers of the load: a start and an end of each request. A
// Transaction also has an event for each statement that it sends, which it
// decides while it runs.
func txLoadEvents(l workload.TxLoad) int {
	n := len(l.Setup)
	for _, w := range l.Workers {
		n += len(w.Ops)
	}
	return 2 * n
}

// newServerLives returns the lives of run in the directory dir.
func newServerLives(run serverRun, dir string) (*serverLives, error) {
	layout := sqlmodel.DefaultTenantLayout()
	var auth authIdentity
	if seed, ok := run.authSeed.Get(); ok {
		layout = sqlmodel.AuthTenantLayout()
		var err error
		if auth, err = bootstrapAdminIdentity(seed); err != nil {
			return nil, fmt.Errorf("derive bootstrap admin credential: %w", err)
		}
		for i, life := range run.lives {
			for _, j := range life.clock {
				if j.By < 0 {
					return nil, fmt.Errorf("life %d of an auth run cannot inject backward clock jump %s", i, j.By)
				}
			}
		}
	}
	var plan workload.TxLoad
	switch {
	case run.script != nil:
		var p *workload.Planner
		if run.includeTTL {
			plan, p = workload.NewTxLoadWithTTL(uint64(run.seed), layout)
		} else {
			plan, p = workload.NewTxLoadWithPlanner(uint64(run.seed), layout)
		}
		plan.Workers = []workload.TxWorker{{Entry: history.EntryGRPC, Ops: run.script(plan, p)}}
	case len(run.lives) > 0 && run.lives[0].eventCompact:
		plan = newEventCompactTxLoad(layout)
	case len(run.lives) > 0 && run.lives[0].compactLoad:
		plan = newCrashTxLoad(run.seed, layout)
	case run.includeTTL:
		plan, _ = workload.NewTxLoadWithTTL(uint64(run.seed), layout)
	default:
		plan = workload.NewTxLoad(uint64(run.seed), layout)
	}
	l := &serverLives{
		run: run, dir: dir, dataDir: filepath.Join(dir, "data"), plan: plan, rec: &recorder{},
		auth:   auth,
		layout: layout,
		long:   testport.Enabled && run.seed.Rand(workload.StreamLongBatches).IntN(longBatchesOneIn) == 0,
		scenes: check.Scenes{},
	}
	if run.waits {
		l.plan = l.plan.WithAged()
	}
	if run.noStraddles {
		l.plan = withoutStraddles(l.plan)
	}
	if err := os.MkdirAll(filepath.Join(dir, removedWALDir), 0o755); err != nil {
		return nil, fmt.Errorf("make the directory of the removed WAL segments: %w", err)
	}
	return l, nil
}

// withoutStraddles replaces each interactive Transaction that stays open while
// other requests commit with those requests, recursively: each
// BetweenStraddle and BetweenForced Transaction, and each planned BetweenPlain
// barrier around a DDL op. It also drops the replay that AddKeys pairs with a
// removed Transaction by its idempotency key, as the replay would otherwise run
// alone as a planned Transaction. All other requests keep their order,
// including each inner ALTER and its planned TX_CONFLICT expectation.
func withoutStraddles(plan workload.TxLoad) workload.TxLoad {
	removed := map[string]bool{}
	var unwrap func(ops []workload.TxOp) []workload.TxOp
	unwrap = func(ops []workload.TxOp) []workload.TxOp {
		var out []workload.TxOp
		for _, op := range ops {
			if tx, ok := op.Transaction(); ok {
				key, keyed := tx.Idempotency.Get()
				if keyed && removed[key.Key] {
					continue
				}
				if cont, ok := tx.Continuation.Get(); ok {
					if btw, ok := cont.Between.Get(); ok {
						unwrapPlain := op.Planned && op.FailsWith == ""
						if inner := btw.Match(workload.TxBetweenCases[[]workload.TxOp]{
							FenceRace: func(workload.BetweenFenceRace) []workload.TxOp { return nil },
							Forced:    func(b workload.BetweenForced) []workload.TxOp { return append([]workload.TxOp{b.First}, b.More...) },
							Straddle:  func(b workload.BetweenStraddle) []workload.TxOp { return append([]workload.TxOp{b.First}, b.More...) },
							Plain: func(b workload.BetweenPlain) []workload.TxOp {
								if !unwrapPlain {
									return nil
								}
								return append([]workload.TxOp{b.First}, b.More...)
							},
						}); len(inner) > 0 {
							if keyed {
								removed[key.Key] = true
							}
							out = append(out, unwrap(inner)...)
							continue
						}
					}
				}
			}
			out = append(out, op)
		}
		return out
	}
	workers := make([]workload.TxWorker, len(plan.Workers))
	for i, w := range plan.Workers {
		w.Ops = unwrap(w.Ops)
		workers[i] = w
	}
	plan.Workers = workers
	return plan
}

// runServerRun runs the lives of run in the directory dir, and checks the
// record in res. It returns the number of the jumps of the clock that the
// lives made.
func runServerRun(ctx context.Context, run serverRun, dir string, res *Result) (jumps int, _ error) {
	l, err := newServerLives(run, dir)
	if err != nil {
		return 0, err
	}
	res.Scenes = check.Scenes{}
	var (
		// frames are the WAL frames that the first life wrote.
		frames []frameWrite
		// flipped is the change of a bit that a life made, until a life
		// changes it back.
		flipped *bitChange
		stopSet bool
		// clean says that the last life that ran is the last life of the
		// run, and that SIGTERM stopped it.
		clean bool
		// ends is what the lives did that the checks of the run need.
		ends workload.LifeEnds
	)
	for i, life := range run.lives {
		if life.flip != nil {
			if err := l.cutUntracedFramesBeforeFlip(ctx, i, frames); err != nil {
				return 0, fmt.Errorf("cut the frame that the trace does not have before life %d: %w", i, err)
			}
			c, err := flipFrame(filepath.Join(l.dataDir, serverWALDir), frames, *life.flip)
			if err != nil {
				return 0, fmt.Errorf("change a bit of a committed WAL frame before life %d: %w", i, err)
			}
			flipped = &c
		}
		var changed *engineChange
		if life.engineFlip != nil {
			flip := flipEngine
			if life.flipValue {
				flip = flipEngineValue
			}
			c, err := flip(filepath.Join(l.dataDir, serverShardsDir), *life.engineFlip)
			if err != nil {
				return 0, fmt.Errorf("change a bit of a committed file of the storage engine before life %d: %w", i, err)
			}
			changed, flipped = &c, &c.change
			res.Scenes[check.SceneEngineByteChanged]++
		}
		if life.streamFlip != nil {
			c, err := flipStream(filepath.Join(l.dataDir, serverShardsDir), *life.streamFlip)
			if err != nil {
				return 0, fmt.Errorf("change a bit of a segment of the stream store before life %d: %w", i, err)
			}
			changed, flipped = &c, &c.change
			res.Scenes[SceneStreamByteChanged]++
		}
		if life.cpartFlip != nil {
			c, err := flipCpart(filepath.Join(l.dataDir, serverShardsDir), *life.cpartFlip)
			if err != nil {
				return 0, fmt.Errorf("change a bit of a .cpart file before life %d: %w", i, err)
			}
			changed, flipped = &c, &c.change
			res.Scenes[SceneCpartByteChanged]++
		}
		l.liveChanged = nil
		stop, trace, made, err := l.life(ctx, i, life)
		res.History, res.Consumes, res.SpaceWindows = l.rec.history(), l.rec.consumeHistory(), l.rec.diskSpaceWindows()
		if err != nil {
			return 0, fmt.Errorf("life %d: %w", i, err)
		}
		if l.liveChanged != nil {
			changed, flipped = l.liveChanged, &l.liveChanged.change
			res.Scenes[SceneStreamByteChanged]++
		}
		l.logLines = append(l.logLines, stop.Lines...)
		jumps += made
		var pinnedStart time.Time
		l.clockMu.Lock()
		if i < len(l.lifeClocks) {
			if pin, ok := l.lifeClocks[i].BootPinned(); ok {
				pinnedStart = pin
			}
		}
		l.clockMu.Unlock()
		ends.Starts = append(ends.Starts, pinnedStart)
		res.Scenes.Add(clockScenes(life.clock[:min(made, len(life.clock))], res.History))
		for _, j := range life.clock[:min(made, len(life.clock))] {
			if j.By < 0 {
				ends.Back = append(ends.Back, j)
				l.recordWallClockBack(i)
			}
		}
		for _, st := range life.clockSteps[:min(made, len(life.clockSteps))] {
			if w, ok := st.Kind.(workload.StepWall); ok && w.By < 0 {
				ends.Back = append(ends.Back, workload.ClockJump{At: st.At, By: w.By})
				l.recordWallClockBack(i)
				res.Scenes.Add(clockScenes([]workload.ClockJump{{At: st.At, By: w.By}}, res.History))
			}
		}
		want := life.want
		if changed != nil && stop.Stopped {
			want = events.DataCorrupted(dberr.Msg{}).Event()
		}
		stop.Want = want
		sv := lifeViolations(i, check.CheckStop(stop, history.WindowsForLife(res.SpaceWindows, i)))
		res.Violations = append(res.Violations, sv...)
		if len(sv) == 0 && stop.Stopped {
			for _, name := range stopScenes(Life{Want: want, Disk: life.disk, Flip: life.flip}) {
				res.Scenes[name]++
			}
			for _, name := range storeStopScenes(want, life.disk) {
				res.Scenes[name]++
			}
		}
		if changed != nil {
			vs, err := checkChangedEngine(*changed, stop, res.History, i)
			if err != nil {
				return 0, fmt.Errorf("life %d: %w", i, err)
			}
			res.Violations = append(res.Violations, lifeViolations(i, vs)...)
		}
		what, err := keptSE10Violation(filepath.Join(l.dir, fmt.Sprintf("life-%d.injected", i)))
		if err != nil {
			return 0, fmt.Errorf("life %d: %w", i, err)
		}
		if what != "" {
			res.Violations = append(res.Violations, lifeViolations(i, []history.Violation{{Check: history.CheckNameEngine, Invariant: "SE-10", Message: what}})...)
		}
		if cutTornTail(trace) {
			res.Scenes[check.SceneTornTailCut]++
		}
		res.Scenes[check.SceneSharedSync] += uint64(sharedSyncs(trace))
		if stop.Killed {
			res.Killed++
			ends.Killed = append(ends.Killed, i)
			if killedInGroupCommit(trace) {
				res.Scenes[check.SceneKillInGroupCommit]++
			}
			if killedInCommit(trace) {
				res.Scenes[check.SceneKillInCommit]++
			}
			if killedInCheckpoint(trace) {
				res.Scenes[check.SceneKillInCheckpoint]++
			}
			for _, f := range life.disk {
				switch {
				case f.Kill && f.Step == StepFlush:
					res.Scenes[check.SceneKillInFlush]++
				case f.Kill && f.Step == StepMerge:
					res.Scenes[check.SceneKillInMerge]++
				}
			}
			for _, name := range storeKillScenes(life.disk) {
				res.Scenes[name]++
			}
		}
		if i == 0 {
			frames = frameWrites(trace)
		}
		if !stopSet && (life.want != "" || stop.Stopped || i == len(run.lives)-1) {
			res.Stop, stopSet = stop, true
		}
		if life.restore && flipped != nil {
			if err := flipped.undo(); err != nil {
				return 0, fmt.Errorf("change back the bit of the WAL frame after life %d: %w", i, err)
			}
			flipped = nil
		}
		clean = !stop.Stopped && !stop.Killed && want == ""
		l.killed = stop.Killed
		if stop.Stopped && want == "" {
			// The stop check reports a server that stopped by itself. The
			// lives after it do not run.
			clean = false
			break
		}
	}
	// l.lifeScenes is the sole authoritative owner of serverSceneNames
	// (check.BatchScenes, diskfullcheck.SceneNames, and authcheck.SceneNames)
	// in res.Scenes for server-process runs; checkServerRun strips
	// diskfullcheck.SceneNames from tc.Scenes() so child testport counts are
	// never double-counted with diskfullcheck or schedulecheck.
	l.lifeScenes.mergeInto(res.Scenes)
	res.Scenes.Add(l.scenes)
	res.Violations = append(res.Violations, l.cliViolations...)
	res.Violations = append(res.Violations, l.driveViolations...)
	l.clockMu.Lock()
	ends.WallClockMovedFromLife = l.wallClockMovedFromLife
	ends.WallClockBackLives = maps.Clone(l.wallClockBackLives)
	ends.ClockPatternLives = maps.Clone(l.clockPatternLives)
	ends.Lives = append([]workload.LifeClock(nil), l.lifeClocks...)
	l.clockMu.Unlock()
	ends.Events = l.rec.timings()
	if err := checkServerRunWithProbes(ctx, dir, l.dataDir, res, clean, run.serial, ends, l.logLines, run.authSeed, l.auth, l.layout, check.SecretWatch{}, l.drainProbes); err != nil {
		return jumps, err
	}
	return jumps, nil
}
