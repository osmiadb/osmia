//go:build osmiatest

package recovery_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The scenario of the crash test. The WAL gets crashEntries entries. Before
// the recording, the Machine has the entries up to crashStartAt. In the
// recording, the Machine makes checkpoints at crashCheckpoints, and passes
// each to the WAL, as a node does, and then closes, which flushes the KV
// Store once more. Some entries delete a range of keys, so the KV Store also
// flushes by itself between the checkpoints.
const crashStartAt, crashEntries = 3, 18

var crashCheckpoints = []int{6, 12}

// TestRecoversFromACrashAtEveryBoundaryOfTheCheckpoint records a Machine on
// the WAL, as a node runs them. The Machine applies entries, makes
// checkpoints that let the WAL drop segments, and closes. The test crashes
// the disk at each write and each sync of the recording, with several fates
// of what the disk did not make durable, and checks each disk that these
// crashes leave.
//
// After each crash, the WAL and the Machine open. The Machine starts at the
// LSN of the applied record of its KV Store, and every store is at that LSN:
// the state digest right after Open is the digest of a replay of the entries
// up to that LSN from the empty state. That LSN is at the last checkpoint
// that returned before the crash, or after it. The WAL has every entry that
// it reported as committed before the crash, and every entry after that
// LSN, so the Machine then builds the digest of a replay of every committed
// entry. No crash leaves data that Open reports as corrupted.
//
// The writer of the WAL and the flushes of the stores of the Machine write
// on goroutines of their own, so the recording is not the same in each run.
// When a check fails, the test keeps the recording and the crash in a file.
// TestRecoversFromAKeptCrash checks the crash of such a file again.
func TestRecoversFromACrashAtEveryBoundaryOfTheCheckpoint(t *testing.T) {
	sc := recordScenario(t)
	t.Logf("the recording has %d operations", len(sc.ops))
	for _, want := range []vfs.OpKind{vfs.OpRename, vfs.OpRemove} {
		if !slices.ContainsFunc(sc.ops, func(op vfs.Op) bool {
			return op.Kind == want && (strings.HasSuffix(op.Path, ".cpart") || strings.HasSuffix(op.NewPath, ".cpart"))
		}) {
			t.Fatalf("the recording has no operation of the kind %v on a part of the columnar store", want)
		}
	}
	disks, err := sc.checkEveryCrash(t.Context())
	if err != nil {
		if failed, ok := errors.AsType[*crashFailure](err); ok {
			path, kerr := keepCrash(keepRoot(), sc.kept(failed))
			if kerr != nil {
				t.Errorf("keep the recording of the crash: %v", kerr)
			} else {
				t.Logf("the recording and the crash are in %s; check the crash again with: go test -tags osmiatest ./test/recovery -run '^TestRecoversFromAKeptCrash$' -recording=%s", path, path)
			}
		}
		t.Fatal(err)
	}
	t.Logf("the test checked %d disks for %d crashes", disks, (len(sc.ops)+1)*len(crashes))
	if n := sc.splits.Load(); n == 0 {
		t.Errorf("no crash left a columnar store behind its table / state layer, so the test checks no replay of the columnar store alone")
	} else {
		t.Logf("%d disks started the columnar store before the table / state layer", n)
	}
}

// scenario is one recording of the scenario of the crash test, with what the
// check of a crash needs from it.
type scenario struct {
	rec *vfs.Recording
	ops []vfs.Op
	// acked[i] is the boundary at which the entry at LSN crashStartAt+i+1
	// was committed.
	acked []int
	// checkpointed holds the boundary after which each checkpoint of
	// crashCheckpoints returned.
	checkpointed []int
	// digests[n] is the state digest after the first n entries.
	digests []statemachine.Digest
	// ex runs the background work of the Machines that the checks of the
	// crashes open.
	ex *background.Executor
	// splits counts the disks whose Columnar Store starts before their
	// Table / State layer.
	splits atomic.Int64
}

// recordScenario runs the scenario of the crash test on a new disk, and
// returns its recording.
func recordScenario(t *testing.T) *scenario {
	t.Helper()
	all := entries(t, crashEntries)
	sc := &scenario{digests: replayDigests(t, all), ex: backgroundtest.New(t, clock.Real{})}

	// The recording starts after the first Open of each, so that its
	// boundaries are the boundaries of the writes of the run.
	start := vfs.NewMem()
	l := openWAL(t, start)
	appendCommitted(t, l, all[:crashStartAt]...)
	m := openMachine(t, start, "live")
	runTo(t, l, m, crashStartAt)
	closeMachine(t, m)
	closeWAL(t, l)
	rec := vfs.NewRecording(start)
	sc.rec = rec

	l = openWAL(t, rec)
	// The stores of the Machine run their background work, such as the
	// merges of their files, after each part of the entries and after each
	// checkpoint, so that the recording has their writes.
	v := clock.NewVirtual(clock.Real{})
	liveEx := backgroundtest.New(t, v)
	live, err := openMachineOn(rec, "live", v, liveEx)
	if err != nil {
		t.Fatalf("Open the state machine of the recording: %v", err)
	}
	next, kvSteps := crashStartAt, 0
	applyTo := func(to int) {
		for _, data := range all[next:to] {
			appendCommitted(t, l, data)
			sc.acked = append(sc.acked, len(rec.Ops()))
		}
		runTo(t, l, live, logentry.LSN(to))
		kvSteps += runStores(t, liveEx, v)
		next = to
	}
	steps := 0
	for _, at := range crashCheckpoints {
		applyTo(at)
		checkpoint(t, l, live)
		sc.checkpointed = append(sc.checkpointed, len(rec.Ops()))
		kvSteps += runStores(t, liveEx, v)
		steps += runSteps(t, live)
	}
	if steps == 0 {
		t.Fatalf("the recording runs no step of the columnar store, so it has no replacement of a part")
	}
	if kvSteps == 0 {
		t.Fatalf("the recording runs no step of the KV Store, so it has none of its merges")
	}
	applyTo(crashEntries)
	closeMachine(t, live)
	closeWAL(t, l)
	sc.ops = rec.Ops()
	return sc
}

// recordingBackgroundTime is how long a recording runs the background work
// of its Machines after each part of its entries and after each checkpoint,
// on their virtual clock: long enough for each step that the writes left, at
// the pace of the background work, and far shorter than the age at which the
// stores rewrite their files.
const recordingBackgroundTime = time.Second

// runStores runs the background work of the stores on ex for
// recordingBackgroundTime of v, and returns the number of the steps of the
// KV Stores that ran.
func runStores(t testing.TB, ex *background.Executor, v *clock.Virtual) int {
	t.Helper()
	n := 0
	for name, steps := range backgroundtest.RunFor(t, ex, v, recordingBackgroundTime) {
		if strings.HasPrefix(name, "kv store ") {
			n += steps
		}
	}
	return n
}

// crashes are the crashes of each boundary: a name, and the fates of the
// operations that are not durable at the boundary.
var crashes = func() []namedCrash {
	cs := []namedCrash{
		{"lose what is not durable", func(int) vfs.Crash { return vfs.LoseUnsynced }},
		{"keep what is not durable", func(int) vfs.Crash { return vfs.KeepUnsynced }},
		{"keep each write in half, and lose the names", func(int) vfs.Crash { return tearHalf }},
	}
	for seed := range uint64(3) {
		cs = append(cs, namedCrash{fmt.Sprintf("keep, lose, or tear at random with the seed %d", seed), func(b int) vfs.Crash {
			return randomFate(rand.New(rand.NewPCG(uint64(b), seed)))
		}})
	}
	return cs
}()

// namedCrash is a crash of the test. crash returns the Crash for a boundary.
type namedCrash struct {
	name  string
	crash func(boundary int) vfs.Crash
}

// decidedFate is the fate that a crash decided for the operation at the
// index Op of the recording.
type decidedFate struct {
	Op   int      `json:"op"`
	Fate vfs.Fate `json:"fate"`
}

// crashFailure is the failure of the check of the disk that one crash left.
// Its message is the message of err.
type crashFailure struct {
	boundary int
	// crash is the name of the crash, and fates are the fates that it
	// decided.
	crash string
	fates []decidedFate
	// mustHave and checkpoint are what the check wanted of the disk.
	mustHave   int
	checkpoint int
	err        error
}

func (f *crashFailure) Error() string { return f.err.Error() }

func (f *crashFailure) Unwrap() error { return f.err }

// mustHave returns the LSN of the last entry that the WAL reported as
// committed before the boundary b.
func (sc *scenario) mustHave(b int) int {
	lsn := crashStartAt
	for i, a := range sc.acked {
		if a <= b {
			lsn = crashStartAt + i + 1
		}
	}
	return lsn
}

// checkpoint returns the LSN of the last checkpoint that returned before the
// boundary b, or crashStartAt.
func (sc *scenario) checkpoint(b int) int {
	lsn := crashStartAt
	for i, at := range sc.checkpointed {
		if at <= b {
			lsn = crashCheckpoints[i]
		}
	}
	return lsn
}

// checkEveryCrash crashes the recording at each boundary with each of
// crashes, and checks the recovery from each disk that they leave. It
// returns the number of the disks that it checked. Its error is the
// *crashFailure of the first crash that fails the check, in the order of the
// boundaries and then of crashes.
func (sc *scenario) checkEveryCrash(ctx context.Context) (int64, error) {
	// The check of one disk opens a Machine. Its Table / State layer
	// allocates about 2 MB, and the check keeps nothing of it. With the
	// default setting, the garbage collector then runs one time or more for
	// each disk, and takes up to half of the time of the test. So the heap
	// can grow further between two collections while the checks run.
	gcPercent := debug.SetGCPercent(checkGCPercent)
	defer debug.SetGCPercent(gcPercent)

	// Each crash gets a disk of its own from the recording, and the check
	// opens a WAL and a Machine of its own on it. So the boundaries do not
	// depend on each other, and they run on several goroutines.
	var disks atomic.Int64
	err := testworkers.Each(len(sc.ops)+1, func(b int) error {
		mustHave, checkpoint := sc.mustHave(b), sc.checkpoint(b)
		// Two crashes at one boundary that decide the same fate for each
		// operation leave the same disk, and the check depends only on the
		// disk. So the check runs one time for them. At a boundary where
		// every operation is durable, for example, each crash leaves the
		// same disk.
		checked := map[string]bool{}
		for _, c := range crashes {
			var fates []decidedFate
			decide := c.crash(b)
			disk, err := sc.rec.Crash(b, func(i int, op vfs.Op) vfs.Fate {
				f := decide(i, op)
				fates = append(fates, decidedFate{Op: i, Fate: f})
				return f
			})
			if err != nil {
				return fmt.Errorf("Crash at boundary %d: %w", b, err)
			}
			// The key has every field of each fate.
			key := fmt.Sprintf("%+v", fates)
			if checked[key] {
				continue
			}
			checked[key] = true
			disks.Add(1)
			if err := checkRecovery(ctx, sc.ex, disk, mustHave, checkpoint, sc.digests, &sc.splits); err != nil {
				return &crashFailure{
					boundary: b, crash: c.name, fates: fates, mustHave: mustHave, checkpoint: checkpoint,
					err: fmt.Errorf("crash at boundary %d of %d, after %v, with the fate %q: %w", b, len(sc.ops), opBefore(sc.ops, b), c.name, err),
				}
			}
		}
		return nil
	})
	return disks.Load(), err
}

// randomFate keeps, loses, or tears each operation at random. It keeps or
// loses each change of a name on its own, also in the directory of a Table /
// State layer: no layer relies on a file system that keeps the changes of the
// names in their order.
func randomFate(r *rand.Rand) vfs.Crash {
	return func(_ int, op vfs.Op) vfs.Fate {
		f := vfs.Fate{Keep: r.IntN(2) == 0}
		if op.Kind == vfs.OpWrite && f.Keep && len(op.Data) > 1 && r.IntN(2) == 0 {
			f.Torn = 1 + r.IntN(len(op.Data)-1)
		}
		return f
	}
}

// checkGCPercent is the setting of the garbage collector while the test
// checks the disks: the heap can grow to 5 times the memory in use before a
// collection starts. The default is 2 times.
const checkGCPercent = 400

// tearHalf keeps the first half of each write that is not durable, and loses
// the other operations.
func tearHalf(_ int, op vfs.Op) vfs.Fate {
	if op.Kind == vfs.OpWrite && len(op.Data) > 1 {
		return vfs.Fate{Keep: true, Torn: len(op.Data) / 2}
	}
	return vfs.Fate{}
}

// opBefore describes the operation before the boundary b.
func opBefore(ops []vfs.Op, b int) string {
	if b == 0 {
		return "no operation"
	}
	return ops[b-1].String()
}

// checkRecovery opens the WAL and the Machine on the disk that a crash left,
// with the background work of the Machine on ex.
// The Machine must start at the LSN checkpoint or after it, with every store
// at that LSN: the digest of the replay of the entries up to it. The WAL must
// have the entries up to LSN mustHave, and the Machine must then build the
// digest of the replay of every committed entry from the empty state.
//
// checkRecovery runs on a goroutine that is not the one of the test. So it
// returns each failure, and fails no test.
func checkRecovery(ctx context.Context, ex *background.Executor, disk *vfs.Mem, mustHave, checkpoint int, digests []statemachine.Digest, splits *atomic.Int64) (err error) {
	l, err := openWALOn(disk)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := l.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("Close the WAL: %w", cerr))
		}
	}()
	committed := l.CommittedLSN()
	if int(committed) < mustHave || int(committed) >= len(digests) {
		return fmt.Errorf("the WAL has the entries up to LSN %d, want from LSN %d to LSN %d", committed, mustHave, len(digests)-1)
	}
	m, err := openMachineOn(disk, "live", clock.Real{}, ex)
	if err != nil {
		return fmt.Errorf("open the state machine: %w", err)
	}
	defer func() {
		if cerr := m.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close the state machine: %w", cerr))
		}
	}()
	start, at := m.AppliedLSN(), m.StateLSN()
	if int(start) < checkpoint || start > at || at > committed {
		return fmt.Errorf("the state machine starts at LSN %d with its table / state layer at LSN %d, want from the checkpoint at LSN %d to the last committed LSN %d", start, at, checkpoint, committed)
	}
	if start < at {
		splits.Add(1)
	}
	if err := tryRunTo(ctx, l, m, at); err != nil {
		return fmt.Errorf("run the state machine from LSN %d to the LSN %d of its table / state layer: %w", start, at, err)
	}
	got, err := m.Digest()
	if err != nil {
		return fmt.Errorf("the state machine at its start: %w", err)
	}
	if got != digests[at] {
		return fmt.Errorf("the state machine starts at LSN %d with the digest %s, and the replay up to LSN %d has %s: its stores are not at one LSN", at, got, at, digests[at])
	}
	if err := tryRunTo(ctx, l, m, committed); err != nil {
		return fmt.Errorf("run the state machine from LSN %d: %w", at, err)
	}
	if got, err = m.Digest(); err != nil {
		return fmt.Errorf("the state machine: %w", err)
	}
	if got != digests[committed] {
		return fmt.Errorf("the state machine has the digest %s at LSN %d, and the replay from the empty state has %s", got, committed, digests[committed])
	}
	return nil
}

// openWALOn opens the CommitLog in the directory "wal" on disk.
func openWALOn(disk vfs.FS) (*walHandle, error) {
	cl, err := commitlog.Open(disk, "wal", walOptions)
	if err != nil {
		return nil, fmt.Errorf("open the CommitLog: %w", err)
	}
	l, err := cl.Shard(shardmap.GlobalID)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("open shard %q: %w", shardmap.GlobalID, err), cl.Close())
	}
	return &walHandle{ShardLog: l, cl: cl}, nil
}

// replayDigests returns the state digest after each prefix of entries, from
// the empty state: digests[n] is the digest after the first n entries.
func replayDigests(t testing.TB, entries [][]byte) []statemachine.Digest {
	t.Helper()
	m := openMachine(t, vfs.NewMem(), "replay")
	defer closeMachine(t, m)
	digests := []statemachine.Digest{digestOf(t, m)}
	for i, data := range entries {
		if err := m.Apply(logentry.LSN(i+1), data); err != nil {
			t.Fatalf("Apply the entry at LSN %d: %v", i+1, err)
		}
		digests = append(digests, digestOf(t, m))
	}
	return digests
}

// runSteps runs the background steps of the Columnar Store of m until there
// is none, as a node does.
func runSteps(t testing.TB, m *statemachine.Machine) int {
	t.Helper()
	n := 0
	for {
		st, err := m.PlanColumnarStep()
		if err != nil {
			t.Fatalf("PlanColumnarStep: %v", err)
		}
		if st == nil {
			return n
		}
		err = st.Run()
		if err == nil {
			err = m.CommitColumnarStep(st)
		}
		st.Release()
		if err != nil {
			t.Fatalf("a step of the columnar store: %v", err)
		}
		n++
	}
}
