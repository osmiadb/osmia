//go:build osmiatest

package recovery_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

const commitLogDir = "commitlog"

type clAck struct {
	shard    string
	lsn      logentry.LSN
	boundary int
}

type clCheckpoint struct {
	shard         string
	lsn           logentry.LSN
	startBoundary int
	endBoundary   int
}

type clCollector struct {
	journaltest.NoSnapshots
	mu      sync.Mutex
	applied logentry.LSN
	entries [][]byte
}

func (c *clCollector) AppliedLSN() logentry.LSN {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.applied
}

func (c *clCollector) Apply(ticket logentry.Ticket, data []byte) error {
	lsn := ticket.LSN()
	c.mu.Lock()
	defer c.mu.Unlock()
	if lsn != c.applied+1 {
		return fmt.Errorf("passed LSN %d after %d", lsn, c.applied)
	}
	c.entries = append(c.entries, bytes.Clone(data))
	c.applied = lsn
	return nil
}

func clPayload(shard string, lsn logentry.LSN) []byte {
	return fmt.Appendf(nil, "%s#%d", shard, lsn)
}

func tearOneByteLoseNames(_ int, op vfs.Op) vfs.Fate {
	if op.Kind == vfs.OpWrite && len(op.Data) > 1 {
		return vfs.Fate{Keep: true, Torn: 1}
	}
	if op.Kind == vfs.OpWrite || op.Kind == vfs.OpTruncate {
		return vfs.Fate{Keep: true}
	}
	return vfs.Fate{}
}

type clScenario struct {
	rec         *vfs.Recording
	opts        commitlog.Options
	shards      []string
	appended    map[string]logentry.LSN
	acks        []clAck
	checkpoints []clCheckpoint
}

func (sc *clScenario) mustHaveAt(b int) map[string]logentry.LSN {
	out := make(map[string]logentry.LSN, len(sc.shards))
	for _, a := range sc.acks {
		if a.boundary <= b && a.lsn > out[a.shard] {
			out[a.shard] = a.lsn
		}
	}
	return out
}

func (sc *clScenario) checkpointAt(b int) (completed, started map[string]logentry.LSN) {
	completed = make(map[string]logentry.LSN, len(sc.shards))
	started = make(map[string]logentry.LSN, len(sc.shards))
	for _, cp := range sc.checkpoints {
		if cp.endBoundary <= b && cp.lsn > completed[cp.shard] {
			completed[cp.shard] = cp.lsn
		}
		if cp.startBoundary <= b && cp.lsn > started[cp.shard] {
			started[cp.shard] = cp.lsn
		}
	}
	return completed, started
}

// checkCommitLogRecovery opens the CommitLog on the machine of rec, checks
// what it recovers, appends an entry to each shard, and checks both again
// after a loss of power.
func checkCommitLogRecovery(ctx context.Context, rec *vfs.Recording, opts commitlog.Options, shards []string, appended, mustHave, cpCompleted, cpStarted map[string]logentry.LSN) (err error) {
	opts.Gate = gate.New(gate.Config{})
	cl, err := commitlog.Open(rec, commitLogDir, opts)
	if err != nil {
		return fmt.Errorf("commitlog.Open: %w", err)
	}
	defer func() {
		if cl != nil {
			if cerr := cl.Close(); cerr != nil && !errors.Is(cerr, journal.ErrClosed) {
				err = errors.Join(err, fmt.Errorf("commitlog.Close: %w", cerr))
			}
		}
	}()

	recovered := make(map[string]logentry.LSN, len(shards))
	for _, id := range shards {
		s, err := cl.Shard(ids.ShardID(id))
		if err != nil {
			return fmt.Errorf("Shard(%q): %w", id, err)
		}
		committed := s.CommittedLSN()
		if committed < mustHave[id] || committed > appended[id] {
			return fmt.Errorf("shard %q has CommittedLSN=%d, want in [%d, %d]", id, committed, mustHave[id], appended[id])
		}
		recovered[id] = committed

		from := cpStarted[id]
		col := &clCollector{applied: from}
		if err := journaltest.RunTo(ctx, s, col, committed); err != nil {
			return fmt.Errorf("shard %q RunTo(%d) from %d: %w", id, committed, from, err)
		}
		wantCount := int(committed - from)
		if len(col.entries) != wantCount {
			return fmt.Errorf("shard %q got %d entries after LSN %d, want %d", id, len(col.entries), from, wantCount)
		}
		for i, data := range col.entries {
			lsn := from + logentry.LSN(i+1)
			if want := clPayload(id, lsn); !bytes.Equal(data, want) {
				return fmt.Errorf("shard %q entry at LSN %d = %q, want %q", id, lsn, data, want)
			}
		}

		// If a checkpoint was in flight (cpCompleted[id] < cpStarted[id]),
		// RunTo from cpCompleted[id] must either replay cleanly or fail with ErrDataCorrupted.
		if comp := cpCompleted[id]; comp < from {
			inFlight := &clCollector{applied: comp}
			if ferr := journaltest.RunTo(ctx, s, inFlight, committed); ferr != nil && !errors.Is(ferr, journal.ErrDataCorrupted) {
				return fmt.Errorf("shard %q RunTo from %d (in-flight checkpoint %d) = %w, want nil or ErrDataCorrupted", id, comp, from, ferr)
			}
		}

		// Verify AppliedLSN() < checkpoint either replays or reports ErrDataCorrupted.
		if comp := cpCompleted[id]; comp > 0 {
			behind := &clCollector{applied: comp - 1}
			if berr := journaltest.RunTo(ctx, s, behind, committed); berr != nil && !errors.Is(berr, journal.ErrDataCorrupted) {
				return fmt.Errorf("shard %q RunTo from %d (< checkpoint %d) = %w, want nil or ErrDataCorrupted", id, comp-1, comp, berr)
			}
		}

		// Verify next = committed + 1 and durability across a second crash.
		res, err := s.Append(ctx, []byte("after"))
		if err != nil {
			return fmt.Errorf("shard %q Append after crash: %w", id, err)
		}
		var next logentry.Ticket
		switch v := res.(type) {
		case logentry.Accepted:
			next = v.Ticket
		case logentry.Full:
			return fmt.Errorf("shard %q Append after crash returned Full; expected Accepted", id)
		default:
			return fmt.Errorf("shard %q Append after crash returned unexpected result %T", id, res)
		}
		if next.LSN() != committed+1 {
			return fmt.Errorf("shard %q Append after crash returned LSN %d, want %d", id, next.LSN(), committed+1)
		}
		if err := s.WaitCommitted(ctx, next); err != nil {
			return fmt.Errorf("shard %q WaitCommitted(%d) after crash: %w", id, next.LSN(), err)
		}
	}

	if err := cl.Close(); err != nil {
		cl = nil
		return fmt.Errorf("commitlog.Close before second crash: %w", err)
	}
	cl = nil

	again, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
	if err != nil {
		return fmt.Errorf("second Crash: %w", err)
	}
	opts.Gate = gate.New(gate.Config{})
	cl2, err := commitlog.Open(again, commitLogDir, opts)
	if err != nil {
		return fmt.Errorf("Open after second crash: %w", err)
	}
	defer func() {
		if cerr := cl2.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("Close after second crash: %w", cerr))
		}
	}()
	for _, id := range shards {
		s, err := cl2.Shard(ids.ShardID(id))
		if err != nil {
			return fmt.Errorf("Shard(%q) after second crash: %w", id, err)
		}
		wantCommitted := recovered[id] + 1
		if got := s.CommittedLSN(); got != wantCommitted {
			return fmt.Errorf("shard %q CommittedLSN after second crash = %d, want %d", id, got, wantCommitted)
		}
		from := cpStarted[id]
		col := &clCollector{applied: from}
		if err := journaltest.RunTo(ctx, s, col, wantCommitted); err != nil {
			return fmt.Errorf("shard %q RunTo after second crash: %w", id, err)
		}
		if len(col.entries) == 0 || !bytes.Equal(col.entries[len(col.entries)-1], []byte("after")) {
			return fmt.Errorf("shard %q missing post-crash entry after second crash", id)
		}
	}
	return nil
}

func TestCommitLogRecoversSH4AtEveryCrashBoundary(t *testing.T) {
	opts := commitlog.Options{SegmentSize: 180}
	rec := vfs.NewRecording(vfs.NewMem())
	openOpts := opts
	openOpts.Gate = gate.New(gate.Config{})
	cl, err := commitlog.Open(rec, commitLogDir, openOpts)
	if err != nil {
		t.Fatalf("commitlog.Open: %v", err)
	}

	shardIDs := []string{"meta", "shard_0", "shard_1", "shard_idle"}
	handles := make(map[string]*commitlog.ShardLog, len(shardIDs))
	for _, id := range shardIDs {
		s, err := cl.Shard(ids.ShardID(id))
		if err != nil {
			t.Fatalf("Shard(%q): %v", id, err)
		}
		handles[id] = s
	}

	sc := &clScenario{
		rec:      rec,
		opts:     opts,
		shards:   shardIDs,
		appended: make(map[string]logentry.LSN, len(shardIDs)),
	}
	var ackMu sync.Mutex
	appendOne := func(id string) (logentry.Ticket, error) {
		ackMu.Lock()
		next := sc.appended[id] + 1
		sc.appended[id] = next
		ackMu.Unlock()
		res, err := handles[id].Append(t.Context(), clPayload(id, next))
		if err != nil {
			return logentry.Ticket{}, err
		}
		var ticket logentry.Ticket
		switch v := res.(type) {
		case logentry.Accepted:
			ticket = v.Ticket
		case logentry.Full:
			return logentry.Ticket{}, fmt.Errorf("shard %q Append returned Full; expected Accepted", id)
		default:
			return logentry.Ticket{}, fmt.Errorf("shard %q Append returned unexpected result %T", id, res)
		}
		if ticket.LSN() != next {
			return logentry.Ticket{}, fmt.Errorf("shard %q got LSN %d, want %d", id, ticket.LSN(), next)
		}
		return ticket, nil
	}
	waitOne := func(id string, ticket logentry.Ticket) {
		t.Helper()
		lsn := ticket.LSN()
		if err := handles[id].WaitCommitted(t.Context(), ticket); err != nil {
			t.Fatalf("WaitCommitted(%s, %d): %v", id, lsn, err)
		}
		ackMu.Lock()
		sc.acks = append(sc.acks, clAck{shard: id, lsn: lsn, boundary: len(rec.Ops())})
		ackMu.Unlock()
	}
	checkpointOne := func(id string, lsn logentry.LSN) {
		t.Helper()
		startB := len(rec.Ops())
		if err := handles[id].Checkpointed(lsn); err != nil {
			t.Fatalf("Checkpointed(%s, %d): %v", id, lsn, err)
		}
		sc.checkpoints = append(sc.checkpoints, clCheckpoint{shard: id, lsn: lsn, startBoundary: startB, endBoundary: len(rec.Ops())})
	}

	// Idle shard commits 2 entries and checkpoints them early so its segment is
	// reclaimed later when active shards advance and checkpoint.
	for range 2 {
		ticket, err := appendOne("shard_idle")
		if err != nil {
			t.Fatal(err)
		}
		waitOne("shard_idle", ticket)
	}
	checkpointOne("shard_idle", 2)

	// Concurrent multi-shard appends across meta, shard_0, shard_1.
	active := []string{"meta", "shard_0", "shard_1"}
	w := testworkers.Start(len(active), func(idx int) error {
		id := active[idx]
		for range 3 {
			ticket, err := func() (logentry.Ticket, error) {
				ackMu.Lock()
				next := sc.appended[id] + 1
				sc.appended[id] = next
				ackMu.Unlock()
				res, err := handles[id].Append(t.Context(), clPayload(id, next))
				if err != nil {
					return logentry.Ticket{}, err
				}
				switch v := res.(type) {
				case logentry.Accepted:
					return v.Ticket, nil
				case logentry.Full:
					return logentry.Ticket{}, fmt.Errorf("shard %q Append returned Full; expected Accepted", id)
				default:
					return logentry.Ticket{}, fmt.Errorf("shard %q Append returned unexpected result %T", id, res)
				}
			}()
			if err != nil {
				return err
			}
			if err := handles[id].WaitCommitted(t.Context(), ticket); err != nil {
				return err
			}
			ackMu.Lock()
			sc.acks = append(sc.acks, clAck{shard: id, lsn: ticket.LSN(), boundary: len(rec.Ops())})
			ackMu.Unlock()
		}
		return nil
	})
	if err := w.Wait(); err != nil {
		t.Fatal(err)
	}

	// Burst across all three active shards without waiting in between to
	// exercise multi-shard group commit frames, then checkpoint staggered.
	for range 2 {
		started := map[string]logentry.Ticket{}
		for _, id := range active {
			ticket, err := appendOne(id)
			if err != nil {
				t.Fatal(err)
			}
			started[id] = ticket
		}
		for _, id := range active {
			waitOne(id, started[id])
		}
	}
	checkpointOne("meta", sc.appended["meta"]-1)
	checkpointOne("shard_0", sc.appended["shard_0"]-1)
	checkpointOne("shard_1", sc.appended["shard_1"]-1)

	// One more round after reclamation so active shards span new segments.
	for _, id := range active {
		ticket, err := appendOne(id)
		if err != nil {
			t.Fatal(err)
		}
		waitOne(id, ticket)
	}
	if err := cl.Close(); err != nil {
		t.Fatalf("commitlog.Close: %v", err)
	}

	ops := rec.Ops()
	removedSeg := false
	for _, op := range ops {
		if op.Kind == vfs.OpRemove && strings.HasSuffix(op.Path, ".wal") {
			removedSeg = true
			break
		}
	}
	if !removedSeg {
		t.Fatalf("workload did not reclaim any .wal segment (%d ops)", len(ops))
	}

	// Verify the idle shard's original entries no longer exist on disk, yet
	// reopening recovers committed=2, checkpointed=2, and rejects < 2.
	reopenOpts := opts
	reopenOpts.Gate = gate.New(gate.Config{})
	clRe, err := commitlog.Open(rec, commitLogDir, reopenOpts)
	if err != nil {
		t.Fatalf("reopen after workload: %v", err)
	}
	idleRe, err := clRe.Shard("shard_idle")
	if err != nil {
		t.Fatal(err)
	}
	if got := idleRe.CommittedLSN(); got != 2 {
		t.Fatalf("idle CommittedLSN = %d, want 2", got)
	}
	if err := journaltest.RunTo(t.Context(), idleRe, &clCollector{applied: 1}, 2); !errors.Is(err, journal.ErrDataCorrupted) {
		t.Fatalf("idle Run from 1 (< checkpoint 2) after segment reclamation = %v, want ErrDataCorrupted", err)
	}
	if err := clRe.Close(); err != nil {
		t.Fatal(err)
	}

	allCrashes := append([]namedCrash{}, crashes...)
	allCrashes = append(allCrashes, namedCrash{"tear each write after 1 byte and lose names", func(int) vfs.Crash { return tearOneByteLoseNames }})

	gcPercent := debug.SetGCPercent(checkGCPercent)
	defer debug.SetGCPercent(gcPercent)

	var disks atomic.Int64
	err = testworkers.Each(len(ops)+1, func(b int) error {
		mustHave := sc.mustHaveAt(b)
		cpComp, cpStart := sc.checkpointAt(b)
		checked := map[string]bool{}
		for _, c := range allCrashes {
			var fates []decidedFate
			decide := c.crash(b)
			disk, err := rec.Crash(b, func(i int, op vfs.Op) vfs.Fate {
				f := decide(i, op)
				fates = append(fates, decidedFate{Op: i, Fate: f})
				return f
			})
			if err != nil {
				return fmt.Errorf("Crash at boundary %d: %w", b, err)
			}
			key := fmt.Sprintf("%+v", fates)
			if checked[key] {
				continue
			}
			checked[key] = true
			disks.Add(1)
			if err := checkCommitLogRecovery(t.Context(), vfs.NewRecording(disk), opts, shardIDs, sc.appended, mustHave, cpComp, cpStart); err != nil {
				return fmt.Errorf("crash at boundary %d of %d (%v) with %q: %w", b, len(ops), opBefore(ops, b), c.name, err)
			}
		}
		// The process stops and the operating system runs on, so the restart
		// reads operations that are not durable. With segments of the size of
		// the scenario, the restart writes its entries to new segments. With
		// large ones, it writes them to the last segment.
		for _, size := range []int64{opts.SegmentSize, 1 << 20} {
			stopped, err := rec.At(b)
			if err != nil {
				return fmt.Errorf("stop at boundary %d: %w", b, err)
			}
			if err := checkCommitLogRecovery(t.Context(), stopped, commitlog.Options{SegmentSize: size}, shardIDs, sc.appended, mustHave, cpComp, cpStart); err != nil {
				return fmt.Errorf("stop of the process at boundary %d of %d (%v), and a restart with segments of %d bytes: %w", b, len(ops), opBefore(ops, b), size, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("checked %d unique crash disks across %d recording boundaries", disks.Load(), len(ops)+1)
}

// hookSyncFS blocks the first file Sync until released so a test can queue
// entries from multiple shards into a single group commit frame deterministically.
type hookSyncFS struct {
	vfstest.HookFS
	mu      sync.Mutex
	armed   bool
	blocked bool
	release chan struct{}
}

func newHookSyncFS(fsys vfs.FS, release chan struct{}) *hookSyncFS {
	h := &hookSyncFS{release: release}
	wrap := func(name string, f vfs.File, err error) (vfs.File, error) {
		if err != nil {
			return nil, err
		}
		if !strings.HasSuffix(strings.TrimSuffix(name, ".tmp"), ".wal") {
			return f, nil
		}
		return &vfstest.HookFile{Base: f, OnSync: h.sync}, nil
	}
	h.HookFS = vfstest.HookFS{
		Base: fsys,
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.Create(name)
			return wrap(name, f, err)
		},
		OnOpenReadWrite: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.OpenReadWrite(name)
			return wrap(name, f, err)
		},
	}
	return h
}

func (h *hookSyncFS) sync(base vfs.File) error {
	h.mu.Lock()
	block := h.armed && !h.blocked
	if block {
		h.blocked = true
	}
	h.mu.Unlock()
	if block {
		<-h.release
	}
	return base.Sync()
}

func TestCommitLogCrashCheckCatchesDropsSecondShardDefect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		testport.SetDefect("commitlog_drops_second_shard", true)
		defer testport.SetDefect("commitlog_drops_second_shard", false)

		release := make(chan struct{})
		endSync := sync.OnceFunc(func() { close(release) })
		defer endSync()

		rec := vfs.NewRecording(vfs.NewMem())
		hfs := newHookSyncFS(rec, release)
		cl, err := commitlog.Open(hfs, commitLogDir, commitlog.Options{Gate: gate.New(gate.Config{})})
		if err != nil {
			t.Fatal(err)
		}
		s0, err := cl.Shard("meta")
		if err != nil {
			t.Fatal(err)
		}
		s1, err := cl.Shard("shard_0")
		if err != nil {
			t.Fatal(err)
		}
		// Pre-register both shards before arming the sync barrier.
		appendCommitted(t, s0, clPayload("meta", 1))
		appendCommitted(t, s1, clPayload("shard_0", 1))

		hfs.mu.Lock()
		hfs.armed = true
		hfs.mu.Unlock()

		journaltest.MustAppend(t, t.Context(), s0, clPayload("meta", 2))
		synctest.Wait()

		hfs.mu.Lock()
		blocked := hfs.blocked
		hfs.mu.Unlock()
		if !blocked {
			t.Fatal("sync hook did not block before queuing second frame")
		}

		// Both entries enter the same group frame while the prior sync is blocked.
		meta3 := journaltest.MustAppend(t, t.Context(), s0, clPayload("meta", 3))
		shard2 := journaltest.MustAppend(t, t.Context(), s1, clPayload("shard_0", 2))
		endSync()

		if err := s0.WaitCommitted(t.Context(), meta3); err != nil {
			t.Fatal(err)
		}
		if err := s1.WaitCommitted(t.Context(), shard2); err != nil {
			t.Fatal(err)
		}
		if err := cl.Close(); err != nil {
			t.Fatal(err)
		}

		disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
		if err != nil {
			t.Fatal(err)
		}
		appended := map[string]logentry.LSN{"meta": 3, "shard_0": 2}
		mustHave := map[string]logentry.LSN{"meta": 3, "shard_0": 2}
		cp := map[string]logentry.LSN{}
		if err := checkCommitLogRecovery(t.Context(), vfs.NewRecording(disk), commitlog.Options{}, []string{"meta", "shard_0"}, appended, mustHave, cp, cp); err == nil {
			t.Fatal("SH-4 crash recovery check passed despite commitlog_drops_second_shard defect")
		}
	})
}

func TestCommitLogCrashRecoveryWithStateMachines(t *testing.T) {
	opts := commitlog.Options{SegmentSize: 1024}
	shardIDs := []string{"meta", "shard_0", "shard_1"}
	allEntries := map[string][][]byte{
		"meta":    entries(t, 10),
		"shard_0": entries(t, 18),
		"shard_1": entries(t, 10),
	}
	digests := make(map[string][]statemachine.Digest, len(shardIDs))
	for _, id := range shardIDs {
		digests[id] = replayDigests(t, allEntries[id])
	}

	// Pre-warm each shard with 2 entries so the VFS recording begins on live
	// multi-shard group-commit writes and checkpoints.
	const warm = 2
	startDisk := vfs.NewMem()
	warmOpts := opts
	warmOpts.Gate = gate.New(gate.Config{})
	clWarm, err := commitlog.Open(startDisk, commitLogDir, warmOpts)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range shardIDs {
		s, err := clWarm.Shard(ids.ShardID(id))
		if err != nil {
			t.Fatal(err)
		}
		m := openMachine(t, startDisk, filepath.Join("shards", id))
		appendCommitted(t, s, allEntries[id][:warm]...)
		runTo(t, s, m, warm)
		closeMachine(t, m)
	}
	if err := clWarm.Close(); err != nil {
		t.Fatal(err)
	}

	rec := vfs.NewRecording(startDisk)
	liveOpts := opts
	liveOpts.Gate = gate.New(gate.Config{})
	cl, err := commitlog.Open(rec, commitLogDir, liveOpts)
	if err != nil {
		t.Fatal(err)
	}
	handles := make(map[string]*commitlog.ShardLog, len(shardIDs))
	machines := make(map[string]*statemachine.Machine, len(shardIDs))
	nextIdx := make(map[string]int, len(shardIDs))
	// The stores of the Machines run their background work on one
	// executor, as the stores of a node do, after the entries of each burst
	// and after each checkpoint, so that the recording has their writes.
	v := clock.NewVirtual(clock.Real{})
	liveEx := backgroundtest.New(t, v)
	kvSteps := 0
	for _, id := range shardIDs {
		s, err := cl.Shard(ids.ShardID(id))
		if err != nil {
			t.Fatal(err)
		}
		handles[id] = s
		if machines[id], err = openMachineOn(rec, filepath.Join("shards", id), v, liveEx); err != nil {
			t.Fatalf("open the state machine of %s: %v", id, err)
		}
		nextIdx[id] = warm
	}

	var acks []clAck
	var cps []clCheckpoint
	for _, id := range shardIDs {
		acks = append(acks, clAck{shard: id, lsn: warm, boundary: 0})
	}
	// groupBurst appends one entry to every shard in target still below its
	// target index without waiting in between, exercising multi-shard group
	// commit frames, then waits for all appended entries in that round.
	groupBurst := func(targets map[string]int) {
		for {
			type pending struct {
				id     string
				ticket logentry.Ticket
			}
			var batch []pending
			for _, id := range shardIDs {
				idx := nextIdx[id]
				if idx >= targets[id] {
					continue
				}
				ticket := journaltest.MustAppend(t, t.Context(), handles[id], allEntries[id][idx])
				nextIdx[id] = idx + 1
				batch = append(batch, pending{id: id, ticket: ticket})
			}
			if len(batch) == 0 {
				break
			}
			for _, p := range batch {
				if err := handles[p.id].WaitCommitted(t.Context(), p.ticket); err != nil {
					t.Fatal(err)
				}
				acks = append(acks, clAck{shard: p.id, lsn: p.ticket.LSN(), boundary: len(rec.Ops())})
			}
		}
		for _, id := range shardIDs {
			runTo(t, handles[id], machines[id], logentry.LSN(nextIdx[id]))
		}
		kvSteps += runStores(t, liveEx, v)
	}
	doCheckpoint := func(id string) {
		startB := len(rec.Ops())
		at := logentry.LSN(nextIdx[id])
		checkpoint(t, handles[id], machines[id])
		cps = append(cps, clCheckpoint{shard: id, lsn: at, startBoundary: startB, endBoundary: len(rec.Ops())})
		kvSteps += runStores(t, liveEx, v)
	}

	// Phase 1: multi-shard group commit through LSN 6, then checkpoint
	// shard_0 and shard_1.
	groupBurst(map[string]int{"meta": 6, "shard_0": 6, "shard_1": 6})
	doCheckpoint("shard_0")
	doCheckpoint("shard_1")

	// Phase 2: the StreamDelete at LSN 9 retires segments on all shards,
	// with staggered checkpoints that remove them.
	groupBurst(map[string]int{"meta": 10, "shard_0": 12, "shard_1": len(allEntries["shard_1"])})
	doCheckpoint("meta")
	doCheckpoint("shard_0")
	doCheckpoint("shard_1")

	// Phase 3: the drop of stream 3 at LSN 15 and a checkpoint on shard_0,
	// then the StreamDelete at LSN 17 on shard_0.
	groupBurst(map[string]int{"meta": 10, "shard_0": 16, "shard_1": len(allEntries["shard_1"])})
	doCheckpoint("shard_0")
	groupBurst(map[string]int{"meta": 10, "shard_0": len(allEntries["shard_0"]), "shard_1": len(allEntries["shard_1"])})

	for _, id := range shardIDs {
		closeMachine(t, machines[id])
	}
	if err := cl.Close(); err != nil {
		t.Fatal(err)
	}

	ops := rec.Ops()
	if kvSteps == 0 {
		t.Fatalf("recording ran 0 steps of the KV Stores across %d ops, so it has none of their merges", len(ops))
	}
	removedSeg := false
	for _, op := range ops {
		if op.Kind == vfs.OpRemove && strings.HasSuffix(op.Path, ".wal") {
			removedSeg = true
			break
		}
	}
	if !removedSeg {
		t.Fatalf("recording did not reclaim any .wal segment (%d ops)", len(ops))
	}

	allCrashes := append([]namedCrash{}, crashes...)
	allCrashes = append(allCrashes, namedCrash{"tear each write after 1 byte and lose names", func(int) vfs.Crash { return tearOneByteLoseNames }})

	gcPercent := debug.SetGCPercent(checkGCPercent)
	defer debug.SetGCPercent(gcPercent)

	var disks atomic.Int64
	ex := backgroundtest.New(t, clock.Real{})
	err = testworkers.Each(len(ops)+1, func(b int) error {
		mustHave := make(map[string]logentry.LSN, len(shardIDs))
		for _, a := range acks {
			if a.boundary <= b && a.lsn > mustHave[a.shard] {
				mustHave[a.shard] = a.lsn
			}
		}
		cpFloor := make(map[string]logentry.LSN, len(shardIDs))
		for _, cp := range cps {
			if cp.endBoundary <= b && cp.lsn > cpFloor[cp.shard] {
				cpFloor[cp.shard] = cp.lsn
			}
		}
		checked := map[string]bool{}
		for _, c := range allCrashes {
			var fates []decidedFate
			decide := c.crash(b)
			disk, err := rec.Crash(b, func(i int, op vfs.Op) vfs.Fate {
				f := decide(i, op)
				fates = append(fates, decidedFate{Op: i, Fate: f})
				return f
			})
			if err != nil {
				return fmt.Errorf("Crash at boundary %d: %w", b, err)
			}
			key := fmt.Sprintf("%+v", fates)
			if checked[key] {
				continue
			}
			checked[key] = true
			disks.Add(1)

			reOpts := opts
			reOpts.Gate = gate.New(gate.Config{})
			clRe, err := commitlog.Open(disk, commitLogDir, reOpts)
			if err != nil {
				return fmt.Errorf("boundary %d (%v) with %q: commitlog.Open: %w", b, opBefore(ops, b), c.name, err)
			}
			for _, id := range shardIDs {
				s, err := clRe.Shard(ids.ShardID(id))
				if err != nil {
					_ = clRe.Close()
					return fmt.Errorf("boundary %d shard %q: Shard: %w", b, id, err)
				}
				committed := s.CommittedLSN()
				if committed < mustHave[id] || int(committed) >= len(digests[id]) {
					_ = clRe.Close()
					return fmt.Errorf("boundary %d shard %q with %q: CommittedLSN=%d, want [%d, %d]", b, id, c.name, committed, mustHave[id], len(digests[id])-1)
				}
				m, err := openMachineOn(disk, filepath.Join("shards", id), clock.Real{}, ex)
				if err != nil {
					_ = clRe.Close()
					return fmt.Errorf("boundary %d shard %q with %q: statemachine.Open: %w", b, id, c.name, err)
				}
				at := m.AppliedLSN()
				if at < cpFloor[id] || at > committed {
					_ = m.Close()
					_ = clRe.Close()
					return fmt.Errorf("boundary %d shard %q with %q: AppliedLSN=%d, want [%d, %d]", b, id, c.name, at, cpFloor[id], committed)
				}
				got, err := m.Digest()
				if err != nil {
					_ = m.Close()
					_ = clRe.Close()
					return fmt.Errorf("boundary %d shard %q: Digest(%d): %w", b, id, at, err)
				}
				if got != digests[id][at] {
					_ = m.Close()
					_ = clRe.Close()
					return fmt.Errorf("boundary %d shard %q with %q: initial digest mismatch at LSN %d", b, id, c.name, at)
				}
				if err := tryRunTo(t.Context(), s, m, committed); err != nil {
					_ = m.Close()
					_ = clRe.Close()
					return fmt.Errorf("boundary %d shard %q with %q: tryRunTo(%d): %w", b, id, c.name, committed, err)
				}
				got, err = m.Digest()
				if err != nil {
					_ = m.Close()
					_ = clRe.Close()
					return fmt.Errorf("boundary %d shard %q: Digest(%d): %w", b, id, committed, err)
				}
				if got != digests[id][committed] {
					_ = m.Close()
					_ = clRe.Close()
					return fmt.Errorf("boundary %d shard %q with %q: final digest mismatch at LSN %d", b, id, c.name, committed)
				}
				if err := m.Close(); err != nil {
					_ = clRe.Close()
					return fmt.Errorf("boundary %d shard %q: machine.Close: %w", b, id, err)
				}
			}
			if err := clRe.Close(); err != nil {
				return fmt.Errorf("boundary %d: commitlog.Close: %w", b, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if disks.Load() <= int64(len(ops)+1) {
		t.Fatalf("checked only %d unique crash disks across %d boundaries, want torn/random fates to exercise distinct states", disks.Load(), len(ops)+1)
	}
	t.Logf("checked %d unique crash disks across %d boundaries", disks.Load(), len(ops)+1)
}
