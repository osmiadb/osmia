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
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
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
	mu      sync.Mutex
	applied logentry.LSN
	entries [][]byte
}

func (c *clCollector) AppliedLSN() logentry.LSN {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.applied
}

func (c *clCollector) Apply(lsn logentry.LSN, data []byte) error {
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

func checkCommitLogRecovery(ctx context.Context, disk *vfs.Mem, opts commitlog.Options, shards []string, appended, mustHave, cpCompleted, cpStarted map[string]logentry.LSN) (err error) {
	rec := vfs.NewRecording(disk)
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
		s, err := cl.Shard(id)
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
		nextLSN, err := s.Append(ctx, []byte("after"))
		if err != nil {
			return fmt.Errorf("shard %q Append after crash: %w", id, err)
		}
		if nextLSN != committed+1 {
			return fmt.Errorf("shard %q Append after crash returned LSN %d, want %d", id, nextLSN, committed+1)
		}
		if err := s.WaitCommitted(ctx, nextLSN); err != nil {
			return fmt.Errorf("shard %q WaitCommitted(%d) after crash: %w", id, nextLSN, err)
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
		s, err := cl2.Shard(id)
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
	cl, err := commitlog.Open(rec, commitLogDir, opts)
	if err != nil {
		t.Fatalf("commitlog.Open: %v", err)
	}

	shardIDs := []string{"meta", "shard_0", "shard_1", "shard_idle"}
	handles := make(map[string]*commitlog.ShardLog, len(shardIDs))
	for _, id := range shardIDs {
		s, err := cl.Shard(id)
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
	appendOne := func(id string) error {
		ackMu.Lock()
		next := sc.appended[id] + 1
		sc.appended[id] = next
		ackMu.Unlock()
		lsn, err := handles[id].Append(t.Context(), clPayload(id, next))
		if err != nil {
			return err
		}
		if lsn != next {
			return fmt.Errorf("shard %q got LSN %d, want %d", id, lsn, next)
		}
		return nil
	}
	waitOne := func(id string, lsn logentry.LSN) {
		t.Helper()
		if err := handles[id].WaitCommitted(t.Context(), lsn); err != nil {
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
		if err := appendOne("shard_idle"); err != nil {
			t.Fatal(err)
		}
		waitOne("shard_idle", sc.appended["shard_idle"])
	}
	checkpointOne("shard_idle", 2)

	// Concurrent multi-shard appends across meta, shard_0, shard_1.
	active := []string{"meta", "shard_0", "shard_1"}
	w := testworkers.Start(len(active), func(idx int) error {
		id := active[idx]
		for range 3 {
			lsn, err := func() (logentry.LSN, error) {
				ackMu.Lock()
				next := sc.appended[id] + 1
				sc.appended[id] = next
				ackMu.Unlock()
				return handles[id].Append(t.Context(), clPayload(id, next))
			}()
			if err != nil {
				return err
			}
			if err := handles[id].WaitCommitted(t.Context(), lsn); err != nil {
				return err
			}
			ackMu.Lock()
			sc.acks = append(sc.acks, clAck{shard: id, lsn: lsn, boundary: len(rec.Ops())})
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
		startLSN := map[string]logentry.LSN{}
		for _, id := range active {
			startLSN[id] = sc.appended[id] + 1
			if err := appendOne(id); err != nil {
				t.Fatal(err)
			}
		}
		for _, id := range active {
			waitOne(id, startLSN[id])
		}
	}
	checkpointOne("meta", sc.appended["meta"]-1)
	checkpointOne("shard_0", sc.appended["shard_0"]-1)
	checkpointOne("shard_1", sc.appended["shard_1"]-1)

	// One more round after reclamation so active shards span new segments.
	for _, id := range active {
		if err := appendOne(id); err != nil {
			t.Fatal(err)
		}
		waitOne(id, sc.appended[id])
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
	clRe, err := commitlog.Open(rec, commitLogDir, opts)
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
			if err := checkCommitLogRecovery(t.Context(), disk, opts, shardIDs, sc.appended, mustHave, cpComp, cpStart); err != nil {
				return fmt.Errorf("crash at boundary %d of %d (%v) with %q: %w", b, len(ops), opBefore(ops, b), c.name, err)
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
	vfs.FS
	mu      sync.Mutex
	armed   bool
	blocked bool
	release chan struct{}
}

func (h *hookSyncFS) Create(name string) (vfs.File, error) {
	f, err := h.FS.Create(name)
	if err != nil {
		return nil, err
	}
	return &hookSyncFile{File: f, h: h, name: name}, nil
}

func (h *hookSyncFS) OpenReadWrite(name string) (vfs.File, error) {
	f, err := h.FS.OpenReadWrite(name)
	if err != nil {
		return nil, err
	}
	return &hookSyncFile{File: f, h: h, name: name}, nil
}

type hookSyncFile struct {
	vfs.File
	h    *hookSyncFS
	name string
}

func (f *hookSyncFile) Sync() error {
	if strings.HasSuffix(strings.TrimSuffix(f.name, ".tmp"), ".wal") {
		f.h.mu.Lock()
		block := f.h.armed && !f.h.blocked
		if block {
			f.h.blocked = true
		}
		f.h.mu.Unlock()
		if block {
			<-f.h.release
		}
	}
	return f.File.Sync()
}

func TestCommitLogCrashCheckCatchesDropsSecondShardDefect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		testport.SetDefect("commitlog_drops_second_shard", true)
		defer testport.SetDefect("commitlog_drops_second_shard", false)

		release := make(chan struct{})
		endSync := sync.OnceFunc(func() { close(release) })
		defer endSync()

		rec := vfs.NewRecording(vfs.NewMem())
		hfs := &hookSyncFS{FS: rec, release: release}
		cl, err := commitlog.Open(hfs, commitLogDir, commitlog.Options{})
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

		if _, err := s0.Append(t.Context(), clPayload("meta", 2)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

		hfs.mu.Lock()
		blocked := hfs.blocked
		hfs.mu.Unlock()
		if !blocked {
			t.Fatal("sync hook did not block before queuing second frame")
		}

		// Both entries enter the same group frame while the prior sync is blocked.
		if _, err := s0.Append(t.Context(), clPayload("meta", 3)); err != nil {
			t.Fatal(err)
		}
		if _, err := s1.Append(t.Context(), clPayload("shard_0", 2)); err != nil {
			t.Fatal(err)
		}
		endSync()

		if err := s0.WaitCommitted(t.Context(), 3); err != nil {
			t.Fatal(err)
		}
		if err := s1.WaitCommitted(t.Context(), 2); err != nil {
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
		if err := checkCommitLogRecovery(t.Context(), disk, commitlog.Options{}, []string{"meta", "shard_0"}, appended, mustHave, cp, cp); err == nil {
			t.Fatal("SH-4 crash recovery check passed despite commitlog_drops_second_shard defect")
		}
	})
}

// entriesWithStreamDelete builds n 3-store entries (KV + Stream + Columnar)
// via entries and appends one final entry containing a StreamDelete range
// deletion and a TablePut so stream position retirement is exercised across
// multi-shard crash boundaries alongside Columnar deletes and TTL expiry.
func entriesWithStreamDelete(t testing.TB, n int) [][]byte {
	t.Helper()
	out := entries(t, n)
	del, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: t0.Add(time.Duration(n+1) * time.Millisecond),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: []byte("k_after_sdel"), Value: []byte("ok")},
			logentry.StreamDelete{Stream: 2, Ranges: []logentry.StreamPosRange{{Start: 0, End: 2}}},
		},
	})
	if err != nil {
		t.Fatalf("EncodeEntry StreamDelete: %v", err)
	}
	return append(out, del)
}

func TestCommitLogCrashRecoveryWithStateMachines(t *testing.T) {
	opts := commitlog.Options{SegmentSize: 1024}
	shardIDs := []string{"meta", "shard_0", "shard_1"}
	allEntries := map[string][][]byte{
		"meta":    entries(t, 10),
		"shard_0": entriesWithStreamDelete(t, 18),
		"shard_1": entriesWithStreamDelete(t, 10),
	}
	digests := make(map[string][]statemachine.Digest, len(shardIDs))
	for _, id := range shardIDs {
		digests[id] = replayDigests(t, allEntries[id])
	}

	// Pre-warm each shard with 2 entries so the VFS recording begins on live
	// multi-shard group-commit writes, checkpoints, and columnar steps.
	const warm = 2
	startDisk := vfs.NewMem()
	clWarm, err := commitlog.Open(startDisk, commitLogDir, opts)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range shardIDs {
		s, err := clWarm.Shard(id)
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
	cl, err := commitlog.Open(rec, commitLogDir, opts)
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
		s, err := cl.Shard(id)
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
				id  string
				lsn logentry.LSN
			}
			var batch []pending
			for _, id := range shardIDs {
				idx := nextIdx[id]
				if idx >= targets[id] {
					continue
				}
				lsn, err := handles[id].Append(t.Context(), allEntries[id][idx])
				if err != nil {
					t.Fatal(err)
				}
				nextIdx[id] = idx + 1
				batch = append(batch, pending{id: id, lsn: lsn})
			}
			if len(batch) == 0 {
				break
			}
			for _, p := range batch {
				if err := handles[p.id].WaitCommitted(t.Context(), p.lsn); err != nil {
					t.Fatal(err)
				}
				acks = append(acks, clAck{shard: p.id, lsn: p.lsn, boundary: len(rec.Ops())})
			}
		}
		for _, id := range shardIDs {
			runTo(t, handles[id], machines[id], logentry.LSN(nextIdx[id]))
		}
		kvSteps += runStores(t, liveEx, v)
	}
	steps := 0
	doCheckpoint := func(id string) {
		startB := len(rec.Ops())
		at := logentry.LSN(nextIdx[id])
		checkpoint(t, handles[id], machines[id])
		cps = append(cps, clCheckpoint{shard: id, lsn: at, startBoundary: startB, endBoundary: len(rec.Ops())})
		kvSteps += runStores(t, liveEx, v)
		steps += runSteps(t, machines[id])
	}

	// Phase 1: multi-shard group commit through LSN 6, then flush mixed .cpart
	// on shard_0 and checkpoint shard_1.
	groupBurst(map[string]int{"meta": 6, "shard_0": 6, "shard_1": 6})
	doCheckpoint("shard_0")
	doCheckpoint("shard_1")

	// Phase 2: ColumnarDelete(a) at LSN 9 on all shards, StreamDelete at LSN 11
	// on shard_1, staggered checkpoints and .cpart compaction steps.
	groupBurst(map[string]int{"meta": 10, "shard_0": 12, "shard_1": len(allEntries["shard_1"])})
	doCheckpoint("meta")
	doCheckpoint("shard_0")
	doCheckpoint("shard_1")

	// Phase 3: ColumnarDelete(b) at LSN 15, checkpoint + .cpart removal steps,
	// then ExpireColumnarParts (17) and StreamDelete (19) on shard_0.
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
	if steps == 0 {
		t.Fatalf("recording ran 0 columnar steps across %d ops, want at least 1", len(ops))
	}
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
	var splits atomic.Int64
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

			clRe, err := commitlog.Open(disk, commitLogDir, opts)
			if err != nil {
				return fmt.Errorf("boundary %d (%v) with %q: commitlog.Open: %w", b, opBefore(ops, b), c.name, err)
			}
			for _, id := range shardIDs {
				s, err := clRe.Shard(id)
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
				start, at := m.AppliedLSN(), m.StateLSN()
				if start < cpFloor[id] || start > at || at > committed {
					_ = m.Close()
					_ = clRe.Close()
					return fmt.Errorf("boundary %d shard %q with %q: AppliedLSN=%d with StateLSN=%d, want [%d, %d]", b, id, c.name, start, at, cpFloor[id], committed)
				}
				if start < at {
					splits.Add(1)
				}
				if err := tryRunTo(t.Context(), s, m, at); err != nil {
					_ = m.Close()
					_ = clRe.Close()
					return fmt.Errorf("boundary %d shard %q with %q: tryRunTo(%d): %w", b, id, c.name, at, err)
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
	if splits.Load() == 0 {
		t.Fatalf("checked %d unique crash disks with 0 split-LSN recoveries (AppliedLSN < StateLSN)", disks.Load())
	}
	t.Logf("checked %d unique crash disks across %d boundaries (%d columnar steps, %d split-LSN recoveries)", disks.Load(), len(ops)+1, steps, splits.Load())
}
