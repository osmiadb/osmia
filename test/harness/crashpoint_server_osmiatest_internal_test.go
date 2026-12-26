//go:build osmiatest

package harness

import (
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestHashShardDir(t *testing.T) {
	mem := vfs.NewMem()

	exists, digest, ok := hashShardDir(mem, "/missing")
	if exists || !ok || digest != ([32]byte{}) {
		t.Fatalf("missing dir: got (exists=%v, digest=%x, ok=%v), want (false, zero, true)", exists, digest, ok)
	}

	if err := mem.Mkdir("/empty"); err != nil {
		t.Fatal(err)
	}
	emptyExists, emptyDigest1, emptyOK := hashShardDir(mem, "/empty")
	if !emptyExists || !emptyOK {
		t.Fatalf("empty dir: got (exists=%v, ok=%v), want (true, true)", emptyExists, emptyOK)
	}
	_, emptyDigest2, emptyOK2 := hashShardDir(mem, "/empty")
	if !emptyOK2 || emptyDigest1 != emptyDigest2 {
		t.Fatalf("empty dir digest not deterministic: %x vs %x (ok=%v)", emptyDigest1, emptyDigest2, emptyOK2)
	}

	if err := mem.Mkdir("/single"); err != nil {
		t.Fatal(err)
	}
	if err := writeMem(mem, "/single/a.dat", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	singleExists, singleDigest, singleOK := hashShardDir(mem, "/single")
	if !singleExists || !singleOK || singleDigest == emptyDigest1 {
		t.Fatalf("single file: got (exists=%v, digest=%x, ok=%v), empty=%x", singleExists, singleDigest, singleOK, emptyDigest1)
	}

	// Same length modified bytes must produce a different digest.
	if err := mem.Mkdir("/modified_same_len"); err != nil {
		t.Fatal(err)
	}
	if err := writeMem(mem, "/modified_same_len/a.dat", []byte("world")); err != nil {
		t.Fatal(err)
	}
	_, modSameDigest, modSameOK := hashShardDir(mem, "/modified_same_len")
	if !modSameOK || modSameDigest == singleDigest {
		t.Fatalf("modified same-len file did not change digest: %x (ok=%v)", modSameDigest, modSameOK)
	}

	// Different length modified bytes must produce a different digest.
	if err := mem.Mkdir("/modified_diff_len"); err != nil {
		t.Fatal(err)
	}
	if err := writeMem(mem, "/modified_diff_len/a.dat", []byte("hello!")); err != nil {
		t.Fatal(err)
	}
	_, modDiffDigest, modDiffOK := hashShardDir(mem, "/modified_diff_len")
	if !modDiffOK || modDiffDigest == singleDigest {
		t.Fatalf("modified diff-len file did not change digest: %x (ok=%v)", modDiffDigest, modDiffOK)
	}

	// Renamed file with identical bytes must produce a different digest.
	if err := mem.Mkdir("/renamed"); err != nil {
		t.Fatal(err)
	}
	if err := writeMem(mem, "/renamed/b.dat", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	_, renamedDigest, renamedOK := hashShardDir(mem, "/renamed")
	if !renamedOK || renamedDigest == singleDigest {
		t.Fatalf("renamed file did not change digest: %x (ok=%v)", renamedDigest, renamedOK)
	}

	// Empty nested subdir vs populated nested subdir, and creation-order determinism.
	if err := mem.Mkdir("/nested_empty_sub"); err != nil {
		t.Fatal(err)
	}
	if err := mem.Mkdir("/nested_empty_sub/sub"); err != nil {
		t.Fatal(err)
	}
	_, emptySubDigest, emptySubOK := hashShardDir(mem, "/nested_empty_sub")
	if !emptySubOK || emptySubDigest == emptyDigest1 {
		t.Fatalf("empty subdir digest: got %x (ok=%v), empty=%x", emptySubDigest, emptySubOK, emptyDigest1)
	}

	if err := mem.Mkdir("/nested_a"); err != nil {
		t.Fatal(err)
	}
	if err := mem.Mkdir("/nested_a/sub"); err != nil {
		t.Fatal(err)
	}
	if err := writeMem(mem, "/nested_a/z.txt", []byte("z")); err != nil {
		t.Fatal(err)
	}
	if err := writeMem(mem, "/nested_a/sub/f.txt", []byte("sub")); err != nil {
		t.Fatal(err)
	}

	if err := mem.Mkdir("/nested_b"); err != nil {
		t.Fatal(err)
	}
	if err := mem.Mkdir("/nested_b/sub"); err != nil {
		t.Fatal(err)
	}
	if err := writeMem(mem, "/nested_b/sub/f.txt", []byte("sub")); err != nil {
		t.Fatal(err)
	}
	if err := writeMem(mem, "/nested_b/z.txt", []byte("z")); err != nil {
		t.Fatal(err)
	}

	_, nestedADigest, nestedAOK := hashShardDir(mem, "/nested_a")
	_, nestedBDigest, nestedBOK := hashShardDir(mem, "/nested_b")
	if !nestedAOK || !nestedBOK || nestedADigest != nestedBDigest || nestedADigest == emptySubDigest {
		t.Fatalf("nested digests mismatch or unchanged: a=%x (ok=%v), b=%x (ok=%v), emptySub=%x", nestedADigest, nestedAOK, nestedBDigest, nestedBOK, emptySubDigest)
	}

	// Regular file at root is not a shard directory.
	if err := writeMem(mem, "/not_a_dir", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if _, _, fileOK := hashShardDir(mem, "/not_a_dir"); fileOK {
		t.Fatal("expected ok=false when root is a regular file")
	}
}

func TestCheckServerCrashShardCacheEquivalenceAndRaceSafety(t *testing.T) {
	NeedProcesses(t)
	seed := Seed(5)
	sc, stopped, err := recordServerScenario(Context(t), t.TempDir(), seed, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(stopped) > 0 {
		t.Fatalf("recordServerScenario stopped: %v", stopped)
	}

	uncached := &serverScenario{
		disk:              sc.disk,
		rec:               sc.rec,
		consumeMarks:      sc.consumeMarks,
		tenants:           sc.tenants,
		commits:           sc.commits,
		commitsByShard:    sc.commitsByShard,
		frames:            sc.frames,
		shardIDs:          sc.shardIDs,
		replaysByShard:    sc.replaysByShard,
		leaderTimeByShard: sc.leaderTimeByShard,
		maxLeaderByShard:  sc.maxLeaderByShard,
		histCache:         make(map[histMemoKey]*histMemoEntry),
		stateCache:        make(map[crashLSNs]*stateMemoEntry),
		noShardCache:      true,
		noUniqueCache:     true,
		skipProbes:        true,
	}
	sc.skipProbes = true

	totalPoints := len(sc.disk.Ops()) + 1
	var sampled []int
	const targetSamples = 80
	if totalPoints <= targetSamples {
		for b := range totalPoints {
			sampled = append(sampled, b)
		}
	} else {
		for k := range targetSamples {
			b := k * (totalPoints - 1) / (targetSamples - 1)
			if len(sampled) == 0 || sampled[len(sampled)-1] != b {
				sampled = append(sampled, b)
			}
		}
	}

	crasher := sc.disk.NewCrasher()
	for _, b := range sampled {
		fate := fateAt(seed, b)
		gotVs, gotScenes, err := checkServerCrash(Context(t), sc, crasher, b, fate)
		if err != nil {
			t.Fatalf("cached checkServerCrash(%d): %v", b, err)
		}
		wantVs, wantScenes, err := checkServerCrash(Context(t), uncached, crasher, b, fate)
		if err != nil {
			t.Fatalf("uncached checkServerCrash(%d): %v", b, err)
		}
		if !slices.Equal(gotVs, wantVs) {
			t.Fatalf("boundary %d violations differ:\ngot:  %v\nwant: %v", b, gotVs, wantVs)
		}
		if !maps.Equal(gotScenes, wantScenes) {
			t.Fatalf("boundary %d scenes differ: got %v, want %v", b, gotScenes, wantScenes)
		}
	}

	sc.shardMu.Lock()
	cachedCount := len(sc.shardCache)
	sc.shardMu.Unlock()
	if cachedCount == 0 || cachedCount >= len(sampled)*len(sc.shardIDs) {
		t.Fatalf("expected shardCache reuse (0 < %d < %d)", cachedCount, len(sampled)*len(sc.shardIDs))
	}

	// Verify SH-4 frame corruption bypasses shardCache for the affected shard
	// while still matching uncached output identically.
	keepFate := crashFate{name: "keep", crash: func() vfs.Crash { return vfs.KeepUnsynced }}
	lastB := len(sc.disk.Ops())
	var targetFE commitlog.FrameEntry
	var foundTarget bool
	for probe := lastB; probe >= 0 && !foundTarget; probe -= max(1, lastB/10) {
		crashedProbe, perr := sc.disk.Crash(probe, keepFate.crash())
		if perr != nil {
			t.Fatal(perr)
		}
		clProbe, cerr := commitlog.Open(crashedProbe, filepath.Join(crashDataDir, serverWALDir), commitlog.Options{Gate: gate.New(gate.Config{})})
		if cerr != nil {
			continue
		}
		var probeFrames []commitlog.FrameEntry
		_ = clProbe.ScanFrames(Context(t), func(fes []commitlog.FrameEntry) error {
			probeFrames = append(probeFrames, fes...)
			return nil
		})
		_ = clProbe.Close()
		for _, fe := range probeFrames {
			if int(fe.LSN) >= 1 && int(fe.LSN) <= len(sc.commitsByShard[ids.ShardID(fe.ShardID)]) {
				targetFE = fe
				lastB = probe
				foundTarget = true
				break
			}
		}
	}
	if !foundTarget {
		t.Fatal("expected at least one recovered WAL frame in scenario")
	}
	badSID := targetFE.ShardID
	badIdx := slices.Index(sc.shardIDs, ids.ShardID(badSID))
	if badIdx < 0 {
		t.Fatalf("shard %q not in shardIDs", badSID)
	}
	badCommitsByShard := make(map[ids.ShardID][]history.Commit, len(sc.commitsByShard))
	for sid, cs := range sc.commitsByShard {
		badCommitsByShard[sid] = cs
	}
	corrupted := slices.Clone(sc.commitsByShard[ids.ShardID(badSID)])
	corruptedData := slices.Clone(corrupted[targetFE.LSN-1].Data)
	corruptedData[0] ^= 0xff
	corrupted[targetFE.LSN-1].Data = corruptedData
	badCommitsByShard[ids.ShardID(badSID)] = corrupted

	sh4Cached := &serverScenario{
		disk:              sc.disk,
		rec:               sc.rec,
		consumeMarks:      sc.consumeMarks,
		commits:           sc.commits,
		commitsByShard:    badCommitsByShard,
		frames:            sc.frames,
		shardIDs:          sc.shardIDs,
		replaysByShard:    sc.replaysByShard,
		leaderTimeByShard: sc.leaderTimeByShard,
		histCache:         make(map[histMemoKey]*histMemoEntry),
		stateCache:        make(map[crashLSNs]*stateMemoEntry),
		shardCache:        make(map[shardCrashKey]*shardCrashEntry),
		skipProbes:        true,
	}
	sh4Uncached := &serverScenario{
		disk:              sc.disk,
		rec:               sc.rec,
		consumeMarks:      sc.consumeMarks,
		commits:           sc.commits,
		commitsByShard:    badCommitsByShard,
		frames:            sc.frames,
		shardIDs:          sc.shardIDs,
		replaysByShard:    sc.replaysByShard,
		leaderTimeByShard: sc.leaderTimeByShard,
		histCache:         make(map[histMemoKey]*histMemoEntry),
		stateCache:        make(map[crashLSNs]*stateMemoEntry),
		noShardCache:      true,
		noUniqueCache:     true,
		skipProbes:        true,
	}
	gotSH4Vs, gotSH4Scenes, err := checkServerCrash(Context(t), sh4Cached, crasher, lastB, keepFate)
	if err != nil {
		t.Fatalf("sh4 cached checkServerCrash: %v", err)
	}
	wantSH4Vs, wantSH4Scenes, err := checkServerCrash(Context(t), sh4Uncached, crasher, lastB, keepFate)
	if err != nil {
		t.Fatalf("sh4 uncached checkServerCrash: %v", err)
	}
	if !slices.Equal(gotSH4Vs, wantSH4Vs) {
		t.Fatalf("SH-4 violations differ:\ngot:  %v\nwant: %v", gotSH4Vs, wantSH4Vs)
	}
	if !maps.Equal(gotSH4Scenes, wantSH4Scenes) {
		t.Fatalf("SH-4 scenes differ: got %v, want %v", gotSH4Scenes, wantSH4Scenes)
	}
	if !slices.ContainsFunc(gotSH4Vs, func(v history.Violation) bool { return v.Invariant == "SH-4" }) {
		t.Fatalf("expected SH-4 violation, got %v", gotSH4Vs)
	}
	sh4Cached.shardMu.Lock()
	for k := range sh4Cached.shardCache {
		if k.shardIdx == badIdx {
			sh4Cached.shardMu.Unlock()
			t.Fatalf("shard %q with SH-4 mismatch should bypass shardCache", badSID)
		}
	}
	sh4Cached.shardMu.Unlock()

	// Verify parallel -race safety when workers mutate returned Violation slices,
	// including cached non-empty stoppedVs slices.
	stopRec := vfs.NewRecording(vfs.NewMem())
	if err := vfs.MkdirAll(stopRec, filepath.Join(crashDataDir, serverWALDir)); err != nil {
		t.Fatal(err)
	}
	badShardDir := node.ShardDir(crashDataDir, sc.shardIDs[0])
	if err := vfs.MkdirAll(stopRec, badShardDir); err != nil {
		t.Fatal(err)
	}
	f, err := stopRec.Create(filepath.Join(badShardDir, "tables"))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	stopSc := &serverScenario{
		disk:              stopRec,
		rec:               &recorder{},
		commitsByShard:    map[ids.ShardID][]history.Commit{},
		shardIDs:          sc.shardIDs,
		replaysByShard:    map[ids.ShardID][]check.Replay{},
		leaderTimeByShard: map[ids.ShardID][][]history.Violation{},
		histCache:         make(map[histMemoKey]*histMemoEntry),
		stateCache:        make(map[crashLSNs]*stateMemoEntry),
		shardCache:        make(map[shardCrashKey]*shardCrashEntry),
	}
	for _, sid := range sc.shardIDs {
		stopSc.replaysByShard[sid] = []check.Replay{{Path: check.PathEmpty}}
		stopSc.leaderTimeByShard[sid] = [][]history.Violation{{}}
	}
	stopCrasher := stopSc.disk.NewCrasher()
	stopBoundary := len(stopRec.Ops())
	wantStopVs, _, err := checkServerCrash(Context(t), stopSc, stopCrasher, stopBoundary, keepFate)
	if err != nil {
		t.Fatal(err)
	}
	if len(wantStopVs) == 0 {
		t.Fatal("expected non-empty stoppedVs for corrupted shard tables path")
	}
	stopSc.shardMu.Lock()
	stopCached := len(stopSc.shardCache)
	stopSc.shardMu.Unlock()
	if stopCached == 0 {
		t.Fatal("expected stopped shard result to be memoized in shardCache")
	}

	if err := testworkers.EachOn(4, 16, func(i int) error {
		fate := fateAt(seed, lastB)
		vs, _, cerr := checkServerCrash(Context(t), sh4Cached, crasher, lastB, fate)
		if cerr != nil {
			return cerr
		}
		for j := range vs {
			vs[j].Message = fmt.Sprintf("worker-%d: %s", i, vs[j].Message)
		}

		svs, _, serr := checkServerCrash(Context(t), stopSc, stopCrasher, stopBoundary, keepFate)
		if serr != nil {
			return serr
		}
		if !slices.Equal(svs, wantStopVs) {
			return fmt.Errorf("worker %d got mutated/different stoppedVs: %v vs %v", i, svs, wantStopVs)
		}
		for j := range svs {
			svs[j].Message = fmt.Sprintf("worker-%d: %s", i, svs[j].Message)
		}
		return nil
	}); err != nil {
		t.Fatalf("parallel checkServerCrash race/mutation check: %v", err)
	}

	// Confirm cached SH-4 violations remained unmutated after parallel mutations.
	postSH4Vs, _, err := checkServerCrash(Context(t), sh4Cached, crasher, lastB, keepFate)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(postSH4Vs, wantSH4Vs) {
		t.Fatalf("cached violations mutated after parallel workers:\ngot:  %v\nwant: %v", postSH4Vs, wantSH4Vs)
	}
}

func TestHashNodeDiskAndCriticalFates(t *testing.T) {
	shardIDs := node.AllShardIDs()
	a := vfs.NewMem()
	b := vfs.NewMem()
	for _, m := range []*vfs.Mem{a, b} {
		if err := vfs.MkdirAll(m, filepath.Join(crashDataDir, serverWALDir)); err != nil {
			t.Fatal(err)
		}
		if err := writeMem(m, filepath.Join(crashDataDir, serverWALDir, "000001.wal"), []byte("wal-bytes")); err != nil {
			t.Fatal(err)
		}
		s0 := node.ShardDir(crashDataDir, shardIDs[1])
		if err := vfs.MkdirAll(m, s0); err != nil {
			t.Fatal(err)
		}
		if err := writeMem(m, filepath.Join(s0, "state"), []byte("s0")); err != nil {
			t.Fatal(err)
		}
	}
	da, _, _, okA := hashNodeDisk(a, shardIDs)
	db, _, _, okB := hashNodeDisk(b, shardIDs)
	if !okA || !okB || da != db {
		t.Fatalf("identical disks differed: ok=(%v,%v) da=%x db=%x", okA, okB, da, db)
	}
	// Mutating WAL or any shard dir must change the digest.
	if err := writeMem(b, filepath.Join(crashDataDir, serverWALDir, "000002.wal"), []byte("x")); err != nil {
		t.Fatal(err)
	}
	db2, _, _, okB2 := hashNodeDisk(b, shardIDs)
	if !okB2 || db2 == da {
		t.Fatalf("WAL change did not change nodeDiskDigest: %x", db2)
	}

	// Verify critical boundary detection and 4-fate expansion.
	criticalOps := []vfs.Op{
		{Kind: vfs.OpWrite, Path: "/data/shards/meta/tables/0001.manifest.tmp"},
		{Kind: vfs.OpWrite, Path: "/data/shards/shard_0/streams/1/000000.seg.tmp"},
		{Kind: vfs.OpRename, Path: "/a", NewPath: "/b"},
		{Kind: vfs.OpRemove, Path: "/data/wal/000001.wal"},
	}
	for i, op := range criticalOps {
		if !isCriticalCrashOp(op) {
			t.Errorf("criticalOps[%d] (%v) not marked critical", i, op)
		}
		if got := fatesAt(Seed(1), criticalOps, i+1); len(got) != 4 {
			t.Errorf("fatesAt(critical %d) returned %d fates, want 4", i, len(got))
		}
	}
	normalOps := []vfs.Op{
		{Kind: vfs.OpWrite, Path: "/data/wal/000001.wal"},
		{Kind: vfs.OpSync, Path: "/data/wal/000001.wal"},
	}
	for i, op := range normalOps {
		if isCriticalCrashOp(op) {
			t.Errorf("normalOps[%d] (%v) unexpectedly marked critical", i, op)
		}
		if got := fatesAt(Seed(1), normalOps, i+1); len(got) != 1 {
			t.Errorf("fatesAt(normal %d) returned %d fates, want 1", i, len(got))
		}
	}
}

func TestNodeResumptionProbesExerciseAllFiveProbes(t *testing.T) {
	NeedProcesses(t)
	sc, stopped, err := recordServerScenario(Context(t), t.TempDir(), Seed(4), nil)
	if err != nil || len(stopped) > 0 {
		t.Fatalf("recordServerScenario: stopped=%v err=%v", stopped, err)
	}
	ops := sc.disk.Ops()
	keepFate := crashFate{name: "keep", crash: func() vfs.Crash { return vfs.KeepUnsynced }}
	loseFate := crashFate{name: "lose", crash: func() vfs.Crash { return vfs.LoseUnsynced }}

	crasher := sc.disk.NewCrasher()
	// Scan key boundaries across the scenario to check all 5 probes.
	var totalStats probeStats
	checked := 0
	for b := 0; b <= len(ops); b++ {
		if b != 0 && b != len(ops) && (b == 0 || !isCriticalCrashOp(ops[b-1])) {
			continue
		}
		for _, f := range []crashFate{loseFate, keepFate} {
			vs, _, cerr := checkServerCrash(Context(t), sc, crasher, b, f)
			if cerr != nil {
				t.Fatalf("checkServerCrash(%d, %s): %v", b, f.name, cerr)
			}
			for _, v := range vs {
				t.Errorf("boundary %d (%s): %v", b, f.name, v)
			}
			checked++
		}
	}
	sc.uniqueMu.Lock()
	uniqueCount := len(sc.uniqueCache)
	for _, u := range sc.uniqueCache {
		totalStats.runs += u.stats.runs
		totalStats.metaAheadRuns += u.stats.metaAheadRuns
		totalStats.scheduledPromoted += u.stats.scheduledPromoted
		totalStats.consumerRedeliver += u.stats.consumerRedeliver
		totalStats.atomicWriteRechkpts += u.stats.atomicWriteRechkpts
	}
	sc.uniqueMu.Unlock()
	t.Logf("ops=%d checked=%d unique=%d stats=%+v", len(ops), checked, uniqueCount, totalStats)
	if totalStats.metaAheadRuns == 0 {
		t.Errorf("expected at least one Meta-ahead checkpoint boundary (cur < baseVersion), got 0")
	}
	if totalStats.scheduledPromoted == 0 {
		t.Errorf("expected at least one scheduled event promotion in Probe 4, got 0")
	}
	if totalStats.consumerRedeliver == 0 {
		t.Errorf("expected at least one consumer cold-start redelivery (DeliverCount >= 2) in Probe 4, got 0")
	}
	if totalStats.atomicWriteRechkpts == 0 {
		t.Errorf("expected at least one atomic Tx of a row and an event + re-checkpoint in Probe 5, got 0")
	}
}
