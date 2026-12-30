//go:build osmiatest

package harness

import (
	"crypto/sha256"
	binenc "encoding/binary"
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"io"
	"io/fs"
	"path/filepath"
	"slices"
	"sync"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/jobcheck"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
)

// probeMemoKey identifies a distinct node recovery topology for the full
// in-process Node resumption probes: committed LSNs, on-disk checkpointed
// applied LSNs, on-disk checkpointed catalog versions, and torn-tail presence.
type probeMemoKey struct {
	lsns          crashLSNs
	diskStateLSNs crashLSNs
	diskCatVers   crashLSNs
	hasTornTail   bool
}

type probeMemoEntry struct {
	once  sync.Once
	vs    []history.Violation
	stats probeStats
}

// nodeDiskDigest uniquely identifies the physical on-disk state of a crashed
// node across its shared WAL directory and all 10 shard directories.
type nodeDiskDigest [32]byte

type uniqueCrashState struct {
	once        sync.Once
	stoppedVs   []history.Violation
	diskVs      []history.Violation
	lsns        crashLSNs
	watchRowsOK []bool
	tornTails   int
	stats       probeStats
	err         error
}

type shardCrashKey struct {
	shardIdx   int
	dirExists  bool
	dirHash    [32]byte
	firstLSN   logentry.LSN
	frameCount int
	committed  logentry.LSN
}

type shardCrashResult struct {
	stoppedVs    []history.Violation
	vs           []history.Violation
	state        check.State
	layers       history.Model
	diskStateLSN logentry.LSN
	diskCatVer   logentry.LSN
	replayOK     bool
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
	histLen    int
	consumeSig uint64
	spaceSig   [32]byte
	lsns       crashLSNs
}

type histMemoEntry struct {
	once   sync.Once
	vs     []history.Violation
	scenes check.Scenes
	err    error
}

type stateMemoEntry struct {
	once sync.Once
	vs   []history.Violation
}

func (sc *serverScenario) consumesPrefix(b int) ([]history.ConsumeRecord, uint64) {
	all := sc.rec.consumeHistory()
	if len(all) == 0 {
		return nil, 0
	}
	var out []history.ConsumeRecord
	var sig uint64
	for i, rc := range all {
		var m consumeMark
		if i < len(sc.consumeMarks) {
			m = sc.consumeMarks[i]
		}
		if b < m.invoke {
			continue
		}
		if rc.Kind == history.ConsumeSettle && rc.Settle != nil && b < m.done {
			cp := rc
			s := *rc.Settle
			s.Outcome = history.Unknown
			s.Reasons = nil
			cp.Settle = &s
			out = append(out, cp)
			sig = sig*131 + uint64(i+1)*3 + 1
			continue
		}
		if b < m.done {
			continue
		}
		out = append(out, rc)
		sig = sig*131 + uint64(i+1)*3 + 2
	}
	return out, sig
}

func (sc *serverScenario) evalHist(b int, lsns crashLSNs) ([]history.Violation, check.Scenes, error) {
	h := sc.rec.prefix(b)
	consumes, consumeSig := sc.consumesPrefix(b)
	windows, spaceSig := sc.rec.spaceWindowsPrefix(b)
	key := histMemoKey{histLen: len(h), consumeSig: consumeSig, spaceSig: spaceSig, lsns: lsns}
	sc.histMu.Lock()
	entry, ok := sc.histCache[key]
	if !ok {
		entry = &histMemoEntry{}
		sc.histCache[key] = entry
	}
	sc.histMu.Unlock()
	entry.once.Do(func() {
		committedByID := make(map[ids.ShardID]logentry.LSN, len(sc.shardIDs))
		for i, sid := range sc.shardIDs {
			committedByID[sid] = lsns[i]
		}
		var survivingFrames []commitlog.FrameEntry
		for _, fe := range sc.frames {
			if fe.LSN <= committedByID[ids.ShardID(fe.ShardID)] {
				survivingFrames = append(survivingFrames, fe)
			}
		}
		globalCommits, shardOf, localOf, _, err := check.BuildEpochCommits(survivingFrames)
		if err != nil {
			entry.err = err
			return
		}
		ops, err := history.Ops(h)
		if err != nil {
			entry.err = fmt.Errorf("read the history: %w", err)
			return
		}
		tc, err := check.CheckRunTransactions(ops, globalCommits, shardOf, localOf, consumes, windows, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
		if err != nil {
			entry.err = fmt.Errorf("check the history: %w", err)
			return
		}
		var vs []history.Violation
		vs = append(vs, tc.Violations()...)
		vs = append(vs, check.CheckCatalogSync(survivingFrames, ops)...)
		vs = append(vs, check.CheckOnlineChanges(survivingFrames, ops, windows, nil, nil)...)
		rawJobFrames, jerr := check.ExtractJobFrames(survivingFrames)
		if jerr != nil {
			entry.err = fmt.Errorf("extract job frames: %w", jerr)
			return
		}
		jf := checkcore.NewFindings(nil, nil)
		if jerr := jobcheck.Check(jobcheck.Input{
			ShardMap:  shardmap.Default(),
			RawFrames: rawJobFrames,
			Findings:  jf,
		}); jerr != nil {
			entry.err = fmt.Errorf("check job invariants: %w", jerr)
			return
		}
		vs = append(vs, jf.Violations()...)
		commitsByShard := make(map[ids.ShardID][]history.Commit, len(sc.shardIDs))
		for i, sid := range sc.shardIDs {
			commitsByShard[sid] = sc.commitsByShard[sid][:lsns[i]]
		}
		commitOpIdx := make(map[checkcore.CommitRef]int, len(globalCommits))
		commitOpID := make(map[checkcore.CommitRef]int, len(globalCommits))
		for _, cm := range globalCommits {
			if opIdx, ok := tc.CommitOp(cm.LSN); ok && opIdx >= 0 && opIdx < len(ops) {
				ref := checkcore.CommitRef{Shard: shardOf[cm.LSN], LSN: localOf[cm.LSN]}
				commitOpIdx[ref] = opIdx
				commitOpID[ref] = ops[opIdx].ID
			}
		}
		opByID := make(map[int]history.Op, len(ops))
		for _, op := range ops {
			opByID[op.ID] = op
		}
		var probes []drainedProbeRef
		for _, pr := range sc.drainProbes {
			if op, ok := opByID[pr.opID]; ok && op.Ended >= 0 {
				probes = append(probes, pr)
			}
		}
		m33Vs, m33Scenes, merr := checkM33ServerRun(ops, nil, commitsByShard, commitOpIdx, commitOpID, windows, probes, sqlmodel.DefaultTenantLayout(), nil)
		if merr != nil {
			entry.err = fmt.Errorf("check M33 invariants: %w", merr)
			return
		}
		vs = append(vs, m33Vs...)
		entry.vs = vs
		entry.scenes = check.CountScenes(h, globalCommits)
		entry.scenes.Add(jf.Scenes())
		entry.scenes.Add(m33Scenes)
	})
	return entry.vs, entry.scenes, entry.err
}

func (sc *serverScenario) evalState(lsns crashLSNs, committedByShard map[ids.ShardID][]history.Commit, liveStates map[ids.ShardID]check.State, liveLayers map[ids.ShardID]history.Model) []history.Violation {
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

func evalShardState(shardIDs []ids.ShardID, committedByShard map[ids.ShardID][]history.Commit, liveStates map[ids.ShardID]check.State, liveLayers map[ids.ShardID]history.Model) []history.Violation {
	var vs []history.Violation
	for _, sid := range shardIDs {
		vs = append(vs, check.CheckRemovedKeys(committedByShard[sid], liveStates[sid], liveLayers[sid])...)
	}
	if _, found := liveLayers[shardmap.MetaID].Tables[string(keyspace.ShardMapKey())]; found {
		vs = append(vs, check.CheckShardPlacement(liveLayers, committedByShard)...)
	}
	merged, mergeVs := check.MergeShardLayers(liveLayers)
	vs = append(vs, mergeVs...)
	vs = append(vs, check.CheckState(merged, sqlmodel.DefaultTenantLayout())...)
	m33Vs, _, merr := checkM33ServerRun(nil, liveLayers, committedByShard, nil, nil, nil, nil, sqlmodel.DefaultTenantLayout(), nil)
	if merr != nil {
		vs = append(vs, history.Violation{Check: history.CheckNameHistory, Invariant: "OP-3", Message: fmt.Sprintf("check M33 crash state: %v", merr)})
	} else {
		vs = append(vs, m33Vs...)
	}
	return vs
}

func hashShardDir(fsys *vfs.Mem, root string) (exists bool, digest [32]byte, ok bool) {
	var buf [16 << 10]byte
	return hashShardDirBuf(fsys, root, buf[:])
}

func hashShardDirBuf(fsys *vfs.Mem, root string, buf []byte) (exists bool, digest [32]byte, ok bool) {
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
			f, oerr := fsys.Open(p)
			if oerr != nil {
				return false
			}
			_, _ = io.WriteString(h, "F\x00")
			_, _ = io.WriteString(h, rel)
			_, _ = io.WriteString(h, "\x00")
			binenc.LittleEndian.PutUint64(lenBuf[:], uint64(fi.Size()))
			_, _ = h.Write(lenBuf[:])
			_, cerr := io.CopyBuffer(h, f, buf)
			clerr := f.Close()
			if cerr != nil || clerr != nil {
				return false
			}
		}
		return true
	}
	if !walk(root, "") {
		return false, [32]byte{}, false
	}
	h.Sum(digest[:0])
	return true, digest, true
}

// hashNodeDisk hashes /data/wal and all 10 /data/shards/<sid> directories into
// a single deterministic nodeDiskDigest for deduplicating identical crashed
// disk images, and returns the per-shard directory existence and hashes so
// evalUniqueDiskCrash can reuse them without re-walking shard directories.
func hashNodeDisk(fsys *vfs.Mem, shardIDs []ids.ShardID) (digest nodeDiskDigest, shardExists [serverShardCount]bool, shardHashes [serverShardCount][32]byte, ok bool) {
	if len(shardIDs) != serverShardCount {
		return nodeDiskDigest{}, shardExists, shardHashes, false
	}
	var buf [32 << 10]byte
	h := sha256.New()
	walExists, walHash, walOK := hashShardDirBuf(fsys, filepath.Join(crashDataDir, serverWALDir), buf[:])
	if !walOK {
		return nodeDiskDigest{}, shardExists, shardHashes, false
	}
	_, _ = io.WriteString(h, "wal\x00")
	if walExists {
		_, _ = h.Write([]byte{1})
		_, _ = h.Write(walHash[:])
	} else {
		_, _ = h.Write([]byte{0})
	}
	for i, sid := range shardIDs {
		exists, d, sok := hashShardDirBuf(fsys, node.ShardDir(crashDataDir, sid), buf[:])
		if !sok {
			return nodeDiskDigest{}, shardExists, shardHashes, false
		}
		shardExists[i], shardHashes[i] = exists, d
		_, _ = io.WriteString(h, "shard\x00")
		_, _ = io.WriteString(h, string(sid))
		_, _ = io.WriteString(h, "\x00")
		if exists {
			_, _ = h.Write([]byte{1})
			_, _ = h.Write(d[:])
		} else {
			_, _ = h.Write([]byte{0})
		}
	}
	h.Sum(digest[:0])
	return digest, shardExists, shardHashes, true
}
