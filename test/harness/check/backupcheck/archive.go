package backupcheck

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"path"
	"path/filepath"
	"slices"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/test/harness/archive"
)

type parsedArchive struct {
	dest      archive.Destination
	dbID      ids.DatabaseID
	snap      archive.Snapshot
	window    archive.RestorableRange
	bases     map[ids.ShardID]archive.ShardSnapshot
	allFrames map[ids.ShardID][]archive.WALFrame
	snapWAL   map[ids.ShardID][]archive.WALFrame
}

type smPoint struct {
	time backupfmt.UnixNanos
	sm   shardmap.Map
}

func parseArchive(objs map[string][]byte, target opt.Val[backupfmt.UnixNanos]) (*parsedArchive, error) {
	if len(objs) == 0 {
		return nil, errors.New("empty archive")
	}
	destOpt, findings := archive.Read(objs)
	if len(findings) > 0 {
		return nil, fmt.Errorf("archive finding: %s", findings[0])
	}
	dest, ok := destOpt.Get()
	if !ok {
		return nil, errors.New("archive has no readable destination log")
	}
	restRange, ok := dest.Restorable().Get()
	if !ok {
		return nil, errors.New("archive has no restorable commit")
	}
	var lookup archive.LookupResult
	if req, hasTarget := target.Get(); hasTarget {
		if req < restRange.First || req > restRange.Last {
			return nil, fmt.Errorf("target %d outside [%d, %d]", req, restRange.First, restRange.Last)
		}
		lookup = dest.At(req)
	} else {
		lookup = dest.Latest()
	}
	var snap archive.Snapshot
	switch r := lookup.(type) {
	case archive.Snapshot:
		snap = r
	case archive.OutsideRetention:
		return nil, fmt.Errorf("target %d outside retention (%s)", r.Time, r.Reason)
	case archive.NotRestorable:
		return nil, fmt.Errorf("target %d is not restorable: %s", r.Time, r.Reason)
	case archive.NoRestorable:
		return nil, errors.New("archive has no restorable commit")
	default:
		return nil, fmt.Errorf("unexpected archive lookup result %T", r)
	}
	bases := make(map[ids.ShardID]archive.ShardSnapshot, len(snap.Shards))
	snapWAL := make(map[ids.ShardID][]archive.WALFrame, len(snap.Shards))
	for _, s := range snap.Shards {
		bases[s.ShardID] = s
		snapWAL[s.ShardID] = s.WAL
	}
	byShardLSN := map[ids.ShardID]map[logentry.LSN]archive.WALFrame{}
	for _, ci := range dest.OpenCommits() {
		for _, cf := range ci.Frames {
			if byShardLSN[cf.ShardID] == nil {
				byShardLSN[cf.ShardID] = map[logentry.LSN]archive.WALFrame{}
			}
			byShardLSN[cf.ShardID][cf.Frame.Meta.LSN] = cf.Frame
		}
	}
	allFrames := make(map[ids.ShardID][]archive.WALFrame, len(byShardLSN))
	for sid, m := range byShardLSN {
		frames := make([]archive.WALFrame, 0, len(m))
		for _, fr := range m {
			frames = append(frames, fr)
		}
		slices.SortFunc(frames, func(a, b archive.WALFrame) int {
			return cmp.Compare(a.Meta.LSN, b.Meta.LSN)
		})
		allFrames[sid] = frames
	}
	return &parsedArchive{
		dest:      dest,
		dbID:      dest.Identity().DatabaseID(),
		snap:      snap,
		window:    restRange,
		bases:     bases,
		allFrames: allFrames,
		snapWAL:   snapWAL,
	}, nil
}

func computeSMHistory(arch *parsedArchive) ([]smPoint, error) {
	metaBase, ok := arch.bases[shardmap.MetaID]
	if !ok {
		return nil, errors.New("missing meta base checkpoint")
	}
	mem := vfs.NewMem()
	m, err := openBaseMachine(mem, metaBase, "meta")
	if err != nil {
		return nil, err
	}
	defer func() { _ = m.Close() }()
	var out []smPoint
	if raw, found, err := readKey(m, keyspace.ShardMapKey()); err != nil {
		return nil, err
	} else if found {
		sm, err := shardmap.Unmarshal(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, smPoint{time: metaBase.Manifest.CutTime, sm: sm})
	}
	nextLSN := metaBase.Manifest.CheckpointLSN + 1
	for _, fr := range arch.allFrames[shardmap.MetaID] {
		if fr.Meta.LSN < nextLSN {
			continue
		}
		entry, err := logentry.DecodeEntry(fr.Meta.LSN, fr.Entry)
		if err != nil {
			return nil, err
		}
		for _, mut := range entry.Mutations {
			if put, ok := mut.(logentry.TablePut); ok && bytes.Equal(put.Key, keyspace.ShardMapKey()) {
				sm, err := shardmap.Unmarshal(put.Value)
				if err != nil {
					return nil, err
				}
				out = append(out, smPoint{time: fr.Meta.Time, sm: sm})
			}
		}
		nextLSN = fr.Meta.LSN + 1
	}
	if len(out) == 0 {
		return nil, errors.New("missing shard_map in meta")
	}
	return out, nil
}

func shardMapAt(history []smPoint, target backupfmt.UnixNanos) shardmap.Map {
	chosen := history[0].sm
	for _, p := range history {
		if p.time <= target {
			chosen = p.sm
		}
	}
	return chosen
}

func readKey(m *statemachine.Machine, key []byte) ([]byte, bool, error) {
	v, err := m.Views().View()
	if err != nil {
		return nil, false, err
	}
	val, found, gerr := v.Get(key)
	cerr := v.Close()
	if err := errors.Join(gerr, cerr); err != nil {
		return nil, false, err
	}
	return bytes.Clone(val), found, nil
}

func openBaseMachine(mem *vfs.Mem, base archive.ShardSnapshot, sdir string) (*statemachine.Machine, error) {
	if err := vfs.MkdirAll(mem, sdir); err != nil {
		return nil, err
	}
	for _, f := range base.Files {
		full := filepath.Join(sdir, filepath.FromSlash(f.Meta.Path))
		if err := vfs.MkdirAll(mem, filepath.Dir(full)); err != nil {
			return nil, err
		}
		if err := writeMemFile(mem, full, f.Data); err != nil {
			return nil, err
		}
	}
	return openInspectMachine(mem, sdir, base.ShardID == shardmap.MetaID)
}

func readMetaShardMapEpoch(m *statemachine.Machine) (ids.ShardMapEpoch, error) {
	raw, found, err := readKey(m, keyspace.ShardMapKey())
	if err != nil || !found {
		return 0, err
	}
	sm, err := shardmap.Unmarshal(raw)
	if err != nil {
		return 0, err
	}
	return sm.Epoch, nil
}

func copyDirToMem(srcFS vfs.FS, srcDir string, dstMem *vfs.Mem, dstDir string) error {
	if err := vfs.MkdirAll(dstMem, dstDir); err != nil {
		return err
	}
	entries, err := srcFS.List(srcDir)
	if err != nil {
		return err
	}
	for _, name := range entries {
		sp := filepath.Join(srcDir, name)
		dp := filepath.Join(dstDir, name)
		info, err := srcFS.Stat(sp)
		if err != nil {
			return err
		}
		if info.IsDir() {
			if err := copyDirToMem(srcFS, sp, dstMem, dp); err != nil {
				return err
			}
			continue
		}
		data, err := readFSFile(srcFS, sp)
		if err != nil {
			return err
		}
		if err := writeMemFile(dstMem, dp, data); err != nil {
			return err
		}
	}
	return nil
}

func readFSFile(fsys vfs.FS, p string) ([]byte, error) {
	f, err := fsys.Open(p)
	if err != nil {
		return nil, err
	}
	data, rerr := io.ReadAll(f)
	cerr := f.Close()
	return data, errors.Join(rerr, cerr)
}

func writeMemFile(mem *vfs.Mem, p string, data []byte) error {
	if dir := path.Dir(filepath.ToSlash(p)); dir != "." && dir != "" {
		if err := vfs.MkdirAll(mem, filepath.FromSlash(dir)); err != nil {
			return err
		}
	}
	f, err := mem.Create(p)
	if err != nil {
		return err
	}
	_, werr := f.Write(data)
	serr := f.Sync()
	cerr := f.Close()
	return errors.Join(werr, serr, cerr)
}
