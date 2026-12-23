package backupcheck

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

type decodedFrame struct {
	meta  backupfmt.WalEntryMeta
	entry []byte
}

type walObj struct {
	key   string
	first logentry.LSN
	last  logentry.LSN
	data  []byte
}

type baseObj struct {
	key      string
	manifest backupfmt.BaseManifest
}

type parsedArchive struct {
	dbID       ids.DatabaseID
	watermarks map[ids.ShardID]backupfmt.ShardWatermark
	bases      map[ids.ShardID][]baseObj
	wals       map[ids.ShardID][]walObj
	objects    map[ids.ShardID]map[[32]byte][]byte
}

type smPoint struct {
	time backupfmt.UnixNanos
	sm   shardmap.Map
}

func parseArchive(objs map[string][]byte) (*parsedArchive, error) {
	if len(objs) == 0 {
		return nil, errors.New("empty archive")
	}
	var dbID opt.Val[ids.DatabaseID]
	arch := &parsedArchive{
		watermarks: map[ids.ShardID]backupfmt.ShardWatermark{},
		bases:      map[ids.ShardID][]baseObj{},
		wals:       map[ids.ShardID][]walObj{},
		objects:    map[ids.ShardID]map[[32]byte][]byte{},
	}
	for _, k := range slices.Sorted(maps.Keys(objs)) {
		key, err := backupfmt.ParseObjectKey(k)
		if err != nil {
			return nil, fmt.Errorf("invalid key %q: %w", k, err)
		}
		hdr, payload, err := backupfmt.DecodeEnvelope(objs[k])
		if err != nil {
			return nil, fmt.Errorf("decode envelope %s: %w", key, err)
		}
		if cur, ok := dbID.Get(); !ok {
			dbID = opt.Some(hdr.DatabaseID)
			arch.dbID = hdr.DatabaseID
		} else if cur != hdr.DatabaseID {
			return nil, fmt.Errorf("mixed database IDs: %s and %s", cur, hdr.DatabaseID)
		}
		ks := key.String()
		switch {
		case ks == "marker":
			if _, err := backupfmt.DecodeMarker(payload); err != nil {
				return nil, err
			}
		case strings.HasPrefix(ks, "watermarks/"):
			wm, err := backupfmt.DecodeNodeWatermarks(payload)
			if err != nil {
				return nil, err
			}
			for _, sw := range wm.Watermarks {
				prev, ok := arch.watermarks[sw.ShardID]
				if !ok || sw.HighTime > prev.HighTime || (sw.HighTime == prev.HighTime && sw.ShippedLSN > prev.ShippedLSN) {
					arch.watermarks[sw.ShardID] = sw
				}
			}
		case strings.HasPrefix(ks, "shards/"):
			rest := strings.TrimPrefix(ks, "shards/")
			shardStr, tail, ok := strings.Cut(rest, "/")
			if !ok {
				return nil, fmt.Errorf("invalid shard key %s", key)
			}
			sid := ids.ShardID(shardStr)
			switch {
			case strings.HasPrefix(tail, "bases/"):
				m, err := backupfmt.DecodeBaseManifest(payload)
				if err != nil {
					return nil, err
				}
				arch.bases[sid] = append(arch.bases[sid], baseObj{key: ks, manifest: m})
			case strings.HasPrefix(tail, "wal/"):
				span, ok := strings.CutSuffix(strings.TrimPrefix(tail, "wal/"), ".wal")
				if !ok {
					return nil, fmt.Errorf("invalid WAL key %s", key)
				}
				firstStr, lastStr, ok := strings.Cut(span, "-")
				if !ok {
					return nil, fmt.Errorf("invalid WAL span %s", key)
				}
				first, ferr := strconv.ParseUint(firstStr, 10, 64)
				last, lerr := strconv.ParseUint(lastStr, 10, 64)
				if ferr != nil || lerr != nil {
					return nil, fmt.Errorf("invalid WAL LSN range in %s", key)
				}
				arch.wals[sid] = append(arch.wals[sid], walObj{
					key:   ks,
					first: logentry.LSN(first),
					last:  logentry.LSN(last),
					data:  payload,
				})
			case strings.HasPrefix(tail, "objects/"):
				rawHex := strings.TrimPrefix(tail, "objects/")
				b, err := hex.DecodeString(rawHex)
				if err != nil || len(b) != 32 {
					return nil, fmt.Errorf("invalid object hash %s", key)
				}
				var sum [32]byte
				copy(sum[:], b)
				if arch.objects[sid] == nil {
					arch.objects[sid] = map[[32]byte][]byte{}
				}
				arch.objects[sid][sum] = payload
			}
		}
	}
	for _, sid := range slices.Sorted(maps.Keys(arch.bases)) {
		raw := arch.bases[sid]
		best := map[logentry.LSN]baseObj{}
		for _, b := range raw {
			prev, ok := best[b.manifest.CheckpointLSN]
			if !ok || b.manifest.Generation > prev.manifest.Generation {
				best[b.manifest.CheckpointLSN] = b
			}
		}
		lsns := slices.Sorted(maps.Keys(best))
		out := make([]baseObj, 0, len(lsns))
		for _, lsn := range lsns {
			out = append(out, best[lsn])
		}
		arch.bases[sid] = out
	}
	for _, sid := range slices.Sorted(maps.Keys(arch.wals)) {
		spans := arch.wals[sid]
		slices.SortFunc(spans, func(a, b walObj) int {
			if c := cmp.Compare(a.first, b.first); c != 0 {
				return c
			}
			return cmp.Compare(a.last, b.last)
		})
		arch.wals[sid] = spans
	}
	return arch, nil
}

func computeWindow(arch *parsedArchive) (backupfmt.UnixNanos, backupfmt.UnixNanos, []smPoint, error) {
	metaBases := arch.bases[shardmap.MetaID]
	if len(metaBases) == 0 {
		return 0, 0, nil, errors.New("missing meta base checkpoint")
	}
	history, err := metaSMHistory(arch, metaBases[0])
	if err != nil {
		return 0, 0, nil, err
	}
	if len(history) == 0 {
		return 0, 0, nil, errors.New("missing shard_map in meta")
	}
	latest := history[len(history)-1].sm
	shards := append([]ids.ShardID{shardmap.MetaID, shardmap.GlobalID}, latest.ActiveTenantShards()...)
	var tMin, tSafe backupfmt.UnixNanos
	for i, sid := range shards {
		bases := arch.bases[sid]
		if len(bases) == 0 {
			return 0, 0, nil, fmt.Errorf("missing base checkpoint for shard %q", sid)
		}
		wm, ok := arch.watermarks[sid]
		if !ok {
			return 0, 0, nil, fmt.Errorf("missing watermark for shard %q", sid)
		}
		minCut := bases[0].manifest.CutTime
		for _, b := range bases[1:] {
			minCut = min(minCut, b.manifest.CutTime)
		}
		if i == 0 {
			tMin, tSafe = minCut, wm.HighTime
		} else {
			tMin = max(tMin, minCut)
			tSafe = min(tSafe, wm.HighTime)
		}
	}
	return tMin, tSafe, history, nil
}

func metaSMHistory(arch *parsedArchive, base baseObj) (out []smPoint, retErr error) {
	mem := vfs.NewMem()
	sdir := "meta"
	if err := vfs.MkdirAll(mem, sdir); err != nil {
		return nil, err
	}
	for _, f := range base.manifest.Files {
		payload, ok := arch.objects[shardmap.MetaID][f.SHA256]
		if !ok {
			return nil, fmt.Errorf("missing meta object %x", f.SHA256)
		}
		full := filepath.Join(sdir, filepath.FromSlash(f.Path))
		if err := vfs.MkdirAll(mem, filepath.Dir(full)); err != nil {
			return nil, err
		}
		if err := writeMemFile(mem, full, payload); err != nil {
			return nil, err
		}
	}
	m, err := openInspectMachine(mem, sdir, true)
	if err != nil {
		return nil, err
	}
	defer func() {
		retErr = errors.Join(retErr, m.Close())
	}()
	if raw, found, err := readKey(m, keyspace.ShardMapKey()); err != nil {
		return nil, err
	} else if found {
		sm, err := shardmap.Unmarshal(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, smPoint{time: base.manifest.CutTime, sm: sm})
	}
	nextLSN := base.manifest.CheckpointLSN + 1
	for _, sp := range arch.wals[shardmap.MetaID] {
		if sp.last < nextLSN {
			continue
		}
		frames, err := decodeWAL(sp.data)
		if err != nil {
			return nil, err
		}
		for _, fr := range frames {
			if fr.meta.LSN < nextLSN {
				continue
			}
			entry, err := logentry.DecodeEntry(fr.meta.LSN, fr.entry)
			if err != nil {
				return nil, err
			}
			for _, mut := range entry.Mutations {
				if put, ok := mut.(logentry.TablePut); ok && bytes.Equal(put.Key, keyspace.ShardMapKey()) {
					sm, err := shardmap.Unmarshal(put.Value)
					if err != nil {
						return nil, err
					}
					out = append(out, smPoint{time: fr.meta.Time, sm: sm})
				}
			}
			nextLSN = fr.meta.LSN + 1
		}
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

func selectBase(arch *parsedArchive, sid ids.ShardID, target backupfmt.UnixNanos) (baseObj, error) {
	bases := arch.bases[sid]
	var chosen opt.Val[baseObj]
	for _, b := range bases {
		if b.manifest.CutTime <= target {
			cur, ok := chosen.Get()
			if !ok || b.manifest.CutTime > cur.manifest.CutTime ||
				(b.manifest.CutTime == cur.manifest.CutTime && b.manifest.CheckpointLSN > cur.manifest.CheckpointLSN) {
				chosen = opt.Some(b)
			}
		}
	}
	b, ok := chosen.Get()
	if !ok {
		return baseObj{}, fmt.Errorf("no base checkpoint at or before %d for shard %q", target, sid)
	}
	return b, nil
}

func decodeWAL(payload []byte) ([]decodedFrame, error) {
	var out []decodedFrame
	off := 0
	for off < len(payload) {
		start := off
		if len(payload)-off < 4 {
			return nil, fmt.Errorf("truncated WAL frame at %d", start)
		}
		metaLen := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		off += 4
		if metaLen < 0 || len(payload)-off < metaLen+4 {
			return nil, fmt.Errorf("truncated WAL metadata at %d", start)
		}
		metaBytes := payload[off : off+metaLen]
		off += metaLen
		entryLen := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		off += 4
		if entryLen < 0 || len(payload)-off < entryLen+4 {
			return nil, fmt.Errorf("truncated WAL entry at %d", start)
		}
		entryBytes := payload[off : off+entryLen]
		off += entryLen
		wantCRC := binary.LittleEndian.Uint32(payload[off : off+4])
		if gotCRC := crc32.Checksum(payload[start:off], crc32cTable); gotCRC != wantCRC {
			return nil, fmt.Errorf("WAL frame CRC mismatch at %d: got %08x want %08x", start, gotCRC, wantCRC)
		}
		off += 4
		meta, err := backupfmt.DecodeWalEntryMeta(metaBytes)
		if err != nil {
			return nil, err
		}
		out = append(out, decodedFrame{meta: meta, entry: bytes.Clone(entryBytes)})
	}
	return out, nil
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

func openBaseMachine(mem *vfs.Mem, arch *parsedArchive, sid ids.ShardID, base baseObj, sdir string) (*statemachine.Machine, error) {
	if err := vfs.MkdirAll(mem, sdir); err != nil {
		return nil, err
	}
	for _, f := range base.manifest.Files {
		payload, ok := arch.objects[sid][f.SHA256]
		if !ok {
			return nil, fmt.Errorf("missing object %x for shard %q file %s", f.SHA256, sid, f.Path)
		}
		full := filepath.Join(sdir, filepath.FromSlash(f.Path))
		if err := vfs.MkdirAll(mem, filepath.Dir(full)); err != nil {
			return nil, err
		}
		if err := writeMemFile(mem, full, payload); err != nil {
			return nil, err
		}
	}
	return openInspectMachine(mem, sdir, sid == shardmap.MetaID)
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
