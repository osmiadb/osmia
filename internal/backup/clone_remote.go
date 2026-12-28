package backup

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/version"
)

const cloneWALBufDir = ".clone-wal"

// CloneRemoteOptions configures CloneRemote.
type CloneRemoteOptions struct {
	FS      vfs.FS
	DataDir string
	Stream  func(ctx context.Context, onResp func(*osmiav1.CloneResponse) error) error
	Clock   clock.Clock
}

// CloneResult summarizes a completed, atomically published clone.
type CloneResult struct {
	DatabaseHistory ids.DatabaseHistory
	CutTime         time.Time
	Shards          []ids.ShardID
	SeedLSNs        []commitlog.SeedShard
}

type cloneFileRecv struct {
	relSlash    string
	dir         string
	createdDirs []string
	size        uint64
	wantCRC     uint32
	wantSHA     [32]byte
	written     uint64
	file        vfs.File
	done        bool
}

type openWALEntry struct {
	lsn  logentry.LSN
	off  uint64
	size uint64
	rel  string
	buf  vfs.File
}

type cloneShardRecv struct {
	id            ids.ShardID
	checkpointLSN logentry.LSN
	catVer        logentry.LSN
	shardMapEpoch ids.ShardMapEpoch
	files         map[string]*cloneFileRecv
	lastWALLSN    logentry.LSN
	walFile       vfs.File
	walRel        opt.Val[string]
	openWAL       *openWALEntry
}

type cloneRemoteRecv struct {
	root       vfs.Root
	started    bool
	completed  bool
	shards     []ids.ShardID
	shardSet   map[ids.ShardID]bool
	byShard    map[ids.ShardID]*cloneShardRecv
	cutLSNs    map[ids.ShardID]logentry.LSN
	cutTime    time.Time
	walCreated []string
	walSeq     uint64
}

// CloneRemote consumes a server Clone stream into a sibling staging directory
// confined via vfs.OpenRoot, verifies every chunk checksum and file digest,
// replays tail WAL entries up to cut_lsns, applies FixupClone, seeds a fresh
// CommitLog, and atomically publishes the staging directory to opts.DataDir.
func CloneRemote(ctx context.Context, opts CloneRemoteOptions) (res CloneResult, retErr error) {
	if opts.FS == nil {
		return CloneResult{}, errors.New("clone remote: filesystem is nil")
	}
	if opts.DataDir == "" {
		return CloneResult{}, errors.New("clone remote: data directory is empty")
	}
	if opts.Stream == nil {
		return CloneResult{}, errors.New("clone remote: stream callback is nil")
	}
	clk := opts.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	dataDir := filepath.Clean(opts.DataDir)
	parent := filepath.Dir(dataDir)
	if parent == dataDir {
		return CloneResult{}, fmt.Errorf("clone remote: data directory %s cannot be a filesystem root", dataDir)
	}
	targetExisted, err := checkTargetDataDir(opts.FS, dataDir)
	if err != nil {
		return CloneResult{}, err
	}
	if err := ensureParentDir(opts.FS, parent); err != nil {
		return CloneResult{}, err
	}
	stagingDir, err := createStagingDirWithPrefix(opts.FS, parent, ".osmia-clone-")
	if err != nil {
		return CloneResult{}, fmt.Errorf("clone remote: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			retErr = errors.Join(retErr, removeAllFS(opts.FS, stagingDir))
		}
	}()
	stagingRoot, err := vfs.OpenRoot(opts.FS, stagingDir)
	if err != nil {
		return CloneResult{}, fmt.Errorf("clone remote: open staging root %s: %w", stagingDir, err)
	}
	stagingClosed := false
	closeStaging := func() error {
		if stagingClosed {
			return nil
		}
		stagingClosed = true
		return stagingRoot.Close()
	}
	recv := &cloneRemoteRecv{
		root:     stagingRoot,
		shardSet: make(map[ids.ShardID]bool),
		byShard:  make(map[ids.ShardID]*cloneShardRecv),
	}
	defer func() {
		retErr = errors.Join(retErr, recv.closeOpenFiles(), closeStaging())
	}()

	if err := stagingRoot.MkdirAll(shardsDirName); err != nil {
		return CloneResult{}, fmt.Errorf("clone remote: create staging shards dir: %w", err)
	}
	if err := opts.Stream(ctx, recv.handle); err != nil {
		return CloneResult{}, err
	}
	if !recv.started || !recv.completed {
		return CloneResult{}, errors.New("clone remote: stream ended before CloneComplete")
	}
	if err := recv.closeWALFiles(); err != nil {
		return CloneResult{}, err
	}

	finalShards, err := replayRemoteWAL(opts.FS, stagingDir, recv, clk)
	if err != nil {
		return CloneResult{}, err
	}
	if err := removeAllFS(opts.FS, filepath.Join(stagingDir, cloneWALBufDir)); err != nil {
		return CloneResult{}, fmt.Errorf("clone remote: remove temporary WAL buffer dir: %w", err)
	}
	if err := stagingRoot.SyncDir("."); err != nil {
		return CloneResult{}, fmt.Errorf("clone remote: sync staging dir: %w", err)
	}

	src, err := readMetaDatabaseHistory(opts.FS, stagingDir, clk)
	if err != nil {
		return CloneResult{}, fmt.Errorf("clone remote: %w", err)
	}
	newHistory, err := pickNewDatabaseHistory(opt.None[ids.DatabaseID](), src)
	if err != nil {
		return CloneResult{}, fmt.Errorf("clone remote: %w", err)
	}
	seedLSNs, err := ApplyPreStartFixup(opts.FS, stagingDir, finalShards, newHistory, FixupClone{
		PausedAt: ids.EpochMicrosOf(recv.cutTime.UTC()),
	}, clk)
	if err != nil {
		return CloneResult{}, err
	}
	if err := publishStagingDir(opts.FS, stagingRoot, closeStaging, stagingDir, dataDir, parent, targetExisted, "clone remote"); err != nil {
		return CloneResult{}, err
	}
	committed = true
	return CloneResult{
		DatabaseHistory: newHistory,
		CutTime:         recv.cutTime.UTC(),
		Shards:          finalShards,
		SeedLSNs:        seedLSNs,
	}, nil
}

func (r *cloneRemoteRecv) closeOpenFiles() error {
	var err error
	for _, s := range r.byShard {
		for _, f := range s.files {
			if f.file != nil {
				err = errors.Join(err, f.file.Close())
				f.file = nil
			}
		}
		if s.openWAL != nil {
			err = errors.Join(err, s.openWAL.buf.Close())
			s.openWAL = nil
		}
		if s.walFile != nil {
			err = errors.Join(err, s.walFile.Close())
			s.walFile = nil
		}
	}
	return err
}

func (r *cloneRemoteRecv) closeWALFiles() error {
	var err error
	for _, s := range r.byShard {
		if s.walFile != nil {
			err = errors.Join(err, s.walFile.Sync(), s.walFile.Close())
			s.walFile = nil
		}
	}
	if len(r.walCreated) > 0 {
		err = errors.Join(err, r.root.SyncDir(cloneWALBufDir))
	}
	return err
}

func (r *cloneRemoteRecv) handle(resp *osmiav1.CloneResponse) error {
	if resp == nil {
		return errors.New("clone remote: received nil CloneResponse")
	}
	if r.completed {
		return errors.New("clone remote: received frame after CloneComplete")
	}
	switch p := resp.GetPart().(type) {
	case *osmiav1.CloneResponse_Header:
		return r.handleHeader(p.Header)
	case *osmiav1.CloneResponse_ShardBegin:
		return r.handleShardBegin(p.ShardBegin)
	case *osmiav1.CloneResponse_FileChunk:
		return r.handleFileChunk(p.FileChunk)
	case *osmiav1.CloneResponse_WalChunk:
		return r.handleWALChunk(p.WalChunk)
	case *osmiav1.CloneResponse_Complete:
		return r.handleComplete(p.Complete)
	default:
		return errors.New("clone remote: received CloneResponse with empty part")
	}
}

func (r *cloneRemoteRecv) handleHeader(h *osmiav1.CloneHeader) error {
	if r.started {
		return errors.New("clone remote: duplicate CloneHeader")
	}
	if h.GetFormatVersion() != uint32(version.FormatVersion()) {
		return fmt.Errorf("clone remote: unsupported format version %d, want %d", h.GetFormatVersion(), version.FormatVersion())
	}
	rawIDs := h.GetShardIds()
	if len(rawIDs) == 0 {
		return errors.New("clone remote: CloneHeader lists no shards")
	}
	shards := make([]ids.ShardID, 0, len(rawIDs))
	for _, raw := range rawIDs {
		sid := ids.ShardID(raw)
		if !isCanonicalCloneShardID(sid) {
			return fmt.Errorf("clone remote: invalid shard ID %q in CloneHeader", raw)
		}
		if r.shardSet[sid] {
			return fmt.Errorf("clone remote: duplicate shard ID %q in CloneHeader", raw)
		}
		r.shardSet[sid] = true
		shards = append(shards, sid)
	}
	if !r.shardSet[shardmap.MetaID] || !r.shardSet[shardmap.GlobalID] {
		return errors.New("clone remote: CloneHeader must include meta and global shards")
	}
	r.shards = sortCanonicalShards(shards)
	r.started = true
	return nil
}

func isCanonicalCloneShardID(sid ids.ShardID) bool {
	return sid == shardmap.MetaID || sid == shardmap.GlobalID || shardmap.IsValidDataShardID(sid)
}

func validateCloneRelPath(raw string) error {
	if raw == "" || strings.HasPrefix(raw, "/") || strings.HasSuffix(raw, "/") || strings.Contains(raw, "\\") {
		return fmt.Errorf("invalid clone file path %q", raw)
	}
	for seg := range strings.SplitSeq(raw, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("invalid clone file path %q", raw)
		}
	}
	return nil
}

func (r *cloneRemoteRecv) handleShardBegin(b *osmiav1.CloneShardBegin) error {
	if !r.started {
		return errors.New("clone remote: received CloneShardBegin before CloneHeader")
	}
	sid := ids.ShardID(b.GetShardId())
	if !r.shardSet[sid] {
		return fmt.Errorf("clone remote: CloneShardBegin references unexpected shard %q", sid)
	}
	if r.byShard[sid] != nil {
		return fmt.Errorf("clone remote: duplicate CloneShardBegin for shard %q", sid)
	}
	shardRel := path.Join(shardsDirName, string(sid))
	if err := r.root.MkdirAll(filepath.FromSlash(shardRel)); err != nil {
		return fmt.Errorf("clone remote: create shard dir %q: %w", sid, err)
	}
	sr := &cloneShardRecv{
		id:            sid,
		checkpointLSN: logentry.LSN(b.GetCheckpointLsn()),
		catVer:        logentry.LSN(b.GetCatalogVersion()),
		shardMapEpoch: ids.ShardMapEpoch(b.GetShardMapEpoch()),
		files:         make(map[string]*cloneFileRecv, len(b.GetFiles())),
		lastWALLSN:    logentry.LSN(b.GetCheckpointLsn()),
	}
	for _, fm := range b.GetFiles() {
		rel := fm.GetPath()
		if err := validateCloneRelPath(rel); err != nil {
			return fmt.Errorf("clone remote: shard %q: %w", sid, err)
		}
		if sr.files[rel] != nil {
			return fmt.Errorf("clone remote: shard %q has duplicate file %q", sid, rel)
		}
		if len(fm.GetSha256()) != 32 {
			return fmt.Errorf("clone remote: shard %q file %q sha256 length %d, want 32", sid, rel, len(fm.GetSha256()))
		}
		var wantSHA [32]byte
		copy(wantSHA[:], fm.GetSha256())
		fullRel := path.Join(shardRel, rel)
		sr.files[rel] = &cloneFileRecv{
			relSlash: fullRel,
			dir:      path.Dir(fullRel),
			size:     fm.GetSize(),
			wantCRC:  fm.GetCrc32C(),
			wantSHA:  wantSHA,
		}
	}
	r.byShard[sid] = sr
	return nil
}

func (r *cloneRemoteRecv) handleFileChunk(ch *osmiav1.CloneFileChunk) error {
	if !r.started {
		return errors.New("clone remote: received CloneFileChunk before CloneHeader")
	}
	sid := ids.ShardID(ch.GetShardId())
	sr := r.byShard[sid]
	if sr == nil {
		return fmt.Errorf("clone remote: CloneFileChunk for unstarted shard %q", sid)
	}
	fr := sr.files[ch.GetPath()]
	if fr == nil {
		return fmt.Errorf("clone remote: CloneFileChunk for unexpected file %q in shard %q", ch.GetPath(), sid)
	}
	if fr.done {
		return fmt.Errorf("clone remote: CloneFileChunk after EOF for %s", fr.relSlash)
	}
	data := ch.GetData()
	if gotCRC := crc32.Checksum(data, crc32cTable); gotCRC != ch.GetCrc32C() {
		return fmt.Errorf("clone remote: file chunk %s at offset %d crc32c mismatch: got %08x, want %08x", fr.relSlash, ch.GetOffset(), gotCRC, ch.GetCrc32C())
	}
	if ch.GetOffset() != fr.written {
		return fmt.Errorf("clone remote: file chunk %s offset %d, want %d", fr.relSlash, ch.GetOffset(), fr.written)
	}
	if fr.written+uint64(len(data)) > fr.size {
		return fmt.Errorf("clone remote: file chunk %s exceeds declared size %d", fr.relSlash, fr.size)
	}
	if fr.file == nil {
		created, err := ensureConfinedParentDirs(r.root, fr.dir)
		if err != nil {
			return err
		}
		f, err := r.root.Create(filepath.FromSlash(fr.relSlash))
		if err != nil {
			return fmt.Errorf("clone remote: create file %s: %w", fr.relSlash, err)
		}
		fr.createdDirs = created
		fr.file = f
	}
	if len(data) > 0 {
		if _, err := fr.file.Write(data); err != nil {
			return fmt.Errorf("clone remote: write file %s: %w", fr.relSlash, err)
		}
		fr.written += uint64(len(data))
	}
	if ch.GetEof() {
		if fr.written != fr.size {
			return fmt.Errorf("clone remote: file %s ended at %d bytes, want %d", fr.relSlash, fr.written, fr.size)
		}
		sums, err := statemachine.CheckFile(ch.GetPath(), int64(fr.size), io.NewSectionReader(fr.file, 0, int64(fr.size)))
		if err != nil {
			return fmt.Errorf("clone remote: shard %q: %w", sid, err)
		}
		if sums.CRC32C != fr.wantCRC {
			return fmt.Errorf("clone remote: file %s crc32c mismatch: got %08x, want %08x", fr.relSlash, sums.CRC32C, fr.wantCRC)
		}
		if sums.SHA256 != fr.wantSHA {
			return fmt.Errorf("clone remote: file %s sha256 mismatch", fr.relSlash)
		}
		f := fr.file
		fr.file = nil
		if err := errors.Join(f.Sync(), f.Close()); err != nil {
			return fmt.Errorf("clone remote: finalize file %s: %w", fr.relSlash, err)
		}
		if err := syncCreatedDirs(r.root, fr.dir, fr.createdDirs); err != nil {
			return err
		}
		fr.done = true
	}
	return nil
}

func (r *cloneRemoteRecv) handleWALChunk(ch *osmiav1.CloneWalChunk) error {
	if !r.started {
		return errors.New("clone remote: received CloneWalChunk before CloneHeader")
	}
	sid := ids.ShardID(ch.GetShardId())
	sr := r.byShard[sid]
	if sr == nil {
		return fmt.Errorf("clone remote: CloneWalChunk for unstarted shard %q", sid)
	}
	data := ch.GetData()
	if gotCRC := crc32.Checksum(data, crc32cTable); gotCRC != ch.GetCrc32C() {
		return fmt.Errorf("clone remote: WAL chunk shard %q LSN %d offset %d crc32c mismatch: got %08x, want %08x", sid, ch.GetLsn(), ch.GetOffset(), gotCRC, ch.GetCrc32C())
	}
	lsn := logentry.LSN(ch.GetLsn())
	wantLSN := sr.lastWALLSN + 1
	if sr.openWAL == nil {
		if lsn != wantLSN {
			return fmt.Errorf("clone remote: WAL chunk shard %q LSN %d, want %d", sid, lsn, wantLSN)
		}
		if ch.GetOffset() != 0 {
			return fmt.Errorf("clone remote: WAL chunk shard %q LSN %d starts at offset %d, want 0", sid, lsn, ch.GetOffset())
		}
		created, err := ensureConfinedParentDirs(r.root, cloneWALBufDir)
		if err != nil {
			return err
		}
		if len(created) > 0 {
			r.walCreated = append(r.walCreated, created...)
		}
		r.walSeq++
		rel := path.Join(cloneWALBufDir, fmt.Sprintf("entry-%d.bin", r.walSeq))
		f, err := r.root.Create(filepath.FromSlash(rel))
		if err != nil {
			return fmt.Errorf("clone remote: create WAL entry buffer %s: %w", rel, err)
		}
		sr.openWAL = &openWALEntry{
			lsn: lsn,
			rel: rel,
			buf: f,
		}
	} else if lsn != sr.openWAL.lsn || ch.GetOffset() != sr.openWAL.off {
		return fmt.Errorf("clone remote: unexpected WAL chunk shard %q LSN %d offset %d (open LSN %d offset %d)", sid, lsn, ch.GetOffset(), sr.openWAL.lsn, sr.openWAL.off)
	}
	if len(data) > 0 {
		if _, err := sr.openWAL.buf.Write(data); err != nil {
			return fmt.Errorf("clone remote: write WAL entry buffer for shard %q LSN %d: %w", sid, lsn, err)
		}
		sr.openWAL.off += uint64(len(data))
		sr.openWAL.size += uint64(len(data))
	}
	if !ch.GetEof() {
		return nil
	}
	entry := sr.openWAL
	sr.openWAL = nil
	if err := entry.buf.Close(); err != nil {
		return fmt.Errorf("clone remote: close WAL entry buffer %s: %w", entry.rel, err)
	}
	if !sr.walRel.IsSome() {
		rel := path.Join(cloneWALBufDir, string(sid)+".tail")
		wf, err := r.root.Create(filepath.FromSlash(rel))
		if err != nil {
			return fmt.Errorf("clone remote: create shard WAL tail %s: %w", rel, err)
		}
		sr.walFile = wf
		sr.walRel = opt.Some(rel)
	}
	var hdr [16]byte
	binary.LittleEndian.PutUint64(hdr[0:8], uint64(lsn))
	binary.LittleEndian.PutUint64(hdr[8:16], entry.size)
	if _, err := sr.walFile.Write(hdr[:]); err != nil {
		return fmt.Errorf("clone remote: write WAL tail header for shard %q LSN %d: %w", sid, lsn, err)
	}
	if entry.size > 0 {
		rf, err := r.root.Open(filepath.FromSlash(entry.rel))
		if err != nil {
			return fmt.Errorf("clone remote: reopen WAL entry buffer %s: %w", entry.rel, err)
		}
		_, cerr := io.Copy(sr.walFile, rf)
		cerr = errors.Join(cerr, rf.Close())
		if cerr != nil {
			return fmt.Errorf("clone remote: append WAL entry for shard %q LSN %d: %w", sid, lsn, cerr)
		}
	}
	if err := r.root.Remove(filepath.FromSlash(entry.rel)); err != nil {
		return fmt.Errorf("clone remote: remove WAL entry buffer %s: %w", entry.rel, err)
	}
	sr.lastWALLSN = lsn
	return nil
}

func (r *cloneRemoteRecv) handleComplete(c *osmiav1.CloneComplete) error {
	if !r.started {
		return errors.New("clone remote: received CloneComplete before CloneHeader")
	}
	if len(r.byShard) != len(r.shards) {
		return fmt.Errorf("clone remote: received %d shards, want %d", len(r.byShard), len(r.shards))
	}
	wireCut := c.GetCutLsns()
	if len(wireCut) != len(r.shards) {
		return fmt.Errorf("clone remote: cut_lsns has %d entries, want %d", len(wireCut), len(r.shards))
	}
	r.cutLSNs = make(map[ids.ShardID]logentry.LSN, len(r.shards))
	for _, sid := range r.shards {
		sr := r.byShard[sid]
		if sr.openWAL != nil {
			return fmt.Errorf("clone remote: shard %q has incomplete WAL entry at LSN %d", sid, sr.openWAL.lsn)
		}
		for _, fr := range sr.files {
			if !fr.done {
				return fmt.Errorf("clone remote: file %s is incomplete", fr.relSlash)
			}
		}
		if err := r.root.SyncDir(path.Join(shardsDirName, string(sid))); err != nil {
			return fmt.Errorf("clone remote: sync shard dir %q: %w", sid, err)
		}
		rawCut, ok := wireCut[string(sid)]
		if !ok {
			return fmt.Errorf("clone remote: cut_lsns missing shard %q", sid)
		}
		cut := logentry.LSN(rawCut)
		if sr.lastWALLSN != cut {
			return fmt.Errorf("clone remote: shard %q received WAL through LSN %d, want cut LSN %d", sid, sr.lastWALLSN, cut)
		}
		r.cutLSNs[sid] = cut
	}
	r.cutTime = time.Unix(0, c.GetCutTimeUnixNano()).UTC()
	r.completed = true
	return nil
}

func replayRemoteWAL(fsys vfs.FS, stagingDir string, recv *cloneRemoteRecv, clk clock.Clock) (finalShards []ids.ShardID, retErr error) {
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	defer func() {
		retErr = errors.Join(retErr, ex.Close())
	}()

	var (
		maxRefLSN        logentry.LSN
		maxCatVer        logentry.LSN
		maxShardMapEpoch ids.ShardMapEpoch
	)
	ordered := make([]ids.ShardID, 0, len(recv.shards))
	for _, sid := range recv.shards {
		if sid != shardmap.MetaID && sid != shardmap.GlobalID {
			ordered = append(ordered, sid)
		}
	}
	ordered = append(ordered, shardmap.GlobalID, shardmap.MetaID)

	var (
		globalApplied logentry.LSN
		metaApplied   logentry.LSN
		metaCatVer    logentry.LSN
		finalSM       opt.Val[shardmap.Map]
	)
	for _, sid := range ordered {
		sr := recv.byShard[sid]
		isMeta := sid == shardmap.MetaID
		shardDir := filepath.Join(stagingDir, shardsDirName, string(sid))
		m, err := statemachine.Open(fsys, shardDir, statemachine.Options{
			CatalogOnly: isMeta,
			Tables:      kv.Options{Clock: clk, Executor: ex},
		})
		if err != nil {
			return nil, fmt.Errorf("clone remote: open staged shard %q: %w", sid, err)
		}
		if m.AppliedLSN() != sr.checkpointLSN {
			return nil, errors.Join(fmt.Errorf("clone remote: shard %q applied LSN %d does not match checkpoint LSN %d", sid, m.AppliedLSN(), sr.checkpointLSN), m.Close())
		}
		if !isMeta {
			maxCatVer = max(maxCatVer, sr.catVer)
			maxShardMapEpoch = max(maxShardMapEpoch, sr.shardMapEpoch)
		}
		if rel, ok := sr.walRel.Get(); ok {
			tailPath := filepath.Join(stagingDir, filepath.FromSlash(rel))
			st, err := replayTailFile(fsys, tailPath, sid, m, recv.cutLSNs[sid])
			if err != nil {
				return nil, errors.Join(err, m.Close())
			}
			if !isMeta {
				maxRefLSN = max(maxRefLSN, st.maxRefLSN)
				maxCatVer = max(maxCatVer, st.maxCatalogVer)
				maxShardMapEpoch = max(maxShardMapEpoch, st.maxShardMapEpoch)
			}
		}
		if m.AppliedLSN() != recv.cutLSNs[sid] {
			return nil, errors.Join(fmt.Errorf("clone remote: shard %q replayed to LSN %d, want cut LSN %d", sid, m.AppliedLSN(), recv.cutLSNs[sid]), m.Close())
		}
		if err := m.Checkpoint(); err != nil {
			return nil, errors.Join(fmt.Errorf("clone remote: checkpoint shard %q: %w", sid, err), m.Close())
		}
		switch sid {
		case shardmap.GlobalID:
			globalApplied = m.AppliedLSN()
		case shardmap.MetaID:
			metaApplied = m.AppliedLSN()
			metaCatVer = m.CatalogVersion()
			smVal, err := metaEpochOf(m)
			if err != nil {
				return nil, errors.Join(err, m.Close())
			}
			finalSM = smVal
		}
		if err := m.Close(); err != nil {
			return nil, fmt.Errorf("clone remote: close shard %q: %w", sid, err)
		}
	}
	return validateClonedShardSetAndBounds("clone remote", recv.shards, globalApplied, metaApplied, metaCatVer, finalSM, maxRefLSN, maxCatVer, maxShardMapEpoch)
}

func validateClonedShardSetAndBounds(
	op string,
	clonedShards []ids.ShardID,
	globalApplied, metaApplied, metaCatVer logentry.LSN,
	finalSM opt.Val[shardmap.Map],
	maxRefLSN, maxCatVer logentry.LSN,
	maxShardMapEpoch ids.ShardMapEpoch,
) ([]ids.ShardID, error) {
	if globalApplied < maxRefLSN {
		return nil, fmt.Errorf("%s: global applied LSN %d is below referenced ref_lsn %d", op, globalApplied, maxRefLSN)
	}
	if metaApplied < maxCatVer || metaCatVer < maxCatVer {
		return nil, fmt.Errorf("%s: meta LSN %d (catalog version %d) is below referenced catalog_version %d", op, metaApplied, metaCatVer, maxCatVer)
	}
	sm, ok := finalSM.Get()
	if !ok {
		return nil, fmt.Errorf("%s: meta shard has no shard_map", op)
	}
	if sm.Epoch < maxShardMapEpoch {
		return nil, fmt.Errorf("%s: meta shard_map epoch %d is below referenced shard_map_epoch %d", op, sm.Epoch, maxShardMapEpoch)
	}
	activeTenants := sm.ActiveTenantShards()
	wantTenants := make([]ids.ShardID, 0, len(clonedShards))
	for _, sid := range clonedShards {
		if sid != shardmap.MetaID && sid != shardmap.GlobalID {
			wantTenants = append(wantTenants, sid)
		}
	}
	if !slices.Equal(activeTenants, wantTenants) {
		return nil, fmt.Errorf("%s: cloned tenant shards %v do not match meta shard_map %v", op, wantTenants, activeTenants)
	}
	finalShards := make([]ids.ShardID, 0, 2+len(activeTenants))
	finalShards = append(finalShards, shardmap.MetaID, shardmap.GlobalID)
	finalShards = append(finalShards, activeTenants...)
	return finalShards, nil
}

func replayTailFile(fsys vfs.FS, tailPath string, sid ids.ShardID, m *statemachine.Machine, cutLSN logentry.LSN) (st shardReplayStats, retErr error) {
	f, err := fsys.Open(tailPath)
	if err != nil {
		return shardReplayStats{}, fmt.Errorf("clone remote: open WAL tail %s: %w", tailPath, err)
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("clone remote: close WAL tail %s: %w", tailPath, cerr))
		}
	}()
	var hdr [16]byte
	for {
		_, err := io.ReadFull(f, hdr[:])
		if errors.Is(err, io.EOF) {
			return st, nil
		}
		if err != nil {
			return shardReplayStats{}, fmt.Errorf("clone remote: read WAL tail header %s: %w", tailPath, err)
		}
		lsn := logentry.LSN(binary.LittleEndian.Uint64(hdr[0:8]))
		size := binary.LittleEndian.Uint64(hdr[8:16])
		data := make([]byte, size)
		if _, err := io.ReadFull(f, data); err != nil {
			return shardReplayStats{}, fmt.Errorf("clone remote: read WAL tail entry for shard %q LSN %d: %w", sid, lsn, err)
		}
		if lsn > cutLSN {
			return shardReplayStats{}, fmt.Errorf("clone remote: WAL tail for shard %q contains LSN %d past cut LSN %d", sid, lsn, cutLSN)
		}
		if lsn != m.AppliedLSN()+1 {
			return shardReplayStats{}, fmt.Errorf("clone remote: WAL tail for shard %q has LSN %d, expected %d", sid, lsn, m.AppliedLSN()+1)
		}
		entry, err := logentry.DecodeEntry(lsn, data)
		if err != nil {
			return shardReplayStats{}, fmt.Errorf("clone remote: decode WAL entry for shard %q LSN %d: %w", sid, lsn, err)
		}
		if err := m.Apply(lsn, data); err != nil {
			return shardReplayStats{}, fmt.Errorf("clone remote: apply shard %q LSN %d: %w", sid, lsn, err)
		}
		if sid != shardmap.MetaID {
			st.maxCatalogVer = max(st.maxCatalogVer, entry.CatalogVersion)
			st.maxShardMapEpoch = max(st.maxShardMapEpoch, entry.ShardMapEpoch)
			if ref, ok := entry.RefLSN.Get(); ok {
				st.maxRefLSN = max(st.maxRefLSN, ref)
			}
		}
	}
}

func readMetaDatabaseHistory(fsys vfs.FS, stagingDir string, clk clock.Clock) (ids.DatabaseHistory, error) {
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	m, err := statemachine.Open(fsys, filepath.Join(stagingDir, shardsDirName, string(shardmap.MetaID)), statemachine.Options{
		CatalogOnly: true,
		Tables:      kv.Options{Clock: clk, Executor: ex},
	})
	if err != nil {
		return ids.DatabaseHistory{}, errors.Join(fmt.Errorf("read meta database_id: %w", err), ex.Close())
	}
	dh, err := readMetaDatabaseHistoryFrom(m)
	return dh, errors.Join(err, m.Close(), ex.Close())
}

func readMetaDatabaseHistoryFrom(m *statemachine.Machine) (ids.DatabaseHistory, error) {
	v, err := m.Views().View()
	if err != nil {
		return ids.DatabaseHistory{}, err
	}
	raw, found, gerr := v.Get(keyspace.DatabaseIdKey())
	if cerr := errors.Join(gerr, v.Close()); cerr != nil {
		return ids.DatabaseHistory{}, cerr
	}
	if !found {
		return ids.DatabaseHistory{}, diskerr.Corrupted(errors.New("meta has no database_id"))
	}
	dh, err := ids.DatabaseHistoryFromBytes(raw)
	if err != nil {
		return ids.DatabaseHistory{}, diskerr.Corrupted(fmt.Errorf("decode meta database_id: %w", err))
	}
	return dh, nil
}
