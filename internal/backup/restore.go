package backup

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// RestoreOptions configures Restore.
type RestoreOptions struct {
	FS      vfs.FS
	Store   objstore.Reader
	DataDir string
	// ToTime selects an explicit point in time in [TMin, TSafe]. When None,
	// Restore replays all entries up to TSafe.
	ToTime  opt.Val[time.Time]
	Quiesce bool
	// Clock supplies the clock used by restored State Machine KV engines.
	// When nil, clock.Real{} is used.
	Clock clock.Clock
	// NewDBID overrides the randomly generated database ID for deterministic
	// tests.
	NewDBID opt.Val[ids.DatabaseID]
}

// RestoreResult summarizes a completed, atomically published restore.
type RestoreResult struct {
	SourceDatabaseID ids.DatabaseID
	DatabaseHistory  ids.DatabaseHistory
	CutTime          backupfmt.UnixNanos
	TMin             backupfmt.UnixNanos
	TSafe            backupfmt.UnixNanos
	Shards           []ids.ShardID
	SeedLSNs         []commitlog.SeedShard
}

type shardReplayStats struct {
	appliedLSN       logentry.LSN
	catalogVersion   logentry.LSN
	maxRefLSN        logentry.LSN
	maxCatalogVer    logentry.LSN
	maxShardMapEpoch ids.ShardMapEpoch
	shardMap         opt.Val[shardmap.Map]
	metaBaseIdentity opt.Val[ids.DatabaseHistory]
}

// Restore validates the archive in opts.Store, replays a consistent cross-shard
// cut into a sibling staging directory confined through vfs.OpenRoot, applies
// the sealed FixupRestore or FixupRestoreQuiesced fixup, seeds a fresh
// CommitLog from post-fixup AppliedLSN values, and atomically renames the
// staging directory into opts.DataDir with a durable parent directory sync.
// Any failure removes the staging directory so no bootable data remains.
func Restore(ctx context.Context, opts RestoreOptions) (res RestoreResult, retErr error) {
	if opts.FS == nil {
		return RestoreResult{}, errors.New("restore backup: filesystem is nil")
	}
	if opts.Store == nil {
		return RestoreResult{}, errors.New("restore backup: store is nil")
	}
	if opts.DataDir == "" {
		return RestoreResult{}, errors.New("restore backup: data directory is empty")
	}
	clk := opts.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	dataDir := filepath.Clean(opts.DataDir)
	parent := filepath.Dir(dataDir)
	if parent == dataDir {
		return RestoreResult{}, fmt.Errorf("restore backup: data directory %s cannot be a filesystem root", dataDir)
	}

	var target opt.Val[backupfmt.UnixNanos]
	if t, ok := opts.ToTime.Get(); ok {
		if ns, inRange := unixNanosBounded(t); inRange {
			target = opt.Some(ns)
		} else {
			reader, err := OpenSnapshotReader(ctx, opts.Store)
			if err != nil {
				return RestoreResult{}, err
			}
			w := reader.Window()
			return RestoreResult{}, errors.Join(
				fmt.Errorf("requested restore time %s is outside restorable range %s", t.UTC().Format(time.RFC3339Nano), w),
				reader.Close(),
			)
		}
	}
	reader, err := openSnapshotReaderAt(ctx, opts.Store, target)
	if err != nil {
		return RestoreResult{}, err
	}
	defer func() {
		retErr = errors.Join(retErr, reader.Close())
	}()

	cutTime, err := reader.validateWindow(opts.ToTime)
	if err != nil {
		return RestoreResult{}, err
	}
	targetExisted, err := checkTargetDataDir(opts.FS, dataDir)
	if err != nil {
		return RestoreResult{}, err
	}
	if err := ensureParentDir(opts.FS, parent); err != nil {
		return RestoreResult{}, err
	}

	stagingDir, err := createStagingDir(opts.FS, parent)
	if err != nil {
		return RestoreResult{}, err
	}
	committed := false
	defer func() {
		if !committed {
			retErr = errors.Join(retErr, removeAllFS(opts.FS, stagingDir))
		}
	}()

	stagingRoot, err := vfs.OpenRoot(opts.FS, stagingDir)
	if err != nil {
		return RestoreResult{}, fmt.Errorf("restore backup: open staging root %s: %w", stagingDir, err)
	}
	stagingClosed := false
	closeStaging := func() error {
		if stagingClosed {
			return nil
		}
		stagingClosed = true
		return stagingRoot.Close()
	}
	defer func() {
		retErr = errors.Join(retErr, closeStaging())
	}()

	if err := stagingRoot.MkdirAll(shardsDirName); err != nil {
		return RestoreResult{}, fmt.Errorf("restore backup: create staging shards dir: %w", err)
	}

	smAtCut, err := reader.shardMapAt(cutTime)
	if err != nil {
		return RestoreResult{}, err
	}
	var (
		maxRefLSN        logentry.LSN
		maxCatVer        logentry.LSN
		maxShardMapEpoch ids.ShardMapEpoch
	)
	recordFloors := func(st shardReplayStats) {
		maxRefLSN = max(maxRefLSN, st.maxRefLSN)
		maxCatVer = max(maxCatVer, st.maxCatalogVer)
		maxShardMapEpoch = max(maxShardMapEpoch, st.maxShardMapEpoch)
	}

	replayedTenants := map[ids.ShardID]bool{}
	for _, sid := range smAtCut.ActiveTenantShards() {
		st, err := replayShardIntoStaging(ctx, reader, stagingRoot, opts.FS, stagingDir, sid, cutTime, clk,
			func(_ *statemachine.Machine, fr DecodedWALFrame) (bool, error) {
				return fr.Meta.Time > cutTime, nil
			},
		)
		if err != nil {
			return RestoreResult{}, err
		}
		recordFloors(st)
		replayedTenants[sid] = true
	}

	skipRefLSN := defectOn(defectRestoreSkipsRefLSN)
	globalStats, err := replayShardIntoStaging(ctx, reader, stagingRoot, opts.FS, stagingDir, shardmap.GlobalID, cutTime, clk,
		func(m *statemachine.Machine, fr DecodedWALFrame) (bool, error) {
			if skipRefLSN && maxRefLSN > 0 && fr.Meta.LSN >= maxRefLSN {
				return true, nil
			}
			return fr.Meta.Time > cutTime && m.AppliedLSN() >= maxRefLSN, nil
		},
	)
	if err != nil {
		return RestoreResult{}, err
	}
	if !skipRefLSN && globalStats.appliedLSN < maxRefLSN {
		return RestoreResult{}, fmt.Errorf("restore backup: global shard applied LSN %d is below referenced ref_lsn %d", globalStats.appliedLSN, maxRefLSN)
	}
	recordFloors(globalStats)

	metaStats, err := replayShardIntoStaging(ctx, reader, stagingRoot, opts.FS, stagingDir, shardmap.MetaID, cutTime, clk,
		func(m *statemachine.Machine, fr DecodedWALFrame) (bool, error) {
			if fr.Meta.Time <= cutTime {
				return false, nil
			}
			var smEpoch ids.ShardMapEpoch
			smVal, err := metaEpochOf(m)
			if err != nil {
				return false, err
			}
			if sm, ok := smVal.Get(); ok {
				smEpoch = sm.Epoch
			}
			return m.CatalogVersion() >= maxCatVer && smEpoch >= maxShardMapEpoch, nil
		},
	)
	if err != nil {
		return RestoreResult{}, err
	}
	if metaStats.appliedLSN < maxCatVer || metaStats.catalogVersion < maxCatVer {
		return RestoreResult{}, fmt.Errorf("restore backup: meta shard LSN %d (catalog version %d) is below referenced catalog_version %d",
			metaStats.appliedLSN, metaStats.catalogVersion, maxCatVer)
	}
	finalSM, ok := metaStats.shardMap.Get()
	if !ok {
		return RestoreResult{}, &ArchiveError{Msg: "restore backup: restored meta shard has no shard_map"}
	}
	if finalSM.Epoch < maxShardMapEpoch {
		return RestoreResult{}, fmt.Errorf("restore backup: meta shard_map epoch %d is below referenced shard_map_epoch %d", finalSM.Epoch, maxShardMapEpoch)
	}

	finalTenants := finalSM.ActiveTenantShards()
	finalTenantSet := make(map[ids.ShardID]bool, len(finalTenants))
	for _, sid := range finalTenants {
		finalTenantSet[sid] = true
		if replayedTenants[sid] {
			continue
		}
		st, err := replayShardIntoStaging(ctx, reader, stagingRoot, opts.FS, stagingDir, sid, cutTime, clk,
			func(_ *statemachine.Machine, fr DecodedWALFrame) (bool, error) {
				return fr.Meta.Time > cutTime, nil
			},
		)
		if err != nil {
			return RestoreResult{}, err
		}
		if !skipRefLSN && st.maxRefLSN > globalStats.appliedLSN {
			return RestoreResult{}, fmt.Errorf("restore backup: tenant shard %q references ref_lsn %d above restored global LSN %d", sid, st.maxRefLSN, globalStats.appliedLSN)
		}
		if st.maxCatalogVer > metaStats.catalogVersion {
			return RestoreResult{}, fmt.Errorf("restore backup: tenant shard %q references catalog_version %d above restored meta catalog version %d", sid, st.maxCatalogVer, metaStats.catalogVersion)
		}
		if st.maxShardMapEpoch > finalSM.Epoch {
			return RestoreResult{}, fmt.Errorf("restore backup: tenant shard %q references shard_map_epoch %d above restored meta epoch %d", sid, st.maxShardMapEpoch, finalSM.Epoch)
		}
	}
	for sid := range replayedTenants {
		if !finalTenantSet[sid] {
			if err := removeAllFS(opts.FS, filepath.Join(stagingDir, shardsDirName, string(sid))); err != nil {
				return RestoreResult{}, err
			}
		}
	}

	finalShards := make([]ids.ShardID, 0, 2+len(finalTenants))
	finalShards = append(finalShards, shardmap.MetaID, shardmap.GlobalID)
	finalShards = append(finalShards, finalTenants...)

	src, err := readMetaDatabaseHistory(opts.FS, stagingDir, clk)
	if errors.Is(err, diskerr.ErrDataCorrupted) {
		return RestoreResult{}, &ArchiveError{Msg: fmt.Sprintf("restore backup: %v", err), Err: err}
	}
	if err != nil {
		return RestoreResult{}, err
	}
	// Any commit of a takeover history replayed before the restored
	// directory's first start applies the destination identity to Meta still
	// carries the identity of the takeover's Meta base (history number 1).
	baseID, hasBaseID := metaStats.metaBaseIdentity.Get()
	preFirstStartTakeover := reader.cutHist.Index > 1 && hasBaseID && baseID.Number() == 1 && src == baseID
	if src.DatabaseID() != reader.DatabaseID() && !preFirstStartTakeover {
		return RestoreResult{}, &ArchiveError{
			Msg: fmt.Sprintf("restore backup: meta database ID %s does not match archive database ID %s", src.DatabaseID(), reader.DatabaseID()),
		}
	}
	newHistory, err := pickNewDatabaseHistory(opts.NewDBID, src)
	if err != nil {
		return RestoreResult{}, fmt.Errorf("restore backup: %w", err)
	}
	var mode FixupMode = FixupRestore{}
	if opts.Quiesce {
		mode = FixupRestoreQuiesced{
			PausedAt: ids.EpochMicrosOf(time.Unix(0, int64(cutTime)).UTC()),
		}
	}
	seedLSNs, err := ApplyPreStartFixup(opts.FS, stagingDir, finalShards, newHistory, mode, clk)
	if err != nil {
		return RestoreResult{}, err
	}
	if err := writeRestoredSource(stagingRoot, stagingDir, backupfmt.BackupSource{
		DestinationID: reader.destID,
		DatabaseID:    reader.DatabaseID(),
		Current:       reader.current,
		Cut: backupfmt.Cut{
			History:  reader.cutHist,
			Seq:      reader.cutSeq,
			CommitID: reader.cutID,
			ToTime:   cutTime,
		},
	}); err != nil {
		return RestoreResult{}, err
	}

	if err := publishStagingDir(opts.FS, stagingRoot, closeStaging, stagingDir, dataDir, parent, targetExisted, "restore backup"); err != nil {
		return RestoreResult{}, err
	}
	committed = true
	return RestoreResult{
		SourceDatabaseID: reader.DatabaseID(),
		DatabaseHistory:  newHistory,
		CutTime:          cutTime,
		TMin:             reader.Window().TMin,
		TSafe:            reader.Window().TSafe,
		Shards:           finalShards,
		SeedLSNs:         seedLSNs,
	}, nil
}

func replayShardIntoStaging(
	ctx context.Context,
	reader *SnapshotReader,
	stagingRoot vfs.Root,
	fsys vfs.FS,
	stagingDir string,
	shardID ids.ShardID,
	cutTime backupfmt.UnixNanos,
	clk clock.Clock,
	stopAt func(*statemachine.Machine, DecodedWALFrame) (bool, error),
) (st shardReplayStats, retErr error) {
	base, err := reader.selectBase(shardID, cutTime)
	if err != nil {
		return shardReplayStats{}, err
	}
	shardRel := filepath.Join(shardsDirName, string(shardID))
	if err := stagingRoot.MkdirAll(shardRel); err != nil {
		return shardReplayStats{}, fmt.Errorf("restore backup: create shard directory %s: %w", shardID, err)
	}
	for _, f := range base.manifest.Files {
		payload, err := reader.ReadBaseObject(ctx, shardID, f)
		if err != nil {
			return shardReplayStats{}, err
		}
		if err := writeConfinedFile(stagingRoot, filepath.ToSlash(filepath.Join(shardRel, filepath.FromSlash(f.Path))), payload); err != nil {
			return shardReplayStats{}, err
		}
	}
	if err := stagingRoot.SyncDir(shardRel); err != nil {
		return shardReplayStats{}, fmt.Errorf("restore backup: sync staged shard directory %s: %w", shardID, err)
	}

	ex := background.New(background.Options{Clock: clk, Stepped: true})
	m, err := statemachine.Open(fsys, filepath.Join(stagingDir, shardRel), statemachine.Options{
		CatalogOnly: shardID == shardmap.MetaID,
		Tables:      kv.Options{Clock: clk, Executor: ex},
	})
	if err != nil {
		return shardReplayStats{}, errors.Join(fmt.Errorf("restore backup: open staged shard %q: %w", shardID, err), ex.Close())
	}
	defer func() {
		retErr = errors.Join(retErr, m.Close(), ex.Close())
	}()

	if m.AppliedLSN() != base.manifest.CheckpointLSN {
		return shardReplayStats{}, archiveErr(base.key, opt.Some(int64(backupfmt.EnvelopeHeaderSize)),
			fmt.Sprintf("shard %q base checkpoint applied LSN %d does not match manifest LSN %d", shardID, m.AppliedLSN(), base.manifest.CheckpointLSN), nil)
	}
	if shardID == shardmap.MetaID {
		baseID, berr := readMetaDatabaseHistoryFrom(m)
		if errors.Is(berr, diskerr.ErrDataCorrupted) {
			return shardReplayStats{}, &ArchiveError{Msg: fmt.Sprintf("restore backup: %v", berr), Err: berr}
		}
		if berr != nil {
			return shardReplayStats{}, berr
		}
		st.metaBaseIdentity = opt.Some(baseID)
	}

	st.maxCatalogVer = logentry.LSN(base.manifest.CatalogVersion)
	st.maxShardMapEpoch = base.manifest.ShardMapEpoch
	shippedLSN, hasEnd := reader.db.ends[shardID]
	nextLSN := base.manifest.CheckpointLSN + 1
	prevTime := base.manifest.CutTime
	reachedCut := hasEnd && nextLSN > shippedLSN
	spans := reader.db.wals[shardID]
	for si, sp := range spans {
		if reachedCut || sp.last < nextLSN {
			continue
		}
		if hasEnd && sp.first > shippedLSN {
			break
		}
		frames, err := readSpan(ctx, reader.store, reader.db.id, sp)
		if err != nil {
			if sp.object && errors.Is(err, objstore.ErrNotFound) {
				return shardReplayStats{}, missingSpanGapError(ctx, reader.store, reader.db.id, shardID, sp, spans[si+1:], nextLSN, shippedLSN, hasEnd, prevTime)
			}
			return shardReplayStats{}, err
		}
		for _, fr := range frames {
			if fr.Meta.LSN < nextLSN {
				prevTime = fr.Meta.Time
				continue
			}
			if hasEnd && fr.Meta.LSN > shippedLSN {
				reachedCut = nextLSN > shippedLSN
				break
			}
			if fr.Meta.LSN != nextLSN {
				return shardReplayStats{}, &LSNGapError{
					ShardID:      shardID,
					MissingFirst: nextLSN,
					MissingLast:  fr.Meta.LSN - 1,
					PrevTime:     opt.Some(prevTime),
					NextTime:     opt.Some(fr.Meta.Time),
				}
			}
			stop, serr := stopAt(m, fr)
			if serr != nil {
				return shardReplayStats{}, serr
			}
			if stop {
				reachedCut = true
				break
			}
			if err := m.Apply(fr.Meta.LSN, fr.Entry); err != nil {
				return shardReplayStats{}, fmt.Errorf("restore backup: apply shard %q LSN %d: %w", shardID, fr.Meta.LSN, err)
			}
			if shardID != shardmap.MetaID {
				st.maxCatalogVer = max(st.maxCatalogVer, logentry.LSN(fr.Meta.CatalogVersion))
				st.maxShardMapEpoch = max(st.maxShardMapEpoch, fr.Meta.ShardMapEpoch)
				if ref, ok := fr.Meta.RefLSN.Get(); ok {
					st.maxRefLSN = max(st.maxRefLSN, ref)
				}
			}
			prevTime = fr.Meta.Time
			nextLSN++
			if hasEnd && nextLSN > shippedLSN {
				reachedCut = true
				break
			}
		}
	}
	if !reachedCut && hasEnd && nextLSN <= shippedLSN {
		return shardReplayStats{}, &LSNGapError{
			ShardID:      shardID,
			MissingFirst: nextLSN,
			MissingLast:  shippedLSN,
			PrevTime:     opt.Some(prevTime),
		}
	}
	if err := m.Checkpoint(); err != nil {
		return shardReplayStats{}, fmt.Errorf("restore backup: checkpoint staged shard %q: %w", shardID, err)
	}
	st.appliedLSN = m.AppliedLSN()
	st.catalogVersion = m.CatalogVersion()
	if shardID == shardmap.MetaID {
		smVal, err := metaEpochOf(m)
		if err != nil {
			return shardReplayStats{}, err
		}
		st.shardMap = smVal
	}
	return st, nil
}

func metaEpochOf(m *statemachine.Machine) (opt.Val[shardmap.Map], error) {
	v, err := m.Views().View()
	if err != nil {
		return opt.None[shardmap.Map](), fmt.Errorf("restore backup: open meta view for shard_map: %w", err)
	}
	raw, found, gerr := v.Get(keyspace.ShardMapKey())
	cerr := v.Close()
	if err := errors.Join(gerr, cerr); err != nil {
		return opt.None[shardmap.Map](), fmt.Errorf("restore backup: read meta shard_map: %w", err)
	}
	if !found {
		return opt.None[shardmap.Map](), nil
	}
	sm, err := shardmap.Unmarshal(raw)
	if err != nil {
		return opt.None[shardmap.Map](), fmt.Errorf("restore backup: decode meta shard_map: %w", err)
	}
	return opt.Some(sm), nil
}

// pickNewDatabaseHistory returns the identity of a database that Restore or a
// clone makes from src. Its database ID and history ID both differ from src.
func pickNewDatabaseHistory(override opt.Val[ids.DatabaseID], src ids.DatabaseHistory) (ids.DatabaseHistory, error) {
	var dbID ids.DatabaseID
	if id, ok := override.Get(); ok {
		if id == (ids.DatabaseID{}) {
			return ids.DatabaseHistory{}, errors.New("override database ID is zero")
		}
		if id == src.DatabaseID() {
			return ids.DatabaseHistory{}, fmt.Errorf("override database ID %s is the source database ID", id)
		}
		dbID = id
	} else {
		var err error
		dbID, err = pickFreshDatabaseID(src.DatabaseID())
		if err != nil {
			return ids.DatabaseHistory{}, err
		}
	}
	histID, err := pickFreshHistoryID(src.HistoryID())
	if err != nil {
		return ids.DatabaseHistory{}, err
	}
	return ids.NewDatabaseHistory(dbID, 1, histID)
}

func pickFreshDatabaseID(source ids.DatabaseID) (ids.DatabaseID, error) {
	for range 4 {
		id, err := ids.NewDatabaseID(rand.Reader)
		if err != nil {
			return ids.DatabaseID{}, fmt.Errorf("generate database ID: %w", err)
		}
		if id != source {
			return id, nil
		}
	}
	return ids.DatabaseID{}, errors.New("generated database ID matched source database ID")
}

func pickFreshHistoryID(source ids.HistoryID) (ids.HistoryID, error) {
	for range 4 {
		id, err := ids.NewHistoryID(rand.Reader)
		if err != nil {
			return ids.HistoryID{}, err
		}
		if id != source {
			return id, nil
		}
	}
	return ids.HistoryID{}, errors.New("generated history ID matched source history ID")
}

func checkTargetDataDir(fsys vfs.FS, dataDir string) (bool, error) {
	info, err := fsys.Stat(dataDir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("restore backup: stat data directory %s: %w", dataDir, err)
	case !info.IsDir():
		return false, fmt.Errorf("restore backup: data directory %s is not a directory", dataDir)
	}
	entries, err := fsys.List(dataDir)
	if err != nil {
		return false, fmt.Errorf("restore backup: list data directory %s: %w", dataDir, err)
	}
	if len(entries) > 0 {
		return false, fmt.Errorf("restore backup: data directory %s is not empty", dataDir)
	}
	return true, nil
}

// ensureParentDir makes dir and each missing parent, and syncs the parent of
// each directory it creates as well as the parent of dir when dir exists.
func ensureParentDir(fsys vfs.FS, dir string) error {
	dir = filepath.Clean(dir)
	parent := filepath.Dir(dir)
	info, err := fsys.Stat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if parent != dir {
			if err := ensureParentDir(fsys, parent); err != nil {
				return err
			}
		}
		if err := fsys.Mkdir(dir); err != nil {
			return fmt.Errorf("restore backup: create parent directory %s: %w", dir, err)
		}
	case err != nil:
		return fmt.Errorf("restore backup: stat parent directory %s: %w", dir, err)
	case !info.IsDir():
		return fmt.Errorf("restore backup: parent path %s is not a directory", dir)
	}
	if parent == dir {
		return nil
	}
	return syncDir(fsys, parent)
}

func createStagingDir(fsys vfs.FS, parent string) (string, error) {
	return createStagingDirWithPrefix(fsys, parent, ".osmia-restore-")
}

func createStagingDirWithPrefix(fsys vfs.FS, parent, prefix string) (string, error) {
	var raw [8]byte
	for range 8 {
		if _, err := rand.Read(raw[:]); err != nil {
			return "", fmt.Errorf("generate staging directory name: %w", err)
		}
		dir := filepath.Join(parent, prefix+hex.EncodeToString(raw[:]))
		err := fsys.Mkdir(dir)
		if err == nil {
			return dir, nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return "", fmt.Errorf("create staging directory %s: %w", dir, err)
		}
	}
	return "", errors.New("failed to allocate unique staging directory")
}

type stagingRecordFile struct {
	root vfs.Root
	dir  string
}

func (s stagingRecordFile) Path() string { return filepath.Join(s.dir, RecordFile) }

func (s stagingRecordFile) Load() (opt.Val[[]byte], error) {
	return opt.None[[]byte](), nil
}

func (s stagingRecordFile) Save(data []byte) error {
	return writeConfinedFile(s.root, RecordFile, data)
}

func writeRestoredSource(stagingRoot vfs.Root, stagingDir string, src backupfmt.BackupSource) error {
	records := NewRecordStore(stagingRecordFile{root: stagingRoot, dir: stagingDir})
	if err := records.Update(func(rec *backupfmt.BackupRecord) error {
		rec.Source = opt.Some(src)
		return nil
	}); err != nil {
		return fmt.Errorf("restore backup: write backup source record: %w", err)
	}
	return nil
}

func publishStagingDir(
	fsys vfs.FS,
	stagingRoot vfs.Root,
	closeStaging func() error,
	stagingDir, dataDir, parent string,
	targetExisted bool,
	op string,
) error {
	if err := stagingRoot.SyncDir(shardsDirName); err != nil {
		return fmt.Errorf("%s: sync staging shards dir: %w", op, err)
	}
	if err := stagingRoot.SyncDir("."); err != nil {
		return fmt.Errorf("%s: sync staging dir: %w", op, err)
	}
	if err := closeStaging(); err != nil {
		return fmt.Errorf("%s: close staging root: %w", op, err)
	}
	if err := fsys.Rename(stagingDir, dataDir); err != nil {
		if targetExisted && errors.Is(err, fs.ErrExist) {
			if rerr := fsys.Remove(dataDir); rerr != nil {
				return fmt.Errorf("%s: remove empty target data directory %s: %w", op, dataDir, errors.Join(err, rerr))
			}
			err = fsys.Rename(stagingDir, dataDir)
		}
		if err != nil {
			return fmt.Errorf("%s: publish data directory %s: %w", op, dataDir, err)
		}
	}
	if err := syncDir(fsys, parent); err != nil {
		cleanupErr := errors.Join(removeAllFS(fsys, dataDir), syncDir(fsys, parent))
		return fmt.Errorf("%s: sync parent directory %s: %w", op, parent, errors.Join(err, cleanupErr))
	}
	return nil
}

func syncDir(fsys vfs.FS, dir string) error {
	d, err := fsys.OpenDir(dir)
	if err != nil {
		return err
	}
	serr := d.Sync()
	cerr := d.Close()
	return errors.Join(serr, cerr)
}

func removeAllFS(fsys vfs.FS, path string) error {
	info, err := fsys.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.IsDir() {
		entries, err := fsys.List(path)
		if err != nil {
			return err
		}
		slices.Sort(entries)
		var errs error
		for _, name := range entries {
			errs = errors.Join(errs, removeAllFS(fsys, filepath.Join(path, name)))
		}
		if errs != nil {
			return errs
		}
	}
	if err := fsys.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}
