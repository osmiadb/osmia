package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

const (
	walLockFileName = "LOCK"
	kvDirName       = "kv"
	kvLockFileName  = "lock"
)

// CloneLocalOptions configures CloneLocal.
type CloneLocalOptions struct {
	FS      vfs.FS
	FromDir string
	DataDir string
	Clock   clock.Clock
	NewDBID opt.Val[ids.DatabaseID]
}

// CloneLocal creates a fresh, background-paused, credential-scrubbed clone
// from a stopped local data directory without mutating the source directory.
// It fails immediately if the source WAL or shard KV locks are held by a
// running server or if opts.DataDir exists and is non-empty.
func CloneLocal(ctx context.Context, opts CloneLocalOptions) (res CloneResult, retErr error) {
	if opts.FS == nil {
		return CloneResult{}, errors.New("clone local: filesystem is nil")
	}
	if opts.FromDir == "" {
		return CloneResult{}, errors.New("clone local: source directory is empty")
	}
	if opts.DataDir == "" {
		return CloneResult{}, errors.New("clone local: data directory is empty")
	}
	clk := opts.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	fromDir := filepath.Clean(opts.FromDir)
	dataDir := filepath.Clean(opts.DataDir)
	parent := filepath.Dir(dataDir)
	if parent == dataDir {
		return CloneResult{}, fmt.Errorf("clone local: data directory %s cannot be a filesystem root", dataDir)
	}
	if dataDir == fromDir || stringsHasPathPrefix(dataDir, fromDir) {
		return CloneResult{}, fmt.Errorf("clone local: target data directory %s cannot be inside source directory %s", dataDir, fromDir)
	}
	if err := requireExistingDir(opts.FS, fromDir, "source directory"); err != nil {
		return CloneResult{}, err
	}
	walDir := filepath.Join(fromDir, walDirName)
	shardsDir := filepath.Join(fromDir, shardsDirName)
	if err := requireExistingDir(opts.FS, walDir, "source WAL directory"); err != nil {
		return CloneResult{}, err
	}
	if err := requireExistingDir(opts.FS, shardsDir, "source shards directory"); err != nil {
		return CloneResult{}, err
	}

	targetExisted, err := checkTargetDataDir(opts.FS, dataDir)
	if err != nil {
		return CloneResult{}, err
	}

	shardIDs, err := discoverLocalShardIDs(opts.FS, shardsDir)
	if err != nil {
		return CloneResult{}, err
	}

	// Acquire exclusive non-blocking locks on existing lock files only so a
	// source directory is never mutated (no lock file created if absent).
	locks, err := acquireSourceLocks(opts.FS, walDir, shardsDir, shardIDs)
	if err != nil {
		return CloneResult{}, err
	}
	defer func() {
		for i := len(locks) - 1; i >= 0; i-- {
			if cerr := locks[i].Close(); cerr != nil {
				retErr = errors.Join(retErr, fmt.Errorf("release source lock: %w", cerr))
			}
		}
	}()

	if err := ensureParentDir(opts.FS, parent); err != nil {
		return CloneResult{}, err
	}
	stagingDir, err := createStagingDirWithPrefix(opts.FS, parent, ".osmia-clone-")
	if err != nil {
		return CloneResult{}, fmt.Errorf("clone local: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			retErr = errors.Join(retErr, removeAllFS(opts.FS, stagingDir))
		}
	}()
	stagingRoot, err := vfs.OpenRoot(opts.FS, stagingDir)
	if err != nil {
		return CloneResult{}, fmt.Errorf("clone local: open staging root %s: %w", stagingDir, err)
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
		return CloneResult{}, fmt.Errorf("clone local: create staging shards dir: %w", err)
	}
	for _, sid := range shardIDs {
		srcShard := filepath.Join(shardsDir, string(sid))
		dstRel := path.Join(shardsDirName, string(sid))
		if err := copyShardTree(opts.FS, stagingRoot, srcShard, dstRel); err != nil {
			return CloneResult{}, fmt.Errorf("clone local: copy shard %q: %w", sid, err)
		}
	}

	maxEntryTime, err := replayLocalWAL(ctx, opts.FS, walDir, stagingDir, shardIDs, clk)
	if err != nil {
		return CloneResult{}, err
	}
	sourceHistory, err := readMetaDatabaseHistory(opts.FS, stagingDir, clk)
	if err != nil {
		return CloneResult{}, err
	}
	newHistory, err := pickNewDatabaseHistory(opts.NewDBID, sourceHistory, opt.None[ids.DatabaseID]())
	if err != nil {
		return CloneResult{}, fmt.Errorf("clone local: %w", err)
	}
	seedLSNs, err := ApplyPreStartFixup(opts.FS, stagingDir, shardIDs, newHistory, FixupClone{
		PausedAt: ids.EpochMicrosOf(maxEntryTime.UTC()),
	}, clk)
	if err != nil {
		return CloneResult{}, err
	}
	if err := publishStagingDir(opts.FS, stagingRoot, closeStaging, stagingDir, dataDir, parent, targetExisted, "clone local"); err != nil {
		return CloneResult{}, err
	}
	committed = true
	return CloneResult{
		DatabaseHistory: newHistory,
		CutTime:         maxEntryTime.UTC(),
		Shards:          shardIDs,
		SeedLSNs:        seedLSNs,
	}, nil
}

func stringsHasPathPrefix(target, dir string) bool {
	rel, err := filepath.Rel(dir, target)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

func requireExistingDir(fsys vfs.FS, dir, what string) error {
	info, err := fsys.Stat(dir)
	if err != nil {
		return fmt.Errorf("clone local: stat %s %s: %w", what, dir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("clone local: %s %s is not a directory", what, dir)
	}
	return nil
}

func discoverLocalShardIDs(fsys vfs.FS, shardsDir string) ([]ids.ShardID, error) {
	names, err := fsys.List(shardsDir)
	if err != nil {
		return nil, fmt.Errorf("clone local: list shards dir %s: %w", shardsDir, err)
	}
	var out []ids.ShardID
	for _, name := range names {
		sid := ids.ShardID(name)
		if !isCanonicalCloneShardID(sid) {
			return nil, fmt.Errorf("clone local: unexpected shard directory %q", name)
		}
		info, err := fsys.Stat(filepath.Join(shardsDir, name))
		if err != nil {
			return nil, fmt.Errorf("clone local: stat shard %q: %w", sid, err)
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("clone local: shard entry %q is not a directory", name)
		}
		out = append(out, sid)
	}
	out = sortCanonicalShards(out)
	if !slices.Contains(out, shardmap.MetaID) || !slices.Contains(out, shardmap.GlobalID) {
		return nil, fmt.Errorf("clone local: source shards dir %s must contain %q and %q", shardsDir, shardmap.MetaID, shardmap.GlobalID)
	}
	return out, nil
}

func acquireSourceLocks(fsys vfs.FS, walDir, shardsDir string, shardIDs []ids.ShardID) ([]io.Closer, error) {
	var paths []string
	walLock := filepath.Join(walDir, walLockFileName)
	info, err := fsys.Stat(walLock)
	if err != nil {
		return nil, fmt.Errorf("clone local: stat source WAL lock %s: %w", walLock, err)
	}
	if info.IsDir() {
		return nil, fmt.Errorf("clone local: source WAL lock %s is a directory", walLock)
	}
	paths = append(paths, walLock)

	for _, sid := range shardIDs {
		kvLock := filepath.Join(shardsDir, string(sid), kvDirName, kvLockFileName)
		linfo, err := fsys.Stat(kvLock)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("clone local: stat shard %q KV lock %s: %w", sid, kvLock, err)
		}
		if linfo.IsDir() {
			return nil, fmt.Errorf("clone local: shard %q KV lock %s is a directory", sid, kvLock)
		}
		paths = append(paths, kvLock)
	}

	locks := make([]io.Closer, 0, len(paths))
	for _, p := range paths {
		l, err := fsys.Lock(p)
		if err != nil {
			for i := len(locks) - 1; i >= 0; i-- {
				err = errors.Join(err, locks[i].Close())
			}
			return nil, fmt.Errorf("clone local: source directory is locked (%s): %w", p, err)
		}
		locks = append(locks, l)
	}
	return locks, nil
}

func copyShardTree(fsys vfs.FS, dstRoot vfs.Root, srcDir, dstRel string) error {
	if err := dstRoot.MkdirAll(filepath.FromSlash(dstRel)); err != nil {
		return err
	}
	entries, err := fsys.List(srcDir)
	if err != nil {
		return err
	}
	buf := make([]byte, 256<<10)
	for _, name := range entries {
		// Skip the KV lock file; staging opens its own State Machine lock.
		if path.Base(dstRel) == kvDirName && name == kvLockFileName {
			continue
		}
		srcChild := filepath.Join(srcDir, name)
		dstChild := path.Join(dstRel, name)
		info, err := fsys.Stat(srcChild)
		if err != nil {
			return err
		}
		if info.IsDir() {
			if err := copyShardTree(fsys, dstRoot, srcChild, dstChild); err != nil {
				return err
			}
			continue
		}
		if err := copyFileConfined(fsys, dstRoot, srcChild, dstChild, buf); err != nil {
			return err
		}
	}
	return dstRoot.SyncDir(filepath.FromSlash(dstRel))
}

func copyFileConfined(fsys vfs.FS, dstRoot vfs.Root, srcPath, dstRel string, buf []byte) (retErr error) {
	src, err := fsys.Open(srcPath)
	if err != nil {
		return fmt.Errorf("open source file %s: %w", srcPath, err)
	}
	defer func() {
		if cerr := src.Close(); cerr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("close source file %s: %w", srcPath, cerr))
		}
	}()
	dst, err := dstRoot.Create(filepath.FromSlash(dstRel))
	if err != nil {
		return fmt.Errorf("create staged file %s: %w", dstRel, err)
	}
	if _, err := io.CopyBuffer(dst, src, buf); err != nil {
		return errors.Join(fmt.Errorf("copy %s to %s: %w", srcPath, dstRel, err), dst.Close())
	}
	if err := errors.Join(dst.Sync(), dst.Close()); err != nil {
		return fmt.Errorf("finalize staged file %s: %w", dstRel, err)
	}
	return nil
}

func replayLocalWAL(ctx context.Context, fsys vfs.FS, walDir, stagingDir string, shardIDs []ids.ShardID, clk clock.Clock) (maxTime time.Time, retErr error) {
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	machines := make(map[ids.ShardID]*statemachine.Machine, len(shardIDs))
	defer func() {
		for _, sid := range shardIDs {
			if m := machines[sid]; m != nil {
				retErr = errors.Join(retErr, m.Close())
			}
		}
		retErr = errors.Join(retErr, ex.Close())
	}()

	for _, sid := range shardIDs {
		shardDir := filepath.Join(stagingDir, shardsDirName, string(sid))
		m, err := statemachine.Open(fsys, shardDir, statemachine.Options{
			CatalogOnly: sid == shardmap.MetaID,
			Tables:      kv.Options{Clock: clk, Executor: ex, Timeline: kv.InspectMode{}},
		})
		if err != nil {
			return time.Time{}, fmt.Errorf("clone local: open staged shard %q: %w", sid, err)
		}
		machines[sid] = m
		if lt := m.LeaderTime(); lt.After(maxTime) {
			maxTime = lt
		}
	}

	var (
		maxRefLSN        logentry.LSN
		maxCatVer        logentry.LSN
		maxShardMapEpoch ids.ShardMapEpoch
	)
	committedByShard, err := commitlog.ScanDirReadOnly(ctx, fsys, walDir, func(frame []commitlog.FrameEntry) error {
		for _, fe := range frame {
			m := machines[fe.ShardID]
			if m == nil {
				return fmt.Errorf("clone local: WAL references shard %q missing from shards directory", fe.ShardID)
			}
			entry, err := logentry.DecodeEntry(fe.LSN, fe.Data)
			if err != nil {
				return fmt.Errorf("clone local: decode WAL entry for shard %q LSN %d: %w", fe.ShardID, fe.LSN, err)
			}
			if fe.ShardID != shardmap.MetaID {
				maxCatVer = max(maxCatVer, entry.CatalogVersion)
				maxShardMapEpoch = max(maxShardMapEpoch, entry.ShardMapEpoch)
				if ref, ok := entry.RefLSN.Get(); ok {
					maxRefLSN = max(maxRefLSN, ref)
				}
			}
			if fe.LSN <= m.AppliedLSN() {
				continue
			}
			if fe.LSN != m.AppliedLSN()+1 {
				return fmt.Errorf("clone local: WAL gap for shard %q: got LSN %d, expected %d", fe.ShardID, fe.LSN, m.AppliedLSN()+1)
			}
			if err := m.Apply(fe.LSN, fe.Data); err != nil {
				return fmt.Errorf("clone local: apply shard %q LSN %d: %w", fe.ShardID, fe.LSN, err)
			}
			if entry.LeaderTime.After(maxTime) {
				maxTime = entry.LeaderTime
			}
		}
		return nil
	})
	if err != nil {
		return time.Time{}, fmt.Errorf("clone local: scan source WAL: %w", err)
	}
	for sid := range committedByShard {
		if machines[sid] == nil {
			return time.Time{}, fmt.Errorf("clone local: WAL references shard %q missing from shards directory", sid)
		}
	}
	for _, sid := range shardIDs {
		m := machines[sid]
		committedLSN := committedByShard[sid]
		if m.AppliedLSN() != committedLSN {
			return time.Time{}, fmt.Errorf("clone local: shard %q state LSN %d does not match WAL committed LSN %d", sid, m.AppliedLSN(), committedLSN)
		}
	}
	metaMachine := machines[shardmap.MetaID]
	finalSM, err := metaEpochOf(metaMachine)
	if err != nil {
		return time.Time{}, err
	}
	if _, err := validateClonedShardSetAndBounds(
		"clone local",
		shardIDs,
		machines[shardmap.GlobalID].AppliedLSN(),
		metaMachine.AppliedLSN(),
		metaMachine.CatalogVersion(),
		finalSM,
		maxRefLSN,
		maxCatVer,
		maxShardMapEpoch,
	); err != nil {
		return time.Time{}, err
	}

	for _, sid := range shardIDs {
		// The snapshot makes a checkpoint, and checks every file of its state.
		snap, err := machines[sid].TakeSnapshot()
		if err != nil {
			return time.Time{}, fmt.Errorf("clone local: checkpoint staged shard %q: %w", sid, err)
		}
		if err := snap.Close(); err != nil {
			return time.Time{}, fmt.Errorf("clone local: close the snapshot of staged shard %q: %w", sid, err)
		}
	}
	return maxTime, nil
}
