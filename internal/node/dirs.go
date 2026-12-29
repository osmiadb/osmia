package node

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/serverflags"
	"github.com/osmiadb/osmia/internal/opt"
)

// HasDatabase reports whether Open began to make a database in the data
// directory dir. A non-existent directory, an empty directory, or a directory
// holding only other entries such as lost+found (without wal) reports false.
func HasDatabase(fsys vfs.FS, dir string) (bool, error) {
	_, err := fsys.Stat(filepath.Join(dir, WALDir))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read the data directory %s (%s): %w", dir, serverflags.DataDir.Name(), err)
	}
	return true, nil
}

func defaultShardIDs(initMap opt.Val[shardmap.Map]) []ids.ShardID {
	if sm, ok := initMap.Get(); ok {
		active := sm.ActiveTenantShards()
		out := make([]ids.ShardID, 0, 2+len(active))
		out = append(out, shardmap.MetaID, shardmap.GlobalID)
		return append(out, active...)
	}
	return AllShardIDs()
}

// scannedShardDirs is what scanShardDirs found in <dataDir>/shards.
type scannedShardDirs struct {
	// ids holds every present shard ID in canonical order.
	ids []ids.ShardID
	// allEmpty reports that no present shard directory has an entry, which is
	// also true when there is no shard directory.
	allEmpty bool
}

// scanShardDirs ensures dataDir and <dataDir>/shards exist, validates every
// entry inside <dataDir>/shards is a directory with a canonical shard name,
// and returns the present shard IDs sorted in canonical order, together with
// whether all of those directories are empty.
func scanShardDirs(fsys vfs.FS, dataDir string) (scannedShardDirs, error) {
	if err := makeDataDir(fsys, dataDir); err != nil {
		return scannedShardDirs{}, err
	}
	shardsRoot := filepath.Join(dataDir, ShardsDir)
	if err := makeDataDir(fsys, shardsRoot); err != nil {
		return scannedShardDirs{}, err
	}
	names, err := fsys.List(shardsRoot)
	if err != nil {
		return scannedShardDirs{}, fmt.Errorf("list shard directory %s (%s): %w", shardsRoot, serverflags.DataDir.Name(), err)
	}
	var hasMeta, hasGlobal, nonEmpty bool
	var tenants []ids.ShardID
	for _, name := range names {
		sdir := filepath.Join(shardsRoot, name)
		info, err := fsys.Stat(sdir)
		if err != nil {
			return scannedShardDirs{}, diskerr.Corrupted(fmt.Errorf("stat shard directory %s: %w", sdir, err))
		}
		if !info.IsDir() {
			return scannedShardDirs{}, diskerr.Corrupted(fmt.Errorf("shard entry %s is not a directory", sdir))
		}
		id := ids.ShardID(name)
		switch {
		case id == shardmap.MetaID:
			hasMeta = true
		case id == shardmap.GlobalID:
			hasGlobal = true
		case shardmap.IsValidDataShardID(id):
			tenants = append(tenants, id)
		default:
			return scannedShardDirs{}, diskerr.Corrupted(fmt.Errorf("shard directory %s has non-canonical name %q", sdir, name))
		}
		if !nonEmpty {
			entries, err := fsys.List(sdir)
			if err != nil {
				return scannedShardDirs{}, diskerr.Corrupted(fmt.Errorf("list shard directory %s: %w", sdir, err))
			}
			if len(entries) > 0 {
				nonEmpty = true
			}
		}
	}
	slices.SortFunc(tenants, shardmap.CompareDataShardIDs)
	out := make([]ids.ShardID, 0, len(names))
	if hasMeta {
		out = append(out, shardmap.MetaID)
	}
	if hasGlobal {
		out = append(out, shardmap.GlobalID)
	}
	return scannedShardDirs{ids: append(out, tenants...), allEmpty: !nonEmpty}, nil
}

// resolveShardIDs chooses the shard IDs to open from the scanned shard
// directories and recovered CommitLog shard table.
//
// When a shard directory is non-empty and walShards is non-empty, the database
// has been bootstrapped: both meta and global must exist on disk, and only the
// scanned IDs are opened so Lead's cross-check rejects any missing shard.
//
// Otherwise (there is no shard directory, every one is empty, or walShards is
// empty), every scanned ID must belong to the initial shard map; Open returns
// the defaults, creates missing directories, opens all machines, replays the
// CommitLog into them, and relies on checkWALEnd to reject any unexpected
// applied state.
func resolveShardIDs(scanned scannedShardDirs, walShards []ids.ShardID, initMap opt.Val[shardmap.Map], shardsRoot string) ([]ids.ShardID, error) {
	if len(walShards) > 0 && !scanned.allEmpty {
		if !slices.Contains(scanned.ids, shardmap.MetaID) || !slices.Contains(scanned.ids, shardmap.GlobalID) {
			return nil, diskerr.Corrupted(fmt.Errorf("shard directory %s must contain both %q and %q", shardsRoot, shardmap.MetaID, shardmap.GlobalID))
		}
		return scanned.ids, nil
	}
	defaults := defaultShardIDs(initMap)
	for _, id := range scanned.ids {
		if !slices.Contains(defaults, id) {
			return nil, diskerr.Corrupted(fmt.Errorf("shard directory %s contains unreferenced shard %q", shardsRoot, id))
		}
	}
	return defaults, nil
}

// makeShardDirs makes the directories of shardIDs that do not exist, and
// syncs the directory that holds them, also when all of them exist.
func makeShardDirs(fsys vfs.FS, dir string, shardIDs []ids.ShardID) error {
	for _, id := range shardIDs {
		sdir := ShardDir(dir, id)
		info, err := fsys.Stat(sdir)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			if err := fsys.Mkdir(sdir); err != nil {
				return fmt.Errorf("make the data directory %s (%s): %w", sdir, serverflags.DataDir.Name(), err)
			}
		case err != nil:
			return fmt.Errorf("read the data directory %s (%s): %w", sdir, serverflags.DataDir.Name(), err)
		case !info.IsDir():
			return fmt.Errorf("the data directory %s (%s) is a file that is not a directory", sdir, serverflags.DataDir.Name())
		}
	}
	return syncDir(fsys, filepath.Join(dir, ShardsDir))
}

// makeDataDir makes the directory dir and each parent that does not exist,
// and syncs the parent of each directory that it makes. It syncs the parent
// of dir also when dir exists, because a stop of the process during an
// earlier start can leave a directory whose name is not durable. A loss of
// power then takes the directory away with all that is in it.
func makeDataDir(fsys vfs.FS, dir string) error {
	dir = filepath.Clean(dir)
	// Join with ".." so relative spellings such as "." and ".." resolve to
	// their real filesystem parent instead of lexical Dir results.
	parent := filepath.Join(dir, "..")
	info, err := fsys.Stat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if parent != dir {
			if err := makeDataDir(fsys, parent); err != nil {
				return err
			}
		}
		if err := fsys.Mkdir(dir); err != nil {
			return fmt.Errorf("make the data directory %s (%s): %w", dir, serverflags.DataDir.Name(), err)
		}
	case err != nil:
		return fmt.Errorf("read the data directory %s (%s): %w", dir, serverflags.DataDir.Name(), err)
	case !info.IsDir():
		return fmt.Errorf("the data directory %s (%s) is a file that is not a directory", dir, serverflags.DataDir.Name())
	}
	if parent == dir {
		return nil
	}
	return syncDir(fsys, parent)
}

// syncDir syncs the directory dir, which makes the names in it durable.
func syncDir(fsys vfs.FS, dir string) error {
	d, err := fsys.OpenDir(dir)
	if err != nil {
		return fmt.Errorf("open the directory %s to sync the names of the data directories in it: %w", dir, err)
	}
	serr := d.Sync()
	cerr := d.Close()
	if serr != nil {
		return fmt.Errorf("sync the directory %s, which holds data directories: %w", dir, serr)
	}
	if cerr != nil {
		return fmt.Errorf("close the directory %s after its sync: %w", dir, cerr)
	}
	return nil
}
