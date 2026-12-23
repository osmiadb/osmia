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
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/serverflags"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

func defaultShardIDs(initMap opt.Val[shardmap.Map]) []ids.ShardID {
	if sm, ok := initMap.Get(); ok {
		active := sm.ActiveTenantShards()
		out := make([]ids.ShardID, 0, 2+len(active))
		out = append(out, shardmap.MetaID, shardmap.GlobalID)
		return append(out, active...)
	}
	return AllShardIDs()
}

// scanShardDirs ensures dataDir and <dataDir>/shards exist, validates every
// entry inside <dataDir>/shards is a directory with a canonical shard name,
// and returns the present shard IDs sorted in canonical order.
func scanShardDirs(fsys vfs.FS, dataDir string) (diskIDs []ids.ShardID, hasMeta, hasGlobal bool, err error) {
	if err := makeDataDir(fsys, dataDir); err != nil {
		return nil, false, false, err
	}
	shardsRoot := filepath.Join(dataDir, ShardsDir)
	if err := makeDataDir(fsys, shardsRoot); err != nil {
		return nil, false, false, err
	}
	names, err := fsys.List(shardsRoot)
	if err != nil {
		return nil, false, false, fmt.Errorf("list shard directory %s (%s): %w", shardsRoot, serverflags.DataDir.Name(), err)
	}
	var tenants []ids.ShardID
	for _, name := range names {
		sdir := filepath.Join(shardsRoot, name)
		info, err := fsys.Stat(sdir)
		if err != nil {
			return nil, false, false, diskerr.Corrupted(fmt.Errorf("stat shard directory %s: %w", sdir, err))
		}
		if !info.IsDir() {
			return nil, false, false, diskerr.Corrupted(fmt.Errorf("shard entry %s is not a directory", sdir))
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
			return nil, false, false, diskerr.Corrupted(fmt.Errorf("shard directory %s has non-canonical name %q", sdir, name))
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
	return append(out, tenants...), hasMeta, hasGlobal, nil
}

// resolveShardIDs chooses the shard IDs to open from the scanned shard
// directories and recovered CommitLog shard table.
//
// When diskIDs is empty, it returns the initial shard map (allowing first open
// and replay from a pre-populated CommitLog into an empty shards directory).
// When diskIDs is non-empty and walShards is non-empty, the database has been
// bootstrapped: both meta and global must exist on disk, and only diskIDs are
// opened so Lead's cross-check rejects any missing shard. When diskIDs is a
// non-empty strict subset of the initial shard map and walShards is empty,
// incompleteBootstrap is true so the caller verifies no existing shard holds
// committed state or 0x17 shard_map before creating the missing initial shard
// directories.
func resolveShardIDs(diskIDs []ids.ShardID, hasMeta, hasGlobal bool, walShards []ids.ShardID, initMap opt.Val[shardmap.Map], shardsRoot string) (shardIDs []ids.ShardID, incompleteBootstrap bool, err error) {
	defaults := defaultShardIDs(initMap)
	if len(diskIDs) == 0 {
		return defaults, false, nil
	}
	if len(walShards) > 0 {
		if !hasMeta || !hasGlobal {
			return nil, false, diskerr.Corrupted(fmt.Errorf("shard directory %s must contain both %q and %q", shardsRoot, shardmap.MetaID, shardmap.GlobalID))
		}
		return diskIDs, false, nil
	}
	defaultSet := make(map[ids.ShardID]struct{}, len(defaults))
	for _, id := range defaults {
		defaultSet[id] = struct{}{}
	}
	for _, id := range diskIDs {
		if _, ok := defaultSet[id]; !ok {
			return nil, false, diskerr.Corrupted(fmt.Errorf("shard directory %s contains unreferenced shard %q", shardsRoot, id))
		}
	}
	if len(diskIDs) == len(defaults) {
		return diskIDs, false, nil
	}
	return defaults, true, nil
}

// checkUnbootstrappedMachines rejects a partial shard directory set when any
// existing shard already holds committed entries, a checkpoint, or 0x17
// shard_map on Meta.
func checkUnbootstrappedMachines(shardIDs []ids.ShardID, machines []*statemachine.Machine, hasMeta, hasGlobal bool, shardsRoot string) error {
	for i, m := range machines {
		if m == nil {
			continue
		}
		cp, err := m.CheckpointLSN()
		if err != nil {
			return fmt.Errorf("read the checkpoint LSN of shard %q: %w", shardIDs[i], err)
		}
		initialized := m.AppliedLSN() > 0 || cp > 0
		if !initialized && shardIDs[i] == shardmap.MetaID {
			v, verr := m.Views().View()
			if verr != nil {
				return fmt.Errorf("open meta view to check shard bootstrap: %w", verr)
			}
			_, found, gerr := v.Get(keyspace.ShardMapKey())
			gerr = errors.Join(gerr, v.Close())
			if gerr != nil {
				return fmt.Errorf("check meta shard map during bootstrap: %w", gerr)
			}
			initialized = found
		}
		if !initialized {
			continue
		}
		if !hasMeta || !hasGlobal {
			return diskerr.Corrupted(fmt.Errorf("shard directory %s must contain both %q and %q", shardsRoot, shardmap.MetaID, shardmap.GlobalID))
		}
		for j, other := range machines {
			if other == nil {
				return diskerr.Corrupted(fmt.Errorf("shard directory %s is missing initialized shard %q", shardsRoot, shardIDs[j]))
			}
		}
	}
	return nil
}

func makeShardDirs(fsys vfs.FS, dir string, shardIDs []ids.ShardID) error {
	shardsRoot := filepath.Join(dir, ShardsDir)
	created := false
	for _, id := range shardIDs {
		sdir := ShardDir(dir, id)
		info, err := fsys.Stat(sdir)
		switch {
		case err == nil && !info.IsDir():
			return fmt.Errorf("the data directory %s (%s) is a file that is not a directory", sdir, serverflags.DataDir.Name())
		case err == nil:
			continue
		case !errors.Is(err, fs.ErrNotExist):
			return fmt.Errorf("read the data directory %s (%s): %w", sdir, serverflags.DataDir.Name(), err)
		}
		if err := fsys.Mkdir(sdir); err != nil {
			return fmt.Errorf("make the data directory %s (%s): %w", sdir, serverflags.DataDir.Name(), err)
		}
		created = true
	}
	if !created {
		return nil
	}
	d, err := fsys.OpenDir(shardsRoot)
	if err != nil {
		return fmt.Errorf("open the directory %s to sync the new shard directories: %w", shardsRoot, err)
	}
	serr := d.Sync()
	cerr := d.Close()
	if serr != nil {
		return fmt.Errorf("sync the directory %s after it got the new shard directories: %w", shardsRoot, serr)
	}
	if cerr != nil {
		return fmt.Errorf("close the directory %s after its sync: %w", shardsRoot, cerr)
	}
	return nil
}

func makeDataDir(fsys vfs.FS, dir string) error {
	info, err := fsys.Stat(dir)
	switch {
	case err == nil && !info.IsDir():
		return fmt.Errorf("the data directory %s (%s) is a file that is not a directory", dir, serverflags.DataDir.Name())
	case err == nil:
		return nil
	case !errors.Is(err, fs.ErrNotExist):
		return fmt.Errorf("read the data directory %s (%s): %w", dir, serverflags.DataDir.Name(), err)
	}
	parent := filepath.Dir(dir)
	if parent != dir {
		if err := makeDataDir(fsys, parent); err != nil {
			return err
		}
	}
	if err := fsys.Mkdir(dir); err != nil {
		return fmt.Errorf("make the data directory %s (%s): %w", dir, serverflags.DataDir.Name(), err)
	}
	d, err := fsys.OpenDir(parent)
	if err != nil {
		return fmt.Errorf("open the directory %s to sync the new data directory %s: %w", parent, dir, err)
	}
	serr := d.Sync()
	cerr := d.Close()
	if serr != nil {
		return fmt.Errorf("sync the directory %s after it got the data directory %s: %w", parent, dir, serr)
	}
	if cerr != nil {
		return fmt.Errorf("close the directory %s after its sync: %w", parent, cerr)
	}
	return nil
}
