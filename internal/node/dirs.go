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

// discoverShardIDs returns the ordered shard IDs to open for a node. When
// inMemory is true or <dataDir>/shards is empty, it returns the canonical
// layout for initMap (or DefaultShardMap when unset). When <dataDir>/shards
// is non-empty, it requires meta, global, and canonical shard_<n> directory
// names sorted numerically.
func discoverShardIDs(fsys vfs.FS, dataDir string, inMemory bool, initMap opt.Val[shardmap.Map]) ([]ids.ShardID, error) {
	defaultIDs := func() []ids.ShardID {
		if sm, ok := initMap.Get(); ok {
			active := sm.ActiveTenantShards()
			out := make([]ids.ShardID, 0, 2+len(active))
			out = append(out, shardmap.MetaID, shardmap.GlobalID)
			return append(out, active...)
		}
		return AllShardIDs()
	}
	if inMemory {
		return defaultIDs(), nil
	}
	if err := makeDataDir(fsys, dataDir); err != nil {
		return nil, err
	}
	shardsRoot := filepath.Join(dataDir, ShardsDir)
	if err := makeDataDir(fsys, shardsRoot); err != nil {
		return nil, err
	}
	names, err := fsys.List(shardsRoot)
	if err != nil {
		return nil, fmt.Errorf("list shard directory %s (%s): %w", shardsRoot, serverflags.DataDir.Name(), err)
	}
	if len(names) == 0 {
		return defaultIDs(), nil
	}
	var hasMeta, hasGlobal bool
	var tenants []ids.ShardID
	for _, name := range names {
		sdir := filepath.Join(shardsRoot, name)
		info, err := fsys.Stat(sdir)
		if err != nil {
			return nil, diskerr.Corrupted(fmt.Errorf("stat shard directory %s: %w", sdir, err))
		}
		if !info.IsDir() {
			return nil, diskerr.Corrupted(fmt.Errorf("shard entry %s is not a directory", sdir))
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
			return nil, diskerr.Corrupted(fmt.Errorf("shard directory %s has non-canonical name %q", sdir, name))
		}
	}
	if !hasMeta || !hasGlobal {
		return nil, diskerr.Corrupted(fmt.Errorf("shard directory %s must contain both %q and %q", shardsRoot, shardmap.MetaID, shardmap.GlobalID))
	}
	slices.SortFunc(tenants, shardmap.CompareDataShardIDs)
	out := make([]ids.ShardID, 0, 2+len(tenants))
	out = append(out, shardmap.MetaID, shardmap.GlobalID)
	return append(out, tenants...), nil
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
