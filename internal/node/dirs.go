package node

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/serverflags"
)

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
