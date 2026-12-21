package engine

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path"
	"slices"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

// checkTemp returns an error unless the temporary area holds exactly the
// files of the moved memtables that the snapshots open hold. names are the
// names in the directory of the engine.
func (e *Engine) checkTemp(names []string, open []*Snapshot) error {
	want := map[string]bool{}
	e.versions.mu.Lock()
	for _, s := range open {
		for _, h := range s.mems {
			if h.state == moved {
				want[path.Base(h.path)] = true
			}
		}
	}
	e.versions.mu.Unlock()
	var in []string
	if slices.Contains(names, manifest.TempDir) {
		var err error
		if in, err = e.fs.List(path.Join(e.path, manifest.TempDir)); err != nil {
			return err
		}
	}
	slices.Sort(in)
	if w := slices.Sorted(maps.Keys(want)); !slices.Equal(in, w) {
		return fmt.Errorf("the temporary area of %s holds %q, and the snapshots open hold the moved memtables %q", e.path, in, w)
	}
	return nil
}

// CheckPinned returns an error unless the memory of the pinned memtables in
// memory is not above PinnedMemtableMemoryMax, and the bytes of their moved
// files are the bytes of the files in the temporary area.
func CheckPinned(e *Engine) error {
	memory, disk := e.versions.pinnedBytes()
	if limit := e.fixed.PinnedMemtableMemoryMax; memory > limit {
		return fmt.Errorf("the pinned memtables in memory use %d bytes, above the limit of %d", memory, limit)
	}
	dir := path.Join(e.path, manifest.TempDir)
	if _, err := e.fs.Stat(dir); errors.Is(err, fs.ErrNotExist) && disk == 0 {
		return nil
	}
	names, err := e.fs.List(dir)
	if err != nil {
		return err
	}
	var sum int64
	for _, n := range names {
		info, err := e.fs.Stat(path.Join(dir, n))
		if err != nil {
			return err
		}
		sum += info.Size()
	}
	if sum != disk {
		return fmt.Errorf("the moved memtables count %d bytes, and the temporary area holds %d", disk, sum)
	}
	return nil
}
