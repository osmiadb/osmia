package objstore

import (
	"errors"
	"io/fs"
	"path"
	"strings"
	"sync"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/opt"
)

// durableNames changes the names of the objects of a file:// destination, and
// knows in which directories every name is durable.
//
// A process can stop between the change of a name and the sync of the
// directory, and a sync can fail. The next reader then sees the change, and a
// loss of power takes it back: a new object is gone, or a deleted object is
// there again. So a name that is visible, or missing, proves nothing. settle
// makes it durable before the store answers.
//
// A sync that succeeds after a failed one counts as durable. The store takes
// itself for the only writer of the destination, and does not make the name of
// the root directory durable.
//
// publish and link ensure parent directories while holding mu so a concurrent
// remove cannot delete an empty directory between directory creation and name
// publication. remove deletes an emptied direct child of a tracked
// syncChildren directory only after the file removal inside it is durable,
// while holding mu.
type durableNames struct {
	root vfs.Root

	// mu is held from the change of a name until the sync of its directory
	// ends, so that settle never takes a change that still runs as durable.
	mu sync.Mutex
	// settled holds the directories in which every name is durable. A change
	// removes its directory first, and only a sync that succeeded puts it
	// back when it was there before. Top-level and shared log/commit
	// directories are never cached here because another process may write to
	// them concurrently.
	settled map[string]struct{}
}

func newDurableNames(root vfs.Root) *durableNames {
	return &durableNames{root: root, settled: make(map[string]struct{})}
}

// publish ensures the parent directories of newname exist and are durable,
// gives the synced file at oldname the name newname, and syncs the directory
// of newname, all while holding mu.
func (n *durableNames) publish(oldname, newname string) error {
	dir := path.Dir(newname)
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.ensureDirLocked(dir); err != nil {
		return err
	}
	return n.changeLocked(dir, func() error { return n.root.Rename(oldname, newname) })
}

// link ensures the parent directories of newname exist and are durable, gives
// the synced file at oldname the new name newname, and syncs the directory of
// newname, all while holding mu. If newname already exists, it settles that
// directory while holding mu; a settle error is mapped via mapSyncErr rather
// than ErrAlreadyExists.
func (n *durableNames) link(oldname, newname string) error {
	dir := path.Dir(newname)
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.ensureDirLocked(dir); err != nil {
		return err
	}
	return n.changeOrSettleLocked(dir, fs.ErrExist, func() error { return n.root.Link(oldname, newname) })
}

// remove deletes name and syncs its directory. If name does not exist, it
// settles that directory while holding mu and returns nil; a settle error is
// mapped via mapSyncErr rather than ErrNotFound.
//
// When the directory of name is a base file shard directory under
// h/<dest>/<hist>/f/<boot>/<shard>, remove deletes that directory if it is
// empty (dropping its entry from settled) and then deletes the parent <boot>
// directory if it is empty too, all while holding mu and only after the unlink
// inside the child directory is durable.
func (n *durableNames) remove(name string) error {
	dir := path.Dir(name)
	n.mu.Lock()
	defer n.mu.Unlock()
	err := n.changeOrSettleLocked(dir, fs.ErrNotExist, func() error { return n.root.Remove(name) })
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if _, isBaseShard := baseFileShardDir(dir); isBaseShard {
		bootDir := path.Dir(dir)
		filesDir := path.Dir(bootDir)
		removed, rerr := n.removeEmptyDirLocked(dir, bootDir)
		if rerr != nil {
			return rerr
		}
		if removed {
			delete(n.settled, dir)
			if _, rerr := n.removeEmptyDirLocked(bootDir, filesDir); rerr != nil {
				return rerr
			}
		}
	}
	return nil
}

// removeEmptyDirLocked removes dir when it exists and is empty, and syncs
// parent. Callers must hold mu and ensure any removal inside dir is durable.
// It reports whether dir was removed.
func (n *durableNames) removeEmptyDirLocked(dir, parent string) (bool, error) {
	entries, err := n.root.List(dir)
	if errors.Is(err, fs.ErrNotExist) {
		if serr := n.settleLocked(parent); serr != nil {
			return false, mapSyncErr(serr)
		}
		return true, nil
	}
	if err != nil {
		return false, mapFileErr(err)
	}
	if len(entries) > 0 {
		return false, nil
	}
	err = n.changeOrSettleLocked(parent, fs.ErrNotExist, func() error { return n.root.Remove(dir) })
	if errors.Is(err, ErrNotFound) {
		return true, nil
	}
	return err == nil, err
}

// takeSettledLocked removes the tracked entry for cleaned from settled before
// a name change in cleaned. It returns that entry when it was settled before.
func (n *durableNames) takeSettledLocked(cleaned string) opt.Val[trackedEntry] {
	entry, ok := lookupTrackedDir(cleaned)
	if !ok {
		return opt.None[trackedEntry]()
	}
	if _, was := n.settled[entry.dir]; !was {
		return opt.None[trackedEntry]()
	}
	delete(n.settled, entry.dir)
	return opt.Some(entry)
}

func (n *durableNames) syncAfterChangeLocked(cleaned string, prev opt.Val[trackedEntry]) error {
	if err := n.root.SyncDir(cleaned); err != nil {
		return mapSyncErr(err)
	}
	if entry, ok := prev.Get(); ok {
		n.settled[entry.dir] = struct{}{}
	}
	return nil
}

// changeLocked runs fn, which changes one name in dir, and syncs dir.
// Sync errors are returned via mapSyncErr.
func (n *durableNames) changeLocked(dir string, fn func() error) error {
	cleaned := path.Clean(dir)
	prev := n.takeSettledLocked(cleaned)
	if err := fn(); err != nil {
		return mapFileErr(err)
	}
	return n.syncAfterChangeLocked(cleaned, prev)
}

// changeOrSettleLocked runs fn, which changes one name in dir, and syncs dir.
// When fn fails with an error matching noOpErr, fn is treated as having
// changed nothing, so dir stays settled if it was settled before or is settled
// now before mu is released. Sync and settle errors are returned via mapSyncErr.
func (n *durableNames) changeOrSettleLocked(dir string, noOpErr error, fn func() error) error {
	cleaned := path.Clean(dir)
	prev := n.takeSettledLocked(cleaned)
	if err := fn(); err != nil {
		if errors.Is(err, noOpErr) {
			if entry, ok := prev.Get(); ok {
				n.settled[entry.dir] = struct{}{}
			} else if serr := n.settleLocked(cleaned); serr != nil {
				return mapSyncErr(serr)
			}
		}
		return mapFileErr(err)
	}
	return n.syncAfterChangeLocked(cleaned, prev)
}

// settle makes every name in dir durable, and each removal of a name from it.
// The caller reads the names first and settles then, because a name that
// changes after settle is not covered. A directory that does not exist has no
// names, and is settled. Returned errors are mapped via mapSyncErr.
func (n *durableNames) settle(dir string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.settleLocked(dir); err != nil {
		return mapSyncErr(err)
	}
	return nil
}

func (n *durableNames) settleLocked(dir string) error {
	cleaned := path.Clean(dir)
	entry, ok := lookupTrackedDir(cleaned)
	if !ok {
		return n.syncIfExists(cleaned)
	}
	if _, ok := n.settled[entry.dir]; ok {
		return nil
	}
	if err := n.root.SyncDir(entry.dir); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		if _, isBaseShard := baseFileShardDir(entry.dir); isBaseShard {
			bootDir := path.Dir(entry.dir)
			if berr := n.root.SyncDir(bootDir); berr != nil {
				if !errors.Is(berr, fs.ErrNotExist) {
					return berr
				}
				return n.syncIfExists(path.Dir(bootDir))
			}
		}
		return nil
	}
	n.settled[entry.dir] = struct{}{}
	return nil
}

func (n *durableNames) syncIfExists(dir string) error {
	if err := n.root.SyncDir(dir); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// ensureDir makes each directory of the path dir that does not exist, and
// makes the name of each one durable before it goes into it. So an object
// never has a durable name in a directory whose own name is not durable.
func (n *durableNames) ensureDir(dir string) error {
	cleaned := path.Clean(dir)
	if cleaned == "." {
		return nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.ensureDirLocked(cleaned)
}

func (n *durableNames) ensureDirLocked(dir string) error {
	cleaned := path.Clean(dir)
	if cleaned == "." {
		return nil
	}
	cur := "."
	for seg := range strings.SplitSeq(cleaned, "/") {
		next := path.Join(cur, seg)
		info, err := n.root.Stat(next)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			if err := n.changeLocked(cur, func() error { return n.root.MkdirAll(next) }); err != nil {
				return err
			}
		case err != nil:
			return mapFileErr(err)
		case !info.IsDir():
			return errIOFailure
		default:
			if err := n.settleLocked(cur); err != nil {
				return mapSyncErr(err)
			}
		}
		cur = next
	}
	return nil
}

type trackedEntry struct {
	dir string
}

// lookupTrackedDir returns the entry of settled that stands for dir, and
// reports whether settled tracks an entry for dir. The top directory ("."),
// log/, h/, h/<dest>/, and commit directories are intentionally untracked
// because another process can write to them concurrently. Directories of
// unfinished uploads are not tracked.
func lookupTrackedDir(dir string) (trackedEntry, bool) {
	cleaned := path.Clean(dir)
	if _, ok := baseFileShardDir(cleaned); ok {
		return trackedEntry{dir: cleaned}, true
	}
	rest, ok := strings.CutPrefix(cleaned, backupfmt.HistoriesPrefix)
	if !ok {
		return trackedEntry{}, false
	}
	// Match h/<dest>/<hist>/main/w.
	segs := strings.Split(rest, "/")
	if len(segs) == 4 && segs[2] == "main" && segs[3] == "w" {
		return trackedEntry{dir: cleaned}, true
	}
	return trackedEntry{}, false
}

// baseFileShardDir reports whether cleaned has the shape
// h/<dest>/<hist>/f/<boot>/<shard>.
func baseFileShardDir(cleaned string) (string, bool) {
	rest, ok := strings.CutPrefix(cleaned, backupfmt.HistoriesPrefix)
	if !ok {
		return "", false
	}
	segs := strings.Split(rest, "/")
	if len(segs) != 5 || segs[2] != "f" || segs[0] == "" || segs[1] == "" || segs[3] == "" || segs[4] == "" {
		return "", false
	}
	return cleaned, true
}
