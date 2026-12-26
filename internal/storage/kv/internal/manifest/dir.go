package manifest

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// syncPoint names a sync of the open or of the switch.
type syncPoint int

const (
	// syncParent is the sync of the parent of the directory, at the open.
	syncParent syncPoint = iota + 1
	// syncOpened is the sync of the directory before the open removes
	// files.
	syncOpened
	// syncRenamed is the sync of the directory after the renames of the
	// new files.
	syncRenamed
	// syncSwitched is the sync of the directory after the rename of the
	// manifest.
	syncSwitched
)

// ErrClosed is the error of a Dir after Close.
var ErrClosed = errors.New("the directory of the storage engine is closed")

// Dir is the directory of the storage engine, open: its manifest, the files
// that the manifest names, its lock file, and its temporary area.
//
// The methods of a Dir are safe for concurrent use, except Switch, which one
// goroutine calls at a time, and Close, which must not run at the same time
// as Switch. A Dir removes obsolete manifests, data files, and value files,
// and calls the function of SetOnRemove, without holding its lock; it can
// still call the FS while holding its lock, so the function that the FS calls
// at a break must not call a method of the Dir.
type Dir struct {
	fs    *disk.FS
	path  string
	lock  *disk.Lock
	skip  syncSkips
	temps atomic.Uint64 // the number of the last temporary name

	mu        sync.Mutex
	current   *State
	manifest  []byte // the manifest of current
	switching bool
	closed    bool
	// states holds the number of the holds of each state that a hold keeps.
	// The current state counts one more.
	states map[*State]int
	// files holds, for each file that a state of states names, the number of
	// those states that name it.
	files map[base.FileName]int
	// bytes is the size of all the files of files, and currentBytes the
	// size of the files of current.
	bytes, currentBytes uint64
	// holds holds each hold that is not released, and the order in which
	// it was made.
	holds    map[*Hold]uint64
	nextHold uint64
	// removing holds the names in the directory whose removals were claimed
	// under mu and have not yet finished. No name in removing is added again
	// before it is deleted. removeDone is closed and set to nil whenever
	// removing shrinks.
	removing   map[string]struct{}
	removeDone chan struct{}
	// onRemove, when it is not nil, is called without mu directly before the
	// Dir removes a data file or a value file that no state keeps.
	onRemove func(base.FileName) error
	// afterRemove, when it is not nil, is called without mu after the Dir
	// handles each data file or value file that it removes. Only a test of
	// this package sets it, to act between two files.
	afterRemove func()
}

// NewFile is a new data file or value file of a switch: the path of the
// file under a temporary name, and its final name.
type NewFile struct {
	// Temp is the path of the file. It is in the directory, and ends with
	// TempSuffix.
	Temp string
	Name base.FileName
}

// Open opens the directory of the storage engine at path. It makes the
// directory when it does not exist, and syncs its parent. It takes the lock
// file. It reads the manifest of the highest generation, and checks its mark,
// its format version, and its checksum, and that each file that it names
// exists with the size that it records. It syncs the directory, so that the
// state that it returns is durable. Then it removes every other name, except
// the lock file and the temporary area, and empties the temporary area.
//
// A directory with no manifest is the empty state when it has no name but
// the lock file, an empty temporary area, and the manifest of the generation
// 1 under its temporary name: Open writes the manifest of the generation 1
// with nothing in it. A directory with no manifest and any other name is
// corrupted data, and Open removes nothing. A manifest that fails a check is
// corrupted data, and Open does not go back to the manifest of an earlier
// generation. Each failure breaks fsys.
func Open(fsys *disk.FS, path string) (*Dir, error) { return open(fsys, path, syncSkips{}) }

// open is Open with the deliberate defects of skip.
func open(fsys *disk.FS, path string, skip syncSkips) (*Dir, error) {
	d := &Dir{
		fs:       fsys,
		path:     filepath.Clean(path),
		skip:     skip,
		states:   map[*State]int{},
		files:    map[base.FileName]int{},
		holds:    map[*Hold]uint64{},
		removing: map[string]struct{}{},
	}
	if err := d.makeDir(); err != nil {
		return nil, err
	}
	lock, err := fsys.Lock(d.join(LockName))
	if err != nil {
		return nil, err
	}
	d.lock = lock
	if err := d.load(); err != nil {
		// Each failure of load broke fsys, so the release of the lock
		// returns the first error, which err already holds.
		err = base.JoinErr(err, lock.Close())
		return nil, err
	}
	return d, nil
}

// join returns the path of the name in the directory.
func (d *Dir) join(name string) string { return filepath.Join(d.path, name) }

// Path returns the path of the data file or the value file with the name.
func (d *Dir) Path(name base.FileName) string { return d.join(name.String()) }

// makeDir makes the directory when it does not exist, and syncs its parent.
// It syncs the parent also when the directory exists, because a stop of the
// process during an earlier open can leave a directory whose name is not
// durable.
func (d *Dir) makeDir() error {
	info, err := d.fs.Stat(d.path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if err := d.fs.Mkdir(d.path); err != nil {
			return err
		}
	case err != nil:
		return err
	case !info.IsDir():
		return d.fs.Fail(corrupted("the directory of the storage engine %s is a file", d.path))
	}
	if d.skip.skip(syncParent) {
		return nil
	}
	return d.fs.SyncDir(filepath.Dir(d.path))
}

// load reads the manifest of the highest generation, checks it, makes its
// state durable, and removes the other names.
func (d *Dir) load() error {
	names, err := d.fs.List(d.path)
	if err != nil {
		return err
	}
	var gen uint64
	found := false
	for _, n := range names {
		if g, ok := ParseName(n); ok && (!found || g > gen) {
			gen, found = g, true
		}
	}
	if !found {
		return d.loadEmpty(names)
	}
	name := d.join(Name(gen))
	raw, err := d.read(name)
	if err != nil {
		return err
	}
	s, err := Decode(raw)
	if err != nil {
		return d.fs.Fail(fmt.Errorf("the manifest %s: %w", name, err))
	}
	if s.gen != gen {
		return d.fs.Fail(corrupted("the manifest %s holds the generation %d", name, s.gen))
	}
	keep := map[string]bool{Name(gen): true, LockName: true}
	for _, f := range s.Files() {
		if err := d.checkFile(name, f); err != nil {
			return err
		}
		keep[f.Name.String()] = true
	}
	if !d.skip.skip(syncOpened) {
		if err := d.fs.SyncDir(d.path); err != nil {
			return err
		}
	}
	if err := d.removeOthers(names, keep); err != nil {
		return err
	}
	d.setCurrent(s, raw)
	return nil
}

// loadEmpty opens a directory with no manifest. Such a directory is the
// empty state only when it has no name but the lock file, an empty temporary
// area, and the manifest of the generation 1 under its temporary name, which
// a stop of the first open leaves. Any other name is corrupted data, and the
// open removes nothing: the directory can be one that lost its manifest, a
// directory of another program, or a wrong path, and an open that took it as
// the empty state would remove its files with no error.
func (d *Dir) loadEmpty(names []string) error {
	for _, n := range names {
		switch n {
		case LockName, Name(1) + TempSuffix:
			continue
		case TempDir:
			empty, err := d.emptyDir(d.join(n))
			if err != nil {
				return err
			}
			if empty {
				continue
			}
			return d.fs.Fail(corrupted("the directory %s has no manifest, and its temporary area %s is not an empty directory", d.path, d.join(n)))
		}
		if f, ok := base.ParseFileName(n); ok {
			return d.fs.Fail(corrupted("the directory %s has no manifest, and has the %s %s", d.path, f.Kind(), n))
		}
		return d.fs.Fail(corrupted("the directory %s has no manifest, and has the name %s, which a new directory of the storage engine does not have", d.path, n))
	}
	if err := d.removeOthers(names, map[string]bool{LockName: true}); err != nil {
		return err
	}
	s := Empty()
	raw := s.Encode()
	if err := d.writeManifest(s.gen, raw); err != nil {
		return err
	}
	d.setCurrent(s, raw)
	return nil
}

// checkFile checks that the file f, which the manifest at the path names,
// exists with the size that the manifest records.
func (d *Dir) checkFile(manifest string, f File) error {
	p := d.Path(f.Name)
	info, err := d.fs.Stat(p)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return d.fs.Fail(corrupted("the manifest %s names the %s %s, which does not exist", manifest, f.Name.Kind(), p))
	case err != nil:
		return err
	case info.IsDir():
		return d.fs.Fail(corrupted("the manifest %s names the %s %s, which is a directory", manifest, f.Name.Kind(), p))
	case uint64(info.Size()) != f.Size:
		return d.fs.Fail(corrupted("the %s %s has %d bytes, and the manifest %s records %d", f.Name.Kind(), p, info.Size(), manifest, f.Size))
	}
	return nil
}

// read returns the bytes of the file at the path.
func (d *Dir) read(path string) ([]byte, error) {
	r, err := d.fs.Open(path)
	if err != nil {
		return nil, err
	}
	raw := make([]byte, r.Size())
	err = r.ReadAt(raw, 0)
	err = base.JoinErr(err, r.Close())
	return raw, err
}

// removeOthers removes each of names that keep does not hold, and empties
// the temporary area.
func (d *Dir) removeOthers(names []string, keep map[string]bool) error {
	for _, n := range names {
		p := d.join(n)
		var err error
		switch {
		case n == TempDir:
			err = d.emptyTemp(p)
		case !keep[n]:
			err = d.removeAll(p)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// emptyTemp removes everything in the temporary area at the path. When the
// path is not a directory, emptyTemp removes it.
func (d *Dir) emptyTemp(path string) error {
	info, err := d.stat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return d.fs.Remove(path)
	}
	return d.removeIn(path)
}

// removeAll removes the file or the directory at the path, and everything in
// the directory.
func (d *Dir) removeAll(path string) error {
	info, err := d.stat(path)
	if err != nil {
		return err
	}
	if info.IsDir() {
		if err := d.removeIn(path); err != nil {
			return err
		}
	}
	return d.fs.Remove(path)
}

// removeIn removes everything in the directory at the path.
func (d *Dir) removeIn(path string) error {
	names, err := d.fs.List(path)
	if err != nil {
		return err
	}
	for _, n := range names {
		if err := d.removeAll(filepath.Join(path, n)); err != nil {
			return err
		}
	}
	return nil
}

// emptyDir reports whether the name at the path, which the listing of its
// directory holds, is a directory with nothing in it.
func (d *Dir) emptyDir(path string) (bool, error) {
	info, err := d.stat(path)
	if err != nil || !info.IsDir() {
		return false, err
	}
	names, err := d.fs.List(path)
	return len(names) == 0, err
}

// stat describes the name at the path, which the listing of its directory
// holds.
func (d *Dir) stat(path string) (fs.FileInfo, error) {
	info, err := d.fs.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, d.fs.Fail(corrupted("%s is in the listing of its directory, and does not exist", path))
	}
	return info, err
}

// writeManifest writes the manifest raw of the generation gen under a
// temporary name and syncs it, renames it to the name of the generation, and
// syncs the directory.
func (d *Dir) writeManifest(gen uint64, raw []byte) error {
	temp := d.join(Name(gen) + TempSuffix)
	w, err := d.fs.Create(temp)
	if err != nil {
		return err
	}
	if err := w.Write(raw); err != nil {
		return base.JoinErr(err, w.Close())
	}
	if err := w.Sync(); err != nil {
		return base.JoinErr(err, w.Close())
	}
	if err := w.Close(); err != nil {
		return err
	}
	final := d.join(Name(gen))
	if err := d.absent(final, "manifest"); err != nil {
		return err
	}
	if err := d.fs.Rename(temp, final); err != nil {
		return err
	}
	if d.skip.skip(syncSwitched) {
		return nil
	}
	return d.fs.SyncDir(d.path)
}

// absent returns an error when a file exists at the final name path of a new
// file of the kind what. A new file never has the name of a file on the
// disk, so such a file is a defect of the DB.
func (d *Dir) absent(path, what string) error {
	_, err := d.fs.Stat(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return err
	}
	return d.fs.Fail(defect("the new %s %s exists already, and a new file never has the name of a file on the disk", what, path))
}

// setCurrent makes s, whose manifest is raw, the current state.
func (d *Dir) setCurrent(s *State, raw []byte) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.current, d.manifest = s, raw
	d.currentBytes = 0
	for _, f := range s.Files() {
		d.currentBytes += f.Size
	}
	d.hold(s)
}

// SetOnRemove sets the function that the Dir calls before it removes a data
// file or a value file that no state keeps any more: at the end of a switch,
// at a Release, and at Close. The Dir calls it once for each such file, with
// the name of the file, without the lock of the Dir held, directly before the
// Remove of that file. When fn returns an error, the Dir does not remove the
// file, removes nothing more, and returns the error. fn must break the FS
// before it returns an error, so that the Dir removes nothing more. The
// caller sets fn before it uses the Dir.
func (d *Dir) SetOnRemove(fn func(base.FileName) error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.onRemove = fn
}

// ManifestBytes returns the size of the manifest of the current state.
func (d *Dir) ManifestBytes() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.manifest)
}

// Current returns the state of the manifest of the highest generation.
func (d *Dir) Current() *State {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.current
}

// CreateTemp makes a new file under a temporary name in the directory, for
// a new data file or value file of a switch.
func (d *Dir) CreateTemp() (*disk.Writer, error) {
	path, err := d.TempPath()
	if err != nil {
		return nil, err
	}
	return d.fs.Create(path)
}

// TempPath returns a new temporary name in the directory, which no other call
// of TempPath or CreateTemp of the Dir returns, for a new data file or value
// file of a switch that the caller makes itself.
func (d *Dir) TempPath() (string, error) {
	d.mu.Lock()
	closed := d.closed
	d.mu.Unlock()
	if closed {
		return "", ErrClosed
	}
	return d.join(fmt.Sprintf("%d%s", d.temps.Add(1), TempSuffix)), nil
}

// Switch changes the durable state from the current state to next, whose
// generation is the next one. files are the files that next names and the
// current state does not: the caller wrote each under a temporary name,
// synced it, and closed it. Switch runs these steps, in this order:
//
//  1. It renames each new file to its final name. A file at a final name is
//     a defect of the DB.
//  2. It syncs the directory.
//  3. It writes the manifest of next under a temporary name, and syncs it.
//  4. It renames the manifest to the name of its generation.
//  5. It syncs the directory. From here on, next is the durable state, and
//     the current state of the Dir.
//  6. It calls swap, in which the caller switches its state in memory to
//     next.
//  7. It removes the manifest of the earlier generation, and each file that
//     no state that a hold keeps names.
//
// Switch calls swap only after step 5 passes. A failure breaks the FS.
func (d *Dir) Switch(next *State, files []NewFile, swap func()) error {
	d.mu.Lock()
	cur, closed, switching := d.current, d.closed, d.switching
	if !closed && !switching {
		d.switching = true
	}
	d.mu.Unlock()
	if closed {
		return ErrClosed
	}
	if switching {
		return d.fs.Fail(defect("a switch started while another switch of the directory %s ran", d.path))
	}
	defer func() {
		d.mu.Lock()
		d.switching = false
		d.mu.Unlock()
	}()
	if err := d.fs.Err(); err != nil {
		return err
	}
	if err := d.checkSwitch(cur, next, files, swap); err != nil {
		return err
	}
	if err := d.waitForNames(files); err != nil {
		return err
	}
	for _, f := range files {
		final := d.Path(f.Name)
		if err := d.absent(final, f.Name.Kind().String()); err != nil {
			return err
		}
		if err := d.fs.Rename(f.Temp, final); err != nil {
			return err
		}
	}
	if !d.skip.skip(syncRenamed) {
		if err := d.fs.SyncDir(d.path); err != nil {
			return err
		}
	}
	raw := next.Encode()
	if err := d.writeManifest(next.gen, raw); err != nil {
		return err
	}
	d.setCurrent(next, raw)
	swap()
	d.mu.Lock()
	err := d.fs.Err()
	var oldManifest opt.Val[string]
	if err == nil {
		oldManifest = opt.Some(Name(cur.gen))
	}
	filesToRemove := d.collectUnholdLocked(cur, err == nil)
	var onRemove func(base.FileName) error
	if err == nil {
		onRemove = d.onRemove
		d.markRemovingLocked(oldManifest, filesToRemove)
	}
	d.mu.Unlock()
	if err != nil {
		return err
	}
	return d.removeClaimed(oldManifest, filesToRemove, onRemove)
}

// markRemovingLocked records manifestName and files in removing. No name may
// already be present in removing. The caller holds d.mu.
func (d *Dir) markRemovingLocked(manifestName opt.Val[string], files []base.FileName) {
	if name, ok := manifestName.Get(); ok {
		d.removing[name] = struct{}{}
	}
	for _, f := range files {
		d.removing[f.String()] = struct{}{}
	}
}

// unmarkRemoving deletes manifestName and files from removing and wakes
// waiters blocked in waitRemoving.
func (d *Dir) unmarkRemoving(manifestName opt.Val[string], files []base.FileName) {
	d.mu.Lock()
	if name, ok := manifestName.Get(); ok {
		delete(d.removing, name)
	}
	for _, f := range files {
		delete(d.removing, f.String())
	}
	if d.removeDone != nil {
		close(d.removeDone)
		d.removeDone = nil
	}
	d.mu.Unlock()
}

// waitRemoving waits until match returns false. match is called with d.mu
// held.
func (d *Dir) waitRemoving(match func() bool) {
	d.mu.Lock()
	for match() {
		if d.removeDone == nil {
			d.removeDone = make(chan struct{})
		}
		ch := d.removeDone
		d.mu.Unlock()
		<-ch
		d.mu.Lock()
	}
	d.mu.Unlock()
}

// waitForNames waits until none of the final names of a switch is still in
// removing, and returns the first error if the FS broke while waiting.
func (d *Dir) waitForNames(files []NewFile) error {
	d.waitRemoving(func() bool {
		if len(d.removing) == 0 {
			return false
		}
		for _, f := range files {
			if _, ok := d.removing[f.Name.String()]; ok {
				return true
			}
		}
		return false
	})
	return d.fs.Err()
}

// removeClaimed removes manifestName (if present) and then each file of
// files, calling onRemove (if non-nil) directly before removing each file.
// It runs without d.mu held and clears every claimed name from removing on
// return, including after an error or a break of the FS.
func (d *Dir) removeClaimed(manifestName opt.Val[string], files []base.FileName, onRemove func(base.FileName) error) error {
	defer d.unmarkRemoving(manifestName, files)
	var err error
	if name, ok := manifestName.Get(); ok {
		err = d.fs.Remove(d.join(name))
	}
	for _, f := range files {
		if err != nil {
			break
		}
		if err = d.fs.Err(); err != nil {
			break
		}
		if onRemove != nil {
			if err = onRemove(f); err != nil {
				break
			}
		}
		if !testport.Defect(defectFilesStay) {
			err = d.fs.Remove(d.Path(f))
		}
		if d.afterRemove != nil {
			d.afterRemove()
		}
	}
	return err
}

// checkSwitch returns an error, and breaks the FS, when a switch from cur to
// next with the new files files and the function swap is a defect: next is
// not of the next generation, a new file is not in the directory under a
// temporary name, is a file of cur, is not a file of next, or has another
// size than next records, or next names a file that is neither a file of cur
// nor a new file, or records another size for a file of cur.
func (d *Dir) checkSwitch(cur, next *State, files []NewFile, swap func()) error {
	if next == nil || swap == nil {
		return d.fs.Fail(defect("a switch of the directory %s has no next state or no function to switch the state in memory", d.path))
	}
	if next.gen != cur.gen+1 {
		return d.fs.Fail(defect("a switch from the generation %d is to the generation %d, and the next generation is %d", cur.gen, next.gen, cur.gen+1))
	}
	sizes := map[base.FileName]uint64{}
	for _, f := range cur.Files() {
		sizes[f.Name] = f.Size
	}
	nexts := map[base.FileName]uint64{}
	for _, f := range next.Files() {
		size, ok := sizes[f.Name]
		if ok && size != f.Size {
			return d.fs.Fail(defect("the generation %d records %d bytes for the %s %s, and the generation %d records %d", next.gen, f.Size, f.Name.Kind(), f.Name, cur.gen, size))
		}
		nexts[f.Name] = f.Size
	}
	news := map[base.FileName]bool{}
	for _, f := range files {
		size, inNext := nexts[f.Name]
		_, inCur := sizes[f.Name]
		switch {
		case filepath.Dir(f.Temp) != d.path || !strings.HasSuffix(f.Temp, TempSuffix):
			return d.fs.Fail(defect("the new %s %s has the temporary name %s, which is not in %s or does not end with %s", f.Name.Kind(), f.Name, f.Temp, d.path, TempSuffix))
		case news[f.Name]:
			return d.fs.Fail(defect("the new %s %s is twice in the list of the new files", f.Name.Kind(), f.Name))
		case inCur:
			return d.fs.Fail(defect("the new %s %s is a file of the generation %d", f.Name.Kind(), f.Name, cur.gen))
		case !inNext:
			return d.fs.Fail(defect("the new %s %s is not a file of the generation %d", f.Name.Kind(), f.Name, next.gen))
		}
		news[f.Name] = true
		info, err := d.fs.Stat(f.Temp)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return d.fs.Fail(defect("the new %s %s has no file at its temporary name %s", f.Name.Kind(), f.Name, f.Temp))
		case err != nil:
			return err
		case uint64(info.Size()) != size:
			return d.fs.Fail(defect("the new %s %s has %d bytes, and the generation %d records %d", f.Name.Kind(), f.Name, info.Size(), next.gen, size))
		}
	}
	for _, f := range next.Files() {
		if _, ok := sizes[f.Name]; !ok && !news[f.Name] {
			return d.fs.Fail(defect("the generation %d names the %s %s, which is neither a file of the generation %d nor a new file", next.gen, f.Name.Kind(), f.Name, cur.gen))
		}
	}
	return nil
}

// defect returns the error of a defect of the DB. It has no mark of the
// disk.
func defect(format string, args ...any) error { return fmt.Errorf(format, args...) }
