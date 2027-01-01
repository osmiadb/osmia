// Package newdir owns how a data directory comes into being for restore and
// clone, and how readers detect an unfinished one.
//
// # Target availability
//
// A target data directory is free when it does not exist, is empty, contains
// only empty filesystem directories (currently "lost+found"), or contains the
// leftovers of a stopped restore or clone identified by MarkFileName. Any
// other state—including a directory holding "shards/" without MarkFileName—is
// refused untouched.
//
// # Creation protocol
//
// Everything is built inside the target directory so it resides on the same
// filesystem and works when the target is a mount point that cannot be renamed
// over or removed:
//
//  1. Ensure target exists (creating and syncing missing ancestors, and
//     syncing target's parent even when target already exists), acquire an
//     exclusive lock on MarkFileName (LockExisting when a mark is present,
//     LockCreate when absent, re-classifying on race), recover any leftovers
//     recorded by a previous mark, write the staging directory name (CRC-32C
//     framed) to MarkFileName through a confined vfs.Root, sync MarkFileName,
//     and sync target.
//  2. Build inside StagingPrefix<hex> in target through a confined vfs.Root.
//     Commit syncs every top-level directory, then checks that no top-level
//     name to be moved collides with an existing entry in target.
//  3. Sync the staging directory and target, then append the CRC-32C framed
//     list of top-level names to be moved to MarkFileName through a confined
//     vfs.Root and sync MarkFileName.
//  4. Move each listed top-level name from the staging directory into target
//     through a vfs.Root confined to target (recording each name only after
//     its rename succeeds), and sync the staging directory so unlinks from
//     staging are durable before target links become durable.
//  5. Remove the empty staging directory and sync target.
//  6. Remove MarkFileName and sync target. Removing MarkFileName is the commit
//     point that turns the directory into a database.
//
// # Invariants and recovery
//
//   - MarkFileName keeps the same locked inode across steps 1–6; step 3
//     appends to it rather than renaming over it so concurrent callers always
//     contend on the same lock. vfs.FS lock calls enforce path-identity and
//     refuse symlinks on unix, and mark reads and writes run through a
//     confined vfs.Root on target.
//   - While MarkFileName exists, CheckReady returns *IncompleteError and no
//     server or offline reader opens the directory.
//   - Staging's lifecycle is a sealed stagePhase: phaseMarkOnly, phaseBuilding,
//     phaseMoving, phasePublished, and phaseClosed. All failure paths and Abort
//     share one cleanup function.
//   - Because step 3 syncs before step 4 moves any entry, and recovery syncs
//     its removals before overwriting the mark, a pre-existing empty mark, bad
//     header, or bad names record guarantees nothing was moved by the stopped
//     restore or clone; recovery removes any valid staging directory and keeps
//     unrelated files untouched, while step 3's collision check still protects
//     foreign entries such as "shards/".
//   - When a brand-new empty mark created by LockCreate finds target non-empty
//     under the lock, cleanup removes that newly created empty mark, syncs
//     target, and refuses without leaving a mark behind.
//   - Recovery and cleanup remove entries in one order: the moved names, a sync
//     of target, the names record of the mark (the mark is cut back to its
//     header line and synced), the staging directory, and a sync of target. A
//     failure stops the removal there. Recovery and cleanup therefore never
//     remove the staging directory, which shows the names that were not moved,
//     while the mark lists names. Step 5 of Commit removes it after all the
//     listed names are moved.
//   - Recovery under the lock removes only the names listed in a valid names
//     record and the staging directory named in a valid header record. If a
//     marked name exists in both staging and target, it was never moved by the
//     stopped restore or clone, so recovery refuses without modifying either.
//   - Cleanup removes only the names whose rename into target succeeded and the
//     staging directory (if any), unlinks MarkFileName (unless a step before it
//     failed), syncs target again, and removes target itself (with Remove, never
//     RemoveAll) only if this Prepare created target. If
//     MarkFileName has already been removed by step 6 and the final sync
//     fails, cleanup leaves the published directory intact.
package newdir

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/osmiadb/osmia/internal/environment/vfs"
)

const (
	// MarkFileName marks a data directory whose restore or clone has not
	// finished. It also serves as the exclusive lock file between concurrent
	// restores or clones targeting the same directory.
	MarkFileName = ".osmia-restore-in-progress"
	// StagingPrefix prefixes the temporary building directory inside target.
	StagingPrefix = ".osmia-restore-"

	markMagic = "osmia-restore-1"
)

var (
	crc32cTable    = crc32.MakeTable(crc32.Castagnoli)
	filesystemDirs = []string{"lost+found"}
)

// IncompleteError reports that a data directory holds MarkFileName because a
// restore or clone did not finish.
type IncompleteError struct {
	Dir string
}

func (e *IncompleteError) Error() string {
	return fmt.Sprintf("restore or clone in data directory %s did not finish; run it again", e.Dir)
}

// CheckReady refuses a data directory that still holds MarkFileName. Missing
// directories and non-directory paths return nil so callers handle them with
// their own checks.
func CheckReady(fsys vfs.FS, dir string) error {
	if fsys == nil {
		return errors.New("check data directory: filesystem is nil")
	}
	if dir == "" {
		return errors.New("check data directory: data directory is empty")
	}
	clean := filepath.Clean(dir)
	_, err := fsys.Stat(filepath.Join(clean, MarkFileName))
	switch {
	case err == nil:
		return &IncompleteError{Dir: clean}
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, syscall.ENOTDIR):
		return nil
	default:
		return fmt.Errorf("check data directory %s: %w", clean, err)
	}
}

// CheckFree verifies without mutating disk that dataDir is eligible to receive
// a new restore or clone. It does not acquire the mark lock.
func CheckFree(fsys vfs.FS, dataDir string) error {
	if fsys == nil {
		return errors.New("check data directory: filesystem is nil")
	}
	clean, err := cleanTargetDir(dataDir)
	if err != nil {
		return err
	}
	info, err := fsys.Stat(clean)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return fmt.Errorf("stat data directory %s: %w", clean, err)
	case !info.IsDir():
		return fmt.Errorf("data directory %s is not a directory", clean)
	}
	_, err = classifyExistingDir(fsys, clean)
	return err
}

type stagePhase interface{ isStagePhase() }

// phaseMarkOnly holds the locked mark file before a staging directory is
// created. keepMark is true for a pre-existing mark that must remain if
// Prepare fails before creating staging.
type phaseMarkOnly struct {
	keepMark bool
}

// phaseBuilding holds an active staging directory and its confined Root (nil
// once closed during Commit or when OpenRoot failed). No top-level entries
// have been renamed into target yet.
type phaseBuilding struct {
	stagingName string
	stagingPath string
	root        vfs.Root
}

// phaseMoving holds the top-level names whose rename into target succeeded,
// and the staging directory that the mark names, which step 5 removes.
type phaseMoving struct {
	stagingName string
	stagingPath string
	moved       []string
}

// phasePublished means step 6 already removed MarkFileName (even if the final
// target sync failed), so cleanup must only release the lock.
type phasePublished struct{}

// phaseClosed means Commit or Abort already finished and released the lock.
type phaseClosed struct{}

func (phaseMarkOnly) isStagePhase()  {}
func (phaseBuilding) isStagePhase()  {}
func (phaseMoving) isStagePhase()    {}
func (phasePublished) isStagePhase() {}
func (phaseClosed) isStagePhase()    {}

// Staging owns an active restore or clone build inside a target data
// directory. Callers write exclusively through Root (or under Dir) and finish
// with Commit; Abort cleans up on any error or early return.
type Staging struct {
	fs            vfs.FS
	target        string
	parent        string
	op            string
	markPath      string
	lock          io.Closer
	createdTarget bool
	phase         stagePhase
}

// Prepare ensures dataDir exists, acquires the exclusive lock on MarkFileName,
// cleans any leftovers recorded by a stopped restore or clone, writes step 1 of
// the mark, creates StagingPrefix<hex> inside dataDir, and opens a confined
// vfs.Root on it.
func Prepare(fsys vfs.FS, dataDir, op string) (stage *Staging, retErr error) {
	if fsys == nil {
		return nil, fmt.Errorf("%s: filesystem is nil", op)
	}
	target, err := cleanTargetDir(dataDir)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	parent := parentOf(target)

	createdTarget, err := ensureTargetDir(fsys, target, parent, op)
	if err != nil {
		return nil, err
	}

	markPath := filepath.Join(target, MarkFileName)
	s := &Staging{
		fs:            fsys,
		target:        target,
		parent:        parent,
		op:            op,
		markPath:      markPath,
		createdTarget: createdTarget,
		phase:         phaseClosed{},
	}

	lock, createdMark, err := acquireMarkLock(fsys, target, markPath, op, createdTarget)
	if err != nil {
		return nil, errors.Join(err, s.removeCreatedTarget())
	}
	s.lock = lock
	s.phase = phaseMarkOnly{keepMark: !createdMark}

	targetRoot, err := vfs.OpenRoot(fsys, target)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("%s: open target root %s: %w", op, target, err), s.cleanup())
	}

	if err := recoverLocked(fsys, targetRoot, target, markPath, createdMark); err != nil {
		cerr := targetRoot.Close()
		return nil, errors.Join(fmt.Errorf("%s: %w", op, err), wrapCloseErr(op, target, cerr), s.cleanup())
	}

	stagingName, stagingPath, err := createMarkedStaging(fsys, targetRoot, target, markPath, op)
	cerr := targetRoot.Close()
	if err != nil {
		return nil, errors.Join(err, wrapCloseErr(op, target, cerr), s.cleanup())
	}
	s.phase = phaseBuilding{stagingName: stagingName, stagingPath: stagingPath}
	if cerr != nil {
		return nil, errors.Join(wrapCloseErr(op, target, cerr), s.cleanup())
	}

	root, err := vfs.OpenRoot(fsys, stagingPath)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("%s: open staging root %s: %w", op, stagingPath, err), s.cleanup())
	}
	s.phase = phaseBuilding{stagingName: stagingName, stagingPath: stagingPath, root: root}
	return s, nil
}

func wrapCloseErr(op, target string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: close target root %s: %w", op, target, err)
}

func acquireMarkLock(fsys vfs.FS, target, markPath, op string, createdTarget bool) (lock io.Closer, createdMark bool, err error) {
	skipPreList := createdTarget
	for {
		var hadMark bool
		if skipPreList {
			skipPreList = false
		} else {
			hadMark, err = classifyExistingDir(fsys, target)
			if err != nil {
				return nil, false, fmt.Errorf("%s: %w", op, err)
			}
		}
		if hadMark {
			lock, err = fsys.LockExisting(markPath)
			if errors.Is(err, fs.ErrNotExist) {
				// Another caller finished Commit or Abort and unlinked the
				// mark before we locked it. Re-classify without creating one.
				continue
			}
			if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
				return nil, false, fmt.Errorf("%s: data directory %s is in use by another restore or clone: %w", op, target, err)
			}
			if err != nil {
				return nil, false, fmt.Errorf("%s: lock mark file %s: %w", op, markPath, err)
			}
			return lock, false, nil
		}
		lock, err = fsys.LockCreate(markPath)
		if errors.Is(err, fs.ErrExist) || errors.Is(err, fs.ErrNotExist) {
			// A racing caller created or unlinked the mark; re-classify.
			continue
		}
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, false, fmt.Errorf("%s: data directory %s is in use by another restore or clone: %w", op, target, err)
		}
		if err != nil {
			return nil, false, fmt.Errorf("%s: lock mark file %s: %w", op, markPath, err)
		}
		return lock, true, nil
	}
}

// Dir returns the path of the staging directory inside the target directory.
func (s *Staging) Dir() string {
	switch p := s.phase.(type) {
	case phaseBuilding:
		return p.stagingPath
	case phaseMoving:
		return p.stagingPath
	default:
		return ""
	}
}

// Root returns the confined vfs.Root opened on Dir.
func (s *Staging) Root() vfs.Root {
	if p, ok := s.phase.(phaseBuilding); ok {
		return p.root
	}
	return nil
}

// closeRoot closes Root if it is still open.
func (s *Staging) closeRoot() error {
	p, ok := s.phase.(phaseBuilding)
	if !ok || p.root == nil {
		return nil
	}
	root := p.root
	p.root = nil
	s.phase = p
	return root.Close()
}

// Commit finishes step 2 and runs steps 3 through 6 to publish the staged
// database into the target directory.
func (s *Staging) Commit() (retErr error) {
	p, ok := s.phase.(phaseBuilding)
	if !ok {
		switch s.phase.(type) {
		case phaseClosed:
			return fmt.Errorf("%s: staging already closed or committed", s.op)
		case phasePublished:
			return fmt.Errorf("%s: commit already removed mark file %s", s.op, s.markPath)
		case phaseMoving:
			return fmt.Errorf("%s: commit already moved entries into %s", s.op, s.target)
		default:
			return fmt.Errorf("%s: staging is not ready to commit (%T)", s.op, s.phase)
		}
	}
	if p.root == nil {
		return fmt.Errorf("%s: staging root %s is closed", s.op, p.stagingPath)
	}

	// Step 2 completion: sync top-level directories. Step 4 syncs the staging
	// directory itself after moving entries out and before step 5 syncs target.
	names, err := p.root.List(".")
	if err != nil {
		return fmt.Errorf("%s: list staging dir %s: %w", s.op, p.stagingPath, err)
	}
	if len(names) == 0 {
		return fmt.Errorf("%s: staging directory %s is empty", s.op, p.stagingPath)
	}
	slices.Sort(names)
	for _, name := range names {
		if !validTopName(name) {
			return fmt.Errorf("%s: staging contains reserved or invalid top-level name %q", s.op, name)
		}
		info, serr := p.root.Stat(name)
		if serr != nil {
			return fmt.Errorf("%s: stat staged entry %q: %w", s.op, name, serr)
		}
		if info.IsDir() {
			if serr := p.root.SyncDir(name); serr != nil {
				return fmt.Errorf("%s: sync staged dir %q: %w", s.op, name, serr)
			}
		}
	}
	if err := s.closeRoot(); err != nil {
		return fmt.Errorf("%s: close staging root: %w", s.op, err)
	}

	// Refuse before step 3 if any name to move collides with an entry placed in
	// target outside the mark (for example after a previous stop).
	existing, err := s.fs.List(s.target)
	if err != nil {
		return fmt.Errorf("%s: list data directory %s: %w", s.op, s.target, err)
	}
	for _, name := range names {
		if slices.Contains(existing, name) {
			return fmt.Errorf("%s: data directory %s already contains %q", s.op, s.target, name)
		}
	}

	targetRoot, err := vfs.OpenRoot(s.fs, s.target)
	if err != nil {
		return fmt.Errorf("%s: open target root %s: %w", s.op, s.target, err)
	}
	defer func() {
		retErr = errors.Join(retErr, wrapCloseErr(s.op, s.target, targetRoot.Close()))
	}()

	// Step 3: append the names that will move to the locked mark and sync it.
	// Recovery takes a listed name that staging does not have as moved, so the
	// staging directory and its entries are durable before the mark lists them.
	if err := targetRoot.SyncDir(p.stagingName); err != nil {
		return fmt.Errorf("%s: sync staging dir before move: %w", s.op, err)
	}
	if err := targetRoot.SyncDir("."); err != nil {
		return fmt.Errorf("%s: sync data directory %s before move: %w", s.op, s.target, err)
	}
	line, err := encodeNamesLine(names)
	if err != nil {
		return fmt.Errorf("%s: encode mark names: %w", s.op, err)
	}
	if err := appendAndSync(targetRoot, MarkFileName, line); err != nil {
		return fmt.Errorf("%s: update mark file %s: %w", s.op, s.markPath, err)
	}

	// Step 4: move every listed name into target, recording each name only
	// after its rename succeeds, and sync staging so unlinks from staging are
	// durable before target links are synced in step 5.
	moved := make([]string, 0, len(names))
	for _, name := range names {
		src := filepath.Join(p.stagingName, name)
		if err := targetRoot.Rename(src, name); err != nil {
			return fmt.Errorf("%s: move %q into data directory %s: %w", s.op, name, s.target, err)
		}
		moved = append(moved, name)
		s.phase = phaseMoving{stagingName: p.stagingName, stagingPath: p.stagingPath, moved: moved}
	}
	if err := targetRoot.SyncDir(p.stagingName); err != nil {
		return fmt.Errorf("%s: sync staging dir after move: %w", s.op, err)
	}

	// Step 5: remove the empty staging directory and sync target.
	if err := targetRoot.Remove(p.stagingName); err != nil {
		return fmt.Errorf("%s: remove staging dir %s: %w", s.op, p.stagingPath, err)
	}
	if err := targetRoot.SyncDir("."); err != nil {
		return fmt.Errorf("%s: sync data directory %s after removing staging dir: %w", s.op, s.target, err)
	}

	// Step 6: remove the mark and sync target (the commit point).
	if err := targetRoot.Remove(MarkFileName); err != nil {
		return fmt.Errorf("%s: remove mark file %s: %w", s.op, s.markPath, err)
	}
	s.phase = phasePublished{}
	if err := targetRoot.SyncDir("."); err != nil {
		return fmt.Errorf("%s: sync data directory %s after removing mark: %w", s.op, s.target, err)
	}
	s.phase = phaseClosed{}
	return s.releaseLock()
}

// Abort cleans up everything created by this Staging and releases the lock. It
// is safe to call after Commit (where it is a no-op) or more than once.
func (s *Staging) Abort() error {
	return s.cleanup()
}

// cleanup is the single teardown path shared by Prepare failure paths and
// Abort.
func (s *Staging) cleanup() error {
	var (
		errs           error
		keepMark       bool
		needTargetRoot bool
		stagingName    string
		moved          []string
	)
	switch p := s.phase.(type) {
	case phaseClosed:
		return nil
	case phasePublished:
		// Step 6 already unlinked MarkFileName after step 4 and step 5 synced;
		// do not delete published files without a mark guarding them.
		s.phase = phaseClosed{}
		return s.releaseLock()
	case phaseMarkOnly:
		keepMark = p.keepMark
		needTargetRoot = !keepMark
	case phaseBuilding:
		if p.root != nil {
			if cerr := p.root.Close(); cerr != nil {
				errs = errors.Join(errs, fmt.Errorf("%s: close staging root: %w", s.op, cerr))
			}
		}
		stagingName = p.stagingName
		needTargetRoot = true
	case phaseMoving:
		stagingName = p.stagingName
		moved = p.moved
		needTargetRoot = true
	default:
		return fmt.Errorf("%s: unexpected staging phase %T", s.op, p)
	}

	cleanupClean := !keepMark
	if needTargetRoot {
		targetRoot, err := vfs.OpenRoot(s.fs, s.target)
		if err != nil {
			cleanupClean = false
			errs = errors.Join(errs, fmt.Errorf("%s: open target root %s for cleanup: %w", s.op, s.target, err))
		} else {
			if stagingName != "" {
				if rerr := removeUnfinished(targetRoot, s.target, stagingName, moved); rerr != nil {
					cleanupClean = false
					errs = errors.Join(errs, fmt.Errorf("%s: %w", s.op, rerr))
				}
			}
			if cleanupClean {
				if rerr := targetRoot.Remove(MarkFileName); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
					cleanupClean = false
					errs = errors.Join(errs, fmt.Errorf("%s: remove mark file %s: %w", s.op, s.markPath, rerr))
				}
			}
			if serr := targetRoot.SyncDir("."); serr != nil {
				cleanupClean = false
				errs = errors.Join(errs, fmt.Errorf("%s: sync data directory %s after cleanup: %w", s.op, s.target, serr))
			}
			errs = errors.Join(errs, wrapCloseErr(s.op, s.target, targetRoot.Close()))
		}
	}

	errs = errors.Join(errs, s.releaseLock())
	s.phase = phaseClosed{}
	if cleanupClean {
		errs = errors.Join(errs, s.removeCreatedTarget())
	}
	return errs
}

func (s *Staging) removeCreatedTarget() error {
	if !s.createdTarget {
		return nil
	}
	s.createdTarget = false
	if rerr := s.fs.Remove(s.target); rerr != nil {
		// This Staging has no entry left in target, so ENOTEMPTY means that
		// another caller's or a foreign entry is there and must stay.
		if errors.Is(rerr, fs.ErrNotExist) || errors.Is(rerr, syscall.ENOTEMPTY) {
			return nil
		}
		return fmt.Errorf("%s: remove created data directory %s: %w", s.op, s.target, rerr)
	}
	if serr := syncDir(s.fs, s.parent); serr != nil {
		return fmt.Errorf("%s: sync parent directory %s: %w", s.op, s.parent, serr)
	}
	return nil
}

func (s *Staging) releaseLock() error {
	if s.lock == nil {
		return nil
	}
	l := s.lock
	s.lock = nil
	if err := l.Close(); err != nil {
		return fmt.Errorf("%s: release mark lock %s: %w", s.op, s.markPath, err)
	}
	return nil
}

func cleanTargetDir(dataDir string) (string, error) {
	if dataDir == "" {
		return "", errors.New("data directory is empty")
	}
	clean := filepath.Clean(dataDir)
	if filepath.Dir(clean) == clean {
		return "", fmt.Errorf("data directory %s cannot be a filesystem root", clean)
	}
	return clean, nil
}

func parentOf(cleanDir string) string {
	return filepath.Join(cleanDir, "..")
}

func isFilesystemDir(name string) bool {
	return slices.Contains(filesystemDirs, name)
}

func classifyExistingDir(fsys vfs.FS, dir string) (hadMark bool, err error) {
	names, err := fsys.List(dir)
	if err != nil {
		return false, fmt.Errorf("list data directory %s: %w", dir, err)
	}
	if slices.Contains(names, MarkFileName) {
		return true, nil
	}
	for _, name := range names {
		if err := requireEmptyFilesystemDir(fsys, dir, name); err != nil {
			return false, err
		}
	}
	return false, nil
}

func checkOnlyMarkAndFSDirs(fsys vfs.FS, dir string) error {
	names, err := fsys.List(dir)
	if err != nil {
		return fmt.Errorf("list data directory %s: %w", dir, err)
	}
	for _, name := range names {
		if name == MarkFileName {
			continue
		}
		if err := requireEmptyFilesystemDir(fsys, dir, name); err != nil {
			return err
		}
	}
	return nil
}

func requireEmptyFilesystemDir(fsys vfs.FS, dir, name string) error {
	if !isFilesystemDir(name) {
		return fmt.Errorf("data directory %s is not empty", dir)
	}
	subPath := filepath.Join(dir, name)
	info, err := fsys.Stat(subPath)
	if err != nil {
		return fmt.Errorf("stat %s in data directory %s: %w", name, dir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("data directory %s is not empty", dir)
	}
	subEntries, err := fsys.List(subPath)
	if err != nil {
		return fmt.Errorf("list %s in data directory %s: %w", name, dir, err)
	}
	if len(subEntries) > 0 {
		return fmt.Errorf("data directory %s is not empty", dir)
	}
	return nil
}

func recoverLocked(fsys vfs.FS, targetRoot vfs.Root, target, markPath string, createdMark bool) error {
	data, err := readFileRoot(targetRoot, MarkFileName)
	if err != nil {
		return fmt.Errorf("read mark file %s: %w", markPath, err)
	}
	switch st := parseMark(data).(type) {
	case markEmpty:
		if createdMark {
			return checkOnlyMarkAndFSDirs(fsys, target)
		}
		return nil
	case markBadHeader:
		// Step 3 appends and syncs names only after a valid header is durable,
		// so nothing was moved yet. Unrelated entries stay; step 3's collision
		// check protects foreign entries such as shards/.
		return nil
	case markStagingOnly:
		return cleanMarkedEntries(targetRoot, target, st.staging, nil)
	case markBadNames:
		// Step 3 failed before syncing names, so nothing was moved yet.
		return cleanMarkedEntries(targetRoot, target, st.staging, nil)
	case markReady:
		return cleanMarkedEntries(targetRoot, target, st.staging, st.names)
	default:
		return fmt.Errorf("unexpected mark state %T", st)
	}
}

func cleanMarkedEntries(root vfs.Root, target, staging string, names []string) error {
	if len(names) > 0 {
		targetEntries, err := root.List(".")
		if err != nil {
			return fmt.Errorf("list data directory %s for recovery: %w", target, err)
		}
		stagingEntries, err := root.List(staging)
		if err != nil && !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR) {
			return fmt.Errorf("list staging directory %q in %s for recovery: %w", staging, target, err)
		}
		for _, name := range names {
			if slices.Contains(stagingEntries, name) && slices.Contains(targetEntries, name) {
				return fmt.Errorf("entry %q exists in both staging directory %q and data directory %s", name, staging, target)
			}
		}
	}
	return removeUnfinished(root, target, staging, names)
}

// removeUnfinished removes the names moved into target and then the staging
// directory. The mark forgets its names before the staging directory goes,
// because without that directory a name that was never moved looks moved.
func removeUnfinished(root vfs.Root, target, staging string, names []string) error {
	var errs error
	for _, name := range names {
		if err := removeAllRoot(root, name); err != nil {
			errs = errors.Join(errs, fmt.Errorf("remove %q from %s: %w", name, target, err))
		}
	}
	if errs != nil {
		return errs
	}
	if err := root.SyncDir("."); err != nil {
		return fmt.Errorf("sync data directory %s after removing moved entries: %w", target, err)
	}
	if err := forgetNames(root, staging); err != nil {
		return fmt.Errorf("remove the names from the mark file in %s: %w", target, err)
	}
	if err := removeAllRoot(root, staging); err != nil {
		return fmt.Errorf("remove staging dir %q in %s: %w", staging, target, err)
	}
	if err := root.SyncDir("."); err != nil {
		return fmt.Errorf("sync data directory %s after removing staging dir: %w", target, err)
	}
	return nil
}

// forgetNames cuts the mark back to its header line. The header is a prefix of
// the mark, so a power loss leaves the old mark or the header, not a torn one.
func forgetNames(root vfs.Root, staging string) error {
	f, err := root.OpenReadWrite(MarkFileName)
	if err != nil {
		return err
	}
	terr := f.Truncate(int64(len(encodeStagingLine(staging))))
	serr := f.Sync()
	return errors.Join(terr, serr, f.Close())
}

func createMarkedStaging(fsys vfs.FS, targetRoot vfs.Root, target, markPath, op string) (string, string, error) {
	var raw [8]byte
	for range 8 {
		if _, err := rand.Read(raw[:]); err != nil {
			return "", "", fmt.Errorf("%s: generate staging directory name: %w", op, err)
		}
		name := StagingPrefix + hex.EncodeToString(raw[:])
		path := filepath.Join(target, name)
		// Step 1: write the staging dir name to the locked mark, sync the
		// mark, and sync target before creating the staging directory.
		if err := overwriteAndSync(targetRoot, MarkFileName, encodeStagingLine(name)); err != nil {
			return "", "", fmt.Errorf("%s: write mark file %s: %w", op, markPath, err)
		}
		if err := syncDir(fsys, target); err != nil {
			return "", "", fmt.Errorf("%s: sync data directory %s: %w", op, target, err)
		}
		// Step 2 begins: create the staging directory inside target.
		err := fsys.Mkdir(path)
		if err == nil {
			return name, path, nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return "", "", fmt.Errorf("%s: create staging directory %s: %w", op, path, err)
		}
	}
	return "", "", fmt.Errorf("%s: failed to allocate unique staging directory", op)
}

func ensureTargetDir(fsys vfs.FS, target, parent, op string) (created bool, err error) {
	info, err := fsys.Stat(target)
	switch {
	case err == nil:
		if !info.IsDir() {
			return false, fmt.Errorf("%s: data directory %s is not a directory", op, target)
		}
		if err := syncDir(fsys, parent); err != nil {
			return false, fmt.Errorf("%s: sync parent directory %s: %w", op, parent, err)
		}
		return false, nil
	case !errors.Is(err, fs.ErrNotExist):
		return false, fmt.Errorf("%s: stat data directory %s: %w", op, target, err)
	}
	if err := ensureParentDir(fsys, parent, op); err != nil {
		return false, err
	}
	if err := fsys.Mkdir(target); err != nil {
		if errors.Is(err, fs.ErrExist) {
			info, serr := fsys.Stat(target)
			if serr != nil {
				return false, fmt.Errorf("%s: stat data directory %s: %w", op, target, serr)
			}
			if !info.IsDir() {
				return false, fmt.Errorf("%s: data directory %s is not a directory", op, target)
			}
			if err := syncDir(fsys, parent); err != nil {
				return false, fmt.Errorf("%s: sync parent directory %s: %w", op, parent, err)
			}
			return false, nil
		}
		return false, fmt.Errorf("%s: create data directory %s: %w", op, target, err)
	}
	if err := syncDir(fsys, parent); err != nil {
		rerr := fsys.Remove(target)
		if errors.Is(rerr, fs.ErrNotExist) {
			rerr = nil
		}
		return false, errors.Join(fmt.Errorf("%s: sync parent directory %s: %w", op, parent, err), rerr)
	}
	return true, nil
}

// ensureParentDir makes dir and each missing ancestor directory and syncs the
// real parent of dir (and of every ancestor it creates).
func ensureParentDir(fsys vfs.FS, dir, op string) error {
	dir = filepath.Clean(dir)
	info, err := fsys.Stat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		recParent := filepath.Dir(dir)
		if recParent != dir {
			if err := ensureParentDir(fsys, recParent, op); err != nil {
				return err
			}
		}
		if err := fsys.Mkdir(dir); err != nil {
			return fmt.Errorf("%s: create parent directory %s: %w", op, dir, err)
		}
	case err != nil:
		return fmt.Errorf("%s: stat parent directory %s: %w", op, dir, err)
	case !info.IsDir():
		return fmt.Errorf("%s: parent path %s is not a directory", op, dir)
	}
	syncParent := parentOf(dir)
	if syncParent == dir {
		return nil
	}
	return syncDir(fsys, syncParent)
}

func readFileRoot(root vfs.Root, name string) (data []byte, err error) {
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	return io.ReadAll(f)
}

func overwriteAndSync(root vfs.Root, name string, data []byte) error {
	f, err := root.OpenReadWrite(name)
	if err != nil {
		return err
	}
	terr := f.Truncate(0)
	var werr error
	if terr == nil {
		werr = writeAllAt(f, data, 0)
	}
	serr := f.Sync()
	cerr := f.Close()
	return errors.Join(terr, werr, serr, cerr)
}

func appendAndSync(root vfs.Root, name string, data []byte) error {
	f, err := root.OpenReadWrite(name)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		return errors.Join(err, f.Close())
	}
	werr := writeAllAt(f, data, info.Size())
	serr := f.Sync()
	cerr := f.Close()
	return errors.Join(werr, serr, cerr)
}

func writeAllAt(f vfs.File, data []byte, off int64) error {
	for len(data) > 0 {
		n, err := f.WriteAt(data, off)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
		off += int64(n)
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

func removeAllRoot(root vfs.Root, name string) error {
	// Attempt Remove first so a symlink (including an escaping one) is
	// unlinked directly without following it via Stat.
	err := root.Remove(name)
	if err == nil || errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	info, serr := root.Stat(name)
	if serr != nil || !info.IsDir() {
		return err
	}
	entries, lerr := root.List(name)
	if lerr != nil {
		return lerr
	}
	slices.Sort(entries)
	var errs error
	for _, entry := range entries {
		errs = errors.Join(errs, removeAllRoot(root, filepath.Join(name, entry)))
	}
	if errs != nil {
		return errs
	}
	if rerr := root.Remove(name); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
		return rerr
	}
	return nil
}

//sumtype:decl
type markState interface{ isMarkState() }

type markEmpty struct{}
type markBadHeader struct{ err error }
type markStagingOnly struct{ staging string }
type markBadNames struct {
	staging string
	err     error
}
type markReady struct {
	staging string
	names   []string
}

func (markEmpty) isMarkState()       {}
func (markBadHeader) isMarkState()   {}
func (markStagingOnly) isMarkState() {}
func (markBadNames) isMarkState()    {}
func (markReady) isMarkState()       {}

func encodeStagingLine(staging string) []byte {
	body := markMagic + " staging " + staging
	return fmt.Appendf(nil, "%s %08x\n", body, crc32.Checksum([]byte(body), crc32cTable))
}

func encodeNamesLine(names []string) ([]byte, error) {
	if len(names) == 0 {
		return nil, errors.New("mark names list is empty")
	}
	sorted := slices.Clone(names)
	slices.Sort(sorted)
	parts := make([]string, 0, len(sorted)+2)
	parts = append(parts, markMagic, "names")
	for _, name := range sorted {
		if !validTopName(name) {
			return nil, fmt.Errorf("invalid top-level name %q", name)
		}
		parts = append(parts, url.PathEscape(name))
	}
	body := strings.Join(parts, " ")
	return fmt.Appendf(nil, "%s %08x\n", body, crc32.Checksum([]byte(body), crc32cTable)), nil
}

func parseMark(data []byte) markState {
	if len(data) == 0 {
		return markEmpty{}
	}
	line1, rest, ok := bytes.Cut(data, []byte("\n"))
	if !ok {
		return markBadHeader{err: errors.New("mark header missing newline")}
	}
	payload1, ok := verifyCRCLine(string(line1))
	if !ok {
		return markBadHeader{err: errors.New("mark header checksum mismatch")}
	}
	staging, ok := strings.CutPrefix(payload1, markMagic+" staging ")
	if !ok || !validStagingName(staging) {
		return markBadHeader{err: errors.New("mark header staging name is invalid")}
	}
	if len(rest) == 0 {
		return markStagingOnly{staging: staging}
	}
	line2, tail, ok := bytes.Cut(rest, []byte("\n"))
	if !ok || len(tail) != 0 {
		return markBadNames{staging: staging, err: errors.New("mark names record is incomplete or has trailing bytes")}
	}
	payload2, ok := verifyCRCLine(string(line2))
	if !ok {
		return markBadNames{staging: staging, err: errors.New("mark names checksum mismatch")}
	}
	rawNames, ok := strings.CutPrefix(payload2, markMagic+" names ")
	if !ok {
		return markBadNames{staging: staging, err: errors.New("mark names record has unexpected prefix")}
	}
	fields := strings.Fields(rawNames)
	if len(fields) == 0 {
		return markBadNames{staging: staging, err: errors.New("mark names record is empty")}
	}
	names := make([]string, 0, len(fields))
	for _, q := range fields {
		name, err := url.PathUnescape(q)
		if err != nil || !validTopName(name) {
			return markBadNames{staging: staging, err: errors.New("mark names record contains invalid name")}
		}
		names = append(names, name)
	}
	return markReady{staging: staging, names: names}
}

func verifyCRCLine(line string) (string, bool) {
	body, hexCRC, ok := strings.CutLast(line, " ")
	if !ok || len(hexCRC) != 8 {
		return "", false
	}
	for i := range len(hexCRC) {
		c := hexCRC[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return "", false
		}
	}
	want, err := strconv.ParseUint(hexCRC, 16, 32)
	if err != nil {
		return "", false
	}
	if crc32.Checksum([]byte(body), crc32cTable) != uint32(want) {
		return "", false
	}
	return body, true
}

func validPlainName(name string) bool {
	if name == "" || name == "." || name == ".." {
		return false
	}
	return !strings.ContainsAny(name, `/\`)
}

func validStagingName(name string) bool {
	return validPlainName(name) && strings.HasPrefix(name, StagingPrefix) && len(name) > len(StagingPrefix) && name != MarkFileName
}

func validTopName(name string) bool {
	return validPlainName(name) && name != MarkFileName && !isFilesystemDir(name) && !strings.HasPrefix(name, StagingPrefix)
}
