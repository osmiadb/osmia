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
//  1. Ensure target exists (creating and syncing missing ancestors), acquire
//     an exclusive lock on MarkFileName, recover any leftovers recorded by a
//     previous mark, write the staging directory name (CRC-32C framed) to
//     MarkFileName, sync MarkFileName, and sync target.
//  2. Build inside StagingPrefix<hex> in target through a confined vfs.Root.
//     Commit syncs every top-level directory and the staging root itself, then
//     checks that no top-level name to be moved collides with an existing entry
//     in target.
//  3. Append the CRC-32C framed list of top-level names to be moved to
//     MarkFileName and sync MarkFileName.
//  4. Move each listed top-level name from the staging directory into target
//     through a vfs.Root confined to target, sync the staging directory, and
//     sync target.
//  5. Remove the empty staging directory and sync target.
//  6. Remove MarkFileName and sync target. Removing MarkFileName is the commit
//     point that turns the directory into a database.
//
// # Invariants and recovery
//
//   - MarkFileName keeps the same locked inode across steps 1–6; step 3
//     appends to it rather than renaming over it so concurrent callers always
//     contend on the same lock.
//   - While MarkFileName exists, CheckReady returns *IncompleteError and no
//     server or offline reader opens the directory.
//   - Recovery under the lock removes only the names listed in a valid names
//     record and the staging directory named in a valid header record. It
//     never removes unrelated files added after a stop or filesystem
//     directories such as "lost+found".
//   - An unreadable header or names record is recoverable only when target
//     contains nothing beyond MarkFileName, any valid staging directory, and
//     empty filesystem directories; otherwise recovery refuses without
//     guessing.
//   - Abort removes the names written by this Staging (if any), its staging
//     directory, and MarkFileName only once those removals succeed, and
//     removes target itself (with Remove, never RemoveAll) only if this
//     Prepare created target. If MarkFileName has already been removed by step
//     6 and the final sync fails, Abort leaves the published directory intact.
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

// Staging owns an active restore or clone build inside a target data
// directory. Callers write exclusively through Root (or under Dir) and finish
// with Commit; Abort cleans up on any error or early return.
type Staging struct {
	fs            vfs.FS
	target        string
	parent        string
	op            string
	markPath      string
	stagingName   string
	stagingPath   string
	root          vfs.Root
	rootClosed    bool
	lock          io.Closer
	createdTarget bool
	hasStaging    bool
	markedNames   []string
	markRemoved   bool
	committed     bool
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
	removeCreatedTarget := func() error {
		if !createdTarget {
			return nil
		}
		createdTarget = false
		if rerr := fsys.Remove(target); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			return fmt.Errorf("%s: remove created data directory %s: %w", op, target, rerr)
		}
		if serr := syncDir(fsys, parent); serr != nil {
			return fmt.Errorf("%s: sync parent directory %s: %w", op, parent, serr)
		}
		return nil
	}

	var hadMark bool
	if !createdTarget {
		hadMark, err = classifyExistingDir(fsys, target)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", op, err)
		}
	}

	markPath := filepath.Join(target, MarkFileName)
	lock, err := fsys.Lock(markPath)
	if err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("%s: data directory %s is in use by another restore or clone: %w", op, target, err)
		}
		return nil, errors.Join(fmt.Errorf("%s: lock mark file %s: %w", op, markPath, err), removeCreatedTarget())
	}

	s := &Staging{
		fs:            fsys,
		target:        target,
		parent:        parent,
		op:            op,
		markPath:      markPath,
		lock:          lock,
		createdTarget: createdTarget,
	}
	keepMarkOnAbort := hadMark
	abortPartial := func(cause error) error {
		if s.hasStaging {
			if rerr := removeAllInTarget(s.fs, s.target, s.stagingName); rerr != nil {
				keepMarkOnAbort = true
				cause = errors.Join(cause, fmt.Errorf("%s: remove staging directory %s: %w", op, s.stagingPath, rerr))
			} else {
				s.hasStaging = false
			}
		}
		if !keepMarkOnAbort {
			if rerr := s.fs.Remove(s.markPath); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
				keepMarkOnAbort = true
				cause = errors.Join(cause, fmt.Errorf("%s: remove mark file %s: %w", op, s.markPath, rerr))
			} else if serr := syncDir(s.fs, s.target); serr != nil {
				keepMarkOnAbort = true
				cause = errors.Join(cause, fmt.Errorf("%s: sync data directory %s: %w", op, s.target, serr))
			}
		}
		if s.lock != nil {
			if cerr := s.lock.Close(); cerr != nil {
				cause = errors.Join(cause, fmt.Errorf("%s: release mark lock %s: %w", op, s.markPath, cerr))
			}
			s.lock = nil
		}
		if !keepMarkOnAbort && s.createdTarget {
			s.createdTarget = false
			if rerr := s.fs.Remove(s.target); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
				cause = errors.Join(cause, fmt.Errorf("%s: remove created data directory %s: %w", op, s.target, rerr))
			} else if serr := syncDir(s.fs, s.parent); serr != nil {
				cause = errors.Join(cause, fmt.Errorf("%s: sync parent directory %s: %w", op, s.parent, serr))
			}
		}
		return cause
	}

	if err := recoverLocked(fsys, target, markPath, hadMark); err != nil {
		if rerr, ok := errors.AsType[*refusedAfterLockError](err); ok && rerr.removeEmptyMark {
			keepMarkOnAbort = false
		} else {
			keepMarkOnAbort = true
		}
		return nil, abortPartial(fmt.Errorf("%s: %w", op, err))
	}

	stagingName, stagingPath, err := createMarkedStaging(fsys, target, markPath, op)
	if err != nil {
		keepMarkOnAbort = hadMark
		return nil, abortPartial(err)
	}
	s.stagingName = stagingName
	s.stagingPath = stagingPath
	s.hasStaging = true

	root, err := vfs.OpenRoot(fsys, stagingPath)
	if err != nil {
		return nil, abortPartial(fmt.Errorf("%s: open staging root %s: %w", op, stagingPath, err))
	}
	s.root = root
	return s, nil
}

// Dir returns the path of the staging directory inside the target directory.
func (s *Staging) Dir() string { return s.stagingPath }

// Root returns the confined vfs.Root opened on Dir.
func (s *Staging) Root() vfs.Root { return s.root }

// CloseRoot closes Root if it is still open.
func (s *Staging) CloseRoot() error {
	if s.root == nil || s.rootClosed {
		return nil
	}
	s.rootClosed = true
	return s.root.Close()
}

// Commit finishes step 2 and runs steps 3 through 6 to publish the staged
// database into the target directory.
func (s *Staging) Commit() (retErr error) {
	if s.committed {
		return fmt.Errorf("%s: staging already committed", s.op)
	}
	if s.lock == nil {
		return fmt.Errorf("%s: staging already closed", s.op)
	}
	if s.markRemoved {
		return fmt.Errorf("%s: commit already removed mark file %s", s.op, s.markPath)
	}

	// Step 2 completion: sync top-level directories and the staging directory.
	names, err := s.root.List(".")
	if err != nil {
		return fmt.Errorf("%s: list staging dir %s: %w", s.op, s.stagingPath, err)
	}
	if len(names) == 0 {
		return fmt.Errorf("%s: staging directory %s is empty", s.op, s.stagingPath)
	}
	slices.Sort(names)
	for _, name := range names {
		if !validTopName(name) {
			return fmt.Errorf("%s: staging contains reserved or invalid top-level name %q", s.op, name)
		}
		info, serr := s.root.Stat(name)
		if serr != nil {
			return fmt.Errorf("%s: stat staged entry %q: %w", s.op, name, serr)
		}
		if info.IsDir() {
			if serr := s.root.SyncDir(name); serr != nil {
				return fmt.Errorf("%s: sync staged dir %q: %w", s.op, name, serr)
			}
		}
	}
	if err := s.root.SyncDir("."); err != nil {
		return fmt.Errorf("%s: sync staging dir: %w", s.op, err)
	}
	if err := s.CloseRoot(); err != nil {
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

	// Step 3: append the names that will move to the locked mark and sync it.
	line, err := encodeNamesLine(names)
	if err != nil {
		return fmt.Errorf("%s: encode mark names: %w", s.op, err)
	}
	s.markedNames = slices.Clone(names)
	if err := appendAndSync(s.fs, s.markPath, line); err != nil {
		return fmt.Errorf("%s: update mark file %s: %w", s.op, s.markPath, err)
	}

	targetRoot, err := vfs.OpenRoot(s.fs, s.target)
	if err != nil {
		return fmt.Errorf("%s: open target root %s: %w", s.op, s.target, err)
	}
	defer func() {
		if cerr := targetRoot.Close(); cerr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("%s: close target root %s: %w", s.op, s.target, cerr))
		}
	}()

	// Step 4: move every listed name into target, sync staging, and sync target.
	for _, name := range names {
		src := filepath.Join(s.stagingName, name)
		if err := targetRoot.Rename(src, name); err != nil {
			return fmt.Errorf("%s: move %q into data directory %s: %w", s.op, name, s.target, err)
		}
	}
	if err := targetRoot.SyncDir(s.stagingName); err != nil {
		return fmt.Errorf("%s: sync staging dir after move: %w", s.op, err)
	}
	if err := targetRoot.SyncDir("."); err != nil {
		return fmt.Errorf("%s: sync data directory %s after move: %w", s.op, s.target, err)
	}

	// Step 5: remove the empty staging directory and sync target.
	if err := targetRoot.Remove(s.stagingName); err != nil {
		return fmt.Errorf("%s: remove staging dir %s: %w", s.op, s.stagingPath, err)
	}
	s.hasStaging = false
	if err := targetRoot.SyncDir("."); err != nil {
		return fmt.Errorf("%s: sync data directory %s after removing staging dir: %w", s.op, s.target, err)
	}

	// Step 6: remove the mark and sync target (the commit point).
	if err := targetRoot.Remove(MarkFileName); err != nil {
		return fmt.Errorf("%s: remove mark file %s: %w", s.op, s.markPath, err)
	}
	s.markRemoved = true
	if err := targetRoot.SyncDir("."); err != nil {
		return fmt.Errorf("%s: sync data directory %s after removing mark: %w", s.op, s.target, err)
	}
	s.committed = true
	if err := s.releaseLock(); err != nil {
		return err
	}
	return nil
}

// Abort cleans up everything created by this Staging and releases the lock. It
// is safe to call after Commit (where it is a no-op) or more than once.
func (s *Staging) Abort() error {
	if s.committed || s.lock == nil {
		return nil
	}
	var errs error
	if cerr := s.CloseRoot(); cerr != nil {
		errs = errors.Join(errs, fmt.Errorf("%s: close staging root: %w", s.op, cerr))
	}
	if s.markRemoved {
		// Step 6 already unlinked MarkFileName after step 4 and step 5 synced;
		// do not delete published files without a mark guarding them.
		return errors.Join(errs, s.releaseLock())
	}

	cleanupClean := true
	targetRoot, err := vfs.OpenRoot(s.fs, s.target)
	if err != nil {
		cleanupClean = false
		errs = errors.Join(errs, fmt.Errorf("%s: open target root %s for cleanup: %w", s.op, s.target, err))
	} else {
		for _, name := range s.markedNames {
			if rerr := removeAllRoot(targetRoot, name); rerr != nil {
				cleanupClean = false
				errs = errors.Join(errs, fmt.Errorf("%s: remove %q from %s: %w", s.op, name, s.target, rerr))
			}
		}
		if s.hasStaging {
			if rerr := removeAllRoot(targetRoot, s.stagingName); rerr != nil {
				cleanupClean = false
				errs = errors.Join(errs, fmt.Errorf("%s: remove staging dir %s: %w", s.op, s.stagingPath, rerr))
			} else {
				s.hasStaging = false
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
		if cerr := targetRoot.Close(); cerr != nil {
			errs = errors.Join(errs, fmt.Errorf("%s: close target root %s: %w", s.op, s.target, cerr))
		}
	}

	errs = errors.Join(errs, s.releaseLock())
	if cleanupClean && s.createdTarget {
		s.createdTarget = false
		if rerr := s.fs.Remove(s.target); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			errs = errors.Join(errs, fmt.Errorf("%s: remove created data directory %s: %w", s.op, s.target, rerr))
		} else if serr := syncDir(s.fs, s.parent); serr != nil {
			errs = errors.Join(errs, fmt.Errorf("%s: sync parent directory %s: %w", s.op, s.parent, serr))
		}
	}
	return errs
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

type refusedAfterLockError struct {
	err             error
	removeEmptyMark bool
}

func (e *refusedAfterLockError) Error() string { return e.err.Error() }
func (e *refusedAfterLockError) Unwrap() error { return e.err }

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

func recoverLocked(fsys vfs.FS, target, markPath string, hadMark bool) error {
	data, err := vfs.ReadFile(fsys, markPath)
	if err != nil {
		return fmt.Errorf("read mark file %s: %w", markPath, err)
	}
	switch st := parseMark(data).(type) {
	case markEmpty:
		if err := checkOnlyMarkAndFSDirs(fsys, target); err != nil {
			return &refusedAfterLockError{err: err, removeEmptyMark: !hadMark}
		}
		return nil
	case markBadHeader:
		if err := checkOnlyMarkAndFSDirs(fsys, target); err != nil {
			return fmt.Errorf("mark file %s is unreadable while data directory %s is not empty: %w", markPath, target, errors.Join(st.err, err))
		}
		return nil
	case markStagingOnly:
		return cleanMarkedEntries(fsys, target, st.staging, nil)
	case markBadNames:
		if err := cleanMarkedEntries(fsys, target, st.staging, nil); err != nil {
			return err
		}
		if err := checkOnlyMarkAndFSDirs(fsys, target); err != nil {
			return fmt.Errorf("mark file %s has unreadable moved names while data directory %s is not empty: %w", markPath, target, errors.Join(st.err, err))
		}
		return nil
	case markReady:
		return cleanMarkedEntries(fsys, target, st.staging, st.names)
	default:
		return fmt.Errorf("unexpected mark state %T", st)
	}
}

func cleanMarkedEntries(fsys vfs.FS, target, staging string, names []string) error {
	root, err := vfs.OpenRoot(fsys, target)
	if err != nil {
		return fmt.Errorf("open data directory %s for recovery: %w", target, err)
	}
	var errs error
	for _, name := range names {
		if rerr := removeAllRoot(root, name); rerr != nil {
			errs = errors.Join(errs, fmt.Errorf("remove leftover %q in %s: %w", name, target, rerr))
		}
	}
	if rerr := removeAllRoot(root, staging); rerr != nil {
		errs = errors.Join(errs, fmt.Errorf("remove leftover staging dir %q in %s: %w", staging, target, rerr))
	}
	if serr := root.SyncDir("."); serr != nil {
		errs = errors.Join(errs, fmt.Errorf("sync data directory %s after recovery: %w", target, serr))
	}
	if cerr := root.Close(); cerr != nil {
		errs = errors.Join(errs, fmt.Errorf("close data directory %s after recovery: %w", target, cerr))
	}
	return errs
}

func createMarkedStaging(fsys vfs.FS, target, markPath, op string) (string, string, error) {
	var raw [8]byte
	for range 8 {
		if _, err := rand.Read(raw[:]); err != nil {
			return "", "", fmt.Errorf("%s: generate staging directory name: %w", op, err)
		}
		name := StagingPrefix + hex.EncodeToString(raw[:])
		path := filepath.Join(target, name)
		// Step 1: write the staging dir name to the locked mark, sync the
		// mark, and sync target before creating the staging directory.
		if err := overwriteAndSync(fsys, markPath, encodeStagingLine(name)); err != nil {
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

func overwriteAndSync(fsys vfs.FS, path string, data []byte) error {
	f, err := fsys.OpenReadWrite(path)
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

func appendAndSync(fsys vfs.FS, path string, data []byte) error {
	f, err := fsys.OpenReadWrite(path)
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

func removeAllInTarget(fsys vfs.FS, target, name string) error {
	root, err := vfs.OpenRoot(fsys, target)
	if err != nil {
		return err
	}
	rerr := removeAllRoot(root, name)
	cerr := root.Close()
	return errors.Join(rerr, cerr)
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
