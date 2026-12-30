package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"syscall"

	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/logging"
)

// DirInUseError reports that another process holds the data directory claim
// lock, initialized the directory before the lock was taken, or kept removing
// the directory while this call tried to lock it. Callers exit with code 3.
type DirInUseError struct {
	Dir string
	Err error
}

func (e *DirInUseError) Error() string {
	return fmt.Sprintf("data directory %s is in use by another process", e.Dir)
}

func (e *DirInUseError) Unwrap() error { return e.Err }

// CheckNoOpenStart refuses, with a DestinationError, to open the data directory
// dir without a backup destination when records holds an open start and Meta
// has no database identity.
func CheckNoOpenStart(records *RecordStore, dir string) error {
	open, err := records.OpenStartName()
	if err != nil {
		return err
	}
	name, ok := open.Get()
	if !ok {
		return nil
	}
	return &DestinationError{Msg: fmt.Sprintf("data directory %q has no database yet, and waits for the first record at backup destination %q; start the server with --backup-url %s first, or use an empty data directory",
		dir, name, ledger.ShellQuote(destinationURL(name)))}
}

// destinationURL returns the --backup-url value of a destination name.
func destinationURL(name string) string {
	if u, ok := objstore.URLOfName(name); ok {
		return u
	}
	return name
}

// NewIdentityWithoutDestination returns the identity that newID makes for a
// database that starts without a backup destination. It holds the claim lock of
// dir while it checks the record and calls newID, so no Claim on dir runs in
// between. It returns DirInUseError when another process holds the lock, and
// the error of CheckNoOpenStart when the record holds an open start.
func NewIdentityWithoutDestination(fsys vfs.FS, dir string, newID func() (ids.DatabaseHistory, error)) (id ids.DatabaseHistory, retErr error) {
	lock, err := lockDataDir(fsys, dir)
	if err != nil {
		return ids.DatabaseHistory{}, err
	}
	defer func() {
		if cerr := lock.Close(); cerr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("unlock data directory %s: %w", dir, cerr))
		}
	}()
	if err := CheckNoOpenStart(NewRecordStore(NewFileRecord(fsys, dir)), dir); err != nil {
		return ids.DatabaseHistory{}, err
	}
	return newID()
}

// ClaimConfig configures Claim.
type ClaimConfig struct {
	Store             objstore.Store
	URL               string
	Records           *RecordStore
	FS                vfs.FS
	Dir               string
	Clock             clock.Clock
	Logger            *logging.Logger
	RequireNoDatabase bool
}

// Claim claims the backup destination for a database that does not yet have an
// identity in Meta, or continues an open start already present in cfg.Records.
// When cfg.Dir exists, Claim holds an exclusive directory lock on it (without
// creating files inside it) from before the first read of the record until it
// returns. When cfg.Dir does not exist, Claim performs read-only destination
// checks before creating the directory, so a refused destination leaves no
// directory, and then creates and locks it. The full claim always runs under
// the lock. Claim never settles the open start; Boot does so after Meta durably
// stores the returned identity.
func Claim(ctx context.Context, cfg ClaimConfig) (id ids.DatabaseHistory, retErr error) {
	if cfg.Store == nil {
		return ids.DatabaseHistory{}, errors.New("claim backup destination: store is nil")
	}
	if cfg.Records == nil {
		return ids.DatabaseHistory{}, errors.New("claim backup destination: records is nil")
	}
	if cfg.FS == nil {
		return ids.DatabaseHistory{}, errors.New("claim backup destination: filesystem is nil")
	}
	if cfg.Dir == "" {
		return ids.DatabaseHistory{}, errors.New("claim backup destination: data directory is empty")
	}
	clk := cfg.Clock
	if clk == nil {
		clk = clock.Real{}
	}

	led := ledger.New(cfg.Store, cfg.Records, cfg.URL)
	classify := func(err error) error {
		if err == nil || (ctx.Err() != nil && errors.Is(err, ctx.Err())) || localFailure(err) {
			return err
		}
		return wrapClaimError(ctx, cfg.Logger, cfg.URL, cfg.Dir, err)
	}

	var created []string
	dirLock, err := lockDataDir(cfg.FS, cfg.Dir)
	if errors.Is(err, fs.ErrNotExist) {
		if verr := led.VerifyUnused(ctx); verr != nil {
			return ids.DatabaseHistory{}, classify(verr)
		}
		dirLock, created, err = createAndLockDir(cfg.FS, cfg.Dir)
	}
	if err != nil {
		return ids.DatabaseHistory{}, err
	}
	defer func() {
		if retErr != nil && len(created) > 0 {
			if rerr := removeEmptyCreatedDirs(cfg.FS, created); rerr != nil {
				retErr = errors.Join(retErr, rerr)
			}
		}
		if cerr := dirLock.Close(); cerr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("unlock data directory %s: %w", cfg.Dir, cerr))
		}
	}()

	// The record and the claim must not reach a directory that the server
	// refuses to open.
	if err := CheckDataDirReady(cfg.FS, cfg.Dir); err != nil {
		return ids.DatabaseHistory{}, err
	}
	if cfg.RequireNoDatabase {
		if _, err := cfg.FS.Stat(filepath.Join(cfg.Dir, walDirName)); err == nil {
			return ids.DatabaseHistory{}, &DirInUseError{Dir: cfg.Dir}
		} else if !errors.Is(err, fs.ErrNotExist) {
			return ids.DatabaseHistory{}, fmt.Errorf("read data directory %s: %w", cfg.Dir, err)
		}
	}
	if err := removeStaleRecordTemp(cfg.FS, cfg.Dir); err != nil {
		return ids.DatabaseHistory{}, err
	}

	id, err = led.Claim(ctx, clk.WallNow().Time())
	if err != nil {
		return ids.DatabaseHistory{}, classify(err)
	}
	return id, nil
}

// lockDataDir takes the claim lock of dir. It returns DirInUseError when
// another process holds it.
func lockDataDir(fsys vfs.FS, dir string) (io.Closer, error) {
	lock, err := fsys.LockDir(dir)
	switch {
	case err == nil:
		return lock, nil
	case isDirBusy(err):
		return nil, &DirInUseError{Dir: dir, Err: err}
	default:
		return nil, fmt.Errorf("lock data directory %s: %w", dir, err)
	}
}

// createAndLockDir makes dir and locks it, and returns the directories that it
// made. It removes nothing when it fails: only the holder of the lock of a
// directory removes it, and a failed call holds no lock.
func createAndLockDir(fsys vfs.FS, dir string) (io.Closer, []string, error) {
	// A refused claim removes the directories that it made, which can happen
	// between the steps of this call. Try one more time then.
	var lastErr error
	for range 2 {
		made, err := makeDataDirTrack(fsys, dir)
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				return nil, nil, err
			}
			lastErr = err
			continue
		}
		lock, err := lockDataDir(fsys, dir)
		if err == nil {
			return lock, made, nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return nil, nil, err
		}
		lastErr = &DirInUseError{Dir: dir, Err: err}
	}
	return nil, nil, lastErr
}

func isDirBusy(err error) bool {
	return errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN)
}

func wrapClaimError(ctx context.Context, logger *logging.Logger, name, dir string, err error) error {
	const newDestHint = "; set --backup-url to a destination with no backup"
	// holds is the refusal of a destination that has the backup of a database.
	// Nothing was made in dir, so both commands run on it as it is.
	holds := func(id ids.DatabaseID) string {
		url, data := ledger.ShellQuote(destinationURL(name)), ledger.ShellQuote(dir)
		return fmt.Sprintf("data directory %q has no database, but backup destination %q already holds database %s"+
			" To restore that database into this directory: osmia restore --from %s --data-dir %s"+
			" To make the restored directory take over this backup destination afterwards: osmia takeover --to %s --data-dir %s"+
			" To make a new database instead: specify a new --backup-url that has no backup",
			dir, name, id, url, data, url, data)
	}
	if errors.Is(err, objstore.ErrConditionalCreateUnsupported) {
		return &DestinationError{
			Msg: "backup destination does not support conditional create (If-None-Match: *)" + newDestHint + " that supports conditional create",
			Err: err,
		}
	}
	if e, ok := errors.AsType[*ledger.OldFormatError](err); ok {
		if logger != nil {
			logger.Log(ctx, events.BackupDestinationInUse(dberr.Sprintf("unknown"), dberr.Sprintf("%s", dberr.IdentOf(e.Owner))))
		}
		return &DestinationError{Msg: e.Error() + newDestHint, Err: err}
	}
	if e, ok := errors.AsType[*ledger.ForeignDatabaseError](err); ok {
		if logger != nil {
			logger.Log(ctx, events.BackupDestinationInUse(dberr.Sprintf("unknown"), dberr.Sprintf("%s", dberr.IdentOf(e.Owner))))
		}
		return &DestinationError{Msg: holds(e.Owner), Err: err}
	}
	if e, ok := errors.AsType[*ledger.OtherBranchError](err); ok {
		if logger != nil {
			logger.Log(ctx, events.BackupDestinationInUse(dberr.Sprintf("unknown"), dberr.Sprintf("%s", dberr.IdentOf(e.Found.DatabaseID()))))
		}
		return &DestinationError{Msg: holds(e.Found.DatabaseID()), Err: err}
	}
	if e, ok := errors.AsType[*ledger.SupersededError](err); ok {
		if logger != nil {
			logger.Log(ctx, events.BackupDestinationInUse(dberr.Sprintf("unknown"), dberr.Sprintf("%s", dberr.IdentOf(e.Found.DatabaseID()))))
		}
		return &DestinationError{Msg: holds(e.Found.DatabaseID()), Err: err}
	}
	if _, ok := errors.AsType[*ledger.MissingFirstItemError](err); ok {
		if logger != nil {
			logger.Log(ctx, events.BackupDestinationMissing(dberr.Sprintf("unknown")))
		}
		return &DestinationError{Msg: err.Error() + newDestHint, Err: err}
	}
	if _, ok := errors.AsType[*ledger.LostError](err); ok {
		if logger != nil {
			logger.Log(ctx, events.BackupDestinationMissing(dberr.Sprintf("unknown")))
		}
		return &DestinationError{Msg: err.Error() + newDestHint, Err: err}
	}
	if _, ok := errors.AsType[*ledger.UnidentifiedLogError](err); ok {
		return &DestinationError{Msg: err.Error() + "; use an empty data directory", Err: err}
	}
	if _, ok := errors.AsType[*ledger.OtherWriterError](err); ok {
		return &DestinationError{Msg: err.Error() + newDestHint, Err: err}
	}
	return &DestinationError{Msg: err.Error(), Err: err}
}
