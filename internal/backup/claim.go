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

// OpenStartWithoutDestinationError returns the refusal error when a data
// directory has an open backup start record without a database identity in
// Meta and is opened without a backup destination.
func OpenStartWithoutDestinationError() *DestinationError {
	return &DestinationError{
		Msg: "backup record has an open start without a database identity; start the server with its backup destination first, or use an empty directory",
	}
}

// CheckNoOpenStart returns OpenStartWithoutDestinationError when records
// contains an open start entry without a database identity in Meta.
func CheckNoOpenStart(records *RecordStore) error {
	hasOpen, err := records.HasOpenStart()
	if err != nil {
		return err
	}
	if hasOpen {
		return OpenStartWithoutDestinationError()
	}
	return nil
}

// NewIdentityWithoutDestination returns the identity that newID makes for a
// database that starts without a backup destination. It holds the claim lock of
// dir while it checks the record and calls newID, so no Claim on dir runs in
// between. It returns DirInUseError when another process holds the lock, and
// OpenStartWithoutDestinationError when the record holds an open start.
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
	if err := CheckNoOpenStart(NewRecordStore(NewFileRecord(fsys, dir))); err != nil {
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
		return wrapClaimError(ctx, cfg.Logger, err)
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

	id, err = led.Claim(ctx, clk.Now().UTC())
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

func wrapClaimError(ctx context.Context, logger *logging.Logger, err error) error {
	const (
		recoverHint = "; run osmia restore with this --data-dir to recover that database, or set --backup-url to a destination with no backup"
		newDestHint = "; set --backup-url to a destination with no backup"
	)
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
		return &DestinationError{Msg: e.Error() + recoverHint, Err: err}
	}
	if e, ok := errors.AsType[*ledger.OtherBranchError](err); ok {
		if logger != nil {
			logger.Log(ctx, events.BackupDestinationInUse(dberr.Sprintf("unknown"), dberr.Sprintf("%s", dberr.IdentOf(e.Found.DatabaseID()))))
		}
		return &DestinationError{Msg: e.Error() + recoverHint, Err: err}
	}
	if e, ok := errors.AsType[*ledger.SupersededError](err); ok {
		if logger != nil {
			logger.Log(ctx, events.BackupDestinationInUse(dberr.Sprintf("unknown"), dberr.Sprintf("%s", dberr.IdentOf(e.Found.DatabaseID()))))
		}
		return &DestinationError{Msg: e.Error() + recoverHint, Err: err}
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
