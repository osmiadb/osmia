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
	"github.com/osmiadb/osmia/internal/opt"
)

// DirInUseError reports that another process holds the data directory claim
// lock or initialized the directory before Claim acquired it. Callers exit
// with code 3.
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
// checks before creating the directory, acquires the directory lock, proceeds
// straight to Steps 3 and 4 if this call created an empty directory, and
// otherwise re-runs the full claim under the lock so every mutation and Step
// 3/4 decision observes locked state. Claim never settles the open start; Boot
// does so after Meta durably stores the returned identity.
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

	var (
		dirLock     io.Closer
		created     []string
		unusedCheck opt.Val[ledger.UnusedCheck]
	)
	lock, err := cfg.FS.LockDir(cfg.Dir)
	switch {
	case err == nil:
		dirLock = lock
	case errors.Is(err, fs.ErrNotExist):
		chk, verr := led.VerifyUnused(ctx)
		if verr != nil {
			return ids.DatabaseHistory{}, classify(verr)
		}
		lk, made, lerr := createAndLockDir(cfg.FS, cfg.Dir)
		if lerr != nil {
			return ids.DatabaseHistory{}, lerr
		}
		dirLock = lk
		created = made
		unusedCheck = opt.Some(chk)
	case isDirBusy(err):
		return ids.DatabaseHistory{}, &DirInUseError{Dir: cfg.Dir, Err: err}
	default:
		return ids.DatabaseHistory{}, fmt.Errorf("lock data directory %s: %w", cfg.Dir, err)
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

	now := clk.Now().UTC()
	if chk, ok := unusedCheck.Get(); ok && len(created) > 0 {
		entries, lerr := cfg.FS.List(cfg.Dir)
		if lerr != nil {
			return ids.DatabaseHistory{}, fmt.Errorf("list data directory %s: %w", cfg.Dir, lerr)
		}
		if len(entries) == 0 {
			id, err = led.ClaimEmptyDir(ctx, chk, now)
			if err != nil {
				return ids.DatabaseHistory{}, classify(err)
			}
			return id, nil
		}
	}
	id, err = led.Claim(ctx, now)
	if err != nil {
		return ids.DatabaseHistory{}, classify(err)
	}
	return id, nil
}

func createAndLockDir(fsys vfs.FS, dir string) (io.Closer, []string, error) {
	// Retry once if another process deleted an empty directory between mkdir and LockDir.
	var lastErr error
	for range 2 {
		made, merr := makeDataDirTrack(fsys, dir)
		if merr != nil {
			return nil, nil, errors.Join(merr, removeEmptyCreatedDirs(fsys, made))
		}
		lk, lerr := fsys.LockDir(dir)
		if lerr == nil {
			return lk, made, nil
		}
		rerr := removeEmptyCreatedDirs(fsys, made)
		if errors.Is(lerr, fs.ErrNotExist) {
			lastErr = errors.Join(fmt.Errorf("lock data directory %s: %w", dir, lerr), rerr)
			continue
		}
		if isDirBusy(lerr) {
			return nil, nil, errors.Join(&DirInUseError{Dir: dir, Err: lerr}, rerr)
		}
		return nil, nil, errors.Join(fmt.Errorf("lock data directory %s: %w", dir, lerr), rerr)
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
	if _, ok := errors.AsType[*ledger.OtherWriterError](err); ok {
		return &DestinationError{Msg: err.Error() + newDestHint, Err: err}
	}
	return &DestinationError{Msg: err.Error(), Err: err}
}
