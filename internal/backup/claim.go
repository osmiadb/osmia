package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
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
// lock. Callers exit with code 3.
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

// ClaimConfig configures Claim.
type ClaimConfig struct {
	Store   objstore.Store
	URL     string
	Records *RecordStore
	FS      vfs.FS
	Dir     string
	Clock   clock.Clock
	Logger  *logging.Logger
}

// Claim claims the backup destination for a database that does not yet have an
// identity in Meta, or continues an open start already present in cfg.Records.
// It holds an exclusive directory lock on cfg.Dir (without creating files
// inside it) from before the first read of the record until it returns. Claim
// never settles the open start; Boot does so after Meta durably stores the
// returned identity.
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

	var (
		dirLock io.Closer
		hasDir  bool
		created []string
	)
	lock, err := cfg.FS.LockDir(cfg.Dir)
	switch {
	case err == nil:
		dirLock = lock
		hasDir = true
	case errors.Is(err, fs.ErrNotExist):
	case isDirBusy(err):
		return ids.DatabaseHistory{}, &DirInUseError{Dir: cfg.Dir, Err: err}
	default:
		return ids.DatabaseHistory{}, fmt.Errorf("lock data directory %s: %w", cfg.Dir, err)
	}
	defer func() {
		if dirLock != nil {
			if cerr := dirLock.Close(); cerr != nil {
				retErr = errors.Join(retErr, fmt.Errorf("unlock data directory %s: %w", cfg.Dir, cerr))
			}
		}
	}()

	lockDir := func() error {
		made, merr := makeDataDirTrack(cfg.FS, cfg.Dir)
		created = made
		if merr != nil {
			return merr
		}
		lk, lerr := cfg.FS.LockDir(cfg.Dir)
		if lerr != nil {
			if isDirBusy(lerr) {
				return &DirInUseError{Dir: cfg.Dir, Err: lerr}
			}
			return fmt.Errorf("lock data directory %s: %w", cfg.Dir, lerr)
		}
		dirLock = lk
		return nil
	}
	onLostCreated := func() error {
		if len(created) == 0 {
			return nil
		}
		err := removeEmptyCreatedDirs(cfg.FS, created)
		created = nil
		return err
	}

	led := ledger.New(cfg.Store, cfg.Records, cfg.URL)
	id, err = led.Claim(ctx, clk.Now().UTC(), hasDir, lockDir, onLostCreated)
	if err == nil || ctx.Err() != nil || localFailure(err) {
		return id, err
	}
	if _, isBusy := errors.AsType[*DirInUseError](err); isBusy {
		return ids.DatabaseHistory{}, err
	}
	return ids.DatabaseHistory{}, wrapClaimError(ctx, cfg.Logger, err)
}

func isDirBusy(err error) bool {
	return errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN)
}

func wrapClaimError(ctx context.Context, logger *logging.Logger, err error) error {
	const recoverHint = "; run osmia restore with this --data-dir to recover that database, or set --backup-url to a destination with no backup"
	if errors.Is(err, objstore.ErrConditionalCreateUnsupported) {
		return &DestinationError{
			Msg: "backup destination does not support conditional create (If-None-Match: *); set --backup-url to a destination that supports conditional create",
			Err: err,
		}
	}
	if e, ok := errors.AsType[*ledger.OldFormatError](err); ok {
		if logger != nil {
			logger.Log(ctx, events.BackupDestinationInUse(dberr.Sprintf("unknown"), dberr.Sprintf("%s", dberr.IdentOf(e.Owner))))
		}
		return &DestinationError{Msg: e.Error() + recoverHint, Err: err}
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
		return &DestinationError{Msg: err.Error() + "; set --backup-url to a destination with no backup", Err: err}
	}
	if _, ok := errors.AsType[*ledger.LostError](err); ok {
		if logger != nil {
			logger.Log(ctx, events.BackupDestinationMissing(dberr.Sprintf("unknown")))
		}
		return &DestinationError{Msg: err.Error() + "; set --backup-url to a destination with no backup", Err: err}
	}
	if _, ok := errors.AsType[*ledger.OtherWriterError](err); ok {
		return &DestinationError{Msg: err.Error() + "; set --backup-url to a destination with no backup", Err: err}
	}
	return &DestinationError{Msg: err.Error(), Err: err}
}
