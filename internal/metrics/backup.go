package metrics

import (
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
)

var backupHaltReasonLabels = []string{
	"history_conflict",
	"destination_missing",
	"destination_in_use",
}

// Backup holds the live values of osmia_backup_pending_wal_bytes,
// osmia_backup_lag_seconds, osmia_backup_halted, and
// osmia_backup_unrestorable. Lag is None before the first restorable commit
// completes or when backup is not configured. HaltReason is empty when backup
// shipping is not permanently halted, or one of backupHaltReasonLabels.
type Backup struct {
	PendingWALBytes uint64
	Lag             opt.Val[time.Duration]
	HaltReason      string
	Unrestorable    bool
}

// ObserveBackup makes backup metrics read from read on each scrape. When read
// reports Lag as Some for the first time, callers invoke EnableBackupLag so
// osmia_backup_lag_seconds omits its series while NULL.
func (r *Registry) ObserveBackup(read func() Backup) {
	r.backup.Store(&read)
}

// EnableBackupLag registers osmia_backup_lag_seconds the first time a backup
// restorable commit completes so no series is emitted while backup_lag is NULL.
func (r *Registry) EnableBackupLag() error {
	if !r.backupLagRegistered.CompareAndSwap(false, true) {
		return nil
	}
	if err := r.reg.RegisterOsmiaBackupLagSecondsFunc(func() (float64, error) {
		f := r.backup.Load()
		if f == nil {
			return 0, nil
		}
		lag, ok := (*f)().Lag.Get()
		if !ok {
			return 0, nil
		}
		return max(0, lag.Seconds()), nil
	}); err != nil {
		r.backupLagRegistered.Store(false)
		return fmt.Errorf("register osmia_backup_lag_seconds: %w", err)
	}
	return nil
}

// ObserveCloneStreams makes osmia_clone_streams_active return the value of
// open on each scrape. Before it is set, the gauge reports 0.
func (r *Registry) ObserveCloneStreams(open func() int) {
	r.cloneStreams.Store(&open)
}

func (r *Registry) registerBackup() error {
	if err := r.reg.RegisterOsmiaBackupPendingWalBytesFunc(func() (float64, error) {
		if f := r.backup.Load(); f != nil {
			return float64((*f)().PendingWALBytes), nil
		}
		return 0, nil
	}); err != nil {
		return fmt.Errorf("register osmia_backup_pending_wal_bytes: %w", err)
	}
	if err := r.reg.RegisterOsmiaBackupHaltedFunc(func(add func(reason string, n float64)) error {
		var halted string
		if f := r.backup.Load(); f != nil {
			halted = (*f)().HaltReason
		}
		for _, label := range backupHaltReasonLabels {
			v := 0.0
			if label == halted {
				v = 1.0
			}
			add(label, v)
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_backup_halted: %w", err)
	}
	if err := r.reg.RegisterOsmiaBackupUnrestorableFunc(func() (float64, error) {
		if f := r.backup.Load(); f != nil && (*f)().Unrestorable {
			return 1, nil
		}
		return 0, nil
	}); err != nil {
		return fmt.Errorf("register osmia_backup_unrestorable: %w", err)
	}
	if err := r.reg.RegisterOsmiaCloneStreamsActiveFunc(func() (float64, error) {
		if f := r.cloneStreams.Load(); f != nil {
			return float64((*f)()), nil
		}
		return 0, nil
	}); err != nil {
		return fmt.Errorf("register osmia_clone_streams_active: %w", err)
	}
	return nil
}
