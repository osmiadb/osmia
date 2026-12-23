package metrics

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
)

func TestBackupMetricsOmitLagUntilEnabled(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	if got := scrapeLine(t, r, "osmia_backup_pending_wal_bytes"); got != "osmia_backup_pending_wal_bytes 0" {
		t.Fatalf("initial pending = %q, want 0", got)
	}
	if got := scrapeLine(t, r, "osmia_backup_lag_seconds"); got != "" {
		t.Fatalf("initial lag = %q, want no series", got)
	}
	cur := Backup{PendingWALBytes: 4096}
	r.ObserveBackup(func() Backup { return cur })
	if got := scrapeLine(t, r, "osmia_backup_pending_wal_bytes"); got != "osmia_backup_pending_wal_bytes 4096" {
		t.Fatalf("pending = %q, want 4096", got)
	}
	if got := scrapeLine(t, r, "osmia_backup_lag_seconds"); got != "" {
		t.Fatalf("lag before EnableBackupLag = %q, want no series", got)
	}
	if err := r.EnableBackupLag(); err != nil {
		t.Fatalf("EnableBackupLag: %v", err)
	}
	if err := r.EnableBackupLag(); err != nil {
		t.Fatalf("second EnableBackupLag: %v", err)
	}
	cur = Backup{PendingWALBytes: 0, Lag: opt.Some(2500 * time.Millisecond)}
	if got := scrapeLine(t, r, "osmia_backup_lag_seconds"); got != "osmia_backup_lag_seconds 2.5" {
		t.Fatalf("lag = %q, want 2.5", got)
	}
	cur = Backup{PendingWALBytes: 128, Lag: opt.Some(-time.Second)}
	if got := scrapeLine(t, r, "osmia_backup_lag_seconds"); got != "osmia_backup_lag_seconds 0" {
		t.Fatalf("negative lag = %q, want 0", got)
	}
}
