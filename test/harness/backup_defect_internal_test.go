//go:build osmiatest

package harness

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestRunFaultsReportsABackupMissingAWALFrame(t *testing.T) {
	checkDefect(
		t,
		testport.BackupSkipsWALFrame,
		ofViolation("OP-2", "WAL"),
		BackupFaultRun(BackupRunOptions{TargetOffset: opt.Some(2 * time.Second)}),
	)
}

func TestRunFaultsReportsARestoreWithStaleGlobalRefLSN(t *testing.T) {
	checkDefect(
		t,
		testport.RestoreSkipsRefLSN,
		ofViolation("OP-2", "global"),
		BackupFaultRun(BackupRunOptions{TargetOffset: opt.Some(2 * time.Second)}),
	)
}

func TestRunFaultsReportsAutonomousWorkDuringBackgroundPause(t *testing.T) {
	checkDefect(
		t,
		testport.BackgroundPausedIgnored,
		ofViolation("OP-4", "while background_paused is true"),
		QuiesceFaultRun,
	)
}
