//go:build osmiatest

package harness

import (
	"context"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func diskFullMidLoadDefectRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	return runServerFault(ctx, root, planDiskFullMidLoad(s, defects, false))
}

func TestRunFaultsDiskFullAllowsWrites(t *testing.T) {
	checkDefect(
		t,
		testport.DiskFullAllowsWrites,
		ofViolation("OP-2", "succeeded inside acknowledged DiskSpaceWindow"),
		diskFullMidLoadDefectRun,
	)
}

func TestRunFaultsDiskFullBlocksReclaim(t *testing.T) {
	checkDefect(
		t,
		testport.DiskFullBlocksReclaim,
		ofViolation("OP-2", "unexpectedly rejected with DISK_FULL"),
		diskFullMidLoadDefectRun,
	)
}

func TestRunFaultsScheduleSkipsWhenDiskFull(t *testing.T) {
	checkDefect(
		t,
		testport.ScheduleSkipsWhenDiskFull,
		ofViolation("CR-3", "with no tick and none still running"),
		scheduleKindRun(scheduleDiskFull, false),
	)
}
