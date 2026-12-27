//go:build !osmiatest

package testport

import (
	"context"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// Enabled reports whether this build has the ports. It is false in the
// release build.
const Enabled = false

// Start does nothing in the release build. It ignores ControlEnv.
func Start() error { return nil }

// Fault reports false in the release build.
func Fault(FaultKind, string) bool { return false }

// Stall does nothing in the release build.
func Stall(FaultKind, string) {}

// StallContext does nothing in the release build.
func StallContext(context.Context, FaultKind, string) {}

// Hold reports false in the release build.
func Hold(FaultKind, string, func()) bool { return false }

// Scene does nothing in the release build.
func Scene(string) {}

// Defect reports false in the release build.
func Defect(string) bool { return false }

// SetDefect does nothing in the release build.
func SetDefect(string, bool) {}

// SetFault does nothing in the release build.
func SetFault(FaultKind, string, bool) {}

// Stalled returns 0 in the release build.
func Stalled(FaultKind, string) int { return 0 }

// Threshold returns release in the release build.
func Threshold(release, _ int64) int64 { return release }

// SetSmallThresholds does nothing in the release build.
func SetSmallThresholds(bool) {}

// PageScanThreshold returns release in the release build.
func PageScanThreshold(release, _ int64) int64 { return release }

// SetSmallPageScan does nothing in the release build.
func SetSmallPageScan(bool) {}

// WatchHistoryBudget returns defaultBytes in the release build.
func WatchHistoryBudget(defaultBytes int64) int64 { return defaultBytes }

// SetWatchHistoryBudget does nothing in the release build.
func SetWatchHistoryBudget(int64) {}

// HistoryWindow returns defaultWindow in the release build.
func HistoryWindow(defaultWindow time.Duration) time.Duration { return defaultWindow }

// SetHistoryWindow does nothing in the release build.
func SetHistoryWindow(time.Duration) {}

// HistoryPoolCap returns defaultBytes in the release build.
func HistoryPoolCap(defaultBytes int64) int64 { return defaultBytes }

// SetHistoryPoolCap does nothing in the release build.
func SetHistoryPoolCap(int64) {}

// InitialDatabaseHistory returns None in the release build.
func InitialDatabaseHistory() opt.Val[ids.DatabaseHistory] { return opt.None[ids.DatabaseHistory]() }

// SetInitialDatabaseHistory does nothing in the release build.
func SetInitialDatabaseHistory(opt.Val[ids.DatabaseHistory]) {}

// DMLChunkRows returns release in the release build.
func DMLChunkRows(release, _ int64) int64 { return release }

// SetDMLChunkRows does nothing in the release build.
func SetDMLChunkRows(int64) {}

// SceneCount returns 0 in the release build.
func SceneCount(string) uint64 { return 0 }

// OSClock returns now in the release build.
func OSClock(now time.Time) time.Time { return now }

// HoldOSClock does nothing in the release build.
func HoldOSClock(time.Time) (restore func()) { return func() {} }

// OnOSClockMove does nothing in the release build, where no test moves the
// clock of the operating system.
func OnOSClockMove(func()) (remove func()) { return func() {} }

// SetClock does nothing in the release build.
func SetClock(func() time.Time) {}

// DiskSpaceGen returns 0 in the release build.
func DiskSpaceGen() uint64 { return 0 }

// OnDiskSpace does nothing in the release build.
func OnDiskSpace(func(DiskSpaceRequest) (DiskSpaceReply, error)) (remove func(), err error) {
	return func() {}, nil
}

// SetDiskSpace does nothing in the release build.
func SetDiskSpace(DiskSpaceRequest) (DiskSpaceReply, uint64, error) {
	return DiskSpaceReply{}, 0, nil
}

// OnClonePinnedBytes does nothing in the release build.
func OnClonePinnedBytes(func() int64) (remove func()) { return func() {} }
