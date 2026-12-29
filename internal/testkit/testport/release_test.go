//go:build !osmiatest

package testport

import (
	"os"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) {
	os.Exit(leakcheck.Run(m))
}

func TestReleaseStubsAreNoOpsWithNonNilCleanups(t *testing.T) {
	if Enabled {
		t.Fatal("Enabled = true in release build")
	}
	if err := Start(); err != nil {
		t.Fatalf("Start() = %v, want nil", err)
	}
	if Fault(Disk, DMLJobRegisterHold) {
		t.Fatal("Fault returned true in release build")
	}
	if Hold(Disk, DMLJobRegisterHold, func() {}) {
		t.Fatal("Hold returned true in release build")
	}
	if Defect(DefectDMLChunkDropLastRow) {
		t.Fatal("Defect returned true in release build")
	}
	SetDefect(DefectDMLChunkDropLastRow, true)
	SetFault(Disk, DMLJobRegisterHold, true)
	if got := Stalled(Disk, DMLJobRegisterHold); got != 0 {
		t.Fatalf("Stalled() = %d, want 0", got)
	}
	SetSmallThresholds(true)
	if got := Threshold(500, 4); got != 500 {
		t.Fatalf("Threshold() = %d, want 500", got)
	}
	SetDMLChunkRows(2)
	if got := DMLChunkRows(500, 4); got != 500 {
		t.Fatalf("DMLChunkRows() = %d, want 500", got)
	}
	if got := WatchHistoryBudget(1024); got != 1024 {
		t.Fatalf("WatchHistoryBudget() = %d, want 1024", got)
	}
	SetHistoryWindow(500 * time.Millisecond)
	if got := HistoryWindow(330 * time.Second); got != 330*time.Second {
		t.Fatalf("HistoryWindow() = %s, want 330s", got)
	}
	SetHistoryPoolCap(64 << 10)
	if got := HistoryPoolCap(16 << 20); got != 16<<20 {
		t.Fatalf("HistoryPoolCap() = %d, want 16 MiB", got)
	}
	if got := PageScanThreshold(2048, 8); got != 2048 {
		t.Fatalf("PageScanThreshold() = %d, want 2048", got)
	}
	if got := SceneCount(JobDDLCompleted); got != 0 {
		t.Fatalf("SceneCount() = %d, want 0", got)
	}
	now := time.Unix(42, 0).UTC()
	if got := OSClock(now); !got.Equal(now) {
		t.Fatalf("OSClock() = %v, want %v", got, now)
	}
	if got := OSMonoAdvance(); got != 0 {
		t.Fatalf("OSMonoAdvance() = %s, want 0", got)
	}
	if restore := SetOSClock(now); restore == nil {
		t.Fatal("SetOSClock returned nil cleanup")
	} else {
		restore()
	}
	if restore, err := AdvanceOSClock(time.Hour); err != nil || restore == nil {
		t.Fatalf("AdvanceOSClock() = (nil=%t, %v), want (nil=false, nil)", restore == nil, err)
	} else {
		restore()
	}
	if restore := HoldOSClock(now.Add(time.Hour)); restore == nil {
		t.Fatal("HoldOSClock returned nil cleanup")
	} else {
		restore()
	}
	if remove := OnOSClockMove(func() {}); remove == nil {
		t.Fatal("OnOSClockMove returned nil cleanup")
	} else {
		remove()
	}
	if remove, err := OnDiskSpace(func(DiskSpaceRequest) (DiskSpaceReply, error) { return DiskSpaceReply{}, nil }); err != nil || remove == nil {
		t.Fatalf("OnDiskSpace() = (nil=%t, %v), want (nil=false, nil)", remove == nil, err)
	} else {
		remove()
	}
	if remove := OnClonePinnedBytes(func() int64 { return 1 }); remove == nil {
		t.Fatal("OnClonePinnedBytes returned nil cleanup")
	} else {
		remove()
	}
}
