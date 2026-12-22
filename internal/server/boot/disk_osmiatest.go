//go:build osmiatest

package boot

import (
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// faultStall is the disk fault that makes each sync on the disk block while
// the fault is on, as on a disk that stalls.
const faultStall = "stall"

// faultDisk wraps fsys with a SpaceFS bound to testport.DiskSpace (applying
// any startup override before the first Statfs) and a Fault that applies the
// disk faults of the test-only build.
func faultDisk(fsys vfs.FS, dataDir string, clk clock.Clock) (vfs.FS, func(), error) {
	sp := vfs.NewSpaceFS(fsys)
	sp.SetRoot(dataDir)
	apply := func(req testport.DiskSpaceRequest) (testport.DiskSpaceReply, error) {
		switch r := req.(type) {
		case testport.DiskSpaceAvail:
			sp.SetAvail(vfs.DiskBytes(r.AvailBytes))
		case testport.DiskSpaceCap:
			sp.SetCap(vfs.DiskBytes(r.CapBytes), r.ENOSPC)
		case testport.DiskSpaceClear:
			sp.Clear()
		}
		avail, used, err := sp.Status(dataDir)
		if err != nil {
			return testport.DiskSpaceReply{}, err
		}
		return testport.DiskSpaceReply{AvailBytes: uint64(avail), UsedBytes: uint64(used), Now: clk.Now()}, nil
	}
	remove, err := testport.OnDiskSpace(apply)
	if err != nil {
		return nil, nil, err
	}
	return vfs.NewFault(sp, func(class vfs.Class, _ string) error {
		if class == vfs.ClassSync {
			testport.Stall(testport.Disk, faultStall)
		}
		return nil
	}), remove, nil
}
