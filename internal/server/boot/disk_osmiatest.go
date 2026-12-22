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
		switch req.Mode {
		case testport.DiskSpaceAvail:
			sp.SetAvail(vfs.DiskBytes(req.AvailBytes))
		case testport.DiskSpaceCap:
			sp.SetCap(vfs.DiskBytes(req.CapBytes), req.ENOSPC)
		case testport.DiskSpaceClear:
			sp.Clear()
		}
		avail, used, err := sp.Status(dataDir)
		if err != nil {
			return testport.DiskSpaceReply{}, err
		}
		return testport.DiskSpaceReply{AvailBytes: uint64(avail), UsedBytes: uint64(used), Now: clk.Now()}, nil
	}
	initial, remove := testport.OnDiskSpace(apply)
	if req, ok := initial.Get(); ok {
		if _, err := apply(req); err != nil {
			remove()
			return nil, nil, err
		}
	}
	return vfs.NewFault(sp, func(class vfs.Class, _ string) error {
		if class == vfs.ClassSync {
			testport.Stall(testport.Disk, faultStall)
		}
		return nil
	}), remove, nil
}
