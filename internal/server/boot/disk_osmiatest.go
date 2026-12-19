//go:build osmiatest

package boot

import (
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// faultStall is the disk fault that makes each sync on the disk block while
// the fault is on, as on a disk that stalls.
const faultStall = "stall"

// faultDisk returns fsys in a Fault that applies the disk faults of the
// test-only build.
func faultDisk(fsys vfs.FS) vfs.FS {
	return vfs.NewFault(fsys, func(class vfs.Class, _ string) error {
		if class == vfs.ClassSync {
			testport.Stall(testport.Disk, faultStall)
		}
		return nil
	})
}
