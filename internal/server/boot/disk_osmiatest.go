//go:build osmiatest

package boot

import (
	"encoding/base64"
	"fmt"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const testInitialShardMapEnv = "OSMIA_TEST_INITIAL_SHARD_MAP"

func applyTestInitialShardMap(opts *node.Options, lookupEnv func(string) (string, bool)) error {
	if lookupEnv == nil {
		return nil
	}
	raw, ok := lookupEnv(testInitialShardMapEnv)
	if !ok || raw == "" {
		return nil
	}
	decoded, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return fmt.Errorf("decode %s: %w", testInitialShardMapEnv, err)
	}
	opts.InitialShardMap = decoded
	return nil
}

// faultStall is the disk fault that makes each sync on the disk block while
// the fault is on, as on a disk that stalls.
const faultStall = "stall"

// faultDisk wraps fsys with a SpaceFS bound to testport.DiskSpace (applying
// any startup override before the first Statfs) and a Fault that applies the
// disk faults of the test-only build. setOnSpace attaches a callback invoked
// synchronously after each SpaceFS transition and before the control reply.
func faultDisk(fsys vfs.FS, dataDir string, clk clock.Clock) (vfs.FS, func(func() error), func(), error) {
	sp := vfs.NewSpaceFS(fsys)
	sp.SetRoot(dataDir)
	var onSpace atomic.Pointer[func() error]
	setOnSpace := func(fn func() error) {
		if fn == nil {
			onSpace.Store(nil)
			return
		}
		onSpace.Store(&fn)
	}
	apply := func(req testport.DiskSpaceRequest) (testport.DiskSpaceReply, error) {
		switch r := req.(type) {
		case testport.DiskSpaceAvail:
			sp.SetAvail(vfs.DiskBytes(r.AvailBytes))
		case testport.DiskSpaceCap:
			sp.SetCap(vfs.DiskBytes(r.CapBytes), r.ENOSPC)
		case testport.DiskSpaceClear:
			sp.Clear()
		}
		if fn := onSpace.Load(); fn != nil {
			if err := (*fn)(); err != nil {
				return testport.DiskSpaceReply{}, err
			}
		}
		avail, used, err := sp.Status(dataDir)
		if err != nil {
			return testport.DiskSpaceReply{}, err
		}
		return testport.DiskSpaceReply{AvailBytes: uint64(avail), UsedBytes: uint64(used), Now: clk.WallNow().Time()}, nil
	}
	remove, err := testport.OnDiskSpace(apply)
	if err != nil {
		return nil, nil, nil, err
	}
	return vfs.NewFault(sp, func(class vfs.Class, _ string) error {
		if class == vfs.ClassSync {
			testport.Stall(testport.Disk, faultStall)
		}
		return nil
	}), setOnSpace, remove, nil
}
