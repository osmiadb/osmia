//go:build !osmiatest

package boot

import (
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// faultDisk returns fsys. The release build has no fault.
func faultDisk(fsys vfs.FS, _ string, _ clock.Clock) (vfs.FS, func(func() error), func(), error) {
	return fsys, func(func() error) {}, func() {}, nil
}
