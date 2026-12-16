package server

import (
	"context"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// faultStallLimit is the clock fault that makes the limit of a write or a
// sync on the disk pass at once.
const faultStallLimit = "disk_stall"

// stallLimit returns how long a write or a sync on the disk may take.
func stallLimit() time.Duration {
	if testport.Enabled && testport.Fault(testport.Clock, faultStallLimit) {
		return 0
	}
	return vfs.StallLimit
}

// disk returns fsys, or the disk of the operating system when fsys is nil,
// in a Watch. A write or a sync on it that does not return within its limit
// stops the process through h. The call has no caller that could get the
// error. The limit is on the time that passes, which clock.Monotonic
// measures, as the sleep of the watchdog does: a move of the clock of the
// operating system is no time that a call waits.
func disk(fsys vfs.FS, h *halt.Halter) *vfs.Watch {
	if fsys == nil {
		fsys = vfs.OS{}
	}
	return vfs.NewWatch(faultDisk(fsys), stallLimit(), clock.Monotonic, func(err error) {
		_ = h.Stop(context.Background(), err)
	})
}
