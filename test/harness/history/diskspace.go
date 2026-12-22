package history

import (
	"time"

	"github.com/osmiadb/osmia/internal/opt"
)

// DiskBytes is a byte count of simulated free space or disk_write_stop_bytes.
type DiskBytes uint64

// DiskSpaceMark records one dual-coordinate observation (history event index,
// server clock reading, and monotonic space_gen) of a disk-space control call.
type DiskSpaceMark struct {
	At         int
	ServerTime time.Time
	SpaceGen   uint64
	StopBytes  DiskBytes
	AvailBytes DiskBytes
}

// DiskSpaceWindow records one life-scoped DISK_FULL interval with independent
// marks for set request, set acknowledgement, clear request, and clear
// acknowledgement.
type DiskSpaceWindow struct {
	SetMark      opt.Val[DiskSpaceMark]
	AckMark      opt.Val[DiskSpaceMark]
	ClearMark    opt.Val[DiskSpaceMark]
	ClearAckMark opt.Val[DiskSpaceMark]
}
