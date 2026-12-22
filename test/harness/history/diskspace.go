package history

import (
	"math"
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
	Life         int
	SetMark      opt.Val[DiskSpaceMark]
	AckMark      opt.Val[DiskSpaceMark]
	ClearMark    opt.Val[DiskSpaceMark]
	ClearAckMark opt.Val[DiskSpaceMark]
}

// PossiblyFull reports whether [startAt, endAt] in life overlaps any window
// for that life from SetMark through ClearAckMark (exclusive, because
// ClearAckMark.At is len(events) at acknowledgement time) or end of life when
// ClearAckMark is unset. An endAt < 0 represents an unfinished/cut operation.
func PossiblyFull(windows []DiskSpaceWindow, life, startAt, endAt int) bool {
	if endAt < 0 {
		endAt = math.MaxInt
	}
	for _, w := range windows {
		if w.Life != life {
			continue
		}
		set, ok := w.SetMark.Get()
		if !ok || endAt < set.At {
			continue
		}
		if clrAck, ok := w.ClearAckMark.Get(); ok && startAt >= clrAck.At {
			continue
		}
		return true
	}
	return false
}

// DefinitelyFull reports whether [startAt, endAt] in life lies strictly inside
// an acknowledged DISK_FULL interval [AckMark, ClearMark) for that life (or to
// end of life when ClearMark is unset). When endAt < 0 (a crash-cut operation
// whose commit still landed), it is treated as definitely full when AckMark is
// set, startAt >= AckMark.At, and ClearMark is unset.
func DefinitelyFull(windows []DiskSpaceWindow, life, startAt, endAt int) bool {
	for _, w := range windows {
		if w.Life != life {
			continue
		}
		ack, ok := w.AckMark.Get()
		if !ok || startAt < ack.At {
			continue
		}
		if endAt < 0 {
			if !w.ClearMark.IsSome() {
				return true
			}
			continue
		}
		if clr, ok := w.ClearMark.Get(); ok && endAt >= clr.At {
			continue
		}
		return true
	}
	return false
}

// WindowsForLife returns the subset of windows recorded for life.
func WindowsForLife(windows []DiskSpaceWindow, life int) []DiskSpaceWindow {
	var out []DiskSpaceWindow
	for _, w := range windows {
		if w.Life == life {
			out = append(out, w)
		}
	}
	return out
}
