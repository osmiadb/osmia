package consumercheck

import (
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/test/harness/history"
)

// CheckDiskFull validates Control, Extend, and delivery records against
// life-scoped DiskSpaceWindow marks.
func CheckDiskFull(env Env, windows []history.DiskSpaceWindow) {
	if len(windows) == 0 {
		return
	}
	for _, rc := range env.Consumes {
		switch rc.Kind {
		case history.ConsumeControl:
			if rc.Control == nil {
				continue
			}
			isResume := rc.Control.Action == "RESUME"
			if rc.Control.Reason == reasons.DiskFull.Reason() {
				if !isResume {
					env.Findings.AddViolation("OP-2", "control %s %s on %s was unexpectedly rejected with DISK_FULL", rc.Control.Action, rc.Control.Kind, rc.Consumer)
				} else if !possiblyFull(windows, rc.Control.Invoked, rc.At) {
					env.Findings.AddViolation("OP-2", "control RESUME %s on %s returned DISK_FULL outside any DiskSpaceWindow [%d, %d]", rc.Control.Kind, rc.Consumer, rc.Control.Invoked, rc.At)
				}
			}
		case history.ConsumeSettle:
			if rc.Settle == nil {
				continue
			}
			if rc.Settle.Reason == reasons.DiskFull.Reason() {
				env.Findings.AddViolation("OP-2", "settlement or Extend on %s was unexpectedly rejected with DISK_FULL", rc.Consumer)
			}
			if slices.Contains(rc.Settle.Reasons, reasons.DiskFull.Reason()) {
				env.Findings.AddViolation("OP-2", "settlement action on %s was unexpectedly rejected with DISK_FULL", rc.Consumer)
			}
		}
	}
}

func possiblyFull(windows []history.DiskSpaceWindow, startAt, endAt int) bool {
	for _, w := range windows {
		lo := 0
		if m, ok := w.SetMark.Get(); ok {
			lo = m.At
		} else {
			continue
		}
		hi := math.MaxInt
		if m, ok := w.ClearAckMark.Get(); ok {
			hi = m.At
		}
		if endAt >= lo && startAt <= hi {
			return true
		}
	}
	return false
}
