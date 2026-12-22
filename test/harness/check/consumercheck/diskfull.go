package consumercheck

import (
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/test/harness/history"
)

// CheckDiskFull validates Control, Extend, and delivery records against
// life-scoped DiskSpaceWindow marks.
func CheckDiskFull(env Env, windows []history.DiskSpaceWindow) {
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
				} else if !history.PossiblyFull(windows, rc.Life, rc.Control.Invoked, rc.At) {
					env.Findings.AddViolation("OP-2", "control RESUME %s on %s returned DISK_FULL outside any DiskSpaceWindow [%d, %d] in life %d", rc.Control.Kind, rc.Consumer, rc.Control.Invoked, rc.At, rc.Life)
				}
			} else if isResume && rc.Control.Outcome == history.OK && history.DefinitelyFull(windows, rc.Life, rc.Control.Invoked, rc.At) {
				env.Findings.AddViolation("OP-2", "control RESUME %s on %s succeeded inside acknowledged DiskSpaceWindow [%d, %d] in life %d", rc.Control.Kind, rc.Consumer, rc.Control.Invoked, rc.At, rc.Life)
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
