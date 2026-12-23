package queryprocessor

import "github.com/osmiadb/osmia/internal/testkit/testport"

// defectResumeKeepsAnchor makes RESUME SCHEDULE keep the anchor from before
// the pause, so firing counts scheduled times that passed while paused.
const defectResumeKeepsAnchor = "schedule_fires_past_ticks_on_resume"

// defectDiskFullAllowsWrites bypasses client-facing DISK_FULL admission checks
// so non-exempt writes reach the Adjudicator gate under the same defect switch.
const defectDiskFullAllowsWrites = testport.DiskFullAllowsWrites

func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
