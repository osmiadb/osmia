package queryprocessor

import "github.com/osmiadb/osmia/internal/testkit/testport"

// defectResumeKeepsAnchor makes RESUME SCHEDULE keep the anchor from before
// the pause, so firing counts scheduled times that passed while paused.
const defectResumeKeepsAnchor = "schedule_fires_past_ticks_on_resume"

func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
