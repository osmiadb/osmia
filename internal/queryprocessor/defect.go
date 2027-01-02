package queryprocessor

import "github.com/osmiadb/osmia/internal/testkit/testport"

// defectDiskFullAllowsWrites bypasses client-facing DISK_FULL admission checks
// so non-exempt writes reach the Adjudicator gate under the same defect switch.
const defectDiskFullAllowsWrites = testport.DiskFullAllowsWrites

func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
