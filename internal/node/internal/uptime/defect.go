package uptime

import "github.com/osmiadb/osmia/internal/testkit/testport"

// defectDeletionIgnoresD makes DeletableUpTo and WaitFor answer W alone
// without bounding age deletions by D.
const defectDeletionIgnoresD = testport.DeletionIgnoresD

func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
