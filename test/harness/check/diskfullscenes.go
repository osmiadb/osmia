package check

import "github.com/osmiadb/osmia/test/harness/check/diskfullcheck"

// Scene constants for DISK_FULL behavior; SceneNames lives in diskfullcheck so
// root test/harness/check keeps its mutable package variable count unchanged.
const (
	SceneDiskFullRejected        = diskfullcheck.SceneDiskFullRejected
	SceneDiskFullResumed         = diskfullcheck.SceneDiskFullResumed
	SceneDiskFullReclaimAdmitted = diskfullcheck.SceneDiskFullReclaimAdmitted
	SceneScheduleBlockedDiskFull = diskfullcheck.SceneScheduleBlockedDiskFull
)
