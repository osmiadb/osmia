package check

import "github.com/osmiadb/osmia/test/harness/check/authcheck"

// Auth scene name constants re-exported without adding mutable package
// variables to root test/harness/check.
const (
	SceneAuthStreamEvictedOnTokenChange = authcheck.SceneStreamEvictedOnTokenChange
	SceneAuthStreamEvictedOnExpiry      = authcheck.SceneStreamEvictedOnExpiry
	SceneAuthConsumeEvictedOnRevoke     = authcheck.SceneConsumeEvictedOnRevoke
	SceneAuthCommitDeniedAfterRevoke    = authcheck.SceneCommitDeniedAfterRevoke
	SceneAuthReplayDenied               = authcheck.SceneReplayDenied
	SceneAuthDropOutboxAudited          = authcheck.SceneDropOutboxAudited
)
