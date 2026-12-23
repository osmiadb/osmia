package authcheck

import "github.com/osmiadb/osmia/internal/testkit/testport"

// Scene names exported by authenticated server processes and tracked by
// authcheck so root test/harness/check adds no mutable package variables.
const (
	SceneStreamEvictedOnTokenChange = testport.AuthStreamEvictedOnTokenChange
	SceneStreamEvictedOnExpiry      = testport.AuthStreamEvictedOnExpiry
	SceneConsumeEvictedOnRevoke     = testport.AuthConsumeEvictedOnRevoke
	SceneCommitDeniedAfterRevoke    = testport.AuthCommitDeniedAfterRevoke
	SceneReplayDenied               = testport.AuthReplayDenied
	SceneDropOutboxAudited          = testport.AuthDropOutboxAudited
)

// SceneNames lists the six auth testport scenes verified across short and
// completion harness runs.
var SceneNames = []string{
	SceneStreamEvictedOnTokenChange,
	SceneStreamEvictedOnExpiry,
	SceneConsumeEvictedOnRevoke,
	SceneCommitDeniedAfterRevoke,
	SceneReplayDenied,
	SceneDropOutboxAudited,
}
