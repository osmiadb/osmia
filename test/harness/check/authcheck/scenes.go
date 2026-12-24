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

	SceneJWTVerifiedUnderJWKSFailure    = testport.JWTVerifiedUnderJWKSFailure
	SceneJWTKeyRotatedOnUnknownKid      = testport.JWTKeyRotatedOnUnknownKid
	SceneJWTStreamEvictedOnIssuerChange = testport.JWTStreamEvictedOnIssuerChange
	SceneJWTTenantBoundFenced           = testport.JWTTenantBoundFenced
)

// Oracle scene names recorded by authcheck on verified successful reads.
const (
	SceneLinkPKShortcutReadOK = "auth_link_pk_shortcut_read_ok"
	SceneMode3SysviewReadOK   = "auth_mode3_sysview_read_ok"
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

// JWTSceneNames lists the four external JWT/JWKS testport scenes verified
// across FaultJWKS short and completion harness runs.
var JWTSceneNames = []string{
	SceneJWTVerifiedUnderJWKSFailure,
	SceneJWTKeyRotatedOnUnknownKid,
	SceneJWTStreamEvictedOnIssuerChange,
	SceneJWTTenantBoundFenced,
}
