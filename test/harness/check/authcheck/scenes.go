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

// Oracle scene names recorded by authcheck and authrun on verified checks.
const (
	SceneLinkPKShortcutReadOK     = "auth_link_pk_shortcut_read_ok"
	SceneMode3SysviewReadOK       = "auth_mode3_sysview_read_ok"
	SceneControlBackgroundAudited = "auth_control_background_audited"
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

// OracleSceneNames lists the authcheck and authrun oracle scenes verified
// across short and completion harness runs.
var OracleSceneNames = []string{
	SceneMode3SysviewReadOK,
	SceneControlBackgroundAudited,
}

// JWTSceneNames lists the four external JWT/JWKS testport scenes verified
// across FaultJWKS short and completion harness runs.
var JWTSceneNames = []string{
	SceneJWTVerifiedUnderJWKSFailure,
	SceneJWTKeyRotatedOnUnknownKid,
	SceneJWTStreamEvictedOnIssuerChange,
	SceneJWTTenantBoundFenced,
}
