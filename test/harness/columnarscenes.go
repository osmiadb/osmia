package harness

// The scenes of the Columnar Store. The Columnar Store of a process of the
// test-only build counts the scenes of ColumnarPortScenes, and a server
// process writes them when it ends without a kill (batchScenes).
const (
	// SceneMemPartFlushed is a flush of the MemParts of the Columnar Store
	// into parts after an entry whose rows reach the bytes of a flush.
	SceneMemPartFlushed = "columnar_mempart_flushed"
	// SceneColumnarStepWithOlderSnapshot is a commit of a merge or a rewrite
	// of parts of the Columnar Store while a snapshot of a state before the
	// step is open.
	SceneColumnarStepWithOlderSnapshot = "columnar_step_with_older_snapshot"
	// ScenePurgeSingleTenantPart is a deletion of the rows of a tenant that
	// removes a part that holds only rows of that tenant.
	ScenePurgeSingleTenantPart = "columnar_purge_single_tenant_part"
	// ScenePurgeRewriteMixedPart is a plan of a rewrite of a part that holds
	// rows of a tenant whose rows a deletion removed, and rows of other
	// tenants.
	ScenePurgeRewriteMixedPart = "columnar_purge_rewrite_mixed_part"
	// SceneReverseLimitStopped is a scan of the Columnar Store in the
	// reverse order of the time that its reader stops before its end.
	SceneReverseLimitStopped = "columnar_reverse_limit_stopped"
)

// ColumnarPortScenes are the scenes of the Columnar Store that a process of
// the test-only build counts.
var ColumnarPortScenes = []string{SceneMemPartFlushed, SceneColumnarStepWithOlderSnapshot, ScenePurgeSingleTenantPart, ScenePurgeRewriteMixedPart, SceneReverseLimitStopped}
